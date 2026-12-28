use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use async_trait::async_trait;
use serde_json::Value;

use crate::contract::{
    mem_fs_action_policies, remote_effect_matrix, PINNED_NON_READ_ONLY_TOOLS,
    PINNED_READ_ONLY_TOOLS, PINNED_TOOLS_FIXTURE as TOOLS_FIXTURE, PINNED_TOOL_COUNT,
};
use crate::mcp::{ToolCallError, ToolContext, ToolHandler};
use crate::store::Store;

use super::{
    enrichment::EnrichmentWorker, graph, library, memories, ontology, skills, threads,
    working_memory, wrap_local_result, AiProvider, DomainResult, UnavailableAiProvider,
};

#[derive(Clone, Copy)]
enum ReadDomain {
    Graph,
    Library,
    Memories,
    Ontology,
    Skills,
    Threads,
    WorkingMemory,
}

#[derive(Clone, Copy)]
enum MutationDomain {
    Graph,
    Library,
    Memories,
    Skills,
    Threads,
    WorkingMemory,
}

#[derive(Clone)]
struct ToolDefinition {
    schema: Value,
    read_only: bool,
    read_domain: Option<ReadDomain>,
    mutation_domain: Option<MutationDomain>,
}

#[derive(Clone)]
pub struct ToolRegistry {
    store: Store,
    ai: Arc<dyn AiProvider>,
    definitions: BTreeMap<String, ToolDefinition>,
    handler_names: BTreeSet<String>,
    read_handler_names: BTreeSet<String>,
    mem_fs_read_actions: BTreeSet<String>,
    enrichment: EnrichmentWorker,
}

impl ToolRegistry {
    pub fn new(store: Store) -> Result<Self, ToolCallError> {
        Self::with_provider(store, Arc::new(UnavailableAiProvider))
    }

    pub fn with_provider(store: Store, ai: Arc<dyn AiProvider>) -> Result<Self, ToolCallError> {
        let fixture: Value = serde_json::from_slice(TOOLS_FIXTURE)
            .map_err(|error| ToolCallError::new(format!("invalid tools fixture: {error}")))?;
        let tools = fixture
            .get("tools")
            .and_then(Value::as_array)
            .ok_or_else(|| ToolCallError::new("tools fixture has no tools array"))?;
        let mut definitions = BTreeMap::new();
        let mut handler_names = BTreeSet::new();
        let mut read_handler_names = BTreeSet::new();
        for tool in tools {
            let name = tool
                .get("name")
                .and_then(Value::as_str)
                .ok_or_else(|| ToolCallError::new("tool fixture entry has no name"))?;
            let schema = tool
                .get("inputSchema")
                .cloned()
                .ok_or_else(|| ToolCallError::new(format!("{name} has no input schema")))?;
            let read_only = tool
                .pointer("/annotations/readOnlyHint")
                .and_then(Value::as_bool)
                .unwrap_or(false);
            let read_domain = if read_only {
                Some(read_domain(name).ok_or_else(|| {
                    ToolCallError::new(format!("read-only tool {name} has no local domain"))
                })?)
            } else {
                None
            };
            let mutation_domain = if read_only {
                None
            } else {
                Some(mutation_domain(name).ok_or_else(|| {
                    ToolCallError::new(format!("mutating tool {name} has no local domain"))
                })?)
            };
            if definitions
                .insert(
                    name.to_string(),
                    ToolDefinition {
                        schema,
                        read_only,
                        read_domain,
                        mutation_domain,
                    },
                )
                .is_some()
            {
                return Err(ToolCallError::new(format!(
                    "duplicate tool definition {name}"
                )));
            }
            if read_only {
                read_handler_names.insert(name.to_string());
            }
            handler_names.insert(name.to_string());
        }
        if definitions.len() != PINNED_TOOL_COUNT
            || read_handler_names.len() != PINNED_READ_ONLY_TOOLS
            || handler_names.len() != PINNED_TOOL_COUNT
        {
            return Err(ToolCallError::new(format!(
                "tool registry coverage mismatch: {} total, {} read-only",
                definitions.len(),
                read_handler_names.len()
            )));
        }
        let mem_fs_read_actions = mem_fs_action_policies()
            .into_iter()
            .filter(|policy| policy.read_only)
            .map(|policy| policy.action.to_string())
            .collect::<BTreeSet<_>>();
        let expected = [
            "capabilities",
            "cat",
            "find",
            "grep",
            "ls",
            "recall",
            "stat",
        ]
        .into_iter()
        .map(str::to_string)
        .collect::<BTreeSet<_>>();
        if mem_fs_read_actions != expected {
            return Err(ToolCallError::new(format!(
                "mem_fs read action coverage mismatch: {mem_fs_read_actions:?}"
            )));
        }
        let mutating_names = remote_effect_matrix()
            .into_iter()
            .map(|policy| policy.tool.to_string())
            .collect::<BTreeSet<_>>();
        if mutating_names.len() != PINNED_NON_READ_ONLY_TOOLS
            || !mutating_names
                .iter()
                .all(|name| handler_names.contains(name))
        {
            return Err(ToolCallError::new(format!(
                "mutating handler coverage mismatch: {mutating_names:?}"
            )));
        }
        let resume_enrichment = store
            .has_unsettled_memory_classifications()
            .map_err(|error| ToolCallError::new(error.to_string()))?;
        let enrichment =
            EnrichmentWorker::start(store.clone(), Arc::clone(&ai), resume_enrichment)?;
        Ok(Self {
            store,
            ai,
            definitions,
            handler_names,
            read_handler_names,
            mem_fs_read_actions,
            enrichment,
        })
    }

    pub fn handler_names(&self) -> &BTreeSet<String> {
        &self.handler_names
    }

    pub fn read_handler_names(&self) -> &BTreeSet<String> {
        &self.read_handler_names
    }

    pub(crate) fn supports_local_write(&self, name: &str) -> bool {
        self.handler_names.contains(name) && !self.read_handler_names.contains(name)
    }

    pub fn mem_fs_read_actions(&self) -> &BTreeSet<String> {
        &self.mem_fs_read_actions
    }

    /// Validate the same pinned contract before either local or owner execution.
    pub(crate) fn validate_call(
        &self,
        context: &ToolContext,
        name: &str,
        arguments: &Value,
    ) -> Result<bool, ToolCallError> {
        let definition = self
            .definitions
            .get(name)
            .ok_or_else(|| ToolCallError::new(format!("unknown tool {name}")))?;
        validate_schema(&definition.schema, arguments, "arguments")?;
        validate_context(context, arguments)?;
        let action = (name == "mem_fs")
            .then(|| working_memory::mem_fs_action(arguments))
            .transpose()?;
        Ok(definition.read_only
            || action.is_some_and(|action| self.mem_fs_read_actions.contains(action)))
    }

    async fn dispatch(
        &self,
        domain: ReadDomain,
        context: &ToolContext,
        name: &str,
        arguments: &Value,
    ) -> DomainResult {
        match domain {
            ReadDomain::Graph => graph::handle(&self.store, context, name, arguments).await,
            ReadDomain::Library => library::handle(&self.store, context, name, arguments).await,
            ReadDomain::Memories => memories::handle(&self.store, context, name, arguments).await,
            ReadDomain::Ontology => ontology::handle(&self.store, context, name, arguments).await,
            ReadDomain::Skills => skills::handle(&self.store, context, name, arguments).await,
            ReadDomain::Threads => threads::handle(&self.store, context, name, arguments).await,
            ReadDomain::WorkingMemory => {
                working_memory::handle(&self.store, context, name, arguments).await
            }
        }
    }

    async fn dispatch_mutation(
        &self,
        domain: MutationDomain,
        context: &ToolContext,
        name: &str,
        arguments: &Value,
    ) -> DomainResult {
        match domain {
            MutationDomain::Graph => graph::mutate(&self.store, context, name, arguments).await,
            MutationDomain::Library => library::mutate(&self.store, context, name, arguments).await,
            MutationDomain::Memories => {
                memories::mutate(&self.store, self.ai.as_ref(), context, name, arguments).await
            }
            MutationDomain::Skills => {
                skills::mutate(&self.store, self.ai.as_ref(), context, name, arguments).await
            }
            MutationDomain::Threads => threads::mutate(&self.store, context, name, arguments).await,
            MutationDomain::WorkingMemory => {
                working_memory::mutate(&self.store, context, self.ai.as_ref(), name, arguments)
                    .await
            }
        }
    }
}

#[async_trait]
impl ToolHandler for ToolRegistry {
    async fn call(
        &self,
        context: ToolContext,
        name: &str,
        arguments: Value,
    ) -> Result<Value, ToolCallError> {
        let definition = self
            .definitions
            .get(name)
            .ok_or_else(|| ToolCallError::new(format!("unknown tool {name}")))?;
        let read_only = self.validate_call(&context, name, &arguments)?;
        if name == "memory_add" {
            // Local execution cannot perform authoritative source assessment.
            // Keep this before local idempotent receipt replay.
            memories::validate_write_intent(&arguments)?;
        }

        let mem_fs_action = (name == "mem_fs")
            .then(|| working_memory::mem_fs_action(&arguments))
            .transpose()?;
        let mutating = !read_only;
        if mutating {
            if let Some(payload) =
                super::mutation::replay(&self.store, &context, name, &arguments).await?
            {
                let resumable = matches!(name, "create_skill" | "trigger_memory_catchup")
                    && matches!(payload["status"].as_str(), Some("pending" | "running"));
                if !resumable {
                    return wrap_local_result(&self.store, payload).await;
                }
            }
        }

        let payload = if name == "mem_fs" {
            let action = mem_fs_action.expect("mem_fs action was parsed above");
            if self.mem_fs_read_actions.contains(action) {
                working_memory::handle_mem_fs(&self.store, &context, &arguments).await?
            } else {
                working_memory::mutate(&self.store, &context, self.ai.as_ref(), name, &arguments)
                    .await?
            }
        } else {
            if definition.read_only {
                if name == "memory_relation_suggest" {
                    memories::relation_suggest_with_provider(
                        &self.store,
                        self.ai.as_ref(),
                        &context,
                        &arguments,
                    )
                    .await?
                } else {
                    let domain = definition.read_domain.ok_or_else(|| {
                        ToolCallError::new(format!("read-only tool {name} has no local domain"))
                    })?;
                    self.dispatch(domain, &context, name, &arguments).await?
                }
            } else {
                let domain = definition.mutation_domain.ok_or_else(|| {
                    ToolCallError::new(format!("mutating tool {name} has no local domain"))
                })?;
                self.dispatch_mutation(domain, &context, name, &arguments)
                    .await?
            }
        };
        if matches!(name, "memory_add" | "memory_update") {
            self.enrichment.notify();
        }
        wrap_local_result(&self.store, payload).await
    }

    fn ready(&self) -> bool {
        self.handler_names.len() == PINNED_TOOL_COUNT
    }
}

fn mutation_domain(name: &str) -> Option<MutationDomain> {
    match name {
        "entity_delete" | "entity_merge" | "label_delete" | "label_merge" => {
            Some(MutationDomain::Graph)
        }
        "create_artifact" | "library_add" | "save_thread_attachment" => {
            Some(MutationDomain::Library)
        }
        "memory_add"
        | "memory_delete"
        | "memory_evolves_revise"
        | "memory_relation_add"
        | "memory_relation_delete"
        | "memory_relation_update"
        | "memory_supersede"
        | "memory_update" => Some(MutationDomain::Memories),
        "create_skill"
        | "propose_skill_improvement"
        | "report_skill_outcome"
        | "suggest_skill_check" => Some(MutationDomain::Skills),
        "thread_delete" => Some(MutationDomain::Threads),
        "mem_fs" | "resolve_timeline_review" | "schedule_follow_up" | "trigger_memory_catchup" => {
            Some(MutationDomain::WorkingMemory)
        }
        _ => None,
    }
}

fn read_domain(name: &str) -> Option<ReadDomain> {
    match name {
        "analyze_artifact_data"
        | "analyze_source_data"
        | "query_library"
        | "query_sources"
        | "read_artifact_content"
        | "read_source_content"
        | "search_artifact_chunks"
        | "search_source_chunks" => Some(ReadDomain::Library),
        "check_claims"
        | "get_memory_by_id"
        | "list_crystals"
        | "list_memory_labels"
        | "memory_evolves_chain"
        | "memory_neighbors"
        | "memory_relation_list"
        | "memory_relation_suggest"
        | "memory_search"
        | "query_by_labels" => Some(ReadDomain::Memories),
        "compute_subgraph_pagerank"
        | "entity_search"
        | "explore_graph"
        | "find_bridge_nodes"
        | "find_entity_relations"
        | "get_community_details"
        | "get_node_details"
        | "get_wiki_page"
        | "graph_stats"
        | "list_communities"
        | "query_shortest_path" => Some(ReadDomain::Graph),
        "search_thread_messages" | "thread_fetch_messages" | "thread_search" => {
            Some(ReadDomain::Threads)
        }
        "find_skills" => Some(ReadDomain::Skills),
        "ontology_read" => Some(ReadDomain::Ontology),
        "get_space_profile"
        | "list_spaces"
        | "list_timeline_reviews"
        | "read_context_bundle"
        | "read_working_memory" => Some(ReadDomain::WorkingMemory),
        _ => None,
    }
}

pub(super) fn validate_context(
    context: &ToolContext,
    arguments: &Value,
) -> Result<(), ToolCallError> {
    for (field, expected) in [
        ("space_id", context.space_id.as_str()),
        ("agent_id", context.agent_id.as_str()),
        ("source_app", context.source_app.as_str()),
    ] {
        match arguments.get(field) {
            None | Some(Value::Null) => {}
            Some(Value::String(actual)) if actual == expected => {}
            Some(_) => {
                return Err(ToolCallError::new(
                    "request context does not match the authenticated session",
                ));
            }
        }
    }
    Ok(())
}

pub(super) fn validate_schema(
    schema: &Value,
    value: &Value,
    path: &str,
) -> Result<(), ToolCallError> {
    if let Some(options) = schema.get("anyOf").and_then(Value::as_array) {
        if !options
            .iter()
            .any(|option| validate_schema(option, value, path).is_ok())
        {
            return Err(ToolCallError::new(format!(
                "{path} does not match any allowed schema"
            )));
        }
    }
    if let Some(options) = schema.get("oneOf").and_then(Value::as_array) {
        let matches = options
            .iter()
            .filter(|option| validate_schema(option, value, path).is_ok())
            .take(2)
            .count();
        if matches != 1 {
            return Err(ToolCallError::new(format!(
                "{path} must match exactly one allowed schema"
            )));
        }
    }
    if let Some(expected) = schema.get("type").and_then(Value::as_str) {
        let matches = match expected {
            "null" => value.is_null(),
            "object" => value.is_object(),
            "array" => value.is_array(),
            "string" => value.is_string(),
            "integer" => value.as_i64().is_some() || value.as_u64().is_some(),
            "number" => value.is_number(),
            "boolean" => value.is_boolean(),
            _ => false,
        };
        if !matches {
            return Err(ToolCallError::new(format!(
                "{path} must have type {expected}"
            )));
        }
    }
    if let Some(allowed) = schema.get("enum").and_then(Value::as_array) {
        if !allowed.contains(value) {
            return Err(ToolCallError::new(format!(
                "{path} is not an allowed value"
            )));
        }
    }
    if let Some(object) = value.as_object() {
        let properties = schema.get("properties").and_then(Value::as_object);
        if let Some(required) = schema.get("required").and_then(Value::as_array) {
            for field in required.iter().filter_map(Value::as_str) {
                if !object.contains_key(field) {
                    return Err(ToolCallError::new(format!("{path}.{field} is required")));
                }
            }
        }
        if schema.get("additionalProperties") == Some(&Value::Bool(false)) {
            for field in object.keys() {
                if !properties.is_some_and(|properties| properties.contains_key(field)) {
                    return Err(ToolCallError::new(format!("{path}.{field} is unexpected")));
                }
            }
        }
        if let Some(properties) = properties {
            for (field, child) in object {
                if let Some(child_schema) = properties.get(field) {
                    validate_schema(child_schema, child, &format!("{path}.{field}"))?;
                } else if let Some(child_schema) =
                    schema.get("additionalProperties").filter(|v| v.is_object())
                {
                    validate_schema(child_schema, child, &format!("{path}.{field}"))?;
                }
            }
        } else if let Some(child_schema) =
            schema.get("additionalProperties").filter(|v| v.is_object())
        {
            for (field, child) in object {
                validate_schema(child_schema, child, &format!("{path}.{field}"))?;
            }
        }
    }
    if let Some(array) = value.as_array() {
        validate_length(schema, array.len(), path, "Items")?;
        if schema.get("uniqueItems") == Some(&Value::Bool(true)) {
            let mut seen = BTreeSet::new();
            for item in array {
                let key = serde_json::to_string(item)
                    .map_err(|error| ToolCallError::new(error.to_string()))?;
                if !seen.insert(key) {
                    return Err(ToolCallError::new(format!(
                        "{path} must contain unique items"
                    )));
                }
            }
        }
        if let Some(item_schema) = schema.get("items") {
            for (index, item) in array.iter().enumerate() {
                validate_schema(item_schema, item, &format!("{path}[{index}]"))?;
            }
        }
    }
    if let Some(text) = value.as_str() {
        validate_length(schema, text.chars().count(), path, "Length")?;
        if let Some(pattern) = schema.get("pattern").and_then(Value::as_str) {
            let matches = match pattern {
                "^(full|suggestions)$" => matches!(text, "full" | "suggestions"),
                "^memory-state-v1:[0-9a-f]{64}$" => {
                    text.strip_prefix("memory-state-v1:").is_some_and(|digest| {
                        digest.len() == 64
                            && digest
                                .bytes()
                                .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
                    })
                }
                _ => true,
            };
            if !matches {
                return Err(ToolCallError::new(format!("{path} has invalid format")));
            }
        }
    }
    if let Some(number) = value.as_f64() {
        if schema
            .get("minimum")
            .and_then(Value::as_f64)
            .is_some_and(|minimum| number < minimum)
        {
            return Err(ToolCallError::new(format!("{path} is below minimum")));
        }
        if schema
            .get("maximum")
            .and_then(Value::as_f64)
            .is_some_and(|maximum| number > maximum)
        {
            return Err(ToolCallError::new(format!("{path} exceeds maximum")));
        }
    }
    Ok(())
}

fn validate_length(
    schema: &Value,
    length: usize,
    path: &str,
    suffix: &str,
) -> Result<(), ToolCallError> {
    let minimum_key = format!("min{suffix}");
    let maximum_key = format!("max{suffix}");
    if schema
        .get(&minimum_key)
        .and_then(Value::as_u64)
        .is_some_and(|minimum| length < minimum as usize)
    {
        return Err(ToolCallError::new(format!("{path} is too short")));
    }
    if schema
        .get(&maximum_key)
        .and_then(Value::as_u64)
        .is_some_and(|maximum| length > maximum as usize)
    {
        return Err(ToolCallError::new(format!("{path} is too long")));
    }
    Ok(())
}

#[cfg(test)]
mod schema_tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn alternatives_do_not_skip_parent_constraints() {
        let fixture: Value = serde_json::from_slice(include_bytes!(
            "../../tests/fixtures/tools-list-0.10.116.json"
        ))
        .unwrap();
        let tool = fixture["tools"]
            .as_array()
            .unwrap()
            .iter()
            .find(|tool| tool["name"] == "search_thread_messages")
            .unwrap();
        let schema = &tool["inputSchema"];
        for invalid in [
            json!({"thread_reference": "reference"}),
            json!({"thread_reference": "reference", "query": ""}),
            json!({"thread_reference": 1, "query": "needle"}),
            json!({"thread_reference": "reference", "query": "needle", "limit": 51}),
            json!({"thread_id": "id", "query": "needle", "extra": true}),
            json!({"query": "needle"}),
        ] {
            assert!(
                validate_schema(schema, &invalid, "arguments").is_err(),
                "{invalid}"
            );
        }
        for valid in [
            json!({"thread_reference": "reference", "query": "needle"}),
            json!({"thread_id": "id", "query": "needle"}),
            json!({"thread_id": "id", "thread_reference": "reference", "query": "needle"}),
        ] {
            validate_schema(schema, &valid, "arguments").unwrap();
        }
    }

    #[test]
    fn write_intent_requires_exact_branch_and_unique_source_messages() {
        let fixture: Value = serde_json::from_slice(include_bytes!(
            "../../tests/fixtures/tools-list-0.10.116.json"
        ))
        .unwrap();
        let tool = fixture["tools"]
            .as_array()
            .unwrap()
            .iter()
            .find(|tool| tool["name"] == "memory_add")
            .unwrap();
        let schema = &tool["inputSchema"]["properties"]["write_intent"];
        let valid_source = json!({
            "version": 1, "kind": "source_derived", "assessment": "source_support",
            "source": {"kind": "thread", "thread_id": "thread", "message_ids": ["one", "two"]}
        });
        validate_schema(schema, &valid_source, "intent").unwrap();
        validate_schema(schema, &json!({"version": 1, "kind": "authored"}), "intent").unwrap();
        for invalid in [
            Value::Null,
            json!({}),
            json!({"version": 2, "kind": "authored"}),
            json!({"version": 1, "kind": "authored", "source": {}}),
            json!({"version": 1, "kind": "source_derived"}),
            {
                let mut duplicate = valid_source.clone();
                duplicate["source"]["message_ids"] = json!(["one", "one"]);
                duplicate
            },
            {
                let mut empty = valid_source;
                empty["source"]["message_ids"] = json!([]);
                empty
            },
        ] {
            assert!(
                validate_schema(schema, &invalid, "intent").is_err(),
                "{invalid}"
            );
        }
        assert!(validate_schema(&json!({"oneOf": [{}, {}]}), &json!({}), "overlapping").is_err());
    }
}
