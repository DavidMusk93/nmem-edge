use serde_json::{json, Value};

use crate::mcp::{ToolCallError, ToolContext};
use crate::store::{MutationEffect, ObjectQuery, OperationState, OperationTransition, Store};

use super::{
    contains_terms, inherit_local_metadata,
    mutation::{commit, intent_id, new_id, now_unix_ms, object_write, require_object},
    object_payload, properties, required_string, strings_argument, usize_argument, AiProvider,
    AiRequest, DomainResult,
};

pub(crate) async fn handle(
    store: &Store,
    context: &ToolContext,
    name: &str,
    arguments: &Value,
) -> DomainResult {
    if name != "find_skills" {
        return Err(ToolCallError::new(format!(
            "skill domain does not own {name}"
        )));
    }
    let query = required_string(arguments, "query")?;
    let limit = usize_argument(arguments, "limit", 5).clamp(1, 20);
    let skills = store
        .query_objects(ObjectQuery {
            space_id: context.space_id.clone(),
            object_types: vec!["Skill".to_string()],
            labels: vec![],
            text: None,
            limit: 200,
            offset: 0,
        })
        .await
        .map_err(store_error)?;
    let mut matches = skills
        .into_iter()
        .filter_map(|skill| {
            let value = properties(&skill.canonical);
            let searchable = ["name", "title", "description", "purpose", "triggers"]
                .into_iter()
                .filter_map(|field| value.get(field))
                .map(Value::to_string)
                .collect::<Vec<_>>()
                .join(" ");
            if !contains_terms(&searchable, query) {
                return None;
            }
            let score = query
                .split_whitespace()
                .filter(|term| searchable.to_lowercase().contains(&term.to_lowercase()))
                .count();
            Some((score, skill.edge_id.clone(), object_payload(&skill)))
        })
        .collect::<Vec<_>>();
    matches.sort_by(|left, right| right.0.cmp(&left.0).then_with(|| left.1.cmp(&right.1)));
    Ok(json!({
        "matches": matches.into_iter().take(limit).map(|(_, _, value)| value).collect::<Vec<_>>()
    }))
}

pub(crate) async fn mutate(
    store: &Store,
    ai: &dyn AiProvider,
    context: &ToolContext,
    name: &str,
    arguments: &Value,
) -> DomainResult {
    match name {
        "create_skill" => create_skill(store, ai, context, arguments).await,
        "report_skill_outcome" => skill_feedback(store, context, name, "outcome", arguments).await,
        "suggest_skill_check" => skill_feedback(store, context, name, "check", arguments).await,
        "propose_skill_improvement" => {
            skill_feedback(store, context, name, "improvement", arguments).await
        }
        _ => Err(ToolCallError::new(format!(
            "skill mutation domain does not own {name}"
        ))),
    }
}

async fn create_skill(
    store: &Store,
    ai: &dyn AiProvider,
    context: &ToolContext,
    arguments: &Value,
) -> DomainResult {
    let name = required_string(arguments, "name")?;
    let purpose = required_string(arguments, "purpose")?;
    let skill_id = intent_id(context, "create_skill", "skill");
    let now = now_unix_ms();
    let pending_skill = json!({
        "description": purpose,
        "id": skill_id,
        "lifecycle_state": "pending",
        "memory_ids": strings_argument(arguments, "memory_ids"),
        "name": name,
        "purpose": purpose,
        "source_ids": strings_argument(arguments, "source_ids"),
        "thread_ids": strings_argument(arguments, "thread_ids"),
        "type": "Skill",
        "version": 1
    });
    let accepted = commit(
        store,
        context,
        "create_skill",
        arguments,
        skill_id.clone(),
        json!({"skill_id": skill_id, "status": "pending"}),
        OperationState::Pending,
        vec![MutationEffect::PutObject(object_write(
            &skill_id,
            "Skill",
            pending_skill.clone(),
            vec![],
            Some(now),
            None,
        ))],
        None,
    )
    .await?;
    let operation_id = accepted["operation_id"]
        .as_str()
        .ok_or_else(|| ToolCallError::new("create_skill operation id is missing"))?
        .to_string();
    let inference = ai
        .infer(AiRequest {
            operation: "create_skill".to_string(),
            instruction: "Create a concise Markdown skill procedure. Return JSON with content."
                .to_string(),
            input: json!({"name": name, "purpose": purpose}),
            max_output_tokens: 2_048,
        })
        .await;
    let inference = inference.and_then(|output| {
        output
            .get("content")
            .and_then(Value::as_str)
            .filter(|content| !content.trim().is_empty())
            .map(str::to_string)
            .ok_or_else(|| super::AiError::Malformed("missing non-empty skill content".to_string()))
    });
    match inference {
        Ok(content) => {
            let mut completed_skill = pending_skill;
            completed_skill["lifecycle_state"] = json!("completed");
            let result = json!({
                "operation_id": operation_id,
                "provider": "edge",
                "skill_id": skill_id,
                "status": "completed"
            });
            store
                .transition_operation(OperationTransition {
                    operation_id: operation_id.clone(),
                    expected_state: OperationState::Pending,
                    next_state: OperationState::Completed,
                    result: Some(result.clone()),
                    error: None,
                    checkpoint: Some(json!({"provider": "edge", "phase": "compiled"})),
                    effects: vec![
                        MutationEffect::PutObject(object_write(
                            &skill_id,
                            "Skill",
                            completed_skill,
                            vec![],
                            Some(now),
                            None,
                        )),
                        MutationEffect::PutObject(object_write(
                            new_id("skill_file"),
                            "SkillFile",
                            json!({
                                "content": content,
                                "path": format!("skills/{skill_id}/SKILL.md"),
                                "skill_id": skill_id,
                                "type": "SkillFile"
                            }),
                            vec![],
                            Some(now),
                            None,
                        )),
                    ],
                    now_unix_ms: now_unix_ms(),
                })
                .await
                .map_err(store_error)?;
            Ok(inherit_local_metadata(&accepted, result))
        }
        Err(error) => {
            let mut failed_skill = pending_skill;
            failed_skill["lifecycle_state"] = json!("failed");
            let result = json!({
                "error": error.to_string(),
                "operation_id": operation_id,
                "skill_id": skill_id,
                "status": "failed"
            });
            store
                .transition_operation(OperationTransition {
                    operation_id,
                    expected_state: OperationState::Pending,
                    next_state: OperationState::Failed,
                    result: Some(result.clone()),
                    error: Some(json!({"class": "dependency", "message": error.to_string()})),
                    checkpoint: Some(json!({"provider": "edge", "phase": "failed"})),
                    effects: vec![MutationEffect::PutObject(object_write(
                        &skill_id,
                        "Skill",
                        failed_skill,
                        vec![],
                        Some(now),
                        None,
                    ))],
                    now_unix_ms: now_unix_ms(),
                })
                .await
                .map_err(store_error)?;
            Ok(inherit_local_metadata(&accepted, result))
        }
    }
}

async fn skill_feedback(
    store: &Store,
    context: &ToolContext,
    operation: &str,
    feedback_type: &str,
    arguments: &Value,
) -> DomainResult {
    let skill_id = required_string(arguments, "skill_id")?;
    let skill = require_object(store, context, skill_id, "Skill").await?;
    let feedback_id = new_id("skill_feedback");
    commit(
        store,
        context,
        operation,
        arguments,
        skill.edge_id,
        json!({"feedback_id": feedback_id, "skill_id": skill_id, "status": "completed"}),
        OperationState::Completed,
        vec![MutationEffect::PutObject(object_write(
            feedback_id,
            "SkillFeedback",
            json!({
                "feedback_type": feedback_type,
                "payload": arguments,
                "skill_id": skill_id,
                "type": "SkillFeedback"
            }),
            vec![],
            Some(now_unix_ms()),
            None,
        ))],
        None,
    )
    .await
}

pub(crate) async fn read_path(store: &Store, context: &ToolContext, path: &str) -> DomainResult {
    let skill_ref = path
        .strip_prefix("/skills/")
        .and_then(|value| value.strip_suffix("/SKILL.md"))
        .ok_or_else(|| ToolCallError::new("skill path must end in /SKILL.md"))?;
    let skill = store
        .read_object(&context.space_id, skill_ref)
        .await
        .map_err(store_error)?;
    let files = store
        .query_objects(ObjectQuery {
            space_id: context.space_id.clone(),
            object_types: vec!["SkillFile".to_string()],
            labels: vec![],
            text: Some(skill_ref.to_string()),
            limit: 50,
            offset: 0,
        })
        .await
        .map_err(store_error)?;
    let content = files.iter().find_map(|file| {
        let value = properties(&file.canonical);
        let file_path = value.get("path").and_then(Value::as_str)?;
        if file_path.ends_with("/SKILL.md") {
            value.get("content").and_then(Value::as_str)
        } else {
            None
        }
    });
    match (skill, content) {
        (_, Some(content)) => Ok(json!({"path": path, "content": content})),
        (Some(skill), None) => Ok(json!({
            "path": path,
            "content": format!(
                "# {}\n\n{}\n",
                properties(&skill.canonical)
                    .get("name")
                    .and_then(Value::as_str)
                    .unwrap_or(skill.public_id()),
                properties(&skill.canonical)
                    .get("description")
                    .and_then(Value::as_str)
                    .unwrap_or_default()
            )
        })),
        (None, None) => Ok(super::tool_error(format!("Skill not found: {skill_ref}"))),
    }
}

fn store_error(error: impl ToString) -> ToolCallError {
    ToolCallError::new(error.to_string())
}
