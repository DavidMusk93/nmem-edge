//! Current owner API validation, independent of local domain implementations.
use std::collections::{BTreeMap, BTreeSet};

use serde_json::Value;

use crate::contract::OWNER_TOOLS_FIXTURE;
use crate::mcp::{ToolCallError, ToolContext};
use crate::sync::compatibility::incompatible_tools;

use super::registry::{validate_context, validate_schema};
use super::{working_memory, ToolRegistry};

pub(super) struct OwnerContract {
    manifest: Value,
    definitions: BTreeMap<String, Value>,
}

impl OwnerContract {
    pub(super) fn new() -> Result<Self, ToolCallError> {
        let manifest: Value = serde_json::from_slice(OWNER_TOOLS_FIXTURE)
            .map_err(|error| ToolCallError::new(format!("invalid owner fixture: {error}")))?;
        // Normalization checks names and uniqueness before indexing.
        incompatible_tools(&manifest, &manifest)
            .map_err(|error| ToolCallError::new(format!("invalid owner contract: {error}")))?;
        let definitions = manifest["tools"]
            .as_array()
            .ok_or_else(|| ToolCallError::new("owner fixture has no tools"))?
            .iter()
            .map(|tool| {
                let name = tool["name"]
                    .as_str()
                    .ok_or_else(|| ToolCallError::new("owner tool has no name"))?;
                if !tool["inputSchema"].is_object()
                    || !tool["annotations"]["readOnlyHint"].is_boolean()
                {
                    return Err(ToolCallError::new(format!(
                        "owner tool {name} has no schema or read policy"
                    )));
                }
                Ok((name.to_owned(), tool.clone()))
            })
            .collect::<Result<_, ToolCallError>>()?;
        Ok(Self {
            manifest,
            definitions,
        })
    }

    pub(super) fn blocked_tools(&self, actual: &Value) -> Result<BTreeSet<String>, ToolCallError> {
        incompatible_tools(&self.manifest, actual)
            .map_err(|error| ToolCallError::new(format!("invalid owner contract: {error}")))
    }

    pub(super) fn validate_call(
        &self,
        local: &ToolRegistry,
        context: &ToolContext,
        name: &str,
        arguments: &Value,
    ) -> Result<bool, ToolCallError> {
        let definition = self
            .definitions
            .get(name)
            .ok_or_else(|| ToolCallError::new(format!("unknown tool {name}")))?;
        validate_schema(&definition["inputSchema"], arguments, "arguments")?;
        validate_context(context, arguments)?;
        let action = (name == "mem_fs")
            .then(|| working_memory::mem_fs_action(arguments))
            .transpose()?;
        Ok(definition["annotations"]["readOnlyHint"] == true
            || action.is_some_and(|action| local.mem_fs_read_actions().contains(action)))
    }

    pub(super) fn accepts_space(&self, name: &str) -> bool {
        self.definitions
            .get(name)
            .is_some_and(|tool| tool["inputSchema"]["properties"].get("space_id").is_some())
    }
}
