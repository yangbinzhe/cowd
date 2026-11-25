use std::{
    fs,
    path::{Component, Path},
};

use runtime::{
    classify_intent, plan_context_fanout, tool_execution_profile, ApprovalConfig, ConfigLoader,
    JsonValue, RuntimeConfig, ToolSafetyCategory,
};
use serde::Serialize;
use tools::{
    checkpoint::{
        checkpoint_create_in, checkpoint_diff_in, checkpoint_list_in, checkpoint_restore_in,
        CheckpointCreateInput, CheckpointDiffInput, CheckpointRestoreInput,
    },
    ToolDefinition, ToolHost,
};

use super::SystemService;

#[derive(Debug, Clone, Serialize)]
pub(crate) struct ToolOperationReceipt {
    pub(crate) request_id: String,
    pub(crate) tool_name: String,
    pub(crate) mode: String,
    pub(crate) risk: String,
    pub(crate) status: String,
    pub(crate) changed_refs: Vec<String>,
    pub(crate) audit_ref: String,
    pub(crate) data: serde_json::Value,
    pub(crate) warnings: Vec<String>,
    pub(crate) next_actions: Vec<String>,
}

impl SystemService {
    pub(crate) fn tool_catalog(
        &self,
        host: &ToolHost,
        tools: Vec<ToolDefinition>,
    ) -> serde_json::Value {
        let lease = host.pin_snapshot();
        let rows: Vec<serde_json::Value> = tools
            .iter()
            .map(|tool| {
                let profile = tool_execution_profile(&tool.name);
                let effect = lease.describe_effect(&tool.name, &serde_json::json!({}));
                let safety_category = ToolSafetyCategory::from_effect(&effect);
                serde_json::json!({
                    "name": tool.name,
                    "description": tool.description,
                    "enabled": true,
                    "safety_category": safety_category,
                    "cache_policy": profile.cache_policy,
                    "prepared_readonly_supported": profile.prepared_readonly_supported,
                    "max_concurrency": profile.max_concurrency,
                    "timeout_secs": profile.timeout_secs,
                    "managed_tags": managed_tool_tags(&tool.name),
                })
            })
            .collect();
        serde_json::json!({ "tools": rows, "count": rows.len() })
    }

    pub(crate) fn is_prepared_readonly_tool(&self, host: &ToolHost, tool_name: &str) -> bool {
        let profile = tool_execution_profile(tool_name);
        ToolSafetyCategory::from_effect(
            &host
                .pin_snapshot()
                .describe_effect(tool_name, &serde_json::json!({})),
        ) == ToolSafetyCategory::ReadOnly
            && profile.prepared_readonly_supported
    }

    pub(crate) fn execute_tool_receipt(
        &self,
        host: &ToolHost,
        workspace_root: &Path,
        tool_name: &str,
        input: serde_json::Value,
        mode: impl Into<String>,
        risk: impl Into<String>,
    ) -> Result<ToolOperationReceipt, String> {
        let mode = mode.into();
        let risk = risk.into();
        let output = self.execute_tool_with_workspace(host, workspace_root, tool_name, input)?;
        let data = serde_json::from_str::<serde_json::Value>(&output)
            .unwrap_or_else(|_| serde_json::json!({ "text": output }));
        let changed_refs = changed_refs_for_tool(tool_name, &data);
        let status = if data.get("error").is_some() {
            "failed"
        } else {
            "ok"
        };
        Ok(ToolOperationReceipt {
            request_id: format!("tool-op-{}", chrono::Utc::now().timestamp_millis()),
            tool_name: tool_name.to_string(),
            mode,
            risk,
            status: status.to_string(),
            changed_refs,
            audit_ref: format!(
                "tool://{tool_name}/{}",
                chrono::Utc::now().timestamp_millis()
            ),
            warnings: warnings_for_tool(tool_name, &data),
            next_actions: next_actions_for_tool(tool_name, &data),
            data,
        })
    }

    pub(crate) fn tool_cache_receipt(&self, host: &ToolHost) -> ToolOperationReceipt {
        let data = serde_json::to_value(host.cache_stats()).unwrap_or_else(|_| {
            serde_json::json!({
                "hits": 0,
                "misses": 0,
                "invalidations": 0,
                "entries": 0,
                "epoch": 0,
                "scopeEpochs": 0
            })
        });
        ToolOperationReceipt {
            request_id: format!("tool-op-{}", chrono::Utc::now().timestamp_millis()),
            tool_name: "tool_cache_stats".to_string(),
            mode: "stats".to_string(),
            risk: "low".to_string(),
            status: "ok".to_string(),
            changed_refs: Vec::new(),
            audit_ref: format!(
                "tool://tool_cache_stats/{}",
                chrono::Utc::now().timestamp_millis()
            ),
            data,
            warnings: Vec::new(),
            next_actions: Vec::new(),
        }
    }

    pub(crate) fn intent_plan(
        &self,
        prompt: &str,
        selected_tools: Vec<String>,
    ) -> serde_json::Value {
        let plan = classify_intent(prompt);
        serde_json::json!({
            "kind": "tool.intent_plan",
            "status": "ok",
            "intent": plan.intent,
            "recommended_tools": plan.recommended_tools,
            "selected_tools": selected_tools,
            "reason": plan.reason,
            "batch_ready": plan.recommended_tools.iter().any(|tool| tool == "tool_orchestrate"),
        })
    }

    pub(crate) fn context_fanout_plan(&self, prompt: &str) -> serde_json::Value {
        let plan = plan_context_fanout(prompt);
        serde_json::json!({
            "kind": "tool.context_fanout_plan",
            "status": "ok",
            "intent": plan.intent,
            "calls": plan.calls,
            "reason": plan.reason,
            // The planner emits concrete read-only calls (workspace_snapshot,
            // glob_search, grep_search) and never a `tool_orchestrate` call, so
            // the old predicate was always false. A plan that produced two or
            // more such calls is exactly the batchable case this flag reports.
            "batch_ready": plan.calls.len() > 1,
        })
    }

    pub(crate) fn runtime_config(
        &self,
        workspace_root: &Path,
        config_home: &Path,
    ) -> Result<RuntimeConfig, String> {
        ConfigLoader::new(workspace_root, config_home)
            .load()
            .map_err(|error| error.to_string())
    }

    pub(crate) fn runtime_config_json(
        &self,
        workspace_root: &Path,
        config_home: &Path,
    ) -> Result<serde_json::Value, String> {
        let runtime_config = self.runtime_config(workspace_root, config_home)?;
        Ok(json_value_to_serde(&runtime_config.as_json()))
    }

    pub(crate) fn redacted_runtime_config_json(
        &self,
        workspace_root: &Path,
        config_home: &Path,
    ) -> Result<serde_json::Value, String> {
        let runtime_config = self.runtime_config(workspace_root, config_home)?;
        Ok(json_value_to_serde(&runtime_config.redacted_json()))
    }

    pub(crate) fn redact_config_json(&self, value: serde_json::Value) -> serde_json::Value {
        runtime::redact_serde_json(value)
    }

    fn execute_tool_with_workspace(
        &self,
        host: &ToolHost,
        workspace_root: &Path,
        tool_name: &str,
        input: serde_json::Value,
    ) -> Result<String, String> {
        let lease = host.pin_snapshot();
        let host_workspace = lease
            .workspace_root()
            .canonicalize()
            .map_err(|error| format!("ToolHost workspace is unavailable: {error}"))?;
        let requested_workspace = workspace_root
            .canonicalize()
            .map_err(|error| format!("requested tool workspace is unavailable: {error}"))?;
        if host_workspace != requested_workspace {
            return Err(format!(
                "tool workspace mismatch: ToolHost owns `{}`, request selected `{}`",
                host_workspace.display(),
                requested_workspace.display()
            ));
        }
        match tool_name {
            "checkpoint" => {
                // The merged checkpoint tool carries its operation in `action`.
                let action = input
                    .get("action")
                    .and_then(serde_json::Value::as_str)
                    .unwrap_or_default();
                match action {
                    "create" => {
                        let input = serde_json::from_value::<CheckpointCreateInput>(input)
                            .map_err(|error| error.to_string())?;
                        serde_json::to_string_pretty(
                            &checkpoint_create_in(workspace_root, input)
                                .map_err(|error| error.to_string())?,
                        )
                        .map_err(|error| error.to_string())
                    }
                    "list" => serde_json::to_string_pretty(
                        &checkpoint_list_in(workspace_root).map_err(|error| error.to_string())?,
                    )
                    .map_err(|error| error.to_string()),
                    "diff" => {
                        let input = serde_json::from_value::<CheckpointDiffInput>(input)
                            .map_err(|error| error.to_string())?;
                        serde_json::to_string_pretty(
                            &checkpoint_diff_in(workspace_root, input)
                                .map_err(|error| error.to_string())?,
                        )
                        .map_err(|error| error.to_string())
                    }
                    "restore" => {
                        let input = serde_json::from_value::<CheckpointRestoreInput>(input)
                            .map_err(|error| error.to_string())?;
                        let output = serde_json::to_string_pretty(
                            &checkpoint_restore_in(workspace_root, input)
                                .map_err(|error| error.to_string())?,
                        )
                        .map_err(|error| error.to_string())?;
                        Ok(output)
                    }
                    other => Err(format!(
                        "checkpoint action must be create|list|diff|restore, got {other:?}"
                    )),
                }
            }
            _ => {
                let effect = lease.describe_effect(tool_name, &input);
                let request_id = format!("system-api:{tool_name}");
                let permission_ceiling = match effect.required_permission {
                    harness_contract::tool::ToolPermissionMode::ReadOnly => {
                        runtime::PermissionMode::ReadOnly
                    }
                    harness_contract::tool::ToolPermissionMode::WorkspaceWrite => {
                        runtime::PermissionMode::WorkspaceWrite
                    }
                    harness_contract::tool::ToolPermissionMode::DangerFullAccess => {
                        runtime::PermissionMode::DangerFullAccess
                    }
                };
                let permission_policy = runtime::PermissionPolicy::new(permission_ceiling);
                let evaluated = self.authorization_negotiator.assess_effective(
                    &permission_policy,
                    &runtime::AuthorizationRequest {
                        principal_id: "gateway:system-api".to_string(),
                        capability: effect.tool_id.clone(),
                        input: input.to_string(),
                        idempotency_key: request_id.clone(),
                        effect: effect.clone(),
                        parent_ceiling: permission_ceiling,
                        parent_lease_id: Some("gateway:system-api".to_string()),
                        policy_revision: 1,
                        recovery_scope: request_id.clone(),
                        context: runtime::PermissionContext::default(),
                        safe_alternatives: Vec::new(),
                    },
                );
                let assessment = evaluated.assessment;
                let authorization_lease = assessment.lease.clone().ok_or_else(|| {
                    serde_json::to_string(&assessment).unwrap_or_else(|_| {
                        "system API capability authorization failed".to_string()
                    })
                })?;
                let decision = runtime::ToolPolicy
                    .authorize(
                        &evaluated.effective,
                        &assessment,
                        request_id,
                        authorization_lease,
                        300,
                    )
                    .map_err(|error| error.to_string())?;
                lease
                    .execute(&decision.authorization, tool_name, &input)
                    .map_err(|error| error.to_string())
            }
        }
    }

    pub(crate) fn validate_tool_input_paths(
        &self,
        workspace_root: &Path,
        value: &serde_json::Value,
    ) -> Result<(), String> {
        validate_value_paths(workspace_root, value)
    }

    pub(crate) fn validate_tool_edits(
        &self,
        workspace_root: &Path,
        edits: &[serde_json::Value],
    ) -> Result<(), String> {
        for edit in edits {
            let Some(path) = edit.get("path").and_then(serde_json::Value::as_str) else {
                return Err("edit path is required".to_string());
            };
            validate_workspace_relative_path(workspace_root, path)?;
        }
        Ok(())
    }

    pub(crate) fn update_config_model(
        &self,
        config_home: &Path,
        model: &str,
    ) -> Result<String, String> {
        let path = config_home.join("config.yaml");
        fs::create_dir_all(config_home).map_err(|error| error.to_string())?;
        let mut value = if path.exists() {
            let raw = fs::read_to_string(&path).map_err(|error| error.to_string())?;
            serde_yaml::from_str::<serde_yaml::Value>(&raw).map_err(|error| error.to_string())?
        } else {
            serde_yaml::Value::Mapping(Default::default())
        };
        let mapping = value
            .as_mapping_mut()
            .ok_or_else(|| "config root must be a mapping before it can be updated".to_string())?;
        mapping.insert(
            serde_yaml::Value::String("model".to_string()),
            serde_yaml::Value::String(model.to_string()),
        );
        let rendered = serde_yaml::to_string(&value).map_err(|error| error.to_string())?;
        fs::write(&path, rendered).map_err(|error| error.to_string())?;
        Ok(path.display().to_string())
    }

    pub(crate) fn update_approval_config(
        &self,
        config_home: &Path,
        approval: &ApprovalConfig,
    ) -> Result<String, String> {
        let path = config_home.join("config.yaml");
        fs::create_dir_all(config_home).map_err(|error| error.to_string())?;
        let mut value = if path.exists() {
            let raw = fs::read_to_string(&path).map_err(|error| error.to_string())?;
            serde_yaml::from_str::<serde_yaml::Value>(&raw).map_err(|error| error.to_string())?
        } else {
            serde_yaml::Value::Mapping(Default::default())
        };
        let mapping = value
            .as_mapping_mut()
            .ok_or_else(|| "config root must be a mapping before it can be updated".to_string())?;
        let approval_value = serde_yaml::to_value(approval).map_err(|error| error.to_string())?;
        mapping.insert(
            serde_yaml::Value::String("approval".to_string()),
            approval_value,
        );
        let rendered = serde_yaml::to_string(&value).map_err(|error| error.to_string())?;
        let temporary = path.with_extension("yaml.tmp");
        fs::write(&temporary, rendered).map_err(|error| error.to_string())?;
        fs::rename(&temporary, &path).map_err(|error| error.to_string())?;
        Ok(path.display().to_string())
    }

    pub(crate) fn command_history(&self, config_home: &Path) -> Vec<serde_json::Value> {
        let path = config_home.join("command_history.jsonl");
        fs::read_to_string(path)
            .ok()
            .map(|raw| {
                raw.lines()
                    .filter_map(|line| serde_json::from_str::<serde_json::Value>(line).ok())
                    .collect::<Vec<_>>()
            })
            .unwrap_or_default()
    }

    pub(crate) fn append_command_history(&self, config_home: &Path, receipt: &serde_json::Value) {
        if fs::create_dir_all(config_home).is_err() {
            return;
        }
        let path = config_home.join("command_history.jsonl");
        let Ok(line) = serde_json::to_string(receipt) else {
            return;
        };
        let mut options = fs::OpenOptions::new();
        let _ = options
            .create(true)
            .append(true)
            .open(path)
            .and_then(|mut file| {
                use std::io::Write;
                writeln!(file, "{line}")
            });
    }
}

fn managed_tool_tags(tool_name: &str) -> Vec<&'static str> {
    let normalized = normalize_tool_name(tool_name);
    let mut tags = Vec::new();
    if matches!(
        normalized.as_str(),
        "edit" | "edit" | "edit" | "edit"
    ) {
        tags.push("mutation");
    }
    if normalized.starts_with("checkpoint_") {
        tags.push("checkpoint");
    }
    if normalized == "tool_orchestrate" {
        tags.push("batch");
    }
    if normalized == "tool_cache_stats" {
        tags.push("cache");
    }
    if tool_execution_profile(&normalized).prepared_readonly_supported {
        tags.push("prepared");
    }
    tags
}

fn normalize_tool_name(name: &str) -> String {
    name.trim().replace('-', "_").to_ascii_lowercase()
}

fn changed_refs_for_tool(tool_name: &str, data: &serde_json::Value) -> Vec<String> {
    match tool_name {
        "edit" => data
            .get("applied")
            .and_then(serde_json::Value::as_array)
            .into_iter()
            .flatten()
            .filter_map(|item| item.get("path").and_then(serde_json::Value::as_str))
            .map(|path| format!("file:{path}"))
            .collect(),
        "checkpoint" => data
            .get("id")
            .and_then(serde_json::Value::as_str)
            .map(|id| vec![format!("checkpoint:{id}")])
            .unwrap_or_default(),
        _ => Vec::new(),
    }
}

fn warnings_for_tool(tool_name: &str, data: &serde_json::Value) -> Vec<String> {
    let mut warnings = Vec::new();

    if data
        .get("conflictCount")
        .and_then(serde_json::Value::as_u64)
        .unwrap_or_default()
        > 0
    {
        warnings.push("mutation preview contains conflicts".to_string());
    }
    warnings
}

fn next_actions_for_tool(tool_name: &str, data: &serde_json::Value) -> Vec<String> {
    match tool_name {
        "edit" => {
            if data
                .get("conflictCount")
                .and_then(serde_json::Value::as_u64)
                .unwrap_or_default()
                == 0
            {
                vec!["Apply transaction with expected hashes".to_string()]
            } else {
                vec!["Resolve conflicts before applying".to_string()]
            }
        }
        "checkpoint" => vec!["Use checkpoint(action=diff) before restore".to_string()],
        _ => Vec::new(),
    }
}

fn json_value_to_serde(value: &JsonValue) -> serde_json::Value {
    match value {
        JsonValue::Null => serde_json::Value::Null,
        JsonValue::Bool(value) => serde_json::Value::Bool(*value),
        JsonValue::Number(value) => serde_json::Value::Number((*value).into()),
        JsonValue::String(value) => serde_json::Value::String(value.clone()),
        JsonValue::Array(values) => {
            serde_json::Value::Array(values.iter().map(json_value_to_serde).collect())
        }
        JsonValue::Object(entries) => serde_json::Value::Object(
            entries
                .iter()
                .map(|(key, value)| (key.clone(), json_value_to_serde(value)))
                .collect(),
        ),
    }
}

fn validate_value_paths(workspace_root: &Path, value: &serde_json::Value) -> Result<(), String> {
    match value {
        serde_json::Value::Object(map) => {
            for (key, child) in map {
                if matches!(key.as_str(), "path" | "root" | "dir") {
                    if let Some(path) = child.as_str() {
                        validate_workspace_relative_path(workspace_root, path)?;
                    }
                }
                validate_value_paths(workspace_root, child)?;
            }
        }
        serde_json::Value::Array(items) => {
            for child in items {
                validate_value_paths(workspace_root, child)?;
            }
        }
        _ => {}
    }
    Ok(())
}

fn validate_workspace_relative_path(workspace_root: &Path, raw_path: &str) -> Result<(), String> {
    let path = Path::new(raw_path);
    if path.is_absolute() {
        return Err("absolute paths are not allowed for tool operations".to_string());
    }
    if path.components().any(|component| {
        matches!(
            component,
            Component::ParentDir | Component::Prefix(_) | Component::RootDir
        )
    }) {
        return Err("tool path escapes workspace root".to_string());
    }
    let canonical_root = workspace_root
        .canonicalize()
        .map_err(|error| format!("workspace root is unavailable: {error}"))?;
    let candidate = canonical_root.join(path);
    let resolved = if candidate.exists() {
        candidate
            .canonicalize()
            .map_err(|error| format!("tool path is unavailable: {error}"))?
    } else {
        let parent = candidate
            .parent()
            .ok_or_else(|| "tool path parent is unavailable".to_string())?;
        let resolved_parent = parent
            .canonicalize()
            .map_err(|error| format!("tool path parent is unavailable: {error}"))?;
        if let Some(file_name) = candidate.file_name() {
            resolved_parent.join(file_name)
        } else {
            resolved_parent
        }
    };
    if !resolved.starts_with(&canonical_root) {
        return Err("tool path escapes workspace root".to_string());
    }
    Ok(())
}
