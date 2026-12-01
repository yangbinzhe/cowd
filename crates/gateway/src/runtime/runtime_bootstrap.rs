use std::path::{Path, PathBuf};

use plugins::{PluginHooks, PluginManager, PluginManagerConfig, PluginRegistry};
use runtime::{ConfigLoader, McpServerManager};
use serde_json::json;
use tools::{permissions::PermissionMode as ToolPermissionMode, RuntimeToolDefinition};

use harness_contract::tool::ToolEffectResolverSpec;

pub(crate) type GatewayToolRegistry = tools::ToolCatalog;

pub(crate) struct RuntimeBootstrapState {
    pub(crate) feature_config: runtime::RuntimeFeatureConfig,
    pub(crate) tool_registry: GatewayToolRegistry,
    pub(crate) plugin_registry: PluginRegistry,
}

#[derive(Clone)]
pub(crate) struct RuntimeSessionBootstrapSnapshot {
    pub(crate) feature_config: runtime::RuntimeFeatureConfig,
    pub(crate) tool_registry: GatewayToolRegistry,
    pub(crate) plugin_registry: PluginRegistry,
}

impl RuntimeSessionBootstrapSnapshot {
    #[must_use]
    pub(crate) fn model_context_window(&self, model: &str) -> u32 {
        runtime::model_context_window_with_overrides(
            model,
            Some(self.feature_config.model_context_windows()),
        )
    }
}

impl RuntimeBootstrapState {
    #[must_use]
    pub(crate) fn session_snapshot(&self) -> RuntimeSessionBootstrapSnapshot {
        RuntimeSessionBootstrapSnapshot {
            feature_config: self.feature_config.clone(),
            tool_registry: self.tool_registry.clone(),
            plugin_registry: self.plugin_registry.clone(),
        }
    }
}

pub(crate) fn assemble_runtime_state() -> Result<RuntimeBootstrapState, Box<dyn std::error::Error>>
{
    let cwd = std::env::current_dir()?;
    let loader = ConfigLoader::default_for(&cwd);
    let runtime_config = loader.load()?;
    assemble_runtime_state_with_loader(&cwd, &loader, &runtime_config)
}

pub(crate) fn assemble_runtime_state_with_loader(
    cwd: &Path,
    loader: &ConfigLoader,
    runtime_config: &runtime::RuntimeConfig,
) -> Result<RuntimeBootstrapState, Box<dyn std::error::Error>> {
    let plugin_manager = build_plugin_manager(cwd, loader, runtime_config);
    let plugin_registry = plugin_manager.plugin_registry()?;
    let plugin_hook_config =
        runtime_hook_config_from_plugin_hooks(plugin_registry.aggregated_hooks()?);
    let feature_config = runtime_config
        .feature_config()
        .clone()
        .with_hooks(runtime_config.hooks().merged(&plugin_hook_config));
    let mut tool_registry =
        GatewayToolRegistry::with_plugin_tools(plugin_registry.aggregated_tools()?)?
            .with_runtime_tools(runtime_capability_tool_definitions())?;
    // A dispatcher whose backend is absent is not an action: it is a trap.
    // run42's root called `mcp` twice, got `scope assessment unresolved network
    // effect`, and the turn ended failed before publishing a single Task.
    if runtime_config.mcp().servers().is_empty() {
        tool_registry.hide_model_exposed("mcp");
    }
    Ok(RuntimeBootstrapState {
        feature_config,
        tool_registry,
        plugin_registry,
    })
}

pub(crate) fn load_tool_registry_for_current_dir() -> Result<GatewayToolRegistry, String> {
    let cwd = std::env::current_dir().map_err(|error| error.to_string())?;
    let loader = ConfigLoader::default_for(&cwd);
    let runtime_config = loader.load().map_err(|error| error.to_string())?;
    let state = assemble_runtime_state_with_loader(&cwd, &loader, &runtime_config)
        .map_err(|error| error.to_string())?;
    let mcp_tools = discover_mcp_tool_definitions_once(&runtime_config)?;
    state.tool_registry.with_runtime_tools(mcp_tools)
}

pub(crate) fn build_plugin_manager(
    cwd: &Path,
    loader: &ConfigLoader,
    runtime_config: &runtime::RuntimeConfig,
) -> PluginManager {
    let plugin_settings = runtime_config.plugins();
    let mut plugin_config = PluginManagerConfig::new(loader.config_home().to_path_buf());
    plugin_config.enabled_plugins = plugin_settings.enabled_plugins().clone();
    // The loader's config home is the authoritative scope for installed-plugin
    // state. Reading the process-global default here made custom profiles and
    // test workspaces silently lose their enabled plugins.
    let state_path = loader.config_home().join("plugin-state.json");
    if let Ok(content) = std::fs::read_to_string(&state_path) {
        if !content.trim().is_empty() {
            if let Ok(val) = serde_json::from_str::<serde_json::Value>(&content) {
                if let Some(map) = val.get("enabledPlugins").and_then(|v| v.as_object()) {
                    for (key, value) in map {
                        if let Some(enabled) = value.as_bool() {
                            plugin_config.enabled_plugins.insert(key.clone(), enabled);
                        }
                    }
                }
            }
        }
    }
    plugin_config.external_dirs = plugin_settings
        .external_directories()
        .iter()
        .map(|path| resolve_plugin_path(cwd, loader.config_home(), path))
        .collect();
    plugin_config.install_root = plugin_settings
        .install_root()
        .map(|path| resolve_plugin_path(cwd, loader.config_home(), path));
    plugin_config.registry_path = plugin_settings
        .registry_path()
        .map(|path| resolve_plugin_path(cwd, loader.config_home(), path));
    plugin_config.bundled_root = plugin_settings
        .bundled_root()
        .map(|path| resolve_plugin_path(cwd, loader.config_home(), path));
    PluginManager::new(plugin_config)
}

fn resolve_plugin_path(cwd: &Path, config_home: &Path, value: &str) -> PathBuf {
    let path = PathBuf::from(value);
    if path.is_absolute() {
        path
    } else if value.starts_with('.') {
        cwd.join(path)
    } else {
        config_home.join(path)
    }
}

fn discover_mcp_tool_definitions_once(
    runtime_config: &runtime::RuntimeConfig,
) -> Result<Vec<RuntimeToolDefinition>, String> {
    let mut manager = McpServerManager::from_runtime_config(runtime_config);
    if manager.server_names().is_empty() {
        return Ok(Vec::new());
    }
    if tokio::runtime::Handle::try_current().is_ok() {
        return Err("cannot perform one-shot MCP discovery inside a Tokio runtime".to_string());
    }
    let runtime = tokio::runtime::Runtime::new().map_err(|error| error.to_string())?;
    let discovery = runtime.block_on(manager.discover_tools_best_effort());
    let mut runtime_tools = discovery
        .tools
        .iter()
        .map(mcp_runtime_tool_definition)
        .collect::<Vec<_>>();
    runtime_tools.extend(mcp_wrapper_tool_definitions());
    runtime
        .block_on(manager.shutdown())
        .map_err(|error| error.to_string())?;
    Ok(runtime_tools)
}

pub(crate) fn runtime_capability_tool_definitions() -> Vec<RuntimeToolDefinition> {
    let mut definitions = vec![
        RuntimeToolDefinition {
            name: "lark_cli_read".to_string(),
            description: Some(
                "Run an official Lark CLI read-only command with the active Cowd Feishu/Lark bot configuration. Pass argv entries after `lark-cli`; Cowd resolves a short-lived tenant token, verifies the CLI-declared risk, isolates credentials, applies timeout/output limits, and redacts secrets. Use this for interactive Lark/Feishu inspection and Base/Bitable reads selected by a lark-* Skill.".to_string(),
            ),
            input_schema: json!({
                "type": "object",
                "properties": {
                    "args": {
                        "type": "array",
                        "items": { "type": "string" },
                        "minItems": 1,
                        "maxItems": 96,
                        "description": "Official lark-cli arguments excluding the executable name, for example [\"im\", \"+chat-list\", \"--as\", \"bot\"]."
                    },
                    "brand": { "type": "string", "enum": ["auto", "feishu", "lark"] },
                    "timeout_ms": { "type": "integer", "minimum": 1000, "maximum": 180000 }
                },
                "required": ["args"],
                "additionalProperties": false
            }),
            required_permission: ToolPermissionMode::ReadOnly,
            effect_resolver: runtime_effect_resolver("runtime.external_read"),
        },
        RuntimeToolDefinition {
            name: "lark_cli_write".to_string(),
            description: Some(
                "Run an official Lark CLI mutating command with the active Cowd Feishu/Lark bot configuration. Cowd verifies the CLI-declared write risk and routes execution through the DangerFullAccess approval/effect fence; credentials remain gateway-owned and are never supplied by the model. Use only when a selected lark-* Skill requires a real create, update, delete, or send operation.".to_string(),
            ),
            input_schema: json!({
                "type": "object",
                "properties": {
                    "args": {
                        "type": "array",
                        "items": { "type": "string" },
                        "minItems": 1,
                        "maxItems": 96,
                        "description": "Official lark-cli arguments excluding the executable name."
                    },
                    "brand": { "type": "string", "enum": ["auto", "feishu", "lark"] },
                    "timeout_ms": { "type": "integer", "minimum": 1000, "maximum": 180000 }
                },
                "required": ["args"],
                "additionalProperties": false
            }),
            required_permission: ToolPermissionMode::DangerFullAccess,
            effect_resolver: runtime_effect_resolver("runtime.external_danger"),
        },
        RuntimeToolDefinition {
            name: "runtime_config_view".to_string(),
            description: Some(
                "Return a read-only, redacted view of the active model route, context window, permission mode, provider protocol, and runtime policy. Use only when configuration or provider behavior is relevant; secrets, headers, environment values, and configuration paths are never returned.".to_string(),
            ),
            input_schema: json!({
                "type": "object",
                "properties": {
                    "detail": {
                        "type": "string",
                        "enum": ["summary", "providers", "policy"],
                        "description": "Optional focused projection. Defaults to summary."
                    }
                },
                "additionalProperties": false
            }),
            required_permission: ToolPermissionMode::ReadOnly,
            effect_resolver: runtime_effect_resolver("runtime.readonly"),
        },
        RuntimeToolDefinition {
            name: "runtime_resource_capabilities".to_string(),
            description: Some(
                "Query a bounded, current capability projection for an attached resource type. Use this only after an attachment is relevant and a narrower parser, skill, plugin, MCP resource, or local command is needed. Returned names are discovery candidates, not proof that inspection succeeded.".to_string(),
            ),
            input_schema: json!({
                "type": "object",
                "properties": {
                    "resource_kind": { "type": "string", "enum": ["image", "audio", "video", "pdf", "text", "markdown", "csv", "document", "archive", "code", "binary", "unknown"] },
                    "mime": { "type": "string" },
                    "intent": { "type": "string" }
                },
                "required": ["resource_kind", "intent"],
                "additionalProperties": false
            }),
            required_permission: ToolPermissionMode::ReadOnly,
            effect_resolver: runtime_effect_resolver("runtime.readonly"),
        },
        RuntimeToolDefinition {
            name: "context_retrieve".to_string(),
            description: Some(
                "Actively retrieve focused context when the automatically assembled packet is incomplete or appears unrelated. Search the current Runtime Binding's Memory, read one authorized Memory by an id returned from search, discover the current actor's own Session catalog with a focused query, page authorized history, or read one exact message by stable id/sequence and a digest-bound block cursor. Session discovery uses a stable creation snapshot and supports cursor continuation, including searches across all authorized workspace Sessions. Artifact discovery searches authorized metadata (ID, hash, MIME), freezes the first-page record set and returns evidence_retrieve requests for raw bytes. Matrix discovery and exact reads expose only leased source snapshots and their facts. Fact discovery and exact Fact/evidence reads reuse the Runtime data lease; entry_ref/read_request identify exact content, parent_ref proves the cited evidence relation. Program discovery delegates to the same authorized state_inspect owner and supports query, entry_ref and cursor. Memory search returns a resumable lexical directory plus separate bounded hybrid recommendations on the first page. Follow returned read_request/next_request objects. Evidence references are audit locators, not MCP resources. This tool cannot mutate Memory or cross durable workspace/actor boundaries.".to_string(),
            ),
            input_schema: json!({
                "type": "object",
                "properties": {
                    "source": {
                        "type": "string",
                        "enum": ["memory", "program", "artifact", "fact", "matrix", "session_catalog", "session_history"]
                    },
                    "query": {
                        "type": "string",
                        "minLength": 1,
                        "description": "A focused semantic or full-text query. Required for memory search unless memory_id is supplied, session catalog discovery, and related_sessions search."
                    },
                    "cursor": {"type":"string", "description":"Source directory/history continuation from next_request; binds query, authorization scope and source revision."},
                    "content_cursor": {
                        "type": "string",
                        "description": "Exact-content continuation from next_request; valid with memory/memory_id or fact|matrix/entry_ref. Bound to the source content hash."
                    },
                    "parent_ref": {"type":"string", "description":"Authorized parent Fact reference returned in an evidence read_request; required for fact:evidence reads."},
                    "entry_ref": {"type":"string", "description":"Exact entry returned by Program, Fact or Matrix discovery; checked against the current Runtime binding."},
                    "memory_id": {
                        "type": "string",
                        "description": "Exact Memory UUID returned by a prior memory search. Valid only with source=memory and always rechecked against the current Runtime Memory Binding."
                    },
                    "scope": {
                        "type": "string",
                        "enum": ["current", "related_sessions", "workspace_sessions", "explicit_session"],
                        "description": "Defaults by source: memory/current, session_catalog/workspace_sessions, session_history/current. explicit_session requires session_id and passes a durable workspace/actor or SessionRelationGraph authorization check."
                    },
                    "session_id": {
                        "type": "string",
                        "description": "Explicit target returned by session_catalog. Valid only with session_history/explicit_session."
                    },
                    "limit": {
                        "type": "integer",
                        "minimum": 1,
                        "maximum": 16,
                        "default": 8
                    },
                    "before_sequence": {
                        "type": "integer",
                        "minimum": 0,
                        "description": "Read an older bounded page ending before this message sequence when query is omitted."
                    },
                    "message_digest": {"type":"string","description":"Exact message content digest from read_request/next_request; required for nonzero block_cursor and checked before every page."},
                    "message_id": {
                        "type": "string",
                        "description": "Read one exact authorized Session message by immutable stable id."
                    },
                    "sequence": {
                        "type": "integer",
                        "minimum": 0,
                        "description": "Read one exact authorized Session message by sequence when message_id is unavailable."
                    },
                    "block_cursor": {
                        "type": "integer",
                        "minimum": 0,
                        "description": "First content block to return for exact message retrieval."
                    },
                    "block_limit": {
                        "type": "integer",
                        "minimum": 1,
                        "maximum": 128,
                        "default": 16,
                        "description": "Maximum content blocks in one exact message page."
                    }
                },
                "required": ["source"],
                "additionalProperties": false
            }),
            required_permission: ToolPermissionMode::ReadOnly,
            effect_resolver: runtime_effect_resolver("runtime.readonly"),
        },
        RuntimeToolDefinition {
            name: "runtime_capabilities".to_string(),
            description: Some(
                "Return Cowd runtime capability guidance, execution patterns, evidence planning, batch/parallel tool advice, and orchestration suggestions for the current task.".to_string(),
            ),
            input_schema: json!({
                "type": "object",
                "properties": {
                    "intent": { "type": "string" },
                    "surface": { "type": "string" },
                    "profile": { "type": "string" },
                    "detail": {
                        "type": "string",
                        "enum": ["summary", "execution_patterns", "agent_catalog", "orchestration_options", "runtime_action_contract", "capability_catalog", "budget_controls", "policy_gates"]
                    }
                },
                "required": ["intent"],
                "additionalProperties": false
            }),
            required_permission: ToolPermissionMode::ReadOnly,
            effect_resolver: runtime_effect_resolver("runtime.readonly"),
        },
        RuntimeToolDefinition {
            name: "evidence_retrieve".to_string(),
            description: Some(
                "Read tool:// evidence, artifact:// content, or a current approval:v1: external decision. A decision records approval scope, not Objective completion. Follow next_request for complete sequential reading. encoding=utf8 returns original text; encoding=base64 returns lossless binary chunks to concatenate and decode. A query filters text chunks and is not valid for binary content. Copy returned references exactly, do not reconstruct them from IDs. Shape: `evidence_ref` is the only required field; `query` filters text and is invalid for binary. This is not read_ref: a bare canonical `scheme://target` reference without `evidence_ref` is rejected before dispatch.".to_string(),
            ),
            input_schema: json!({
                "type": "object",
                "properties": {
                    "evidence_ref": { "type": "string", "description": "tool:// evidence, artifact:// content, or approval:v1: external decision reference" },
                    "query": { "type": "string", "description": "Optional case-insensitive term filter; omit for full sequential reading" },
                    "cursor": { "type": "string", "description": "Opaque continuation returned in next_request, bound to the source hash and query" },
                    "limit": { "type": "integer", "minimum": 1, "maximum": 16 }
                },
                "required": ["evidence_ref"],
                "additionalProperties": false
            }),
            required_permission: ToolPermissionMode::ReadOnly,
            effect_resolver: runtime_effect_resolver("runtime.readonly"),
        },
        RuntimeToolDefinition {
            name: "read_ref".to_string(),
            description: Some(
                "Read any Runtime fact through one canonical reference. Schemes: program://, task://, team://, agent://, topic://, issue://, criterion://, obligation://, review:// read Program directory entries; node://<graph_id>/<node_id> reads one execution-graph node (status, result, evidence refs, and its input/output edges); tool:// reads a tool receipt (the short call id is enough, the content hash is optional); artifact:// reads durable content; session://, fact://, matrix://, memory:// read authorized history and leased knowledge. Prefer this over context_retrieve, evidence_retrieve, and state_inspect. Workspace file bytes still use read_file/glob_search/grep_search. A delegated agent may replay only `tool://` receipts and `artifact://` selectors here; Program directory entries (task/team/issue/criterion/obligation/review) must come from state_inspect in that role - read_ref refuses them as non-tool output. Pass the returned cursor/limit back to page. Shape: `reference` is the only required field; this tool has no `query`, `encoding` or `evidence_ref` - those belong to evidence_retrieve, and a call carrying them is rejected before dispatch."
                    .to_string(),
            ),
            input_schema: json!({
                "type": "object",
                "properties": {
                    "reference": { "type": "string", "description": "Canonical `scheme://target` reference, for example task://task:abc, tool://tool-raw-call_00_..., artifact://sha256:..., session://<session_id>" },
                    "cursor": { "type": "string", "description": "Opaque continuation returned by a previous read" },
                    "limit": { "type": "integer", "minimum": 1, "maximum": 64 }
                },
                "required": ["reference"],
                "additionalProperties": false
            }),
            required_permission: ToolPermissionMode::ReadOnly,
            effect_resolver: runtime_effect_resolver("runtime.readonly"),
        },
    ];
    definitions.push(RuntimeToolDefinition {
        name: "artifact_publish".into(),
        description: Some("Purpose: CONTENT IDENTITY only - turn an explicit byte source into an immutable content_ref, sha256 and bytes. It registers no deliverable, carries no kind/title, and is not a submission step. To attach a deliverable use artifact_commit; to hand work in use task_submit. Publish an explicit file snapshot (hash from read_file), stored Session text block (digest from context_retrieve), or authorized artifact. Every variant of this tool names its own required fields below; `sha256` must come from a real read_file or context_retrieve return value in this session. If this tool is deferred, call tool_search with query artifact_publish and use the returned native schema. This content publication works before any Agentic Program or Team exists; it does not itself register or accept a result.".into()),
        input_schema: model_object_input_schema::<harness_contract::content_publication::ArtifactPublishInput>(),
        required_permission: ToolPermissionMode::ReadOnly,
        effect_resolver: runtime_effect_resolver("runtime.readonly"),
    });
    definitions.push(RuntimeToolDefinition {
        name: "artifact_materialize".into(),
        description: Some("Export authorized artifact bytes to a new workspace path without model rewriting. Supply content_ref and sha256 from publication. An existing identical file is accepted; different content is never overwritten.".into()),
        input_schema: model_object_input_schema::<harness_contract::content_publication::ArtifactMaterializeInput>(),
        required_permission: ToolPermissionMode::WorkspaceWrite,
        effect_resolver: runtime_effect_resolver("runtime.state_write"),
    });
    definitions.push(RuntimeToolDefinition {
        name: "working_context".into(),
        description: Some("Manage your private working selection: pin an authorized Memory or Artifact source, expand its exact source-hash-bound byte window, list, or unpin. Runtime rechecks current binding and source version before every model delivery. Follow read_request for original content; this does not edit sources, grant permissions or prove a claim. Working capacity is bounded and omissions are explicit.".into()),
        input_schema: model_object_input_schema::<runtime::working_context::WorkingContextInput>(),
        required_permission: ToolPermissionMode::ReadOnly,
        effect_resolver: runtime_effect_resolver("runtime.readonly"),
    });
    definitions.push(RuntimeToolDefinition {
        name: "private_note".into(),
        description: Some("Save your own private observation, hypothesis, question or decision. Runtime binds the author and scope; notes are Agent reports, never independently verified facts or current permissions. Returns exact read_request and pin_request. This does not publish shared knowledge or change long-term policy.".into()),
        input_schema: model_object_input_schema::<runtime::working_context::PrivateNoteInput>(),
        required_permission: ToolPermissionMode::ReadOnly,
        effect_resolver: runtime_effect_resolver("runtime.private_note"),
    });
    definitions.push(RuntimeToolDefinition {
        name: "agent_action_batch".to_string(),
        description: Some(
            "Apply several Agent actions in ONE provider round. Each entry is {tool, input}, where tool is any Agent action (team_create, agent_invite, task_publish, task_claim, task_release, task_supersede, task_withdraw, task_submit, task_review, message_publish, artifact_commit, objective_update, objective_review, objective_complete_request, membership_update, team_update). Every entry is validated, authorized, committed and physically dispatched EXACTLY as if it had been its own call - the batch grants no extra permission, and each action gets its own durable identity derived from this call. Use it to publish several independent Tasks, or to advance a multi-step program, without one round per action. state_inspect is accepted but never waits here; inspect separately when you need results. Bounds: at most 25 actions per call, applied in order. Boundary: it dispatches Agent actions only, never workspace/shell/network tools; a rejected action fails the whole batch with its own reason. To mix workspace tools with these actions in the same round, emit them as separate parallel tool calls in one response; tool_orchestrate serves dependency-chain programs of workspace calls."
                .to_string(),
        ),
        input_schema: agent_action_batch_schema(),
        required_permission: ToolPermissionMode::ReadOnly,
        effect_resolver: runtime_effect_resolver("runtime.agent_action"),
    });
    definitions.extend(agent_action_tool_definitions());
    runtime::tool_contracts::attach_input_examples(definitions)
}

/// The batch tool's schema, with one contract line per dispatchable action.
///
/// The entry used to be `{tool: string, input: object}` with no per-action
/// shape, so a model that batched had to author seventeen different inputs blind
/// while the same actions called one-per-round each carried their own contract.
/// One live run was refused four times inside a single batch for exactly that.
/// The names and the required fields are derived from the same schemas the
/// single-call tools advertise, so the two surfaces cannot drift.
fn agent_action_batch_schema() -> serde_json::Value {
    use harness_contract::agent_action as action;
    let mut lines = Vec::new();
    for (name, schema) in [
        (
            action::TEAM_CREATE_TOOL_ID,
            model_object_input_schema::<action::TeamCreateInput>(),
        ),
        (
            action::AGENT_INVITE_TOOL_ID,
            model_object_input_schema::<action::AgentInviteInput>(),
        ),
        (
            action::TASK_PUBLISH_TOOL_ID,
            model_object_input_schema::<action::TaskPublishInput>(),
        ),
        (
            action::TASK_CLAIM_TOOL_ID,
            model_object_input_schema::<action::TaskClaimInput>(),
        ),
        (
            action::TASK_SUBMIT_TOOL_ID,
            model_object_input_schema::<action::TaskSubmitInput>(),
        ),
        (
            action::TASK_REVIEW_TOOL_ID,
            model_object_input_schema::<action::TaskReviewInput>(),
        ),
        (
            action::MESSAGE_PUBLISH_TOOL_ID,
            model_object_input_schema::<action::MessagePublishInput>(),
        ),
        (
            action::ARTIFACT_COMMIT_TOOL_ID,
            model_object_input_schema::<action::ArtifactCommitInput>(),
        ),
        (
            action::OBJECTIVE_REVIEW_TOOL_ID,
            model_object_input_schema::<action::ObjectiveReviewInput>(),
        ),
        (
            action::OBJECTIVE_COMPLETE_REQUEST_TOOL_ID,
            model_object_input_schema::<action::ObjectiveCompleteRequestInput>(),
        ),
    ] {
        let required = schema
            .get("required")
            .and_then(serde_json::Value::as_array)
            .map(|items| {
                items
                    .iter()
                    .filter_map(serde_json::Value::as_str)
                    .collect::<Vec<_>>()
                    .join(", ")
            })
            .unwrap_or_default();
        lines.push(if required.is_empty() {
            format!("- {name}: no required fields")
        } else {
            format!("- {name}: requires {required}")
        });
    }
    json!({
        "type": "object",
        "properties": {
            "actions": {
                "type": "array",
                "minItems": 1,
                "maxItems": 25,
                "items": {
                    "type": "object",
                    "properties": {
                        "tool": {
                            "type": "string",
                            "enum": [
                                action::TEAM_CREATE_TOOL_ID,
                                action::AGENT_INVITE_TOOL_ID,
                                action::TASK_PUBLISH_TOOL_ID,
                                action::TASK_CLAIM_TOOL_ID,
                                action::TASK_RELEASE_TOOL_ID,
                                action::TASK_SUPERSEDE_TOOL_ID,
                                action::TASK_WITHDRAW_TOOL_ID,
                                action::TASK_SUBMIT_TOOL_ID,
                                action::TASK_REVIEW_TOOL_ID,
                                action::MESSAGE_PUBLISH_TOOL_ID,
                                action::ARTIFACT_COMMIT_TOOL_ID,
                                action::OBJECTIVE_UPDATE_TOOL_ID,
                                action::OBJECTIVE_REVIEW_TOOL_ID,
                                action::OBJECTIVE_COMPLETE_REQUEST_TOOL_ID,
                                action::MEMBERSHIP_UPDATE_TOOL_ID,
                                action::TEAM_UPDATE_TOOL_ID,
                            ],
                            "description": "The Agent action to apply. Each one's input shape is listed on `input`."
                        },
                        "input": {
                            "type": "object",
                            "description": format!(
                                "The chosen action's input. Required fields per action:\n{}",
                                lines.join("\n")
                            )
                        }
                    },
                    // `input` is required in truth, not merely tolerated: every
                    // dispatchable action has required fields of its own, so an
                    // entry without one is refused by the inner contract anyway.
                    // Declaring it here also makes the generated example show the
                    // wrapper the model keeps dropping.
                    "required": ["tool", "input"]
                }
            }
        },
        "required": ["actions"],
        "additionalProperties": false
    })
}

fn agent_action_tool_definitions() -> Vec<RuntimeToolDefinition> {
    use harness_contract::agent_action as action;

    vec![
        agent_action_definition::<action::StateInspectInput>(
            action::STATE_INSPECT_TOOL_ID,
            "Inspect the current Program, Team, roster, work, topic and artifact facts. Runtime binds the Objective, Program and actor. Root: leave wait_for_workers=false to continue planning and publishing tasks while members execute; set it true only when ready to yield to workers until their work settles. Do not poll unchanged state. **Waiting is cheap and polling is not**: pass `after_revision` with the revision you last saw and Runtime answers `{unchanged: true, revision}` in a few bytes when nothing advanced; or set `wait_for_workers: true` to park until a worker moves. Re-issuing the same query without either re-sends the whole state every round and cannot advance anything. Optional scope_ref=collaboration_patterns returns evidence-backed structural suggestions from previous completed Turns; they are advice, not execution rules or capability grants.",
        ),
        agent_action_definition::<action::TeamCreateInput>(
            action::TEAM_CREATE_TOOL_ID,
            "Create one Team from a semantic name and mission. Runtime creates identity, roster, topic, revision and receipt. Do not submit roles, graph nodes, dependencies or artifact contracts here.",
        ),
        agent_action_definition::<action::AgentInviteInput>(
            action::AGENT_INVITE_TOOL_ID,
            "Invite one Agent into an existing Team by role, mission, and optional semantic capability hints. Prefer portable effect hints read/search/write/test/network; put domain expertise in role and mission. Runtime translates hints and resolves the concrete Agent definition, identity, least-privilege permissions, and execution binding, so unknown domain labels do not grant authority or block dispatch.",
        ),
        agent_action_definition::<action::TaskPublishInput>(
            action::TASK_PUBLISH_TOOL_ID,
            "Publish one bounded semantic Task to a Team work market. Dependencies are existing Task references only. required_capabilities is optional: prefer portable effect hints read/search/write/test/network and keep domain detail in title/objective/acceptance. Runtime owns capability translation, scheduling, leases and physical execution.",
        ),
        agent_action_definition::<action::TaskClaimInput>(
            action::TASK_CLAIM_TOOL_ID,
            "Claim one available Task. Only an Agent or TeamLead that is a member of the Task's Team may claim it - Runtime derives the caller identity and refuses anyone else, so as the root you must not call this: publish the Task and Runtime admits the executor and an independent reviewer from the Team's roster on its own. Runtime checks roster, capabilities, dependencies and lease state.",
        ),
        agent_action_definition::<action::TaskReleaseInput>(
            action::TASK_RELEASE_TOOL_ID,
            "Release the caller's current Task claim with a semantic reason so another eligible Agent can continue. `expected_claim_generation` is required: copy the claim generation that state_inspect reported for this Task; a release without it is refused as `task_release_revision_required` and nothing runs, so re-emitting the same argument-less call cannot succeed.",
        ),
        agent_action_definition::<action::TaskSupersedeInput>(
            action::TASK_SUPERSEDE_TOOL_ID,
            "Retire failed or challenged work in favor of concrete successor Tasks. Supply one replacement Task reference, or multiple references for a split, plus durable evidence and a reason. Retirement preserves failure history and never counts as accepted work.",
        ),
        agent_action_definition::<action::TaskWithdrawInput>(
            action::TASK_WITHDRAW_TOOL_ID,
            "Withdraw an unproductive or invalid Task with a durable reason and optional evidence. Runtime preserves the original obligation, stops further physical attempts safely, and leaves dependent work waiting until an eligible replacement is accepted; withdrawal never fabricates completion.",
        ),
        agent_action_definition::<action::TaskSubmitInput>(
            action::TASK_SUBMIT_TOOL_ID,
            "Submitting a Task requires a real body: write the report as normal response Text first (or commit a file artifact), then call this. A submission with no report body and no artifact reference is refused (`task_submission_has_no_artifact`). Submit the Task bound to your execution with durable evidence references. Preferred for one report: use one `task_submit` with `deliverable` selecting a non-empty Text block from this response; Runtime also recovers the latest saved draft from this same Task and attempt when submission happens in a later step. No separate `artifact_commit` or `artifact_publish` is needed for that one-shot report; the report stays in normal response text and the tool input carries only its block index. For file-backed or multi-part results, commit each exact artifact first and pass its returned artifact references. `unresolved` records limitations honestly; an independent Agent decides whether they block acceptance. If this response does not yet contain the report body, write it first (or commit an artifact): retrying an empty submission cannot succeed. When the report cites a file's contents, read that file with `read_file` `complete=true` (or read every window covering the body): an independent review cannot certify a fact backed only by a partial window, and refuses it as an incomplete original window (`proof_actual_input_extent_unsupported`).",
        ),
        agent_action_definition::<action::TaskReviewInput>(
            action::TASK_REVIEW_TOOL_ID,
            "Independently accept, challenge or request rework for one submitted Task using a concise reason and evidence references. `evidence_refs` names the durable observations you read (tool:// receipts, artifact:// selectors); the artifacts under review are already bound to the Task, so this tool has no `result_refs` - that name belongs to objective_review and objective_complete_request, where it names the results under review. For challenge or rework, operator_requirement must quote the exact relevant wording from the original operator objective shown by state_inspect's Goal (or the frozen Program objective if no Goal is recorded). Explain the missing required deliverable in reason; added Task acceptance standards alone are not grounds for rework. Accept needs no operator_requirement. Base the verdict on complete reads: a producer observation that only covers a partial file window cannot be certified and is refused as `proof_actual_input_extent_unsupported`, so read the file yourself with `complete=true` and cite that receipt instead of accepting an uncertifiable claim.",
        ),
        agent_action_definition::<action::MessagePublishInput>(
            action::MESSAGE_PUBLISH_TOOL_ID,
            "Publish a concise Team/Program update or committed content reference. The root may adjudicate issue_refs returned by state_inspect via issue_dispositions: must_resolve, disclose, or resolved, each with durable reason_ref and evidence_refs. Disclose preserves a labelled limitation; it does not assert an estimate is a measurement. Every issue_dispositions entry must carry both `reason_ref` and a non-empty `evidence_refs` array (durable receipts or artifact selectors); omitting `evidence_refs` refuses the whole publish with `issue_dispositions.evidence_refs` missing and nothing is recorded. This is shared semantic communication, not private chain-of-thought.",
        ),
        agent_action_definition::<action::ArtifactCommitInput>(
            action::ARTIFACT_COMMIT_TOOL_ID,
            "Purpose: DELIVERABLE REGISTRATION - bind a body as a typed, titled artifact in the collaboration graph. It is the one outlet that records kind and title; artifact_publish only produces the content_ref it may consume. Attach a deliverable body in one of three ways. Preferred and easiest: content_ref=message://current selects this whole response's substantive body, so you never count blocks. For an existing file, discover artifact_publish with tool_search when deferred, publish the explicit file snapshot with its real read_file hash, then copy the returned artifact:// content_ref here. Never construct a selector from a file hash. Root registration needs no pre-existing Team or Task. Or content_ref=current_message_block:<zero-based-index> to pick exactly one Text block; an out-of-range index never falls back to another paragraph. For this tool the body travels as `content_ref`, never as a JSON field.",
        ),
        agent_action_definition::<action::ObjectiveUpdateInput>(
            action::OBJECTIVE_UPDATE_TOOL_ID,
            "Evolve one non-user Objective criterion from durable source material. operation add requires statement_ref plus at least one source_refs entry; operations replace and retire require criterion_ref, at least one source_refs entry, and reason_ref. Runtime protects immutable user intent and rejects a change that would silently remove user obligations.",
        ),
        agent_action_definition::<action::ObjectiveReviewInput>(
            action::OBJECTIVE_REVIEW_TOOL_ID,
            &format!("Record an evidence-backed review of one Goal criterion or obligation as satisfied, gapped, or blocked. An independent verdict needs at least one result_refs or evidence_refs entry. The two names are different roles: `result_refs` names the result artifacts this review covers (the artifact references an accepted Task returned), `evidence_refs` names the durable observations you actually read to reach the verdict. Runtime binds the verdict to the current Objective generation and prevents stale review from finalizing a newer plan. Cite only facts you can prove: a producer read that covers a partial file window is refused as `proof_actual_input_extent_unsupported`; read the file with `read_file` `complete=true` and cite that receipt when you need to certify its content. {}", runtime::capability_manifest::objective_review_carrier_route()),
        ),
        agent_action_definition::<action::MembershipUpdateInput>(
            action::MEMBERSHIP_UPDATE_TOOL_ID,
            "Request one Agent join or leave a Team using the stable Agent and Team references. Runtime checks delegation and active work, then preserves or safely transfers in-flight obligations rather than silently discarding them.",
        ),
        agent_action_definition::<action::TeamUpdateInput>(
            action::TEAM_UPDATE_TOOL_ID,
            "Refine a Team mission from a durable reference or request Team retirement with a reason. Runtime applies roster and active-work safety checks; this action changes organization, not the immutable user goal.",
        ),
        agent_action_definition::<action::ObjectiveCompleteRequestInput>(
            action::OBJECTIVE_COMPLETE_REQUEST_TOOL_ID,
            "Request Objective verification using result_refs, evidence references and explicit Objective-level blockers. `result_refs` names the results you are delivering; `evidence_refs` names the observations behind them. result_refs may name Program-committed artifact references, valid governed tool:// receipts, artifact:// content selectors, or original graph approval references. Each result remains subject to current Goal independent review, manifest validation and CAS; a supported reference shape alone does not prove satisfaction. file:// paths are not supported result_refs. Accepted Task limitations remain visible disclosures and are not repeated as blockers. The Supervisor verifies terminal invariants without re-litigating independent Task accept verdicts. For Root-authored results, first register the real file or response body using artifact_commit. A distinct Runtime-bound reviewer must read and review the current result; use an existing Team, or explicitly choose a minimal reviewer-only Team with a read-capable Agent and a purpose=exploration Task naming the criterion and result refs. Do not ask that Agent to reproduce the deliverable or invent a report. No Team, Task, review or acceptance is created automatically by completion.",
        ),
    ]
}

fn agent_action_definition<T: schemars::JsonSchema>(
    name: &str,
    description: &str,
) -> RuntimeToolDefinition {
    let input_schema = model_object_input_schema::<T>();
    // Program revisions are a global journal cursor, not a resource-local
    // concurrency token. Exposing that volatile counter to autonomous Agents
    // makes independent Team/Task mutations contend and turns harmless
    // parallel progress into stale-revision retries. Runtime transition
    // validation, attempt ownership and idempotency keys provide the actual
    // mutation safety. The executor continues to accept an explicit fence for
    // trusted non-model callers, but it is intentionally absent from the
    // model-facing contract.
    RuntimeToolDefinition {
        name: name.to_string(),
        description: Some(description.to_string()),
        input_schema,
        // Collaboration-journal mutations do not directly alter the user
        // workspace or external systems. Concrete tools invoked by an Agent
        // retain their own workspace/danger authorization gates.
        required_permission: ToolPermissionMode::ReadOnly,
        effect_resolver: runtime_effect_resolver("runtime.agent_action"),
    }
}

fn model_object_input_schema<T: schemars::JsonSchema>() -> serde_json::Value {
    let mut input_schema = serde_json::to_value(schemars::schema_for!(T))
        .unwrap_or_else(|_| json!({"type": "object", "additionalProperties": false}));
    if let Some(schema) = input_schema.as_object_mut() {
        schema
            .entry("type".to_string())
            .or_insert_with(|| json!("object"));
    }
    input_schema
}

pub(crate) fn mcp_runtime_tool_definition(tool: &runtime::ManagedMcpTool) -> RuntimeToolDefinition {
    let required_permission = permission_mode_for_mcp_tool(&tool.tool);
    RuntimeToolDefinition {
        name: tool.qualified_name.clone(),
        description: Some(
            tool.tool
                .description
                .clone()
                .unwrap_or_else(|| format!("Invoke MCP tool `{}`.", tool.qualified_name)),
        ),
        input_schema: tool
            .tool
            .input_schema
            .clone()
            .unwrap_or_else(|| json!({ "type": "object", "additionalProperties": true })),
        required_permission,
        effect_resolver: mcp_effect_resolver(required_permission),
    }
}

pub(crate) fn mcp_wrapper_tool_definitions() -> Vec<RuntimeToolDefinition> {
    vec![
        RuntimeToolDefinition {
            name: "mcp_tool".to_string(),
            description: Some(
                "Call a configured MCP tool by its qualified name and JSON arguments.".to_string(),
            ),
            input_schema: json!({
                "type": "object",
                "properties": {
                    "qualifiedName": { "type": "string" },
                    "arguments": {}
                },
                "required": ["qualifiedName"],
                "additionalProperties": false
            }),
            required_permission: ToolPermissionMode::DangerFullAccess,
            effect_resolver: runtime_effect_resolver("runtime.external_danger"),
        },
        RuntimeToolDefinition {
            name: "list_mcp_resources_tool".to_string(),
            description: Some(
                "List MCP resources from one configured server or from every connected server."
                    .to_string(),
            ),
            input_schema: json!({
                "type": "object",
                "properties": {
                    "server": { "type": "string" }
                },
                "additionalProperties": false
            }),
            required_permission: ToolPermissionMode::ReadOnly,
            effect_resolver: runtime_effect_resolver("runtime.external_read"),
        },
        RuntimeToolDefinition {
            name: "read_mcp_resource_tool".to_string(),
            description: Some("Read a specific MCP resource from a configured server.".to_string()),
            input_schema: json!({
                "type": "object",
                "properties": {
                    "server": { "type": "string" },
                    "uri": { "type": "string" }
                },
                "required": ["server", "uri"],
                "additionalProperties": false
            }),
            required_permission: ToolPermissionMode::ReadOnly,
            effect_resolver: runtime_effect_resolver("runtime.external_read"),
        },
    ]
}

pub(crate) fn runtime_effect_resolver(resolver_id: &str) -> ToolEffectResolverSpec {
    ToolEffectResolverSpec {
        resolver_id: resolver_id.to_string(),
        resolver_version: if matches!(resolver_id, "runtime.agent_action" | "runtime.private_note")
        {
            2
        } else {
            1
        },
    }
}

fn mcp_effect_resolver(permission: ToolPermissionMode) -> ToolEffectResolverSpec {
    let resolver_id = match permission {
        ToolPermissionMode::ReadOnly => "runtime.external_read",
        ToolPermissionMode::WorkspaceWrite => "runtime.external_write",
        ToolPermissionMode::DangerFullAccess => "runtime.external_danger",
    };
    runtime_effect_resolver(resolver_id)
}

fn permission_mode_for_mcp_tool(tool: &runtime::McpTool) -> ToolPermissionMode {
    let read_only = mcp_annotation_flag(tool, "readOnlyHint");
    let destructive = mcp_annotation_flag(tool, "destructiveHint");
    let open_world = mcp_annotation_flag(tool, "openWorldHint");

    if read_only && !destructive && !open_world {
        ToolPermissionMode::ReadOnly
    } else if destructive || open_world {
        ToolPermissionMode::DangerFullAccess
    } else {
        ToolPermissionMode::WorkspaceWrite
    }
}

fn mcp_annotation_flag(tool: &runtime::McpTool, key: &str) -> bool {
    tool.annotations
        .as_ref()
        .and_then(|annotations| annotations.get(key))
        .and_then(serde_json::Value::as_bool)
        .unwrap_or(false)
}

fn runtime_hook_config_from_plugin_hooks(hooks: PluginHooks) -> runtime::RuntimeHookConfig {
    fn command(entry: String) -> String {
        // Registry validates/resolves plugin ./ paths to absolute file paths.
        // Render that path as one shell word. Literal commands remain commands;
        // the Runtime retains its general sh -lc / executable/shebang contract.
        #[cfg(unix)]
        if Path::new(&entry).is_absolute() {
            let file = format!("'{}'", entry.replace('\'', "'\"'\"'"));
            // Preserve the old Plugin file-only shell fallback, without
            // forcing executable ELF/Python paths through a shell interpreter.
            return format!("if test -x {file}; then exec {file}; else exec sh {file}; fi");
        }
        entry
    }
    runtime::RuntimeHookConfig::new(
        hooks.pre_tool_use.into_iter().map(command).collect(),
        hooks.post_tool_use.into_iter().map(command).collect(),
        hooks
            .post_tool_use_failure
            .into_iter()
            .map(command)
            .collect(),
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;

    /// The fields a schema requires, across the variants of a tagged schema.
    fn required_field_names(schema: &serde_json::Value) -> std::collections::BTreeSet<String> {
        let mut names = std::collections::BTreeSet::new();
        let mut collect = |node: &serde_json::Value| {
            if let Some(required) = node.get("required").and_then(serde_json::Value::as_array) {
                for name in required.iter().filter_map(serde_json::Value::as_str) {
                    names.insert(name.to_string());
                }
            }
        };
        collect(schema);
        for keyword in ["oneOf", "anyOf"] {
            if let Some(variants) = schema.get(keyword).and_then(serde_json::Value::as_array) {
                for variant in variants {
                    collect(variant);
                }
            }
        }
        names
    }

    #[test]
    fn advertised_examples_satisfy_the_pinned_syntactic_contract() {
        let mut definitions = runtime_capability_tool_definitions();
        definitions.extend(mcp_wrapper_tool_definitions());
        let catalog = GatewayToolRegistry::builtin()
            .with_runtime_tools(definitions)
            .unwrap();
        let workspace = tempfile::tempdir().unwrap();
        let host = tools::ToolHost::new(
            "example-contract-fixture",
            workspace.path(),
            tools::ToolHostSnapshot::new(
                Arc::new(catalog),
                Arc::new(tools::lsp_client::LspRegistry::default()),
                None,
            ),
        );
        let lease = host.pin_snapshot();
        let unavailable = lease
            .catalog_receipt()
            .descriptors
            .into_iter()
            .filter(|descriptor| {
                descriptor.health == harness_contract::tool::ToolDescriptorHealth::Unavailable
            })
            .map(|descriptor| descriptor.canonical_id)
            .collect::<std::collections::BTreeSet<_>>();
        let advertised = lease
            .snapshot()
            .catalog
            .definitions(None)
            .into_iter()
            .filter(|definition| !unavailable.contains(&definition.name))
            .map(|definition| runtime::ProviderToolDefinition {
                name: definition.name,
                description: definition.description,
                input_schema: definition.input_schema,
            })
            .collect::<Vec<_>>();
        runtime::step_snapshot::BoundStep::bind(
            harness_contract::step::StepIdentity {
                step_id: "step:all-registered-tools".into(),
                session_id: "session:fixture".into(),
                turn_id: "turn:fixture".into(),
                execution_id: None,
                actor_ref: Some("fixture".into()),
                run_ref: None,
                attempt: None,
                epoch: None,
                goal_ref: None,
                program_ref: None,
                task_ref: None,
                build_ref: "isolated-test-fixture".into(),
            },
            lease.clone(),
            &advertised,
            &json!({}),
            &json!({}),
            Default::default(),
            i64::MAX,
        )
        .unwrap();
        let failures = lease
            .snapshot()
            .catalog
            .definitions(None)
            .into_iter()
            .filter_map(|definition| {
                let example =
                    harness_contract::tool_input_contract::input_example(&definition.input_schema)?;
                // A degraded example is not an instance: it names the fields
                // instead of showing one. It is accepted only when it names
                // every required field, so a field the budget cost is never
                // lost silently.
                if let Some(degraded) =
                    harness_contract::tool_input_contract::degraded_example(&example)
                {
                    let named = degraded
                        .fields
                        .iter()
                        .filter(|field| field.required)
                        .map(|field| field.name.clone())
                        .collect::<std::collections::BTreeSet<_>>();
                    let missing = required_field_names(&definition.input_schema)
                        .into_iter()
                        .filter(|name| !named.contains(name))
                        .collect::<Vec<_>>();
                    return (!missing.is_empty()).then(|| {
                        format!(
                            "{}: the degraded example does not name {missing:?}",
                            definition.name
                        )
                    });
                }
                lease
                    .validate_input(&definition.name, &example)
                    .err()
                    .map(|error| format!("{}: {error}; example={example}", definition.name))
            })
            .collect::<Vec<_>>();
        assert!(failures.is_empty(), "{}", failures.join("\n"));
    }

    #[test]
    fn runtime_capability_tool_is_always_registered_as_readonly() {
        let tools = runtime_capability_tool_definitions();

        GatewayToolRegistry::builtin()
            .with_runtime_tools(tools.clone())
            .expect("every production runtime tool must have a concrete effect resolver");

        let lark_read = tools
            .iter()
            .find(|tool| tool.name == "lark_cli_read")
            .expect("Lark read tool");
        assert_eq!(lark_read.required_permission, ToolPermissionMode::ReadOnly);
        assert_eq!(lark_read.input_schema["required"][0], "args");
        assert_eq!(
            lark_read.effect_resolver.resolver_id,
            "runtime.external_read"
        );
        let lark_write = tools
            .iter()
            .find(|tool| tool.name == "lark_cli_write")
            .expect("Lark write tool");
        assert_eq!(
            lark_write.required_permission,
            ToolPermissionMode::DangerFullAccess
        );
        assert_eq!(
            lark_write.effect_resolver.resolver_id,
            "runtime.external_danger"
        );

        let capability_tool = tools
            .iter()
            .find(|tool| tool.name == "runtime_capabilities")
            .expect("runtime capability tool");
        assert_eq!(
            capability_tool.required_permission,
            ToolPermissionMode::ReadOnly
        );
        assert_eq!(capability_tool.input_schema["required"][0], "intent");
        assert!(capability_tool.input_schema["properties"]["detail"]["enum"]
            .as_array()
            .is_some_and(|items| items.iter().any(|item| item == "budget_controls")));

        let context_tool = tools
            .iter()
            .find(|tool| tool.name == "context_retrieve")
            .expect("context retrieval tool");
        assert_eq!(
            context_tool.required_permission,
            ToolPermissionMode::ReadOnly
        );
        assert_eq!(context_tool.input_schema["required"][0], "source");
        assert_eq!(
            context_tool.input_schema["required"]
                .as_array()
                .map(Vec::len),
            Some(1)
        );
        assert!(context_tool.input_schema["properties"]["source"]["enum"]
            .as_array()
            .is_some_and(|items| items.iter().any(|item| item == "session_catalog")));
        assert!(context_tool.input_schema["properties"]["scope"]["enum"]
            .as_array()
            .is_some_and(|items| items.iter().any(|item| item == "explicit_session")));
        assert_eq!(
            context_tool.input_schema["properties"]["memory_id"]["type"],
            "string"
        );
        assert!(context_tool
            .description
            .as_deref()
            .is_some_and(|description| description.contains("not MCP resources")));

        for tool in &tools {
            assert_eq!(
                tool.effect_resolver.resolver_version,
                if matches!(
                    tool.effect_resolver.resolver_id.as_str(),
                    "runtime.agent_action" | "runtime.private_note"
                ) {
                    2
                } else {
                    1
                }
            );
        }
        for action_id in harness_contract::agent_action::AGENT_ACTION_TOOL_IDS {
            let action = tools
                .iter()
                .find(|tool| tool.name == *action_id)
                .unwrap_or_else(|| panic!("missing Agent action `{action_id}`"));
            assert_eq!(action.required_permission, ToolPermissionMode::ReadOnly);
            assert_eq!(action.effect_resolver.resolver_id, "runtime.agent_action");
            assert_eq!(action.effect_resolver.resolver_version, 2);
            assert_eq!(action.input_schema["additionalProperties"], false);
            assert!(action.input_schema["properties"]["expected_revision"].is_null());
        }
        // `agent_action_batch` shares the resolver because its effect IS an Agent
        // action, but it is not itself one of the 17 actions.
        assert_eq!(
            tools
                .iter()
                .filter(|tool| {
                    tool.effect_resolver.resolver_id == "runtime.agent_action"
                        && tool.name != "agent_action_batch"
                })
                .count(),
            harness_contract::agent_action::AGENT_ACTION_TOOL_IDS.len()
        );
        assert!(
            tools.iter().any(|tool| tool.name == "agent_action_batch"
                && tool.effect_resolver.resolver_id == "runtime.agent_action"),
            "the batch tool must share the Agent-action effect resolver"
        );
        let evidence_tool = tools
            .iter()
            .find(|tool| tool.name == "evidence_retrieve")
            .expect("evidence retrieval tool");
        assert_eq!(
            evidence_tool.required_permission,
            ToolPermissionMode::ReadOnly
        );
        assert_eq!(evidence_tool.input_schema["required"][0], "evidence_ref");
        assert_eq!(
            evidence_tool.input_schema["properties"]["cursor"]["type"],
            "string"
        );
        assert_eq!(
            evidence_tool.input_schema["properties"]["query"]["type"],
            "string"
        );
        assert_eq!(
            evidence_tool.input_schema["properties"]["limit"]["maximum"],
            16
        );
        assert!(evidence_tool.input_schema["properties"]
            .get("selector")
            .is_none());

        for tool_name in [
            "artifact_publish",
            "artifact_materialize",
            "working_context",
            "private_note",
        ] {
            let tool = tools
                .iter()
                .find(|tool| tool.name == tool_name)
                .unwrap_or_else(|| panic!("missing runtime tool {tool_name}"));
            assert_eq!(tool.input_schema["type"], "object");
        }
    }

    #[test]
    fn objective_review_description_reuses_the_carrier_route() {
        let mut catalog = tools::ToolCatalog::builtin();
        catalog = catalog
            .extend_runtime_tools(runtime_capability_tool_definitions())
            .expect("runtime capability tools register");
        let description = catalog
            .definitions(None)
            .into_iter()
            .find(|tool| tool.name == "objective_review")
            .and_then(|tool| tool.description)
            .unwrap_or_default();
        assert!(
            description.contains(runtime::capability_manifest::objective_review_carrier_route()),
            "{description}"
        );
    }

    /// Three model-facing paths produce a durable deliverable, and until now
    /// none of the descriptions said which one a model was supposed to take. A
    /// live run answered with four commits and zero publishes because the choice
    /// was never stated. Each outlet must declare its own role and must not claim
    /// another's.
    #[test]
    fn each_artifact_outlet_declares_only_its_own_role() {
        let mut catalog = tools::ToolCatalog::builtin();
        catalog = catalog
            .extend_runtime_tools(runtime_capability_tool_definitions())
            .expect("runtime capability tools register");
        let description = |name: &str| {
            catalog
                .definitions(None)
                .into_iter()
                .find(|tool| tool.name == name)
                .and_then(|tool| tool.description)
                .unwrap_or_default()
        };
        let publish = description("artifact_publish");
        let commit = description("artifact_commit");
        let submit = description("task_submit");

        assert!(publish.contains("CONTENT IDENTITY"), "{publish}");
        assert!(commit.contains("DELIVERABLE REGISTRATION"), "{commit}");
        assert!(publish.contains("tool_search"), "{publish}");
        assert!(publish.contains("before any Agentic Program or Team exists"), "{publish}");
        assert!(commit.contains("returned artifact:// content_ref"), "{commit}");
        assert!(!commit.contains("content_ref=artifact_publish:"), "{commit}");
        let complete = description("objective_complete_request");
        assert!(complete.contains("distinct Runtime-bound reviewer"), "{complete}");
        assert!(complete.contains("purpose=exploration"), "{complete}");
        assert!(complete.contains("created automatically"), "{complete}");
        // publish must not claim the deliverable role, and commit must not claim
        // to be the content primitive.
        assert!(!publish.contains("DELIVERABLE REGISTRATION"), "{publish}");
        assert!(!commit.contains("CONTENT IDENTITY"), "{commit}");
        assert!(
            submit.contains("Preferred for one report"),
            "the one-shot deliverable path is the cheapest and must be said so: {submit}"
        );
        assert!(submit.contains("latest saved draft"), "{submit}");
        assert!(submit.contains("file-backed or multi-part"), "{submit}");
        assert!(
            !submit.contains("Long result content must be committed separately"),
            "the description must not contradict TaskSubmitInput's one-shot deliverable: {submit}"
        );
    }

    /// The contract is attached where definitions leave the catalog, not where
    /// they are authored, so it has to be checked at the exit a model reads.
    #[test]
    fn objective_completion_description_matches_governed_result_contract_662() {
        let catalog = tools::ToolCatalog::builtin()
            .extend_runtime_tools(runtime_capability_tool_definitions())
            .expect("runtime capability tools register");
        let description = catalog
            .definitions(None)
            .into_iter()
            .find(|tool| tool.name == "objective_complete_request")
            .and_then(|tool| tool.description)
            .expect("Objective completion description is exposed");
        for required in [
            "Program-committed artifact references",
            "valid governed tool:// receipts",
            "artifact:// content selectors",
            "original graph approval references",
            "current Goal independent review",
            "manifest validation and CAS",
            "supported reference shape alone does not prove satisfaction",
            "file:// paths are not supported result_refs",
        ] {
            assert!(description.contains(required), "{required}: {description}");
        }
        assert!(!description.contains(
            "result_refs must name at least one reviewed artifact reference returned by artifact_commit"
        ));
        assert!(!description.contains("synthetic final report"));
    }

    #[test]
    fn injected_tools_reach_the_model_with_their_input_contract() {
        let mut catalog = tools::ToolCatalog::builtin();
        catalog = catalog
            .extend_runtime_tools(runtime_capability_tool_definitions())
            .expect("runtime capability tools register");
        let rendered = catalog.definitions(None);

        let publish = rendered
            .iter()
            .find(|tool| tool.name == "artifact_publish")
            .expect("artifact_publish is exposed");
        let description = publish.description.clone().unwrap_or_default();
        for value in ["\"file\"", "\"message_block\"", "\"artifact\""] {
            assert!(
                description.contains(value),
                "the discriminator's legal values are what a model cannot guess: {description}"
            );
        }
        assert!(
            description.contains("sha256: string (required)"),
            "{description}"
        );
        // The phrase that taught a model to send `{}`.
        assert!(!description.contains("No body in JSON"), "{description}");

        // A batched action carries the same contract it carries on its own.
        // The entry used to be `{tool: string, input: object}` with no per-action
        // shape, so a model that batched authored seventeen inputs blind while
        // the same actions one-per-round each had a contract: one live run was
        // refused four times inside a single batch for exactly that.
        let batch = rendered
            .iter()
            .find(|tool| tool.name == "agent_action_batch")
            .expect("batch tool");
        let entry = &batch.input_schema["properties"]["actions"]["items"];
        let names = entry["properties"]["tool"]["enum"]
            .as_array()
            .expect("tool enum");
        assert!(
            names.len() >= 16,
            "every dispatchable action must be named: {names:?}"
        );
        let input_contract = entry["properties"]["input"]["description"]
            .as_str()
            .expect("input contract");
        for action in ["team_create", "task_submit", "objective_review"] {
            assert!(
                input_contract.contains(action),
                "the batch contract must state {action}'s required fields: {input_contract}"
            );
        }

        // Generic: every injected tool that requires a field names it.
        for tool in &rendered {
            let description = tool.description.clone().unwrap_or_default();
            let required = tool
                .input_schema
                .get("required")
                .and_then(serde_json::Value::as_array)
                .map(|required| {
                    required
                        .iter()
                        .filter_map(serde_json::Value::as_str)
                        .map(str::to_string)
                        .collect::<Vec<_>>()
                })
                .unwrap_or_default();
            for field in required {
                assert!(
                    description.contains(&field),
                    "injected tool requires a field its description never names"
                );
            }
        }
    }

    /// `agent_action_batch` states its boundary in two halves, and both must
    /// survive any future edit: the negative half (never workspace/shell/network
    /// tools, so the model does not burn rounds discovering it by rejection) and
    /// the positive half (how a round actually mixes the two kinds).
    #[test]
    fn agent_action_batch_description_states_both_its_boundary_and_how_to_work_around_it() {
        let batch = runtime_capability_tool_definitions()
            .into_iter()
            .find(|tool| tool.name == "agent_action_batch")
            .expect("agent_action_batch is a runtime capability tool");
        let description = batch
            .description
            .expect("a description is the contract here");
        assert!(
            description.contains("never workspace/shell/network tools"),
            "the negative half of the boundary must stay explicit"
        );
        assert!(
            description.contains("separate parallel tool calls in one response"),
            "the positive half must tell the model how to combine the two kinds"
        );
    }

    #[test]
    fn mcp_annotations_select_explicit_external_effect_contracts() {
        for (annotations, expected_permission, expected_resolver) in [
            (
                json!({"readOnlyHint": true}),
                ToolPermissionMode::ReadOnly,
                "runtime.external_read",
            ),
            (
                json!({}),
                ToolPermissionMode::WorkspaceWrite,
                "runtime.external_write",
            ),
            (
                json!({"destructiveHint": true}),
                ToolPermissionMode::DangerFullAccess,
                "runtime.external_danger",
            ),
        ] {
            let definition = mcp_runtime_tool_definition(&runtime::ManagedMcpTool {
                server_name: "fixture".to_string(),
                qualified_name: format!("mcp__fixture__{expected_resolver}"),
                raw_name: "fixture".to_string(),
                tool: runtime::McpTool {
                    name: "fixture".to_string(),
                    description: None,
                    input_schema: Some(json!({"type": "object"})),
                    annotations: Some(annotations),
                    meta: None,
                },
            });
            assert_eq!(definition.required_permission, expected_permission);
            assert_eq!(definition.effect_resolver.resolver_id, expected_resolver);
        }
    }

    #[test]
    fn every_gateway_runtime_tool_declares_a_concrete_effect_contract() {
        let mut tools = runtime_capability_tool_definitions();
        tools.extend(mcp_wrapper_tool_definitions());
        let catalog = GatewayToolRegistry::builtin()
            .with_runtime_tools(tools)
            .expect("all gateway runtime tools must register concrete effects");

        for definition in catalog.definitions(None) {
            if !catalog.has_runtime_tool(&definition.name) {
                continue;
            }
            let resolver = catalog.effect_resolver(&definition.name);
            let effect = tools::tool_orchestrator::resolve_registered_tool_effect(
                &resolver,
                &definition.name,
                &json!({}),
                catalog
                    .required_permission(&definition.name)
                    .expect("registered permission"),
            );
            assert_ne!(
                effect.effect_kind,
                harness_contract::tool::ToolEffectKind::Unknown,
                "{} resolved through {}",
                definition.name,
                resolver.resolver_id
            );
        }
    }
}

#[cfg(all(test, unix))]
#[path = "runtime_bootstrap_hook_tests.rs"]
mod hook_owner_tests;
