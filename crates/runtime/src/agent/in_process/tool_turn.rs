use super::*;
use crate::agentic::order_contract::REVIEW_CARRIER_DUTY;

pub(super) struct ScopedRuntimeToolExecutor {
    pub(super) tool_batch:
        Option<crate::execution_core::graph::executors::agent_tool::AgentToolBatchDispatcher>,
    pub(super) host: Arc<dyn RuntimeExecutionHost>,
    pub(super) allowed_tools: BTreeSet<String>,
    pub(super) session_id: String,
    pub(super) sandbox_posture: harness_contract::policy::SandboxPosture,
    pub(super) policy_revision: u64,
    pub(super) memory_context: memory::MemoryTurnContext,
    pub(super) reality_context: Option<harness_contract::agent::AgentDataLease>,
    pub(super) model_lease: String,
    pub(super) execution_id: String,
    pub(super) node_id: String,
    pub(super) attempt: u32,
    pub(super) workspace_root: std::path::PathBuf,
    pub(super) path_identity_resolver: Arc<crate::path_identity::WorkspacePathIdentityResolver>,
    pub(super) scope_locks: Arc<ScopeLockManager>,
    /// Production instances persist every canonical ToolHost receipt before
    /// exposing it to the child terminal evaluator. Unit fixtures may omit
    /// this ledger because they do not model a durable RuntimeServices host.
    pub(super) commit_service: Option<crate::execution_core::graph::ExecutionCommitService>,
    /// `Some` marks a Team child and is always enforced. An empty list means
    /// no workspace authority; it never expands to the whole repository.
    pub(super) resource_scopes: Option<Vec<String>>,
    pub(super) managed_invocation:
        Option<harness_contract::managed_agent::ManagedAgentInvocationFence>,
    pub(super) next_receipt_sequence: AtomicU64,
    pub(super) receipts: Mutex<Vec<ScopedToolExecutionReceipt>>,
    /// Frozen semantic observation policy compiled into the Agent packet.
    /// This describes required delivery; it never claims delivery occurred.
    pub(super) provider_model_obligations: Vec<harness_contract::context::EvidenceObligation>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct ScopedToolExecutionReceipt {
    pub(super) sequence: u64,
    /// Provider ToolUse identity for this concrete delivery attempt. Durable
    /// replay receipts deliberately leave it absent until actual redelivery.
    pub(super) provider_invocation_id: Option<String>,
    pub(super) tool_name: String,
    pub(super) effect_kind: harness_contract::tool::ToolEffectKind,
    pub(super) resource_scopes: Vec<String>,
    pub(super) paths: Vec<String>,
    pub(super) prior_states: BTreeMap<String, harness_contract::context::WorkspacePriorState>,
    pub(super) after_digests: BTreeMap<String, Option<String>>,
    pub(super) observed_bytes: BTreeMap<String, u64>,
    pub(super) observed_evidence: Vec<harness_contract::context::ObservedEvidence>,
}

pub(super) fn scoped_receipt_from_durable(
    receipt: crate::execution_core::graph::DurableAgentToolReceipt,
) -> ScopedToolExecutionReceipt {
    let mut paths = Vec::new();
    let mut prior_states = BTreeMap::new();
    let mut after_digests = BTreeMap::new();
    let output_bytes = receipt
        .outcome
        .output
        .as_deref()
        .and_then(tool_output_byte_length);
    for evidence in &receipt.outcome.observed_evidence {
        let harness_contract::context::EvidenceTargetIdentity::Workspace { scope } =
            &evidence.target
        else {
            continue;
        };
        let path = scope.path.workspace_relative_path.clone();
        if !paths.contains(&path) {
            paths.push(path.clone());
        }
        if let Some(state) = evidence.workspace_prior_state.clone() {
            prior_states.insert(path.clone(), state);
        }
        after_digests.insert(path, scope.path.observed_revision_or_digest.clone());
    }
    paths.sort();
    let observed_bytes = if paths.len() == 1 {
        output_bytes
            .map(|bytes| BTreeMap::from([(paths[0].clone(), bytes)]))
            .unwrap_or_default()
    } else {
        BTreeMap::new()
    };
    ScopedToolExecutionReceipt {
        sequence: receipt.sequence,
        provider_invocation_id: None,
        tool_name: receipt.outcome.tool_name.clone(),
        effect_kind: receipt.effect_kind,
        resource_scopes: receipt.authorized_scopes,
        paths,
        prior_states,
        after_digests,
        observed_bytes,
        observed_evidence: receipt.outcome.observed_evidence,
    }
}

pub(super) fn tool_output_byte_length(output: &str) -> Option<u64> {
    let start = output.find('{')?;
    let value = serde_json::from_str::<serde_json::Value>(&output[start..]).ok()?;
    fn find(value: &serde_json::Value) -> Option<u64> {
        match value {
            serde_json::Value::Object(object) => object
                .get("byteLength")
                .and_then(serde_json::Value::as_u64)
                .or_else(|| object.values().find_map(find)),
            serde_json::Value::Array(values) => values.iter().find_map(find),
            _ => None,
        }
    }
    find(&value)
}

/// Bound, Runtime-attested recovery context for a delegated attempt that
/// crashed after ToolHost committed effects. It deliberately contains only
/// the canonical receipt outputs and evidence the Agent already holds under
/// its role lease; it never reads the live workspace or asks the model to
/// reconstruct a side effect.
pub(super) fn recoverable_effect_receipts(
    receipts: &[crate::execution_core::graph::DurableAgentToolReceipt],
) -> Vec<crate::execution_core::graph::DurableAgentToolReceipt> {
    // Chunk digests attest physical reads, but do not restore source text to
    // a resumed model. They must not force a presentation-only recovery.
    receipts
        .iter()
        .filter(|receipt| receipt.outcome.tool_name != "evidence_retrieve")
        .cloned()
        .collect()
}

pub(super) fn recovered_agent_tool_receipt_prompt(
    receipts: &[crate::execution_core::graph::DurableAgentToolReceipt],
    agentic_protocol_pending: bool,
) -> Option<String> {
    if receipts.is_empty() {
        return None;
    }
    let evidence = receipts
        .iter()
        .map(|receipt| {
            serde_json::json!({
                "sequence": receipt.sequence,
                "effect_kind": receipt.effect_kind,
                "authorized_scopes": receipt.authorized_scopes,
                "outcome": receipt.outcome,
            })
        })
        .collect::<Vec<_>>();
    let serialized = serde_json::to_string(&evidence).ok()?;
    let bounded = serialized.chars().take(48_000).collect::<String>();
    let instruction = if agentic_protocol_pending {
        "A previous process already committed the following Runtime ToolHost receipts for this exact Agent attempt. They are authoritative. Do not replay any recorded action or infer new workspace state. The Agent-first Task protocol is still pending; Runtime will expose only the next missing compact artifact/submit/review action. Execute that action using the exact retained refs."
    } else {
        "A previous process already committed the following Runtime ToolHost receipts for this exact Agent attempt. They are authoritative. Do not call tools, retry an action, or infer new workspace state. Produce one concise terminal response grounded only in these retained receipts; state any unresolved requirement plainly."
    };
    Some(format!(
        "# Durable tool-receipt recovery\n{instruction}\n\n{bounded}"
    ))
}

pub(super) fn agentic_task_protocol_pending(
    services: &crate::RuntimeServices,
    packet: &AgentTaskPacket,
) -> Result<bool, String> {
    let Some(agentic) = packet.agentic_binding.as_ref() else {
        return Ok(false);
    };
    if let harness_contract::agent::AgenticExecutionFocus::Coordination { wake_ref } =
        &agentic.focus
    {
        let projection = services
            .agent_action_service()
            .project_snapshot(&agentic.program_id)
            .map_err(|error| error.to_string())?;
        let (_, wake) = projection
            .coordination_wake_ref(wake_ref)
            .ok_or("coordination_recovery_wake_missing")?;
        let consumption = wake
            .coordination
            .as_ref()
            .ok_or("coordination_recovery_not_registered")?;
        if consumption.execution_id != packet.graph_id() || consumption.agent_id != agentic.agent_id
        {
            return Err("coordination_recovery_binding_mismatch".into());
        }
        return Ok(!consumption.settled
            && !projection.coordination_replied(wake_ref, packet.graph_id(), &agentic.agent_id));
    }
    let (task_id, mode) = match &agentic.focus {
        harness_contract::agent::AgenticExecutionFocus::TaskExecute { task_ref } => {
            (task_ref.as_str(), "execute")
        }
        harness_contract::agent::AgenticExecutionFocus::TaskReview { task_ref } => {
            (task_ref.as_str(), "review")
        }
        _ => return Ok(false),
    };
    let program_id = agentic.program_id.as_str();
    let agent_id = agentic.agent_id.as_str();
    let projection = services
        .agent_action_service()
        .project_snapshot(program_id)
        .map_err(|error| format!("Agent-first recovery projection failed: {error}"))?;
    let task = projection.tasks.get(task_id).ok_or_else(|| {
        format!("Agent-first recovery Program `{program_id}` has no Task `{task_id}`")
    })?;
    let business_generation = crate::agentic::registered_attempt_generation(
        task, agentic, packet.graph_id(),
        if mode == "review" { harness_contract::agent_action::AgentAttemptMode::Review }
        else { harness_contract::agent_action::AgentAttemptMode::Execute },
    );
    match mode {
        "execute" => Ok((matches!(
            task.status,
            crate::AgenticTaskStatus::Published | crate::AgenticTaskStatus::Rework
        ) && task.claimant.is_none()
            && task.claim_execution_id.is_none()
            && business_generation == Some(task.claim_generation))
            || (task.status == crate::AgenticTaskStatus::Claimed
                && task.claimant.as_deref() == Some(agent_id)
                && task.claim_execution_id.as_deref() == Some(packet.graph_id())
                && business_generation.and_then(|generation| generation.checked_add(1)) == Some(task.claim_generation))),
        "review" => Ok(task.status == crate::AgenticTaskStatus::Submitted
            && task.claimant.as_deref() != Some(agent_id)
            && business_generation == Some(task.review_generation)),
        _ => Err(format!(
            "Agent-first recovery packet has unsupported attempt mode `{mode}`"
        )),
    }
}

pub(super) struct AgentAutonomyCheckpoint {
    pub(super) prompt: String,
    pub(super) tool_ids: Vec<String>,
    pub(super) requires_tool_action: bool,
}

pub(super) fn autonomy_checkpoint_tool_plan(
    packet: &AgentTaskPacket,
    requires_tool_action: bool,
    requires_execution_tools: bool,
) -> Vec<String> {
    if !requires_tool_action {
        Vec::new()
    } else if requires_execution_tools {
        packet
            .allowed_tools
            .iter()
            .filter(|tool| tool.as_str() != "tool_search")
            .cloned()
            .collect()
    } else {
        ["task_claim", "message_publish"]
            .into_iter()
            .filter(|tool| packet.allowed_tools.iter().any(|allowed| allowed == tool))
            .map(str::to_string)
            .collect()
    }
}

pub(super) fn autonomy_continuation_may_advance(
    completion: harness_contract::goal::GoalCompletion,
) -> bool {
    completion == harness_contract::goal::GoalCompletion::Satisfied
}

/// Fingerprint only the durable checkpoint state that can justify another
/// continuation. Program revisions advance for ordinary topic/actions;
/// including that counter would let a model repeat the same required action
/// forever. Task state and unread entries remain part of the digest.
pub(super) fn autonomy_checkpoint_progress_digest(prompt: &str) -> String {
    let Some((_, payload)) = prompt.rsplit_once("\n\n") else {
        return format!("{:x}", Sha256::digest(prompt.as_bytes()));
    };
    let Ok(mut value) = serde_json::from_str::<serde_json::Value>(payload) else {
        return format!("{:x}", Sha256::digest(prompt.as_bytes()));
    };
    if let serde_json::Value::Object(object) = &mut value {
        object.remove("program_revision");
    }
    let canonical = serde_json::to_vec(&value).unwrap_or_else(|_| payload.as_bytes().to_vec());
    format!("{:x}", Sha256::digest(canonical))
}

/// Bind the liveness fuse to semantic execution progress as well as Program
/// state. Complex delegated work commonly needs several model turns to write,
/// run and repair an artifact before it can be committed. Program state stays
/// `Claimed` throughout that work, so a checkpoint-only digest incorrectly
/// treats genuine file/test progress as a loop. Volatile receipt identities
/// and sequence numbers are deliberately excluded: replaying the same read or
/// command still converges, while a new target or content digest earns another
/// bounded continuation.
pub(super) fn agent_autonomy_progress_digest(
    prompt: &str,
    receipts: &[ScopedToolExecutionReceipt],
) -> String {
    let mut semantic_receipts = BTreeSet::new();
    for receipt in receipts {
        let targets = receipt
            .observed_evidence
            .iter()
            .map(|evidence| format!("{:?}", evidence.target))
            .collect::<BTreeSet<_>>();
        semantic_receipts.insert(format!(
            "{:?}|{}|{:?}|{:?}|{:?}|{:?}",
            receipt.effect_kind,
            receipt.tool_name,
            receipt.resource_scopes,
            receipt.paths,
            receipt.after_digests,
            targets,
        ));
    }
    let stable_checkpoint = autonomy_checkpoint_progress_digest(prompt);
    let mut hasher = Sha256::new();
    hasher.update(stable_checkpoint.as_bytes());
    for receipt in semantic_receipts {
        hasher.update(b"\n");
        hasher.update(receipt.as_bytes());
    }
    format!("{:x}", hasher.finalize())
}

fn review_role_contract(review_carrier: bool) -> String {
    let mut contract = "Resolve only your bound independent review action with native tools. Read the submitted artifact body and relevant evidence, then issue task_review for this Task. Cite the delivered `artifact://` refs for the result and your own `tool://` read receipts for what you actually read. Do not claim, execute, or resubmit the Task, and do not take ownership of Program-level closure.".to_string();
    if review_carrier {
        contract.push(' ');
        contract.push_str(REVIEW_CARRIER_DUTY);
    }
    contract
}

pub(super) fn agent_autonomy_checkpoint(
    services: &Arc<RuntimeServices>,
    packet: &AgentTaskPacket,
) -> Result<Option<AgentAutonomyCheckpoint>, String> {
    let Some(agentic) = packet.agentic_binding.as_ref() else {
        // Generic ExecutionGraph/Team packets have no autonomous market. The
        // Agent-first Program is the sole collaboration control plane.
        return Ok(None);
    };
    if let harness_contract::agent::AgenticExecutionFocus::Coordination { wake_ref } =
        &agentic.focus
    {
        let projection = services
            .agent_action_service()
            .project_snapshot(&agentic.program_id)
            .map_err(|error| error.to_string())?;
        let (topic, wake) = projection
            .coordination_wake_ref(wake_ref)
            .ok_or("coordination_checkpoint_wake_missing")?;
        let consumption = wake
            .coordination
            .as_ref()
            .ok_or("coordination_checkpoint_not_registered")?;
        if consumption.execution_id != packet.graph_id()
            || consumption.agent_id != agentic.agent_id
            || consumption.membership_id != agentic.membership_id
        {
            return Err("coordination_checkpoint_binding_mismatch".into());
        }
        if consumption.settled
            || projection.coordination_replied(wake_ref, packet.graph_id(), &agentic.agent_id)
        {
            return Ok(None);
        }
        if projection.coordination_team_id_for(&agentic.agent_id, wake.revision)
            != Some(agentic.team_id.as_str())
        {
            return Err("coordination_checkpoint_scope_unavailable".into());
        }
        return Ok(Some(AgentAutonomyCheckpoint {
            prompt: format!(
                "Respond to the authorized coordination request through message_publish. Read relevant evidence and give a useful answer, challenge or actionable proposal; do not invent a reply or claim the original Task. Publish on `{topic}`, include `{wake_ref}` in refs, and ensure requester `{}` is a recipient (or use a public reply on this same authorized Topic). A durable response from your actual execution closes this opportunity; final prose alone does not.\n\n{}",
                wake.actor_id,
                serde_json::json!({"kind":"runtime_agent_autonomy_checkpoint", "attempt_mode":"coordination", "wake_ref":wake_ref, "request":wake})
            ),
            tool_ids: autonomy_checkpoint_tool_plan(packet, true, true),
            requires_tool_action: true,
        }));
    }
    let (task_id, mode) = match &agentic.focus {
        harness_contract::agent::AgenticExecutionFocus::TaskExecute { task_ref } => {
            (task_ref.as_str(), "execute")
        }
        harness_contract::agent::AgenticExecutionFocus::TaskReview { task_ref } => {
            (task_ref.as_str(), "review")
        }
        _ => return Ok(None),
    };
    let program_id = agentic.program_id.as_str();
    let agent_id = agentic.agent_id.as_str();
    let projection = services
        .agent_action_service()
        .project_snapshot(program_id)
        .map_err(|error| format!("load Agent-first autonomy checkpoint: {error}"))?;
    let _member = projection
        .agents
        .get(agent_id)
        .ok_or_else(|| format!("Agent-first Program `{program_id}` has no member `{agent_id}`"))?;
    if projection
        .membership_for(agent_id, &agentic.team_id)
        .is_none_or(|membership| membership.membership_id != agentic.membership_id)
    {
        return Err("Agent-first packet membership no longer matches Program".to_string());
    }
    let task = projection
        .tasks
        .get(task_id)
        .ok_or_else(|| format!("Agent-first Program `{program_id}` has no Task `{task_id}`"))?;
    let review_carrier_wait = projection
        .unresolved
        .iter()
        .find(|reason| {
            crate::agentic::order_contract::goal_waits_on_original_intent_review(reason)
        });
    let review_carrier = mode == "review"
        && crate::agentic::order_contract::is_review_carrier(
            task,
            review_carrier_wait.map(String::as_str),
        );
    // Execution ownership is Team-scoped, while review independence is
    // deliberately allowed (and preferentially scheduled) across Teams.  Do
    // not reuse the execution ownership fence for review packets: doing so
    // lets the review action commit and then falsely fails the physical Agent
    // graph at the next checkpoint.
    if mode == "execute" && !projection.agent_is_active_in(agent_id, &task.team_id) {
        return Err("Agent-first packet member is outside the bound Task Team".to_string());
    }
    let topic_ref = projection
        .teams
        .get(&task.team_id)
        .map(|team| team.topic_ref.as_str())
        .ok_or_else(|| "Agent-first bound Task Team has no topic".to_string())?;
    let already_declined =
        projection.declined_task_opportunity(task_id, agent_id, None, Some(packet.graph_id()));
    let mut actions = Vec::new();
    let mut requires_execution_tools = false;
    match (mode, task.status) {
        ("execute", crate::AgenticTaskStatus::Published | crate::AgenticTaskStatus::Rework)
            if task.claimant.is_none()
                && task.claim_execution_id.is_none()
                && !already_declined =>
        {
            actions.push(serde_json::json!({
                "action": "decide_claim_or_decline",
                "task_ref": task.task_id,
                "options": [
                    {
                        "tool": "task_claim",
                        "input": {
                            "task_ref": task.task_id,
                            "reason": "This bounded task fits my Runtime-attested role and capabilities"
                        }
                    },
                    {
                        "tool": "message_publish",
                        "input": {
                            "topic_ref": topic_ref,
                            "summary": "Explain the role/capability mismatch for this opportunity",
                            "content_ref": null,
                            "refs": [task.task_id],
                            "intent": {"task_ref": task.task_id, "kind": "decline"}
                        }
                    }
                ]
            }));
        }
        ("execute", crate::AgenticTaskStatus::Claimed)
            if task.claimant.as_deref() == Some(agent_id)
                && task.claim_execution_id.as_deref() == Some(packet.graph_id()) =>
        {
            requires_execution_tools = true;
            actions.push(serde_json::json!({
                "action": "execute_submit",
                "task_ref": task.task_id,
                "objective": task.objective,
                "acceptance": task.acceptance,
                "required_protocol": ["task_submit"],
                "submission_contract": "Write the complete report as normal response text, then prefer one task_submit with deliverable selecting that report or the latest saved report from this same Task, Agent, and attempt. Use artifact_commit first only for file or multipart deliverables. When you commit an artifact as the deliverable, its BODY must contain the deliverable text itself - every fact, `crates/...` path and anchor the acceptance names - not a summary or a pointer: an independent reviewer judges the body (run114 reworked five submissions whose artifact body carried only a summary). Submit real evidence and explicit unresolved items; an empty or invalid report selection is still rejected.",
                "claim_execution_id": packet.graph_id(),
            }));
        }
        ("review", crate::AgenticTaskStatus::Submitted)
            if task.claimant.as_deref() != Some(agent_id) =>
        {
            requires_execution_tools = true;
            actions.push(serde_json::json!({
                "action": "inspect_and_review",
                "task_ref": task.task_id,
                "acceptance": task.acceptance,
                "artifact_refs": task.artifact_refs,
                "evidence_refs": task.evidence_refs,
                // A verdict is only independent if it is grounded in the
                // submitted body, not in metadata. Read each artifact body
                // first, then decide; the read tools are in this contract.
                "required_protocol": [
                    "read every submitted artifact body with `read_ref` on the artifact:// reference or `evidence_retrieve` before judging; metadata alone is not evidence",
                    "then issue exactly one independent task_review verdict"
                ],
                "tool": "task_review",
            }));
        }
        ("execute" | "review", _) => {}
        _ => {
            return Err(format!(
                "Agent-first packet has unsupported attempt mode `{mode}`"
            ));
        }
    }

    if actions.is_empty() {
        return Ok(None);
    }
    let checkpoint = serde_json::to_string(&serde_json::json!({
        "kind": "runtime_agent_autonomy_checkpoint",
        "program_revision": projection.revision,
        "attested_agent_instance_id": agent_id,
        "attempt_mode": mode,
        "task_ref": task_id,
        "required_actions": actions,
    }))
    .map_err(|error| format!("serialize Agent autonomy checkpoint: {error}"))?;
    let requires_tool_action = !actions.is_empty();
    let tool_ids =
        autonomy_checkpoint_tool_plan(packet, requires_tool_action, requires_execution_tools);
    let role_contract = match mode {
        "execute" => "Resolve only your bound execution action with native tools. If the Task fits, actively task_claim it before substantive execution; otherwise use the supplied message_publish decline option so the Team can reassign or replan. After claiming, write the complete report as normal response text and prefer one task_submit with deliverable selecting that report or the latest saved report from this same Task, Agent, and attempt. Use artifact_commit first only for file or multipart deliverables. Submit real evidence and explicit unresolved items.".to_string(),
        "review" => review_role_contract(review_carrier),
        _ => unreachable!("checkpoint mode was validated above"),
    };
    Ok(Some(AgentAutonomyCheckpoint {
        prompt: format!(
            "Runtime safe checkpoint committed after your prior model round. It contains only canonical Agent-first Program/Task state. New authorized Topic entries are delivered separately at actual model safe points. {role_contract} Do not invent identities, revisions, artifacts, sources, or completion. Preserve the substance and evidence of your earlier result and return a complete updated answer after the checkpoint is closed.\n\n{checkpoint}"
        ),
        tool_ids,
        requires_tool_action,
    }))
}

/// Private result of the original Agent packet ceiling evaluation.
/// This is not a committed refusal or permission to dispatch.
#[derive(Debug)]
pub(crate) struct OriginalPacketScopeDenial {
    request: crate::RuntimeToolExecutionRequest,
    scopes: Vec<String>,
    workspace_root: std::path::PathBuf,
    violation: String,
    store: std::sync::Weak<crate::runtime_event_store::RuntimeEventStore>,
}
impl OriginalPacketScopeDenial {
    pub(crate) fn request(&self) -> &crate::RuntimeToolExecutionRequest { &self.request }
    pub(crate) fn scopes(&self) -> &[String] { &self.scopes }
    pub(crate) fn workspace_root(&self) -> &std::path::Path { &self.workspace_root }
    pub(crate) fn violation(&self) -> &str { &self.violation }
    pub(crate) fn belongs_to(&self, store: &std::sync::Arc<crate::runtime_event_store::RuntimeEventStore>) -> bool {
        self.store.upgrade().is_some_and(|original| std::sync::Arc::ptr_eq(&original, store))
    }
}

impl ScopedRuntimeToolExecutor {
    fn bind_original_bounded_request(
        &self,
        request: &mut crate::RuntimeToolExecutionRequest,
    ) -> Result<(), ToolError> {
        #[cfg(any(test, feature = "test-fixtures"))]
        let trace_request = (request.parent_execution.as_ref().map(|p| p.execution_id.chars().take(64).collect::<String>()),
            request.parent_execution.as_ref().map(|p| p.node_id.chars().take(64).collect::<String>()),
            request.parent_execution_attempt, request.tool_use_id.chars().take(64).collect::<String>());
        #[cfg(any(test, feature = "test-fixtures"))]
        let trace = |stage: &'static str| {
            if std::env::var_os("COWD_R622_TRACE").is_some() {
                crate::execution_core::graph::k05_trace_emit(format!(
                    "r622_toolbatch phase=bounded_request_binding parent_graph={:?} parent_node={:?} parent_attempt={:?} call={:?} stage={}",
                    trace_request.0, trace_request.1, trace_request.2, trace_request.3, stage));
            }
        };
        if !self.allowed_tools.contains(&request.tool_name)
            || request.session_id.as_deref() != Some(self.session_id.as_str())
            || request.policy_revision != self.policy_revision
            || request.sandbox_posture != self.sandbox_posture
            || request.parent_execution.as_ref().is_none_or(|parent|
                parent.execution_id != self.execution_id || parent.node_id != self.node_id)
            || request.parent_execution_attempt != Some(self.attempt)
        {
            #[cfg(any(test, feature = "test-fixtures"))] trace("packet_identity"); return Err(ToolError::new("bounded process does not match the original Agent packet"));
        }
        let binding = request.step_binding.as_ref()
            .ok_or_else(|| { #[cfg(any(test, feature = "test-fixtures"))] trace("step_missing"); ToolError::new("bounded process original Step missing") })?;
        let step = binding.resolve(self.host.pin_step_catalog())
            .map_err(|error| { #[cfg(any(test, feature = "test-fixtures"))] trace("step_resolve"); ToolError::new(error.to_string()) })?;
        step.validate_call(&binding.origin, &self.session_id, &request.tool_use_id,
            &request.tool_name, &request.input, chrono::Utc::now().timestamp_millis())
            .map_err(|error| { #[cfg(any(test, feature = "test-fixtures"))] trace("step_validate"); ToolError::new(error.to_string()) })?;
        let input = harness_contract::step::parse_strict_json(&request.input)
            .map_err(|error| { #[cfg(any(test, feature = "test-fixtures"))] trace("input_parse"); ToolError::new(error.to_string()) })?;
        let effect = step.lease().describe_effect(&request.tool_name, &input);
        if !tools::tool_orchestrator::effect_is_bounded_read_only_compute(&effect)
            || request.compiled_invocation.as_ref().is_none_or(|invocation| invocation.effect != effect)
        {
            #[cfg(any(test, feature = "test-fixtures"))] trace("step_effect"); return Err(ToolError::new("bounded process differs from its original Step effect"));
        }
        if self.host.delegated_tool_effect_descriptor(&request.tool_name, &input).as_ref() != Some(&effect) {
            #[cfg(any(test, feature = "test-fixtures"))] trace("host_effect"); return Err(ToolError::new("bounded process host effect differs from original Step"));
        }
        let normalized = normalize_delegated_resource_paths(&request.tool_name, &request.input,
            &self.workspace_root, &self.path_identity_resolver, self.resource_scopes.as_deref()).map_err(|error| { #[cfg(any(test, feature = "test-fixtures"))] trace("normalize"); error })?;
        if harness_contract::step::parse_strict_json(&normalized)
            .map_err(|error| { #[cfg(any(test, feature = "test-fixtures"))] trace("normalized_parse"); ToolError::new(error.to_string()) })? != input {
            #[cfg(any(test, feature = "test-fixtures"))] trace("normalized_mismatch"); return Err(ToolError::new("bounded process normalized input requires replan"));
        }
        if let Some(scopes) = self.resource_scopes.as_deref() {
            self.enforce_original_effect_ceiling(&request.tool_name, &input, &effect, scopes).map_err(|error| {
                #[cfg(any(test, feature = "test-fixtures"))] trace("scope_ceiling");
                if error.is_unknown() { return error; }
                let Some(original) = self.commit_service.as_ref() else { return error; };
                let fact = OriginalPacketScopeDenial { request: request.clone(), scopes: scopes.to_vec(),
                    workspace_root: self.workspace_root.clone(), violation: error.to_string(),
                    store: original.original_store_weak() };
                error.with_original_packet_scope_denial(std::sync::Arc::new(fact))
            })?;
        }
        if let Some(authorization) = &request.authorization {
            step.lease().validate_authorization(authorization, &request.tool_name, &input)
                .map_err(|error| { #[cfg(any(test, feature = "test-fixtures"))] trace("authorization"); ToolError::new(error.to_string()) })?;
        }
        request.authorized_scopes = self.authorized_scopes_for_tool();
        request.memory_context = Some(self.memory_context.clone());
        request.reality_context = self.reality_context.clone();
        request.model_lease = Some(self.model_lease.clone());
        request.managed_invocation = self.managed_invocation.clone();
        request.evaluation_isolated = self.evaluation_isolated();
        Ok(())
    }

    fn check_original_bounded_request(&self, request: &crate::RuntimeToolExecutionRequest)
        -> Result<(), ToolError> {
        if request.authorization.is_none() {
            return Err(ToolError::new("bounded process original authorization missing"));
        }
        let mut rebound = request.clone();
        self.bind_original_bounded_request(&mut rebound)?;
        if serde_json::to_value(&rebound).map_err(|error| ToolError::new(error.to_string()))?
            != serde_json::to_value(request).map_err(|error| ToolError::new(error.to_string()))? {
            return Err(ToolError::new("bounded process original packet context changed"));
        }
        Ok(())
    }

    fn project_search_output(
        &self,
        lease: &tools::ToolHostLease,
        ceiling: harness_contract::tool::ToolPermissionMode,
        input: &str,
    ) -> Result<String, ToolError> {
        let value: serde_json::Value =
            serde_json::from_str(input).map_err(|error| ToolError::new(error.to_string()))?;
        let query = value
            .get("query")
            .and_then(serde_json::Value::as_str)
            .ok_or_else(|| ToolError::new("search query is required"))?;
        let max_results = value
            .get("max_results")
            .filter(|value| !value.is_null())
            .map(|value| {
                value
                    .as_u64()
                    .and_then(|value| usize::try_from(value).ok())
                    .ok_or_else(|| ToolError::new("invalid search max_results"))
            })
            .transpose()?
            .unwrap_or(5)
            .max(1);
        let permitted = self.tool_discovery_receipt_for_step(lease, ceiling);
        let permitted_ids = permitted
            .descriptors
            .iter()
            .map(|descriptor| descriptor.canonical_id.as_str())
            .collect::<BTreeSet<_>>();
        let mut ranked = lease.search(query, usize::MAX);
        ranked
            .descriptors
            .retain(|descriptor| permitted_ids.contains(descriptor.canonical_id.as_str()));
        ranked.descriptors.truncate(max_results);
        ranked.activation_candidates = ranked
            .descriptors
            .iter()
            .filter(|descriptor| {
                permitted
                    .activation_candidates
                    .contains(&descriptor.canonical_id)
            })
            .map(|descriptor| descriptor.canonical_id.clone())
            .collect();
        serde_json::to_string(&ranked).map_err(|error| ToolError::new(error.to_string()))
    }

    #[cfg(test)]
    fn test_compiled_step_binding(&self, call_id: &str) -> crate::step_snapshot::StepCallBinding {
        let lease = tools::ToolHost::builtin("fixture-compiled-step", &self.workspace_root)
            .pin_snapshot();
        let definitions = lease
            .snapshot()
            .catalog
            .definitions(Some(&self.allowed_tools))
            .into_iter()
            .map(|definition| crate::ProviderToolDefinition {
                name: definition.name,
                description: definition.description,
                input_schema: definition.input_schema,
            })
            .collect::<Vec<_>>();
        let step = Arc::new(
            crate::step_snapshot::BoundStep::bind(
                serde_json::from_value(serde_json::json!({
                    "step_id": format!("{}:fixture-step", self.node_id),
                    "session_id": self.session_id,
                    "turn_id": "fixture-turn",
                    "execution_id": self.execution_id,
                    "run_ref": self.execution_id,
                    "actor_ref": "fixture-agent",
                    "attempt": self.attempt,
                    "build_ref": "compiled-fixture"
                }))
                .expect("fixture step identity"),
                lease,
                &definitions,
                &serde_json::json!({}),
                &serde_json::json!({}),
                BTreeMap::new(),
                chrono::Utc::now().timestamp_millis() + 60_000,
            )
            .expect("fixture BoundStep"),
        );
        crate::step_snapshot::StepCallBinding::provider(step, call_id)
    }

    #[cfg(test)]
    pub(super) async fn execute_test_compiled_scoped(
        &self,
        tool_name: &str,
        input: &str,
        call_id: &str,
    ) -> Result<String, ToolError> {
        let binding = self.test_compiled_step_binding(call_id);
        self.execute_scoped_bound(tool_name, input, None, Some(call_id), Some(&binding))
            .await
    }

    #[cfg(test)]
    pub(super) async fn execute_test_compiled_authorized_output(
        &self,
        authorization: &harness_contract::tool::ToolExecutionAuthorization,
        tool_name: &str,
        input: &str,
        call_id: &str,
    ) -> Result<harness_contract::context::ToolOutputDraft, ToolError> {
        if authorization.tool_id != tool_name {
            return Err(ToolError::new(
                "agent tool authorization does not match the allowed tool request",
            ));
        }
        if !self.allowed_tools.contains(tool_name) {
            return Err(ToolError::new(
                "agent tool authorization does not match the allowed tool request",
            ));
        }
        let normalized_input = normalize_delegated_resource_paths(
            tool_name,
            input,
            &self.workspace_root,
            &self.path_identity_resolver,
            self.resource_scopes.as_deref(),
        )?;
        self.enforce_resource_ceiling(tool_name, &normalized_input)?;
        let binding = self.test_compiled_step_binding(call_id);
        self.execute_scoped_bound(
            tool_name,
            &normalized_input,
            Some(authorization.clone()),
            Some(call_id),
            Some(&binding),
        )
        .await
        .map(|output| delegated_tool_draft(output, None, tool_name))
    }
}

#[async_trait::async_trait]
impl ToolExecutor for ScopedRuntimeToolExecutor {
    /// The member executor executes a path-normalized input, so the turn's
    /// calls are normalized here with this executor's own existing
    /// normalization and its own workspace root - the same function and the
    /// same root the execution side uses, never a second rule set.
    fn normalize_turn_tool_input(&self, tool_name: &str, input: &str) -> Result<String, ToolError> {
        normalize_delegated_resource_paths(
            tool_name,
            input,
            &self.workspace_root,
            &self.path_identity_resolver,
            self.resource_scopes.as_deref(),
        )
    }

    fn bind_bounded_process_request(&self, request: &mut crate::RuntimeToolExecutionRequest)
        -> Result<(), ToolError> {
        self.bind_original_bounded_request(request)
    }

    fn bounded_process_authority(&self, request: &crate::RuntimeToolExecutionRequest)
        -> Result<crate::tool_host::BoundedProcessAuthority, ToolError> {
        self.check_original_bounded_request(request)?;
        self.host.bounded_process_authority(request)
    }

    fn bounded_process_lease(&self, request: &crate::RuntimeToolExecutionRequest)
        -> Result<tools::ToolHostLease, ToolError> {
        self.check_original_bounded_request(request)?;
        self.host.bounded_process_lease(request)
    }

    fn bounded_process_plane(&self) -> Option<Arc<crate::ToolExecutionPlane>> {
        self.host.bounded_process_plane().filter(|plane|
            Arc::ptr_eq(plane.scope_locks(), &self.scope_locks))
    }

    fn durable_tool_effect_parent(
        &self,
    ) -> Option<(
        harness_contract::execution_graph::ExecutionParentBinding,
        u32,
    )> {
        Some((
            harness_contract::execution_graph::ExecutionParentBinding {
                execution_id: self.execution_id.clone(),
                node_id: self.node_id.clone(),
            },
            self.attempt,
        ))
    }

    fn pin_step_catalog(&self) -> Option<tools::ToolHostLease> {
        self.host.pin_step_catalog()
    }

    fn prepare_step_catalog(
        &self,
        ceiling: harness_contract::tool::ToolPermissionMode,
    ) -> Result<Option<tools::ToolHostLease>, ToolError> {
        let lease = self.host.pin_step_catalog().ok_or_else(|| {
            ToolError::new("agent_tool_inventory_drift: live ToolHost catalog unavailable")
        })?;
        let receipt = self.tool_discovery_receipt_for_step(&lease, ceiling);
        let eligible = receipt
            .activation_candidates
            .into_iter()
            .collect::<BTreeSet<_>>();
        if eligible != self.allowed_tools {
            return Err(ToolError::new("agent_tool_inventory_drift: allowed catalog permission/resource intersection changed"));
        }
        let exposed = self
            .host
            .delegated_tool_definitions(&self.allowed_tools.iter().cloned().collect::<Vec<_>>());
        for definition in lease
            .snapshot()
            .catalog
            .definitions(Some(&self.allowed_tools))
        {
            if !exposed.iter().any(|actual| {
                actual.name == definition.name
                    && actual.input_schema == definition.input_schema
                    && actual.description == definition.description
            }) {
                return Err(ToolError::new(
                    "agent_tool_inventory_drift: host exposure differs from catalog",
                ));
            }
        }
        Ok(Some(lease))
    }

    fn tool_discovery_receipt_for_step(
        &self,
        lease: &tools::ToolHostLease,
        ceiling: harness_contract::tool::ToolPermissionMode,
    ) -> harness_contract::tool::ToolDiscoveryReceipt {
        let mut receipt = lease.catalog_receipt();
        let mut requested = self.allowed_tools.clone();
        requested.insert("tool_search".into());
        let exposed = self
            .host
            .delegated_tool_definitions(&requested.iter().cloned().collect::<Vec<_>>());
        let mut actual = BTreeMap::new();
        for definition in &exposed {
            actual
                .entry(definition.name.as_str())
                .and_modify(|entry| *entry = None)
                .or_insert(Some(definition));
        }
        let projection =
            crate::tool_host::DelegatedCatalogProjection::new(lease, &receipt, &requested);
        let descriptors = projection
            .definitions()
            .filter(|definition| definition.name != "checkpoint")
            .filter(|definition| {
                actual
                    .get(definition.name.as_str())
                    .and_then(|entry| *entry)
                    .is_some_and(|exposed| {
                        exposed.input_schema == definition.input_schema
                            && exposed.description == definition.description
                    })
            })
            .filter_map(|definition| {
                projection.discover(
                    definition,
                    &requested,
                    ceiling,
                    self.resource_scopes.as_deref(),
                )
            })
            .collect::<Vec<_>>();
        receipt.activation_candidates = descriptors
            .iter()
            .filter(|descriptor| self.allowed_tools.contains(&descriptor.canonical_id))
            .map(|descriptor| descriptor.canonical_id.clone())
            .collect();
        receipt.descriptors = descriptors;
        receipt.query = "delegated-agent".into();
        receipt
    }

    async fn execute_output(
        &self,
        tool_name: &str,
        input: &str,
    ) -> Result<harness_contract::context::ToolOutputDraft, ToolError> {
        if tool_name == "tool_search" {
            let query = serde_json::from_str::<serde_json::Value>(input)
                .ok()
                .and_then(|value| {
                    value
                        .get("query")
                        .and_then(serde_json::Value::as_str)
                        .map(str::to_string)
                })
                .unwrap_or_default();
            let mut receipt = self.tool_discovery_receipt();
            receipt.query = query;
            return serde_json::to_string(&receipt)
                .map(|output| delegated_tool_draft(output, None, tool_name))
                .map_err(|error| {
                    ToolError::new(format!("serialize agent tool discovery: {error}"))
                });
        }
        if tool_name == "checkpoint" {
            return Err(ToolError::new(
                "checkpoint_create is a Runtime-internal mutation guard and cannot be invoked by the delegated model",
            ));
        }
        if !self.allowed_tools.contains(tool_name) {
            return Err(ToolError::new(format!(
                "tool `{tool_name}` is outside the AgentTaskPacket allow-list"
            )));
        }
        reject_orchestrated_tools_outside_allow_list(&self.allowed_tools, tool_name, input)?;
        let normalized_input = normalize_delegated_resource_paths(
            tool_name,
            input,
            &self.workspace_root,
            &self.path_identity_resolver,
            self.resource_scopes.as_deref(),
        )?;
        self.enforce_resource_ceiling(tool_name, &normalized_input)?;
        self.execute_scoped(tool_name, &normalized_input, None, None)
            .await
            .map(|output| delegated_tool_draft(output, None, tool_name))
    }

    fn tool_discovery_receipt(&self) -> harness_contract::tool::ToolDiscoveryReceipt {
        use harness_contract::tool::{ToolDescriptorHealth, ToolDiscoveryReceipt};

        let Some(lease) = self.host.pin_step_catalog() else {
            return ToolDiscoveryReceipt {
                query: "delegated-agent".into(),
                catalog_revision: 0,
                descriptors: Vec::new(),
                activation_candidates: Vec::new(),
            };
        };
        let mut receipt = lease.catalog_receipt();
        receipt.descriptors.retain(|descriptor| {
            descriptor.health == ToolDescriptorHealth::Healthy
                && descriptor.canonical_id != "checkpoint"
                && (descriptor.canonical_id == "tool_search"
                    || self.allowed_tools.contains(&descriptor.canonical_id))
        });
        let mut candidates = receipt
            .descriptors
            .iter()
            .filter(|descriptor| self.allowed_tools.contains(&descriptor.canonical_id))
            .map(|descriptor| descriptor.canonical_id.clone())
            .collect::<Vec<_>>();
        candidates.sort();
        ToolDiscoveryReceipt {
            query: "delegated-agent".to_string(),
            catalog_revision: receipt.catalog_revision,
            descriptors: receipt.descriptors,
            activation_candidates: candidates,
        }
    }

    fn registered_tool_effect(
        &self,
        tool_name: &str,
        input: &serde_json::Value,
    ) -> Option<harness_contract::tool::ToolEffectDescriptor> {
        if tool_name == "checkpoint" {
            let input = self.internal_checkpoint_input(input.clone()).ok()?;
            if let Some(lease) = self.host.pin_step_catalog() {
                return Some(lease.describe_effect(tool_name, &input));
            }
            if let Some(descriptor) = self
                .host
                .delegated_tool_effect_descriptor(tool_name, &input)
            {
                return Some(descriptor);
            }
            let builtin =
                tools::ToolHost::builtin("runtime-checkpoint", &self.workspace_root).pin_snapshot();
            return Some(builtin.describe_effect(tool_name, &input));
        }
        if tool_name == "tool_search" {
            let lease = self.host.pin_step_catalog()?;
            lease.snapshot().catalog.canonical_name(tool_name)?;
            return Some(lease.describe_effect(tool_name, input));
        }
        self.allowed_tools.contains(tool_name).then(|| {
            let normalized = normalize_delegated_resource_value(
                tool_name,
                input.clone(),
                &self.workspace_root,
                &self.path_identity_resolver,
                self.resource_scopes.as_deref(),
            );
            self.host
                .delegated_tool_effect_descriptor(tool_name, &normalized)
        })?
    }

    async fn execute_authorized_output(
        &self,
        authorization: &harness_contract::tool::ToolExecutionAuthorization,
        tool_name: &str,
        input: &str,
    ) -> Result<harness_contract::context::ToolOutputDraft, ToolError> {
        if tool_name == "tool_search" {
            return Err(ToolError::new("production_tool_origin_required"));
        }
        if authorization.tool_id != tool_name {
            return Err(ToolError::new(
                "agent tool authorization does not match the allowed tool request",
            ));
        }
        if tool_name == "checkpoint" {
            return self
                .execute_internal_checkpoint(input, authorization.clone(), None)
                .await
                .map(|output| delegated_tool_draft(output, None, tool_name));
        }
        // Runtime-owned collaborative tools must be delegated back to the
        // Gateway RuntimeExecutionHost. They are not pure ToolHost adapters;
        // letting them fall through would fail every required Team node with
        // "has no ToolHost implementation adapter".
        if matches!(
            tool_name,
            "evidence_retrieve"
                | "working_context"
                | "private_note"
                | "artifact_publish"
                | "artifact_materialize"
        ) || is_agent_action_tool(tool_name)
        {
            if !self.allowed_tools.contains(tool_name) {
                return Err(ToolError::new(
                    "agent tool authorization does not match the allowed tool request",
                ));
            }
            return self
                .execute_delegated_runtime_tool(tool_name, input, authorization.clone(), None)
                .await
                .map(|output| delegated_tool_draft(output, None, tool_name));
        }
        if !self.allowed_tools.contains(tool_name) {
            return Err(ToolError::new(
                "agent tool authorization does not match the allowed tool request",
            ));
        }
        reject_orchestrated_tools_outside_allow_list(&self.allowed_tools, tool_name, input)?;
        let normalized_input = normalize_delegated_resource_paths(
            tool_name,
            input,
            &self.workspace_root,
            &self.path_identity_resolver,
            self.resource_scopes.as_deref(),
        )?;
        self.enforce_resource_ceiling(tool_name, &normalized_input)?;
        self.execute_scoped(
            tool_name,
            &normalized_input,
            Some(authorization.clone()),
            None,
        )
        .await
        .map(|output| delegated_tool_draft(output, None, tool_name))
    }

    fn available_tool_names(&self) -> Vec<String> {
        std::iter::once("tool_search".to_string())
            .chain(self.allowed_tools.iter().cloned())
            .collect()
    }

    fn observed_evidence_snapshot(&self) -> Vec<harness_contract::context::ObservedEvidence> {
        self.receipts
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .iter()
            .flat_map(|receipt| receipt.observed_evidence.iter().cloned())
            .collect()
    }

    fn owns_durable_tool_effect(&self, tool_name: &str) -> bool {
        if tool_name == "artifact_materialize" {
            return self.tool_batch.is_some() && self.allowed_tools.contains(tool_name);
        }
        self.commit_service.is_some()
            && self.allowed_tools.contains(tool_name)
            && !matches!(
                tool_name,
                "tool_search"
                    | "evidence_retrieve"
                    | "working_context"
                    | "private_note"
                    | "artifact_publish"
                    | "artifact_materialize"
            )
            && !is_agent_action_tool(tool_name)
    }

    fn owns_tool_resource_admission(&self, tool_name: &str) -> bool {
        self.tool_batch.is_some()
            && tool_name != "checkpoint"
            && self.owns_durable_tool_effect(tool_name)
    }

    fn model_delivery_requirement(
        &self,
        tool_name: &str,
        input: &str,
    ) -> crate::ToolModelDeliveryRequirement {
        crate::ToolModelDeliveryRequirement::exact(
            self.provider_model_obligation_ids(tool_name, input),
        )
    }

    async fn execute_authorized_invocation_output(
        &self,
        provider_invocation_id: &str,
        authorization: &harness_contract::tool::ToolExecutionAuthorization,
        tool_name: &str,
        input: &str,
    ) -> Result<harness_contract::context::ToolOutputDraft, ToolError> {
        self.execute_step_authorized_invocation_output(
            None,
            provider_invocation_id,
            authorization,
            tool_name,
            input,
        )
        .await
    }

    async fn execute_step_authorized_invocation_output(
        &self,
        binding: Option<&crate::step_snapshot::StepCallBinding>,
        provider_invocation_id: &str,
        authorization: &harness_contract::tool::ToolExecutionAuthorization,
        tool_name: &str,
        input: &str,
    ) -> Result<harness_contract::context::ToolOutputDraft, ToolError> {
        if tool_name == "tool_search" && binding.is_none() {
            return Err(ToolError::new("production_tool_origin_required"));
        }
        if binding.is_none() && self.host.pin_step_catalog().is_some() {
            return Err(ToolError::new("production_tool_origin_required"));
        }
        if tool_name == "checkpoint" {
            if binding.is_some_and(|binding| {
                !matches!(
                    binding.origin.source,
                    harness_contract::step::CallSource::SystemDerived { .. }
                )
            }) {
                return Err(ToolError::new(
                    "checkpoint requires a Runtime SystemDerived origin",
                ));
            }
            return self
                .execute_internal_checkpoint(input, authorization.clone(), binding)
                .await
                .map(|output| delegated_tool_draft(output, None, tool_name));
        }
        if matches!(
            tool_name,
            "evidence_retrieve"
                | "working_context"
                | "private_note"
                | "artifact_publish"
                | "artifact_materialize"
        ) || is_agent_action_tool(tool_name)
        {
            // Pointer-based tools (working_context / evidence_retrieve /
            // artifact_publish) already hand the model a ref, so the generic
            // retrieval hint is correct for them.
            if binding.is_some() && tool_name != "checkpoint" {
                if authorization.tool_id != tool_name || !self.allowed_tools.contains(tool_name) {
                    return Err(ToolError::new(
                        "agent tool authorization does not match the allowed tool request",
                    ));
                }
                return self
                    .execute_delegated_runtime_tool(
                        tool_name,
                        input,
                        authorization.clone(),
                        binding,
                    )
                    .await
                    .map(|output| {
                        delegated_tool_draft(output, Some(provider_invocation_id), tool_name)
                    });
            }
            return self
                .execute_authorized_output(authorization, tool_name, input)
                .await;
        }
        if authorization.tool_id != tool_name
            || (!self.allowed_tools.contains(tool_name)
                && !(tool_name == "tool_search" && self.has_tool(tool_name)))
        {
            return Err(ToolError::new(
                "agent tool authorization does not match the allowed tool request",
            ));
        }
        reject_orchestrated_tools_outside_allow_list(&self.allowed_tools, tool_name, input)?;
        let normalized_input = normalize_delegated_resource_paths(
            tool_name,
            input,
            &self.workspace_root,
            &self.path_identity_resolver,
            self.resource_scopes.as_deref(),
        )?;
        self.enforce_resource_ceiling(tool_name, &normalized_input)?;
        let search_step = if tool_name == "tool_search" {
            Some(
                binding
                    .ok_or_else(|| ToolError::new("production_tool_origin_required"))?
                    .resolve(self.host.pin_step_catalog())
                    .map_err(|error| ToolError::new(error.to_string()))?,
            )
        } else {
            None
        };
        let output = self
            .execute_scoped_bound(
                tool_name,
                &normalized_input,
                Some(authorization.clone()),
                Some(provider_invocation_id),
                binding,
            )
            .await?;
        let output = if let Some(step) = search_step {
            self.project_search_output(
                step.lease(),
                authorization.authorization_lease.ceiling,
                &normalized_input,
            )?
        } else {
            output
        };
        Ok(delegated_tool_draft(
            output,
            Some(provider_invocation_id),
            tool_name,
        ))
    }

    fn has_tool(&self, tool_name: &str) -> bool {
        (matches!(tool_name, "tool_search" | "checkpoint")
            || self.allowed_tools.contains(tool_name))
            && self.host.pin_step_catalog().is_some_and(|lease| {
                lease
                    .snapshot()
                    .catalog
                    .canonical_name(tool_name)
                    .as_deref()
                    == Some(tool_name)
                    && lease
                        .catalog_receipt()
                        .descriptors
                        .iter()
                        .any(|descriptor| {
                            descriptor.canonical_id == tool_name
                                && descriptor.health
                                    == harness_contract::tool::ToolDescriptorHealth::Healthy
                        })
            })
    }

    fn classify_tool_safety(
        &self,
        tool_name: &str,
        input: &str,
    ) -> Option<crate::ToolSafetyCategory> {
        if !self.allowed_tools.contains(tool_name) {
            return None;
        }
        let input = serde_json::from_str::<serde_json::Value>(input).ok()?;
        self.host
            .delegated_tool_effect_descriptor(tool_name, &input)
            .map(|effect| crate::ToolSafetyCategory::from_effect(&effect))
    }
}

/// A composite orchestration tool dispatches sub-calls from inside the tools
/// crate, which would otherwise bypass this executor's `allowed_tools` check.
/// Validate every requested sub-call up front so the whole call fails closed
/// before any sub-call executes.
pub(super) fn reject_orchestrated_tools_outside_allow_list(
    allowed: &std::collections::BTreeSet<String>,
    tool_name: &str,
    input: &str,
) -> Result<(), ToolError> {
    let parsed =
        serde_json::from_str::<serde_json::Value>(input).unwrap_or(serde_json::Value::Null);
    match tools::requested_sub_call_tools(tool_name, &parsed) {
        tools::SubCallAuthorization::NotOrchestration => Ok(()),
        tools::SubCallAuthorization::Invalid(reason) => Err(ToolError::new(reason)),
        tools::SubCallAuthorization::Requires(names) => {
            for name in names {
                if !allowed.contains(&name) {
                    return Err(ToolError::new(format!(
                        "orchestrated tool `{name}` is outside the AgentTaskPacket allow-list"
                    )));
                }
            }
            Ok(())
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeSet;

    fn allowed(names: &[&str]) -> BTreeSet<String> {
        names.iter().map(|name| (*name).to_string()).collect()
    }

    #[test]
    fn review_role_contract_only_assigns_carrier_duty_to_true_carrier() {
        let ordinary = review_role_contract(false);
        assert!(ordinary.contains("task_review"), "{ordinary}");
        assert!(!ordinary.contains(REVIEW_CARRIER_DUTY), "{ordinary}");
        let carrier = review_role_contract(true);
        assert!(carrier.contains(REVIEW_CARRIER_DUTY), "{carrier}");
    }

    #[test]
    fn rejects_orchestrated_tools_outside_the_allow_list() {
        let input = serde_json::json!({
            "steps": [
                {"id": "g", "op": "call", "tool": "glob_search", "input": {}},
                {"id": "r", "op": "map", "over": "$g.filenames", "tool": "read_file", "input": {}}
            ]
        })
        .to_string();

        assert!(reject_orchestrated_tools_outside_allow_list(
            &allowed(&["glob_search", "read_file"]),
            "tool_orchestrate",
            &input
        )
        .is_ok());

        let error = reject_orchestrated_tools_outside_allow_list(
            &allowed(&["glob_search"]),
            "tool_orchestrate",
            &input,
        )
        .expect_err("read_file is not allowed");
        assert!(error.to_string().contains("read_file"), "got: {error}");

        assert!(reject_orchestrated_tools_outside_allow_list(
            &allowed(&[]),
            "read_file",
            "{\"path\":\"x\"}"
        )
        .is_ok());
    }

    #[test]
    fn compute_requires_execute_code_in_the_allow_list() {
        let input = serde_json::json!({
            "steps": [{"id": "c", "op": "compute", "language": "python", "code": "print(1)", "input": []}]
        })
        .to_string();
        assert!(reject_orchestrated_tools_outside_allow_list(
            &allowed(&["execute_code"]),
            "tool_orchestrate",
            &input
        )
        .is_ok());
        assert!(reject_orchestrated_tools_outside_allow_list(
            &allowed(&[]),
            "tool_orchestrate",
            &input
        )
        .is_err());
    }

    #[test]
    fn invalid_orchestration_input_fails_closed() {
        assert!(reject_orchestrated_tools_outside_allow_list(
            &allowed(&["read_file"]),
            "tool_orchestrate",
            "not json"
        )
        .is_err());
    }
}

/// Inline budget for a delegated Agent's own tool receipt. A whole source file
/// in this repository is 5k-10k tokens, so this carries one whole file while a
/// long output is compacted to a head/tail preview plus the ref needed to page
/// the rest -- the message history is the dominant part of every provider
/// request, so a delegated Agent dragging whole bodies into it inflates every
/// later round.
const DELEGATED_TOOL_INLINE_TOKEN_BUDGET: u64 = 12_000;
const DELEGATED_TOOL_PREVIEW_CHARS: usize = 4_000;
const DELEGATED_TOOL_TAIL_CHARS: usize = 1_000;

/// Reads reach the trusted evidence owner whole; model presentation is budgeted
/// there. Other tools retain the existing inline budget and head/tail preview.
fn delegated_tool_draft(
    output: String,
    provider_invocation_id: Option<&str>,
    tool_name: &str,
) -> harness_contract::context::ToolOutputDraft {
    if matches!(tool_name, "read_file" | "read_ref" | "evidence_retrieve") {
        return harness_contract::context::ToolOutputDraft::bounded_inline(output);
    }
    let tokens = crate::context_ledger::estimate_text_tokens(&output);
    if tokens <= DELEGATED_TOOL_INLINE_TOKEN_BUDGET {
        return harness_contract::context::ToolOutputDraft::bounded_inline(output);
    }
    let total_chars = output.chars().count();
    let head: String = output.chars().take(DELEGATED_TOOL_PREVIEW_CHARS).collect();
    let tail: String = output
        .chars()
        .skip(total_chars.saturating_sub(DELEGATED_TOOL_TAIL_CHARS))
        .collect();
    let hint = match provider_invocation_id {
        Some(id) if !id.trim().is_empty() => format!(
            "This result was compacted to protect the provider prompt: {tokens} tokens reduced to a preview. Re-read only what you need through `read_ref` or by re-running the tool with a narrower range, citing tool call `{id}`."
        ),
        _ => "This result was compacted to protect the provider prompt. Re-read only what you need through `read_ref` or by re-running the tool with a narrower range.".to_string(),
    };
    harness_contract::context::ToolOutputDraft::bounded_inline(format!(
        "{hint}\n\n[head of the result]\n{head}\n\n[... compacted ...]\n\n[tail of the result]\n{tail}"
    ))
}

#[cfg(test)]
mod delegated_draft_tests {
    use super::{delegated_tool_draft, DELEGATED_TOOL_INLINE_TOKEN_BUDGET};

    #[test]
    fn a_whole_file_stays_inline() {
        let body = "fn main() {}\n".repeat(400);
        let draft = delegated_tool_draft(body.clone(), Some("call-1"), "read_file");
        let rendered = format!("{draft:?}");
        assert!(
            rendered.contains("fn main()"),
            "a normal-sized result must be passed through whole"
        );
        assert!(!rendered.contains("compacted to protect the provider prompt"));
    }

    #[test]
    fn a_huge_output_is_compacted_with_a_retrieval_hint() {
        let huge = "x".repeat(400_000);
        let draft = delegated_tool_draft(huge, Some("call-2"), "grep_search");
        let rendered = format!("{draft:?}");
        assert!(rendered.contains("compacted to protect the provider prompt"));
        assert!(rendered.contains("call-2"));
        assert!(rendered.contains("read_ref"));
        let kept = rendered.len();
        assert!(
            kept < huge_len_for_assertion(),
            "a compacted result must be far smaller than the raw output"
        );
        assert!(DELEGATED_TOOL_INLINE_TOKEN_BUDGET >= 8_000);
    }

    fn huge_len_for_assertion() -> usize {
        400_000
    }

    #[test]
    fn large_read_body_reaches_original_evidence_owner_without_preclip() {
        for tool_name in ["read_file", "read_ref", "evidence_retrieve"] {
            let body = format!(
                "{}middle-sentinel{}",
                "before".repeat(20_000),
                "after".repeat(20_000)
            );
            let draft = delegated_tool_draft(body.clone(), Some("read-large"), tool_name);
            assert_eq!(draft.model_text(), body);
        }
    }
}
