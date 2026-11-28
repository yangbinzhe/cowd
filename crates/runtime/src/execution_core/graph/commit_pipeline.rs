//! Commit validation, graph projection, and cross-team delivery pipeline.

use super::*;

#[cfg(test)]
mod replay_scope_tests {
    use super::*;

    #[test]
    fn replay_scope_classifier_distinguishes_historical_raw_and_damaged_v2() {
        let workspace = tempfile::tempdir().unwrap();
        let host = tools::ToolHost::builtin("scope2-classifier", workspace.path()).pin_snapshot();
        let resolution = host.describe_effect_resolution(
            "edit",
            &json!({
                "action":"write","path":"proof.txt","content":"after",
            }),
        );
        let effect = &resolution.descriptor;
        let scope = harness_contract::goal::ProofEffectScope {
            version: 2,
            descriptor_hash: effect.descriptor_hash.clone(),
            complete: false,
            targets: vec![],
            scope_purposes: resolution.scope_purposes,
        };
        let valid = json!({"resolved_effect_scope":scope});
        assert!(validate_replay_effect_scope(&valid, effect).is_ok());
        assert!(validate_replay_effect_scope(&json!({}), effect).is_ok());
        assert!(validate_replay_effect_scope(&json!({
            "resolved_effect_scope":{"version":1,"descriptor_hash":effect.descriptor_hash,"complete":false,"targets":[]},
        }), effect).is_ok());
        for malformed in [
            json!({"version":2,"descriptor_hash":effect.descriptor_hash,"complete":false,"targets":[]}),
            json!({"version":1,"scope_purposes":[]}),
            json!({"version":3}),
            json!("invalid-json-object"),
        ] {
            assert!(validate_replay_effect_scope(
                &json!({"resolved_effect_scope":malformed}),
                effect
            )
            .is_err());
        }
        let mut missing = valid.clone();
        missing["resolved_effect_scope"]["scope_purposes"]
            .as_array_mut()
            .unwrap()
            .pop();
        assert!(validate_replay_effect_scope(&missing, effect).is_err());
        let mut forged = valid;
        forged["resolved_effect_scope"]["descriptor_hash"] = json!("foreign-descriptor");
        assert!(validate_replay_effect_scope(&forged, effect).is_err());
    }
}

pub(super) fn maybe_checkpoint(
    store: &RuntimeEventStore,
    graph: &ExecutionGraph,
    event: ExecutionGraphEvent,
) -> Result<ExecutionGraphEvent, ExecutionCommitError> {
    if matches!(
        event,
        ExecutionGraphEvent::Planned { .. } | ExecutionGraphEvent::Checkpoint { .. }
    ) {
        return Ok(event);
    }
    let delta_bytes = event.estimated_delta_bytes();
    let snapshot_bytes = crate::execution_core::hot_state::estimate_graph_bytes(graph).max(1);
    let topology_interval = (256 / graph.nodes.len().max(1)).clamp(8, 64) as u64;
    let head = graph.revision.checked_sub(1).ok_or_else(|| {
        ExecutionCommitError::InvalidCommand("invalid graph checkpoint revision".into())
    })?;
    // The tail statistics change by one event per commit, so the 100-event
    // read (and its per-record re-serialization) does not need to run on every
    // commit: the previous decision's counters are exactly the next decision's
    // input once one event is appended. P1 cost item, measured on the run30-57
    // commits (a read per commit, serializing up to 100 records each time).
    #[derive(Clone)]
    struct TailStats {
        revision: u64,
        tail_bytes: u64,
        tail_count: usize,
        found: bool,
    }
    static TAIL_STATS: std::sync::LazyLock<
        std::sync::Mutex<std::collections::HashMap<String, TailStats>>,
    > = std::sync::LazyLock::new(|| std::sync::Mutex::new(std::collections::HashMap::new()));
    let cached = TAIL_STATS
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .get(&graph.id)
        .filter(|stats| stats.revision == head)
        .cloned();
    let (tail_bytes, tail_count, found_checkpoint) = match cached {
        Some(stats) => (stats.tail_bytes, stats.tail_count, stats.found),
        None => {
            let recent = store
                .list_stream_before(&graph.id, head, 100, 1024 * 1024)
                .map_err(ExecutionCommitError::InvalidCommand)?;
            let mut tail_bytes = 0u64;
            let mut tail_count = 0usize;
            let mut found = false;
            for record in &recent {
                if matches!(
                    record.kind.as_str(),
                    "execution_graph.planned" | "execution_graph.checkpoint"
                ) {
                    found = true;
                    break;
                }
                tail_bytes = tail_bytes
                    .checked_add(serde_json::to_vec(record)?.len() as u64)
                    .ok_or_else(|| {
                        ExecutionCommitError::InvalidCommand("graph tail bytes overflow".into())
                    })?;
                tail_count += 1;
            }
            (tail_bytes, tail_count, found)
        }
    };
    let needs_checkpoint = delta_bytes.saturating_mul(4) >= snapshot_bytes.saturating_mul(3)
        || graph.revision % topology_interval == 0
        || !found_checkpoint
        || tail_count >= 99
        || tail_bytes.saturating_add(delta_bytes) >= 1024 * 1024;
    {
        let mut guard = TAIL_STATS
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        guard.insert(
            graph.id.clone(),
            TailStats {
                revision: graph.revision,
                tail_bytes: if needs_checkpoint {
                    0
                } else {
                    tail_bytes.saturating_add(delta_bytes)
                },
                tail_count: if needs_checkpoint { 0 } else { tail_count + 1 },
                found: needs_checkpoint || found_checkpoint,
            },
        );
    }
    if needs_checkpoint {
        let bindings = match &event {
            ExecutionGraphEvent::NodeTransitioned {
                node_id,
                binding: Some(binding),
                ..
            } => BTreeMap::from([(node_id.clone(), binding.clone())]),
            ExecutionGraphEvent::NodesStarted { bindings, .. } => bindings.clone(),
            _ => BTreeMap::new(),
        };
        return Ok(ExecutionGraphEvent::Checkpoint {
            cause: event.kind().to_string(),
            graph: graph.clone(),
            bindings,
            lease_closures: match &event {
                ExecutionGraphEvent::Recovered { lease_closures, .. } => lease_closures.clone(),
                _ => Vec::new(),
            },
        });
    }
    Ok(event)
}

pub(super) fn validate_executor_domain_events(
    domain_events: &[RuntimeTransactionEventInput],
) -> Result<(), ExecutionCommitError> {
    if domain_events
        .iter()
        .any(|event| event.event.kind.starts_with("execution.effect.")
            || event.event.kind == "execution_node.agent_batch_member"
            || event.event.kind == "execution_node.agent_batch_prefix"
            || event.event.kind == "execution_node.agent_batch_manifest"
            || event.event.kind == "execution_node.agent_batch_pending"
            || event.event.kind == "execution_node.transitioned")
    {
        return Err(ExecutionCommitError::InvalidCommand(
            "executor domain input cannot author reserved execution effect facts".into(),
        ));
    }
    if let Some(event) = domain_events.iter().find(|event| {
        !matches!(
            event.event.scope,
            RuntimeEventScope::ExecutionNode
                | RuntimeEventScope::Goal
                | RuntimeEventScope::SessionInput
                | RuntimeEventScope::Relation
                | RuntimeEventScope::Team
                // Approval decisions are generated from a canonical
                // ExecutionGraph command and must commit atomically with the
                // node transition.
                | RuntimeEventScope::Approval
        ) && !crate::authorization_negotiator::is_controlled_recovery_terminal_event(&event.event)
    }) {
        return Err(ExecutionCommitError::ProtectedDomainScope(
            event.event.scope.as_str().to_string(),
        ));
    }
    Ok(())
}

#[cfg(test)]
mod reserved_node_effect_452_tests {
    use super::*;

    fn domain(kind: &str, actor: &str, scope: RuntimeEventScope) -> RuntimeTransactionEventInput {
        RuntimeEventInput {
            stream_id: "reserved-domain-452".into(),
            scope,
            kind: kind.into(),
            status: None,
            actor: Some(actor.into()),
            refs: Vec::new(),
            payload: json!({}),
        }
        .into()
    }

    #[test]
    fn r1_452_executor_domain_cannot_forge_node_effect_intent_or_receipt() {
        for kind in ["execution.effect.intent", "execution.effect.receipt"] {
            for actor in ["execution_commit_service", "governed_tool", "foreign"] {
                let events = [domain(kind, actor, RuntimeEventScope::ExecutionNode)];
                assert!(matches!(validate_executor_domain_events(&events),
                    Err(ExecutionCommitError::InvalidCommand(reason))
                        if reason == "executor domain input cannot author reserved execution effect facts"));
            }
        }
    }

    #[test]
    fn executor_domain_cannot_forge_no_dispatch_on_a_node_transition() {
        let mut forged = domain("execution_node.transitioned", "execution_commit_service", RuntimeEventScope::ExecutionNode);
        assert!(matches!(validate_executor_domain_events(&[forged.clone()]),
            Err(ExecutionCommitError::InvalidCommand(_))));
        forged.event.payload = json!({"no_dispatch":{"durable_result_sha256":"sha256:forged"}});
        assert!(matches!(validate_executor_domain_events(&[forged]),
            Err(ExecutionCommitError::InvalidCommand(_))));
    }

    #[test]
    fn r1_452_reserved_guard_preserves_ordinary_domains_and_scope_rejection() {
        let ordinary = domain("goal.test.ordinary", "test-owner", RuntimeEventScope::Goal);
        assert!(validate_executor_domain_events(&[ordinary.clone()]).is_ok());
        assert!(validate_executor_domain_events(&[domain(
            "node.test.ordinary",
            "test-owner",
            RuntimeEventScope::ExecutionNode
        ),])
        .is_ok());
        assert!(matches!(
            validate_executor_domain_events(&[
                ordinary,
                domain(
                    "execution.effect.receipt",
                    "foreign",
                    RuntimeEventScope::ExecutionNode
                ),
            ]),
            Err(ExecutionCommitError::InvalidCommand(_))
        ));
        assert!(matches!(
            validate_executor_domain_events(&[domain(
                "protected.test",
                "test-owner",
                RuntimeEventScope::ExecutionGraph
            ),]),
            Err(ExecutionCommitError::ProtectedDomainScope(_))
        ));
    }
}

pub(in crate::execution_core::graph) fn graph_identity_refs(graph: &ExecutionGraph) -> Vec<RuntimeEventRef> {
    let mut refs = vec![RuntimeEventRef {
        kind: "execution_graph".to_string(),
        id: graph.id.clone(),
    }];
    if let Some(lineage) = &graph.lineage {
        refs.push(RuntimeEventRef {
            kind: "session".into(),
            id: lineage.session_id.clone(),
        });
    }
    for packet in graph
        .nodes
        .iter()
        .filter(|node| node.kind == ExecutionNodeKind::AgentTask)
        .filter_map(|node| serde_json::from_str::<AgentTaskPacket>(&node.payload_ref).ok())
    {
        let identity = &packet.assignment.execution_identity;
        refs.extend([
            RuntimeEventRef {
                kind: "principal".to_string(),
                id: identity.principal_id().to_string(),
            },
            RuntimeEventRef {
                kind: "workspace".to_string(),
                id: identity.workspace_id().to_string(),
            },
            RuntimeEventRef {
                kind: "mission".to_string(),
                id: packet.mission_id().to_string(),
            },
            RuntimeEventRef {
                kind: "task".to_string(),
                id: packet.task_id().to_string(),
            },
            RuntimeEventRef {
                kind: "session".to_string(),
                id: packet.session_id().to_string(),
            },
            RuntimeEventRef {
                kind: "agent_run".to_string(),
                id: packet.run_id().to_string(),
            },
            RuntimeEventRef {
                kind: "execution_node".to_string(),
                id: packet.node_id().to_string(),
            },
        ]);
        if let Some(turn_id) = identity.turn_id() {
            refs.push(RuntimeEventRef {
                kind: "turn".to_string(),
                id: turn_id.to_string(),
            });
        }
        if let Some(team_run_id) = packet.team_id() {
            refs.push(RuntimeEventRef {
                kind: "team_run".to_string(),
                id: team_run_id.to_string(),
            });
        }
    }
    refs.sort_by(|left, right| {
        left.kind
            .cmp(&right.kind)
            .then_with(|| left.id.cmp(&right.id))
    });
    refs.dedup_by(|left, right| left.kind == right.kind && left.id == right.id);
    refs
}

pub(super) fn tool_effect_refs(
    request: &crate::RuntimeToolExecutionRequest,
) -> Vec<RuntimeEventRef> {
    let mut refs = vec![RuntimeEventRef {
        kind: "tool_invocation".to_string(),
        id: request.tool_use_id.clone(),
    }];
    if let Some(parent) = &request.parent_execution {
        refs.push(RuntimeEventRef {
            kind: "execution_graph".to_string(),
            id: parent.execution_id.clone(),
        });
        refs.push(RuntimeEventRef {
            kind: "execution_node".to_string(),
            id: parent.node_id.clone(),
        });
        if let Some(attempt) = request.parent_execution_attempt {
            refs.push(RuntimeEventRef {
                kind: "agent_attempt".into(),
                id: attempt.to_string(),
            });
        }
    }
    refs
}

pub(super) fn validate_replay_effect_scope(
    payload: &serde_json::Value,
    effect: &ToolEffectDescriptor,
) -> Result<(), ExecutionCommitError> {
    let value = &payload["resolved_effect_scope"];
    if value.is_null() {
        return Ok(());
    }
    match value["version"].as_u64() {
        Some(1) if value.get("scope_purposes").is_none() => {
            if value["descriptor_hash"] != effect.descriptor_hash
                || value["complete"].as_bool().is_none()
            {
                return Err(ExecutionCommitError::InvalidCommand(
                    "legacy replay descriptor or scope structure conflict".into(),
                ));
            }
            let _: Vec<harness_contract::goal::ProofEffectTarget> =
                serde_json::from_value(value["targets"].clone())?;
            Ok(())
        }
        Some(2) => {
            let scope: harness_contract::goal::ProofEffectScope =
                serde_json::from_value(value.clone())?;
            ExecutionCommitService::validate_bound_effect_scope(effect, &scope)
        }
        _ => Err(ExecutionCommitError::InvalidCommand(
            "invalid terminal effect scope; refusing replay or fresh execution".into(),
        )),
    }
}

pub(super) fn root_effect_receipt_refs(
    request: &crate::RuntimeToolExecutionRequest,
    owner: &harness_contract::projection::RuntimeActivityBinding,
    attempt: u32,
) -> Vec<RuntimeEventRef> {
    let mut refs = tool_effect_refs(request);
    refs.extend([
        RuntimeEventRef {
            kind: "execution_graph".into(),
            id: owner.root_execution_id.clone(),
        },
        RuntimeEventRef {
            kind: "execution_node".into(),
            id: owner.node_id.clone().unwrap_or_default(),
        },
        RuntimeEventRef {
            kind: "agent_attempt".into(),
            id: attempt.to_string(),
        },
        RuntimeEventRef {
            kind: "turn".into(),
            id: owner.turn_id.clone(),
        },
    ]);
    refs
}

pub(super) fn root_index_receipt_event(
    request: &crate::RuntimeToolExecutionRequest,
    effect_kind: ToolEffectKind,
    outcome: &crate::RuntimeToolExecutionOutcome,
    owner: &harness_contract::projection::RuntimeActivityBinding,
    attempt: u32,
) -> RuntimeTransactionEventInput {
    RuntimeTransactionEventInput {
        event: RuntimeEventInput {
            stream_id: format!(
                "execution-agent-receipts:{}:{}:{attempt}",
                owner.root_execution_id,
                owner.node_id.as_deref().unwrap_or_default()
            ),
            scope: RuntimeEventScope::ExecutionNode,
            kind: "execution.agent_tool.receipt".into(),
            status: Some("completed".into()),
            actor: Some("governed_tool".into()),
            refs: root_effect_receipt_refs(request, owner, attempt),
            payload: json!({
                "idempotency_key":request.idempotency_key,
                "sequence":0,"source_observation_wave_sequence":request.observation_wave_sequence,
                "effect_kind":effect_kind,
                "effect_scope":request.authorization.as_ref().map(|authorization| &authorization.scope),
                "authorized_scopes":request.authorized_scopes,
                "outcome_truncated":tool_effect_outcome_requires_truncation(outcome),
                "outcome_page_flags":tool_effect_outcome_page_flags(outcome),
                "outcome":bounded_tool_effect_outcome(outcome),
            }),
        },
        idempotency_key: Some(delegated_agent_receipt_key(request)),
        schema_version: 2,
    }
}

pub(super) fn delegated_agent_receipt_stream_id(
    request: &crate::RuntimeToolExecutionRequest,
) -> Option<String> {
    let parent = request.parent_execution.as_ref()?;
    let attempt = request.parent_execution_attempt?;
    Some(format!(
        "execution-agent-receipts:{}:{}:{attempt}",
        parent.execution_id, parent.node_id
    ))
}

pub(super) fn delegated_agent_receipt_key(request: &crate::RuntimeToolExecutionRequest) -> String {
    format!("agent-tool-receipt:{}", request.idempotency_key)
}

pub(super) fn delegated_agent_receipt_event(
    request: &crate::RuntimeToolExecutionRequest,
    effect_kind: ToolEffectKind,
    outcome: &crate::RuntimeToolExecutionOutcome,
) -> Option<RuntimeTransactionEventInput> {
    let stream_id = delegated_agent_receipt_stream_id(request)?;
    let refs = tool_effect_refs(request);
    Some(RuntimeTransactionEventInput {
        event: RuntimeEventInput {
            stream_id,
            scope: RuntimeEventScope::ExecutionNode,
            kind: "execution.agent_tool.receipt".to_string(),
            status: Some("completed".to_string()),
            actor: Some("governed_tool".to_string()),
            refs,
            payload: json!({
                "idempotency_key": request.idempotency_key,
                "sequence": 0,"source_observation_wave_sequence": request.observation_wave_sequence,
                "effect_kind": effect_kind,
                "effect_scope": request.authorization.as_ref().map(|authorization| &authorization.scope),
                "authorized_scopes": request.authorized_scopes,
                "outcome_truncated": tool_effect_outcome_requires_truncation(outcome),
                "outcome_page_flags": tool_effect_outcome_page_flags(outcome),
                "outcome": bounded_tool_effect_outcome(outcome),
            }),
        },
        idempotency_key: Some(delegated_agent_receipt_key(request)),
        schema_version: 2,
    })
}

pub(crate) fn bounded_tool_effect_outcome(
    outcome: &crate::RuntimeToolExecutionOutcome,
) -> crate::RuntimeToolExecutionOutcome {
    let mut bounded = outcome.clone();
    bounded.output = bounded.output.map(|output| {
        if output.chars().count() <= MAX_TOOL_EFFECT_RECEIPT_CHARS {
            output
        } else {
            let prefix = output
                .chars()
                .take(MAX_TOOL_EFFECT_RECEIPT_CHARS)
                .collect::<String>();
            format!(
                "{prefix}\n[effect receipt truncated; full output requires its artifact receipt]"
            )
        }
    });
    bounded.error = bounded
        .error
        .map(|error| error.chars().take(MAX_TOOL_EFFECT_RECEIPT_CHARS).collect());
    bounded
}

/// The tool's own completeness judgement, taken from the FULL output before the
/// receipt preview is bounded. `outcome_truncated` says the 16 KiB receipt
/// preview stopped early; it says nothing about whether the tool's page was
/// complete. Live level 9 (2026-11-24): a complete 40 KB `read_file` was refused
/// as "incomplete output" because the review path only saw the preview flag.
/// Members of a batch carry their own flags in `members`.
pub(crate) fn tool_effect_outcome_page_flags(outcome: &crate::RuntimeToolExecutionOutcome) -> serde_json::Value {
    let Some(output) = outcome.output.as_deref() else { return serde_json::Value::Null };
    let Ok(value) = serde_json::from_str::<serde_json::Value>(output) else { return serde_json::Value::Null };
    let page_flags = |page: &serde_json::Value| -> serde_json::Value {
        let continuation = |key: &str| {
            page.get(key).is_some_and(|next| !next.is_null() && next.as_object().is_some_and(|map| !map.is_empty()))
        };
        serde_json::json!({
            "scanComplete": page.get("scanComplete").and_then(serde_json::Value::as_bool),
            "truncated": page.get("truncated").and_then(serde_json::Value::as_bool),
            "nextRequest": continuation("nextRequest"),
            "nextOffset": page.get("nextOffset").is_some_and(|next| !next.is_null()),
            "continuationCursor": continuation("continuationCursor"),
        })
    };
    if let Some(results) = value.get("results").and_then(serde_json::Value::as_array) {
        let members: Vec<serde_json::Value> = results
            .iter()
            .map(|member| serde_json::json!({"index": member.get("index"), "status": member.get("status"),
                "page": member.get("output").map(&page_flags).unwrap_or(serde_json::Value::Null)}))
            .collect();
        return serde_json::json!({"kind": "batch", "count": results.len(), "members": members});
    }
    serde_json::json!({"kind": "page", "page": page_flags(&value)})
}

pub(crate) fn tool_effect_outcome_requires_truncation(
    outcome: &crate::RuntimeToolExecutionOutcome,
) -> bool {
    outcome
        .output
        .as_deref()
        .is_some_and(|output| output.chars().count() > MAX_TOOL_EFFECT_RECEIPT_CHARS)
        || outcome
            .error
            .as_deref()
            .is_some_and(|error| error.chars().count() > MAX_TOOL_EFFECT_RECEIPT_CHARS)
}

pub(super) fn validate_readonly_tool_receipt(
    request: &crate::RuntimeToolExecutionRequest,
    payload: &serde_json::Value,
) -> Result<(), ExecutionCommitError> {
    let expected_hash = format!("sha256:{:x}", Sha256::digest(request.input.as_bytes()));
    let actual_hash = payload
        .get("input_sha256")
        .and_then(serde_json::Value::as_str)
        .unwrap_or_default();
    let actual_tool = payload
        .get("tool_name")
        .and_then(serde_json::Value::as_str)
        .unwrap_or_default();
    let input_matches =
        receipt_payload_matches(&request.input, payload)?.unwrap_or(actual_hash == expected_hash);
    if !input_matches || actual_tool != request.tool_name {
        return Err(ExecutionCommitError::InvalidCommand(format!(
            "read-only receipt collision for idempotency key `{}`",
            request.idempotency_key
        )));
    }
    Ok(())
}

pub(super) fn validate_mutation_tool_fingerprint(
    request: &crate::RuntimeToolExecutionRequest,
    effect: &ToolEffectDescriptor,
    payload: &serde_json::Value,
    phase: &str,
) -> Result<(), ExecutionCommitError> {
    let expected_input = format!("sha256:{:x}", Sha256::digest(request.input.as_bytes()));
    let actual_input = payload
        .get("input_sha256")
        .and_then(serde_json::Value::as_str)
        .unwrap_or_default();
    let actual_tool = payload
        .get("tool_name")
        .and_then(serde_json::Value::as_str)
        .unwrap_or_default();
    let actual_descriptor = payload
        .get("descriptor_hash")
        .or_else(|| payload.pointer("/effect/descriptor_hash"))
        .and_then(serde_json::Value::as_str)
        .unwrap_or_default();
    let input_matches =
        receipt_payload_matches(&request.input, payload)?.unwrap_or(actual_input == expected_input);
    if !input_matches
        || actual_tool != request.tool_name
        || actual_tool != effect.tool_id
        || actual_descriptor != effect.descriptor_hash
    {
        return Err(ExecutionCommitError::InvalidCommand(format!(
            "mutation {phase} collision for idempotency key `{}`",
            request.idempotency_key
        )));
    }
    Ok(())
}

pub(super) fn receipt_step_digest(
    binding: &crate::step_snapshot::StepCallBinding,
) -> Result<String, ExecutionCommitError> {
    // Hash the typed, persisted representation without converting valid i64
    // expiry / u64 revisions through the JSON safe-number normalizer.
    receipt_identity_digest(b"tool-effect-step-snapshot-v1\0", &binding.snapshot)
}

fn receipt_identity_digest<T: serde::Serialize>(
    domain: &[u8],
    identity: &T,
) -> Result<String, ExecutionCommitError> {
    let mut digest = Sha256::new();
    digest.update(domain);
    digest.update(serde_json::to_vec(identity)?);
    Ok(format!("sha256:{:x}", digest.finalize()))
}

pub(crate) fn receipt_replay_contract(
    request: &crate::RuntimeToolExecutionRequest,
) -> Result<serde_json::Value, ExecutionCommitError> {
    if request.step_binding.is_none() {
        let hook = request.tool_progress.original_governed_hook()
            .map_err(ExecutionCommitError::InvalidCommand)?
            .ok_or_else(|| ExecutionCommitError::InvalidCommand("original unbound call owner missing".into()))?;
        let facts = hook.nonstep_receipt_facts(request).map_err(ExecutionCommitError::InvalidCommand)?;
        return Ok(json!({
            "original_unbound_call_digest": receipt_identity_digest(b"tool-effect-original-unbound-v1\0", &facts)?,
            "session_id":hook.original_session_id(), "parent_execution":hook.original_parent(),
            "parent_execution_attempt":hook.original_attempt(),
            "plan_id":hook.original_plan_id(), "plan_revision":hook.original_plan_revision(),
            "call_id":request.tool_use_id, "tool_name":request.tool_name,
            "authorization_digest":receipt_identity_digest(b"tool-effect-authorization-v1\0", &hook.original_authorization())?,
            "payload_digest":canonical_tool_payload(&request.input)?,
            "policy_revision":request.policy_revision, "authorized_scopes":request.authorized_scopes,
            "sandbox_posture":request.sandbox_posture, "observation_wave_sequence":request.observation_wave_sequence,
        }));
    }
    let (Some(binding), Some(invocation)) = (&request.step_binding, &request.compiled_invocation)
    else {
        return Ok(serde_json::Value::Null);
    };
    let payload = canonical_tool_payload(&request.input)?;
    if invocation.invocation_id != request.tool_use_id
        || invocation.intent.tool_name != request.tool_name
        || invocation.origin.as_ref() != Some(&binding.origin)
        || request.session_id.as_deref() != Some(binding.snapshot.identity.session_id.as_str())
        || canonical_tool_value(&invocation.intent.normalized_input)? != payload
    {
        return Err(ExecutionCommitError::InvalidCommand(
            "compiled invocation disagrees with receipt identity".into(),
        ));
    }
    let mut stored_invocation = invocation.clone();
    stored_invocation.intent.normalized_input = serde_json::Value::Null;
    let replay = json!({"session_id":request.session_id,"parent_execution":request.parent_execution,
        "parent_execution_attempt":request.parent_execution_attempt,
        "authorization_digest":receipt_identity_digest(b"tool-effect-authorization-v1\0",&request.authorization)?,
        "authorized_scopes":request.authorized_scopes,
        "policy_revision":request.policy_revision,"sandbox_posture":request.sandbox_posture,
        "observation_wave_sequence":request.observation_wave_sequence,
        "step_snapshot_digest":receipt_step_digest(binding)?,
        "call_id":request.tool_use_id,"origin":binding.origin,"payload_digest":payload,"invocation":stored_invocation});
    Ok(replay)
}

pub(crate) fn receipt_lifecycle_anchor(
    request: &crate::RuntimeToolExecutionRequest,
) -> Result<Option<serde_json::Value>, ExecutionCommitError> {
    let Some(binding) = request.step_binding.as_ref() else { return Ok(None); };
    if let Some(anchor) = request.tool_progress.lifecycle_anchor().map_err(ExecutionCommitError::InvalidCommand)? {
        let producer = &anchor.producer;
        if anchor.invocation_id.is_empty()
            || anchor.session_id != binding.snapshot.identity.session_id
            || anchor.tool_call_id != request.tool_use_id
            || anchor.tool_name != request.tool_name
            || anchor.input_hash != crate::tool_invocation::stable_hash(&request.input)
            || producer.validate().is_err()
            || producer.session_id != binding.snapshot.identity.session_id
            || producer.turn_id != binding.snapshot.identity.turn_id
            || producer.tool_call_id.as_deref() != Some(request.tool_use_id.as_str())
            || producer.tool_contract_id.as_deref() != Some(request.tool_name.as_str())
        {
            return Err(ExecutionCommitError::InvalidCommand("tool lifecycle anchor crosses its original request owner".into()));
        }
        return Ok(Some(serde_json::to_value(anchor)?));
    }
    Ok(None)
}

pub(super) fn receipt_payload_matches(
    input: &str,
    payload: &serde_json::Value,
) -> Result<Option<bool>, ExecutionCommitError> {
    payload
        .pointer("/replay/payload_digest")
        .and_then(serde_json::Value::as_str)
        .map(|digest| canonical_tool_payload(input).map(|actual| actual == digest))
        .transpose()
}

fn canonical_tool_value(input: &serde_json::Value) -> Result<String, ExecutionCommitError> {
    harness_contract::step::canonical_digest("tool-effect-payload", input)
        .map_err(|error| ExecutionCommitError::InvalidCommand(error.to_string()))
}

pub(crate) fn canonical_tool_payload(input: &str) -> Result<String, ExecutionCommitError> {
    let value = harness_contract::step::parse_strict_json(input)
        .map_err(|error| ExecutionCommitError::InvalidCommand(error.to_string()))?;
    canonical_tool_value(&value)
}

pub(super) fn now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

pub(super) fn is_lineage_registration_conflict(
    error: &ExecutionCommitError,
    lineage_stream: Option<&str>,
) -> bool {
    matches!(
        (error, lineage_stream),
        (
            ExecutionCommitError::EventStore(RuntimeEventStoreError::StaleRevision {
                stream_id,
                ..
            }),
            Some(expected_stream),
        ) if stream_id == expected_stream
    )
}

pub(super) fn is_lineage_stream_conflict(
    error: &ExecutionCommitError,
    lineage_streams: &BTreeSet<String>,
) -> bool {
    matches!(
        error,
        ExecutionCommitError::EventStore(RuntimeEventStoreError::StaleRevision { stream_id, .. })
            if lineage_streams.contains(stream_id)
    )
}

pub(super) fn validate_replan(
    graph: &ExecutionGraph,
    nodes: &[ExecutionNodeSpec],
    framework_authored: bool,
) -> Result<(), ExecutionCommitError> {
    let existing = graph
        .nodes
        .iter()
        .map(|node| node.id.as_str())
        .collect::<BTreeSet<_>>();
    let unique = nodes
        .iter()
        .map(|node| node.id.as_str())
        .collect::<BTreeSet<_>>();
    if nodes.is_empty()
        || unique.len() != nodes.len()
        || nodes.iter().any(|node| existing.contains(node.id.as_str()))
    {
        return Err(ExecutionCommitError::InvalidReplan(
            "replan must add at least one uniquely identified node".to_string(),
        ));
    }
    // An executor-authored replan must not synthesize a node whose executor
    // owns an external-wait contract, or a rogue executor could mint an
    // unresolvable WaitingExternal (or bypass the barrier/approval/handoff
    // authority) from a normal outcome (PLAN W1 / C4, AS6). The runtime's own
    // replans (the event-driven Program barrier) are exempt: they are produced
    // by the graph compiler, not by an executor outcome.
    let unauthorized_wait = nodes.iter().find(|node| {
        harness_contract::execution_graph::WAITING_EXTERNAL_EXECUTOR_KINDS
            .contains(&node.executor_kind.as_str())
    });
    if !framework_authored && unauthorized_wait.is_some() {
        let node = unauthorized_wait.unwrap();
        return Err(ExecutionCommitError::InvalidReplan(format!(
            "replan may not introduce external-wait executor `{}`",
            node.executor_kind
        )));
    }
    Ok(())
}

pub(super) fn expected_domain_revision(
    event_store: &RuntimeEventStore,
    stream_id: &str,
    transaction_id: &str,
    idempotency_key: &str,
) -> Result<u64, RuntimeEventStoreError> {
    let Some(existing_event) = event_store.event_by_idempotency_key(stream_id, idempotency_key)?
    else {
        return event_store.stream_revision(stream_id);
    };
    if existing_event.transaction_id != transaction_id {
        return event_store.stream_revision(stream_id);
    }
    event_store
        .transaction_stream_revision_exact(transaction_id, stream_id)?
        .map(|revision| revision.expected_revision)
        .ok_or_else(|| {
            RuntimeEventStoreError::Corrupt(
                "committed event has no exact transaction stream fence".into(),
            )
        })
}

pub(super) fn node_stream_id(graph_id: &str, node_id: &str) -> String {
    format!("{graph_id}:node:{node_id}")
}

pub(crate) fn execution_lineage_stream_id(parent_execution_id: &str) -> String {
    format!("execution-lineage:{parent_execution_id}")
}

pub(super) fn node_transition_event(
    graph: &ExecutionGraph,
    node_id: &str,
    from: ExecutionNodeStatus,
    to: ExecutionNodeStatus,
    result: Option<ExecutionNodeResult>,
) -> Result<RuntimeTransactionEventInput, ExecutionCommitError> {
    Ok(RuntimeTransactionEventInput {
        event: RuntimeEventInput {
            stream_id: node_stream_id(&graph.id, node_id),
            scope: RuntimeEventScope::ExecutionNode,
            kind: "execution_node.transitioned".to_string(),
            status: Some(status_name(to).to_string()),
            actor: Some("execution_commit_service".to_string()),
            refs: vec![RuntimeEventRef {
                kind: "execution_graph".to_string(),
                id: graph.id.clone(),
            }],
            payload: json!({
                "graph_id": graph.id,
                "node_id": node_id,
                "from": from,
                "to": to,
                "result": result,
                "graph_revision": graph.revision,
            }),
        }
        .with_activity_binding(node_activity_binding(graph, node_id)?)?,
        idempotency_key: Some(format!("{}:{}:{}", graph.id, node_id, graph.revision)),
        schema_version: 1,
    })
}

pub(super) fn root_activity_binding(
    graph: &ExecutionGraph,
) -> Result<harness_contract::projection::RuntimeActivityBinding, ExecutionCommitError> {
    let lineage = validated_graph_lineage(graph)?;
    let parent_activity_id = graph.parent_execution.as_ref().map(|parent| {
        format!(
            "activity:execution:{}:node:{}",
            parent.execution_id, parent.node_id
        )
    });
    Ok(harness_contract::projection::RuntimeActivityBinding {
        root_execution_id: graph.id.clone(),
        session_id: lineage.session_id.clone(),
        turn_id: lineage.turn_id.clone(),
        root_task_id: lineage.root_task_id.clone(),
        task_id: lineage.task_id.clone(),
        activity_id: format!("activity:execution:{}", graph.id),
        node_id: None,
        parent_activity_id: parent_activity_id.clone(),
        initiator_activity_id: parent_activity_id,
        team_run_id: None,
        agent_instance_id: None,
        agent_run_id: None,
        skill_id: None,
        skill_revision: None,
        skill_activation_id: None,
        tool_contract_id: None,
        tool_call_id: None,
        approval_id: None,
        parallel_group_id: None,
        revision: graph.revision.max(1),
        fence: graph.revision.max(1),
        generation: lineage.generation,
    })
}

pub(super) fn node_activity_binding(
    graph: &ExecutionGraph,
    node_id: &str,
) -> Result<harness_contract::projection::RuntimeActivityBinding, ExecutionCommitError> {
    let lineage = validated_graph_lineage(graph)?;
    let root_activity_id = format!("activity:execution:{}", graph.id);
    Ok(harness_contract::projection::RuntimeActivityBinding {
        root_execution_id: graph.id.clone(),
        session_id: lineage.session_id.clone(),
        turn_id: lineage.turn_id.clone(),
        root_task_id: lineage.root_task_id.clone(),
        task_id: lineage.task_id.clone(),
        activity_id: format!("activity:execution:{}:node:{node_id}", graph.id),
        node_id: Some(node_id.to_string()),
        parent_activity_id: Some(root_activity_id.clone()),
        initiator_activity_id: Some(root_activity_id),
        team_run_id: None,
        agent_instance_id: None,
        agent_run_id: None,
        skill_id: None,
        skill_revision: None,
        skill_activation_id: None,
        tool_contract_id: None,
        tool_call_id: None,
        approval_id: None,
        parallel_group_id: None,
        revision: graph.revision.max(1),
        fence: graph.revision.max(1),
        generation: lineage.generation,
    })
}

pub(super) fn validated_graph_lineage(
    graph: &ExecutionGraph,
) -> Result<&harness_contract::execution_graph::ExecutionGraphLineage, ExecutionCommitError> {
    let lineage = graph.lineage.as_ref().ok_or_else(|| {
        ExecutionCommitError::InvalidCommand(format!(
            "execution graph `{}` is missing canonical business lineage",
            graph.id
        ))
    })?;
    lineage.validate().map_err(|error| {
        ExecutionCommitError::InvalidCommand(format!(
            "execution graph `{}` has invalid canonical business lineage: {error}",
            graph.id
        ))
    })?;
    Ok(lineage)
}

pub(super) fn command_revision(command: &ExecutionGraphCommand) -> u64 {
    match command {
        ExecutionGraphCommand::Start { expected_revision }
        | ExecutionGraphCommand::Advance { expected_revision }
        | ExecutionGraphCommand::Pause {
            expected_revision, ..
        }
        | ExecutionGraphCommand::Resume { expected_revision }
        | ExecutionGraphCommand::Cancel {
            expected_revision, ..
        }
        | ExecutionGraphCommand::CancelNode {
            expected_revision, ..
        }
        | ExecutionGraphCommand::SubmitApproval {
            expected_revision, ..
        }
        | ExecutionGraphCommand::ResolveExternal {
            expected_revision, ..
        }
        | ExecutionGraphCommand::Replan {
            expected_revision, ..
        } => *expected_revision,
    }
}

pub(super) fn command_metadata(command: &ExecutionGraphCommand) -> (&'static str, Option<&str>) {
    match command {
        ExecutionGraphCommand::Start { .. } => ("start", None),
        ExecutionGraphCommand::Advance { .. } => ("advance", None),
        ExecutionGraphCommand::Pause { reason, .. } => ("pause", Some(reason)),
        ExecutionGraphCommand::Resume { .. } => ("resume", None),
        ExecutionGraphCommand::Cancel { reason, .. } => ("cancel", Some(reason)),
        ExecutionGraphCommand::CancelNode { reason, .. } => ("cancel_node", Some(reason)),
        ExecutionGraphCommand::SubmitApproval { .. } => ("submit_approval", None),
        ExecutionGraphCommand::ResolveExternal { .. } => ("resolve_external", None),
        ExecutionGraphCommand::Replan { reason, .. } => ("replan", Some(reason)),
    }
}

pub(super) fn status_name(status: ExecutionNodeStatus) -> &'static str {
    match status {
        ExecutionNodeStatus::Planned => "planned",
        ExecutionNodeStatus::Ready => "ready",
        ExecutionNodeStatus::Running => "running",
        ExecutionNodeStatus::WaitingInput => "waiting_input",
        ExecutionNodeStatus::WaitingApproval => "waiting_approval",
        ExecutionNodeStatus::WaitingExternal => "waiting_external",
        ExecutionNodeStatus::Paused => "paused",
        ExecutionNodeStatus::Completed => "completed",
        ExecutionNodeStatus::Blocked => "blocked",
        ExecutionNodeStatus::Failed => "failed",
        ExecutionNodeStatus::Cancelled => "cancelled",
    }
}

pub(in crate::execution_core::graph) fn graph_status(graph: &ExecutionGraph) -> Option<&'static str> {
    let statuses = graph.node_statuses.values().copied().collect::<Vec<_>>();
    if statuses.is_empty() {
        return Some("planned");
    }
    if statuses.iter().all(|status| status.is_terminal()) {
        if statuses.contains(&ExecutionNodeStatus::Failed) {
            Some("failed")
        } else if statuses.contains(&ExecutionNodeStatus::Blocked) {
            Some("blocked")
        } else if statuses.contains(&ExecutionNodeStatus::Cancelled) {
            Some("cancelled")
        } else {
            Some("completed")
        }
    } else if statuses.contains(&ExecutionNodeStatus::Paused) {
        Some("paused")
    } else {
        Some("running")
    }
}
