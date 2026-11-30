use super::*;

pub(super) fn activate_native_tools(
    host: Arc<dyn RuntimeExecutionHost>,
    packet: &AgentTaskPacket,
    bounded_resource_lease: bool,
) -> Result<
    (
        Arc<dyn RuntimeExecutionHost>,
        Vec<crate::ProviderToolDefinition>,
        BTreeSet<String>,
    ),
    String,
> {
    let requested = packet
        .allowed_tools
        .iter()
        .cloned()
        .collect::<BTreeSet<_>>();
    let names = requested.iter().cloned().collect::<Vec<_>>();
    let lease = host.pin_step_catalog();
    let metadata = lease.as_ref().map(tools::ToolHostLease::catalog_receipt);
    let mut projected_names = requested.clone();
    projected_names.insert("tool_search".into());
    let projection = lease
        .as_ref()
        .zip(metadata.as_ref())
        .map(|(lease, metadata)| {
            crate::tool_host::DelegatedCatalogProjection::new(lease, metadata, &projected_names)
        });
    let definitions = projection
        .as_ref()
        .map(|projection| {
            projection
                .definitions()
                .filter(|definition| requested.contains(&definition.name))
                .cloned()
                .collect::<Vec<_>>()
        })
        .unwrap_or_default();
    let exposed = host.delegated_tool_definitions(&names);
    if definitions.iter().any(|definition| {
        !exposed.iter().any(|actual| {
            actual.name == definition.name
                && actual.input_schema == definition.input_schema
                && actual.description == definition.description
        })
    }) {
        return Err("agent_tool_inventory_drift: host exposure differs from catalog".into());
    }
    let allowed = definitions
        .iter()
        .filter(|definition| {
            projection.as_ref().is_some_and(|projection| {
                projection
                    .discover(
                        definition,
                        &requested,
                        packet.permission_ceiling,
                        bounded_resource_lease.then_some(packet.resource_scopes.as_slice()),
                    )
                    .is_some()
            })
        })
        .map(|definition| definition.name.clone())
        .collect::<BTreeSet<_>>();
    let unavailable = requested
        .difference(&allowed)
        .filter(|tool| !matches!(tool.as_str(), "context_retrieve" | "evidence_retrieve"))
        .cloned()
        .collect::<Vec<_>>();
    if !unavailable.is_empty() {
        return Err(format!(
            "agent_tool_inventory_drift: admitted Tool contracts are unavailable or no longer bounded on the active host: {}",
            unavailable.join(", "),
        ));
    }
    let mut definitions = definitions
        .into_iter()
        .filter(|definition| allowed.contains(&definition.name))
        .collect::<Vec<_>>();
    if !allowed.contains("tool_search") {
        let bootstrap = BTreeSet::from(["tool_search".to_string()]);
        if let Some(projection) = &projection {
            if let Some(definition) = projection
                .definitions()
                .find(|definition| definition.name == "tool_search")
            {
                let exposed = host.delegated_tool_definitions(&["tool_search".into()]);
                if projection
                    .discover(
                        definition,
                        &bootstrap,
                        packet.permission_ceiling,
                        bounded_resource_lease.then_some(packet.resource_scopes.as_slice()),
                    )
                    .is_some()
                    && exposed.iter().any(|actual| {
                        actual.input_schema == definition.input_schema
                            && actual.description == definition.description
                            && actual.name == definition.name
                    })
                {
                    definitions.push(definition.clone());
                }
            }
        }
    }
    Ok((host, definitions, allowed))
}

#[async_trait]
impl AgentRuntimeBackend for InProcessAgentWorker {
    fn kind(&self) -> AgentBackendKind {
        AgentBackendKind::InProcess
    }

    fn capabilities(&self) -> AgentBackendCapabilities {
        AgentBackendCapabilities::in_process()
    }

    async fn execute(
        &self,
        packet: AgentTaskPacket,
        selection: AgentModelSelection,
    ) -> Result<AgentReturnPacket, String> {
        let cancellation = crate::CancellationToken::new();
        let hook_scope = crate::HookExecutionScope::default();
        let packet_sha256 = format!(
            "{:x}",
            Sha256::digest(serde_json::to_vec(&packet).map_err(|error| error.to_string())?)
        );
        {
            let mut active = self
                .active_runs
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if active.contains_key(packet.run_id()) {
                return Err("original Native run scope has not been released".into());
            }
            active.insert(
                packet.run_id().to_string(),
                ActiveInProcessRun {
                    cancellation: cancellation.clone(),
                    session_id: packet.session_id().to_string(),
                    input_stream: None,
                    packet_sha256,
                    hook_scope: hook_scope.clone(),
                    owner_ended: false,
                },
            );
        }
        let active_run_cleanup = ActiveRunCleanup {
            worker: self,
            run_id: packet.run_id().to_string(),
        };
        let binding = packet.binding.as_ref().ok_or_else(|| {
            "in-process Agent execution requires a Runtime-compiled Binding".to_string()
        })?;
        binding.validate().map_err(|error| error.to_string())?;
        packet.validate_cohort_prompt_package()?;
        if packet
            .allowed_tools
            .iter()
            .any(|tool| !binding.tool_contract_refs.contains(tool))
        {
            return Err("AgentTaskPacket tool allow-list exceeds its Binding contract".to_string());
        }
        if packet
            .allowed_skills
            .iter()
            .any(|skill| !binding.skill_refs.contains(skill))
        {
            return Err(
                "AgentTaskPacket Skill allow-list exceeds its Binding contract".to_string(),
            );
        }
        let services = self
            .services
            .upgrade()
            .ok_or_else(|| "AgentRuntime is not bound to RuntimeServices".to_string())?;
        let host = services.tool_execution_host().cloned().ok_or_else(|| {
            "RuntimeServices has no ToolHost for the in-process agent".to_string()
        })?;
        let execution_graph = services
            .graph_state_store()
            .load(packet.graph_id())
            .map_err(|error| {
                format!(
                    "in-process Agent graph `{}` is unavailable: {error}",
                    packet.graph_id()
                )
            })?;
        let parent_lineage = execution_graph.lineage.as_ref().ok_or_else(|| {
            format!(
                "in-process Agent graph `{}` has no canonical Session/Turn/Task lineage",
                packet.graph_id()
            )
        })?;
        parent_lineage.validate().map_err(str::to_string)?;
        if parent_lineage.session_id != packet.session_id()
            || parent_lineage.root_task_id != packet.assignment.root_task_id
        {
            return Err(format!(
                "AgentTaskPacket lineage does not match parent graph `{}`",
                packet.graph_id()
            ));
        }
        let execution_lineage = harness_contract::execution_graph::ExecutionGraphLineage {
            session_id: parent_lineage.session_id.clone(),
            turn_id: parent_lineage.turn_id.clone(),
            root_task_id: parent_lineage.root_task_id.clone(),
            task_id: packet.task_id().to_string(),
            generation: parent_lineage.generation,
        };
        let parent_execution_id = execution_graph
            .parent_execution
            .as_ref()
            .map(|parent| parent.execution_id.clone());
        let bounded_resource_lease = packet.team_id().is_some()
            || packet.agentic_binding.is_some()
            || binding.evaluation.is_some();
        let (host, tool_definitions, allowed_tools) =
            activate_native_tools(host, &packet, bounded_resource_lease)?;
        let tool_names = allowed_tools.iter().cloned().collect::<Vec<_>>();
        let memory_context = memory::MemoryTurnContext::new(
            packet.session_id(),
            binding.instance.instance_id.clone(),
        )
        .with_definition_lineage_id(Some(
            binding.definition_ref.definition_id.as_str().to_string(),
        ))
        .with_project_id(Some(crate::memory_project_id_for_workspace(
            services.workspace_root(),
        )))
        .with_task_id(Some(binding.data_lease.task_id.clone()))
        .with_team_id(binding.data_lease.team_id.clone())
        .with_cognitive_read_scopes(binding.data_lease.read_scopes.clone());
        let live_policy_control = services.session_execution_policy_control(packet.session_id());
        let live_session_policy = live_policy_control
            .as_ref()
            .map(crate::permissions::SessionExecutionPolicyControl::snapshot)
            .ok_or_else(|| {
                format!(
                    "agent_session_policy_missing: session `{}` has no executable policy snapshot",
                    packet.session_id()
                )
            })?;
        let commit_service = crate::execution_core::graph::ExecutionCommitService::new(Arc::clone(
            services.event_store(),
        ))
        .with_artifact_store(Arc::clone(services.artifact_store()));
        let durable_agent_receipts = commit_service
            .load_delegated_agent_tool_receipts(packet.graph_id(), packet.node_id(), packet.attempt)
            .map_err(|error| {
                format!(
                    "delegated Agent tool receipt recovery is invalid for {}:{}:{}: {error}",
                    packet.graph_id(),
                    packet.node_id(),
                    packet.attempt
                )
            })?;
        let recoverable_receipts = recoverable_effect_receipts(&durable_agent_receipts);
        let recovered_tool_receipt_count = recoverable_receipts.len();
        let recovered_agentic_protocol_pending = agentic_task_protocol_pending(&services, &packet)?;
        let recovered_tool_receipt_prompt = recovered_agent_tool_receipt_prompt(
            &recoverable_receipts,
            recovered_agentic_protocol_pending,
        );
        let durable_receipts = durable_agent_receipts
            .into_iter()
            .map(scoped_receipt_from_durable)
            .collect::<Vec<_>>();
        let recovered_sequence = commit_service
            .delegated_observation_high_water(packet.graph_id(), packet.node_id(), packet.attempt)
            .map_err(|error| error.to_string())?;
        let provider_model_obligations = packet
            .required_acceptance
            .evidence_obligations
            .iter()
            .filter(|obligation| {
                obligation.observation_requirement
                    == harness_contract::context::EvidenceObservationRequirement::ProviderModel
            })
            .cloned()
            .collect();
        let tool_executor = Arc::new(ScopedRuntimeToolExecutor {
            tool_batch: Some(
                crate::execution_core::graph::executors::agent_tool::AgentToolBatchDispatcher::new(
                    &services, &packet,
                ),
            ),
            host,
            allowed_tools: allowed_tools.clone(),
            session_id: packet.session_id().to_string(),
            sandbox_posture: live_session_policy.sandbox_posture,
            policy_revision: live_session_policy.revision,
            memory_context,
            reality_context: Some(binding.data_lease.clone()),
            model_lease: selection.model.clone(),
            execution_id: packet.graph_id().to_string(),
            node_id: packet.node_id().to_string(),
            attempt: packet.attempt,
            workspace_root: services.workspace_root().to_path_buf(),
            path_identity_resolver: Arc::clone(services.path_identity_resolver()),
            scope_locks: Arc::clone(services.scope_locks()),
            commit_service: Some(commit_service),
            resource_scopes: bounded_resource_lease.then(|| packet.resource_scopes.clone()),
            managed_invocation: packet.managed_invocation.clone(),
            next_receipt_sequence: AtomicU64::new(recovered_sequence),
            receipts: Mutex::new(durable_receipts),
            provider_model_obligations,
        });
        if packet.policy_revision != 0 && packet.policy_revision != live_session_policy.revision {
            return Err(format!(
                "agent_policy_revision_stale: packet rev {} current rev {}; replan before provider/tool execution",
                packet.policy_revision, live_session_policy.revision
            ));
        }
        // The delegated producer shares the actual published Session policy
        // owner; the immutable packet ceiling remains enforced separately.
        let bound_policy_control = live_policy_control.clone();
        let policy = permission_policy(
            bound_policy_control,
            packet.permission_ceiling,
            &allowed_tools,
        );
        let (provider_event_sender, mut provider_event_receiver) = tokio::sync::mpsc::channel(64);
        let progress_runtime = Arc::clone(services.agent_runtime());
        let progress_agent_id = packet.agent_id().to_string();
        let progress_run_id = packet.run_id().to_string();
        let progress_reporter = tokio::spawn(async move {
            let mut saw_model_output = false;
            while let Some(event) = provider_event_receiver.recv().await {
                if matches!(event, crate::CowdEvent::TextDelta { .. }) && !saw_model_output {
                    saw_model_output = true;
                    let _ = progress_runtime.record_progress(
                        &progress_agent_id,
                        "agent.provider.first_output",
                        &format!("provider produced the first output for run {progress_run_id}"),
                    );
                }
            }
        });
        let child_session = delegated_child_session(
            packet.session_id(),
            &selection.model,
            services.workspace_root(),
        );
        // An in-process role is a child execution of the parent session, not
        // an unrelated surface session. Keep the canonical session/model
        // binding available to tool and orchestration contracts.
        let child_session_id = child_session.session_id.clone();
        // RuntimeServices owns the inspected Skill snapshot. The Binding's
        // refs below remain the capability ceiling; this worker never scans
        // package directories or falls back to an empty production profile.
        let skill_catalog = services.skill_catalog();
        // Topic deltas are consumed by the conversation host at each actual
        // model step, with acknowledgement after selected successful delivery.
        let program_dossier_fragment = crate::TaskRuntimePort::new(services.as_ref())
            .get(&packet.assignment.root_task_id)
            .ok()
            .flatten()
            .map(|root| {
                let immutable = serde_json::json!({
                    "schema_version": 1,
                    "root_task_id": root.root_task_id,
                    "mission_id": root.mission_id,
                    "objective": root.objective,
                    "phases": root.phases.into_iter().map(|phase| serde_json::json!({
                        "phase_id": phase.phase_id,
                        "name": phase.name,
                        "objective": phase.objective,
                        "dependency_refs": phase.dependency_refs,
                        "plan": phase.plan,
                        "acceptance": phase.acceptance,
                        "test_commands": phase.test_commands,
                    })).collect::<Vec<_>>(),
                });
                format!(
                    "# Program dossier (Runtime-attested, immutable for this execution epoch)\nThis shared objective and acceptance context applies to every Team and Agent in the program. Role-specific objectives below refine it but cannot erase it.\n\n{}",
                    serde_json::to_string(&immutable).unwrap_or_else(|_| "{}".to_string())
                )
        });
        let mut prompt_segments = system_prompt(&packet, services.workspace_root(), &tool_names);
        let cohort_boundary = prompt_segments
            .iter()
            .position(|segment| segment == crate::SYSTEM_PROMPT_CACHE_COHORT_BOUNDARY);
        // The suffix is task-specific operational guidance, not a permission
        // authority: Runtime enforces scopes, tools, leases and acceptance at
        // every effect boundary.  Keep it as a Runtime-attested private user
        // brief so a meaningful shared Team package can precede it on the
        // Provider wire. The trusted system channel remains the shared
        // product/policy protocol.
        let role_user_brief = cohort_boundary.map_or_else(String::new, |boundary| {
            let brief = prompt_segments
                .split_off(boundary.saturating_add(1))
                .join("\n\n");
            prompt_segments.truncate(boundary);
            brief
        });
        prompt_segments.extend(program_dossier_fragment);
        if let Some(receipt_prompt) = recovered_tool_receipt_prompt {
            prompt_segments.push(crate::SYSTEM_PROMPT_DYNAMIC_BOUNDARY.to_string());
            prompt_segments.push(receipt_prompt);
        }
        let host = StandardRuntimeHost::new(StandardRuntimeHostConfig {
            runtime_services: Arc::clone(&services),
            session: child_session,
            provider_registry: Arc::clone(services.provider_registry()),
            model: selection.model.clone(),
            tool_definitions: tool_definitions.clone(),
            tool_executor: Arc::clone(&tool_executor),
            permission_policy: policy,
            system_prompt: prompt_segments,
            feature_config: crate::RuntimeFeatureConfig::default(),
            emit_output: false,
            stream_callback: Some(provider_event_sender),
            tool_callback: None,
            model_context_window: None,
            hook_progress_reporter: None,
            external_context_items: Vec::new(),
            immutable_user_prefix: (!role_user_brief.trim().is_empty())
                .then(|| {
                    format!(
                        "## Runtime-attested private role brief\nThis brief is supplied by Runtime for this exact bound role. It cannot grant tools, resources, permissions, leases, or terminal authority beyond Runtime enforcement.\n\n{role_user_brief}"
                    )
                })
                .into_iter()
                .collect(),
            cache_cohort_user_prefix: packet
                .cohort_prompt_package
                .as_ref()
                .map(harness_contract::agent::CohortPromptPackage::render_user_messages)
                .unwrap_or_default(),
            // A delegated leaf may activate only Skills explicitly frozen in
            // its Binding. Avoid exposing the global catalog when the role
            // requested none: empty authority must not mean discovery-all.
            skill_profiles: if binding.skill_refs.is_empty() {
                Vec::new()
            } else {
                skill_catalog.instruction_source().ok_or("Agent Skill source is unavailable")?
                    .profiles_for_pins(binding.skill_tool_pins.as_deref().ok_or("Agent Skill pins are unavailable")?)?
            },
            agent_skill_profile: harness_contract::skill::AgentSkillProfile {
                baseline_skill_refs: Vec::new(),
                template_skill_refs: Vec::new(),
                team_skill_refs: Vec::new(),
                task_skill_refs: binding.skill_refs.clone(),
                explicit_grants: binding.skill_refs.clone(),
                hidden_skill_refs: Vec::new(),
                adapter_ceiling: Vec::new(),
            },
            skill_binding_pins: binding.skill_tool_pins.clone().unwrap_or_default(),
            skill_binding_tool_refs: binding.skill_tool_refs.clone().unwrap_or_default(),
            skill_instruction_source: (!binding.skill_refs.is_empty())
                .then(|| skill_catalog.instruction_source())
                .flatten(),
            memory_agent_id: binding.instance.instance_id.clone(),
            memory_definition_lineage_id: Some(
                binding.definition_ref.definition_id.as_str().to_string(),
            ),
            memory_team_id: binding.data_lease.team_id.clone(),
            memory_read_scopes: binding.data_lease.read_scopes.clone(),
            reality_binding: Some(binding.clone()),
            execution_identity: Some(packet.assignment.execution_identity.clone()),
            execution_lineage: Some(execution_lineage),
            execution_parent: Some(harness_contract::execution_graph::ExecutionParentBinding {
                execution_id: packet.graph_id().to_string(),
                node_id: packet.node_id().to_string(),
            }),
            execution_role: crate::TurnExecutionRole::DelegatedLeaf,
            recovered_tool_receipt_count,
            recovered_tool_receipts_require_text_only: !recovered_agentic_protocol_pending,
        });
        let mut runtime = match host {
            Ok(runtime) => runtime,
            Err(error) => {
                return Err(format!(
                    "failed to initialize in-process agent host: {error}"
                ));
            }
        };
        packet.budget_lease.validate().map_err(str::to_string)?;
        runtime
            .set_delegated_provider_budget(packet.budget_lease.clone())
            .map_err(|error| error.to_string())?;
        // A delegated role has a bounded evidence obligation. It retains the
        // parent session authority but must not inherit MainTurn's broad,
        // open-ended exploration profile.
        runtime.set_context_profile(ContextProfile::SubAgent);
        runtime.bind_skill_task_objective(packet.objective.clone());
        runtime.set_execution_service_class(if binding.evaluation.is_some() {
            harness_contract::execution_graph::ExecutionServiceClass::Maintenance
        } else if packet.managed_invocation.is_some() {
            harness_contract::execution_graph::ExecutionServiceClass::Background
        } else {
            harness_contract::execution_graph::ExecutionServiceClass::Foreground
        });
        runtime.set_delegated_focus_policy(
            0,
            packet_focus_acceptance_scopes(&packet),
            packet_required_output_fields(&packet),
        );
        // Delegated Agents share the parent Session's evidence authority, but
        // only the parent Turn may publish conversation messages. The child
        // result returns through AgentReturnPacket and the Team reducer.
        let input_stream = runtime.session_input_stream();
        {
            let mut active = self
                .active_runs
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let original = active
                .get_mut(packet.run_id())
                .ok_or("original Native run owner missing")?;
            original.session_id = child_session_id.clone();
            original.input_stream = Some(input_stream.clone());
        }
        runtime.set_hook_execution_scope(hook_scope);
        // Durable replay happens at the original ModelStep checkpoint, after
        // its child Turn identity exists (not as a new parent Session turn).
        if self
            .pending_cancellations
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .remove(packet.run_id())
        {
            cancellation.cancel();
        }
        // Only the real root Session ingress can supply this parent control.
        let resolved_parent = parent_execution_id
            .as_deref()
            .and_then(|execution_id| services.resolve_active_execution_bus_with_fence(execution_id));
        let cancellation = if let Some((_, _, Some(original))) = resolved_parent.as_ref() {
            if let Some((fence, root_control, claim, input, requested)) = original.for_lineage(packet.session_id(), &parent_lineage.turn_id) {
                runtime.set_session_execution_fence(fence);
                runtime.set_original_session_claim(Some(claim));
                runtime.install_original_policy_input_context(input, requested);
                crate::CancellationToken::linked(cancellation, root_control.token())
            } else { cancellation }
        } else { cancellation };
        // The delegated run owner and every model step must consult the same
        // turn-level cancellation home; a provider step stop remains separate.
        let turn_id = packet.assignment.execution_identity.turn_id().unwrap_or(packet.run_id());
        let control = crate::execution_core::services::TurnCancellationControl::operational_with_token(
            &child_session_id,
            turn_id,
            packet.graph_id(),
            cancellation.clone(),
        );
        runtime.install_provider_cancellation_control(Some(control))
            .map_err(|error| format!("failed to install delegated turn cancellation control: {error}"))?;
        runtime.install_turn_control(cancellation, crate::HookAbortSignal::default());
        let child_bus = runtime.cowd_bus().cloned().ok_or_else(|| {
            "in-process Agent Runtime is missing its causal event bus".to_string()
        })?;
        if let Some((root_execution_id, parent_bus, _)) = resolved_parent.as_ref() {
            child_bus.forward_to(
                parent_bus,
                crate::CowdExecutionLineage {
                    parent_execution_id: root_execution_id.clone(),
                    graph_id: packet.graph_id().to_string(),
                    node_id: packet.node_id().to_string(),
                    team_id: packet.team_id().map(str::to_owned),
                    agent_id: Some(packet.agent_id().to_string()),
                },
            );
        } else if let Some(parent_execution_id) = parent_execution_id.as_deref() {
            tracing::debug!(
                parent_execution_id,
                graph_id = packet.graph_id(),
                agent_id = packet.agent_id(),
                "root Session event bus is no longer active; child evidence remains durable"
            );
        }
        let root_execution_id = resolved_parent
            .as_ref()
            .map(|(root_execution_id, _, _)| root_execution_id.clone())
            .unwrap_or_else(|| packet.graph_id().to_string());
        let activity_generation = parent_lineage.generation;
        let activity_id = format!(
            "activity:execution:{}:node:{}",
            packet.graph_id(),
            packet.node_id()
        );
        let child_execution_scope = child_bus.enter_execution_with_activity(
            crate::CowdExecutionContext {
                execution_id: packet.run_id().to_string(),
                session_id: packet.session_id().to_string(),
                turn_id: packet
                    .assignment
                    .execution_identity
                    .turn_id()
                    .unwrap_or(packet.run_id())
                    .to_string(),
            },
            Some(harness_contract::projection::RuntimeActivityBinding {
                root_execution_id,
                session_id: packet.session_id().to_string(),
                turn_id: packet
                    .assignment
                    .execution_identity
                    .turn_id()
                    .unwrap_or(packet.run_id())
                    .to_string(),
                root_task_id: packet.assignment.root_task_id.clone(),
                task_id: packet.task_id().to_string(),
                activity_id: activity_id.clone(),
                node_id: Some(packet.node_id().to_string()),
                parent_activity_id: Some(format!("activity:execution:{}", packet.graph_id())),
                initiator_activity_id: Some(activity_id),
                team_run_id: packet.team_id().map(str::to_owned),
                agent_instance_id: Some(packet.agent_id().to_string()),
                agent_run_id: Some(packet.run_id().to_string()),
                skill_id: None,
                skill_revision: None,
                skill_activation_id: None,
                tool_contract_id: None,
                tool_call_id: None,
                approval_id: None,
                parallel_group_id: None,
                revision: u64::from(packet.attempt.max(1)),
                fence: packet.expected_graph_revision.max(1),
                generation: activity_generation,
            }),
        );
        let _ = services.agent_runtime().record_progress(
            packet.agent_id(),
            "agent.execution.started",
            "provider-backed child execution admitted",
        );
        // A review execution must start with the submitted bodies in context, so
        // even a reviewer that verdicts on its first turn judges from the exact
        // content instead of metadata (which the runtime rejects).
        let mut first_prompt = String::from(
            "Begin the bounded role using the Runtime-attested shared Team context and private role brief above. Return verified findings, evidence, and genuine gaps.",
        );
        if let Some(bodies) = prefetch_review_bodies(services.as_ref(), &packet).await {
            first_prompt.push_str(&bodies);
        }
        let result = runtime
            .submit_turn(&first_prompt, &SharedPrompter::none())
            .await;
        let mut summary = match result {
            Ok(summary) => summary,
            Err(error) => {
                let error = format!("in-process agent turn failed: {error}");
                services.fail_agent_live_execution(packet.run_id(), error.clone());
                drop(runtime);
                drop(child_execution_scope);
                drop(active_run_cleanup);
                return Err(error);
            }
        };
        // Agent autonomy is a bounded lifecycle, not a one-shot prompt hint.
        // Before accepting a terminal answer, surface newly committed Team
        // work/inbox facts and give this same bound Agent a chance to close an
        // actionable bid, claim, submission or review. This is never a pure
        // bidding round: it runs only when durable work already needs an
        // action from this identity and remains under the original budget,
        // permission, graph and attempt fences.
        // A Team may need more than one lifecycle action per Agent (proposal,
        // bid, claim, submit, then an independent review).  Keep the loop
        // finite and budget-governed, but do not abandon an actionable work
        // item merely because a provider marks an intermediate response
        // `Partial` or `Open`.
        // Continue while durable work is actionable and the owning execution
        // still has time/budget. There is deliberately no fixed "N rounds"
        // business rule here: a checkpoint is useful only when it observes a
        // new durable state. Repeating the same checkpoint twice is a
        // liveness fuse; a changing state may continue until the packet's
        // existing deadline/budget fence is reached.
        let mut previous_checkpoint_digest: Option<String> = None;
        let mut repeated_checkpoint_count = 0usize;
        loop {
            if packet.deadline_at_ms > 0
                && crate::tool_invocation::now_ms() >= packet.deadline_at_ms
            {
                let _ = services.agent_runtime().record_progress(
                    packet.agent_id(),
                    "agent.autonomy.checkpoint_stopped",
                    "autonomy continuation reached the durable execution deadline",
                );
                break;
            }
            let Some(mut checkpoint) = agent_autonomy_checkpoint(&services, &packet)? else {
                break;
            };
            // A review checkpoint carries the submitted bodies directly, so a
            // weak reviewer judges from the artifact content rather than from
            // metadata alone (which the runtime rejects).
            if let Some(bodies) = prefetch_review_bodies(services.as_ref(), &packet).await {
                checkpoint.prompt.push_str(&bodies);
            }
            let checkpoint_digest = {
                let receipts = tool_executor
                    .receipts
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                agent_autonomy_progress_digest(&checkpoint.prompt, &receipts)
            };
            if previous_checkpoint_digest.as_deref() == Some(checkpoint_digest.as_str()) {
                repeated_checkpoint_count = repeated_checkpoint_count.saturating_add(1);
            } else {
                previous_checkpoint_digest = Some(checkpoint_digest);
                repeated_checkpoint_count = 0;
            }
            if repeated_checkpoint_count >= 2 {
                let _ = services.agent_runtime().record_progress(
                    packet.agent_id(),
                    "agent.autonomy.checkpoint_stopped",
                    "identical actionable checkpoint repeated without durable progress",
                );
                break;
            }
            let _ = services.agent_runtime().record_progress(
                packet.agent_id(),
                "agent.autonomy.checkpoint",
                "durable Team work requires a progress-bearing continuation",
            );
            if checkpoint.requires_tool_action {
                if let Err(error) = runtime.require_next_model_tool_action(checkpoint.tool_ids.clone()) {
                    let error = format!("in-process agent checkpoint control failed: {error}");
                    services.fail_agent_live_execution(packet.run_id(), error.clone());
                    drop(runtime);
                    drop(child_execution_scope);
                    drop(active_run_cleanup);
                    return Err(error);
                }
            }
            let continuation = runtime
                .submit_turn(&checkpoint.prompt, &SharedPrompter::none())
                .await;
            match continuation {
                Ok(updated) => {
                    let may_continue =
                        autonomy_continuation_may_advance(updated.terminal_completion);
                    summary = updated;
                    if !may_continue && !checkpoint.requires_tool_action {
                        let _ = services.agent_runtime().record_progress(
                            packet.agent_id(),
                            "agent.autonomy.checkpoint_stopped",
                            "bounded collaboration continuation reached a non-satisfied terminal Goal; no duplicate continuation was attempted",
                        );
                        break;
                    }
                }
                Err(error) => {
                    let _ = services.agent_runtime().record_progress(
                        packet.agent_id(),
                        "agent.autonomy.checkpoint_failed",
                        &format!("bounded collaboration continuation failed: {error}"),
                    );
                    if runtime.conversation_control_available().is_err() {
                        let error = format!("in-process agent continuation failed: {error}");
                        services.fail_agent_live_execution(packet.run_id(), error.clone());
                        drop(runtime);
                        drop(child_execution_scope);
                        drop(active_run_cleanup);
                        return Err(error);
                    }
                    // The next bounded round reloads the durable Team state
                    // and may receive a fresh action template (for example
                    // after a concurrent bid advanced the work revision).
                    continue;
                }
            }
        }
        normalize_verified_narrative_terminal(&packet, &tool_executor, &mut summary);
        let scoped_receipts = tool_executor
            .receipts
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone();
        let mut observed_evidence = model_observed_evidence(
            &packet.required_acceptance,
            &summary.model_observations,
            &scoped_receipts,
        );
        for receipt in &summary.early_tool_receipts {
            if receipt.outcome.status != crate::RuntimeToolExecutionStatus::Executed {
                continue;
            }
            for observed in &receipt.outcome.observed_evidence {
                if !observed_evidence.contains(observed) {
                    observed_evidence.push(observed.clone());
                }
            }
        }
        let mut evidence_refs = agent_evidence_refs(
            &packet,
            &summary.context_turn_report.audit_projections,
            &scoped_receipts,
        );
        for receipt in &summary.early_tool_receipts {
            evidence_refs.extend(
                receipt
                    .outcome
                    .observed_evidence
                    .iter()
                    .filter_map(|evidence| evidence.evidence_ref.clone()),
            );
        }
        evidence_refs.sort_by(|left, right| {
            left.evidence_ref
                .ref_type
                .cmp(&right.evidence_ref.ref_type)
                .then_with(|| left.evidence_ref.id.cmp(&right.evidence_ref.id))
        });
        evidence_refs.dedup_by(|left, right| left.evidence_ref == right.evidence_ref);
        let (acceptance, runtime_change_receipts) = derive_receipt_backed_satisfied_criteria(
            &packet,
            &summary.final_answer,
            &evidence_refs,
            &tool_executor,
            &observed_evidence,
        );
        // `submit_turn` is the delegated child terminal boundary. From this
        // point onward Runtime performs only deterministic presentation
        // normalization and receipt evaluation: it never asks a Provider to
        // rewrite or repair the terminal answer. Receipt-backed technical
        // prose may be carried into a presentation field, while missing
        // risk/unresolved declarations remain missing so the canonical Agent
        // validator/Team reducer can degrade or reject without hidden model
        // work.
        // Dropping the host drops the provider callback sender. The bounded
        // reporter owns no runtime state beyond the lifecycle projection, so
        // it can be joined before the terminal Agent result is committed.
        drop(runtime);
        let _ = progress_reporter.await;
        let mut runtime_write_attempt_paths = summary.write_attempt_paths.clone();
        runtime_write_attempt_paths.extend(
            tool_executor
                .receipts
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .iter()
                .filter(|receipt| {
                    receipt.effect_kind == harness_contract::tool::ToolEffectKind::Write
                })
                .flat_map(|receipt| receipt.paths.iter().cloned()),
        );
        runtime_write_attempt_paths.sort();
        runtime_write_attempt_paths.dedup();
        let required_acceptance =
            crate::acceptance_evaluator::AcceptanceEvaluator::effective_required(
                &packet.required_acceptance,
                &packet.acceptance,
            );
        let terminal_structured_fields = structured_agent_output(&summary.final_answer)
            .map(|object| object.keys().cloned().collect::<Vec<_>>())
            .unwrap_or_default();
        tracing::debug!(
            run_id = packet.run_id(),
            final_answer_bytes = summary.final_answer.len(),
            structured_fields = ?terminal_structured_fields,
            terminal_completion = ?summary.terminal_completion,
            "delegated Agent terminal carrier prepared"
        );
        let receipt_snapshot =
            crate::acceptance_evaluator::AcceptanceReceiptSnapshot::from_terminal(
                required_acceptance,
                acceptance.clone(),
                observed_evidence,
            );
        let (observed_acceptance, acceptance_evaluation) =
            crate::acceptance_evaluator::AcceptanceEvaluator::evaluate_snapshot(receipt_snapshot);
        let changes = runtime_change_receipts
            .iter()
            .map(|receipt| receipt.path.clone())
            .collect::<Vec<_>>();
        let receipt_summary = tool_executor
            .receipts
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .iter()
            .map(|receipt| {
                let digest_changed =
                    receipt
                        .paths
                        .iter()
                        .any(|path| match receipt.prior_states.get(path) {
                            Some(harness_contract::context::WorkspacePriorState::Existing {
                                sha256,
                            }) => {
                                receipt
                                    .after_digests
                                    .get(path)
                                    .and_then(|digest| digest.as_deref())
                                    != Some(sha256.as_str())
                            }
                            Some(harness_contract::context::WorkspacePriorState::Absent) => {
                                receipt.after_digests.get(path).is_some_and(Option::is_some)
                            }
                            None => false,
                        });
                format!(
                    "{}:{:?}:{:?}:changed={digest_changed}",
                    receipt.sequence, receipt.effect_kind, receipt.paths
                )
            })
            .collect::<Vec<_>>();
        let contract_criteria = packet_acceptance_contract(&packet)
            .into_iter()
            .map(|requirement| requirement.criterion)
            .collect::<Vec<_>>();
        let pending_evidence_scopes = packet_focus_acceptance_scopes(&packet);
        let _ = services.agent_runtime().record_progress(
            packet.agent_id(),
            "agent.acceptance.evaluated",
            &format!(
                "accepted={acceptance:?}; changes={changes:?}; receipts={receipt_summary:?}; contract={contract_criteria:?}; pending_evidence_scopes={pending_evidence_scopes:?}; observed_acceptance={observed_acceptance:?}"
            ),
        );
        let (status, failure) =
            agent_terminal_outcome(summary.terminal_completion, &summary.final_answer);
        let terminal_ref = format!("agent-terminal:{}", packet.run_id());
        // The fixture pause is inside the actual backend future, while its
        // active-run cleanup and original AgentRuntime exit owner are alive.
        // Business ToolHost receipts are already complete at this point.
        #[cfg(any(test, feature = "test-fixtures"))]
        let _fixture_exit_hold = super::exit_hold::enter(&packet).await;
        match status {
            AgentTerminalStatus::Completed => services.complete_agent_live_execution(
                packet.run_id(),
                &summary.context_turn_report,
                &runtime_write_attempt_paths,
                terminal_ref,
            ),
            AgentTerminalStatus::Blocked => services.block_agent_live_execution(
                packet.run_id(),
                &summary.context_turn_report,
                &runtime_write_attempt_paths,
                terminal_ref,
                failure
                    .clone()
                    .unwrap_or_else(|| "delegated Agent was blocked".to_string()),
            ),
            AgentTerminalStatus::Cancelled => services.cancel_agent_live_execution(
                packet.run_id(),
                failure
                    .clone()
                    .unwrap_or_else(|| "delegated Agent was cancelled".to_string()),
            ),
            AgentTerminalStatus::Failed => services.fail_agent_live_execution(
                packet.run_id(),
                failure
                    .clone()
                    .unwrap_or_else(|| "delegated Agent failed".to_string()),
            ),
        }
        if let Some(binding) = packet.agentic_binding.as_ref() {
            let reason = format!(
                "agent terminal {status:?}; the attempt it owned must not outlive it: {}",
                failure.clone().unwrap_or_default()
            );
            if let Err(error) = services
                .settle_agent_attempt_at_terminal(binding, packet.run_id(), &reason)
                .await
            {
                tracing::warn!(
                    target: "cowd::agentic",
                    run_id = packet.run_id(),
                    %error,
                    "the attempt this Agent owned was not settled at its terminal"
                );
            }
        }
        drop(child_execution_scope);
        drop(active_run_cleanup);
        Ok(AgentReturnPacket {
            run_id: packet.run_id().to_string(),
            agent_id: packet.agent_id().to_string(),
            task_id: packet.task_id().to_string(),
            session_id: packet.session_id().to_string(),
            mission_id: packet.mission_id().to_string(),
            team_id: packet.team_id().map(str::to_owned),
            graph_id: packet.graph_id().to_string(),
            node_id: packet.node_id().to_string(),
            attempt: packet.attempt,
            expected_graph_revision: packet.expected_graph_revision,
            status,
            outcome: summary.final_answer,
            answer_candidate: None,
            observed_acceptance,
            acceptance_evaluation: Some(acceptance_evaluation),
            acceptance,
            evidence_refs,
            changes,
            runtime_change_receipts,
            conflicts: Vec::new(),
            unresolved: Vec::new(),
            input_tokens: u64::from(summary.usage.input_tokens),
            output_tokens: u64::from(summary.usage.output_tokens),
            cache_creation_input_tokens: summary.model_telemetry.cache_create_tokens,
            cache_read_input_tokens: summary.model_telemetry.cache_read_tokens,
            cached_tokens: summary.model_telemetry.cache_read_tokens,
            // Keep the model that actually completed the child turn. The
            // selector value remains the requested lease and may differ after
            // a configured provider fallback.
            model: summary
                .model_telemetry
                .model
                .clone()
                .unwrap_or(selection.model),
            provider: selection.provider,
            tool_calls: summary.tool_results.len() as u64,
            duplicate_tool_calls: summary.duplicate_tool_calls,
            max_tool_concurrency_observed: u64::try_from(summary.max_tool_concurrency_observed)
                .unwrap_or(u64::MAX),
            parallel_tool_batches: u64::try_from(summary.parallel_tool_batches).unwrap_or(u64::MAX),
            runtime_write_attempt_paths,
            runtime_observed_resource_scopes: Vec::new(),
            failure,
        })
    }

    fn local_hook_scope_closed(&self, run_id: &str, packet_sha256: &str) -> Option<bool> {
        // The retained child/pipe contract is Unix-specific. Other platforms
        // retain their pre-existing backend-future contract; no new token
        // linkage or physical proof is inferred from an empty Unix scope.
        #[cfg(not(unix))]
        {
            let _ = (run_id, packet_sha256);
            return None;
        }
        #[cfg(unix)]
        {
            let scope = {
                let active = self
                    .active_runs
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                let Some(run) = active.get(run_id) else {
                    return Some(false);
                };
                if run.packet_sha256 != packet_sha256 || !run.owner_ended {
                    return Some(false);
                }
                run.hook_scope.clone()
            };
            Some(scope.try_quiesce())
        }
    }

    fn release_local_hook_scope(&self, run_id: &str, packet_sha256: &str) {
        let mut active = self
            .active_runs
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let releasable = active.get(run_id).is_some_and(|run| {
            run.packet_sha256 == packet_sha256 && run.owner_ended && run.hook_scope.is_closed()
        });
        if releasable {
            self.record_completed_run(run_id);
            active.remove(run_id);
            self.pending_cancellations
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .remove(run_id);
        }
    }

    async fn command(
        &self,
        handle: &AgentRunHandle,
        request: &AgentCommandRequest,
    ) -> Result<(), harness_contract::agent::AgentCommandRejectReason> {
        match request.command {
            harness_contract::agent::AgentCommand::Interrupt
            | harness_contract::agent::AgentCommand::Cancel
            | harness_contract::agent::AgentCommand::Shutdown => {
                let active_token = self
                    .active_runs
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .get(&handle.run_id)
                    .map(|active| {
                        // Register the durable-in-worker intent while the
                        // active handle is still protected. Cleanup acquires
                        // the locks in the same order, so it cannot remove the
                        // handle and then leave a late tombstone behind.
                        self.pending_cancellations
                            .lock()
                            .unwrap_or_else(std::sync::PoisonError::into_inner)
                            .insert(handle.run_id.clone());
                        active.cancellation.clone()
                    });
                if let Some(token) = active_token {
                    // Command acceptance means the cancellation intent reached
                    // the canonical run owner. Provider/tool unwind and map
                    // cleanup are asynchronous lifecycle facts; waiting for
                    // them here made a slow but valid cancel look like an
                    // unsupported backend and broke Session cascade.
                    token.cancel();
                    Ok(())
                } else if self.run_completed(&handle.run_id) {
                    // A terminal command is idempotent across the narrow
                    // cleanup-to-Runtime-commit window.
                    Ok(())
                } else {
                    // A restored Running projection without an active owner
                    // is not a recoverable backend handle. Never acknowledge
                    // a cancellation that no execution can observe.
                    Err(harness_contract::agent::AgentCommandRejectReason::UnsupportedByBackend)
                }
            }
            harness_contract::agent::AgentCommand::SendInput => {
                let input = request
                    .input
                    .as_ref()
                    .ok_or(harness_contract::agent::AgentCommandRejectReason::InvalidInput)?;
                let active = self
                    .active_runs
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .get(&handle.run_id)
                    .cloned()
                    .ok_or(
                        harness_contract::agent::AgentCommandRejectReason::UnsupportedByBackend,
                    )?;
                let input_stream = active.input_stream.as_ref().ok_or(
                    harness_contract::agent::AgentCommandRejectReason::UnsupportedByBackend,
                )?;
                if active.owner_ended || input_stream.active_turn_id().is_none() {
                    // The durable intent remains queued for the first actual
                    // ModelStep; do not misclassify it as a new Session turn.
                    return Err(
                        harness_contract::agent::AgentCommandRejectReason::UnsupportedByBackend,
                    );
                }
                let envelope = SessionInputEnvelope::text(
                    active.session_id,
                    InputSourceKind::Agent,
                    agent_input_text(input),
                )
                .with_source_ref(format!("agent-input:{}", handle.run_id))
                .with_source_message_id(request.command_id.clone());
                let receipt = input_stream.admit(envelope, input_stream.runtime_state());
                if matches!(
                    receipt.status,
                    harness_contract::turn::SessionInputStatus::RejectedPolicy
                        | harness_contract::turn::SessionInputStatus::Failed
                ) {
                    Err(harness_contract::agent::AgentCommandRejectReason::InvalidInput)
                } else {
                    Ok(())
                }
            }
            harness_contract::agent::AgentCommand::Pause
            | harness_contract::agent::AgentCommand::Resume => {
                Err(harness_contract::agent::AgentCommandRejectReason::UnsupportedByBackend)
            }
        }
    }
}

/// Read the submitted artifact bodies for a review checkpoint (bounded) so the
/// reviewer can judge from the content rather than from metadata alone. Returns
/// `None` for a non-review packet or when nothing readable was submitted.
async fn prefetch_review_bodies(
    services: &RuntimeServices,
    packet: &AgentTaskPacket,
) -> Option<String> {
    let agentic = packet.agentic_binding.as_ref()?;
    let harness_contract::agent::AgenticExecutionFocus::TaskReview { task_ref } = &agentic.focus
    else {
        return None;
    };
    let projection = services
        .agent_action_service()
        .project(&agentic.program_id)
        .ok()?;
    let task = projection.tasks.get(task_ref)?;
    if task.artifact_refs.is_empty() {
        return None;
    }
    const MAX_BODY_BYTES: usize = 16 * 1024;
    let mut sections = Vec::new();
    // Chapter 84 (L1-1′): the attestation must name the exact bytes the runtime
    // delivered, not only the artifact ids: the review verdict binds to this
    // digest set, which is what makes the whole citation chain unnecessary.
    let mut bodies = Vec::new();
    for artifact_ref in &task.artifact_refs {
        let Some(artifact) = projection.artifacts.get(artifact_ref) else {
            continue;
        };
        let Ok(record) = services.artifact_store().resolve(&artifact.content_ref) else {
            continue;
        };
        let Ok(bytes) = services
            .artifact_store()
            .read(&record, &record.visibility_scope, None)
            .await
        else {
            continue;
        };
        let truncated = bytes.len() > MAX_BODY_BYTES;
        let mut body =
            String::from_utf8_lossy(&bytes[..bytes.len().min(MAX_BODY_BYTES)]).into_owned();
        if truncated {
            body.push_str("\n… [truncated; read the artifact reference for the remainder]");
        }
        bodies.push(serde_json::json!({
            "artifact_ref": artifact_ref,
            "content_ref": artifact.content_ref,
            "sha256": record.sha256,
            "bytes": record.bytes,
        }));
        sections.push(format!(
            "### {artifact_ref} (content_ref: {})\n{body}",
            artifact.content_ref
        ));
    }
    if sections.is_empty() {
        return None;
    }
    // Durable attestation: the runtime handed this reviewer the submitted
    // bodies, so the physical-read guard is satisfied without a separate tool
    // read. Best-effort; the prompt still carries the bodies regardless.
    let stream_id = format!("agentic-program:{}", agentic.program_id);
    if let Ok(revision) = services.event_store().stream_revision(&stream_id) {
        let event = crate::RuntimeTransactionEventInput {
            event: crate::RuntimeEventInput {
                stream_id: stream_id.clone(),
                scope: crate::RuntimeEventScope::Program,
                kind: "agentic.review_body_prefetched".to_string(),
                status: Some("prefetched".to_string()),
                actor: Some(agentic.agent_id.clone()),
                refs: Vec::new(),
                payload: serde_json::json!({
                    "program_id": agentic.program_id,
                    "task_ref": task.task_id,
                    "agent_id": agentic.agent_id,
                    "execution_id": packet.graph_id(),
                    "artifact_refs": task.artifact_refs,
                    "bodies": bodies,
                }),
            },
            idempotency_key: Some(format!(
                "review-body-prefetched:{}:{}",
                agentic.program_id,
                packet.graph_id()
            )),
            schema_version: 1,
        };
        let _ = services
            .event_store()
            .append_transaction(crate::AppendTransactionRequest {
                transaction_id: format!(
                    "review-body-prefetched:{}:{}",
                    agentic.program_id,
                    packet.graph_id()
                ),
                expected_streams: vec![crate::ExpectedStreamRevision {
                    stream_id,
                    expected_revision: revision,
                }],
                events: vec![event],
            });
    }
    Some(format!(
        "\n\n## Submitted artifact bodies for this review\nJudge from these exact submitted contents, not from metadata:\n{}",
        sections.join("\n\n")
    ))
}
