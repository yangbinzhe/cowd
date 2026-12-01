//! Stable host construction and route composition.

use super::*;

/// Durable identity and cancellation facts for one submitted turn. The
/// supervisor can abort its owned future without polling it again, so `Drop`
/// must be able to record the interruption without awaiting anything.
struct TurnEndDiagnostics {
    store: Arc<crate::RuntimeEventStore>,
    supervisor: Arc<crate::RuntimeExecutionSupervisor>,
    session_id: String,
    turn_id: String,
    execution_id: String,
    cancellation: Option<crate::CancellationToken>,
    turn_control: Option<Arc<crate::execution_core::services::TurnCancellationControl>>,
}

impl TurnEndDiagnostics {
    fn new(
        store: Arc<crate::RuntimeEventStore>,
        supervisor: Arc<crate::RuntimeExecutionSupervisor>,
        session_id: String,
        turn_id: String,
        execution_id: String,
    ) -> Self {
        Self {
            store,
            supervisor,
            session_id,
            turn_id,
            execution_id,
            cancellation: None,
            turn_control: None,
        }
    }

    fn bind_runtime<T: ToolExecutor>(
        &mut self,
        runtime: &crate::ConversationRuntime<ProviderRuntimeClient, T>,
    ) {
        self.cancellation = Some(runtime.cancellation_token());
        self.turn_control = runtime.original_turn_control().ok();
    }

    fn cancellation_requested(&self) -> bool {
        self.turn_control
            .as_ref()
            .is_some_and(|control| control.requested_source().is_some())
    }

    fn interruption_cause(&self) -> String {
        std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            if self.supervisor.health().lifecycle != "open" {
                "supervisor cancel".to_string()
            } else if self.cancellation_requested() {
                "authorized request cancel".to_string()
            } else if self
                .cancellation
                .as_ref()
                .is_some_and(crate::CancellationToken::is_cancelled)
            {
                "provider/turn cancellation".to_string()
            } else {
                "turn body returned early".to_string()
            }
        }))
        .unwrap_or_else(|_| "turn interruption cause unavailable".to_string())
    }

    /// Best-effort synchronous durable append. `Drop` must never propagate a
    /// panic from diagnostics or storage, and a failed append must not replace
    /// the cause in the host-facing error.
    fn record(&self, cause: &str, message: &str) -> Option<String> {
        let appended = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let lifecycle = self.supervisor.health().lifecycle;
            let turn_cancelled = self
                .cancellation
                .as_ref()
                .is_some_and(crate::CancellationToken::is_cancelled);
            self.store
                .append(crate::runtime_event_store::RuntimeEventInput {
                    stream_id: format!("session:{}", self.session_id),
                    scope: crate::RuntimeEventScope::Session,
                    kind: "conversation.turn_ended".to_string(),
                    status: Some(
                        if cause.contains("cancel") {
                            "cancelled"
                        } else {
                            "failed"
                        }
                        .to_string(),
                    ),
                    actor: Some("conversation_host".to_string()),
                    refs: vec![
                        crate::runtime_event_store::RuntimeEventRef {
                            kind: "execution".to_string(),
                            id: self.execution_id.clone(),
                        },
                        crate::runtime_event_store::RuntimeEventRef {
                            kind: "session".to_string(),
                            id: self.session_id.clone(),
                        },
                        crate::runtime_event_store::RuntimeEventRef {
                            kind: "turn".to_string(),
                            id: self.turn_id.clone(),
                        },
                    ],
                    payload: serde_json::json!({
                        "cause": cause,
                        "message": message,
                        "supervisor_lifecycle": lifecycle,
                        "turn_cancelled": turn_cancelled,
                        "cancellation_requested": self.cancellation_requested(),
                    }),
                })
        }));
        match appended {
            Ok(Ok(event)) => Some(format!("{}:{}", event.kind, event.event_id)),
            Ok(Err(error)) => {
                tracing::warn!(%error, cause, "failed to record conversation turn end");
                None
            }
            Err(_) => {
                tracing::warn!(cause, "conversation turn end diagnostic panicked");
                None
            }
        }
    }
}

fn runtime_failure_cause(error: &RuntimeError) -> Option<String> {
    let message = error.to_string();
    if message.contains("DeadlineExpired") {
        Some("provider DeadlineExpired".to_string())
    } else if message.contains("cancel") {
        Some("turn cancellation".to_string())
    } else {
        None
    }
}

async fn await_turn_submit<F, Requested>(
    mut submit: std::pin::Pin<Box<F>>,
    cancellation: crate::CancellationToken,
    cancellation_requested: Requested,
    result_records_cause: impl FnOnce(&F::Output) -> bool,
    diagnostics: Option<Arc<TurnEndDiagnostics>>,
) -> F::Output
where
    F: std::future::Future,
    Requested: Fn() -> bool,
{
    let mut interruption = None;
    let early = tokio::select! {
        biased;
        result = &mut submit => Some(result),
        _ = cancellation.cancelled() => {
            let cause = if cancellation_requested() {
                "authorized request cancel"
            } else {
                "provider/turn cancellation"
            };
            interruption = Some((
                cause.to_string(),
                format!("submitted Runtime turn cancelled: {cause}"),
            ));
            None
        }
    };
    let result = match early {
        Some(result) => result,
        // Cancellation is an observation, not ownership transfer: the submit
        // future still owns the ConversationRuntime and must be allowed to
        // return it to the host.
        None => submit.await,
    };
    if let Some((cause, message)) = interruption {
        // A provider failure that surfaced while draining is more specific
        // than the cancellation observation and is recorded by the guard.
        if !result_records_cause(&result) {
            if let Some(diagnostics) = diagnostics.as_ref() {
                let _ = diagnostics.record(&cause, &message);
            }
        }
    }
    result
}

/// Publishes the conversation turn's outcome exactly once.
///
/// The awaiting host reads `completion_receiver`: if the sender is dropped
/// without a value, all it can report is `channel closed`, which discards the
/// reason the turn ended. Every exit path — including a panic while the turn
/// body is polled — therefore goes through this guard, so the host always sees
/// the real cause. `Drop` is the last resort: it records the interruption in
/// the durable execution journal and publishes an error that references it.
struct CompletionSenderGuard<T: ToolExecutor> {
    sender: Option<
        tokio::sync::oneshot::Sender<(
            Option<Box<crate::ConversationRuntime<ProviderRuntimeClient, T>>>,
            Result<TurnSummary, RuntimeError>,
        )>,
    >,
    settled: bool,
    diagnostics: Option<Arc<TurnEndDiagnostics>>,
}

impl<T: ToolExecutor> CompletionSenderGuard<T> {
    fn new(
        sender: tokio::sync::oneshot::Sender<(
            Option<Box<crate::ConversationRuntime<ProviderRuntimeClient, T>>>,
            Result<TurnSummary, RuntimeError>,
        )>,
    ) -> Self {
        Self {
            sender: Some(sender),
            settled: false,
            diagnostics: None,
        }
    }

    fn with_diagnostics(mut self, diagnostics: Arc<TurnEndDiagnostics>) -> Self {
        self.diagnostics = Some(diagnostics);
        self
    }

    fn record_end(&self, cause: &str, message: &str) -> Option<String> {
        self.diagnostics
            .as_ref()
            .and_then(|diagnostics| diagnostics.record(cause, message))
    }

    fn complete(
        &mut self,
        runtime: Option<Box<crate::ConversationRuntime<ProviderRuntimeClient, T>>>,
        result: Result<TurnSummary, RuntimeError>,
    ) {
        if let Err(error) = &result {
            if let Some(cause) = runtime_failure_cause(error) {
                let _ = self.record_end(&cause, &error.to_string());
            }
        }
        self.settled = true;
        if let Some(sender) = self.sender.take() {
            let _ = sender.send((runtime, result));
        }
    }

    fn fail(&mut self, error: RuntimeError) {
        self.complete(None, Err(error));
    }

    /// Fail while handing the runtime back to the host.
    ///
    /// A turn that failed after it took ownership of the runtime must still
    /// return that runtime; dropping it would poison the host and refuse every
    /// later turn of the same session.
    fn fail_with(
        &mut self,
        runtime: Option<Box<crate::ConversationRuntime<ProviderRuntimeClient, T>>>,
        error: RuntimeError,
    ) {
        self.complete(runtime, Err(error));
    }
}

impl<T: ToolExecutor> Drop for CompletionSenderGuard<T> {
    fn drop(&mut self) {
        if self.settled {
            return;
        }
        let cause = self
            .diagnostics
            .as_ref()
            .map(|diagnostics| diagnostics.interruption_cause())
            .unwrap_or_else(|| "turn body returned early".to_string());
        let message = if cause == "turn body returned early" {
            "submitted Runtime turn ended without reporting a result: the turn body returned early"
                .to_string()
        } else {
            format!("submitted Runtime turn ended without reporting a result: {cause}")
        };
        let message = match self.record_end(&cause, &message) {
            Some(reference) => format!("{message}; see durable event {reference}"),
            None => message,
        };
        if let Some(sender) = self.sender.take() {
            let _ = sender.send((None, Err(RuntimeError::new(message))));
        }
    }
}

/// Turns a caught panic payload into the error the host receives.
///
/// The payload is what `spawn_owned`'s `JoinError` already carried, but the
/// guard's `Drop` published a generic message first and the oneshot accepted
/// only that one, so the payload never reached the host.
fn panic_runtime_error(payload: Box<dyn std::any::Any + Send>) -> RuntimeError {
    let message = if let Some(message) = payload.downcast_ref::<&str>() {
        (*message).to_string()
    } else if let Some(message) = payload.downcast_ref::<String>() {
        message.clone()
    } else {
        "unknown panic payload".to_string()
    };
    RuntimeError::new(format!("submitted Runtime turn panicked: {message}"))
}

fn unreclaimed_turn_error<Summary>(
    result: Result<Summary, RuntimeError>,
    owner: &str,
) -> RuntimeError {
    match result {
        Err(error) => error,
        Ok(_) => RuntimeError::new(format!(
            "{owner} Runtime turn completed without reclaiming its conversation runtime",
        )),
    }
}

// Construct the original activity binding before entering the turn await.
// The returned scope remains owned by the existing turn task.
fn enter_ingress_execution_scope(
    execution_bus: Option<CowdEventBus>,
    execution_id: String,
    ingress: &TurnIngressRef,
) -> Option<crate::CowdExecutionScope> {
    execution_bus.map(|bus| {
        let activity_id =
            format!("activity:execution:{execution_id}");
        bus.enter_execution_with_activity(
            crate::CowdExecutionContext {
                execution_id: execution_id.clone(),
                session_id: ingress.session_id.clone(),
                turn_id: ingress.turn_id.clone(),
            },
            Some(
                harness_contract::projection::RuntimeActivityBinding {
                    root_execution_id: execution_id,
                    session_id: ingress.session_id.clone(),
                    turn_id: ingress.turn_id.clone(),
                    root_task_id: ingress.root_task_id.clone(),
                    task_id: ingress.primary_task_id.clone(),
                    activity_id,
                    node_id: None,
                    parent_activity_id: None,
                    initiator_activity_id: None,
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
                    revision: ingress.claim_revision.max(1),
                    fence: ingress.session_generation.max(1),
                    generation: ingress.session_generation.max(1),
                },
            ),
        )
    })
}

/// Whether the provider tool schema must stay byte-stable across steps.
///
/// Delegated leaves already use a stable schema (their tool set is fixed). The
/// root uses exposure-filtered schemas so `tool_search` can grow the set, which
/// shifts the tools array and breaks the provider prompt-cache prefix. This is
/// overridable per run so the cache tradeoff can be measured without changing
/// the default:
///   * `COWD_STABLE_TOOL_SCHEMA=1` — stable for every role (larger but
///     cache-friendly prompt);
///   * `COWD_STABLE_TOOL_SCHEMA=0` — only the existing default behaviour is kept
///     for delegated leaves, root stays dynamic.
fn stable_tool_schema(delegated_leaf: bool) -> bool {
    match std::env::var("COWD_STABLE_TOOL_SCHEMA").ok().as_deref() {
        Some("1") | Some("true") => true,
        Some("0") | Some("false") => false,
        _ => delegated_leaf,
    }
}

impl<T> StandardRuntimeHost<T>
where
    T: ToolExecutor,
{
    pub fn new(config: StandardRuntimeHostConfig<T>) -> Result<Self, String> {
        let services = Arc::clone(&config.runtime_services);
        let recovered_tool_receipt_count = config.recovered_tool_receipt_count;
        let recovered_tool_receipts_require_text_only =
            config.recovered_tool_receipts_require_text_only;
        let root_provider_owner = config.execution_role.owns_root_presentation();
        let execution_service_class = if config
            .reality_binding
            .as_ref()
            .is_some_and(|binding| binding.evaluation.is_some())
        {
            harness_contract::execution_graph::ExecutionServiceClass::Maintenance
        } else if config.execution_parent.is_some() {
            harness_contract::execution_graph::ExecutionServiceClass::Foreground
        } else {
            harness_contract::execution_graph::ExecutionServiceClass::Interactive
        };
        let active_model = config.model.clone();
        let model_context_window = config.model_context_window.unwrap_or_else(|| {
            let overrides = config.feature_config.model_context_windows();
            model_context_window_with_overrides(&active_model, Some(overrides))
        });
        let evaluation_provider_token_lease = services
            .evaluation_provider_token_leases()
            .get(&config.session.session_id)
            .map_err(|error| error.to_string())?;
        let system_prompt = canonical_host_system_prompt(config.system_prompt);
        let selected_memory_manager = services.memory_manager();
        let mut runtime = crate::ConversationRuntime::new_with_features_and_selected_memory(
            config.session,
            ProviderRuntimeClient::new_with_transport_and_template_cache(
                Arc::clone(&config.provider_registry),
                Arc::clone(services.provider_transport_pool()),
                Arc::clone(services.provider_template_cache()),
                active_model.clone(),
                config.tool_definitions,
            )?
            .with_stable_tool_schema(stable_tool_schema(
                config.execution_role.is_delegated_leaf(),
            ))
            // P1b: the leaf's schema carries no root-only tools.
            .with_delegated_leaf(config.execution_role.is_delegated_leaf())
            .with_execution_supervisor(services.execution_supervisor())
            .with_preparation_resources(services.resource_manager().clone())
            .with_emit_output(config.emit_output)
            .with_stream_callback(config.stream_callback.clone()),
            config.tool_executor.clone(),
            config.permission_policy,
            system_prompt,
            &config.feature_config,
            selected_memory_manager,
        )
        .with_model_context_window(model_context_window)
        .with_knowledge_activation(services.knowledge_activation())
        .with_explicit_team_escalation(root_provider_owner)
        .with_runtime_event_store(Arc::clone(services.event_store()))
        .with_outcome_runtime(
            Arc::clone(services.outcome_service()),
            Arc::clone(services.outcome_projector()),
        )
        .with_artifact_store(Arc::clone(services.artifact_store()))
        .with_skill_profiles(config.skill_profiles)
        .with_agent_skill_profile(config.agent_skill_profile)
        .with_skill_instruction_source(config.skill_instruction_source)
        .with_skill_binding_pins(config.skill_binding_pins)
        .with_skill_binding_tool_refs(config.skill_binding_tool_refs)
        .with_memory_identity(
            config.memory_agent_id,
            config.memory_definition_lineage_id,
            config.memory_team_id,
            config.memory_read_scopes,
        )
        .with_checkpoint_identity(services.workspace_key(), config.execution_identity)
        .with_maintenance_supervisor(services.maintenance_supervisor())
        .with_tool_execution_plane(Arc::clone(services.tool_execution_plane()))
        .with_execution_service_class(execution_service_class)
        .with_provider_admission(Arc::clone(services.resource_manager()))
        .with_provider_resource_config(services.provider_resource_config())
        .with_provider_fallback_policy(services.provider_fallback_policy())
        .with_approval_coordinator(Arc::clone(services.approval_coordinator()));
        if let Some(lease) = evaluation_provider_token_lease {
            runtime = runtime.with_evaluation_provider_token_lease(lease);
        }
        if let Some(binding) = config.reality_binding {
            runtime = runtime
                .with_reality_binding(services.reality_recall_port().as_ref().clone(), binding);
        }
        runtime.set_active_model(active_model);
        if recovered_tool_receipt_count > 0 && recovered_tool_receipts_require_text_only {
            runtime.require_next_model_final_response();
        }

        if let Some(journal) = services.session_journal_port() {
            runtime = runtime.with_session_journal_port(journal);
        }
        if let Some(history) = services.session_history_reader() {
            runtime = runtime.with_session_history_reader(history);
        }
        runtime = runtime.with_hot_state(Arc::clone(services.hot_state()));
        if let Some(callback) = config.tool_callback {
            runtime = runtime.with_tool_callback(callback);
        }
        if let Some(reporter) = config.hook_progress_reporter {
            runtime = runtime.with_hook_progress_reporter(reporter);
        }
        runtime = runtime.with_cowd_event_bus(CowdEventBus::new());
        runtime.set_cache_cohort_user_prefix(config.cache_cohort_user_prefix);
        runtime.set_immutable_user_prefix(config.immutable_user_prefix);
        for item in config.external_context_items {
            runtime.push_external_context_item(item);
        }

        Ok(Self {
            hook_scope: runtime.hook_execution_scope(),
            runtime: Some(Box::new(runtime)),
            poisoned: false,
            inflight_turn: None,
            services,
            execution_parent: config.execution_parent,
            execution_lineage: config.execution_lineage,
            execution_role: config.execution_role,
            recovered_tool_receipt_count,
            recovered_tool_receipts_require_text_only,
        })
    }

    pub(crate) fn set_delegated_provider_budget(
        &mut self,
        reservation: harness_contract::context::ChildExecutionBudgetReservation,
    ) -> Result<(), crate::RuntimeError> {
        if let Some(runtime) = self.runtime.as_mut() {
            runtime.set_delegated_provider_budget(reservation)?;
        }
        Ok(())
    }

    #[allow(
        clippy::expect_used,
        reason = "the private runtime slot is only empty while an exclusive &mut submit call owns it"
    )]
    pub fn with_hook_abort_signal(mut self, hook_abort_signal: HookAbortSignal) -> Self {
        self.runtime.as_mut().expect("runtime should exist before installing hook abort signal").set_in_place_hook_abort_signal(hook_abort_signal);
        self
    }

    #[allow(
        clippy::expect_used,
        reason = "the private runtime slot is only empty while an exclusive &mut submit call owns it"
    )]
    pub fn install_turn_control(
        &mut self,
        cancellation_token: crate::CancellationToken,
        hook_abort_signal: HookAbortSignal,
    ) {
        #[cfg(feature = "test-fixtures")]
        eprintln!(
            "k05_turn_control_installed token_id={:x} site={}",
            cancellation_token.identity(),
            std::panic::Location::caller()
        );
        #[cfg(feature = "test-fixtures")]
        {
            use std::io::Write as _;
            let path = std::env::temp_dir().join("k05-cancel-diagnostic.log");
            if let Ok(mut file) = std::fs::OpenOptions::new()
                .create(true)
                .append(true)
                .open(&path)
            {
                let _ = writeln!(
                    file,
                    "install token_id={:x} site={}",
                    cancellation_token.identity(),
                    std::panic::Location::caller()
                );
            }
        }
        let runtime = self.runtime.as_mut().expect("runtime should exist before installing turn control");
        runtime.set_in_place_cancellation_token(cancellation_token);
        runtime.set_in_place_hook_abort_signal(hook_abort_signal);
    }

    pub fn install_provider_cancellation_control(
        &mut self,
        control: Option<Arc<crate::execution_core::services::TurnCancellationControl>>,
    ) -> Result<(), RuntimeError> {
        self.runtime_mut()
            .install_provider_cancellation_control(control)
    }

    pub(crate) fn set_original_session_claim(&mut self, claim: Option<Arc<crate::execution_core::services::OriginalSessionClaim>>) {
        self.runtime_mut().set_original_session_claim(claim);
    }

    pub(crate) fn set_session_execution_fence(&mut self, fence: crate::SessionExecutionFence) {
        self.runtime_mut().set_session_execution_fence(fence);
    }

    pub(crate) fn install_original_policy_input_context(&mut self, input: crate::SessionInputStream, requested: Arc<crate::conversation::OriginalTurnInputControl>) {
        self.runtime_mut().install_original_policy_input_context(input, requested);
    }

    /// The original host keeps this same scope when its turn controls change.
    pub fn hook_execution_scope(&self) -> crate::HookExecutionScope {
        self.hook_scope.clone()
    }

    pub(crate) fn set_hook_execution_scope(&mut self, scope: crate::HookExecutionScope) {
        self.runtime_mut().set_hook_execution_scope(scope.clone());
        self.hook_scope = scope;
    }

    pub fn cowd_bus(&self) -> Option<&CowdEventBus> {
        self.runtime_ref().cowd_bus()
    }

    pub fn services(&self) -> &Arc<crate::RuntimeServices> {
        &self.services
    }

    pub fn admit_session_input(
        &self,
        envelope: SessionInputEnvelope,
        state: crate::RuntimeInputState,
    ) -> SessionInputReceipt {
        self.runtime_ref().admit_session_input(envelope, state)
    }

    pub fn session_input_projection(&self) -> SessionInputProjection {
        self.runtime_ref().session_input_projection()
    }

    pub fn active_turn_inbox(&self, turn_id: Option<TurnId>) -> TurnInboxSnapshot {
        self.runtime_ref().active_turn_inbox(turn_id)
    }

    pub fn session_input_stream(&self) -> crate::SessionInputStream {
        self.runtime_ref().session_input_stream()
    }

    pub fn set_context_profile(&self, profile: ContextProfile) {
        self.runtime_ref().set_context_profile(profile);
    }

    pub(crate) fn bind_skill_task_objective(&mut self, objective: String) {
        self.runtime_mut().bind_skill_task_objective(objective);
    }

    pub fn set_execution_policy(
        &self,
        policy: harness_contract::policy::SessionExecutionPolicy,
    ) -> Result<u64, String> {
        self.runtime_ref().set_execution_policy(policy)
    }

    #[must_use]
    pub fn approval_profile(&self) -> harness_contract::policy::ApprovalProfile {
        self.runtime_ref().approval_profile()
    }

    #[must_use]
    pub fn autonomy_profile(&self) -> crate::AutonomyProfileId {
        self.runtime_ref().autonomy_profile()
    }

    pub fn execution_policy_control(&self) -> crate::permissions::SessionExecutionPolicyControl {
        self.runtime_ref()
            .permission_policy()
            .execution_policy_control()
    }

    pub fn set_execution_service_class(
        &mut self,
        service_class: harness_contract::execution_graph::ExecutionServiceClass,
    ) {
        self.runtime_mut()
            .set_execution_service_class(service_class);
    }

    pub fn set_model_step_limit_override(&self, limit: usize) {
        self.runtime_ref().set_model_step_limit_override(limit);
    }

    pub fn set_delegated_focus_policy(
        &self,
        novelty_target_bp: u16,
        acceptance_scopes: Vec<String>,
        required_output_fields: Vec<String>,
    ) {
        self.runtime_ref().set_delegated_focus_policy(
            novelty_target_bp,
            acceptance_scopes,
            required_output_fields,
        );
    }

    /// Require one governed native-tool action on the next provider request.
    ///
    /// The host remains the owner of the conversation runtime between turns;
    /// delegated Agent lifecycle checkpoints therefore cross this narrow host
    /// boundary instead of reaching into the provider plane directly. The
    /// allowlist and `tool_choice=required` fence are consumed exactly once by
    /// `ConversationRuntime` and normal dynamic exposure resumes afterwards.
    pub(crate) fn require_next_model_tool_action(
        &self,
        tool_ids: impl IntoIterator<Item = String>,
    ) -> Result<(), RuntimeError> {
        self.control_runtime()?.require_next_model_tool_action(tool_ids);
        Ok(())
    }

    pub(crate) fn conversation_control_available(&self) -> Result<(), RuntimeError> {
        self.control_runtime().map(|_| ())
    }

    fn control_runtime(
        &self,
    ) -> Result<&crate::ConversationRuntime<ProviderRuntimeClient, T>, RuntimeError> {
        if self.poisoned {
            return Err(RuntimeError::new(
                "conversation runtime was not reclaimed; Host control is refused",
            ));
        }
        if self
            .runtime
            .as_ref()
            .is_some_and(|runtime| !runtime.hook_execution_scope().try_quiesce())
        {
            return Err(RuntimeError::new(
                "previous Hook physical scope is not closed",
            ));
        }
        self.runtime.as_deref().ok_or_else(|| RuntimeError::new(
            "conversation runtime is unavailable while its turn owner holds it; Host control is refused",
        ))
    }

    pub fn inject_resume_context(&self, packet: ResumeContextPacket) {
        self.runtime_ref().inject_resume_context(packet);
    }

    pub fn replace_external_context_sources(
        &self,
        sources: &[ContextSourceKind],
        items: Vec<ContextItem>,
    ) {
        let runtime = self.runtime_ref();
        for source in sources {
            runtime.clear_external_context_source(*source);
        }
        for item in items {
            runtime.push_external_context_item(item);
        }
    }

    /// Submit a user turn through the canonical ExecutionGraph runner.
    ///
    /// This is the only production entry point that may start provider-backed
    /// turn work. Gateway and Agent backends receive a terminal result emitted
    /// by the synthesize node instead of inspecting the session transcript.
    pub async fn submit_turn(
        &mut self,
        content: &str,
        prompter: &SharedPrompter,
    ) -> Result<TurnSummary, RuntimeError> {
        self.restore_inflight_turn().await?;
        self.conversation_control_available()?;
        if self.poisoned {
            return Err(RuntimeError::new(
                "conversation runtime was not returned to this host; the turn is refused",
            ));
        }
        let Some(runtime) = self.runtime.take() else {
            return Err(RuntimeError::new(
                "Runtime host has no conversation available for this turn",
            ));
        };
        self.start_turn(runtime, content, prompter, None).await?;
        self.await_started_turn().await
    }

    pub async fn submit_ingress_turn(
        &mut self,
        content: &str,
        prompter: &SharedPrompter,
        ingress: TurnIngressRef,
    ) -> Result<TurnSummary, RuntimeError> {
        self.restore_inflight_turn().await?;
        self.conversation_control_available()?;
        if self.poisoned {
            return Err(RuntimeError::new(
                "conversation runtime was not returned to this host; the ingress turn is refused",
            ));
        }
        let Some(runtime) = self.runtime.take() else {
            return Err(RuntimeError::new(
                "Runtime host has no conversation available for ingress execution",
            ));
        };
        // Gateway ingress owns the user row and the terminal outbox atomically
        // commits the complete Runtime transcript.
        let execution_id = crate::session_execution::session_ingress_graph_id(
            &ingress.session_id,
            &ingress.request_id,
            &ingress.turn_id,
        );
        self.start_turn(runtime, content, prompter, Some((ingress, execution_id)))
            .await?;
        self.await_started_turn().await
    }

    pub async fn append_external_message(
        &self,
        message: ConversationMessage,
    ) -> Result<(), RuntimeError> {
        self.runtime_ref().append_external_message(message).await
    }

    pub async fn session_snapshot(&self) -> Session {
        self.runtime_ref().session_snapshot().await
    }

    pub async fn session_head(&self) -> SessionReadHead {
        self.runtime_ref().session_head().await
    }

    pub async fn compact_active_session(
        &mut self,
    ) -> Result<(Option<AutoCompactionEvent>, Session), RuntimeError> {
        let result = self.runtime_mut().compact_active_session().await?;
        let session = self.runtime_ref().session_snapshot().await;
        Ok((result, session))
    }

    pub fn active_session_stats_session(&self) -> Session {
        self.runtime_ref().session_snapshot_blocking()
    }

    pub async fn update_session_model(&mut self, model: &str) {
        let runtime = self.runtime_mut();
        runtime.set_active_model(model.to_string());
        let mut session = runtime.session_mut_async().await;
        session.model = Some(model.to_string());
    }

    pub fn last_context_envelope(&self) -> Option<ContextEnvelope> {
        self.runtime_ref().last_context_envelope()
    }

    pub fn last_context_turn_report(&self) -> Option<harness_contract::context::ContextTurnReport> {
        self.runtime_ref().last_context_turn_report()
    }

    /// Start a graph-owned turn without making the caller the owner of the
    /// conversation runtime.  This is the cancellation boundary: dropping a
    /// request future leaves the receiver in `self`, while the task keeps
    /// running long enough to send the runtime back.
    pub(super) async fn start_turn(
        &mut self,
        runtime: Box<crate::ConversationRuntime<ProviderRuntimeClient, T>>,
        content: &str,
        prompter: &SharedPrompter,
        ingress: Option<(TurnIngressRef, String)>,
    ) -> Result<(), RuntimeError> {
        debug_assert!(self.inflight_turn.is_none());
        if self.poisoned {
            // The runtime was not returned to this host; accepting another turn
            // would run on a runtime nobody owns (PLAN W4).
            return Err(RuntimeError::new(
                "conversation runtime was not returned to this host; the turn is refused",
            ));
        }
        let services = Arc::clone(&self.services);
        let content = content.to_string();
        let prompter = prompter.clone();
        let execution_parent = self.execution_parent.clone();
        let execution_lineage = self.execution_lineage.clone();
        let execution_role = self.execution_role;
        let recovered_tool_receipt_count = self.recovered_tool_receipt_count;
        let recovered_tool_receipts_require_text_only =
            self.recovered_tool_receipts_require_text_only;
        let (runtime_sender, runtime_receiver) =
            tokio::sync::oneshot::channel::<Box<crate::ConversationRuntime<ProviderRuntimeClient, T>>>();
        let (completion_sender, completion_receiver) = tokio::sync::oneshot::channel::<(
            Option<Box<crate::ConversationRuntime<ProviderRuntimeClient, T>>>,
            Result<TurnSummary, RuntimeError>,
        )>();
        let turn_diagnostics = ingress.as_ref().map(|(ingress, execution_id)| {
            let mut diagnostics = TurnEndDiagnostics::new(
                Arc::clone(services.event_store()),
                Arc::clone(services.execution_supervisor()),
                ingress.session_id.clone(),
                ingress.turn_id.clone(),
                execution_id.clone(),
            );
            diagnostics.bind_runtime(&runtime);
            Arc::new(diagnostics)
        });
        let execution_supervisor = Arc::clone(services.execution_supervisor());
        if let Err(error) = execution_supervisor
            .spawn_owned("conversation_turn", Box::pin(async move {
                // A turn body that returns without sending leaves the awaiting
                // host with a bare `channel closed` and no cause. Every exit
                // path here must publish the real reason on `completion_sender`
                // (the sender is moved into `completion_guard` below so a panic
                // cannot drop it silently either).
                let cancellation_diagnostics = turn_diagnostics.clone();
                let mut completion_guard = CompletionSenderGuard::new(completion_sender);
                if let Some(diagnostics) = turn_diagnostics {
                    completion_guard = completion_guard.with_diagnostics(diagnostics);
                }
                // A panic inside the turn body unwound straight through the
                // guard, so `Drop` published a generic message and the payload
                // that `spawn_owned` carries in its `JoinError` was dropped on
                // the floor. Catching it here lets the payload reach the host
                // as the real cause.
                let turn_body = async move {
                    let Ok(runtime) = runtime_receiver.await else {
                        return Err((None, RuntimeError::new(
                            "the conversation turn never received its Runtime: the submitting host dropped the runtime handoff before the turn started",
                        )));
                    };
                // S-03/A2: surface completed background bash jobs to the next
                // model turn as runtime-owned, tool-authority context.
                for completion in
                    tools::background_jobs::take_completions(services.workspace_root())
                {
                    let mut item = crate::ContextItem::new(
                        format!("background-job:{}", completion.job_id),
                        crate::ContextSourceKind::ToolTrace,
                        crate::ContextRole::TaskState,
                        completion.summary,
                    );
                    item.authority = crate::ContextAuthority::Tool;
                    runtime.push_next_model_context_item(item);
                }
                // Prepare the original ingress owner before constructing the
                // single submit future. Both guards remain in this task through
                // that await and are dropped in their original order.
                let (prepared, execution_scope, execution_bus_lease) = match ingress {
                    Some((ingress, execution_id)) => {
                        let execution_bus = runtime.cowd_bus().cloned();
                        let execution_bus_lease = match execution_bus.as_ref() {
                            Some(bus) => match services
                                .bind_active_execution_bus(execution_id.clone(), bus.clone())
                            {
                                Ok(lease) => Some(lease),
                                Err(error) => {
                                    return Err((Some(runtime), RuntimeError::new(error)));
                                }
                            },
                            None => None,
                        };
                        let execution_scope = enter_ingress_execution_scope(
                            execution_bus, execution_id, &ingress,
                        );
                        let mut runtime = runtime;
                        let fence = match usize::try_from(ingress.input_sequence) {
                            Ok(input_sequence) => match services.session_query_port() {
                                Some(query) => crate::SessionExecutionFence::from_claim(
                                    query,
                                    ingress.request_id.clone(),
                                    ingress.session_id.clone(),
                                    ingress.session_generation,
                                    input_sequence,
                                    ingress.claim_owner.clone(),
                                    ingress.claim_token.clone(),
                                ),
                                None => {
                                    Err("Session ingress requires a durable execution fence store"
                                        .to_string())
                                }
                            },
                            Err(_) => Err(format!(
                                "Session ingress sequence {} exceeds this platform's durable index range",
                                ingress.input_sequence
                            )),
                        };
                        let prepared = match fence {
                            Ok(fence) => match execution_bus_lease.as_ref()
                                .map(|lease| runtime.original_turn_control().and_then(|control| {
                                    let (input, requested) = runtime.original_policy_input_context(&ingress.turn_id);
                                    lease.install_session_fence(&ingress, fence.clone().with_claim_fence_epoch(ingress.claim_revision), control, input, requested, runtime.permission_policy().clone())
                                }))
                                .transpose()
                            {
                                Err(error) => Err((runtime, RuntimeError::new(error))),
                                Ok(claim) => {
                                    let fence = fence.with_claim_fence_epoch(ingress.claim_revision);
                                    runtime.set_original_session_claim(claim);
                                    if let Some(lease) = execution_bus_lease.as_ref() {
                                        let owner = Arc::new(runtime.shared_policy_owner());
                                        if let Err(error) = lease.install_session_policy_owner(owner) {
                                            return Err((Some(runtime), RuntimeError::new(error)));
                                        }
                                    }
                                    runtime.set_session_execution_fence(fence);
                                    Ok((runtime, Some(ingress)))
                                }
                            },
                            Err(error) => Err((runtime, RuntimeError::new(error))),
                        };
                        (prepared, execution_scope, execution_bus_lease)
                    }
                    None => (Ok((runtime, None)), None, None),
                };
                let (runtime, result) = match prepared {
                    Ok((runtime, ingress)) => {
                        let turn_cancellation = runtime.cancellation_token();
                        let turn_control = runtime.original_turn_control().ok();
                        let outcome = await_turn_submit(
                            Box::pin(submit_owned_conversation_turn_with_ingress(
                                runtime, services, &content, &prompter, ingress, execution_parent,
                                execution_lineage, execution_role, recovered_tool_receipt_count,
                                recovered_tool_receipts_require_text_only,
                            )),
                            turn_cancellation,
                            move || {
                                turn_control
                                    .as_ref()
                                    .is_some_and(|control| control.requested_source().is_some())
                            },
                            |outcome: &Result<_, _>| {
                                matches!(outcome, Ok((_, Err(error))) if runtime_failure_cause(error).is_some())
                            },
                            cancellation_diagnostics,
                        )
                        .await;
                        match outcome {
                            Ok((runtime, result)) => (Some(runtime), result),
                            Err(error) => (None, Err(error)),
                        }
                    }
                    Err((runtime, error)) => (Some(runtime), Err(error)),
                };
                drop(execution_scope);
                drop(execution_bus_lease);
                Ok((runtime, result))
                };
                use futures::FutureExt;
                match std::panic::AssertUnwindSafe(turn_body).catch_unwind().await {
                    Ok(Ok((runtime, result))) => completion_guard.complete(runtime, result),
                    Ok(Err((runtime, error))) => completion_guard.fail_with(runtime, error),
                    Err(payload) => {
                        completion_guard.fail(panic_runtime_error(payload));
                    }
                }
            }))
            .await
        {
            self.runtime = Some(runtime);
            return Err(RuntimeError::new(error.to_string()));
        }
        match runtime_sender.send(runtime) {
            Ok(()) => {
                self.inflight_turn = Some(completion_receiver);
                Ok(())
            }
            Err(runtime) => {
                self.runtime = Some(runtime);
                Err(RuntimeError::new(
                    "Runtime execution supervisor stopped before accepting the conversation turn",
                ))
            }
        }
    }

    pub(super) async fn await_started_turn(&mut self) -> Result<TurnSummary, RuntimeError> {
        let completion = {
            let Some(receiver) = self.inflight_turn.as_mut() else {
                return Err(RuntimeError::new(
                    "Runtime host has no submitted turn to await",
                ));
            };
            receiver.await
        };
        self.inflight_turn = None;
        let (runtime, result) = completion.map_err(|error| {
            self.poisoned = true;
            RuntimeError::new(format!(
                "submitted Runtime turn ended before recovery: {error}"
            ))
        })?;
        match runtime {
            Some(runtime) => self.runtime = Some(runtime),
            None => {
                // The turn executors still held the ConversationRuntime, so the
                // runtime could not be returned; refuse further turns instead
                // of pretending the host is still usable (PLAN W4).
                crate::execution_core::performance::observe_count(
                    "conversation_runtime_poisoned_total",
                    1,
                );
                self.runtime = None;
                self.poisoned = true;
                return Err(unreclaimed_turn_error(result, "submitted"));
            }
        }
        result
    }

    /// Reclaim an interrupted caller's completed graph before beginning a new
    /// one. Its old result is intentionally not replayed to a new caller; the
    /// graph/event stores are the durable record for that prior turn.
    pub(super) async fn restore_inflight_turn(&mut self) -> Result<(), RuntimeError> {
        if self.inflight_turn.is_none() {
            return Ok(());
        }
        let completion = {
            let Some(receiver) = self.inflight_turn.as_mut() else {
                return Ok(());
            };
            receiver.await
        };
        self.inflight_turn = None;
        let (runtime, result) = completion.map_err(|error| {
            self.poisoned = true;
            RuntimeError::new(format!(
                "interrupted Runtime turn ended before recovery: {error}"
            ))
        })?;
        if let Some(runtime) = runtime {
            self.runtime = Some(runtime);
        } else {
            crate::execution_core::performance::observe_count(
                "conversation_runtime_poisoned_total",
                1,
            );
            self.poisoned = true;
            return Err(unreclaimed_turn_error(result, "interrupted"));
        }
        Ok(())
    }

    #[allow(
        clippy::expect_used,
        reason = "the slot can only be empty during an exclusive mutable submit operation"
    )]
    pub(super) fn runtime_ref(&self) -> &crate::ConversationRuntime<ProviderRuntimeClient, T> {
        self.runtime
            .as_ref()
            .expect("runtime should exist while standard runtime host is alive")
    }

    #[allow(
        clippy::expect_used,
        reason = "the slot can only be empty during an exclusive mutable submit operation"
    )]
    pub(super) fn runtime_mut(
        &mut self,
    ) -> &mut crate::ConversationRuntime<ProviderRuntimeClient, T> {
        self.runtime
            .as_mut()
            .expect("runtime should exist while standard runtime host is alive")
    }
}

#[cfg(test)]
#[path = "own834_host_control_tests.rs"]
mod own834_host_control_tests;

#[cfg(test)]
mod turn_end_diagnostics_tests {
    use super::*;
    use crate::StaticToolExecutor;

    fn fixture() -> (
        Arc<crate::RuntimeServices>,
        Arc<crate::RuntimeEventStore>,
        TurnEndDiagnostics,
    ) {
        let services = crate::RuntimeServices::in_memory().unwrap();
        let store = Arc::clone(services.event_store());
        let diagnostics = TurnEndDiagnostics::new(
            Arc::clone(&store),
            Arc::clone(services.execution_supervisor()),
            "session-1".to_string(),
            "turn-1".to_string(),
            "execution-1".to_string(),
        );
        (services, store, diagnostics)
    }

    #[tokio::test]
    async fn turn_end_drop_records_provider_cancellation_and_references_durable_event() {
        let (_services, store, mut diagnostics) = fixture();
        diagnostics.cancellation = Some(crate::CancellationToken::new());
        diagnostics.cancellation.as_ref().unwrap().cancel();
        let (sender, receiver) = tokio::sync::oneshot::channel::<(
            Option<Box<crate::ConversationRuntime<ProviderRuntimeClient, StaticToolExecutor>>>,
            Result<TurnSummary, RuntimeError>,
        )>();
        drop(CompletionSenderGuard::new(sender).with_diagnostics(Arc::new(diagnostics)));
        let (_runtime, result) = receiver.await.unwrap();
        let message = result.unwrap_err().to_string();
        assert!(message.contains("provider/turn cancellation"), "{message}");
        assert!(message.contains("conversation.turn_ended:"), "{message}");
        let events = store.list_stream("session:session-1").unwrap();
        assert_eq!(events.len(), 1);
        assert_eq!(events[0].payload["cause"], "provider/turn cancellation");
        assert_eq!(events[0].payload["turn_cancelled"], true);
    }

    #[tokio::test]
    async fn turn_end_drop_records_supervisor_cancel_without_masking_it() {
        let (services, store, diagnostics) = fixture();
        services.execution_supervisor().shutdown().await;
        let (sender, receiver) = tokio::sync::oneshot::channel::<(
            Option<Box<crate::ConversationRuntime<ProviderRuntimeClient, StaticToolExecutor>>>,
            Result<TurnSummary, RuntimeError>,
        )>();
        drop(CompletionSenderGuard::new(sender).with_diagnostics(Arc::new(diagnostics)));
        let (_runtime, result) = receiver.await.unwrap();
        let message = result.unwrap_err().to_string();
        assert!(message.contains("supervisor cancel"), "{message}");
        assert!(message.contains("conversation.turn_ended:"), "{message}");
        let events = store.list_stream("session:session-1").unwrap();
        assert_eq!(events.len(), 1);
        assert_eq!(events[0].payload["cause"], "supervisor cancel");
    }

    #[tokio::test]
    async fn turn_end_failure_preserves_provider_deadline_and_records_it() {
        let (_services, store, diagnostics) = fixture();
        let (sender, receiver) = tokio::sync::oneshot::channel::<(
            Option<Box<crate::ConversationRuntime<ProviderRuntimeClient, StaticToolExecutor>>>,
            Result<TurnSummary, RuntimeError>,
        )>();
        let original = "prepared content capacity unavailable: wait_reason=DeadlineExpired";
        {
            let mut guard = CompletionSenderGuard::new(sender).with_diagnostics(Arc::new(diagnostics));
            guard.fail(RuntimeError::new(original));
        }
        let (_runtime, result) = receiver.await.unwrap();
        assert_eq!(result.unwrap_err().to_string(), original);
        let events = store.list_stream("session:session-1").unwrap();
        assert_eq!(events.len(), 1);
        assert_eq!(events[0].payload["cause"], "provider DeadlineExpired");
        assert_eq!(events[0].payload["message"], original);
    }

    #[tokio::test]
    async fn in_flight_authorized_cancel_waits_for_submit_and_returns_its_output() {
        let (_services, store, diagnostics) = fixture();
        let diagnostics = Arc::new(diagnostics);
        let cancellation = crate::CancellationToken::new();
        let requested = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let (started_sender, started_receiver) = tokio::sync::oneshot::channel();
        let (release_sender, release_receiver) = tokio::sync::oneshot::channel();
        let submit = Box::pin(async move {
            started_sender.send(()).unwrap();
            release_receiver.await.unwrap()
        });
        let requested_for_wait = Arc::clone(&requested);
        let diagnostics_for_wait = Arc::clone(&diagnostics);
        let cancellation_for_wait = cancellation.clone();
        let waiter = tokio::spawn(async move {
            await_turn_submit(
                submit,
                cancellation_for_wait,
                move || requested_for_wait.load(std::sync::atomic::Ordering::Acquire),
                |_| false,
                Some(diagnostics_for_wait),
            )
            .await
        });
        started_receiver.await.unwrap();
        cancellation.cancel();
        requested.store(true, std::sync::atomic::Ordering::Release);
        // Let the waiter observe cancellation while submit is still pending.
        tokio::task::yield_now().await;
        release_sender.send("runtime-returned").unwrap();
        assert_eq!(waiter.await.unwrap(), "runtime-returned");
        let events = store.list_stream("session:session-1").unwrap();
        assert_eq!(events.len(), 1);
        assert_eq!(events[0].payload["cause"], "authorized request cancel");
    }
}
