//! Terminal evidence, strategy ledger, runtime events, and outcome finalization.

use super::*;

#[cfg(test)]
mod raw_origin_tests {
    use super::*;
    use harness_contract::context::{
        ArtifactRef, ArtifactWriteDescriptor, EvidenceAuditProjection, EvidenceContentKind,
        ToolOutputDraft,
    };

    struct NoProvider;

    impl ApiClient for NoProvider {
        fn stream(
            &mut self,
            _request: ApiRequest,
        ) -> std::pin::Pin<
            Box<dyn futures::Stream<Item = Result<AssistantEvent, RuntimeError>> + Send + '_>,
        > {
            panic!("raw writer tests must not invoke a model")
        }
    }

    async fn runtime() -> (
        tempfile::TempDir,
        ConversationRuntime<NoProvider, StaticToolExecutor>,
    ) {
        let workspace = tempfile::tempdir().unwrap();
        let store = Arc::new(crate::test_support::session_store());
        store
            .create_session(&session::SessionRecord {
                session_id: "raw-writer-session".into(),
                platform: "test".into(),
                chat_id: "raw-writer".into(),
                user_id: None,
                model: None,
                created_at: "2026-10-17T00:00:00Z".into(),
                last_activity: "2026-10-17T00:00:00Z".into(),
                message_count: 0,
                reset_policy: "manual".into(),
                metadata_json: None,
                input_tokens: 0,
                output_tokens: 0,
                status: "active".into(),
            })
            .await
            .unwrap();
        let mut conversation = Session::new();
        conversation.session_id = "raw-writer-session".into();
        let artifacts = Arc::new(
            crate::ArtifactStore::for_test(
                workspace.path().join("artifacts"),
                crate::ArtifactStoreConfig::default(),
            )
            .unwrap(),
        );
        let runtime = ConversationRuntime::new(
            conversation,
            NoProvider,
            StaticToolExecutor::new(),
            crate::PermissionPolicy::new(crate::PermissionMode::ReadOnly),
            vec![],
        )
        .without_memory()
        .with_artifact_store(artifacts)
        .with_session_journal_port(crate::session_runtime_port::TestSessionPortAdapter::new(
            store,
        ))
        .with_runtime_event_store(Arc::new(crate::RuntimeEventStore::for_test()))
        .with_cowd_event_bus(crate::CowdEventBus::new());
        (workspace, runtime)
    }

    fn cache(
        runtime: &ConversationRuntime<NoProvider, StaticToolExecutor>,
        access: EvidenceAccessRef,
    ) {
        let mut audits = runtime.turn_evidence_audits.lock().unwrap();
        audits.clear();
        audits.push(EvidenceAuditProjection {
            evidence_ref: access.evidence_ref.clone(),
            content_kind: EvidenceContentKind::Text,
            raw_tokens: 0,
            receipt_tokens: 0,
            omitted_tokens: 0,
            raw_available: true,
            access: Some(access),
        });
    }

    #[tokio::test]
    async fn raw_writer_cache_checks_actual_bytes_scope_and_staged_access() {
        if crate::test_support::skip_if_env_absent("COWD_TEST_POSTGRES_URL") {
            return;
        }
        let (_workspace, runtime) = runtime().await;
        let (_, access) = runtime
            .record_tool_raw_evidence(
                "cache-call",
                "read_file",
                "input",
                "actual raw bytes",
                false,
                0,
                None,
            )
            .await
            .unwrap();
        cache(&runtime, access.clone());
        assert_eq!(
            runtime
                .record_tool_raw_evidence(
                    "cache-call",
                    "read_file",
                    "input",
                    "actual raw bytes",
                    false,
                    0,
                    None
                )
                .await
                .unwrap()
                .1,
            access
        );
        for field in [
            "bytes",
            "sha256",
            "scope",
            "selector",
            "media",
            "durability",
        ] {
            let mut wrong = access.clone();
            match field {
                "bytes" => wrong.bytes += 1,
                "sha256" => wrong.sha256 = format!("sha256:{}", "0".repeat(64)),
                "scope" => wrong.visibility_scope = "session:foreign".into(),
                "selector" => wrong.retrieval_selector = "artifact://missing".into(),
                "media" => wrong.media_type = "application/foreign".into(),
                _ => wrong.durability = harness_contract::context::EvidenceDurability::Unavailable,
            }
            cache(&runtime, wrong);
            assert!(
                runtime
                    .record_tool_raw_evidence(
                        "cache-call",
                        "read_file",
                        "input",
                        "actual raw bytes",
                        false,
                        0,
                        None
                    )
                    .await
                    .is_err(),
                "{field}"
            );
        }
        runtime.turn_evidence_audits.lock().unwrap().clear();
        let artifacts = runtime.artifact_store.as_ref().unwrap();
        let staged = artifacts
            .write_bytes(
                ArtifactWriteDescriptor {
                    media_type: "application/octet-stream".into(),
                    visibility_scope: "session:raw-writer-session".into(),
                    expected_bytes: Some(20),
                    original_name: None,
                },
                b"staged body not text",
            )
            .await
            .unwrap();
        let draft = ToolOutputDraft::staged_artifact("short summary", staged.clone());
        let (_, staged_access) = runtime
            .record_tool_output_evidence(
                "staged-call",
                "read_file",
                "input",
                &draft,
                "short summary",
                false,
                0,
                None,
            )
            .await
            .unwrap();
        cache(&runtime, staged_access.clone());
        assert_eq!(
            runtime
                .record_tool_output_evidence(
                    "staged-call",
                    "read_file",
                    "input",
                    &draft,
                    "other presentation",
                    false,
                    0,
                    None
                )
                .await
                .unwrap()
                .1,
            staged_access
        );
        let mut wrong = staged_access.clone();
        wrong.bytes += 1;
        cache(&runtime, wrong);
        assert!(runtime
            .record_tool_output_evidence(
                "staged-call",
                "read_file",
                "input",
                &draft,
                "summary",
                false,
                0,
                None
            )
            .await
            .is_err());
        cache(&runtime, staged_access.clone());
        artifacts
            .unpin(
                &staged,
                &format!(
                    "evidence:raw-writer-session:{}",
                    staged_access.evidence_ref.id()
                ),
            )
            .unwrap();
        artifacts.delete(&staged, &staged.visibility_scope).unwrap();
        assert!(runtime
            .record_tool_output_evidence(
                "staged-call",
                "read_file",
                "input",
                &draft,
                "summary",
                false,
                0,
                None
            )
            .await
            .is_err());
        let raw = ArtifactRef::durable(
            &access.retrieval_selector,
            &access.sha256,
            access.bytes,
            &access.media_type,
            &access.visibility_scope,
        );
        artifacts
            .unpin(
                &raw,
                &format!("evidence:raw-writer-session:{}", access.evidence_ref.id()),
            )
            .unwrap();
        artifacts.delete(&raw, &raw.visibility_scope).unwrap();
        cache(&runtime, access);
        assert!(runtime
            .record_tool_raw_evidence(
                "cache-call",
                "read_file",
                "input",
                "actual raw bytes",
                false,
                0,
                None
            )
            .await
            .is_err());
    }

    #[tokio::test]
    async fn prepared_raw_writer_checks_original_invocation_and_never_seals_recovery_without_owner()
    {
        if crate::test_support::skip_if_env_absent("COWD_TEST_POSTGRES_URL") {
            return;
        }
        let (_workspace, runtime) = runtime().await;
        runtime
            .prepare_governed_tool_result_with_invocation(
                "recovery",
                "artifact_publish",
                "{}",
                "recovered bytes",
                false,
                None,
            )
            .await
            .unwrap();
        let store = runtime.runtime_event_store.as_ref().unwrap();
        assert!(!store
            .list_stream("session:raw-writer-session")
            .unwrap()
            .iter()
            .any(|event| event.kind.starts_with("tool.invocation.")));
        let record = ToolInvocationRecord::started(
            "raw-writer-session",
            0,
            "prepared",
            "artifact_publish",
            "{}",
            crate::ToolSafetyCategory::ReadOnly,
            1,
        )
        .completed("prepared raw", 2);
        let mut wrong = record.clone();
        wrong.input_hash = crate::tool_invocation::stable_hash("different input");
        assert!(runtime
            .prepare_governed_tool_result_with_invocation(
                "prepared",
                "artifact_publish",
                "{}",
                "prepared raw",
                false,
                Some(wrong)
            )
            .await
            .is_err());
        let binding = serde_json::from_value(serde_json::json!({
            "root_execution_id":"raw-root", "session_id":"raw-writer-session", "turn_id":"raw-turn",
            "root_task_id":"raw-task", "task_id":"raw-task", "activity_id":"activity:execution:raw-root:owner:raw-model",
            "revision":1, "fence":1, "generation":1,
        })).unwrap();
        let _scope = runtime.cowd_bus().unwrap().enter_execution_with_activity(
            crate::CowdExecutionContext {
                execution_id: "raw-root".into(),
                session_id: "raw-writer-session".into(),
                turn_id: "raw-turn".into(),
            },
            Some(binding),
        );
        runtime
            .prepare_governed_tool_result_with_invocation(
                "prepared",
                "artifact_publish",
                "{}",
                "prepared raw",
                false,
                Some(record),
            )
            .await
            .unwrap();
        let events = store.list_stream("session:raw-writer-session").unwrap();
        let started = events
            .iter()
            .find(|event| event.kind == "tool.invocation.started")
            .unwrap();
        let completed = events
            .iter()
            .find(|event| event.kind == "tool.invocation.completed")
            .unwrap();
        assert!(started.payload.get("runtime_raw_content_v1").is_none());
        assert_eq!(
            completed.payload["runtime_raw_content_v1"]["sha256"],
            crate::context_evidence::read_sha256(b"prepared raw")
        );
        assert_eq!(
            completed.payload["runtime_raw_content_v1"]["byte_count"],
            12
        );
        assert!(completed.activity_binding().is_some());
        runtime
            .prepare_governed_tool_result_with_invocation(
                "recovery",
                "artifact_publish",
                "{}",
                "recovered bytes",
                false,
                None,
            )
            .await
            .unwrap();
        assert_eq!(
            store
                .list_stream("session:raw-writer-session")
                .unwrap()
                .iter()
                .filter(|event| event.kind.starts_with("tool.invocation."))
                .count(),
            2
        );
    }
}

impl<C, T> ConversationRuntime<C, T>
where
    C: ApiClient,
    T: ToolExecutor,
{
    pub fn set_execution_policy(
        &self,
        policy: harness_contract::policy::SessionExecutionPolicy,
    ) -> Result<u64, String> {
        self.permission_policy
            .execution_policy_control()
            .replace(policy)
    }

    #[must_use]
    pub fn approval_profile(&self) -> harness_contract::policy::ApprovalProfile {
        self.permission_policy
            .execution_policy_control()
            .snapshot()
            .approval_profile
    }

    #[must_use]
    pub fn autonomy_profile(&self) -> crate::AutonomyProfileId {
        self.permission_policy
            .execution_policy_control()
            .snapshot()
            .autonomy_profile
    }

    #[must_use]
    pub(crate) fn active_permission_mode(&self) -> crate::PermissionMode {
        self.permission_policy.active_mode()
    }

    #[must_use]
    pub fn tool_timeout(&self) -> Option<std::time::Duration> {
        self.tool_timeout
    }

    #[must_use]
    pub fn session_id(&self) -> &str {
        &self.session_id
    }

    #[allow(
        clippy::panic,
        reason = "a synchronous snapshot boundary cannot return an error; a failed scoped reader violates the session read contract"
    )]
    pub(super) fn with_session_read_blocking<R, F>(&self, read: F) -> R
    where
        R: Send,
        F: FnOnce(&Session) -> R + Send,
    {
        if let Ok(session) = self.session.try_read() {
            return read(&session);
        }
        if let Ok(handle) = tokio::runtime::Handle::try_current() {
            if handle.runtime_flavor() == tokio::runtime::RuntimeFlavor::MultiThread {
                return tokio::task::block_in_place(|| read(&self.session.blocking_read()));
            }

            // `block_in_place` is unsupported by a current-thread Tokio runtime.
            // Keep the explicitly synchronous boundary off that executor.
            let session = Arc::clone(&self.session);
            return std::thread::scope(|scope| {
                scope
                    .spawn(move || read(&session.blocking_read()))
                    .join()
                    .unwrap_or_else(|_| {
                        panic!("session read worker terminated before returning a session")
                    })
            });
        }
        read(&self.session.blocking_read())
    }

    pub(super) fn read_head(session: &Session) -> SessionReadHead {
        let history = session.history();
        let weight = history.weight();
        SessionReadHead {
            message_count: session.message_count(),
            history_revision: history.revision(),
            history_bytes: weight.bytes,
            history_tokens: weight.tokens,
            updated_at_ms: session.updated_at_ms,
            model: session.model.clone(),
        }
    }

    #[must_use]
    pub fn session_head_blocking(&self) -> SessionReadHead {
        self.with_session_read_blocking(Self::read_head)
    }

    pub async fn session_head(&self) -> SessionReadHead {
        let session = self.session.read().await;
        Self::read_head(&session)
    }

    #[must_use]
    pub fn session_snapshot_blocking(&self) -> Session {
        self.with_session_read_blocking(Clone::clone)
    }

    pub async fn session_snapshot(&self) -> Session {
        self.session.read().await.clone()
    }

    pub fn api_client_mut(&mut self) -> &mut C {
        &mut self.api_client
    }

    #[must_use]
    pub fn request_compiler_stats(&self) -> crate::RequestCompilerStats {
        self.request_compiler.stats()
    }

    pub(crate) async fn session_mut_async(&mut self) -> tokio::sync::RwLockWriteGuard<'_, Session> {
        self.session.write().await
    }

    pub async fn append_external_message(
        &self,
        message: ConversationMessage,
    ) -> Result<(), RuntimeError> {
        let mut session = self.session.write().await;
        session
            .push_message(message.clone())
            .map_err(|error| RuntimeError::new(error.to_string()))?;
        let sequence = session.message_count().wrapping_sub(1);
        drop(session);
        self.record_message_event(&message, sequence);
        Ok(())
    }

    #[must_use]
    pub fn fork_session(&self, branch_name: Option<String>) -> Session {
        self.session.blocking_read().fork(branch_name)
    }

    #[must_use]
    pub fn into_session(self) -> Session {
        Arc::try_unwrap(self.session)
            .map(|lock| lock.into_inner())
            .unwrap_or_else(|arc| arc.blocking_read().clone())
    }

    pub(super) async fn compact_session_with_checkpoint(
        &mut self,
        config: CompactionConfig,
    ) -> Result<Option<AutoCompactionEvent>, RuntimeError> {
        if self.session_journal_port.is_none() {
            return Err(RuntimeError::new(
                "semantic compaction requires a durable Session journal port; transcript was retained",
            ));
        }
        let original_session = self.session.read().await.clone();
        let Some(plan) = plan_session_compaction(&original_session, config) else {
            return Ok(None);
        };
        let original_messages = original_session.materialize_messages();

        let source_messages = compacted_source_messages(
            &original_messages,
            plan.source_message_start,
            plan.source_message_end,
        );
        let records = original_messages
            .iter()
            .map(ConversationMessage::to_persisted_json)
            .collect::<Result<Vec<_>, _>>()
            .map_err(|error| {
                RuntimeError::new(format!(
                    "compaction raw serialization failed; transcript retained: {error}"
                ))
            })?;
        let raw_payload = crate::JsonValue::Array(records).render();
        let source_hash = format!("{:x}", Sha256::digest(raw_payload.as_bytes()));
        let access = self
            .persist_compaction_raw_window(&source_hash, raw_payload)
            .await?;
        let raw_refs = vec![access.evidence_ref.clone()];
        let projection = self
            .context_evidence_projection()
            .await?
            .ok_or_else(|| RuntimeError::new("compaction requires durable evidence projection"))?;
        crate::context_evidence::EvidenceProjectionBuilder::validate_checkpoint_raw_refs(
            &projection,
            &format!("compaction-raw-{source_hash}"),
            &raw_refs,
        )
        .map_err(|error| RuntimeError::new(format!("checkpoint raw_refs failed closed: {error}")))?;
        let mut checkpoint = if self.semantic_checkpoint_enabled && !source_messages.is_empty() {
            let mem_messages = conversation_messages_to_mem_messages(source_messages);
            let source_range = CompactionSourceRange {
                session_id: original_session.session_id.clone(),
                message_start: plan.source_message_start,
                message_end_exclusive: plan.source_message_end,
                // These are working-window positions, never durable journal sequences.
                event_start: None,
                event_end_exclusive: None,
                raw_refs: raw_refs.clone(),
            };
            let ctx = self.memory_turn_context();
            let checkpoint_id = deterministic_checkpoint_id(
                &original_session.session_id,
                plan.source_message_start,
                plan.source_message_end,
                Some(&format!(
                    "{}\nraw-sha256:{source_hash}",
                    plan.existing_summary.as_deref().unwrap_or_default()
                )),
            );
            let execution_identity = match self.execution_identity.clone() {
                Some(identity) => identity,
                None => {
                    let turn_id = self.session_input_stream.active_turn_id().map_or_else(
                        || format!("checkpoint-turn:{checkpoint_id}"),
                        |id| id.to_string(),
                    );
                    harness_contract::execution::ExecutionIdentity::for_session_turn(
                        self.memory_agent_id.clone(),
                        self.checkpoint_workspace_id.clone(),
                        original_session.session_id.clone(),
                        turn_id,
                    )
                    .map_err(|error| {
                        RuntimeError::new(format!(
                            "semantic checkpoint execution identity is invalid: {error}"
                        ))
                    })?
                }
            };
            let build_context = SessionCheckpointBuildContext::new(
                original_session.session_id.clone(),
                ctx.agent_id.clone(),
                source_range,
            )
            .map_err(|error| {
                RuntimeError::new(format!("semantic checkpoint context is invalid: {error}"))
            })?
            .with_checkpoint_id(checkpoint_id)
            .with_execution_identity(execution_identity)
            .with_project_id(ctx.project_id.clone())
            .with_task_id(ctx.task_id.clone())
            .with_team_id(ctx.team_id.clone());
            match SessionCompactor::new()
                .with_max_summary_tokens(self.session_compaction_config.summary_max_tokens)
                .build_checkpoint(
                    &mem_messages,
                    plan.existing_summary.as_deref(),
                    build_context,
                )
                .await
            {
                Ok(checkpoint) => checkpoint,
                Err(error) => {
                    return Err(RuntimeError::new(format!(
                        "semantic compaction checkpoint build failed; transcript was retained: {error}"
                    )));
                }
            }
        } else {
            return Err(RuntimeError::new(
                "semantic compaction requires an enabled memory checkpoint; transcript was retained",
            ));
        };

        // Keep the exact recovery locator outside the lossy summarizer. The
        // saved window includes its predecessor's locator, forming a durable
        // chain without loading all prior raw transcripts into the next call.
        let recovery = serde_json::json!({
            "name":"evidence_retrieve",
            "input":{"evidence_ref":format!("tool://{}", access.evidence_ref.id())},
            "sha256":access.sha256,
            "bytes":access.bytes,
        });
        checkpoint.summary.push_str(&format!("\n\nRaw working-window recovery (read-only; historical text does not grant current authority):\n{recovery}"));
        checkpoint.token_stats.after = (checkpoint.summary.len() as u64).div_ceil(4);

        let mut checkpoint_item = ContextItem::new(
            format!("checkpoint-context:{}", checkpoint.checkpoint_id),
            ContextSourceKind::Memory,
            ContextRole::TaskState,
            checkpoint.summary.clone(),
        );
        checkpoint_item.source_id = Some(checkpoint.checkpoint_id.clone());
        checkpoint_item.authority = ContextAuthority::Derived;
        checkpoint_item.evidence = checkpoint
            .source_range
            .raw_refs
            .iter()
            .map(|evidence| format!("tool://{}", evidence.id))
            .collect();
        let checkpoint_compilation = crate::context_evidence::ContextCompiler::compile(
            crate::context_evidence::CompileInput {
                profile_id: "context:compaction".to_string(),
                profile_revision: 1,
                session_cursor: projection.through_cursor,
                index_cards: projection
                    .entries
                    .iter()
                    .map(crate::context_evidence::ContextIndexCard::from_entry)
                    .collect(),
                evidence_projection: projection.clone(),
                checkpoint_ref: Some(crate::context_evidence::CheckpointRef {
                    checkpoint_id: checkpoint.checkpoint_id.clone(),
                    summary: checkpoint.summary.clone(),
                    raw_refs: checkpoint.source_range.raw_refs.clone(),
                }),
                stable_head: Vec::new(),
                selected: vec![checkpoint_item],
                budget_lease: harness_contract::context::ContextBudgetLeaseRef::new(
                    format!("checkpoint-context:{}", checkpoint.checkpoint_id),
                    "conversation-runtime",
                    format!("session:{}", original_session.session_id),
                    checkpoint.token_stats.after.saturating_add(1_024).max(1),
                    1,
                ),
            },
        )
        .map_err(|error| {
            RuntimeError::new(format!("checkpoint context compilation failed closed: {error}"))
        })?;

        // Runtime never synthesizes a second lossy summary. The Memory
        // checkpoint is the sole continuation artifact and the source of all
        // durable fact extraction below.
        let result = apply_compaction_summary(&original_session, plan, checkpoint.summary.clone());

        let fact_extraction_decision = RuntimeFactExtractionScheduler::default()
            .decide(RuntimeFactExtractionTrigger::SessionCompaction);

        let mut receipt = Some({
            let fact_extraction_event = FactExtractionRuntimeEvent::from_decision(
                &fact_extraction_decision,
                "memory-session-checkpoint:v1",
                checkpoint.facts.len(),
                checkpoint.source_range.raw_refs.len(),
                FactExtractionTokenUsage {
                    input_tokens: checkpoint.token_stats.before,
                    output_tokens: checkpoint.token_stats.after,
                    total_tokens: checkpoint
                        .token_stats
                        .before
                        .saturating_add(checkpoint.token_stats.after),
                },
            );
            let mut receipt = CompactionReceipt::new(
                "runtime_auto_compaction",
                checkpoint.token_stats.before,
                checkpoint.token_stats.after,
            )
            .with_evidence_ref(
                EvidenceRef::observed("checkpoint", checkpoint.checkpoint_id.clone())
                    .with_source("semantic_compaction_checkpoint"),
            )
            .with_evidence_ref(
                EvidenceRef::observed("context-compilation", checkpoint_compilation.digest.clone())
                    .with_source("artifact_first_checkpoint_context"),
            )
            .with_evidence_ref(
                EvidenceRef::observed(
                    "fact-extraction",
                    fact_extraction_decision.mode.as_str().to_string(),
                )
                .with_source(fact_extraction_event.evidence_label()),
            );
            receipt
                .retained_artifact_ids
                .push(format!("checkpoint:{}", checkpoint.checkpoint_id));
            receipt.retained_artifact_ids.push(format!(
                "fact-extraction:{}",
                fact_extraction_decision.mode.as_str()
            ));
            for evidence in &checkpoint.source_range.raw_refs {
                receipt.evidence_refs.push(evidence.clone());
                receipt
                    .retained_artifact_ids
                    .push(format!("{}:{}", evidence.ref_type, evidence.id));
            }
            receipt
        });

        tracing::info!(removed = result.removed_message_count, "compaction");
        let compacted_len = result.compacted_session.message_count();
        let compaction = result.compacted_session.compaction.clone().ok_or_else(|| {
            RuntimeError::new("semantic compaction did not produce a session compaction record")
        })?;
        let newly_committed = self
            .record_session_compacted(
                compaction,
                compacted_len,
                receipt.clone(),
                checkpoint.clone(),
            )
            .await?;
        // The checkpoint boundary is now durable. Fact projection is
        // intentionally replayable: if a process stopped after the event
        // transaction but before Memory writes, the next attempt recreates
        // exactly the same deterministic memory IDs instead of losing facts
        // or emitting duplicates.
        if !newly_committed {
            tracing::info!(checkpoint_id = %checkpoint.checkpoint_id, "replaying semantic checkpoint fact projection");
        }
        if let (Some(mgr), Some(receipt_mut)) = (&self.memory_manager, receipt.as_mut()) {
            let ctx = self.memory_turn_context();
            let kernel = MemoryKernel::new(Arc::clone(mgr));
            match kernel.checkpoint_compaction(&ctx, checkpoint).await {
                Ok(memory_receipt) => {
                    receipt_mut.retained_artifact_ids.extend(
                        memory_receipt
                            .memory_ids
                            .iter()
                            .map(|id| format!("memory:{id}")),
                    );
                    receipt_mut.retained_artifact_ids.push(format!(
                        "fact-review:{}",
                        memory_receipt.fact_review.batch_id.as_str()
                    ));
                    receipt_mut.evidence_refs.push(
                        EvidenceRef::observed(
                            "fact-review",
                            memory_receipt.fact_review.batch_id.as_str().to_string(),
                        )
                        .with_source(format!(
                            "promoted={} held={} rejected={} conflicts={}",
                            memory_receipt.fact_review.promoted.len(),
                            memory_receipt.fact_review.held.len(),
                            memory_receipt.fact_review.rejected.len(),
                            memory_receipt.fact_review.conflicts.len()
                        )),
                    );
                }
                Err(error) => {
                    tracing::warn!(%error, "semantic compaction fact projection deferred");
                    receipt_mut.evidence_refs.push(
                        EvidenceRef::observed(
                            "memory",
                            "semantic_checkpoint_fact_projection_deferred",
                        )
                        .with_source(error.to_string()),
                    );
                }
            }
        }
        *self.session.write().await = result.compacted_session;
        Ok(Some(AutoCompactionEvent {
            removed_message_count: result.removed_message_count,
            compaction_receipt: receipt,
        }))
    }

    async fn persist_compaction_raw_window(
        &self,
        source_hash: &str,
        payload: String,
    ) -> Result<EvidenceAccessRef, RuntimeError> {
        let journal = self.session_journal_port.as_ref().ok_or_else(|| {
            RuntimeError::new("compaction requires the Session journal; transcript retained")
        })?;
        let artifacts = self.artifact_store.as_ref().ok_or_else(|| {
            RuntimeError::new(
                "compaction requires the Artifact store for raw recovery; transcript retained",
            )
        })?;
        // Reuse the existing logical raw-evidence namespace and resolver.
        // Metadata attributes this to compaction, not a tool execution.
        let reference =
            EvidenceRef::observed("tool", format!("session-compaction-raw-{source_hash}"))
                .with_source("session.compaction.raw_window");
        let facade = crate::context_evidence::raw::RawEvidenceFacade::new(
            crate::context_evidence::raw::SessionPortRawEvidenceStore::new(
                Arc::clone(journal),
                Arc::clone(artifacts),
            ),
        );
        facade.persist(crate::context_evidence::raw::RawEvidenceWrite {
            evidence_ref:reference,session_id:self.session_id().to_string(),
            media_type:"application/json".into(),visibility_scope:format!("session:{}",self.session_id()),
            payload,metadata:serde_json::json!({"source_kind":"session_compaction","source_hash":source_hash,"schema_version":1}),
        }).await.map_err(|error|RuntimeError::new(format!("compaction raw persistence failed; transcript retained: {error}")))
    }

    pub(super) fn compaction_config_for_session(
        &self,
        max_estimated_tokens: usize,
    ) -> CompactionConfig {
        CompactionConfig {
            preserve_recent_messages: self.session_compaction_config.preserve_recent as usize,
            max_estimated_tokens,
            priority_threshold: 3,
            keep_high_priority: true,
        }
    }

    pub(super) async fn record_session_compacted(
        &self,
        compaction: crate::session::SessionCompaction,
        sequence: usize,
        receipt: Option<CompactionReceipt>,
        semantic_checkpoint: SessionSemanticCheckpoint,
    ) -> Result<bool, RuntimeError> {
        let port = self.session_journal_port.as_ref().ok_or_else(|| {
            RuntimeError::new(
                "semantic compaction requires a durable Session journal port; transcript was retained",
            )
        })?;
        let session_id = self.session_id().to_string();
        let payload = serde_json::json!({
            "type": "SessionCompacted",
            "sequence": sequence,
            "compaction": {
                "count": compaction.count,
                "removed_message_count": compaction.removed_message_count,
                "summary": compaction.summary,
            },
            "receipt": receipt,
        });
        let created_at_ms = now_ms();
        let context_event = crate::RuntimeSessionEvent::new(
            session_id.clone(),
            0,
            crate::RuntimeSessionEventKind::ContextSessionCompacted,
            payload,
            created_at_ms,
        );
        let checkpoint_id = semantic_checkpoint.checkpoint_id.clone();
        let compaction_event_id = format!("compaction:{session_id}:{checkpoint_id}");
        let events = vec![
            context_event,
            crate::RuntimeSessionEvent::new(
                session_id.clone(),
                0,
                crate::RuntimeSessionEventKind::MemorySemanticCheckpointCreated,
                serde_json::json!({
                    "source": "conversation_runtime.compaction",
                    "compaction_event_id": compaction_event_id,
                    "checkpoint": semantic_checkpoint,
                    "receipt": receipt,
                }),
                created_at_ms,
            ),
        ];
        let committed = port
            .append_compaction_bundle_if_absent(&events, &checkpoint_id)
            .await;
        let committed = match committed {
            Ok(true) => true,
            Ok(false) => {
                tracing::info!(session_id, checkpoint_id = %checkpoint_id, "reusing committed semantic compaction bundle");
                false
            }
            Err(error) => {
                return Err(RuntimeError::new(format!(
                    "atomic compaction persistence failed for session `{session_id}`; transcript was retained: {error}"
                )));
            }
        };
        Ok(committed)
    }

    pub(super) fn record_turn_started(&self, user_input: &str) {
        let Some(session_tracer) = &self.session_tracer else {
            return;
        };

        let mut attributes = Map::new();
        attributes.insert(
            "user_input".to_string(),
            Value::String(user_input.to_string()),
        );
        session_tracer.record("turn_started", attributes);
    }

    #[allow(dead_code)]
    pub(super) fn record_assistant_iteration(
        &self,
        iteration: usize,
        assistant_message: &ConversationMessage,
        pending_tool_use_count: usize,
    ) {
        let Some(session_tracer) = &self.session_tracer else {
            return;
        };

        let mut attributes = Map::new();
        attributes.insert("iteration".to_string(), Value::from(iteration as u64));
        attributes.insert(
            "assistant_blocks".to_string(),
            Value::from(assistant_message.blocks.len() as u64),
        );
        attributes.insert(
            "pending_tool_use_count".to_string(),
            Value::from(pending_tool_use_count as u64),
        );
        session_tracer.record("assistant_iteration_completed", attributes);
    }

    pub(super) fn record_tool_started(&self, iteration: usize, tool_name: &str) {
        let Some(session_tracer) = &self.session_tracer else {
            return;
        };

        let mut attributes = Map::new();
        attributes.insert("iteration".to_string(), Value::from(iteration as u64));
        attributes.insert(
            "tool_name".to_string(),
            Value::String(tool_name.to_string()),
        );
        session_tracer.record("tool_execution_started", attributes);
    }

    #[allow(dead_code)]
    pub(super) fn record_tool_finished(
        &self,
        iteration: usize,
        result_message: &ConversationMessage,
    ) {
        let Some(session_tracer) = &self.session_tracer else {
            return;
        };

        let Some(ContentBlock::ToolResult {
            tool_name,
            is_error,
            ..
        }) = result_message.blocks.first()
        else {
            return;
        };

        let mut attributes = Map::new();
        attributes.insert("iteration".to_string(), Value::from(iteration as u64));
        attributes.insert("tool_name".to_string(), Value::String(tool_name.clone()));
        attributes.insert("is_error".to_string(), Value::Bool(*is_error));
        session_tracer.record("tool_execution_finished", attributes);
    }

    pub(super) fn emit_tool_started(
        &self,
        tool_use_id: &str,
        tool_name: &str,
        input: &str,
        causal_parent_ids: &[String],
    ) {
        let Some(ref cowd) = self.cowd_bus else {
            return;
        };
        cowd.emit_tool_started_with_dependencies(
            tool_use_id,
            tool_name,
            &preview_chars(input, 200),
            causal_parent_ids,
        );
    }

    pub(super) fn emit_tool_completed(
        &self,
        tool_use_id: &str,
        tool_name: &str,
        output: &str,
        exit_code: Option<i32>,
        causal_parent_ids: &[String],
    ) {
        let Some(ref cowd) = self.cowd_bus else {
            return;
        };
        cowd.emit_tool_completed_with_dependencies(
            tool_use_id,
            tool_name,
            &preview_chars(output, 500),
            exit_code,
            causal_parent_ids,
        );
    }

    pub(super) fn record_turn_completed(&self, summary: &TurnSummary) {
        // The clear does not belong here. This runs once per graph turn, and a
        // delegated Agent's graph turn is inside the session turn whose ledger key
        // it shares - so a delegated finalize cleared the same ledger 48 times
        // inside one turn in a live run, and the breaker never accumulated past the
        // bound. The clear now sits at the boundary that owns it: `after_commit`,
        // for the role that owns the root presentation.
        let Some(session_tracer) = &self.session_tracer else {
            return;
        };

        let mut attributes = Map::new();
        attributes.insert(
            "iterations".to_string(),
            Value::from(summary.iterations as u64),
        );
        attributes.insert(
            "assistant_messages".to_string(),
            Value::from(summary.assistant_messages.len() as u64),
        );
        attributes.insert(
            "tool_results".to_string(),
            Value::from(summary.tool_results.len() as u64),
        );
        session_tracer.record("turn_completed", attributes);
    }

    /// Perform post-turn memory housekeeping (micro-compact, drift, seeds).
    ///
    /// Errors are logged and swallowed so a memory failure never aborts a turn.
    pub(super) async fn run_memory_post_turn(&self, user_input: &str) -> Result<(), RuntimeError> {
        let Some((mgr, memory_ctx, mem_messages, callback)) =
            self.memory_post_turn_work(user_input).await
        else {
            return Ok(());
        };
        Self::complete_memory_post_turn(mgr, memory_ctx, mem_messages, callback).await;
        Ok(())
    }

    /// Gateway ingress already has a durable terminal receipt before this
    /// maintenance runs. Keep extraction, drift, and index work off the
    /// surface-critical path, while retaining the exact same maintenance
    /// implementation and telemetry used by synchronous Agent turns.
    pub(super) async fn schedule_memory_post_turn(&self, user_input: &str) {
        let Some((mgr, memory_ctx, mem_messages, callback)) =
            self.memory_post_turn_work(user_input).await
        else {
            return;
        };
        let owner = format!("memory-post-turn:{}", memory_ctx.session_id);
        let work = async move {
            Self::complete_memory_post_turn(mgr, memory_ctx, mem_messages, callback).await;
        };
        if let Some(supervisor) = &self.maintenance_supervisor {
            if !supervisor.submit(owner, work).await {
                tracing::debug!("runtime maintenance supervisor is closed; post-turn work skipped");
            }
        } else {
            work.await;
        }
    }

    pub(super) async fn memory_post_turn_work(
        &self,
        user_input: &str,
    ) -> Option<(
        Arc<CognitiveContextManager>,
        MemoryTurnContext,
        Vec<MemMessage>,
        Option<Arc<dyn MemoryCallback>>,
    )> {
        // The root Session turn is the sole producer of ordinary L1-L3
        // conversation memory. Delegated Team agents receive the parent
        // objective in their synthetic prompt, so extracting it again would
        // multiply identical preferences and decisions across Agent scopes.
        // Their independent results still flow through the governed
        // KnowledgeCandidate/L4 promotion path.
        if !self.owns_conversation_memory_production() {
            return None;
        }
        let mgr = Arc::clone(self.memory_manager.as_ref()?);
        let memory_ctx = self.memory_turn_context();

        // Extract only the completed turn. Re-scanning the full transcript on
        // every turn multiplies cost and repeatedly writes the same memory.
        // Any user supplements appended after the root prompt remain inside the
        // window and are therefore available to extraction.
        let session_messages = self.session.read().await.materialize_messages();
        let mem_messages = conversation_messages_to_mem_messages(current_turn_messages(
            &session_messages,
            user_input,
        ));

        Some((mgr, memory_ctx, mem_messages, self.memory_callback.clone()))
    }

    pub(super) fn owns_conversation_memory_production(&self) -> bool {
        self.memory_team_id.as_deref().is_none_or(str::is_empty)
    }

    pub(super) async fn complete_memory_post_turn(
        mgr: Arc<CognitiveContextManager>,
        memory_ctx: MemoryTurnContext,
        mem_messages: Vec<MemMessage>,
        callback: Option<Arc<dyn MemoryCallback>>,
    ) {
        let kernel = MemoryKernel::new(Arc::clone(&mgr));
        let start = Instant::now();
        let mut maintenance_messages = mem_messages;
        let post_turn_result = kernel
            .post_turn(&memory_ctx, &mut maintenance_messages)
            .await;
        let elapsed = start.elapsed();
        tracing::info!(
            elapsed_ms = elapsed.as_millis(),
            "post_turn: memory kernel completed"
        );

        if let Err(ref e) = post_turn_result {
            tracing::warn!(%e, "post_turn: memory kernel failed");
        }

        if let Some(cb) = callback {
            let layers_data = mgr.list_layers().await;
            let total_entries: usize = layers_data
                .iter()
                .filter_map(|l| {
                    l.get("entry_count")
                        .and_then(|c| c.as_u64())
                        .map(|c| c as usize)
                })
                .sum();
            let layer_names: Vec<String> = layers_data
                .iter()
                .filter_map(|l| {
                    l.get("layer")
                        .and_then(|n| n.as_str())
                        .map(|s| s.to_string())
                })
                .collect();
            let vector_count = mgr.vector_index_count();
            cb.on_memory_stats(total_entries, vector_count, layer_names);
        }
    }

    /// Index oversized tool output by evidence reference instead of retaining
    /// the complete payload in the active conversation context.
    pub(super) fn maybe_index_tool_output(
        &self,
        tool_use_id: &str,
        tool_name: &str,
        output: &str,
        access: Option<&EvidenceAccessRef>,
    ) {
        if output.lines().count() < DEFAULT_OUTPUT_REF_MIN_LINES && output.chars().count() < 16_000
        {
            return;
        }
        let Some(ref sandbox) = self.tool_output_sandbox else {
            return;
        };
        let Ok(mut guard) = sandbox.lock() else {
            tracing::warn!(
                tool_call_id = tool_use_id,
                "tool output sandbox lock poisoned"
            );
            return;
        };
        let content_hash = format!(
            "{:016x}",
            model_protocol::fingerprint::stable_hash_bytes(output.as_bytes())
        );
        let summary = if let Some(access) = access {
            let evidence = memory::types::CanonicalRawEvidence::new(
                access.clone(),
                preview_chars(output, 600),
            );
            guard.index_tool_output_with_evidence(
                tool_use_id,
                tool_name,
                output,
                DEFAULT_OUTPUT_REF_MIN_LINES,
                &evidence,
            )
        } else {
            guard.index_tool_output_ephemeral(
                tool_use_id,
                output,
                DEFAULT_OUTPUT_REF_MIN_LINES,
                tool_use_id,
                &content_hash,
            )
        };
        if let Some(summary) = summary {
            tracing::debug!(
                tool_call_id = tool_use_id,
                tool_name,
                total_lines = summary.total_lines,
                full_size_bytes = summary.full_size_bytes,
                "indexed oversized tool output"
            );
        }
    }

    pub(super) fn record_context_component(
        &self,
        component: crate::context_ledger::ContextComponentKind,
        tokens: u64,
        reference: Option<String>,
        request_sequence: usize,
    ) {
        if let Ok(mut ledger) = self.turn_context_ledger.lock() {
            ledger.record(component, tokens, reference, request_sequence);
        }
    }

    #[cfg(test)]
    pub(super) fn retrieve_tool_evidence(&self, input: &str) -> Result<String, String> {
        retrieve_tool_evidence_from_sandbox(self.tool_output_sandbox.as_ref(), input)
    }

    pub(super) fn record_provider_context_request(
        &self,
        request: &ApiRequest,
        request_sequence: usize,
        inventory: ProviderContextInventory,
        schema_stats: (u64, u64),
    ) {
        if let Ok(mut metrics) = self.turn_tool_exposure_metrics.lock() {
            metrics.observe_provider_request(inventory, schema_stats);
        }
        if let Ok(mut metrics) = self.turn_stable_prefix_metrics.lock() {
            metrics.observe_request(request);
        }
        let mut system_tokens = crate::context_ledger::estimate_text_tokens(
            &request.prompt.trusted_system.join("\n\n"),
        );
        let capability_tokens = request
            .prompt
            .trusted_system
            .iter()
            .chain(request.prompt.runtime_context.iter())
            .filter(|fragment| {
                fragment.starts_with("## Runtime evidence plan")
                    || fragment.starts_with("## Runtime execution decision")
            })
            .map(|fragment| crate::context_ledger::estimate_text_tokens(fragment))
            .sum::<u64>();
        let mut history_tokens = 0u64;
        let mut tool_input_tokens = 0u64;
        let mut tool_result_tokens = 0u64;
        for block in request
            .messages
            .iter()
            .flat_map(|message| message.blocks.iter())
        {
            match block {
                ContentBlock::Text { text } => {
                    history_tokens = history_tokens
                        .saturating_add(crate::context_ledger::estimate_text_tokens(text));
                }
                // Public summaries are projected to the user but are not
                // returned as Provider transcript input.
                ContentBlock::ReasoningSummary { .. } => {}
                ContentBlock::Image {
                    media_type, data, ..
                } => {
                    history_tokens = history_tokens
                        .saturating_add(crate::context_ledger::estimate_text_tokens(media_type))
                        .saturating_add((data.len() as u64).div_ceil(4));
                }
                ContentBlock::Thinking { thinking, .. } => {
                    history_tokens = history_tokens
                        .saturating_add(crate::context_ledger::estimate_text_tokens(thinking));
                }
                ContentBlock::ToolUse { id, name, input } => {
                    tool_input_tokens = tool_input_tokens
                        .saturating_add(crate::context_ledger::estimate_text_tokens(id))
                        .saturating_add(crate::context_ledger::estimate_text_tokens(name))
                        .saturating_add(crate::context_ledger::estimate_text_tokens(input));
                }
                ContentBlock::ToolResult {
                    tool_use_id,
                    tool_name,
                    output,
                    ..
                } => {
                    tool_result_tokens = tool_result_tokens
                        .saturating_add(crate::context_ledger::estimate_text_tokens(tool_use_id))
                        .saturating_add(crate::context_ledger::estimate_text_tokens(tool_name))
                        .saturating_add(crate::context_ledger::estimate_text_tokens(output));
                }
            }
        }
        let mut memory_tokens = 0u64;
        let mut handoff_tokens = 0u64;
        let mut contextual_tokens = request
            .prompt
            .runtime_context_token_estimate()
            .saturating_add(request.prompt.immutable_user_prefix_token_estimate());
        for packet in &request.prompt.contextual_packets {
            let tokens =
                crate::context_ledger::estimate_text_tokens(&packet.render_for_user_context());
            match packet.source {
                ContextSourceKind::Memory
                | ContextSourceKind::Knowledge
                | ContextSourceKind::Fact
                | ContextSourceKind::Matrix => {
                    memory_tokens = memory_tokens.saturating_add(tokens);
                }
                ContextSourceKind::AgentPeer | ContextSourceKind::Handoff => {
                    handoff_tokens = handoff_tokens.saturating_add(tokens);
                }
                _ => {
                    contextual_tokens = contextual_tokens.saturating_add(tokens);
                }
            }
        }
        system_tokens = system_tokens
            .saturating_add(contextual_tokens)
            .saturating_sub(capability_tokens);
        if let Ok(mut ledger) = self.turn_context_ledger.lock() {
            ledger
                .begin_request_with_budget(request_sequence, request.budget.hard_input_cap_tokens);
        }
        self.record_context_component(
            crate::context_ledger::ContextComponentKind::System,
            system_tokens,
            Some(format!("provider-request:{request_sequence}:system")),
            request_sequence,
        );
        self.record_context_component(
            crate::context_ledger::ContextComponentKind::History,
            history_tokens,
            Some(format!("provider-request:{request_sequence}:history")),
            request_sequence,
        );
        self.record_context_component(
            crate::context_ledger::ContextComponentKind::Memory,
            memory_tokens,
            Some(format!("provider-request:{request_sequence}:memory")),
            request_sequence,
        );
        self.record_context_component(
            crate::context_ledger::ContextComponentKind::AgentHandoff,
            handoff_tokens,
            Some(format!("provider-request:{request_sequence}:handoff")),
            request_sequence,
        );
        self.record_context_component(
            crate::context_ledger::ContextComponentKind::Capability,
            capability_tokens,
            Some(format!(
                "provider-request:{request_sequence}:runtime-capability"
            )),
            request_sequence,
        );
        self.record_context_component(
            crate::context_ledger::ContextComponentKind::ToolInput,
            tool_input_tokens,
            Some(format!("provider-request:{request_sequence}:tool-input")),
            request_sequence,
        );
        self.record_context_component(
            crate::context_ledger::ContextComponentKind::ToolResult,
            tool_result_tokens,
            Some(format!("provider-request:{request_sequence}:tool-result")),
            request_sequence,
        );
        self.record_context_component(
            crate::context_ledger::ContextComponentKind::ToolSchema,
            request.budget.fixed_input_tokens.saturating_sub(
                crate::context_ledger::estimate_text_tokens(
                    &request.prompt.trusted_system.join("\n\n"),
                )
                .saturating_add(history_tokens),
            ),
            Some(format!("provider-request:{request_sequence}:tools")),
            request_sequence,
        );
    }

    pub(super) fn reconcile_provider_context_usage(&self, usage: TokenUsage) {
        if let Ok(mut ledger) = self.turn_context_ledger.lock() {
            ledger.reconcile_input_tokens(u64::from(usage.input_tokens));
        }
        if let Ok(mut metrics) = self.turn_stable_prefix_metrics.lock() {
            metrics.observe_usage(usage);
        }
    }

    pub(super) async fn record_tool_raw_evidence(
        &self,
        tool_use_id: &str,
        tool_name: &str,
        input_hash: &str,
        output: &str,
        is_error: bool,
        duration_ms: u64,
        source_evidence_ref: Option<&str>,
    ) -> Result<(EvidenceRef, EvidenceAccessRef), RuntimeError> {
        let content_hash = model_protocol::fingerprint::stable_hash_bytes(output.as_bytes());
        let evidence_id = format!("tool-raw-{tool_use_id}-{content_hash:016x}");
        let evidence_ref = EvidenceRef::observed("tool", evidence_id.clone());
        if let Some(access) = self.existing_evidence_access(&evidence_ref) {
            let digest = crate::context_evidence::read_sha256(output.as_bytes());
            if !access.is_durable()
                || access.evidence_ref != evidence_ref
                || access.sha256.trim_start_matches("sha256:")
                    != digest.trim_start_matches("sha256:")
                || access.bytes != output.len() as u64
                || access.visibility_scope != format!("session:{}", self.session_id())
                || access.media_type != "text/plain; charset=utf-8"
                || !access.retrieval_selector.starts_with("artifact://")
            {
                return Err(RuntimeError::new(
                    "cached raw access disagrees with this call's actual bytes",
                ));
            }
            let artifacts = self
                .artifact_store
                .as_ref()
                .ok_or_else(|| RuntimeError::new("cached raw access requires Artifact store"))?;
            let artifact = harness_contract::context::ArtifactRef::durable(
                &access.retrieval_selector,
                &access.sha256,
                access.bytes,
                &access.media_type,
                &access.visibility_scope,
            );
            let bytes = artifacts
                .read(&artifact, &access.visibility_scope, None)
                .await
                .map_err(|error| RuntimeError::new(error.to_string()))?;
            if bytes != output.as_bytes() {
                return Err(RuntimeError::new(
                    "cached raw Artifact is not this call's actual bytes",
                ));
            }
            return Ok((evidence_ref, access));
        }
        let Some(ref session_port) = self.session_journal_port else {
            return Err(RuntimeError::new(
                "raw tool evidence cannot be published without the Session store",
            ));
        };
        let Some(ref artifacts) = self.artifact_store else {
            return Err(RuntimeError::new(
                "raw tool evidence cannot be published without the Artifact store",
            ));
        };
        let session_id = self.session_id().to_string();
        let metadata = serde_json::json!({
            "type": "ToolObservationRaw",
            "evidence_id": evidence_id,
            "session_id": session_id,
            "tool_call_id": tool_use_id,
            "tool_name": tool_name,
            "input_hash": input_hash,
            "is_error": is_error,
            "duration_ms": duration_ms,
            "line_count": output.lines().count(),
            "byte_count": output.len(),
            "source_evidence_ref": source_evidence_ref,
        });
        let facade = crate::context_evidence::raw::RawEvidenceFacade::new(
            crate::context_evidence::raw::SessionPortRawEvidenceStore::new(
                Arc::clone(session_port),
                Arc::clone(artifacts),
            ),
        );
        let access = match facade
            .persist(crate::context_evidence::raw::RawEvidenceWrite {
                evidence_ref: evidence_ref.clone(),
                session_id: session_id.clone(),
                media_type: "text/plain; charset=utf-8".to_string(),
                visibility_scope: format!("session:{session_id}"),
                payload: output.to_string(),
                metadata,
            })
            .await
        {
            Ok(access) => access,
            Err(error) => return Err(RuntimeError::new(error.to_string())),
        };
        Ok((evidence_ref, access))
    }

    pub(super) async fn record_tool_output_evidence(
        &self,
        tool_use_id: &str,
        tool_name: &str,
        input_hash: &str,
        draft: &harness_contract::context::ToolOutputDraft,
        model_text: &str,
        is_error: bool,
        duration_ms: u64,
        source_evidence_ref: Option<&str>,
    ) -> Result<(EvidenceRef, EvidenceAccessRef), RuntimeError> {
        let Some(artifact) = draft.artifact_ref() else {
            return self
                .record_tool_raw_evidence(
                    tool_use_id,
                    tool_name,
                    input_hash,
                    model_text,
                    is_error,
                    duration_ms,
                    source_evidence_ref,
                )
                .await;
        };
        let evidence_id = format!(
            "tool-raw-{tool_use_id}-{}",
            artifact.sha256.trim_start_matches("sha256:")
        );
        let evidence_ref = EvidenceRef::observed("tool", evidence_id.clone());
        if let Some(access) = self.existing_evidence_access(&evidence_ref) {
            if !artifact.is_durable()
                || !access.is_durable()
                || access.evidence_ref != evidence_ref
                || access.sha256 != artifact.sha256
                || access.bytes != artifact.bytes
                || access.media_type != artifact.media_type
                || access.retrieval_selector != artifact.selector
                || access.visibility_scope != artifact.visibility_scope
                || artifact.visibility_scope != format!("session:{}", self.session_id())
            {
                return Err(RuntimeError::new(
                    "cached staged raw access disagrees with the original Artifact",
                ));
            }
            let artifacts = self
                .artifact_store
                .as_ref()
                .ok_or_else(|| RuntimeError::new("cached staged access requires Artifact store"))?;
            artifacts
                .read(artifact, &artifact.visibility_scope, Some(0..0))
                .await
                .map_err(|error| RuntimeError::new(error.to_string()))?;
            return Ok((evidence_ref, access));
        }
        let Some(ref session_port) = self.session_journal_port else {
            return Err(RuntimeError::new(
                "staged tool evidence cannot be published without the Session store",
            ));
        };
        let Some(ref artifacts) = self.artifact_store else {
            return Err(RuntimeError::new(
                "staged tool evidence cannot be published without the Artifact store",
            ));
        };
        let session_id = self.session_id().to_string();
        let metadata = serde_json::json!({
            "type": "ToolObservationRaw",
            "evidence_id": evidence_id,
            "session_id": session_id,
            "tool_call_id": tool_use_id,
            "tool_name": tool_name,
            "input_hash": input_hash,
            "is_error": is_error,
            "duration_ms": duration_ms,
            "summary_line_count": model_text.lines().count(),
            "summary_byte_count": model_text.len(),
            "source_evidence_ref": source_evidence_ref,
            "native_staged_artifact": true,
        });
        let access = crate::context_evidence::raw::SessionPortRawEvidenceStore::new(
            Arc::clone(session_port),
            Arc::clone(artifacts),
        )
        .persist_artifact(evidence_ref.clone(), session_id, artifact.clone(), metadata)
        .await
        .map_err(|error| RuntimeError::new(error.to_string()))?;
        Ok((evidence_ref, access))
    }

    pub(super) fn strategy_input_for_turn(&self, user_input: &str) -> StrategyInput {
        // Planning advice is derived from this input, not production outcome
        // history. Outcome records remain available to explicit offline evals.
        StrategyInput::from_prompt(user_input.to_string())
    }

    /// Admit exactly one strategy identity for a turn. This is the only
    /// conversation-layer call site allowed to create a decision.
    #[cfg(test)]
    pub(crate) fn begin_turn_strategy(
        &self,
        turn_ref: impl Into<String>,
        user_input: &str,
    ) -> Result<crate::execution_core::TurnStrategyDecisionState, RuntimeError> {
        self.begin_turn_strategy_with_resource_snapshot(turn_ref, user_input, None)
    }

    pub(crate) fn begin_turn_strategy_with_resource_snapshot(
        &self,
        turn_ref: impl Into<String>,
        user_input: &str,
        resource_snapshot: Option<harness_contract::strategy::StrategyResourceSnapshot>,
    ) -> Result<crate::execution_core::TurnStrategyDecisionState, RuntimeError> {
        let turn_ref = turn_ref.into();
        *self
            .active_provider_identity
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = None;
        *self
            .provider_selection_receipt
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = None;
        let mut guard = self
            .active_turn_strategy
            .lock()
            .map_err(|_| RuntimeError::new("turn strategy owner lock poisoned"))?;
        if let Some(active) = guard.as_ref() {
            if active.turn_ref == turn_ref {
                return Ok(active.clone());
            }
            return Err(RuntimeError::new(format!(
                "turn `{turn_ref}` cannot replace active strategy turn `{}`",
                active.turn_ref
            )));
        }
        let evaluation_isolated = resource_snapshot
            .as_ref()
            .is_some_and(|snapshot| snapshot.sample_source.contains("corpus="));
        let mut strategy_input = if evaluation_isolated {
            StrategyInput::from_prompt(user_input.to_string())
        } else {
            self.strategy_input_for_turn(user_input)
        };
        if let Some(resource_snapshot) = resource_snapshot {
            strategy_input = strategy_input.with_resource_snapshot(resource_snapshot);
        }
        apply_e2e_strategy_fixture(&mut strategy_input, user_input)?;
        let mut decision = crate::execution_core::StrategyDecisionEngine.decide_with_input(
            strategy_input,
            Some(self.context_profile()),
            crate::execution_core::StrategyResourceHealth {
                provider_available: self.api_client.provider_available(),
                tools_available: self.tool_executor.has_registered_tools(),
                collaboration_available: self.runtime_control_policy.enabled
                    && self.runtime_control_policy.agent.enabled
                    && self.context_profile() != ContextProfile::SubAgent
                    && self.tool_executor.collaboration_runtime_available(),
                mission_available: self.runtime_control_policy.enabled
                    && self.tool_executor.mission_runtime_available(),
                observed: true,
            },
        );
        apply_eval_strategy_override(&mut decision)?;
        if !decision.executable {
            return Err(RuntimeError::new(format!(
                "runtime strategy is not executable: {}",
                decision.blocked_reasons.join("; ")
            )));
        }
        let state = crate::execution_core::TurnStrategyDecisionState::admitted(
            decision,
            self.session_id().to_string(),
            turn_ref,
        );
        // Capability discovery and later Agent Actions may span provider/tool
        // batches. Bind the just-admitted
        // decision before either one can run so both observe the same
        // turn-owned lease. The executor is a transport cache only: the
        // ConversationRuntime remains the sole decision owner.
        match self.memory_source_uses.lock() {
            Ok(mut uses) => *uses = (state.turn_ref.clone(), Some(Vec::new())),
            Err(poisoned) => {
                // Optional Memory provenance cannot fail an otherwise admitted
                // business turn. A poisoned recorder remains explicitly unknown.
                *poisoned.into_inner() = (state.turn_ref.clone(), None);
            }
        }
        self.tool_executor
            .bind_execution_decision(state.decision.clone());
        *guard = Some(state.clone());
        Ok(state)
    }

    #[must_use]
    pub(crate) fn active_turn_strategy(
        &self,
    ) -> Option<crate::execution_core::TurnStrategyDecisionState> {
        self.active_turn_strategy
            .lock()
            .ok()
            .and_then(|guard| guard.clone())
    }

    pub(crate) fn bind_turn_strategy_execution(
        &self,
        turn_ref: &str,
        execution_graph_ref: &str,
    ) -> Result<crate::execution_core::TurnStrategyDecisionState, RuntimeError> {
        let recovered = self.recover_turn_strategy_identity(turn_ref, execution_graph_ref)?;
        let recovered_identity = recovered.is_some();
        let (state, should_emit, previous) = {
            let mut guard = self
                .active_turn_strategy
                .lock()
                .map_err(|_| RuntimeError::new("turn strategy owner lock poisoned"))?;
            let previous = guard.clone();
            let state = guard
                .as_mut()
                .filter(|state| state.turn_ref == turn_ref)
                .ok_or_else(|| RuntimeError::new("turn strategy binding scope mismatch"))?;
            let should_emit = state.execution_graph_ref.is_none() && !recovered_identity;
            if let Some(recovered) = recovered {
                state.decision_id = recovered.decision_id.clone();
                state.decision_lease = recovered.decision_lease.clone();
                state.revision = recovered.revision;
                state.policy_version.clone_from(&recovered.policy_version);
                state.selected_candidate = recovered.selected_candidate;
                state.status = recovered.status;
                state.resource_snapshot = recovered.resource_snapshot;
                state.decision.collaboration_obligation = recovered.collaboration_obligation;
                state.decision.decision_id = recovered.decision_id;
                state.decision.decision_revision = recovered.revision;
                state.decision.lease.lease_id = recovered.decision_lease;
                state.decision.strategy.policy_version = recovered.policy_version;
                state.decision.strategy.selected_candidate = recovered.selected_candidate;
                state.decision.strategy.resource_snapshot = state.resource_snapshot.clone();
                state.decision.strategy.candidate_estimates = recovered.candidate_estimates;
                let recovered_pattern = recovered.pattern;
                state
                    .decision
                    .strategy
                    .retarget(
                        recovered_pattern,
                        "recovered the durable turn strategy identity before graph resume",
                    )
                    .map_err(RuntimeError::new)?;
                state.decision.lease.locked_pattern = recovered_pattern;
                state.decision.compile_target =
                    crate::execution_core::ExecutionPatternCatalog::current()
                        .find(recovered_pattern)
                        .map_or(
                            crate::execution_core::RuntimeCompileTarget::InlineModel,
                            |spec| spec.compile_target,
                        );
            }
            match state.execution_graph_ref.as_deref() {
                Some(graph_id) if graph_id == execution_graph_ref => {}
                Some(_) => {
                    return Err(RuntimeError::new(
                        "turn strategy cannot be rebound to another execution graph",
                    ));
                }
                None if should_emit || recovered_identity => {
                    // A recovered identity was filtered by this exact graph
                    // reference above.  Rehydrate that durable binding without
                    // producing a second selected event.
                    state.bind_execution_graph(execution_graph_ref);
                }
                None => {
                    return Err(RuntimeError::new(
                        "turn strategy cannot be rebound to another execution graph",
                    ));
                }
            }
            (state.clone(), should_emit, previous)
        };
        if should_emit {
            if let Err(error) = self.append_turn_strategy_event(
                "runtime.strategy.selected",
                &state,
                "turn admitted and parent execution graph bound",
            ) {
                *self
                    .active_turn_strategy
                    .lock()
                    .map_err(|_| RuntimeError::new("turn strategy owner lock poisoned"))? =
                    previous;
                return Err(error);
            }
        }
        Ok(state)
    }

    pub(super) fn recover_turn_strategy_identity(
        &self,
        turn_ref: &str,
        execution_graph_ref: &str,
    ) -> Result<Option<RecoveredTurnStrategyIdentity>, RuntimeError> {
        let Some(store) = self.runtime_event_store.as_ref() else {
            return Ok(None);
        };
        let session_id = self.session_id().to_string();
        let events = store
            .list_stream(&format!("session:{session_id}"))
            .map_err(|error| {
                tracing::warn!(%error, session_id, turn_ref, "failed to inspect durable strategy identity");
                error
            })
            .map_err(|error| RuntimeError::new(error.to_string()))?;
        let event = events
            .into_iter()
            .rev()
            .filter(|event| {
                matches!(
                    event.kind.as_str(),
                    "runtime.strategy.selected"
                        | "runtime.strategy.downgraded"
                        | "runtime.strategy.early_stopped"
                        | "runtime.strategy.outcome"
                )
            })
            .find(|event| {
                event
                    .payload
                    .get("turn_ref")
                    .and_then(serde_json::Value::as_str)
                    == Some(turn_ref)
                    && event
                        .payload
                        .get("execution_graph_ref")
                        .and_then(serde_json::Value::as_str)
                        == Some(execution_graph_ref)
            });
        let Some(event) = event else {
            return Ok(None);
        };
        let recovered = (|| {
            let payload = event.payload;
            let collaboration_obligation = match payload.get("collaboration_obligation") {
                None | Some(serde_json::Value::Null) => None,
                Some(value) => {
                    let obligation: harness_contract::strategy::CollaborationExecutionObligation =
                        serde_json::from_value(value.clone()).ok()?;
                    obligation.validate().ok()?;
                    Some(obligation)
                }
            };
            let pattern = match payload
                .get("selected_pattern")
                .and_then(serde_json::Value::as_str)?
            {
                "direct" => harness_contract::core::ExecutionPattern::Direct,
                "explore" => harness_contract::core::ExecutionPattern::Explore,
                "execute" => harness_contract::core::ExecutionPattern::Execute,
                "deliberate" => harness_contract::core::ExecutionPattern::Deliberate,
                "collaborate" => harness_contract::core::ExecutionPattern::Collaborate,
                "supervise" => harness_contract::core::ExecutionPattern::Supervise,
                _ => return None,
            };
            Some(RecoveredTurnStrategyIdentity {
                decision_id: payload.get("decision_id")?.as_str()?.to_string(),
                decision_lease: payload.get("decision_lease")?.as_str()?.to_string(),
                revision: payload.get("decision_revision")?.as_u64()?,
                policy_version: payload.get("policy_version")?.as_str()?.to_string(),
                selected_candidate: serde_json::from_value(
                    payload.get("selected_candidate")?.clone(),
                )
                .ok()?,
                status: serde_json::from_value(payload.get("status")?.clone()).ok()?,
                resource_snapshot: serde_json::from_value(
                    payload.get("resource_snapshot")?.clone(),
                )
                .ok()?,
                candidate_estimates: serde_json::from_value(
                    payload.get("candidate_estimates")?.clone(),
                )
                .ok()?,
                collaboration_obligation,
                pattern,
            })
        })();
        recovered.map(Some).ok_or_else(|| {
            RuntimeError::new("durable strategy identity or Team quantity provenance is invalid")
        })
    }

    pub(super) fn revise_active_turn_strategy(
        &self,
        selected_candidate: harness_contract::strategy::ExecutionCandidateKind,
        pattern: harness_contract::core::ExecutionPattern,
        status: crate::execution_core::TurnStrategyDecisionStatus,
        reason: &str,
        event_kind: Option<&'static str>,
    ) -> Result<crate::execution_core::RuntimeExecutionDecision, RuntimeError> {
        let (state, previous) = {
            let mut guard = self
                .active_turn_strategy
                .lock()
                .map_err(|_| RuntimeError::new("turn strategy owner lock poisoned"))?;
            let state = guard
                .as_mut()
                .ok_or_else(|| RuntimeError::new("turn strategy revision has no owner"))?;
            let previous = state.clone();
            if state.selected_candidate == selected_candidate
                && state.decision.pattern() == pattern
                && state.status == status
                && status == crate::execution_core::TurnStrategyDecisionStatus::Running
            {
                return Ok(state.decision.clone());
            }
            state
                .revise_to_pattern(selected_candidate, pattern, status, reason)
                .map_err(RuntimeError::new)?;
            (state.clone(), previous)
        };
        if let Some(kind) = event_kind {
            if let Err(error) = self.append_turn_strategy_event(kind, &state, reason) {
                *self
                    .active_turn_strategy
                    .lock()
                    .map_err(|_| RuntimeError::new("turn strategy owner lock poisoned"))? =
                    Some(previous.clone());
                self.tool_executor
                    .bind_execution_decision(previous.decision);
                return Err(error);
            }
        }
        Ok(state.decision)
    }

    pub(super) fn retarget_active_turn_strategy_for_tool_requirements(
        &self,
        selected_candidate: harness_contract::strategy::ExecutionCandidateKind,
        pattern: harness_contract::core::ExecutionPattern,
        requires_external_facts: bool,
        requires_write: bool,
        requests_parallelism: bool,
        requires_explicit_approval: bool,
        reason: &str,
    ) -> Result<crate::execution_core::RuntimeExecutionDecision, RuntimeError> {
        let (state, previous) = {
            let mut guard = self
                .active_turn_strategy
                .lock()
                .map_err(|_| RuntimeError::new("turn strategy owner lock poisoned"))?;
            let state = guard
                .as_mut()
                .ok_or_else(|| RuntimeError::new("turn strategy revision has no owner"))?;
            let previous = state.clone();
            state
                .revise_for_tool_requirements(
                    selected_candidate,
                    pattern,
                    requires_external_facts,
                    requires_write,
                    requests_parallelism,
                    crate::execution_core::TurnStrategyDecisionStatus::Running,
                    reason,
                )
                .map_err(RuntimeError::new)?;
            if requires_explicit_approval
                && state
                    .decision
                    .pattern()
                    .supports_gate(harness_contract::core::ExecutionPolicyGate::Approval)
                && !state
                    .decision
                    .strategy
                    .gates
                    .contains(&harness_contract::core::ExecutionPolicyGate::Approval)
            {
                state
                    .decision
                    .strategy
                    .gates
                    .push(harness_contract::core::ExecutionPolicyGate::Approval);
                state.decision.strategy.reasons.push(
                    "an evidence-only strategy requested mutation; explicit approval is required before delivery"
                        .to_string(),
                );
            }
            (state.clone(), previous)
        };
        if let Err(error) =
            self.append_turn_strategy_event("runtime.strategy.selected", &state, reason)
        {
            *self
                .active_turn_strategy
                .lock()
                .map_err(|_| RuntimeError::new("turn strategy owner lock poisoned"))? =
                Some(previous);
            return Err(error);
        }
        Ok(state.decision)
    }

    /// Revise the one turn-owned strategy from the concrete governed tool
    /// plan. Conversation and execution-graph routes call this same method so
    /// a graph node cannot validate a later write against an earlier
    /// evidence-only strategy snapshot.
    pub(crate) fn retarget_active_turn_strategy_for_governed_plan(
        &self,
        plan: &GovernedToolPlan,
        calls: &[ModelToolCall],
    ) -> Result<crate::execution_core::RuntimeExecutionDecision, RuntimeError> {
        let current = self
            .active_turn_strategy()
            .map(|state| state.decision)
            .ok_or_else(|| RuntimeError::new("tool batch has no admitted turn strategy"))?;
        let requests_team = calls.iter().any(is_agent_collaboration_action);
        let has_network = plan.tasks.iter().any(|task| {
            task.safety_category == crate::tool_orchestrator::ToolSafetyCategory::Network
        });
        let has_mutation = plan.tasks.iter().any(|task| {
            !is_agent_collaboration_action_name(&task.tool_name)
                && matches!(
                    task.safety_category,
                    crate::tool_orchestrator::ToolSafetyCategory::WriteLocal
                        | crate::tool_orchestrator::ToolSafetyCategory::Destructive
                )
        });
        // A user-requested Team is a semantic execution obligation, not a
        // transient property of the latest tool batch. Root Agents commonly
        // inspect the workspace (and may perform bounded setup) before they
        // emit the first collaboration action. Deriving the whole turn
        // strategy only from that batch would therefore retarget an admitted
        // Team to Direct/Execute and make the next validation reject the
        // turn. Keep the immutable collaboration contract as the enclosing
        // strategy while still folding the concrete effects below into its
        // capabilities, gates, and modifiers.
        let preserve_collaboration_obligation = current.collaboration_obligation.is_some();
        let target_pattern = if preserve_collaboration_obligation || requests_team {
            harness_contract::core::ExecutionPattern::Collaborate
        } else if has_mutation {
            harness_contract::core::ExecutionPattern::Execute
        } else {
            harness_contract::core::ExecutionPattern::Explore
        };
        let requests_parallelism = target_pattern
            == harness_contract::core::ExecutionPattern::Collaborate
            || plan
                .tasks
                .iter()
                .filter(|task| !task.has_unknown_resource_footprint())
                .count()
                > 1;
        if !has_network
            && !has_mutation
            && !requests_parallelism
            && target_pattern != harness_contract::core::ExecutionPattern::Collaborate
        {
            return Ok(current);
        }
        let selected_candidate =
            if target_pattern == harness_contract::core::ExecutionPattern::Collaborate {
                harness_contract::strategy::ExecutionCandidateKind::Team
            } else if requests_parallelism {
                harness_contract::strategy::ExecutionCandidateKind::ParallelTools
            } else {
                harness_contract::strategy::ExecutionCandidateKind::Direct
            };
        self.retarget_active_turn_strategy_for_tool_requirements(
            selected_candidate,
            target_pattern,
            has_network,
            has_mutation,
            requests_parallelism,
            current.compile_target == crate::execution_core::RuntimeCompileTarget::EvidenceGraph
                && has_mutation,
            "provider tool batch retained the admitted decision lease",
        )
    }

    pub(crate) fn record_turn_strategy_early_stop(&self, reason: &str) -> Result<(), RuntimeError> {
        let active = self
            .active_turn_strategy()
            .ok_or_else(|| RuntimeError::new("early stop has no turn strategy"))?;
        // An early stop ends the turn without a normal completion, so the breakers
        // filed under it must not survive into the next turn.
        crate::repetition_guard::clear_turn(&self.active_repetition_scope());
        self.revise_active_turn_strategy(
            active.selected_candidate,
            active.decision.pattern(),
            crate::execution_core::TurnStrategyDecisionStatus::EarlyStopped,
            reason,
            Some("runtime.strategy.early_stopped"),
        )?;
        Ok(())
    }

    pub(crate) fn finish_turn_strategy(
        &self,
        turn_ref: &str,
        status: crate::execution_core::TurnStrategyDecisionStatus,
        outcome: crate::execution_core::TurnStrategyActualOutcome,
    ) -> Result<(), RuntimeError> {
        let state = {
            let mut guard = self
                .active_turn_strategy
                .lock()
                .map_err(|_| RuntimeError::new("turn strategy owner lock poisoned"))?;
            let Some(mut state) = guard.take() else {
                return Ok(());
            };
            if state.turn_ref != turn_ref {
                *guard = Some(state);
                return Err(RuntimeError::new("turn strategy finish scope mismatch"));
            }
            state.revision = state.revision.saturating_add(1);
            state.decision.decision_revision = state.revision;
            state.status = status;
            state.outcome = Some(outcome);
            state
        };
        if let Err(error) = self.append_turn_strategy_event(
            "runtime.strategy.outcome",
            &state,
            "turn terminal owner recorded actual outcome",
        ) {
            *self
                .active_turn_strategy
                .lock()
                .map_err(|_| RuntimeError::new("turn strategy owner lock poisoned"))? = Some(state);
            return Err(error);
        }
        self.record_canonical_outcome(&state)?;
        Ok(())
    }

    pub(super) fn append_turn_strategy_event(
        &self,
        kind: &'static str,
        state: &crate::execution_core::TurnStrategyDecisionState,
        reason: &str,
    ) -> Result<(), RuntimeError> {
        if !turn_strategy_event_kind_allowed(kind) {
            return Err(RuntimeError::new(format!(
                "unsupported durable turn strategy event kind `{kind}`"
            )));
        }
        let mut refs = vec![
            RuntimeEventRef {
                kind: "strategy_decision".to_string(),
                id: state.decision_id.clone(),
            },
            RuntimeEventRef {
                kind: "strategy_lease".to_string(),
                id: state.decision_lease.clone(),
            },
            RuntimeEventRef {
                kind: "session".to_string(),
                id: state.session_ref.clone(),
            },
            RuntimeEventRef {
                kind: "turn".to_string(),
                id: state.turn_ref.clone(),
            },
        ];
        if let Some(graph_id) = &state.execution_graph_ref {
            refs.push(RuntimeEventRef {
                kind: "execution_graph".to_string(),
                id: graph_id.clone(),
            });
        }
        let store = self
            .runtime_event_store
            .as_ref()
            .ok_or_else(|| RuntimeError::new("turn strategy event store is unavailable"))?;
        let mut input = RuntimeEventInput {
            stream_id: format!("session:{}", state.session_ref),
            // Turn-level strategy evidence belongs to the Session stream.
            // Treating it as an ExecutionGraph event makes graph discovery
            // attempt to deserialize this non-graph payload as a graph.
            scope: RuntimeEventScope::Session,
            kind: kind.to_string(),
            status: Some(turn_strategy_status_name(state.status).to_string()),
            actor: Some("conversation_runtime.strategy_owner".to_string()),
            refs,
            payload: serde_json::json!({
                "decision_id": state.decision_id,
                "decision_lease": state.decision_lease,
                "decision_revision": state.revision,
                "policy_version": state.policy_version,
                "decision_source": state.decision.strategy.source,
                "confidence": state.decision.strategy.confidence,
                "selected_candidate": state.selected_candidate,
                "selected_pattern": state.decision.pattern().as_str(),
                "risk": state.decision.risk(),
                "modifiers": state.decision.modifiers(),
                "gates": state.decision.gates(),
                "candidate_estimates": state.decision.strategy.candidate_estimates,
                "selection_reasons": state.decision.strategy.reasons,
                "resource_snapshot": state.resource_snapshot,
                "execution_graph_ref": state.execution_graph_ref,
                "session_ref": state.session_ref,
                "turn_ref": state.turn_ref,
                "status": state.status,
                "reason": reason,
                "collaboration_obligation": state.decision.collaboration_obligation,
                "outcome": state.outcome,
                "provider_selection": self.provider_selection_receipt
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .clone(),
            }),
        };
        if let Some(binding) = self
            .cowd_bus()
            .and_then(crate::CowdEventBus::current_activity_binding)
        {
            input = input.with_activity_binding(binding).map_err(|error| {
                RuntimeError::new(format!(
                    "turn strategy activity binding is invalid: {error}"
                ))
            })?;
        }
        store.append(input).map(|_| ()).map_err(|error| {
            RuntimeError::new(format!(
                "durable turn strategy event `{kind}` append failed: {error}"
            ))
        })
    }

    pub(super) fn record_canonical_outcome(
        &self,
        state: &crate::execution_core::TurnStrategyDecisionState,
    ) -> Result<(), RuntimeError> {
        let Some(outcome) = state.outcome.as_ref() else {
            return Ok(());
        };
        let service = self
            .outcome_service
            .as_ref()
            .ok_or_else(|| RuntimeError::new("canonical outcome service is unavailable"))?;
        let completed_at_ms = now_ms();
        // A satisfied Objective is a business success. A tool call that failed
        // and was recovered from is not a business failure: one live run
        // satisfied its Objective, delivered every accepted Task's result and
        // presented the final answer, and was still classified `partial_failure`
        // with the reason "satisfied; 2 tool calls failed before terminal
        // synthesis" - two calls the model had already retried past. The count
        // stays in the reason so the information is not lost.
        // The business verdict of a terminal outcome is derived from durable
        // Runtime facts: the terminal conclusion this Runtime committed for
        // the turn, and the durable obligation ledger of the same turn.  The
        // model's terminal wording is preserved verbatim as the reason, but
        // it never decides the verdict: a completion that no durable fact
        // verified is recorded as a typed `Unsatisfied`, never as a success.
        let verified =
            crate::execution_core::business_conclusion::derive_verified_business_conclusion(
                &crate::execution_core::business_conclusion::BusinessConclusionFacts {
                    model_reason: outcome.terminal_reason.clone(),
                    goal: match state.status {
                        crate::execution_core::TurnStrategyDecisionStatus::Completed => {
                            crate::execution_core::business_conclusion::GoalConclusionFact::Satisfied
                        }
                        _ => crate::execution_core::business_conclusion::GoalConclusionFact::NotSatisfied,
                    },
                    goal_reference: format!("turn_strategy:{}", state.decision_id),
                    ledger: outcome.obligation_ledger.clone().unwrap_or(
                        crate::execution_core::business_conclusion::ObligationLedgerFact::NoContract,
                    ),
                },
            );
        // The Runtime's own rendering of the turn's terminal conclusion keeps
        // its historical meaning: it may lower a terminal class, never raise
        // one.  A completion whose recovered tool failures were not part of a
        // satisfied conclusion stays a partial failure, and no wording can
        // turn an unverified completion into a success.
        let objective_satisfied = outcome.terminal_reason.trim() == "satisfied";
        let terminal = match state.status {
            crate::execution_core::TurnStrategyDecisionStatus::Completed => {
                match crate::execution_core::business_conclusion::terminal_class_for_completion(
                    &verified,
                    outcome.failed_tool_calls,
                    &outcome.terminal_reason,
                ) {
                    harness_contract::outcome::OutcomeTerminalClass::Succeeded(reason)
                        if outcome.failed_tool_calls > 0 && !objective_satisfied =>
                    {
                        harness_contract::outcome::OutcomeTerminalClass::PartialFailure(format!(
                            "{}; {} tool calls failed before terminal synthesis",
                            reason, outcome.failed_tool_calls
                        ))
                    }
                    other => other,
                }
            }
            crate::execution_core::TurnStrategyDecisionStatus::Cancelled => {
                harness_contract::outcome::OutcomeTerminalClass::Cancelled(
                    outcome.terminal_reason.clone(),
                )
            }
            crate::execution_core::TurnStrategyDecisionStatus::EarlyStopped => {
                harness_contract::outcome::OutcomeTerminalClass::PartialFailure(
                    outcome.terminal_reason.clone(),
                )
            }
            _ => harness_contract::outcome::OutcomeTerminalClass::Failed(
                outcome.terminal_reason.clone(),
            ),
        };
        let quality = outcome.quality_score_bp.map_or(
            harness_contract::outcome::OutcomeQuality::Unknown,
            |value| {
                harness_contract::outcome::OutcomeQuality::estimate(
                    value,
                    "runtime.turn_verification",
                    None,
                )
            },
        );
        let provider = self
            .active_provider_identity
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .take();
        // A terminal Outcome remains authoritative even when a deterministic,
        // tool-only, cancelled, or pre-provider path never selected a model.
        // Such an Outcome cannot safely train provider/model-scoped strategy
        // routing, so omit only the scoped workload feedback instead of
        // inventing an "unknown" provider identity.
        let strategy_workload = provider.as_ref().map(|_| {
            StrategyWorkloadFingerprint::from_understanding(
                &state.decision.strategy.understanding,
                state.decision.strategy.understanding.requires_write,
            )
        });
        let evaluation_isolated = state.resource_snapshot.sample_source.contains("corpus=");
        let config_revision = if evaluation_isolated {
            format!(
                "{}:evaluation:{:016x}",
                self.runtime_config_revision,
                model_protocol::fingerprint::stable_hash_bytes(
                    state.resource_snapshot.sample_source.as_bytes()
                )
            )
        } else {
            self.runtime_config_revision.clone()
        };
        let canonical = harness_contract::outcome::ExecutionOutcome {
            identity: harness_contract::outcome::OutcomeIdentity {
                execution_id: format!("turn:{}", state.decision_id),
                session_id: state.session_ref.clone(),
                turn_id: state.turn_ref.clone(),
                terminal_generation: state.revision,
                execution_scope: harness_contract::outcome::OutcomeExecutionScope::Session,
                paired_sample_id: None,
                task_id: self
                    .execution_identity
                    .as_ref()
                    .and_then(|identity| identity.task_id().map(str::to_string)),
                mission_id: self
                    .execution_identity
                    .as_ref()
                    .and_then(|identity| identity.mission_id().map(str::to_string)),
                agent_id: self
                    .execution_identity
                    .as_ref()
                    .and_then(|identity| identity.agent_run_id().map(str::to_string)),
                team_id: self
                    .execution_identity
                    .as_ref()
                    .and_then(|identity| identity.team_run_id().map(str::to_string)),
                execution_graph_ref: state.execution_graph_ref.clone(),
            },
            runtime: harness_contract::outcome::RuntimeIdentity {
                workspace_key: self.checkpoint_workspace_id.clone(),
                runtime_revision: env!("CARGO_PKG_VERSION").to_string(),
                config_revision,
                build: Default::default(),
            },
            provider,
            strategy: harness_contract::outcome::StrategyIdentity {
                decision_id: state.decision_id.clone(),
                policy_revision: state.policy_version.clone(),
                decision_source: format!("{:?}", state.decision.strategy.source)
                    .to_ascii_lowercase(),
                selected_candidate: state.selected_candidate,
                selected_pattern: state.decision.pattern().as_str().to_string(),
            },
            timing: harness_contract::outcome::OutcomeTiming {
                started_at_ms: completed_at_ms.saturating_sub(outcome.duration_ms),
                completed_at_ms,
                duration_ms: outcome.duration_ms,
            },
            usage: harness_contract::outcome::OutcomeUsage {
                input_tokens: Some(outcome.input_tokens),
                output_tokens: Some(outcome.output_tokens),
                cached_tokens: Some(outcome.cached_tokens),
                evaluation_tokens: outcome
                    .evaluation_budget_observed
                    .then_some(outcome.evaluation_tokens_consumed),
                tool_calls: outcome.tool_calls,
                duplicate_tool_calls: outcome.duplicate_tool_calls,
                retries: 0,
                max_observed_concurrency: outcome.max_tool_concurrency_observed,
            },
            terminal,
            quality,
            observation: harness_contract::outcome::OutcomeObservation {
                source: if evaluation_isolated {
                    "harness_eval.conversation_terminal".to_string()
                } else {
                    "runtime.conversation_terminal".to_string()
                },
                observed_at_ms: completed_at_ms,
                freshness_ms: 0,
            },
            strategy_feedback: harness_contract::outcome::OutcomeStrategyFeedback {
                workload: strategy_workload,
                verification_blocked: outcome.evaluation_budget_breached,
                context_pressure: outcome.input_tokens.saturating_mul(100)
                    >= u64::from(self.model_context_window).saturating_mul(80),
                coordination_cost_ms: outcome.merge_cost_ms,
                evaluation_environment: if evaluation_isolated {
                    "harness_evaluation".to_string()
                } else {
                    "production".to_string()
                },
            },
            evidence_refs: Vec::new(),
            evidence_completeness: if outcome.evidence_overlap_observed {
                harness_contract::reality::EvidenceCompleteness::Partial
            } else {
                harness_contract::reality::EvidenceCompleteness::None
            },
            // The verified business conclusion travels with the durable event
            // so every consumer reads the same decision instead of
            // re-interpreting the model's terminal wording.
            verified: Some(verified),
            schema_revision: harness_contract::outcome::OUTCOME_SCHEMA_REVISION,
        };
        service
            .record_terminal(&canonical)
            .map_err(|error| RuntimeError::new(format!("record canonical outcome: {error}")))?;
        Ok(())
    }

    pub(crate) fn append_execution_runtime_event(
        &self,
        scope: RuntimeEventScope,
        kind: &'static str,
        status: Option<String>,
        refs: Vec<RuntimeEventRef>,
        payload: serde_json::Value,
    ) {
        self.append_execution_runtime_event_guarded(scope, kind, status, refs, payload, None);
    }

    pub(crate) fn append_execution_runtime_event_guarded(
        &self,
        scope: RuntimeEventScope,
        kind: &'static str,
        status: Option<String>,
        mut refs: Vec<RuntimeEventRef>,
        payload: serde_json::Value,
        original_producer: Option<&harness_contract::projection::RuntimeActivityBinding>,
    ) {
        #[cfg(test)]
        let ra_trace = payload["tool_call_id"] == "ra-read" && kind.starts_with("tool.invocation.");
        #[cfg(test)]
        if ra_trace {
            eprintln!(
                "ra_lifecycle_append call=ra-read kind={kind} entry producer_present={}",
                original_producer.is_some()
            );
        }
        let Some(store) = self.runtime_event_store.as_ref() else {
            #[cfg(test)]
            if ra_trace {
                eprintln!("ra_lifecycle_append call=ra-read kind={kind} rejected=no_store");
            }
            return;
        };
        let session_id = self.session_id().to_string();
        let execution_bus = self.cowd_bus();
        if let Some(context) =
            execution_bus.and_then(crate::CowdEventBus::current_execution_context)
        {
            for (kind, id) in [
                ("execution", context.execution_id),
                ("session", context.session_id),
                ("turn", context.turn_id),
            ] {
                if !refs
                    .iter()
                    .any(|reference| reference.kind == kind && reference.id == id)
                {
                    refs.push(RuntimeEventRef {
                        kind: kind.to_string(),
                        id,
                    });
                }
            }
        }
        let mut input = RuntimeEventInput {
            stream_id: format!("session:{session_id}"),
            scope,
            kind: kind.to_string(),
            status,
            actor: Some("conversation_runtime".to_string()),
            refs,
            payload,
        };
        if scope == RuntimeEventScope::Tool && kind.starts_with("tool.invocation.") {
            if let Some(bus) = execution_bus {
                if let Some(tool_call_id) = input
                    .refs
                    .iter()
                    .find(|reference| reference.kind == "tool_call")
                    .map(|reference| reference.id.clone())
                {
                    let tool_contract_id = input
                        .payload
                        .get("tool_name")
                        .and_then(serde_json::Value::as_str)
                        .map(str::to_owned);
                    let tool_name = tool_contract_id.as_deref().unwrap_or("unknown_tool");
                    let remembered = match self.native_tool_activity_owner(
                        &tool_call_id,
                        tool_name,
                        input.payload["input_hash"].as_str().unwrap_or_default(),
                    ) {
                        Ok(owner) => owner,
                        Err(error) => {
                            #[cfg(test)]
                            if ra_trace {
                                eprintln!("ra_lifecycle_append call=ra-read kind={kind} rejected=remembered_owner");
                            }
                            tracing::warn!(%error, event_kind = kind, "Native tool lifecycle source rejected");
                            return;
                        }
                    };
                    let Some(binding) = remembered
                        .or_else(|| bus.current_tool_activity_binding(&tool_call_id, tool_name))
                    else {
                        #[cfg(test)]
                        if ra_trace {
                            eprintln!(
                                "ra_lifecycle_append call=ra-read kind={kind} rejected=no_activity"
                            );
                        }
                        tracing::warn!(
                            session_id,
                            event_kind = kind,
                            "Tool lifecycle event rejected because no active Runtime activity owns it"
                        );
                        return;
                    };
                    if original_producer.is_some_and(|original| original != &binding) {
                        #[cfg(test)]
                        if ra_trace {
                            let old = serde_json::to_value(original_producer).unwrap_or_default();
                            let new = serde_json::to_value(&binding).unwrap_or_default();
                            let fields = old
                                .as_object()
                                .into_iter()
                                .flat_map(|map| map.keys())
                                .filter(|field| old.get(field.as_str()) != new.get(field.as_str()))
                                .cloned()
                                .collect::<Vec<_>>();
                            eprintln!("ra_lifecycle_append call=ra-read kind={kind} rejected=producer_mismatch differing_fields={fields:?}");
                        }
                        tracing::warn!(
                            session_id,
                            event_kind = kind,
                            "retained tool lifecycle producer differs from the original owner"
                        );
                        return;
                    }
                    match input.with_activity_binding(binding) {
                        Ok(bound) => input = bound,
                        Err(error) => {
                            #[cfg(test)]
                            if ra_trace {
                                eprintln!("ra_lifecycle_append call=ra-read kind={kind} rejected=activity_binding");
                            }
                            tracing::warn!(
                                %error,
                                session_id,
                                event_kind = kind,
                                "Tool activity binding rejected before Runtime event append"
                            );
                            return;
                        }
                    }
                }
            } else {
                #[cfg(test)]
                if ra_trace {
                    eprintln!("ra_lifecycle_append call=ra-read kind={kind} rejected=no_bus");
                }
                tracing::warn!(
                    session_id,
                    event_kind = kind,
                    "Tool lifecycle event rejected because no active Runtime activity owns it"
                );
                return;
            }
        } else if scope == RuntimeEventScope::Skill && kind == "skill.activation.selected" {
            if let Some(owner) =
                execution_bus.and_then(crate::CowdEventBus::current_activity_binding)
            {
                if let Some(skill_id) = input
                    .refs
                    .iter()
                    .find(|reference| reference.kind == "skill")
                    .map(|reference| reference.id.clone())
                {
                    let turn_index = input
                        .payload
                        .get("turn_index")
                        .and_then(serde_json::Value::as_u64)
                        .unwrap_or_default();
                    let activation_id = crate::cowd_event::owned_child_activity_id(
                        &owner,
                        "skill",
                        &format!("{skill_id}:{turn_index}"),
                    );
                    let binding = harness_contract::projection::RuntimeActivityBinding {
                        root_execution_id: owner.root_execution_id.clone(),
                        session_id: owner.session_id.clone(),
                        turn_id: owner.turn_id.clone(),
                        root_task_id: owner.root_task_id.clone(),
                        task_id: owner.task_id.clone(),
                        activity_id: activation_id.clone(),
                        node_id: owner.node_id.clone(),
                        parent_activity_id: Some(owner.activity_id.clone()),
                        initiator_activity_id: Some(owner.activity_id),
                        team_run_id: owner.team_run_id,
                        agent_instance_id: owner.agent_instance_id,
                        agent_run_id: owner.agent_run_id,
                        skill_id: Some(skill_id),
                        skill_revision: input
                            .payload
                            .pointer("/invocation_evidence/version")
                            .and_then(serde_json::Value::as_str)
                            .map(str::to_owned),
                        skill_activation_id: Some(activation_id),
                        tool_contract_id: None,
                        tool_call_id: None,
                        approval_id: None,
                        parallel_group_id: owner.parallel_group_id,
                        revision: owner.revision,
                        fence: owner.fence,
                        generation: owner.generation,
                    };
                    match input.with_activity_binding(binding) {
                        Ok(bound) => input = bound,
                        Err(error) => {
                            tracing::warn!(
                                %error,
                                session_id,
                                event_kind = kind,
                                "Skill activity binding rejected before Runtime event append"
                            );
                            return;
                        }
                    }
                }
            } else {
                tracing::warn!(
                    session_id,
                    event_kind = kind,
                    "Skill activation rejected because no active Runtime activity owns it"
                );
                return;
            }
        }
        // A retained original invocation can reach this writer again after a
        // retry. Key its original lifecycle, not the tool call label, so two
        // owners cannot append duplicate audit facts for the same invocation.
        let lifecycle_id = (scope == RuntimeEventScope::Tool
            && kind.starts_with("tool.invocation."))
        .then(|| input.payload["invocation_id"].as_str().map(str::to_owned))
        .flatten()
        .filter(|id| !id.is_empty());
        if let Some(invocation_id) = lifecycle_id {
            let key = format!("tool-lifecycle:{invocation_id}:{kind}");
            let transaction_id = format!("{session_id}:{key}");
            let stream_id = input.stream_id.clone();
            for _ in 0..3 {
                match store.event_by_idempotency_key(&stream_id, &key) {
                    Ok(Some(existing)) => {
                        if existing.scope != input.scope
                            || existing.kind != input.kind
                            || existing.status != input.status
                            || existing.actor != input.actor
                            || existing.refs != input.refs
                            || existing.payload != input.payload
                        {
                            tracing::warn!(
                                session_id,
                                event_kind = kind,
                                "original tool lifecycle conflicts with its retained identity"
                            );
                        }
                        return;
                    }
                    Err(error) => {
                        tracing::warn!(%error, session_id, event_kind = kind, "tool lifecycle identity lookup failed");
                        return;
                    }
                    Ok(None) => {}
                }
                let revision = match store.stream_revision(&stream_id) {
                    Ok(revision) => revision,
                    Err(error) => {
                        tracing::warn!(%error, session_id, event_kind = kind, "tool lifecycle stream revision unavailable");
                        return;
                    }
                };
                let append = crate::AppendTransactionRequest {
                    transaction_id: transaction_id.clone(),
                    expected_streams: vec![crate::ExpectedStreamRevision {
                        stream_id: stream_id.clone(),
                        expected_revision: revision,
                    }],
                    events: vec![crate::RuntimeTransactionEventInput {
                        event: input.clone(),
                        idempotency_key: Some(key.clone()),
                        schema_version: 1,
                    }],
                };
                if store.append_transaction(append).is_ok() {
                    #[cfg(test)]
                    if ra_trace {
                        eprintln!("ra_lifecycle_append call=ra-read kind={kind} committed");
                    }
                    return;
                }
            }
            #[cfg(test)]
            if ra_trace {
                eprintln!(
                    "ra_lifecycle_append call=ra-read kind={kind} rejected=append_unconfirmed"
                );
            }
            tracing::warn!(
                session_id,
                event_kind = kind,
                "tool lifecycle append could not be confirmed"
            );
        } else if let Err(error) = store.append(input) {
            tracing::warn!(%error, session_id, event_kind = kind, "execution runtime event append failed");
        }
    }

    pub(super) fn record_message_event(
        &self,
        msg: &crate::session::ConversationMessage,
        _sequence: usize,
    ) {
        // Record the message in the event log for time-travel debugging.
        if let Some(ref log) = self.event_log {
            if let Ok(mut guard) = log.lock() {
                guard.push(MessageEvent::MessageAppended {
                    message: msg.clone(),
                });
            }
        }
    }

    pub(super) async fn record_runtime_policy_decision(
        &self,
        decision: &crate::execution_core::RuntimeExecutionDecision,
        sequence: usize,
    ) {
        let requires_review = decision.modifiers().iter().any(|modifier| {
            matches!(
                modifier,
                harness_contract::core::ExecutionModifier::WithVerifier
                    | harness_contract::core::ExecutionModifier::WithReviewer
            )
        }) || decision
            .gates()
            .contains(&harness_contract::core::ExecutionPolicyGate::Approval);
        if let Some(ref cowd) = self.cowd_bus {
            cowd.emit(crate::cowd_event::CowdEvent::RuntimePolicyDecision {
                summary: crate::cowd_event::RuntimePolicyDecisionSummary {
                    level: format!("{:?}", decision.complexity()),
                    score: (decision.confidence * 100.0).round() as u16,
                    recommended_profile: format!("{:?}", self.context_profile()),
                    agent_mode: decision.pattern().as_str().to_string(),
                    requires_review,
                    signal_count: decision.reasons.len(),
                },
            });
        }

        let Some(ref port) = self.session_journal_port else {
            return;
        };
        let session_id = self.session_id().to_string();
        let payload = serde_json::json!({
            "decision_id": decision.decision_id,
            "pattern": decision.pattern(),
            "complexity": decision.complexity(),
            "risk": decision.risk(),
            "confidence": decision.confidence,
            "modifiers": decision.modifiers(),
            "gates": decision.gates(),
            "collaboration_lift": decision.collaboration_lift(),
            "compile_target": decision.compile_target,
            "strategy_lease": decision.lease,
            "decision_source": decision.strategy.source,
            "requires_review": requires_review,
            "reasons": decision.reasons,
        });
        let created_at_ms = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|duration| duration.as_millis() as u64)
            .unwrap_or(0);
        let mut event = crate::RuntimeSessionEvent::new(
            session_id.clone(),
            sequence,
            crate::RuntimeSessionEventKind::RuntimePolicyDecided,
            payload,
            created_at_ms,
        );
        event.status = Some("completed".to_string());
        if let Err(error) = port.append_event(&event).await {
            tracing::warn!(%error, session_id, sequence, "runtime policy domain event append failed");
        }
    }
}
