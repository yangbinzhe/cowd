//! Artifact-first production context boundary.

use super::*;
use crate::context_runtime::ContextSourceLifecycle;

impl<C, T> ConversationRuntime<C, T>
where
    C: ApiClient,
    T: ToolExecutor,
{
    /// Rebuild from Session receipts plus ArtifactStore only. No evidence
    /// ledger, checkpoint summary, or rendered request participates in the fold.
    pub(super) async fn context_evidence_projection(
        &self,
    ) -> Result<Option<crate::context_evidence::EvidenceLedgerProjection>, RuntimeError> {
        let (Some(reader), Some(artifacts)) =
            (self.session_history_reader.as_ref(), self.artifact_store.as_ref())
        else {
            return Ok(None);
        };
        let session_id = self.session_id();
        let mut events = Vec::new();
        let mut from_sequence = 0usize;
        loop {
            let page = reader
                .domain_events_page(session_id, from_sequence, 256)
                .await
                .map_err(|error| {
                    RuntimeError::new(format!("context evidence journal read failed: {error}"))
                })?;
            if page.events.is_empty() {
                break;
            }
            let previous = from_sequence;
            for event in page.events {
                from_sequence = from_sequence.max(event.sequence.saturating_add(1));
                if event.kind == "evidence.raw.persisted" {
                    events.push(event);
                }
            }
            if from_sequence <= previous {
                return Err(RuntimeError::new(
                    "context evidence journal pagination did not advance",
                ));
            }
            if !page.has_more {
                break;
            }
        }
        let mut artifact_metadata = Vec::new();
        for event in &events {
            let Some(selector) = event
                .payload
                .get("artifact_selector")
                .and_then(serde_json::Value::as_str)
            else {
                continue;
            };
            let artifact = artifacts.resolve(selector).map_err(|error| {
                RuntimeError::new(format!("context evidence artifact is unavailable: {error}"))
            })?;
            let scope = event
                .payload
                .get("visibility_scope")
                .and_then(serde_json::Value::as_str)
                .ok_or_else(|| {
                    RuntimeError::new("context evidence receipt has no visibility scope")
                })?;
            // Zero extent validates selector/hash/size/scope without copying
            // the body into the context projection.
            artifacts
                .read(&artifact, scope, Some(0..0))
                .await
                .map_err(|error| {
                    RuntimeError::new(format!(
                        "context evidence artifact validation failed: {error}"
                    ))
                })?;
            artifact_metadata.push(artifact);
        }
        let through_cursor = events.iter().map(|event| event.sequence).max().unwrap_or(0);
        crate::context_evidence::EvidenceProjectionBuilder::fold(
            session_id,
            &events,
            &artifact_metadata,
            through_cursor,
        )
        .map(Some)
        .map_err(|error| RuntimeError::new(format!("context evidence projection failed: {error}")))
    }

    /// Invalid selected candidates become explicit omissions. Missing or
    /// corrupt artifacts fail the projection closed before model dispatch.
    pub(super) async fn apply_artifact_first_context(
        &self,
        mut envelope: ContextEnvelope,
    ) -> Result<ContextEnvelope, RuntimeError> {
        let Some(projection) = self.context_evidence_projection().await? else {
            let mut selected = Vec::new();
            for item in envelope.selected {
                if crate::context_evidence::requires_durable_receipt(&item)
                    || (item.authority == ContextAuthority::Derived && item.evidence.is_empty())
                {
                    envelope.omitted.push(ContextOmission {
                        source: item.source,
                        reason: format!("evidence_projection_unavailable:{}", item.id),
                        token_estimate: item.token_estimate,
                    });
                } else {
                    selected.push(item);
                }
            }
            envelope.selected = selected;
            return Ok(envelope);
        };
        let mut selected = Vec::new();
        for item in envelope.selected {
            if crate::context_evidence::validate_selected_items(
                &projection,
                std::slice::from_ref(&item),
            )
            .is_err()
            {
                envelope.omitted.push(ContextOmission {
                    source: item.source,
                    reason: format!("evidence_receipt_unavailable:{}", item.id),
                    token_estimate: item.token_estimate,
                });
                if let Some(source) = envelope.source_registry.iter_mut().find(|source| {
                    source.source_id
                        == item
                            .source_id
                            .clone()
                            .unwrap_or_else(|| item.id.clone())
                }) {
                    source.lifecycle = ContextSourceLifecycle::SuppressedForCurrentTurn;
                    source.reason = Some("evidence_receipt_unavailable".to_string());
                }
                continue;
            }
            selected.push(item);
        }
        envelope.selected = selected;
        if envelope
            .omitted
            .iter()
            .any(|item| item.reason.starts_with("evidence_omitted:"))
            && !envelope
                .diagnostics
                .degraded_sources
                .contains(&ContextSourceKind::ToolTrace)
        {
            envelope
                .diagnostics
                .degraded_sources
                .push(ContextSourceKind::ToolTrace);
        }
        if envelope.profile == ContextProfile::Review {
            for item in &mut envelope.selected {
                if item.role != ContextRole::Evidence && item.role != ContextRole::ToolSummary {
                    continue;
                }
                let review = crate::context_evidence::ReviewerContextBuilder::build(
                    crate::context_evidence::ReviewerInput {
                        claim: item.content.clone(),
                        producer_artifact_refs: item.evidence.clone(),
                        evidence_projection: projection.clone(),
                        session_cursor: projection.through_cursor,
                    },
                )
                .map_err(|error| {
                    RuntimeError::new(format!("reviewer evidence projection failed: {error}"))
                })?;
                item.content = serde_json::to_string(&review).map_err(|error| {
                    RuntimeError::new(format!("reviewer evidence serialization failed: {error}"))
                })?;
                item.token_estimate = crate::context_ledger::estimate_text_tokens(&item.content);
            }
        }
        let checkpoint_items = envelope
            .selected
            .iter()
            .filter(|item| {
                item.source == ContextSourceKind::Memory
                    && item.source_id.as_deref().is_some_and(|id| id.starts_with("checkpoint"))
            })
            .collect::<Vec<_>>();
        if checkpoint_items.len() > 1 {
            return Err(RuntimeError::new("multiple checkpoint items selected for one context"));
        }
        let checkpoint_ref = checkpoint_items.first().map(|item| {
            let raw_refs = item
                .evidence
                .iter()
                .map(|evidence| {
                    evidence
                        .strip_prefix("tool://")
                        .map(|id| harness_contract::reality::EvidenceRef::observed("tool", id))
                        .ok_or_else(|| {
                            RuntimeError::new(format!(
                                "checkpoint item {} has a non-receipt raw_ref {evidence}",
                                item.id
                            ))
                        })
                })
                .collect::<Result<Vec<_>, _>>()?;
            Ok::<_, RuntimeError>(crate::context_evidence::CheckpointRef {
                checkpoint_id: item.source_id.clone().unwrap_or_else(|| item.id.clone()),
                summary: item.content.clone(),
                raw_refs,
            })
        }).transpose()?;
        let static_tokens = envelope
            .assembled
            .stable_head
            .iter()
            .chain(envelope.assembled.runtime_header.iter())
            .map(|text| crate::context_ledger::estimate_text_tokens(text))
            .sum::<u64>();
        let budget_lease = harness_contract::context::ContextBudgetLeaseRef::new(
            format!("context:{}", envelope.id),
            "conversation-runtime",
            format!("session:{}", envelope.identity.session_id),
            envelope.budget.total_tokens,
            1,
        )
        .with_consumed_tokens(static_tokens);
        let compiled = crate::context_evidence::ContextCompiler::compile(
            crate::context_evidence::CompileInput {
                profile_id: format!("context:{:?}", envelope.profile),
                profile_revision: 1,
                session_cursor: projection.through_cursor,
                index_cards: projection
                    .entries
                    .iter()
                    .map(crate::context_evidence::ContextIndexCard::from_entry)
                    .collect(),
                evidence_projection: projection.clone(),
                checkpoint_ref,
                stable_head: envelope.assembled.stable_head.clone(),
                selected: envelope.selected,
                budget_lease,
            },
        )
        .map_err(|error| RuntimeError::new(format!("context compilation failed closed: {error}")))?;
        for omission in &compiled.omitted {
            envelope.omitted.push(ContextOmission {
                source: ContextSourceKind::ToolTrace,
                reason: format!(
                    "evidence_omitted:{}:sha256:{}:cursor:{}",
                    omission.evidence_ref, omission.sha256, omission.source_cursor
                ),
                token_estimate: 0,
            });
        }
        if !compiled.omitted.is_empty()
            && !envelope
                .diagnostics
                .degraded_sources
                .contains(&ContextSourceKind::ToolTrace)
        {
            envelope
                .diagnostics
                .degraded_sources
                .push(ContextSourceKind::ToolTrace);
        }
        envelope.selected = compiled.selected;
        ContextRuntimeKernel::refresh_after_evidence_projection(
            &mut envelope,
            compiled.evidence_digest,
            compiled.session_cursor,
            compiled.digest,
        );
        Ok(envelope)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use super::super::StaticToolExecutor;
    use crate::PermissionMode;
    use harness_contract::context::ArtifactWriteDescriptor;
    use serde_json::json;

    struct NoProvider;
    impl ApiClient for NoProvider {
        fn stream(
            &mut self,
            _request: ApiRequest,
        ) -> std::pin::Pin<
            Box<dyn futures::Stream<Item = Result<AssistantEvent, RuntimeError>> + Send + '_>,
        > {
            panic!("artifact-first context tests must not invoke a model")
        }
    }

    async fn runtime() -> (
        tempfile::TempDir,
        Arc<session::UnifiedSessionStore>,
        ConversationRuntime<NoProvider, StaticToolExecutor>,
    ) {
        let temp = tempfile::tempdir().unwrap();
        let store = Arc::new(crate::test_support::session_store());
        store.create_session(&session::SessionRecord {
            session_id: "artifact-first-context".into(),
            platform: "test".into(),
            chat_id: "artifact-first-context".into(),
            user_id: None,
            model: None,
            created_at: "2026-11-01T00:00:00Z".into(),
            last_activity: "2026-11-01T00:00:00Z".into(),
            message_count: 0,
            reset_policy: "manual".into(),
            metadata_json: None,
            input_tokens: 0,
            output_tokens: 0,
            status: "active".into(),
        }).await.unwrap();
        let mut session = Session::new();
        session.session_id = "artifact-first-context".into();
        let runtime = ConversationRuntime::new(
            session,
            NoProvider,
            StaticToolExecutor::new(),
            PermissionPolicy::new(PermissionMode::ReadOnly),
            vec!["system".into()],
        ).without_memory().with_artifact_store(Arc::new(
            crate::ArtifactStore::for_test(temp.path().join("artifacts"), crate::ArtifactStoreConfig::default()).unwrap(),
        ));
        (temp, store, runtime)
    }

    #[tokio::test]
    async fn production_projection_requires_the_durable_history_reader() {
        let (_temp, _store, runtime) = runtime().await;
        assert!(runtime.context_evidence_projection().await.unwrap().is_none());
    }

    #[tokio::test]
    async fn production_selection_without_reader_omits_unreceipted_facts() {
        let (_temp, _store, runtime) = runtime().await;
        let mut item = ContextItem::new(
            "unreceipted",
            ContextSourceKind::Task,
            ContextRole::TaskState,
            "unsupported fact",
        );
        item.authority = ContextAuthority::Tool;
        item.evidence = vec!["tool://missing".into()];
        let envelope = ContextRuntimeKernel::build_envelope(ContextEnvelopeRequest {
            identity: ContextIdentity::main("artifact-first-context"),
            profile: ContextProfile::MainTurn,
            intent: "test".into(),
            stable_head: vec!["system".into()],
            runtime_header: Vec::new(),
            dynamic_items: vec![item],
            omitted: Vec::new(),
            total_budget_tokens: 1_000,
        });
        let envelope = runtime.apply_artifact_first_context(envelope).await.unwrap();
        assert!(envelope.selected.is_empty());
        assert!(envelope.omitted.iter().any(|omission| {
            omission.reason == "evidence_projection_unavailable:unreceipted"
        }));
    }

    #[tokio::test]
    async fn production_projection_reads_receipts_and_artifacts_only() {
        let (_temp, store, mut runtime) = runtime().await;
        runtime = runtime.with_session_history_reader(Arc::new(store.history_reader()));
        let empty = runtime.context_evidence_projection().await.unwrap().unwrap();
        assert!(empty.entries.is_empty());
        let artifacts = runtime.artifact_store.as_ref().unwrap();
        let artifact = artifacts.write_bytes(ArtifactWriteDescriptor {
            media_type: "text/plain".into(),
            visibility_scope: "session:artifact-first-context".into(),
            expected_bytes: Some(5),
            original_name: None,
        }, b"hello").await.unwrap();
        let mut event = crate::RuntimeSessionEvent::new(
            "artifact-first-context", 0,
            crate::RuntimeSessionEventKind::EvidenceRawPersisted,
            json!({"type":"RawEvidence","evidence_id":"e1","session_id":"artifact-first-context",
                "content_hash":artifact.sha256,"byte_count":artifact.bytes,"media_type":artifact.media_type,
                "artifact_selector":artifact.selector,"visibility_scope":artifact.visibility_scope}),
            1,
        );
        event.refs.push(crate::RuntimeSessionEventRef {
            ref_type:"evidence".into(), id:"e1".into(), label:Some("tool".into()),
        });
        runtime.session_journal_port = Some(
            crate::session_runtime_port::TestSessionPortAdapter::new(store.clone()),
        );
        runtime.session_journal_port.as_ref().unwrap().append_event(&event).await.unwrap();
        let projection = runtime.context_evidence_projection().await.unwrap().unwrap();
        assert_eq!(projection.entries.len(), 1);
        assert_eq!(projection.entries[0].artifact_selector, artifact.selector);
        assert_eq!(projection.entries[0].sha256, artifact.sha256);
        let mut item = ContextItem::new(
            "receipted-fact",
            ContextSourceKind::ToolTrace,
            ContextRole::Evidence,
            "bounded observed fact",
        );
        item.authority = ContextAuthority::Tool;
        item.evidence = vec!["tool://e1".into()];
        let envelope = ContextRuntimeKernel::build_envelope(ContextEnvelopeRequest {
            identity: ContextIdentity::main("artifact-first-context"),
            profile: ContextProfile::MainTurn,
            intent: "test".into(),
            stable_head: vec!["system".into()],
            runtime_header: Vec::new(),
            dynamic_items: vec![item],
            omitted: Vec::new(),
            total_budget_tokens: 1_000,
        });
        let envelope = runtime.apply_artifact_first_context(envelope).await.unwrap();
        assert_eq!(envelope.selected.len(), 1);
        assert!(envelope.diagnostics.context_compilation_digest.is_some());
        assert_eq!(envelope.diagnostics.evidence_projection_cursor, Some(0));
    }

    #[tokio::test]
    async fn production_projection_fails_closed_on_a_dangling_artifact_selector() {
        let (_temp, store, mut runtime) = runtime().await;
        runtime = runtime.with_session_history_reader(Arc::new(store.history_reader()));
        runtime.session_journal_port = Some(
            crate::session_runtime_port::TestSessionPortAdapter::new(store.clone()),
        );
        let mut event = crate::RuntimeSessionEvent::new(
            "artifact-first-context", 0,
            crate::RuntimeSessionEventKind::EvidenceRawPersisted,
            json!({"type":"RawEvidence","evidence_id":"missing","session_id":"artifact-first-context",
                "content_hash":format!("{:064x}",1),"byte_count":5,"media_type":"text/plain",
                "artifact_selector":"artifact://missing","visibility_scope":"session:artifact-first-context"}),
            1,
        );
        event.refs.push(crate::RuntimeSessionEventRef {
            ref_type:"evidence".into(), id:"missing".into(), label:Some("tool".into()),
        });
        runtime.session_journal_port.as_ref().unwrap().append_event(&event).await.unwrap();
        let error = runtime.context_evidence_projection().await.unwrap_err();
        assert!(error.to_string().contains("artifact is unavailable"), "{error}");
    }
}

