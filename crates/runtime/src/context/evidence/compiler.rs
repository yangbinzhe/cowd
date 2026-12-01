//! Deterministic context compilation over an artifact-first evidence projection.
//! Dynamic tails are request outputs, never durable storage.

use std::collections::BTreeSet;

use harness_contract::context::ContextBudgetLeaseRef;
use harness_contract::reality::EvidenceRef;
use serde::Serialize;
use sha2::{Digest, Sha256};

use super::{
    canonical_evidence_id, omitted_evidence, validate_selected_items, EvidenceLedgerEntry,
    EvidenceLedgerProjection, EvidenceOmission, EvidenceProjectionError,
};
use crate::context_ledger::estimate_text_tokens;
use crate::context_runtime::ContextItem;

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct ContextIndexCard {
    pub card_id: String,
    pub source_id: String,
    pub source_digest: String,
    pub source_cursor: usize,
    pub evidence_ref: String,
    pub content: String,
}

impl ContextIndexCard {
    /// Build a navigation card from a real projection entry. The card cannot
    /// invent a source digest or cursor independent of the durable receipt.
    #[must_use]
    pub fn from_entry(entry: &EvidenceLedgerEntry) -> Self {
        Self {
            card_id: format!("evidence-card:{}", entry.receipt_event_id),
            source_id: canonical_evidence_id(entry),
            source_digest: entry.sha256.clone(),
            source_cursor: entry.source_cursor,
            evidence_ref: canonical_evidence_id(entry),
            content: format!(
                "{} bytes {} at {}",
                entry.bytes, entry.media_type, entry.artifact_selector
            ),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct CheckpointRef {
    pub checkpoint_id: String,
    pub summary: String,
    pub raw_refs: Vec<EvidenceRef>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct CompileInput {
    pub profile_id: String,
    pub profile_revision: u64,
    pub session_cursor: usize,
    pub evidence_projection: EvidenceLedgerProjection,
    pub index_cards: Vec<ContextIndexCard>,
    pub checkpoint_ref: Option<CheckpointRef>,
    pub stable_head: Vec<String>,
    pub selected: Vec<ContextItem>,
    pub budget_lease: ContextBudgetLeaseRef,
}

#[derive(Debug, Clone, PartialEq)]
pub struct CompiledContext {
    pub profile_id: String,
    pub profile_revision: u64,
    pub session_cursor: usize,
    pub digest: String,
    pub evidence_digest: String,
    pub stable_head: Vec<String>,
    /// Request-only rendering. Persisting this would create a second authority.
    pub dynamic_tail: Vec<String>,
    pub selected: Vec<ContextItem>,
    pub omitted: Vec<EvidenceOmission>,
    pub selected_receipt_ids: Vec<String>,
    pub budget_lease: ContextBudgetLeaseRef,
}

pub struct ContextCompiler;

impl ContextCompiler {
    pub fn compile(input: CompileInput) -> Result<CompiledContext, EvidenceProjectionError> {
        if input.profile_id.trim().is_empty() || input.profile_revision == 0 {
            return Err(invalid("profile identity is incomplete"));
        }
        if format!("session:{}", input.evidence_projection.session_id) != input.budget_lease.scope
            || input.session_cursor != input.evidence_projection.through_cursor
        {
            return Err(invalid("Session cursor or budget scope does not match evidence projection"));
        }
        if input.budget_lease.owner_id.trim().is_empty() || input.budget_lease.lease_id.trim().is_empty() {
            return Err(invalid("budget lease identity is incomplete"));
        }
        let mut ids = BTreeSet::new();
        for item in &input.selected {
            if item.id.trim().is_empty() || !ids.insert(item.id.clone()) {
                return Err(invalid("selected item ids must be nonempty and unique"));
            }
        }
        validate_selected_items(&input.evidence_projection, &input.selected)?;
        let mut cards = BTreeSet::new();
        for card in &input.index_cards {
            if card.card_id.trim().is_empty()
                || card.source_id.trim().is_empty()
                || !is_sha256(&card.source_digest)
                || card.source_cursor > input.session_cursor
                || !input.evidence_projection.entries.iter().any(|entry| {
                    entry.is_available()
                        && canonical_evidence_id(entry) == card.evidence_ref
                        && entry.source_cursor == card.source_cursor
                        && entry.sha256 == card.source_digest
                })
                || card.content.len() > 2_048
                || !cards.insert(card.card_id.clone())
            {
                return Err(invalid("invalid or ambiguous context index card"));
            }
        }
        let mut checkpoint_digest = None;
        if let Some(checkpoint) = &input.checkpoint_ref {
            if checkpoint.checkpoint_id.trim().is_empty() || checkpoint.summary.len() > 32_768 {
                return Err(invalid("checkpoint identity or bounded summary is invalid"));
            }
            super::EvidenceProjectionBuilder::validate_checkpoint_raw_refs(
                &input.evidence_projection,
                &checkpoint.checkpoint_id,
                &checkpoint.raw_refs,
            )?;
            let expected_refs = checkpoint
                .raw_refs
                .iter()
                .map(|reference| format!("tool://{}", reference.id))
                .collect::<BTreeSet<_>>();
            let checkpoint_items = input
                .selected
                .iter()
                .filter(|item| item.source_id.as_deref() == Some(checkpoint.checkpoint_id.as_str()))
                .collect::<Vec<_>>();
            if checkpoint_items.len() != 1
                || checkpoint_items[0].content != checkpoint.summary
                || checkpoint_items[0].authority != crate::context_runtime::ContextAuthority::Derived
                || checkpoint_items[0]
                    .evidence
                    .iter()
                    .cloned()
                    .collect::<BTreeSet<_>>()
                    != expected_refs
            {
                return Err(invalid("checkpoint is not selected as one receipt-backed Derived item"));
            }
            checkpoint_digest = Some(format!(
                "sha256:{:x}",
                Sha256::digest(
                    serde_json::to_vec(&(
                        &checkpoint.checkpoint_id,
                        &checkpoint.summary,
                        &checkpoint.raw_refs
                    ))
                    .map_err(|error| invalid(&error.to_string()))?,
                )
            ));
        }
        let mut selected = input.selected;
        for item in &mut selected {
            item.token_estimate = estimate_text_tokens(&item.content);
        }
        let dynamic_tokens = selected.iter().map(|item| item.token_estimate).sum::<u64>();
        let dynamic_tail = selected
            .iter()
            .map(|item| format!("{}: {}", item.id, item.content))
            .collect::<Vec<_>>();
        let fixed_tokens = input
            .stable_head
            .iter()
            .map(|text| estimate_text_tokens(text))
            .sum::<u64>();
        if fixed_tokens.saturating_add(dynamic_tokens) > input.budget_lease.remaining_tokens() {
            return Err(invalid("compiled context exceeds budget lease"));
        }
        let omitted = omitted_evidence(
            &input.evidence_projection,
            &selected,
            "not_selected_for_current_request",
        );
        let selected_receipt_ids = receipt_ids_for_selection(&selected, &input.evidence_projection);
        #[derive(Serialize)]
        struct DigestInput<'a> {
            schema: &'static str,
            profile_id: &'a str,
            profile_revision: u64,
            session_cursor: usize,
            evidence_digest: &'a str,
            index_cards: &'a [ContextIndexCard],
            checkpoint_digest: Option<&'a str>,
            stable_head: &'a [String],
            selected: &'a [ContextItem],
            omitted: &'a [EvidenceOmission],
            budget_lease: &'a ContextBudgetLeaseRef,
        }
        let digest_input = DigestInput {
            schema: "compiled-context:v1",
            profile_id: &input.profile_id,
            profile_revision: input.profile_revision,
            session_cursor: input.session_cursor,
            evidence_digest: &input.evidence_projection.digest,
            index_cards: &input.index_cards,
            checkpoint_digest: checkpoint_digest.as_deref(),
            stable_head: &input.stable_head,
            selected: &selected,
            omitted: &omitted,
            budget_lease: &input.budget_lease,
        };
        let digest = format!(
            "sha256:{:x}",
            Sha256::digest(
                serde_json::to_vec(&digest_input).map_err(|error| invalid(&error.to_string()))?,
            )
        );
        Ok(CompiledContext {
            profile_id: input.profile_id,
            profile_revision: input.profile_revision,
            session_cursor: input.session_cursor,
            digest,
            evidence_digest: input.evidence_projection.digest,
            stable_head: input.stable_head,
            dynamic_tail,
            selected,
            omitted,
            selected_receipt_ids,
            budget_lease: input.budget_lease,
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReviewerInput {
    pub claim: String,
    pub producer_artifact_refs: Vec<String>,
    pub evidence_projection: EvidenceLedgerProjection,
    pub session_cursor: usize,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct ReviewEvidenceIndex {
    pub receipt_event_id: String,
    pub evidence_ref: String,
    pub artifact_selector: String,
    pub sha256: String,
    pub bytes: u64,
    pub media_type: String,
    pub scope: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct ReviewerContext {
    pub claim: String,
    pub producer_artifact_refs: Vec<String>,
    pub evidence_index: Vec<ReviewEvidenceIndex>,
    pub evidence_digest: String,
}

/// Reviewers receive only the producer claim/refs and a minimal locator index.
/// Raw bodies remain in ArtifactStore and are fetched through reviewer-owned
/// read receipts; copying them here would falsely upgrade producer authority.
pub struct ReviewerContextBuilder;

impl ReviewerContextBuilder {
    pub fn build(input: ReviewerInput) -> Result<ReviewerContext, EvidenceProjectionError> {
        if input.claim.trim().is_empty() || input.claim.len() > 16_384 {
            return Err(invalid("reviewer claim is empty or exceeds its bounded packet"));
        }
        if input.session_cursor != input.evidence_projection.through_cursor {
            return Err(invalid("reviewer cursor does not match evidence projection"));
        }
        let mut evidence_index = Vec::new();
        for producer_ref in &input.producer_artifact_refs {
            let entry = input
                .evidence_projection
                .entries
                .iter()
                .find(|entry| {
                    entry.is_available()
                        && entry.receipt_sequence <= input.session_cursor
                        && (canonical_evidence_id(entry) == *producer_ref
                            || entry.artifact_selector == *producer_ref)
                })
                .ok_or_else(|| invalid(&format!("unknown producer artifact {producer_ref}")))?;
            evidence_index.push(minimal_index(entry));
        }
        evidence_index.sort_by(|left, right| left.receipt_event_id.cmp(&right.receipt_event_id));
        evidence_index.dedup_by(|left, right| left.receipt_event_id == right.receipt_event_id);
        Ok(ReviewerContext {
            claim: input.claim,
            producer_artifact_refs: input.producer_artifact_refs,
            evidence_index,
            evidence_digest: input.evidence_projection.digest,
        })
    }
}

fn minimal_index(entry: &EvidenceLedgerEntry) -> ReviewEvidenceIndex {
    ReviewEvidenceIndex {
        receipt_event_id: entry.receipt_event_id.clone(),
        evidence_ref: canonical_evidence_id(entry),
        artifact_selector: entry.artifact_selector.clone(),
        sha256: entry.sha256.clone(),
        bytes: entry.bytes,
        media_type: entry.media_type.clone(),
        scope: entry.scope.clone(),
    }
}

fn receipt_ids_for_selection(
    selected: &[ContextItem],
    projection: &EvidenceLedgerProjection,
) -> Vec<String> {
    projection
        .entries
        .iter()
        .filter(|entry| {
            selected.iter().any(|item| {
                item.evidence.iter().any(|evidence| {
                    canonical_evidence_id(entry) == *evidence
                        || entry.receipt_event_id == *evidence
                })
            })
        })
        .map(canonical_evidence_id)
        .collect()
}

fn invalid(reason: &str) -> EvidenceProjectionError {
    EvidenceProjectionError::InvalidReceipt {
        sequence: 0,
        reason: reason.to_string(),
    }
}

fn is_sha256(value: &str) -> bool {
    let digest = value.strip_prefix("sha256:").unwrap_or(value);
    digest.len() == 64 && digest.bytes().all(|byte| byte.is_ascii_hexdigit())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::context_runtime::{ContextAuthority, ContextSourceKind};
    use session::{SessionDomainEvent, SessionDomainRef, SessionDomainScope};
    use crate::context_evidence::EvidenceProjectionBuilder;
    use crate::context_runtime::ContextRole;
    use serde_json::json;

    fn fixture() -> (EvidenceLedgerProjection, ContextItem) {
        let mut event = SessionDomainEvent::new(
            "s1", 1, SessionDomainScope::Tool, "evidence.raw.persisted",
            json!({"type":"RawEvidence","evidence_id":"e1","session_id":"s1",
                "content_hash":format!("{:064x}",1),"byte_count":10,"media_type":"text/plain",
                "artifact_selector":"artifact-1","visibility_scope":"session:s1"}), 1,
        );
        event.event_id = "receipt-1".into();
        event.refs.push(SessionDomainRef { ref_type:"evidence".into(), id:"e1".into(), label:None });
        let artifact = harness_contract::context::ArtifactRef::durable(
            "artifact-1", format!("{:064x}", 1), 10, "text/plain", "session:s1",
        );
        let projection = EvidenceProjectionBuilder::fold(
            "s1", &[event], &[artifact], 1,
        ).unwrap();
        let mut item = ContextItem::new(
            "fact-1", ContextSourceKind::ToolTrace, ContextRole::Evidence, "bounded claim",
        );
        item.id = "fact-1".into();
        item.authority = ContextAuthority::Tool;
        item.evidence = vec!["tool://e1".into()];
        (projection, item)
    }

    fn input(projection: EvidenceLedgerProjection, item: ContextItem) -> CompileInput {
        let mut selected = item;
        if selected.source == ContextSourceKind::Conversation
            && selected.role == ContextRole::RecentTurn
        {
            selected.authority = ContextAuthority::Session;
        }
        CompileInput {
            profile_id: "profile-main".into(), profile_revision: 1, session_cursor: 1,
            evidence_projection: projection, index_cards: Vec::new(), checkpoint_ref: None,
            stable_head: vec!["system".into()], selected: vec![selected],
            budget_lease: ContextBudgetLeaseRef::new("lease", "owner", "session:s1", 1000, 1),
        }
    }

    #[test]
    fn compile_is_rebuildable_and_dynamic_tail_is_not_authoritative() {
        let (projection, item) = fixture();
        let first = ContextCompiler::compile(input(projection.clone(), item.clone())).unwrap();
        let rebuilt = ContextCompiler::compile(input(projection, item)).unwrap();
        assert_eq!(first.digest, rebuilt.digest);
        assert_eq!(first.selected_receipt_ids, vec!["tool://e1".to_string()]);
        assert_eq!(first.omitted.len(), 0);
        assert_eq!(first.dynamic_tail.len(), 1);
    }

    #[test]
    fn digest_covers_profile_cursor_body_and_omissions() {
        let (projection, item) = fixture();
        let first = ContextCompiler::compile(input(projection.clone(), item.clone())).unwrap();
        let mut changed = input(projection.clone(), item.clone());
        changed.selected[0].content = "changed claim".into();
        assert_ne!(first.digest, ContextCompiler::compile(changed).unwrap().digest);
        let mut changed = input(projection.clone(), item.clone());
        changed.profile_revision = 2;
        assert_ne!(first.digest, ContextCompiler::compile(changed).unwrap().digest);
        let mut changed = input(projection.clone(), item);
        changed.stable_head = vec!["changed system".into()];
        assert_ne!(first.digest, ContextCompiler::compile(changed).unwrap().digest);
        let omitted = ContextCompiler::compile(input(projection, ContextItem::new(
            "note", ContextSourceKind::Conversation, ContextRole::RecentTurn, "hello",
        ))).unwrap();
        assert_eq!(omitted.selected_receipt_ids.len(), 0);
        assert_eq!(omitted.omitted[0].sha256, format!("sha256:{:064x}", 1));
    }

    #[test]
    fn tool_authority_task_state_cannot_bypass_receipts() {
        let (projection, _) = fixture();
        let mut item = ContextItem::new(
            "program-checkpoint",
            ContextSourceKind::Task,
            ContextRole::TaskState,
            "program revision claim",
        );
        item.authority = ContextAuthority::Tool;
        item.evidence = vec!["program_revision:1".into()];
        assert!(ContextCompiler::compile(input(projection, item)).is_err());
    }

    #[test]
    fn missing_receipt_scope_and_budget_fail_closed() {
        let (projection, mut item) = fixture();
        item.evidence.clear();
        assert!(ContextCompiler::compile(input(projection.clone(), item)).is_err());
        let (_, item) = fixture();
        let mut wrong = input(projection.clone(), item);
        wrong.budget_lease.scope = "session:other".into();
        assert!(ContextCompiler::compile(wrong).is_err());
        let (_, item) = fixture();
        let mut wrong = input(projection, item);
        wrong.budget_lease.max_tokens = 1;
        assert!(ContextCompiler::compile(wrong).is_err());
    }

    #[test]
    fn omitted_evidence_is_explicit_and_checkpoint_refs_are_checked() {
        let (projection, _) = fixture();
        let compiled = ContextCompiler::compile(input(projection.clone(), ContextItem::new(
            "note", ContextSourceKind::Conversation, ContextRole::RecentTurn, "hello",
        ))).unwrap();
        assert_eq!(compiled.omitted.len(), 1);
        assert_eq!(compiled.omitted[0].evidence_ref, "tool://e1");
        let mut future = input(projection.clone(), ContextItem::new(
            "note", ContextSourceKind::Conversation, ContextRole::RecentTurn, "hello",
        ));
        future.session_cursor = 0;
        assert!(ContextCompiler::compile(future).is_err());
        let mut checkpoint_item = ContextItem::new(
            "checkpoint-cp", ContextSourceKind::Memory, ContextRole::TaskState, "summary",
        );
        checkpoint_item.source_id = Some("cp".into());
        checkpoint_item.authority = ContextAuthority::Derived;
        checkpoint_item.evidence = vec!["tool://e1".into()];
        let mut valid = input(projection.clone(), checkpoint_item.clone());
        valid.checkpoint_ref = Some(CheckpointRef {
            checkpoint_id:"cp".into(), summary:"summary".into(),
            raw_refs: vec![EvidenceRef::observed("tool", "e1")],
        });
        assert!(ContextCompiler::compile(valid).is_ok());
        let mut dangling = input(projection, checkpoint_item);
        dangling.checkpoint_ref = Some(CheckpointRef {
            checkpoint_id:"cp".into(), summary:"summary".into(),
            raw_refs: vec![EvidenceRef::observed("tool", "missing")],
        });
        assert!(ContextCompiler::compile(dangling).is_err());
    }

    #[test]
    fn index_cards_bind_source_digest_and_cursor_to_projection_entry() {
        let (projection, item) = fixture();
        let card = ContextIndexCard::from_entry(&projection.entries[0]);
        let mut request = input(projection.clone(), item.clone());
        request.index_cards.push(card.clone());
        assert!(ContextCompiler::compile(request).is_ok());
        for mutate in 0..3 {
            let mut request = input(projection.clone(), item.clone());
            let mut card = card.clone();
            match mutate {
                0 => card.source_digest = format!("sha256:{:064x}", 99),
                1 => card.source_cursor = 0,
                _ => card.evidence_ref = "tool://missing".into(),
            }
            request.index_cards.push(card);
            assert!(ContextCompiler::compile(request).is_err());
        }
    }

    #[test]
    fn reviewer_receives_only_artifact_locators_not_bodies() {
        let (projection, _) = fixture();
        let context = ReviewerContextBuilder::build(ReviewerInput {
            claim:"claim".into(), producer_artifact_refs:vec!["artifact-1".into()],
            evidence_projection: projection, session_cursor:1,
        }).unwrap();
        assert_eq!(context.evidence_index.len(), 1);
        let encoded = serde_json::to_string(&context).unwrap();
        assert!(!encoded.contains("bounded claim"));
        assert!(encoded.contains("artifact-1"));
        assert!(encoded.contains("sha256"));
    }
}
