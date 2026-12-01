//! Conversion from runtime receipts to stable audit projections.

use harness_contract::context::{EvidenceAccessRef, EvidenceAuditProjection};

use super::ModelReceipt;

#[must_use]
pub fn audit_projection(
    receipt: &ModelReceipt,
    access: Option<&EvidenceAccessRef>,
) -> EvidenceAuditProjection {
    let durable_access = access.filter(|candidate| {
        candidate.is_durable() && candidate.evidence_ref == receipt.evidence_ref
    });
    EvidenceAuditProjection {
        evidence_ref: receipt.evidence_ref.clone(),
        content_kind: receipt.content_kind,
        raw_tokens: receipt.raw_tokens,
        receipt_tokens: receipt.receipt_tokens,
        omitted_tokens: receipt.omitted_tokens,
        raw_available: durable_access.is_some(),
        access: durable_access.cloned(),
    }
}

use std::collections::BTreeMap;

use harness_contract::context::ArtifactRef;
use harness_contract::reality::EvidenceRef;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::context_runtime::{ContextAuthority, ContextItem, ContextRole};

/// The Session domain event is the durable receipt authority. This fold never
/// reads an evidence ledger, checkpoint body, or rendered request.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EvidenceLedgerProjection {
    pub session_id: String,
    pub through_cursor: usize,
    pub entries: Vec<EvidenceLedgerEntry>,
    pub digest: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct EvidenceLedgerEntry {
    pub receipt_event_id: String,
    pub receipt_sequence: usize,
    pub evidence_ref: EvidenceRef,
    pub artifact_selector: String,
    pub sha256: String,
    pub bytes: u64,
    pub media_type: String,
    pub scope: String,
    pub authority: ContextAuthority,
    pub availability: EvidenceAvailability,
    pub source_cursor: usize,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum EvidenceAvailability {
    Available,
    MissingArtifact,
    HashMismatch,
    ScopeMismatch,
}

impl EvidenceLedgerEntry {
    #[must_use]
    pub fn artifact_ref(&self) -> ArtifactRef {
        ArtifactRef::durable(
            self.artifact_selector.clone(),
            self.sha256.clone(),
            self.bytes,
            self.media_type.clone(),
            self.scope.clone(),
        )
    }

    #[must_use]
    pub fn is_available(&self) -> bool {
        self.availability == EvidenceAvailability::Available
    }
}

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum EvidenceProjectionError {
    #[error("invalid evidence receipt at sequence {sequence}: {reason}")]
    InvalidReceipt { sequence: usize, reason: String },
    #[error("receipt for evidence {0} has no matching artifact")]
    MissingArtifact(String),
    #[error("artifact hash mismatch for evidence {0}")]
    HashMismatch(String),
    #[error("artifact scope mismatch for evidence {0}")]
    ScopeMismatch(String),
    #[error("checkpoint {0} has dangling raw_ref {1}")]
    DanglingCheckpointRef(String, String),
}

/// Pure, read-only artifact-first projection. Rebuilding it is the only way
/// to obtain evidence authority; there is deliberately no persist/delete API.
pub struct EvidenceProjectionBuilder;

impl EvidenceProjectionBuilder {
    pub fn fold(
        session_id: &str,
        session_events: &[session::SessionDomainEvent],
        artifact_metadata: &[ArtifactRef],
        through_cursor: usize,
    ) -> Result<EvidenceLedgerProjection, EvidenceProjectionError> {
        let mut receipts = BTreeMap::<String, EvidenceLedgerEntry>::new();
        let mut artifacts = BTreeMap::<String, &ArtifactRef>::new();
        for artifact in artifact_metadata {
            if artifacts
                .insert(artifact.selector.clone(), artifact)
                .is_some()
            {
                return Err(EvidenceProjectionError::InvalidReceipt {
                    sequence: 0,
                    reason: format!("duplicate artifact selector {}", artifact.selector),
                });
            }
        }
        for event in session_events
            .iter()
            .filter(|event| event.session_id == session_id && event.sequence <= through_cursor)
        {
            if event.kind != "evidence.raw.persisted" {
                continue;
            }
            if event.scope != session::SessionDomainScope::Tool {
                return Err(EvidenceProjectionError::InvalidReceipt {
                    sequence: event.sequence,
                    reason: "receipt is outside Tool scope".to_string(),
                });
            }
            let payload = &event.payload;
            if payload.get("type").and_then(serde_json::Value::as_str) != Some("RawEvidence")
                || payload
                    .get("session_id")
                    .and_then(serde_json::Value::as_str)
                    != Some(session_id)
            {
                return Err(EvidenceProjectionError::InvalidReceipt {
                    sequence: event.sequence,
                    reason: "not a RawEvidence receipt for this Session".to_string(),
                });
            }
            let evidence_id = payload
                .get("evidence_id")
                .and_then(serde_json::Value::as_str)
                .filter(|value| !value.is_empty())
                .ok_or_else(|| EvidenceProjectionError::InvalidReceipt {
                    sequence: event.sequence,
                    reason: "missing evidence_id".to_string(),
                })?;
            if !event
                .refs
                .iter()
                .any(|reference| reference.ref_type == "evidence" && reference.id == evidence_id)
            {
                return Err(EvidenceProjectionError::InvalidReceipt {
                    sequence: event.sequence,
                    reason: "event ref does not bind evidence_id".to_string(),
                });
            }
            let access = super::raw::access_from_persisted_payload(evidence_id, payload)
                .ok_or_else(|| EvidenceProjectionError::InvalidReceipt {
                    sequence: event.sequence,
                    reason: "incomplete durable access receipt".to_string(),
                })?;
            if !access.is_durable() || access.visibility_scope != format!("session:{session_id}") {
                return Err(EvidenceProjectionError::InvalidReceipt {
                    sequence: event.sequence,
                    reason: "receipt is not Session-scoped durable evidence".to_string(),
                });
            }
            if !is_sha256(&access.sha256) || access.retrieval_selector.is_empty() {
                return Err(EvidenceProjectionError::InvalidReceipt {
                    sequence: event.sequence,
                    reason: "invalid hash or artifact selector".to_string(),
                });
            }
            let entry = EvidenceLedgerEntry {
                receipt_event_id: event.event_id.clone(),
                receipt_sequence: event.sequence,
                evidence_ref: access.evidence_ref,
                artifact_selector: access.retrieval_selector,
                sha256: canonical_sha256(&access.sha256),
                bytes: access.bytes,
                media_type: access.media_type,
                scope: access.visibility_scope,
                authority: ContextAuthority::Tool,
                availability: EvidenceAvailability::Available,
                source_cursor: event.sequence,
            };
            let artifact = artifacts
                .get(&entry.artifact_selector)
                .copied()
                .ok_or_else(|| {
                    EvidenceProjectionError::MissingArtifact(entry.evidence_ref.id().to_string())
                })?;
            if canonical_sha256(&artifact.sha256) != entry.sha256 || artifact.bytes != entry.bytes {
                return Err(EvidenceProjectionError::HashMismatch(
                    entry.evidence_ref.id().to_string(),
                ));
            } else if artifact.visibility_scope != entry.scope {
                return Err(EvidenceProjectionError::ScopeMismatch(
                    entry.evidence_ref.id().to_string(),
                ));
            } else if artifact.media_type != entry.media_type {
                return Err(EvidenceProjectionError::InvalidReceipt {
                    sequence: event.sequence,
                    reason: format!("artifact media type mismatch for {evidence_id}"),
                });
            }
            if let Some(previous) = receipts.get(evidence_id) {
                if previous != &entry {
                    return Err(EvidenceProjectionError::InvalidReceipt {
                        sequence: event.sequence,
                        reason: format!("conflicting receipts for {evidence_id}"),
                    });
                }
                continue;
            }
            receipts.insert(evidence_id.to_string(), entry);
        }
        let mut entries: Vec<_> = receipts.into_values().collect();
        entries.sort_by(|left, right| {
            left.receipt_sequence
                .cmp(&right.receipt_sequence)
                .then(left.evidence_ref.id().cmp(right.evidence_ref.id()))
        });
        let digest = projection_digest(session_id, through_cursor, &entries)?;
        Ok(EvidenceLedgerProjection {
            session_id: session_id.to_string(),
            through_cursor,
            entries,
            digest,
        })
    }

    /// Every checkpoint raw_ref must resolve to an available receipt within the
    /// projection cursor. A summary or checkpoint id is never an evidence body.
    pub fn validate_checkpoint_raw_refs(
        projection: &EvidenceLedgerProjection,
        checkpoint_id: &str,
        raw_refs: &[EvidenceRef],
    ) -> Result<(), EvidenceProjectionError> {
        for reference in raw_refs {
            let entry = projection.entries.iter().find(|entry| {
                entry.evidence_ref.ref_type == reference.ref_type
                    && entry.evidence_ref.id == reference.id
                    && entry.receipt_sequence <= projection.through_cursor
            });
            match entry {
                Some(entry) if entry.is_available() => {}
                Some(_) => {
                    return Err(EvidenceProjectionError::InvalidReceipt {
                        sequence: projection.through_cursor,
                        reason: format!("checkpoint evidence {} is unavailable", reference.id),
                    });
                }
                None => {
                    return Err(EvidenceProjectionError::DanglingCheckpointRef(
                        checkpoint_id.to_string(),
                        reference.id.clone(),
                    ));
                }
            }
        }
        Ok(())
    }
}

#[must_use]
pub fn canonical_evidence_id(entry: &EvidenceLedgerEntry) -> String {
    format!("tool://{}", entry.evidence_ref.id)
}

/// Whether a model-visible item is a Tool fact and therefore owes durable
/// receipt references. Derived non-tool content instead owes source refs.
#[must_use]
pub fn requires_durable_receipt(item: &ContextItem) -> bool {
    item.authority == ContextAuthority::Tool || item.role == ContextRole::ToolSummary
}

/// Select only receipt-backed model-visible facts. Non-evidence instructions
/// remain legal, but an Evidence/ToolSummary item or Derived assertion must name
/// receipts; arbitrary prose cannot acquire Tool authority by omission.
pub fn validate_selected_items(
    projection: &EvidenceLedgerProjection,
    selected: &[ContextItem],
) -> Result<(), EvidenceProjectionError> {
    for item in selected {
        if !requires_durable_receipt(item) {
            if item.authority == ContextAuthority::Derived && item.evidence.is_empty() {
                return Err(EvidenceProjectionError::InvalidReceipt {
                    sequence: projection.through_cursor,
                    reason: format!("selected Derived item {} has no source refs", item.id),
                });
            }
            continue;
        }
        if item.evidence.is_empty() {
            return Err(EvidenceProjectionError::InvalidReceipt {
                sequence: projection.through_cursor,
                reason: format!("selected item {} has no durable receipt", item.id),
            });
        }
        for evidence in &item.evidence {
            if !projection.entries.iter().any(|entry| {
                entry.is_available()
                    && entry.receipt_sequence <= projection.through_cursor
                    && (canonical_evidence_id(entry) == *evidence
                        || entry.receipt_event_id == *evidence)
            }) {
                return Err(EvidenceProjectionError::InvalidReceipt {
                    sequence: projection.through_cursor,
                    reason: format!("selected item {} cites unknown receipt {evidence}", item.id),
                });
            }
        }
    }
    Ok(())
}

#[must_use]
pub fn omitted_evidence(
    projection: &EvidenceLedgerProjection,
    selected: &[ContextItem],
    reason: &str,
) -> Vec<EvidenceOmission> {
    projection
        .entries
        .iter()
        .filter(|entry| {
            !selected.iter().any(|item| {
                item.evidence.iter().any(|evidence| {
                    canonical_evidence_id(entry) == *evidence
                        || entry.receipt_event_id == *evidence
                })
            })
        })
        .map(|entry| EvidenceOmission {
            receipt_event_id: entry.receipt_event_id.clone(),
            evidence_ref: canonical_evidence_id(entry),
            source_cursor: entry.source_cursor,
            sha256: entry.sha256.clone(),
            reason: reason.to_string(),
        })
        .collect()
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct EvidenceOmission {
    pub receipt_event_id: String,
    pub evidence_ref: String,
    pub source_cursor: usize,
    pub sha256: String,
    pub reason: String,
}

#[must_use]
pub fn projection_digest(
    session_id: &str,
    through_cursor: usize,
    entries: &[EvidenceLedgerEntry],
) -> Result<String, EvidenceProjectionError> {
    #[derive(Serialize)]
    struct DigestInput<'a> {
        schema: &'static str,
        session_id: &'a str,
        through_cursor: usize,
        entries: &'a [EvidenceLedgerEntry],
    }
    let input = DigestInput {
        schema: "evidence-ledger-projection:v1",
        session_id,
        through_cursor,
        entries,
    };
    Ok(format!(
        "sha256:{:x}",
        Sha256::digest(serde_json::to_vec(&input).map_err(|error| {
            EvidenceProjectionError::InvalidReceipt {
                sequence: through_cursor,
                reason: error.to_string(),
            }
        })?)
    ))
}

fn is_sha256(value: &str) -> bool {
    let digest = value.strip_prefix("sha256:").unwrap_or(value);
    digest.len() == 64 && digest.bytes().all(|byte| byte.is_ascii_hexdigit())
}

fn canonical_sha256(value: &str) -> String {
    format!("sha256:{}", value.strip_prefix("sha256:").unwrap_or(value))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    use session::{SessionDomainEvent, SessionDomainScope};

    fn receipt(sequence: usize, id: &str) -> SessionDomainEvent {
        let mut event = SessionDomainEvent::new(
            "s1",
            sequence,
            SessionDomainScope::Tool,
            "evidence.raw.persisted",
            json!({
                "type": "RawEvidence", "evidence_id": id, "session_id": "s1",
                "content_hash": format!("{:064x}", sequence),
                "byte_count": 5, "media_type": "text/plain",
                "artifact_selector": format!("artifact-{sequence}"),
                "visibility_scope": "session:s1"
            }),
            sequence as u64,
        );
        event.event_id = format!("receipt-{sequence}");
        event.refs.push(session::SessionDomainRef {
            ref_type: "evidence".into(),
            id: id.into(),
            label: Some("tool".into()),
        });
        event
    }

    fn artifact(sequence: usize) -> ArtifactRef {
        ArtifactRef::durable(
            format!("artifact-{sequence}"),
            format!("{sequence:064x}"),
            5,
            "text/plain",
            "session:s1",
        )
    }

    #[test]
    fn projection_rebuild_has_identical_digest() {
        let events = vec![receipt(2, "e2"), receipt(1, "e1")];
        let artifacts = vec![artifact(2), artifact(1)];
        let first = EvidenceProjectionBuilder::fold("s1", &events, &artifacts, 2).unwrap();
        let rebuilt =
            EvidenceProjectionBuilder::fold("s1", &events, &[artifact(2), artifact(1)], 2).unwrap();
        assert_eq!(first.digest, rebuilt.digest);
        assert_eq!(first.entries[0].receipt_event_id, "receipt-1");
        assert!(first.entries.iter().all(EvidenceLedgerEntry::is_available));
    }

    #[test]
    fn projection_ignores_future_events_but_requires_their_artifacts_not_at_all() {
        let events = vec![receipt(1, "e1"), receipt(2, "future")];
        let projection = EvidenceProjectionBuilder::fold("s1", &events, &[artifact(1)], 1).unwrap();
        assert_eq!(projection.entries.len(), 1);
    }

    #[test]
    fn missing_artifact_hash_and_scope_fail_closed() {
        assert!(matches!(
            EvidenceProjectionBuilder::fold("s1", &[receipt(1, "e1")], &[], 1),
            Err(EvidenceProjectionError::MissingArtifact(_))
        ));
        let mut bad = artifact(1);
        bad.sha256 = format!("{:064x}", 99);
        let result = EvidenceProjectionBuilder::fold("s1", &[receipt(1, "e1")], &[bad], 1);
        assert!(matches!(result, Err(EvidenceProjectionError::HashMismatch(_))), "{result:?}");
        let mut bad = artifact(1);
        bad.visibility_scope = "session:other".into();
        assert!(matches!(
            EvidenceProjectionBuilder::fold("s1", &[receipt(1, "e1")], &[bad], 1),
            Err(EvidenceProjectionError::ScopeMismatch(_))
        ));
    }

    #[test]
    fn receipt_must_bind_evidence_ref_and_scope() {
        let mut event = receipt(1, "e1");
        event.refs.clear();
        assert!(EvidenceProjectionBuilder::fold("s1", &[event], &[artifact(1)], 1).is_err());
        let mut event = receipt(1, "e1");
        event.payload["session_id"] = json!("other");
        assert!(EvidenceProjectionBuilder::fold("s1", &[event], &[artifact(1)], 1).is_err());
    }

    #[test]
    fn checkpoint_dangling_raw_ref_fails_closed() {
        let events = vec![receipt(1, "e1")];
        let projection = EvidenceProjectionBuilder::fold("s1", &events, &[artifact(1)], 1).unwrap();
        assert!(EvidenceProjectionBuilder::validate_checkpoint_raw_refs(
            &projection,
            "cp",
            &[EvidenceRef::observed("tool", "e1")]
        )
        .is_ok());
        assert!(matches!(
            EvidenceProjectionBuilder::validate_checkpoint_raw_refs(
                &projection,
                "cp",
                &[EvidenceRef::observed("tool", "missing")]
            ),
            Err(EvidenceProjectionError::DanglingCheckpointRef(_, _))
        ));
    }
}
