//! Shadow judgment of a review against the target contract.
//!
//! v0.10.57 keeps the live gate in charge of acceptance: closing the unverified
//! bypass before the proof path can actually prove anything would turn the one
//! passing baseline into a failing one. So this module answers a narrower
//! question - *what would the target contract say about this review?* - and
//! records the answer durably for every applied review. v0.10.58 closes the
//! bypass only after this data shows the new judgment is safe.
//!
//! Target semantics: a review is accepted only when it carries a verified
//! proof, that proof read at least one result, and independence holds. Anything
//! else is a typed refusal; "cannot prove" has exactly one outcome.

use std::sync::Arc;

pub(crate) const SHADOW_EVENT_KIND: &str = "agentic.review_verdict_shadowed";

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Verdict {
    pub(crate) would_accept: bool,
    pub(crate) refusal: Option<&'static str>,
}

fn refuse(code: &'static str) -> Verdict {
    Verdict { would_accept: false, refusal: Some(code) }
}

/// Judge a review the way the target contract will.
///
/// The inputs are the facts the live gate already resolved; this function adds
/// no IO so it can be called on the decision path and in unit tests alike.
pub(crate) fn judge(
    has_proof: bool,
    unverified_reason: Option<&str>,
    reads: usize,
    independence_required: bool,
    reviewer_execution_id: &str,
    producer_execution_ids: &[String],
) -> Verdict {
    if !has_proof {
        return refuse("proof_missing");
    }
    if unverified_reason.is_some() {
        return refuse("unverified_proof");
    }
    if reads == 0 {
        return refuse("no_evidence_reads");
    }
    if independence_required {
        if reviewer_execution_id.is_empty() {
            return refuse("reviewer_execution_missing");
        }
        if producer_execution_ids
            .iter()
            .any(|producer| producer == reviewer_execution_id)
        {
            return refuse("reviewer_is_producer");
        }
    }
    Verdict { would_accept: true, refusal: None }
}

/// Record the shadow verdict durably, once per applied review.
///
/// A failure here must never change the live decision, so callers log it and
/// continue. The stream is per Program so a run's shadow data is one range.
pub(crate) fn record(
    store: &Arc<crate::RuntimeEventStore>,
    program_id: &str,
    action_id: &str,
    verdict: &Verdict,
    unverified_reason: Option<&str>,
    reads: usize,
) -> Result<(), String> {
    let stream_id = format!("review-shadow:{program_id}");
    let revision = store.stream_revision(&stream_id).map_err(|error| error.to_string())?;
    let request = crate::AppendTransactionRequest {
        transaction_id: format!("review-shadow:{action_id}"),
        expected_streams: vec![crate::ExpectedStreamRevision {
            stream_id: stream_id.clone(),
            expected_revision: revision,
        }],
        events: vec![crate::RuntimeTransactionEventInput {
            event: crate::RuntimeEventInput {
                stream_id,
                scope: crate::RuntimeEventScope::Program,
                kind: SHADOW_EVENT_KIND.to_string(),
                status: Some(if verdict.would_accept { "accept" } else { "refuse" }.to_string()),
                actor: Some(action_id.to_string()),
                refs: Vec::new(),
                payload: serde_json::json!({
                    "program_id": program_id,
                    "action_id": action_id,
                    "would_accept": verdict.would_accept,
                    "refusal": verdict.refusal,
                    "unverified_reason": unverified_reason,
                    "reads": reads,
                }),
            },
            idempotency_key: Some(format!("review-shadow:{action_id}")),
            schema_version: 1,
        }],
    };
    store.append_transaction(request).map_err(|error| error.to_string())?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_missing_proof_is_refused() {
        let verdict = judge(false, None, 0, true, "rev", &[]);
        assert_eq!(verdict.refusal, Some("proof_missing"));
    }

    #[test]
    fn an_unverified_proof_is_refused_even_with_reads() {
        let verdict = judge(true, Some("source moved"), 3, false, "rev", &[]);
        assert_eq!(verdict.refusal, Some("unverified_proof"));
    }

    #[test]
    fn a_proof_that_read_nothing_is_refused() {
        let verdict = judge(true, None, 0, false, "rev", &[]);
        assert_eq!(verdict.refusal, Some("no_evidence_reads"));
    }

    #[test]
    fn the_reviewer_cannot_be_one_of_the_producers() {
        let verdict = judge(true, None, 2, true, "rev", &["prod".to_string(), "rev".to_string()]);
        assert_eq!(verdict.refusal, Some("reviewer_is_producer"));
    }

    #[test]
    fn a_verified_read_with_a_distinct_reviewer_is_accepted() {
        let verdict = judge(true, None, 2, true, "rev", &["prod".to_string()]);
        assert!(verdict.would_accept);
        assert_eq!(verdict.refusal, None);
    }
}