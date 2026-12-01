//! tier-b (cross-layer review B items): the carrier submit refusal (X3) and
//! the carrier closeout / submission texts (X4) have one source each.
use super::*;
use harness_contract::agent_action::TaskPurpose;

const WAITING: &str = "objective_completion_gap:original_intent_review_required:user_intent";

fn task(purpose: TaskPurpose) -> crate::AgenticTaskProjection {
    serde_json::from_value(serde_json::json!({
        "task_id": "task:1",
        "team_id": "team:1",
        "title": "exploration",
        "objective": "decide",
        "acceptance": "decide",
        "required_capabilities": [],
        "depends_on": [],
        "purpose": purpose,
        "status": "claimed",
        "claimant": "agent:a",
        "claim_generation": 1,
        "claim_execution_id": "exec-a",
        "claimed_at_ms": null,
        "lease_expires_at_ms": null,
        "evidence_refs": [],
        "artifact_refs": [],
        "unresolved": [],
        "review_reason": null,
        "reviewed_by": null,
        "failed_attempts": 0,
        "review_generation": 0,
        "failed_review_attempts": 0,
        "superseded_by": null
    }))
    .expect("task projection")
}

/// X3: only the true carrier is review-only. An exploration Task with a
/// deliverable submits it normally - while the Goal waits and otherwise.
#[test]
fn only_a_true_review_carrier_refuses_task_submit() {
    let carrier = task(TaskPurpose::Exploration);
    let refusal = review_carrier_submit_refusal(Some(&carrier), Some(WAITING))
        .expect("the carrier is review-only while the Goal waits on its review");
    assert!(refusal.contains(REVIEW_CARRIER_SUBMISSION_RULE));
    assert!(refusal.contains(REVIEW_CARRIER_DUTY));
    assert!(refusal.contains("task_review"));
    // Same exploration Task, Goal not waiting on the review: ordinary work.
    assert!(review_carrier_submit_refusal(Some(&carrier), None).is_none());
    assert!(review_carrier_submit_refusal(Some(&carrier), Some("criterion_unsatisfied:user_intent")).is_none());
    // Delivery work is never refused by this guard.
    let delivery = task(TaskPurpose::Delivery);
    assert!(review_carrier_submit_refusal(Some(&delivery), Some(WAITING)).is_none());
    assert!(review_carrier_submit_refusal(None, Some(WAITING)).is_none());
}

#[test]
fn carrier_marker_survives_a_missing_goal_wait_reason() {
    let mut carrier = task(TaskPurpose::Exploration);
    carrier.acceptance_checks.push(REVIEW_CARRIER_ACCEPTANCE_CHECK.to_string());
    assert!(is_review_carrier(&carrier, None), "the durable acceptance marker identifies the carrier");
    assert!(!is_review_carrier(&task(TaskPurpose::Exploration), None), "ordinary exploration is not a carrier");
    assert!(!is_review_carrier(&task(TaskPurpose::Delivery), None), "delivery work is never a carrier");
}
/// X3: the closeout contract tells the claimant the same rule the refusal
/// enforces - both are built from the same text, so they cannot disagree.
#[test]
fn exploration_closeout_carries_the_same_submission_rule_as_the_refusal() {
    assert!(EXPLORATION_CLOSEOUT_CONTRACT.contains(REVIEW_CARRIER_SUBMISSION_RULE));
    assert!(EXPLORATION_CLOSEOUT_CONTRACT.contains(REVIEW_CARRIER_CLOSEOUT));
}

/// X4: no instruction tells the root or the reviewer to withdraw or release an
/// accepted carrier; the one closeout text says the accept closes it.
#[test]
fn carrier_closeout_is_one_text_and_names_the_refusals() {
    assert!(REVIEW_CARRIER_CLOSEOUT.contains("task_not_withdrawable"));
    assert!(REVIEW_CARRIER_CLOSEOUT.contains("task_not_claimed"));
    assert!(objective_review_scope_discipline().contains(REVIEW_CARRIER_CLOSEOUT));
    let stale = ["withdraw or release the review Task", "retire the exploration execution"];
    let scope = objective_review_scope_discipline();
    for text in [EXPLORATION_CLOSEOUT_CONTRACT, scope.as_str()] {
        for phrase in stale {
            assert!(!text.contains(phrase), "stale wording {phrase:?} in: {text}");
        }
    }
}

/// Every production site that instructs on the carrier's retirement references
/// the one closeout constant instead of re-wording it.
#[test]
fn production_sites_reference_the_carrier_closeout() {
    let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("src");
    for path in ["conversation/host.rs", "execution_core/goal/assessment.rs"] {
        let text = std::fs::read_to_string(root.join(path)).unwrap();
        assert!(text.contains("REVIEW_CARRIER_CLOSEOUT"), "{path} must reference REVIEW_CARRIER_CLOSEOUT");
    }
}

/// X8 / duplicate: the frozen refusal and the delivery-complete refusal
/// reference the route constant instead of re-wording it.
#[test]
fn frozen_message_and_route_share_one_source() {
    assert!(review_pending_results_frozen_message().contains(REVIEW_CARRIER_ROUTE));
    assert!(review_pending_results_frozen_message().contains(ORIGINAL_INTENT_REVIEW_REQUIRED));
}
