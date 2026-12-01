use super::*;

#[test]
fn root_delivery_contract_discovers_publication_without_inventing_a_selector() {
    assert!(ARTIFACT_CONTENT_REF_CONTRACT.contains("tool_search"));
    assert!(ARTIFACT_CONTENT_REF_CONTRACT.contains("returned"));
    assert!(ARTIFACT_CONTENT_REF_CONTRACT.contains("file hash is not an artifact selector"));
    assert!(ARTIFACT_CONTENT_REF_CONTRACT.contains("message://current"));
    assert!(ARTIFACT_CONTENT_REF_CONTRACT.contains("does not require creating a Task report"));
}

#[test]
fn review_only_execution_keeps_existing_review_and_retirement_actions() {
    use harness_contract::agent_action::*;
    let actions = worker_closeout_action_ids("execute", TaskPurpose::Exploration);
    for required in [
        TASK_REVIEW_TOOL_ID,
        MESSAGE_PUBLISH_TOOL_ID,
        TASK_WITHDRAW_TOOL_ID,
        TASK_SUBMIT_TOOL_ID,
    ] {
        assert!(actions.contains(&required));
    }
    assert!(!actions.contains(&OBJECTIVE_REVIEW_TOOL_ID));
    assert!(objective_review_scope_discipline().contains("distinct"));
    assert!(objective_review_scope_discipline().contains("purpose=exploration"));
    assert!(objective_review_scope_discipline().contains("not redo"));
}

/// The review instruction has one source: the scope discipline is composed
/// from the two carrier constants, and the constants never contradict each
/// other (the reviewer never calls objective_review; the root never does).
#[test]
fn review_carrier_constants_are_the_single_source() {
    assert!(objective_review_scope_discipline().contains(REVIEW_CARRIER_ROUTE));
    assert!(objective_review_scope_discipline().contains(REVIEW_CARRIER_DUTY));
    for text in [REVIEW_CARRIER_ROUTE, REVIEW_CARRIER_DUTY] {
        assert!(text.contains("task_review"));
        assert!(text.contains("runtime converts"));
    }
    assert!(REVIEW_CARRIER_ROUTE.contains("purpose=exploration"));
    assert!(REVIEW_CARRIER_ROUTE.contains("task_publish"));
    assert!(REVIEW_CARRIER_DUTY.contains("review carrier"));
    assert!(REVIEW_CARRIER_DUTY.contains("never yours to invoke"));
    assert!(REVIEW_CARRIER_ROUTE.contains("cannot be called by the root"));
    assert!(REVIEW_CARRIER_ROUTE.contains("Publish or extend"));
}

/// Every layer that instructs the root or a carrier claimant must reference
/// the constants instead of re-wording the route (a re-worded copy is how the
/// old direct-review contradiction spread in the first place).
#[test]
fn production_sites_reference_the_carrier_constants() {
    let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("src");
    let mut references = 0usize;
    let mut stale = Vec::new();
    for path in ["agentic/work_market.rs", "conversation/host.rs", "conversation/host_backend.rs",
                 "conversation/host_presentation.rs", "agentic/action_service.rs",
                 "execution_core/goal/assessment.rs", "infrastructure/capability_manifest.rs"] {
        let text = std::fs::read_to_string(root.join(path)).unwrap();
        references += text.matches("REVIEW_CARRIER_DUTY").count()
            + text.matches("REVIEW_CARRIER_ROUTE").count();
        // Phrases are joined so this file does not itself carry the stale wording.
        let phrases: [&[&str]; 4] = [&["call", "objective_review"], &["call", "the", "objective_review", "tool"],
                       &["submit", "objective_review"], &["then", "objective_review"]];
        for words in phrases {
            let phrase = words.join(" ");
            if text.contains(&phrase) {
                stale.push(format!("{path}: {phrase}"));
            }
        }
    }
    assert!(references >= 6, "only {references} constant references");
    assert!(stale.is_empty(), "re-worded review route left at {stale:?}");
}
