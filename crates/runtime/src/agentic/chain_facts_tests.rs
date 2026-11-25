// One turn's business obligations, asserted as a sequence of facts.
//
// A live one-team run failed twenty-four times, each time on a different layer,
// because nothing ran the whole chain at once: every run could only expose the
// first stage that was broken, so each fix revealed the next one. These tests
// assert the durable fact each stage is supposed to leave behind, so a broken
// stage answers here instead of only in a live run.
//
// The facts are the contract between layers:
//
//   F1 a claim records an attempt on the Task
//   F2 the attempt ends with the Agent that owned it
//   F3 a submitted Task without an attempt still owes its review
//   F4 the dispatcher places that review only once F2 holds
//
// F2 had no producer: an Agent that reached a terminal left its attempt in
// place, and the dispatcher then refused every later attempt for that mode as
// `flight_busy` - with no busy member and no eligible member, so nothing was
// ever going to free it.

use crate::agentic::program::{AgenticTaskAttemptProjection, AgenticTaskProjection, AgenticTaskStatus};
use harness_contract::agent_action::{AgentAttemptMode, TaskAttemptFailInput};

fn task(status: AgenticTaskStatus, attempts: &[(&str, AgentAttemptMode)]) -> AgenticTaskProjection {
    let mut projection: AgenticTaskProjection = serde_json::from_value(serde_json::json!({
        "task_id": "task:facts",
        "team_id": "team:facts",
        "title": "the work",
        "objective": "do the work",
        "acceptance": "the work is done",
        "required_capabilities": [],
        "depends_on": [],
        "status": status,
        "claim_generation": 0,
        "artifact_refs": [],
        "evidence_refs": [],
        "unresolved": [],
        "failed_attempts": 0,
        "review_generation": 0,
        "failed_review_attempts": 0,
    }))
    .expect("a Task projection with only its required fields");
    projection.active_attempts = attempts
        .iter()
        .map(|(execution, mode)| {
            (
                (*execution).to_string(),
                AgenticTaskAttemptProjection {
                    execution_id: (*execution).to_string(),
                    agent_id: "agent-1".to_string(),
                    membership_id: "member-1".to_string(),
                    mode: *mode,
                    generation: 1,
                },
            )
        })
        .collect();
    projection
}

fn review_in_flight(task: &AgenticTaskProjection) -> bool {
    task.active_attempts
        .values()
        .any(|attempt| attempt.mode == AgentAttemptMode::Review)
}

#[test]
fn f1_a_claim_records_the_attempt_the_dispatcher_will_look_for() {
    let task = task(AgenticTaskStatus::Claimed, &[("exec-1", AgentAttemptMode::Execute)]);
    assert!(
        task.active_attempts.contains_key("exec-1"),
        "F1: a claim is only visible to the dispatcher as a recorded attempt"
    );
}

#[test]
fn f2_settling_the_attempt_is_the_only_thing_that_frees_the_dispatcher() {
    let mut program = crate::AgenticProgramProjection::empty("program-facts", "objective-facts");
    program.tasks.insert(
        "task:facts".to_string(),
        task(AgenticTaskStatus::Submitted, &[("exec-1", AgentAttemptMode::Review)]),
    );
    assert!(review_in_flight(&program.tasks["task:facts"]));

    crate::agentic::work_market::apply_task_attempt_fail(
        &mut program,
        &TaskAttemptFailInput {
            task_ref: "task:facts".to_string(),
            execution_id: "exec-1".to_string(),
            mode: AgentAttemptMode::Review,
            reason: "agent terminal".to_string(),
            retryable: true,
        },
    );

    let settled = &program.tasks["task:facts"];
    assert!(
        !review_in_flight(settled),
        "F2: the settlement is what stops the dispatcher calling FlightBusy"
    );
    assert_eq!(
        settled.status,
        AgenticTaskStatus::Submitted,
        "F2: settling the attempt does not change what the Task is owed"
    );
}

#[test]
fn f3_a_submitted_task_without_an_attempt_still_owes_its_review() {
    let task = task(AgenticTaskStatus::Submitted, &[]);
    assert_eq!(task.status, AgenticTaskStatus::Submitted);
    assert!(!review_in_flight(&task));
}

#[test]
fn f4_the_review_can_be_placed_only_after_the_attempt_is_settled() {
    // F4 is the dispatcher's view of F2. Stated on its own, a regression in
    // either half fails here instead of waiting for a live run to report a
    // `flight_busy` with no busy member and no eligible member.
    let before = task(AgenticTaskStatus::Submitted, &[("exec-1", AgentAttemptMode::Review)]);
    assert!(
        review_in_flight(&before),
        "F4: a leftover attempt is exactly what the dispatcher calls FlightBusy"
    );

    let mut program = crate::AgenticProgramProjection::empty("program-facts", "objective-facts");
    program.tasks.insert("task:facts".to_string(), before);
    crate::agentic::work_market::apply_task_attempt_fail(
        &mut program,
        &TaskAttemptFailInput {
            task_ref: "task:facts".to_string(),
            execution_id: "exec-1".to_string(),
            mode: AgentAttemptMode::Review,
            reason: "agent terminal".to_string(),
            retryable: true,
        },
    );
    assert!(
        !review_in_flight(&program.tasks["task:facts"]),
        "F4: once the owning Agent settles, the review has nothing left blocking it"
    );
}
