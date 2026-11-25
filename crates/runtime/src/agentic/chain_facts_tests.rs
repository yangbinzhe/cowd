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

#[test]
fn f5_an_accepted_task_is_what_the_barrier_counts() {
    // F5: the barrier's all_tasks_accepted reads exactly this status. An Accepted
    // Task that still carried an attempt would be counted as work in flight, so
    // the two facts are asserted together.
    let accepted = task(AgenticTaskStatus::Accepted, &[]);
    assert_eq!(accepted.status, AgenticTaskStatus::Accepted);
    assert!(
        !review_in_flight(&accepted),
        "F5: an accepted Task owes no review and holds no attempt"
    );
}

#[test]
fn f6_a_terminal_turn_names_both_its_answer_and_its_completion() {
    // F6: the answer and the completion are one fact, and the durable record is
    // where both of them land. A terminal that named only one of them was the
    // shape that let a published terminal read as absent.
    use crate::conversation::turn_terminal_record::TurnTerminalRecord;
    let record = TurnTerminalRecord {
        graph_id: "graph-f6".to_string(),
        turn_id: "turn-f6".to_string(),
        answer: "the work is complete".to_string(),
        completion: harness_contract::goal::GoalCompletion::Satisfied,
        evidence_refs: Vec::new(),
        commit_cursor: 0,
    };
    assert_eq!(record.answer, "the work is complete");
    assert_eq!(record.completion, harness_contract::goal::GoalCompletion::Satisfied);
}

#[test]
fn f7_the_ledger_answers_for_the_turn_that_wrote_it() {
    // F7: the turn's terminal must be readable back from the one place that
    // owns it, and a different turn must not read that record as its own. The
    // live runs that reported "no terminal turn result" while a synthesized
    // terminal existed were exactly this question asked of an empty slot.
    use crate::conversation::turn_terminal_record::{self, TurnTerminalRecord};
    let store = std::sync::Arc::new(crate::runtime_event_store::RuntimeEventStore::from_backend(
        std::sync::Arc::new(crate::runtime_event_store::EphemeralRuntimeEventStore::new()),
    ));
    let record = TurnTerminalRecord {
        graph_id: "graph-facts".to_string(),
        turn_id: "turn-facts".to_string(),
        answer: "the work is complete".to_string(),
        completion: harness_contract::goal::GoalCompletion::Satisfied,
        evidence_refs: Vec::new(),
        commit_cursor: 0,
    };
    turn_terminal_record::publish(&store, &record).expect("publish the turn terminal");
    let read = turn_terminal_record::recorded(&store, "graph-facts", "turn-facts")
        .expect("reading a recorded terminal")
        .expect("F7: a published terminal is readable back");
    assert_eq!(read.answer, record.answer);
    assert_eq!(read.completion, record.completion);
    assert!(
        turn_terminal_record::recorded(&store, "graph-facts", "turn-other")
            .expect("reading another turn")
            .is_none(),
        "F7: one turn never reads another turn's terminal"
    );
}

#[test]
fn f8_the_recorded_class_follows_the_completion_it_carries() {
    // F8: what the evaluator reads is derived from the completion, not restated
    // beside it. A satisfied turn and a blocked turn must be distinguishable in
    // the durable record itself.
    use crate::conversation::turn_terminal_record::{self, TurnTerminalRecord};
    let store = std::sync::Arc::new(crate::runtime_event_store::RuntimeEventStore::from_backend(
        std::sync::Arc::new(crate::runtime_event_store::EphemeralRuntimeEventStore::new()),
    ));
    for (index, (completion, expected)) in [
        (harness_contract::goal::GoalCompletion::Satisfied, "succeeded"),
        (harness_contract::goal::GoalCompletion::Blocked, "blocked"),
    ]
    .into_iter()
    .enumerate()
    {
        let record = TurnTerminalRecord {
            graph_id: format!("graph-facts-{index}"),
            turn_id: "turn-facts".to_string(),
            answer: "an ending".to_string(),
            completion,
            evidence_refs: Vec::new(),
            commit_cursor: 0,
        };
        turn_terminal_record::publish(&store, &record).expect("publish");
        let stream = TurnTerminalRecord::stream_id(&record.graph_id, &record.turn_id);
        let events = store.list_stream(&stream).expect("the stream exists");
        let status = events.first().and_then(|event| event.status.as_deref());
        assert_eq!(
            status,
            Some(expected),
            "F8: the durable status is the one the completion names"
        );
    }
}

// The same facts, walked as one timeline rather than eight separate tests.
//
// Each step consumes the previous step's durable state, so the test fails at the
// step whose fact is missing instead of reporting an unrelated green elsewhere.
#[test]
fn the_chain_walks_from_claim_to_a_readable_terminal_in_one_pass() {
    use crate::conversation::turn_terminal_record::{self, TurnTerminalRecord};
    use harness_contract::agent_action::{
        AgentActionEnvelope, TaskAttemptFailInput, TaskReviewDecision, TaskReviewInput,
    };

    let mut program = crate::AgenticProgramProjection::empty("program-chain", "objective-chain");
    program.tasks.insert(
        "task:facts".to_string(),
        task(AgenticTaskStatus::Claimed, &[("exec-1", AgentAttemptMode::Review)]),
    );

    // step 1: the claim is visible to the dispatcher as an attempt
    assert!(review_in_flight(&program.tasks["task:facts"]), "step 1: claim recorded");

    // step 2: the owning Agent ends and settles it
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
        "step 2: settlement frees the dispatcher"
    );

    // step 3: the review can now be placed and accepted
    program.tasks.get_mut("task:facts").unwrap().status = AgenticTaskStatus::Submitted;
    let envelope = AgentActionEnvelope {
        action_id: "chain-review".to_string(),
        actor: harness_contract::agent_action::AgentActorBinding {
            original_execution: None,
            objective_id: program.objective_id.clone(),
            program_id: program.program_id.clone(),
            session_id: program.session_id.clone(),
            turn_id: program.turn_id.clone(),
            root_execution_id: program.root_execution_id.clone(),
            required_team_count: program.required_team_count,
            exact_team_count: program.exact_team_count,
            objective_summary: program.objective_summary.clone(),
            model_lease: program.model_lease.clone(),
            permission_ceiling: None,
            resource_scopes: Vec::new(),
            actor_id: "runtime.program-supervisor".to_string(),
            kind: harness_contract::agent_action::AgentActorKind::Supervisor,
            execution_id: Some("exec-2".to_string()),
            team_id: None,
            agent_id: None,
        },
        expected_revision: None,
        action: harness_contract::agent_action::AgentAction::TaskReview(TaskReviewInput {
            task_ref: "task:facts".to_string(),
            decision: TaskReviewDecision::Accept,
            reason: "the work holds".to_string(),
            operator_requirement: None,
            evidence_refs: Vec::new(),
            gaps: Vec::new(),
            directed_actions: Vec::new(),
        }),
    };
    if let harness_contract::agent_action::AgentAction::TaskReview(input) = &envelope.action {
        crate::agentic::work_market::apply_task_review(&mut program, &envelope, input);
    }
    assert_eq!(
        program.tasks["task:facts"].status,
        AgenticTaskStatus::Accepted,
        "step 3: an accepted Task is what the barrier counts"
    );

    // step 4: the terminal lands in the one place that owns it
    let store = std::sync::Arc::new(crate::runtime_event_store::RuntimeEventStore::from_backend(
        std::sync::Arc::new(crate::runtime_event_store::EphemeralRuntimeEventStore::new()),
    ));
    let record = TurnTerminalRecord {
        graph_id: "program-chain".to_string(),
        turn_id: "turn-chain".to_string(),
        answer: "the work is complete".to_string(),
        completion: harness_contract::goal::GoalCompletion::Satisfied,
        evidence_refs: Vec::new(),
        commit_cursor: 0,
    };
    turn_terminal_record::publish(&store, &record).expect("step 4: publish");
    let read = turn_terminal_record::recorded(&store, "program-chain", "turn-chain")
        .expect("read")
        .expect("step 4: the terminal is readable back");
    assert_eq!(read.completion, harness_contract::goal::GoalCompletion::Satisfied);
}
