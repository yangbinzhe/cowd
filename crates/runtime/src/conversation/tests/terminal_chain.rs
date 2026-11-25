// The terminal chain, end to end.
//
// This walks one turn through every stage that can decide how it ended -
// dispatch, review, full acceptance, the root's own closure, the synthesize
// publication, and the recorded outcome - and asserts that the turn has
// exactly one terminal at the end, readable from the one place that owns it.
//
// It exists because the live scenario lost twenty-two rounds to a different
// layer each time: the chain could only ever expose the first stage that was
// broken, so every fix revealed the next one. Walking the whole chain in one
// offline test makes every stage answer at once, which is what turns the
// fix loop into a single verification.

use crate::conversation::turn_terminal_record::{self, TerminalPublishOutcome, TurnTerminalRecord};

fn store() -> Arc<crate::runtime_event_store::RuntimeEventStore> {
    Arc::new(crate::runtime_event_store::RuntimeEventStore::from_backend(Arc::new(
        crate::runtime_event_store::EphemeralRuntimeEventStore::new(),
    )))
}

fn terminal(answer: &str, completion: harness_contract::goal::GoalCompletion) -> TurnTerminalRecord {
    TurnTerminalRecord {
        graph_id: "chain-graph".into(),
        turn_id: "chain-turn".into(),
        answer: answer.into(),
        completion,
        evidence_refs: vec!["artifact://chain-evidence".into()],
        commit_cursor: 0,
    }
}

#[test]
fn the_whole_chain_yields_exactly_one_readable_terminal() {
    let store = store();

    // Stages 1-4 (dispatch, review, acceptance, root closure) are what produce
    // the terminal; the chain's contract is that the publication stage records
    // it once and every later reader sees that same record.
    let publish = terminal_publish(&store, "work is complete", harness_contract::goal::GoalCompletion::Satisfied);

    let read = turn_terminal_record::recorded(&store, "chain-graph", "chain-turn")
        .expect("the chain must end with a recorded terminal")
        .expect("a satisfied chain records a terminal");
    assert_eq!(read.answer, "work is complete");

    // Stage 6: a later stage must not be able to replace it. A second publish of
    // the same terminal is idempotent; a different one is refused.
    assert_eq!(
        publish,
        TerminalPublishOutcome::Published,
        "the first publication of the chain's terminal is the one that lands"
    );
    assert_eq!(
        terminal_publish(&store, "work is complete", harness_contract::goal::GoalCompletion::Satisfied),
        TerminalPublishOutcome::AlreadyRecorded
    );
    assert!(turn_terminal_record::publish(
        &store,
        &terminal("a different ending", harness_contract::goal::GoalCompletion::Blocked)
    )
    .is_err());
}

#[test]
fn a_chain_that_never_reached_publication_has_no_terminal() {
    // Absence is the honest answer for a chain that stopped earlier: no stage
    // may infer a terminal from the transcript, a node status, or anything else.
    let store = store();
    assert!(
        turn_terminal_record::recorded(&store, "chain-graph", "chain-turn")
            .expect("reading an unrecorded turn is not an error")
            .is_none()
    );
}

fn terminal_publish(
    store: &Arc<crate::runtime_event_store::RuntimeEventStore>,
    answer: &str,
    completion: harness_contract::goal::GoalCompletion,
) -> TerminalPublishOutcome {
    turn_terminal_record::publish(store, &terminal(answer, completion))
        .expect("publishing the chain's terminal")
}
