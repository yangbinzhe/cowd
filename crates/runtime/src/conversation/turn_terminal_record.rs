//! One durable record of how a turn ended.
//!
//! A turn's terminal used to live in several places at once - the in-memory
//! summary slot, the committed answer and completion, the delivery envelope and
//! the graph node result - with no single owner. Passing depended on the writer
//! and the reader happening to agree. One live run published a terminal (its
//! synthesize node recorded `status: completed`, a `turn-result:` reference and
//! a 13,736-byte host transcript) and still reported "execution graph produced
//! no terminal turn result", because the summary slot happened to be the one
//! copy nobody wrote.
//!
//! This record is today a **diagnostic** of the committed terminal, not the
//! authority: the terminal authority is the session terminal outbox row, whose
//! fence and CAS are what the runtime actually gates on. The record is written
//! once per (graph, turn) and read by the missing-terminal report in `host.rs`,
//! so a turn that recorded a terminal can never be reported as having none.
//! Promoting it to the authority (and demoting the summary slot) is v0.10.60
//! work; until then it must not claim to be the one reader of everything.

use std::sync::Arc;

/// The terminal of one turn, as the Runtime committed it.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct TurnTerminalRecord {
    pub graph_id: String,
    pub turn_id: String,
    /// The committed final answer of the turn.
    pub answer: String,
    pub completion: harness_contract::goal::GoalCompletion,
    /// Durable references the terminal rests on.
    pub evidence_refs: Vec<String>,
    /// Commit cursor at which this record was published.
    pub commit_cursor: u64,
}

impl TurnTerminalRecord {
    /// The stream a turn's terminal is published to.
    ///
    /// One stream per (graph, turn): the store's expected-revision guard is what
    /// makes the single-write rule structural rather than a convention.
    #[must_use]
    pub fn stream_id(graph_id: &str, turn_id: &str) -> String {
        format!("turn-terminal:{graph_id}:{turn_id}")
    }

    /// The event kind this record is published under.
    pub const KIND: &'static str = "conversation.turn.terminal_recorded";
}

/// What a publish attempt found.
#[derive(Debug, Clone, PartialEq)]
pub enum TerminalPublishOutcome {
    /// This call published the record.
    Published,
    /// The record already existed and is identical: the publish is idempotent.
    AlreadyRecorded,
}

/// Publish the turn's terminal exactly once.
///
/// A second publish of the same (graph, turn) is not an error and does not
/// overwrite: the first durable record is the terminal, and every later reader
/// must see that one. A second publish of a *different* terminal for the same
/// (graph, turn) is a real conflict and is refused.
pub fn publish(
    store: &Arc<crate::runtime_event_store::RuntimeEventStore>,
    record: &TurnTerminalRecord,
) -> Result<TerminalPublishOutcome, String> {
    let stream = TurnTerminalRecord::stream_id(&record.graph_id, &record.turn_id);
    let existing = store.list_stream(&stream).map_err(|error| error.to_string())?;
    if let Some(event) = existing.first() {
        let published: TurnTerminalRecord = serde_json::from_value(event.payload.clone())
            .map_err(|error| format!("turn terminal record is unreadable: {error}"))?;
        if published.answer == record.answer && published.completion == record.completion {
            return Ok(TerminalPublishOutcome::AlreadyRecorded);
        }
        return Err(format!(
            "turn terminal for {stream} is already recorded and differs from this publication"
        ));
    }
    let revision = store.stream_revision(&stream).unwrap_or_default();
    let request = crate::AppendTransactionRequest {
        transaction_id: format!("turn-terminal-publish:{stream}"),
        expected_streams: vec![crate::ExpectedStreamRevision {
            stream_id: stream.clone(),
            expected_revision: revision,
        }],
        events: vec![crate::RuntimeTransactionEventInput {
            event: crate::RuntimeEventInput {
                stream_id: stream.clone(),
                scope: crate::RuntimeEventScope::Relation,
                kind: TurnTerminalRecord::KIND.to_string(),
                status: Some(match record.completion {
                    harness_contract::goal::GoalCompletion::Satisfied => "succeeded".to_string(),
                    other => format!("{other:?}").to_lowercase(),
                }),
                actor: Some(record.turn_id.clone()),
                refs: Vec::new(),
                payload: serde_json::to_value(record).map_err(|error| error.to_string())?,
            },
            idempotency_key: Some(stream.clone()),
            schema_version: 1,
        }],
    };
    store
        .append_transaction(request)
        .map_err(|error| error.to_string())?;
    Ok(TerminalPublishOutcome::Published)
}

/// The terminal this turn recorded, if any.
///
/// This is the read every consumer uses. It never infers a terminal from a
/// transcript or from a node status: absence here means the turn has no
/// terminal, and that is a fact a caller must handle explicitly.
pub fn recorded(
    store: &Arc<crate::runtime_event_store::RuntimeEventStore>,
    graph_id: &str,
    turn_id: &str,
) -> Result<Option<TurnTerminalRecord>, String> {
    let stream = TurnTerminalRecord::stream_id(graph_id, turn_id);
    let events = store.list_stream(&stream).map_err(|error| error.to_string())?;
    match events.first() {
        Some(event) => serde_json::from_value(event.payload.clone())
            .map(Some)
            .map_err(|error| format!("turn terminal record is unreadable: {error}")),
        None => Ok(None),
    }
}

#[cfg(test)]
mod tests {
    use super::{publish, recorded, TerminalPublishOutcome, TurnTerminalRecord};
    use std::sync::Arc;

    fn store() -> Arc<crate::runtime_event_store::RuntimeEventStore> {
        Arc::new(crate::runtime_event_store::RuntimeEventStore::from_backend(Arc::new(
            crate::runtime_event_store::EphemeralRuntimeEventStore::new(),
        )))
    }

    fn record(answer: &str) -> TurnTerminalRecord {
        TurnTerminalRecord {
            graph_id: "graph-1".into(),
            turn_id: "turn-a".into(),
            answer: answer.into(),
            completion: harness_contract::goal::GoalCompletion::Satisfied,
            evidence_refs: vec!["artifact://one".into()],
            commit_cursor: 0,
        }
    }

    #[test]
    fn one_stream_per_graph_and_turn() {
        let a = TurnTerminalRecord::stream_id("graph-1", "turn-a");
        let b = TurnTerminalRecord::stream_id("graph-1", "turn-b");
        assert_ne!(a, b, "two turns of one graph never share a terminal stream");
        assert_eq!(a, TurnTerminalRecord::stream_id("graph-1", "turn-a"));
    }

    #[test]
    fn the_first_publish_is_readable_back() {
        let store = store();
        assert_eq!(publish(&store, &record("done")).unwrap(), TerminalPublishOutcome::Published);
        let read = recorded(&store, "graph-1", "turn-a").unwrap().expect("terminal is recorded");
        assert_eq!(read.answer, "done");
    }

    #[test]
    fn republishing_the_same_terminal_is_idempotent_and_does_not_overwrite() {
        // This is what makes "one terminal per turn" structural rather than a
        // convention: a second writer of the same fact is harmless, not a race.
        let store = store();
        publish(&store, &record("done")).unwrap();
        assert_eq!(publish(&store, &record("done")).unwrap(), TerminalPublishOutcome::AlreadyRecorded);
        assert_eq!(recorded(&store, "graph-1", "turn-a").unwrap().unwrap().answer, "done");
    }

    #[test]
    fn a_different_terminal_for_the_same_turn_is_refused() {
        // Two different answers for one turn is a real conflict, not a retry.
        let store = store();
        publish(&store, &record("done")).unwrap();
        let refused = publish(&store, &record("something else"));
        assert!(refused.is_err(), "a second, different terminal must not overwrite the first");
        assert_eq!(recorded(&store, "graph-1", "turn-a").unwrap().unwrap().answer, "done");
    }

    #[test]
    fn an_unrecorded_turn_has_no_terminal() {
        // Absence is a fact the caller must handle, never an inferred terminal.
        let store = store();
        assert!(recorded(&store, "graph-1", "turn-a").unwrap().is_none());
    }
}
