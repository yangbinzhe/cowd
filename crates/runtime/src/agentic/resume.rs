//! Durable Resume Objective binding.
//!
//! A resumed Objective keeps the Program (and its Goal) it already had, but
//! executes under a *new* Turn and execution graph. The Program journal records
//! that transition as a `program_resumed` action; this module records the small
//! lookup record the Host needs at turn setup, before any model step runs:
//! `(session, turn) -> (program, objective, original Goal)`.
//!
//! The record lives on its own `agentic-resume:<session>` stream in the
//! `relation` scope. That scope is intentionally not enumerated by Program,
//! Goal, Mission or activity projections, so a resume record can never be
//! mistaken for Program/Goal business state.

use serde::{Deserialize, Serialize};

use crate::{
    AppendTransactionRequest, ExpectedStreamRevision, RuntimeEventInput, RuntimeEventRef,
    RuntimeEventScope, RuntimeEventStore, RuntimeTransactionEventInput,
};

/// Event kind written by the Resume Objective route.
pub(crate) const PROGRAM_RESUMED_EVENT_KIND: &str = "agentic.program_resumed";
pub(crate) const RESUME_STREAM_PREFIX: &str = "agentic-resume:";

/// The durable lookup record for one resumed Turn.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ProgramResumeBinding {
    pub session_id: String,
    pub program_id: String,
    pub objective_id: String,
    /// Turn the Program executed before the resume.
    pub from_turn_id: String,
    /// Execution graph that owned the previous Turn; the Goal still lives there.
    pub from_root_execution_id: String,
    /// Canonical Goal id of the waiting Objective (`goal:<from_root>`).
    pub from_goal_id: String,
    /// New Turn this binding resumes the Program onto.
    pub turn_id: String,
    /// Execution graph that owns the new Turn.
    pub root_execution_id: String,
}

#[must_use]
pub fn resume_stream_id(session_id: &str) -> String {
    format!("{RESUME_STREAM_PREFIX}{session_id}")
}

fn resume_event_key(turn_id: &str) -> String {
    format!("program-resumed:{turn_id}")
}

/// Persist (or idempotently confirm) one resume binding.
pub(crate) fn record(
    store: &RuntimeEventStore,
    binding: &ProgramResumeBinding,
) -> Result<(), String> {
    if binding.session_id.trim().is_empty()
        || binding.program_id.trim().is_empty()
        || binding.objective_id.trim().is_empty()
        || binding.from_turn_id.trim().is_empty()
        || binding.from_root_execution_id.trim().is_empty()
        || binding.from_goal_id.trim().is_empty()
        || binding.turn_id.trim().is_empty()
        || binding.root_execution_id.trim().is_empty()
        || binding.turn_id == binding.from_turn_id
    {
        return Err("program_resumed_binding_invalid".into());
    }
    let stream = resume_stream_id(&binding.session_id);
    let key = resume_event_key(&binding.turn_id);
    if let Some(existing) = store
        .event_by_idempotency_key(&stream, &key)
        .map_err(|error| error.to_string())?
    {
        let existing: ProgramResumeBinding = serde_json::from_value(existing.payload)
            .map_err(|error| format!("program_resumed_binding_corrupt: {error}"))?;
        return if existing == *binding {
            Ok(())
        } else {
            Err("program_resumed_binding_conflict".into())
        };
    }
    let revision = store
        .stream_revision(&stream)
        .map_err(|error| error.to_string())?;
    store
        .append_transaction(AppendTransactionRequest {
            transaction_id: format!(
                "program-resumed:{}:{}",
                binding.session_id, binding.turn_id
            ),
            expected_streams: vec![ExpectedStreamRevision {
                stream_id: stream.clone(),
                expected_revision: revision,
            }],
            events: vec![RuntimeTransactionEventInput {
                event: RuntimeEventInput {
                    stream_id: stream,
                    scope: RuntimeEventScope::Relation,
                    kind: PROGRAM_RESUMED_EVENT_KIND.to_string(),
                    status: Some("open".to_string()),
                    actor: Some("runtime.program-supervisor".to_string()),
                    refs: vec![
                        RuntimeEventRef {
                            kind: "program".to_string(),
                            id: binding.program_id.clone(),
                        },
                        RuntimeEventRef {
                            kind: "objective".to_string(),
                            id: binding.objective_id.clone(),
                        },
                        RuntimeEventRef {
                            kind: "turn".to_string(),
                            id: binding.turn_id.clone(),
                        },
                        RuntimeEventRef {
                            kind: "execution_graph".to_string(),
                            id: binding.root_execution_id.clone(),
                        },
                    ],
                    payload: serde_json::to_value(binding)
                        .map_err(|error| error.to_string())?,
                },
                idempotency_key: Some(key),
                schema_version: 1,
            }],
        })
        .map_err(|error| error.to_string())?;
    Ok(())
}

/// The resume binding that maps `(session, turn)` onto an existing Program.
pub(crate) fn for_turn(
    store: &RuntimeEventStore,
    session_id: &str,
    turn_id: &str,
) -> Result<Option<ProgramResumeBinding>, String> {
    if session_id.trim().is_empty() || turn_id.trim().is_empty() {
        return Ok(None);
    }
    let stream = resume_stream_id(session_id);
    let key = resume_event_key(turn_id);
    let Some(event) = store
        .event_by_idempotency_key(&stream, &key)
        .map_err(|error| error.to_string())?
    else {
        return Ok(None);
    };
    if event.stream_id != stream
        || event.scope != RuntimeEventScope::Relation
        || event.kind != PROGRAM_RESUMED_EVENT_KIND
        || event.status.as_deref() != Some("open")
        || event.schema_version != 1
    {
        return Err("program_resumed_binding_corrupt".into());
    }
    let binding: ProgramResumeBinding = serde_json::from_value(event.payload)
        .map_err(|error| format!("program_resumed_binding_corrupt: {error}"))?;
    if binding.session_id != session_id || binding.turn_id != turn_id {
        return Err("program_resumed_binding_identity_mismatch".into());
    }
    Ok(Some(binding))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn binding() -> ProgramResumeBinding {
        ProgramResumeBinding {
            session_id: "session-resume".into(),
            program_id: "program-resume".into(),
            objective_id: "objective-resume".into(),
            from_turn_id: "turn-old".into(),
            from_root_execution_id: "graph-old".into(),
            from_goal_id: "goal:graph-old".into(),
            turn_id: "turn-new".into(),
            root_execution_id: "graph-new".into(),
        }
    }

    #[test]
    fn program_resumed_binding_round_trips_and_dedupes() {
        let store = RuntimeEventStore::for_test();
        record(&store, &binding()).expect("record");
        record(&store, &binding()).expect("idempotent record");
        let found = for_turn(&store, "session-resume", "turn-new")
            .expect("read")
            .expect("binding");
        assert_eq!(found, binding());
        assert_eq!(
            store
                .stream_revision(&resume_stream_id("session-resume"))
                .expect("revision"),
            1,
            "an idempotent resume record writes one event"
        );
    }

    #[test]
    fn program_resumed_binding_refuses_a_contradictory_repeat() {
        let store = RuntimeEventStore::for_test();
        record(&store, &binding()).expect("record");
        let mut changed = binding();
        changed.program_id = "another-program".into();
        assert_eq!(
            record(&store, &changed),
            Err("program_resumed_binding_conflict".into())
        );
    }
}
