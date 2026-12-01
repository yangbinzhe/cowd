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
            transaction_id: format!("program-resumed:{}:{}", binding.session_id, binding.turn_id),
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
                    payload: serde_json::to_value(binding).map_err(|error| error.to_string())?,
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

const RESUME_CLOSURE_EVENT_KIND: &str = "agentic.resume_closure";

fn closure_stream_id(session_id: &str) -> String {
    resume_stream_id(session_id)
}

fn same_resume_identity(record: &ResumeClosureRecord, binding: &ProgramResumeBinding) -> bool {
    record.session_id == binding.session_id
        && record.program_id == binding.program_id
        && record.turn_id == binding.turn_id
        && record.root_execution_id == binding.root_execution_id
        && record.from_root_execution_id == binding.from_root_execution_id
}

/// Read the latest durable closure fact for a resumed Turn. The immutable
/// binding remains the reservation; these records only advance its execution
/// ownership after the new root actually exists.
pub(crate) fn closure_for_turn(
    store: &RuntimeEventStore,
    binding: &ProgramResumeBinding,
) -> Result<Option<ResumeClosureRecord>, String> {
    let stream = closure_stream_id(&binding.session_id);
    let events = store
        .list_stream(&stream)
        .map_err(|error| error.to_string())?;
    for event in events
        .iter()
        .rev()
        .filter(|event| event.kind == RESUME_CLOSURE_EVENT_KIND)
    {
        if event.stream_id != stream
            || event.scope != RuntimeEventScope::Relation
            || event.schema_version != 1
        {
            return Err("resume_closure_corrupt".into());
        }
        let record: ResumeClosureRecord = serde_json::from_value(event.payload.clone())
            .map_err(|error| format!("resume_closure_corrupt: {error}"))?;
        if record.turn_id == binding.turn_id {
            if !same_resume_identity(&record, binding) {
                return Err("resume_closure_identity_mismatch".into());
            }
            return Ok(Some(record));
        }
    }
    Ok(None)
}

/// Append one idempotent, CAS-guarded closure transition. Replaying the latest
/// phase is a no-op; every other replay is checked against the state machine.
pub(crate) fn record_resume_closure(
    store: &RuntimeEventStore,
    binding: &ProgramResumeBinding,
    phase: ResumeClosurePhase,
    terminal_proof: bool,
) -> Result<ResumeClosureRecord, String> {
    let next = ResumeClosureRecord {
        session_id: binding.session_id.clone(),
        program_id: binding.program_id.clone(),
        turn_id: binding.turn_id.clone(),
        root_execution_id: binding.root_execution_id.clone(),
        from_root_execution_id: binding.from_root_execution_id.clone(),
        phase,
    };
    let current = closure_for_turn(store, binding)?;
    if current.as_ref() == Some(&next) {
        return Ok(next);
    }
    if let Some(current) = current {
        current.phase.transition(phase, terminal_proof)?;
    } else if phase != ResumeClosurePhase::Admitted {
        return Err("resume_closure_admission_missing".into());
    }
    let stream = closure_stream_id(&binding.session_id);
    let revision = store
        .stream_revision(&stream)
        .map_err(|error| error.to_string())?;
    store
        .append_transaction(AppendTransactionRequest {
            transaction_id: format!(
                "resume-closure:{}:{}:{phase:?}:{revision}",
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
                    kind: RESUME_CLOSURE_EVENT_KIND.to_string(),
                    status: Some("open".to_string()),
                    actor: Some("runtime.program-supervisor".to_string()),
                    refs: vec![
                        RuntimeEventRef {
                            kind: "turn".to_string(),
                            id: binding.turn_id.clone(),
                        },
                        RuntimeEventRef {
                            kind: "execution_graph".to_string(),
                            id: binding.root_execution_id.clone(),
                        },
                        RuntimeEventRef {
                            kind: "execution_graph".to_string(),
                            id: binding.from_root_execution_id.clone(),
                        },
                    ],
                    payload: serde_json::to_value(&next).map_err(|error| error.to_string())?,
                },
                idempotency_key: Some(format!(
                    "resume-closure:{}:{phase:?}:{revision}",
                    binding.turn_id
                )),
                schema_version: 1,
            }],
        })
        .map_err(|error| error.to_string())?;
    Ok(next)
}

/// The Session dispatch request identity reserved by a Resume Objective route.
///
/// This is derived, not copied into the binding: the route commits the Program
/// reservation before it admits Session input, so recovery must be able to ask
/// whether that exact request crossed the Session boundary.
#[must_use]
pub(crate) fn resume_request_id(objective_id: &str, turn_id: &str) -> String {
    format!("resume-objective:{objective_id}:{turn_id}")
}

/// Durable closure of the execution ownership superseded by a resume.
///
/// `Closed` means every graph node in the old tree has a terminal execution
/// status. It deliberately does **not** mean an unknown provider effect became
/// successful or physically quiescent: graph recovery keeps that original
/// outcome fail-closed and isolated. Retirement only fences the old execution
/// owner so it cannot act on or block the newly admitted root.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ResumeClosurePhase {
    Admitted,
    Retiring,
    RetirementUnconfirmed,
    Closed,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ResumeClosureRecord {
    pub session_id: String,
    pub program_id: String,
    pub turn_id: String,
    pub root_execution_id: String,
    pub from_root_execution_id: String,
    pub phase: ResumeClosurePhase,
}

impl ResumeClosurePhase {
    /// The only legal closure transitions. In particular, a confirmed closure
    /// never regresses and an unconfirmed physical attempt is never promoted
    /// directly to `Closed` without a fresh terminal-status proof.
    pub fn transition(self, next: Self, terminal_proof: bool) -> Result<Self, String> {
        let legal = match (self, next) {
            (Self::Admitted, Self::Retiring)
            | (Self::Retiring, Self::RetirementUnconfirmed)
            | (Self::RetirementUnconfirmed, Self::Retiring) => true,
            (Self::Admitted | Self::Retiring | Self::RetirementUnconfirmed, Self::Closed) => {
                terminal_proof
            }
            _ => false,
        };
        if legal {
            Ok(next)
        } else {
            Err(format!(
                "resume_closure_transition_invalid:{self:?}->{next:?}"
            ))
        }
    }
}

/// Pure admission decision for the crash window between Program reservation and
/// Session materialization. A missing graph alone is not proof that input was
/// never admitted; the Session outbox must affirmatively prove absence before
/// Runtime may rebind the Program to another root.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ResumeAdmissionDecision {
    Start,
    Rebind {
        from_turn_id: String,
        from_root_execution_id: String,
    },
    InputAlreadyAdmitted,
    AdmissionUnknown,
    ClosureAlreadyAdvanced,
}

#[derive(Debug, Clone, Copy)]
pub struct ResumeAdmissionFacts {
    pub graph_exists: bool,
    /// `None` means the Session authority could not be queried.
    pub input_exists: Option<bool>,
    pub closure_advanced: bool,
}

pub fn decide_resume_admission(
    current: Option<&ProgramResumeBinding>,
    facts: ResumeAdmissionFacts,
) -> ResumeAdmissionDecision {
    let Some(current) = current else {
        return ResumeAdmissionDecision::Start;
    };
    if facts.graph_exists {
        return ResumeAdmissionDecision::Start;
    }
    if facts.closure_advanced {
        return ResumeAdmissionDecision::ClosureAlreadyAdvanced;
    }
    match facts.input_exists {
        Some(false) => ResumeAdmissionDecision::Rebind {
            from_turn_id: current.from_turn_id.clone(),
            from_root_execution_id: current.from_root_execution_id.clone(),
        },
        Some(true) => ResumeAdmissionDecision::InputAlreadyAdmitted,
        None => ResumeAdmissionDecision::AdmissionUnknown,
    }
}

/// One Task whose volatile execution layer a resume must rebuild.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResumeTaskReadmit {
    pub task_id: String,
    pub reason: &'static str,
}

/// One reviewer invitation planned for a review carrier no member can take.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResumeReviewerInvite {
    pub task_id: String,
    pub team_id: String,
    pub role: &'static str,
    pub mission: String,
    pub action_id: String,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ResumeReadmitPlan {
    pub readmit_tasks: Vec<ResumeTaskReadmit>,
    pub invites: Vec<ResumeReviewerInvite>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ResumeReadmitReport {
    pub attempted_tasks: usize,
    pub dispatched: usize,
    pub invited_reviewers: usize,
    /// Exploration carriers that still have no eligible member after the
    /// re-admission and every planned invitation.
    pub still_uncovered: Vec<String>,
}

#[must_use]
pub(crate) fn unconcluded_task(status: crate::AgenticTaskStatus) -> bool {
    matches!(
        status,
        crate::AgenticTaskStatus::Published
            | crate::AgenticTaskStatus::Claimed
            | crate::AgenticTaskStatus::Submitted
            | crate::AgenticTaskStatus::Rework
            | crate::AgenticTaskStatus::CancelRequested
    )
}

/// The members the dispatch layer could hand this carrier to right now.
///
/// These are the same roster rules the Program dispatcher applies (active Team
/// membership, the Task's declined-opportunity history, and for a submitted
/// carrier a reviewer distinct from its producer), without the physical
/// admission step. An empty result is the dispatcher's `eligible_members=0`.
#[must_use]
pub(crate) fn resume_carrier_candidates(
    program: &crate::AgenticProgramProjection,
    task: &crate::AgenticTaskProjection,
) -> Vec<String> {
    program
        .agents
        .values()
        .filter(|member| match task.status {
            crate::AgenticTaskStatus::Published | crate::AgenticTaskStatus::Rework => {
                program.agent_is_active_in(&member.agent_id, &task.team_id)
                    && !program.declined_task_opportunity(
                        &task.task_id,
                        &member.agent_id,
                        Some(task.claim_generation),
                        None,
                    )
            }
            crate::AgenticTaskStatus::Submitted => {
                task.claimant.as_deref() != Some(member.agent_id.as_str())
                    && program
                        .dispatch_team_id_for(&member.agent_id, task, true)
                        .is_some()
            }
            _ => false,
        })
        .map(|member| member.agent_id.clone())
        .collect()
}

/// What a resume turn must rebuild after adopting the Program/Goal, before the
/// settle loop can wait on anything.
///
/// The durable Program holds the Team, its members and the Tasks; the turn's
/// in-process executions do not survive. Every unconcluded Task is therefore
/// re-admitted through the existing Program recovery dispatcher, and a review
/// carrier that no member can take gets one invited distinct reviewer.
#[must_use]
pub(crate) fn plan_resume_readmission(
    program: &crate::AgenticProgramProjection,
) -> ResumeReadmitPlan {
    let mut plan = ResumeReadmitPlan::default();
    for task in program.tasks.values() {
        if !unconcluded_task(task.status) {
            continue;
        }
        plan.readmit_tasks.push(ResumeTaskReadmit {
            task_id: task.task_id.clone(),
            reason: "resume rebuilds the volatile execution layer over durable identities",
        });
        // Resume and dispatch share one carrier predicate and one mission;
        // only the idempotency-key namespace differs.
        if let Some(mut invite) = reviewer_invite_for_carrier(program, task) {
            invite.action_id = format!(
                "resume-readmit-invite:{}:{}:{}:{}",
                program.program_id, task.task_id, task.claim_generation, task.review_generation
            );
            plan.invites.push(invite);
        }
    }
    plan
}

/// X11: the reviewer invitation a dispatch-declined carrier owes, or None
/// when some member could take the carrier once the flight frees. Pure, so
/// the decision is testable without a live Program; the action id is the
/// invite's idempotency key.
#[must_use]
pub(crate) fn reviewer_invite_for_carrier(
    program: &crate::AgenticProgramProjection,
    task: &crate::AgenticTaskProjection,
) -> Option<ResumeReviewerInvite> {
    // This invitation carries the Objective-carrier duty. Never apply it to
    // an ordinary delivered Task review: that reviewer must evaluate the
    // deliverable and may accept or rework, not auto-accept a carrier.
    if !matches!(
        task.status,
        crate::AgenticTaskStatus::Published
            | crate::AgenticTaskStatus::Rework
            | crate::AgenticTaskStatus::Submitted
    ) {
        return None;
    }
    if !crate::agentic::order_contract::is_review_carrier(
        task,
        program.original_intent_review_wait_reason(),
    ) {
        return None;
    }
    if !resume_carrier_candidates(program, task).is_empty() {
        return None;
    }
    Some(ResumeReviewerInvite {
        task_id: task.task_id.clone(),
        team_id: task.team_id.clone(),
        role: "independent-reviewer",
        mission: format!(
            "Independent review carrier {}. Read every cited artifact yourself and call task_review with decision=accept on the carrier, citing your own read receipts as evidence. Do not produce or re-commit any delivered result.",
            task.task_id
        ),
        action_id: format!(
            "dispatch-reviewer-invite:{}:{}:{}:{}",
            program.program_id,
            task.task_id,
            task.claim_generation,
            task.review_generation
        ),
    })
}

impl crate::RuntimeServices {
    /// Terminal-status proof for the superseded root and every discovered
    /// descendant. This is an execution-ownership proof only; original provider
    /// outcomes remain in their graphs and recovery still rejects unknown ones.
    async fn resume_retirement_proof(
        self: &std::sync::Arc<Self>,
        root_execution_id: &str,
        session_id: &str,
        turn_id: &str,
    ) -> Result<bool, String> {
        use crate::execution_core::graph::ExecutionStateStoreError;
        let mut pending = std::collections::VecDeque::from([(root_execution_id.to_string(), None)]);
        let mut seen = std::collections::BTreeSet::new();
        while let Some((graph_id, expected_parent)) = pending.pop_front() {
            if !seen.insert(graph_id.clone()) {
                continue;
            }
            for link in self
                .graph_state_store()
                .child_links_async(graph_id.clone())
                .await
                .map_err(|error| error.to_string())?
            {
                pending.push_back((link.child_execution_id, Some(graph_id.clone())));
            }
            let graph = match self.graph_state_store().load_async(&graph_id).await {
                Ok(graph) => graph,
                Err(ExecutionStateStoreError::NotFound { .. }) if graph_id == root_execution_id => {
                    // The root itself has no owner, but durable child links
                    // may still name live executors. Prove those terminal too
                    // before treating the whole tree as a no-owner closure.
                    continue;
                }
                Err(ExecutionStateStoreError::NotFound { .. }) => continue,
                Err(error) => return Err(error.to_string()),
            };
            let Some(lineage) = graph.lineage.as_ref() else {
                return Err(if graph_id == root_execution_id {
                    "resume_closure_old_root_identity_mismatch".into()
                } else {
                    "resume_closure_descendant_identity_mismatch".into()
                });
            };
            if lineage.session_id != session_id
                || (graph_id == root_execution_id && lineage.turn_id != turn_id)
                || expected_parent.as_ref().is_some_and(|parent| {
                    graph
                        .parent_execution
                        .as_ref()
                        .map(|binding| binding.execution_id.as_str())
                        != Some(parent.as_str())
                })
            {
                return Err(if graph_id == root_execution_id {
                    "resume_closure_old_root_identity_mismatch".into()
                } else {
                    "resume_closure_descendant_identity_mismatch".into()
                });
            }
            if graph.nodes.iter().any(|node| {
                !graph
                    .node_statuses
                    .get(&node.id)
                    .is_some_and(|status| status.is_terminal())
            }) {
                return Ok(false);
            }
        }
        Ok(true)
    }

    /// Advance the durable resume closure state after the new root graph has
    /// been registered. Retirement requests are retryable and never block the
    /// new root: a failure is recorded as `RetirementUnconfirmed`, while the
    /// old graph stays isolated and cannot mutate the Program because its root
    /// binding has already advanced.
    pub async fn advance_resume_closure(
        self: &std::sync::Arc<Self>,
        binding: &crate::ProgramResumeBinding,
    ) -> Result<ResumeClosureRecord, String> {
        use crate::execution_core::graph::ExecutionStateStoreError;
        if binding.root_execution_id == binding.from_root_execution_id {
            return Err("resume_closure_root_unchanged".into());
        }
        let root = match self
            .graph_state_store()
            .load_async(&binding.root_execution_id)
            .await
        {
            Ok(graph) => graph,
            Err(ExecutionStateStoreError::NotFound { .. }) => {
                return Err("resume_closure_new_root_missing".into());
            }
            Err(error) => return Err(error.to_string()),
        };
        if root.lineage.as_ref().is_none_or(|lineage| {
            lineage.session_id != binding.session_id || lineage.turn_id != binding.turn_id
        }) {
            return Err("resume_closure_new_root_identity_mismatch".into());
        }
        let mut closure =
            match crate::agentic::resume::closure_for_turn(self.event_store(), binding)? {
                Some(record) => record,
                None => crate::agentic::resume::record_resume_closure(
                    self.event_store(),
                    binding,
                    ResumeClosurePhase::Admitted,
                    false,
                )?,
            };
        if closure.phase == ResumeClosurePhase::Closed {
            return Ok(closure);
        }
        if self
            .resume_retirement_proof(
                &binding.from_root_execution_id,
                &binding.session_id,
                &binding.from_turn_id,
            )
            .await?
        {
            closure = crate::agentic::resume::record_resume_closure(
                self.event_store(),
                binding,
                ResumeClosurePhase::Closed,
                true,
            )?;
            return Ok(closure);
        }
        if closure.phase == ResumeClosurePhase::Admitted {
            crate::agentic::resume::record_resume_closure(
                self.event_store(),
                binding,
                ResumeClosurePhase::Retiring,
                false,
            )?;
        }
        let cancel_result = self
            .cancel_execution_tree(
                &binding.from_root_execution_id,
                "superseded by a durably admitted resumed Objective root",
            )
            .await;
        let retired = match cancel_result {
            Ok(_) => {
                self.resume_retirement_proof(
                    &binding.from_root_execution_id,
                    &binding.session_id,
                    &binding.from_turn_id,
                )
                .await?
            }
            Err(error) => {
                tracing::warn!(
                    from_root = %binding.from_root_execution_id,
                    root = %binding.root_execution_id,
                    %error,
                    "resume retirement request unconfirmed; new root remains admitted and old outcome stays isolated"
                );
                false
            }
        };
        closure = crate::agentic::resume::record_resume_closure(
            self.event_store(),
            binding,
            if retired {
                ResumeClosurePhase::Closed
            } else {
                ResumeClosurePhase::RetirementUnconfirmed
            },
            retired,
        )?;
        Ok(closure)
    }

    /// Retry every admitted resume whose old-root closure is not confirmed.
    ///
    /// The settle tick owns the cadence. Looking across the Session resume
    /// stream matters because resumed roots are siblings: retiring only the
    /// current `from_root` would leave an older unconfirmed root behind after
    /// a later resume. Reservations that never reached `Admitted` are ignored.
    pub async fn retry_resume_closures(
        self: &std::sync::Arc<Self>,
        session_id: &str,
    ) -> Result<usize, String> {
        let events = self
            .event_store()
            .list_stream(&resume_stream_id(session_id))
            .map_err(|error| error.to_string())?;
        let mut retried = 0;
        for event in events
            .iter()
            .filter(|event| event.kind == PROGRAM_RESUMED_EVENT_KIND)
            .rev()
        {
            let binding: ProgramResumeBinding = serde_json::from_value(event.payload.clone())
                .map_err(|error| format!("resume_closure_binding_corrupt:{error}"))?;
            if binding.session_id != session_id {
                return Err("resume_closure_binding_session_mismatch".into());
            }
            let Some(closure) = closure_for_turn(self.event_store(), &binding)? else {
                continue;
            };
            if closure.phase == ResumeClosurePhase::Closed {
                continue;
            }
            match self.advance_resume_closure(&binding).await {
                Ok(_) => retried += 1,
                Err(error) => tracing::warn!(
                    session_id,
                    turn = %binding.turn_id,
                    from_root = %binding.from_root_execution_id,
                    %error,
                    "resume closure retry remains unconfirmed; original outcome stays isolated"
                ),
            }
        }
        Ok(retried)
    }

    /// Rebuild the volatile execution layer of a resumed Program.
    ///
    /// 1. every unconcluded Task goes back through the existing Program recovery
    ///    dispatcher (`recover_agentic_program_task`), which settles stranded
    ///    attempts and re-admits ready work under the *existing* membership;
    /// 2. an exploration review carrier that still has no eligible member gets
    ///    one invited distinct reviewer (the same `agent_invite` path the root
    ///    uses, submitted by the Runtime supervisor owner);
    /// 3. ready work is dispatched once more.
    ///
    /// This never creates a second Agent identity for an existing member: the
    /// invitation is a new independent reviewer, not a resurrection of a dead
    /// execution.
    pub async fn readmit_resumed_program(
        self: &std::sync::Arc<Self>,
        program_id: &str,
    ) -> Result<ResumeReadmitReport, String> {
        let mut report = ResumeReadmitReport::default();
        let program = self
            .agent_action_service()
            .project(program_id)
            .map_err(|error| error.to_string())?;
        let plan = plan_resume_readmission(&program);
        let excluded = std::collections::BTreeSet::new();
        for task in &plan.readmit_tasks {
            report.attempted_tasks = report.attempted_tasks.saturating_add(1);
            match self
                .recover_agentic_program_task(program_id, &task.task_id, None, None, &excluded)
                .await
            {
                Ok(receipts) => {
                    report.dispatched = report.dispatched.saturating_add(receipts.len())
                }
                Err(error) => tracing::warn!(
                    program_id,
                    task = %task.task_id,
                    %error,
                    "resume re-admission failed for one Task; the hold gate remains the bound"
                ),
            }
        }
        for invite in &plan.invites {
            let current = self
                .agent_action_service()
                .project(program_id)
                .map_err(|error| error.to_string())?;
            let Some(task) = current.tasks.get(&invite.task_id) else {
                continue;
            };
            if !unconcluded_task(task.status)
                || !matches!(
                    task.status,
                    crate::AgenticTaskStatus::Published
                        | crate::AgenticTaskStatus::Rework
                        | crate::AgenticTaskStatus::Submitted
                )
                || !resume_carrier_candidates(&current, task).is_empty()
            {
                continue;
            }
            self.invite_resume_reviewer(&current, invite).await?;
            report.invited_reviewers = report.invited_reviewers.saturating_add(1);
        }
        if !plan.invites.is_empty() {
            match self.dispatch_ready_agentic_work(program_id).await {
                Ok(receipts) => {
                    report.dispatched = report.dispatched.saturating_add(receipts.len())
                }
                Err(error) => tracing::warn!(
                    program_id,
                    %error,
                    "resume re-dispatch after reviewer invitation failed"
                ),
            }
        }
        let final_program = self
            .agent_action_service()
            .project(program_id)
            .map_err(|error| error.to_string())?;
        for task in final_program.tasks.values() {
            if task.purpose == harness_contract::agent_action::TaskPurpose::Exploration
                && matches!(
                    task.status,
                    crate::AgenticTaskStatus::Published
                        | crate::AgenticTaskStatus::Rework
                        | crate::AgenticTaskStatus::Submitted
                )
                && resume_carrier_candidates(&final_program, task).is_empty()
            {
                report.still_uncovered.push(task.task_id.clone());
            }
        }
        Ok(report)
    }

    /// X11 (run130): a review carrier whose dispatch was declined while no
    /// member can take it gets one distinct reviewer invited - the same
    /// admission the resume path plans, applied from the dispatch path instead
    /// of silently deferring until the starvation bound. Idempotent per
    /// (Task, claim generation, review generation): the invite's action id is
    /// its idempotency key, so repeated ticks never grow the Team. Returns
    /// whether an invite was submitted.
    pub(crate) async fn ensure_reviewer_for_carrier(
        self: &std::sync::Arc<Self>,
        program: &crate::AgenticProgramProjection,
        task: &crate::AgenticTaskProjection,
    ) -> Result<bool, String> {
        let Some(invite) = reviewer_invite_for_carrier(program, task) else {
            return Ok(false);
        };
        tracing::info!(program_id = %program.program_id, task_ref = %task.task_id,
            "review carrier has no eligible member: inviting a distinct reviewer");
        self.invite_resume_reviewer(program, &invite).await?;
        Ok(true)
    }
    async fn invite_resume_reviewer(
        self: &std::sync::Arc<Self>,
        program: &crate::AgenticProgramProjection,
        invite: &ResumeReviewerInvite,
    ) -> Result<(), String> {
        let envelope = harness_contract::agent_action::AgentActionEnvelope {
            action_id: invite.action_id.clone(),
            actor: crate::agentic::execution::dispatch::agentic_supervisor_actor(program, None),
            expected_revision: Some(program.revision),
            action: harness_contract::agent_action::AgentAction::AgentInvite(
                harness_contract::agent_action::AgentInviteInput {
                    team_ref: invite.team_id.clone(),
                    role: invite.role.to_string(),
                    mission: invite.mission.clone(),
                    required_capabilities: vec!["read".to_string()],
                    existing_agent_ref: None,
                    definition_ref: None,
                    model_profile_ref: None,
                    expertise_hints: Vec::new(),
                    execution_requirements: Vec::new(),
                },
            ),
        };
        let observation = self.submit_runtime_supervisor_action(&envelope).await?;
        if observation.status != harness_contract::agent_action::AgentActionStatus::Applied {
            return Err(format!(
                "resume reviewer invite was rejected: {:?}",
                observation.error
            ));
        }
        Ok(())
    }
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
    fn resume_admission_distinguishes_every_crash_window() {
        let current = binding();
        let facts = |graph_exists, input_exists, closure_advanced| ResumeAdmissionFacts {
            graph_exists,
            input_exists,
            closure_advanced,
        };
        assert_eq!(
            decide_resume_admission(None, facts(false, None, false)),
            ResumeAdmissionDecision::Start
        );
        assert_eq!(
            decide_resume_admission(Some(&current), facts(true, None, false)),
            ResumeAdmissionDecision::Start
        );
        assert_eq!(
            decide_resume_admission(Some(&current), facts(false, Some(false), false)),
            ResumeAdmissionDecision::Rebind {
                from_turn_id: current.from_turn_id.clone(),
                from_root_execution_id: current.from_root_execution_id.clone(),
            },
            "a reservation with no graph and affirmatively no Session input is orphaned"
        );
        assert_eq!(
            decide_resume_admission(Some(&current), facts(false, Some(true), false)),
            ResumeAdmissionDecision::InputAlreadyAdmitted,
            "admitted input must keep its original Turn even before its graph exists"
        );
        assert_eq!(
            decide_resume_admission(Some(&current), facts(false, None, false)),
            ResumeAdmissionDecision::AdmissionUnknown,
            "missing Session authority is not evidence of non-admission"
        );
        assert_eq!(
            decide_resume_admission(Some(&current), facts(false, Some(false), true)),
            ResumeAdmissionDecision::ClosureAlreadyAdvanced,
            "a root that reached durable closure can never be rebound as an orphan"
        );
    }

    #[test]
    fn resume_closure_is_monotonic_and_never_hides_an_unknown_outcome() {
        use ResumeClosurePhase::{Admitted, Closed, RetirementUnconfirmed, Retiring};
        assert_eq!(Admitted.transition(Retiring, false).unwrap(), Retiring);
        assert_eq!(
            Retiring.transition(RetirementUnconfirmed, false).unwrap(),
            RetirementUnconfirmed
        );
        assert_eq!(
            RetirementUnconfirmed.transition(Retiring, false).unwrap(),
            Retiring
        );
        assert!(
            RetirementUnconfirmed.transition(Closed, false).is_err(),
            "a phase transition alone cannot close an unconfirmed retirement"
        );
        assert!(
            RetirementUnconfirmed.transition(Closed, true).is_ok(),
            "a fresh terminal-status proof can close an unconfirmed retirement"
        );
        assert!(
            Closed.transition(Retiring, false).is_err(),
            "confirmed closure never regresses"
        );
    }

    #[test]
    fn resume_closure_records_replay_and_rejects_identity_changes() {
        let store = RuntimeEventStore::for_test();
        let resume_binding = binding();
        record(&store, &resume_binding).expect("reservation");
        record_resume_closure(&store, &resume_binding, ResumeClosurePhase::Admitted, false)
            .expect("admitted");
        record_resume_closure(&store, &resume_binding, ResumeClosurePhase::Admitted, false)
            .expect("idempotent admitted");
        record_resume_closure(&store, &resume_binding, ResumeClosurePhase::Retiring, false)
            .expect("retiring");
        record_resume_closure(
            &store,
            &resume_binding,
            ResumeClosurePhase::RetirementUnconfirmed,
            false,
        )
        .expect("unconfirmed");
        // A later retry is a new transition, not a duplicate idempotency key.
        record_resume_closure(&store, &resume_binding, ResumeClosurePhase::Retiring, false)
            .expect("retry");
        assert_eq!(
            closure_for_turn(&store, &resume_binding)
                .expect("read")
                .expect("closure")
                .phase,
            ResumeClosurePhase::Retiring
        );
        assert!(
            record_resume_closure(&store, &resume_binding, ResumeClosurePhase::Closed, true)
                .is_ok(),
            "the service may close only after its fresh terminal-status proof"
        );
        assert!(record_resume_closure(
            &store,
            &resume_binding,
            ResumeClosurePhase::Retiring,
            false
        )
        .is_err());
        let mut changed = binding();
        changed.root_execution_id = "graph-foreign".into();
        assert_eq!(
            closure_for_turn(&store, &changed),
            Err("resume_closure_identity_mismatch".into())
        );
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

    fn root_envelope(
        action_id: &str,
        action: harness_contract::agent_action::AgentAction,
    ) -> harness_contract::agent_action::AgentActionEnvelope {
        harness_contract::agent_action::AgentActionEnvelope {
            action_id: action_id.to_string(),
            actor: harness_contract::agent_action::AgentActorBinding {
                original_execution: None,
                objective_id: "objective-readmit".into(),
                program_id: "program-readmit".into(),
                session_id: "session-readmit".into(),
                turn_id: "turn-readmit".into(),
                root_execution_id: Some("root-readmit".into()),
                required_team_count: 0,
                exact_team_count: None,
                objective_summary: "test objective".into(),
                model_lease: "test".into(),
                permission_ceiling: Some(harness_contract::policy::PermissionMode::ReadOnly),
                resource_scopes: Vec::new(),
                actor_id: "root:session-readmit".into(),
                kind: harness_contract::agent_action::AgentActorKind::Root,
                execution_id: None,
                team_id: None,
                agent_id: None,
            },
            expected_revision: None,
            action,
        }
    }

    /// Service-backed resume fixtures must open the canonical Program stream
    /// derived from the Objective id; the pure projection fixtures above keep
    /// their local symbolic id and never call the resume admission service.
    fn service_root_envelope(
        action_id: &str,
        action: harness_contract::agent_action::AgentAction,
    ) -> harness_contract::agent_action::AgentActionEnvelope {
        let mut envelope = root_envelope(action_id, action);
        envelope.actor.program_id =
            harness_contract::agent_action::program_id_for_objective(&envelope.actor.objective_id);
        envelope
    }

    fn program_with_carrier(invite_member: bool) -> crate::AgenticProgramProjection {
        let mut program =
            crate::AgenticProgramProjection::empty("program-readmit", "objective-readmit");
        program.session_id = "session-readmit".into();
        program.turn_id = "turn-readmit".into();
        program.root_execution_id = Some("root-readmit".into());
        program.team_count_contract_version = 1;
        program.required_team_count = u8::from(invite_member);
        program.objective_summary = "test objective".into();
        program.model_lease = "test".into();
        program.permission_ceiling = harness_contract::policy::PermissionMode::ReadOnly;
        program.revision = 1;
        program.unresolved =
            vec![crate::agentic::order_contract::ORIGINAL_INTENT_REVIEW_REQUIRED.to_string()];
        let team = harness_contract::agent_action::TeamCreateInput {
            name: "resume team".into(),
            mission: "hold the waiting objective".into(),
            objective: None,
        };
        crate::agentic::roster::apply_team_create(
            &mut program,
            &root_envelope(
                "team",
                harness_contract::agent_action::AgentAction::TeamCreate(team.clone()),
            ),
            &team,
            Some("team-readmit"),
        );
        if invite_member {
            let invite = harness_contract::agent_action::AgentInviteInput {
                team_ref: "team-readmit".into(),
                role: "independent-reviewer".into(),
                mission: "review the carrier".into(),
                required_capabilities: vec!["read".into()],
                existing_agent_ref: None,
                definition_ref: None,
                model_profile_ref: None,
                expertise_hints: Vec::new(),
                execution_requirements: Vec::new(),
            };
            crate::agentic::roster::apply_agent_invite(
                &mut program,
                &root_envelope(
                    "invite",
                    harness_contract::agent_action::AgentAction::AgentInvite(invite.clone()),
                ),
                &invite,
                Some("agent-reviewer"),
            );
        }
        // A dependency Task that exists but is not accepted keeps the carrier
        // ready-but-not-dispatchable, so a re-admission test never starts a real
        // Agent provider run.
        let dependency: harness_contract::agent_action::TaskPublishInput =
            serde_json::from_value(serde_json::json!({
                "team_ref": "team-readmit",
                "title": "unfinished dependency",
                "objective": "unfinished",
                "acceptance": "unfinished"
            }))
            .expect("dependency input");
        crate::agentic::work_market::apply_task_publish(
            &mut program,
            &root_envelope(
                "publish-dependency",
                harness_contract::agent_action::AgentAction::TaskPublish(dependency.clone()),
            ),
            &dependency,
            Some("task:dependency"),
        );
        program
            .tasks
            .get_mut("task:dependency")
            .expect("dependency")
            .status = crate::AgenticTaskStatus::Withdrawn;
        let publish: harness_contract::agent_action::TaskPublishInput =
            serde_json::from_value(serde_json::json!({
                "team_ref": "team-readmit",
                "title": "review carrier",
                "objective": "read and verify the delivered results",
                "acceptance": "accept only after the reviewer reads every artifact itself",
                "purpose": "exploration",
                "depends_on": ["task:dependency"]
            }))
            .expect("publish input");
        crate::agentic::work_market::apply_task_publish(
            &mut program,
            &root_envelope(
                "publish",
                harness_contract::agent_action::AgentAction::TaskPublish(publish.clone()),
            ),
            &publish,
            Some("task:carrier"),
        );
        program
    }

    #[test]
    fn plan_resume_readmission_rebuilds_every_unconcluded_task() {
        let mut program = program_with_carrier(false);
        // A concluded Task must not be re-admitted.
        let done = harness_contract::agent_action::TaskPublishInput {
            team_ref: "team-readmit".into(),
            title: "done".into(),
            objective: "done".into(),
            acceptance: "done".into(),
            criterion_source: Default::default(),
            acceptance_checks: Vec::new(),
            required_capabilities: Vec::new(),
            depends_on: Vec::new(),
            obligation_refs: Vec::new(),
            purpose: Default::default(),
            execution_requirements: Vec::new(),
            expertise_hints: Vec::new(),
        };
        crate::agentic::work_market::apply_task_publish(
            &mut program,
            &root_envelope(
                "publish-done",
                harness_contract::agent_action::AgentAction::TaskPublish(done.clone()),
            ),
            &done,
            Some("task:done"),
        );
        program
            .tasks
            .get_mut("task:done")
            .expect("done task")
            .status = crate::AgenticTaskStatus::Accepted;
        let plan = plan_resume_readmission(&program);
        assert!(
            plan.readmit_tasks
                .iter()
                .any(|task| task.task_id == "task:carrier"),
            "a published review carrier must be re-admitted"
        );
        assert!(
            !plan
                .readmit_tasks
                .iter()
                .any(|task| task.task_id == "task:done"),
            "a concluded Task is not volatile work"
        );
    }

    #[test]
    fn plan_resume_readmission_invites_a_reviewer_when_no_member_is_eligible() {
        let plan = plan_resume_readmission(&program_with_carrier(false));
        assert_eq!(plan.invites.len(), 1);
        let invite = &plan.invites[0];
        assert_eq!(invite.task_id, "task:carrier");
        assert_eq!(invite.team_id, "team-readmit");
        assert_eq!(invite.role, "independent-reviewer");
        assert!(invite.mission.contains("task_review"), "{}", invite.mission);
        assert!(invite.action_id.starts_with("resume-readmit-invite:"));
    }

    #[test]
    fn plan_resume_readmission_does_not_duplicate_an_eligible_reviewer() {
        let plan = plan_resume_readmission(&program_with_carrier(true));
        assert!(
            plan.invites.is_empty(),
            "an eligible member must not be replaced by a second invitation"
        );
    }

    /// X11 (run130): a Review dispatch declined with no eligible member must
    /// not be a silent dead end. The dispatch path plans the same invitation
    /// the resume path plans: one per (Task, claim generation, review
    /// generation) - the action id is the idempotency key - and none when a
    /// member could take the carrier.
    #[test]
    fn x11_declined_review_dispatch_plans_one_idempotent_reviewer_invite() {
        let program = program_with_carrier(false);
        let task = program.tasks.get("task:carrier").expect("carrier");
        let first =
            reviewer_invite_for_carrier(&program, task).expect("no eligible member: invite");
        let again = reviewer_invite_for_carrier(&program, task).expect("same decision");
        assert_eq!(first, again, "repeated dispatch ticks plan the same invite");
        assert_eq!(first.task_id, "task:carrier");
        assert_eq!(first.team_id, "team-readmit");
        assert_eq!(first.role, "independent-reviewer");
        assert!(first.mission.contains("task_review"));
        assert!(
            first
                .action_id
                .starts_with("dispatch-reviewer-invite:program-readmit:task:carrier:"),
            "{}",
            first.action_id
        );
        assert!(
            reviewer_invite_for_carrier(
                &program_with_carrier(true),
                program.tasks.get("task:carrier").expect("carrier")
            )
            .is_none(),
            "an eligible member must not be replaced by an invitation"
        );
        let mut ordinary = program_with_carrier(false);
        ordinary
            .tasks
            .get_mut("task:carrier")
            .expect("carrier")
            .purpose = Default::default();
        assert!(
            reviewer_invite_for_carrier(
                &ordinary,
                ordinary.tasks.get("task:carrier").expect("carrier")
            )
            .is_none(),
            "an ordinary delivered Task must never receive the Objective-carrier duty",
        );
    }

    #[tokio::test]
    async fn orphaned_resume_reservation_rebinds_from_the_last_real_root() {
        let services = crate::RuntimeServices::in_memory().expect("services");
        services
            .install_test_session_store(std::sync::Arc::new(crate::test_support::session_store()))
            .expect("Session authority");
        services
            .agent_action_service()
            .apply(&service_root_envelope(
                "ghost-open",
                harness_contract::agent_action::AgentAction::TeamCreate(
                    harness_contract::agent_action::TeamCreateInput {
                        name: "ghost resume".into(),
                        mission: "keep the durable Objective".into(),
                        objective: None,
                    },
                ),
            ))
            .expect("open Program");
        let first = services
            .resume_objective_program(
                "objective-readmit",
                "session-readmit",
                "turn-ghost-1",
                "root-ghost-1",
            )
            .await
            .expect("first reservation, crash before Session admission");
        assert_eq!(first.from_root_execution_id, "root-readmit");
        let second = services
            .resume_objective_program(
                "objective-readmit",
                "session-readmit",
                "turn-ghost-2",
                "root-ghost-2",
            )
            .await
            .expect("a fresh resume repairs the orphan reservation");
        assert_eq!(second.from_turn_id, "turn-readmit");
        assert_eq!(
            second.from_root_execution_id, "root-readmit",
            "the phantom root must never become the source of another resume"
        );
        assert_eq!(
            services
                .agent_action_service()
                .project(&second.program_id)
                .expect("program")
                .root_execution_id
                .as_deref(),
            Some("root-ghost-2")
        );
        services.shutdown_execution().await;
        services.shutdown_maintenance().await;
    }

    #[tokio::test]
    async fn resume_closure_fences_the_old_tree_without_fabricating_a_provider_result() {
        use harness_contract::execution_graph::{
            ExecutionGraph, ExecutionGraphLineage, ExecutionNodeKind, ExecutionNodeSpec,
        };
        let services = crate::RuntimeServices::in_memory().expect("services");
        services
            .agent_action_service()
            .apply(&service_root_envelope(
                "closure-open",
                harness_contract::agent_action::AgentAction::TeamCreate(
                    harness_contract::agent_action::TeamCreateInput {
                        name: "closure resume".into(),
                        mission: "keep the durable Objective".into(),
                        objective: None,
                    },
                ),
            ))
            .expect("open Program");
        let binding = services
            .resume_objective_program(
                "objective-readmit",
                "session-readmit",
                "turn-closure",
                "root-closure",
            )
            .await
            .expect("resume reservation");
        let lineage = ExecutionGraphLineage {
            session_id: binding.session_id.clone(),
            turn_id: binding.turn_id.clone(),
            root_task_id: "task:closure".into(),
            task_id: "task:closure".into(),
            generation: 1,
        };
        let mut old_lineage = lineage.clone();
        old_lineage.turn_id = binding.from_turn_id.clone();
        let mut old = ExecutionGraph::new("old root").with_lineage(old_lineage);
        old.id = binding.from_root_execution_id.clone();
        old.nodes.push(ExecutionNodeSpec::new(
            ExecutionNodeKind::InlineModel,
            "inline_model",
            "{}",
        ));
        let mut new = ExecutionGraph::new("new root").with_lineage(lineage);
        new.id = binding.root_execution_id.clone();
        services
            .commit_service()
            .register_graph(old)
            .expect("old root");
        services
            .commit_service()
            .register_graph(new)
            .expect("new root");
        let closure = services
            .advance_resume_closure(&binding)
            .await
            .expect("retirement advance");
        assert!(matches!(
            closure.phase,
            ResumeClosurePhase::Closed | ResumeClosurePhase::RetirementUnconfirmed
        ));
        assert_eq!(
            closure_for_turn(services.event_store(), &binding)
                .expect("read")
                .expect("durable closure")
                .phase,
            closure.phase
        );
        let old = services
            .graph_state_store()
            .load(&binding.from_root_execution_id)
            .expect("old graph");
        assert!(
            old.node_results.is_empty(),
            "retirement is ownership fencing, never a fabricated provider outcome"
        );
        assert_eq!(
            services
                .agent_action_service()
                .project(&binding.program_id)
                .expect("program")
                .root_execution_id
                .as_deref(),
            Some(binding.root_execution_id.as_str())
        );
        services.shutdown_execution().await;
        services.shutdown_maintenance().await;
    }

    async fn closure_fixture(
        old_session: &str,
        old_turn: &str,
        register_old: bool,
    ) -> (std::sync::Arc<crate::RuntimeServices>, ProgramResumeBinding) {
        use harness_contract::execution_graph::{
            ExecutionGraph, ExecutionGraphLineage, ExecutionNodeKind, ExecutionNodeSpec,
        };
        let services = crate::RuntimeServices::in_memory().expect("services");
        services
            .agent_action_service()
            .apply(&service_root_envelope(
                "closure-fixture-open",
                harness_contract::agent_action::AgentAction::TeamCreate(
                    harness_contract::agent_action::TeamCreateInput {
                        name: "closure fixture".into(),
                        mission: "keep the durable Objective".into(),
                        objective: None,
                    },
                ),
            ))
            .expect("open Program");
        let binding = services
            .resume_objective_program(
                "objective-readmit",
                "session-readmit",
                "turn-closure",
                "root-closure",
            )
            .await
            .expect("resume reservation");
        let mut new = ExecutionGraph::new("new root").with_lineage(ExecutionGraphLineage {
            session_id: binding.session_id.clone(),
            turn_id: binding.turn_id.clone(),
            root_task_id: "task:closure".into(),
            task_id: "task:closure".into(),
            generation: 1,
        });
        new.id = binding.root_execution_id.clone();
        services
            .commit_service()
            .register_graph(new)
            .expect("new root");
        if register_old {
            let mut old = ExecutionGraph::new("old root").with_lineage(ExecutionGraphLineage {
                session_id: old_session.into(),
                turn_id: old_turn.into(),
                root_task_id: "task:closure".into(),
                task_id: "task:closure".into(),
                generation: 1,
            });
            old.id = binding.from_root_execution_id.clone();
            old.nodes.push(ExecutionNodeSpec::new(
                ExecutionNodeKind::InlineModel,
                "inline_model",
                "{}",
            ));
            services
                .commit_service()
                .register_graph(old)
                .expect("old root");
        }
        (services, binding)
    }

    #[tokio::test]
    async fn resume_closure_refuses_to_cancel_a_foreign_session_or_turn() {
        for (session, turn) in [
            ("foreign-session", "turn-readmit"),
            ("session-readmit", "foreign-turn"),
        ] {
            let (services, binding) = closure_fixture(session, turn, true).await;
            let before = services
                .graph_state_store()
                .load(&binding.from_root_execution_id)
                .expect("old root")
                .revision;
            assert_eq!(
                services.advance_resume_closure(&binding).await,
                Err("resume_closure_old_root_identity_mismatch".into())
            );
            let after = services
                .graph_state_store()
                .load(&binding.from_root_execution_id)
                .expect("old root")
                .revision;
            assert_eq!(
                after, before,
                "a foreign tree must not receive a cancellation command"
            );
            services.shutdown_execution().await;
            services.shutdown_maintenance().await;
        }
    }

    #[tokio::test]
    async fn resume_closure_refuses_a_foreign_session_descendant() {
        use harness_contract::execution_graph::{
            ExecutionGraph, ExecutionGraphLineage, ExecutionParentBinding,
        };
        let (services, binding) = closure_fixture("session-readmit", "turn-readmit", true).await;
        let old = services
            .graph_state_store()
            .load(&binding.from_root_execution_id)
            .expect("old root");
        let parent_node = old.nodes.first().expect("old node").id.clone();
        let mut child = ExecutionGraph::new("foreign child").with_lineage(ExecutionGraphLineage {
            session_id: "foreign-session".into(),
            turn_id: "turn-readmit".into(),
            root_task_id: "task:closure".into(),
            task_id: "task:foreign-child".into(),
            generation: 1,
        });
        child.id = "foreign-child".into();
        child.parent_execution = Some(ExecutionParentBinding {
            execution_id: binding.from_root_execution_id.clone(),
            node_id: parent_node,
        });
        services
            .commit_service()
            .register_graph(child)
            .expect("register linked foreign child");
        let before = services
            .graph_state_store()
            .load("foreign-child")
            .expect("child")
            .revision;
        assert_eq!(
            services.advance_resume_closure(&binding).await,
            Err("resume_closure_descendant_identity_mismatch".into())
        );
        assert_eq!(
            services
                .graph_state_store()
                .load("foreign-child")
                .expect("child")
                .revision,
            before,
            "proof rejection must happen before any cancellation command"
        );
        services.shutdown_execution().await;
        services.shutdown_maintenance().await;
    }

    #[tokio::test]
    async fn missing_old_root_is_a_no_owner_proof_and_does_not_block_resume() {
        let (services, binding) = closure_fixture("session-readmit", "turn-readmit", false).await;
        let closure = services
            .advance_resume_closure(&binding)
            .await
            .expect("no old owner");
        assert_eq!(closure.phase, ResumeClosurePhase::Closed);
        services
            .readmit_resumed_program(&binding.program_id)
            .await
            .expect("readmit continues");
        services.shutdown_execution().await;
        services.shutdown_maintenance().await;
    }

    #[tokio::test]
    async fn admitted_resume_input_blocks_orphan_rebinding_before_graph_creation() {
        let services = crate::RuntimeServices::in_memory().expect("services");
        let sessions = std::sync::Arc::new(crate::test_support::session_store());
        services
            .install_test_session_store(sessions.clone())
            .expect("Session authority");
        services
            .agent_action_service()
            .apply(&service_root_envelope(
                "admitted-open",
                harness_contract::agent_action::AgentAction::TeamCreate(
                    harness_contract::agent_action::TeamCreateInput {
                        name: "admitted resume".into(),
                        mission: "keep the durable Objective".into(),
                        objective: None,
                    },
                ),
            ))
            .expect("open Program");
        services
            .resume_objective_program(
                "objective-readmit",
                "session-readmit",
                "turn-admitted",
                "root-admitted",
            )
            .await
            .expect("reservation");
        let now = chrono::Utc::now().to_rfc3339();
        sessions
            .create_session(&session::SessionRecord {
                session_id: "session-readmit".into(),
                platform: "test".into(),
                chat_id: "readmit".into(),
                user_id: None,
                model: None,
                created_at: now.clone(),
                last_activity: now,
                message_count: 0,
                reset_policy: "manual".into(),
                metadata_json: None,
                input_tokens: 0,
                output_tokens: 0,
                status: "active".into(),
            })
            .await
            .expect("session");
        let request_id = resume_request_id("objective-readmit", "turn-admitted");
        let generation = sessions
            .get_session_input_admission("session-readmit")
            .await
            .expect("admission")
            .expect("Session admission")
            .generation;
        sessions
            .append_ingress_with_runtime_outbox(
                "session-readmit",
                "user",
                Some("[{\"type\":\"text\",\"text\":\"resume\"}]"),
                1,
                &session::SessionRuntimeOutboxRequest {
                    input_id: request_id.clone(),
                    request_id: request_id.clone(),
                    turn_id: "turn-admitted".into(),
                    message_id: "message-admitted".into(),
                    session_generation: generation,
                    decision: harness_contract::turn::InputRoutingDecision::StartNewTurn,
                    target_turn_id: None,
                    classification_json: None,
                    task_route_hint: None,
                    created_at_ms: 1,
                    runtime_options_json: None,
                },
            )
            .await
            .expect("admitted outbox row");
        assert_eq!(
            services
                .resume_objective_program(
                    "objective-readmit",
                    "session-readmit",
                    "turn-replacement",
                    "root-replacement"
                )
                .await,
            Err("program_resumed_input_admission_pending".into())
        );
        assert_eq!(
            services
                .agent_action_service()
                .project(&harness_contract::agent_action::program_id_for_objective(
                    "objective-readmit"
                ))
                .expect("program")
                .root_execution_id
                .as_deref(),
            Some("root-admitted"),
            "the admitted Turn keeps ownership while its graph is being materialized"
        );
        services.shutdown_execution().await;
        services.shutdown_maintenance().await;
    }

    #[tokio::test]
    async fn resume_re_admits_unfinished_work_without_inviting_an_ordinary_exploration_task() {
        let services = crate::RuntimeServices::in_memory().expect("services");
        let actions = services.agent_action_service();
        let team = actions
            .apply(&root_envelope(
                "readmit-team",
                harness_contract::agent_action::AgentAction::TeamCreate(
                    harness_contract::agent_action::TeamCreateInput {
                        name: "resume team".into(),
                        mission: "hold the waiting objective".into(),
                        objective: None,
                    },
                ),
            ))
            .expect("open Program")
            .changed_refs[0]
            .clone();
        let dependency: harness_contract::agent_action::TaskPublishInput =
            serde_json::from_value(serde_json::json!({
                "team_ref": team,
                "title": "unfinished dependency",
                "objective": "unfinished",
                "acceptance": "unfinished"
            }))
            .expect("dependency input");
        let dependency = actions
            .apply(&root_envelope(
                "readmit-dependency",
                harness_contract::agent_action::AgentAction::TaskPublish(dependency),
            ))
            .expect("publish dependency")
            .changed_refs[0]
            .clone();
        let publish: harness_contract::agent_action::TaskPublishInput =
            serde_json::from_value(serde_json::json!({
                "team_ref": team,
                "title": "review carrier",
                "objective": "read and verify",
                "acceptance": "read every artifact",
                "purpose": "exploration",
                "depends_on": [dependency]
            }))
            .expect("publish input");
        actions
            .apply(&root_envelope(
                "readmit-publish",
                harness_contract::agent_action::AgentAction::TaskPublish(publish),
            ))
            .expect("publish carrier");
        // Retire the dependency so the carrier is ready-but-not-dispatchable:
        // this test exercises re-admission and invitation, not a real Agent run.
        let dependency_id = actions
            .project("program-readmit")
            .expect("program")
            .tasks
            .values()
            .find(|task| task.purpose == harness_contract::agent_action::TaskPurpose::Delivery)
            .expect("dependency task")
            .task_id
            .clone();
        actions
            .apply(&root_envelope(
                "readmit-retire-dependency",
                harness_contract::agent_action::AgentAction::TaskWithdraw(
                    harness_contract::agent_action::TaskWithdrawInput {
                        task_ref: dependency_id,
                        reason_ref: "artifact://dependency-retired-for-test".into(),
                        evidence_refs: Vec::new(),
                    },
                ),
            ))
            .expect("retire dependency");
        let report = services
            .readmit_resumed_program("program-readmit")
            .await
            .expect("re-admit the resumed Program");
        assert_eq!(report.attempted_tasks, 1);
        assert_eq!(
            report.invited_reviewers, 0,
            "an ordinary exploration Task is not an Objective review carrier"
        );
        let program = services
            .agent_action_service()
            .project("program-readmit")
            .expect("program");
        assert_eq!(
            program.agents.len(),
            0,
            "no carrier reviewer is invented without a current Objective review wait"
        );
        let carrier_id = program
            .tasks
            .values()
            .find(|task| task.purpose == harness_contract::agent_action::TaskPurpose::Exploration)
            .expect("exploration task")
            .task_id
            .clone();
        assert_eq!(report.still_uncovered, vec![carrier_id]);
        // A second re-admission finds an eligible member: no second invitation.
        let again = services
            .readmit_resumed_program("program-readmit")
            .await
            .expect("second re-admit");
        assert_eq!(again.invited_reviewers, 0);
        assert_eq!(
            services
                .agent_action_service()
                .project("program-readmit")
                .expect("program")
                .agents
                .len(),
            0
        );
        // Do not leave this fixture's background lanes running into other tests.
        services.shutdown_execution().await;
        services.shutdown_maintenance().await;
    }
}
