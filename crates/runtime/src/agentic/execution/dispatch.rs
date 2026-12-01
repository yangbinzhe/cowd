use std::collections::BTreeMap;

use super::super::program::AgenticTaskAttemptProjection;
use super::*;
use super::{admission::*, heartbeat::agentic_graph_is_terminal, helpers::*};
use harness_contract::agent::{
    AgenticExecutionBinding, AgenticExecutionFocus, CohortPromptPackage, CohortPromptPacket,
};

const AGENTIC_RECOVERY_OWNER: &str = "runtime:agentic-program-recovery:v1";

#[derive(Debug, Clone, Default, serde::Serialize, serde::Deserialize, PartialEq, Eq)]
pub(crate) struct AgenticRecoveryCursor {
    after_program: Option<(u64, String)>,
    program: Option<(u64, String)>,
    after_work: Option<(String, String)>,
}

impl AgenticRecoveryCursor {
    fn advance_program(&mut self) {
        self.after_program = self.program.take();
        self.after_work = None;
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum RetirementProgress {
    Complete,
    Pending,
}

// Test-only faults at the original registration-to-admission return boundary.
// They never synthesize Graph events, attempts, Provider responses or exits.
#[cfg(test)]
#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum RegistrationFault393 {
    PostAppendObservation,
    BeforeGraphCommit,
}

#[cfg(test)]
tokio::task_local! {
    pub(super) static REGISTRATION_FAULT_393: RegistrationFault393;
    pub(super) static BEFORE_REGISTRATION_393: AgentActionEnvelope;
}

/// Whether a startup followup failure may wait for its owner instead of failing
/// the restoration. Only the Session owner being offline qualifies; corrupt or
/// missing data stays fatal.
pub(crate) fn startup_followup_is_deferred(error: &str) -> bool {
    error.contains("original Session supervisor dispatch owner unavailable")
        || error.contains("original Session policy unavailable")
}

// Accounting prediction only. `ParentExecutionBudgetLedger::reserve_provider`
// records overruns and borrowing but never rejects or shrinks an Agent model
// request, so this estimate cannot become a business-execution budget gate.
const AGENTIC_TASK_CAPACITY_ESTIMATE_TOKENS: u64 = 1_000_000;

fn agentic_attempt_settlement(
    projection: &AgenticProgramProjection,
    task_ref: &str,
    execution_id: &str,
    mode: harness_contract::agent_action::AgentAttemptMode,
    reason: &str,
    retryable: bool,
) -> AgentActionEnvelope {
    AgentActionEnvelope {
        action_id: format!(
            "runtime-attempt-settle:{}:{}:{}",
            projection.program_id, task_ref, execution_id
        ),
        actor: agentic_supervisor_actor(projection, Some(execution_id.to_string())),
        expected_revision: None,
        action: AgentAction::TaskAttemptFail(
            harness_contract::agent_action::TaskAttemptFailInput {
                task_ref: task_ref.to_string(),
                execution_id: execution_id.to_string(),
                mode,
                reason: reason.to_string(),
                retryable,
            },
        ),
    }
}

/// X11 (run130): a Review dispatch declined `flight_busy` because a dead
/// reviewer's registered attempt still occupies the mode. The reviewer's
/// lease has lapsed when the Task's own claim lease expired without renewal
/// (`claimed_attempt_overdue`, the idle supervisor's predicate) or when the
/// reviewer's physical execution graph reached a terminal without settling
/// its attempt. A graph that was never admitted, is unreadable, or still
/// running is not a lapsed lease: the first is the resume registration's
/// business, the others belong to the execution supervisor.
#[must_use]
pub(crate) fn lapsed_review_attempt_lease(
    task: &super::super::program::AgenticTaskProjection,
    attempt: &AgenticTaskAttemptProjection,
    graph_terminal: bool,
    now_ms: u64,
) -> Option<&'static str> {
    if attempt.mode != harness_contract::agent_action::AgentAttemptMode::Review {
        return None;
    }
    if crate::host::claimed_attempt_overdue(
        &task.status,
        task.claimed_at_ms,
        task.lease_expires_at_ms,
        now_ms,
    ) {
        return Some("the Task's claim lease expired without renewal");
    }
    if graph_terminal {
        return Some(
            "the reviewer's execution graph reached a terminal without settling its review attempt",
        );
    }
    None
}

/// Durable record of one dead-reviewer settlement written by the dispatch
/// path; the `TaskAttemptFail` action is the settlement itself, this names
/// why the dispatcher made it.
const REVIEW_ATTEMPT_SETTLED_EVENT_KIND: &str = "agentic.review_attempt_settled";

// A one-shot test interleave at the actual read-to-submit boundary. It commits
// through the original action owner, never edits a projection or manufactures exit.
#[cfg(test)]
tokio::task_local! {
    static SETTLEMENT_RACE_1112: (
        AgentActionEnvelope,
        Arc<std::sync::Mutex<Option<AgentActionEnvelope>>>,
    );
}

#[cfg(test)]
fn interleave_settlement_1112(services: &RuntimeServices, envelope: &AgentActionEnvelope) {
    let _ = SETTLEMENT_RACE_1112.try_with(|(change, observed)| {
        assert!(observed.lock().unwrap().replace(envelope.clone()).is_none());
        let result = services.agent_action_service().apply(change).unwrap();
        assert_eq!(
            result.status,
            harness_contract::agent_action::AgentActionStatus::Applied
        );
        assert!(!result.duplicate);
    });
}

#[cfg(test)]
pub(super) async fn settlement_race_1112(
    services: &Arc<RuntimeServices>,
    packet: &AgentTaskPacket,
    task_ref: &str,
    entry: u8,
    change: AgentActionEnvelope,
) -> (Result<(), String>, Option<AgentActionEnvelope>) {
    let observed = Arc::new(std::sync::Mutex::new(None));
    let result = SETTLEMENT_RACE_1112
        .scope((change, observed.clone()), async {
            match entry {
                0 => {
                    services
                        .settle_abandoned_agentic_attempt(packet, "1112 normal exit")
                        .await
                }
                1 => services
                    .retry_agentic_run_exit(packet.graph_id())
                    .await
                    .map(|_| ()),
                2 => {
                    let projection = services
                        .agent_action_service()
                        .project_snapshot(&packet.agentic_binding.as_ref().unwrap().program_id)
                        .unwrap();
                    services
                        .settle_agentic_task_attempt(
                            &projection,
                            task_ref,
                            packet.graph_id(),
                            harness_contract::agent_action::AgentAttemptMode::Execute,
                            "1112 stranded attempt",
                            true,
                        )
                        .await
                }
                _ => panic!("unknown original settlement entry"),
            }
        })
        .await;
    let envelope = observed.lock().unwrap().take();
    (result, envelope)
}

/// Deferral state keyed by `program|task|mode`: consecutive count and the
/// earliest time this dispatch may be retried. A repeatedly-deferred dispatch
/// backs off exponentially so a wedged Program is not re-attempted (and logged)
/// on every reconcile tick, while a genuine stall is still bounded and
/// escalated. This is anti-idle-spin backoff; it never kills work.
static DISPATCH_STARVATION: std::sync::OnceLock<
    std::sync::Mutex<std::collections::BTreeMap<String, DispatchStarvationState>>,
> = std::sync::OnceLock::new();

#[derive(Debug, Clone, Copy)]
struct DispatchStarvationState {
    count: usize,
    next_attempt_at_ms: u64,
}

fn dispatch_starvation_ledger(
) -> &'static std::sync::Mutex<std::collections::BTreeMap<String, DispatchStarvationState>> {
    DISPATCH_STARVATION.get_or_init(|| std::sync::Mutex::new(std::collections::BTreeMap::new()))
}

/// Consecutive deferrals tolerated for one dispatch key before escalation.
/// Configurable via `COWD_DISPATCH_STARVATION_LIMIT` (default 12).
#[cfg(test)]
pub(crate) fn dispatch_starvation_bound_for_test() -> usize {
    dispatch_starvation_bound()
}

#[cfg(test)]
pub(crate) fn record_starvation_for_test(program_id: &str, task_ref: &str, mode: &str) {
    let dispatch_mode = match mode {
        "review" => DispatchMode::Review,
        _ => DispatchMode::Execute,
    };
    dispatch_starvation_record(&dispatch_starvation_key(program_id, task_ref, dispatch_mode));
}

fn dispatch_starvation_bound() -> usize {
    std::env::var("COWD_DISPATCH_STARVATION_LIMIT")
        .ok()
        .and_then(|value| value.trim().parse::<usize>().ok())
        .filter(|value| *value > 0)
        .unwrap_or(12)
}

/// Exponential backoff (base 500ms, capped 30s) for repeated identical
/// deferrals, so an unchanged starved dispatch is not re-attempted every tick.
fn dispatch_starvation_backoff_ms(count: usize) -> u64 {
    let shift = u32::try_from(count.saturating_sub(1).min(6)).unwrap_or(6);
    500u64.saturating_mul(1u64 << shift).min(30_000)
}

fn dispatch_starvation_record(key: &str) -> usize {
    let now = crate::tool_invocation::now_ms();
    let mut ledger = dispatch_starvation_ledger()
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let entry = ledger
        .entry(key.to_string())
        .or_insert(DispatchStarvationState {
            count: 0,
            next_attempt_at_ms: 0,
        });
    entry.count = entry.count.saturating_add(1);
    // Only arm backoff from the second consecutive deferral onward, so the
    // first deferral keeps normal retry semantics (and does not skip a dispatch
    // that would otherwise succeed once a member frees).
    entry.next_attempt_at_ms = if entry.count >= 2 {
        now.saturating_add(dispatch_starvation_backoff_ms(entry.count))
    } else {
        0
    };
    entry.count
}

/// True while a starved dispatch is inside its backoff window: skip it silently
/// (no re-attempt, no log) until the window elapses.
fn dispatch_starvation_backing_off(key: &str, has_free_eligible_member: bool) -> bool {
    if has_free_eligible_member {
        return false;
    }
    let now = crate::tool_invocation::now_ms();
    let ledger = dispatch_starvation_ledger()
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    ledger
        .get(key)
        .is_some_and(|state| now < state.next_attempt_at_ms)
}

fn dispatch_starvation_clear(key: &str) {
    let mut ledger = dispatch_starvation_ledger()
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    ledger.remove(key);
}

/// Consecutive deferrals recorded for a dispatch key (0 if none). Used to age
/// starved work forward so a long-waiting Task is retried before newer ones.
fn dispatch_starvation_count(key: &str) -> usize {
    let ledger = dispatch_starvation_ledger()
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    ledger.get(key).map_or(0, |state| state.count)
}

fn dispatch_starvation_key(program_id: &str, task_ref: &str, mode: DispatchMode) -> String {
    format!("{program_id}|{task_ref}|{}", mode.as_str())
}

/// Whether Runtime's own dispatch machinery has already failed to place one Task.
///
/// This is the signal that a Task is unreachable rather than merely slow: the
/// starvation ledger is only written after a "no free eligible member" deferral,
/// and it clears the moment a dispatch succeeds. A missing child link alone never
/// produces it, so timing is not mistaken for starvation. Callers must already have
/// established that no child graph is active and that the Task has no attempt.
/// Live Tasks that no Agent will settle.
///
/// A Task is stranded when it is still in the market, has no active attempt, and
/// Runtime's own dispatch machinery has already failed to place it. A missing child
/// link alone never produces this (PLAN C5-6): only a recorded "no free eligible
/// member" deferral does, and that record clears the moment a dispatch succeeds.
///
/// This is the single predicate shared by the barrier (which offers the root one
/// bounded chance to replan) and the model-facing guidance (which tells the root the
/// same fact), so the two cannot disagree about what is stranded.
pub(crate) fn stranded_task_refs(projection: &crate::AgenticProgramProjection) -> Vec<String> {
    projection
        .tasks
        .values()
        .filter(|task| {
            matches!(
                task.status,
                crate::AgenticTaskStatus::Published
                    | crate::AgenticTaskStatus::Claimed
                    | crate::AgenticTaskStatus::Submitted
                    | crate::AgenticTaskStatus::Rework
            ) && task.active_attempts.is_empty()
                && dispatch_unplaced_for_task(&projection.program_id, &task.task_id)
        })
        .map(|task| task.task_id.clone())
        .collect()
}

/// Whether Runtime's own dispatch machinery has already failed to place one Task
/// past its bound, in either mode.
///
/// The recorder bounds starvation (`dispatch_starvation_bound`, default 12) and
/// says so in its own words: "the SAME dispatch deferring past the limit is
/// starvation, not transient busyness". The barrier read only `count > 0`, so a
/// Task that was deferred once because every eligible member happened to be
/// busy was already reported as unreachable. A live run then drove the barrier
/// through `task_stranded` 21 times while four Reviews simply held the members -
/// the root was offered a replan for work that was merely queued.
///
/// Both sides now ask the same question: past the bound, not ever deferred.
pub(crate) fn dispatch_unplaced_for_task(program_id: &str, task_ref: &str) -> bool {
    let bound = dispatch_starvation_bound();
    [DispatchMode::Execute, DispatchMode::Review].iter().any(|mode| {
        dispatch_starvation_count(&dispatch_starvation_key(program_id, task_ref, *mode)) > bound
    })
}

/// Opt-in verbose tool-contract logging (`COWD_TOOL_CONTRACT_TRACE=1`). Only
/// affects logs, never authorization.
fn tool_contract_trace() -> bool {
    matches!(
        std::env::var("COWD_TOOL_CONTRACT_TRACE").ok().as_deref(),
        Some("1") | Some("true") | Some("TRUE")
    )
}

/// Record a durable milestone when an Agent's requested capability had no usable
/// tool. This makes the *reason* a tool is missing auditable (which step of the
/// capability→tool→host intersection dropped it) instead of a silent gap.
pub(super) fn record_tool_contract_milestone(
    services: &Arc<RuntimeServices>,
    projection: &AgenticProgramProjection,
    task: &AgenticTaskProjection,
    member: &AgentMemberProjection,
    mode: DispatchMode,
    admission: &AgenticExecutionAdmission,
) -> Result<(), String> {
    let stream_id = format!("agentic-program:{}", projection.program_id);
    let diagnostic_key = format!(
        "tool-contract:{}:{}:{}:{}",
        projection.program_id,
        task.task_id,
        member.agent_id,
        mode.as_str(),
    );
    let event = crate::RuntimeTransactionEventInput {
        event: crate::RuntimeEventInput {
            stream_id: stream_id.clone(),
            scope: crate::RuntimeEventScope::Program,
            kind: "agentic.tool_contract".to_string(),
            status: Some("degraded".to_string()),
            actor: Some(member.agent_id.clone()),
            refs: Vec::new(),
            payload: serde_json::json!({
                "program_id": projection.program_id,
                "task_ref": task.task_id,
                "agent_id": member.agent_id,
                "mode": mode.as_str(),
                "allowed_tools": admission.allowed_tools,
                "missing_capabilities": admission.missing_capabilities,
                "missing_tool_alternatives": admission.missing_tool_alternatives,
            }),
        },
        idempotency_key: Some(diagnostic_key.clone()),
        schema_version: 1,
    };
    let store = services.event_store();
    store.with_stream_lock(&stream_id, || {
        if let Some(existing) = store
            .event_by_idempotency_key(&stream_id, &diagnostic_key)
            .map_err(|error| error.to_string())?
        {
            if existing.payload == event.event.payload {
                return Ok(());
            }
            return Err(format!(
                "tool-contract diagnostic `{diagnostic_key}` conflicts with its committed payload"
            ));
        }
        let expected_revision = store
            .stream_revision(&stream_id)
            .map_err(|error| error.to_string())?;
        store
            .append_transaction_locked(crate::AppendTransactionRequest {
                transaction_id: diagnostic_key,
                expected_streams: vec![crate::ExpectedStreamRevision {
                    stream_id: stream_id.clone(),
                    expected_revision,
                }],
                events: vec![event],
            })
            .map(|_| ())
            .map_err(|error| error.to_string())
    })
}
pub(super) fn agentic_shared_prompt_package(
    projection: &AgenticProgramProjection,
    team_id: &str,
) -> Result<CohortPromptPackage, String> {
    let team = projection
        .teams
        .get(team_id)
        .ok_or_else(|| format!("agentic_team_not_found:{team_id}"))?;
    let team_objective = team
        .objective
        .as_deref()
        .unwrap_or("not separately declared");
    let content = format!(
        "Program objective:\n{}\n\nTeam name:\n{}\n\nTeam mission:\n{}\n\nTeam objective:\n{}\n\nPublic Team topic reference:\n{}",
        projection.objective_summary.trim(),
        team.name.trim(),
        team.mission.trim(),
        team_objective.trim(),
        team.topic_ref.trim(),
    );
    let package = CohortPromptPackage::for_agentic_program(
        projection.session_id.clone(),
        projection.program_id.clone(),
        team.team_id.clone(),
        vec![CohortPromptPacket {
            source: "runtime.agentic_program.shared_context.v1".to_string(),
            content,
            evidence_refs: Vec::new(),
        }],
    );
    package.validate().map_err(|error| error.to_string())?;
    Ok(package)
}

pub(super) struct DispatchFlight {
    key: String,
    active: Arc<Mutex<BTreeSet<String>>>,
}

impl DispatchFlight {
    pub(super) fn acquire(active: Arc<Mutex<BTreeSet<String>>>, key: String) -> Option<Self> {
        let inserted = active
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .insert(key.clone());
        // Construct the RAII owner only for the winner. `then_some` eagerly
        // constructs and drops the loser, which would remove the winner's
        // still-live reservation from the shared set.
        inserted.then(|| Self { key, active })
    }
}

/// Take a dispatch flight, waiting briefly when another pass still owns it.
///
/// Returning immediately on a busy flight silently dropped the second caller's
/// attempt: the pass never reached member selection, so the deferral was never
/// recorded, and a Task that can never be placed was never recognised as
/// unreachable. The wait is bounded - real contention still ends in a decline.
async fn await_dispatch_flight(
    active: Arc<Mutex<BTreeSet<String>>>,
    key: String,
) -> Option<DispatchFlight> {
    const WAIT: std::time::Duration = std::time::Duration::from_secs(2);
    let deadline = tokio::time::Instant::now() + WAIT;
    loop {
        if let Some(flight) = DispatchFlight::acquire(Arc::clone(&active), key.clone()) {
            return Some(flight);
        }
        if tokio::time::Instant::now() >= deadline {
            return None;
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
}

impl Drop for DispatchFlight {    fn drop(&mut self) {
        self.active
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .remove(&self.key);
    }
}

/// Lane-scoped model default for delegated Agent-first execution.
///
/// Weak-model landing: an operator may opt into different models per lane via
/// environment (`COWD_AGENT_MODEL_WORKER` for Task execution,
/// `COWD_AGENT_MODEL_REVIEWER` for independent review/coordination). When the
/// variable is unset the concrete program lease is inherited unchanged, so
/// existing behavior is untouched. The root's own model is never changed here.
fn agentic_member_model_lease(context: &AgenticDispatchContext, mode: DispatchMode) -> String {
    let key = match mode {
        DispatchMode::Execute => "COWD_AGENT_MODEL_WORKER",
        DispatchMode::Review | DispatchMode::Coordination(_) => "COWD_AGENT_MODEL_REVIEWER",
    };
    routed_lane_model(std::env::var(key).ok().as_deref(), &context.model_lease)
}

/// Pure lane routing decision: an explicit non-empty lane model wins, otherwise
/// the concrete program lease is inherited unchanged (default = no behavior
/// change).
fn routed_lane_model(lane_model: Option<&str>, program_lease: &str) -> String {
    lane_model
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map_or_else(|| program_lease.to_string(), str::to_string)
}

#[cfg(test)]
mod execution_graph_id_tests {
    use super::execution_graph_id;

    /// The whole defect: an agent-run id reached the execution-graph store, which
    /// has no node by that name, so every resolution failed while the graph it
    /// named existed. Any id handed to that store must be a graph id.
    #[test]
    fn an_agent_run_id_is_translated_to_the_graph_it_names() {
        assert_eq!(
            execution_graph_id("run:agentic-graph:abc"),
            "agentic-graph:abc"
        );
        assert_eq!(
            execution_graph_id("run:session-ingress-graph:44a9b9b3fb4a4b76"),
            "session-ingress-graph:44a9b9b3fb4a4b76"
        );
    }

    /// A real graph id must pass through untouched, or the translation would
    /// create the very mismatch it exists to remove.
    #[test]
    fn a_graph_id_is_left_alone() {
        assert_eq!(execution_graph_id("agentic-graph:abc"), "agentic-graph:abc");
        assert_eq!(
            execution_graph_id("session-ingress-graph:abc"),
            "session-ingress-graph:abc"
        );
        assert_eq!(execution_graph_id(""), "");
    }

    /// Only the `run:` prefix is an agent-run marker. Anything else is an id the
    /// caller already owns.
    #[test]
    fn only_the_run_prefix_is_a_run_marker() {
        assert_eq!(execution_graph_id("runner:abc"), "runner:abc");
        assert_eq!(execution_graph_id("runs:abc"), "runs:abc");
    }
}

pub(crate) fn agentic_supervisor_actor(
    projection: &AgenticProgramProjection,
    execution_id: Option<String>,
) -> harness_contract::agent_action::AgentActorBinding {
    harness_contract::agent_action::AgentActorBinding {
        original_execution: None,
        objective_id: projection.objective_id.clone(),
        program_id: projection.program_id.clone(),
        session_id: projection.session_id.clone(),
        turn_id: projection.turn_id.clone(),
        root_execution_id: projection.root_execution_id.clone(),
        required_team_count: projection.required_team_count,
        exact_team_count: projection.exact_team_count,
        objective_summary: projection.objective_summary.clone(),
        model_lease: projection.model_lease.clone(),
        permission_ceiling: Some(projection.permission_ceiling),
        resource_scopes: projection.resource_scopes.clone(),
        actor_id: "runtime.program-supervisor".to_string(),
        kind: harness_contract::agent_action::AgentActorKind::Supervisor,
        execution_id,
        team_id: None,
        agent_id: None,
    }
}

/// The Task status as the durable record spells it (snake_case, matching the
/// enum's serde form), so a reader never has to map `Submitted` back to
/// `submitted`.
fn task_status_str(status: super::super::program::AgenticTaskStatus) -> String {
    serde_json::to_value(status)
        .ok()
        .and_then(|value| value.as_str().map(str::to_string))
        .unwrap_or_else(|| format!("{status:?}"))
}

/// Whether this dispatch may proceed even though the owning root's execution
/// graph is already terminal.
///
/// The root-terminal fence stops a root that already left from having fresh
/// execution started in its name. An owed review is not fresh execution: the Task
/// was commissioned by that root, its deliverable is already in, and review is the
/// Program's only closure authority. Refusing it strands the Program permanently -
/// one live run recorded two `review / root_graph_terminal` declines after its root
/// concluded, and zero Tasks ever reached `Accepted`.
///
/// Everything else - starting execution, opening a coordination round - stays
/// fenced, because those genuinely are new work in a departed root's name.
fn owed_review_survives_root_terminal(mode: DispatchMode, status: AgenticTaskStatus) -> bool {
    mode == DispatchMode::Review && status == AgenticTaskStatus::Submitted
}

impl RuntimeServices {
    /// Record why Runtime declined to dispatch one Task, and return.
    ///
    /// Every decline in this file used to be a bare `return Ok(Vec::new())`, so
    /// nine different reasons all looked identical from outside: "no dispatch
    /// happened". A Task stuck `Submitted` with no reviewer could not be told
    /// apart from one that was never asked, and two root causes were guessed
    /// wrong from that silence. The record is deduplicated on
    /// (task, mode, reason, status) inside `AgentActionService`, so a Program
    /// that stays undispatchable emits one record rather than one per tick.
    fn decline_dispatch(
        self: &Arc<Self>,
        program_id: &str,
        task_ref: &str,
        mode: super::super::execution::helpers::DispatchMode,
        reason: crate::agentic::action_service::AgenticDispatchDeclineReason,
        task_status: &str,
        eligible_members: usize,
        busy_members: usize,
        consecutive_deferrals: usize,
        review_generation: u64,
    ) -> Result<Vec<AgenticDispatchReceipt>, String> {
        self.agent_action_service().record_dispatch_decline(
            crate::agentic::action_service::AgenticDispatchDecline {
                program_id,
                task_ref,
                mode: mode.as_str(),
                reason,
                task_status,
                eligible_members,
                busy_members,
                consecutive_deferrals,
                review_generation,
            },
        );
        Ok(Vec::new())
    }

    /// Reconsider durable ready work after a physical member exits. Busy
    /// admissions remain in the original journal; no timer or second queue
    /// is needed to discover that the member is free again.
    pub(crate) async fn dispatch_ready_agentic_work(
        self: &Arc<Self>,
        program_id: &str,
    ) -> Result<Vec<AgenticDispatchReceipt>, String> {
        let initial = self
            .agent_action_service()
            .project_snapshot(program_id)
            .map_err(|error| error.to_string())?;
        if initial.status != super::super::program::AgenticProgramStatus::Open {
            // Program-scoped: there is no Task yet, so the record carries an empty
            // task_ref and the program's own status.
            return self.decline_dispatch(
                program_id,
                "",
                super::super::execution::helpers::DispatchMode::Execute,
                crate::agentic::action_service::AgenticDispatchDeclineReason::ProgramNotOpen,
                "program",
                0,
                0,
                0,
                0,
            );
        }
        // Reviewers are independent and gate Task closure. Admit Review
        // requests before starting new Execute work so a `Submitted` Task is
        // never starved of a distinct reviewer by a fresh Execute claim
        // occupying every member (the observed flash stall: 6 running graphs
        // and 7 `Submitted` tasks with no reviewer admitted).
        let mut review_requests = initial
            .tasks
            .values()
            .filter_map(|task| {
                (task.status == AgenticTaskStatus::Submitted)
                    .then(|| (task.task_id.clone(), DispatchMode::Review))
            })
            .collect::<Vec<_>>();
        let mut execute_requests = initial
            .tasks
            .values()
            .filter_map(|task| {
                task_is_ready(&initial, &task.task_id)
                    .then(|| (task.task_id.clone(), DispatchMode::Execute))
            })
            .collect::<Vec<_>>();
        let mut requests = Vec::new();
        // Aging: retry the most-deferred (longest-waiting) ready Tasks first so
        // a repeatedly-starved Task is not perpetually out-competed by newer
        // ones. Stable for equal counts.
        execute_requests.sort_by_key(|(task_ref, mode)| {
            std::cmp::Reverse(dispatch_starvation_count(&dispatch_starvation_key(
                program_id, task_ref, *mode,
            )))
        });
        requests.append(&mut review_requests);
        requests.append(&mut execute_requests);
        requests.extend(coordination_requests(&initial));
        let mut receipts = Vec::new();
        let mut failures = Vec::new();
        for (task_ref, mode) in requests {
            // Earlier requests in this same pass may have occupied a member.
            let projection = self
                .agent_action_service()
                .project_snapshot(program_id)
                .map_err(|error| error.to_string())?;
            let trigger = AgentActionEnvelope {
                action_id: format!("worker-exit-reconcile:{program_id}:{}", projection.revision),
                actor: agentic_supervisor_actor(&projection, None),
                expected_revision: None,
                action: AgentAction::StateInspect(
                    harness_contract::agent_action::StateInspectInput {
                        query: None,
                        wait_for_workers: false,
                        scope_ref: None,
                        after_revision: None,
                        page_cursor: None,
                        entry_ref: None,
                    },
                ),
            };
            let context = AgenticDispatchContext {
                session_id: projection.session_id.clone(),
                turn_id: projection.turn_id.clone(),
                model_lease: projection.model_lease.clone(),
                permission_ceiling: projection.permission_ceiling,
                resource_scopes: projection.resource_scopes.clone(),
            };
            match self
                .dispatch_agentic_task(&projection, &task_ref, mode, &context, &trigger)
                .await
            {
                Ok(dispatched) => receipts.extend(dispatched),
                Err(error) => failures.push(format!("{task_ref}:{error}")),
            }
        }
        if failures.is_empty() {
            Ok(receipts)
        } else {
            Err(failures.join("; "))
        }
    }

    /// Common Native/Process terminal reconciliation. A typed decline or
    /// successful semantic action has already removed its own opportunity;
    /// only an abandoned current attempt is a physical failure here.
    pub(crate) async fn settle_abandoned_agentic_attempt(
        self: &Arc<Self>,
        packet: &AgentTaskPacket,
        reason: &str,
    ) -> Result<(), String> {
        use harness_contract::agent_action::AgentAttemptMode;
        let Some(binding) = packet.agentic_binding.as_ref() else {
            return Ok(());
        };
        let original = match self.graph_state_store().load(packet.graph_id()) {
            Ok(graph) => graph
                .nodes
                .iter()
                .find(|node| node.id == packet.node_id())
                .map(|node| serde_json::from_str::<AgentTaskPacket>(&node.payload_ref))
                .transpose()
                .map_err(|error| error.to_string())?
                .ok_or("Agent exit original node missing")?,
            Err(crate::execution_core::graph::ExecutionStateStoreError::NotFound { .. }) => {
                packet.clone()
            }
            Err(error) => return Err(error.to_string()),
        };
        if crate::agent_runtime::confirmed_run_exit(self.event_store(), &original)?.is_none() {
            return Err("Agent attempt awaits exact durable local exit".into());
        }
        if let AgenticExecutionFocus::Coordination { wake_ref } = &binding.focus {
            let projection = self
                .agent_action_service()
                .project_snapshot(&binding.program_id)
                .map_err(|error| error.to_string())?;
            let Some(attempt) = projection.coordination_attempt(packet.graph_id()) else {
                return Ok(());
            };
            if attempt.agent_id != binding.agent_id
                || attempt.membership_id != binding.membership_id
            {
                return Err("coordination_settlement_binding_mismatch".into());
            }
            let Some((_, wake)) = projection.coordination_wake_ref(wake_ref) else {
                return Err("coordination_wake_missing".into());
            };
            let task_ref = wake
                .intent
                .as_ref()
                .ok_or("coordination_intent_missing")?
                .task_ref
                .clone();
            let action = if projection.coordination_replied(
                wake_ref,
                packet.graph_id(),
                &binding.agent_id,
            ) {
                AgentAction::TaskRelease(harness_contract::agent_action::TaskReleaseInput {
                    expected_claim_generation: projection.tasks.get(&task_ref).map(|task| task.claim_generation),
                    task_ref,
                    reason: "coordination response committed".into(),
                })
            } else {
                AgentAction::TaskAttemptFail(harness_contract::agent_action::TaskAttemptFailInput {
                    task_ref,
                    execution_id: packet.graph_id().into(),
                    mode: AgentAttemptMode::Coordination,
                    reason: reason.into(),
                    retryable: false,
                })
            };
            let observation = self
                .submit_runtime_supervisor_action(&AgentActionEnvelope {
                    action_id: format!(
                        "runtime-coordination-settle:{}:{}",
                        projection.program_id,
                        packet.graph_id()
                    ),
                    actor: agentic_supervisor_actor(&projection, Some(packet.graph_id().into())),
                    expected_revision: Some(projection.revision),
                    action,
                })
                .await?;
            if observation.status != harness_contract::agent_action::AgentActionStatus::Applied {
                return Err(format!(
                    "coordination_settlement_rejected:{:?}",
                    observation.error
                ));
            }
            return Ok(());
        }
        let (task_ref, mode) = match &binding.focus {
            AgenticExecutionFocus::TaskExecute { task_ref } => {
                (task_ref, AgentAttemptMode::Execute)
            }
            AgenticExecutionFocus::TaskReview { task_ref } => (task_ref, AgentAttemptMode::Review),
            _ => return Ok(()),
        };
        let projection = self
            .agent_action_service()
            .project_snapshot(&binding.program_id)
            .map_err(|error| error.to_string())?;
        let Some(task) = projection.tasks.get(task_ref) else {
            return Ok(());
        };
        let registered = task
            .active_attempts
            .get(packet.graph_id())
            .is_some_and(|attempt| {
                attempt.agent_id == binding.agent_id
                    && attempt.mode == mode
                    && attempt.membership_id == binding.membership_id
            });
        let own_claim = mode == AgentAttemptMode::Execute
            && task.status == AgenticTaskStatus::Claimed
            && task.claimant.as_deref() == Some(binding.agent_id.as_str())
            && task.claim_execution_id.as_deref() == Some(packet.graph_id());
        if !registered && !own_claim {
            return Ok(());
        }
        if task.status == AgenticTaskStatus::Claimed && !own_claim {
            return Ok(());
        }
        if !matches!(
            task.status,
            AgenticTaskStatus::Published
                | AgenticTaskStatus::Rework
                | AgenticTaskStatus::Claimed
                | AgenticTaskStatus::Submitted
                | AgenticTaskStatus::CancelRequested
        ) {
            return Ok(());
        }
        if task.status == AgenticTaskStatus::CancelRequested {
            return if self.retry_agentic_run_exit(packet.graph_id()).await? {
                Ok(())
            } else {
                Err("Agent retirement awaits graph, exit or effect reconciliation".into())
            };
        }
        let mut envelope = agentic_attempt_settlement(
            &projection,
            task_ref,
            packet.graph_id(),
            mode,
            reason,
            true,
        );
        envelope.expected_revision = Some(projection.revision);
        #[cfg(test)]
        interleave_settlement_1112(self, &envelope);
        let observation = self.submit_runtime_supervisor_action(&envelope).await?;
        if observation.status != harness_contract::agent_action::AgentActionStatus::Applied {
            return Err(format!(
                "agentic_attempt_settlement_rejected:{:?}",
                observation.error
            ));
        }
        self.dispatch_agentic_followups(
            &envelope,
            AgenticDispatchContext {
                session_id: projection.session_id.clone(),
                turn_id: projection.turn_id.clone(),
                model_lease: projection.model_lease.clone(),
                permission_ceiling: projection.permission_ceiling,
                resource_scopes: projection.resource_scopes.clone(),
            },
        )
        .await?;
        Ok(())
    }

    /// Translate committed semantic collaboration work into real Agent
    /// execution graphs. Runtime selects one eligible low-load member per
    /// ready Task, but the invited Agent remains the sole owner of the first
    /// durable claim. Semantic reservation, results and completion therefore
    /// all come from the Agent's own action protocol.
    pub fn dispatch_agentic_followups<'dispatch>(
        self: &'dispatch Arc<Self>,
        envelope: &'dispatch AgentActionEnvelope,
        context: AgenticDispatchContext,
    ) -> std::pin::Pin<
        Box<
            dyn std::future::Future<Output = Result<Vec<AgenticDispatchReceipt>, String>>
                + Send
                + 'dispatch,
        >,
    > {
        Box::pin(self.dispatch_agentic_followups_inline(envelope, context))
    }

    async fn dispatch_agentic_followups_inline(
        self: &Arc<Self>,
        envelope: &AgentActionEnvelope,
        context: AgenticDispatchContext,
    ) -> Result<Vec<AgenticDispatchReceipt>, String> {
        let projection = self
            .agent_action_service()
            .project_snapshot(&envelope.actor.program_id)
            .map_err(|error| error.to_string())?;
        let mut requests = Vec::new();
        let mut cancellation_tasks = Vec::new();
        let observed_at_ms = now_ms();
        match &envelope.action {
            // Queries never create provider work. Mutations and startup
            // recovery feed the deterministic reconciler instead.
            AgentAction::StateInspect(_) => {}
            AgentAction::TaskPublish(_) => {
                if let Some(task_ref) = entity_ref_for_action(envelope) {
                    if task_is_ready(&projection, &task_ref) {
                        requests.push((task_ref, DispatchMode::Execute));
                    }
                }
            }
            AgentAction::AgentInvite(input) => {
                requests.extend(
                    projection
                        .tasks
                        .values()
                        .filter(|task| task.team_id == input.team_ref)
                        .filter(|task| task_ready_for_execution(task, observed_at_ms))
                        .filter(|task| dependencies_accepted(&projection, task))
                        .map(|task| (task.task_id.clone(), DispatchMode::Execute)),
                );
                requests.extend(
                    projection
                        .tasks
                        .values()
                        .filter(|task| task.status == AgenticTaskStatus::Submitted)
                        .map(|task| (task.task_id.clone(), DispatchMode::Review)),
                );
            }
            AgentAction::TaskSubmit(input) => {
                requests.push((input.task_ref.clone(), DispatchMode::Review));
            }
            AgentAction::TaskRelease(input) => {
                requests.push((input.task_ref.clone(), DispatchMode::Execute));
            }
            AgentAction::TaskSupersede(input) => {
                cancellation_tasks.push(input.task_ref.clone());
                requests.extend(
                    input
                        .replacement_task_refs
                        .iter()
                        .filter(|task_ref| task_is_ready(&projection, task_ref))
                        .cloned()
                        .map(|task_ref| (task_ref, DispatchMode::Execute)),
                );
            }
            AgentAction::TaskWithdraw(input) => {
                cancellation_tasks.push(input.task_ref.clone());
            }
            AgentAction::TaskReview(input) => match input.decision {
                harness_contract::agent_action::TaskReviewDecision::Accept => {
                    requests.extend(
                        projection
                            .tasks
                            .values()
                            .filter(|task| {
                                task.status == AgenticTaskStatus::Published
                                    && task.depends_on.contains(&input.task_ref)
                                    && dependencies_accepted(&projection, task)
                            })
                            .map(|task| (task.task_id.clone(), DispatchMode::Execute)),
                    );
                }
                harness_contract::agent_action::TaskReviewDecision::Challenge
                | harness_contract::agent_action::TaskReviewDecision::Rework => {
                    requests.push((input.task_ref.clone(), DispatchMode::Execute));
                }
            },
            AgentAction::TaskAttemptFail(input) => {
                if let Some(task) = projection.tasks.get(&input.task_ref) {
                    match input.mode {
                        harness_contract::agent_action::AgentAttemptMode::Execute
                            if task.status == AgenticTaskStatus::Rework =>
                        {
                            requests.push((input.task_ref.clone(), DispatchMode::Execute));
                        }
                        harness_contract::agent_action::AgentAttemptMode::Review
                            if task.status == AgenticTaskStatus::Submitted =>
                        {
                            requests.push((input.task_ref.clone(), DispatchMode::Review));
                        }
                        _ => {}
                    }
                }
            }
            AgentAction::MessagePublish(input) => {
                if let Some(intent) = input.intent.as_ref() {
                    // Intent is a typed wake signal, not an inferred prose
                    // command. Runtime merely re-runs normal readiness and
                    // admission; the receiving Agent still owns claim/replan.
                    if intent.kind == harness_contract::agent_action::TaskIntentKind::RequestHelp {
                        requests.extend(coordination_requests(&projection));
                    } else if task_is_ready(&projection, &intent.task_ref) {
                        requests.push((intent.task_ref.clone(), DispatchMode::Execute));
                    }
                }
            }
            _ => {}
        }
        if matches!(
            envelope.action,
            AgentAction::AgentInvite(_) | AgentAction::TaskRelease(_)
        ) {
            requests.extend(coordination_requests(&projection));
        }
        requests.sort_by(|left, right| left.0.cmp(&right.0).then(left.1.cmp(&right.1)));
        requests.dedup();

        // A retirement action is durable before this point.  A cancellation
        // command that races a restart therefore leaves the Task explicitly
        // `CancelRequested` and is retried by startup recovery; it must never
        // be reported as if the semantic retirement itself had failed.
        cancellation_tasks.sort();
        cancellation_tasks.dedup();
        if !cancellation_tasks.is_empty() {
            self.notify_agentic_followups();
        }

        let mut receipts = Vec::new();
        let mut deferred = Vec::new();
        for (task_ref, mode) in requests {
            match self
                .dispatch_agentic_task(&projection, &task_ref, mode, &context, envelope)
                .await
            {
                Ok(dispatched) => receipts.extend(dispatched),
                Err(error) => deferred.push(format!("{}:{}:{error}", mode.as_str(), task_ref)),
            }
        }
        if !deferred.is_empty() {
            return Err(format!(
                "Agent execution dispatch deferred after durable action commit; {} idempotent dispatch receipt(s) were committed and will be reused on retry: {}",
                receipts.len(),
                deferred.join(" | ")
            ));
        }
        Ok(receipts)
    }

    /// Make a semantic Task retirement control every physical execution that
    /// Runtime admitted for it.  The Program's attempt records cover both
    /// the pre-claim interval and independent review, so a retirement cannot
    /// leave a model or tool effect running behind a `Withdrawn` projection.
    async fn reconcile_agentic_task_cancellation(
        self: &Arc<Self>,
        projection: &AgenticProgramProjection,
        task_ref: &str,
        attempt_filter: Option<&str>,
    ) -> Result<RetirementProgress, String> {
        let Some(task) = projection.tasks.get(task_ref) else {
            return Err(format!("agentic_task_not_found:{task_ref}"));
        };
        if task.status != AgenticTaskStatus::CancelRequested {
            return Ok(RetirementProgress::Complete);
        }
        let mut attempts = task.active_attempts.values().cloned().collect::<Vec<_>>();
        // Old journals written before the effect outbox was introduced still
        // carry the execute fence.  This one-time recovery path does not make
        // that legacy representation authoritative for new work.
        if let Some(execution_id) = task.claim_execution_id.as_ref() {
            if !attempts
                .iter()
                .any(|attempt| &attempt.execution_id == execution_id)
            {
                attempts.push(AgenticTaskAttemptProjection {
                    execution_id: execution_id.clone(),
                    agent_id: task.claimant.clone().unwrap_or_default(),
                    membership_id: String::new(),
                    mode: harness_contract::agent_action::AgentAttemptMode::Execute,
                    generation: task.claim_generation,
                });
            }
        }
        attempts.retain(|attempt| {
            attempt_filter.is_none_or(|selected| attempt.execution_id == selected)
        });
        for attempt in &attempts {
            let terminal = match self
                .graph_state_store()
                .load_async(execution_graph_id(&attempt.execution_id))
                .await
            {
                Ok(graph) => {
                    #[cfg(test)]
                    self.retirement_cancel_gate_for_test(&graph).await;
                    self.cancel_execution_tree(
                        &attempt.execution_id,
                        "Agentic Task was withdrawn or superseded",
                    )
                    .await
                    .map_err(|error| error.to_string())?;
                    self.graph_state_store()
                        .load_async(execution_graph_id(&attempt.execution_id))
                        .await
                        .map(|graph| agentic_graph_is_terminal(&graph))
                        .map_err(|error| error.to_string())?
                }
                Err(crate::execution_core::graph::ExecutionStateStoreError::NotFound {
                    ..
                }) => false,
                Err(error) => return Err(error.to_string()),
            };
            if !terminal {
                return Ok(RetirementProgress::Pending);
            }
        }
        // All physical effects, including a legacy claim without an outbox
        // entry, must stop before any reducer can finalize retirement.
        for attempt in attempts {
            let current = self
                .agent_action_service()
                .project_snapshot(&projection.program_id)
                .map_err(|error| error.to_string())?;
            if !current.tasks.get(task_ref).is_some_and(|task| {
                task.active_attempts.contains_key(&attempt.execution_id)
                    || task.claim_execution_id.as_deref() == Some(attempt.execution_id.as_str())
            }) {
                continue;
            }
            if !self.retry_agentic_run_exit(&attempt.execution_id).await? {
                return Ok(RetirementProgress::Pending);
            }
        }
        let current = self
            .agent_action_service()
            .project_snapshot(&projection.program_id)
            .map_err(|error| error.to_string())?;
        Ok(
            if current
                .tasks
                .get(task_ref)
                .is_some_and(|task| task.status == AgenticTaskStatus::CancelRequested)
            {
                RetirementProgress::Pending
            } else {
                RetirementProgress::Complete
            },
        )
    }

    pub(crate) async fn retry_agentic_run_exit(
        self: &Arc<Self>,
        graph_id: &str,
    ) -> Result<bool, String> {
        use harness_contract::agent_action::{AgentActionStatus, AgentAttemptMode};
        let graph = match self
            .graph_state_store()
            .load_async(graph_id.to_string())
            .await
        {
            Ok(graph) => graph,
            Err(crate::execution_core::graph::ExecutionStateStoreError::NotFound { .. }) => {
                return Ok(false)
            }
            Err(error) => return Err(error.to_string()),
        };
        let mut settled = true;
        for node in graph.nodes.iter().filter(|node| {
            node.kind == harness_contract::execution_graph::ExecutionNodeKind::AgentTask
        }) {
            let mut packet: AgentTaskPacket =
                serde_json::from_str(&node.payload_ref).map_err(|error| error.to_string())?;
            let physical_attempt = graph.recovery_cursor.node_attempts.get(&node.id)
                .copied().filter(|attempt| *attempt > 0)
                .ok_or("Agent retirement current node attempt missing")?;
            self.graph_state_store().current_binding(&graph, &node.id, physical_attempt)
                .map_err(|error| error.to_string())?;
            packet.attempt = physical_attempt;
            let Some(binding) = packet.agentic_binding.as_ref() else {
                continue;
            };
            let (task_ref, mode) = match &binding.focus {
                AgenticExecutionFocus::TaskExecute { task_ref } => {
                    (task_ref, AgentAttemptMode::Execute)
                }
                AgenticExecutionFocus::TaskReview { task_ref } => {
                    (task_ref, AgentAttemptMode::Review)
                }
                _ => continue,
            };
            let projection = self
                .agent_action_service()
                .project_snapshot(&binding.program_id)
                .map_err(|error| error.to_string())?;
            let Some(task) = projection.tasks.get(task_ref) else {
                continue;
            };
            if task.status != AgenticTaskStatus::CancelRequested
                || (!task.active_attempts.contains_key(graph_id)
                    && task.claim_execution_id.as_deref() != Some(graph_id))
            {
                continue;
            }
            if !agentic_graph_is_terminal(&graph)
                || crate::agent_runtime::confirmed_run_exit(self.event_store(), &packet)?.is_none()
            {
                settled = false;
                continue;
            }
            if packet.graph_id() != graph.id
                || packet.node_id() != node.id
                || graph.recovery_cursor.node_attempts.get(&node.id) != Some(&packet.attempt)
            {
                return Err("Agent retirement packet no longer names the current attempt".into());
            }
            let original_binding = self
                .graph_state_store()
                .current_binding(&graph, &node.id, packet.attempt)
                .map_err(|error| error.to_string())?;
            let original_start = self
                .graph_state_store()
                .binding_start_position(&graph, &node.id, &original_binding)
                .map_err(|error| error.to_string())?
                .ok_or("Agent retirement original binding start missing")?;
            let original_attempt = task.active_attempts.get(graph_id).cloned();
            let original_claim = task.claim_execution_id.clone();
            self.cancel_execution_tree(graph_id, "Original Agent exited during Task retirement")
                .await
                .map_err(|error| error.to_string())?;
            // Terminal Graph truth and authenticated backend exit precede lease
            // closure. Re-enter the existing owner before consuming the durable
            // CancelRequested attempt that makes a failed closure retryable.
            self.execution_supervisor()
                .recover_graph(graph_id)
                .await
                .map_err(|error| {
                    format!("agentic_retirement_closure_pending:{graph_id}:{error}")
                })?;
            let current = self
                .graph_state_store()
                .load_async(graph_id)
                .await
                .map_err(|error| error.to_string())?;
            let current_binding = self
                .graph_state_store()
                .current_binding(&current, &node.id, packet.attempt)
                .map_err(|error| error.to_string())?;
            if !agentic_graph_is_terminal(&current)
                || current.recovery_cursor.node_attempts.get(&node.id) != Some(&packet.attempt)
                || current.lineage != graph.lineage
                || current.parent_execution != graph.parent_execution
                || current
                    .nodes
                    .iter()
                    .find(|candidate| candidate.id == node.id)
                    != Some(node)
                || current_binding != original_binding
                || self
                    .graph_state_store()
                    .binding_start_position(&current, &node.id, &current_binding)
                    .map_err(|error| error.to_string())?
                    != Some(original_start)
                || !self
                    .graph_state_store()
                    .binding_lease_closure(&current, &node.id, &current_binding, original_start)
                    .map_err(|error| error.to_string())?
            {
                return Err("Agent retirement original binding/closure changed or pending".into());
            }
            let projection = self
                .agent_action_service()
                .project_snapshot(&binding.program_id)
                .map_err(|error| error.to_string())?;
            let task = projection
                .tasks
                .get(task_ref)
                .ok_or("Agent retirement Task disappeared")?;
            if task.status == AgenticTaskStatus::Withdrawn && task.active_attempts.is_empty() {
                continue;
            }
            if task.status != AgenticTaskStatus::CancelRequested
                || task.active_attempts.get(graph_id) != original_attempt.as_ref()
                || task.claim_execution_id != original_claim
            {
                return Err("Agent retirement registered attempt changed during recovery".into());
            }
            let mut envelope = agentic_attempt_settlement(
                &projection,
                task_ref,
                graph_id,
                mode,
                "original Agent local exit and retirement reconciliation",
                false,
            );
            envelope.expected_revision = Some(projection.revision);
            #[cfg(test)]
            interleave_settlement_1112(self, &envelope);
            let observation = self.submit_runtime_supervisor_action(&envelope).await?;
            if observation.status != AgentActionStatus::Applied {
                return Err(format!(
                    "agentic_run_exit_retirement_not_settled:{graph_id}:{task_ref}:{:?}",
                    observation.error
                ));
            }
        }
        Ok(settled)
    }

    /// One directory address and one retained domain operation per pass. The
    /// cursor is only an address; the worker re-reads the original Task truth.
    pub(crate) fn admit_agentic_recovery_page(
        self: &Arc<Self>,
        cursor: &mut AgenticRecoveryCursor,
    ) -> Result<bool, String> {
        if cursor.program.is_none() {
            let page = self
                .event_store()
                .stream_ids_for_scope_kind_at_sequence_page(
                    crate::RuntimeEventScope::Program,
                    "agentic.program_opened",
                    1,
                    cursor.after_program.clone(),
                    1,
                )
                .map_err(|error| error.to_string())?;
            let Some((stream, sequence)) = page.into_iter().next() else {
                cursor.after_program = None;
                cursor.after_work = None;
                return Ok(false);
            };
            cursor.program = Some((sequence, stream));
        }
        let (_, stream) = cursor.program.as_ref().expect("directory address selected");
        let Some(program_id) = stream.strip_prefix("agentic-program:") else {
            cursor.advance_program();
            return Ok(true);
        };
        let program_id = program_id.to_string();
        let projection = match self.agent_action_service().project_snapshot(&program_id) {
            Ok(projection) => projection,
            Err(error) => {
                cursor.advance_program();
                return Err(error.to_string());
            }
        };
        if self
            .agent_action_service()
            .recovery_session_is_excluded(&projection.session_id)
        {
            cursor.advance_program();
            return Ok(true);
        }
        let coordination = coordination_requests(&projection);
        let candidate = projection
            .tasks
            .iter()
            .flat_map(|(task_ref, task)| {
                let mut attempts = task
                    .active_attempts
                    .keys()
                    .cloned()
                    .collect::<BTreeSet<_>>();
                attempts.extend(task.claim_execution_id.iter().cloned());
                // A task with no attempt still owes ready/review/coordination admission.
                if attempts.is_empty()
                    && (task.status == AgenticTaskStatus::CancelRequested
                        || (projection.status == super::super::program::AgenticProgramStatus::Open
                            && (task_ready_for_execution(task, now_ms())
                                || task.status == AgenticTaskStatus::Submitted
                                || coordination
                                    .iter()
                                    .any(|(selected, _)| selected == task_ref))))
                {
                    attempts.insert(String::new());
                }
                attempts
                    .into_iter()
                    .map(move |attempt| (task_ref.clone(), attempt))
            })
            .find(|work| cursor.after_work.as_ref().is_none_or(|after| work > after));
        let Some((task_ref, attempt)) = candidate else {
            cursor.advance_program();
            return Ok(true);
        };
        // Busy and Full preserve this first unadmitted address. In particular,
        // they do not move to the next Program and starve it on every rotation.
        let Some(flight) = DispatchFlight::acquire(
            self.agentic_dispatch_flights(),
            AGENTIC_RECOVERY_OWNER.to_string(),
        ) else {
            return Ok(false);
        };
        let expected = projection.tasks[&task_ref].clone();
        let weak = Arc::downgrade(self);
        let worker_program = program_id.clone();
        let worker_task = task_ref.clone();
        let worker_attempt = attempt.clone();
        let admitted = self.maintenance_supervisor().try_submit(
            AGENTIC_RECOVERY_OWNER.to_string(), async move {
                let _flight = flight;
                let Some(services) = weak.upgrade() else { return; };
                #[cfg(test)]
                let observe = |stage: &str, result: Option<&Result<Vec<AgenticDispatchReceipt>, String>>| {
                    if expected.status != AgenticTaskStatus::CancelRequested { return; }
                    let state = services.agent_action_service().project_snapshot(&worker_program)
                        .map(|projection| serde_json::json!({
                            "revision":projection.revision,"status":projection.status,
                            "task":projection.tasks.get(&worker_task).map(|task| serde_json::json!({
                                "status":task.status,"active_attempts":task.active_attempts,
                                "claim_execution_id":task.claim_execution_id,"pending_retirement":task.pending_retirement,
                            })),
                        })).unwrap_or_else(|error|serde_json::json!({"read_error":error.to_string()}));
                    let outcome = result.map(|result| match result {
                        Ok(receipts) => serde_json::json!({"ok":true,"receipt_count":receipts.len()}),
                        Err(error) => serde_json::json!({"ok":false,"error":error}),
                    });
                    eprintln!("R285_RETIREMENT_WORKER {}",serde_json::json!({
                        "stage":stage,"program":worker_program,"task":worker_task,"attempt":worker_attempt,
                        "expected_status":expected.status,"expected_active_attempts":expected.active_attempts,
                        "state":state,"result":outcome,
                    }));
                };
                #[cfg(test)]
                observe("entered",None);
                let result = services.recover_agentic_program_task(
                    &worker_program, &worker_task,
                    (!worker_attempt.is_empty()).then_some(worker_attempt.as_str()),
                    Some(&expected), &BTreeSet::new(),
                ).await;
                #[cfg(test)]
                observe("returned",Some(&result));
                if let Err(error) = result {
                    tracing::warn!(program_id = %worker_program, task_ref = %worker_task,
                        attempt = %worker_attempt, %error, "durable Agentic recovery remains pending");
                }
            },
        );
        if admitted.is_err() {
            return Ok(false);
        }
        cursor.after_work = Some((task_ref, attempt));
        Ok(true)
    }

    /// X11 (run130): settle every lapsed review attempt among `attempts`
    /// through the existing strand settlement (`settle_agentic_task_attempt`,
    /// which still gates on the confirmed durable run exit), record one
    /// durable event per settlement, and return how many were settled. An
    /// attempt the settlement refuses is left registered and logged: this
    /// path never forces an exit it cannot authenticate.
    pub(crate) async fn settle_lapsed_review_attempts(
        self: &Arc<Self>,
        projection: &AgenticProgramProjection,
        task_ref: &str,
        attempts: &[AgenticTaskAttemptProjection],
    ) -> Result<usize, String> {
        let mut settled = 0usize;
        for attempt in attempts {
            if attempt.mode != harness_contract::agent_action::AgentAttemptMode::Review {
                continue;
            }
            let projection = self
                .agent_action_service()
                .project_snapshot(&projection.program_id)
                .map_err(|error| error.to_string())?;
            let Some(task) = projection.tasks.get(task_ref) else {
                return Ok(settled);
            };
            // Only what is still registered: the caller's list is a snapshot,
            // and an attempt settled meanwhile (or by its own completion)
            // is not this pass's business.
            if !task.active_attempts.contains_key(&attempt.execution_id) {
                continue;
            }
            let graph_terminal = match self
                .graph_state_store()
                .load(execution_graph_id(&attempt.execution_id))
            {
                Ok(graph) => agentic_graph_is_terminal(&graph),
                Err(crate::execution_core::graph::ExecutionStateStoreError::NotFound {
                    ..
                }) => false,
                Err(error) => {
                    tracing::warn!(
                        program_id = %projection.program_id,
                        task_ref,
                        execution_id = %attempt.execution_id,
                        %error,
                        "review attempt graph unreadable: its lease is judged live"
                    );
                    false
                }
            };
            let Some(lease) =
                lapsed_review_attempt_lease(task, attempt, graph_terminal, now_ms())
            else {
                continue;
            };
            // The reason carries the attempt's own identity: each new
            // attempt has a new execution id, so a dead reviewer is never
            // misread as "the same failure repeated" by the failure reducer.
            let reason = format!(
                "dead reviewer: {lease}; reviewer={} attempt_generation={}",
                attempt.agent_id, attempt.generation
            );
            self.settle_agentic_task_attempt(
                &projection,
                task_ref,
                &attempt.execution_id,
                harness_contract::agent_action::AgentAttemptMode::Review,
                &reason,
                true,
            )
            .await?;
            settled += 1;
            tracing::info!(
                program_id = %projection.program_id,
                task_ref,
                execution_id = %attempt.execution_id,
                reviewer = %attempt.agent_id,
                lease,
                "agentic dispatch settled a lapsed review attempt before re-dispatch"
            );
            self.record_lapsed_review_attempt_settlement(
                &projection,
                task_ref,
                attempt,
                lease,
            );
        }
        Ok(settled)
    }

    fn record_lapsed_review_attempt_settlement(
        &self,
        projection: &AgenticProgramProjection,
        task_ref: &str,
        attempt: &AgenticTaskAttemptProjection,
        lease: &str,
    ) {
        let stream_id = format!("agentic-dispatch:{}", projection.program_id);
        let idempotency_key = format!(
            "review-settle:{}:{}:{}",
            projection.program_id, task_ref, attempt.execution_id
        );
        let event = crate::RuntimeTransactionEventInput {
            event: crate::RuntimeEventInput {
                stream_id: stream_id.clone(),
                scope: crate::RuntimeEventScope::Relation,
                kind: REVIEW_ATTEMPT_SETTLED_EVENT_KIND.to_string(),
                status: Some("settled".to_string()),
                actor: Some("runtime.agentic-dispatch".to_string()),
                refs: Vec::new(),
                payload: serde_json::json!({
                    "program_id": projection.program_id,
                    "task_ref": task_ref,
                    "execution_id": attempt.execution_id,
                    "reviewer": attempt.agent_id,
                    "attempt_generation": attempt.generation,
                    "lease": lease,
                }),
            },
            idempotency_key: Some(idempotency_key.clone()),
            schema_version: 1,
        };
        let store = self.event_store();
        let expected = match store.stream_revision(&stream_id) {
            Ok(revision) => revision,
            Err(error) => {
                tracing::debug!(%error, "review attempt settlement record not appended");
                return;
            }
        };
        if let Err(error) = store.append_transaction(crate::AppendTransactionRequest {
            transaction_id: idempotency_key,
            expected_streams: vec![crate::ExpectedStreamRevision {
                stream_id: stream_id.clone(),
                expected_revision: expected,
            }],
            events: vec![event],
        }) {
            tracing::debug!(%error, "review attempt settlement record not appended");
        }
    }

    async fn settle_agentic_task_attempt(
        self: &Arc<Self>,
        projection: &AgenticProgramProjection,
        task_ref: &str,
        execution_id: &str,
        mode: harness_contract::agent_action::AgentAttemptMode,
        reason: &str,
        retryable: bool,
    ) -> Result<(), String> {
        let projection = self
            .agent_action_service()
            .project_snapshot(&projection.program_id)
            .map_err(|error| error.to_string())?;
        if projection
            .tasks
            .get(task_ref)
            .is_some_and(|task| task.status == AgenticTaskStatus::CancelRequested)
        {
            if mode == harness_contract::agent_action::AgentAttemptMode::Coordination {
                return Err("Coordination retirement awaits its original owner".into());
            }
            return if self
                .retry_agentic_run_exit(execution_graph_id(execution_id))
                .await?
            {
                Ok(())
            } else {
                Err("Agent retirement awaits original binding closure".into())
            };
        }
        let graph = self
            .graph_state_store()
            .load(execution_graph_id(execution_id))
            .map_err(|error| error.to_string())?;
        let mut packets = graph.nodes.iter().filter(|node| {
            node.kind == harness_contract::execution_graph::ExecutionNodeKind::AgentTask
        });
        let node = packets
            .next()
            .ok_or("Agent attempt has no original packet")?;
        if packets.next().is_some() {
            return Err("Agent attempt original packet is ambiguous".into());
        }
        let packet: AgentTaskPacket =
            serde_json::from_str(&node.payload_ref).map_err(|error| error.to_string())?;
        if crate::agent_runtime::confirmed_run_exit(self.event_store(), &packet)?.is_none() {
            return Err("Agent attempt awaits original durable local exit".into());
        }
        let mut envelope = agentic_attempt_settlement(
            &projection,
            task_ref,
            execution_id,
            mode,
            reason,
            retryable,
        );
        envelope.expected_revision = Some(projection.revision);
        #[cfg(test)]
        interleave_settlement_1112(self, &envelope);
        let observation = self.submit_runtime_supervisor_action(&envelope).await?;
        if observation.status != harness_contract::agent_action::AgentActionStatus::Applied {
            return Err(format!(
                "agentic_attempt_settlement_rejected:{}",
                observation
                    .error
                    .map(|error| error.code)
                    .unwrap_or_else(|| "unknown".to_string())
            ));
        }
        Ok(())
    }

    /// Reconcile all durable open Programs after graph recovery. This closes
    /// the crash window between an Agent action commit and physical graph
    /// admission without depending on a model or browser poll.
    pub async fn recover_agentic_programs_on_startup(
        self: &Arc<Self>,
    ) -> Result<Vec<AgenticDispatchReceipt>, String> {
        let excluded_sessions = BTreeSet::new();
        self.recover_agentic_programs_on_startup_excluding_sessions(&excluded_sessions)
            .await
    }

    /// Periodic reconciliation for every open Program: re-admit durable ready
    /// work and settle stranded attempts / outstanding cancellations. This is
    /// the recovery path for a deferred physical dispatch that no worker exit
    /// or model action will retrigger -- e.g. an invited member that had not
    /// started, or a Task that was `Submitted` while its independent Review
    /// graph was never admitted. `DispatchFlight` keeps it idempotent.
    pub async fn reconcile_open_agentic_programs(self: &Arc<Self>) -> Result<usize, String> {
        let excluded_sessions = BTreeSet::new();
        let receipts = self
            .recover_agentic_programs_on_startup_excluding_sessions(&excluded_sessions)
            .await?;
        Ok(receipts.len())
    }

    /// Reconcile open Programs only after their owning Session has hydrated.
    /// Programs for excluded Sessions remain durable and untouched for retry.
    pub async fn recover_agentic_programs_on_startup_excluding_sessions(
        self: &Arc<Self>,
        excluded_sessions: &BTreeSet<String>,
    ) -> Result<Vec<AgenticDispatchReceipt>, String> {
        // Startup retains the original full inventory validation: malformed
        // openings must fail startup, while other Programs still recover.
        // The hot lane alone uses the bounded canonical opening directory.
        let streams = self
            .event_store()
            .stream_ids_for_scope(crate::RuntimeEventScope::Program)
            .map_err(|error| error.to_string())?;
        let mut receipts = Vec::new();
        let mut failures = Vec::new();
        let mut deferred = Vec::new();
        for stream in streams {
            let Some(program_id) = stream.strip_prefix("agentic-program:") else {
                continue;
            };
            let snapshot = match self.agent_action_service().project_snapshot(program_id) {
                Ok(snapshot) => snapshot,
                Err(error) => {
                    failures.push(format!("{program_id}:{error}"));
                    continue;
                }
            };
            for task_ref in snapshot.tasks.keys() {
                match self
                    .recover_agentic_program_task(
                        program_id,
                        task_ref,
                        None,
                        None,
                        excluded_sessions,
                    )
                    .await
                {
                    Ok(dispatched) => receipts.extend(dispatched),
                    Err(error) => {
                        let named = format!("{program_id}:{task_ref}:{error}");
                        if startup_followup_is_deferred(&error) {
                            deferred.push(named);
                        } else {
                            failures.push(named);
                        }
                    }
                }
            }
            // A Goal parked in `completion_waiting` owes a review that no Task
            // dispatch can produce. Startup used to reconcile Tasks only, so a
            // resumed gateway left the waiting Objective undriven forever
            // (run118 copies: only `agent.requeued_recovery` appeared). Wake it;
            // a Session owner that is not live defers instead of failing boot.
            // Waiting Goals are reconciled by the dedicated startup pass
            // (`recover_agentic_program_waits_on_startup_excluding_sessions`, called
            // from `reconcile_agentic_startup`); this Task-only pass must not grow a
            // second, duplicate wait path.
        }
        if !failures.is_empty() {
            return Err(format!(
                "Agent-first startup dispatch reconciliation failed for {} followup(s) after {} idempotent dispatch receipt(s): {}",
                failures.len(), receipts.len(), failures.join("; "),
            ));
        }
        if !deferred.is_empty() {
            // A followup whose Session owner is not live waits for that session's
            // next root turn (continuation.rs); it must never keep the Runtime
            // from starting (fork experiment 2026-11-24: three pending reviews
            // made the gateway unbootable).
            tracing::warn!(
                deferred = deferred.len(),
                "startup_followups_deferred_until_session_owner_returns"
            );
        }
        Ok(receipts)
    }

    pub(crate) async fn recover_agentic_program_task(
        self: &Arc<Self>,
        program_id: &str,
        task_ref: &str,
        attempt_filter: Option<&str>,
        expected_task: Option<&AgenticTaskProjection>,
        excluded_sessions: &BTreeSet<String>,
    ) -> Result<Vec<AgenticDispatchReceipt>, String> {
        let mut receipts = Vec::new();
        let mut failures = Vec::new();
        if let Some(expected) = expected_task {
            let current = self
                .agent_action_service()
                .project_snapshot(program_id)
                .map_err(|error| error.to_string())?;
            let Some(task) = current.tasks.get(task_ref) else {
                return Ok(receipts);
            };
            if task.active_attempts != expected.active_attempts
                || task.claim_execution_id != expected.claim_execution_id
                || task.claim_generation != expected.claim_generation
                || task.review_generation != expected.review_generation
            {
                return Err(
                    "queued Agentic recovery no longer names the registered attempt".into(),
                );
            }
        }
        let mut projection = self
            .agent_action_service()
            .project_snapshot(program_id)
            .map_err(|error| error.to_string())?;
        if excluded_sessions.contains(&projection.session_id)
            || self
                .agent_action_service()
                .recovery_session_is_excluded(&projection.session_id)
        {
            return Ok(receipts);
        }
        let cancellation_tasks = projection
            .tasks
            .values()
            .filter(|task| {
                task.task_id == task_ref && task.status == AgenticTaskStatus::CancelRequested
            })
            .map(|task| task.task_id.clone())
            .collect::<Vec<_>>();
        let mut cancellation_reconciled = false;
        for task_ref in cancellation_tasks {
            let progress = self.reconcile_agentic_task_cancellation(&projection, &task_ref, attempt_filter)
                    .await
                    .map_err(|error| {
                        format!(
                            "startup cancellation reconciliation failed for Program {program_id}, Task {task_ref}: {error}"
                        )
                    })?;
            if progress == RetirementProgress::Pending {
                return Ok(receipts);
            }
            cancellation_reconciled = true;
        }
        if cancellation_reconciled {
            projection = self
                .agent_action_service()
                .project_snapshot(program_id)
                .map_err(|error| error.to_string())?;
        }
        if projection
            .tasks
            .get(task_ref)
            .is_some_and(|task| task.status == AgenticTaskStatus::CancelRequested)
        {
            return Ok(receipts);
        }
        if projection.status != super::super::program::AgenticProgramStatus::Open {
            return Ok(receipts);
        }
        // An admitted graph that is terminal (or was never persisted)
        // cannot remain an invisible outbox entry.  Settle it through the
        // same Supervisor action used by normal worker failure so later
        // dispatch is based on durable Task truth, never stale memory.
        let stranded_attempts = projection
            .tasks
            .values()
            .filter(|task| task.task_id == task_ref)
            .flat_map(|task| {
                task.active_attempts
                    .values()
                    .cloned()
                    .map(move |attempt| (task.task_id.clone(), attempt))
            })
            .filter(|(_, attempt)| {
                attempt_filter.is_none_or(|selected| attempt.execution_id == selected)
            })
            .collect::<Vec<_>>();
        let mut stranded_attempts = stranded_attempts;
        let mut settled_attempt = false;
        for (task_ref, attempt) in stranded_attempts {
            projection = self
                .agent_action_service()
                .project_snapshot(program_id)
                .map_err(|error| error.to_string())?;
            if projection
                .tasks
                .get(&task_ref)
                .is_some_and(|task| task.status == AgenticTaskStatus::CancelRequested)
            {
                if attempt.mode == harness_contract::agent_action::AgentAttemptMode::Coordination
                    || !self
                        .retry_agentic_run_exit(execution_graph_id(&attempt.execution_id))
                        .await?
                {
                    return Ok(receipts); // Real retirement remains durable and pending.
                }
                settled_attempt = true;
                continue;
            }
            let reason = match self
                .graph_state_store()
                .load_async(execution_graph_id(&attempt.execution_id))
                .await
            {
                Ok(graph) if !agentic_graph_is_terminal(&graph) => continue,
                Ok(_) => "startup recovered a terminal Agent graph with an unsettled Task attempt",
                Err(crate::execution_core::graph::ExecutionStateStoreError::NotFound {
                    ..
                }) => {
                    if attempt.mode
                        == harness_contract::agent_action::AgentAttemptMode::Coordination
                        && projection
                            .coordination_wake(attempt.generation)
                            .is_some_and(|(_, wake)| projection.coordination_request_current(wake))
                        && projection
                            .coordination_team_id_for(&attempt.agent_id, attempt.generation)
                            .and_then(|team| projection.membership_for(&attempt.agent_id, team))
                            .is_some_and(|membership| {
                                membership.membership_id == attempt.membership_id
                            })
                    {
                        // The durable registration is not consumption by a
                        // model. Preserve it for the same graph factory.
                        continue;
                    }
                    if attempt.mode == harness_contract::agent_action::AgentAttemptMode::Review {
                        // No Graph/packet/local exit exists to settle. Preserve
                        // this registration and let the original dispatcher
                        // authenticate and admit that same unconsumed review.
                        continue;
                    }
                    "startup recovered an Agent attempt whose graph was never admitted"
                }
                Err(error) => return Err(error.to_string()),
            };
            if attempt.mode == harness_contract::agent_action::AgentAttemptMode::Coordination
                && projection
                    .coordination_wake(attempt.generation)
                    .is_some_and(|(_, wake)| {
                        projection.coordination_replied(
                            &wake.entry_id,
                            &attempt.execution_id,
                            &attempt.agent_id,
                        )
                    })
            {
                let release = AgentActionEnvelope {
                    action_id: format!(
                        "startup-coordination-reply:{}:{}",
                        program_id, attempt.execution_id
                    ),
                    actor: agentic_supervisor_actor(
                        &projection,
                        Some(attempt.execution_id.clone()),
                    ),
                    expected_revision: Some(projection.revision),
                    action: AgentAction::TaskRelease(
                        harness_contract::agent_action::TaskReleaseInput {
                            task_ref: task_ref.clone(),
                            reason: "recovered durable coordination reply".into(),
                            expected_claim_generation: projection.tasks.get(&task_ref).map(|task| task.claim_generation),
                        },
                    ),
                };
                let observation = self.submit_runtime_supervisor_action(&release).await?;
                if observation.status != harness_contract::agent_action::AgentActionStatus::Applied
                {
                    return Err(format!(
                        "coordination reply recovery rejected: {:?}",
                        observation.error
                    ));
                }
                settled_attempt = true;
                continue;
            }
            self.settle_agentic_task_attempt(
                &projection,
                &task_ref,
                &attempt.execution_id,
                attempt.mode,
                reason,
                true,
            )
            .await?;
            settled_attempt = true;
        }
        if settled_attempt {
            projection = self
                .agent_action_service()
                .project_snapshot(program_id)
                .map_err(|error| error.to_string())?;
        }
        // An Agent claim is the durable reservation for its physical
        // execution. If Runtime died after that model-authored claim was
        // committed, release a missing/terminal graph immediately instead of making the
        // Program wait for lease expiry. A non-terminal graph is left to
        // the execution supervisor's recovery path; its actual Agent
        // worker owns the rolling claim heartbeat for exactly its future.
        let orphaned_claims = projection
            .tasks
            .values()
            .filter(|task| task.task_id == task_ref && task.status == AgenticTaskStatus::Claimed)
            .filter(|task| task.active_attempts.is_empty())
            .filter_map(|task| {
                task.claim_execution_id.as_ref().map(|execution_id| {
                    (
                        task.task_id.clone(),
                        execution_graph_id(&execution_id).to_string(),
                        task.claim_generation,
                    )
                })
            })
            .collect::<Vec<_>>();
        let mut released_orphan = false;
        for (task_ref, execution_id, claim_generation) in orphaned_claims {
            // Same namespace translation as the heartbeat: this id is the one
            // the Agent was admitted under, which is an agent-run id.
            // A claim with no attempt record has no admitted physical owner:
            // dispatch writes the attempt in the same transaction as the
            // claim, so an empty attempt set means the only remaining owner is
            // the durable Task projection. Release it instead of consulting a
            // lease graph that no worker is driving.
            let recovery_reason = "startup recovered a claim with no admitted physical attempt";
            let release = AgentActionEnvelope {
                action_id: format!("startup-release-orphan:{task_ref}:{execution_id}"),
                actor: harness_contract::agent_action::AgentActorBinding {
                    original_execution: None,
                    objective_id: projection.objective_id.clone(),
                    program_id: projection.program_id.clone(),
                    session_id: projection.session_id.clone(),
                    turn_id: projection.turn_id.clone(),
                    root_execution_id: projection.root_execution_id.clone(),
                    required_team_count: projection.required_team_count,
                    exact_team_count: projection.exact_team_count,
                    objective_summary: projection.objective_summary.clone(),
                    model_lease: projection.model_lease.clone(),
                    permission_ceiling: Some(projection.permission_ceiling),
                    resource_scopes: projection.resource_scopes.clone(),
                    actor_id: "runtime.program-supervisor".to_string(),
                    kind: harness_contract::agent_action::AgentActorKind::Supervisor,
                    execution_id: Some(execution_id),
                    team_id: None,
                    agent_id: None,
                },
                expected_revision: Some(projection.revision),
                action: AgentAction::TaskRelease(
                    harness_contract::agent_action::TaskReleaseInput {
                        task_ref,
                        reason: recovery_reason.to_string(),
                        expected_claim_generation: Some(claim_generation),
                    },
                ),
            };
            let observation = self.submit_runtime_supervisor_action(&release).await?;
            if observation.status != harness_contract::agent_action::AgentActionStatus::Applied {
                return Err(format!(
                    "orphaned claim recovery was rejected: {:?}",
                    observation.error
                ));
            }
            released_orphan = true;
        }
        if released_orphan {
            projection = self
                .agent_action_service()
                .project_snapshot(program_id)
                .map_err(|error| error.to_string())?;
        }
        let context = AgenticDispatchContext {
            session_id: projection.session_id.clone(),
            turn_id: projection.turn_id.clone(),
            model_lease: projection.model_lease.clone(),
            permission_ceiling: projection.permission_ceiling,
            resource_scopes: projection.resource_scopes.clone(),
        };
        let trigger = AgentActionEnvelope {
            action_id: format!("startup-reconcile:{}:{}", program_id, projection.revision),
            actor: harness_contract::agent_action::AgentActorBinding {
                original_execution: None,
                objective_id: projection.objective_id.clone(),
                program_id: projection.program_id.clone(),
                session_id: projection.session_id.clone(),
                turn_id: projection.turn_id.clone(),
                root_execution_id: projection.root_execution_id.clone(),
                required_team_count: projection.required_team_count,
                exact_team_count: projection.exact_team_count,
                objective_summary: projection.objective_summary.clone(),
                model_lease: projection.model_lease.clone(),
                permission_ceiling: Some(projection.permission_ceiling),
                resource_scopes: projection.resource_scopes.clone(),
                actor_id: "runtime.program-supervisor".to_string(),
                kind: harness_contract::agent_action::AgentActorKind::Supervisor,
                execution_id: None,
                team_id: None,
                agent_id: None,
            },
            expected_revision: None,
            action: AgentAction::StateInspect(harness_contract::agent_action::StateInspectInput {
                query: None,
                wait_for_workers: false,
                scope_ref: None,
                after_revision: None,
                page_cursor: None,
                entry_ref: None,
            }),
        };
        let observed_at_ms = now_ms();
        let mut requests = projection
            .tasks
            .values()
            .filter(|task| {
                task.task_id == task_ref
                    && task_ready_for_execution(task, observed_at_ms)
                    && dependencies_accepted(&projection, task)
            })
            .map(|task| (task.task_id.clone(), DispatchMode::Execute))
            .chain(
                projection
                    .tasks
                    .values()
                    .filter(|task| {
                        task.task_id == task_ref && task.status == AgenticTaskStatus::Submitted
                    })
                    .map(|task| (task.task_id.clone(), DispatchMode::Review)),
            )
            .collect::<Vec<_>>();
        requests.sort();
        requests.extend(
            coordination_requests(&projection)
                .into_iter()
                .filter(|(task, _)| task == task_ref),
        );
        requests.dedup();
        for (task_ref, mode) in requests {
            match self
                .dispatch_agentic_task(&projection, &task_ref, mode, &context, &trigger)
                .await
            {
                Ok(dispatched) => receipts.extend(dispatched),
                Err(error) => {
                    tracing::warn!(
                        program_id,
                        task_ref,
                        mode = mode.as_str(),
                        %error,
                        "startup recovery failed one Agent-first followup"
                    );
                    failures.push(format!(
                        "program={program_id},task={task_ref},mode={}: {error}",
                        mode.as_str()
                    ));
                }
            }
        }
        if !failures.is_empty() {
            return Err(failures.join("; "));
        }
        Ok(receipts)
    }

    /// A registered review is an outbox obligation, not evidence that its
    /// Agent started. Only the exact current registration with no Graph history
    /// may re-enter the original factory; every existing Graph keeps FlightBusy.
    pub(super) async fn unadmitted_review_registration(
        &self,
        projection: &AgenticProgramProjection,
        task: &AgenticTaskProjection,
    ) -> Result<Option<AgenticTaskAttemptProjection>, String> {
        use harness_contract::agent_action::AgentAttemptMode;
        let mut reviews = task
            .active_attempts
            .values()
            .filter(|attempt| attempt.mode == AgentAttemptMode::Review);
        let Some(attempt) = reviews.next() else {
            return Ok(None);
        };
        if reviews.next().is_some() {
            return Err("agentic_review_registration_ambiguous".into());
        }
        if task.status != AgenticTaskStatus::Submitted
            || attempt.generation != task.review_generation
            || attempt.execution_id
                != deterministic_graph_id(
                    &projection.program_id,
                    &task.task_id,
                    &attempt.agent_id,
                    DispatchMode::Review,
                    task.review_generation,
                )
            || !eligible_members(projection, task, DispatchMode::Review)
                .iter()
                .any(|member| member.agent_id == attempt.agent_id)
            || projection
                .dispatch_team_id_for(&attempt.agent_id, task, true)
                .is_none_or(|team| {
                    attempt.membership_id
                        != AgenticProgramProjection::membership_id(&attempt.agent_id, team)
                })
        {
            return Err("agentic_review_registration_identity_mismatch".into());
        }
        match self
            .graph_state_store()
            .load_current_async(&attempt.execution_id)
            .await
        {
            Ok(_) => Ok(None),
            Err(crate::execution_core::graph::ExecutionStateStoreError::NotFound { .. }) => {
                // A corrupt/unreadable recorded graph is never treated as a
                // never-admitted invocation, nor does absence authorize an exit.
                let revision = self
                    .event_store()
                    .stream_revision(&attempt.execution_id)
                    .map_err(|error| format!("agentic_review_registration_history_read:{error}"))?;
                if revision != 0 {
                    return Err("agentic_review_registration_graph_history_present".into());
                }
                Ok(Some(attempt.clone()))
            }
            Err(error) => Err(format!(
                "agentic_review_registration_graph_read:{}:{error}",
                attempt.execution_id
            )),
        }
    }

    pub(super) async fn dispatch_agentic_task(
        self: &Arc<Self>,
        projection: &AgenticProgramProjection,
        task_ref: &str,
        mode: DispatchMode,
        context: &AgenticDispatchContext,
        trigger: &AgentActionEnvelope,
    ) -> Result<Vec<AgenticDispatchReceipt>, String> {
        self.dispatch_agentic_task_inner(projection, task_ref, mode, context, trigger, 1, 1)
            .await
    }

    /// `settlement_budget` bounds how many times one call chain may settle
    /// its lapsed review attempts and re-enter (X11); the public entry allows one.
    async fn dispatch_agentic_task_inner(
        self: &Arc<Self>,
        projection: &AgenticProgramProjection,
        task_ref: &str,
        mode: DispatchMode,
        context: &AgenticDispatchContext,
        _trigger: &AgentActionEnvelope,
        settlement_budget: u8,
        invitation_budget: u8,
    ) -> Result<Vec<AgenticDispatchReceipt>, String> {
        self.ensure_session_recovery_admitted(&projection.session_id)
            .map_err(|error| error.to_string())?;
        // Multi-task action/startup passes may carry a semantic snapshot
        // from before their previous dispatch. Availability is always read
        // from the current durable Program, then fenced again at append.
        // Read before any decline so every record can name the Task's real
        // status instead of a placeholder.
        let availability = self
            .agent_action_service()
            .project_snapshot(&projection.program_id)
            .map_err(|error| error.to_string())?;
        let task = availability
            .tasks
            .get(task_ref)
            .ok_or_else(|| format!("agentic_task_not_found:{task_ref}"))?;
        // Program status is business truth, not renewed execution authority.
        // Late submissions and startup recovery must respect the owning root's
        // terminal fence, even when its business objective remains unresolved.
        let root_graph = if let Some(root_id) = projection.root_execution_id.as_deref() {
            let graph = self
                .graph_state_store()
                .load_async(root_id)
                .await
                .map_err(|error| format!("agentic_dispatch_root_unavailable:{root_id}:{error}"))?;
            if agentic_graph_is_terminal(&graph) {
                // An owed review is not new business work. The fence exists so a
                // root that already left cannot have fresh execution started in
                // its name; it must not also strand the Program's only closure
                // authority. A Submitted Task's deliverable is already in, the
                // root commissioned that Task, and review is the single action
                // that can retire it. Refusing the review here leaves the Program
                // permanently open with no actor able to close it - one live run
                // recorded exactly two `review / root_graph_terminal` declines
                // after its root concluded, and zero Tasks ever reached Accepted.
                if !owed_review_survives_root_terminal(mode, task.status) {
                    return self
                        .decline_dispatch(
                            &projection.program_id,
                            task_ref,
                            mode,
                            crate::agentic::action_service::AgenticDispatchDeclineReason::RootGraphTerminal,
                            &task_status_str(task.status),
                            0,
                            0,
                            0,
                            task.review_generation,
                        );
                }
            }
            Some(graph)
        } else {
            None
        };
        let coordination_wake = if let DispatchMode::Coordination(revision) = mode {
            let Some((_, wake)) = availability.coordination_wake(revision) else {
                return self.decline_dispatch(
                    &projection.program_id,
                    task_ref,
                    mode,
                    crate::agentic::action_service::AgenticDispatchDeclineReason::CoordinationWakeAbsent,
                    &task_status_str(task.status),
                    0,
                    0,
                    0,
                    task.review_generation,
                );
            };
            if wake
                .intent
                .as_ref()
                .is_none_or(|intent| intent.task_ref != task_ref)
                || !availability.coordination_request_current(wake)
                || wake
                    .coordination
                    .as_ref()
                    .is_some_and(|consumption| consumption.settled)
            {
                // Three different faults share this branch; name which one held
                // rather than collapsing them into "coordination declined".
                let reason = if wake
                    .intent
                    .as_ref()
                    .is_none_or(|intent| intent.task_ref != task_ref)
                {
                    crate::agentic::action_service::AgenticDispatchDeclineReason::CoordinationIntentMismatch
                } else if !availability.coordination_request_current(wake) {
                    crate::agentic::action_service::AgenticDispatchDeclineReason::CoordinationNotCurrent
                } else {
                    crate::agentic::action_service::AgenticDispatchDeclineReason::CoordinationAlreadySettled
                };
                return self.decline_dispatch(
                    &projection.program_id,
                    task_ref,
                    mode,
                    reason,
                    &task_status_str(task.status),
                    0,
                    0,
                    0,
                    task.review_generation,
                );
            }
            Some(wake)
        } else {
            None
        };
        let resumed = coordination_wake.and_then(|wake| wake.coordination.as_ref());
        let review_resume = if mode == DispatchMode::Review {
            self.unadmitted_review_registration(&availability, task)
                .await?
        } else {
            None
        };
        let resumed_identity = resumed
            .map(|resume| (resume.execution_id.as_str(), resume.agent_id.as_str()))
            .or_else(|| {
                review_resume
                    .as_ref()
                    .map(|resume| (resume.execution_id.as_str(), resume.agent_id.as_str()))
            });
        // Recompile unconsumed work from the current causal Program snapshot,
        // keeping the original execution/member identity and current authority.
        let projection = if review_resume.is_some() {
            availability.as_ref()
        } else {
            projection
        };
        if match mode {
            DispatchMode::Execute => !task_is_ready(&availability, task_ref),
            DispatchMode::Review => task.status != AgenticTaskStatus::Submitted,
            DispatchMode::Coordination(_) => false,
        } {
            // The single most important decline to be able to read: a Review that
            // never ran because the Task was not `Submitted` looks exactly like a
            // Review that was never requested.
            return self.decline_dispatch(
                &projection.program_id,
                task_ref,
                mode,
                crate::agentic::action_service::AgenticDispatchDeclineReason::ModeStateMismatch,
                &task_status_str(task.status),
                0,
                0,
                0,
                task.review_generation,
            );
        }
        let attempt_mode = mode.attempt_mode();
        if task.active_attempts.values().any(|attempt| {
            attempt.mode == attempt_mode
                && resumed_identity.is_none_or(|(execution, _)| execution != attempt.execution_id)
        }) {
            // An attempt for this very mode is already in flight, so a second
            // dispatch would be the duplicate the guard exists to prevent.
            // X11 (run130): when no member could take this review even once
            // the flight frees, the deferral is a dead end - invite one distinct
            // reviewer (idempotent) instead of silently declining forever.
            if mode == DispatchMode::Review {
                // X11: a reviewer that died leaves its attempt registered, and
                // this branch then declines forever while nobody frees it.
                // Settle the lapsed ones through the existing strand settlement
                // first, so the invitation below (and the next dispatch) finds
                // the mode free instead of a dead occupant.
                let in_flight = task
                    .active_attempts
                    .values()
                    .filter(|attempt| {
                        attempt.mode == attempt_mode
                            && resumed_identity
                                .is_none_or(|(execution, _)| execution != attempt.execution_id)
                    })
                    .cloned()
                    .collect::<Vec<_>>();
                let settled = self
                    .settle_lapsed_review_attempts(&projection, &task.task_id, &in_flight)
                    .await;
                let settled_count = match &settled {
                    Ok(count) => *count,
                    Err(error) => {
                        tracing::warn!(
                            program_id = %projection.program_id,
                            task_ref = %task_ref,
                            %error,
                            "lapsed review attempts were not settled before the reviewer invitation"
                        );
                        0
                    }
                };
                // Settlement advances the Program revision. Invite against the
                // fresh snapshot, otherwise the supervisor action carries a
                // stale expected_revision and is rejected (X11 run130).
                let mut projection = self
                    .agent_action_service()
                    .project_snapshot(&projection.program_id)
                    .map_err(|error| error.to_string())?;
                let mut invited = false;
                if let Some(task) = projection.tasks.get(task_ref) {
                    invited = self.ensure_reviewer_for_carrier(projection.as_ref(), task).await?;
                }
                if invited {
                    // The invite itself advances the Program revision and adds
                    // the reviewer; re-read before selecting members.
                    projection = self
                        .agent_action_service()
                        .project_snapshot(&projection.program_id)
                        .map_err(|error| error.to_string())?;
                }
                if settlement_budget > 0 && in_flight.len() == settled_count {
                    // Every in-flight review attempt was just settled: the
                    // mode is free, so dispatch now instead of declining a
                    // tick that only re-states the stale snapshot. One
                    // re-entry per call chain; a fresh registration that
                    // lapsed again waits for the next pass.
                    if projection.tasks.get(task_ref).is_some_and(|task| {
                        !task.active_attempts.values().any(|attempt| {
                            attempt.mode == attempt_mode
                                && resumed_identity.is_none_or(
                                   |(execution, _)| execution != attempt.execution_id,
                                )
                        })
                    }) {
                        return Box::pin(self.dispatch_agentic_task_inner(
                            projection.as_ref(),
                            task_ref,
                            mode,
                            context,
                            _trigger,
                            settlement_budget - 1,
                            invitation_budget.saturating_sub(u8::from(invited)),
                        ))
                        .await;
                    }
                }
            }
            return self.decline_dispatch(
                &projection.program_id,
                task_ref,
                mode,
                crate::agentic::action_service::AgenticDispatchDeclineReason::FlightBusy,
                &task_status_str(task.status),
                0,
                0,
                0,
                task.review_generation,
            );
        }
        let attempt_generation = match mode {
            DispatchMode::Execute => task.claim_generation,
            DispatchMode::Review => task.review_generation,
            DispatchMode::Coordination(revision) => revision,
        };
        let Some(_flight) = await_dispatch_flight(
            self.agentic_dispatch_flights(),
            format!(
                "{}|{}|{}|{}",
                projection.program_id,
                task_ref,
                mode.as_str(),
                attempt_generation
            ),
        )
        .await
        else {
            return self.decline_dispatch(
                &projection.program_id,
                task_ref,
                mode,
                crate::agentic::action_service::AgenticDispatchDeclineReason::FlightBusy,
                &task_status_str(task.status),
                0,
                0,
                0,
                task.review_generation,
            );
        };
        let mut members = eligible_members(&availability, task, mode)
            .into_iter()
            .filter(|member| resumed_identity.is_none_or(|(_, agent)| agent == member.agent_id))
            .filter_map(|member| projection.agents.get(&member.agent_id))
            .collect::<Vec<_>>();
        let running_members = self
            .agent_runtime()
            .running_agentic_members(&projection.program_id);
        let member_busy = |member: &AgentMemberProjection| {
            running_members.contains(&member.agent_id)
                || availability.tasks.values().any(|candidate| {
                    candidate.active_attempts.values().any(|attempt| {
                        attempt.agent_id == member.agent_id
                            && resumed_identity
                                .is_none_or(|(execution, _)| execution != attempt.execution_id)
                    }) || (candidate.status == AgenticTaskStatus::Claimed
                        && candidate.claimant.as_deref() == Some(member.agent_id.as_str()))
                })
        };
        let busy_member_count = members.iter().filter(|member| member_busy(member)).count();
        let starvation_key = dispatch_starvation_key(&projection.program_id, task_ref, mode);
        if dispatch_starvation_backing_off(&starvation_key, busy_member_count < members.len()) {
            return self.decline_dispatch(
                &projection.program_id,
                task_ref,
                mode,
                crate::agentic::action_service::AgenticDispatchDeclineReason::StarvationBackoff,
                &task_status_str(task.status),
                members.len(),
                busy_member_count,
                dispatch_starvation_count(&starvation_key),
                task.review_generation,
            );
        }
        if members.is_empty() {
            // X11: a Review carrier with no eligible reviewer is not a
            // permanent deferral. Invite one distinct reviewer against the
            // current snapshot before recording the decline.
            if mode == DispatchMode::Review && invitation_budget > 0 {
                if let Some(task) = availability.tasks.get(task_ref) {
                    if self.ensure_reviewer_for_carrier(availability.as_ref(), task).await? {
                        let fresh = self
                            .agent_action_service()
                            .project_snapshot(&projection.program_id)
                            .map_err(|error| error.to_string())?;
                        return Box::pin(self.dispatch_agentic_task_inner(
                            fresh.as_ref(), task_ref, mode, context, _trigger,
                            settlement_budget, invitation_budget - 1,
                        )).await;
                    }
                }
            }
            // This used to be the only decline with any signal at all, and it was
            // a `tracing::info!` - which a release build filters out and which
            // lands in a log file the evaluation never surfaces. The durable
            // record replaces it rather than sitting next to it.
            tracing::info!(
                program_id = %projection.program_id,
                task_ref = %task.task_id,
                mode = mode.as_str(),
                "agentic dispatch deferred: roster has no eligible member"
            );
            return self.decline_dispatch(
                &projection.program_id,
                &task.task_id,
                mode,
                crate::agentic::action_service::AgenticDispatchDeclineReason::NoEligibleMember,
                &task_status_str(task.status),
                0,
                0,
                0,
                task.review_generation,
            );
        }
        // Parallelism belongs between independent Tasks. Starting every
        // eligible model for the same Task merely burns tokens before the CAS
        // claim can reject all but one. Pick one deterministic executor and
        // one independent reviewer; task-level concurrency remains unbounded
        // by this selection and naturally spreads across roster members.
        members.sort_by_key(|member| member_dispatch_rank(projection, member, task, mode));
        // Captured before the selection loop consumes `members`, so the decline
        // record can still say how many members were eligible in the first place.
        let eligible_member_count = members.len();
        let mut rejected_members = Vec::new();
        let mut selected = None;
        let mut busy_eligible = false;
        for member in members {
            match resolve_agentic_execution_admission(self, member, task, context, mode) {
                Ok(admission) => {
                    // Tool-contract diagnostics: make the resolved tool set and
                    // any missing capability visible instead of a silent drop.
                    if !admission.missing_capabilities.is_empty() {
                        tracing::warn!(
                            program_id = %projection.program_id,
                            task_ref = %task.task_id,
                            agent_id = %member.agent_id,
                            mode = mode.as_str(),
                            allowed_tools = %admission.allowed_tools.join(","),
                            missing_capabilities = %admission.missing_capabilities.join(","),
                            missing_tool_alternatives = %admission.missing_tool_alternatives.join(","),
                            "agent tool contract degraded: requested capability lacks a usable tool"
                        );
                        if let Err(error) = record_tool_contract_milestone(
                            self, projection, task, member, mode, &admission,
                        ) {
                            tracing::error!(
                                program_id = %projection.program_id,
                                task_ref = %task.task_id,
                                agent_id = %member.agent_id,
                                mode = mode.as_str(),
                                missing_capabilities = %admission.missing_capabilities.join(","),
                                error = %error,
                                "failed to persist Agent tool-contract degradation event; admission remains safely degraded"
                            );
                        }
                    } else if tool_contract_trace() {
                        tracing::info!(
                            program_id = %projection.program_id,
                            task_ref = %task.task_id,
                            agent_id = %member.agent_id,
                            mode = mode.as_str(),
                            allowed_tools = %admission.allowed_tools.join(","),
                            "agent tool contract resolved"
                        );
                    }
                    if member_busy(member) {
                        busy_eligible = true;
                        continue;
                    }
                    let Some(member_flight) = DispatchFlight::acquire(
                        self.agentic_dispatch_flights(),
                        format!("member|{}|{}", projection.program_id, member.agent_id),
                    ) else {
                        busy_eligible = true;
                        continue;
                    };
                    selected = Some((member, admission, member_flight));
                    break;
                }
                Err(error) => rejected_members.push(format!("{}: {error}", member.agent_id)),
            }
        }
        if selected.is_none() && (busy_eligible || rejected_members.is_empty()) {
            // Silent deferral: every otherwise-eligible member is busy, or the
            // roster admitted no member at all. Record it so a wedged Program is
            // observable, and bound it: the SAME dispatch deferring past the
            // limit is starvation, not transient busyness.
            let starvation_key =
                dispatch_starvation_key(&projection.program_id, &task.task_id, mode);
            let consecutive = dispatch_starvation_record(&starvation_key);
            tracing::info!(
                program_id = %projection.program_id,
                task_ref = %task.task_id,
                mode = mode.as_str(),
                busy_eligible,
                rejected = rejected_members.len(),
                consecutive_deferrals = consecutive,
                "agentic dispatch deferred: no free eligible member"
            );
            // Durable counterpart of the log line above. The two counts are the
            // whole diagnosis: `eligible_members` says whether the roster could
            // have served this Task at all, `busy_members` says whether it was
            // merely occupied. A starved Review and a Review nobody was eligible
            // for are different failures and used to look identical.
            self.agent_action_service()
                .record_dispatch_decline(crate::agentic::action_service::AgenticDispatchDecline {
                    program_id: &projection.program_id,
                    task_ref: &task.task_id,
                    mode: mode.as_str(),
                    reason: crate::agentic::action_service::AgenticDispatchDeclineReason::NoFreeEligibleMember,
                    task_status: &task_status_str(task.status),
                    eligible_members: eligible_member_count,
                    busy_members: busy_member_count,
                    consecutive_deferrals: consecutive,
                    review_generation: task.review_generation,
                });
            if consecutive > dispatch_starvation_bound() {
                // Escalate as a real failure so the reconcile path records it
                // and the Program can reach an honest bounded terminal instead
                // of spinning on the same deferred dispatch forever.
                return Err(format!(
                    "agentic_dispatch_starvation:{}:{}:{}: deferred {consecutive} consecutive times with no free eligible member",
                    projection.program_id,
                    task.task_id,
                    mode.as_str()
                ));
            }
            return Ok(Vec::new());
        }
        // A dispatch succeeded for this key: the starvation streak is broken.
        dispatch_starvation_clear(&dispatch_starvation_key(
            &projection.program_id,
            &task.task_id,
            mode,
        ));
        let selected = selected.ok_or_else(|| {
            format!(
                "agentic_no_admissible_member:{}:{}: {}",
                task.task_id,
                mode.as_str(),
                rejected_members.join("; ")
            )
        })?;
        let mut receipts = Vec::new();
        for (member, admission, _member_flight) in std::iter::once(selected) {
            let member_team_id = mode
                .team_id(&availability, &member.agent_id, task)
                .ok_or_else(|| {
                    format!(
                        "agentic_member_has_no_active_dispatch_membership:{}:{}",
                        member.agent_id, task.task_id
                    )
                })?;
            // The executing Agent receives its own Team's stable shared
            // context. Cross-Team review keeps the source Team as a separate
            // task provenance ref and must not forge the reviewer's scope.
            let cohort_prompt_package = agentic_shared_prompt_package(projection, member_team_id)?;
            let catalog_entry = &admission.catalog_entry;
            let graph_id = deterministic_graph_id(
                &projection.program_id,
                task_ref,
                &member.agent_id,
                mode,
                attempt_generation,
            );
            if let Some(resume) = resumed {
                if resume.execution_id != graph_id
                    || availability.coordination_attempt(&graph_id).is_none()
                {
                    return Err("coordination_registration_identity_mismatch".into());
                }
            }
            match self.graph_state_store().load_current_async(&graph_id).await {
                Ok(_) => {
                    // Existing durable admission is never replayed, including
                    // terminal graphs awaiting their normal settlement.
                    return Ok(Vec::new());
                }
                Err(crate::execution_core::graph::ExecutionStateStoreError::NotFound {
                    ..
                }) => {}
                Err(error) => {
                    return Err(format!(
                        "agentic_graph_admission_read_failed:{graph_id}:{error}"
                    ));
                }
            }
            let node_id = format!("{graph_id}:agent");
            let run_id = format!("run:{graph_id}");
            // Agent-first work has no arbitrary wall-clock quality deadline.
            // Cancellation, provider/resource admission and the rolling claim
            // fence remain authoritative Runtime controls.
            let deadline_at_ms = u64::MAX;
            let mut objective = task_objective(&availability, task, member, mode);
            // Resolved paths help the model orient itself, but mentioning a
            // path (including in a prohibition or example) does not require
            // reading it. Only the authored Task acceptance defines success;
            // never turn path discovery into extra terminal obligations.
            let path_hints = crate::workspace_scopes::explicit_workspace_resource_scopes(
                self.workspace_root(),
                &task.objective,
                false,
            );
            if !path_hints.is_empty() {
                objective.push_str(&format!(
                    "\nResolved path references relative to workspace {} (orientation only; follow the Task intent and permissions): {}",
                    self.workspace_root().display(),
                    path_hints.join(", ")
                ));
            }
            let root_lineage = root_graph.as_ref().and_then(|graph| graph.lineage.as_ref());
            let root_task_id = root_lineage
                .map(|lineage| lineage.root_task_id.clone())
                .unwrap_or_else(|| task_ref.to_string());
            let parent_task_id = root_lineage.map(|lineage| lineage.task_id.clone());
            let mission_id = self
                .task_aggregate_service()
                .get(&root_task_id)
                .map_err(|error| format!("load root Task mission for Agent dispatch: {error}"))?
                .map(|task| task.mission_id)
                .unwrap_or_else(|| self.mission_runtime().default_mission_id().to_string());
            // A Program retry gets a distinct graph; graph-local retry counts
            // belong to the graph owner, never the Program generation.
            let mut graph =
                ExecutionGraph::new(format!("Agent-first {} for {}", mode.as_str(), task.title));
            graph.id = graph_id.clone();
            let first_node_attempt = crate::execution_core::graph::ExecutionNodeBinding::next_attempt(
                &graph, &node_id,
            )?;
            let mut resource_scopes = context.resource_scopes.clone();
            for shared_scope in [
                format!("session:{}", projection.session_id),
                format!("program:{}", projection.program_id),
            ] {
                if !resource_scopes.contains(&shared_scope) {
                    resource_scopes.push(shared_scope);
                }
            }
            // Business Task references survive continuation. Physical Task
            // aggregates have immutable ingress/root lineage and need their
            // own identity in the newly authorized execution generation.
            let execution_task_id = projection.execution_task_id(task_ref)?;
            let intent = AgentTaskIntent {
                selected_agent_id: Some(catalog_entry.agent_id.clone()),
                definition_ref: Some(catalog_entry.definition_ref.clone()),
                granted_capabilities: admission.effective_capabilities,
                principal_id: "runtime.agentic".to_string(),
                source_turn_id: context.turn_id.clone(),
                run_id,
                task_id: execution_task_id.clone(),
                root_task_id: root_task_id.clone(),
                parent_task_id,
                session_id: context.session_id.clone(),
                // Mission is the physical execution-tree scope. Dynamic Team
                // semantics remain in Program context, while every descendant
                // Task must inherit the root Task's Mission so a canonical
                // root projection can aggregate its lineage without crossing
                // ownership scopes.
                mission_id,
                // Agent-first Teams are dynamic semantic scopes. They are not
                // immutable Agent Definition executions.
                team_id: None,
                graph_id: graph_id.clone(),
                node_id: node_id.clone(),
                attempt: first_node_attempt,
                expected_graph_revision: 0,
                objective,
                // The Program Task's natural-language acceptance remains a
                // semantic contract enforced by task_submit/task_review and
                // the Program supervisor. It is not a machine-verifiable
                // Agent terminal field. Treating it as one makes every valid
                // action-driven worker terminal fail because no Runtime
                // receipt can literally satisfy arbitrary prose.
                required_acceptance: RequiredAcceptance::default(),
                output_acceptance: Vec::new(),
                acceptance: Vec::new(),
                constraints: {
                    let mut constraints = vec![
                        "Use Agent actions for collaboration state; prose never changes Program truth"
                            .to_string(),
                        "Put long reasoning in normal model content or files; tool JSON carries only compact references"
                            .to_string(),
                    ];
                    constraints.extend(super::admission::capability_gap_constraints(
                        &admission.missing_capabilities,
                        &admission.missing_tool_alternatives,
                    ));
                    constraints
                },
                context_refs: vec![
                    format!("program:{}", projection.program_id),
                    format!("task:{}", task.task_id),
                ],
                agentic_binding: Some(AgenticExecutionBinding {
                    program_id: projection.program_id.clone(),
                    agent_id: member.agent_id.clone(),
                    membership_id: AgenticProgramProjection::membership_id(
                        &member.agent_id,
                        member_team_id,
                    ),
                    team_id: member_team_id.to_string(),
                    task_team_id: task.team_id.clone(),
                    source_spec_revision: projection.revision,
                    task_purpose: (!matches!(mode, DispatchMode::Coordination(_)))
                        .then_some(task.purpose),
                    focus: match mode {
                        DispatchMode::Execute => AgenticExecutionFocus::TaskExecute {
                            task_ref: task.task_id.clone(),
                        },
                        DispatchMode::Review => AgenticExecutionFocus::TaskReview {
                            task_ref: task.task_id.clone(),
                        },
                        DispatchMode::Coordination(_) => AgenticExecutionFocus::Coordination {
                            wake_ref: coordination_wake
                                .ok_or("coordination_wake_missing")?
                                .entry_id
                                .clone(),
                        },
                    },
                }),
                evidence_refs: Vec::new(),
                resource_scopes,
                allowed_tools: admission.allowed_tools,
                allowed_skills: admission.allowed_skills,
                permission_ceiling: admission.permission_ceiling,
                // `model_profile_ref` is a symbolic Agent-Definition profile (e.g.
                // "default"/"coding"), not a provider model id, so it must NOT
                // be used as the execution lease. A lane-scoped model default
                // may be opted into via environment (weak-model landing); when
                // unset the concrete program lease is inherited unchanged.
                model_lease: agentic_member_model_lease(context, mode),
                budget_lease: ChildExecutionBudgetReservation::single(
                    format!("budget:{graph_id}"),
                    member.agent_id.clone(),
                    format!("agentic-task:{task_ref}"),
                    AGENTIC_TASK_CAPACITY_ESTIMATE_TOKENS,
                    deadline_at_ms,
                    1,
                ),
                deadline_at_ms,
                managed_invocation: None,
                idempotency_key: format!("agentic:{graph_id}:{}", member.agent_id),
            };
            let mut node = ExecutionNodeSpec::new(
                ExecutionNodeKind::AgentTask,
                AgentTaskExecutor::KIND,
                serde_json::to_string(&intent).map_err(|error| error.to_string())?,
            );
            node.id = node_id.clone();
            node.idempotency_key = intent.idempotency_key.clone();
            // Physical graph completion only records whether this bounded
            // Agent invocation ran successfully. Business acceptance belongs
            // to the durable Program Task and its independent review chain.
            node.acceptance.criteria.clear();
            node.resource_scopes = intent.resource_scopes.clone();

            graph.lineage = Some(ExecutionGraphLineage {
                session_id: context.session_id.clone(),
                turn_id: context.turn_id.clone(),
                root_task_id,
                task_id: execution_task_id,
                generation: 1,
            });
            if let (Some(root_execution_id), Some(root_graph)) =
                (projection.root_execution_id.as_deref(), root_graph.as_ref())
            {
                if let Some(parent_node) = root_graph
                    .nodes
                    .iter()
                    .find(|node| node.kind == ExecutionNodeKind::InlineModel)
                    .or_else(|| root_graph.nodes.first())
                {
                    graph.parent_execution = Some(ExecutionParentBinding {
                        execution_id: root_execution_id.to_string(),
                        node_id: parent_node.id.clone(),
                    });
                }
            }
            graph
                .node_statuses
                .insert(node_id.clone(), ExecutionNodeStatus::Planned);
            graph.nodes.push(node);
            let mut graph = self
                .compile_graph_agent_intents_with_skill_pins(
                    graph,
                    &BTreeMap::from([(
                        node_id.clone(),
                        (
                            admission.skill_tool_pins,
                            admission.skill_tool_contributions,
                        ),
                    )]),
                )
                .map_err(|error| error.to_string())?;
            let compiled_node = graph
                .nodes
                .iter_mut()
                .find(|node| node.id == node_id)
                .ok_or_else(|| format!("agentic_compiled_node_not_found:{node_id}"))?;
            let mut packet = serde_json::from_str::<AgentTaskPacket>(&compiled_node.payload_ref)
                .map_err(|error| format!("agentic_compiled_packet_invalid:{error}"))?;
            packet.cohort_prompt_package = Some(cohort_prompt_package.clone());
            packet.validate_cohort_prompt_package()?;
            compiled_node.payload_ref =
                serde_json::to_string(&packet).map_err(|error| error.to_string())?;
            attach_agentic_display(&mut graph, member, task, &projection.program_id)?;
            let attempt = AgentActionEnvelope {
                action_id: format!(
                    "runtime-attempt-dispatch:{}:{}:{}:{}:{}",
                    projection.program_id,
                    task_ref,
                    mode.as_str(),
                    attempt_generation,
                    member.agent_id
                ),
                actor: agentic_supervisor_actor(projection, Some(graph_id.clone())),
                expected_revision: (mode == DispatchMode::Review).then_some(availability.revision),
                action: AgentAction::TaskAttemptDispatch(
                    harness_contract::agent_action::TaskAttemptDispatchInput {
                        task_ref: task_ref.to_string(),
                        execution_id: graph_id.clone(),
                        agent_ref: member.agent_id.clone(),
                        membership_id: AgenticProgramProjection::membership_id(
                            &member.agent_id,
                            member_team_id,
                        ),
                        mode: mode.attempt_mode(),
                        generation: attempt_generation,
                    },
                ),
            };
            #[cfg(test)]
            let _ = BEFORE_REGISTRATION_393.try_with(|change| {
                let applied = self.agent_action_service().apply(change).unwrap();
                assert_eq!(
                    applied.status,
                    harness_contract::agent_action::AgentActionStatus::Applied
                );
            });
            if resumed.is_none() {
                let observation = if review_resume.is_some() {
                    self.agent_action_service()
                        .replay_if_applied(&attempt)
                        .map_err(|error| {
                            format!("agentic_review_registration_replay:{graph_id}:{error}")
                        })?
                        .ok_or_else(|| {
                            format!("agentic_review_registration_original_missing:{graph_id}")
                        })?
                } else {
                    self.submit_runtime_supervisor_action(&attempt).await.map_err(|error| {
                        format!("agentic_attempt_registration_result:{graph_id}:{error}")
                    })?
                };
                if observation.status != harness_contract::agent_action::AgentActionStatus::Applied
                {
                    return Err(format!(
                        "agentic_attempt_registration_rejected:{}",
                        observation
                            .error
                            .map(|error| error.code)
                            .unwrap_or_else(|| "unknown".to_string())
                    ));
                }
            }
            if review_resume.is_some() {
                let current = self
                    .agent_action_service()
                    .project_snapshot(&projection.program_id)
                    .map_err(|error| format!("agentic_review_registration_source_read:{error}"))?;
                if current.revision != availability.revision
                    || current
                        .tasks
                        .get(task_ref)
                        .and_then(|task| task.active_attempts.get(&graph_id))
                        != review_resume.as_ref()
                {
                    return Err("agentic_review_registration_source_changed".into());
                }
            }
            #[cfg(test)]
            if REGISTRATION_FAULT_393.try_with(|fault| *fault)
                == Ok(RegistrationFault393::PostAppendObservation)
            {
                return Err("r393 post-append registration observation unavailable".into());
            }
            let store = self.graph_state_store();
            let mut changes = store.subscribe_commits();
            let admission = async {
                #[cfg(test)]
                if REGISTRATION_FAULT_393.try_with(|fault| *fault)
                    == Ok(RegistrationFault393::BeforeGraphCommit)
                {
                    return Err("r393 first Graph commit unavailable".to_string());
                }
                self.execution_supervisor()
                    .submit(
                        graph,
                        ExecutionGraphCommand::Start {
                            expected_revision: 0,
                        },
                    )
                    .await
                    .map(|_| ())
                    .map_err(|error| error.to_string())
            }
            .await;
            if let Err(error) = admission {
                let reason = format!("physical Agent graph admission failed: {error}");
                eprintln!(
                    "DISPATCH_SETTLE task={task_ref} mode={mode:?} graph={graph_id} reason={reason}"
                );
                if mode == DispatchMode::Review {
                    match self.graph_state_store().load_current_async(&graph_id).await {
                        Err(crate::execution_core::graph::ExecutionStateStoreError::NotFound { .. }) => {
                            return Err(format!("agentic_review_admission_pending:{graph_id}:{reason}"));
                        }
                        Err(read_error) => return Err(format!("agentic_review_admission_unknown:{graph_id}:{reason}; Graph read: {read_error}")),
                        Ok(_) => {} // Existing execution retains its original exit/settlement contract.
                    }
                }
                if matches!(mode, DispatchMode::Coordination(_)) {
                    return Err(format!(
                        "coordination_admission_pending:{graph_id}:{reason}"
                    ));
                }
                self.settle_agentic_task_attempt(
                    projection,
                    task_ref,
                    &graph_id,
                    mode.attempt_mode(),
                    &reason,
                    true,
                )
                .await?;
                return Ok(Vec::new());
            }
            let node_id = format!("{graph_id}:agent");
            let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(30);
            loop {
                let current = store
                    .load_async(&graph_id)
                    .await
                    .map_err(|error| format!("agentic_started_graph_read:{graph_id}:{error}"))?;
                if current
                    .recovery_cursor
                    .node_attempts
                    .get(&node_id)
                    .is_some_and(|attempt| *attempt > 0)
                {
                    break;
                }
                if agentic_graph_is_terminal(&current) {
                    return Err(format!("agentic_started_graph_terminal:{graph_id}"));
                }
                let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
                if remaining.is_zero() {
                    return Err(format!("agentic_started_graph_timeout:{graph_id}"));
                }
                let wait = std::time::Duration::from_millis(20).min(remaining);
                match tokio::time::timeout(wait, changes.changed()).await {
                    Err(_) => {}
                    Ok(Err(_)) => {
                        return Err(format!(
                            "agentic_started_graph_subscription_closed:{graph_id}"
                        ));
                    }
                    Ok(Ok(())) => {}
                }
            }
            receipts.push(AgenticDispatchReceipt {
                graph_id,
                task_ref: task_ref.to_string(),
                agent_ref: member.agent_id.clone(),
                mode: mode.as_str().to_string(),
            });
        }
        Ok(receipts)
    }
}

#[cfg(test)]
mod cohort_tests {
    use super::*;

    #[test]
    fn exact_exit_canonical_retirement_id_does_not_depend_on_retry_source() {
        let projection = AgenticProgramProjection::empty("exit-program", "exit-objective");
        let first = agentic_attempt_settlement(
            &projection,
            "exit-task",
            "exit-graph",
            harness_contract::agent_action::AgentAttemptMode::Execute,
            "original Agent local exit and retirement reconciliation",
            false,
        );
        let second = agentic_attempt_settlement(
            &projection,
            "exit-task",
            "exit-graph",
            harness_contract::agent_action::AgentAttemptMode::Execute,
            "original Agent local exit and retirement reconciliation",
            false,
        );
        assert_eq!(
            first.action_id,
            "runtime-attempt-settle:exit-program:exit-task:exit-graph"
        );
        assert_eq!(
            serde_json::to_value(first).unwrap(),
            serde_json::to_value(second).unwrap()
        );
        let foreign = agentic_attempt_settlement(
            &projection,
            "exit-task",
            "foreign-graph",
            harness_contract::agent_action::AgentAttemptMode::Execute,
            "same reason",
            false,
        );
        assert_ne!(
            foreign.action_id,
            "runtime-attempt-settle:exit-program:exit-task:exit-graph"
        );
    }

    #[test]
    fn r1_1100_exit_settlement_program_fence_preserves_canonical_replay() {
        use harness_contract::agent_action::{AgentActionStatus, TeamCreateInput};
        let store = Arc::new(crate::RuntimeEventStore::for_test());
        let actions = crate::AgentActionService::new(store.clone());
        let create = |id: &str| {
            super::super::reviewed_goal_fixture::root(
                id,
                AgentAction::TeamCreate(TeamCreateInput {
                    name: id.into(),
                    mission: "independent CAS and replay oracle".into(),
                    objective: None,
                }),
            )
        };
        let opened = create("1100-open");
        assert_eq!(
            actions.apply(&opened).unwrap().status,
            AgentActionStatus::Applied
        );
        let before = actions.project(&opened.actor.program_id).unwrap().revision;
        let mut stale = create("1100-fenced");
        stale.expected_revision = Some(before);
        assert_eq!(
            actions.apply(&create("1100-concurrent")).unwrap().status,
            AgentActionStatus::Applied
        );
        let rejected = actions.apply(&stale).unwrap();
        assert_eq!(rejected.status, AgentActionStatus::Rejected);
        assert_eq!(rejected.error.unwrap().code, "stale_revision");
        stale.expected_revision = Some(actions.project(&opened.actor.program_id).unwrap().revision);
        let applied = actions.apply(&stale).unwrap();
        assert_eq!(applied.status, AgentActionStatus::Applied);
        assert!(!applied.duplicate);
        let head = actions.project(&opened.actor.program_id).unwrap().revision;
        // The canonical replay is the envelope that was applied, unchanged: a
        // replay never re-evaluates the consumed fence, so replaying it after
        // the Program advanced is still the same action.
        let replay = actions.apply(&stale).unwrap();
        assert_eq!(replay.status, AgentActionStatus::Applied);
        assert!(replay.duplicate);
        let mut foreign = stale.clone();
        foreign.action = AgentAction::TeamCreate(TeamCreateInput {
            name: "foreign".into(),
            mission: "changed payload".into(),
            objective: None,
        });
        assert!(actions.apply(&foreign).is_err());
        assert_eq!(
            actions.project(&opened.actor.program_id).unwrap().revision,
            head
        );
    }

    fn program() -> AgenticProgramProjection {
        let mut projection = AgenticProgramProjection::empty("program-cache", "objective-cache");
        projection.session_id = "session-cache".to_string();
        projection.objective_summary = "Compare the candidate architectures".to_string();
        projection.teams.insert(
            "team-cache".to_string(),
            crate::AgenticTeamProjection {
                team_id: "team-cache".to_string(),
                name: "Architecture Review".to_string(),
                mission: "Produce a shared evidence-backed recommendation".to_string(),
                objective: Some("Review correctness and operability".to_string()),
                topic_ref: "topic:program-cache".to_string(),
                created_by: "root:session-cache".to_string(),
                member_ids: Vec::new(),
                task_ids: Vec::new(),
                lifecycle: Default::default(),
            },
        );
        projection
    }

    #[test]
    fn shared_prefix_ignores_dynamic_revision_agent_task_and_claim_state() {
        let base = program();
        let expected = agentic_shared_prompt_package(&base, "team-cache").expect("base package");

        let mut dynamic = base.clone();
        dynamic.revision = 41;
        dynamic.agents.insert(
            "agent-dynamic".to_string(),
            AgentMemberProjection {
                agent_id: "agent-dynamic".to_string(),
                display_name: "Reviewer".to_string(),
                role: "Reviewer".to_string(),
                mission: "Review one task".to_string(),
                required_capabilities: vec!["read".to_string()],
                invited_by: "root:session-cache".to_string(),
                membership_ids: Vec::new(),
                definition_ref: None,
                model_profile_ref: None,
                expertise_hints: Vec::new(),
                execution_requirements: Vec::new(),
            },
        );
        dynamic.tasks.insert(
            "task-dynamic".to_string(),
            AgenticTaskProjection {
                obligations: Vec::new(),
                rework_directives: Vec::new(),
                unsettled_released_attempts: Vec::new(),
                terminal_note: None,
                task_id: "task-dynamic".to_string(),
                team_id: "team-cache".to_string(),
                title: "Dynamic task".to_string(),
                objective: "Dynamic objective".to_string(),
                acceptance: "Dynamic acceptance".to_string(),
                acceptance_checks: Vec::new(),
                criterion_source: Default::default(),
                required_capabilities: vec!["read".to_string()],
                depends_on: Vec::new(),
                status: AgenticTaskStatus::Claimed,
                claimant: Some("agent-dynamic".to_string()),
                claim_generation: 7,
                claim_execution_id: Some("execution-dynamic".to_string()),
                claimed_at_ms: Some(1),
                lease_expires_at_ms: Some(2),
                claim_renewal_streak: 0,
                active_attempts: Default::default(),
                artifact_refs: Vec::new(),
                evidence_refs: Vec::new(),
                unresolved: Vec::new(),
                review_reason: None,
                reviewed_by: None,
                failed_attempts: 0,
                review_generation: 0,
                failed_review_attempts: 0,
                structural_execution_stalls: 0,
                structural_review_stalls: 0,
                reviews_applied: 0,
                review_obligation: None,
                reviews_accepted: 0,
                last_failure: None,
                replacement_task_refs: Vec::new(),
                supersede_evidence_refs: Vec::new(),
                superseded_reason: None,
                superseded_by: None,
                obligation_refs: Vec::new(),
                purpose: Default::default(),
                execution_requirements: Vec::new(),
                expertise_hints: Vec::new(),
                cancel_requested_by: None,
                cancel_requested_at_ms: None,
                cancel_reason_ref: None,
                cancel_evidence_refs: Vec::new(),
                pending_retirement: None,
            },
        );

        let actual =
            agentic_shared_prompt_package(&dynamic, "team-cache").expect("dynamic package");
        assert_eq!(actual, expected);
        let rendered = actual.render_user_messages().join("\n");
        for forbidden in [
            "agent-dynamic",
            "task-dynamic",
            "execution-dynamic",
            "claim_generation",
            "program_revision",
        ] {
            assert!(!rendered.contains(forbidden), "leaked {forbidden}");
        }
    }

    #[test]
    fn shared_prefix_digest_changes_only_when_shared_semantics_change() {
        let base = program();
        let expected = agentic_shared_prompt_package(&base, "team-cache").expect("base package");
        let mut changed = base;
        changed
            .teams
            .get_mut("team-cache")
            .expect("team")
            .mission
            .push_str(" with an adversarial check");
        let actual =
            agentic_shared_prompt_package(&changed, "team-cache").expect("changed package");
        assert_ne!(actual.digest, expected.digest);
    }

    #[test]
    fn shared_prefix_preserves_complete_stable_semantics_before_provider_dispatch() {
        let mut oversized = program();
        oversized.objective_summary = "o".repeat(100_000);
        let team = oversized.teams.get_mut("team-cache").expect("team");
        team.name = "n".repeat(50_000);
        team.mission = "m".repeat(50_000);
        team.objective = Some("x".repeat(50_000));
        team.topic_ref = "t".repeat(50_000);

        let package = agentic_shared_prompt_package(&oversized, "team-cache")
            .expect("lossless shared package");
        let content = &package.packets[0].content;
        assert!(content.contains(&"o".repeat(100_000)));
        assert!(content.contains(&"n".repeat(50_000)));
        assert!(content.contains(&"m".repeat(50_000)));
        assert!(content.contains(&"x".repeat(50_000)));
        assert!(content.contains(&"t".repeat(50_000)));
        assert!(!content.contains("[bounded by Runtime]"));
    }
}

#[cfg(test)]
mod lane_routing_tests {
    use super::routed_lane_model;

    #[test]
    fn lane_routing_is_opt_in_and_never_changes_the_default() {
        // Unset (or blank) lane model inherits the concrete program lease.
        assert_eq!(routed_lane_model(None, "program-model"), "program-model");
        assert_eq!(
            routed_lane_model(Some("   "), "program-model"),
            "program-model"
        );
        // An explicit lane model wins for that lane only.
        assert_eq!(
            routed_lane_model(Some("deepseek-v4-flash"), "program-model"),
            "deepseek-v4-flash"
        );
    }

    #[test]
    fn own864_dispatch_backoff_preserves_busy_delay_but_retries_free_or_invited_member() {
        use super::{dispatch_starvation_backing_off, dispatch_starvation_clear,
            dispatch_starvation_count, dispatch_starvation_key, dispatch_starvation_record,
            DispatchMode};
        let key = dispatch_starvation_key("own864-program", "own864-task", DispatchMode::Review);
        dispatch_starvation_clear(&key);
        assert_eq!(dispatch_starvation_record(&key), 1);
        assert_eq!(dispatch_starvation_record(&key), 2);
        assert!(dispatch_starvation_backing_off(&key, false));
        assert!(!dispatch_starvation_backing_off(&key, true));
        assert_eq!(dispatch_starvation_count(&key), 2);
        assert!(dispatch_starvation_backing_off(&key, false));
        dispatch_starvation_clear(&key);
        assert!(!dispatch_starvation_backing_off(&key, false));
    }

    #[test]
    fn dispatch_starvation_ledger_counts_then_clears() {
        use super::{
            dispatch_starvation_bound, dispatch_starvation_clear, dispatch_starvation_key,
            dispatch_starvation_record, DispatchMode,
        };
        let key = dispatch_starvation_key("program-test", "task-test", DispatchMode::Execute);
        dispatch_starvation_clear(&key);
        assert_eq!(dispatch_starvation_record(&key), 1);
        assert_eq!(dispatch_starvation_record(&key), 2);
        // A different key is tracked independently.
        let other = dispatch_starvation_key("program-test", "task-other", DispatchMode::Execute);
        dispatch_starvation_clear(&other);
        assert_eq!(dispatch_starvation_record(&other), 1);
        // A successful dispatch clears the streak for its own key.
        dispatch_starvation_clear(&key);
        assert_eq!(dispatch_starvation_record(&key), 1);
        dispatch_starvation_clear(&key);
        dispatch_starvation_clear(&other);
        assert!(dispatch_starvation_bound() >= 1);
    }

    #[test]
    fn a_task_deferred_once_is_queued_not_stranded() {
        use super::{dispatch_starvation_clear, dispatch_starvation_key, dispatch_starvation_record,
            dispatch_unplaced_for_task, DispatchMode};
        // A deferral because every eligible member happened to be busy is
        // transient busyness. The barrier used to read `count > 0` and call it
        // unreachable, which drove one live run through `task_stranded` 21
        // times while four Reviews held the members.
        let program = "program-queued-not-stranded";
        let task = "task:queued";
        let key = dispatch_starvation_key(program, task, DispatchMode::Review);
        dispatch_starvation_clear(&key);
        assert_eq!(dispatch_starvation_record(&key), 1);
        assert!(
            !dispatch_unplaced_for_task(program, task),
            "one deferral is a queued Task, not an unreachable one"
        );
        dispatch_starvation_clear(&key);
    }

    #[test]
    fn a_task_deferred_past_the_bound_is_stranded() {
        use super::{dispatch_starvation_bound, dispatch_starvation_clear, dispatch_starvation_key,
            dispatch_starvation_record, dispatch_unplaced_for_task, DispatchMode};
        let program = "program-past-bound";
        let task = "task:starved";
        let key = dispatch_starvation_key(program, task, DispatchMode::Review);
        dispatch_starvation_clear(&key);
        for _ in 0..=dispatch_starvation_bound() {
            dispatch_starvation_record(&key);
        }
        assert!(
            dispatch_unplaced_for_task(program, task),
            "a dispatch deferred past the bound is starvation, per the recorder's own rule"
        );
        dispatch_starvation_clear(&key);
    }

    #[test]
    fn a_successful_dispatch_clears_stranding() {
        use super::{dispatch_starvation_bound, dispatch_starvation_clear, dispatch_starvation_key,
            dispatch_starvation_record, dispatch_unplaced_for_task, DispatchMode};
        let program = "program-recovered";
        let task = "task:recovered";
        let key = dispatch_starvation_key(program, task, DispatchMode::Review);
        dispatch_starvation_clear(&key);
        for _ in 0..=dispatch_starvation_bound() {
            dispatch_starvation_record(&key);
        }
        assert!(dispatch_unplaced_for_task(program, task));
        dispatch_starvation_clear(&key);
        assert!(!dispatch_unplaced_for_task(program, task));
    }
}

/// The graph id an agent-run id refers to.
///
/// An Agent is admitted under an agent-run id, `run:<graph_id>`, and that is the
/// id a claim records. The execution-graph store keys on the graph id alone, so
/// passing the run id there can never match: one live run failed the same
/// `task_review` one hundred and twenty-two times on that mismatch while the
/// graph it named existed the whole time. Stripping the prefix is the whole
/// translation, and it is derived from the one place the prefix is built.
pub(crate) fn execution_graph_id(id: &str) -> &str {
    // One source: the store entry itself normalizes, so this is the same rule, not
    // a second copy that can drift from it.
    crate::execution_core::graph::graph_id_for_lookup(id)
}

#[cfg(test)]
mod root_terminal_fence_tests {
    use super::*;

    /// An owed review outlives the root's terminal graph; everything else does not.
    ///
    /// This is the single condition that decided whether a Program could ever
    /// close. One live run's root concluded `partially_satisfied`, its two
    /// Submitted Tasks then asked for review, and both requests were declined
    /// `root_graph_terminal` - so the Program's only closure authority was fenced
    /// off by the root's own departure and nothing ever reached `Accepted`.
    #[test]
    fn an_owed_review_survives_the_roots_terminal_graph() {
        assert!(
            owed_review_survives_root_terminal(DispatchMode::Review, AgenticTaskStatus::Submitted),
            "a Submitted Task's review is owed, not new work"
        );
    }

    #[test]
    fn everything_else_stays_fenced() {
        // Fresh execution in a departed root's name is exactly what the fence is for.
        assert!(!owed_review_survives_root_terminal(
            DispatchMode::Execute,
            AgenticTaskStatus::Submitted
        ));
        assert!(!owed_review_survives_root_terminal(
            DispatchMode::Execute,
            AgenticTaskStatus::Published
        ));
        // A review of work that has not been delivered yet has nothing to review.
        assert!(!owed_review_survives_root_terminal(
            DispatchMode::Review,
            AgenticTaskStatus::Claimed
        ));
        assert!(!owed_review_survives_root_terminal(
            DispatchMode::Review,
            AgenticTaskStatus::Published
        ));
        // A review that already landed is not owed again.
        assert!(!owed_review_survives_root_terminal(
            DispatchMode::Review,
            AgenticTaskStatus::Accepted
        ));
        assert!(!owed_review_survives_root_terminal(
            DispatchMode::Coordination(1),
            AgenticTaskStatus::Submitted
        ));
    }
}

#[cfg(test)]
mod startup_followup_tests {
    /// Fork experiment 2026-11-24: three pending reviews with their Session
    /// owner offline made the gateway unbootable. An offline owner waits for
    /// the session's next root turn; corrupt data still fails the restoration.
    #[test]
    fn only_an_offline_session_owner_defers_a_startup_followup() {
        assert!(super::startup_followup_is_deferred(
            "program:p:task:t,mode=review: original Session supervisor dispatch owner unavailable"
        ));
        assert!(super::startup_followup_is_deferred(
            "program:p:task:t: original Session policy unavailable"
        ));
        assert!(!super::startup_followup_is_deferred(
            "program:p:task:t: execution graph `g` stream is corrupt: artifact I/O failed"
        ));
        assert!(!super::startup_followup_is_deferred("program:p:task:t: original dispatch receipt missing"));
    }
}
