//! The single authoritative Agent-first order contract.
//!
//! Rules propagated to every actor (root, delegated executor, independent
//! reviewer, receipt hints) are defined here once and referenced from each
//! prompt-generation site. Before this module the same rule was re-worded at
//! independent sites, so a rule added at one layer never reached the others:
//! one live run inflated "one verifiable fact per file" into three invented
//! acceptance criteria, and reviewers enforced them with line-by-line re-reads
//! and rework cycles that burned 300+ steps without a completion request. A
//! rule that exists in one place cannot drift.

/// Task authoring discipline for the root: acceptance criteria restate the
/// operator stated requirements and nothing more.
pub const TASK_AUTHORING_DISCIPLINE: &str = "Acceptance criteria must restate the operator stated requirements and nothing more: do not invent extra rungs (no line-level hazard scans, no API summaries, no structure write-ups the objective never asked for). State the required outcome, not guessed tool argument shapes. A Task's artifact_refs can contain only its own claimant-bound deliverables, never peer-produced dependency artifacts. Runtime closure actions are protocol obligations, not extra user deliverable or report-format requirements; use agent_invented provenance for requirements the operator did not state. If a Task's sole outcome is an objective_review or control-plane action, rather than a new user deliverable, use purpose=exploration and record the real action; an extra delivery report would change the work manifest and invalidate that review. A reviewer that finds the operator stated requirement met must accept.";

/// Reviewer scope discipline: rework only for missing operator-required
/// deliverables, never for self-invented standards.
pub const REVIEWER_SCOPE_DISCIPLINE: &str = "For rework or challenge, quote the exact relevant original operator wording in operator_requirement; copy it from the Goal objective in state_inspect (or the frozen Program objective when no Goal exists). Explain the missing deliverable in reason. Scope discipline: the criteria operationalize the Task objective; rework is permitted only when the submission lacks a deliverable the objective itself requires. Never reject on self-invented standards - if the objective asks for one verifiable fact, do not demand API surveys, line-level hazard scans or structure write-ups; record such observations as notes or post-accept hints instead. Verify an action or state claim against actual durable Runtime receipts and state, not whether a narrative report contains command JSON. Never require simulated tool markup as proof of execution.";

/// Route for the ROOT (and any other non-reviewer): the Objective review is
/// never a tool call of its own. This is the single source for every root-side
/// rejection, hint and repair route; sites reference it instead of re-wording it.
pub const REVIEW_CARRIER_ROUTE: &str = "Objective review route: objective_review cannot be called by the root or by any Task producer. Publish or extend ONE review carrier Task (task_publish with purpose=exploration) whose acceptance assigns the review carrier duty to its claimant, cite the actual current result refs (artifact://; a task: reference is work, not a result), and let a distinct admitted member claim it, read every cited result itself and accept the carrier with task_review (decision=accept, its own read receipts as evidence); the runtime converts that accepted carrier review into the Objective's user_intent review. A delivery Task does not close this gap and a new delivery report does not satisfy the Objective.";

/// Duty for the REVIEWER that claimed an exploration review carrier. This is
/// the only instruction channel that reaches the reviewer (its Task packet's
/// acceptance); the runtime converts its accepted carrier review into the
/// Objective review, so the reviewer never calls objective_review itself.
pub const REVIEW_CARRIER_DUTY: &str = "Runtime review duty (this Task is the Objective's review carrier): read the cited results yourself, then call task_review with decision=accept, this Task's ref, and your own tool:// read receipts as evidence. The runtime converts that accepted carrier review into the Objective's user_intent review with the proof your own execution produced, objective_review is never yours to invoke (it is refused for the result producer and for the root). Do not produce a new delivery report.";

/// How a review carrier is closed - one source for the root route, the Goal gap
/// route and the Task packet. The carrier's own accept closes it. An accepted
/// Task is already closed, so a later task_withdraw or task_release is refused
/// (task_not_withdrawable / task_not_claimed): no instruction may ask for one.
/// Three routes used to end with "withdraw or release the review Task".
macro_rules! carrier_closeout_text {
    () => {
        "The carrier closes itself: once its claimant accepts it with task_review, no task_withdraw or task_release is needed or possible (an Accepted Task is already closed; a later withdraw or release is refused as task_not_withdrawable / task_not_claimed)."
    };
}
pub const REVIEW_CARRIER_CLOSEOUT: &str = carrier_closeout_text!();

/// How a review carrier relates to task_submit - one source for the submit
/// refusal (review_carrier_is_review_only) and the exploration closeout
/// contract. Only the carrier is review-only; any other exploration Task is
/// ordinary work and submits the deliverable its objective requires.
macro_rules! carrier_submission_text {
    () => {
        "A review carrier is review-only: never submit it as work and never produce a delivery report for it - its claimant accepts it with task_review straight from Claimed. Any other exploration Task is ordinary work: if its objective requires a deliverable, submit that deliverable normally."
    };
}
pub(crate) const REVIEW_CARRIER_SUBMISSION_RULE: &str = carrier_submission_text!();

/// X3: whether a task_submit must be refused as review-only, and with which
/// message. Only a true carrier (`is_review_carrier`) is refused; an
/// exploration Task that is not the carrier submits normally, exactly as
/// EXPLORATION_CLOSEOUT_CONTRACT (built from the same two texts) says. The
/// old guard refused every exploration Task while the Goal waited, so a
/// deliverable-bearing exploration Task could never be submitted.
pub(crate) fn review_carrier_submit_refusal(
    task: Option<&crate::AgenticTaskProjection>,
    goal_waiting_reason: Option<&str>,
) -> Option<String> {
    task.filter(|task| is_review_carrier(task, goal_waiting_reason))?;
    Some(format!(
        "this Task is the Objective's review carrier. {REVIEW_CARRIER_SUBMISSION_RULE} {REVIEW_CARRIER_DUTY}"
    ))
}

/// The single refusal message of `review_pending_results_frozen`. Two apply
/// paths carried two wordings and two predicates; both now call one guard
/// (`AgentActionService::review_pending_results_frozen`) and this text.
pub(crate) fn review_pending_results_frozen_message() -> String {
    format!(
        "The Objective is waiting on the original-intent review ({ORIGINAL_INTENT_REVIEW_REQUIRED}). Do not commit more results or publish more delivery Tasks: each new result moves the coverage target the reviewer must reach. {REVIEW_CARRIER_ROUTE} Then request completion again."
    )
}

/// Wait-reason marker: the Goal waits on the independent review of the
/// operator's original intent. The marker is the only thing every layer
/// matches on; the reason string may be bare or carry the
/// `objective_completion_gap:` prefix a reopen renders.
pub(crate) const ORIGINAL_INTENT_REVIEW_REQUIRED: &str = "original_intent_review_required";

/// Wait-reason marker: the Goal waits on the review of one open criterion.
pub(crate) const CRITERION_REVIEW_REQUIRED: &str = "criterion_review_required";

/// The prefix a reopen puts in front of a Goal wait reason when it renders the
/// gap into a completion view.
pub(crate) const COMPLETION_GAP_PREFIX: &str = "objective_completion_gap:";

/// Whether a Goal wait reason (bare or completion-gap prefixed) waits on the
/// original-intent review. The single `contains` site for that marker.
pub(crate) fn goal_waits_on_original_intent_review(reason: &str) -> bool {
    reason.contains(ORIGINAL_INTENT_REVIEW_REQUIRED)
}

/// Whether a Goal wait reason waits on any independent review.
pub(crate) fn goal_waits_on_review(reason: &str) -> bool {
    reason.contains(ORIGINAL_INTENT_REVIEW_REQUIRED) || reason.contains(CRITERION_REVIEW_REQUIRED)
}

/// A typed purpose=exploration Task. This is only the carrier's precondition,
/// never the carrier test: a pure control-plane Task is exploration too.
pub(crate) fn is_exploration_task(task: &crate::AgenticTaskProjection) -> bool {
    task.purpose == harness_contract::agent_action::TaskPurpose::Exploration
}

/// The one runtime definition of a review carrier: a typed exploration Task
/// published while the Goal waits on the original-intent review. Every layer
/// that grants, refuses or instructs on "the carrier" asks this function, so
/// an exploration Task that is not the carrier never receives the carrier's
/// duty, review-only submit refusal or self-review exception.
pub const REVIEW_CARRIER_ACCEPTANCE_CHECK: &str = "task_review called on this carrier with decision=accept";

pub(crate) fn is_review_carrier(
    task: &crate::AgenticTaskProjection,
    goal_waiting_reason: Option<&str>,
) -> bool {
    is_exploration_task(task)
        && (goal_waiting_reason.is_some_and(|reason| goal_waits_on_original_intent_review(reason))
            || task.acceptance_checks.iter().any(|check| check == REVIEW_CARRIER_ACCEPTANCE_CHECK))
}


/// Root-side scope discipline for the Objective review. Composed from the two
/// carrier constants so the route and the reviewer duty cannot be re-worded here.
pub fn objective_review_scope_discipline() -> String {
    format!(
        "Preserve accepted work and do not repeat Task reviews: an Objective review settles the open criterion only. \
         The reviewer must be distinct from the Runtime-resolved producer of every result it reviews. \
         Root-authored content is not self-reviewable. After registering the real result, use an existing Team for a reviewer when possible; \
         if none exists, the model may explicitly choose a minimal Team solely as the current production reviewer admission container. \
         Invite a distinct read-capable Agent and publish a review-only Task with purpose=exploration naming the current criterion and exact result refs; \
         do not redo the file work or demand a new delivery report. The carrier's acceptance carries this duty: {REVIEW_CARRIER_DUTY} \
         Keep the same reviewer for a retriable read/review step. {REVIEW_CARRIER_CLOSEOUT} \
         This is an available route, never an automatic Team, claim, review or acceptance. {REVIEW_CARRIER_ROUTE}"
    )
}

pub const TASK_REPORT_SUBMISSION_CONTRACT: &str = "For an ordinary Task report, prefer task_submit.deliverable with non-empty normal response Text or the latest saved report from this same Task, Agent, claim and attempt, and leave artifact_refs empty. It is valid to write normal report Text before a subsequent submit call; Text alone is not Task completion. artifact_refs is only for your own deliverables bound to this Task and active claim; non-empty artifact_refs overrides deliverable. Peer-produced dependency artifacts are supporting evidence, not your new deliverable: read their retained content and cite the returned tool:// receipts or artifact:// content selectors in evidence_refs. Cite real tool:// or artifact:// observations, never action receipt: IDs. Use artifact_commit for existing file or multipart artifacts. Explicit current_message_block:<index> selects only a Text block of the current response; out-of-range and empty blocks stay rejected. Never submit hidden reasoning or unrelated content.";

pub(crate) const ARTIFACT_CONTENT_REF_CONTRACT: &str = "Select an existing deliverable body with artifact_commit.content_ref. message://current requires non-empty normal Text in this same model response. current_message_block:<zero-based-index> must select a real non-empty Text block in this response; no Text or an out-of-range block stays unresolved and rejected. For a file, read its exact bytes/hash, discover artifact_publish with tool_search if it is deferred, and use its native schema with source=file, path, sha256 and media_type. Copy the returned immutable content_ref into artifact_commit; a file hash is not an artifact selector and must never be prefixed with artifact://. A stored Session Text block may be published using source=message_block and its actual message_id, block_index and block digest. Root artifact_commit opens the existing bound Program without creating a Team or a Task. A file path is not an implicit file read. Never select tool parameters or hidden reasoning as the body. This selection does not require creating a Task report or any deliverable the operator did not request.";

pub const EXPLORATION_CLOSEOUT_CONTRACT: &str = concat!("This Task has typed purpose=exploration. Follow its actual objective and acceptance, not a mandatory report workflow. Execute any required control action through the authorized real tool and inspect its durable result; final prose is not an action. A control Task need not create an additional report artifact. ", carrier_submission_text!(), " ", carrier_closeout_text!(), " A control Task that has not been accepted is retired explicitly through authorized task_withdraw with a truthful reason_ref and real evidence_refs, or task_release when work must remain available. Withdrawal/release is not acceptance and never satisfies an unmet user obligation. If the actual objective requires a deliverable, submit that deliverable normally. Do not create a report or publish a redundant topic message just to restate an already current objective review: new work evidence changes the reviewed manifest. Preserve unresolved work and stop honestly if authorization or evidence is missing.");

pub(crate) fn worker_terminal_action_ids(
    mode: &str,
    purpose: harness_contract::agent_action::TaskPurpose,
) -> &'static [&'static str] {
    use harness_contract::agent_action::*;
    match mode {
        "review" => &[TASK_REVIEW_TOOL_ID],
        "coordination" => &[MESSAGE_PUBLISH_TOOL_ID],
        _ if purpose == TaskPurpose::Exploration => &[
            TASK_SUBMIT_TOOL_ID, TASK_WITHDRAW_TOOL_ID, TASK_RELEASE_TOOL_ID, TASK_SUPERSEDE_TOOL_ID,
        ],
        _ => &[TASK_SUBMIT_TOOL_ID],
    }
}

pub(crate) fn worker_closeout_action_ids(
    mode: &str,
    purpose: harness_contract::agent_action::TaskPurpose,
) -> Vec<&'static str> {
    use harness_contract::agent_action::*;
    let mut actions = worker_terminal_action_ids(mode, purpose).to_vec();
    if mode == "execute" {
        actions.extend([ARTIFACT_COMMIT_TOOL_ID, "artifact_publish"]);
        if purpose == TaskPurpose::Exploration {
            actions.extend([TASK_REVIEW_TOOL_ID, MESSAGE_PUBLISH_TOOL_ID]);
        }
    }
    actions
}

#[cfg(test)]
#[path = "order_contract/own823c_tests.rs"]
mod own823c_tests;

#[cfg(test)]
#[path = "order_contract/tierb_tests.rs"]
mod tierb_tests;
