//! Stable Agent-first collaboration actions.
//!
//! Model-facing inputs intentionally contain only semantic intent and durable
//! references. Runtime identity, authorization, revisions, leases and physical
//! execution topology are bound by the trusted host in [`AgentActionEnvelope`].

use std::collections::{BTreeMap, BTreeSet};

use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::refusal_codes::RefusalEnvelope;

pub const STATE_INSPECT_TOOL_ID: &str = "state_inspect";
pub const TEAM_CREATE_TOOL_ID: &str = "team_create";
pub const AGENT_INVITE_TOOL_ID: &str = "agent_invite";
pub const TASK_PUBLISH_TOOL_ID: &str = "task_publish";
pub const TASK_CLAIM_TOOL_ID: &str = "task_claim";
pub const TASK_RELEASE_TOOL_ID: &str = "task_release";
pub const TASK_SUPERSEDE_TOOL_ID: &str = "task_supersede";
pub const TASK_SUBMIT_TOOL_ID: &str = "task_submit";
pub const TASK_REVIEW_TOOL_ID: &str = "task_review";
pub const MESSAGE_PUBLISH_TOOL_ID: &str = "message_publish";
pub const ARTIFACT_COMMIT_TOOL_ID: &str = "artifact_commit";
pub const OBJECTIVE_COMPLETE_REQUEST_TOOL_ID: &str = "objective_complete_request";
pub const OBJECTIVE_UPDATE_TOOL_ID: &str = "objective_update";
pub const OBJECTIVE_REVIEW_TOOL_ID: &str = "objective_review";
pub const TASK_WITHDRAW_TOOL_ID: &str = "task_withdraw";
pub const MEMBERSHIP_UPDATE_TOOL_ID: &str = "membership_update";
pub const TEAM_UPDATE_TOOL_ID: &str = "team_update";
/// Internal Program lifecycle action. It is deliberately absent from
/// AGENT_ACTION_TOOL_IDS: only Runtime may resume a Program onto a new
/// Turn, never the model.
pub const PROGRAM_RESUMED_ACTION_KIND: &str = "program_resumed";

pub const AGENT_ACTION_TOOL_IDS: &[&str] = &[
    STATE_INSPECT_TOOL_ID,
    TEAM_CREATE_TOOL_ID,
    AGENT_INVITE_TOOL_ID,
    TASK_PUBLISH_TOOL_ID,
    TASK_CLAIM_TOOL_ID,
    TASK_RELEASE_TOOL_ID,
    TASK_SUPERSEDE_TOOL_ID,
    TASK_SUBMIT_TOOL_ID,
    TASK_REVIEW_TOOL_ID,
    MESSAGE_PUBLISH_TOOL_ID,
    ARTIFACT_COMMIT_TOOL_ID,
    OBJECTIVE_COMPLETE_REQUEST_TOOL_ID,
    OBJECTIVE_UPDATE_TOOL_ID,
    OBJECTIVE_REVIEW_TOOL_ID,
    TASK_WITHDRAW_TOOL_ID,
    MEMBERSHIP_UPDATE_TOOL_ID,
    TEAM_UPDATE_TOOL_ID,
];

/// Stable Objective identity for one conversational turn. The trusted host
/// and Gateway derive this independently from Runtime-owned lineage so model
/// JSON never carries it.
#[must_use]
pub fn root_objective_id(session_id: &str, turn_id: &str) -> String {
    let digest = Sha256::digest(format!("{session_id}|{turn_id}").as_bytes());
    format!("objective:{digest:x}")
}

#[must_use]
pub fn program_id_for_objective(objective_id: &str) -> String {
    let digest = Sha256::digest(objective_id.as_bytes());
    format!("program:{digest:x}")
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct StateInspectInput {
    /// Focused metadata search over the current Program directory.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub query: Option<String>,
    /// Root only: yield to active workers after inspecting state. Leave false
    /// to keep planning, publishing dependent tasks or doing useful work.
    #[serde(default)]
    pub wait_for_workers: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub scope_ref: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub after_revision: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub page_cursor: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub entry_ref: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct TeamCreateInput {
    pub name: String,
    pub mission: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub objective: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct AgentInviteInput {
    pub team_ref: String,
    pub role: String,
    pub mission: String,
    /// Optional semantic capability hints. Prefer Runtime effect names
    /// `read`, `search`, `write`, `test`, and `network` when the effect is
    /// known. Domain labels such as `formal_methods` or `literature_review`
    /// remain useful matching hints; Runtime, not the model, translates them
    /// into a concrete Agent definition and least-privilege tool grant.
    #[serde(default)]
    pub required_capabilities: Vec<String>,
    /// Existing configured identity to attach to this Program. Runtime still
    /// creates a distinct membership/run scope, never a second hidden Agent.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub existing_agent_ref: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub definition_ref: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model_profile_ref: Option<String>,
    #[serde(default)]
    pub expertise_hints: Vec<String>,
    #[serde(default)]
    pub execution_requirements: Vec<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum TaskPurpose {
    Delivery,
    Exploration,
}

impl Default for TaskPurpose {
    fn default() -> Self {
        Self::Delivery
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct TaskPublishInput {
    pub team_ref: String,
    pub title: String,
    pub objective: String,
    pub acceptance: String,
    /// Where this Task's acceptance statement came from.
    ///
    /// An operator-derived statement restates what the operator asked for. An
    /// agent-invented one adds a rung the operator never named, and the two cost
    /// very differently: one live run invented three extra criteria, a reviewer
    /// enforced them line by line, and the run burned 300+ steps without a
    /// completion request. Recording provenance at authoring time lets the
    /// reviewer refuse a rework that rests only on an invented standard without
    /// ever second-guessing the operator's own requirement.
    #[serde(default)]
    pub criterion_source: CriterionSource,
    /// Optional machine-checkable acceptance hints (advisory). Prose
    /// `acceptance` stays authoritative; checks guide worker self-check and
    /// reviewer evidence citation.
    #[serde(default)]
    pub acceptance_checks: Vec<String>,
    /// Optional semantic capability hints. The five portable execution
    /// effects are `read`, `search`, `write`, `test`, and `network`. Unknown
    /// domain labels are never treated as trusted permissions and never make
    /// an otherwise runnable Task permanently undispatchable.
    #[serde(default)]
    pub required_capabilities: Vec<String>,
    #[serde(default)]
    pub depends_on: Vec<String>,
    #[serde(default)]
    pub obligation_refs: Vec<String>,
    #[serde(default)]
    pub purpose: TaskPurpose,
    #[serde(default)]
    pub execution_requirements: Vec<String>,
    /// Who is a good fit for this Task, as free-form domain labels (for example
    /// "rust", "concurrency", "memory-architecture"). Advisory only: Runtime uses
    /// them to rank otherwise-eligible members, and never to grant a capability,
    /// to replace the independence rule, or to make a Task undispatchable. Leave
    /// empty and Runtime ranks by independence and load alone.
    #[serde(default)]
    pub expertise_hints: Vec<String>,
}

/// Provenance of a Task's acceptance statement.
///
/// Defaults to `OperatorDerived` so an older payload that says nothing is
/// treated as the operator's own requirement rather than silently demoted.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum CriterionSource {
    OperatorDerived,
    AgentInvented,
}

impl Default for CriterionSource {
    fn default() -> Self {
        Self::OperatorDerived
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct TaskClaimInput {
    pub task_ref: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct TaskReleaseInput {
    pub task_ref: String,
    pub reason: String,
    /// Claim generation observed by the release owner.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expected_claim_generation: Option<u64>,
}

/// Retire failed or invalidated work in favor of one or more concrete successor
/// Tasks. A single successor is a replacement; multiple successors are an
/// explicit split. Runtime keeps the original Task and its failure history as
/// durable audit facts rather than pretending it completed.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct TaskSupersedeInput {
    pub task_ref: String,
    pub replacement_task_refs: Vec<String>,
    pub reason: String,
    pub evidence_refs: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct TaskWithdrawInput {
    pub task_ref: String,
    /// Durable explanation of the withdrawal.  A free-form string here used
    /// to let a model claim a plan change without a readable record.
    pub reason_ref: String,
    #[serde(default)]
    pub evidence_refs: Vec<String>,
}

/// Runtime-only result of a physical Agent attempt. It uses the same durable
/// Program journal but is intentionally not registered as a model tool.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum AgentAttemptMode {
    Execute,
    Review,
    Coordination,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct TaskAttemptFailInput {
    pub task_ref: String,
    pub execution_id: String,
    pub mode: AgentAttemptMode,
    pub reason: String,
    pub retryable: bool,
}

/// Runtime-only admission record for one physical Agent graph. This closes
/// the interval between executor admission and the Agent's first semantic
/// action, so cancellation and recovery can always find the exact effect.
/// It is not exposed as a model tool.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct TaskAttemptDispatchInput {
    pub task_ref: String,
    pub execution_id: String,
    pub agent_ref: String,
    pub membership_id: String,
    pub mode: AgentAttemptMode,
    pub generation: u64,
}

/// Submit the result of the Task bound to this execution only once it exists.
/// A submission needs a body: the report written as normal response Text in this
/// response (or the latest report saved for this same Task, Agent, claim and
/// attempt), selected through `deliverable`, or at least one `artifact_refs`
/// entry committed by this claim. A submission with neither is refused
/// (`task_submission_has_no_artifact`): write the report first, then submit.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct TaskSubmitInput {
    pub task_ref: String,
    /// Your own deliverable artifact references returned as `changed_refs` by
    /// `artifact_commit`, bound to this Task and active claim. Never include
    /// peer-produced dependency artifacts here: read their retained content
    /// and cite the returned durable observations in `evidence_refs` instead.
    /// For an ordinary report using `deliverable`, leave this array empty.
    /// Runtime binds your committed content automatically.
    #[serde(default)]
    pub artifact_refs: Vec<String>,
    /// Supporting source, command, test, or file observations using durable
    /// tool:// or artifact:// references, never action receipt: IDs. Runtime
    /// attaches the committed artifact content automatically.
    #[serde(default)]
    pub evidence_refs: Vec<String>,
    /// Known limitations, risks, or follow-up opportunities disclosed to the
    /// independent reviewer. A reviewer may accept them as non-blocking; its
    /// accept verdict is the sole Task completion authority.
    #[serde(default)]
    pub unresolved: Vec<String>,
    /// Optional one-shot deliverable. The model selects one non-empty Text
    /// block from its own response; Runtime persists it through exactly the
    /// same artifact path as `artifact_commit` (empty content is refused) and
    /// binds it to this Task, so a single `task_submit` step is enough.
    /// `artifact_refs` stays authoritative for file-backed or multi-part
    /// deliverables; when both are present `artifact_refs` wins.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub deliverable: Option<TaskOneShotDeliverable>,
}

/// One-shot Task deliverable selection. Only `block_index`/`kind`/`title` are
/// authored by the model; `resolved_content_ref` is set by Runtime and must
/// never be provided by a model.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct TaskOneShotDeliverable {
    /// Zero-based index of the Text block in the current model response.
    #[serde(default)]
    pub block_index: usize,
    #[serde(default)]
    pub kind: String,
    #[serde(default)]
    pub title: String,
    /// Host-resolved durable `artifact://` selector. Runtime-filled only.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub resolved_content_ref: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum TaskReviewDecision {
    Accept,
    Challenge,
    Rework,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct TaskReviewInput {
    pub task_ref: String,
    pub decision: TaskReviewDecision,
    pub reason: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub operator_requirement: Option<String>,
    /// Durable tool:// or artifact:// observations used for the independent
    /// verdict after retrieving/inspecting the submitted artifact, never action
    /// receipt: IDs. Runtime already knows which artifacts belong to the Task.
    #[serde(default)]
    pub evidence_refs: Vec<String>,
    /// 032 K3: named gaps the verdict leaves open (optional; default empty so
    /// every existing payload keeps its exact wire shape). K2's MissionVerdict
    /// fills the same fields - one shape, no second directive list.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub gaps: Vec<String>,
    /// Actions the reviewer asks for next. Durable fact for the next claim and
    /// for the root's dispatch decisions; Runtime never dispatches from here.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub directed_actions: Vec<String>,
}

/// Model-authored treatment of a source-bound issue. This classifies evidence;
/// it does not turn Task acceptance into a factual truth assertion.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum IssueDispositionKind {
    MustResolve,
    Disclose,
    Resolved,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct IssueDisposition {
    pub issue_ref: String,
    pub disposition: IssueDispositionKind,
    pub reason_ref: String,
    #[serde(default)]
    pub evidence_refs: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct MessagePublishInput {
    pub topic_ref: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub summary: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub content_ref: Option<String>,
    #[serde(default)]
    pub refs: Vec<String>,
    #[serde(default)]
    pub recipients: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub intent: Option<TaskIntent>,
    /// Root adjudication of source-bound issues returned by state_inspect.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub issue_dispositions: Vec<IssueDisposition>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum TaskIntentKind {
    Offer,
    Decline,
    RequestHelp,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct TaskIntent {
    pub task_ref: String,
    pub kind: TaskIntentKind,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason_ref: Option<String>,
    #[serde(default)]
    pub requested_capability_refs: Vec<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum ObjectiveUpdateOperation {
    Add,
    Replace,
    Retire,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ObjectiveUpdateInput {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub criterion_ref: Option<String>,
    pub operation: ObjectiveUpdateOperation,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub statement_ref: Option<String>,
    #[serde(default)]
    pub source_refs: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason_ref: Option<String>,
    #[serde(default)]
    pub evidence_requirements: Vec<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum ObjectiveReviewDecision {
    Satisfied,
    Gap,
    Blocked,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ObjectiveReviewInput {
    /// Exact Goal criterion or obligation reference returned by state_inspect.
    pub criterion_ref: String,
    pub decision: ObjectiveReviewDecision,
    /// The delivered result **artifact** references this review covers, in the
    /// `artifact:<id>` form an accepted Task returned from `task_submit`. Never
    /// `task:<id>`: a Task is work, not a result, and a review that names one
    /// has no current result to verify and is refused with "independent review
    /// has no current results". For a satisfied verdict, list every result ref
    /// in the active completion request.
    #[serde(default)]
    pub result_refs: Vec<String>,
    /// Durable evidence references produced by actually reading those results:
    /// `tool://` receipts from `evidence_retrieve`/`read_ref`, or `artifact://`
    /// selectors. Prose assertions are not evidence.
    #[serde(default)]
    pub evidence_refs: Vec<String>,
    /// A durable reference to the review body itself, such as an
    /// `artifact://` selector for the report this reviewer wrote.
    ///
    /// Optional. Runtime derives one from this review's own durable Goal record
    /// when the model does not supply it, because requiring it forced a
    /// multi-step workflow (write a report, commit it, cite it) that a reviewer
    /// could not complete: one live run was refused for the missing field three
    /// times and then failed to publish the report it was told to write. The
    /// field carries no verification weight - the verdict, `reason`,
    /// `result_refs` and `evidence_refs` are what the gate reads.
    #[serde(default)]
    pub reason_ref: String,
    /// What is missing, in prose. Required for a `gap` or `blocked` verdict:
    /// a negative verdict that states nothing blocks completion without telling
    /// the root model what to do next. The field did not exist before, so a
    /// reviewer that wanted to explain itself had nowhere to put it - one live
    /// run returned `gap` with an empty reason and a bare `reason_ref`, and the
    /// Objective stayed open with nothing actionable recorded.
    #[serde(default)]
    pub reason: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum MembershipOperation {
    Join,
    Leave,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct MembershipUpdateInput {
    pub agent_ref: String,
    pub team_ref: String,
    pub operation: MembershipOperation,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason_ref: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct TeamUpdateInput {
    pub team_ref: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mission_ref: Option<String>,
    #[serde(default)]
    pub request_retire: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason_ref: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ArtifactCommitInput {
    /// An immutable artifact:// selector from artifact_publish, or
    /// current_message_block:<zero-based-index> selecting an explicit Text
    /// block in this model response. The Host persists only that block.
    pub content_ref: String,
    pub kind: String,
    pub title: String,
    /// Additional semantic relations. For an executing Agent, Runtime always
    /// appends the actor's currently claimed Task from its attested execution
    /// binding; the model does not need to repeat that Task ID here.
    #[serde(default)]
    pub relates_to: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ObjectiveCompleteRequestInput {
    /// Result references are typed by their durable selector prefix. Runtime
    /// may derive a display artifact, but a report artifact is not mandatory
    /// for effects, structured data, or a user decision.
    #[serde(default)]
    pub result_refs: Vec<String>,
    #[serde(default)]
    pub evidence_refs: Vec<String>,
    /// Objective-level delivery blockers only. Accepted Task disclosures stay
    /// visible in the Program projection but are not duplicated here.
    #[serde(default)]
    pub unresolved: Vec<String>,
    /// EXCEPTION EXIT: the model judges the goal unreachable after repeated
    /// attempts with no new progress. Requires a non-empty `blocked_reason`,
    /// `human_review_required` and at least one `recommended_next_action`;
    /// Runtime refuses it while the Program still has work in flight, so a
    /// blocked exit is accepted only once the remaining work is exhausted.
    #[serde(default)]
    pub blocked: bool,
    #[serde(default)]
    pub blocked_reason: Option<String>,
    #[serde(default)]
    pub human_review_required: bool,
    #[serde(default)]
    pub recommended_next_actions: Vec<String>,
}

/// Runtime-only resume of one existing Objective Program onto a fresh Turn.
///
/// The identity fields are semantic facts the Program projection re-checks:
/// the Objective and Program must be the ones the caller names, the previous
/// Turn must be the Program's current Turn, and the new Turn must be non-empty
/// and different. The action is idempotent by `(program_id, from_turn_id)`, so
/// a retried wake of the same waiting Objective cannot move the Program twice.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ProgramResumedInput {
    pub objective_id: String,
    pub program_id: String,
    /// Execution graph that owns the resumed Turn. The Program and its Goal
    /// rebind to this graph so every later turn-scoped lookup authenticates.
    pub root_execution_id: String,
    pub from_turn_id: String,
    pub turn_id: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum AgentActorKind {
    Root,
    TeamLead,
    Agent,
    Supervisor,
}

/// Original physical graph node attempt authenticated by Runtime.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct OriginalAgentExecution {
    pub graph_id: String,
    pub node_id: String,
    pub attempt: u32,
}

/// Trusted identity injected by Runtime. It is never accepted from model JSON.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct AgentActorBinding {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub original_execution: Option<OriginalAgentExecution>,
    pub objective_id: String,
    pub program_id: String,
    pub session_id: String,
    pub turn_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub root_execution_id: Option<String>,
    /// Runtime-frozen collaboration cardinality for this Objective. It is
    /// inherited by delegated actors and never accepted in model tool JSON.
    #[serde(default)]
    pub required_team_count: u8,
    /// Only an explicit exact quantity imposes a ceiling. Some(0) prohibits
    /// Teams; None permits additional Teams above the frozen minimum.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub exact_team_count: Option<u8>,
    /// Trusted immutable preview of the user Objective. It is persisted when
    /// the Program opens so recovery and completion never validate activity
    /// counts without the business goal that gave them meaning.
    #[serde(default)]
    pub objective_summary: String,
    #[serde(default)]
    pub model_lease: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub permission_ceiling: Option<crate::policy::PermissionMode>,
    #[serde(default)]
    pub resource_scopes: Vec<String>,
    pub actor_id: String,
    pub kind: AgentActorKind,
    /// Trusted physical execution fence for delegated actors. Runtime binds
    /// this from the parent graph; model-authored JSON never supplies it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub execution_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub team_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub agent_id: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(tag = "kind", content = "input", rename_all = "snake_case")]
pub enum AgentAction {
    StateInspect(StateInspectInput),
    TeamCreate(TeamCreateInput),
    AgentInvite(AgentInviteInput),
    TaskPublish(TaskPublishInput),
    TaskClaim(TaskClaimInput),
    TaskRelease(TaskReleaseInput),
    TaskSupersede(TaskSupersedeInput),
    TaskWithdraw(TaskWithdrawInput),
    TaskAttemptDispatch(TaskAttemptDispatchInput),
    TaskAttemptFail(TaskAttemptFailInput),
    TaskSubmit(TaskSubmitInput),
    TaskReview(TaskReviewInput),
    MessagePublish(MessagePublishInput),
    ArtifactCommit(ArtifactCommitInput),
    ObjectiveUpdate(ObjectiveUpdateInput),
    ObjectiveReview(ObjectiveReviewInput),
    MembershipUpdate(MembershipUpdateInput),
    TeamUpdate(TeamUpdateInput),
    ObjectiveCompleteRequest(ObjectiveCompleteRequestInput),
    /// Runtime resumed an existing Objective Program onto a new Turn.
    ProgramResumed(ProgramResumedInput),
}

/// Describes the effect of an action; this is not an authorization grant.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EffectClass {
    DurableEffect,
    ReadEvidence,
    ProgramState,
}

impl AgentAction {
    #[must_use]
    pub const fn effect_class(&self) -> EffectClass {
        match self {
            Self::StateInspect(_) => EffectClass::ReadEvidence,
            Self::TaskSubmit(_) | Self::ArtifactCommit(_) => EffectClass::DurableEffect,
            Self::TeamCreate(_) | Self::AgentInvite(_) | Self::TaskPublish(_)
            | Self::TaskClaim(_) | Self::TaskRelease(_) | Self::TaskSupersede(_)
            | Self::TaskWithdraw(_) | Self::TaskAttemptDispatch(_) | Self::TaskAttemptFail(_)
            | Self::TaskReview(_) | Self::MessagePublish(_) | Self::ObjectiveUpdate(_)
            | Self::ObjectiveReview(_) | Self::MembershipUpdate(_) | Self::TeamUpdate(_)
            | Self::ObjectiveCompleteRequest(_) | Self::ProgramResumed(_) => EffectClass::ProgramState,
        }
    }

    /// A submitted Task inherits its already authenticated artifact backing;
    /// registering an artifact is the durable effect needing a new root owner.
    #[must_use]
    pub const fn requires_original_physical_execution(&self) -> bool {
        match self.effect_class() {
            EffectClass::DurableEffect => matches!(self, Self::ArtifactCommit(_)),
            EffectClass::ReadEvidence | EffectClass::ProgramState => false,
        }
    }
}

impl AgentAction {
    #[must_use]
    pub const fn kind(&self) -> &'static str {
        match self {
            Self::StateInspect(_) => STATE_INSPECT_TOOL_ID,
            Self::TeamCreate(_) => TEAM_CREATE_TOOL_ID,
            Self::AgentInvite(_) => AGENT_INVITE_TOOL_ID,
            Self::TaskPublish(_) => TASK_PUBLISH_TOOL_ID,
            Self::TaskClaim(_) => TASK_CLAIM_TOOL_ID,
            Self::TaskRelease(_) => TASK_RELEASE_TOOL_ID,
            Self::TaskSupersede(_) => TASK_SUPERSEDE_TOOL_ID,
            Self::TaskWithdraw(_) => TASK_WITHDRAW_TOOL_ID,
            Self::TaskAttemptDispatch(_) => "task_attempt_dispatch_internal",
            Self::TaskAttemptFail(_) => "task_attempt_fail_internal",
            Self::TaskSubmit(_) => TASK_SUBMIT_TOOL_ID,
            Self::TaskReview(_) => TASK_REVIEW_TOOL_ID,
            Self::MessagePublish(_) => MESSAGE_PUBLISH_TOOL_ID,
            Self::ArtifactCommit(_) => ARTIFACT_COMMIT_TOOL_ID,
            Self::ObjectiveUpdate(_) => OBJECTIVE_UPDATE_TOOL_ID,
            Self::ObjectiveReview(_) => OBJECTIVE_REVIEW_TOOL_ID,
            Self::MembershipUpdate(_) => MEMBERSHIP_UPDATE_TOOL_ID,
            Self::TeamUpdate(_) => TEAM_UPDATE_TOOL_ID,
            Self::ObjectiveCompleteRequest(_) => OBJECTIVE_COMPLETE_REQUEST_TOOL_ID,
            Self::ProgramResumed(_) => PROGRAM_RESUMED_ACTION_KIND,
        }
    }

    /// Check the action against its own contract.
    ///
    /// The refusal that comes back carries its teaching: the code, the path it
    /// violated, the legal form of that path, and - when the field is one of
    /// the reference families - the sibling vocabulary hint. The judgement
    /// itself is unchanged; only the refusal's payload grew.
    pub fn validate(&self) -> Result<(), AgentActionValidationError> {
        self.validate_shape()
            .map_err(|error| AgentActionValidationError::Enveloped(Box::new(
                crate::refusal_codes::envelope_for(self, &error),
            )))
    }

    /// The JSON schema of this action's input, derived from the same derive
    /// the tool catalog uses.
    ///
    /// One source: the schema comes from the types themselves, so a refusal can
    /// show the legal form of the field it refused without a second hand-written
    /// table of shapes drifting away from the contract.
    #[must_use]
    pub fn input_schema(&self) -> Option<serde_json::Value> {
        let schema = serde_json::to_value(schemars::schema_for!(AgentAction)).ok()?;
        let definitions = schema.get("$defs").cloned();
        // The derive may answer with a `$ref` into `$defs`; the variants live in
        // the definition, so the search looks there too.
        let root = if schema
            .get("oneOf")
            .or_else(|| schema.get("anyOf"))
            .is_some()
        {
            schema.clone()
        } else {
            schema
                .get("$defs")
                .and_then(serde_json::Value::as_object)
                .and_then(|defs| {
                    defs.values().find(|value| {
                        value.get("oneOf").or_else(|| value.get("anyOf")).is_some()
                    })
                })
                .cloned()
                .unwrap_or_else(|| schema.clone())
        };
        let variants = root
            .get("oneOf")
            .or_else(|| root.get("anyOf"))
            .and_then(serde_json::Value::as_array)?;
        for variant in variants {
            let Some(properties) = variant.get("properties").and_then(serde_json::Value::as_object)
            else {
                continue;
            };
            let kind = properties
                .get("kind")
                .and_then(|kind| kind.get("const"))
                .and_then(serde_json::Value::as_str);
            if kind != Some(self.kind()) {
                continue;
            }
            let mut input = properties
                .get("input")
                .cloned()
                .unwrap_or_else(|| variant.clone());
            // The variant's input is often a `$ref` into the definitions; the
            // definitions travel with it so a reference inside the input still
            // resolves.
            if let (Some(defs), Some(map)) = (definitions.as_ref(), input.as_object_mut()) {
                map.insert("$defs".to_string(), defs.clone());
            }
            return Some(input);
        }
        None
    }

    fn validate_shape(&self) -> Result<(), AgentActionValidationError> {
        match self {
            Self::StateInspect(input) => {
                optional_nonempty("scope_ref", input.scope_ref.as_deref())?;
                optional_nonempty("entry_ref", input.entry_ref.as_deref())?;
                optional_nonempty("page_cursor", input.page_cursor.as_deref())?;
                optional_nonempty("query", input.query.as_deref())?;
                if (input.page_cursor.is_some() || input.query.is_some())
                    && (input.scope_ref.is_some() || input.entry_ref.is_some())
                {
                    return Err(AgentActionValidationError::Rejected(
                        "state_inspect accepts either an exact `entry_ref`/`scope_ref` OR a `query`/`page_cursor`, not both; drop the cursor to read the exact reference",
                    ));
                }
            }
            Self::TeamCreate(input) => {
                required("name", &input.name)?;
                required("mission", &input.mission)?;
                optional_nonempty("objective", input.objective.as_deref())?;
            }
            Self::AgentInvite(input) => {
                required("team_ref", &input.team_ref)?;
                required("role", &input.role)?;
                required("mission", &input.mission)?;
                unique_nonempty("required_capabilities", &input.required_capabilities)?;
            }
            Self::TaskPublish(input) => {
                required("team_ref", &input.team_ref)?;
                required("title", &input.title)?;
                required("objective", &input.objective)?;
                required("acceptance", &input.acceptance)?;
                unique_nonempty("required_capabilities", &input.required_capabilities)?;
                unique_nonempty("depends_on", &input.depends_on)?;
            }
            Self::TaskClaim(input) => {
                required("task_ref", &input.task_ref)?;
                optional_nonempty("reason", input.reason.as_deref())?;
            }
            Self::TaskRelease(input) => {
                required("task_ref", &input.task_ref)?;
                required("reason", &input.reason)?;
            }
            Self::TaskSupersede(input) => {
                required("task_ref", &input.task_ref)?;
                required("reason", &input.reason)?;
                if input.replacement_task_refs.is_empty() {
                    return Err(AgentActionValidationError::Missing("replacement_task_refs"));
                }
                if input.evidence_refs.is_empty() {
                    return Err(AgentActionValidationError::Missing("evidence_refs"));
                }
                unique_nonempty("replacement_task_refs", &input.replacement_task_refs)?;
                unique_nonempty("evidence_refs", &input.evidence_refs)?;
                if input
                    .replacement_task_refs
                    .iter()
                    .any(|replacement| replacement == &input.task_ref)
                {
                    return Err(AgentActionValidationError::Duplicate(
                        "task_ref_in_replacement_task_refs",
                    ));
                }
            }
            Self::TaskWithdraw(input) => {
                required("task_ref", &input.task_ref)?;
                required("reason_ref", &input.reason_ref)?;
                unique_nonempty("evidence_refs", &input.evidence_refs)?;
            }
            Self::TaskAttemptDispatch(input) => {
                required("task_ref", &input.task_ref)?;
                required("execution_id", &input.execution_id)?;
                required("agent_ref", &input.agent_ref)?;
                required("membership_id", &input.membership_id)?;
            }
            Self::TaskAttemptFail(input) => {
                required("task_ref", &input.task_ref)?;
                required("execution_id", &input.execution_id)?;
                required("reason", &input.reason)?;
            }
            Self::TaskSubmit(input) => {
                required("task_ref", &input.task_ref)?;
                // A Task result is either an explicit set of committed
                // artifact refs, or one one-shot deliverable block that
                // Runtime expands into exactly that canonical path. An empty
                // submission with neither is still rejected.
                if input.artifact_refs.is_empty() && input.deliverable.is_none() {
                    return Err(AgentActionValidationError::Rejected(
                        TASK_SUBMIT_RESULT_RULE,
                    ));
                }
                unique_nonempty("artifact_refs", &input.artifact_refs)?;
                unique_nonempty("evidence_refs", &input.evidence_refs)?;
                unique_nonempty("unresolved", &input.unresolved)?;
            }
            Self::TaskReview(input) => {
                required("task_ref", &input.task_ref)?;
                required("reason", &input.reason)?;
                unique_nonempty("evidence_refs", &input.evidence_refs)?;
            }
            Self::MessagePublish(input) => {
                required("topic_ref", &input.topic_ref)?;
                optional_nonempty("summary", input.summary.as_deref())?;
                optional_nonempty("content_ref", input.content_ref.as_deref())?;
                if input.summary.is_none() && input.content_ref.is_none() {
                    return Err(AgentActionValidationError::Missing(
                        "summary_or_content_ref",
                    ));
                }
                unique_nonempty("refs", &input.refs)?;
                unique_nonempty("recipients", &input.recipients)?;
                let issue_refs = input
                    .issue_dispositions
                    .iter()
                    .map(|item| item.issue_ref.clone())
                    .collect::<Vec<_>>();
                unique_nonempty("issue_dispositions.issue_ref", &issue_refs)?;
                for item in &input.issue_dispositions {
                    required("issue_dispositions.issue_ref", &item.issue_ref)?;
                    required("issue_dispositions.reason_ref", &item.reason_ref)?;
                    unique_nonempty("issue_dispositions.evidence_refs", &item.evidence_refs)?;
                    if item.evidence_refs.is_empty() {
                        return Err(AgentActionValidationError::Missing(
                            "issue_dispositions.evidence_refs",
                        ));
                    }
                }
                if let Some(intent) = &input.intent {
                    required("intent.task_ref", &intent.task_ref)?;
                    optional_nonempty("intent.reason_ref", intent.reason_ref.as_deref())?;
                    unique_nonempty(
                        "intent.requested_capability_refs",
                        &intent.requested_capability_refs,
                    )?;
                }
            }
            Self::ArtifactCommit(input) => {
                required("content_ref", &input.content_ref)?;
                required("kind", &input.kind)?;
                required("title", &input.title)?;
                unique_nonempty("relates_to", &input.relates_to)?;
            }
            Self::ObjectiveUpdate(input) => {
                optional_nonempty("criterion_ref", input.criterion_ref.as_deref())?;
                optional_nonempty("statement_ref", input.statement_ref.as_deref())?;
                optional_nonempty("reason_ref", input.reason_ref.as_deref())?;
                unique_nonempty("source_refs", &input.source_refs)?;
                unique_nonempty("evidence_requirements", &input.evidence_requirements)?;
                if matches!(input.operation, ObjectiveUpdateOperation::Add)
                    && (input.statement_ref.is_none() || input.source_refs.is_empty())
                {
                    return Err(AgentActionValidationError::Rejected(OBJECTIVE_ADD_RULE));
                }
                if matches!(
                    input.operation,
                    ObjectiveUpdateOperation::Replace | ObjectiveUpdateOperation::Retire
                ) && (input.criterion_ref.is_none()
                    || input.source_refs.is_empty()
                    || input.reason_ref.is_none())
                {
                    return Err(AgentActionValidationError::Rejected(OBJECTIVE_EVOLVE_RULE));
                }
            }
            Self::ObjectiveReview(input) => {
                required("criterion_ref", &input.criterion_ref)?;
                unique_nonempty("result_refs", &input.result_refs)?;
                unique_nonempty("evidence_refs", &input.evidence_refs)?;
                if input.result_refs.is_empty() && input.evidence_refs.is_empty() {
                    return Err(AgentActionValidationError::Rejected(
                        OBJECTIVE_REVIEW_SUPPORT_RULE,
                    ));
                }
                if matches!(
                    input.decision,
                    ObjectiveReviewDecision::Gap | ObjectiveReviewDecision::Blocked
                ) && input
                    .reason
                    .trim()
                    .chars()
                    .count()
                    < MIN_NEGATIVE_OBJECTIVE_REVIEW_REASON_CHARS
                {
                    return Err(AgentActionValidationError::Rejected(
                        OBJECTIVE_REVIEW_REASON_RULE,
                    ));
                }
            }
            Self::MembershipUpdate(input) => {
                required("agent_ref", &input.agent_ref)?;
                required("team_ref", &input.team_ref)?;
                optional_nonempty("reason_ref", input.reason_ref.as_deref())?;
            }
            Self::TeamUpdate(input) => {
                required("team_ref", &input.team_ref)?;
                optional_nonempty("mission_ref", input.mission_ref.as_deref())?;
                optional_nonempty("reason_ref", input.reason_ref.as_deref())?;
            }
            Self::ObjectiveCompleteRequest(input) => {
                if input.result_refs.is_empty() {
                    return Err(AgentActionValidationError::Rejected(
                        OBJECTIVE_COMPLETE_RESULT_RULE,
                    ));
                }
                unique_nonempty("result_refs", &input.result_refs)?;
                unique_nonempty("evidence_refs", &input.evidence_refs)?;
                unique_nonempty("unresolved", &input.unresolved)?;
            }
            Self::ProgramResumed(input) => {
                required("objective_id", &input.objective_id)?;
                required("program_id", &input.program_id)?;
                required("root_execution_id", &input.root_execution_id)?;
                required("from_turn_id", &input.from_turn_id)?;
                required("turn_id", &input.turn_id)?;
                if input.turn_id == input.from_turn_id {
                    return Err(AgentActionValidationError::Rejected(
                        PROGRAM_RESUMED_TURN_RULE,
                    ));
                }
            }
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct AgentActionEnvelope {
    pub action_id: String,
    pub actor: AgentActorBinding,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expected_revision: Option<u64>,
    pub action: AgentAction,
}

/// Fold complete, ordered applied Program actions into per-execution attempt state.
/// The caller must prove the journal is complete and ordered; an empty fold is
/// not by itself evidence that a Program does not exist.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct MemberAttemptFold {
    attempts: BTreeMap<String, MemberAttemptFact>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct MemberAttemptFact {
    task_ref: String,
    mode: AgentAttemptMode,
    generation: u64,
    unsettled: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MemberAttemptObservation {
    Applied,
    /// The caller must authenticate this event and the original Program binding.
    RootNonMember,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MemberAttemptFactError {
    MalformedEnvelope,
    ForeignLineage,
    MissingExecution,
    MismatchedExecution,
    AmbiguousAttempt,
    UnprovenRoot,
    UnverifiedSource,
}

impl MemberAttemptFold {
    /// Observe the payload of one `agentic.action_applied` event.
    pub fn observe_action_applied(
        &mut self,
        payload: &serde_json::Value,
        session_id: &str,
        turn_id: &str,
        program_id: &str,
        original_root_graph: Option<&str>,
    ) -> Result<MemberAttemptObservation, MemberAttemptFactError> {
        let envelope: AgentActionEnvelope = serde_json::from_value(
            payload.get("envelope").cloned().ok_or(MemberAttemptFactError::MalformedEnvelope)?,
        ).map_err(|_| MemberAttemptFactError::MalformedEnvelope)?;
        if envelope.actor.session_id != session_id
            || envelope.actor.turn_id != turn_id
            || envelope.actor.program_id != program_id
        {
            return Err(MemberAttemptFactError::ForeignLineage);
        }
        let dispatch = matches!(&envelope.action, AgentAction::TaskAttemptDispatch(_));
        let settles = matches!(
            &envelope.action,
            AgentAction::TaskAttemptFail(_) | AgentAction::TaskSubmit(_)
                | AgentAction::TaskReview(_) | AgentAction::TaskRelease(_)
        ) || matches!(&envelope.action, AgentAction::MessagePublish(message)
            if message.intent.as_ref().is_some_and(|intent| intent.kind == TaskIntentKind::Decline));
        if !dispatch && !settles {
            return Ok(MemberAttemptObservation::Applied);
        }
        if envelope.actor.kind == AgentActorKind::Root && envelope.actor.execution_id.is_none() {
            if dispatch || matches!(&envelope.action, AgentAction::TaskAttemptFail(_)) {
                return Err(MemberAttemptFactError::MissingExecution);
            }
            let root = original_root_graph.ok_or(MemberAttemptFactError::UnprovenRoot)?;
            let physical = envelope.actor.original_execution.as_ref()
                .ok_or(MemberAttemptFactError::UnprovenRoot)?;
            if envelope.actor.actor_id != format!("root:{session_id}")
                || envelope.actor.root_execution_id.as_deref() != Some(root)
                || physical.graph_id != root || physical.node_id.trim().is_empty()
                || physical.attempt == 0 || envelope.actor.team_id.is_some()
                || envelope.actor.agent_id.is_some()
            {
                return Err(MemberAttemptFactError::UnprovenRoot);
            }
            return Ok(MemberAttemptObservation::RootNonMember);
        }
        let execution_id = envelope.actor.execution_id.as_deref()
            .filter(|value| !value.trim().is_empty())
            .ok_or(MemberAttemptFactError::MissingExecution)?;
        if let AgentAction::TaskAttemptDispatch(input) = &envelope.action {
            if input.execution_id != execution_id {
                return Err(MemberAttemptFactError::MismatchedExecution);
            }
            if let Some(previous) = self.attempts.get(execution_id) {
                if previous.task_ref != input.task_ref || previous.mode != input.mode
                    || previous.generation != input.generation
                {
                    return Err(MemberAttemptFactError::AmbiguousAttempt);
                }
            }
            self.attempts.insert(execution_id.to_owned(), MemberAttemptFact {
                task_ref: input.task_ref.clone(), mode: input.mode,
                generation: input.generation, unsettled: true,
            });
            return Ok(MemberAttemptObservation::Applied);
        }
        if let AgentAction::TaskAttemptFail(input) = &envelope.action {
            if input.execution_id != execution_id {
                return Err(MemberAttemptFactError::MismatchedExecution);
            }
        }
        let task_ref = match &envelope.action {
            AgentAction::TaskAttemptFail(input) => Some(input.task_ref.as_str()),
            AgentAction::TaskSubmit(input) => Some(input.task_ref.as_str()),
            AgentAction::TaskReview(input) => Some(input.task_ref.as_str()),
            AgentAction::TaskRelease(input) => Some(input.task_ref.as_str()),
            AgentAction::MessagePublish(input) => input.intent.as_ref().map(|intent| intent.task_ref.as_str()),
            AgentAction::StateInspect(_) | AgentAction::TeamCreate(_) | AgentAction::AgentInvite(_)
            | AgentAction::TaskPublish(_) | AgentAction::TaskClaim(_) | AgentAction::TaskSupersede(_)
            | AgentAction::TaskWithdraw(_) | AgentAction::TaskAttemptDispatch(_)
            | AgentAction::ArtifactCommit(_) | AgentAction::ObjectiveUpdate(_)
            | AgentAction::ObjectiveReview(_) | AgentAction::MembershipUpdate(_)
            | AgentAction::TeamUpdate(_) | AgentAction::ObjectiveCompleteRequest(_)
            | AgentAction::ProgramResumed(_) => None,
        };
        if let Some(attempt) = self.attempts.get_mut(execution_id) {
            if task_ref != Some(attempt.task_ref.as_str()) {
                return Err(MemberAttemptFactError::AmbiguousAttempt);
            }
            if let AgentAction::TaskAttemptFail(input) = &envelope.action {
                if input.mode != attempt.mode {
                    return Err(MemberAttemptFactError::AmbiguousAttempt);
                }
            }
            attempt.unsettled = false;
        }
        Ok(MemberAttemptObservation::Applied)
    }

    #[must_use]
    pub fn is_unsettled(&self, execution_id: &str) -> bool {
        self.attempts.get(execution_id).is_some_and(|attempt| attempt.unsettled)
    }

    #[must_use]
    pub fn any_unsettled(&self) -> bool {
        self.attempts.values().any(|attempt| attempt.unsettled)
    }
}

impl AgentActionEnvelope {
    pub fn validate(&self) -> Result<(), AgentActionValidationError> {
        required("action_id", &self.action_id)?;
        required("objective_id", &self.actor.objective_id)?;
        required("program_id", &self.actor.program_id)?;
        required("session_id", &self.actor.session_id)?;
        required("turn_id", &self.actor.turn_id)?;
        optional_nonempty("root_execution_id", self.actor.root_execution_id.as_deref())?;
        required("actor_id", &self.actor.actor_id)?;
        optional_nonempty("team_id", self.actor.team_id.as_deref())?;
        optional_nonempty("agent_id", self.actor.agent_id.as_deref())?;
        if matches!(
            self.actor.kind,
            AgentActorKind::Agent | AgentActorKind::TeamLead
        ) && (self.actor.team_id.is_none() || self.actor.agent_id.is_none())
        {
            return Err(AgentActionValidationError::Missing(
                "managed_actor_team_and_agent",
            ));
        }
        self.action.validate()
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum AgentActionStatus {
    Applied,
    Observed,
    Rejected,
    AwaitingResource,
    Blocked,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct AgentActionObservation {
    pub receipt_id: String,
    pub action_id: String,
    pub action: String,
    pub program_id: String,
    /// Program revision of this observation's read view. For a duplicate this
    /// may have advanced since the original action was committed.
    pub revision: u64,
    pub status: AgentActionStatus,
    /// True when Runtime returned the receipt of an already committed action.
    /// Consumers must not repeat dispatch or other derived effects.
    #[serde(default)]
    pub duplicate: bool,
    #[serde(default)]
    pub changed_refs: Vec<String>,
    #[serde(default)]
    pub actionable: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub projection: Option<serde_json::Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<AgentActionErrorObservation>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct AgentActionErrorObservation {
    pub code: String,
    pub message: String,
    #[serde(default)]
    pub recoverable: bool,
}

/// The refusal a validation error carries, without the teaching around it.
///
/// A refusal keeps its judgement when the teaching is attached: the code, the
/// legal form and the hint are added around the refusal, never in place of it.
/// This is what a caller compares when it wants to know that two refusals are
/// the same judgement.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AgentActionRefusal {
    /// A required field was not sent.
    Missing(&'static str),
    /// A field the model sent carries nothing.
    Empty(&'static str, &'static str),
    /// A list field repeats a value.
    Duplicate(&'static str),
    /// A reference field does not carry its canonical form.
    Invalid(&'static str),
    /// A cross-field rule refused the call.
    Rejected(&'static str),
}

impl AgentActionValidationError {
    /// The refusal this error carries.
    #[must_use]
    pub fn refusal(&self) -> AgentActionRefusal {
        match self {
            Self::Missing(field) => AgentActionRefusal::Missing(field),
            Self::Empty(field, rule) => AgentActionRefusal::Empty(field, rule),
            Self::Duplicate(field) => AgentActionRefusal::Duplicate(field),
            Self::Invalid(field) => AgentActionRefusal::Invalid(field),
            Self::Rejected(rule) => AgentActionRefusal::Rejected(rule),
            Self::Enveloped(envelope) => envelope.refusal.clone(),
        }
    }
}

#[derive(Debug, thiserror::Error, Clone, PartialEq, Eq)]
pub enum AgentActionValidationError {
    #[error("agent action field `{0}` is required")]
    Missing(&'static str),
    /// The model did send this field, so the field name is real information: the
    /// phantom-field rule only applies to fields the schema says may be absent. The
    /// rule stays next to the name so the model knows both which field and what to
    /// change.
    #[error("agent action field `{0}` cannot be empty; {1}")]
    Empty(&'static str, &'static str),
    #[error("agent action field `{0}` contains duplicate values")]
    Duplicate(&'static str),
    #[error("agent action field `{0}` has an invalid canonical form")]
    Invalid(&'static str),
    /// A cross-field rule failed. The payload is a full instruction, not a
    /// field name, so the model sees what to change instead of a phantom field.
    #[error("{0}")]
    Rejected(&'static str),
    /// A refusal that carries its teaching with it: the code, the path it
    /// violated, the legal form of that path, and the sibling vocabulary hint.
    ///
    /// The envelope never changes what was refused - it only says more about
    /// it, so the model has something to copy instead of something to guess.
    #[error("{0}")]
    Enveloped(Box<RefusalEnvelope>),
}

/// What a Task submit must carry, stated once.
///
/// `artifact_refs` is optional in the schema and required in practice unless a
/// one-shot `deliverable` is present, so reporting it as a missing field names a
/// field the model did send - and one it was told it could omit. The rule belongs
/// in one place so the description read before the call and the rejection read
/// after a wrong one are the same sentence.
pub const TASK_SUBMIT_RESULT_RULE: &str = "a Task result is either `artifact_refs` naming at least one committed artifact, or one `deliverable` block that Runtime expands into exactly that artifact path";

/// Objective evolution is operation-shaped: what `add` needs is not what `retire`
/// needs, and neither set is expressible as a plain required field.
pub const OBJECTIVE_ADD_RULE: &str =
    "operation `add` requires `statement_ref` plus at least one `source_refs` entry";
/// A negative Objective review must say what is missing.
pub const OBJECTIVE_REVIEW_REASON_RULE: &str = "a `gap` or `blocked` objective_review must state what is missing in `reason` (at least 20 characters); a `reason_ref` alone leaves the root model with no action to take";

/// Shortest prose a negative Objective review may carry. Long enough to name a
/// missing deliverable, short enough not to become an essay requirement.
pub const MIN_NEGATIVE_OBJECTIVE_REVIEW_REASON_CHARS: usize = 20;

pub const OBJECTIVE_EVOLVE_RULE: &str = "operations `replace` and `retire` require `criterion_ref`, at least one `source_refs` entry, and `reason_ref`";

/// A completion request is the durable statement that the Program is done, so it
/// has to point at the reviewed artifact that says so.
pub const OBJECTIVE_COMPLETE_RESULT_RULE: &str = "`result_refs` must name at least one reviewed artifact reference returned by `artifact_commit`";

/// A resume must advance the Program to a genuinely new Turn: reusing the
/// current Turn would make the Program claim an identity that already carries
/// a terminal or consumed execution.
pub const PROGRAM_RESUMED_TURN_RULE: &str =
    "`turn_id` must be a non-empty Turn different from `from_turn_id`";

/// An independent verdict is supported by either a produced result or the
/// evidence behind it; there is no field literally named for the disjunction.
pub const OBJECTIVE_REVIEW_SUPPORT_RULE: &str =
    "an independent verdict needs at least one `result_refs` or `evidence_refs` entry";

/// A field the schema calls optional but that carries a value must carry a real
/// one. Reporting an empty value as a missing field names a field the model did
/// send, which is the same phantom as reporting an absent optional.
pub const NON_EMPTY_VALUE_RULE: &str = "the fields you sent must carry real values; an empty string or empty list is treated as not provided";

/// Which fields each teaching rule is about, so a refusal can name the path it
/// violated instead of only the rule text.
///
/// The rules are the teaching texts (layer 2); the paths are the names the
/// model wrote. Keeping them together means a rule can never be taught for
/// one field and refused against another.
const RULE_SUBJECTS: &[(&str, &[&str])] = &[
    (TASK_SUBMIT_RESULT_RULE, &["artifact_refs", "deliverable"]),
    (OBJECTIVE_ADD_RULE, &["statement_ref", "source_refs"]),
    (OBJECTIVE_EVOLVE_RULE, &["criterion_ref", "source_refs", "reason_ref"]),
    (OBJECTIVE_REVIEW_REASON_RULE, &["reason"]),
    (OBJECTIVE_REVIEW_SUPPORT_RULE, &["result_refs", "evidence_refs"]),
    (OBJECTIVE_COMPLETE_RESULT_RULE, &["result_refs"]),
    (PROGRAM_RESUMED_TURN_RULE, &["from_turn_id", "turn_id"]),
];

/// The fields a rule is about, when it is one of the registered rules.
#[must_use]
pub fn rule_subjects(rule: &str) -> Option<&'static [&'static str]> {
    RULE_SUBJECTS
        .iter()
        .find(|(known, _)| *known == rule)
        .map(|(_, subjects)| *subjects)
}

fn required(field: &'static str, value: &str) -> Result<(), AgentActionValidationError> {
    if value.trim().is_empty() {
        // An empty value is a value the model did send, so the field name is real
        // information and not a phantom. The phantom-field rule applies to fields the
        // schema says may be absent; here the model has to know which field it sent
        // empty, and what "empty" means for it.
        Err(AgentActionValidationError::Empty(
            field,
            NON_EMPTY_VALUE_RULE,
        ))
    } else {
        Ok(())
    }
}

fn optional_nonempty(
    field: &'static str,
    value: Option<&str>,
) -> Result<(), AgentActionValidationError> {
    if value.is_some_and(|value| value.trim().is_empty()) {
        // Sent, but empty: the name is real. An absent optional is not this case.
        Err(AgentActionValidationError::Empty(
            field,
            NON_EMPTY_VALUE_RULE,
        ))
    } else {
        Ok(())
    }
}

fn unique_nonempty(
    field: &'static str,
    values: &[String],
) -> Result<(), AgentActionValidationError> {
    let mut unique = BTreeSet::new();
    for value in values {
        required(field, value)?;
        if !unique.insert(value.trim()) {
            return Err(AgentActionValidationError::Duplicate(field));
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    #[test]
    fn effect_class_preserves_submit_backing_and_artifact_owner_requirement() {
        use super::*;
        let inspect = AgentAction::StateInspect(StateInspectInput::default());
        let team = AgentAction::TeamCreate(TeamCreateInput {
            name: "team".into(), mission: "mission".into(), objective: None,
        });
        let submit = AgentAction::TaskSubmit(TaskSubmitInput {
            task_ref: "task".into(), artifact_refs: vec!["artifact:result".into()],
            evidence_refs: vec!["tool://receipt".into()], unresolved: vec![], deliverable: None,
        });
        let artifact = AgentAction::ArtifactCommit(ArtifactCommitInput {
            content_ref: "artifact://result".into(), kind: "report".into(),
            title: "result".into(), relates_to: vec!["task".into()],
        });
        assert_eq!(inspect.effect_class(), EffectClass::ReadEvidence);
        assert_eq!(team.effect_class(), EffectClass::ProgramState);
        assert_eq!(submit.effect_class(), EffectClass::DurableEffect);
        assert_eq!(artifact.effect_class(), EffectClass::DurableEffect);
        assert!(!inspect.requires_original_physical_execution());
        assert!(!team.requires_original_physical_execution());
        assert!(!submit.requires_original_physical_execution());
        assert!(artifact.requires_original_physical_execution());
    }

    use super::*;

    fn objective_review(decision: ObjectiveReviewDecision, reason: &str) -> AgentAction {
        AgentAction::ObjectiveReview(ObjectiveReviewInput {
            criterion_ref: "user_intent".to_string(),
            decision,
            result_refs: vec!["artifact:a".to_string()],
            evidence_refs: vec!["tool://receipt".to_string()],
            reason_ref: "artifact://report".to_string(),
            reason: reason.to_string(),
        })
    }

    #[test]
    fn an_objective_review_needs_no_separate_report_reference() {
        // Requiring `reason_ref` forced a multi-step workflow (write a report,
        // commit it, cite it) that a reviewer could not complete: one live run
        // was refused for the missing field three times and then failed to
        // publish the report it was told to write. The field carries no
        // verification weight - Runtime derives one from the review's own Goal
        // record - so the verdict, reason, result_refs and evidence_refs are
        // what the model must supply.
        let review = AgentAction::ObjectiveReview(ObjectiveReviewInput {
            criterion_ref: "user_intent".to_string(),
            decision: ObjectiveReviewDecision::Satisfied,
            result_refs: vec!["artifact:a".to_string()],
            evidence_refs: vec!["tool://receipt".to_string()],
            reason_ref: String::new(),
            reason: String::new(),
        });
        assert!(
            review.validate().is_ok(),
            "a satisfied review without a report reference must be accepted: {:?}",
            review.validate()
        );
        // A supplied reference is still honoured.
        let AgentAction::ObjectiveReview(mut base) = review else {
            unreachable!("constructed above")
        };
        base.reason_ref = "artifact://my-report".to_string();
        let with_ref = AgentAction::ObjectiveReview(base);
        assert!(with_ref.validate().is_ok());
    }

    #[test]
    fn a_negative_objective_review_must_state_what_is_missing() {
        // A `gap` that states nothing blocks completion without telling the root
        // model what to do. One live run returned `gap` with an empty reason and
        // a bare `reason_ref`; the Objective stayed open and nothing downstream
        // could act on it. The field did not exist before, so the reviewer had
        // nowhere to say it in prose.
        let bare = objective_review(ObjectiveReviewDecision::Gap, "");
        assert!(
            matches!(
                bare.validate(),
                Err(error) if error.refusal() == AgentActionRefusal::Rejected(OBJECTIVE_REVIEW_REASON_RULE)
            ),
            "an empty reason must be refused"
        );
        let vague = objective_review(ObjectiveReviewDecision::Gap, "not good");
        assert!(
            vague.validate().is_err(),
            "a reason too short to name a deliverable must be refused"
        );
        let stated = objective_review(
            ObjectiveReviewDecision::Gap,
            "artifact:a cites no crates/ source path",
        );
        assert!(
            stated.validate().is_ok(),
            "a reason that names the missing thing must pass: {:?}",
            stated.validate()
        );
        let blocked = objective_review(
            ObjectiveReviewDecision::Blocked,
            "the third responsibility domain has no readable source",
        );
        assert!(blocked.validate().is_ok(), "`blocked` follows the same rule");
        // A satisfied verdict is not asked for prose it does not need.
        let satisfied = objective_review(ObjectiveReviewDecision::Satisfied, "");
        assert!(
            satisfied.validate().is_ok(),
            "a satisfied review needs no reason: {:?}",
            satisfied.validate()
        );
    }
    use super::*;

    #[test]
    fn state_inspection_does_not_implicitly_yield_the_planner() {
        let inspect: StateInspectInput = serde_json::from_str("{}").expect("ordinary inspection");
        assert!(!inspect.wait_for_workers);
        let wait: StateInspectInput =
            serde_json::from_str(r#"{"wait_for_workers":true}"#).expect("explicit worker wait");
        assert!(wait.wait_for_workers);
        assert!(
            serde_json::from_str::<StateInspectInput>(r#"{"wait_for_workers":"true"}"#).is_err()
        );
    }

    /// 034 GB-3 (a9 half): the blocked-exit teaching text must name the gate
    /// that is actually live. It used to name the no-progress streak gate,
    /// which the gate consolidation removed - a model that reads "Runtime
    /// falsifies it with the no-progress streak" is being told about a gate
    /// that does not exist, and cannot tell what will actually refuse it.
    #[test]
    fn the_blocked_exit_text_names_the_live_gate_and_no_deleted_one() {
        let schema = serde_json::to_value(schemars::schema_for!(ObjectiveCompleteRequestInput))
            .expect("schema");
        let description = schema["properties"]["blocked"]["description"]
            .as_str()
            .unwrap_or_default()
            .to_string();
        assert!(
            !description.to_lowercase().contains("streak"),
            "the blocked-exit text still names the deleted no-progress streak gate: {description}"
        );
        assert!(
            description.contains("in flight") || description.contains("exhausted"),
            "the blocked-exit text does not name the live gate: {description}"
        );
    }

    #[test]
    fn long_content_is_not_part_of_the_artifact_action_contract() {
        let schema = schemars::schema_for!(ArtifactCommitInput);
        let encoded = serde_json::to_value(schema).expect("schema").to_string();
        assert!(encoded.contains("content_ref"));
        assert!(!encoded.contains("\"content\""));
    }

    #[test]
    fn managed_actor_identity_is_runtime_bound() {
        let envelope = AgentActionEnvelope {
            action_id: "action-1".to_string(),
            actor: AgentActorBinding {
                original_execution: None,
                objective_id: "objective-1".to_string(),
                program_id: "program-1".to_string(),
                session_id: "session-1".to_string(),
                turn_id: "turn-1".to_string(),
                root_execution_id: None,
                required_team_count: 1,
                exact_team_count: None,
                objective_summary: "test objective".to_string(),
                model_lease: "test".to_string(),
                permission_ceiling: Some(crate::policy::PermissionMode::ReadOnly),
                resource_scopes: Vec::new(),
                actor_id: "agent-1".to_string(),
                kind: AgentActorKind::Agent,
                execution_id: Some("execution-1".to_string()),
                team_id: None,
                agent_id: None,
            },
            expected_revision: None,
            action: AgentAction::StateInspect(StateInspectInput {
                query: None,
                wait_for_workers: false,
                scope_ref: None,
                after_revision: None,
                page_cursor: None,
                entry_ref: None,
            }),
        };
        assert_eq!(
            envelope.validate(),
            Err(AgentActionValidationError::Missing(
                "managed_actor_team_and_agent"
            ))
        );
    }

    /// A rule that spans two fields cannot be reported as a missing field: the
    /// model sent the field, and the schema says it may omit it. One live run was
    /// told `agent action field \`artifact_refs\` is required` twice while its own
    /// schema listed only `task_ref` as required, which is a phantom field.
    #[test]
    fn a_cross_field_rule_is_reported_as_an_instruction_not_a_phantom_field() {
        let empty = AgentAction::TaskSubmit(TaskSubmitInput {
            task_ref: "task-1".to_string(),
            artifact_refs: Vec::new(),
            evidence_refs: Vec::new(),
            unresolved: Vec::new(),
            deliverable: None,
        });
        let error = empty.validate().expect_err("an empty result is rejected");
        assert!(
            matches!(error.refusal(), AgentActionRefusal::Rejected(_)),
            "a field the schema calls optional must not be reported as missing: {error}"
        );
        assert!(
            error.to_string().contains("artifact_refs")
                && error.to_string().contains("deliverable"),
            "the rejection has to name both ways out: {error}"
        );

        let review = AgentAction::ObjectiveReview(ObjectiveReviewInput {
            criterion_ref: "criterion-1".to_string(),
            decision: ObjectiveReviewDecision::Satisfied,
            result_refs: Vec::new(),
            evidence_refs: Vec::new(),
            reason_ref: "reason-1".to_string(),
            reason: String::new(),
        });
        let error = review
            .validate()
            .expect_err("an unsupported verdict is rejected");
        assert!(
            matches!(error.refusal(), AgentActionRefusal::Rejected(_)),
            "there is no field named `result_refs_or_evidence_refs` in any schema: {error}"
        );
    }

    /// A field the model actually sent empty is not a phantom: the name is the only
    /// actionable part of the message. The rule still has to travel with it, because
    /// the name alone does not say what "empty" means for that field.
    #[test]
    fn an_empty_field_names_the_field_and_still_states_the_rule() {
        let error = AgentAction::TeamCreate(TeamCreateInput {
            name: String::new(),
            mission: "mission-1".to_string(),
            objective: None,
        })
        .validate()
        .expect_err("an empty name is a field the model sent");
        assert!(
            matches!(
                error.refusal(),
                AgentActionRefusal::Empty("name", NON_EMPTY_VALUE_RULE)
            ),
            "the field the model sent must be named: {error}"
        );
        let message = error.to_string();
        assert!(
            message.contains("`name`"),
            "the message must name the field: {message}"
        );
        assert!(
            message.contains(NON_EMPTY_VALUE_RULE),
            "the rule must stay: {message}"
        );
    }

    #[test]
    fn task_submission_requires_a_real_artifact_reference() {
        let empty = AgentAction::TaskSubmit(TaskSubmitInput {
            task_ref: "task-1".to_string(),
            artifact_refs: Vec::new(),
            evidence_refs: Vec::new(),
            unresolved: Vec::new(),
            deliverable: None,
        });
        assert_eq!(
            empty.validate().map_err(|error| error.refusal()),
            Err(AgentActionRefusal::Rejected(TASK_SUBMIT_RESULT_RULE))
        );
        // A one-shot deliverable is an equally real Task result: Runtime
        // expands it into exactly the canonical artifact path.
        let one_shot = AgentAction::TaskSubmit(TaskSubmitInput {
            task_ref: "task-1".to_string(),
            artifact_refs: Vec::new(),
            evidence_refs: Vec::new(),
            unresolved: Vec::new(),
            deliverable: Some(TaskOneShotDeliverable {
                block_index: 2,
                kind: "report".to_string(),
                title: "Result".to_string(),
                resolved_content_ref: None,
            }),
        });
        assert_eq!(one_shot.validate(), Ok(()));
    }

    #[test]
    fn semantic_capability_names_are_not_capped_by_the_action_schema() {
        let action = AgentAction::AgentInvite(AgentInviteInput {
            team_ref: "team-1".to_string(),
            role: "Domain operator".to_string(),
            mission: "use a workspace-defined capability".to_string(),
            required_capabilities: vec!["custom_domain_operation".to_string()],
            existing_agent_ref: None,
            definition_ref: None,
            model_profile_ref: None,
            expertise_hints: Vec::new(),
            execution_requirements: Vec::new(),
        });

        assert_eq!(action.validate(), Ok(()));
    }

    #[test]
    fn task_supersede_contract_requires_concrete_successors_and_evidence() {
        let schema = schemars::schema_for!(TaskSupersedeInput);
        let encoded = serde_json::to_value(schema).expect("schema").to_string();
        assert!(encoded.contains("replacement_task_refs"));
        assert!(encoded.contains("evidence_refs"));

        let missing_successor = AgentAction::TaskSupersede(TaskSupersedeInput {
            task_ref: "task:failed".to_string(),
            replacement_task_refs: Vec::new(),
            reason: "split the failed approach".to_string(),
            evidence_refs: vec!["tool://failure-receipt".to_string()],
        });
        assert_eq!(
            missing_successor
                .validate()
                .map_err(|error| error.refusal()),
            Err(AgentActionRefusal::Missing("replacement_task_refs"))
        );

        let split = AgentAction::TaskSupersede(TaskSupersedeInput {
            task_ref: "task:failed".to_string(),
            replacement_task_refs: vec!["task:part-a".to_string(), "task:part-b".to_string()],
            reason: "replace the failed approach with two independently reviewable parts"
                .to_string(),
            evidence_refs: vec!["tool://failure-receipt".to_string()],
        });
        assert_eq!(split.validate(), Ok(()));
    }

    #[test]
    fn objective_scope_changes_need_evidence_and_a_reason() {
        let mut replace = ObjectiveUpdateInput {
            criterion_ref: Some("criterion:derived".to_string()),
            operation: ObjectiveUpdateOperation::Replace,
            statement_ref: Some("artifact://replacement".to_string()),
            source_refs: Vec::new(),
            reason_ref: None,
            evidence_requirements: Vec::new(),
        };
        // `source_refs` and `reason_ref` are both optional in the schema and both
        // required by this operation, so neither may be reported as a missing
        // field: the instruction has to name what the operation needs.
        assert_eq!(
            AgentAction::ObjectiveUpdate(replace.clone())
                .validate()
                .map_err(|error| error.refusal()),
            Err(AgentActionRefusal::Rejected(OBJECTIVE_EVOLVE_RULE))
        );
        replace.source_refs = vec!["tool://scope-change-evidence".to_string()];
        assert_eq!(
            AgentAction::ObjectiveUpdate(replace.clone())
                .validate()
                .map_err(|error| error.refusal()),
            Err(AgentActionRefusal::Rejected(OBJECTIVE_EVOLVE_RULE))
        );
        replace.reason_ref = Some("artifact://scope-change-rationale".to_string());
        assert_eq!(AgentAction::ObjectiveUpdate(replace).validate(), Ok(()));
    }

    /// PLAN B-7: `AGENT_ACTION_TOOL_IDS` is the list the gateway advertises, and
    /// the enum owns the real name<->variant mapping through its serde tag. A
    /// drift between the two would advertise an action the gateway cannot parse
    /// (which is exactly what the deleted 17-arm table used to hide). Every
    /// advertised id must be a variant the enum can parse.
    #[test]
    fn every_advertised_agent_action_id_is_a_known_variant() {
        for id in AGENT_ACTION_TOOL_IDS {
            if let Err(error) =
                serde_json::from_value::<AgentAction>(serde_json::json!({"kind": id, "input": {}}))
            {
                let message = error.to_string();
                assert!(
                    !message.contains("unknown variant"),
                    "`{id}` is advertised in AGENT_ACTION_TOOL_IDS but is not an AgentAction variant: {message}"
                );
            }
        }
    }

    #[test]
    fn review_requirement_schema_is_additive_for_legacy_accepts() {
        let accepted: TaskReviewInput = serde_json::from_value(serde_json::json!({
            "task_ref": "task:submitted", "decision": "accept", "reason": "verified evidence"
        }))
        .expect("legacy review payload");
        assert_eq!(accepted.operator_requirement, None);
        assert_eq!(AgentAction::TaskReview(accepted.clone()).validate(), Ok(()));
        let serialized = serde_json::to_value(accepted).unwrap();
        assert!(serialized.get("operator_requirement").is_none());
        let schema = serde_json::to_value(schemars::schema_for!(TaskReviewInput)).unwrap();
        assert!(schema["properties"].get("operator_requirement").is_some());
        assert!(!schema["required"]
            .as_array()
            .unwrap()
            .iter()
            .any(|field| field == "operator_requirement"));
    }

    #[test]
    fn submission_and_review_schema_distinguish_content_evidence_from_action_receipts() {
        for schema in [
            serde_json::to_value(schemars::schema_for!(TaskSubmitInput)).unwrap(),
            serde_json::to_value(schemars::schema_for!(TaskReviewInput)).unwrap(),
        ] {
            let description = schema["properties"]["evidence_refs"]["description"]
                .as_str()
                .unwrap();
            assert!(description.contains("tool://"));
            assert!(description.contains("artifact://"));
            assert!(description.contains("never action"));
            assert!(description.contains("receipt:"));
        }
    }
}
