use std::collections::BTreeMap;

use harness_contract::agent_action::{AgentAction, AgentActionEnvelope};
use harness_contract::goal::ObjectiveTerminalKind;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum AgenticProgramStatus {
    Open,
    Waiting,
    CompletionRequested,
    Draining,
    Verified,
    Partial,
    Blocked,
    Failed,
    Cancelled,
}

/// A new authorization of the same business objective. Source facts remain
/// immutable; generation belongs to Program authorization, not Task scheduling.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct AgenticProgramContinuation {
    pub source_program_id: String,
    pub source_objective_id: String,
    pub source_root_id: String,
    pub source_revision: u64,
    pub source_status: AgenticProgramStatus,
    pub authorization_generation: u64,
    pub authorization_revision: u64,
    pub binding_digest: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct AgenticProgramProjection {
    pub program_id: String,
    pub objective_id: String,
    pub session_id: String,
    pub turn_id: String,
    pub root_execution_id: Option<String>,
    pub required_team_count: u8,
    /// Explicit exact quantity; None leaves topology above the minimum free.
    /// Some(0) is an explicit prohibition.
    pub exact_team_count: Option<u8>,
    #[serde(default)]
    pub team_count_contract_version: u8,
    pub objective_summary: String,
    pub model_lease: String,
    pub permission_ceiling: harness_contract::policy::PermissionMode,
    pub resource_scopes: Vec<String>,
    /// Turns this Program was resumed from by `program_resumed` actions, in
    /// order. It is derived from the durable Program journal and exists for
    /// audit: the applied action event is the authoritative record, this field
    /// is what a projection reader sees without replaying the stream.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub resumed_from_turns: Vec<String>,
    /// Execution graphs those resumed Turns executed under, index-aligned with
    /// `resumed_from_turns`. A crash between the resume action and its lookup
    /// record can still recover the original Goal binding from here.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub resumed_from_roots: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub continuation: Option<AgenticProgramContinuation>,
    pub revision: u64,
    pub status: AgenticProgramStatus,
    pub teams: BTreeMap<String, AgenticTeamProjection>,
    pub agents: BTreeMap<String, AgentMemberProjection>,
    /// Program-owned membership truth.  An Agent identity can participate in
    /// several Teams, while each physical run remains bound to one immutable
    /// membership scope.
    #[serde(default)]
    pub memberships: BTreeMap<String, AgenticMembershipProjection>,
    pub tasks: BTreeMap<String, AgenticTaskProjection>,
    /// Rebuildable count of applied Challenge/Rework verdicts; None means the
    /// legacy snapshot has not yet been rebuilt from its original journal.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) applied_rework_rounds: Option<BTreeMap<String, u8>>,
    pub topics: BTreeMap<String, Vec<AgenticTopicEntryProjection>>,
    pub artifacts: BTreeMap<String, AgenticArtifactProjection>,
    pub final_artifact_ref: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub completion_request: Option<AgenticCompletionRequestProjection>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub objective_verdict: Option<AgenticObjectiveVerdictProjection>,
    /// Gaps that still block completion, recomputed from Goal truth.
    ///
    /// A reopen event records what a *specific* completion request was missing
    /// at *that* revision. That is history, not state. One live run recorded
    /// `criterion_unsatisfied:user_intent`, the model then satisfied the
    /// criterion and the review, and the framework kept repeating the recorded
    /// text while suppressing the exit action - so the program could never ask
    /// to finish again. This field is therefore derived from the current Goal
    /// every time the projection is built.
    pub unresolved: Vec<String>,
    /// The gaps as they were recorded, kept for audit only. Never shown as the
    /// current state.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub last_reopen_gaps: Vec<String>,
    /// Durable authoring facts the root and its reviewers must see, recorded
    /// when the fact was created rather than when it was enforced. Currently
    /// carries the notice that a Task's acceptance standard was invented by the
    /// model rather than stated by the operator.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub program_warnings: Vec<String>,
    /// The required writes the Program's reviews settled as failed, in the
    /// closure projection's entry shape (`name`/`passed`/`evidence`). Older
    /// durable payloads carry no such key, so it reads as empty.
    #[serde(default)]
    pub required_write_failures: Vec<serde_json::Value>,
}

impl AgenticProgramProjection {
    pub(crate) fn artifact_content_selector(&self, reference: &str) -> Option<&str> {
        self.artifacts
            .get(reference)
            .or_else(|| {
                reference
                    .strip_prefix("artifact://")
                    .and_then(|suffix| self.artifacts.get(&format!("artifact:{suffix}")))
            })
            .map(|artifact| artifact.content_ref.as_str())
    }

    /// Business references survive a new authorization, while physical Task
    /// aggregates retain immutable ingress lineage. Both admission and actor
    /// authentication must use this same identity mapping.
    pub(crate) fn execution_task_id(&self, task_ref: &str) -> Result<String, String> {
        use sha2::Digest;
        if self.continuation.is_some() {
            Ok(format!(
                "agentic-authorization-task:{:x}",
                sha2::Sha256::digest(
                    serde_json::to_vec(&(&self.program_id, task_ref))
                        .map_err(|error| error.to_string())?
                )
            ))
        } else {
            Ok(task_ref.to_string())
        }
    }

    /// Validate original frozen quantity authority, including recovered journals.
    /// An unknown legacy minimum cannot become either an exact cap or no constraint.
    pub(crate) fn validate_team_quantity_contract(&self) -> Result<(), String> {
        if self.team_count_contract_version > 1
            || (self.team_count_contract_version == 0 && self.exact_team_count.is_none())
        {
            return Err("Team quantity provenance is unknown".into());
        }
        if let Some(exact) = self.exact_team_count {
            if exact != self.required_team_count || self.teams.len() > usize::from(exact) {
                return Err("frozen exact Team quantity is inconsistent with Program facts".into());
            }
        }
        Ok(())
    }

    #[must_use]
    pub fn empty(program_id: impl Into<String>, objective_id: impl Into<String>) -> Self {
        Self {
            program_id: program_id.into(),
            objective_id: objective_id.into(),
            session_id: String::new(),
            turn_id: String::new(),
            root_execution_id: None,
            required_team_count: 0,
            exact_team_count: None,
            team_count_contract_version: 1,
            objective_summary: String::new(),
            model_lease: "default".to_string(),
            permission_ceiling: harness_contract::policy::PermissionMode::ReadOnly,
            resource_scopes: Vec::new(),
            resumed_from_turns: Vec::new(),
            resumed_from_roots: Vec::new(),
            continuation: None,
            revision: 0,
            status: AgenticProgramStatus::Open,
            teams: BTreeMap::new(),
            agents: BTreeMap::new(),
            memberships: BTreeMap::new(),
            tasks: BTreeMap::new(),
            applied_rework_rounds: Some(BTreeMap::new()),
            topics: BTreeMap::new(),
            artifacts: BTreeMap::new(),
            final_artifact_ref: None,
            completion_request: None,
            objective_verdict: None,
            unresolved: Vec::new(),
            last_reopen_gaps: Vec::new(),
            program_warnings: Vec::new(),
            required_write_failures: Vec::new(),
        }
    }

    pub(crate) fn apply(
        &mut self,
        envelope: &AgentActionEnvelope,
        entity_ref: Option<&str>,
        revision: u64,
        applied_at_ms: u64,
    ) {
        self.apply_with_round_rule(envelope, entity_ref, revision, applied_at_ms, false, false)
            .expect("legacy rule does not require a rework count");
    }

    /// Chapter 81: an exploration Task is the independent review carrier; the
    /// root claiming it would make the review its own work, which the runtime
    /// refuses.
    pub(crate) fn root_claim_of_exploration_is_refused(
        purpose: harness_contract::agent_action::TaskPurpose,
        kind: harness_contract::agent_action::AgentActorKind,
    ) -> bool {
        purpose == harness_contract::agent_action::TaskPurpose::Exploration
            && kind == harness_contract::agent_action::AgentActorKind::Root
    }

    /// The Program-side evidence that the Goal waits on the original-intent
    /// review, for callers that hold only this projection (the authorization
    /// fold cannot read the Goal store). The governed reopen is what turns the
    /// review gap into a durable Goal wait; a recorded Objective verdict ends
    /// it. Callers that do hold the Goal pass its wait reason to
    /// `order_contract::is_review_carrier` instead.
    pub(crate) fn original_intent_review_wait_reason(&self) -> Option<&str> {
        if self.objective_verdict.is_some() {
            return None;
        }
        self.last_reopen_gaps
            .iter()
            .map(String::as_str)
            .find(|gap| super::order_contract::goal_waits_on_original_intent_review(gap))
    }

    /// Whether a withdraw of `task_ref` must be refused before it is applied.
    ///
    /// A Task with a live attempt can only be withdrawn after the attempt submits,
    /// fails or exits: run84 lost a whole turn to a mid-retirement withdrawal.
    pub(crate) fn task_withdraw_refused(&self, task_ref: &str) -> bool {
        self.tasks.get(task_ref).is_some_and(|task| {
            task.status == AgenticTaskStatus::Claimed || !task.active_attempts.is_empty()
        })
    }

    pub(crate) fn apply_with_round_rule(
        &mut self,
        envelope: &AgentActionEnvelope,
        entity_ref: Option<&str>,
        revision: u64,
        applied_at_ms: u64,
        verdict_rule: bool,
        trusted_review_cut: bool,
    ) -> Result<(), &'static str> {
        match &envelope.action {
            AgentAction::StateInspect(_) => {}
            AgentAction::TeamCreate(input) => {
                super::roster::apply_team_create(self, envelope, input, entity_ref)
            }
            AgentAction::AgentInvite(input) => {
                super::roster::apply_agent_invite(self, envelope, input, entity_ref)
            }
            AgentAction::TaskPublish(input) => {
                super::work_market::apply_task_publish(self, envelope, input, entity_ref)
            }
            AgentAction::TaskClaim(input) => {
                // Chapter 81 (run110): an exploration Task is the independent
                // review carrier. The root claiming it makes the review its own
                // work, which the runtime refuses as unverified - so the root
                // must hand the carrier to a distinct admitted Agent. Refuse
                // benignly instead of letting the claim succeed and the review
                // fail later.
                if self.tasks.get(&input.task_ref).is_some_and(|task| {
                    Self::root_claim_of_exploration_is_refused(task.purpose, envelope.actor.kind)
                }) {
                    self.program_warnings.push(format!(
                        "task_claim_refused:{}: an exploration carrier must be claimed by a distinct admitted Agent; the root's own review is refused as unverified",
                        input.task_ref
                    ));
                    // The action event is already durable: a benign refusal in the
                    // fold must still consume its revision, or every later read
                    // fails with "Program reducer did not consume tail".
                    self.revision = revision;
                    return Ok(());
                }
                super::work_market::apply_task_claim(self, envelope, input, applied_at_ms)
            }
            AgentAction::TaskRelease(input) => {
                super::work_market::apply_task_release(self, envelope, input)
            }
            AgentAction::TaskSupersede(input) => {
                super::work_market::apply_task_supersede(self, envelope, input)
            }
            AgentAction::TaskWithdraw(input) => {
                // run84: the model withdrew a published Task that still had a live
                // attempt. The withdrawal marks it CancelRequested, the bounded
                // retirement then found an attempt that never exits, and the whole
                // turn terminated at 3/4 accepted - the run could never reach its
                // completion request. Refuse the withdrawal while an attempt is live
                // and name the way out instead.
                if self.task_withdraw_refused(&input.task_ref) {
                    // A pre-commit refusal inside a member action transaction used
                    // to surface as `outcome unknown` and kill the whole turn
                    // (run102: the model withdrew a Task with a live attempt and the
                    // node failed with `effect_completion_uncertain`). The action is
                    // not applied, but the refusal is a visible, benign no-op: the
                    // model sees the warning on its next state_inspect.
                    self.program_warnings.push(format!(
                        "task_withdraw_refused:{}: the Task still has a live attempt; let it submit or fail first, then withdraw",
                        input.task_ref
                    ));
                    // Same contract as the claim refusal: the journal event is
                    // committed, so the fold must consume it even when the effect
                    // is a visible no-op. RESUME-4: a resume turn withdrew a Task
                    // with a live reviewer attempt, the fold skipped its revision,
                    // and the next agent-actor Program load failed with
                    // "Program reducer did not consume tail".
                    self.revision = revision;
                    return Ok(());
                }
                super::work_market::apply_task_withdraw(self, envelope, input)
            }
            AgentAction::TaskAttemptDispatch(input) => {
                super::work_market::apply_task_attempt_dispatch(self, input, applied_at_ms)
            }
            AgentAction::TaskAttemptFail(input) => {
                super::work_market::apply_task_attempt_fail_with_origin(self, input, trusted_review_cut)
            }
            AgentAction::TaskSubmit(input) => {
                super::work_market::apply_task_submit(self, envelope, input);
                // Submission is the worker's semantic result; its physical
                // attempt is released with the action, exactly like a review.
                // Waiting for the worker exit instead lets a lost response keep
                // a Submitted task's attempt active forever.
                if let Some(execution_id) = envelope.actor.execution_id.as_deref() {
                    super::work_market::release_actor_attempt(self, execution_id);
                }
            }
            AgentAction::TaskReview(input) => {
                super::work_market::apply_task_review_with_round_rule(self, envelope, input, verdict_rule)?
            }
            AgentAction::MessagePublish(input) => {
                super::topic::apply_message_publish(self, envelope, input, entity_ref, revision)
            }
            AgentAction::ArtifactCommit(input) => {
                super::topic::apply_artifact_commit(self, envelope, input, entity_ref)
            }
            // Goal semantic changes are applied by Runtime's Goal owner in
            // the same ingress path. Program journals the action for causal
            // visibility but does not become a competing Objective writer.
            // The reviewer's physical attempt is not a semantic verdict: an
            // applied Objective review releases it exactly like a Task review,
            // so a completed review can never be settled as a failure and
            // re-dispatched just because the worker exit is late.
            AgentAction::ObjectiveUpdate(_) => {}
            AgentAction::ObjectiveReview(_) => {
                if let Some(execution_id) = envelope.actor.execution_id.as_deref() {
                    super::work_market::release_actor_attempt(self, execution_id);
                }
            }
            AgentAction::MembershipUpdate(input) => {
                super::roster::apply_membership_update(self, envelope, input)
            }
            AgentAction::TeamUpdate(input) => super::roster::apply_team_update(self, input),
            AgentAction::ObjectiveCompleteRequest(input) => {
                super::supervision::apply_completion_request(self, envelope, input, revision)
            }
            AgentAction::ProgramResumed(input) => {
                self.apply_program_resumed(envelope, input)?;
            }
        }
        super::roster::reconcile_lifecycle(self);
        self.revision = revision;
        Ok(())
    }

    /// Fold one `program_resumed` action into the projection.
    ///
    /// The program keeps its Objective and Program identity; only the Turn it
    /// is currently executing and the execution graph that owns that Turn
    /// advance. Identity mismatches are refused instead of repaired, and a
    /// repeat of the resume that is already in force is a no-op: the durable
    /// action journal, not this fold, decides whether the action happened.
    fn apply_program_resumed(
        &mut self,
        envelope: &AgentActionEnvelope,
        input: &harness_contract::agent_action::ProgramResumedInput,
    ) -> Result<(), &'static str> {
        if input.objective_id != self.objective_id {
            return Err("program_resumed_objective_mismatch");
        }
        if input.program_id != self.program_id {
            return Err("program_resumed_program_mismatch");
        }
        if envelope.actor.session_id != self.session_id {
            return Err("program_resumed_session_mismatch");
        }
        if input.turn_id == self.turn_id {
            // Already resumed onto this exact Turn. The same durable action is
            // replayed by a journal rebuild; a second executor of it is a no-op.
            return if self.root_execution_id.as_deref()
                == Some(input.root_execution_id.as_str())
            {
                Ok(())
            } else {
                Err("program_resumed_root_conflict")
            };
        }
        if input.from_turn_id != self.turn_id {
            return Err("program_resumed_from_turn_mismatch");
        }
        self.resumed_from_turns.push(self.turn_id.clone());
        self.resumed_from_roots.push(
            self.root_execution_id
                .clone()
                .unwrap_or_default(),
        );
        self.turn_id.clone_from(&input.turn_id);
        self.root_execution_id = Some(input.root_execution_id.clone());
        Ok(())
    }

    pub(crate) fn apply_objective_verdict(
        &mut self,
        verdict: AgenticObjectiveVerdictProjection,
        revision: u64,
    ) {
        self.status = match verdict.kind {
            ObjectiveTerminalKind::Satisfied => AgenticProgramStatus::Verified,
            ObjectiveTerminalKind::PartiallySatisfied => AgenticProgramStatus::Partial,
            ObjectiveTerminalKind::Blocked => AgenticProgramStatus::Blocked,
            ObjectiveTerminalKind::Failed => AgenticProgramStatus::Failed,
            ObjectiveTerminalKind::Cancelled => AgenticProgramStatus::Cancelled,
        };
        self.objective_verdict = Some(verdict);
        self.revision = revision;
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct AgenticCompletionRequestProjection {
    pub action_id: String,
    pub requested_by: String,
    pub program_revision: u64,
    pub result_refs: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub primary_artifact_ref: Option<String>,
    pub evidence_refs: Vec<String>,
    pub unresolved: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct AgenticObjectiveVerdictProjection {
    pub goal_id: String,
    pub goal_revision: u64,
    pub terminal_fence: String,
    pub authority_revision: u64,
    pub kind: ObjectiveTerminalKind,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct AgenticTeamProjection {
    pub team_id: String,
    pub name: String,
    pub mission: String,
    pub objective: Option<String>,
    pub topic_ref: String,
    pub created_by: String,
    pub member_ids: Vec<String>,
    pub task_ids: Vec<String>,
    #[serde(default)]
    pub lifecycle: AgenticTeamLifecycle,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema, Default)]
#[serde(rename_all = "snake_case")]
pub enum AgenticTeamLifecycle {
    #[default]
    Active,
    Draining,
    Retired,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct AgentMemberProjection {
    pub agent_id: String,
    #[serde(default)]
    pub display_name: String,
    pub role: String,
    pub mission: String,
    pub required_capabilities: Vec<String>,
    pub invited_by: String,
    #[serde(default)]
    pub membership_ids: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub definition_ref: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model_profile_ref: Option<String>,
    #[serde(default)]
    pub expertise_hints: Vec<String>,
    #[serde(default)]
    pub execution_requirements: Vec<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema, Default)]
#[serde(rename_all = "snake_case")]
pub enum AgenticMembershipLifecycle {
    #[default]
    Active,
    Draining,
    Retired,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct AgenticMembershipProjection {
    pub membership_id: String,
    pub agent_id: String,
    pub team_id: String,
    #[serde(default)]
    pub lifecycle: AgenticMembershipLifecycle,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub delegation_ref: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason_ref: Option<String>,
    pub created_by: String,
}

impl AgenticProgramProjection {
    #[must_use]
    pub fn membership_id(agent_id: &str, team_id: &str) -> String {
        format!("membership:{agent_id}:{team_id}")
    }

    #[must_use]
    pub fn membership_for(
        &self,
        agent_id: &str,
        team_id: &str,
    ) -> Option<&AgenticMembershipProjection> {
        self.memberships
            .get(&Self::membership_id(agent_id, team_id))
    }

    #[must_use]
    pub fn agent_is_active_in(&self, agent_id: &str, team_id: &str) -> bool {
        self.membership_for(agent_id, team_id)
            .is_some_and(|membership| membership.lifecycle == AgenticMembershipLifecycle::Active)
            && self
                .teams
                .get(team_id)
                .is_some_and(|team| team.lifecycle == AgenticTeamLifecycle::Active)
    }

    #[must_use]
    pub fn active_team_ids_for<'a>(&'a self, agent_id: &str) -> Vec<&'a str> {
        self.memberships
            .values()
            .filter(|membership| {
                membership.agent_id == agent_id
                    && membership.lifecycle == AgenticMembershipLifecycle::Active
                    && self
                        .teams
                        .get(&membership.team_id)
                        .is_some_and(|team| team.lifecycle == AgenticTeamLifecycle::Active)
            })
            .map(|membership| membership.team_id.as_str())
            .collect()
    }

    /// Choose the immutable Team scope for one new physical run. Execute
    /// runs are bound to the Task owner Team. Review runs prefer another
    /// active Team but can use the owner Team when that is the only available
    /// authorized scope; reviewer identity remains independently checked.
    #[must_use]
    pub fn dispatch_team_id_for<'a>(
        &'a self,
        agent_id: &str,
        task: &AgenticTaskProjection,
        review: bool,
    ) -> Option<&'a str> {
        let mut teams = self.active_team_ids_for(agent_id);
        teams.sort_unstable();
        if !review {
            return teams.into_iter().find(|team_id| *team_id == task.team_id);
        }
        teams
            .iter()
            .copied()
            .find(|team_id| *team_id != task.team_id)
            .or_else(|| teams.into_iter().next())
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum AgenticTaskStatus {
    Published,
    Claimed,
    Submitted,
    Accepted,
    Rework,
    Blocked,
    /// Runtime has fenced the current physical claim and durably requested
    /// cancellation.  No new Task write can be accepted until the attempt
    /// exits and its effects are accounted for.
    CancelRequested,
    /// A Task was intentionally withdrawn; its dependents remain waiting
    /// unless a separately accepted replacement satisfies the relation.
    Withdrawn,
    /// The Task did not complete. It was durably retired in favor of the
    /// concrete successor Tasks recorded on the projection.
    Superseded,
}

impl AgenticTaskStatus {
    #[must_use]
    pub const fn is_retired(self) -> bool {
        matches!(self, Self::Withdrawn | Self::Superseded)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct AgenticTaskProjection {
    pub task_id: String,
    pub team_id: String,
    pub title: String,
    pub objective: String,
    pub acceptance: String,
    /// Optional machine-checkable acceptance hints (advisory). The prose
    /// `acceptance` remains authoritative; checks let a worker self-check and a
    /// reviewer cite concrete evidence instead of a subjective reading.
    #[serde(default)]
    pub acceptance_checks: Vec<String>,
    /// Provenance of the `acceptance` statement. A reviewer may not rework a
    /// Task whose acceptance the author invented: that standard never came from
    /// the operator, so enforcing it burns the collaboration without serving
    /// the objective.
    #[serde(default)]
    pub criterion_source: harness_contract::agent_action::CriterionSource,
    /// 032 K1: compiled criterion record of this Task (single source:
    /// `compile_task_obligations` at publish). Hand-built fixtures leave it
    /// empty; every replayed Program recomputes it from the durable publish
    /// envelope, so old events gain the record without a migration.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub obligations: Vec<AgenticTaskObligation>,
    /// 032 K3: rework directives carried by review verdicts (durable facts
    /// for the next claim; never an auto-dispatch source).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub rework_directives: Vec<AgenticReworkDirective>,
    /// 032 K3 (B8): attempts released by a Rework/Challenge verdict without a
    /// durable terminal. The clear stops being an erasure: each entry keeps
    /// its execution_id, agent, mode and generation, so the new round cannot
    /// inherit - or launder - an unsettled physical effect.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub unsettled_released_attempts: Vec<AgenticTaskAttemptProjection>,
    /// 032 K3 (B10): the exhaustion note of a Blocked transition - failure
    /// family only, never a satisfied bit.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub terminal_note: Option<String>,
    pub required_capabilities: Vec<String>,
    #[serde(default)]
    pub obligation_refs: Vec<String>,
    #[serde(default)]
    pub purpose: harness_contract::agent_action::TaskPurpose,
    #[serde(default)]
    pub execution_requirements: Vec<String>,
    #[serde(default)]
    pub expertise_hints: Vec<String>,
    pub depends_on: Vec<String>,
    pub status: AgenticTaskStatus,
    pub claimant: Option<String>,
    pub claim_generation: u64,
    /// Physical graph that owns the current claim. This fencing token stops
    /// a late response from an expired execution submitting into a new claim.
    pub claim_execution_id: Option<String>,
    pub claimed_at_ms: Option<u64>,
    pub lease_expires_at_ms: Option<u64>,
    /// Consecutive renewals of this claim with no progress in between.
    ///
    /// Run mon7's final task expired its lease and the model re-claimed it
    /// four times, submitting the same committed artifact every time, for
    /// fourteen minutes, and never reached the completion request again. A
    /// renewal is free today, so nothing counted them. The streak resets the
    /// moment the task moves - a new deliverable or a status change - so a
    /// healthy long task never accumulates one.
    #[serde(default)]
    pub claim_renewal_streak: u32,
    /// Physical effects admitted by Runtime. Unlike `claim_execution_id`,
    /// this also covers pre-claim execution and independent review work.
    #[serde(default)]
    pub active_attempts: BTreeMap<String, AgenticTaskAttemptProjection>,
    pub artifact_refs: Vec<String>,
    pub evidence_refs: Vec<String>,
    pub unresolved: Vec<String>,
    pub review_reason: Option<String>,
    pub reviewed_by: Option<String>,
    pub failed_attempts: u8,
    pub review_generation: u64,
    pub failed_review_attempts: u8,
    /// 033 S7 (causal accounting): physical stalls that are not the model's
    /// doing - a delegated child's receipt that never settles, a read with no
    /// original physical extent, a composite read whose child acquisitions
    /// never completed. These are charged to the structural account, not to
    /// the model's attempt budget, and they are counted here so the stall
    /// itself stays bounded.
    #[serde(default)]
    pub structural_execution_stalls: u8,
    /// 033 S7: the same structural account for the review path - the one the
    /// B-family exhaustions run through.
    #[serde(default)]
    pub structural_review_stalls: u8,
    /// 033 S8 (R102 rework): the review obligation a submitted Task owes.
    ///
    /// It lives in its own projection slot, not in `obligations`: the work
    /// manifests carry the acceptance record, and a workflow duty is not
    /// semantic work for the worker. Putting it in `obligations` changed the
    /// manifest digest and broke the 032 invariant ("worker bookkeeping stays
    /// out of both work manifests"); the terminal obligation list still
    /// carries it, so the duty still leaves with the verdict.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub review_obligation: Option<AgenticTaskObligation>,
    /// 033 S8: every applied review verdict on this Task (the old measure,
    /// which counts verdicts and cannot tell an acceptance from a rework).
    #[serde(default)]
    pub reviews_applied: u8,
    /// 033 S8: the applied verdicts that were an acceptance. The new measure
    /// sits beside the old one instead of replacing it: the old count stays
    /// what it always was, and the two are read together.
    #[serde(default)]
    pub reviews_accepted: u8,
    pub last_failure: Option<String>,
    #[serde(default)]
    pub replacement_task_refs: Vec<String>,
    #[serde(default)]
    pub supersede_evidence_refs: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub superseded_reason: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub superseded_by: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cancel_requested_by: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    /// Durable content reference explaining an explicit withdrawal.  A
    /// supersede keeps its short semantic reason in `superseded_reason`.
    pub cancel_reason_ref: Option<String>,
    #[serde(default)]
    pub cancel_evidence_refs: Vec<String>,
    /// When the Task entered CancelRequested; bounds how long its retirement
    /// may stay unconfirmed before the active turn must adjudicate it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cancel_requested_at_ms: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pending_retirement: Option<AgenticTaskRetirement>,
}

/// One compiled acceptance criterion of a Task (032 K1). The record is
/// produced exactly once, at publish, by `compile_task_obligations` - the B1
/// single source. Every later reader (the rework anchor, the K2 review input
/// pack, completion read-outs) consumes this list; recompiling prose or checks
/// anywhere else is the second-source failure the ledger named twice (the
/// "documented domains" and the invented-counterexample runs).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct AgenticTaskObligation {
    /// Stable key inside the Task: `acceptance` for the authoritative prose,
    /// `check:<index>` for each machine-checkable hint.
    pub key: String,
    pub text: String,
    /// The prose stays authoritative; checks are hint-ranked criteria of the
    /// same compiled record, never a second standard (B2).
    pub authoritative: bool,
    /// Provenance travels with every criterion (B3): an agent-invented
    /// statement was never the operator's requirement.
    pub criterion_source: harness_contract::agent_action::CriterionSource,
}

/// A rework directive carried by a review verdict (032 K3). Durable fact for
/// the next claim; Runtime never auto-dispatches from it - dispatch stays with
/// the root/supervisor owners, so the verdict channel cannot become a second
/// admission path (v2 audit red line three).
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize, JsonSchema)]
pub struct AgenticReworkDirective {
    pub source_action_id: String,
    #[serde(default)]
    pub gaps: Vec<String>,
    #[serde(default)]
    pub directed_actions: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct AgenticTaskAttemptProjection {
    pub execution_id: String,
    pub agent_id: String,
    #[serde(default)]
    pub membership_id: String,
    pub mode: harness_contract::agent_action::AgentAttemptMode,
    pub generation: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum AgenticTaskRetirement {
    Withdrawn,
    Superseded,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct AgenticTopicEntryProjection {
    pub entry_id: String,
    pub revision: u64,
    pub actor_id: String,
    /// Runtime-authenticated publisher; never taken from the model's message.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source_execution_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub intent_generation: Option<u64>,
    /// Durable consumption history for this canonical help request. Active
    /// occupancy remains in Task.active_attempts; both are journal-derived.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub coordination: Option<AgenticCoordinationConsumption>,
    pub summary: Option<String>,
    pub content_ref: Option<String>,
    pub refs: Vec<String>,
    #[serde(default)]
    pub recipients: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub intent: Option<harness_contract::agent_action::TaskIntent>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub issue_dispositions: Vec<harness_contract::agent_action::IssueDisposition>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct AgenticCoordinationConsumption {
    pub execution_id: String,
    pub agent_id: String,
    pub membership_id: String,
    pub settled: bool,
    pub reason: Option<String>,
}

impl AgenticProgramProjection {
    pub(crate) fn offered_task_opportunity(
        &self,
        task_ref: &str,
        agent_id: &str,
        generation: u64,
    ) -> bool {
        self.topics.values().flatten().any(|entry| {
            entry.actor_id == agent_id
                && entry.source_execution_id.is_some()
                && entry.intent_generation == Some(generation)
                && entry.intent.as_ref().is_some_and(|intent| {
                    intent.task_ref == task_ref
                        && intent.kind == harness_contract::agent_action::TaskIntentKind::Offer
                })
        })
    }

    pub(crate) fn declined_task_opportunity(
        &self,
        task_ref: &str,
        agent_id: &str,
        generation: Option<u64>,
        execution_id: Option<&str>,
    ) -> bool {
        self.topics.values().flatten().any(|entry| {
            entry.actor_id == agent_id
                && entry.source_execution_id.is_some()
                && entry.intent_generation.is_some()
                && generation.is_none_or(|value| entry.intent_generation == Some(value))
                && execution_id
                    .is_none_or(|value| entry.source_execution_id.as_deref() == Some(value))
                && entry.intent.as_ref().is_some_and(|intent| {
                    intent.task_ref == task_ref
                        && intent.kind == harness_contract::agent_action::TaskIntentKind::Decline
                })
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct AgenticArtifactProjection {
    pub artifact_ref: String,
    pub content_ref: String,
    pub kind: String,
    pub title: String,
    pub relates_to: Vec<String>,
    pub committed_by: String,
    /// The physical Task claim that authorized this artifact. It distinguishes
    /// a fresh rework attempt from an earlier submission by the same logical
    /// Agent, so stale evidence cannot satisfy a new delivery boundary.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub claim_execution_id: Option<String>,
    /// Monotonic generation of the Task claim that authorized this artifact.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub claim_generation: Option<u64>,
}

/// Business generation from the exact Program owner registration. Physical
/// node attempt and fence must be checked independently by the caller.
pub(crate) fn registered_attempt_generation(
    task: &AgenticTaskProjection,
    scope: &harness_contract::agent::AgenticExecutionBinding,
    execution_id: &str,
    mode: harness_contract::agent_action::AgentAttemptMode,
) -> Option<u64> {
    task.active_attempts.get(execution_id).filter(|attempt| {
        task.team_id == scope.task_team_id && attempt.execution_id == execution_id
            && attempt.agent_id == scope.agent_id
            && attempt.membership_id == scope.membership_id && attempt.mode == mode
    }).map(|attempt| attempt.generation)
}
