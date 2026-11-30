//! Deterministic simulation of the Agentic Objective close-out chain.
//!
//! The live chain that closes an Agentic Program is:
//!
//!   accepted Tasks + durable artifacts
//!     -> Objective completion request
//!     -> Goal `completion_waiting` naming `original_intent_review_required`
//!     -> an independent Objective review that covers every delivered artifact
//!     -> `goal.completed` (Objective terminal `satisfied`).
//!
//! Running that chain against a real provider costs ~90 minutes and only
//! exposes the first broken stage. These tests build the same durable state
//! from production journal/reducer APIs and drive the production action path,
//! so a stage regression fails here in seconds.
//!
//! Scope: the review proof is normally rebuilt by the Runtime from the
//! reviewer's physical reads. A synthetic fixture has no provider and no tool
//! plane, so the proof is constructed from the *stored* artifact digests and
//! fed through the same production validator (`apply_with_goal_event` ->
//! `validate_proof_inputs_for_action`). It is not accepted on trust: every
//! digest, coverage set and policy dimension is recomputed by production code.

use std::collections::BTreeMap;
use std::sync::Arc;

use harness_contract::agent_action::{
    AgentAction, AgentActionEnvelope, AgentActionStatus, AgentActorBinding, AgentActorKind,
    AgentInviteInput, ArtifactCommitInput, ObjectiveCompleteRequestInput,
    ObjectiveReviewDecision, ObjectiveReviewInput, TaskClaimInput, TaskPublishInput,
    TaskReviewDecision, TaskReviewInput, TaskSubmitInput, TeamCreateInput,
};
use harness_contract::goal::{
    AcceptanceCriterion, AcceptanceStatus, GoalCompletion, GoalContract, GoalExecutionBinding,
    GoalResultKind, GoalScope, ObjectiveReviewVerification, ObjectiveResultReadProof,
    ProofInputSet, WaitDescriptor,
};
use serde_json::json;
use sha2::{Digest, Sha256};

use crate::agentic::review_evidence::proof_value_digest;
use crate::execution_core::goal::{goal_spec_digest, GoalStore};
use crate::{
    AppendTransactionRequest, ExpectedStreamRevision, RuntimeEventInput, RuntimeEventScope,
    RuntimeServices, RuntimeTransactionEventInput,
};

const ACTION_EVENT_KIND: &str = "agentic.action_applied";

// PRODUCTION GAP (why `sim_chain_goal_terminal_is_recorded` is `#[ignore]`).
//
// The live close-out submits the reviewer's `objective_review` through the
// original single-call ingress. The test-reachable segment of that path is
// `AgentActionService::apply_with_goal_event` (ingress.rs calls exactly this
// after building the proof). Everything before it is not constructible from a
// fixture:
//
//   * `RuntimeServices::submit_agent_action_from_owner` is a private `async fn`
//     in agentic/ingress.rs; the only `pub(crate)` wrapper is
//     `submit_runtime_supervisor_action`, which refuses a non-Supervisor actor.
//   * `VerifiedActionInvocation` has no fixture constructor. Its only
//     constructors are `from_owner(OwnerAdmissionWitness)` and
//     `with_verified_root_owner(VerifiedRootActionOwner)`; the witness fields
//     are private and require a live `SharedPolicyOwner` /
//     `MemberCommitControl` / `ToolHostLease` / `RuntimeToolExecutionRequest`.
//     `VerifiedRootActionOwner` is `pub(crate)` with private fields and no
//     constructor.
//   * The ingress writes `payload.original_single_call` only from an
//     `OriginalActionCommit { single_call_facts: Some(_) }`; no `#[cfg(test)]`
//     entry injects those facts.
//   * `commit_owned_program_conclusion` needs an active
//     `original_conclusion_owner` (a live Session input fence).
//
// Consequence: the close-out cannot be simulated end to end without a
// production test seam. The stage test below still exercises the production
// review commit and its digest/policy validation; the ignored test records the
// exact guards the production chain would hit.

fn program_stream(program_id: &str) -> String {
    format!("agentic-program:{program_id}")
}

fn root_actor(
    session_id: &str,
    turn_id: &str,
    objective_id: &str,
    program_id: &str,
    root_execution_id: &str,
) -> AgentActorBinding {
    AgentActorBinding {
        original_execution: None,
        objective_id: objective_id.to_string(),
        program_id: program_id.to_string(),
        session_id: session_id.to_string(),
        turn_id: turn_id.to_string(),
        root_execution_id: Some(root_execution_id.to_string()),
        required_team_count: 1,
        exact_team_count: Some(1),
        objective_summary: "deliver three accepted results and review them".to_string(),
        model_lease: "sim-lease".to_string(),
        permission_ceiling: Some(harness_contract::policy::PermissionMode::ReadOnly),
        resource_scopes: Vec::new(),
        actor_id: format!("root:{session_id}"),
        kind: AgentActorKind::Root,
        execution_id: None,
        team_id: None,
        agent_id: None,
    }
}

fn producer_actor(program: &AgentActorBinding, index: usize) -> AgentActorBinding {
    AgentActorBinding {
        original_execution: None,
        objective_id: program.objective_id.clone(),
        program_id: program.program_id.clone(),
        session_id: program.session_id.clone(),
        turn_id: program.turn_id.clone(),
        root_execution_id: program.root_execution_id.clone(),
        required_team_count: 1,
        exact_team_count: Some(1),
        objective_summary: program.objective_summary.clone(),
        model_lease: program.model_lease.clone(),
        permission_ceiling: Some(harness_contract::policy::PermissionMode::ReadOnly),
        resource_scopes: Vec::new(),
        actor_id: format!("agent:producer-{index}"),
        kind: AgentActorKind::Agent,
        execution_id: Some(format!("exec-producer-{index}")),
        team_id: Some("team:sim".to_string()),
        agent_id: Some(format!("agent:producer-{index}")),
    }
}


fn reviewer_actor(
    program: &AgentActorBinding,
    team_id: &str,
    reviewer_agent_id: &str,
) -> AgentActorBinding {
    AgentActorBinding {
        original_execution: None,
        objective_id: program.objective_id.clone(),
        program_id: program.program_id.clone(),
        session_id: program.session_id.clone(),
        turn_id: program.turn_id.clone(),
        root_execution_id: program.root_execution_id.clone(),
        required_team_count: 1,
        exact_team_count: Some(1),
        objective_summary: program.objective_summary.clone(),
        model_lease: program.model_lease.clone(),
        permission_ceiling: Some(harness_contract::policy::PermissionMode::ReadOnly),
        resource_scopes: Vec::new(),
        actor_id: reviewer_agent_id.to_string(),
        kind: AgentActorKind::Agent,
        execution_id: Some("exec-reviewer".to_string()),
        team_id: Some(team_id.to_string()),
        agent_id: Some(reviewer_agent_id.to_string()),
    }
}

fn envelope(actor: AgentActorBinding, action_id: &str, action: AgentAction) -> AgentActionEnvelope {
    AgentActionEnvelope {
        action_id: action_id.to_string(),
        actor,
        expected_revision: None,
        action,
    }
}

fn root_envelope(
    actor: &AgentActorBinding,
    action_id: &str,
    action: AgentAction,
) -> AgentActionEnvelope {
    envelope(actor.clone(), action_id, action)
}

fn append_program_action(
    services: &RuntimeServices,
    program_id: &str,
    action_id: &str,
    envelope: &AgentActionEnvelope,
    entity_ref: Option<&str>,
) {
    let stream = program_stream(program_id);
    let expected = services
        .event_store()
        .stream_revision(&stream)
        .expect("program stream revision");
    services
        .event_store()
        .append_transaction(AppendTransactionRequest {
            transaction_id: format!("sim-append:{action_id}"),
            expected_streams: vec![ExpectedStreamRevision {
                stream_id: stream.clone(),
                expected_revision: expected,
            }],
            events: vec![RuntimeTransactionEventInput {
                event: RuntimeEventInput {
                    stream_id: stream,
                    scope: RuntimeEventScope::Program,
                    kind: ACTION_EVENT_KIND.to_string(),
                    status: Some("applied".to_string()),
                    actor: Some(envelope.actor.actor_id.clone()),
                    refs: Vec::new(),
                    payload: json!({"envelope": envelope, "entity_ref": entity_ref}),
                },
                idempotency_key: Some(format!("sim-action:{action_id}")),
                schema_version: 1,
            }],
        })
        .expect("append synthetic action event");
}

struct SimArtifact {
    artifact_ref: String,
    content_ref: String,
    sha256: String,
    bytes: u64,
}

struct ChainFixture {
    services: Arc<RuntimeServices>,
    program_id: String,
    objective_id: String,
    session_id: String,
    turn_id: String,
    root_execution_id: String,
    goal_id: String,
    team_id: String,
    reviewer_agent_id: String,
    task_refs: Vec<String>,
    artifacts: Vec<SimArtifact>,
    root: AgentActorBinding,
}

async fn build_chain_fixture() -> ChainFixture {
    let services = RuntimeServices::in_memory().expect("in-memory runtime");
    let session_id = "session-sim-chain".to_string();
    let turn_id = "turn-sim-chain".to_string();
    let objective_id = "objective-sim-chain".to_string();
    let program_id = "program-sim-chain".to_string();
    let root_execution_id = "root-execution-sim-chain".to_string();
    let goal_id = format!("goal:{root_execution_id}");
    let root = root_actor(&session_id, &turn_id, &objective_id, &program_id, &root_execution_id);
    let service = services.agent_action_service();

    // 1. One Team.
    let team = service
        .apply(&root_envelope(
            &root,
            "sim-team",
            AgentAction::TeamCreate(TeamCreateInput {
                name: "Simulation Team".to_string(),
                mission: "deliver three reviewed results".to_string(),
                objective: None,
            }),
        ))
        .expect("team create");
    assert_eq!(team.status, AgentActionStatus::Applied, "team create: {team:?}");
    let team_id = team.changed_refs[0].clone();

    // 2. One membership: the independent reviewer Agent.
    let invite = service
        .apply(&root_envelope(
            &root,
            "sim-invite",
            AgentAction::AgentInvite(AgentInviteInput {
                team_ref: team_id.clone(),
                role: "Independent Reviewer".to_string(),
                mission: "review the delivered results in a different execution".to_string(),
                required_capabilities: vec!["read".to_string()],
                existing_agent_ref: None,
                definition_ref: None,
                model_profile_ref: None,
                expertise_hints: Vec::new(),
                execution_requirements: Vec::new(),
            }),
        ))
        .expect("independent reviewer invite");
    assert_eq!(invite.status, AgentActionStatus::Applied, "invite: {invite:?}");
    let reviewer_agent_id = invite.changed_refs[0].clone();

    // 3a. Publish the three delivery Tasks first. A delivery Task may not be
    // published once every earlier delivery Task is already Accepted, so
    // accepting each Task must come after all three are on the board.
    let mut task_refs = Vec::new();
    for index in 1..=3usize {
        let publish = service
            .apply(&root_envelope(
                &root,
                &format!("sim-publish-{index}"),
                AgentAction::TaskPublish(TaskPublishInput {
                    team_ref: team_id.clone(),
                    title: format!("Result {index}"),
                    objective: format!("produce durable result {index}"),
                    acceptance: format!("result {index} cites its durable content"),
                    criterion_source: Default::default(),
                    acceptance_checks: Vec::new(),
                    required_capabilities: vec!["read".to_string()],
                    depends_on: Vec::new(),
                    obligation_refs: Vec::new(),
                    purpose: Default::default(),
                    execution_requirements: Vec::new(),
                    expertise_hints: Vec::new(),
                }),
            ))
            .expect("task publish");
        assert_eq!(publish.status, AgentActionStatus::Applied, "publish {index}: {publish:?}");
        task_refs.push(publish.changed_refs[0].clone());
    }

    // 3b. One durable artifact per Task, then submit and accept it.
    let mut artifacts = Vec::new();
    for (offset, task_ref) in task_refs.iter().enumerate() {
        let index = offset + 1;
        let payload = format!("durable result {index}\n").into_bytes();
        let artifact_key = format!("sim-result-{index}");
        let artifact_id = format!("artifact:{artifact_key}");
        let content = services
            .artifact_store()
            .write_bytes_with_identity(
                harness_contract::context::ArtifactWriteDescriptor {
                    media_type: "text/plain".to_string(),
                    visibility_scope: format!("session:{session_id}"),
                    expected_bytes: None,
                    original_name: None,
                },
                &payload,
                artifact_key,
            )
            .await
            .expect("durable artifact content");
        let content_ref = content.selector.clone();
        let sha256 = content.sha256.clone();
        let bytes = content.bytes;
        let digest = format!("sha256:{:x}", Sha256::digest(&payload));
        assert_eq!(digest, sha256, "artifact identity is its written content");

        let producer = producer_actor(&root, index);
        append_program_action(
            &services,
            &program_id,
            &format!("sim-claim-{index}"),
            &envelope(
                producer.clone(),
                &format!("sim-claim-{index}"),
                AgentAction::TaskClaim(TaskClaimInput {
                    task_ref: task_ref.to_string(),
                    reason: None,
                }),
            ),
            None,
        );
        append_program_action(
            &services,
            &program_id,
            &format!("sim-artifact-{index}"),
            &envelope(
                producer.clone(),
                &format!("sim-artifact-{index}"),
                AgentAction::ArtifactCommit(ArtifactCommitInput {
                    content_ref: content_ref.clone(),
                    kind: "report".to_string(),
                    title: format!("Result {index}"),
                    relates_to: vec![task_ref.to_string()],
                }),
            ),
            Some(&artifact_id),
        );
        append_program_action(
            &services,
            &program_id,
            &format!("sim-submit-{index}"),
            &envelope(
                producer.clone(),
                &format!("sim-submit-{index}"),
                AgentAction::TaskSubmit(TaskSubmitInput {
                    task_ref: task_ref.to_string(),
                    artifact_refs: vec![artifact_id.clone()],
                    evidence_refs: vec![content_ref.clone()],
                    unresolved: Vec::new(),
                    deliverable: None,
                }),
            ),
            None,
        );
        append_program_action(
            &services,
            &program_id,
            &format!("sim-review-{index}"),
            &envelope(
                reviewer_actor(&root, &team_id, &reviewer_agent_id),
                &format!("sim-review-{index}"),
                AgentAction::TaskReview(TaskReviewInput {
                    task_ref: task_ref.to_string(),
                    decision: TaskReviewDecision::Accept,
                    reason: format!("result {index} is durable and covers its acceptance"),
                    operator_requirement: None,
                    evidence_refs: vec![content_ref.clone()],
                    gaps: Vec::new(),
                    directed_actions: Vec::new(),
                }),
            ),
            None,
        );

        artifacts.push(SimArtifact {
            artifact_ref: artifact_id,
            content_ref,
            sha256,
            bytes,
        });
    }

    // The three tasks are really Accepted and really carry the artifacts.
    let program = service.project(&program_id).expect("program projection");
    for task_ref in &task_refs {
        let task = program.tasks.get(task_ref).expect("accepted task exists");
        assert_eq!(task.status, crate::AgenticTaskStatus::Accepted, "task {task_ref} accepted");
        assert_eq!(task.artifact_refs.len(), 1, "task {task_ref} keeps its artifact");
        // `completion_gap` refuses an accepted Task whose producer and
        // reviewer are not two distinct identities:
        // `tasks_without_independent_execution_and_review`.
        assert!(task.claimant.is_some(), "task {task_ref} keeps its producer");
        assert!(task.reviewed_by.is_some(), "task {task_ref} keeps its reviewer");
        assert_ne!(task.claimant, task.reviewed_by, "task {task_ref} was independently reviewed");
    }
    assert_eq!(program.artifacts.len(), 3, "three durable artifacts projected");

    // 4. The Goal is parked exactly where the completion reconciler leaves it:
    //    waiting on the original-intent review.
    let mut goal = GoalContract {
        input_contract: None,
        id: goal_id.clone(),
        session_id: session_id.clone(),
        objective: "deliver three accepted results and review them".to_string(),
        criteria: vec![AcceptanceCriterion {
            id: "user_intent".to_string(),
            statement: "deliver three accepted results and review them".to_string(),
            statement_ref: None,
            source_refs: vec!["session_message:sim-chain".to_string()],
            required_evidence: Vec::new(),
            status: AcceptanceStatus::Open,
            waiver: None,
        }],
        constraints: Vec::new(),
        phase: "waiting".to_string(),
        evidence_refs: artifacts.iter().map(|artifact| artifact.artifact_ref.clone()).collect(),
        unresolved: Vec::new(),
        blockers: Vec::new(),
        scope: GoalScope::UserObjective,
        user_intent_criterion_id: Some("user_intent".to_string()),
        source_intent_ref: Some("session_message:sim-chain".to_string()),
        execution_binding: Some(GoalExecutionBinding {
            objective_id: objective_id.clone(),
            session_id: session_id.clone(),
            turn_id: turn_id.clone(),
            root_execution_id: root_execution_id.clone(),
            agentic_program_id: program_id.clone(),
        }),
        spec_revision: 1,
        spec_digest: String::new(),
        review_refs: Vec::new(),
        reviews: Vec::new(),
        waiting: Some(WaitDescriptor {
            reason_code: "completion_gap".to_string(),
            reason: format!(
                "original_intent_review_required:user_intent; uncovered_result_refs: {}",
                artifacts
                    .iter()
                    .map(|artifact| artifact.artifact_ref.as_str())
                    .collect::<Vec<_>>()
                    .join(", ")
            ),
            required_refs: vec!["original_intent_review_required:user_intent".to_string()],
            generation: 1,
        }),
        participation_requirement: None,
        obligations: Vec::new(),
        recovery: None,
        terminal: None,
        completion: GoalCompletion::Open,
        revision: 1,
        user_sequence: 1,
    };
    goal.spec_digest = goal_spec_digest(&goal);
    let created = services.goal_store().create(goal).expect("create waiting Goal");
    assert_eq!(created.completion, GoalCompletion::Open);
    assert!(created.waiting.as_ref().is_some_and(|waiting| waiting
        .reason
        .contains("original_intent_review_required")));

    ChainFixture {
        services,
        program_id,
        objective_id,
        session_id,
        turn_id,
        root_execution_id,
        goal_id,
        team_id,
        reviewer_agent_id,
        task_refs,
        artifacts,
        root,
    }
}

impl ChainFixture {
    fn program(&self) -> crate::AgenticProgramProjection {
        self.services
            .agent_action_service()
            .project(&self.program_id)
            .expect("program projection")
    }

    fn goal(&self) -> GoalContract {
        self.services
            .goal_store()
            .get(&self.goal_id)
            .expect("goal read")
            .expect("goal exists")
    }

    /// Build the Runtime verification proof a real reviewer execution would
    /// have earned from its own complete reads. Every digest here is
    /// recomputed by production validation on submission; the fixture only
    /// supplies the inputs (content digests, coverage, producer identity).
    fn review_proof(&self, reviewer_execution_id: &str, producers: &[String]) -> ObjectiveReviewVerification {
        let program = self.program();
        let goal = self.goal();
        let result_refs = self
            .artifacts
            .iter()
            .map(|artifact| artifact.artifact_ref.clone())
            .collect::<Vec<_>>();
        let reads = self
            .artifacts
            .iter()
            .map(|artifact| ObjectiveResultReadProof {
                result_kind: GoalResultKind::Artifact,
                effect_observation_refs: Vec::new(),
                result_ref: artifact.artifact_ref.clone(),
                content_ref: artifact.content_ref.clone(),
                sha256: artifact.sha256.clone(),
                bytes: artifact.bytes,
                receipt_refs: Vec::new(),
            })
            .collect::<Vec<_>>();
        let results = self
            .artifacts
            .iter()
            .map(|artifact| {
                (
                    artifact.artifact_ref.clone(),
                    (artifact.sha256.clone(), artifact.bytes),
                )
            })
            .collect::<BTreeMap<_, _>>();
        let semantic_digest = proof_value_digest(&json!({
            "domain": "cowd.review.content.v1",
            "goal_spec_revision": Some(goal.spec_revision),
            "goal_spec_digest": Some(goal.spec_digest.clone()),
            "condition": Some("user_intent"),
            "required_obligations": Vec::<String>::new(),
            "independence_required": true,
            "reviewer": reviewer_execution_id,
            "producers": producers,
            "results": results,
        }));
        let work_manifest_digest = proof_value_digest(&json!({
            "domain": "cowd.review.work.v1",
            "program": &program.program_id,
            "tasks": &self.task_refs,
            "artifacts": &result_refs,
        }));
        let requirements = goal
            .obligations
            .iter()
            .map(|obligation| {
                json!({
                    "id": obligation.obligation_id,
                    "required": obligation.required,
                    "predicate": obligation.success_predicate,
                    "producer": obligation.producer,
                    "evidence": obligation.evidence_requirement,
                })
            })
            .collect::<Vec<_>>();
        let acceptance_policy_digest = proof_value_digest(&json!({
            "domain": "cowd.acceptance.policy.v2",
            "requirements": requirements,
            "independence_required": true,
        }));
        let mut source_revisions = BTreeMap::new();
        source_revisions.insert(
            program_stream(&self.program_id),
            self.services
                .event_store()
                .stream_revision(&program_stream(&self.program_id))
                .expect("program head"),
        );
        ObjectiveReviewVerification {
            input_set: Some(ProofInputSet {
                version: 2,
                condition_ref: Some("user_intent".to_string()),
                result_refs: result_refs.clone(),
                auxiliary_refs: Vec::new(),
                required_obligation_refs: Vec::new(),
                task_refs: self.task_refs.clone(),
                artifact_refs: result_refs,
                packet_digests: BTreeMap::new(),
                material_events: Vec::new(),
                source_revisions,
                required_scopes: Vec::new(),
                required_scope_complete: true,
                acceptance_policy_digest,
                semantic_digest,
            }),
            result_source_revisions: BTreeMap::new(),
            goal_spec_revision: Some(goal.spec_revision),
            goal_spec_digest: Some(goal.spec_digest.clone()),
            work_manifest_digest,
            independence_required: true,
            review_policy_digest: None,
            effect_manifest_digest: None,
            effect_source_refs: Vec::new(),
            unverified_reason: None,
            reviewer_execution_id: reviewer_execution_id.to_string(),
            producer_execution_ids: self
                .task_refs
                .iter()
                .enumerate()
                .map(|(index, _)| format!("exec-producer-{}", index + 1))
                .collect(),
            reads,
            current_review_effect_key: None,
        }
    }

    fn review_action(&self) -> AgentAction {
        AgentAction::ObjectiveReview(ObjectiveReviewInput {
            criterion_ref: "user_intent".to_string(),
            decision: ObjectiveReviewDecision::Satisfied,
            result_refs: self
                .artifacts
                .iter()
                .map(|artifact| artifact.artifact_ref.clone())
                .collect(),
            evidence_refs: Vec::new(),
            reason_ref: String::new(),
            reason: "Read every delivered result in a separate execution; each artifact matches its stored content digest and the full delivered set is covered.".to_string(),
        })
    }

    fn submit_review(&self) -> Result<AgentActionStatus, String> {
        let producer_execution_ids = self
            .task_refs
            .iter()
            .enumerate()
            .map(|(index, _)| format!("exec-producer-{}", index + 1))
            .collect::<Vec<_>>();
        let proof = self.review_proof(
            &format!("root-execution:{}", self.root_execution_id),
            &producer_execution_ids,
        );
        let action = self.review_action();
        let review_envelope = envelope(
            self.root.clone(),
            "sim-objective-review",
            action.clone(),
        );
        let goal_store = GoalStore::new(Arc::clone(self.services.event_store()));
        let prepared = goal_store
            .prepare_agentic_objective_action(
                &review_envelope,
                &["agent:producer".to_string()],
                Some(&proof),
            )
            .map_err(|error| format!("prepare review Goal event: {error}"))?;
        let observation = self
            .services
            .agent_action_service()
            .apply_with_goal_event(
                &review_envelope,
                prepared.stream_id,
                prepared.expected_stream_revision,
                prepared.event,
                Some(&proof),
                &[],
            )
            .map_err(|error| format!("apply objective review: {error}"))?;
        Ok(observation.status)
    }
}

/// Stage 1-3 of the close-out chain, asserted end to end: the Program has one
/// Team, one independent reviewer membership, and three Accepted Tasks with
/// durable artifacts; the Goal is waiting on the original-intent review; an
/// independent reviewer action is applied and recorded as a satisfied
/// `user_intent` review.
#[tokio::test]
async fn sim_chain_independent_objective_review_is_applied_and_recorded() {
    let fixture = build_chain_fixture().await;
    assert_eq!(fixture.task_refs.len(), 3);
    assert_eq!(fixture.artifacts.len(), 3);
    assert!(!fixture.reviewer_agent_id.is_empty());
    assert!(!fixture.team_id.is_empty());

    // The accepted work is mechanically completion-admissible: three accepted
    // Tasks with durable artifacts, an independent producer/reviewer pair and
    // one contributing Team. The only missing fact is the Objective review.
    let admissibility_request = ObjectiveCompleteRequestInput {
        result_refs: fixture
            .artifacts
            .iter()
            .map(|artifact| artifact.artifact_ref.clone())
            .collect(),
        evidence_refs: Vec::new(),
        unresolved: Vec::new(),
        blocked: false,
        blocked_reason: None,
        human_review_required: false,
        recommended_next_actions: Vec::new(),
    };
    assert_eq!(
        crate::agentic::supervision::completion_gap(&fixture.program(), &admissibility_request),
        None,
        "the accepted Program is mechanically complete; the Objective review is the only gap"
    );

    let status = fixture
        .submit_review()
        .unwrap_or_else(|error| panic!("independent objective review was refused: {error}"));
    assert_eq!(status, AgentActionStatus::Applied);

    let goal = fixture.goal();
    let review = goal
        .reviews
        .iter()
        .rev()
        .find(|review| review.criterion_ref == "user_intent")
        .expect("Goal records the user_intent review");
    assert_eq!(review.decision, "satisfied");
    assert_eq!(review.result_refs.len(), 3, "the review covers every delivered result");
    assert!(
        review.verification.is_some(),
        "the applied review keeps the Runtime verification proof"
    );
    assert_eq!(
        goal.criteria
            .iter()
            .find(|criterion| criterion.id == "user_intent")
            .map(|criterion| criterion.status),
        Some(AcceptanceStatus::Satisfied)
    );
    assert!(
        goal.waiting.is_none(),
        "a satisfied original-intent review retires the completion gap it closed"
    );
}

/// Pins the two production guards that today stop the stage-1 chain from
/// recording `goal.completed`. The gap list and the reconciler refusal are
/// asserted verbatim so a production change that closes either guard fails
/// here (then delete this pin and un-ignore `sim_chain_goal_terminal_is_recorded`).
#[tokio::test]
async fn sim_chain_close_out_reports_the_original_call_guard() {
    let fixture = build_chain_fixture().await;
    let status = fixture
        .submit_review()
        .unwrap_or_else(|error| panic!("independent objective review was refused: {error}"));
    assert_eq!(status, AgentActionStatus::Applied);

    let request = fixture
        .services
        .agent_action_service()
        .apply(&root_envelope(
            &fixture.root,
            "sim-complete-request",
            AgentAction::ObjectiveCompleteRequest(ObjectiveCompleteRequestInput {
                result_refs: fixture
                    .artifacts
                    .iter()
                    .map(|artifact| artifact.artifact_ref.clone())
                    .collect(),
                evidence_refs: Vec::new(),
                unresolved: Vec::new(),
                blocked: false,
                blocked_reason: None,
                human_review_required: false,
                recommended_next_actions: Vec::new(),
            }),
        ))
        .expect("completion request");
    assert_eq!(request.status, AgentActionStatus::Applied, "request: {request:?}");

    // The review action IS on the Program journal with its full v2 proof.
    // What is missing is specifically the ingress-written
    // `payload.original_single_call`, which is why the conclusion re-judges
    // the review as unauthenticated even though the action was applied.
    let review_action = fixture
        .services
        .event_store()
        .list_stream(&program_stream(&fixture.program_id))
        .expect("program stream")
        .into_iter()
        .find(|event| event.payload["envelope"]["action_id"] == json!("sim-objective-review"))
        .expect("the applied objective_review action is on the Program journal");
    assert_eq!(review_action.kind, "agentic.action_applied");
    assert_eq!(review_action.status.as_deref(), Some("applied"));
    assert!(!review_action.payload["review_verification"].is_null());
    assert!(
        review_action.payload.get("original_single_call").is_none(),
        "the action is applied but carries no original single-call ownership facts"
    );

    let program = fixture.program();
    let prepared = fixture
        .services
        .goal_store()
        .prepare_program_conclusion(&program)
        .expect("prepare program conclusion");
    assert_eq!(prepared.goal.completion, GoalCompletion::Open);
    assert!(
        prepared.gaps.iter().any(|gap| {
            gap == "review_validation_failed:user_intent:single review original call unavailable"
        }),
        "the conclusion must refuse a review without its original single-call ownership; gaps: {:?}",
        prepared.gaps
    );

    let refused = fixture
        .services
        .reconcile_agentic_completion_request(&fixture.program_id);
    let error = refused.expect_err("the conclusion cannot commit without the original Session owner");
    assert!(
        error.contains("original active Session conclusion owner unavailable"),
        "the second guard must be named verbatim; got: {error}"
    );
    let goal = fixture.goal();
    assert_eq!(goal.completion, GoalCompletion::Open);
    assert!(
        !fixture
            .services
            .event_store()
            .list_stream(&format!("goal:{}", fixture.goal_id))
            .expect("goal stream")
            .iter()
            .any(|event| event.kind == "goal.completed"),
        "no goal.completed event may be recorded by a refused conclusion"
    );
}
/// The full chain, including the terminal.
///
/// Reproduction:
///
/// ```text
/// cargo test --offline --locked -p runtime --lib sim_chain -- --ignored --nocapture
/// ```
///
/// It is `#[ignore]` because the terminal is currently refused by two
/// production guards that a synthetic fixture cannot satisfy (see the
/// "PRODUCTION GAP" block at the top of this file):
///
///   1. `prepare_program_conclusion` -> `validate_applied_proof_for_conclusion`
///      -> `authenticate_original_single_review` requires the applied review's
///      `original_single_call` facts, which only the original single-call
///      ingress writes.
///   2. `commit_owned_program_conclusion` requires an active original Session
///      conclusion owner (a live Session input fence).
///
/// The test prints the exact gap list and refusal before failing, so the
/// blocker is reproducible in one command.
#[tokio::test]
#[ignore = "known production guard: close-out needs an original Session owner and the review's original_single_call facts; run with --ignored to reproduce"]
async fn sim_chain_goal_terminal_is_recorded() {
    let fixture = build_chain_fixture().await;
    let status = fixture
        .submit_review()
        .unwrap_or_else(|error| panic!("independent objective review was refused: {error}"));
    assert_eq!(status, AgentActionStatus::Applied);

    // The root re-requests completion now that the review is durable.
    let request = fixture
        .services
        .agent_action_service()
        .apply(&root_envelope(
            &fixture.root,
            "sim-complete-request",
            AgentAction::ObjectiveCompleteRequest(ObjectiveCompleteRequestInput {
                result_refs: fixture
                    .artifacts
                    .iter()
                    .map(|artifact| artifact.artifact_ref.clone())
                    .collect(),
                evidence_refs: Vec::new(),
                unresolved: Vec::new(),
                blocked: false,
                blocked_reason: None,
                human_review_required: false,
                recommended_next_actions: Vec::new(),
            }),
        ))
        .expect("completion request");
    assert_eq!(request.status, AgentActionStatus::Applied, "request: {request:?}");

    // First record the conclusion's own gap list. This is the production
    // Objective verifier judging the applied review.
    let program = fixture.program();
    let prepared = fixture
        .services
        .goal_store()
        .prepare_program_conclusion(&program)
        .expect("prepare program conclusion");
    eprintln!("sim_chain prepared conclusion gaps: {:?}", prepared.gaps);
    eprintln!("sim_chain prepared goal completion: {:?}", prepared.goal.completion);

    let reconciled = fixture
        .services
        .reconcile_agentic_completion_request(&fixture.program_id);
    assert!(
        reconciled.is_ok(),
        "completion reconciler refused: {:?}",
        reconciled.err()
    );
    let goal = fixture.goal();
    assert_eq!(goal.completion, GoalCompletion::Satisfied);
    assert!(goal.terminal.is_some(), "goal.completed records the Objective terminal");
    let events = fixture
        .services
        .event_store()
        .list_stream(&format!("goal:{}", fixture.goal_id))
        .expect("goal stream");
    assert!(
        events.iter().any(|event| event.kind == "goal.completed"),
        "the durable goal.completed event is recorded"
    );
}
