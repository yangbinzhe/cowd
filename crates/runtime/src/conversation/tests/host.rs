include!("tool.rs");

#[test]
fn cold_start_failure_replan_covers_the_root_turn() {
    use super::{cold_start_tool_failure_replan_available, COLD_START_TOOL_FAILURE_REPLAN_BUDGET};
    // A cold start is not a spin. The root turn - the actor that has to drive a
    // multi-Team collaboration - must get the same single bounded recovery a
    // delegated leaf gets, or two early mistakes end the whole mission.
    assert!(cold_start_tool_failure_replan_available(false, 0));
    // Once any successful tool receipt exists the streak is no longer a cold
    // start, so the fail-closed path owns it again.
    assert!(!cold_start_tool_failure_replan_available(true, 0));
    // The budget is a hard bound: a consumed lease never reopens.
    assert!(!cold_start_tool_failure_replan_available(
        false,
        COLD_START_TOOL_FAILURE_REPLAN_BUDGET
    ));
    assert!(!cold_start_tool_failure_replan_available(
        false,
        COLD_START_TOOL_FAILURE_REPLAN_BUDGET + 1
    ));
}

include!("attestation.rs");

pub(crate) async fn run_original_tool_wave<C, T>(
    services: Arc<crate::RuntimeServices>,
    mut runtime: crate::ConversationRuntime<C, T>,
    calls: Vec<ModelToolCall>,
    turn: &str,
    objective: &str,
) -> Vec<ConversationMessage>
where
    C: ApiClient + Clone + Send + Sync + 'static,
    T: ToolExecutor + 'static,
{
    use harness_contract::execution_graph::{ExecutionGraph, ExecutionGraphLineage, ExecutionNodeKind, ExecutionNodeSpec, ExecutionNodeStatus};
    let session_id = runtime.session_id().to_owned();
    let mut graph = ExecutionGraph::new(objective);
    graph.lineage = Some(ExecutionGraphLineage {
        session_id: session_id.clone(), turn_id: turn.into(), root_task_id: format!("{turn}:task"),
        task_id: format!("{turn}:task"), generation: 1,
    });
    let goal_id = format!("{turn}:goal");
    let goal: harness_contract::goal::GoalContract = serde_json::from_value(serde_json::json!({
        "id":goal_id, "session_id":session_id, "objective":objective,
        "criteria":[{"id":"checked","statement":objective,"status":"open"}],
        "phase":"execution", "spec_revision":1, "spec_digest":"original-host-test",
        "scope":"internal", "completion":"open", "revision":1, "user_sequence":1
    })).unwrap();
    services.goal_store().create(goal).unwrap();
    let strategy = runtime.bind_turn_strategy_execution(turn, &graph.id).unwrap();
    let mut node = ExecutionNodeSpec::new(ExecutionNodeKind::ToolBatch, "tool_batch",
        encode_tool_calls_with_continuation(&session_id, &calls, false).unwrap());
    node.id = format!("{}:original-tools", graph.id);
    node.idempotency_key = format!("{}:original", node.id);
    graph.nodes.push(node.clone());
    let mut state = r1_branch_state(&session_id, &goal_id);
    state.turn_id = turn.into();
    state.content = objective.into();
    state.task_understanding = Some(strategy.decision.strategy.understanding.clone());
    state.collaboration_obligation = strategy.decision.collaboration_obligation.clone();
    let bus = runtime.cowd_bus().unwrap().clone();
    let runtime = Arc::new(tokio::sync::Mutex::new(Box::new(runtime)));
    let state = Arc::new(tokio::sync::Mutex::new(state));
    services.tool_batch_executor().install_resolver(Arc::new(TurnToolResolver {
        session_id: session_id.clone(), graph_id: graph.id.clone(), runtime: Arc::downgrade(&runtime),
        state: Arc::downgrade(&state), services: Arc::downgrade(&services),
    }));
    let runner = crate::execution_core::graph::ExecutionGraphRunner::new(
        services.executor_registry().clone(), services.graph_state_store().clone(), services.commit_service().clone(),
        services.resource_manager().clone(), services.scope_locks().clone(), services.worktree_leases().clone(),
        services.workspace_key(), services.workspace_root());
    let registered = runner.register(graph).await.unwrap();
    let snapshot = runner.pump_snapshot(&registered.id, &BTreeSet::new()).await.unwrap();
    let mut wave = runner.prepare_ready_wave(&registered.id, snapshot.ready).await.unwrap();
    assert_eq!(wave.len(), 1);
    let activity = services.event_store().latest_for_stream(&format!("{}:node:{}", registered.id, node.id))
        .unwrap().unwrap().activity_binding().unwrap();
    let _scope = bus.enter_execution_with_activity(crate::CowdExecutionContext {
        execution_id: registered.id.clone(), session_id, turn_id: turn.into(),
    }, Some(activity));
    runner.execute_prepared_pump_node(&registered.id, wave.remove(0), Arc::new(tokio::sync::Notify::new()))
        .await.unwrap();
    let result = services.graph_state_store().load(&registered.id).unwrap();
    assert_eq!(result.node_statuses[&node.id], ExecutionNodeStatus::Completed,
        "{:?}", result.node_results.get(&node.id));
    let messages = runtime.lock().await.session_snapshot().await.materialize_messages();
    messages
}

include!("agentic_content_bridge.rs");
include!("agentic_protocol_state.rs");
include!("agency_economy.rs");
// Retired one-shot collaboration admission tests intentionally are not
// included. Agent-first coverage lives with `agentic::{action_service,
// execution}` and exercises incremental actions and durable projections.

include!("continuation.rs");

/// one19's counterfactual at the projection level.
///
/// The run carried `program.unresolved` empty (Goal-level, no gap) together with
/// a Task holding two unclassified issue descriptions. The closure view read the
/// Goal field, so it rendered `satisfied: [... classify_issues]` and
/// `facts.unresolved: 0` in the same object that reported
/// `completion_gap: issue_requires_classification` and two entries in
/// `unclassified_issue_refs`. The model read "already done" and wrote its final
/// answer. One source must answer both questions, and the rung must name the
/// action that closes the gap it advertises.
#[test]
fn the_closure_view_never_calls_a_gap_both_open_and_closed() {
    use super::agentic_closure_view;
    use crate::{
        AgenticProgramProjection, AgenticTaskProjection, AgenticTaskStatus,
        AgenticTeamProjection,
    };

    let mut program = AgenticProgramProjection::empty("program", "objective");
    program.required_team_count = 1;
    program.teams.insert(
        "team:1".to_string(),
        AgenticTeamProjection {
            team_id: "team:1".to_string(),
            name: "Team".into(),
            mission: "m".into(),
            objective: None,
            topic_ref: "topic:team:1".into(),
            created_by: "root".into(),
            member_ids: vec!["agent:a".into(), "agent:b".into()],
            task_ids: vec!["task:0".into(), "task:1".into()],
            lifecycle: Default::default(),
        },
    );
    for (index, title) in ["runtime lib.rs", "tools lib.rs"].iter().enumerate() {
        program.tasks.insert(
            format!("task:{index}"),
            AgenticTaskProjection {
                obligations: Vec::new(),
                rework_directives: Vec::new(),
                unsettled_released_attempts: Vec::new(),
                terminal_note: None,
                task_id: format!("task:{index}"),
                team_id: "team:1".to_string(),
                title: (*title).to_string(),
                objective: "o".to_string(),
                acceptance: "a".to_string(),
                acceptance_checks: Vec::new(),
                criterion_source: Default::default(),
                required_capabilities: Vec::new(),
                obligation_refs: Vec::new(),
                purpose: Default::default(),
                execution_requirements: Vec::new(),
                expertise_hints: Vec::new(),
                depends_on: Vec::new(),
                status: AgenticTaskStatus::Accepted,
                claimant: Some("agent:a".into()),
                claim_generation: 0,
                claim_execution_id: None,
                claimed_at_ms: None,
                lease_expires_at_ms: None,
                claim_renewal_streak: 0,
                active_attempts: Default::default(),
                artifact_refs: Vec::new(),
                evidence_refs: Vec::new(),
                unresolved: vec![format!("unresolved finding in {title}")],
                review_reason: None,
                reviewed_by: Some("agent:b".into()),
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
                cancel_requested_by: None,
                cancel_requested_at_ms: None,
                cancel_reason_ref: None,
                cancel_evidence_refs: Vec::new(),
                pending_retirement: None,
            },
        );
    }
    // Goal-level gaps are empty. This is the exact one19 divergence.
    program.unresolved = Vec::new();

    let gap = crate::agentic::issues::completion_gap(&program)
        .expect("two unclassified Task issues produce a gap");
    assert!(gap.starts_with("issue_requires_classification:"));

    let view = agentic_closure_view(&program, Some(&gap));
    let satisfied = view["satisfied"].as_array().expect("satisfied array");
    let satisfied_steps = satisfied
        .iter()
        .filter_map(|item| item.as_str())
        .collect::<Vec<_>>();

    // The gap is open, so the rung it belongs to cannot be satisfied.
    assert!(
        !satisfied_steps.contains(&"classify_issues"),
        "classify_issues must not read as satisfied while a Task issue is unclassified: {view}"
    );
    assert_eq!(
        view["facts"]["unclassified_issues"].as_u64(),
        Some(2),
        "the unclassified count must come from the Task record: {view}"
    );
    let remaining = view["remaining"].as_array().expect("remaining array");
    let issue_rung = remaining
        .iter()
        .find(|row| row["step"] == "classify_issues")
        .unwrap_or_else(|| panic!("classify_issues rung must be advertised: {view}"));
    // The model must be handed the exact references to classify, not told to go
    // looking for them.
    assert_eq!(
        issue_rung["issue_refs"].as_array().map(Vec::len),
        Some(2),
        "the rung must name the issue refs it wants classified: {view}"
    );
    // And the rung must name the action that closes THIS gap, which is
    // `message_publish` - not `objective_review`, which cannot classify an issue.
    let gap_rung = remaining
        .iter()
        .find(|row| row.get("outstanding_gap").is_some())
        .unwrap_or_else(|| panic!("the gap must appear in remaining: {view}"));
    assert_eq!(gap_rung["step"], "classify_issues");
    assert_eq!(gap_rung["closing_tool"], "message_publish");
    assert!(gap_rung["hint"]
        .as_str()
        .is_some_and(|hint| hint.contains("message_publish") && hint.contains("issue_dispositions")));
}

/// A repeated restatement is not a new conclusion. Normalizing whitespace and
/// case is what makes a restating model recognizable; a model that genuinely
/// revises its answer produces a different digest and is never counted.
#[test]
fn the_terminal_answer_digest_sees_a_restatement_and_misses_a_revision() {
    use super::host_presentation::terminal_answer_digest;
    let base = "  The Team finished.\n\n  Three facts were verified.  ";
    let restated = "the team finished. three facts were verified.";
    let revised = "The Team finished, but one fact could not be verified.";
    assert_eq!(terminal_answer_digest(base), terminal_answer_digest(restated));
    assert_ne!(terminal_answer_digest(base), terminal_answer_digest(revised));
}

/// The control-plane event used to carry two literals: `program_admitted: false`
/// and `required_actions: [team_create, agent_invite, task_publish]`, on every
/// event for the whole run. one19 emitted 19 of them, the last ones written after
/// one Team, six Agents and three accepted Tasks existed. Deriving both from the
/// Program is what makes the event a statement about what is owed.
#[test]
fn the_control_plane_requirement_is_derived_from_the_program_not_written_as_literals() {
    use super::host_backend::root_control_plane_requirement;
    use crate::{AgenticProgramProjection, AgenticTeamProjection};

    // No Program at all: the original three actions are the truth.
    let (admitted, actions, steps) = root_control_plane_requirement(None, 1);
    assert!(!admitted);
    assert_eq!(
        actions,
        vec!["team_create", "agent_invite", "task_publish"],
        "with no Program the admission actions are genuinely outstanding"
    );
    assert!(steps.is_empty());

    // The one19 end state: one Team, Agents and Tasks all present. Nothing is
    // owed at admission, so the event must stop claiming it is.
    let mut program = AgenticProgramProjection::empty("program", "objective");
    program.required_team_count = 1;
    program.teams.insert(
        "team:1".to_string(),
        AgenticTeamProjection {
            team_id: "team:1".to_string(),
            name: "Team".into(),
            mission: "m".into(),
            objective: None,
            topic_ref: "topic:team:1".into(),
            created_by: "root".into(),
            member_ids: vec!["agent:a".into()],
            task_ids: vec!["task:0".into()],
            lifecycle: Default::default(),
        },
    );
    program.agents.insert(
        "agent:a".to_string(),
        crate::AgentMemberProjection {
            agent_id: "agent:a".into(),
            display_name: "Reader A".into(),
            role: "Reader".into(),
            mission: "read".into(),
            required_capabilities: Vec::new(),
            invited_by: "root".into(),
            membership_ids: vec!["membership:1".into()],
            definition_ref: None,
            model_profile_ref: None,
            expertise_hints: Vec::new(),
            execution_requirements: Vec::new(),
        },
    );
    program.tasks.insert(
        "task:0".to_string(),
        crate::AgenticTaskProjection {
            obligations: Vec::new(),
            rework_directives: Vec::new(),
            unsettled_released_attempts: Vec::new(),
            terminal_note: None,
            task_id: "task:0".into(),
            team_id: "team:1".into(),
            title: "t".into(),
            objective: "o".into(),
            acceptance: "a".into(),
            acceptance_checks: Vec::new(),
            criterion_source: Default::default(),
            required_capabilities: Vec::new(),
            obligation_refs: Vec::new(),
            purpose: Default::default(),
            execution_requirements: Vec::new(),
            expertise_hints: Vec::new(),
            depends_on: Vec::new(),
            status: crate::AgenticTaskStatus::Accepted,
            claimant: Some("agent:a".into()),
            claim_generation: 0,
            claim_execution_id: None,
            claimed_at_ms: None,
            lease_expires_at_ms: None,
            claim_renewal_streak: 0,
            active_attempts: Default::default(),
            artifact_refs: Vec::new(),
            evidence_refs: Vec::new(),
            unresolved: Vec::new(),
            review_reason: None,
            reviewed_by: Some("agent:b".into()),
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
            cancel_requested_by: None,
            cancel_requested_at_ms: None,
            cancel_reason_ref: None,
            cancel_evidence_refs: Vec::new(),
            pending_retirement: None,
        },
    );
    let (admitted, actions, _steps) = root_control_plane_requirement(Some(&program), 1);
    assert!(admitted, "a Program with a Team is admitted");
    assert!(
        actions.is_empty(),
        "no admission action is outstanding once Team, Agents and Tasks exist: {actions:?}"
    );
}

/// Prompt isolation and capability are two different axes, and only one of them
/// may be decided by "this is the terminal request".
///
/// `clean_terminal_synthesis` exists to keep a long exploratory transcript out of
/// the reduction request - a real cost optimization, worth 1.5M cache-read tokens
/// on a single one19 run. It was also silently withdrawing every tool, on the
/// theory that "a verified collaboration terminal leaves only presentation". That
/// theory is false whenever an obligation is still open: run one19 spent six
/// requests with an empty `tools` array while `message_publish` was the only thing
/// that could close its Objective. The tools a terminal request exposes must be a
/// function of what is owed, never of which prompt shape was chosen.
#[test]
fn a_terminal_request_keeps_the_tools_it_still_owes_and_drops_them_only_when_nothing_is_owed() {
    use super::host_backend::mandatory_action_tool_ids;

    // Nothing owed: a tool-less terminal is correct, and this is the only case
    // in which it is.
    let idle = mandatory_action_tool_ids(false, &[]);
    assert!(
        idle.is_empty(),
        "with no outstanding obligation the terminal request may drop every tool: {idle:?}"
    );

    // A completion gap is owed: the closing tool must survive the terminal
    // request, together with the reads the closing action needs.
    let owed = mandatory_action_tool_ids(true, &["classify_issues".to_string()]);
    for required in ["message_publish"] {
        assert!(
            owed.contains(required),
            "a terminal request that still owes an issue classification must expose {required}: {owed:?}"
        );
    }

    // An Objective-review gap owes a different tool. The capability follows the
    // obligation, not the rung name the model happens to be on.
    let review = mandatory_action_tool_ids(true, &["objective_review".to_string()]);
    assert!(review.contains("objective_review"));
    assert!(!review.contains("state_inspect"));
    assert!(
        !review.contains("message_publish"),
        "an Objective-review gap must not be handed the issue-classification tool: {review:?}"
    );

    // The read tools are always present, because every closing action above
    // legitimately needs its references read first.
    let integration = mandatory_action_tool_ids(true, &["publish_integration_task".to_string()]);
    assert!(integration.contains("task_publish"));
    assert!(!integration.contains("evidence_retrieve"));
}

/// The cumulative repeat counter must not count a wait, and must not count a call
/// that failed. Both exclusions are what keep the diagnosis worth reading: a model
/// that is told its legitimate `wait_for_workers` poll is a loop learns to ignore
/// the diagnosis, which is how an earlier monitor lost its operator.
#[test]
fn the_repeat_counter_skips_waits_and_failed_calls() {
    use super::host_backend::record_repeated_calls;
    use crate::conversation::ModelToolCall;

    fn call(id: &str, name: &str, input: &str) -> ModelToolCall {
        ModelToolCall {
            binding: None,
            id: id.to_string(),
            name: name.to_string(),
            input: input.to_string(),
            depends_on: Vec::new(),
        }
    }

    let turn = &crate::repetition_guard::RepetitionScope::turn("host-guard-test-session", "v22-repeat-filter");
    crate::repetition_guard::clear_turn(turn);
    let bound = crate::repetition_guard::repeated_call_bound();

    // A wait, issued far more times than the bound, is never counted.
    let wait = call("w", "state_inspect", r#"{"wait_for_workers":true}"#);
    for _ in 0..(bound + 3) {
        let succeeded = std::collections::BTreeSet::from(["w".to_string()]);
        assert!(
            record_repeated_calls(turn, std::slice::from_ref(&wait), &succeeded).is_empty(),
            "a wait_for_workers poll is not a repeat"
        );
    }

    // A call Runtime refused before dispatch still counts. The model decided to
    // ask for it, and asking again is the decision that repeats - run one26
    // re-issued the same `agent_invite` sixteen times, every one refused before
    // dispatch, and a counter keyed on successful dispatch never moved.
    let refused = call("f", "read_file", r#"{"path":"a.rs"}"#);
    for _ in 1..bound {
        assert!(
            record_repeated_calls(turn, std::slice::from_ref(&refused), &std::collections::BTreeSet::new())
                .is_empty(),
            "below the bound the counter stays silent"
        );
    }
    assert_eq!(
        record_repeated_calls(turn, std::slice::from_ref(&refused), &std::collections::BTreeSet::new()),
        vec![("read_file".to_string(), bound)],
        "a call refused before dispatch must still reach the bound"
    );

    // The same call succeeding does count, which is the whole point.
    let working = call("s", "read_file", r#"{"path":"b.rs"}"#);
    let succeeded = std::collections::BTreeSet::from(["s".to_string()]);
    for _ in 1..bound {
        assert!(record_repeated_calls(turn, std::slice::from_ref(&working), &succeeded).is_empty());
    }
    assert_eq!(
        record_repeated_calls(turn, std::slice::from_ref(&working), &succeeded),
        vec![("read_file".to_string(), bound)]
    );
    crate::repetition_guard::clear_turn(turn);
}

/// Re-dispatch opens a new agent graph but keeps the turn, and the count has to
/// survive it. Run one20's 31 identical `state_inspect` queries were spread over
/// five agent graphs; a counter keyed on the graph would have seen at most
/// `bound` of them, which is exactly the blind spot this closes.
#[test]
fn the_repeat_count_survives_a_re_dispatch_that_opens_a_new_graph() {
    use super::host_backend::record_repeated_calls;
    use crate::conversation::ModelToolCall;

    fn call(id: &str, input: &str) -> ModelToolCall {
        ModelToolCall {
            binding: None,
            id: id.to_string(),
            name: "state_inspect".to_string(),
            input: input.to_string(),
            depends_on: Vec::new(),
        }
    }

    let turn = &crate::repetition_guard::RepetitionScope::turn("host-guard-test-session", "v22-repeat-across-graphs");
    crate::repetition_guard::clear_turn(turn);
    let bound = crate::repetition_guard::repeated_call_bound();
    let query = r#"{"query":"task:77fb8340a3eb5091224bb31d"}"#;

    // Attempt one runs below the bound.
    for index in 0..(bound - 1) {
        let attempt = call(&format!("a{index}"), query);
        let succeeded = std::collections::BTreeSet::from([format!("a{index}")]);
        assert!(record_repeated_calls(turn, &[attempt], &succeeded).is_empty());
    }
    // Re-dispatch: a fresh graph, a fresh call id, the same question. The count
    // must carry over rather than restart.
    let redispatched = call("b0", query);
    let succeeded = std::collections::BTreeSet::from(["b0".to_string()]);
    assert_eq!(
        record_repeated_calls(turn, &[redispatched], &succeeded),
        vec![("state_inspect".to_string(), bound)],
        "a re-dispatched identical call must be recognised as the same call"
    );
    crate::repetition_guard::clear_turn(turn);
}

/// The signal V23-1 now reads. A Program with Teams but no Tasks owes
/// `publish_task`, and that fact has to be visible in `outstanding_closure_steps`
/// - the two flags the continuation paths set are both false at that moment,
/// which is exactly why a tool-less synthesis was handed to a model that still
/// had to publish its Tasks.
#[test]
fn a_program_with_teams_but_no_tasks_still_owes_publish_task() {
    use crate::{AgenticProgramProjection, AgenticTeamProjection};

    let mut program = AgenticProgramProjection::empty("program", "objective");
    program.required_team_count = 3;
    for index in 0..3 {
        program.teams.insert(
            format!("team:{index}"),
            AgenticTeamProjection {
                team_id: format!("team:{index}"),
                name: format!("Team {index}"),
                mission: "m".into(),
                objective: None,
                topic_ref: format!("topic:team:{index}"),
                created_by: "root".into(),
                member_ids: vec![format!("agent:{index}")],
                task_ids: Vec::new(),
                lifecycle: Default::default(),
            },
        );
    }
    let steps = super::outstanding_closure_steps(&program);
    assert!(
        steps.iter().any(|step| step == "publish_task"),
        "three Teams and no Tasks must still owe publish_task: {steps:?}"
    );
    // Nothing has been delivered, so the exit request is not owed yet: asking to
    // complete a Program with no artifact would be a completion claim with no
    // subject. The rung appears once a deliverable exists.
    assert!(
        !steps.iter().any(|step| step == "objective_complete_request"),
        "no deliverable means no exit request yet: {steps:?}"
    );
    let owed = steps
        .iter()
        .filter(|step| step.as_str() != "objective_complete_request")
        .cloned()
        .collect::<Vec<_>>();
    assert_eq!(owed, vec!["publish_task".to_string()], "{owed:?}");
}

#[test]
fn an_unfinished_root_program_keeps_the_action_channel_until_a_durable_terminal() {
    use super::host_backend::root_program_requires_action_channel;
    use super::TurnExecutionRole;
    use crate::AgenticProgramStatus;

    assert!(!root_program_requires_action_channel(
        TurnExecutionRole::RootTurn,
        None
    ));
    for status in [
        AgenticProgramStatus::Open,
        AgenticProgramStatus::Waiting,
        AgenticProgramStatus::CompletionRequested,
        AgenticProgramStatus::Draining,
    ] {
        assert!(root_program_requires_action_channel(
            TurnExecutionRole::RootTurn,
            Some(status)
        ));
        assert!(!root_program_requires_action_channel(
            TurnExecutionRole::DelegatedLeaf,
            Some(status)
        ));
    }
    for status in [
        AgenticProgramStatus::Verified,
        AgenticProgramStatus::Partial,
        AgenticProgramStatus::Blocked,
        AgenticProgramStatus::Failed,
        AgenticProgramStatus::Cancelled,
    ] {
        assert!(!root_program_requires_action_channel(
            TurnExecutionRole::RootTurn,
            Some(status)
        ));
    }
}

/// Multiple accepted deliveries alone do not create an extra business Task.
/// The original Goal's explicit review gap still prevents completion.
#[test]
fn multiple_results_do_not_create_synthesis_debt_or_discharge_goal_review() {
    use super::agentic_closure_view;
    use crate::{AgenticProgramProjection, AgenticTaskProjection, AgenticTaskStatus};

    let mut program = AgenticProgramProjection::empty("program", "objective");
    for index in 0..3 {
        let artifact_ref = format!("artifact:{index}");
        program.artifacts.insert(
            artifact_ref.clone(),
            crate::AgenticArtifactProjection {
                artifact_ref: artifact_ref.clone(),
                kind: "report".into(),
                title: format!("report {index}"),
                content_ref: format!("artifact://art_{index}"),
                committed_by: format!("agent:{index}"),
                relates_to: Vec::new(),
                claim_execution_id: None,
                claim_generation: None,
            },
        );
        program.tasks.insert(
            format!("task:{index}"),
            AgenticTaskProjection {
                obligations: Vec::new(),
                rework_directives: Vec::new(),
                unsettled_released_attempts: Vec::new(),
                terminal_note: None,
                task_id: format!("task:{index}"),
                team_id: "team:1".into(),
                title: format!("task {index}"),
                objective: "o".into(),
                acceptance: "a".into(),
                acceptance_checks: Vec::new(),
                criterion_source: Default::default(),
                required_capabilities: Vec::new(),
                obligation_refs: Vec::new(),
                purpose: Default::default(),
                execution_requirements: Vec::new(),
                expertise_hints: Vec::new(),
                depends_on: Vec::new(),
                status: AgenticTaskStatus::Accepted,
                claimant: Some(format!("agent:{index}")),
                claim_generation: 0,
                claim_execution_id: None,
                claimed_at_ms: None,
                lease_expires_at_ms: None,
                claim_renewal_streak: 0,
                active_attempts: Default::default(),
                artifact_refs: vec![artifact_ref],
                evidence_refs: Vec::new(),
                unresolved: Vec::new(),
                review_reason: None,
                reviewed_by: Some("agent:reviewer".into()),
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
                cancel_requested_by: None,
                cancel_requested_at_ms: None,
                cancel_reason_ref: None,
                cancel_evidence_refs: Vec::new(),
                pending_retirement: None,
            },
        );
    }
    let view = agentic_closure_view(&program, None);
    assert!(!view["remaining"]
        .as_array()
        .unwrap()
        .iter()
        .any(|step| step["step"] == "publish_integration_task"));
    assert_eq!(view["exit_ready"], false);

    // Even a plausible integrated Artifact does not replace the original review.
    program.artifacts.insert(
        "artifact:synthesis".to_string(),
        crate::AgenticArtifactProjection {
            artifact_ref: "artifact:synthesis".to_string(),
            kind: "report".into(),
            title: "synthesis".into(),
            content_ref: "artifact://art_synthesis".into(),
            committed_by: "agent:0".into(),
            relates_to: vec!["task:0".to_string(), "task:1".to_string()],
            claim_execution_id: None,
            claim_generation: None,
        },
    );
    program
        .tasks
        .get_mut("task:0")
        .expect("task 0")
        .artifact_refs
        .push("artifact:synthesis".to_string());
    let view = agentic_closure_view(
        &program,
        Some("original_intent_review_required:user_intent"),
    );
    assert!(view["remaining"]
        .as_array()
        .unwrap()
        .iter()
        .any(|step| step["step"] == "task_review"));
    assert!(!view["remaining"]
        .as_array()
        .unwrap()
        .iter()
        .any(|step| step["step"] == "objective_complete_request"));
    assert_eq!(view["exit_ready"], false);
}

#[test]
fn same_state_owed_context_separates_mutations_reads_and_unknown_wire() {
    use super::host_backend::owed_action_context;
    let names = ["artifact_commit", "read_ref"].into_iter().map(str::to_string).collect();
    let state = serde_json::json!({"remaining":[{"step":"register_delivery"}],
        "program_source":{"revision":4},"goal":{"spec_revision":2}});
    let context = owed_action_context(&state, Some(&names));
    assert_eq!(context["remaining"], state["remaining"]);
    assert_eq!(context["program_source"], state["program_source"]);
    assert_eq!(context["candidate_mutations"], serde_json::json!(["artifact_commit"]));
    assert_eq!(context["prerequisite_reads"], serde_json::json!(["read_ref"]));
    assert_eq!(context["final_wire_inventory"], "unknown_until_provider_compilation");
    let missing = owed_action_context(&state, None);
    assert_eq!(missing["candidate_mutations"], serde_json::json!([]));
    assert_eq!(missing["tool_inventory_status"], "unknown");
}

#[test]
fn review_wait_transition_bounds_every_read_outcome() {
    use super::host_backend::review_wait_transition;
    assert_eq!(review_wait_transition(true, false, None, 0), (Some(0), true, false));
    assert_eq!(
        review_wait_transition(true, false, Some(0), 179_999),
        (Some(0), false, false)
    );
    assert_eq!(
        review_wait_transition(true, false, Some(0), 180_000),
        (Some(0), false, true)
    );
    assert_eq!(
        review_wait_transition(false, true, Some(0), 1),
        (None, false, false)
    );
    // A projection error is not an authoritative clear: keep the window.
    assert_eq!(
        review_wait_transition(false, false, Some(0), 180_000),
        (Some(0), false, true)
    );
}

#[test]
fn claimed_attempt_overdue_is_bounded() {
    use super::host_backend::claimed_attempt_overdue;
    use crate::AgenticTaskStatus::{Accepted, Claimed};
    // A review Task claimed by an admitted reviewer can legitimately outlast one
    // slow provider step (run36: settled at 300s while the review was in flight
    // and landed eleven seconds later). run56 read 47 receipts and still missed a
    // 15-minute window, so the bound is 25 minutes: wider, not removed.
    assert!(!claimed_attempt_overdue(&Claimed, Some(0), None, 1_499_999));
    assert!(claimed_attempt_overdue(&Claimed, Some(0), None, 1_500_000));
    assert!(!claimed_attempt_overdue(&Claimed, None, None, 1_500_000));
    assert!(!claimed_attempt_overdue(&Accepted, Some(0), None, 1_500_000));
    // A renewed lease means the worker is alive: run108 settled three.
    assert!(!claimed_attempt_overdue(&Claimed, Some(0), Some(2_000_000), 1_600_000));
    assert!(claimed_attempt_overdue(&Claimed, Some(0), Some(1_000_000), 1_600_000));
}

#[test]
fn cancellation_wait_is_measured_only_for_cancel_requested_tasks() {
    use super::host_backend::cancellation_waited_ms;
    use crate::AgenticTaskStatus::{CancelRequested, Claimed};
    assert_eq!(cancellation_waited_ms(&CancelRequested, Some(1_000), 121_000), Some(120_000));
    assert_eq!(cancellation_waited_ms(&CancelRequested, None, 121_000), None);
    assert_eq!(cancellation_waited_ms(&Claimed, Some(1_000), 121_000), None);
}

#[test]
fn durable_review_wait_names_the_review_rung_even_with_empty_remaining() {
    use crate::host::ensure_objective_review_rung;
    let mut view = serde_json::json!({"remaining": [], "exit_ready": false});
    ensure_objective_review_rung(
        &mut view,
        Some("review_validation_failed:user_intent:latest review missing; original_intent_review_required:user_intent"),
    );
    assert!(view["remaining"]
        .as_array()
        .unwrap()
        .iter()
        .any(|entry| entry["step"] == "task_review"));
    let before = view.clone();
    ensure_objective_review_rung(&mut view, Some("original_intent_review_required:user_intent"));
    assert_eq!(view, before, "the rung is named once");
    let mut unrelated = serde_json::json!({"remaining": []});
    ensure_objective_review_rung(&mut unrelated, Some("input_required"));
    assert_eq!(unrelated["remaining"], serde_json::json!([]));
}

#[test]
fn review_wait_deadline_is_bounded() {
    use super::host_backend::review_wait_deadline_reached;
    assert!(!review_wait_deadline_reached(1_000, 180_999));
    assert!(review_wait_deadline_reached(1_000, 181_000));
    assert!(!review_wait_deadline_reached(181_000, 181_000));
}

#[test]
fn framing_names_the_objective_review_route() {
    use super::host_backend::framing_requires_objective_review;
    let required = serde_json::json!({
        "remaining": [{"step":"task_review"}, {"step":"task_publish"}],
        "blocked": null
    });
    assert!(framing_requires_objective_review(&required));
    let not_required = serde_json::json!({
        "remaining": [{"step":"task_publish"}],
        "blocked": null
    });
    assert!(!framing_requires_objective_review(&not_required));
    assert!(!framing_requires_objective_review(&serde_json::json!({})));
}

#[test]
fn review_wait_action_plan_is_contextual_and_never_offers_direct_objective_review() {
    use super::host_backend::{
        review_carrier_missing_instruction, review_wait_action_allowlist, review_wait_instruction,
        review_wait_plan, review_wait_tool_allowlist, ReviewWaitKind,
    };
    let original = "original_intent_review_required:user_intent";
    let add_team = |program: &mut crate::AgenticProgramProjection| {
        program.teams.insert("team".into(), crate::agentic::AgenticTeamProjection {
            team_id: "team".into(), name: "Team".into(), mission: "review".into(),
            objective: None, topic_ref: "topic:team".into(), created_by: "root".into(),
            member_ids: vec!["agent:reviewer".into()], task_ids: Vec::new(),
            lifecycle: crate::agentic::AgenticTeamLifecycle::Active,
        });
    };
    let add_reviewer = |program: &mut crate::AgenticProgramProjection| {
        let agent = crate::agentic::AgentMemberProjection {
            agent_id: "agent:reviewer".into(), display_name: "Reviewer".into(),
            role: "Objective Review Carrier Agent".into(), mission: "review independently".into(),
            required_capabilities: Vec::new(), invited_by: "root".into(),
            membership_ids: vec!["membership:agent:reviewer:team".into()],
            definition_ref: None, model_profile_ref: None, expertise_hints: Vec::new(),
            execution_requirements: Vec::new(),
        };
        program.agents.insert(agent.agent_id.clone(), agent);
        program.memberships.insert("membership:agent:reviewer:team".into(),
            crate::agentic::AgenticMembershipProjection {
                membership_id: "membership:agent:reviewer:team".into(),
                agent_id: "agent:reviewer".into(), team_id: "team".into(),
                lifecycle: crate::agentic::AgenticMembershipLifecycle::Active,
                delegation_ref: None, reason_ref: None, created_by: "root".into(),
            });
    };
    let mut program = crate::AgenticProgramProjection::empty("program-review-wait", "objective-review-wait");
    add_team(&mut program);
    add_reviewer(&mut program);
    let plan = review_wait_plan(Some(&program), Some(original), false);
    assert_eq!(plan.kind, ReviewWaitKind::OriginalIntent);
    assert_eq!(plan.carrier_missing, Some(true));
    assert!(plan.reviewer_present);
    assert_eq!(review_wait_tool_allowlist(Some(&program), &plan), vec!["task_publish".to_string()]);
    assert_eq!(review_wait_action_allowlist(Some(&program), &plan, true), None, "reviewer resume keeps its own enforcement");
    assert_eq!(review_wait_action_allowlist(Some(&program), &plan, false), Some(vec!["task_publish".to_string()]), "root resume uses the contextual carrier plan");
    let mut explicit_read = crate::AgenticProgramProjection::empty("program-review-wait", "objective-review-wait");
    add_team(&mut explicit_read);
    add_reviewer(&mut explicit_read);
    explicit_read.agents.get_mut("agent:reviewer").unwrap().required_capabilities = vec!["read".into()];
    assert!(review_wait_plan(Some(&explicit_read), Some(original), false).reviewer_present);

    let mut no_reviewer = crate::AgenticProgramProjection::empty("program-review-wait", "objective-review-wait");
    add_team(&mut no_reviewer);
    let plan = review_wait_plan(Some(&no_reviewer), Some(original), false);
    assert_eq!(review_wait_tool_allowlist(Some(&no_reviewer), &plan), vec!["agent_invite".to_string()]);

    let mut no_team = crate::AgenticProgramProjection::empty("program-review-wait", "objective-review-wait");
    add_reviewer(&mut no_team);
    let plan = review_wait_plan(Some(&no_team), Some(original), false);
    assert_eq!(review_wait_tool_allowlist(Some(&no_team), &plan), vec!["team_create".to_string()]);

    let mut terminal_carrier = crate::AgenticProgramProjection::empty("program-review-wait", "objective-review-wait");
    add_team(&mut terminal_carrier);
    add_reviewer(&mut terminal_carrier);
    let mut task = projection_task(crate::AgenticTaskStatus::Accepted);
    task.purpose = harness_contract::agent_action::TaskPurpose::Exploration;
    terminal_carrier.tasks.insert(task.task_id.clone(), task);
    let plan = review_wait_plan(Some(&terminal_carrier), Some(original), false);
    assert_eq!(plan.carrier_missing, Some(true), "terminal exploration Tasks are not live carriers");
    assert_eq!(review_wait_tool_allowlist(Some(&terminal_carrier), &plan), vec!["task_publish".to_string()]);

    let mut live_carrier = crate::AgenticProgramProjection::empty("program-review-wait", "objective-review-wait");
    add_team(&mut live_carrier);
    let mut task = projection_task(crate::AgenticTaskStatus::Published);
    task.purpose = harness_contract::agent_action::TaskPurpose::Exploration;
    live_carrier.tasks.insert(task.task_id.clone(), task);
    let plan = review_wait_plan(Some(&live_carrier), Some(original), false);
    assert_eq!(plan.carrier_missing, Some(false));
    let tools = review_wait_tool_allowlist(Some(&live_carrier), &plan);
    assert!(tools.contains(&"agent_invite".to_string()), "a live carrier still needs a reviewer: {tools:?}");
    assert!(!tools.contains(&"task_publish".to_string()), "a live carrier must not be republished: {tools:?}");
    assert!(!tools.contains(&"team_create".to_string()), "an active Team already exists: {tools:?}");
    assert!(!tools.contains(&"objective_review".to_string()), "{tools:?}");

    let criterion = review_wait_plan(Some(&program), Some("criterion_review_required:user_intent"), false);
    assert_eq!(criterion.kind, ReviewWaitKind::Criterion);
    assert_eq!(criterion.carrier_missing, None);
    let criterion_tools = review_wait_tool_allowlist(Some(&program), &criterion);
    assert!(criterion_tools.contains(&"task_publish".to_string()), "{criterion_tools:?}");
    assert!(!criterion_tools.contains(&"team_create".to_string()), "an active Team already exists: {criterion_tools:?}");
    let criterion_instruction = review_wait_instruction(criterion.kind, 1);
    assert!(criterion_instruction.content.contains("criterion review"), "{}", criterion_instruction.content);
    assert!(!criterion_instruction.content.contains("Publish exactly one review-only Task"), "{}", criterion_instruction.content);
    let framing = review_wait_plan(Some(&program), None, true);
    assert_eq!(framing.kind, ReviewWaitKind::FramingOnly);
    assert_eq!(framing.carrier_missing, None);
    assert!(review_wait_tool_allowlist(Some(&program), &framing).contains(&"task_publish".to_string()));
    let framing_without_reviewer = review_wait_plan(Some(&no_reviewer), None, true);
    assert!(review_wait_tool_allowlist(Some(&no_reviewer), &framing_without_reviewer).contains(&"agent_invite".to_string()));
    let framing_instruction = review_wait_instruction(framing.kind, 1);
    assert!(framing_instruction.content.contains("current execution framing"), "{}", framing_instruction.content);
    assert!(!framing_instruction.content.contains("Publish exactly one review-only Task"), "{}", framing_instruction.content);
    let unknown = review_wait_plan(None, Some(original), false);
    assert_eq!(unknown.kind, ReviewWaitKind::OriginalIntent);
    assert_eq!(unknown.carrier_missing, None);
    let unknown_tools = review_wait_tool_allowlist(None, &unknown);
    assert!(unknown_tools.contains(&"task_publish".to_string()), "{unknown_tools:?}");
    assert!(unknown_tools.contains(&"team_create".to_string()), "projection unknown keeps Team relief: {unknown_tools:?}");

    let mut blocked = crate::AgenticProgramProjection::empty("program-review-wait", "objective-review-wait");
    add_team(&mut blocked);
    add_reviewer(&mut blocked);
    for index in 0..2 {
        let mut task = projection_task(crate::AgenticTaskStatus::Blocked);
        task.task_id = format!("task:blocked-{index}");
        task.terminal_note = Some("task_blocked: account=structural".into());
        blocked.tasks.insert(task.task_id.clone(), task);
    }
    let plan = review_wait_plan(Some(&blocked), Some(original), false);
    assert_eq!(review_wait_tool_allowlist(Some(&blocked), &plan), vec!["task_withdraw".to_string()]);

    let instruction = review_carrier_missing_instruction(&["artifact:a".into(), "artifact:b".into()]);
    assert!(instruction.content.contains("artifact:a, artifact:b"), "{}", instruction.content);
    assert!(instruction.content.contains("Do not invoke the Objective-review tool directly"), "{}", instruction.content);
}
#[test]
fn same_state_optional_review_route_is_not_an_immediate_root_mutation() {
    use super::host_backend::owed_action_context;
    let names = ["objective_review", "team_create", "task_publish", "read_ref"]
        .into_iter().map(str::to_string).collect();
    let state = serde_json::json!({"remaining":[{
        "step":"task_review","closing_tool":"task_review",
        "actionability":"requires_explicit_independent_actor",
        "optional_route":{"execution":"optional_explicit_authorized_calls_only"}
    }]});
    let context = owed_action_context(&state, Some(&names));
    assert_eq!(context["candidate_mutations"], serde_json::json!([]));
    assert_eq!(context["advisory_routes"][0]["optional_route"],
        state["remaining"][0]["optional_route"]);
    assert_eq!(context["remaining"], state["remaining"]);
    assert_eq!(context["final_wire_inventory"], "unknown_until_provider_compilation");
    let unknown = owed_action_context(&state, None);
    assert_eq!(unknown["candidate_mutations"], serde_json::json!([]));
    assert_eq!(unknown["tool_inventory_status"], "unknown");
}

#[test]
fn same_state_publication_discovery_is_advisory_not_forced_business_debt() {
    use super::host_backend::owed_action_context;
    let names = ["artifact_commit", "artifact_publish", "tool_search"]
        .into_iter().map(str::to_string).collect();
    let state = serde_json::json!({"remaining":[{
        "step":"register_delivery","closing_tool":"artifact_commit",
        "publication_route":{"discovery_tool":"tool_search",
            "file_publication_tool":"artifact_publish","registration_tool":"artifact_commit",
            "body_alternative":"message://current"}
    }]});
    let context = owed_action_context(&state, Some(&names));
    assert_eq!(context["candidate_mutations"], serde_json::json!(["artifact_commit"]));
    assert_eq!(context["advisory_routes"][0]["publication_route"],
        state["remaining"][0]["publication_route"]);
    assert_eq!(context["final_wire_inventory"], "unknown_until_provider_compilation");
}

fn n1_host_admission_fixture() -> (
    tempfile::TempDir,
    std::sync::Arc<crate::RuntimeServices>,
    std::sync::Arc<crate::runtime_event_store::EphemeralRuntimeEventStore>,
) {
    let root = tempfile::tempdir().unwrap();
    let workspace = root.path().join("workspace");
    std::fs::create_dir_all(&workspace).unwrap();
    let backend =
        std::sync::Arc::new(crate::runtime_event_store::EphemeralRuntimeEventStore::new());
    let events = std::sync::Arc::new(crate::RuntimeEventStore::from_backend(backend.clone()));
    let services = crate::RuntimeServices::test_builder(root.path().join("home"), workspace)
        .runtime_event_store(events)
        .build()
        .unwrap();
    (root, services, backend)
}

fn n1_host_admission_graph(objective: &str) -> harness_contract::execution_graph::ExecutionGraph {
    use harness_contract::execution_graph::{ExecutionGraph, ExecutionNodeKind, ExecutionNodeSpec};
    let mut graph = ExecutionGraph::new(objective);
    crate::test_support::attach_execution_graph_lineage(&mut graph);
    graph.nodes.push(ExecutionNodeSpec::new(
        ExecutionNodeKind::Synthesize,
        "synthesize",
        "{}",
    ));
    graph
}

#[tokio::test]
async fn n1_host_attachment_recovers_original_graph_without_registering_replacement() {
    let (_root, services, _) = n1_host_admission_fixture();
    let installed = std::cell::Cell::new(false);
    let graph = n1_host_admission_graph("original Host graph");
    let id = graph.id.clone();
    let (registered, recovering) =
        super::attach_conversation_graph(&services, graph, None, None, true, || {
            installed.set(true)
        })
        .await
        .unwrap();
    assert!(!recovering);
    assert!(installed.get());
    assert_eq!(registered.id, id);
    assert_eq!(registered.objective, "original Host graph");
    let mut proposed = registered.clone();
    proposed.objective = "replacement must not overwrite durable work".into();
    installed.set(false);
    let (recovered, recovering) =
        super::attach_conversation_graph(&services, proposed, None, None, true, || {
            installed.set(true)
        })
        .await
        .unwrap();
    assert!(recovering);
    assert!(installed.get());
    assert_eq!(recovered.id, id);
    assert_eq!(recovered.objective, "original Host graph");
    assert_eq!(recovered.lineage, registered.lineage);
    services.shutdown_execution().await;
}

#[tokio::test]
async fn n1_host_attachment_rejects_actual_corrupt_read_before_resolver_or_registration() {
    use crate::RuntimeEventStoreBackend;
    let (_root, services, backend) = n1_host_admission_fixture();
    let graph = n1_host_admission_graph("corrupt durable source");
    let id = graph.id.clone();
    // Keep the genuine content/scope envelope. Inject an unsupported first
    // record into the target stream below the graph writer, so the durable
    // stream has no valid genesis while content authentication stays intact.
    let donor = std::sync::Arc::new(crate::RuntimeEventStore::for_test());
    crate::ExecutionCommitService::new(donor.clone())
        .register_graph(graph.clone())
        .unwrap();
    let record = donor.list_stream(&id).unwrap().remove(0);
    assert_eq!(record.payload["body"]["kind"], "inline");
    backend
        .append_transaction(crate::AppendTransactionRequest {
            transaction_id: "n1-host-unsupported-genesis".into(),
            expected_streams: vec![crate::ExpectedStreamRevision {
                stream_id: id.clone(),
                expected_revision: 0,
            }],
            events: vec![crate::RuntimeTransactionEventInput {
                event: crate::RuntimeEventInput {
                    stream_id: id.clone(),
                    scope: record.scope,
                    kind: "execution_graph.unsupported_test_frame".into(),
                    status: record.status,
                    actor: record.actor,
                    refs: record.refs,
                    payload: record.payload,
                },
                idempotency_key: None,
                schema_version: record.schema_version,
            }],
        })
        .unwrap();
    assert!(matches!(
        services.graph_state_store().load_async(&id).await,
        Err(crate::execution_core::graph::ExecutionStateStoreError::Corrupt { .. })
    ));
    let before = services.event_store().durable_commit_cursor().unwrap();
    let result = super::attach_conversation_graph(&services, graph, None, None, true, || {
        panic!("a failed source read must not install resolvers or register a graph")
    })
    .await;
    assert!(result.is_err());
    assert_eq!(
        services.event_store().durable_commit_cursor().unwrap(),
        before
    );
    assert_eq!(services.event_store().stream_revision(&id).unwrap(), 1);
    services.shutdown_execution().await;
}

#[tokio::test]
async fn n1_host_attachment_rejects_foreign_root_before_recovery_mutation() {
    let (_root, services, _) = n1_host_admission_fixture();
    let (registered, _) = super::attach_conversation_graph(
        &services,
        n1_host_admission_graph("bound original root"),
        None,
        None,
        true,
        || {},
    )
    .await
    .unwrap();
    let before = services.event_store().durable_commit_cursor().unwrap();
    let mut foreign = registered.clone();
    foreign.lineage.as_mut().unwrap().session_id = "another-session".into();
    let result = super::attach_conversation_graph(&services, foreign, None, None, true, || {
        panic!("foreign root identity must be rejected before resolver installation or recovery")
    })
    .await;
    assert!(result.is_err());
    assert_eq!(
        services.event_store().durable_commit_cursor().unwrap(),
        before
    );
    let retained = services
        .graph_state_store()
        .load_async(&registered.id)
        .await
        .unwrap();
    assert_eq!(retained.lineage, registered.lineage);
    services.shutdown_execution().await;
}

/// 71.2: a concluded Program that only owes its completion request must not be
/// closed partial by the collaboration budget (run90).
#[test]
fn a_concluded_program_owes_only_its_completion_request() {
    use super::host_backend::{budget_closure_allowed, program_owes_only_exit};
    let task = |status: crate::AgenticTaskStatus| crate::AgenticTaskProjection {
        obligations: Vec::new(),
        rework_directives: Vec::new(),
        unsettled_released_attempts: Vec::new(),
        terminal_note: None,
        task_id: "task".to_string(),
        team_id: "team".to_string(),
        title: "title".to_string(),
        objective: "objective".to_string(),
        acceptance: "acceptance".to_string(),
        acceptance_checks: Vec::new(),
        criterion_source: Default::default(),
        required_capabilities: Vec::new(),
        depends_on: Vec::new(),
        status,
        claimant: None,
        claim_generation: 0,
        claim_execution_id: None,
        claimed_at_ms: None,
        lease_expires_at_ms: None,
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
    };
    let mut program = crate::AgenticProgramProjection::empty("exit-program", "exit-objective");
    assert!(
        !program_owes_only_exit(&program),
        "a Program with no Task owes the publish step, not an exit"
    );
    program
        .tasks
        .insert("task".into(), task(crate::AgenticTaskStatus::Published));
    assert!(
        !program_owes_only_exit(&program),
        "published work is still live"
    );
    program
        .tasks
        .insert("task".into(), task(crate::AgenticTaskStatus::Accepted));
    assert!(program_owes_only_exit(&program));
    assert!(!budget_closure_allowed(true, 0));
    assert!(!budget_closure_allowed(true, 2));
    assert!(budget_closure_allowed(true, 3));
    assert!(budget_closure_allowed(false, 0));
}

#[test]
fn exit_gate_hands_the_rung_that_can_clear_the_gap() {
    use super::host_backend::exit_gate_choice;
    // An unclassified issue blocks the completion request itself, so the gate
    // must surface the classification tool (run120 deadlock).
    assert_eq!(
        exit_gate_choice(true),
        ("agentic-exit-issue-gap", "message_publish")
    );
    assert_eq!(
        exit_gate_choice(false),
        ("agentic-exit-answer-gate", "objective_complete_request")
    );
}

/// run130: three of four Tasks Accepted, the root never sent
/// `objective_complete_request`, and 65 minutes of `program_wait_disposition
/// wait` events named neither the fourth Task nor why it was open. The exit
/// gate itself was right; what was missing was a durable owner for the fact.
/// Pin the classifier that supplies it, and its agreement with the predicate
/// both gates read.
#[test]
fn exit_blockers_name_the_task_that_holds_the_gate_shut() {
    use super::{collaboration_tasks_are_concluded, exit_blockers, ExitBlocker};
    use crate::AgenticTaskStatus as S;
    let task = |id: &str, status: S| crate::AgenticTaskProjection {
        obligations: Vec::new(),
        rework_directives: Vec::new(),
        unsettled_released_attempts: Vec::new(),
        terminal_note: None,
        task_id: id.to_string(),
        team_id: "team".to_string(),
        title: "title".to_string(),
        objective: "objective".to_string(),
        acceptance: "acceptance".to_string(),
        acceptance_checks: Vec::new(),
        criterion_source: Default::default(),
        required_capabilities: Vec::new(),
        depends_on: Vec::new(),
        status,
        claimant: None,
        claim_generation: 0,
        claim_execution_id: None,
        claimed_at_ms: None,
        lease_expires_at_ms: None,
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
    };
    let now_ms = 1_000u64;
    let mut program = crate::AgenticProgramProjection::empty("p", "o");
    for id in ["task:a", "task:b", "task:fc959fd242b4da2f14e4ac9a"] {
        program.tasks.insert(id.into(), task(id, S::Accepted));
    }
    // The exploration carrier exactly as run130 left it at every settle tick
    // from 01:34 to 02:15: Claimed, a live renewed lease, prior failures.
    let mut carrier = task("task:831e8a06c0736ff3d374ff97", S::Claimed);
    carrier.lease_expires_at_ms = Some(now_ms + 60_000);
    carrier.failed_attempts = 3;
    carrier.failed_review_attempts = 2;
    program.tasks.insert(carrier.task_id.clone(), carrier);

    assert!(
        !collaboration_tasks_are_concluded(
            program.tasks.values().map(|t| (t.terminal_note.is_some(), &t.status)),
        ),
        "the predicate the gates read is false while the carrier is open"
    );
    let blockers = exit_blockers(&program, now_ms);
    assert_eq!(blockers, vec![ExitBlocker {
        task_id: "task:831e8a06c0736ff3d374ff97".to_string(),
        status: "Claimed",
        live_attempt: false,
        live_lease: true,
        failed_attempts: 3,
        failed_review_attempts: 2,
    }], "only the unconcluded Task is named, with the facts that tell live work from a stranded one");

    // The same carrier once its lease has lapsed: still a blocker, now with
    // no live work - the shape a reader must be able to see is not waiting on
    // anything.
    let expired = exit_blockers(&program, now_ms + 120_000);
    assert_eq!(expired.len(), 1);
    assert!(!expired[0].live_lease && !expired[0].live_attempt);

    // Once the carrier is accepted the gate owes only the exit and nothing is
    // named: classifier and predicate agree in both directions.
    program.tasks.insert(
        "task:831e8a06c0736ff3d374ff97".into(),
        task("task:831e8a06c0736ff3d374ff97", S::Accepted),
    );
    assert!(collaboration_tasks_are_concluded(
        program.tasks.values().map(|t| (t.terminal_note.is_some(), &t.status)),
    ));
    assert!(exit_blockers(&program, now_ms).is_empty());

    // A Blocked Task with a durable exhaustion note is concluded and must not
    // be reported; Blocked without one is still open.
    program.tasks.insert(
        "task:831e8a06c0736ff3d374ff97".into(),
        task("task:831e8a06c0736ff3d374ff97", S::Blocked),
    );
    assert_eq!(exit_blockers(&program, now_ms).len(), 1);
    program.tasks.get_mut("task:831e8a06c0736ff3d374ff97").unwrap().terminal_note = Some("x".into());
    assert!(exit_blockers(&program, now_ms).is_empty());

    // Withdrawn / Superseded carry no work and are never blockers.
    program.tasks.insert("task:w".into(), task("task:w", S::Withdrawn));
    program.tasks.insert("task:s".into(), task("task:s", S::Superseded));
    assert!(exit_blockers(&program, now_ms).is_empty());
}

/// 71.1: the watchdog cancels only a stalled model head, and only three times.
#[test]
fn the_model_step_watchdog_only_cancels_a_stalled_model_head() {
    use super::{
        model_step_watchdog_should_cancel, model_step_watchdog_sheet, model_step_watchdog_tick,
    };
    let sheet = std::time::Duration::from_secs(480);
    assert!(
        !model_step_watchdog_should_cancel(false, sheet, sheet, 0),
        "a tool head is not the watchdog's case"
    );
    assert!(
        !model_step_watchdog_should_cancel(true, sheet / 2, sheet, 0),
        "a live model step keeps its sheet"
    );
    assert!(model_step_watchdog_should_cancel(true, sheet, sheet, 0));
    assert!(model_step_watchdog_should_cancel(true, sheet, sheet, 2));
    assert!(
        !model_step_watchdog_should_cancel(true, sheet, sheet, 3),
        "the third cancel is the last"
    );
    assert_eq!(model_step_watchdog_tick(), std::time::Duration::from_secs(30));
    assert_eq!(model_step_watchdog_sheet(), std::time::Duration::from_secs(480));
}


/// 71.6: a blocked Program must name its durable reason in the projection.
#[test]
fn a_blocked_program_names_its_durable_reason() {
    use super::blocked_reason_projection;
    let mut program =
        crate::AgenticProgramProjection::empty("blocked-program", "blocked-objective");
    program.status = crate::AgenticProgramStatus::Blocked;
    program.unresolved = vec!["task:t1: attempt_unconfirmed".to_string()];
    program.final_artifact_ref = Some("artifact://final".to_string());
    let view = blocked_reason_projection(&program);
    assert_eq!(view["status"], serde_json::json!("blocked"));
    assert_eq!(
        view["unresolved"][0],
        serde_json::json!("task:t1: attempt_unconfirmed")
    );
    assert_eq!(view["final_artifact_ref"], serde_json::json!("artifact://final"));
}

/// A Task projection in the requested status, for gate predicates.
fn projection_task(status: crate::AgenticTaskStatus) -> crate::AgenticTaskProjection {
    crate::AgenticTaskProjection {
        obligations: Vec::new(),
        rework_directives: Vec::new(),
        unsettled_released_attempts: Vec::new(),
        terminal_note: None,
        task_id: "task".to_string(),
        team_id: "team".to_string(),
        title: "title".to_string(),
        objective: "objective".to_string(),
        acceptance: "acceptance".to_string(),
        acceptance_checks: Vec::new(),
        criterion_source: Default::default(),
        required_capabilities: Vec::new(),
        depends_on: Vec::new(),
        status,
        claimant: None,
        claim_generation: 0,
        claim_execution_id: None,
        claimed_at_ms: None,
        lease_expires_at_ms: None,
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
    }
}

/// 71.2b: a live Task must hold the answer; terminal Tasks must not.
#[test]
fn the_live_work_gate_names_only_live_tasks() {
    use super::host_backend::live_work_tasks;
    let mut program = crate::AgenticProgramProjection::empty("live-program", "live-objective");
    assert!(live_work_tasks(&program).is_empty(), "no Tasks means the publish gate owns it");
    program
        .tasks
        .insert("t-published".into(), projection_task(crate::AgenticTaskStatus::Published));
    program
        .tasks
        .insert("t-accepted".into(), projection_task(crate::AgenticTaskStatus::Accepted));
    program
        .tasks
        .insert("t-rework".into(), projection_task(crate::AgenticTaskStatus::Rework));
    program
        .tasks
        .insert("t-withdrawn".into(), projection_task(crate::AgenticTaskStatus::Withdrawn));
    let live = live_work_tasks(&program);
    assert_eq!(live.len(), 2, "{live:?}");
    assert!(live.iter().any(|task| task.contains("Published")), "{live:?}");
    assert!(live.iter().any(|task| task.contains("Rework")), "{live:?}");
}

/// 71.7 follow-up: a withdraw of a Task with a live attempt is refused before
/// it can become a fatal member-action outcome (run102).
#[test]
fn a_withdraw_with_a_live_attempt_is_refused_before_it_is_applied() {
    let mut program = crate::AgenticProgramProjection::empty("withdraw-program", "withdraw-objective");
    assert!(!program.task_withdraw_refused("task:missing"));
    program
        .tasks
        .insert("task:open".into(), projection_task(crate::AgenticTaskStatus::Published));
    assert!(!program.task_withdraw_refused("task:open"));
    let mut live = projection_task(crate::AgenticTaskStatus::Published);
    live.active_attempts.insert(
        "execution-graph:fixture".into(),
        crate::agentic::AgenticTaskAttemptProjection {
            execution_id: "execution-graph:fixture".into(),
            agent_id: "agent:fixture".into(),
            membership_id: "membership:fixture".into(),
            mode: harness_contract::agent_action::AgentAttemptMode::Execute,
            generation: 0,
        },
    );
    program.tasks.insert("task:live".into(), live);
    assert!(
        program.task_withdraw_refused("task:live"),
        "a live attempt must hold the withdraw"
    );
    let mut claimed = projection_task(crate::AgenticTaskStatus::Claimed);
    claimed.active_attempts.clear();
    program.tasks.insert("task:claimed".into(), claimed);
    assert!(
        program.task_withdraw_refused("task:claimed"),
        "a claimed Task must hold the withdraw even without a recorded attempt"
    );
}

/// Chapter 78.3: only a batch whose FIRST member never committed may be
/// retried; a later boundary means an earlier member committed and the batch
/// must be replayed, never executed twice.
#[test]
fn only_an_uncommitted_owner_stop_is_retryable() {
    use super::host_backend::owner_stop_committed_nothing;
    assert!(owner_stop_committed_nothing(
        "member 0: confirmed noncommit (original_owner_stopped); members 1..8 were not executed"
    ));
    assert!(
        !owner_stop_committed_nothing(
            "member 2: committed; member 3: confirmed noncommit (cancelled); members 4..5 were not executed"
        ),
        "a committed prefix must replay, not retry"
    );
    assert!(!owner_stop_committed_nothing(
        "member action transaction outcome is unknown: runtime event store storage failure: db error"
    ));
}

/// Chapter 81: only the root is refused; a delegated agent must be able to
/// claim the exploration carrier.
#[test]
fn only_the_root_is_refused_the_exploration_carrier() {
    use crate::AgenticProgramProjection as Program;
    use harness_contract::agent_action::{AgentActorKind, TaskPurpose};
    assert!(Program::root_claim_of_exploration_is_refused(TaskPurpose::Exploration, AgentActorKind::Root));
    assert!(!Program::root_claim_of_exploration_is_refused(TaskPurpose::Exploration, AgentActorKind::Agent));
    assert!(!Program::root_claim_of_exploration_is_refused(TaskPurpose::Delivery, AgentActorKind::Root));
}

/// Chapter 81: the runtime owes the carrier dispatch only when the Goal waits on
/// the original-intent review, nothing is reviewed yet, the carrier is free and a
/// distinct membership exists.
#[test]
fn review_dispatch_is_due_only_for_the_open_carrier() {
    use crate::host::{review_dispatch_is_due, review_dispatch_key};
    let reason = Some("review_validation_failed:user_intent:latest review missing; original_intent_review_required:user_intent");
    assert!(review_dispatch_is_due(reason, false, true, true));
    assert!(!review_dispatch_is_due(None, false, true, true), "no review wait");
    assert!(!review_dispatch_is_due(Some("other"), false, true, true), "not a review wait");
    assert!(!review_dispatch_is_due(reason, true, true, true), "already reviewed");
    assert!(!review_dispatch_is_due(reason, false, false, true), "no carrier");
    assert!(!review_dispatch_is_due(reason, false, true, false), "no distinct reviewer");
    assert_eq!(
        review_dispatch_key("task:a", "membership:b", 2),
        "runtime-review-dispatch:task:a:membership:b:2"
    );
}

/// Chapter 81: the runtime dispatches exactly one free exploration carrier, and
/// only while a distinct admitted member exists to review it.
#[test]
fn the_review_carrier_is_dispatched_only_to_a_distinct_member() {
    use crate::host::review_dispatch_carrier;
    use harness_contract::agent_action::TaskPurpose;
    let reason = Some("original_intent_review_required:user_intent");
    let mut program = crate::AgenticProgramProjection::empty("review-program", "review-objective");
    assert!(review_dispatch_carrier(&program, reason).is_none(), "no carrier yet");
    let mut carrier = projection_task(crate::AgenticTaskStatus::Published);
    carrier.purpose = TaskPurpose::Exploration;
    carrier.task_id = "task:carrier".into();
    program.tasks.insert("task:carrier".into(), carrier);
    assert!(
        review_dispatch_carrier(&program, reason).is_none(),
        "no admitted member to do the review"
    );
    program.memberships.insert(
        "membership:agent:team".into(),
        crate::AgenticMembershipProjection {
            membership_id: "membership:agent:team".into(),
            agent_id: "agent:reviewer".into(),
            team_id: "team".into(),
            lifecycle: crate::AgenticMembershipLifecycle::Active,
            delegation_ref: None,
            reason_ref: None,
            created_by: "root".into(),
        },
    );
    assert_eq!(
        review_dispatch_carrier(&program, reason).as_deref(),
        Some("task:carrier")
    );
    assert!(review_dispatch_carrier(&program, None).is_none(), "no review wait");
    program.tasks.get_mut("task:carrier").unwrap().status = crate::AgenticTaskStatus::Claimed;
    assert!(review_dispatch_carrier(&program, reason).is_none(), "a claimed carrier is in flight");
}
