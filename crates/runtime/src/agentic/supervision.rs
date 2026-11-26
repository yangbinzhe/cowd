use harness_contract::agent_action::{AgentActionEnvelope, ObjectiveCompleteRequestInput};
use std::collections::BTreeSet;

use super::program::{
    AgenticCompletionRequestProjection, AgenticProgramProjection, AgenticProgramStatus,
    AgenticTaskStatus,
};
use super::AgentActionService;

pub(crate) fn completion_gap(
    projection: &AgenticProgramProjection,
    input: &ObjectiveCompleteRequestInput,
) -> Option<String> {
    completion_gap_with_context(projection, input, None)
}

pub(crate) fn completion_gap_with_context(
    projection: &AgenticProgramProjection,
    input: &ObjectiveCompleteRequestInput,
    completion: Option<&super::review_evidence::CompletionAdmissionContext>,
) -> Option<String> {
    if completion.is_some_and(|context| !context.matches_request(projection, input)) {
        return Some("completion_context_request_mismatch".into());
    }
    let excluded = |task: &str| completion.is_some_and(|context| context.excludes_task(task));
    if projection.teams.len() < usize::from(projection.required_team_count) {
        return Some(format!(
            "required_teams_missing:expected={},actual={}",
            projection.required_team_count,
            projection.teams.len()
        ));
    }
    if projection
        .tasks
        .values()
        .any(|task| !excluded(&task.task_id) && !task.active_attempts.is_empty())
    {
        return Some("execution_cleanup_pending".into());
    }
    let primary_artifact = input
        .result_refs
        .iter()
        .find(|reference| projection.artifacts.contains_key(*reference));
    if !input.unresolved.is_empty() {
        return Some("completion_has_unresolved_items".to_string());
    }
    // Accepted work keeps its source disclosures. The root must classify
    // them with durable reasons rather than silently dropping or redoing them.
    if let Some(gap) = super::issues::completion_gap(projection) {
        return Some(gap);
    }
    let incomplete = projection
        .tasks
        .values()
        .filter(|task| {
            !excluded(&task.task_id)
                && !task.status.is_retired()
                && task.status != AgenticTaskStatus::Accepted
        })
        .map(|task| task.task_id.clone())
        .collect::<Vec<_>>();
    if !incomplete.is_empty() {
        return Some(format!("tasks_not_accepted:{}", incomplete.join(",")));
    }
    let contributing_teams = projection
        .tasks
        .values()
        .filter(|task| task.status == AgenticTaskStatus::Accepted)
        .map(|task| &task.team_id)
        .collect::<BTreeSet<_>>();
    if contributing_teams.len() < usize::from(projection.required_team_count) {
        return Some(format!(
            "required_team_contributions_missing:expected={},actual={}",
            projection.required_team_count,
            contributing_teams.len()
        ));
    }
    // A result may be a durable tool effect or structured content. The Goal
    // owner separately requires its current original-objective review; no
    // synthetic final report Artifact is required for these result kinds.
    if input.result_refs.iter().any(|reference| {
        !projection.artifacts.contains_key(reference)
            && !reference.starts_with("tool://")
            && !reference.starts_with("artifact://")
            && crate::execution_core::graph::executors::parse_graph_approval_id(reference).is_none()
    }) {
        return Some("completion_result_reference_not_supported".into());
    }
    if primary_artifact.is_some() {
        let integrated = input
            .result_refs
            .iter()
            .flat_map(|reference| {
                projection
                    .artifacts
                    .values()
                    .filter(move |artifact| {
                        artifact.artifact_ref == *reference || artifact.content_ref == *reference
                    })
                    .flat_map(|artifact| {
                        integrated_accepted_tasks(projection, &artifact.artifact_ref)
                    })
            })
            .collect::<BTreeSet<_>>();
        let contributing = integrated
            .iter()
            .filter_map(|task| projection.tasks.get(task))
            .map(|task| &task.team_id)
            .collect::<BTreeSet<_>>();
        let uncovered_teams = if contributing.len() >= usize::from(projection.required_team_count) {
            vec![]
        } else {
            projection
                .teams
                .keys()
                .filter(|team| !contributing.contains(team))
                .cloned()
                .collect::<Vec<_>>()
        };
        if !uncovered_teams.is_empty() {
            return Some(format!(
                "result_artifact_does_not_integrate_required_teams:{}",
                uncovered_teams.join(",")
            ));
        }
    }
    let unverified = projection
        .tasks
        .values()
        .filter(|task| {
            !excluded(&task.task_id)
                && !task.status.is_retired()
                && (task.claimant.is_none()
                    || task.reviewed_by.is_none()
                    || task.claimant.as_deref() == task.reviewed_by.as_deref())
        })
        .map(|task| task.task_id.clone())
        .collect::<Vec<_>>();
    if !unverified.is_empty() {
        return Some(format!(
            "tasks_without_independent_execution_and_review:{}",
            unverified.join(",")
        ));
    }
    let evidence = input
        .evidence_refs
        .iter()
        .chain(
            projection
                .tasks
                .values()
                .flat_map(|task| task.evidence_refs.iter()),
        )
        .collect::<Vec<_>>();
    if !projection.tasks.is_empty() && evidence.is_empty() {
        return Some("completion_has_no_evidence".to_string());
    }
    None
}

/// Return conservative Artifact integration candidates, not completion authority.
///
/// This is deliberately derived from Runtime projections rather than model
/// labels: every non-retired Task must be accepted, and a candidate
/// Artifact must belong to an accepted Task whose real dependency lineage
/// reaches the user-required number of contributing Teams.  The root model still chooses the
/// synthesis Team, author, Task semantics, evidence and final presentation;
/// the kernel merely exposes whether a requested terminal is mechanically
/// admissible.
pub(crate) fn completion_ready_result_artifact_refs(
    projection: &AgenticProgramProjection,
) -> Vec<String> {
    if projection.teams.len() < usize::from(projection.required_team_count)
        || projection.tasks.is_empty()
        || projection
            .tasks
            .values()
            .any(|task| !task.status.is_retired() && task.status != AgenticTaskStatus::Accepted)
    {
        return Vec::new();
    }

    projection
        .artifacts
        .keys()
        .filter(|artifact_ref| {
            projection.tasks.values().any(|task| {
                task.status == AgenticTaskStatus::Accepted
                    && task.artifact_refs.contains(*artifact_ref)
            }) && uncovered_delivery_teams(projection, artifact_ref).is_empty()
        })
        .cloned()
        .collect()
}

fn uncovered_delivery_teams(
    projection: &AgenticProgramProjection,
    final_artifact_ref: &str,
) -> Vec<String> {
    let integrated_tasks = integrated_accepted_tasks(projection, final_artifact_ref);
    let contributing = integrated_tasks
        .iter()
        .filter_map(|id| projection.tasks.get(id))
        .map(|task| &task.team_id)
        .collect::<BTreeSet<_>>();
    if contributing.len() >= usize::from(projection.required_team_count) {
        return Vec::new();
    }
    projection
        .teams
        .values()
        .filter(|team| {
            !team
                .task_ids
                .iter()
                .any(|task_id| integrated_tasks.contains(task_id))
        })
        .map(|team| team.team_id.clone())
        .collect()
}

/// Resolve the accepted Task lineage represented by a final artifact.
///
/// Models should express synthesis as an ordinary Task dependency graph. The
/// supervisor starts only from accepted Tasks that actually submitted the
/// final Artifact, then follows accepted `depends_on` edges transitively.
/// A dependency may have been durably superseded; in that case the walk follows
/// its same-Team replacement lineage and counts only accepted successors.
/// `Artifact.relates_to` is useful semantic metadata but is model-authored, so
/// it can never prove cross-Team integration by itself.
fn integrated_accepted_tasks(
    projection: &AgenticProgramProjection,
    final_artifact_ref: &str,
) -> BTreeSet<String> {
    let mut integrated = BTreeSet::new();
    let mut visited = BTreeSet::new();
    let mut pending = projection
        .tasks
        .values()
        .filter(|task| {
            task.status == AgenticTaskStatus::Accepted
                && task
                    .artifact_refs
                    .iter()
                    .any(|artifact_ref| artifact_ref == final_artifact_ref)
        })
        .map(|task| task.task_id.clone())
        .collect::<Vec<_>>();

    while let Some(task_ref) = pending.pop() {
        if !visited.insert(task_ref.clone()) {
            continue;
        }
        let Some(task) = projection.tasks.get(&task_ref) else {
            continue;
        };
        match task.status {
            AgenticTaskStatus::Accepted => {
                integrated.insert(task.task_id.clone());
                pending.extend(task.depends_on.iter().cloned());
            }
            AgenticTaskStatus::Superseded => {
                pending.extend(task.replacement_task_refs.iter().cloned());
            }
            _ => {}
        }
    }

    integrated
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::agentic::program::{AgenticArtifactProjection, AgenticTaskProjection};

    fn accepted_task(
        task_id: &str,
        team_id: &str,
        depends_on: Vec<&str>,
        artifact_refs: Vec<&str>,
    ) -> AgenticTaskProjection {
        AgenticTaskProjection {
            obligations: Vec::new(),
            rework_directives: Vec::new(),
            unsettled_released_attempts: Vec::new(),
            terminal_note: None,
            task_id: task_id.to_string(),
            team_id: team_id.to_string(),
            title: task_id.to_string(),
            objective: task_id.to_string(),
            acceptance: "reviewed".to_string(),
            acceptance_checks: Vec::new(),
            criterion_source: Default::default(),
            required_capabilities: Vec::new(),
            depends_on: depends_on.into_iter().map(str::to_string).collect(),
            status: AgenticTaskStatus::Accepted,
            claimant: Some("agent:author".to_string()),
            claim_generation: 1,
            claim_execution_id: Some("graph:author".to_string()),
            claimed_at_ms: Some(1),
            lease_expires_at_ms: Some(2),
            claim_renewal_streak: 0,
            active_attempts: Default::default(),
            artifact_refs: artifact_refs.into_iter().map(str::to_string).collect(),
            evidence_refs: vec!["evidence:review".to_string()],
            unresolved: Vec::new(),
            review_reason: Some("accepted".to_string()),
            reviewed_by: Some("agent:reviewer".to_string()),
            failed_attempts: 0,
            review_generation: 1,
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

    #[test]
    fn completion_without_trusted_context_keeps_retiring_and_required_attempts_visible() {
        let mut projection = AgenticProgramProjection::empty("program", "objective");
        projection.tasks.insert(
            "required".into(),
            accepted_task("required", "team", vec![], vec![]),
        );
        let mut optional = accepted_task("optional", "team", vec![], vec![]);
        optional.status = AgenticTaskStatus::CancelRequested;
        optional.pending_retirement = Some(super::super::program::AgenticTaskRetirement::Withdrawn);
        optional.active_attempts.insert(
            "physical".into(),
            super::super::program::AgenticTaskAttemptProjection {
                execution_id: "physical".into(),
                agent_id: "agent:author".into(),
                membership_id: "membership".into(),
                mode: harness_contract::agent_action::AgentAttemptMode::Execute,
                generation: 0,
            },
        );
        projection.tasks.insert("optional".into(), optional);
        let request = ObjectiveCompleteRequestInput {
            blocked: false,
            blocked_reason: None,
            human_review_required: false,
            recommended_next_actions: vec![],
            result_refs: vec!["tool://result".into()],
            evidence_refs: vec!["tool://evidence".into()],
            unresolved: vec![],
        };
        assert_eq!(
            completion_gap(&projection, &request),
            Some("execution_cleanup_pending".into())
        );
        assert_eq!(
            completion_gap(&projection, &request),
            completion_gap_with_context(&projection, &request, None)
        );
        projection
            .tasks
            .get_mut("optional")
            .unwrap()
            .active_attempts
            .clear();
        assert_eq!(
            completion_gap(&projection, &request),
            Some("tasks_not_accepted:optional".into())
        );
        projection.tasks.get_mut("optional").unwrap().status = AgenticTaskStatus::Withdrawn;
        assert_eq!(completion_gap(&projection, &request), None);
        projection
            .tasks
            .get_mut("required")
            .unwrap()
            .active_attempts
            .insert(
                "required-physical".into(),
                super::super::program::AgenticTaskAttemptProjection {
                    execution_id: "required-physical".into(),
                    agent_id: "agent:author".into(),
                    membership_id: "membership".into(),
                    mode: harness_contract::agent_action::AgentAttemptMode::Execute,
                    generation: 0,
                },
            );
        assert_eq!(
            completion_gap(&projection, &request),
            Some("execution_cleanup_pending".into())
        );
    }

    #[test]
    fn final_artifact_inherits_team_coverage_from_task_dependency_dag() {
        let mut projection = AgenticProgramProjection::empty("program", "objective");
        projection.tasks.insert(
            "task:research".to_string(),
            accepted_task(
                "task:research",
                "team:research",
                Vec::new(),
                vec!["artifact:research"],
            ),
        );
        projection.tasks.insert(
            "task:experiment".to_string(),
            accepted_task(
                "task:experiment",
                "team:experiment",
                Vec::new(),
                vec!["artifact:experiment"],
            ),
        );
        projection.tasks.insert(
            "task:synthesis".to_string(),
            accepted_task(
                "task:synthesis",
                "team:integration",
                vec!["task:research", "task:experiment"],
                vec!["artifact:final"],
            ),
        );
        projection.artifacts.insert(
            "artifact:final".to_string(),
            AgenticArtifactProjection {
                artifact_ref: "artifact:final".to_string(),
                content_ref: "workspace://report.html".to_string(),
                kind: "final-report".to_string(),
                title: "Final report".to_string(),
                relates_to: vec!["task:synthesis".to_string()],
                committed_by: "agent:author".to_string(),
                claim_execution_id: None,
                claim_generation: None,
            },
        );

        assert_eq!(
            integrated_accepted_tasks(&projection, "artifact:final"),
            BTreeSet::from([
                "task:experiment".to_string(),
                "task:research".to_string(),
                "task:synthesis".to_string(),
            ])
        );
    }

    #[test]
    fn completion_ready_artifacts_require_a_real_multi_team_synthesis_lineage() {
        let mut projection = AgenticProgramProjection::empty("program", "objective");
        projection.required_team_count = 2;
        for (team_id, task_id) in [
            ("team:research", "task:research"),
            ("team:analysis", "task:analysis"),
        ] {
            projection.teams.insert(
                team_id.to_string(),
                crate::agentic::program::AgenticTeamProjection {
                    team_id: team_id.to_string(),
                    name: team_id.to_string(),
                    mission: team_id.to_string(),
                    objective: Some(team_id.to_string()),
                    topic_ref: format!("topic:{team_id}"),
                    created_by: "root".to_string(),
                    member_ids: vec![format!("agent:{team_id}")],
                    task_ids: vec![task_id.to_string()],
                    lifecycle: Default::default(),
                },
            );
        }
        projection.tasks.insert(
            "task:research".to_string(),
            accepted_task(
                "task:research",
                "team:research",
                Vec::new(),
                vec!["artifact:research"],
            ),
        );
        projection.tasks.insert(
            "task:analysis".to_string(),
            accepted_task(
                "task:analysis",
                "team:analysis",
                Vec::new(),
                vec!["artifact:analysis"],
            ),
        );
        for artifact_ref in ["artifact:research", "artifact:analysis"] {
            projection.artifacts.insert(
                artifact_ref.to_string(),
                AgenticArtifactProjection {
                    artifact_ref: artifact_ref.to_string(),
                    content_ref: format!("workspace://{artifact_ref}.md"),
                    kind: "delivery".to_string(),
                    title: artifact_ref.to_string(),
                    relates_to: Vec::new(),
                    committed_by: "agent:author".to_string(),
                    claim_execution_id: None,
                    claim_generation: None,
                },
            );
        }

        assert!(completion_ready_result_artifact_refs(&projection).is_empty());

        projection.teams.insert(
            "team:integration".to_string(),
            crate::agentic::program::AgenticTeamProjection {
                team_id: "team:integration".to_string(),
                name: "Integration".to_string(),
                mission: "Integrate accepted work".to_string(),
                objective: Some("Integrate accepted work".to_string()),
                topic_ref: "topic:integration".to_string(),
                created_by: "root".to_string(),
                member_ids: vec!["agent:integration".to_string()],
                task_ids: vec!["task:synthesis".to_string()],
                lifecycle: Default::default(),
            },
        );
        projection.tasks.insert(
            "task:synthesis".to_string(),
            accepted_task(
                "task:synthesis",
                "team:integration",
                vec!["task:research", "task:analysis"],
                vec!["artifact:final"],
            ),
        );
        projection.artifacts.insert(
            "artifact:final".to_string(),
            AgenticArtifactProjection {
                artifact_ref: "artifact:final".to_string(),
                content_ref: "workspace://final.md".to_string(),
                kind: "final-report".to_string(),
                title: "Final report".to_string(),
                relates_to: Vec::new(),
                committed_by: "agent:integration".to_string(),
                claim_execution_id: None,
                claim_generation: None,
            },
        );

        assert_eq!(
            completion_ready_result_artifact_refs(&projection),
            vec!["artifact:final".to_string()]
        );
    }

    #[test]
    fn safely_withdrawn_exploration_does_not_require_a_synthetic_report() {
        let mut projection = AgenticProgramProjection::empty("program", "objective");
        let mut exploration = accepted_task("optional", "research", vec![], vec![]);
        exploration.status = AgenticTaskStatus::Withdrawn;
        exploration.claimant = None;
        exploration.reviewed_by = None;
        projection.tasks.insert("optional".into(), exploration);
        let request = ObjectiveCompleteRequestInput {
            blocked: false,
            blocked_reason: None,
            human_review_required: false,
            recommended_next_actions: Vec::new(),
            result_refs: vec!["tool://actual-effect".into()],
            evidence_refs: vec!["tool://effect-verification".into()],
            unresolved: vec![],
        };
        assert_eq!(completion_gap(&projection, &request), None);
        projection.tasks.get_mut("optional").unwrap().status = AgenticTaskStatus::Submitted;
        assert_eq!(
            completion_gap(&projection, &request),
            Some("tasks_not_accepted:optional".into())
        );
    }

    #[test]
    fn completion_cannot_bypass_task_review_with_an_unregistered_result_ref() {
        let mut projection = AgenticProgramProjection::empty("program", "objective");
        projection.tasks.insert(
            "task:delivery".to_string(),
            accepted_task("task:delivery", "team:delivery", Vec::new(), Vec::new()),
        );

        assert_eq!(
            completion_gap(
                &projection,
                &ObjectiveCompleteRequestInput {
                    blocked: false,
                    blocked_reason: None,
                    human_review_required: false,
                    recommended_next_actions: Vec::new(),
                    result_refs: vec!["workspace://unregistered.md".to_string()],
                    evidence_refs: vec!["tool://verified".to_string()],
                    unresolved: Vec::new(),
                },
            ),
            Some("completion_result_reference_not_supported".to_string())
        );
    }

    #[test]
    fn unaccepted_dependency_cannot_supply_transitive_team_coverage() {
        let mut projection = AgenticProgramProjection::empty("program", "objective");
        let mut unaccepted = accepted_task(
            "task:unaccepted",
            "team:research",
            vec!["task:hidden"],
            vec!["artifact:research"],
        );
        unaccepted.status = AgenticTaskStatus::Submitted;
        projection
            .tasks
            .insert("task:unaccepted".to_string(), unaccepted);
        projection.tasks.insert(
            "task:hidden".to_string(),
            accepted_task(
                "task:hidden",
                "team:hidden",
                Vec::new(),
                vec!["artifact:hidden"],
            ),
        );
        projection.tasks.insert(
            "task:synthesis".to_string(),
            accepted_task(
                "task:synthesis",
                "team:integration",
                vec!["task:unaccepted"],
                vec!["artifact:final"],
            ),
        );
        projection.artifacts.insert(
            "artifact:final".to_string(),
            AgenticArtifactProjection {
                artifact_ref: "artifact:final".to_string(),
                content_ref: "workspace://report.html".to_string(),
                kind: "final-report".to_string(),
                title: "Final report".to_string(),
                relates_to: vec!["task:synthesis".to_string()],
                committed_by: "agent:author".to_string(),
                claim_execution_id: None,
                claim_generation: None,
            },
        );

        assert_eq!(
            integrated_accepted_tasks(&projection, "artifact:final"),
            BTreeSet::from(["task:synthesis".to_string()])
        );
    }

    #[test]
    fn superseded_dependency_contributes_coverage_through_accepted_replacement() {
        let mut projection = AgenticProgramProjection::empty("program", "objective");
        projection.required_team_count = 2;
        projection.teams.insert(
            "team:research".to_string(),
            crate::agentic::program::AgenticTeamProjection {
                team_id: "team:research".to_string(),
                name: "Research".to_string(),
                mission: "Research".to_string(),
                objective: Some("Research".to_string()),
                topic_ref: "topic:research".to_string(),
                created_by: "root".to_string(),
                member_ids: vec!["agent:research".to_string()],
                task_ids: vec!["task:source".to_string(), "task:replacement".to_string()],
                lifecycle: Default::default(),
            },
        );
        projection.teams.insert(
            "team:integration".to_string(),
            crate::agentic::program::AgenticTeamProjection {
                team_id: "team:integration".to_string(),
                name: "Integration".to_string(),
                mission: "Integration".to_string(),
                objective: Some("Integration".to_string()),
                topic_ref: "topic:integration".to_string(),
                created_by: "root".to_string(),
                member_ids: vec!["agent:integration".to_string()],
                task_ids: vec!["task:synthesis".to_string()],
                lifecycle: Default::default(),
            },
        );
        let mut superseded = accepted_task("task:source", "team:research", Vec::new(), Vec::new());
        superseded.status = AgenticTaskStatus::Superseded;
        superseded.claimant = None;
        superseded.reviewed_by = None;
        superseded.replacement_task_refs = vec!["task:replacement".to_string()];
        projection
            .tasks
            .insert("task:source".to_string(), superseded);
        projection.tasks.insert(
            "task:replacement".to_string(),
            accepted_task(
                "task:replacement",
                "team:research",
                Vec::new(),
                vec!["artifact:research"],
            ),
        );
        projection.tasks.insert(
            "task:synthesis".to_string(),
            accepted_task(
                "task:synthesis",
                "team:integration",
                vec!["task:source"],
                vec!["artifact:final"],
            ),
        );
        projection.artifacts.insert(
            "artifact:final".to_string(),
            AgenticArtifactProjection {
                artifact_ref: "artifact:final".to_string(),
                content_ref: "workspace://report.html".to_string(),
                kind: "final-report".to_string(),
                title: "Final report".to_string(),
                relates_to: Vec::new(),
                committed_by: "agent:integration".to_string(),
                claim_execution_id: None,
                claim_generation: None,
            },
        );
        let request = ObjectiveCompleteRequestInput {
            blocked: false,
            blocked_reason: None,
            human_review_required: false,
            recommended_next_actions: Vec::new(),
            result_refs: vec!["artifact:final".to_string()],
            evidence_refs: vec!["tool://verified".to_string()],
            unresolved: Vec::new(),
        };

        assert_eq!(completion_gap(&projection, &request), None);
        assert_eq!(
            integrated_accepted_tasks(&projection, "artifact:final"),
            BTreeSet::from(["task:replacement".to_string(), "task:synthesis".to_string(),])
        );
    }

    #[test]
    fn superseded_replacement_cycle_cannot_hang_or_forge_coverage() {
        let mut projection = AgenticProgramProjection::empty("program", "objective");
        projection.required_team_count = 2;
        projection.teams.insert(
            "team:a".to_string(),
            crate::agentic::program::AgenticTeamProjection {
                team_id: "team:a".to_string(),
                name: "A".to_string(),
                mission: "A".to_string(),
                objective: Some("A".to_string()),
                topic_ref: "topic:a".to_string(),
                created_by: "root".to_string(),
                member_ids: vec!["agent:a".to_string()],
                task_ids: vec![
                    "task:first".to_string(),
                    "task:second".to_string(),
                    "task:other".to_string(),
                ],
                lifecycle: Default::default(),
            },
        );
        projection.teams.insert(
            "team:integration".to_string(),
            crate::agentic::program::AgenticTeamProjection {
                team_id: "team:integration".to_string(),
                name: "Integration".to_string(),
                mission: "Integration".to_string(),
                objective: Some("Integration".to_string()),
                topic_ref: "topic:integration".to_string(),
                created_by: "root".to_string(),
                member_ids: vec!["agent:integration".to_string()],
                task_ids: vec!["task:synthesis".to_string()],
                lifecycle: Default::default(),
            },
        );
        let mut first = accepted_task("task:first", "team:a", Vec::new(), Vec::new());
        first.status = AgenticTaskStatus::Superseded;
        first.replacement_task_refs = vec!["task:second".to_string()];
        let mut second = accepted_task("task:second", "team:a", Vec::new(), Vec::new());
        second.status = AgenticTaskStatus::Superseded;
        second.replacement_task_refs = vec!["task:first".to_string()];
        projection.tasks.insert("task:first".to_string(), first);
        projection.tasks.insert("task:second".to_string(), second);
        projection.tasks.insert(
            "task:other".to_string(),
            accepted_task("task:other", "team:a", Vec::new(), vec!["artifact:other"]),
        );
        projection.tasks.insert(
            "task:synthesis".to_string(),
            accepted_task(
                "task:synthesis",
                "team:integration",
                vec!["task:first"],
                vec!["artifact:final"],
            ),
        );
        projection.artifacts.insert(
            "artifact:final".to_string(),
            AgenticArtifactProjection {
                artifact_ref: "artifact:final".to_string(),
                content_ref: "workspace://report.html".to_string(),
                kind: "final-report".to_string(),
                title: "Final report".to_string(),
                relates_to: Vec::new(),
                committed_by: "agent:integration".to_string(),
                claim_execution_id: None,
                claim_generation: None,
            },
        );

        assert_eq!(
            integrated_accepted_tasks(&projection, "artifact:final"),
            BTreeSet::from(["task:synthesis".to_string()])
        );
        assert_eq!(
            completion_gap(
                &projection,
                &ObjectiveCompleteRequestInput {
                    blocked: false,
                    blocked_reason: None,
                    human_review_required: false,
                    recommended_next_actions: Vec::new(),
                    result_refs: vec!["artifact:final".to_string()],
                    evidence_refs: vec!["tool://verified".to_string()],
                    unresolved: Vec::new(),
                },
            ),
            Some("result_artifact_does_not_integrate_required_teams:team:a".to_string())
        );
    }

    #[test]
    fn model_authored_artifact_relations_cannot_forge_team_coverage() {
        let mut projection = AgenticProgramProjection::empty("program", "objective");
        projection.tasks.insert(
            "task:unrelated".to_string(),
            accepted_task(
                "task:unrelated",
                "team:unrelated",
                Vec::new(),
                vec!["artifact:unrelated"],
            ),
        );
        projection.tasks.insert(
            "task:synthesis".to_string(),
            accepted_task(
                "task:synthesis",
                "team:integration",
                Vec::new(),
                vec!["artifact:final"],
            ),
        );
        projection.artifacts.insert(
            "artifact:final".to_string(),
            AgenticArtifactProjection {
                artifact_ref: "artifact:final".to_string(),
                content_ref: "workspace://report.html".to_string(),
                kind: "final-report".to_string(),
                title: "Final report".to_string(),
                relates_to: vec!["task:unrelated".to_string()],
                committed_by: "agent:author".to_string(),
                claim_execution_id: None,
                claim_generation: None,
            },
        );

        assert_eq!(
            integrated_accepted_tasks(&projection, "artifact:final"),
            BTreeSet::from(["task:synthesis".to_string()]),
            "model-authored artifact metadata must not substitute for a real Task dependency"
        );
    }
}

pub(crate) fn apply_completion_request(
    projection: &mut AgenticProgramProjection,
    envelope: &AgentActionEnvelope,
    input: &ObjectiveCompleteRequestInput,
    revision: u64,
) {
    projection.status = AgenticProgramStatus::CompletionRequested;
    let primary_artifact_ref = input
        .result_refs
        .iter()
        .find(|reference| projection.artifacts.contains_key(*reference))
        .cloned();
    projection
        .final_artifact_ref
        .clone_from(&primary_artifact_ref);
    projection.unresolved.clone_from(&input.unresolved);
    projection.completion_request = Some(AgenticCompletionRequestProjection {
        action_id: envelope.action_id.clone(),
        requested_by: envelope.actor.actor_id.clone(),
        program_revision: revision,
        result_refs: input.result_refs.clone(),
        primary_artifact_ref,
        evidence_refs: input.evidence_refs.clone(),
        unresolved: input.unresolved.clone(),
    });
}

/// Reduce a model-authored completion request into the one authoritative
/// Objective terminal. Program is only a consumer of the resulting GoalStore
/// verdict; it cannot promote itself from request fields.
pub(crate) fn reconcile_completion_request(
    services: &crate::RuntimeServices,
    actions: &AgentActionService,
    supervisor: &crate::execution_core::goal::ObjectiveSupervisor,
    program_id: &str,
) -> Result<Option<AgenticProgramProjection>, String> {
    let projection = actions
        .project(program_id)
        .map_err(|error| error.to_string())?;
    if actions.recovery_session_is_excluded(&projection.session_id) {
        return Ok(None);
    }
    if projection.status == AgenticProgramStatus::Verified {
        if actions.authenticated_existing_request_conclusion(&projection)
            .map_err(|error| error.to_string())?
        { return Ok(Some(projection)); }
        return Err("verified Program lacks an authenticated original conclusion".into());
    }
    if projection.status != AgenticProgramStatus::CompletionRequested {
        if projection.objective_verdict.is_some() && projection.completion_request.is_none() {
            if actions.authenticated_existing_nonrequest_conclusion(&projection)
                .map_err(|error| error.to_string())?
            { return Ok(Some(projection)); }
            return Err("non-request conclusion winner requires original trigger authentication".into());
        }
        if projection.objective_verdict.is_none() {
            if let Some(action_id) = supervisor.goal_store().exhausted_completion_rejection(&projection)? {
                let prepared = supervisor.goal_store().prepare_rejected_program_conclusion(&projection, &action_id)?;
                return services.commit_owned_program_conclusion(&projection, prepared).map(Some).map_err(|error| error.to_string());
            }
        }
        return Ok(None);
    }
    let root_execution_id = projection
        .root_execution_id
        .as_deref()
        .ok_or_else(|| "completion request has no root execution binding".to_string())?;
    let goal_id = format!("goal:{root_execution_id}");
    if let Some(goal) = supervisor.goal_store().get(&goal_id)? {
        if goal.terminal.is_some() {
            if actions.authenticated_existing_request_conclusion(&projection)
                .map_err(|error| error.to_string())? {
                return actions.project(program_id).map(Some).map_err(|error| error.to_string());
            }
            return Err("terminal Goal lacks an authenticated same-request Program conclusion".into());
        }
    }

    let original_request = projection.completion_request.clone()
        .ok_or_else(|| "completion request disappeared before reconciliation".to_string())?;
    let mut current = projection;
    for attempt in 0..3 {
        let prepared = match supervisor.goal_store().prepare_program_conclusion(&current) {
            Ok(prepared) => prepared,
            Err(error) if attempt < 2 && retryable_conclusion_source_change(&error) => {
                let refreshed = actions.project(program_id).map_err(|error| error.to_string())?;
                if refreshed.completion_request.as_ref() != Some(&original_request) {
                    if actions.authenticated_existing_request_conclusion(&current).map_err(|error| error.to_string())? {
                        return Ok(Some(refreshed));
                    }
                    return Err("completion request changed during source retry".into());
                }
                current = refreshed;
                continue;
            }
            Err(error) => return Err(error),
        };
        match services.commit_owned_program_conclusion(&current, prepared) {
            Ok(result) => return Ok(Some(result)),
            Err(crate::AgentActionServiceError::Store(crate::RuntimeEventStoreError::StaleRevision { .. })) if attempt < 2 => {
                let refreshed = actions.project(program_id).map_err(|error| error.to_string())?;
                if refreshed.completion_request.as_ref() != Some(&original_request) {
                    if actions.authenticated_existing_request_conclusion(&current).map_err(|error| error.to_string())? {
                        return Ok(Some(refreshed));
                    }
                    return Err("completion request changed during transaction retry".into());
                }
                current = refreshed;
            }
            Err(error) => return Err(error.to_string()),
        }
    }
    Err("completion source retry budget exhausted".into())
}

// These are the proof reader's explicit source-race diagnostics. Keep the
// list narrow: policy, storage, identity and malformed-evidence errors are
// not instructions to retry or to accept a conclusion.
fn retryable_conclusion_source_change(reason: &str) -> bool {
    matches!(reason,
        "proof source changed while paging; retry current inputs"
        | "proof source changed at final page boundary; retry current inputs"
        | "proof Program source changed; retry current inputs"
        | "proof physical lineage changed during discovery; retry current inputs")
        || reason.starts_with("proof Program source changed; retry current inputs; advanced=")
        || reason.starts_with("proof source changed during validation; retry current inputs; source=")
}

/// A Runtime-owned observation may close an exhausted Program without
/// manufacturing an ObjectiveCompleteRequest. Goal and Program still commit
/// through the same conclusion transaction.
pub(crate) fn reconcile_runtime_stall(
    services: &crate::RuntimeServices,
    actions: &AgentActionService,
    supervisor: &crate::execution_core::goal::ObjectiveSupervisor,
    program_id: &str,
    trigger: &harness_contract::goal::RuntimeObservation,
) -> Result<AgenticProgramProjection, String> {
    let projection = actions.project(program_id).map_err(|error| error.to_string())?;
    if projection.objective_verdict.is_some() {
        if actions.authenticated_existing_trigger_conclusion(
            &projection, super::action_service::NonRequestConclusionTrigger::Runtime(trigger),
        ).map_err(|error| error.to_string())? {
            return Ok(projection);
        }
        return Err("runtime conclusion winner requires original transaction authentication".into());
    }
    let prepared = supervisor.goal_store().prepare_runtime_program_conclusion(&projection, trigger)?;
    services.commit_owned_program_conclusion(&projection, prepared).map_err(|error| error.to_string())
}
