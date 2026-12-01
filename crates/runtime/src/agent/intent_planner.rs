//! Lightweight intent and dependency planning for tool execution.

use harness_contract::strategy::{understand, StrategyInput, TaskDomain, TaskUnderstanding};
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TaskIntent {
    Review,
    Bugfix,
    Frontend,
    Backend,
    Docs,
    Release,
    Test,
    Explore,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct IntentPlan {
    pub intent: TaskIntent,
    pub recommended_tools: Vec<String>,
    pub reason: String,
}

#[must_use]
pub fn classify_intent(prompt: &str) -> IntentPlan {
    let understanding = understand(&StrategyInput::from_prompt(prompt));
    classify_understanding(&understanding)
}

#[must_use]
pub fn classify_understanding(understanding: &TaskUnderstanding) -> IntentPlan {
    let intent = intent_from_domain(understanding.domain);
    let recommended_tools = recommended_tools_for(intent);
    let reason = reason_for(intent, understanding);

    IntentPlan {
        intent,
        recommended_tools,
        reason,
    }
}

fn intent_from_domain(domain: TaskDomain) -> TaskIntent {
    match domain {
        TaskDomain::Review => TaskIntent::Review,
        TaskDomain::Bugfix => TaskIntent::Bugfix,
        TaskDomain::Frontend => TaskIntent::Frontend,
        TaskDomain::Backend | TaskDomain::Architecture => TaskIntent::Backend,
        TaskDomain::Docs | TaskDomain::Research => TaskIntent::Docs,
        TaskDomain::Release => TaskIntent::Release,
        TaskDomain::Test => TaskIntent::Test,
        TaskDomain::Explore => TaskIntent::Explore,
    }
}

fn recommended_tools_for(intent: TaskIntent) -> Vec<String> {
    let tools = match intent {
        TaskIntent::Review => vec!["workspace_snapshot", "grep_search", "tool_orchestrate"],
        TaskIntent::Bugfix => vec!["grep_search", "tool_orchestrate", "tool_orchestrate"],
        TaskIntent::Frontend => vec!["workspace_snapshot", "tool_orchestrate", "tool_orchestrate"],
        TaskIntent::Backend => vec!["workspace_snapshot", "grep_search", "tool_orchestrate"],
        TaskIntent::Docs => vec!["tool_orchestrate", "tool_orchestrate"],
        TaskIntent::Release => vec!["workspace_snapshot", "tool_orchestrate"],
        TaskIntent::Test => Vec::new(),
        TaskIntent::Explore => vec!["workspace_snapshot", "grep_search", "tool_orchestrate"],
    };
    tools.into_iter().map(str::to_string).collect()
}

fn reason_for(intent: TaskIntent, understanding: &TaskUnderstanding) -> String {
    let base = match intent {
        TaskIntent::Review => {
            "review tasks need workspace status, changed files, and targeted reads"
        }
        TaskIntent::Bugfix => "bugfix tasks need symbol search, callers, and failing test context",
        TaskIntent::Frontend => "frontend tasks need component, style, and route context",
        TaskIntent::Backend => "backend tasks need runtime/module search and source context",
        TaskIntent::Docs => "documentation tasks need related document discovery and batch reads",
        TaskIntent::Release => "release tasks need status, tests, build, and release-gate context",
        TaskIntent::Test => {
            "verification intent does not prescribe tools or repository inspection; choose evidence for the user's actual outcome. Software test discovery and execution remain available when relevant, subject to the current tool schema and authorization"
        }
        TaskIntent::Explore => "exploration starts with workspace snapshot and fanout search/read",
    };
    format!(
        "{base}; task_complexity={:?}; risk={:?}",
        understanding.complexity, understanding.risk
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn classifies_review_and_bugfix_intents() {
        assert_eq!(
            classify_intent("please review this PR").intent,
            TaskIntent::Review
        );
        assert_eq!(classify_intent("修复这个失败").intent, TaskIntent::Bugfix);
    }

    #[test]
    fn verification_understanding_does_not_prescribe_engineering_tools() {
        let mut understanding = understand(&StrategyInput::from_prompt("verify an outcome"));
        understanding.domain = TaskDomain::Test;
        let plan = classify_understanding(&understanding);
        assert_eq!(plan.intent, TaskIntent::Test);
        assert!(plan.recommended_tools.is_empty());
        assert!(plan
            .reason
            .contains("does not prescribe tools or repository inspection"));
        assert!(plan
            .reason
            .contains("Software test discovery and execution remain available when relevant"));
        assert!(!plan.reason.contains("test tasks need test targets"));
        assert!(plan.reason.contains("task_complexity="));
        assert!(plan.reason.contains("risk="));
        let serialized = serde_json::to_value(&plan).expect("intent projection");
        assert_eq!(serialized["recommended_tools"], serde_json::json!([]));
    }

    #[test]
    fn evidence_caller_preserves_optional_tools_for_file_and_software_verification() {
        for prompt in [
            "验证 result.txt 的实际字节和末尾换行",
            "run cargo test for the parser",
        ] {
            let mut understanding = understand(&StrategyInput::from_prompt(prompt));
            understanding.domain = TaskDomain::Test;
            let plan =
                crate::evidence_planner::plan_evidence_with_understanding(prompt, &understanding);
            assert_eq!(plan.intent, TaskIntent::Test);
            assert!(plan.recommended_calls.is_empty());
            let rendered = crate::evidence_planner::evidence_plan_prompt(&plan);
            assert!(rendered.contains("does not prescribe tools or repository inspection"));
            assert!(!rendered.contains("test tasks need test targets"));
            assert!(!rendered.contains("`workspace_snapshot` with"));
        }
        let specs = tools::mvp_tool_specs();
        assert!(specs.iter().any(|spec| spec.name == "bash"));
        assert!(specs.iter().any(|spec| spec.name == "glob_search"));
        assert!(specs.iter().any(|spec| spec.name == "grep_search"));
    }

    #[test]
    fn exposes_task_understanding_without_running_a_second_strategy_router() {
        let understanding = understand(&StrategyInput::from_prompt(
            "全面规划 runtime gateway service 的架构演进",
        ));

        assert_eq!(understanding.domain, TaskDomain::Architecture);
        assert!(matches!(
            understanding.complexity,
            harness_contract::core::TaskComplexity::Complex
                | harness_contract::core::TaskComplexity::Strategic
        ));
    }
}
