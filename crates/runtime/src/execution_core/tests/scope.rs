//! Deterministic regression coverage for the run126 governed-scope rejection.
//!
//! `tool_orchestrate` is a built-in workspace orchestrator. A program that names
//! a Runtime-owned read tool (`read_ref`, `state_inspect`, `evidence_retrieve`)
//! can never dispatch: the child executor only runs built-in tools. Before this
//! regression fix the composite effect degraded to `Unknown`, so the governed
//! planner rejected the call as `invalid normalized scope unknown` - an opaque
//! invariant violation for a registered descriptor. The program must instead
//! keep the tool's concrete read-only floor and be refused by name, with the
//! correct spelling: separate parallel tool calls in the same turn.

#[test]
fn run126_orchestrate_runtime_reads_normalize_concretely_and_are_refused_by_name() {
    use crate::governed_tool_plan::GovernedToolCompiler;

    let workspace = tempfile::tempdir().expect("workspace");
    let lease = tools::ToolHost::builtin("run126-scope-fixture", workspace.path()).pin_snapshot();

    // The exact tool_orchestrate program from run126: one batch step with five
    // artifact reads through read_ref.
    let program = serde_json::json!({
        "return": "$reads",
        "steps": [{
            "id": "reads",
            "op": "batch",
            "on_error": "collect",
            "calls": [
                {"tool": "read_ref", "input": {"reference": "artifact://art_8832cc22994040b98941601dec73ff24"}},
                {"tool": "read_ref", "input": {"reference": "artifact://art_002afc08a650442084b648c2e9d9f8ec"}},
                {"tool": "read_ref", "input": {"reference": "artifact://art_4082dbad7c2b43dfa03bc7f0e1f4e831"}},
                {"tool": "read_ref", "input": {"reference": "artifact://art_688f31e5f866475cbb21181ef78015f8"}},
                {"tool": "read_ref", "input": {"reference": "artifact://art_4dd5e9b8fcc140b088cc1231ed306f17"}}
            ]
        }]
    });

    // 1) The described effect is no longer an Unknown registered descriptor:
    //    its normalized scope is concrete (the tool's own read-only floor).
    let effect = lease.describe_effect("tool_orchestrate", &program);
    assert_ne!(
        effect.effect_kind,
        harness_contract::tool::ToolEffectKind::Unknown,
        "a program naming Runtime reads must not describe an unknown effect"
    );
    let scope = crate::governed_tool_plan::resource_scope_from_effect(&effect);
    assert!(
        !scope.unknown,
        "run126's orchestrate program must not normalize to `unknown`: {scope:?}"
    );

    // 2) The program is still refused, now naming the Runtime tool and the
    //    correct spelling: separate parallel calls, not the orchestrator.
    let error = lease
        .validate_input("tool_orchestrate", &program)
        .expect_err("Runtime read tools are not dispatchable inside tool_orchestrate");
    let reason = error.to_string();
    assert!(reason.contains("read_ref"), "{reason}");
    assert!(
        reason.contains("separate parallel tool calls in the same turn"),
        "{reason}"
    );

    // 3) The whole run126 batch shape (eight state_inspect siblings plus this
    //    orchestrate call) compiles without a scope invariant violation.
    let mut requests = (0..8)
        .map(|index| crate::tool_dispatch::ToolRequest {
            tool_use_id: format!("call-state-inspect-{index}"),
            tool_name: "state_inspect".to_string(),
            input: serde_json::json!({"entry_ref": format!("issue:{index}")}).to_string(),
            depends_on: Vec::new(),
        })
        .collect::<Vec<_>>();
    requests.push(crate::tool_dispatch::ToolRequest {
        tool_use_id: "call-3aeeef14-40d9-45fe-9bfd-35c6c9a82ceb".to_string(),
        tool_name: "tool_orchestrate".to_string(),
        input: program.to_string(),
        depends_on: Vec::new(),
    });
    let plan = GovernedToolCompiler
        .compile(workspace.path(), &requests, |name, input| {
            let effect = if name == "tool_orchestrate" {
                lease.describe_effect(name, input)
            } else {
                crate::governed_tool_plan::fixture_effect(name, input)
            };
            Some((effect, 1, "run126-scope-fixture".to_string()))
        })
        .expect("run126's batch must not be rejected as an unknown scope");
    assert_eq!(plan.tasks.len(), 9);
    let orchestrate = plan
        .tasks
        .iter()
        .find(|task| task.tool_name == "tool_orchestrate")
        .expect("orchestrate task");
    assert!(!orchestrate.resource_scope.unknown);
}
