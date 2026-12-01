use std::{
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc,
    },
    time::Instant,
};

use harness_contract::core::ExecutionPattern;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

use crate::{
    evaluate_agentic_program_closure, evaluate_complex_harness_scenarios,
    evaluate_evolution_closure, evaluate_knowledge_fabric_context_governance,
    evaluate_next_gen_harness_closure, evaluate_reality_context_scenarios, evaluate_report_gate,
    harness_capability_coverage_report,
    real_provider_runner::run_deep_real_provider_review,
    report::{
        HarnessEvalLevel, HarnessEvalRunRecord, HarnessEvalRunStatus, HarnessEvalUsageSummary,
        ToolCallDetail, ToolCallSummary,
    },
    report_store::{empty_usage, merge_usage, now_ms, HarnessEvalReportStore},
    run_live_gateway_scenarios, stable_ai_scenario_matrix, E2eScenarioKind,
    NextGenHarnessEvalInput, RealToolScenarioReport, RealToolScenarioResult, ScenarioCheck,
    ScenarioObservation, ScenarioSpec, ScenarioSuite, StableAiHealthReport,
};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HarnessEvalRunnerOptions {
    pub level: HarnessEvalLevel,
    pub provider: Option<String>,
    pub budget: Option<String>,
    pub allow_real_model: bool,
}

impl Default for HarnessEvalRunnerOptions {
    fn default() -> Self {
        Self {
            level: HarnessEvalLevel::Quick,
            provider: None,
            budget: Some("low".to_string()),
            allow_real_model: false,
        }
    }
}

#[derive(Clone, Default)]
pub struct HarnessEvalRunControl {
    pub run_id: Option<String>,
    pub cancel_requested: Option<Arc<AtomicBool>>,
}

impl HarnessEvalRunControl {
    #[must_use]
    pub fn with_run_id(run_id: impl Into<String>) -> Self {
        Self {
            run_id: Some(run_id.into()),
            cancel_requested: None,
        }
    }

    #[must_use]
    pub fn with_cancel(mut self, cancel_requested: Arc<AtomicBool>) -> Self {
        self.cancel_requested = Some(cancel_requested);
        self
    }

    #[must_use]
    pub fn is_cancel_requested(&self) -> bool {
        self.cancel_requested
            .as_ref()
            .is_some_and(|flag| flag.load(Ordering::SeqCst))
    }
}

/// A launcher-owned intermediate disposition. It is never deserialized from a report.
#[derive(Debug, PartialEq, Eq)]
pub enum CliEvalDisposition {
    Finished,
    PendingOuterCleanup,
}

pub fn run_eval_cli(
    store: &HarnessEvalReportStore,
    options: HarnessEvalRunnerOptions,
) -> Result<(HarnessEvalRunRecord, CliEvalDisposition), String> {
    run_eval_owned(store, options, HarnessEvalRunControl::default())
}

struct EvalDraft {
    report: Value,
    stable_ai: StableAiHealthReport,
    u5_host: Option<crate::live_scenario_runner::U5Host>,
    #[cfg(test)]
    completion_test: Option<CompletionTest>,
}

fn selected_u5_strategy() -> bool {
    #[cfg(test)]
    if TEST_F_DRAFT.with(|slot| slot.borrow().is_some()) {
        return true;
    }
    matches!(
        std::env::var("COWD_EVAL_LIVE_SCENARIOS").ok().as_deref(),
        Some("live_u5_shared_session_fairness" | "live_u5_active_cancel_isolation")
    )
}

fn produce_u5_report(
    options: &HarnessEvalRunnerOptions,
    run_id: &str,
    requested: u128,
) -> Result<EvalDraft, String> {
    #[cfg(test)]
    if let Some(mut draft) = TEST_F_DRAFT.with(|slot| slot.borrow_mut().take()) {
        draft.report["run_id"] = json!(run_id);
        if let Some(test) = &draft.completion_test {
            let observed = HarnessEvalReportStore::new(&test.report_root)
                .get_run(run_id)
                .expect("original lifecycle reader")
                .expect("Running before strategy execution");
            assert_eq!(observed.status, "running");
            assert_eq!(observed.run_id, run_id);
        }
        if let Some(flag) = draft
            .completion_test
            .as_ref()
            .and_then(|t| t.cancel_after_execute.as_ref())
        {
            flag.store(true, Ordering::SeqCst);
        }
        return Ok(draft);
    }
    let host = crate::live_scenario_runner::U5Host::inherited()?;
    let details = run_live_gateway_scenarios(&options);
    let scenario = std::env::var("COWD_EVAL_LIVE_SCENARIOS").map_err(|e| e.to_string())?;
    let cancellation = scenario == "live_u5_active_cancel_isolation";
    let leaves = details
        .pointer("/scenarios/0/sessions")
        .and_then(Value::as_array);
    let usage = leaves.and_then(|leaves| {
        if cancellation {
            crate::report::u5_cancel_stage_usage(leaves)
        } else {
            crate::report::u5_stage_usage(leaves)
        }
        .ok()
    });
    let calls = usage.as_ref().and_then(|u| u["physical_calls"].as_u64());
    let tools = leaves.and_then(|l| {
        l.iter().try_fold(0u64, |sum, v| {
            sum.checked_add(v["metrics"]["tool_calls"].as_u64()?)
        })
    });
    let mut trace_usage = usage.clone().unwrap_or(Value::Null);
    if let Some(object) = trace_usage.as_object_mut() {
        object.insert("usage_source".into(), json!("live_gateway_canonical_usage"));
    }
    let report = json!({"kind":"harness_eval.u5_internal","level":"deep","authorized_real_model":true,
        "run_id":run_id,"u5_host":host.binding(),"u5_usage":usage,
        "provider":options.provider,"budget":options.budget,
        "live_gateway_scenarios":live_gateway_scenario_summary(&details),"live_gateway_scenario_details":details,
        "scenarios":[{"capability":scenario,"status":"pending_outer_cleanup"}],
        "execution_trace":{"started_at_ms":requested,"total_elapsed_ms":now_ms().saturating_sub(requested),
            "provider_rounds":calls,"tool_calls":tools,"total_usage":trace_usage}});
    Ok(EvalDraft {
        report,
        stable_ai: stable_ai_report_for(options),
        u5_host: Some(host),
        #[cfg(test)]
        completion_test: None,
    })
}

fn revalidate_u5(draft: &EvalDraft) -> Result<(), String> {
    #[cfg(test)]
    if let Some(test) = &draft.completion_test {
        if let Some(flag) = &test.cancel_on_validate {
            flag.store(true, Ordering::SeqCst);
        }
        return if test.revalidate_fail {
            Err("test original host revalidation refused".into())
        } else {
            Ok(())
        };
    }
    let host = draft.u5_host.as_ref().ok_or("U5 original host missing")?;
    let current = crate::live_scenario_runner::U5Host::inherited()?;
    if current.binding() != host.binding() {
        return Err("U5 host changed after run".into());
    }
    Ok(())
}

// A local handoff file guard, not a new lifecycle/receipt authority. Only fully
// written bytes become visible at the original final path; failed publication
// or final record write removes only the exact file this call created.
struct PendingReceipt {
    path: std::path::PathBuf,
    dev: u64,
    ino: u64,
    keep: bool,
}
impl PendingReceipt {
    fn own(path: std::path::PathBuf) -> Result<Self, String> {
        use std::os::unix::fs::MetadataExt;
        let m = std::fs::symlink_metadata(&path).map_err(|e| e.to_string())?;
        Ok(Self {
            path,
            dev: m.dev(),
            ino: m.ino(),
            keep: false,
        })
    }
}
impl Drop for PendingReceipt {
    fn drop(&mut self) {
        use std::os::unix::fs::MetadataExt;
        if !self.keep
            && std::fs::symlink_metadata(&self.path)
                .is_ok_and(|m| m.is_file() && (m.dev(), m.ino()) == (self.dev, self.ino))
        {
            let _ = std::fs::remove_file(&self.path);
        }
    }
}

fn publish_u5_receipt(
    draft: &EvalDraft,
    run_id: &str,
    report_path: &str,
) -> Result<PendingReceipt, String> {
    use sha2::{Digest, Sha256};
    use std::{io::Write, os::unix::fs::OpenOptionsExt};
    let host = draft.u5_host.as_ref().ok_or("U5 original host missing")?;
    let final_path = std::path::PathBuf::from(std::env::var("XDG_RUNTIME_DIR").unwrap_or_default())
        .join("u5-inner-receipt.json");
    #[cfg(test)]
    let final_path = draft
        .completion_test
        .as_ref()
        .map_or(final_path, |t| t.path.clone());
    let parent = final_path
        .parent()
        .ok_or("U5 private receipt parent missing")?;
    let staged = parent.join(format!(".u5-inner-{}.staged", uuid::Uuid::new_v4()));
    let mut file = std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(&staged)
        .map_err(|e| e.to_string())?;
    let stage_guard = PendingReceipt::own(staged.clone())?;
    let bytes = std::fs::read(report_path).map_err(|e| e.to_string())?;
    let scenario = draft
        .report
        .pointer("/live_gateway_scenarios/selected_scenario_ids/0")
        .and_then(Value::as_str)
        .filter(|id| {
            matches!(
                *id,
                "live_u5_shared_session_fairness" | "live_u5_active_cancel_isolation"
            )
        })
        .ok_or("U5 exact scenario missing from original report")?;
    let receipt = json!({"schema_version":1,"disposition":"pending_outer_cleanup","run_id":run_id,
        "owner":host.binding(),"report_path":report_path,"report_sha256":format!("{:x}",Sha256::digest(&bytes)),
        "scenario":scenario,"usage":draft.report["u5_usage"]});
    file.write_all(
        serde_json::to_string(&receipt)
            .map_err(|e| e.to_string())?
            .as_bytes(),
    )
    .map_err(|e| e.to_string())?;
    #[cfg(test)]
    if draft
        .completion_test
        .as_ref()
        .is_some_and(|t| t.fail_after_write)
    {
        return Err("test receipt write/sync failed after bytes".into());
    }
    #[cfg(test)]
    if let Some(flag) = draft
        .completion_test
        .as_ref()
        .and_then(|t| t.cancel_during_receipt.as_ref())
    {
        flag.store(true, Ordering::SeqCst);
    }
    file.sync_all().map_err(|e| e.to_string())?;
    std::fs::hard_link(&staged, &final_path).map_err(|e| e.to_string())?;
    let final_guard = PendingReceipt {
        path: final_path,
        dev: stage_guard.dev,
        ino: stage_guard.ino,
        keep: false,
    };
    drop(stage_guard);
    Ok(final_guard)
}

fn finish_eval_owned(
    store: &HarnessEvalReportStore,
    options: &HarnessEvalRunnerOptions,
    control: &HarnessEvalRunControl,
    run_id: String,
    requested: u128,
    mut draft: EvalDraft,
) -> Result<(HarnessEvalRunRecord, CliEvalDisposition), String> {
    let is_u5 = draft.u5_host.is_some();
    let mut completion_error = None;
    if is_u5 {
        if control.is_cancel_requested() {
            draft.report["u5_lifecycle_aborted"] = json!("cancelled_after_execution");
        } else if evaluate_report_gate(&draft.report).status == "pending_outer_cleanup" {
            if let Err(error) = revalidate_u5(&draft) {
                draft.report["u5_lifecycle_aborted"] = json!("host_revalidation_failed");
                completion_error = Some(error);
            }
        }
        if control.is_cancel_requested() {
            draft.report["u5_lifecycle_aborted"] = json!("cancelled_before_report_write");
        }
    }
    let gate = evaluate_report_gate(&draft.report);
    draft.report["report_gate"] = serde_json::to_value(&gate).map_err(|e| e.to_string())?;
    draft.report["status"] = json!(gate.status);
    if is_u5 && gate.status == "failed" {
        draft.report["scenarios"][0]["status"] = json!("failed");
    }
    let summary =
        store.write_report(options.level.as_str(), &mut draft.report, &draft.stable_ai)?;
    let pending = is_u5
        && gate.status == "pending_outer_cleanup"
        && summary.status == "pending_outer_cleanup";
    let mut receipt = None;
    if pending && !control.is_cancel_requested() {
        match publish_u5_receipt(&draft, &run_id, &summary.report_path) {
            Ok(guard) => receipt = Some(guard),
            Err(error) => completion_error = Some(error),
        }
    }
    // The original atomic cancellation token is sampled again after all work
    // and publication, before deciding the one final durable run record.
    let cancelled = control.is_cancel_requested();
    let status = if cancelled {
        HarnessEvalRunStatus::Cancelled
    } else if completion_error.is_some() {
        HarnessEvalRunStatus::Failed
    } else if pending && receipt.is_some() {
        HarnessEvalRunStatus::Gated
    } else if summary.status == "passed" {
        HarnessEvalRunStatus::Completed
    } else {
        HarnessEvalRunStatus::Failed
    };
    let accepted_pending = status == HarnessEvalRunStatus::Gated && pending && receipt.is_some();
    let mut record = completed_record(run_id, &summary, status, options, requested, cancelled);
    if let Some(error) = completion_error {
        record.message = format!("U5 completion refused: {error}; original report retained");
    } else if accepted_pending {
        record.message = "U5 internal stage pending original host shutdown; not accepted".into();
    }
    store.upsert_run(&record)?;
    if accepted_pending {
        receipt
            .as_mut()
            .expect("validated owned pending receipt")
            .keep = true;
        Ok((record, CliEvalDisposition::PendingOuterCleanup))
    } else {
        Ok((record, CliEvalDisposition::Finished))
    }
}

pub fn run_eval(
    store: &HarnessEvalReportStore,
    options: HarnessEvalRunnerOptions,
) -> Result<HarnessEvalRunRecord, String> {
    run_eval_controlled(store, options, HarnessEvalRunControl::default())
}

/// The record a run writes before any work.
///
/// Without it a killed run leaves nothing: the record was written only at the end,
/// so a run terminated by a signal is indistinguishable from a run that produced no
/// result. One paid run had 9297 durable events and 62 refusals and left no run
/// directory, no report, no `runs.jsonl` entry and no error line - the only way to
/// tell that it had been killed at all was that every normal exit path in `main`
/// prints something and nothing was printed. `Running` already exists as a status
/// and the gateway path already writes it at request time; the library runner did not.
fn running_record(
    options: &HarnessEvalRunnerOptions,
    run_id: &str,
    requested_at_ms: u128,
) -> HarnessEvalRunRecord {
    HarnessEvalRunRecord {
        run_id: run_id.to_string(),
        level: options.level.as_str().to_string(),
        status: HarnessEvalRunStatus::Running.as_str().to_string(),
        requested_at_ms,
        finished_at_ms: None,
        authorized_real_model: options.allow_real_model,
        provider: options.provider.clone(),
        budget: options.budget.clone(),
        report_id: None,
        report_path: None,
        result_package_dir: None,
        total_elapsed_ms: None,
        provider_rounds: 0,
        tool_calls: 0,
        total_tokens: None,
        scenario_count: 0,
        message: "harness eval started; no report written yet".to_string(),
    }
}

pub fn run_eval_controlled(
    store: &HarnessEvalReportStore,
    options: HarnessEvalRunnerOptions,
    control: HarnessEvalRunControl,
) -> Result<HarnessEvalRunRecord, String> {
    run_eval_owned(store, options, control).map(|(record, _)| record)
}

fn run_eval_owned(
    store: &HarnessEvalReportStore,
    options: HarnessEvalRunnerOptions,
    control: HarnessEvalRunControl,
) -> Result<(HarnessEvalRunRecord, CliEvalDisposition), String> {
    let requested_at_ms = now_ms();
    let run_id = control.run_id.clone().unwrap_or_else(|| {
        format!(
            "harness-eval-{}-{}",
            options.level.as_str(),
            uuid::Uuid::new_v4()
        )
    });
    store.upsert_run(&running_record(&options, &run_id, requested_at_ms))?;
    if (options.level == HarnessEvalLevel::Deep && !options.allow_real_model)
        || (selected_u5_strategy()
            && (options.level != HarnessEvalLevel::Deep || !options.allow_real_model))
    {
        let record = HarnessEvalRunRecord {
            run_id,
            level: options.level.as_str().to_string(),
            status: HarnessEvalRunStatus::Gated.as_str().to_string(),
            requested_at_ms,
            finished_at_ms: Some(now_ms()),
            authorized_real_model: false,
            provider: options.provider,
            budget: options.budget,
            report_id: None,
            report_path: None,
            result_package_dir: None,
            total_elapsed_ms: None,
            provider_rounds: 0,
            tool_calls: 0,
            total_tokens: None,
            scenario_count: 0,
            message: "deep/real harness eval requires explicit allow_real_model authorization"
                .to_string(),
        };
        store.upsert_run(&record)?;
        return Ok((record, CliEvalDisposition::Finished));
    }

    let started = Instant::now();
    if control.is_cancel_requested() {
        let record = cancelled_record(
            run_id,
            &options,
            requested_at_ms,
            Some(0),
            "harness eval cancelled before execution",
        );
        store.upsert_run(&record)?;
        return Ok((record, CliEvalDisposition::Finished));
    }
    let draft = if selected_u5_strategy() {
        produce_u5_report(&options, &run_id, requested_at_ms).map(Some)
    } else {
        produce_normal_report(&options, &control, requested_at_ms, started)
    };
    match draft {
        Ok(Some(draft)) => {
            finish_eval_owned(store, &options, &control, run_id, requested_at_ms, draft)
        }
        Ok(None) => {
            let record = cancelled_record(
                run_id,
                &options,
                requested_at_ms,
                Some(started.elapsed().as_millis()),
                "harness eval cancelled before provider review/report write",
            );
            store.upsert_run(&record)?;
            Ok((record, CliEvalDisposition::Finished))
        }
        Err(error) => {
            let mut record = running_record(&options, &run_id, requested_at_ms);
            record.status = HarnessEvalRunStatus::Failed.as_str().into();
            record.finished_at_ms = Some(now_ms());
            record.message = error;
            store.upsert_run(&record)?;
            Ok((record, CliEvalDisposition::Finished))
        }
    }
}

fn produce_normal_report(
    options: &HarnessEvalRunnerOptions,
    control: &HarnessEvalRunControl,
    requested_at_ms: u128,
    started: Instant,
) -> Result<Option<EvalDraft>, String> {
    let stable_ai = stable_ai_report_for(&options);
    let complex =
        (options.level != HarnessEvalLevel::Quick).then(evaluate_complex_harness_scenarios);
    let knowledge = evaluate_knowledge_fabric_context_governance();
    let reality_context = evaluate_reality_context_scenarios();
    let real_tool = (options.level != HarnessEvalLevel::Quick).then(run_full_real_tool_scenarios);
    let mut usage = empty_usage("deterministic_smoke");
    let mut tool_call_log = Vec::new();
    let mut tool_call_details = Vec::new();
    let mut real_tool_scenarios = None;
    if let Some(real_tool) = real_tool {
        usage = real_tool.usage;
        tool_call_log = real_tool
            .tool_details
            .iter()
            .map(|detail| detail.summary.clone())
            .collect();
        tool_call_details = real_tool
            .tool_details
            .iter()
            .map(|detail| {
                json!({
                    "summary": detail.summary,
                    "input": detail.input,
                    "output": detail.output,
                    "error": detail.error,
                })
            })
            .collect();
        real_tool_scenarios = Some(real_tool.report);
    }
    let tool_calls = tool_call_log.len();
    let runtime_actions = 5 + usize::from(complex.is_some());
    let next_gen_input = NextGenHarnessEvalInput {
        level: options.level.as_str().to_string(),
        runtime_action_count: runtime_actions,
        tool_call_count: tool_calls,
        provider_rounds: 0,
        total_tokens: usage.total_tokens,
        real_model_authorized: options.allow_real_model,
        reality_evidence_ref_total: reality_context.evidence_ref_total,
        source_fixture_status: "not_observed_contract_lane".to_string(),
        sidecar_fixture_status: "not_observed_contract_lane".to_string(),
        db_fixture_status: "not_observed_contract_lane".to_string(),
        ..NextGenHarnessEvalInput::default()
    };
    let mut next_gen_harness = evaluate_next_gen_harness_closure(next_gen_input.clone());
    let mut scenarios = vec![
        json!({
            "capability": "stable_ai_scenario_matrix",
            "status": stable_ai.status,
            "evidence": format!("{}/{} deterministic contract scenarios passed", stable_ai.fake_provider_result.passed, stable_ai.fake_provider_result.total),
            "notes": "deterministic matrix validates strategy, context, recovery, mission, and tool evidence markers"
        }),
        json!({
            "capability": "harness_capability_coverage",
            "status": if stable_ai.coverage.failed == 0 { "passed" } else { "failed" },
            "evidence": format!("{}/{} runtime domains covered", stable_ai.coverage.passed, stable_ai.coverage.total),
            "notes": "runtime module map and lifecycle ownership coverage"
        }),
        json!({
            "capability": "knowledge_fabric_context_governance",
            "status": if knowledge.passed { "passed" } else { "failed" },
            "evidence": format!("active_packs={}, blocked_namespaces={}, conflicts={}, evidence={}", knowledge.active_pack_count, knowledge.blocked_namespace_count, knowledge.conflict_count, knowledge.evidence_count),
            "notes": knowledge.notes.join("; ")
        }),
        json!({
            "capability": "reality_context_eval",
            "status": if reality_context.failed == 0 { "passed" } else { "failed" },
            "evidence": format!("{}/{} reality scenarios passed; selected_context={}, omitted_context={}, evidence_refs={}", reality_context.passed, reality_context.total, reality_context.selected_context_total, reality_context.omitted_context_total, reality_context.evidence_ref_total),
            "notes": "validates RecallReport, ContextEnvelope, selected/omitted context, evidence refs, scoped recall, knowledge activation, fact/matrix trace, tool sandbox, multi-agent and cross-session evidence"
        }),
        json!({
            "capability": "next_gen_harness_closure",
            "status": next_gen_harness.status.as_str(),
            "evidence": format!("{}/{} next-gen closure scenarios passed; missing={}", next_gen_harness.passed, next_gen_harness.total, next_gen_harness.missing_capabilities.len()),
            "notes": "validates simple fast path, complex strategy, batch tool evidence, Agentic Program projection closure, cross-session dispatch, memory/reality governance, and conflict/recovery evidence gates"
        }),
    ];
    if let Some(complex) = &complex {
        scenarios.push(json!({
            "capability": "complex_harness_scenario_suite",
            "status": if complex.failed == 0 && complex.average_score >= 0.9 { "passed" } else { "failed" },
            "evidence": format!("{}/{} complex scenarios passed; average={:.2}", complex.passed, complex.total, complex.average_score),
            "notes": "full smoke validates repo refactor, memory governance, multi-agent, cross-session, and recovery scenario models"
        }));
    }

    let live_gateway_scenario_details = (options.level == HarnessEvalLevel::Deep
        && options.allow_real_model)
        .then(|| run_live_gateway_scenarios(&options));
    let live_gateway_scenarios = live_gateway_scenario_details
        .as_ref()
        .map(live_gateway_scenario_summary);
    let agentic_program_projection = live_gateway_scenario_details
        .as_ref()
        .and_then(first_agentic_program_projection);
    let agentic_program_closure = agentic_program_projection
        .as_ref()
        .map(evaluate_agentic_program_closure);
    if let Some(projection) = agentic_program_projection.as_ref() {
        next_gen_harness = evaluate_next_gen_harness_closure(
            next_gen_input.with_agentic_program_projection(projection),
        );
    }
    // A focused paid run proves only its explicitly selected component. A
    // direct or tool-only scenario cannot truthfully observe the Program,
    // cross-Session, and recovery members of the aggregate next-gen suite.
    // Preserve those rows as not_observed; do not turn an intentionally
    // narrow claim into a false whole-run failure. Real failed rows and
    // missing capabilities remain failures, while release-certification
    // continues to require the complete aggregate.
    let focused_live_claim = live_gateway_scenarios
        .as_ref()
        .is_some_and(|live| live.get("claim_scope").and_then(Value::as_str) == Some("focused"));
    if focused_live_claim
        && next_gen_harness.status == "failed"
        && next_gen_harness.failed == 0
        && next_gen_harness.missing_capabilities.is_empty()
        && next_gen_harness.not_observed > 0
    {
        next_gen_harness.status = "not_observed".to_string();
    }
    if let Some(row) = scenarios.iter_mut().find(|row| {
        row.get("capability").and_then(Value::as_str) == Some("next_gen_harness_closure")
    }) {
        row["status"] = Value::String(next_gen_harness.status.clone());
        row["evidence"] = Value::String(format!(
            "{}/{} next-gen closure scenarios passed; not_observed={}; missing={}",
            next_gen_harness.passed,
            next_gen_harness.total,
            next_gen_harness.not_observed,
            next_gen_harness.missing_capabilities.len()
        ));
    }
    // The production Gateway owns model execution. Its per-scenario metrics
    // are therefore the canonical real-provider evidence for deep evaluation,
    // rather than a later report-writing model call.
    let live_provider_evidence =
        live_gateway_provider_evidence(live_gateway_scenario_details.as_ref());
    // Local tools have no Provider token receipt. Keep their estimate as a
    // separate diagnostic; the canonical execution total is only observed usage.
    let mut execution_usage = execution_token_usage(
        &usage,
        live_gateway_scenario_details.as_ref(),
        &live_provider_evidence.usage,
    );
    let mut execution_provider_rounds = live_provider_evidence.provider_rounds;
    let mut execution_usage_unknown_attempts = live_provider_evidence.usage_unknown_attempts;
    let mut execution_cache_dimensions_unknown_attempts =
        live_provider_evidence.cache_dimensions_unknown_attempts;
    let execution_cache_structure = live_provider_evidence.structure;
    let mut execution_rounds = live_provider_evidence.rounds;
    let report_reviewer_requested = report_reviewer_requested();
    if let Some(live) = &live_gateway_scenarios {
        let scenario_count = live
            .get("scenario_count")
            .and_then(Value::as_u64)
            .unwrap_or_default();
        let passed = live
            .get("passed")
            .and_then(Value::as_u64)
            .unwrap_or_default();
        scenarios.push(json!({
            "capability": "live_gateway_scenarios",
            "status": live.get("status").and_then(Value::as_str).unwrap_or("failed"),
            "evidence": format!("{passed}/{scenario_count} production Gateway scenarios passed"),
            "notes": live.get("reason").and_then(Value::as_str).unwrap_or("each scenario requires durable session, terminal, cursor, and projection evidence")
        }));
    }

    let total_elapsed_ms = started.elapsed().as_millis();
    let event_observation_parity = json!({
        "status": if tool_calls == tool_call_details.len() { "passed" } else { "failed" },
        "tool_events": tool_calls,
        "observations": tool_call_details.len(),
        "source": "harness_eval.execution_trace"
    });
    let mut runtime_action_log = vec![
        json!({"index": 1, "action": "stable_ai_scenario_matrix", "evidence": "deterministic provider contract suite"}),
        json!({"index": 2, "action": "harness_capability_coverage", "evidence": "runtime module map coverage"}),
        json!({"index": 3, "action": "knowledge_fabric.evaluate", "evidence": "context governance activated and blocked namespaces"}),
        json!({"index": 4, "action": "reality_context_eval.evaluate", "evidence": "RecallReport and ContextEnvelope scenario matrix generated"}),
        json!({"index": 5, "action": "evolution_closure", "evidence": "signal/proposal/sandbox/skill draft closure generated"}),
    ];
    if complex.is_some() {
        runtime_action_log.push(json!({"index": 7, "action": "complex_harness_scenario_suite", "evidence": "full complex scenario suite generated"}));
    }
    if live_gateway_scenario_details.is_some() {
        runtime_action_log.push(json!({"index": runtime_action_log.len() + 1, "action": "live_gateway_scenarios", "evidence": "isolated Gateway public API execution with durable session/terminal/projection traces"}));
    }
    let evolution_closure = evaluate_evolution_closure();
    // The headline reports both tool lanes: the harness's own local tool-batch count,
    // and the durable terminal tool events in the evidence lane, which also carries
    // the governed actions of delegated Agents. Presenting only the local counter
    // reads as though a deep multi-agent run did almost no work.
    let evidence_tool_events = live_gateway_scenarios
        .as_ref()
        .map(|live| crate::report::terminal_tool_events(&json!({"live_gateway_scenarios": live})))
        .unwrap_or_default();
    let mut report = json!({
        "kind": "mission_harness.eval_report",
        "level": options.level.as_str(),
        "status": if scenarios.iter().all(|item| item.get("status").and_then(Value::as_str) == Some("passed")) { "passed" } else { "failed" },
        "provider": options.provider.as_deref(),
        "budget": options.budget.as_deref(),
        "authorized_real_model": options.allow_real_model,
        "gateway_process": live_gateway_scenario_details.is_some(),
        "scenario_matrix": stable_ai_scenario_matrix(),
        "stable_ai": stable_ai,
        "scenarios": scenarios,
        "metrics": [
            {"name": "provider_rounds", "value": execution_provider_rounds.to_string(), "notes": if options.level == HarnessEvalLevel::Deep { "derived from independently traced isolated Gateway scenarios; an optional report reviewer is tracked separately" } else { "quick/full gateway runs do not consume provider tokens" }},
            {"name": "runtime_actions", "value": runtime_actions.to_string(), "notes": "library runner exercised scenario, coverage, and knowledge fabric checks"},
             {"name": "tool_calls", "value": tool_calls.to_string(), "notes": "the harness's own local tool-batch lane; delegated Agent actions are not in this counter"},
             {"name": "terminal_tool_events", "value": evidence_tool_events.to_string(), "notes": "durable terminal tool events in the evidence lane, including the governed actions of delegated Agents"}
        ],
        "complex_scenarios": complex,
        "reality_context_eval": reality_context,
        "evolution_closure": evolution_closure,
        "agentic_program_closure": agentic_program_closure,
        "next_gen_harness_closure": next_gen_harness,
        "real_tool_scenarios": real_tool_scenarios,
        "local_tool_token_estimate": usage,
        "live_gateway_scenarios": live_gateway_scenarios,
        "live_gateway_scenario_details": live_gateway_scenario_details,
        "event_observation_parity": event_observation_parity,
        "report_package": {
            "status": "prepared",
            "required_dirs": ["requests", "responses", "events", "run-evidence", "live-scenarios", "model-speed", "quality-rubric"]
        },
        "execution_trace": {
            "kind": "harness_eval.execution_trace",
            "started_at_ms": requested_at_ms,
            "finished_at_ms": now_ms(),
            "total_elapsed_ms": total_elapsed_ms,
            "provider_rounds": execution_provider_rounds,
            "runtime_actions": runtime_actions,
            "tool_calls": tool_calls,
            "total_usage": execution_usage,
            "provider_cache": provider_cache_evidence(
                &execution_usage,
                execution_provider_rounds,
                live_provider_evidence.physical_attempts,
                execution_usage_unknown_attempts,
                execution_cache_dimensions_unknown_attempts,
                &execution_cache_structure,
            ),
            "rounds": execution_rounds,
            "tool_call_log": tool_call_log,
            "runtime_action_log": runtime_action_log
        },
        "tool_call_details": tool_call_details,
        "provider_round_details": [],
        "ai_reviewer": {
            "status": if options.level == HarnessEvalLevel::Deep && report_reviewer_requested { "pending" } else { "not_requested" },
            "report_source": "optional_provider_round"
        },
        "evidence_manifest": build_evidence_manifest(
            &options,
            requested_at_ms,
            tool_calls,
            execution_usage.total_tokens,
            &execution_usage.usage_source,
        ),
        "result_package_dir": null
    });
    report["next_gen_harness_closure"]["provider_rounds"] = json!(execution_provider_rounds);
    if control.is_cancel_requested() {
        return Ok(None);
    }
    if options.level == HarnessEvalLevel::Deep
        && options.allow_real_model
        && report_reviewer_requested
    {
        let provider_review = run_deep_real_provider_review(&options, &report);
        let provider_round_count = provider_review.provider_rounds.len();
        let provider_rounds = serde_json::to_value(&provider_review.provider_rounds)
            .map_err(|error| error.to_string())?;
        let provider_round_details = serde_json::to_value(&provider_review.provider_round_details)
            .map_err(|error| error.to_string())?;
        if let Some(rounds) = provider_rounds.as_array() {
            execution_rounds.extend(rounds.iter().cloned());
        }
        execution_provider_rounds = execution_provider_rounds.saturating_add(provider_round_count);
        if provider_round_count > 0 {
            execution_usage_unknown_attempts =
                execution_usage_unknown_attempts.saturating_add(provider_round_count as u64);
        }
        // The legacy optional report reviewer exposes aggregate token usage
        // but no field-presence receipt for cache dimensions. Do not promote
        // its numeric zeroes to known cache telemetry.
        execution_cache_dimensions_unknown_attempts =
            execution_cache_dimensions_unknown_attempts.saturating_add(provider_round_count as u64);
        execution_usage = merge_usage(&execution_usage, &provider_review.usage);
        if provider_round_count > 0 {
            execution_usage.usage_source.push_str("+partial");
        }
        report["execution_trace"]["rounds"] = Value::Array(execution_rounds);
        report["execution_trace"]["provider_rounds"] = json!(execution_provider_rounds);
        report["execution_trace"]["total_usage"] =
            serde_json::to_value(&execution_usage).map_err(|error| error.to_string())?;
        report["execution_trace"]["provider_cache"] = provider_cache_evidence(
            &execution_usage,
            execution_provider_rounds,
            live_provider_evidence.physical_attempts,
            execution_usage_unknown_attempts,
            execution_cache_dimensions_unknown_attempts,
            &execution_cache_structure,
        );
        report["provider_round_details"] = provider_round_details;
        report["ai_reviewer"] = json!({
            "status": provider_review.status,
            "report_source": "provider_round",
            "provider_rounds": provider_round_count,
            "error": provider_review.error,
            "markdown_available": provider_review.reviewer_markdown.is_some()
        });
        if let Some(markdown) = provider_review.reviewer_markdown {
            report["ai_reviewer_report_markdown"] = Value::String(markdown);
        }
        report["metrics"][0]["value"] = Value::String(execution_provider_rounds.to_string());
        report["evidence_manifest"]["token_usage"] = json!({
            "total_tokens": execution_usage.total_tokens,
            "source": execution_usage.usage_source
        });
        report["next_gen_harness_closure"]["provider_rounds"] = json!(execution_provider_rounds);
    }
    Ok(Some(EvalDraft {
        report,
        stable_ai,
        u5_host: None,
        #[cfg(test)]
        completion_test: None,
    }))
}

/// The record a run leaves when it reaches its report. Kept separate from
/// `run_eval_controlled` so the start record above can be written without growing the
/// function that already carries baselined structural debt.
fn completed_record(
    run_id: String,
    summary: &crate::HarnessEvalReportSummary,
    run_status: HarnessEvalRunStatus,
    options: &HarnessEvalRunnerOptions,
    requested_at_ms: u128,
    cancelled_after_provider: bool,
) -> HarnessEvalRunRecord {
    HarnessEvalRunRecord {
        run_id,
        level: summary.level.clone(),
        status: run_status.as_str().to_string(),
        requested_at_ms,
        finished_at_ms: Some(now_ms()),
        authorized_real_model: options.allow_real_model,
        provider: summary.provider.clone(),
        budget: summary.budget.clone(),
        report_id: Some(summary.id.clone()),
        report_path: Some(summary.report_path.clone()),
        result_package_dir: summary.result_package_dir.clone(),
        total_elapsed_ms: summary.total_elapsed_ms,
        provider_rounds: summary.provider_rounds,
        tool_calls: summary.tool_calls,
        total_tokens: summary.total_tokens,
        scenario_count: summary.scenario_count,
        message: if cancelled_after_provider {
            "harness eval cancellation requested after provider/tool work; report retained for audit"
                .to_string()
        } else {
            "harness eval smoke completed through library runner".to_string()
        },
    }
}

fn cancelled_record(
    run_id: String,
    options: &HarnessEvalRunnerOptions,
    requested_at_ms: u128,
    total_elapsed_ms: Option<u128>,
    message: impl Into<String>,
) -> HarnessEvalRunRecord {
    HarnessEvalRunRecord {
        run_id,
        level: options.level.as_str().to_string(),
        status: HarnessEvalRunStatus::Cancelled.as_str().to_string(),
        requested_at_ms,
        finished_at_ms: Some(now_ms()),
        authorized_real_model: options.allow_real_model,
        provider: options.provider.clone(),
        budget: options.budget.clone(),
        report_id: None,
        report_path: None,
        result_package_dir: None,
        total_elapsed_ms,
        provider_rounds: 0,
        tool_calls: 0,
        total_tokens: None,
        scenario_count: 0,
        message: message.into(),
    }
}

fn execution_token_usage(
    local_tools: &HarnessEvalUsageSummary,
    live: Option<&Value>,
    provider: &HarnessEvalUsageSummary,
) -> HarnessEvalUsageSummary {
    if live.is_some() {
        provider.clone()
    } else {
        // Non-model Full/Quick reports keep their explicitly labelled estimate.
        merge_usage(local_tools, provider)
    }
}

fn live_gateway_scenario_summary(details: &Value) -> Value {
    let mut summary = details.clone();
    if let Some(scenarios) = summary.get_mut("scenarios").and_then(Value::as_array_mut) {
        for (index, scenario) in scenarios.iter_mut().enumerate() {
            // The recompute layer follows a reference; it never re-types a
            // failure. The path says where the block lives in the artifact and
            // the digest says what it hashes to, so a truncated copy can be
            // caught instead of read as a fact.
            let failure_reference = scenario
                .get("failure_diagnostics")
                .filter(|block| !block.is_null())
                .map(|block| {
                    let scenario_id = scenario
                        .get("scenario_id")
                        .and_then(Value::as_str)
                        .unwrap_or("unnamed");
                    crate::machine_reference::reference_block(
                        &format!(
                            "live-scenarios/{}#/failure_diagnostics",
                            crate::report_store::live_scenario_artifact_name(index, scenario_id)
                        ),
                        block,
                    )
                });
            if let Some(object) = scenario.as_object_mut() {
                object.remove("trace");
                object.insert(
                    "trace_artifact".to_string(),
                    Value::String("live-scenarios/<scenario>.json".to_string()),
                );
                if let Some(reference) = failure_reference {
                    object.insert("failure_reference".to_string(), reference);
                }
            }
        }
    }
    summary
}

fn first_agentic_program_projection(details: &Value) -> Option<Value> {
    details
        .get("scenarios")
        .and_then(Value::as_array)
        .and_then(|scenarios| {
            scenarios.iter().find_map(|scenario| {
                scenario
                    .pointer("/production_trace/agentic_program")
                    .filter(|projection| !projection.is_null())
                    .cloned()
            })
        })
}

#[derive(Default)]
struct LiveGatewayProviderEvidence {
    usage: HarnessEvalUsageSummary,
    provider_rounds: usize,
    physical_attempts: u64,
    usage_unknown_attempts: u64,
    cache_dimensions_unknown_attempts: u64,
    structure: ProviderCacheStructureEvidence,
    rounds: Vec<Value>,
}

#[derive(Default)]
struct ProviderCacheStructureEvidence {
    prompt_bytes: u64,
    schema_bytes: u64,
    reusable_prefix_bytes: u64,
    warm_prompt_bytes: u64,
    warm_reusable_prefix_bytes: u64,
    warm_input_miss_tokens: u64,
    warm_cache_creation_input_tokens: u64,
    warm_cache_read_input_tokens: u64,
    cold_leaders: u64,
    waiters: u64,
}

fn live_gateway_provider_evidence(details: Option<&Value>) -> LiveGatewayProviderEvidence {
    let Some(scenarios) = details
        .and_then(|value| value.get("scenarios"))
        .and_then(Value::as_array)
    else {
        return LiveGatewayProviderEvidence {
            usage: empty_usage("deterministic_smoke"),
            ..LiveGatewayProviderEvidence::default()
        };
    };

    let mut evidence = LiveGatewayProviderEvidence {
        usage: HarnessEvalUsageSummary {
            usage_source: "live_gateway_canonical_usage".to_string(),
            ..HarnessEvalUsageSummary::default()
        },
        ..LiveGatewayProviderEvidence::default()
    };
    let model = details
        .and_then(|value| value.get("model"))
        .and_then(Value::as_str)
        .map(ToString::to_string);
    for scenario in scenarios {
        let metrics = scenario.get("metrics").unwrap_or(&Value::Null);
        let input_tokens = json_u32(metrics.get("input_tokens"));
        let output_tokens = json_u32(metrics.get("output_tokens"));
        let cache_creation_tokens = json_u32(metrics.get("cache_creation_input_tokens"));
        let cache_read_tokens = json_u32(metrics.get("cache_read_input_tokens"));
        let total_tokens = json_u32(metrics.get("total_tokens"));
        let model_rounds = json_u32(metrics.get("provider_rounds"));
        let physical_attempts = metrics
            .get("provider_attempt_count")
            .and_then(Value::as_u64)
            .unwrap_or_default();
        evidence.physical_attempts = evidence.physical_attempts.saturating_add(physical_attempts);
        evidence.usage_unknown_attempts = evidence.usage_unknown_attempts.saturating_add(
            metrics
                .get("usage_unknown_attempts")
                .and_then(Value::as_u64)
                .unwrap_or(physical_attempts.max(u64::from(model_rounds)).max(1)),
        );
        evidence.cache_dimensions_unknown_attempts =
            evidence.cache_dimensions_unknown_attempts.saturating_add(
                metrics
                    .get("provider_attempt_cache_dimensions_unknown_count")
                    .and_then(Value::as_u64)
                    .unwrap_or(physical_attempts),
            );
        macro_rules! add_structure {
            ($field:ident, $key:literal) => {
                evidence.structure.$field = evidence.structure.$field.saturating_add(
                    metrics
                        .get($key)
                        .and_then(Value::as_u64)
                        .unwrap_or_default(),
                );
            };
        }
        add_structure!(prompt_bytes, "prompt_bytes");
        add_structure!(schema_bytes, "schema_bytes");
        add_structure!(reusable_prefix_bytes, "reusable_prefix_bytes");
        add_structure!(warm_prompt_bytes, "warm_prompt_bytes");
        add_structure!(warm_reusable_prefix_bytes, "warm_reusable_prefix_bytes");
        add_structure!(warm_input_miss_tokens, "warm_input_miss_tokens");
        add_structure!(
            warm_cache_creation_input_tokens,
            "warm_cache_creation_input_tokens"
        );
        add_structure!(warm_cache_read_input_tokens, "warm_cache_read_input_tokens");
        add_structure!(cold_leaders, "cache_cold_leader_count");
        add_structure!(waiters, "cache_waiter_count");
        evidence.usage.input_tokens = evidence.usage.input_tokens.saturating_add(input_tokens);
        evidence.usage.output_tokens = evidence.usage.output_tokens.saturating_add(output_tokens);
        evidence.usage.cache_creation_input_tokens = evidence
            .usage
            .cache_creation_input_tokens
            .saturating_add(cache_creation_tokens);
        evidence.usage.cache_read_input_tokens = evidence
            .usage
            .cache_read_input_tokens
            .saturating_add(cache_read_tokens);
        if crate::report::complete_metric_tokens(metrics).is_none()
            || evidence
                .usage
                .total_tokens
                .checked_add(total_tokens)
                .is_none()
        {
            evidence.usage.usage_source = "live_gateway_canonical_usage+partial".to_string();
        }
        evidence.usage.total_tokens = evidence.usage.total_tokens.saturating_add(total_tokens);
        evidence.provider_rounds = evidence
            .provider_rounds
            .saturating_add(model_rounds as usize);
        evidence.rounds.push(json!({
            "round_kind": "live_gateway_scenario",
            "scenario_id": scenario.get("scenario_id"),
            "model": model.as_deref(),
            "status": scenario.get("status"),
            "metrics": metrics,
            "trace_artifact": format!(
                "live-scenarios/{}.json",
                scenario.get("scenario_id").and_then(Value::as_str).unwrap_or("unknown")
            )
        }));
    }
    evidence
}

fn provider_cache_evidence(
    usage: &HarnessEvalUsageSummary,
    provider_rounds: usize,
    physical_attempts: u64,
    usage_unknown_attempts: u64,
    cache_dimensions_unknown_attempts: u64,
    structure: &ProviderCacheStructureEvidence,
) -> Value {
    let miss = u64::from(usage.input_tokens);
    let creation = u64::from(usage.cache_creation_input_tokens);
    let read = u64::from(usage.cache_read_input_tokens);
    let prompt = miss.saturating_add(creation).saturating_add(read);
    let usage_known = crate::report::observed_usage_source(&usage.usage_source)
        && usage_unknown_attempts == 0
        && physical_attempts >= provider_rounds as u64;
    let cache_dimensions_known =
        cache_dimensions_unknown_attempts == 0 && physical_attempts >= provider_rounds as u64;
    let ratio = (usage_known && cache_dimensions_known && prompt > 0)
        .then(|| (read.saturating_mul(10_000) / prompt).min(10_000));
    let structural_ratio = ratio_u64_bp(structure.reusable_prefix_bytes, structure.prompt_bytes);
    let warm_structural_ratio = ratio_u64_bp(
        structure.warm_reusable_prefix_bytes,
        structure.warm_prompt_bytes,
    );
    let warm_prompt_tokens = structure
        .warm_input_miss_tokens
        .saturating_add(structure.warm_cache_creation_input_tokens)
        .saturating_add(structure.warm_cache_read_input_tokens);
    let warm_cache_ratio = (usage_known && cache_dimensions_known && warm_prompt_tokens > 0)
        .then(|| ratio_u64_bp(structure.warm_cache_read_input_tokens, warm_prompt_tokens));
    json!({
        "schema_version": 1,
        "input_miss_tokens": miss,
        "cache_creation_input_tokens": creation,
        "cache_read_input_tokens": read,
        "provider_prompt_tokens": prompt,
        "cache_hit_ratio_bp": ratio,
        "provider_rounds": provider_rounds,
        "physical_provider_attempts": physical_attempts,
        "usage_known": usage_known,
        "cache_dimensions_known": cache_dimensions_known,
        "usage_unknown_attempts": usage_unknown_attempts,
        "cache_dimensions_unknown_attempts": cache_dimensions_unknown_attempts,
        "structural_reuse_ratio_bp": structural_ratio,
        "warm_structural_reuse_ratio_bp": warm_structural_ratio,
        "warm_cache_hit_ratio_bp": warm_cache_ratio,
        "prompt_bytes": structure.prompt_bytes,
        "schema_bytes": structure.schema_bytes,
        "reusable_prefix_bytes": structure.reusable_prefix_bytes,
        "warm_provider_prompt_tokens": warm_prompt_tokens,
        "cache_cold_leader_count": structure.cold_leaders,
        "cache_waiter_count": structure.waiters,
        "cold_inclusive": true,
        "source": usage.usage_source,
    })
}

fn ratio_u64_bp(numerator: u64, denominator: u64) -> u64 {
    (denominator > 0)
        .then(|| numerator.saturating_mul(10_000) / denominator)
        .unwrap_or_default()
        .min(10_000)
}

fn json_u32(value: Option<&Value>) -> u32 {
    value
        .and_then(Value::as_u64)
        .map(|value| value.min(u64::from(u32::MAX)) as u32)
        .unwrap_or_default()
}

fn report_reviewer_requested() -> bool {
    matches!(
        std::env::var("COWD_EVAL_REPORT_REVIEWER").ok().as_deref(),
        Some("1") | Some("true") | Some("TRUE")
    )
}

struct FullRealToolEval {
    report: RealToolScenarioReport,
    tool_details: Vec<ToolCallDetail>,
    usage: crate::HarnessEvalUsageSummary,
}

pub(crate) fn build_evidence_manifest(
    options: &HarnessEvalRunnerOptions,
    requested_at_ms: u128,
    tool_calls: usize,
    total_tokens: u32,
    token_usage_source: &str,
) -> Value {
    let repo = std::env::current_dir()
        .map(|path| path.display().to_string())
        .unwrap_or_else(|_| ".".to_string());
    // Source revision is optional launcher metadata, not a condition for a real run.
    // Never infer a different revision from the evaluator's current directory.
    let commit = nonempty_env("COWD_EVAL_CANDIDATE_SHA").unwrap_or_else(|| "unknown".to_string());
    let candidate_source_sha256 = nonempty_env("COWD_EVAL_CANDIDATE_SOURCE_SHA256");
    let target_repo_dirty_state = nonempty_env("COWD_EVAL_TARGET_REPO_DIRTY_STATE")
        .unwrap_or_else(|| "not_checked_by_library_runner".to_string());
    let execution_key = std::env::var("COWD_EVAL_EVIDENCE_KEY")
        .ok()
        .filter(|value| !value.trim().is_empty());
    // This labels the metadata's origin only; it does not attest a frozen source
    // tree or replace the existing actual binary, route and input evidence.
    let launcher_observed = execution_key.is_some();
    json!({
        "kind": "harness_eval.evidence_manifest",
        "report_id": null,
        "repo": repo,
        "commit": commit,
        "candidate_source_sha256": candidate_source_sha256,
        "identity_source": if launcher_observed { "launcher_metadata" } else { "library_metadata" },
        "expected_candidate": {
            "commit": nonempty_env("COWD_EVAL_EXPECTED_CANDIDATE_SHA"),
            "candidate_source_sha256": nonempty_env("COWD_EVAL_EXPECTED_CANDIDATE_SOURCE_SHA256"),
        },
        "version": env!("CARGO_PKG_VERSION"),
        "command": format!(
            "harness-eval {}{}",
            options.level.as_str(),
            if options.allow_real_model { " --allow-real-model" } else { "" }
        ),
        "requested_at_ms": requested_at_ms,
        "real_model_authorized": options.allow_real_model,
        "provider": options.provider.as_deref(),
        "execution_key": execution_key,
        "budget": options.budget.as_deref(),
        "token_usage": {
            "total_tokens": total_tokens,
            "source": token_usage_source,
        },
        "tool_calls": tool_calls,
        "target_repo_dirty_state": target_repo_dirty_state,
        "notes": "regression-lane manifest; terminal certification is produced by harness-eval certify from independently collected sources"
    })
}

fn nonempty_env(name: &str) -> Option<String> {
    std::env::var(name)
        .ok()
        .map(|value| value.trim().to_string())
        .filter(|value| !value.is_empty())
}

fn run_full_real_tool_scenarios() -> FullRealToolEval {
    let target_repo = std::env::current_dir()
        .map(|path| path.display().to_string())
        .unwrap_or_else(|_| ".".to_string());
    let mut tool_details = Vec::new();
    tool_details.push(run_eval_tool_call(
        1,
        "repo_refactor",
        "workspace_snapshot",
        json!({
            "include_git": true,
            "include_files": true,
            "roots": ["crates/harness-eval/src", "crates/runtime/src/execution_core"],
            "max_files": 80
        }),
    ));
    tool_details.push(run_eval_tool_call(
        2,
        "repo_refactor",
        "grep_search",
        json!({
            "searches": [
                { "pattern": "team_create|task_publish", "path": "crates", "glob": "*.rs" },
                { "pattern": "ToolStart|ToolComplete", "path": "crates", "glob": "*.rs" }
            ],
            "max_concurrency": 2
        }),
    ));
    tool_details.push(run_eval_tool_call(
        3,
        "reality_memory",
        "grep_search",
        json!({
            "searches": [
                { "pattern": "KnowledgeFabric|context_governance|suppressed_for_current_turn", "path": "crates", "glob": "*.rs" },
                { "pattern": "team_runtime|collaboration_run|Mission", "path": "crates/runtime/src", "glob": "*.rs" }
            ],
            "max_concurrency": 2
        }),
    ));
    let passed_tool_calls = tool_details
        .iter()
        .filter(|detail| detail.summary.status == "passed")
        .count();
    let report = RealToolScenarioReport {
        kind: "harness_eval.real_tool_scenario_report",
        target_repo,
        total: 3,
        passed: usize::from(passed_tool_calls == tool_details.len()),
        tool_calls: tool_details.len(),
        scenarios: vec![RealToolScenarioResult {
            scenario_id: "full_readonly_evidence".to_string(),
            title: "Full eval local read-only evidence collection".to_string(),
            status: if passed_tool_calls == tool_details.len() {
                "passed"
            } else {
                "failed"
            }
            .to_string(),
            tool_calls: tool_details.len(),
            runtime_evidence: vec![
                "workspace_snapshot captured runtime/eval code roots".to_string(),
                "grep_search(searches) scanned orchestration and tool event markers".to_string(),
            ],
            matrix_evidence: vec!["KnowledgeFabric/matrix related code markers scanned".to_string()],
            memory_evidence: vec![
                "suppressed_for_current_turn marker participates in context authority checks"
                    .to_string(),
            ],
            changed_files: Vec::new(),
            diff_summary: "read-only eval changed no source files".to_string(),
            conclusion: "full harness eval produced real local tool evidence".to_string(),
        }],
    };
    let estimated_tokens = estimate_tool_detail_tokens(&tool_details);
    FullRealToolEval {
        report,
        tool_details,
        usage: crate::HarnessEvalUsageSummary {
            input_tokens: estimated_tokens / 3,
            output_tokens: estimated_tokens.saturating_sub(estimated_tokens / 3),
            total_tokens: estimated_tokens,
            usage_source: "deterministic_tool_estimate".to_string(),
            ..crate::HarnessEvalUsageSummary::default()
        },
    }
}

fn run_eval_tool_call(
    call_index: usize,
    scenario_id: &str,
    name: &str,
    input: Value,
) -> ToolCallDetail {
    let started = Instant::now();
    let workspace_root = std::env::current_dir().unwrap_or_else(|_| std::path::PathBuf::from("."));
    // The evaluator exercises the same governed read-only tool path as the
    // Gateway.  AuthorizationNegotiator signs the lease below, so the local
    // host must verify that signature before it will execute an effect.  Do
    // not make evaluation a bypass: an absent verifier must stay fail-closed.
    let host = tools::ToolHost::builtin("harness-eval", workspace_root)
        .with_authorization_lease_verifier(std::sync::Arc::new(
            runtime::AuthorizationNegotiator::verify_lease_signature,
        ));
    let lease = host.pin_snapshot();
    let effect = lease.describe_effect(name, &input);
    let authorization_request_id = format!("harness-eval:{scenario_id}:{call_index}");
    let permission_policy = runtime::PermissionPolicy::new(runtime::PermissionMode::ReadOnly);
    let authorization_request = runtime::AuthorizationRequest {
        principal_id: format!("evaluation:{scenario_id}"),
        capability: effect.tool_id.clone(),
        input: input.to_string(),
        idempotency_key: authorization_request_id.clone(),
        effect: effect.clone(),
        parent_ceiling: runtime::PermissionMode::ReadOnly,
        parent_lease_id: Some(format!("evaluation:{scenario_id}")),
        policy_revision: 1,
        recovery_scope: format!("evaluation:{scenario_id}"),
        context: runtime::PermissionContext::default(),
        safe_alternatives: Vec::new(),
    };
    let capability =
        runtime::AuthorizationNegotiator::new().assess(&permission_policy, &authorization_request);
    let effective =
        runtime::AuthorizationNegotiator::compile_effective_descriptor(&effect, &input.to_string());
    let result = capability
        .lease
        .clone()
        .ok_or_else(|| "evaluation tool capability was not authorized".to_string())
        .and_then(|authorization_lease| {
            runtime::ToolPolicy
                .authorize(
                    &effective,
                    &capability,
                    authorization_request_id,
                    authorization_lease,
                    30,
                )
                .map_err(|error| error.to_string())
        })
        .and_then(|decision| {
            lease
                .execute(&decision.authorization, name, &input)
                .map_err(|error| error.to_string())
        });
    let elapsed_ms = started.elapsed().as_millis();
    let (status, output, error) = match result {
        Ok(output) => ("passed".to_string(), Some(output), None),
        Err(error) => ("failed".to_string(), None, Some(error)),
    };
    let output_summary = output
        .as_deref()
        .map(summarize_text)
        .or_else(|| error.as_deref().map(summarize_text))
        .unwrap_or_else(|| "no output".to_string());
    ToolCallDetail {
        summary: ToolCallSummary {
            call_index,
            scenario_id: scenario_id.to_string(),
            name: name.to_string(),
            status,
            elapsed_ms,
            input_summary: summarize_text(&input.to_string()),
            output_summary,
            detail_path: format!("run-evidence/tool-call-{call_index}.json"),
        },
        input,
        output,
        error,
    }
}

fn summarize_text(text: &str) -> String {
    const LIMIT: usize = 220;
    let compact = text.split_whitespace().collect::<Vec<_>>().join(" ");
    if compact.chars().count() <= LIMIT {
        compact
    } else {
        format!("{}...", compact.chars().take(LIMIT).collect::<String>())
    }
}

fn estimate_tool_detail_tokens(details: &[ToolCallDetail]) -> u32 {
    let chars = details
        .iter()
        .map(|detail| {
            detail.summary.input_summary.len()
                + detail.summary.output_summary.len()
                + detail.output.as_ref().map_or(0, String::len)
                + detail.error.as_ref().map_or(0, String::len)
        })
        .sum::<usize>();
    ((chars / 4).max(1)).min(u32::MAX as usize) as u32
}

fn stable_ai_report_for(options: &HarnessEvalRunnerOptions) -> StableAiHealthReport {
    StableAiHealthReport::from_fake_eval(
        env!("CARGO_PKG_VERSION"),
        options
            .provider
            .clone()
            .unwrap_or_else(|| "deterministic_smoke".to_string()),
        None,
        options.allow_real_model,
        if options.allow_real_model {
            "real model explicitly authorized, but gateway smoke keeps deterministic lane"
        } else {
            "real provider not enabled for default gateway smoke"
        },
        fake_provider_scenario_report(),
        harness_capability_coverage_report(),
        "gateway smoke runs via /api/harness-eval/runs",
        "webui/tui consume harness eval report summaries",
        "deterministic runner writes trace and report package",
    )
}

fn fake_provider_scenario_report() -> crate::ScenarioSuiteReport {
    let matrix = stable_ai_scenario_matrix();
    let specs = matrix
        .iter()
        .map(|item| {
            ScenarioSpec::new(item.id.clone(), item.objective.clone())
                .expect_pattern(pattern_for_scenario(item.kind))
                .require(ScenarioCheck::text_contains(
                    format!("{}.evidence", item.id),
                    item.required_evidence[0].clone(),
                    "harness-eval",
                    "scenario runner must emit required evidence markers",
                ))
        })
        .collect::<Vec<_>>();
    let observations = matrix
        .iter()
        .map(|item| ScenarioObservation {
            scenario_id: item.id.clone(),
            strategy_pattern: pattern_for_scenario(item.kind),
            finalization_blocked: item.kind == E2eScenarioKind::Recovery,
            regression_allowed: item.kind != E2eScenarioKind::Recovery,
            has_execution_graph: matches!(
                item.kind,
                E2eScenarioKind::ComplexPlan | E2eScenarioKind::TeamParallel
            ),
            execution_graph_quality_ok: item.kind != E2eScenarioKind::SimpleOnce,
            growth_has_blocker: item.kind == E2eScenarioKind::Recovery,
            growth_signal_kinds: item.required_evidence.clone(),
            memory_candidate_count: usize::from(item.kind == E2eScenarioKind::RealityMemory),
            matrix_signal_count: usize::from(matches!(
                item.kind,
                E2eScenarioKind::RealityMemory | E2eScenarioKind::ComplexPlan
            )),
            assistant_text: format!(
                "fake provider scenario {} passed with evidence {}",
                item.id,
                item.required_evidence.join(",")
            ),
        })
        .collect::<Vec<_>>();
    ScenarioSuite::new(specs).evaluate(&observations)
}

fn pattern_for_scenario(kind: E2eScenarioKind) -> ExecutionPattern {
    match kind {
        E2eScenarioKind::SimpleOnce => ExecutionPattern::Direct,
        E2eScenarioKind::TeamParallel => ExecutionPattern::Collaborate,
        E2eScenarioKind::GovernedConnector => ExecutionPattern::Execute,
        E2eScenarioKind::ComplexPlan
        | E2eScenarioKind::RealityMemory
        | E2eScenarioKind::ToolLsp
        | E2eScenarioKind::Recovery => ExecutionPattern::Execute,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn live_provider_total_excludes_local_tool_estimate_without_losing_unknowns() {
        let estimate = HarnessEvalUsageSummary {
            input_tokens: 3000,
            output_tokens: 6000,
            total_tokens: 9000,
            usage_source: "deterministic_tool_estimate".into(),
            ..Default::default()
        };
        let observed = HarnessEvalUsageSummary {
            input_tokens: 50,
            output_tokens: 23,
            total_tokens: 73,
            usage_source: "live_gateway_canonical_usage".into(),
            ..Default::default()
        };
        let usage = execution_token_usage(&estimate, Some(&json!({})), &observed);
        assert_eq!(
            (usage.input_tokens, usage.output_tokens, usage.total_tokens),
            (50, 23, 73)
        );
        assert_eq!(usage.usage_source, "live_gateway_canonical_usage");
        let mut unknown = observed.clone();
        unknown.usage_source.push_str("+partial");
        assert!(!crate::report::observed_usage_source(
            &execution_token_usage(&estimate, Some(&json!({})), &unknown).usage_source
        ));
        let local = execution_token_usage(&estimate, None, &empty_usage("deterministic_smoke"));
        assert_eq!(local.total_tokens, 9000);
        assert!(!crate::report::observed_usage_source(&local.usage_source));
    }

    #[test]
    fn live_gateway_usage_is_canonical_real_provider_evidence() {
        let details = json!({
            "model": "deepseek-v4-flash",
            "scenarios": [
                {
                    "scenario_id": "direct",
                    "status": "passed",
                    "metrics": {
                        "input_tokens": 100,
                        "output_tokens": 20,
                        "cache_tokens": 3,
                        "cache_creation_input_tokens": 0,
                        "cache_read_input_tokens": 3,
                        "total_tokens": 123,
                        "provider_rounds": 1,
                        "provider_attempt_count": 1,
                        "provider_usage_records": 1,
                        "usage_unknown_attempts": 0,
                        "provider_attempt_cache_dimensions_unknown_count": 0
                    }
                },
                {
                    "scenario_id": "team",
                    "status": "passed",
                    "metrics": {
                        "input_tokens": 200,
                        "output_tokens": 40,
                        "cache_tokens": 7,
                        "cache_creation_input_tokens": 0,
                        "cache_read_input_tokens": 7,
                        "total_tokens": 247,
                        "provider_rounds": 4,
                        "provider_attempt_count": 4,
                        "provider_usage_records": 4,
                        "usage_unknown_attempts": 0,
                        "provider_attempt_cache_dimensions_unknown_count": 0
                    }
                }
            ]
        });

        let evidence = live_gateway_provider_evidence(Some(&details));

        assert_eq!(evidence.provider_rounds, 5);
        assert_eq!(evidence.physical_attempts, 5);
        assert_eq!(evidence.cache_dimensions_unknown_attempts, 0);
        assert_eq!(evidence.usage.input_tokens, 300);
        assert_eq!(evidence.usage.output_tokens, 60);
        assert_eq!(evidence.usage.cache_read_input_tokens, 10);
        assert_eq!(evidence.usage.total_tokens, 370);
        assert_eq!(evidence.usage_unknown_attempts, 0);
        assert!(crate::report::observed_usage_source(
            &evidence.usage.usage_source
        ));
        let expected: std::collections::BTreeSet<_> = details["scenarios"]
            .as_array()
            .unwrap()
            .iter()
            .map(|scenario| scenario["scenario_id"].as_str().unwrap())
            .collect();
        let mut observed = std::collections::BTreeSet::new();
        assert!(!expected.is_empty());
        assert!(evidence
            .rounds
            .iter()
            .all(|round| round["round_kind"] == "live_gateway_scenario"
                && observed.insert(round["scenario_id"].as_str().unwrap())));
        assert_eq!(observed, expected);
        let team = evidence
            .rounds
            .iter()
            .find(|round| round["scenario_id"] == "team")
            .unwrap();
        assert_eq!(team["trace_artifact"], "live-scenarios/team.json");
        for value in [Value::Null, json!(1)] {
            let mut partial = details.clone();
            partial["scenarios"][0]["metrics"]["usage_unknown_attempts"] = value;
            let evidence = live_gateway_provider_evidence(Some(&partial));
            assert_eq!(evidence.usage.total_tokens, 370);
            assert!(evidence.usage_unknown_attempts > 0);
            assert!(!crate::report::observed_usage_source(
                &evidence.usage.usage_source
            ));
        }
        let mut zero = details.clone();
        for scenario in zero["scenarios"].as_array_mut().expect("scenarios") {
            for field in [
                "input_tokens",
                "output_tokens",
                "cache_tokens",
                "total_tokens",
            ] {
                scenario["metrics"][field] = json!(0);
            }
        }
        let evidence = live_gateway_provider_evidence(Some(&zero));
        assert_eq!(evidence.usage.total_tokens, 0);
        assert!(!crate::report::observed_usage_source(
            &evidence.usage.usage_source
        ));
        for scenario in zero["scenarios"].as_array_mut().expect("scenarios") {
            scenario["metrics"]["cache_creation_input_tokens"] = json!(0);
            scenario["metrics"]["cache_read_input_tokens"] = json!(0);
        }
        let evidence = live_gateway_provider_evidence(Some(&zero));
        assert!(crate::report::observed_usage_source(
            &evidence.usage.usage_source
        ));
    }

    #[test]
    fn cache_dimensions_do_not_vacuously_pass_with_zero_rounds_and_unknown_attempt() {
        let cache = provider_cache_evidence(
            &HarnessEvalUsageSummary::default(),
            0,
            1,
            1,
            1,
            &ProviderCacheStructureEvidence::default(),
        );

        assert_eq!(cache["physical_provider_attempts"], 1);
        assert_eq!(cache["cache_dimensions_unknown_attempts"], 1);
        assert_eq!(cache["cache_dimensions_known"], false);
        assert_eq!(cache["usage_known"], false);
        assert!(cache["cache_hit_ratio_bp"].is_null());
    }

    #[test]
    fn deep_eval_is_gated_without_explicit_real_authorization() {
        let root =
            std::env::temp_dir().join(format!("cowd-harness-eval-gated-{}", uuid::Uuid::new_v4()));
        let store = HarnessEvalReportStore::new(&root);
        let record = run_eval(
            &store,
            HarnessEvalRunnerOptions {
                level: HarnessEvalLevel::Deep,
                provider: Some("configured".to_string()),
                budget: Some("low".to_string()),
                allow_real_model: false,
            },
        )
        .expect("run eval");
        assert_eq!(record.status, "gated");
        assert_eq!(record.total_tokens, None);
        assert!(store.list_reports().expect("reports").is_empty());
        assert_eq!(store.list_runs().expect("runs").len(), 1);
        let _ = std::fs::remove_dir_all(root);
    }

    #[test]
    fn full_eval_generates_real_tool_evidence_and_report_gate() {
        let root =
            std::env::temp_dir().join(format!("cowd-harness-eval-full-{}", uuid::Uuid::new_v4()));
        let store = HarnessEvalReportStore::new(&root);
        let record = run_eval(
            &store,
            HarnessEvalRunnerOptions {
                level: HarnessEvalLevel::Full,
                provider: None,
                budget: Some("low".to_string()),
                allow_real_model: false,
            },
        )
        .expect("run eval");

        assert_eq!(record.status, "completed");
        assert!(record.tool_calls >= 3);
        assert_eq!(record.total_tokens, None);
        let report_id = record.report_id.as_deref().expect("report id");
        let detail = store
            .get_report(report_id)
            .expect("detail")
            .expect("report exists");
        assert_eq!(detail.summary.status, "passed");
        assert!(
            detail.report["execution_trace"]["total_usage"]["total_tokens"]
                .as_u64()
                .unwrap()
                > 0
        );
        assert!(
            detail.report["local_tool_token_estimate"]["total_tokens"]
                .as_u64()
                .unwrap()
                > 0
        );
        assert!(detail
            .report
            .pointer("/local_tool_token_estimate/usage_source")
            .and_then(Value::as_str)
            .is_some_and(|source| source.contains("estimate")));
        assert_eq!(detail.report["report_gate"]["status"], "passed");
        assert_eq!(
            detail.report["next_gen_harness_closure"]["status"],
            "not_observed"
        );
        assert_eq!(detail.report["next_gen_harness_closure"]["failed"], 0);
        assert_eq!(
            detail.report["event_observation_parity"]["status"],
            "passed"
        );
        assert_eq!(detail.report["reality_context_eval"]["failed"], 0);
        assert!(detail.report["reality_context_eval"]["scenarios"]
            .as_array()
            .is_some_and(|items| items.len() >= 10));
        assert!(detail
            .artifacts
            .iter()
            .any(|path| path.ends_with("summary.md")));
        assert!(detail
            .artifacts
            .iter()
            .any(|path| path.ends_with("quality-rubric.json")));
        assert!(detail
            .artifacts
            .iter()
            .any(|path| path.ends_with("full-analysis-report-template.md")));
        assert!(detail
            .artifacts
            .iter()
            .any(|path| path.ends_with("analysis-context.json")));
        assert!(detail
            .artifacts
            .iter()
            .any(|path| path.ends_with("run-evidence/tool-call-1.json")));
        assert!(detail
            .artifacts
            .iter()
            .any(|path| path.ends_with("tool-calls/tool-call-1.json")));
        assert!(detail
            .artifacts
            .iter()
            .any(|path| path.ends_with("evidence/reality-context-eval.json")));
        assert!(detail
            .artifacts
            .iter()
            .any(|path| path.ends_with("evidence/next-gen-harness-closure.json")));
        assert!(detail
            .artifacts
            .iter()
            .any(|path| path.ends_with("evidence/evidence-manifest.json")));
        assert!(
            detail.report["real_tool_scenarios"]["scenarios"][0]["changed_files"]
                .as_array()
                .is_some_and(Vec::is_empty)
        );
        let _ = std::fs::remove_dir_all(root);
    }

    #[test]
    fn controlled_eval_cancels_before_report_write() {
        let root =
            std::env::temp_dir().join(format!("cowd-harness-eval-cancel-{}", uuid::Uuid::new_v4()));
        let store = HarnessEvalReportStore::new(&root);
        let cancel = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(true));
        let record = run_eval_controlled(
            &store,
            HarnessEvalRunnerOptions {
                level: HarnessEvalLevel::Full,
                provider: None,
                budget: Some("low".to_string()),
                allow_real_model: false,
            },
            HarnessEvalRunControl::with_run_id("cancel-test").with_cancel(cancel),
        )
        .expect("cancelled eval");

        assert_eq!(record.run_id, "cancel-test");
        assert_eq!(record.status, "cancelled");
        assert!(record.report_id.is_none());
        assert!(store.list_reports().expect("reports").is_empty());
        assert_eq!(
            store
                .get_run("cancel-test")
                .expect("run")
                .expect("run exists")
                .status,
            "cancelled"
        );
        let _ = std::fs::remove_dir_all(root);
    }

    #[test]
    fn next_gen_harness_quick_eval_declares_plan_only_tool_lane() {
        let root = std::env::temp_dir().join(format!(
            "cowd-harness-eval-nextgen-{}",
            uuid::Uuid::new_v4()
        ));
        let store = HarnessEvalReportStore::new(&root);
        let record = run_eval(
            &store,
            HarnessEvalRunnerOptions {
                level: HarnessEvalLevel::Quick,
                provider: None,
                budget: Some("low".to_string()),
                allow_real_model: false,
            },
        )
        .expect("run eval");
        let detail = store
            .get_report(record.report_id.as_deref().expect("report id"))
            .expect("detail")
            .expect("report exists");
        assert_eq!(
            detail.report["next_gen_harness_closure"]["status"],
            "not_observed"
        );
        let tool_batch = detail.report["next_gen_harness_closure"]["scenarios"]
            .as_array()
            .expect("scenarios")
            .iter()
            .find(|scenario| scenario["scenario_id"] == "tool_batch_efficiency")
            .expect("tool batch scenario");
        assert_eq!(tool_batch["claims_tool_validation"], false);
        assert_eq!(tool_batch["tool_calls"], 0);
        let _ = std::fs::remove_dir_all(root);
    }

    #[test]
    fn deep_allow_real_without_provider_rounds_records_failed_run() {
        let root =
            std::env::temp_dir().join(format!("cowd-harness-eval-deep-{}", uuid::Uuid::new_v4()));
        let store = HarnessEvalReportStore::new(&root);
        let record = run_eval(
            &store,
            HarnessEvalRunnerOptions {
                level: HarnessEvalLevel::Deep,
                provider: Some("configured".to_string()),
                budget: Some("low".to_string()),
                allow_real_model: true,
            },
        )
        .expect("run eval");

        assert_eq!(record.status, "failed");
        let detail = store
            .get_report(record.report_id.as_deref().expect("report id"))
            .expect("detail")
            .expect("report exists");
        assert_eq!(detail.report["report_gate"]["status"], "failed");
        assert!(detail.report["report_gate"]["items"]
            .as_array()
            .expect("gate items")
            .iter()
            .any(
                |item| item["name"] == "real_model_claim_has_provider_rounds"
                    && item["status"] == "failed"
            ));
        let _ = std::fs::remove_dir_all(root);
    }
}

// Test only the original lifecycle with a pre-authorized strategy draft. Host
// authentication itself is exercised independently by the real exec/FD tests.
#[cfg(test)]
struct CompletionTest {
    report_root: std::path::PathBuf,
    path: std::path::PathBuf,
    revalidate_fail: bool,
    fail_after_write: bool,
    cancel_after_execute: Option<Arc<AtomicBool>>,
    cancel_on_validate: Option<Arc<AtomicBool>>,
    cancel_during_receipt: Option<Arc<AtomicBool>>,
}
#[cfg(test)]
thread_local! { static TEST_F_DRAFT:std::cell::RefCell<Option<EvalDraft>>=const {std::cell::RefCell::new(None)}; }

#[cfg(test)]
mod shared_lifecycle_tests {
    use super::*;
    struct ClearDraft;
    impl Drop for ClearDraft {
        fn drop(&mut self) {
            TEST_F_DRAFT.with(|slot| {
                slot.borrow_mut().take();
            });
        }
    }
    fn options() -> HarnessEvalRunnerOptions {
        HarnessEvalRunnerOptions {
            level: HarnessEvalLevel::Deep,
            provider: Some("no-provider-test".into()),
            budget: None,
            allow_real_model: true,
        }
    }
    fn install(root: &std::path::Path, fault: &str, flag: &Arc<AtomicBool>) -> ClearDraft {
        let mut report = if fault == "cancel-stage" {
            crate::report::u5_stage_tests::original_cancel_stage()
        } else {
            crate::report::u5_stage_tests::original_stage()
        };
        let host:crate::live_scenario_runner::U5Host=serde_json::from_value(json!({"nonce":"a".repeat(64),"launcher_pid":1,"launcher_start":1,"pid":2,"starttime":2,"listener_inode":1,"port":1,"candidate":"b".repeat(40),"source_sha256":"d".repeat(64),"namespace":"test-only-contract","base_url":"http://127.0.0.1:1","runtime_dev":1,"runtime_ino":1})).unwrap();
        report["u5_host"] = host.binding();
        let path = if fault == "missing-parent" {
            root.join("absent/receipt.json")
        } else {
            root.join("u5-inner-receipt.json")
        };
        let test = CompletionTest {
            report_root: root.join("reports"),
            path,
            revalidate_fail: fault == "revalidate",
            fail_after_write: fault == "partial-write",
            cancel_after_execute: (fault == "after-execute").then(|| flag.clone()),
            cancel_on_validate: (fault == "on-validate").then(|| flag.clone()),
            cancel_during_receipt: (fault == "during-receipt").then(|| flag.clone()),
        };
        TEST_F_DRAFT.with(|slot| {
            assert!(slot.borrow().is_none());
            *slot.borrow_mut() = Some(EvalDraft {
                report,
                stable_ai: stable_ai_report_for(&options()),
                u5_host: Some(host),
                completion_test: Some(test),
            });
        });
        ClearDraft
    }
    #[test]
    fn r203_shared_c_cli_uses_original_run_record_and_exact_pending_receipt() {
        let root = tempfile::tempdir().unwrap();
        let store = HarnessEvalReportStore::new(root.path().join("reports"));
        let flag = Arc::new(AtomicBool::new(false));
        let _clear = install(root.path(), "cancel-stage", &flag);
        let (record, disposition) = run_eval_cli(&store, options()).unwrap();
        assert_eq!(disposition, CliEvalDisposition::PendingOuterCleanup);
        assert_eq!(record.status, "gated");
        assert_eq!(
            record.total_tokens, None,
            "unknown cancelled usage is not zero"
        );
        let durable = store.get_run(&record.run_id).unwrap().unwrap();
        assert_eq!(durable.status, "gated");
        let receipt: Value = serde_json::from_slice(
            &std::fs::read(root.path().join("u5-inner-receipt.json")).unwrap(),
        )
        .unwrap();
        assert_eq!(receipt["scenario"], "live_u5_active_cancel_isolation");
        assert_eq!(receipt["run_id"], record.run_id);
        assert_eq!(receipt["usage"]["usage_status"], "unknown");
        assert_eq!(receipt["usage"]["total_tokens"], Value::Null);
        assert_ne!(
            receipt["disposition"], "passed",
            "outer V1 has not yet happened"
        );
    }

    #[test]
    fn shared_f_library_and_cli_have_identical_hardgates_and_original_run_records() {
        let mut observed = Vec::new();
        for cli in [false, true] {
            let root = tempfile::tempdir().unwrap();
            let store = HarnessEvalReportStore::new(root.path().join("reports"));
            let flag = Arc::new(AtomicBool::new(false));
            let _clear = install(root.path(), "none", &flag);
            let record = if cli {
                let (r, d) = run_eval_cli(&store, options()).unwrap();
                assert_eq!(d, CliEvalDisposition::PendingOuterCleanup);
                r
            } else {
                run_eval_controlled(
                    &store,
                    options(),
                    HarnessEvalRunControl::with_run_id("fixed-library-request"),
                )
                .unwrap()
            };
            assert_eq!(record.status, "gated");
            assert_eq!(record.provider_rounds, 2);
            assert_eq!(record.tool_calls, 2);
            assert_eq!(record.total_tokens, Some(10));
            if !cli {
                assert_eq!(record.run_id, "fixed-library-request");
            } else {
                assert!(record.run_id.starts_with("harness-eval-deep-"));
            }
            let report: Value = serde_json::from_slice(
                &std::fs::read(record.report_path.as_ref().unwrap()).unwrap(),
            )
            .unwrap();
            assert_eq!(report["run_id"], record.run_id);
            assert_eq!(report["status"], "pending_outer_cleanup");
            let receipt: Value = serde_json::from_slice(
                &std::fs::read(root.path().join("u5-inner-receipt.json")).unwrap(),
            )
            .unwrap();
            assert_eq!(receipt["run_id"], record.run_id);
            observed.push((
                report["report_gate"].clone(),
                record.status,
                record.provider_rounds,
                record.tool_calls,
                record.total_tokens,
            ));
        }
        assert_eq!(observed[0], observed[1]);
    }
    #[test]
    fn shared_f_cancellation_before_and_after_work_never_publishes_pending75() {
        for phase in [
            "before-execute",
            "after-execute",
            "on-validate",
            "during-receipt",
        ] {
            let root = tempfile::tempdir().unwrap();
            let store = HarnessEvalReportStore::new(root.path().join("reports"));
            let flag = Arc::new(AtomicBool::new(phase == "before-execute"));
            let _clear = install(root.path(), phase, &flag);
            let (record, disposition) = run_eval_owned(
                &store,
                options(),
                HarnessEvalRunControl::with_run_id(format!("cancel-{phase}")).with_cancel(flag),
            )
            .unwrap();
            assert_eq!(record.status, "cancelled", "{phase}");
            assert_eq!(disposition, CliEvalDisposition::Finished);
            assert!(!root.path().join("u5-inner-receipt.json").exists());
            assert!(!std::fs::read_dir(root.path()).unwrap().any(|e| e
                .unwrap()
                .file_name()
                .to_string_lossy()
                .ends_with(".staged")));
            if phase == "before-execute" {
                assert!(TEST_F_DRAFT.with(|slot| slot.borrow().is_some()));
                assert!(record.report_path.is_none());
            } else {
                assert!(record.report_path.is_some());
            }
        }
    }
    #[test]
    fn shared_f_host_or_receipt_failure_cannot_leave_a_pending_terminal_record() {
        for fault in [
            "revalidate",
            "missing-parent",
            "partial-write",
            "failed-hardgate",
        ] {
            let root = tempfile::tempdir().unwrap();
            let store = HarnessEvalReportStore::new(root.path().join("reports"));
            let flag = Arc::new(AtomicBool::new(false));
            let _clear = install(root.path(), fault, &flag);
            if fault == "failed-hardgate" {
                TEST_F_DRAFT.with(|slot| {
                    slot.borrow_mut().as_mut().unwrap().report["live_gateway_scenarios"]
                        ["scenarios"][0]["sessions"][0]["status"] = json!("failed")
                });
            }
            let (record, disposition) = run_eval_cli(&store, options()).unwrap();
            assert_eq!(record.status, "failed", "{fault}");
            assert_eq!(disposition, CliEvalDisposition::Finished);
            assert!(!root.path().join("u5-inner-receipt.json").exists());
            assert!(!std::fs::read_dir(root.path()).unwrap().any(|e| e
                .unwrap()
                .file_name()
                .to_string_lossy()
                .ends_with(".staged")));
            let persisted = store.get_run(&record.run_id).unwrap().unwrap();
            assert_eq!(persisted.status, "failed");
        }
    }
}
