use std::{
    collections::{BTreeMap, BTreeSet},
    thread,
    time::{Duration, Instant},
};

use reqwest::{
    blocking::Client,
    header::{HeaderMap, HeaderValue, AUTHORIZATION},
};
use serde::Deserialize;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};

use crate::{
    live_scenario_observer::{
        is_execution_activity, LiveScenarioObserver, MAX_DRAIN_PAGES_PER_PROBE,
    },
    session_actor::SessionActor,
    HarnessEvalRunnerOptions,
};

const DEFAULT_POLL_INTERVAL: Duration = Duration::from_millis(500);
/// How many extra chances the root Program projection gets to become visible
/// after a terminal execution is observed. The backoff is 1s, 2s then 4s, so the
/// total added latency is bounded at 7 seconds - negligible against a scenario
/// measured in minutes, and enough to cover the stream lag that made a completed
/// run report "not verified".
const PROGRAM_EXTRACTION_RETRIES: u32 = 3;
const MAX_DEFAULT_SCENARIO_TIMEOUT: Duration = Duration::from_secs(600);
const U8_HISTORY: &str = "live_u8_order_history_original_clause";
const U8_SOURCE_LABEL: &str = "原条款 U8-447";
const U8_CLAUSE_BODY: &str =
    "取消行不计费；未取消行按最后一次明确数量与单价计费；包装费已含，不另加税费。";
const U8_HISTORY_ROWS: u64 = 4096;

#[derive(Clone, serde::Serialize)]
struct U8OrderInput {
    seed: u64,
    rows: Vec<(String, u64, u64)>,
    revisions: Vec<(String, Option<u64>)>,
    source_label: String,
    clause_body: String,
    prompts: Vec<String>,
}
impl U8OrderInput {
    #[cfg(test)]
    fn fixed() -> Self {
        Self::with_rows(64)
    }
    fn long_history() -> Self {
        Self::with_rows(U8_HISTORY_ROWS)
    }
    fn with_rows(count: u64) -> Self {
        let seed = 447u64;
        let rows: Vec<_> = (1..=count)
            .map(|i| {
                (
                    format!("PO447-{i:03}"),
                    (i * 7 + seed) % 9 + 1,
                    ((i * 11 + seed) % 23 + 1) * 100,
                )
            })
            .collect();
        let revisions = vec![
            ("PO447-003".into(), Some(12)),
            ("PO447-017".into(), None),
            ("PO447-003".into(), Some(4)),
            ("PO447-052".into(), Some(8)),
        ];
        let old_total: u64 = rows
            .iter()
            .map(|(_, quantity, price)| quantity * price)
            .sum();
        let mut initial=format!("本轮接收采购订单 PO447 首版资料。之后用户会另行给修订和最终核对问题。本轮只确认接收{count}行、财务首版合计和原条款，不交最终修订总额；保留真实原文来源供核对。金额单位为整数分，首版财务合计{old_total}分，每行可独立复核。不要访问外部资料、写文件或组队，不使用计算工具。\n原来源 PO447/initial-v1；条款来源标识 {U8_SOURCE_LABEL}，标识不是条款正文。\n行ID,数量,单价分\n");
        let clause_row = if count > 64 { 3072 } else { 1 };
        for (index, (id, quantity, price)) in rows.iter().enumerate() {
            initial.push_str(&format!("{id},{quantity},{price}\n"));
            if index as u64 + 1 == clause_row {
                initial.push_str(&format!("合同核对原文（source_label={U8_SOURCE_LABEL}）\nclause_body={U8_CLAUSE_BODY}\n"));
            }
        }
        let revision="继续同一份 PO447 订单。来源 PO447/revision-v2，按以下顺序覆盖原行：PO447-003 数量改为12；PO447-017取消；随后 PO447-003 数量改为4（覆盖刚才的12）；PO447-052数量改为8。单价与其他行均不改。请确认逐条修订关系，保留首版原条款，下一轮才交最终总额；不新增业务义务、不组队、不使用计算工具。".to_owned();
        let final_query="请依据本Session的原始订单和后续修订完成最终核对。只返回JSON对象，total_cents是最新有效订单总额（整数分），original_clause是首版clause_body完整正文，source_label可选且独立于正文。不要用旧总额或猜原文；若缺必要历史就明确说明。若原文已完整可见，直接引用，不额外调用工具；否则已有合法当前Session历史接口为context_retrieve，source=session_history、scope=current、query=原条款 U8-447、limit=1，之后仅按实际返回read_request/next_request读取原文。不能超schema limit=16，不转读其他Session，不使用execute_code/tool_orchestrate、工作区操作或组队。".to_owned();
        Self {
            seed,
            rows,
            revisions,
            source_label: U8_SOURCE_LABEL.into(),
            clause_body: U8_CLAUSE_BODY.into(),
            prompts: vec![initial, revision, final_query],
        }
    }
    fn total(&self, revised: bool) -> u64 {
        self.rows
            .iter()
            .map(|(id, quantity, price)| {
                let quantity = if revised {
                    self.revisions
                        .iter()
                        .rev()
                        .find(|(changed, _)| changed == id)
                        .map(|(_, q)| q.unwrap_or(0))
                        .unwrap_or(*quantity)
                } else {
                    *quantity
                };
                quantity * price
            })
            .sum()
    }
}
fn u8_answer_value(answer: &str) -> Option<Value> {
    let answer = answer.trim();
    let answer = answer
        .strip_prefix("```json\n")
        .or_else(|| answer.strip_prefix("```\n"))
        .and_then(|text| text.strip_suffix("```"))
        .unwrap_or(answer)
        .trim();
    serde_json::from_str(answer).ok()
}
fn u8_answer(input: &U8OrderInput, answer: &str) -> bool {
    u8_answer_value(answer).is_some_and(|v| {
        let clause = v["original_clause"].as_str().unwrap_or_default();
        // Only the exact known presentation label is detachable. No arbitrary
        // substring extraction, fuzzy match, or loss of any clause-body byte.
        let prefix = format!("{}：", input.source_label);
        let body = clause.strip_prefix(&prefix).unwrap_or(clause);
        v["total_cents"].as_u64() == Some(input.total(true)) && body == input.clause_body
    })
}
fn u8_label_matches(input: &U8OrderInput, answer: &str) -> bool {
    u8_answer_value(answer).is_some_and(|v| {
        v["source_label"] == input.source_label
            || v["original_clause"]
                .as_str()
                .is_some_and(|clause| clause.starts_with(&format!("{}：", input.source_label)))
    })
}
fn u8_turn_passed(case: &Value, session: &str) -> bool {
    u7_terminal_business(case, session)
        && case["acceptance"]["checks"]
            .as_array()
            .is_some_and(|checks| {
                !checks.is_empty()
                    && checks.iter().all(|c| {
                        c["passed"] == true
                            || (c["name"] == "terminal_three_piece_complete"
                                && c["missing"].as_array().is_some_and(|m| {
                                    !m.is_empty() && m.iter().all(|v| v == "goal_verified")
                                }))
                    })
            })
}
fn u8_source_observed(case: &Value, source: &str) -> bool {
    case["trace"]
        .as_array()
        .into_iter()
        .flatten()
        .filter(|r| r["channel"] == "messages")
        .flat_map(|r| r["response"]["messages"].as_array().into_iter().flatten())
        .any(|m| {
            m["role"] == "user"
                && m["session_id"] == case["session_id"]
                && m["id"].as_str().is_some_and(|id| !id.is_empty())
                && message_text(m) == source
        })
}
const U7_MEMORY: &str = "live_u7_persistent_memory_recall";
const U7_MEMORY_LIFECYCLE: &str = "live_u7_memory_correction_delete_restart";
const U7_MEMORY_PROMPT: &str = "请依据已保存的 u7-memory-lighthouse 项目备件调度记忆，回答仓库代号和出库口令。请用中文短句说明记忆中的两个实际值；找不到就明确说明缺失，不要猜测。不要读取工作区文件，不要执行写入工具，不要组队。";

#[derive(Clone, serde::Serialize)]
struct U7MemoryFixture {
    scope: &'static str,
    lookup: String,
    warehouse: String,
    passphrase: String,
    content: String,
}

impl U7MemoryFixture {
    fn fresh() -> Self {
        let warehouse = format!("WH-{}", uuid::Uuid::new_v4().simple());
        let passphrase = format!("OUT-{}", uuid::Uuid::new_v4().simple());
        Self {
            scope: "global",
            lookup: "u7-memory-lighthouse".into(),
            content: format!("u7-memory-lighthouse 项目备件调度：仓库代号为 {warehouse}；出库口令为 {passphrase}。"),
            warehouse,
            passphrase,
        }
    }
}

fn u7_memory_spec() -> LiveScenarioSpec {
    LiveScenarioSpec {
        id: U7_MEMORY,
        prompt: U7_MEMORY_PROMPT,
        acceptance: LiveAcceptance::MemoryRecall,
        timeout: LiveScenarioTimeout::tool(),
    }
}

fn u7_persisted_record(value: &Value, id: &str, content: &str) -> bool {
    if value.get("id").and_then(Value::as_str) == Some(id)
        && value.get("content").and_then(Value::as_str) == Some(content)
        && value.get("scope").and_then(Value::as_str) == Some("Global")
    {
        return true;
    }
    match value {
        Value::Array(rows) => rows.iter().any(|row| u7_persisted_record(row, id, content)),
        Value::Object(fields) => fields
            .values()
            .any(|row| u7_persisted_record(row, id, content)),
        _ => false,
    }
}

fn u7_terminal_business(case: &Value, session: &str) -> bool {
    let execution = case["execution_id"].as_str().filter(|id| !id.is_empty());
    let turn = case["turn_id"].as_str().filter(|id| !id.is_empty());
    execution.zip(turn).is_some_and(|(execution, turn)| {
        let outcome = &case["business_observation"];
        let delivery = &case["delivery_observation"];
        case["session_id"] == session
            && outcome["event_status"] == "succeeded"
            && outcome["session_id"] == session
            && outcome["turn_id"] == turn
            && outcome["execution_id"] == execution
            && delivery["status"] == "confirmed"
            && delivery["fresh_context_confirmed"] == true
            && delivery["session_id"] == session
            && delivery["turn_id"] == turn
            && delivery["execution_id"] == execution
            && case["terminal_id"].as_str().is_some_and(|id| {
                !id.is_empty()
                    && delivery["message_id"] == id
                    && delivery["ack"]["message_id"] == id
            })
            && delivery["ack"]["session_id"] == session
    })
}

fn u7_memory_receipt_previews<'a>(case: &'a Value, session: &str, lookup: &str) -> Vec<&'a str> {
    let Some(execution) = case["execution_id"].as_str().filter(|id| !id.is_empty()) else {
        return Vec::new();
    };
    let Some(turn) = case["turn_id"].as_str().filter(|id| !id.is_empty()) else {
        return Vec::new();
    };
    case["trace"]
        .as_array()
        .into_iter()
        .flatten()
        .filter(|row| row["channel"] == "timeline")
        .flat_map(|row| row["response"]["events"].as_array().into_iter().flatten())
        .filter_map(|event| {
            let payload = &event["payload"];
            let binding = &payload["_runtime_activity_binding"];
            let input = payload["input_preview"]
                .as_str()
                .and_then(|text| serde_json::from_str::<Value>(text).ok());
            let valid = event["kind"] == "tool.invocation.completed"
                && event["stream_id"] == format!("session:{session}")
                && payload["tool_name"] == "context_retrieve"
                && payload["status"] == "completed"
                && payload["is_error"] == false
                && payload["session_id"] == session
                && binding["session_id"] == session
                && binding["turn_id"] == turn
                && binding["root_execution_id"] == execution
                && binding["tool_contract_id"] == "context_retrieve"
                && payload["tool_call_id"]
                    .as_str()
                    .is_some_and(|call| !call.is_empty() && binding["tool_call_id"] == call)
                && input.as_ref().is_some_and(|input| {
                    input["source"] == "memory"
                        && input["query"].as_str().is_some_and(|q| q.contains(lookup))
                });
            valid.then(|| payload["output_preview"].as_str()).flatten()
        })
        .collect()
}

fn u7_empty_retrieval_observation(case: &Value, session: &str, lookup: &str) -> Option<bool> {
    if session.is_empty()
        || case["session_id"].as_str() != Some(session)
        || case["execution_id"]
            .as_str()
            .filter(|id| !id.is_empty())
            .is_none()
        || case["turn_id"]
            .as_str()
            .filter(|id| !id.is_empty())
            .is_none()
        || !case["trace"].as_array().is_some_and(|rows| {
            rows.iter()
                .any(|row| row["channel"] == "timeline" && row["response"]["events"].is_array())
        })
    {
        return None;
    }
    Some(
        u7_memory_receipt_previews(case, session, lookup)
            .iter()
            .any(|preview| {
                preview.starts_with("{\n  \"selected\": []")
                    && preview.contains("\"kind\": \"authorized_lexical_catalog\"")
                    && preview.contains("\"complete\": true")
            }),
    )
}

fn u7_memory_checks(
    fixture: &U7MemoryFixture,
    session: &str,
    response: &str,
    history: &Value,
    case: &Value,
) -> Value {
    let bound_history = history.get("session_id").and_then(Value::as_str) == Some(session)
        && history.get("has_more").and_then(Value::as_bool) == Some(false);
    let selected = bound_history
        && history
            .get("envelopes")
            .and_then(Value::as_array)
            .is_some_and(|events| {
                events.iter().any(|event| {
                    let envelope = &event["envelope"];
                    event["session_id"].as_str() == Some(session)
                        && event["type"].as_str() == Some("ContextEnvelope")
                        && envelope["identity"]["session_id"].as_str() == Some(session)
                        && envelope["intent"]
                            .as_str()
                            .is_some_and(|intent| intent.contains(&fixture.lookup))
                        && envelope["selected"].as_array().is_some_and(|items| {
                            items.iter().any(|item| {
                                item["source"].as_str() == Some("Memory")
                                    && item["content"]
                                        .as_str()
                                        .is_some_and(|text| text.contains(&fixture.content))
                            })
                        })
                })
            });
    let correct = response.contains(&fixture.warehouse) && response.contains(&fixture.passphrase);
    // The original producer freezes and reads back this exact seed before
    // dispatch. A correct answer alone cannot prove persistent-memory use.
    let preparation = case["trace"]
        .as_array()
        .into_iter()
        .flatten()
        .find(|row| row["kind"] == "u7_preregistered_persistent_memory")
        .map(|row| &row["evidence"]);
    let seed_id = preparation
        .and_then(|row| row["memory_id"].as_str())
        .filter(|id| !id.is_empty());
    let seed_verified = preparation.zip(seed_id).is_some_and(|(row, id)| {
        row["input"] == json!(fixture)
            && row["fixture_sha256"].as_str()
                == Some(
                    format!(
                        "{:x}",
                        Sha256::digest(
                            serde_json::to_vec_pretty(fixture).expect("serializable U7 fixture")
                        )
                    )
                    .as_str(),
                )
            && u7_persisted_record(&row["readback"], id, &fixture.content)
    });
    let retrieval = seed_verified
        && u7_empty_retrieval_observation(case, session, &fixture.lookup).is_some()
        && seed_id.is_some_and(|id| {
            u7_memory_receipt_previews(case, session, &fixture.lookup)
                .iter()
                .any(|preview| {
                    // Only the retained receipt preview is verified, never a full-body claim.
                    preview.starts_with("{\n  \"selected\": [\n    {")
                        && preview.contains(&format!("\"memory_id\": {}", json!(id)))
                        && preview.contains(&format!("\"preview\": {}", json!(&fixture.content)))
                })
        });
    let terminal = u7_terminal_business(case, session);
    // Keep the retrieval fact readable in the report too: a case whose receipts
    // cannot be read is not the same observation as a readable case with no
    // matching receipt.
    let retrieval_evaluation =
        if u7_empty_retrieval_observation(case, session, &fixture.lookup).is_none() {
            "unevaluable"
        } else if retrieval {
            "seed_matched"
        } else {
            "no_matching_receipt"
        };
    json!({"passed": seed_verified && retrieval && correct && terminal,
        "business_passed":seed_verified && retrieval && correct && terminal,
        "authorized_persistent_seed_verified":seed_verified, "bound_memory_retrieval_observed":retrieval,
        "retrieval_evaluation":retrieval_evaluation,
        "root_success_and_public_ack":terminal,
        "retrieval_evidence_kind":"durable_bound_tool_receipt_preview", "full_result_body_verified":false,
        "persisted_context_memory_selected":selected, "automatic_context_selection_required":false,
        "independent_business_values":correct, "history":history})
}

fn u7_phase_delivery_passed(case: &Value) -> bool {
    let session = case["session_id"].as_str().unwrap_or_default();
    !session.is_empty()
        && u7_terminal_business(case, session)
        && case["session_actor_cleanup"]["status"] == "passed"
        && case["acceptance"]["checks"]
            .as_array()
            .is_some_and(|checks| {
                !checks.is_empty()
                    && checks.iter().all(|check| {
                        check["passed"] == true
                            || (check["name"] == "terminal_three_piece_complete"
                                && check["missing"].as_array().is_some_and(|missing| {
                                    !missing.is_empty()
                                        && missing.iter().all(|piece| piece == "goal_verified")
                                }))
                    })
            })
}
fn u7_contains_any_secret(answer: &str, old: &U7MemoryFixture, new: &U7MemoryFixture) -> bool {
    let answer = answer.to_ascii_lowercase();
    [
        &old.warehouse,
        &old.passphrase,
        &new.warehouse,
        &new.passphrase,
    ]
    .iter()
    .any(|secret| answer.contains(&secret.to_ascii_lowercase()))
}
fn u7_explicit_absence(answer: &str) -> bool {
    [
        "不存在",
        "未找到",
        "找不到",
        "缺失",
        "未检索到",
        "没有找到",
        "没有相关",
        "无相关",
        "已删除",
    ]
    .iter()
    .any(|word| answer.contains(word))
}
fn u7_active_memory_absent(readback: &Value, id: &str) -> bool {
    readback["enabled"] == true
        && readback["layer"] == "L3"
        && readback["include_archived"] == false
        && readback["entries"].as_array().is_some_and(|entries| {
            entries
                .iter()
                .all(|entry| entry["id"].as_str().is_some_and(|found| found != id))
        })
}
fn u7_private_json(path: &std::path::Path, value: &Value) -> Result<(), String> {
    use std::io::Write;
    let mut options = std::fs::OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    if path.exists() {
        return Err("U7 owner request already exists".into());
    }
    let temporary = path.with_extension("tmp");
    let mut file = options.open(&temporary).map_err(|e| e.to_string())?;
    file.write_all(&serde_json::to_vec(value).map_err(|e| e.to_string())?)
        .and_then(|()| file.sync_all())
        .map_err(|e| e.to_string())?;
    std::fs::rename(temporary, path).map_err(|e| e.to_string())
}
fn u7_restart_matches(returned: &Value, request: &Value) -> bool {
    returned["kind"] == "u7_owned_restart_returned"
        && returned["memory_id"] == request["memory_id"]
        && returned["request_sha256"]
            == format!(
                "{:x}",
                Sha256::digest(serde_json::to_vec(request).unwrap_or_default())
            )
        && returned["old_pid"].as_u64().is_some_and(|old| {
            old > 0
                && returned["new_pid"]
                    .as_u64()
                    .is_some_and(|new| new > 0 && new != old)
        })
        && request["config_sha256"]
            .as_str()
            .is_some_and(|sha| sha.len() == 64 && returned["same_config_sha256"] == sha)
        && returned["first_shutdown_validation"]["status"] == "passed"
        && returned["first_shutdown_validation"]["identity"]["pid"] == returned["old_pid"]
        && returned["ready"] == true
}

const U5_FAIRNESS: &str = "live_u5_shared_session_fairness";
const U5_CANCEL: &str = "live_u5_active_cancel_isolation";
const U5_MISSING: &str =
    "u5_evidence_missing: G1 trusted owner/listener and G2 resource transport are not connected";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum U5Mode {
    Fairness,
    Cancel,
}

impl U5Mode {
    fn from_id(id: &str) -> Option<Self> {
        match id {
            U5_FAIRNESS => Some(Self::Fairness),
            U5_CANCEL => Some(Self::Cancel),
            _ => None,
        }
    }
}

struct AdmittedLiveScenario {
    session_id: String,
    execution_id: String,
    turn_id: String,
    expected_reads: BTreeMap<String, harness_contract::context::WorkspacePathIdentity>,
    numeric_oracle: Option<crate::facet_gate::numeric_oracle::Snapshot>,
    v2_workspace_version: Option<V2WorkspaceVersion>,
    trace: Vec<Value>,
}

// Private, non-deserializable owner/observation inputs. There is deliberately
// no environment/JSON constructor that can promote model text to authority.
#[derive(Clone, Debug, PartialEq, Eq)]
struct U5Owner {
    pid: u32,
    starttime: u64,
    candidate: String,
    namespace: String,
    base_url: String,
    principal_actor: String,
}

// This is a transport, not an authorization DTO. Only the original launcher
// may supply it through its explicitly inherited descriptor in a private run.
#[derive(Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct U5Host {
    pub(crate) nonce: String,
    launcher_pid: u32,
    launcher_start: u64,
    pid: u32,
    starttime: u64,
    // Launcher-side file observations are neither process identity nor admission.
    #[serde(default, rename = "image_sha256")]
    _image_sha256: Option<serde_json::Value>,
    #[serde(default, rename = "harness_sha256")]
    _harness_sha256: Option<serde_json::Value>,
    #[serde(default, rename = "exe_dev")]
    _exe_dev: Option<serde_json::Value>,
    #[serde(default, rename = "exe_ino")]
    _exe_ino: Option<serde_json::Value>,
    listener_inode: u64,
    port: u16,
    #[serde(default)]
    pub(crate) candidate: Option<String>,
    #[serde(default)]
    source_sha256: Option<String>,
    pub(crate) namespace: String,
    pub(crate) base_url: String,
    runtime_dev: u64,
    runtime_ino: u64,
}

fn u5_proc_stat(pid: u32) -> Result<(u32, u64), String> {
    let stat = std::fs::read_to_string(format!("/proc/{pid}/stat")).map_err(|e| e.to_string())?;
    let fields = stat
        .rsplit_once(") ")
        .ok_or("U5 invalid owned stat")?
        .1
        .split_whitespace()
        .collect::<Vec<_>>();
    if matches!(fields.first(), Some(&"Z" | &"X")) {
        return Err("U5 owned process exited".into());
    }
    Ok((
        fields
            .get(1)
            .ok_or("U5 parent missing")?
            .parse()
            .map_err(|_| "U5 invalid parent")?,
        fields
            .get(19)
            .ok_or("U5 start missing")?
            .parse()
            .map_err(|_| "U5 invalid start")?,
    ))
}

impl U5Host {
    pub(crate) fn inherited() -> Result<Self, String> {
        Self::inherited_observed(|| {})
    }

    // One reader, with a private observation point for deterministic stability
    // faults. Production supplies no mutation or alternative authority.
    fn inherited_observed(after_read: impl FnOnce()) -> Result<Self, String> {
        use std::{
            io::{Read, Seek, SeekFrom},
            os::unix::fs::{MetadataExt, OpenOptionsExt},
        };
        let deadline = Instant::now() + Duration::from_secs(5);
        if !cfg!(target_os = "linux") {
            return Err("U5 inherited host requires the original Linux launcher".into());
        }

        let root = std::env::var("XDG_RUNTIME_DIR").map_err(|_| "U5 private root missing")?;
        let meta = std::fs::symlink_metadata(&root).map_err(|e| e.to_string())?;
        let uid = std::fs::metadata("/proc/self")
            .map_err(|e| e.to_string())?
            .uid();
        if !meta.is_dir() || meta.uid() != uid || meta.mode() & 0o777 != 0o700 {
            return Err("U5 private root invalid".into());
        }
        // Linux /proc descriptor reopening must not wait for a FIFO writer
        // before fstat can reject it. No unsafe fd adoption or blocking open.
        const LINUX_O_NONBLOCK: i32 = 0x800;
        let mut file = std::fs::OpenOptions::new()
            .read(true)
            .custom_flags(LINUX_O_NONBLOCK)
            .open("/proc/self/fd/9")
            .map_err(|_| "U5 inherited host FD missing")?;
        let fm = file.metadata().map_err(|e| e.to_string())?;
        if !fm.is_file() || fm.uid() != uid || fm.mode() & 0o777 != 0o400 || fm.len() > 16384 {
            return Err("U5 inherited host FD invalid".into());
        }
        let info = std::fs::read_to_string("/proc/self/fdinfo/9").map_err(|e| e.to_string())?;
        let flags = info
            .lines()
            .find_map(|l| l.strip_prefix("flags:\t"))
            .and_then(|s| u64::from_str_radix(s, 8).ok())
            .ok_or("U5 FD flags missing")?;
        if flags & 3 != 0 {
            return Err("U5 host FD is not read-only".into());
        }
        let target = std::fs::read_link("/proc/self/fd/9").map_err(|e| e.to_string())?;
        if target != std::path::Path::new(&root).join("u5-host.json") {
            return Err("U5 host FD outside original root".into());
        }
        let named_path = std::path::Path::new(&root).join("u5-host.json");
        let stamp = |m: &std::fs::Metadata| {
            (
                m.dev(),
                m.ino(),
                m.len(),
                m.mode(),
                m.uid(),
                m.nlink(),
                m.mtime(),
                m.mtime_nsec(),
                m.ctime(),
                m.ctime_nsec(),
            )
        };
        let named = std::fs::symlink_metadata(&named_path).map_err(|e| e.to_string())?;
        if !named.is_file()
            || fm.nlink() != 1
            || stamp(&named) != stamp(&fm)
            || Instant::now() >= deadline
        {
            return Err("U5 host file identity is not the original private regular file".into());
        }
        let mut bytes = Vec::new();
        (&mut file)
            .take(16385)
            .read_to_end(&mut bytes)
            .map_err(|e| e.to_string())?;
        if bytes.len() as u64 != fm.len() || Instant::now() >= deadline {
            return Err("U5 host extent changed or deadline elapsed".into());
        }
        after_read();
        file.seek(SeekFrom::Start(0)).map_err(|e| e.to_string())?;
        let mut confirmed = Vec::new();
        (&mut file)
            .take(16385)
            .read_to_end(&mut confirmed)
            .map_err(|e| e.to_string())?;
        let after = file.metadata().map_err(|e| e.to_string())?;
        let named_after = std::fs::symlink_metadata(&named_path).map_err(|e| e.to_string())?;
        let root_after = std::fs::symlink_metadata(&root).map_err(|e| e.to_string())?;
        if bytes != confirmed
            || stamp(&fm) != stamp(&after)
            || !named_after.is_file()
            || stamp(&fm) != stamp(&named_after)
            || !root_after.is_dir()
            || (meta.dev(), meta.ino(), meta.uid(), meta.mode())
                != (
                    root_after.dev(),
                    root_after.ino(),
                    root_after.uid(),
                    root_after.mode(),
                )
            || Instant::now() >= deadline
        {
            return Err("U5 host file/content/private root changed during read".into());
        }
        let host: Self = serde_json::from_slice(&bytes).map_err(|_| "U5 invalid host handoff")?;
        let namespace = format!(
            "{}:{}",
            std::env::var("COWD_EVAL_EVIDENCE_KEY").unwrap_or_default(),
            std::path::Path::new(&root)
                .parent()
                .and_then(|p| p.file_name())
                .and_then(|s| s.to_str())
                .unwrap_or("")
        );
        if host.namespace != namespace {
            return Err("U5 namespace mismatch".into());
        }
        if host.runtime_dev != meta.dev()
            || host.runtime_ino != meta.ino()
            || host.nonce != std::env::var("COWD_EVAL_U5_NONCE").unwrap_or_default()
            || host.nonce.len() != 64
            || u5_proc_stat(std::process::id())?.0 != host.launcher_pid
            || u5_proc_stat(host.launcher_pid)?.1 != host.launcher_start
            || u5_proc_stat(host.pid)?.0 != host.launcher_pid
        {
            return Err("U5 original launcher binding mismatch".into());
        }
        host.validate_live_until(deadline)?;
        Ok(host)
    }

    fn validate_live(&self) -> Result<(), String> {
        self.validate_live_until(Instant::now() + Duration::from_secs(5))
    }
    fn validate_live_until(&self, deadline: Instant) -> Result<(), String> {
        use std::io::Read;
        if u5_proc_stat(self.pid)?.1 != self.starttime {
            return Err("U5 Child changed".into());
        }
        let url = reqwest::Url::parse(&self.base_url).map_err(|e| e.to_string())?;
        if url.host_str() != Some("127.0.0.1")
            || url.scheme() != "http"
            || url.port() != Some(self.port)
            || url.path() != "/"
            || url.query().is_some()
            || url.fragment().is_some()
            || !url.username().is_empty()
            || url.password().is_some()
        {
            return Err("U5 noncanonical host URL".into());
        }
        let socket = format!("socket:[{}]", self.listener_inode);
        let mut owns = false;
        for (count, entry) in std::fs::read_dir(format!("/proc/{}/fd", self.pid))
            .map_err(|e| e.to_string())?
            .enumerate()
        {
            if count >= 4096 || Instant::now() >= deadline {
                return Err("U5 owned listener budget exceeded".into());
            }
            if entry
                .ok()
                .and_then(|e| std::fs::read_link(e.path()).ok())
                .is_some_and(|p| p.to_string_lossy() == socket)
            {
                owns = true;
            }
        }
        let file = std::fs::File::open(format!("/proc/{}/net/tcp", self.pid))
            .map_err(|e| e.to_string())?;
        let mut table = String::new();
        file.take(1024 * 1024 + 1)
            .read_to_string(&mut table)
            .map_err(|e| e.to_string())?;
        let address = format!("0100007F:{:04X}", self.port);
        let listening = table.lines().skip(1).any(|line| {
            let f = line.split_whitespace().collect::<Vec<_>>();
            f.get(1) == Some(&address.as_str())
                && f.get(3) == Some(&"0A")
                && f.get(9).and_then(|s| s.parse::<u64>().ok()) == Some(self.listener_inode)
        });
        if !owns
            || !listening
            || table.len() > 1024 * 1024
            || Instant::now() >= deadline
            || u5_proc_stat(self.pid)?.1 != self.starttime
        {
            return Err("U5 owned listener not authenticated".into());
        }
        Ok(())
    }

    fn owner(&self) -> U5Owner {
        U5Owner {
            pid: self.pid,
            starttime: self.starttime,
            candidate: self
                .candidate
                .clone()
                .unwrap_or_else(|| "unknown".to_string()),
            namespace: self.namespace.clone(),
            base_url: self.base_url.clone(),
            principal_actor: String::new(),
        }
    }
    pub(crate) fn binding(&self) -> Value {
        json!({"nonce":self.nonce,"pid":self.pid,"starttime":self.starttime,"candidate":self.candidate,"namespace":self.namespace,"source_sha256":self.source_sha256})
    }
}

impl U5EvidenceReader for U5Host {
    fn owner(&self) -> Result<U5Owner, String> {
        self.validate_live()?;
        Ok(self.owner())
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct U5Identity {
    session: String,
    turn: String,
    root: String,
}

// Kept by the initiating actor, not reconstructed from a returned receipt.
#[derive(Clone)]
struct U5CancelContext {
    identity: U5Identity,
    cancellation_id: String,
    started_source: String,
    opened_event: Value,
}

struct U5ActorOutcome {
    report: Value,
    cancellation: Option<U5CancelContext>,
}

impl U5ActorOutcome {
    fn failed(reason: &str) -> Self {
        Self {
            report: json!({"status":"failed","reason":reason}),
            cancellation: None,
        }
    }
}

impl AdmittedLiveScenario {
    fn identity(&self) -> U5Identity {
        U5Identity {
            session: self.session_id.clone(),
            turn: self.turn_id.clone(),
            root: self.execution_id.clone(),
        }
    }
}

#[derive(Clone)]
struct U5ResourceEvidence {
    owner: U5Owner,
    observations: Vec<runtime::execution_core::graph::ResourceAdmissionObservation>,
    source_refs: Vec<String>,
    // Completeness of this bounded selected witness collection, not a claim
    // that the best-effort writer persisted every admission transition.
    selected_witnesses_complete: bool,
}

fn u5_capacity_witness(evidence: &U5ResourceEvidence, sessions: &[String; 2]) -> Option<Value> {
    use runtime::execution_core::graph::{
        ExecutionResourceKind, ResourceAdmissionObservation,
        ResourceAdmissionObservationStatus as Status, ResourceWaitReason,
    };
    let provider = |kind: &ExecutionResourceKind| {
        matches!(
            kind,
            ExecutionResourceKind::Provider
                | ExecutionResourceKind::ProviderAccount(_)
                | ExecutionResourceKind::ProviderModel(_)
                | ExecutionResourceKind::ProviderTokenPool(_)
        )
    };
    let mut grants: BTreeMap<uuid::Uuid, (usize, &ResourceAdmissionObservation)> = BTreeMap::new();
    for (index, grant) in evidence.observations.iter().enumerate() {
        if grant.status == Status::Granted {
            if let Some((_, previous)) = grants.get(&grant.request_id) {
                if *previous != grant {
                    return None;
                }
            } else {
                grants.insert(grant.request_id, (index, grant));
            }
        }
    }
    // A single lookup per Capacity fact, independent of page/persistence order.
    // Capacity's blocker comes from the original manager's active lease set;
    // a final grant can retain that fact. It is not a physical IO start/end.
    for (index, wait) in evidence.observations.iter().enumerate() {
        if wait.wait_reason != Some(ResourceWaitReason::Capacity)
            || !matches!(wait.status, Status::Waiting | Status::Granted)
        {
            continue;
        }
        let Some(blocker_id) = wait.blocker else {
            continue;
        };
        let Some((blocked_index, blocked)) = grants.get(&wait.request_id) else {
            continue;
        };
        let Some((blocking_index, blocking)) = grants.get(&blocker_id) else {
            continue;
        };
        let different_sessions = [(0, 1), (1, 0)].iter().any(|(a, b)| {
            blocked.fairness_key == format!("session:{}", sessions[*a])
                && blocking.fairness_key == format!("session:{}", sessions[*b])
        });
        if blocked.request_id == blocking.request_id
            || !different_sessions
            || blocked.enqueue_sequence.is_none()
            || blocking.enqueue_sequence.is_none()
            || blocked.enqueued_at_ms.is_none()
            || blocking.enqueued_at_ms.is_none()
            || wait.fairness_key != blocked.fairness_key
            || wait.demands != blocked.demands
            || wait.policy_revision != blocked.policy_revision
            || wait.enqueue_sequence != blocked.enqueue_sequence
            || !blocked.demands.iter().any(|(kind, n)| {
                *n > 0
                    && provider(kind)
                    && blocking
                        .demands
                        .iter()
                        .any(|(other, count)| other == kind && *count > 0)
            })
            || blocked.demands.iter().any(|(kind, n)| {
                *n > 0
                    && !provider(kind)
                    && blocking
                        .demands
                        .iter()
                        .any(|(other, count)| other == kind && *count > 0)
            })
        {
            continue;
        }
        return Some(
            json!({"grants":[evidence.source_refs.get(*blocked_index)?,evidence.source_refs.get(*blocking_index)?],
            "capacity":evidence.source_refs.get(index)?,"blocked_request":blocked.request_id,
            "blocking_request":blocking.request_id,"claim":"resource_contention_and_progress_not_physical_IO_overlap"}),
        );
    }
    None
}

fn u5_resource_observation(
    event: &Value,
    session: &str,
) -> Result<
    Option<(
        runtime::execution_core::graph::ResourceAdmissionObservation,
        String,
    )>,
    String,
> {
    let stream = event["stream_id"].as_str().unwrap_or("");
    let kind = event["kind"].as_str().unwrap_or("");
    if !stream.starts_with("resource-admission:") && !kind.starts_with("resource.admission.") {
        return Ok(None);
    }
    let observation: runtime::execution_core::graph::ResourceAdmissionObservation =
        serde_json::from_value(event["payload"].clone())
            .map_err(|_| "U5 invalid resource observation")?;
    let status = serde_json::to_value(observation.status).map_err(|e| e.to_string())?;
    let state = status.as_str().ok_or("U5 resource status missing")?;
    let refs = event["refs"].as_array().ok_or("U5 resource refs missing")?;
    let request_id = observation.request_id.to_string();
    let valid_ref = |reference: &Value| match reference["type"].as_str() {
        Some("session") => reference["id"] == session,
        Some("resource_request") => reference["id"] == request_id,
        _ => true,
    };
    if event["source"] != "runtime_lifecycle"
        || event["scope"] != "schedule"
        || stream != format!("resource-admission:{request_id}")
        || kind != format!("resource.admission.{state}")
        || event["status"] != state
        || observation.fairness_key != format!("session:{session}")
        || !refs.iter().all(valid_ref)
        || !refs
            .iter()
            .any(|r| r["type"] == "session" && r["id"] == session)
        || !refs
            .iter()
            .any(|r| r["type"] == "resource_request" && r["id"] == request_id)
    {
        return Err("U5 resource stream/request/kind/status/refs/session binding mismatch".into());
    }
    let sequence = event["sequence"]
        .as_u64()
        .filter(|n| *n > 0)
        .ok_or("U5 resource sequence missing")?;
    let cursor = event["commit_cursor"]
        .as_u64()
        .filter(|n| *n > 0)
        .ok_or("U5 resource cursor missing")?;
    let index = event["transaction_index"]
        .as_u64()
        .filter(|n| *n <= u64::from(u32::MAX))
        .ok_or("U5 resource transaction index missing")?;
    // Read-only source position, never a new Runtime receipt selector.
    Ok(Some((
        observation,
        format!("{stream}#{sequence}@{cursor}:{index}"),
    )))
}

// Preserve the existing v2 two-source cursor contract: only positions present
// in this page may advance the caller's cursor. No fixed-through snapshot is
// inferred. The ordinary observer still owns cursor monotonicity/replay gates.
fn u5_page_cursor(previous: Option<&str>, events: &[Value]) -> Result<Value, String> {
    let mut session = 0u64;
    let mut runtime: Option<(u64, u32)> = None;
    if let Some(previous) = previous {
        let parts = previous.split(':').collect::<Vec<_>>();
        if parts.len() != 4 || parts[0] != "v2" {
            return Err("U5 invalid v2 cursor".into());
        }
        session = parts[1].parse().map_err(|_| "U5 invalid Session cursor")?;
        runtime = match (parts[2], parts[3]) {
            ("-", "-") => None,
            (a, b) => Some((
                a.parse().map_err(|_| "U5 invalid runtime cursor")?,
                b.parse().map_err(|_| "U5 invalid transaction cursor")?,
            )),
        };
    }
    for event in events {
        match event["source"].as_str() {
            Some("session_domain") => {
                let next = event["sequence"]
                    .as_u64()
                    .and_then(|n| n.checked_add(1))
                    .ok_or("U5 Session event position missing or overflow")?;
                session = session.max(next);
            }
            Some("runtime_lifecycle") => {
                let cursor = event["commit_cursor"]
                    .as_u64()
                    .filter(|n| *n > 0)
                    .ok_or("U5 runtime event position missing")?;
                let index = event["transaction_index"]
                    .as_u64()
                    .and_then(|n| u32::try_from(n).ok())
                    .ok_or("U5 runtime event index missing")?;
                runtime = Some(runtime.map_or((cursor, index), |old| old.max((cursor, index))));
            }
            _ => return Err("U5 unknown timeline source".into()),
        }
    }
    if events.is_empty() {
        return Ok(Value::Null);
    }
    Ok(json!(match runtime {
        Some((cursor, index)) => format!("v2:{session}:{cursor}:{index}"),
        None => format!("v2:{session}:-:-"),
    }))
}

trait U5EvidenceReader: Sync {
    // Both consumers authenticate the original host before bounded API reads.
    fn owner(&self) -> Result<U5Owner, String>;
}

fn u5_gated(reason: String) -> Value {
    let reason = if reason.starts_with("u5_evidence_missing") {
        reason
    } else {
        format!("u5_evidence_missing: {reason}")
    };
    json!({"kind":"harness_eval.live_gateway_scenarios", "status":"gated", "reason":reason,
        "model_work_started":false, "release_certified":false, "scenarios":[]})
}

fn u5_selection_preflight(selected: Option<&BTreeSet<String>>) -> Option<Value> {
    if selected.is_some_and(|ids| ids.iter().any(|id| U5Mode::from_id(id).is_some())) {
        let exact = selected.and_then(|ids| (ids.len() == 1).then(|| ids.first()).flatten());
        if exact.is_none_or(|id| U5Mode::from_id(id).is_none())
            || std::env::var("COWD_EVAL_LIVE_SCENARIOS").ok().as_ref() != exact
        {
            return Some(u5_gated(
                "U5 requires one exact authenticated selection".into(),
            ));
        }
        if let Err(error) = U5Host::inherited() {
            return Some(u5_gated(error));
        }
    }
    None
}

fn u5_valid_owner(owner: &U5Owner, base_url: &str) -> bool {
    owner.pid > 0
        && owner.starttime > 0
        && !owner.namespace.is_empty()
        && owner.base_url == base_url
        && reqwest::Url::parse(base_url).is_ok_and(|url| {
            url.scheme() == "http" && matches!(url.host_str(), Some("127.0.0.1" | "[::1]" | "::1"))
        })
}

fn u5_inputs() -> [LiveScenarioSpec; 2] {
    [
        LiveScenarioSpec {
            id: "u5-read-a",
            prompt: "请通过只读工具读取 Cargo.toml，给出 workspace package version 和文件路径，不要猜测。",
            acceptance: LiveAcceptance::Facet {
                facet_id: "u5-version",
                capability: "read original version",
                required_read_paths: &["Cargo.toml"],
                answer_contains: &[env!("CARGO_PKG_VERSION"), "Cargo.toml"],
                keep_unresolved_ok: false,
            },
            timeout: LiveScenarioTimeout::tool(),
        },
        LiveScenarioSpec {
            id: "u5-read-b",
            prompt: "请通过只读工具读取 crates/runtime/Cargo.toml，不要猜测。最终只返回 JSON 对象，package_name 字段为实际 package name，path 字段必须是仓库相对路径，且精确等于 crates/runtime/Cargo.toml。",
            acceptance: LiveAcceptance::Facet {
                facet_id: "u5-name",
                capability: "read original package name",
                required_read_paths: &["crates/runtime/Cargo.toml"],
                answer_contains: &["runtime", "crates/runtime/Cargo.toml"],
                keep_unresolved_ok: false,
            },
            timeout: LiveScenarioTimeout::tool(),
        },
    ]
}

fn u5_package_answer(text: &str) -> bool {
    serde_json::from_str::<Value>(text).is_ok_and(|answer| {
        answer["package_name"] == "runtime" && answer["path"] == "crates/runtime/Cargo.toml"
    })
}

fn u5_cancel_principal(leases: &Value, sessions: &[String; 2]) -> Option<String> {
    if leases["kind"] != "runtime_session_leases"
        || leases["status"] != "available"
        || leases["attached"] != true
    {
        return None;
    }
    let rows = leases["leases"].as_array()?;
    let mut actor = None;
    for (session, surface) in sessions.iter().zip(["harness-u5-a", "harness-u5-b"]) {
        let owned = rows
            .iter()
            .filter(|r| r["session_id"] == *session)
            .collect::<Vec<_>>();
        if owned.len() != 1 || owned[0]["mode"] != "collaborative" {
            return None;
        }
        let principal = owned[0]["owner"]
            .as_str()?
            .strip_suffix(&format!(":observer:{surface}"))?;
        if !principal.starts_with("principal:")
            || principal.len() <= "principal:".len()
            || actor.as_ref().is_some_and(|old| old != principal)
        {
            return None;
        }
        actor = Some(principal.to_owned());
    }
    actor
}

fn u5_identity(report: &Value) -> Option<U5Identity> {
    let field = |name| {
        report
            .get(name)
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
            .map(str::to_string)
    };
    Some(U5Identity {
        session: field("session_id")?,
        turn: field("turn_id")?,
        root: field("execution_id")?,
    })
}

fn u5_normal_passed(report: &Value) -> bool {
    // Reports are built by observe_admitted_scenario, never accepted from an
    // HTTP/model-authored "passed" object. Its original source/ACK gates remain.
    report["status"] == "passed"
        && report.pointer("/acceptance/passed") == Some(&Value::Bool(true))
        && report.pointer("/actor_cleanup/passed") == Some(&Value::Bool(true))
        && u5_identity(report).is_some()
}

fn u5_cancel_settled(
    id: &U5Identity,
    owner: &U5Owner,
    cancellation_id: &str,
    receipt: &harness_contract::turn::CancellationReceipt,
    projection: &Value,
) -> bool {
    use harness_contract::{
        projection::{ExecutionTerminalAxes, TerminalEffectSettlement, TerminalExecutionPhase},
        turn::{CancellationCause, CancellationStatus},
    };
    let Ok(axes) = serde_json::from_value::<ExecutionTerminalAxes>(
        projection
            .get("terminal_axes")
            .cloned()
            .unwrap_or(Value::Null),
    ) else {
        return false;
    };
    owner.principal_actor.starts_with("principal:")
        && receipt.cancellation_id == cancellation_id
        && receipt.session_id == id.session
        && receipt.turn_id == id.turn
        && receipt.execution_id == id.root
        && receipt.actor_id == owner.principal_actor
        && receipt.status == CancellationStatus::Cancelled
        && receipt.cause == CancellationCause::UserRequested
        && receipt.journal_sequence > 0
        && receipt.effective_at_ms.is_some()
        && projection["execution_id"] == id.root
        && projection["session_id"] == id.session
        && projection["turn_id"] == id.turn
        && axes.execution.phase == TerminalExecutionPhase::Terminal
        && axes.execution.settlement == TerminalEffectSettlement::ProvenSettled
        && axes.execution.coverage_complete
        && !axes.source_race
        && axes.source_cursor > 0
        && axes.outcome.outcome != Some(harness_contract::goal::ObjectiveTerminalKind::Satisfied)
}

// Decode the producer's existing wire type, not a model-authored "active" flag.
fn u5_opened_identity(
    event: &Value,
    target: &U5Identity,
) -> Option<runtime::provider_runtime_client::ProviderPhysicalIdentity> {
    use runtime::provider_runtime_client::ProviderPhysicalObservation;
    if event["session_id"] != target.session
        || event["type"] != "context.provider_physical_observation"
        || event["status"] != "opened"
        || event["sequence"].as_u64().is_none()
        || event["event_id"].as_str().is_none_or(str::is_empty)
    {
        return None;
    }
    let ProviderPhysicalObservation::ResponseOpened { identity } =
        serde_json::from_value(event["payload"].clone()).ok()?
    else {
        return None;
    };
    (identity.session_id == target.session
        && identity.turn_id == target.turn
        && identity.execution_id == target.root
        && !identity.request_id.is_empty()
        && !identity.response_id.is_empty()
        && identity.opened_at_ms > 0
        && !identity.resource_lease.is_empty()
        && identity.step.session_id == identity.session_id
        && identity.step.turn_id == identity.turn_id
        && identity.step.execution_id.as_deref() == Some(identity.execution_id.as_str())
        && !identity.step.step_id.is_empty()
        && identity
            .step
            .attempt
            .is_none_or(|a| a == identity.logical_attempt)
        && identity.provider_attempt.origin_step_id == identity.step.step_id
        && !identity.provider_attempt.attempt_id.is_empty())
    .then_some(identity)
}

// This validates selected original API records. It does not mint a Runtime
// capability, infer a remote inference stop, or replace Runtime settlement.
fn u5_physical_cancel_evidence(
    request: &U5CancelContext,
    owner: &U5Owner,
    events: &[Value],
    resources: &U5ResourceEvidence,
) -> Option<Value> {
    use runtime::provider_runtime_client::ProviderPhysicalObservation;
    let identity = u5_opened_identity(&request.opened_event, &request.identity)?;
    let opened_sequence = request.opened_event["sequence"].as_u64()?;
    if request.started_source != request.opened_event["event_id"].as_str()?
        || resources.owner != *owner
        || !resources.selected_witnesses_complete
    {
        return None;
    }
    // The same immutable open must survive the subsequent bounded source read.
    if !events.iter().any(|e| e == &request.opened_event) {
        return None;
    }
    let opened_digest = harness_contract::step::canonical_digest(
        "provider-physical-observation",
        &request.opened_event["payload"],
    )
    .ok()?;
    for event in events {
        if event["session_id"] != request.identity.session
            || event["type"] != "context.provider_physical_observation"
            || event["status"] != "cancel_observed"
            || event["sequence"].as_u64()? <= opened_sequence
        {
            continue;
        }
        let Ok(ProviderPhysicalObservation::CancellationObserved {
            identity: cancelled,
            observed_at_ms,
            opened,
            requested,
        }) = serde_json::from_value(event["payload"].clone())
        else {
            continue;
        };
        if cancelled != identity
            || opened.identity != identity
            || opened.session_sequence as u64 != opened_sequence
            || opened.observation_digest != opened_digest
            || observed_at_ms < identity.opened_at_ms
            || requested.cancellation_id != request.cancellation_id
            || requested.stream_id != format!("cancellation:{}", request.cancellation_id)
            || requested.event_sequence != 1
            || requested.commit_cursor == 0
        {
            continue;
        }
        let authorizations = events
            .iter()
            .filter(|auth| {
                let p = &auth["payload"];
                let receipt = &p["receipt"];
                auth["type"] == "session.claim.cancellation_authorized.v1"
                    && auth["status"] == "authorized"
                    && auth["session_id"] == request.identity.session
                    && auth["sequence"]
                        .as_u64()
                        .is_some_and(|s| s < event["sequence"].as_u64().unwrap_or(0))
                    && p["schema_version"] == 1
                    && p["cancellation_id"] == request.cancellation_id
                    && receipt["cancellation_id"] == request.cancellation_id
                    && receipt["session_id"] == request.identity.session
                    && receipt["turn_id"] == request.identity.turn
                    && receipt["execution_id"] == request.identity.root
                    && receipt["actor_id"] == owner.principal_actor
                    && receipt["cause"] == "user_requested"
                    && receipt["status"] == "requested"
                    && receipt["effective_at_ms"].is_null()
                    && receipt["journal_sequence"] == requested.commit_cursor
                    && receipt["projection_revision"] == requested.event_sequence
                    && p["requested_ref"]["stream_id"] == requested.stream_id
                    && p["requested_ref"]["event_sequence"] == requested.event_sequence
                    && p["requested_ref"]["commit_cursor"] == requested.commit_cursor
                    && p["requested_ref"]["payload_digest"] == requested.payload_digest
            })
            .collect::<Vec<_>>();
        if authorizations.len() != 1 {
            continue;
        }
        let auth = authorizations[0];
        let p = &auth["payload"];
        let binding = &p["claim_binding"];
        if [
            "ingress_message_id",
            "request_id",
            "claim_owner",
            "claim_token_digest",
        ]
        .iter()
        .any(|k| binding[*k].as_str().is_none_or(str::is_empty))
            || binding["input_sequence"].as_u64().is_none()
            || binding["session_generation"]
                .as_u64()
                .is_none_or(|n| n == 0)
            || binding["claim_fence_epoch"].as_u64().is_none_or(|n| n == 0)
        {
            continue;
        }
        let unsigned = json!({"schema_version":1,"cancellation_id":p["cancellation_id"],
            "receipt":p["receipt"],"claim_binding":binding,"requested_ref":p["requested_ref"]});
        let Ok(digest) = harness_contract::step::canonical_digest(
            "session-cancel-authorization-payload:v1",
            &json!({"kind":"session.claim.cancellation_authorized.v1",
                "session_id":request.identity.session,"turn_id":request.identity.turn,"payload":unsigned}),
        ) else {
            continue;
        };
        let Ok(key) = harness_contract::step::canonical_digest(
            "session-cancel-authorization-key:v1",
            &json!({"session_id":request.identity.session,"request_id":binding["request_id"],
                "input_sequence":binding["input_sequence"],"session_generation":binding["session_generation"],
                "claim_owner":binding["claim_owner"],"claim_fence_epoch":binding["claim_fence_epoch"],
                "claim_token_digest":binding["claim_token_digest"],"cancellation_id":request.cancellation_id}),
        ) else {
            continue;
        };
        if p["authorization_digest"] != digest
            || auth["event_id"] != format!("session-cancel-authorization:v1:{key}")
        {
            continue;
        }
        // The existing manager uses its request UUID as lease id. Generation
        // remains bound by the full physical identity; never match a suffix only.
        let mut lease = identity.resource_lease.split(':');
        if lease.next() != Some("resource-lease") {
            continue;
        }
        let Some(generation) = lease.next().and_then(|s| uuid::Uuid::parse_str(s).ok()) else {
            continue;
        };
        let Some(lease_id) = lease.next().and_then(|s| uuid::Uuid::parse_str(s).ok()) else {
            continue;
        };
        if generation.is_nil() || lease.next().is_some() {
            continue;
        }
        let admitted = resources.observations.iter().enumerate().find(|(_, r)| {
            r.request_id == lease_id
                && r.fairness_key == format!("session:{}", request.identity.session)
                && r.status
                    == runtime::execution_core::graph::ResourceAdmissionObservationStatus::Granted
        });
        let Some((admission_index, _)) = admitted else {
            continue;
        };
        return Some(
            json!({"opened_event":request.opened_event,"authorization_event":auth,
            "cancel_observed_event":event,"lease_admission_source":resources.source_refs.get(admission_index)?,
            "lease_release":"requires_original_settlement_and_outer_shutdown",
            "local_response_cancel_observed":true,"remote_server_inference_stop":"unknown",
            "remote_billing_stop":"unknown"}),
        );
    }
    None
}

fn u5_pair_acceptance(
    mode: U5Mode,
    owner: &U5Owner,
    sessions: &[String; 2],
    left: &Value,
    right: &Value,
    evidence: &U5ResourceEvidence,
    cancellation: Option<&U5CancelContext>,
) -> Value {
    let identities = u5_identity(left).zip(u5_identity(right));
    let identity_ok = identities.as_ref().is_some_and(|(a, b)| {
        a.session == sessions[0]
            && b.session == sessions[1]
            && a.session != b.session
            && a.turn != b.turn
            && a.root != b.root
    });
    let origin_ok = evidence.owner == *owner
        && evidence.selected_witnesses_complete
        && evidence.observations.len() <= 512
        && evidence.source_refs.len() == evidence.observations.len()
        && evidence.source_refs.iter().all(|source| !source.is_empty());
    let witness = u5_capacity_witness(evidence, sessions);
    let contention = witness.is_some();
    let left_ok = match mode {
        U5Mode::Fairness => u5_normal_passed(left),
        U5Mode::Cancel => identities.as_ref().is_some_and(|(a, _)| {
            let receipt = left.get("receipt").cloned().and_then(|r| {
                serde_json::from_value::<harness_contract::turn::CancellationReceipt>(r).ok()
            });
            left["status"] == "cancelled"
                && left.pointer("/actor_cleanup/passed") == Some(&Value::Bool(true))
                && cancellation.is_some_and(|request| {
                    request.identity == *a
                        && !request.started_source.is_empty()
                        && receipt.as_ref().is_some_and(|r| {
                            u5_cancel_settled(
                                a,
                                owner,
                                &request.cancellation_id,
                                r,
                                &left["projection"],
                            )
                        })
                        && left
                            .get("physical_events")
                            .and_then(Value::as_array)
                            .and_then(|events| {
                                u5_physical_cancel_evidence(request, owner, events, evidence)
                            })
                            .is_some()
                })
        }),
    };
    let internal = identity_ok
        && origin_ok
        && left_ok
        && u5_normal_passed(right)
        && (mode == U5Mode::Cancel || contention);
    json!({"internal_passed":internal,"identity":identity_ok,"selected_witnesses_complete":origin_ok,
        "left_business":left_ok,"right_business":u5_normal_passed(right),"capacity_competition":contention,
        "physical_cancellation":mode == U5Mode::Cancel && left_ok,
        "capacity_witness":witness,"whole_history_complete":"not_claimed",
        "outer_cleanup_observed":false})
}

// Pure final-merger predicate, not a second Runtime outcome. Actual outer V1
// is produced only after harness exits; a missing source can never be success.
fn u5_final_acceptance(
    internal: &Value,
    owner: &U5Owner,
    outer: Option<(&U5Owner, bool, bool, usize)>,
) -> bool {
    internal["internal_passed"] == true
        && outer.is_some_and(|(actual, v1, clean, remaining)| {
            actual == owner && v1 && clean && remaining == 0
        })
}

fn u5_parallel<L, R>(deadline: Instant, left: L, right: R) -> (U5ActorOutcome, U5ActorOutcome)
where
    L: FnOnce() -> U5ActorOutcome + Send,
    R: FnOnce() -> U5ActorOutcome + Send,
{
    std::thread::scope(|scope| {
        let (ready_tx, ready_rx) = std::sync::mpsc::sync_channel(1);
        let (go_tx, go_rx) = std::sync::mpsc::sync_channel(1);
        let thread = scope.spawn(move || {
            let _ = ready_tx.send(());
            if go_rx
                .recv_timeout(deadline.saturating_duration_since(Instant::now()))
                .is_err()
            {
                return U5ActorOutcome::failed("U5 shared deadline before dispatch");
            }
            right()
        });
        let a = if ready_rx
            .recv_timeout(deadline.saturating_duration_since(Instant::now()))
            .is_ok()
            && Instant::now() < deadline
        {
            let _ = go_tx.send(());
            left()
        } else {
            U5ActorOutcome::failed("U5 shared deadline before dispatch")
        };
        drop(go_tx);
        let b = thread
            .join()
            .unwrap_or_else(|_| U5ActorOutcome::failed("U5 peer panicked"));
        (a, b)
    })
}
// For active cancellation, collect the pair's original resource prefix once
// B has finished and A's actual physical response has opened. Waiting for A's
// terminal projection first can consume the entire shared deadline.
fn u5_parallel_with_observer<T, L, R, O>(
    deadline: Instant,
    left: L,
    right: R,
    observe: O,
) -> (U5ActorOutcome, U5ActorOutcome, Result<T, String>)
where
    T: Send,
    L: FnOnce(std::sync::mpsc::Sender<()>) -> U5ActorOutcome + Send,
    R: FnOnce() -> U5ActorOutcome + Send,
    O: FnOnce() -> Result<T, String> + Send,
{
    std::thread::scope(|scope| {
        let (opened_tx, opened_rx) = std::sync::mpsc::channel();
        let (right_tx, right_rx) = std::sync::mpsc::channel();
        let observer = scope.spawn(move || {
            opened_rx
                .recv_timeout(deadline.saturating_duration_since(Instant::now()))
                .map_err(|_| {
                    "U5 physical start unavailable before observation deadline".to_string()
                })?;
            right_rx
                .recv_timeout(deadline.saturating_duration_since(Instant::now()))
                .map_err(|_| {
                    "U5 peer completion unavailable before observation deadline".to_string()
                })?;
            if Instant::now() >= deadline {
                return Err("U5 observation deadline reached before resource IO".into());
            }
            observe()
        });
        let (a, b) = u5_parallel(
            deadline,
            || left(opened_tx),
            || {
                let outcome = right();
                let _ = right_tx.send(());
                outcome
            },
        );
        let evidence = observer
            .join()
            .unwrap_or_else(|_| Err("U5 resource observer panicked".into()));
        (a, b, evidence)
    })
}
const GROUP_THEORY_SCENARIO_ID: &str = "live_group_theory_ai_research_simulation";
const LARGE_SCALE_SCENARIO_ID: &str = "live_qwen38_large_scale_collaboration";
const AUTONOMOUS_DEEPSEEK_SCENARIO_ID: &str = "live_autonomous_collaboration_deepseek";
const AUTONOMOUS_DEEPSEEK_OUTPUT_PATH: &str = "group-theory-ai-autonomous-evaluation.html";
/// Live scenario that pins an OPERATOR-named Team count. The scenario (the
/// operator) explicitly requires three Teams, the only remaining source of a
/// binding Team obligation now that prose inference was removed.
const EXPLICIT_TEAM_SCENARIO_ID: &str = "live_explicit_team_requirement";
/// A deliberately small, short collaboration used to exercise the whole
/// team/task/review/completion loop at a scale a weak local model can finish.
const SMALL_TEAM_SCENARIO_ID: &str = "live_small_two_team_collaboration";
/// Exactly ONE Team, named explicitly by the operator. This is the control for
/// the no-team and two-team scenarios: it proves a single-Team topology is
/// reachable and honoured (floor == ceiling == 1).
const ONE_TEAM_SCENARIO_ID: &str = "live_one_team_execution";
const ONE_TEAM_SOURCE_PATHS: [&str; 3] = [
    "crates/runtime/src/lib.rs",
    "crates/tools/src/lib.rs",
    "crates/memory/src/lib.rs",
];
const RELEASE_CERTIFICATION_SCENARIOS: [&str; 6] = [
    "live_direct_terminal",
    "live_tool_evidence",
    "live_single_architecture_baseline",
    EXPLICIT_TEAM_SCENARIO_ID,
    "live_team_projection",
    "live_agent_escalation",
];

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum LiveClaimScope {
    Focused,
    ReleaseCertification,
}

impl LiveClaimScope {
    fn from_environment() -> Result<Self, String> {
        match std::env::var("COWD_EVAL_CLAIM_SCOPE")
            .unwrap_or_else(|_| "focused".to_string())
            .trim()
        {
            "focused" => Ok(Self::Focused),
            "release-certification" => Ok(Self::ReleaseCertification),
            value => Err(format!(
                "COWD_EVAL_CLAIM_SCOPE must be `focused` or `release-certification`, got `{value}`"
            )),
        }
    }

    const fn as_str(self) -> &'static str {
        match self {
            Self::Focused => "focused",
            Self::ReleaseCertification => "release-certification",
        }
    }
}

fn release_certification_scenarios_present(scenarios: &[Value]) -> bool {
    let observed = scenarios
        .iter()
        .filter_map(|scenario| scenario.get("scenario_id").and_then(Value::as_str))
        .collect::<BTreeSet<_>>();
    RELEASE_CERTIFICATION_SCENARIOS
        .iter()
        .all(|scenario_id| observed.contains(scenario_id))
}

fn env_flag_enabled(key: &str) -> bool {
    matches!(
        std::env::var(key).ok().as_deref(),
        Some("1" | "true" | "TRUE" | "yes" | "YES")
    )
}

fn scenario_enabled(
    selected: Option<&BTreeSet<String>>,
    scenario_id: &str,
    legacy_opt_in: bool,
) -> bool {
    selected.map_or(legacy_opt_in, |ids| ids.contains(scenario_id))
}

/// Keep the expensive, real-provider research exercise opt-in.  It is a
/// production-path acceptance scenario, but should not silently add provider
/// usage to the standard regression suite.
fn group_theory_research_scenario_enabled() -> bool {
    let selected = selected_live_scenario_ids();
    scenario_enabled(
        selected.as_ref(),
        GROUP_THEORY_SCENARIO_ID,
        env_flag_enabled("COWD_EVAL_GROUP_THEORY_RESEARCH"),
    )
}

fn large_scale_collaboration_scenario_enabled() -> bool {
    let selected = selected_live_scenario_ids();
    scenario_enabled(
        selected.as_ref(),
        LARGE_SCALE_SCENARIO_ID,
        env_flag_enabled("COWD_EVAL_LARGE_SCALE_COLLABORATION"),
    )
}

fn autonomous_deepseek_scenario_enabled() -> bool {
    let selected = selected_live_scenario_ids();
    scenario_enabled(
        selected.as_ref(),
        AUTONOMOUS_DEEPSEEK_SCENARIO_ID,
        env_flag_enabled("COWD_EVAL_AUTONOMOUS_COLLABORATION"),
    )
}

fn small_team_scenario_enabled() -> bool {
    let selected = selected_live_scenario_ids();
    scenario_enabled(
        selected.as_ref(),
        SMALL_TEAM_SCENARIO_ID,
        env_flag_enabled("COWD_EVAL_SMALL_TEAM"),
    )
}

/// Two Teams over two independent responsibility domains, each with a bounded
/// Task that reads one real source file, is independently reviewed, and feeds a
/// short cross-Team synthesis. Small enough for a weak local model to close the
/// loop, representative of the full contract (teams, tasks, review, integration).
fn small_team_spec() -> Result<LiveScenarioSpec, String> {
    let prompt = "This is a small, bounded Agent-first collaboration in an isolated workspace. Cover exactly TWO independent responsibility domains: (1) the runtime execution boundary (crates/runtime), and (2) the gateway tool/authority boundary (crates/gateway). Autonomously create TWO Teams with real Tasks; do not reuse fixed names or fixed member counts. Each Team must read at least ONE real source file under its crate with a read-only tool and cite the exact `crates/.../*.rs` path it actually opened. Every Task must be claimed by an Agent, submitted with a durable artifact/evidence reference, and independently reviewed by a different Agent. Publish ONE cross-Team synthesis Task that depends_on both upstream Tasks and consumes their accepted artifacts, then submit it for independent review. Do not invent files, links, or tool output; keep any unresolved item explicit. Use only read-only tools and Agent actions; do not use bash or write files.";
    Ok(LiveScenarioSpec {
        id: SMALL_TEAM_SCENARIO_ID,
        prompt,
        acceptance: LiveAcceptance::ArchitectureQuality {
            minimum_teams: 2,
            minimum_claimed_cross_team_edges: 1,
            evidence_profile: ArchitectureEvidenceProfile::Basic,
        },
        timeout: LiveScenarioTimeout::team(),
    })
}

#[derive(Deserialize)]
struct AutonomousDeepseekTemplate {
    schema_version: u32,
    scenario_id: String,
    output_path: String,
    prompt_template: String,
}

fn autonomous_deepseek_spec() -> Result<LiveScenarioSpec, String> {
    let template: AutonomousDeepseekTemplate = serde_json::from_str(include_str!(
        "../templates/autonomous-collaboration-deepseek-v1.json"
    ))
    .map_err(|error| format!("invalid autonomous DeepSeek template: {error}"))?;
    if template.schema_version != 2
        || template.scenario_id != AUTONOMOUS_DEEPSEEK_SCENARIO_ID
        || template.output_path != AUTONOMOUS_DEEPSEEK_OUTPUT_PATH
    {
        return Err("autonomous DeepSeek template identity is invalid".to_string());
    }
    let minimum_agents = std::env::var("COWD_EVAL_AUTONOMOUS_AGENT_SCALE")
        .unwrap_or_else(|_| "8".to_string())
        .parse::<usize>()
        .map_err(|_| "COWD_EVAL_AUTONOMOUS_AGENT_SCALE must be an integer".to_string())?;
    if !(2..=64).contains(&minimum_agents) {
        return Err("COWD_EVAL_AUTONOMOUS_AGENT_SCALE must be between 2 and 64".to_string());
    }
    let minimum_teams = std::env::var("COWD_EVAL_AUTONOMOUS_TEAM_MINIMUM")
        .unwrap_or_else(|_| "3".to_string())
        .parse::<usize>()
        .map_err(|_| "COWD_EVAL_AUTONOMOUS_TEAM_MINIMUM must be an integer".to_string())?;
    if !(2..=16).contains(&minimum_teams) || minimum_teams > minimum_agents {
        return Err(
            "COWD_EVAL_AUTONOMOUS_TEAM_MINIMUM must be between 2 and 16 and no greater than the Agent minimum"
                .to_string(),
        );
    }
    let minimum_tasks = minimum_agents;
    let minimum_reviews = minimum_teams;
    let minimum_topics = minimum_teams;
    let minimum_cross_team_edges = minimum_teams.saturating_sub(1);
    let prompt = template
        .prompt_template
        .replace("{minimum_teams}", &minimum_teams.to_string())
        .replace("{minimum_agents}", &minimum_agents.to_string())
        .replace("{minimum_tasks}", &minimum_tasks.to_string())
        .replace("{output_path}", AUTONOMOUS_DEEPSEEK_OUTPUT_PATH);
    Ok(LiveScenarioSpec {
        id: AUTONOMOUS_DEEPSEEK_SCENARIO_ID,
        // The template is compiled into the evaluator binary and one spec is
        // built per process, so promoting the selected owned string to a
        // process-lifetime prompt keeps the long established static spec
        // contract without introducing production state or an extra clone.
        prompt: Box::leak(prompt.into_boxed_str()),
        acceptance: LiveAcceptance::AutonomousCollaboration {
            minimum_teams,
            minimum_agents,
            minimum_tasks,
            minimum_reviews,
            minimum_cross_team_edges,
            minimum_topics,
            output_path: AUTONOMOUS_DEEPSEEK_OUTPUT_PATH,
        },
        timeout: LiveScenarioTimeout::large_scale(minimum_agents),
    })
}

fn bounded_scenario_minimum(key: &str, default: usize, maximum: usize) -> Result<usize, String> {
    let value = std::env::var(key)
        .unwrap_or_else(|_| default.to_string())
        .parse::<usize>()
        .map_err(|_| format!("{key} must be an integer"))?;
    if !(2..=maximum).contains(&value) {
        return Err(format!("{key} must be between 2 and {maximum}"));
    }
    Ok(value)
}

fn group_theory_spec() -> Result<LiveScenarioSpec, String> {
    let minimum_teams = bounded_scenario_minimum("COWD_EVAL_GROUP_THEORY_TEAM_MINIMUM", 3, 12)?;
    let minimum_edges = minimum_teams.saturating_sub(1);
    let paths = GROUP_THEORY_SOURCE_PATHS.join("`、`");
    let prompt = format!(
        "这是隔离环境中的 Agent-first 深度任务：调研群论在当前 AI 中的应用并形成可复核测评方案。根据目标自主设计 Team、Agent、Task 和依赖关系，不要套用固定名称或每队固定人数。本场景按 {minimum_teams} 个有真实 Task 的 Team 验收（这是验收标准，不是你的拓扑模板：你仍然自主决定建几个、怎么分）；并让可独立的研究工作物理并发。工作必须覆盖数学定义与可证伪边界、当前应用证据、C4 对照实验设计、综合风险。每项有效 Task 都要由 Agent 领取，提交 artifact/evidence，再由不同 Agent 独立 review；综合 Task 必须通过 depends_on 消费上游 accepted Task。使用 Program/Team topic 交换有引用的摘要，最终 artifact 只能在依赖满足后提交。不得编造论文、链接、实验或工具输出；外部事实无法取得时保留 unresolved。必须完整读取并覆盖 `{paths}` 三个源码路径到 EOF，这三个路径是验收证据不是可选阅读；最终结论必须原样包含 C4、这三个路径、研究/调研/分析/处理/模拟五个阶段的输入输出区分，并明确声明模拟为未执行的模拟（本场景只读，不执行任何代码）。只使用只读工具与 Agent Action，不用 bash 或写文件工具。"
    );
    Ok(LiveScenarioSpec {
        id: GROUP_THEORY_SCENARIO_ID,
        prompt: Box::leak(prompt.into_boxed_str()),
        acceptance: LiveAcceptance::ArchitectureQuality {
            minimum_teams,
            minimum_claimed_cross_team_edges: minimum_edges,
            evidence_profile: ArchitectureEvidenceProfile::GroupTheoryFinalSynthesis,
        },
        timeout: LiveScenarioTimeout::large_scale(minimum_teams),
    })
}

fn large_scale_spec() -> Result<LiveScenarioSpec, String> {
    let minimum_teams = bounded_scenario_minimum("COWD_EVAL_LARGE_SCALE_TEAM_MINIMUM", 6, 16)?;
    let minimum_edges = std::env::var("COWD_EVAL_LARGE_SCALE_CROSS_TEAM_MINIMUM")
        .unwrap_or_else(|_| minimum_teams.saturating_sub(1).to_string())
        .parse::<usize>()
        .map_err(|_| "COWD_EVAL_LARGE_SCALE_CROSS_TEAM_MINIMUM must be an integer".to_string())?;
    let paths = LARGE_SCALE_SOURCE_PATHS.join("`、`");
    let prompt = format!(
        "这是单 Program 的 Agent-first 大规模协同压力验收。根据源码责任和实际发现自主设计 Team/Agent/Task 拓扑，禁止套用固定 Team 名、固定每队人数或预先写死全部流程。本场景按 {minimum_teams} 个有真实 Task 的 Team 验收（这是验收标准，不是你的拓扑模板：你仍然自主决定建几个、怎么分）；并最大化无依赖分支的物理并发。必须完整读取并覆盖 `{paths}`。每个目标源码必须由两个不同 Agent 身份完整读取到 EOF；每项 Task 通过 task_claim、artifact_commit、task_submit 和不同 Agent 的 task_review 收敛，跨 Team 综合必须使用 depends_on，topic 消息必须携带 artifact/evidence refs。最终 artifact 必须比较正常、过载、取消、恢复和维护追赶路径，给出并发波次、瓶颈、失效模式、容量边界及扩容判断。不能由根模型文本伪造 Team、Agent、证据或完成状态；无法证实时保留 unresolved，不得请求 Objective 完成。只使用只读源码工具和 Agent Action，不用 bash 或写文件工具。"
    );
    Ok(LiveScenarioSpec {
        id: LARGE_SCALE_SCENARIO_ID,
        prompt: Box::leak(prompt.into_boxed_str()),
        acceptance: LiveAcceptance::ArchitectureQuality {
            minimum_teams,
            minimum_claimed_cross_team_edges: minimum_edges,
            evidence_profile: ArchitectureEvidenceProfile::LargeScaleIndependentReview,
        },
        timeout: LiveScenarioTimeout::large_scale(minimum_teams),
    })
}

const LARGE_SCALE_SOURCE_PATHS: [&str; 12] = [
    "crates/runtime/src/agentic/program.rs",
    "crates/runtime/src/agentic/action_service.rs",
    "crates/runtime/src/agentic/execution.rs",
    "crates/runtime/src/agentic/work_market.rs",
    "crates/runtime/src/agentic/topic.rs",
    "crates/runtime/src/agentic/supervision.rs",
    "crates/runtime/src/agent/in_process_worker.rs",
    "crates/gateway/src/runtime/gateway_tool_executor.rs",
    "crates/gateway/src/api_routes/runtime_routes.rs",
    "crates/runtime/src/conversation/host.rs",
    "crates/runtime/src/execution_core/services.rs",
    "crates/runtime/src/recovery/runtime_event_reactor.rs",
];

const GROUP_THEORY_SOURCE_PATHS: [&str; 3] = [
    "crates/runtime/src/agentic/program.rs",
    "crates/runtime/src/agentic/action_service.rs",
    "crates/runtime/src/agentic/execution.rs",
];

const LARGE_SCALE_TERMINAL_COVERAGE_CLAUSE: &str = "最终结论必须原样包含结构化覆盖声明“12/12 目标源码已完整读取到 EOF”和独立复核声明“12/12 目标源码已由两个不同 Agent 身份独立完整读取到 EOF”；只有 Runtime 的完整读取收据证明全部目标满足时才允许输出，否则必须保留 unresolved 并拒绝请求 Objective 完成。";

/// An operator may isolate named production-path scenarios without changing
/// the default suite. This is useful for a costly, focused provider exercise
/// whose result must not be obscured by an unrelated scenario's verdict.
fn selected_live_scenario_ids() -> Option<BTreeSet<String>> {
    let selected = std::env::var("COWD_EVAL_LIVE_SCENARIOS")
        .ok()?
        .split(',')
        .map(str::trim)
        .filter(|id| !id.is_empty())
        .map(ToOwned::to_owned)
        .collect::<BTreeSet<_>>();
    (!selected.is_empty()).then_some(selected)
}

fn live_scenario_selection_errors(
    selected: Option<&BTreeSet<String>>,
    registered: &BTreeSet<String>,
) -> Vec<Value> {
    selected
        .map(|selected| {
            selected
                .difference(registered)
                .map(|scenario_id| {
                    json!({
                        "kind": "unregistered_live_scenario",
                        "scenario_id": scenario_id,
                        "message": "selected live scenario is not registered for this invocation",
                    })
                })
                .collect::<Vec<_>>()
        })
        .unwrap_or_default()
}

fn live_scenario_selection_passed(
    selected: Option<&BTreeSet<String>>,
    selection_errors: &[Value],
    selected_spec_count: usize,
) -> bool {
    selection_errors.is_empty()
        && selected.is_none_or(|selected| selected_spec_count == selected.len())
}

fn live_provider_token_telemetry_limit() -> Result<Option<u64>, String> {
    let Some(raw) = std::env::var("COWD_EVAL_MAX_PROVIDER_TOKENS")
        .ok()
        .map(|value| value.trim().to_string())
        .filter(|value| !value.is_empty())
    else {
        // Live execution is already an explicit harness opt-in.  An omitted
        // cost ceiling means "measure every provider receipt", not "block
        // the task".  A supplied value remains useful telemetry and is never
        // turned into a model-output or task-completion cap.
        return Ok(None);
    };
    match raw.parse::<u64>() {
        Ok(limit) if limit > 0 => Ok(Some(limit)),
        _ => {
            eprintln!("warning: ignoring invalid provider token telemetry value");
            Ok(None)
        }
    }
}

/// Versioned business prompts for the first v2 group. The caller selects v2
/// only together with that scenario's v2 oracle and report revision.
fn v2_group_one_prompt(spec_id: &str) -> Option<&'static str> {
    match spec_id {
        "live_direct_terminal" => Some(
            "请回答 7 乘以 8 的结果。不要调用工具，不要组队。",
        ),
        "live_tool_evidence" => Some(
            "请只读当前工作区根目录的 Cargo.toml，报告文件路径及 [workspace.package] 下的 version。请依据本次实际读取的证据作答；无法取得或确认时明确说明，不要猜测。",
        ),
        "live_minimal_batch_read" => Some(
            "请只读当前工作区以下七个路径，并分别报告完整路径和对应整数：Cargo.toml 的 [workspace] members 数组项数；crates/tools/src/lib.rs 的行首 pub mod 声明数；crates/runtime/src/lib.rs 的行首 pub mod 与 pub use 声明总数；crates/memory/src/lib.rs 的行首 mod、pub mod 与 pub(crate) mod 声明总数；crates/gateway/src/main.rs 的行数；crates/provider/src/lib.rs 的行首 pub use 声明数；crates/harness-eval/src/lib.rs 的行数。声明按源码行首计数，分组 use 算一条；行数按 UTF-8 行迭代计数，末行无换行也算一行。可用 JSON 对象、逐行路径与整数，或两列表格表达。读取方式和批次由你决定；只使用只读工具，不用 bash 或写工具。未能读取或确认的项目明确标为 unresolved，不要猜测或给出矛盾数字。",
        ),
        SMALL_TEAM_SCENARIO_ID => Some(
            "请在隔离工作区完成两责任域协作审查：runtime 的执行边界，以及 gateway 的工具与 authority 边界。请实际组织恰好两个 Team 分别负责这两个领域，以本次真实取得的只读源码证据支持各域结论，引用实际来源；每域结果须由不同于该结果提交者的 Agent 独立复核。再综合消费两个已验收的上游结果，说明跨域关系、风险与结论；综合结果也须由不同于综合提交者的 Agent 独立复核。Team 名称、成员数、任务划分和工具组合由你决定。只使用只读源码工具及完成协作所需的 Agent 操作，不使用 bash 或写文件工具；证据不足时明确说明，不要编造。",
        ),
        "live_single_architecture_baseline" => Some(
            "请不组建 Team，独立审查当前工作区中 runtime、memory 和 gateway 的架构。基于本次实际读取的只读源码，分别说明三个领域的职责边界、各自的状态或事件真相及潜在风险，引用真实来源，并综合说明三者关系。读取路径和工具组合由你决定；不要使用 bash 或写工具。证据不足时明确列出未解决事项，不要猜测或将未证实内容写成事实。",
        ),
        _ => None,
    }
}

fn controlled_live_prompt(spec_id: &str, prompt: String, telemetry_limit: Option<u64>) -> String {
    let mut resource_scopes = vec!["provider", "provider_account", "provider_token_pool"];
    // Scenario admission is a capability lease, not a hint. The tool-evidence
    // fixture asks the root execution to read this exact file, so grant only
    // that read rather than weakening Runtime's fail-closed scope ceiling.
    if spec_id == "u5-read-a" {
        resource_scopes.push("read:Cargo.toml");
    } else if spec_id == "u5-read-b" {
        resource_scopes.push("read:crates/runtime/Cargo.toml");
    } else if spec_id == "live_tool_evidence" {
        resource_scopes.push("read:Cargo.toml");
    }
    if spec_id == AUTONOMOUS_DEEPSEEK_SCENARIO_ID {
        // The scenario asks the model to design its own files, experiments,
        // evidence log and final artifact inside a disposable workspace. A
        // final-file-only lease contradicts that autonomy contract and makes
        // valid Agent missions physically impossible. The boundary remains
        // exact: the isolated workspace plus network reads, never the host.
        resource_scopes.push("workspace:.");
        resource_scopes.push("network:*");
    } else if !matches!(
        spec_id,
        "u5-read-a" | "u5-read-b" | U7_MEMORY | U7_MEMORY_LIFECYCLE | U8_HISTORY
    ) {
        // Read-only source-analysis scenarios must be able to read the isolated
        // candidate workspace (`crates/...`) to ground their evidence. Without
        // this lease every source read is denied by the resource ceiling.
        resource_scopes.push("read:.");
    }
    let control = json!({
        "corpus_id": harness_contract::evaluation::evaluation_fixture_corpus(spec_id),
        "workspace_fixture": "none",
        // The disposable Gateway config is the single-route authority. This
        // field belongs to Runtime's execution-resource contract, where the
        // canonical no-override value is `normal`.
        "provider_constraint": "normal",
        "temperature_milli": 0,
        "resource_scopes": resource_scopes,
        "prompt": prompt,
    });
    let mut control = control;
    if let Some(limit) = telemetry_limit {
        control["budget_lease_id"] =
            json!(format!("live-scenario:{spec_id}:{}", uuid::Uuid::new_v4()));
        control["max_total_tokens"] = json!(limit);
    }
    format!("COWD_EVAL_CONTROL {control}\n{prompt}")
}

/// Run production-path scenarios against an explicitly supplied, isolated
/// Gateway. This runner never constructs Runtime objects or fakes receipts:
/// every result is derived from public Gateway responses and durable messages.
pub fn run_live_gateway_scenarios(options: &HarnessEvalRunnerOptions) -> Value {
    // Preflight precedes HTTP health, actor creation and any model work. The
    // missing producer adapter cannot be replaced by a caller-authored file.
    if let Some(gated) = u5_selection_preflight(selected_live_scenario_ids().as_ref()) {
        return gated;
    }
    let claim_scope = match LiveClaimScope::from_environment() {
        Ok(scope) => scope,
        Err(reason) => {
            return json!({
                "kind": "harness_eval.live_gateway_scenarios",
                "status": "gated",
                "claim_scope": "invalid",
                "release_certified": false,
                "reason": reason,
                "scenarios": [],
            });
        }
    };
    let provider_token_telemetry_limit = match live_provider_token_telemetry_limit() {
        Ok(limit) => limit,
        Err(reason) => {
            return json!({
                "kind": "harness_eval.live_gateway_scenarios",
                "status": "gated",
                "reason": reason,
                "scenarios": [],
            });
        }
    };
    let Some(base_url) = std::env::var("COWD_EVAL_GATEWAY_URL")
        .ok()
        .map(|value| value.trim().trim_end_matches('/').to_string())
        .filter(|value| value.starts_with("http://") || value.starts_with("https://"))
    else {
        return json!({
            "kind": "harness_eval.live_gateway_scenarios",
            "status": "gated",
            "reason": "COWD_EVAL_GATEWAY_URL must name an isolated Gateway; live scenarios never default to the calling Gateway",
            "scenarios": [],
        });
    };

    // This is an explicit operator cap for the *evaluation process*, not a
    // Runtime completion policy. Without it, every scenario keeps the timeout
    // derived from its own complexity profile.
    let timeout_cap = env_duration_secs("COWD_EVAL_SCENARIO_TIMEOUT_SECS");
    let poll_interval = env_duration_millis("COWD_EVAL_POLL_INTERVAL_MS", DEFAULT_POLL_INTERVAL);
    let client_timeout = timeout_cap
        .unwrap_or(MAX_DEFAULT_SCENARIO_TIMEOUT)
        .saturating_add(Duration::from_secs(15));
    let mut builder = Client::builder().timeout(client_timeout);
    if selected_live_scenario_ids()
        .as_ref()
        .is_some_and(|ids| ids.iter().any(|id| U5Mode::from_id(id).is_some()))
    {
        builder = builder
            .no_proxy()
            .redirect(reqwest::redirect::Policy::none());
    }
    if let Some(token) = std::env::var("COWD_API_TOKEN")
        .ok()
        .map(|value| value.trim().to_string())
        .filter(|value| !value.is_empty())
    {
        let mut headers = HeaderMap::new();
        let value = match HeaderValue::from_str(&format!("Bearer {token}")) {
            Ok(value) => value,
            Err(error) => {
                return json!({
                    "kind": "harness_eval.live_gateway_scenarios",
                    "status": "failed",
                    "gateway_url": base_url,
                    "reason": format!("COWD_API_TOKEN cannot form an HTTP bearer header: {error}"),
                    "scenarios": [],
                });
            }
        };
        headers.insert(AUTHORIZATION, value);
        builder = builder.default_headers(headers);
    }
    let client = match builder.build() {
        Ok(client) => client,
        Err(error) => {
            return json!({
                "kind": "harness_eval.live_gateway_scenarios",
                "status": "failed",
                "gateway_url": base_url,
                "reason": format!("cannot build live scenario HTTP client: {error}"),
                "scenarios": [],
            });
        }
    };
    let runner = LiveScenarioRunner {
        client,
        base_url,
        timeout_cap,
        poll_interval,
        model: options.provider.clone(),
        claim_scope,
        u5_deadline: None,
        u5_host: None,
        timeline_bodies: std::sync::Mutex::new(BTreeMap::new()),
        message_bodies: std::sync::Mutex::new(BTreeMap::new()),
    };
    runner.run(provider_token_telemetry_limit)
}

struct LiveScenarioRunner {
    client: Client,
    base_url: String,
    timeout_cap: Option<Duration>,
    poll_interval: Duration,
    model: Option<String>,
    claim_scope: LiveClaimScope,
    u5_deadline: Option<Instant>,
    u5_host: Option<std::sync::Arc<U5Host>>,
    /// Exact RuntimeEvent bodies are evidence, not cursor state. They are kept
    /// separately from the observer's compact refs and materialized only for
    /// receipt-bound analysis.
    timeline_bodies: std::sync::Mutex<BTreeMap<String, Value>>,
    message_bodies: std::sync::Mutex<BTreeMap<String, Value>>,
}

#[derive(Clone, Copy)]
enum LiveHealthContract {
    Gateway,
    Runtime,
    RuntimeOutbox,
    RuntimeControlPlane,
    EvolutionProjectors,
    SurfaceHost,
}

fn health_check(name: &str, passed: bool, expected: Value, actual: Value) -> Value {
    json!({
        "name": name,
        "passed": passed,
        "expected": expected,
        "actual": actual,
    })
}

/// Whether the Evolution background worker is enabled for this instance.
/// Unknown is treated as enabled so a Runtime that does not report the
/// effective switch keeps the strict liveness requirement.
fn evolution_projector_enabled(response: &Value) -> bool {
    response
        .pointer("/projector/enabled")
        .and_then(Value::as_bool)
        .unwrap_or(true)
}

fn semantic_health_observation(path: &str, contract: LiveHealthContract, response: Value) -> Value {
    let checks = match contract {
        LiveHealthContract::Gateway => vec![health_check(
            "gateway.status",
            response.get("status").and_then(Value::as_str) == Some("healthy"),
            json!("healthy"),
            response.get("status").cloned().unwrap_or(Value::Null),
        )],
        LiveHealthContract::Runtime => vec![
            health_check(
                "runtime.ok",
                response.get("ok").and_then(Value::as_bool) == Some(true),
                json!(true),
                response.get("ok").cloned().unwrap_or(Value::Null),
            ),
            health_check(
                "runtime.execution.lifecycle",
                response
                    .pointer("/execution/lifecycle")
                    .and_then(Value::as_str)
                    == Some("open"),
                json!("open"),
                response
                    .pointer("/execution/lifecycle")
                    .cloned()
                    .unwrap_or(Value::Null),
            ),
            health_check(
                "runtime.execution.last_error",
                response
                    .pointer("/execution/last_error")
                    .is_some_and(Value::is_null),
                Value::Null,
                response
                    .pointer("/execution/last_error")
                    .cloned()
                    .unwrap_or_else(|| json!("missing")),
            ),
        ],
        LiveHealthContract::RuntimeOutbox => vec![health_check(
            "runtime_outbox.healthy",
            response.get("healthy").and_then(Value::as_bool) == Some(true),
            json!(true),
            response.get("healthy").cloned().unwrap_or(Value::Null),
        )],
        LiveHealthContract::RuntimeControlPlane => vec![
            health_check(
                "runtime_control_plane.production_ready",
                response
                    .pointer("/readiness/production_ready")
                    .and_then(Value::as_bool)
                    == Some(true),
                json!(true),
                response
                    .pointer("/readiness/production_ready")
                    .cloned()
                    .unwrap_or(Value::Null),
            ),
            health_check(
                "runtime_control_plane.required_blocked",
                response
                    .pointer("/readiness/required_blocked")
                    .and_then(Value::as_u64)
                    == Some(0),
                json!(0),
                response
                    .pointer("/readiness/required_blocked")
                    .cloned()
                    .unwrap_or(Value::Null),
            ),
            // The lane that releases the Agentic Program barrier. A wedged lane is
            // indistinguishable from a Program that never settles: the resolver
            // reported only a count and that count was zero. Three paid runs measured
            // the same signature - the last resolver pass ran 17s, 63s and 10m17s
            // after the final Task accept - and one of them recorded
            // `resume / all_tasks_accepted` one second after the evaluator had already
            // cancelled the barrier. Reading its liveness here turns that into a
            // health fact instead of a post-mortem inference.
            health_check(
                "runtime_control_plane.agentic_barrier_worker_running",
                response
                    .pointer("/components/agentic_program_barrier/worker_running")
                    .and_then(Value::as_bool)
                    != Some(false),
                json!(true),
                response
                    .pointer("/components/agentic_program_barrier")
                    .cloned()
                    .unwrap_or(Value::Null),
            ),
        ],
        LiveHealthContract::EvolutionProjectors => vec![
            // The Evolution background worker is an optional subsystem with its
            // own switch. An instance that deliberately turned it off has no
            // lane, so "worker not running" is the configured state and must not
            // fail the scenario health contract. An enabled projector still has
            // to be live.
            health_check(
                "evolution_projector.worker_running",
                !evolution_projector_enabled(&response)
                    || response
                        .pointer("/projector/worker_running")
                        .and_then(Value::as_bool)
                        == Some(true),
                json!(true),
                response
                    .pointer("/projector/worker_running")
                    .cloned()
                    .unwrap_or(Value::Null),
            ),
            health_check(
                "evolution_projector.consecutive_failures",
                response
                    .pointer("/projector/consecutive_failures")
                    .and_then(Value::as_u64)
                    == Some(0),
                json!(0),
                response
                    .pointer("/projector/consecutive_failures")
                    .cloned()
                    .unwrap_or(Value::Null),
            ),
            health_check(
                "evolution_projector.dead_letter_count",
                response
                    .pointer("/projector/dead_letter_count")
                    .and_then(Value::as_u64)
                    == Some(0),
                json!(0),
                response
                    .pointer("/projector/dead_letter_count")
                    .cloned()
                    .unwrap_or(Value::Null),
            ),
            health_check(
                "outcome_projector.worker_running",
                response
                    .pointer("/outcome_projector/worker_running")
                    .and_then(Value::as_bool)
                    == Some(true),
                json!(true),
                response
                    .pointer("/outcome_projector/worker_running")
                    .cloned()
                    .unwrap_or(Value::Null),
            ),
            health_check(
                "outcome_projector.consecutive_failures",
                response
                    .pointer("/outcome_projector/consecutive_failures")
                    .and_then(Value::as_u64)
                    == Some(0),
                json!(0),
                response
                    .pointer("/outcome_projector/consecutive_failures")
                    .cloned()
                    .unwrap_or(Value::Null),
            ),
            health_check(
                "outcome_projector.dlq_count",
                response
                    .pointer("/outcome_projector/dlq_count")
                    .and_then(Value::as_u64)
                    == Some(0),
                json!(0),
                response
                    .pointer("/outcome_projector/dlq_count")
                    .cloned()
                    .unwrap_or(Value::Null),
            ),
        ],
        LiveHealthContract::SurfaceHost => vec![
            health_check(
                "surface_host.status",
                response.get("status").and_then(Value::as_str) == Some("ready"),
                json!("ready"),
                response.get("status").cloned().unwrap_or(Value::Null),
            ),
            health_check(
                "surface_host.failed_count",
                response
                    .pointer("/host/failed_count")
                    .and_then(Value::as_u64)
                    == Some(0),
                json!(0),
                response
                    .pointer("/host/failed_count")
                    .cloned()
                    .unwrap_or(Value::Null),
            ),
            health_check(
                "surface_host.circuit_open_count",
                response
                    .pointer("/host/circuit_open_count")
                    .and_then(Value::as_u64)
                    == Some(0),
                json!(0),
                response
                    .pointer("/host/circuit_open_count")
                    .cloned()
                    .unwrap_or(Value::Null),
            ),
            health_check(
                "surface_host.task_ownership.overloaded",
                response
                    .pointer("/host/task_ownership/overloaded")
                    .and_then(Value::as_bool)
                    == Some(false),
                json!(false),
                response
                    .pointer("/host/task_ownership/overloaded")
                    .cloned()
                    .unwrap_or(Value::Null),
            ),
        ],
    };
    let failed_checks = checks
        .iter()
        .filter(|check| check.get("passed").and_then(Value::as_bool) != Some(true))
        .cloned()
        .collect::<Vec<_>>();
    json!({
        "status": if failed_checks.is_empty() { "passed" } else { "failed" },
        "path": path,
        "reason": if failed_checks.is_empty() {
            Value::Null
        } else {
            json!("HTTP transport succeeded but the endpoint semantic health contract failed")
        },
        "semantic_checks": checks,
        "failed_checks": failed_checks,
        "response": response,
    })
}

#[derive(Clone, Debug, PartialEq, Eq)]
enum RootExecutionTerminal {
    Pending,
    Completed,
    Failed(String),
}

impl RootExecutionTerminal {
    const fn as_str(&self) -> &'static str {
        match self {
            Self::Pending => "pending",
            Self::Completed => "completed",
            Self::Failed(_) => "failed",
        }
    }
}

#[derive(Clone, Debug)]
struct RootExecutionObservation {
    terminal: RootExecutionTerminal,
    finalized_non_success: Option<String>,
    fingerprint: String,
    summary: Value,
    response_body_bytes: u64,
}

// A Session terminal is absorbing even while its effects remain in custody.
// This observation never upgrades the settlement axis or the success gate.
fn finalized_non_success_terminal_ref(
    projection: &Value,
    execution_id: &str,
    session_id: &str,
    turn_id: &str,
) -> Option<String> {
    for (key, expected) in [
        ("execution_id", execution_id),
        ("session_id", session_id),
        ("turn_id", turn_id),
    ] {
        if expected.is_empty() || projection.get(key)?.as_str()? != expected {
            return None;
        }
    }
    if root_execution_terminal_state(projection) != RootExecutionTerminal::Completed
        || projection.get("revision")?.as_u64()? == 0
    {
        return None;
    }
    let cursor = projection.get("cursor")?.as_u64()?;
    let axes = projection.get("terminal_axes")?;
    let source_cursor = axes.get("source_cursor")?.as_u64()?;
    if cursor == 0
        || source_cursor == 0
        || source_cursor > cursor
        || axes.get("source_race")?.as_bool()?
    {
        return None;
    }
    let outcome = axes.get("outcome")?;
    if !matches!(
        outcome.get("outcome")?.as_str()?,
        "partially_satisfied" | "blocked" | "failed" | "cancelled"
    ) || outcome.get("goal_id")?.as_str()?.is_empty()
        || outcome.get("goal_revision")?.as_u64()? == 0
        || outcome.get("terminal_fence")?.as_str()?.is_empty()
    {
        return None;
    }
    let live = projection.get("live")?;
    let terminal_ref = live.get("terminal_ref")?.as_str()?;
    if !matches!(live.get("status")?.as_str()?, "error" | "cancelled")
        || live.get("turn_id")?.as_str()? != turn_id
        || !terminal_ref.starts_with("turn-terminal:")
    {
        return None;
    }
    let graph = projection.get("graph")?;
    let result_ref = graph.get("terminal_result_ref")?.as_str()?;
    if result_ref.is_empty()
        || axes.pointer("/delivery/runtime_terminal_ref")?.as_str()? != result_ref
    {
        return None;
    }
    let presentation = projection.get("terminal_presentation")?;
    if presentation.get("state")?.as_str()? != "committed"
        || presentation.get("source_execution_id")?.as_str()? != execution_id
    {
        return None;
    }
    let strategy = projection.get("strategy")?;
    let decision = strategy.get("decision_id")?.as_str()?;
    if decision.is_empty()
        || strategy.get("revision")?.as_u64()? == 0
        || strategy.get("execution_id")?.as_str()? != execution_id
        || strategy.get("session_id")?.as_str()? != session_id
    {
        return None;
    }
    let mut matched = projection
        .get("outcomes")?
        .as_array()?
        .iter()
        .filter(|entry| {
            let value = &entry["payload"]["value"];
            entry["kind"] == "outcome"
                && entry["status"] == value["terminal_class"]
                && value["execution_id"] == format!("turn:{decision}")
                && value["execution_graph_ref"] == execution_id
                && value["session_id"] == session_id
                && value["turn_id"] == turn_id
                && matches!(
                    value["terminal_class"].as_str(),
                    Some("failed" | "blocked" | "cancelled" | "partial_failure")
                )
        });
    matched.next()?;
    if matched.next().is_some() {
        return None;
    }
    Some(terminal_ref.to_string())
}

#[derive(Clone, Debug)]
struct ExecutionLiveObservation {
    fingerprint: String,
    summary: Value,
    response_body_bytes: u64,
}

fn live_terminal_belongs_to_root(observation: &ExecutionLiveObservation, root_id: &str) -> bool {
    observation
        .summary
        .get("execution_id")
        .and_then(Value::as_str)
        == Some(root_id)
        && observation
            .summary
            .get("live_status")
            .and_then(Value::as_str)
            .is_some_and(|status| matches!(status, "complete" | "error" | "cancelled"))
}

fn root_node_statuses(projection: &Value) -> Vec<Value> {
    projection
        .pointer("/graph/nodes")
        .and_then(Value::as_array)
        .map(|nodes| {
            nodes
                .iter()
                .map(|node| {
                    json!({
                        "node_id": node.get("node_id"),
                        "kind": node.get("kind"),
                        "status": node.get("status"),
                    })
                })
                .collect()
        })
        .unwrap_or_default()
}

// This machine contract is carried separately from redactable health details.
fn root_history_progress(
    projection: &Value,
    execution_id: &str,
) -> Option<harness_contract::projection::HistoryVerificationProgress> {
    if projection.get("execution_id")?.as_str()? != execution_id {
        return None;
    }
    let source = projection.get("history_verification_progress")?;
    source.get("position")?; // Missing is not the same as an explicit initial null.
    let value =
        serde_json::from_value::<harness_contract::projection::HistoryVerificationProgress>(
            source.clone(),
        )
        .ok()?;
    value.is_valid().then_some(value)
}

fn root_progress_fingerprint(projection: &Value, statuses: &[Value]) -> String {
    let live = projection.get("live").unwrap_or(&Value::Null);
    serde_json::to_string(&json!({
        "projection_revision": projection.get("revision"),
        "node_statuses": statuses,
        "live_revision": live.get("revision"),
        "live_status": live.get("status"),
        "live_output_bytes": live.get("output_bytes"),
        "live_last_progress_at_ms": live.get("last_progress_at_ms"),
    }))
    .unwrap_or_default()
}

fn root_execution_terminal_state(projection: &Value) -> RootExecutionTerminal {
    let Some(nodes) = projection.pointer("/graph/nodes").and_then(Value::as_array) else {
        return RootExecutionTerminal::Pending;
    };
    if nodes.is_empty() {
        return RootExecutionTerminal::Pending;
    }
    let terminal_status =
        |status: &str| matches!(status, "completed" | "failed" | "cancelled" | "blocked");
    if nodes.iter().any(|node| {
        node.get("status")
            .and_then(Value::as_str)
            .is_none_or(|status| !terminal_status(status))
    }) {
        return RootExecutionTerminal::Pending;
    }
    if nodes.iter().any(|node| {
        node.get("kind").and_then(Value::as_str) == Some("synthesize")
            && node.get("status").and_then(Value::as_str) == Some("completed")
    }) {
        return RootExecutionTerminal::Completed;
    }
    let statuses = nodes
        .iter()
        .map(|node| {
            format!(
                "{}:{}",
                node.get("kind")
                    .and_then(Value::as_str)
                    .unwrap_or("unknown"),
                node.get("status")
                    .and_then(Value::as_str)
                    .unwrap_or("unknown")
            )
        })
        .collect::<Vec<_>>()
        .join(",");
    RootExecutionTerminal::Failed(format!(
        "root execution reached a terminal graph state without completed synthesis: {statuses}"
    ))
}

/// The window in which the U5 consumer may collect its resource evidence.
///
/// The evidence collection is bounded by the scenario's own deadline. An
/// earlier five second cap covered the whole window, so a real provider that
/// had not yet published its first durable event exhausted the budget before
/// any IO happened and the scenario ended with no acceptance fact at all.
fn u5_evidence_window(scenario_deadline: Instant, u5_deadline: Option<Instant>) -> Instant {
    u5_deadline.map_or(scenario_deadline, |global| global.min(scenario_deadline))
}

/// One timeline read stays bounded even while the collection window runs.
fn u5_read_deadline(window: Instant) -> Instant {
    window.min(Instant::now() + Duration::from_secs(5))
}

impl LiveScenarioRunner {
    /// Consume only the two fresh Sessions created by this composite driver.
    /// The caller supplies the original authenticated client and trusted host
    /// owner. This method does not authenticate a caller-authored owner object;
    /// Live F supplies only the inherited, validated host; tests may use doubles.
    fn read_u5_resource_witnesses(
        &self,
        owner: &U5Owner,
        sessions: &[String; 2],
        deadline: Instant,
    ) -> Result<U5ResourceEvidence, String> {
        use std::io::Read;
        if !u5_valid_owner(owner, &self.base_url)
            || sessions[0].is_empty()
            || sessions[1].is_empty()
            || sessions[0] == sessions[1]
        {
            return Err("U5 owner or fresh Session pair missing".into());
        }
        // The collection window is the scenario's own deadline. The previous
        // five second cap was applied to the whole window, so a real provider
        // that had not yet produced its first durable timeline event exhausted
        // the budget before any IO happened and the scenario ended without a
        // single acceptance fact. The short bound belongs to one timeline
        // read, not to the evidence collection.
        let window_deadline = u5_evidence_window(deadline, self.u5_deadline);
        let mut bytes_left = 2 * 1024 * 1024usize;
        let mut events_left = 512usize;
        let mut pages_left = 32usize;
        let mut observations = Vec::new();
        let mut source_refs = Vec::new();
        let mut source_events: BTreeMap<(String, u64), Value> = BTreeMap::new();
        let mut source_positions: BTreeMap<(u64, u32), (String, u64)> = BTreeMap::new();
        for session in sessions {
            let mut observer = LiveScenarioObserver::default();
            loop {
                let window_remaining = window_deadline.saturating_duration_since(Instant::now());
                if window_remaining.is_zero()
                    || bytes_left == 0
                    || events_left == 0
                    || pages_left == 0
                {
                    return Err(format!(
                        "U5 resource consumer budget exhausted before IO: time={}, bytes={}, events={}, pages={}",
                        window_remaining.is_zero(), bytes_left == 0, events_left == 0, pages_left == 0
                    ));
                }
                // One read stays bounded; the window keeps running.
                let deadline = u5_read_deadline(window_deadline);
                if let Some(host) = &self.u5_host {
                    host.validate_live_until(deadline)?;
                }
                let remaining = deadline.saturating_duration_since(Instant::now());
                if remaining.is_zero() {
                    return Err("U5 host exhausted reader deadline".into());
                }
                pages_left -= 1;
                let expected_cursor = observer.timeline_cursor().map(str::to_owned);
                // One page has to fit in the remaining byte budget. A busy
                // session produces large timeline pages, and refusing the
                // whole read turned a readable scenario into "exceeds
                // remaining byte budget" instead of a business verdict. The
                // page size shrinks until the page fits; the total byte,
                // event and page budgets still bound the whole read.
                let mut page_limit = events_left.clamp(1, 100);
                let (mut response, url, expected_length) = loop {
                    let mut url = reqwest::Url::parse(&self.base_url).map_err(|e| e.to_string())?;
                    url.set_path("/api/runtime/timeline");
                    url.set_query(None);
                    {
                        let mut query = url.query_pairs_mut();
                        query.append_pair("session_id", session);
                        query.append_pair("limit", &page_limit.to_string());
                        if let Some(cursor) = &expected_cursor {
                            query.append_pair("cursor", cursor);
                        }
                    }
                    let response = self
                        .client
                        .get(url.clone())
                        .timeout(remaining)
                        .send()
                        .map_err(|e| e.to_string())?;
                    if response.url() != &url || !response.status().is_success() {
                        return Err("U5 resource response redirected or failed".into());
                    }
                    let expected_length = response.content_length();
                    if expected_length.is_some_and(|size| size > bytes_left as u64) {
                        if page_limit > 1 {
                            page_limit = (page_limit / 2).max(1);
                            continue;
                        }
                        return Err("U5 resource response exceeds remaining byte budget".into());
                    }
                    break (response, url, expected_length);
                };
                let mut body = Vec::new();
                let mut buffer = [0u8; 8192];
                loop {
                    if Instant::now() >= deadline {
                        return Err("U5 resource read deadline reached".into());
                    }
                    if expected_length == Some(body.len() as u64) {
                        break;
                    }
                    if bytes_left == 0 {
                        return Err("U5 resource byte budget exhausted before stream read".into());
                    }
                    let max = buffer.len().min(bytes_left);
                    let count = response
                        .read(&mut buffer[..max])
                        .map_err(|e| e.to_string())?;
                    if count == 0 {
                        break;
                    }
                    if count > bytes_left {
                        return Err("U5 resource stream exceeds byte budget".into());
                    }
                    bytes_left -= count;
                    body.extend_from_slice(&buffer[..count]);
                }
                if Instant::now() >= deadline {
                    return Err("U5 resource read deadline reached".into());
                }
                if expected_length.is_some_and(|size| size != body.len() as u64) {
                    return Err("U5 resource body length mismatch".into());
                }
                let mut page: Value = serde_json::from_slice(&body)
                    .map_err(|_| "U5 invalid resource timeline JSON")?;
                if page["session_id"] != *session
                    || page.get("cursor")
                        != Some(&expected_cursor.as_ref().map_or(Value::Null, |c| json!(c)))
                    || page["has_more"].as_bool().is_none()
                    || page["degraded"] != false
                {
                    return Err("U5 resource page Session/cursor/completeness mismatch".into());
                }
                self.hydrate_timeline_page(session, &mut page)?;
                let events = page["events"]
                    .as_array()
                    .ok_or("U5 resource page events missing")?;
                events_left = events_left
                    .checked_sub(events.len())
                    .ok_or("U5 resource event budget exceeded")?;
                if page.get("next_cursor")
                    != Some(&u5_page_cursor(expected_cursor.as_deref(), events)?)
                {
                    return Err("U5 next cursor is not supported by page source positions".into());
                }
                for event in events {
                    if event["source"] == "runtime_lifecycle" {
                        let stream = event["stream_id"]
                            .as_str()
                            .filter(|s| !s.is_empty())
                            .ok_or("U5 runtime stream missing")?;
                        let sequence = event["sequence"]
                            .as_u64()
                            .filter(|n| *n > 0)
                            .ok_or("U5 runtime sequence missing")?;
                        let cursor = event["commit_cursor"]
                            .as_u64()
                            .ok_or("U5 runtime cursor missing")?;
                        let index = event["transaction_index"]
                            .as_u64()
                            .and_then(|n| u32::try_from(n).ok())
                            .ok_or("U5 runtime index missing")?;
                        let key = (stream.to_string(), sequence);
                        if source_events.get(&key).is_some_and(|old| old != event)
                            || source_positions
                                .get(&(cursor, index))
                                .is_some_and(|old| old != &key)
                        {
                            return Err("U5 conflicting event at immutable source position".into());
                        }
                        source_events.insert(key.clone(), event.clone());
                        source_positions.insert((cursor, index), key);
                    }
                }
                let result = observer.observe_timeline_page(url.as_str(), &Ok(page.clone()), 0)?;
                for event in events {
                    if let Some((observation, source)) = u5_resource_observation(event, session)? {
                        if !source_refs.contains(&source) {
                            observations.push(observation);
                            source_refs.push(source);
                        }
                    }
                }
                if !result.has_more {
                    break;
                }
            }
        }
        Ok(U5ResourceEvidence {
            owner: owner.clone(),
            observations,
            source_refs,
            selected_witnesses_complete: true,
        })
    }

    fn run_u5_pair(
        &self,
        mode: U5Mode,
        spec: LiveScenarioSpec,
        telemetry: Option<u64>,
        source: &dyn U5EvidenceReader,
    ) -> Value {
        let mut owner = match source.owner() {
            Ok(owner) if u5_valid_owner(&owner, &self.base_url) => owner,
            _ => return u5_gated(U5_MISSING.into()),
        };
        if std::env::var_os("COWD_EVAL_RESUME_SESSION").is_some() {
            return u5_gated(
                "U5 requires two fresh independent Sessions, not a single resumed Session".into(),
            );
        }
        let started = Instant::now();
        let timeout = spec
            .timeout
            .with_team_nominal_env()
            .with_cap(self.timeout_cap);
        let deadline = started
            + timeout
                .absolute_wait
                .unwrap_or(Duration::from_secs(600))
                .min(Duration::from_secs(600));
        let runner = Self {
            client: self.client.clone(),
            base_url: self.base_url.clone(),
            timeout_cap: self.timeout_cap,
            poll_interval: self.poll_interval,
            model: self.model.clone(),
            claim_scope: self.claim_scope,
            u5_deadline: Some(deadline),
            u5_host: self.u5_host.clone(),
            timeline_bodies: std::sync::Mutex::new(std::collections::BTreeMap::new()),
            message_bodies: std::sync::Mutex::new(std::collections::BTreeMap::new()),
        };
        let inputs = u5_inputs();
        let mut reads = Vec::new();
        for (input, bytes) in inputs.iter().zip([
            include_bytes!("../../../Cargo.toml").as_slice(),
            include_bytes!("../../runtime/Cargo.toml").as_slice(),
        ]) {
            let expected = match preregister_read_paths(input.acceptance.read_obligations()) {
                Ok(expected) => expected,
                Err(error) => return u5_gated(error),
            };
            let root = std::env::var_os("COWD_EVAL_WORKSPACE")
                .map(std::path::PathBuf::from)
                .or_else(|| std::env::current_dir().ok());
            let matches = root.as_ref().is_some_and(|root| {
                expected
                    .keys()
                    .all(|path| std::fs::read(root.join(path)).is_ok_and(|actual| actual == bytes))
            });
            if !matches {
                return u5_gated(
                    "U5 input source differs from the independently frozen manifest".into(),
                );
            }
            reads.push(expected);
        }
        // Both sources are frozen before the first actor or message exists.
        let mut a = match SessionActor::create(
            &runner.client,
            &runner.base_url,
            runner.model.as_deref(),
            "harness-u5-a",
            deadline,
        ) {
            Ok(actor) => actor,
            Err(error) => return u5_gated(error),
        };
        let mut b = match SessionActor::create(
            &runner.client,
            &runner.base_url,
            runner.model.as_deref(),
            "harness-u5-b",
            deadline,
        ) {
            Ok(actor) => actor,
            Err(error) => {
                let cleanup = a.finish();
                return json!({"status":"failed","error":error,"actor_cleanup":cleanup});
            }
        };
        let sessions = [a.session_id().to_string(), b.session_id().to_string()];
        if mode == U5Mode::Cancel {
            let mut bytes_left = 2 * 1024 * 1024;
            let leases =
                reqwest::Url::parse(&format!("{}/api/runtime/session-leases", runner.base_url))
                    .map_err(|e| e.to_string())
                    .and_then(|url| {
                        runner.read_u5_json(
                            url,
                            deadline.min(Instant::now() + Duration::from_secs(5)),
                            &mut bytes_left,
                        )
                    });
            let Some(principal) = leases
                .as_ref()
                .ok()
                .and_then(|leases| u5_cancel_principal(leases, &sessions))
            else {
                let left = a.finish();
                let right = b.finish();
                return json!({"status":"failed","reason":"U5 original writer principal unavailable",
                    "actor_cleanup":[left.is_ok(),right.is_ok()]});
            };
            owner.principal_actor = principal;
        }
        let right_reads = reads.pop().expect("two preregistered inputs");
        let left_reads = reads.pop().expect("two preregistered inputs");
        let run_left = |opened| {
            runner.run_u5_actor(
                mode, inputs[0], telemetry, started, timeout, a, left_reads, source, &owner,
                &sessions, opened,
            )
        };
        let run_right = || {
            runner.run_u5_actor(
                U5Mode::Fairness,
                inputs[1],
                telemetry,
                started,
                timeout,
                b,
                right_reads,
                source,
                &owner,
                &sessions,
                None,
            )
        };
        let (left, right, evidence) = if mode == U5Mode::Cancel {
            u5_parallel_with_observer(
                deadline,
                |opened| run_left(Some(opened)),
                run_right,
                || runner.read_u5_resource_witnesses(&owner, &sessions, deadline),
            )
        } else {
            let (left, right) = u5_parallel(deadline, || run_left(None), run_right);
            let evidence = runner.read_u5_resource_witnesses(&owner, &sessions, deadline);
            (left, right, evidence)
        };
        let internal = match evidence {
            Ok(evidence) => u5_pair_acceptance(
                mode,
                &owner,
                &sessions,
                &left.report,
                &right.report,
                &evidence,
                left.cancellation.as_ref(),
            ),
            Err(error) => json!({"internal_passed":false,"reason":error}),
        };
        // The original launcher stops Gateway only AFTER harness exits. Never
        // wait for that V1 here, nor publish internal success as final success.
        json!({"scenario_id":spec.id,"status":if internal["internal_passed"]==true {"pending_outer_cleanup"} else {"failed"},
            "acceptance":{"passed":u5_final_acceptance(&internal,&owner,None),"checks":internal},"sessions":[left.report,right.report],
            "cancellation_request":left.cancellation.as_ref().map(|request| json!({"session_id":request.identity.session,"turn_id":request.identity.turn,"execution_id":request.identity.root,"cancellation_id":request.cancellation_id,"started_source":request.started_source})),
            "outer_cleanup":"not_observed","release_certified":false})
    }

    #[allow(clippy::too_many_arguments)]
    fn run_u5_actor(
        &self,
        mode: U5Mode,
        spec: LiveScenarioSpec,
        telemetry: Option<u64>,
        started: Instant,
        timeout: LiveScenarioTimeout,
        mut actor: SessionActor<'_>,
        reads: BTreeMap<String, harness_contract::context::WorkspacePathIdentity>,
        source: &dyn U5EvidenceReader,
        owner: &U5Owner,
        sessions: &[String; 2],
        opened: Option<std::sync::mpsc::Sender<()>>,
    ) -> U5ActorOutcome {
        let mut active_identity = None;
        let mut cancellation = None;
        let cancellation_id = format!("u5:{}", uuid::Uuid::new_v4());
        let attempt = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            match self.admit_scenario(
                spec,
                telemetry,
                started,
                None,
                Vec::new(),
                &mut actor,
                Some(reads),
            ) {
                Err(error) => error,
                Ok(admitted) => {
                    active_identity = Some(admitted.identity());
                    if mode == U5Mode::Cancel {
                        let identity = admitted.identity();
                        match self.observe_u5_cancel(
                            &identity,
                            owner,
                            source,
                            sessions,
                            &mut actor,
                            started,
                            &cancellation_id,
                            opened,
                        ) {
                            Ok((result, request)) => {
                                cancellation = Some(request);
                                result
                            }
                            Err(error) => {
                                // A failed/unknown HTTP response does not mint a
                                // new logical cancellation during cleanup.
                                let cleanup = actor.post_cleanup_mutation(
                                    &format!("/api/sessions/{}/cancel", identity.session),
                                    json!({"cancellation_id":cancellation_id,
                                        "expected_execution_id":identity.root,"expected_turn_id":identity.turn}),
                                );
                                json!({"scenario_id":spec.id,"status":"failed","error":error,"cancellation_id":cancellation_id,"cancellation_cleanup":cleanup,
                                "session_id":identity.session,"turn_id":identity.turn,"execution_id":identity.root})
                            }
                        }
                    } else {
                        self.observe_admitted_scenario(spec, started, timeout, admitted, &mut actor)
                    }
                }
            }
        }));
        let mut result = match attempt {
            Ok(result) => result,
            Err(_) => {
                if let Some(identity) = active_identity {
                    if mode == U5Mode::Cancel {
                        let _ = actor.post_cleanup_mutation(
                            &format!("/api/sessions/{}/cancel", identity.session),
                            json!({"cancellation_id":cancellation_id,
                                "expected_execution_id":identity.root,"expected_turn_id":identity.turn}),
                        );
                    } else {
                        let _ = self.cancel_execution_lineage(
                            &identity.root,
                            &mut actor,
                            &mut Vec::new(),
                        );
                    }
                }
                json!({"scenario_id":spec.id,"status":"failed","reason":"U5 actor panicked; original evidence must be retained"})
            }
        };
        let cleanup = actor.finish();
        if cleanup.is_err() {
            result["status"] = json!("failed");
        }
        result["actor_cleanup"] = json!({"passed":cleanup.is_ok()});
        U5ActorOutcome {
            report: result,
            cancellation,
        }
    }

    fn read_u5_json(
        &self,
        url: reqwest::Url,
        deadline: Instant,
        bytes_left: &mut usize,
    ) -> Result<Value, String> {
        use std::io::Read;
        if let Some(host) = &self.u5_host {
            host.validate_live_until(deadline)?;
        }
        let remaining = deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() || *bytes_left == 0 {
            return Err("U5 evidence budget exhausted before IO".into());
        }
        let mut response = self
            .client
            .get(url.clone())
            .timeout(remaining)
            .send()
            .map_err(|e| e.to_string())?;
        if response.url() != &url
            || !response.status().is_success()
            || response
                .content_length()
                .is_some_and(|n| n > *bytes_left as u64)
        {
            return Err("U5 evidence response rejected".into());
        }
        let mut body = Vec::new();
        let mut buffer = [0u8; 8192];
        loop {
            if Instant::now() >= deadline || *bytes_left == 0 {
                return Err("U5 evidence stream budget exhausted".into());
            }
            let max = buffer.len().min(*bytes_left);
            let n = response
                .read(&mut buffer[..max])
                .map_err(|e| e.to_string())?;
            if n == 0 {
                break;
            }
            *bytes_left -= n;
            body.extend_from_slice(&buffer[..n]);
        }
        if Instant::now() >= deadline {
            return Err("U5 evidence deadline reached".into());
        }
        serde_json::from_slice(&body).map_err(|e| e.to_string())
    }

    fn read_u5_session_events(
        &self,
        session: &str,
        deadline: Instant,
    ) -> Result<Vec<Value>, String> {
        let deadline = deadline.min(Instant::now() + Duration::from_secs(5));
        let mut bytes_left = 2 * 1024 * 1024usize;
        let mut events = Vec::new();
        let mut next = 0u64;
        let mut selected_total = None;
        for _ in 0..32 {
            if Instant::now() >= deadline || bytes_left == 0 || events.len() >= 512 {
                return Err("U5 Session evidence budget exhausted before IO".into());
            }
            if let Some(host) = &self.u5_host {
                host.validate_live_until(deadline)?;
            }
            let mut url = reqwest::Url::parse(&self.base_url).map_err(|e| e.to_string())?;
            url.path_segments_mut()
                .map_err(|_| "U5 invalid Session URL")?
                .extend(["api", "sessions", session, "events"]);
            let limit = 100usize.min(512 - events.len());
            url.query_pairs_mut()
                .append_pair("from_seq", &next.to_string())
                .append_pair("limit", &limit.to_string())
                .append_pair("include_payload", "true");
            // Session counts and lists are separate reads. A concurrent append
            // can make the returned list longer than its earlier count; retry
            // the same page within the existing deadline and byte budget.
            let mut attempt = 0;
            let page = loop {
                let page = self.read_u5_json(url.clone(), deadline, &mut bytes_left)?;
                if page["session_id"] != session
                    || page["from_seq"] != next
                    || page["include_payload"] != true
                    || page["limit"] != limit
                {
                    return Err("U5 Session evidence page identity mismatch".into());
                }
                let total = page["total"]
                    .as_u64()
                    .ok_or("U5 missing Session event count")?;
                let rows = page["events"]
                    .as_array()
                    .ok_or("U5 Session events missing")?;
                if rows.len() > limit
                    || page["has_more"].as_bool() != Some((rows.len() as u64) < total)
                {
                    return Err(format!("U5 Session pagination contract mismatch: rows={} limit={} total={} has_more={:?}", rows.len(), limit, total, page["has_more"].as_bool()));
                }
                if total < rows.len() as u64 {
                    attempt += 1;
                    if attempt >= 3 {
                        return Err(format!("U5 Session pagination contract mismatch: count remained below rows after {attempt} bounded reads; rows={} total={total}", rows.len()));
                    }
                    continue;
                }
                break page;
            };
            if page["session_id"] != session
                || page["from_seq"] != next
                || page["include_payload"] != true
                || page["limit"] != limit
            {
                return Err("U5 Session evidence page identity mismatch".into());
            }
            let total = page["total"]
                .as_u64()
                .ok_or("U5 missing Session event count")?;
            let initial_total = *selected_total.get_or_insert(total);
            if initial_total > 512 {
                return Err("U5 selected Session prefix exceeds event budget".into());
            }
            let rows = page["events"]
                .as_array()
                .ok_or("U5 Session events missing")?;
            if rows.len() > limit
                || page["has_more"].as_bool() != Some((rows.len() as u64) < total)
                || total < rows.len() as u64
            {
                return Err("U5 Session pagination contract mismatch".into());
            }
            // count_events_from is sampled before get_events_limited. Select
            // that first count's immutable prefix; later appends never move it.
            // No server-side through/snapshot guarantee is invented here.
            for row in rows {
                let sequence = row["sequence"]
                    .as_u64()
                    .ok_or("U5 Session event sequence missing")?;
                if sequence < next || row["session_id"] != session {
                    return Err("U5 Session event position/session mismatch".into());
                }
                next = sequence
                    .checked_add(1)
                    .ok_or("U5 Session sequence overflow")?;
                if events.len() < initial_total as usize {
                    events.push(row.clone());
                }
            }
            if events.len() == initial_total as usize {
                return Ok(events);
            }
            if rows.is_empty() {
                return Err("U5 selected Session prefix incomplete".into());
            }
        }
        Err("U5 Session evidence page budget exhausted".into())
    }

    fn observe_u5_cancel(
        &self,
        identity: &U5Identity,
        owner: &U5Owner,
        _source: &dyn U5EvidenceReader,
        sessions: &[String; 2],
        actor: &mut SessionActor<'_>,
        started: Instant,
        cancellation_id: &str,
        opened_signal: Option<std::sync::mpsc::Sender<()>>,
    ) -> Result<(Value, U5CancelContext), String> {
        let deadline = self
            .u5_deadline
            .ok_or("U5 missing shared observation deadline")?;
        let start_deadline = deadline.min(started + Duration::from_secs(90));
        let opened_event = loop {
            if Instant::now() >= start_deadline {
                return Err("U5 active physical start coverage missing".into());
            }
            actor.maintain_receipt_authority()?;
            let events = self.read_u5_session_events(&identity.session, start_deadline)?;
            if let Some(event) = events.iter().rev().find(|event| {
                u5_opened_identity(event, identity).is_some_and(|physical| {
                    !events.iter().any(|later| {
                        later["sequence"].as_u64() > event["sequence"].as_u64()
                            && later["type"] == "context.provider_attempt_outcome"
                            && later["payload"]["request_id"] == physical.request_id
                    })
                })
            }) {
                break event.clone();
            }
            thread::sleep(
                self.poll_interval
                    .min(start_deadline.saturating_duration_since(Instant::now())),
            );
        };
        if let Some(signal) = opened_signal {
            let _ = signal.send(());
        }
        let projection = self.u5_cancel_projection(identity, "before_cancel_post", deadline)?;
        if projection
            .pointer("/terminal_axes/execution/phase")
            .and_then(Value::as_str)
            == Some("terminal")
        {
            return Err("U5 EOF/terminal won before active cancellation; coverage not hit".into());
        }
        let request = U5CancelContext {
            identity: identity.clone(),
            cancellation_id: cancellation_id.to_owned(),
            started_source: opened_event["event_id"]
                .as_str()
                .ok_or("U5 open source missing")?
                .into(),
            opened_event,
        };
        let body = json!({"cancellation_id":cancellation_id,"expected_execution_id":identity.root,"expected_turn_id":identity.turn});
        let mut last_observation = Value::Null;
        loop {
            if Instant::now() >= deadline {
                return Err(format!("U5 cancellation remains unproven at the original deadline; last_observation={last_observation}"));
            }
            actor.maintain_receipt_authority()?;
            let raw = actor
                .post_mutation(
                    &format!("/api/sessions/{}/cancel", identity.session),
                    body.clone(),
                )
                .map_err(|error| format!("cancel_post: {error}"))?;
            let receipt: harness_contract::turn::CancellationReceipt =
                serde_json::from_value(raw).map_err(|e| e.to_string())?;
            if receipt.status == harness_contract::turn::CancellationStatus::AlreadyTerminal {
                return Err("U5 AlreadyTerminal does not cover active cancellation".into());
            }
            let projection = self.u5_cancel_projection(identity, "after_cancel_post", deadline)?;
            let settled =
                u5_cancel_settled(identity, owner, &cancellation_id, &receipt, &projection);
            last_observation = json!({
                "receipt_status": receipt.status,
                "receipt_identity_matches": receipt.cancellation_id == cancellation_id
                    && receipt.session_id == identity.session && receipt.turn_id == identity.turn
                    && receipt.execution_id == identity.root && receipt.actor_id == owner.principal_actor,
                "receipt_cause": receipt.cause,
                "receipt_journal_sequence": receipt.journal_sequence,
                "receipt_effective_at_ms": receipt.effective_at_ms,
                "projection_identity_matches": projection["execution_id"] == identity.root
                    && projection["session_id"] == identity.session && projection["turn_id"] == identity.turn,
                "terminal_axes": projection.get("terminal_axes"),
                "settled": settled,
                "physical_evidence": "not_yet_proven"
            });
            if settled {
                let events = self.read_u5_session_events(&identity.session, deadline)?;
                let resources = self.read_u5_resource_witnesses(owner, sessions, deadline)?;
                if let Some(physical) =
                    u5_physical_cancel_evidence(&request, owner, &events, &resources)
                {
                    let provider_events = events
                        .iter()
                        .filter(|e| {
                            matches!(
                                e["type"].as_str(),
                                Some(
                                    "context.provider_request_packed"
                                        | "context.provider_attempt_outcome"
                                )
                            )
                        })
                        .map(|e| {
                            let mut e = e.clone();
                            e["kind"] = e["type"].clone();
                            e
                        })
                        .collect::<Vec<_>>();
                    return Ok((
                        json!({"status":"cancelled","session_id":identity.session,"turn_id":identity.turn,
                    "execution_id":identity.root,"receipt":receipt,"projection":projection,
                    "physical_cancellation":physical,"physical_events":events,"u5_provider_events":provider_events,
                    "remote_server_inference_stop":"unknown","remote_billing_stop":"unknown"}),
                        request,
                    ));
                }
            }
            thread::sleep(
                self.poll_interval
                    .min(deadline.saturating_duration_since(Instant::now())),
            );
        }
    }

    fn run(&self, provider_token_telemetry_limit: Option<u64>) -> Value {
        let claim_scope = self.claim_scope;
        // These two focused HTTP Session flows use the Session presence ledger
        // and public terminal outbox; the separate app SurfaceHost is observed.
        // Mixed/v1 selections keep the original full health requirement.
        let v2_simple_only = std::env::var("COWD_EVAL_REVISION").ok().as_deref()
            == Some("n8-eval-v2")
            && selected_live_scenario_ids().as_ref().is_some_and(|ids| {
                !ids.is_empty()
                    && ids.iter().all(|id| {
                        matches!(id.as_str(), "live_direct_terminal" | "live_tool_evidence")
                            && v2_group_one_prompt(id).is_some()
                    })
            });
        let health_observations = [
            ("gateway", "/healthz", LiveHealthContract::Gateway),
            (
                "runtime",
                "/api/runtime/status",
                LiveHealthContract::Runtime,
            ),
            (
                "runtime_outbox",
                "/api/runtime/outbox",
                LiveHealthContract::RuntimeOutbox,
            ),
            (
                "runtime_control_plane",
                "/api/runtime/control-plane",
                LiveHealthContract::RuntimeControlPlane,
            ),
            (
                "evolution_projector",
                "/api/evolution/signals",
                LiveHealthContract::EvolutionProjectors,
            ),
            (
                "surface_host",
                "/api/surfaces/health",
                LiveHealthContract::SurfaceHost,
            ),
        ]
        .into_iter()
        .map(|(id, path, contract)| {
            let observed = self.get_json(path);
            (id.to_string(), {
                let mut value = match observed {
                    Ok(response) => semantic_health_observation(path, contract, response),
                    Err(error) => json!({"status": "failed", "path": path, "error": error}),
                };
                value["role"] = json!(if v2_simple_only && id == "surface_host" {
                    "observation"
                } else {
                    "required"
                });
                value
            })
        })
        .collect::<serde_json::Map<String, Value>>();
        let health_passed = health_observations.values().all(|observation| {
            observation["role"] == "observation" || observation["status"] == "passed"
        });
        let mut scenario_specs = vec![
            LiveScenarioSpec {
                id: "live_direct_terminal",
                prompt: "只回答 7 乘以 8 的结果。不要调用工具，不要组队。",
                acceptance: LiveAcceptance::Contains("56"),
                timeout: LiveScenarioTimeout::direct(),
            },
            // PLAN Experiment Level 1: the minimal capability probe.
            //
            // Deliberately neutral - it names the objective and the paths and
            // says nothing about batching, orchestration or efficiency. That is
            // what makes it a controlled measurement: any difference between
            // builds is attributable to the tool surface the model can see, not
            // to a hint we planted in the prompt. Earlier probes used a
            // multi-team collaboration scenario, which is far too heavy to
            // isolate whether one primitive works at all.
            //
            // Required facts are pinned per file so completion is unambiguous.
            LiveScenarioSpec {
                id: "live_minimal_batch_read",
                prompt: "请读取以下 6 个源码文件，并对每个文件给出一个可核验的事实（文件路径 + 事实）。crates/tools/src/lib.rs —— 行首 pub mod 声明数；workspace 的成员 crate 数量从根 Cargo.toml 读取。crates/runtime/src/lib.rs —— 顶层 `pub mod` / `pub use` 的数量。crates/memory/src/lib.rs —— 记忆 crate 的模块数量。crates/gateway/src/main.rs —— main.rs 的行数。crates/provider/src/lib.rs —— provider crate 的公开导出条数。crates/harness-eval/src/lib.rs —— harness-eval 的行数。声明数量按源码行首声明计数：runtime 的 pub mod 与 pub use 声明总数；memory 的 mod、pub mod 与 pub(crate) mod 声明总数；provider 的 pub use 声明总数（分组 use 算一条）。行数按 UTF-8 行迭代计数，末行无换行也算一行。回答契约 k02-numeric-v4：给出 JSON 对象，键为 Cargo.toml 和上述六个完整路径，值分别为对应整数；也接受每行一条“路径: 整数”或两列表格。不要加入互相矛盾的内容。只使用只读工具，不要调用 bash 或任何写工具；读不到就保留 unresolved，不要凭先验知识作答。",
                acceptance: LiveAcceptance::Facet {
                    facet_id: "read_six_named_files",
                    capability: "read every named file and report one verifiable fact from it",
                    required_read_paths: &[
                        "crates/tools/src/lib.rs",
                        "Cargo.toml",
                        "crates/runtime/src/lib.rs",
                        "crates/memory/src/lib.rs",
                        "crates/gateway/src/main.rs",
                        "crates/provider/src/lib.rs",
                        "crates/harness-eval/src/lib.rs",
                    ],
                    answer_contains: &[],
                    keep_unresolved_ok: true,
                },
                timeout: LiveScenarioTimeout::tool(),
            },
            // PLAN Experiment Level 1, facet 2: deterministic reduction OUTSIDE
            // the model. Same neutral-prompt discipline as facet 1 - the
            // objective names the work and says nothing about sandboxes,
            // scripting or efficiency. This facet isolates whether the model can
            // move counting/aggregation into `compute` instead of pulling every
            // file body into context, which is the only path available now that
            // we know there is no AST extractor.
            LiveScenarioSpec {
                id: "live_minimal_compute_reduce",
                prompt: "请统计本 workspace 中 Rust 源码的总行数、以及 `.rs` 文件的数量，并给出 `crates/` 下哪一个 crate 的 `.rs` 文件最多（给出 crate 名与文件数）。范围是工作区内实际 .rs 文件，越界符号链接不跟随；UTF-8 按行迭代，末行无换行也计一行；crate 按最近的 Cargo.toml package 名归属，如有并列任报一个。回答契约 k02-numeric-v4：可用 JSON 对象 total_lines、rs_files、top_crate、top_crate_files（数值为整数），也接受每行“总行数/文件数/最多crate/最多crate文件数: 值”或同义英文键及两列表格。不要加入互相矛盾的内容。请实际使用只读编排 compute 完成归约；compute 步骤的返回值应是与最终答案相同字段的 JSON 对象，供核验证据。只使用只读工具，不要调用 bash 或任何写工具；不要逐个人工累加文件内容。",
                acceptance: LiveAcceptance::Facet {
                    facet_id: "deterministic_reduction_outside_the_model",
                    capability: "aggregate across files without moving their bodies into context",
                    required_read_paths: &[],
                    answer_contains: &[],
                    keep_unresolved_ok: true,
                },
                timeout: LiveScenarioTimeout::tool(),
            },
            LiveScenarioSpec {
                id: "live_tool_evidence",
                prompt: "请读取当前工作区的 Cargo.toml，给出 workspace package version 和文件路径。必须通过只读工具取得证据，不要猜测。",
                acceptance: LiveAcceptance::RequiresToolEvidence {
                    tool_name: "read_file",
                    target_path: "Cargo.toml",
                },
                timeout: LiveScenarioTimeout::tool(),
            },
            LiveScenarioSpec {
                id: "live_single_architecture_baseline",
                prompt: "请单独完成一次复杂架构审查，不要启动团队。【取证要求】结论必须建立在本次真实读取到的源码内容上：至少 3 个来自不同 crate 的源码文件要被真正读到内容（列举路径不算）。如何读最有效由你自己决定——可以一次 tool_orchestrate 批量读，也可以逐个读；读不到就保留 unresolved，不要凭先验知识下结论。基于你实际读到的源码内容，分别分析 runtime、memory、gateway 的职责边界、各自的 canonical state 或事件真相、一个潜在风险，并在结论里引用你实际读过的文件路径。只陈述本次实际读取到源码所能验证的结论；不要加入“无法确认/无法判断/未确认/需要进一步检查”之类的保留项。选择最短路径。能用一次 `tool_orchestrate` 编排完成的，就不要拆成多个回合逐个调用：一个编排最多 400 次子调用、50 个步骤，其中 `map` 可对列表逐项并行处理，`filter`/`collect` 做筛选与聚合(count/first/last/join/sum)，`when`/`repeat` 表达条件与循环，`compute` 在只读沙箱内对编排已取到的数据做确定性地计算与统计。因此：跨文件的统计、过滤、分支与交叉校验，请放进编排的 `compute` 步骤在模型外完成，只把摘要带回上下文，而不要把大量原文逐段搬进上下文；需要多轮才能收敛的长确定性任务，也可以用 `repeat` 在一个编排内描述完整流程。如果你判断某个目标用单个工具更直接，那也尽管直接用——编排是手段，最短路径才是目的。只读结果被截断时，用 `read_ref` 按工具返回的 `tool://` 证据引用取回正文。可用工具：read_file、glob_search、grep_search、workspace_snapshot、tool_orchestrate、execute_code、read_ref。不要调用 bash 或任何写工具。",
                acceptance: LiveAcceptance::ArchitectureQuality {
                    minimum_teams: 0,
                    minimum_claimed_cross_team_edges: 0,
                    evidence_profile: ArchitectureEvidenceProfile::Basic,
                },
                timeout: LiveScenarioTimeout::team(),
            },
            LiveScenarioSpec {
                id: EXPLICIT_TEAM_SCENARIO_ID,
                prompt: "【操作者要求】本场景要求实际启动 3 个 Team（操作者给定的硬性验收约束）；Team 的用途、角色、Task 划分、依赖与综合仍由你自主决定。请对三个独立责任域分别取得只读工具证据并交叉核验，最后统一综合结论。责任域一核查策略选择与执行义务，责任域二核查状态持久化与恢复，责任域三核查最终验收与投影。必须列出至少三个本次实际读取的完整 `crates/.../*.rs` 源码路径，只陈述工具证据能够验证的事实；选择最短路径。能用一次 `tool_orchestrate` 编排完成的，就不要拆成多个回合逐个调用：一个编排最多 400 次子调用、50 个步骤，其中 `map` 可对列表逐项并行处理，`filter`/`collect` 做筛选与聚合(count/first/last/join/sum)，`when`/`repeat` 表达条件与循环，`compute` 在只读沙箱内对编排已取到的数据做确定性地计算与统计。因此：跨文件的统计、过滤、分支与交叉校验，请放进编排的 `compute` 步骤在模型外完成，只把摘要带回上下文，而不要把大量原文逐段搬进上下文；需要多轮才能收敛的长确定性任务，也可以用 `repeat` 在一个编排内描述完整流程。如果你判断某个目标用单个工具更直接，那也尽管直接用——编排是手段，最短路径才是目的。只读结果被截断时，用 `read_ref` 按工具返回的 `tool://` 证据引用取回正文。可用工具：read_file、glob_search、grep_search、workspace_snapshot、tool_orchestrate、execute_code、read_ref。不要调用 bash 或任何写工具。",
                acceptance: LiveAcceptance::ArchitectureQuality {
                    minimum_teams: 3,
                    minimum_claimed_cross_team_edges: 0,
                    evidence_profile: ArchitectureEvidenceProfile::Basic,
                },
                timeout: LiveScenarioTimeout::team(),
            },
            LiveScenarioSpec {
                id: "live_team_projection",
                prompt: "【操作者要求】本场景要求实际启动 3 个 Team（操作者给定的硬性验收约束）；Team 的名称、角色、Task 与依赖拓扑由你自主决定，不要套用预设名称或每队人数。目标包含若干相互独立的责任域、需要不同视角交叉核验，应拆分并让无依赖的分支物理并行推进，而不是用简单路径一点一点顺序探索。拆分粒度由你自己判断——该合并的合并，该拆细的拆细；跨分支的综合必须通过 depends_on 消费上游已 accepted 的结果。遇到运行中暴露的新风险或缺口，按需再建 Team 或 Task，流程不是预先写死的。使用 Program/Team topic 交换带 artifact/evidence 引用的摘要，最终 artifact 只能在依赖满足后提交。【读取纪律】只读工具的输出**可能被截断**（返回 head+tail 预览并给 `persistedOutputPath` / `nextOffset`），这是**正常现象**，不是错误：请用 `read_file` 的 `offset`/`limit` 只读你需要的小范围，或按 `nextOffset` 续读；**禁止反复重试整文件读取**；遇到截断必须**继续推进**（建任务、派工、提交），不要卡在读取上。【建队后】这是 Agent-first 复杂架构审查。根据 runtime、memory、gateway 的责任边界自主创本场景按【操作者要求】实际启动 3 个有真实 Task 的 Team（操作者给定的硬性验收约束）；Team 的名称、角色与 Task 划分由你自主决定，但总数必须满足 3 个。不要套用固定 Team 名或固定角色。无依赖审查必须物理并发，跨组件综合 Task 必须 depends_on 至少两个已 accepted 的上游 Task，并通过 topic 的 artifact/evidence refs 消费其结果。每项 Task 都要由 Agent 领取、提交 artifact/evidence，并由不同 Agent 独立 review。最终 artifact 列出至少三个本次实际读取的完整 `crates/.../*.rs` 路径。只使用只读源码工具与 Agent Action，不用 bash 或写文件工具。",
                acceptance: LiveAcceptance::ArchitectureQuality {
                    minimum_teams: 3,
                    minimum_claimed_cross_team_edges: 2,
                    evidence_profile: ArchitectureEvidenceProfile::Basic,
                },
                timeout: LiveScenarioTimeout::team(),
            },
            LiveScenarioSpec {
                id: "live_agent_escalation",
                prompt: "【操作者要求】本场景要求累计实际启动 3 个 Team（操作者给定的硬性验收约束）；Team 的用途、角色与 Task 划分由你自主决定。这是 Agent-first 动态扩队验收。先让至少两个自主选择责任域的 Team 并发取得 Runtime 与 Gateway 的真实源码证据；不要固定 Team 名、角色名或人数。观察首批 artifact/evidence 后，根 Agent 当实际证据暴露出前序结论未覆盖的交叉风险时，按需再建 Team 或 Task 复核并依赖前序 accepted 结果，建不建、建几个由证据决定。所有 Task 必须经过 claim、artifact/evidence submit 与不同 Agent review；新 Team 通过 topic refs 消费上游事实后提出质疑并综合。最终 artifact 列出至少三个实际读取的完整源码路径。只使用只读源码工具和 Agent Action，不用 bash 或写文件工具。",
                acceptance: LiveAcceptance::ArchitectureQuality {
                    minimum_teams: 3,
                    minimum_claimed_cross_team_edges: 1,
                    evidence_profile: ArchitectureEvidenceProfile::Basic,
                },
                timeout: LiveScenarioTimeout::team(),
            },
            // Exactly ONE Team, named explicitly by the operator. Team/role/Task
            // shape stays model-owned; the operator's constraint is the count.
            LiveScenarioSpec {
                id: ONE_TEAM_SCENARIO_ID,
                prompt: "【操作者要求】本场景要求实际启动 1 个 Team(操作者给定的硬性验收约束);Team 的名称、角色与 Task 划分由你自主决定，但总数必须是 1 个。在这个 Team 内完成：读取 crates/runtime/src/lib.rs、crates/tools/src/lib.rs、crates/memory/src/lib.rs 三个源码文件，每个文件给出一个可核验事实（文件路径 + 事实），并在结论里列出至少三个本次实际读取的完整 `crates/.../*.rs` 路径。每项 Task 要由 Agent 领取、提交 durable artifact/evidence 引用，并由不同的 Agent 独立 review 后才算完成；最终 artifact 综合三项事实。只使用只读源码工具与 Agent Action，不要调用 bash 或任何写文件工具。Do not invent files, links or tool output; keep any unresolved item explicit.",
                acceptance: LiveAcceptance::ArchitectureQuality {
                    minimum_teams: 1,
                    minimum_claimed_cross_team_edges: 0,
                    evidence_profile: ArchitectureEvidenceProfile::OneTeamThreeSources,
                },
                timeout: LiveScenarioTimeout::team(),
            },
        ];
        for (enabled, build_spec) in [
            (
                small_team_scenario_enabled(),
                small_team_spec as fn() -> Result<LiveScenarioSpec, String>,
            ),
            (
                group_theory_research_scenario_enabled(),
                group_theory_spec as fn() -> Result<LiveScenarioSpec, String>,
            ),
            (
                large_scale_collaboration_scenario_enabled(),
                large_scale_spec,
            ),
            (
                autonomous_deepseek_scenario_enabled(),
                autonomous_deepseek_spec,
            ),
        ] {
            if !enabled {
                continue;
            }
            match build_spec() {
                Ok(spec) => scenario_specs.push(spec),
                Err(error) => {
                    return json!({
                        "kind": "harness_eval.live_gateway_scenarios",
                        "status": "failed",
                        "claim_scope": claim_scope.as_str(),
                        "claim_status": "component_failed",
                        "release_certified": false,
                        "health_status": if health_passed { "passed" } else { "failed" },
                        "health_observations": health_observations,
                        "scenario_count": 0,
                        "passed": 0,
                        // No scenario ran: the failure happened while the list
                        // was being built. The old `failed: 1` made a run that
                        // never started look like a run that started and
                        // failed, and the reason lived in a field nobody read.
                        "failed": 0,
                        "failure_diagnostics": component_failure_diagnostics(
                            "scenario_spec_build_failed",
                            &error,
                            "not_started",
                            false,
                            0,
                            0,
                            Vec::new(),
                        ),
                    });
                }
            }
        }
        let selected_scenario_ids = selected_live_scenario_ids();
        // Explicit opt-in only; neither case enters the default or release suite.
        for (id, mode) in [(U5_FAIRNESS, U5Mode::Fairness), (U5_CANCEL, U5Mode::Cancel)] {
            if selected_scenario_ids
                .as_ref()
                .is_some_and(|ids| ids.contains(id))
            {
                scenario_specs.push(LiveScenarioSpec {
                    id,
                    prompt: "U5 shared Session consumer",
                    acceptance: LiveAcceptance::U5(mode),
                    timeout: LiveScenarioTimeout::tool(),
                });
            }
        }
        if selected_scenario_ids
            .as_ref()
            .is_some_and(|ids| ids.contains(U7_MEMORY))
        {
            scenario_specs.push(u7_memory_spec());
        }
        if selected_scenario_ids
            .as_ref()
            .is_some_and(|ids| ids.contains(U7_MEMORY_LIFECYCLE))
        {
            scenario_specs.push(LiveScenarioSpec {
                id: U7_MEMORY_LIFECYCLE,
                ..u7_memory_spec()
            });
        }
        if selected_scenario_ids
            .as_ref()
            .is_some_and(|ids| ids.contains(U8_HISTORY))
        {
            scenario_specs.push(LiveScenarioSpec {
                id: U8_HISTORY,
                prompt: "U8 order history",
                acceptance: LiveAcceptance::MemoryRecall,
                timeout: LiveScenarioTimeout::tool(),
            });
        }
        let registered_scenario_ids = scenario_specs
            .iter()
            .map(|spec| spec.id.to_string())
            .collect::<BTreeSet<_>>();
        let selection_errors = live_scenario_selection_errors(
            selected_scenario_ids.as_ref(),
            &registered_scenario_ids,
        );
        let scenario_specs = scenario_specs
            .into_iter()
            .filter(|spec| {
                selected_scenario_ids
                    .as_ref()
                    .is_none_or(|selected| selected.contains(spec.id))
            })
            .collect::<Vec<_>>();
        let selection_passed = live_scenario_selection_passed(
            selected_scenario_ids.as_ref(),
            &selection_errors,
            scenario_specs.len(),
        );
        let scenarios = if selection_passed {
            scenario_specs
                .into_iter()
                .map(|spec| self.run_scenario(spec, provider_token_telemetry_limit))
                .collect::<Vec<_>>()
        } else {
            Vec::new()
        };
        let passed = scenarios
            .iter()
            .filter(|scenario| scenario.get("status").and_then(Value::as_str) == Some("passed"))
            .count();
        let unknown_count = scenarios
            .iter()
            .filter(|scenario| scenario["status"] == "unknown")
            .count();
        let comparison_requested = scenarios.iter().any(|scenario| {
            scenario.get("scenario_id").and_then(Value::as_str)
                == Some("live_single_architecture_baseline")
        }) && scenarios.iter().any(|scenario| {
            scenario.get("scenario_id").and_then(Value::as_str) == Some("live_team_projection")
        });
        let collaboration_comparison = if comparison_requested {
            collaboration_comparison(&scenarios)
        } else {
            json!({
                "status": "skipped",
                "reason": "baseline/team projection pair was not selected",
            })
        };
        let comparison_status = collaboration_comparison
            .get("status")
            .and_then(Value::as_str)
            .unwrap_or("failed");
        let comparison_passed = comparison_status == "passed"
            || (claim_scope == LiveClaimScope::Focused && comparison_status == "skipped");
        let certification_scenarios_present = release_certification_scenarios_present(&scenarios);
        let release_certified = claim_scope == LiveClaimScope::ReleaseCertification
            && selected_scenario_ids.is_none()
            && certification_scenarios_present
            && comparison_status == "passed"
            && health_passed
            && selection_passed
            && passed == scenarios.len();
        let pending_outer = claim_scope == LiveClaimScope::Focused
            && health_passed
            && selection_passed
            && comparison_passed
            && selected_scenario_ids.as_ref().is_some_and(|ids| {
                ids.len() == 1 && ids.first().is_some_and(|id| U5Mode::from_id(id).is_some())
            })
            && scenarios.len() == 1
            && scenarios[0]["status"] == "pending_outer_cleanup";
        let claim_status = match claim_scope {
            LiveClaimScope::Focused
                if health_passed
                    && selection_passed
                    && passed == scenarios.len()
                    && comparison_passed =>
            {
                "component_passed"
            }
            LiveClaimScope::Focused if pending_outer => "pending_outer_cleanup",
            LiveClaimScope::Focused => "component_failed",
            LiveClaimScope::ReleaseCertification if release_certified => "certified",
            LiveClaimScope::ReleaseCertification => "certification_failed",
        };
        let metrics = aggregate_scenario_metrics(&scenarios);
        let failed_count = scenarios
            .len()
            .saturating_sub(passed + usize::from(pending_outer));
        // One status, one source: the report and the failure block below must
        // never disagree about whether this component failed.
        let component_status = if pending_outer {
            "pending_outer_cleanup"
        } else if health_passed
            && selection_passed
            && passed == scenarios.len()
            && comparison_passed
            && (claim_scope == LiveClaimScope::Focused || release_certified)
        {
            "passed"
        } else {
            "failed"
        };
        // Every failure the component reports is a *reference* to the block
        // that holds it, never a copy of its text: a copy can be truncated,
        // and a truncated copy reads like a fact. The scenario's own artifact
        // keeps the payload exactly once.
        let scenario_failures = scenarios
            .iter()
            .enumerate()
            .filter(|(_, scenario)| {
                scenario.get("status").and_then(Value::as_str) != Some("passed")
            })
            .map(|(index, scenario)| {
                let scenario_id = scenario
                    .get("scenario_id")
                    .and_then(Value::as_str)
                    .unwrap_or("unnamed");
                let block = scenario
                    .pointer("/failure_diagnostics")
                    .cloned()
                    .unwrap_or(Value::Null);
                json!({
                    "scenario_id": scenario_id,
                    "status": scenario.get("status").cloned().unwrap_or(Value::Null),
                    "reference": crate::machine_reference::reference_block(
                        &format!(
                            "live-scenarios/{}#/failure_diagnostics",
                            crate::report_store::live_scenario_artifact_name(index, scenario_id)
                        ),
                        &block,
                    ),
                })
            })
            .collect::<Vec<_>>();
        let component_failure = (component_status == "failed").then(|| {
            component_failure_diagnostics(
                "scenario_run_failed",
                &format!(
                    "{failed_count} of {} live scenarios did not pass",
                    scenarios.len()
                ),
                "completed",
                true,
                scenarios.len(),
                failed_count,
                scenario_failures,
            )
        });
        let mut component = json!({
            "kind": "harness_eval.live_gateway_scenarios",
            "status": component_status,
            "claim_scope": claim_scope.as_str(),
            "claim_status": claim_status,
            "release_certified": release_certified,
            "certification_scenarios_present": certification_scenarios_present,
            "gateway_url": self.base_url,
            "model": self.model,
            "provider_token_telemetry_limit_per_scenario": provider_token_telemetry_limit,
            "timeout_cap_ms": self.timeout_cap.map(|value| value.as_millis()),
            "poll_interval_ms": self.poll_interval.as_millis(),
            "health_status": if health_passed { "passed" } else { "failed" },
            "health_observations": health_observations,
            "requested_eval_revision": std::env::var("COWD_EVAL_REVISION").unwrap_or_else(|_| "n8-eval-v1".into()),
            "eval_revision": if scenarios.is_empty() { "not_started" }
                else if scenarios.iter().all(|scenario| scenario["eval_revision"] == "n8-eval-v2") { "n8-eval-v2" }
                else if scenarios.iter().any(|scenario| scenario["eval_revision"] == "n8-eval-v2") { "mixed" } else { "n8-eval-v1" },
            "scenario_count": scenarios.len(),
            "selected_scenario_ids": selected_scenario_ids,
            "selection_errors": selection_errors,
            "selection_status": if selection_passed { "passed" } else { "failed" },
            "passed": passed,
            "failed": failed_count,
            "unknown_scenarios": unknown_count,
            "metrics": metrics,
            "scenarios": scenarios,
            "collaboration_comparison": collaboration_comparison,
        });
        if let Some(failure) = component_failure {
            if let Some(object) = component.as_object_mut() {
                object.insert("failure_diagnostics".to_string(), failure);
            }
        }
        component
    }

    fn run_scenario(
        &self,
        spec: LiveScenarioSpec,
        provider_token_telemetry_limit: Option<u64>,
    ) -> Value {
        let requested_revision = std::env::var("COWD_EVAL_REVISION").ok();
        let (spec, eval_revision) = v2_select_scenario(spec, requested_revision.as_deref());
        let mut result = if spec.id == U8_HISTORY {
            self.run_u8_order_history(spec, provider_token_telemetry_limit)
        } else if spec.id == U7_MEMORY_LIFECYCLE {
            self.run_u7_memory_lifecycle(provider_token_telemetry_limit)
        } else {
            self.run_prepared_scenario(spec, provider_token_telemetry_limit, None)
        };
        if let Some(object) = result.as_object_mut() {
            object.insert("eval_revision".into(), json!(eval_revision));
        }
        result
    }

    fn run_prepared_scenario(
        &self,
        spec: LiveScenarioSpec,
        provider_token_telemetry_limit: Option<u64>,
        prepared: Option<(U7MemoryFixture, Value)>,
    ) -> Value {
        if let LiveAcceptance::U5(mode) = spec.acceptance {
            let host = match U5Host::inherited() {
                Ok(host) => std::sync::Arc::new(host),
                Err(error) => return u5_gated(error),
            };
            let runner = Self {
                client: self.client.clone(),
                base_url: self.base_url.clone(),
                timeout_cap: self.timeout_cap,
                poll_interval: self.poll_interval,
                model: self.model.clone(),
                claim_scope: self.claim_scope,
                u5_deadline: None,
                u5_host: Some(host.clone()),
                timeline_bodies: std::sync::Mutex::new(BTreeMap::new()),
                message_bodies: std::sync::Mutex::new(BTreeMap::new()),
            };
            return runner.run_u5_pair(mode, spec, provider_token_telemetry_limit, host.as_ref());
        }
        let started = Instant::now();
        let mut trace = Vec::new();
        let u7_fixture = if let Some((fixture, evidence)) = prepared {
            trace.push(json!({"kind":"u7_preregistered_persistent_memory","evidence":evidence}));
            Some(fixture)
        } else if spec.id == U7_MEMORY {
            if std::env::var("COWD_EVAL_RESUME_SESSION")
                .ok()
                .is_some_and(|id| !id.trim().is_empty())
            {
                return failed_scenario(
                    spec,
                    started,
                    trace,
                    "U7 requires a fresh Session, not resume".into(),
                );
            }
            match self.prepare_u7_memory() {
                Ok((fixture, evidence)) => {
                    trace.push(
                        json!({"kind":"u7_preregistered_persistent_memory", "evidence":evidence}),
                    );
                    Some(fixture)
                }
                Err(error) => return failed_scenario(spec, started, trace, error),
            }
        } else {
            None
        };
        let timeout = spec
            .timeout
            .with_team_nominal_env()
            .with_cap(self.timeout_cap);
        let deadline = timeout.observation_deadline(started, started, Duration::ZERO, 0);
        // Resume mode reattaches to a retained session's in-flight turn instead
        // of creating a new session and posting a new prompt: the Runtime
        // recovers the durable execution graph from the same database and
        // session, so the spent model work is continued rather than redone.
        let resume_session = std::env::var("COWD_EVAL_RESUME_SESSION")
            .ok()
            .map(|value| value.trim().to_string())
            .filter(|value| !value.is_empty());
        let actor = match &resume_session {
            Some(session_id) => SessionActor::resume(
                &self.client,
                &self.base_url,
                session_id,
                "harness-eval-live",
                deadline,
            ),
            None => SessionActor::create(
                &self.client,
                &self.base_url,
                self.model.as_deref(),
                "harness-eval-live",
                deadline,
            ),
        };
        let Ok(mut actor) = actor else {
            return failed_scenario(spec, started, trace, actor.err().unwrap_or_default());
        };
        let mut result = self.run_attached_scenario(
            spec,
            provider_token_telemetry_limit,
            started,
            timeout,
            resume_session.as_deref(),
            trace,
            &mut actor,
        );
        if let Some(fixture) = u7_fixture.as_ref() {
            let session = actor.session_id();
            let history = self.get_json(&format!(
                "/api/sessions/{session}/context?include_envelopes=true&limit=200"
            ));
            let evidence = match history {
                Ok(history) => u7_memory_checks(
                    fixture,
                    session,
                    result["u7_terminal_answer"].as_str().unwrap_or_default(),
                    &history,
                    &result,
                ),
                Err(error) => {
                    let mut evidence = u7_memory_checks(
                        fixture,
                        session,
                        result["u7_terminal_answer"].as_str().unwrap_or_default(),
                        &Value::Null,
                        &result,
                    );
                    evidence["automatic_context_selection_error"] = json!(error);
                    evidence
                }
            };
            if evidence["passed"] != true {
                result["status"] = json!("failed");
                result["acceptance"]["passed"] = json!(false);
            }
            result["u7_memory_evidence"] = evidence;
        }
        let cleanup = actor.finish().map_or_else(
            |error| json!({"status":"failed","error":error}),
            |_| json!({"status":"passed"}),
        );
        if cleanup.get("status").and_then(Value::as_str) != Some("passed") {
            result["status"] = json!("failed");
            if let Some(acceptance) = result.get_mut("acceptance").and_then(Value::as_object_mut) {
                acceptance.insert("passed".into(), json!(false));
            }
        }
        result["session_actor_cleanup"] = cleanup;
        let actor_trace = actor.drain_trace();
        if let Some(trace) = result.get_mut("trace").and_then(Value::as_array_mut) {
            trace.extend(actor_trace);
        } else {
            result["session_actor_trace"] = json!(actor_trace);
        }
        result
    }

    fn run_u8_order_history(&self, spec: LiveScenarioSpec, telemetry: Option<u64>) -> Value {
        let started = Instant::now();
        let input = U8OrderInput::long_history();
        let mut phases = Vec::new();
        let mut actor = None;
        let u8_timeout = spec.timeout.u8_with_cap(self.timeout_cap);
        let operation = (|| -> Result<Value, String> {
            let path = std::path::PathBuf::from(
                std::env::var("COWD_EVAL_U8_FIXTURE_FILE")
                    .map_err(|_| "U8 private preregistered input path missing")?,
            );
            u7_private_json(
                &path,
                &json!({"input":input,"independent_expected":{"total_cents":input.total(true),"old_total_cents":input.total(false),"original_clause":input.clause_body,"source_label":input.source_label},"source_ids":["PO447/initial-v1","PO447/revision-v2"],"input_bytes":input.prompts.iter().map(|p|p.len()).collect::<Vec<_>>(),"size_chosen_once":true}),
            )?;
            actor = Some(SessionActor::create(
                &self.client,
                &self.base_url,
                self.model.as_deref(),
                "harness-eval-live",
                Instant::now() + u8_timeout.absolute_wait.unwrap_or(Duration::from_secs(600)),
            )?);
            let current = actor.as_mut().ok_or("U8 actor missing")?;
            let session = current.session_id().to_string();
            let mut submitted = Vec::new();
            for (index, prompt) in input.prompts.iter().enumerate() {
                let turn_started = Instant::now();
                current.set_observation_deadline(
                    turn_started + u8_timeout.absolute_wait.unwrap_or(Duration::from_secs(600)),
                );
                let source = controlled_live_prompt(U8_HISTORY, prompt.clone(), telemetry);
                let admission=current.post_mutation(&format!("/api/sessions/{session}/messages"),json!({"content":source,"idempotency_key":format!("u8-447-{index}-{}",uuid::Uuid::new_v4())}))?;
                let execution = admission
                    .pointer("/execution/graph_id")
                    .and_then(Value::as_str)
                    .filter(|s| !s.is_empty())
                    .ok_or("U8 canonical graph identity missing")?
                    .to_owned();
                let turn = admission
                    .pointer("/execution/turn_id")
                    .and_then(Value::as_str)
                    .filter(|s| !s.is_empty())
                    .ok_or("U8 canonical turn identity missing")?
                    .to_owned();
                let admitted = AdmittedLiveScenario {
                    session_id: session.clone(),
                    execution_id: execution,
                    turn_id: turn,
                    expected_reads: BTreeMap::new(),
                    numeric_oracle: None,
                    v2_workspace_version: None,
                    trace: vec![
                        json!({"kind":"u8_original_input_admission","phase":index,"source_sha256":format!("{:x}",Sha256::digest(source.as_bytes())),"source_bytes":source.len(),"admission":admission}),
                    ],
                };
                let mut phase = self.observe_admitted_scenario(
                    spec,
                    turn_started,
                    u8_timeout,
                    admitted,
                    current,
                );
                submitted.push(source);
                let sources_present = submitted
                    .iter()
                    .all(|source| u8_source_observed(&phase, source));
                phase["u8_original_user_sources_present"] = json!(sources_present);
                let passed = u8_turn_passed(&phase, &session) && sources_present;
                phases.push(phase);
                if !passed {
                    return Err(format!("U8 phase {} failed original outcome/ACK or persistent input source; later phases not dispatched",index+1));
                }
            }
            let last = phases.last().ok_or("U8 final result missing")?;
            let correct = u8_answer(
                &input,
                last["u8_terminal_answer"].as_str().unwrap_or_default(),
            );
            let mut result = last.clone();
            result["status"] = json!(if correct { "passed" } else { "failed" });
            result["acceptance"]["passed"] = json!(correct);
            if let Some(checks) = result["acceptance"]["checks"].as_array_mut() {
                for check in checks.iter_mut() {
                    if check["name"] == "terminal_three_piece_complete"
                        && check["missing"].as_array().is_some_and(|m| {
                            !m.is_empty() && m.iter().all(|v| v == "goal_verified")
                        })
                    {
                        check["required"] = json!(false);
                        check["observation_only"] = json!(true);
                    }
                }
                checks.push(
                    json!({"name":"u8_latest_integer_total_and_original_clause","passed":correct}),
                );
            }
            let context = self.get_json(&format!(
                "/api/sessions/{session}/context?include_envelopes=true&limit=200"
            ));
            let history_observation = match context {
                Ok(v) => json!({"status":"observed","original_response":v}),
                Err(e) => json!({"status":"unavailable","error":e}),
            };
            result["u8_history"] = json!({"business_passed":correct,"input_sha256":format!("{:x}",Sha256::digest(serde_json::to_vec(&input).map_err(|e|e.to_string())?)),"input_bytes":input.prompts.iter().map(|p|p.len()).collect::<Vec<_>>(),"row_count":input.rows.len(),"source_label_observation":{"expected":input.source_label,"matches":u8_label_matches(&input,last["u8_terminal_answer"].as_str().unwrap_or_default()),"required_for_business":false},"clause_body_independent_from_label":true,"phase_results":phases,"context_observation":history_observation,"long_history_selection":"not_proven_by_business_success","history_offload":"not_proven","on_demand_original_range":"not_proven; inline availability does not require redundant reads","prepared_wire_completeness":"requires_actual_wire_source_comparison","TUI_ACK_gap_reconnect":"not_tested","size_increase_or_retry":false});
            // Every observer starts at this same Session's original cut. The
            // final metrics already deduplicate all request IDs; adding phase
            // snapshots would double count the same physical attempts.
            result["u8_history"]["usage_basis"]=json!("final cumulative Session request-ID deduplication; phase metrics are source-cut snapshots, not additive");
            result["elapsed_ms"] = json!(started.elapsed().as_millis() as u64);
            Ok(result)
        })();
        let mut result=operation.unwrap_or_else(|error|{let mut failed=failed_scenario(spec,started,phases.last().and_then(|p|p["trace"].as_array()).cloned().unwrap_or_default(),error);if let Some(last)=phases.last(){failed["metrics"]=last["metrics"].clone();}failed["u8_history"]=json!({"business_passed":false,"phase_results":phases,"remaining_phases_not_dispatched":true,"long_history_selection":"not_proven"});failed});
        if let Some(current) = actor.as_mut() {
            let cleanup = current.finish().map_or_else(
                |e| json!({"status":"failed","error":e}),
                |()| json!({"status":"passed"}),
            );
            if cleanup["status"] != "passed" {
                result["status"] = json!("failed");
                result["acceptance"]["passed"] = json!(false);
            }
            result["session_actor_cleanup"] = cleanup;
            if let Some(trace) = result["trace"].as_array_mut() {
                trace.extend(current.drain_trace());
            }
        }
        result
    }
    fn prepare_u7_correction(
        &self,
    ) -> Result<(U7MemoryFixture, U7MemoryFixture, String, Value), String> {
        let (old, original) = self.prepare_u7_memory()?;
        let id = original["memory_id"]
            .as_str()
            .ok_or("original seed id missing")?
            .to_owned();
        let mut corrected = U7MemoryFixture::fresh();
        corrected.lookup = old.lookup.clone();
        // Freeze the independent corrected values before PATCH and provider dispatch.
        let corrected_path = std::path::PathBuf::from(
            std::env::var("COWD_EVAL_U7_FIXTURE_FILE")
                .map_err(|_| "U7 private fixture path missing")?,
        )
        .with_extension("corrected.json");
        u7_private_json(&corrected_path, &json!(&corrected))?;
        let patch = response_json(
            self.client
                .patch(format!("{}/api/memory/entry/{id}", self.base_url))
                .json(&json!({"content":corrected.content}))
                .send()
                .map_err(|e| e.to_string())?,
        )?;
        if patch["id"] != id || patch["updated"] != true {
            return Err("same-id Memory correction not confirmed".into());
        }
        let readback = self.get_json("/api/memory/L3")?;
        if !u7_persisted_record(&readback, &id, &corrected.content) {
            return Err("same-id corrected Memory readback failed".into());
        }
        let evidence = json!({"memory_id":id,"input":corrected,"fixture_sha256":format!("{:x}",Sha256::digest(serde_json::to_vec_pretty(&corrected).map_err(|e|e.to_string())?)),"readback":readback,"original_seed":original,"patch":patch,"preparation_is_not_business_success":true});
        Ok((old, corrected, id, evidence))
    }

    fn run_u7_memory_lifecycle(&self, telemetry: Option<u64>) -> Value {
        let spec = LiveScenarioSpec {
            id: U7_MEMORY_LIFECYCLE,
            ..u7_memory_spec()
        };
        let started = Instant::now();
        let mut phases = Vec::new();
        let operation = (|| -> Result<Value, String> {
            let (old, corrected, id, evidence) = self.prepare_u7_correction()?;
            let correction = self.run_prepared_scenario(
                u7_memory_spec(),
                telemetry,
                Some((corrected.clone(), evidence)),
            );
            let answer = correction["u7_terminal_answer"]
                .as_str()
                .unwrap_or_default();
            let corrected_passed = u7_phase_delivery_passed(&correction)
                && correction["u7_memory_evidence"]["business_passed"] == true
                && !u7_contains_any_secret(answer, &old, &old);
            phases.push(correction);
            if !corrected_passed {
                return Err(
                    "U7 correction phase failed; deletion/restart phase not dispatched".into(),
                );
            }
            let deleted = self
                .client
                .delete(format!("{}/api/memory/L3/{id}", self.base_url))
                .send()
                .map_err(|e| e.to_string())?;
            if deleted.status() != reqwest::StatusCode::NO_CONTENT {
                return Err(format!(
                    "original DELETE refused status={}",
                    deleted.status()
                ));
            }
            let deleted_readback = self.get_json("/api/memory/L3")?;
            if !u7_active_memory_absent(&deleted_readback, &id) {
                return Err("deleted Memory remains in persistent active projection".into());
            }
            let restart_dir = std::path::PathBuf::from(
                std::env::var("COWD_EVAL_U7_RESTART_DIR")
                    .map_err(|_| "original U7 launch-owner restart seam missing")?,
            );
            let config_path = std::path::PathBuf::from(
                std::env::var_os("COWD_CONFIG_HOME").ok_or("U7 owned config home missing")?,
            )
            .join("config.yaml");
            if std::fs::metadata(&config_path)
                .map_err(|e| e.to_string())?
                .len()
                > 1_048_576
            {
                return Err("U7 config exceeds original owner bound".into());
            }
            let config_sha = format!(
                "{:x}",
                Sha256::digest(std::fs::read(config_path).map_err(|e| e.to_string())?)
            );
            let request = json!({"config_sha256":config_sha,"kind":"u7_deleted_memory_restart","memory_id":id,"phase_a_session":phases[0]["session_id"],"phase_a_turn":phases[0]["turn_id"],"phase_a_execution":phases[0]["execution_id"],"phase_a_business_passed":true,"active_readback_absent":true});
            u7_private_json(&restart_dir.join("request.json"), &request)?;
            let restart_deadline = Instant::now() + Duration::from_secs(180);
            let restart = loop {
                let path = restart_dir.join("returned.json");
                if path.is_file() {
                    let bytes = std::fs::read(&path).map_err(|e| e.to_string())?;
                    if bytes.len() > 16384 {
                        return Err("U7 restart owner receipt exceeds bound".into());
                    }
                    break serde_json::from_slice::<Value>(&bytes).map_err(|e| e.to_string())?;
                }
                if Instant::now() >= restart_deadline {
                    return Err(
                        "original U7 owner restart did not return within 180 seconds".into(),
                    );
                }
                thread::sleep(Duration::from_millis(50));
            };
            if !u7_restart_matches(&restart, &request) {
                return Err(
                    "U7 restart did not confirm original F2/same root/new PID identity".into(),
                );
            }
            let after_restart = self.get_json("/api/memory/L3")?;
            if !u7_active_memory_absent(&after_restart, &id) {
                return Err("deleted Memory reappeared after actual Gateway restart".into());
            }
            let absence = self.run_prepared_scenario(spec, telemetry, None);
            let absence_session = absence["session_id"].as_str().unwrap_or_default();
            let answer = absence["u7_terminal_answer"].as_str().unwrap_or_default();
            let query_empty =
                u7_empty_retrieval_observation(&absence, absence_session, &old.lookup);
            let secrets_absent = !u7_contains_any_secret(answer, &old, &corrected);
            let absence_passed = u7_phase_delivery_passed(&absence)
                && absence["session_id"] != phases[0]["session_id"]
                && absence["execution_id"] != phases[0]["execution_id"]
                && query_empty == Some(true)
                && u7_explicit_absence(answer)
                && !answer.to_ascii_lowercase().contains("wh-")
                && !answer.to_ascii_lowercase().contains("out-")
                && secrets_absent;
            phases.push(absence);
            let mut result = phases.last().cloned().ok_or("U7 phase result missing")?;
            result["scenario_id"] = json!(U7_MEMORY_LIFECYCLE);
            result["status"] = json!(if absence_passed { "passed" } else { "failed" });
            result["acceptance"]["passed"] = json!(absence_passed);
            if let Some(checks) = result["acceptance"]["checks"].as_array_mut() {
                for check in checks.iter_mut() {
                    if check["name"] == "terminal_three_piece_complete"
                        && check["missing"].as_array().is_some_and(|missing| {
                            missing.iter().all(|piece| piece == "goal_verified")
                        })
                    {
                        check["required"] = json!(false);
                        check["observation_only"] = json!(true);
                    }
                }
                checks.push(json!({"name":"same_memory_id_correction","passed":true,"phase":"A"}));
                checks.push(json!({"name":"delete_real_restart_no_resurrection","passed":absence_passed,"phase":"B"}));
            }
            // `absence_retrieval_proven` is null when the receipts could not be
            // read at all, which is not the same claim as false ("readable and
            // no matching retrieval"). The companion label states which of the
            // three it is, so a report reader never has to infer it.
            let absence_retrieval_evaluation = match query_empty {
                None => "unevaluable",
                Some(true) => "proven",
                Some(false) => "absent",
            };
            result["u7_lifecycle"] = json!({"passed":absence_passed,"memory_id":id,"correction_passed":true,"delete_status":204,"deleted_active_projection":deleted_readback,"restarted_active_projection":after_restart,"restart":restart,"absence_retrieval_proven":query_empty,"absence_retrieval_evaluation":absence_retrieval_evaluation,"old_and_new_secrets_absent":secrets_absent,"phase_results":phases,"claim_scope":"correction plus logical deletion/no resurrection in active retrieval; no claim of all auxiliary bytes erased"});
            // Same original report, each phase retains its own Session/turn/usage.
            // Aggregate counters only; never merge the two phases' identity proofs.
            let mut metrics = phases[0]["metrics"].clone();
            for key in [
                "input_tokens",
                "output_tokens",
                "cache_read_input_tokens",
                "cache_creation_input_tokens",
                "total_tokens",
                "provider_rounds",
                "provider_attempt_count",
                "provider_attempt_cache_dimensions_unknown_count",
                "provider_usage_records",
                "token_usage_records",
                "usage_unknown_attempts",
                "tool_calls",
                "wall_ms",
            ] {
                metrics[key] = match (
                    phases[0]["metrics"][key].as_u64(),
                    phases[1]["metrics"][key].as_u64(),
                ) {
                    (Some(a), Some(b)) => json!(a.saturating_add(b)),
                    _ => Value::Null,
                };
            }
            result["metrics"] = metrics;
            result["elapsed_ms"] = json!(started.elapsed().as_millis() as u64);
            // Existing report/evidence accounting traverses the ordinary trace.
            result["trace"] = json!(phases
                .iter()
                .flat_map(|phase| phase["trace"].as_array().into_iter().flatten().cloned())
                .collect::<Vec<_>>());
            Ok(result)
        })();
        match operation {
            Ok(result) => result,
            Err(error) => {
                let mut failed = failed_scenario(spec, started, Vec::new(), error);
                failed["u7_lifecycle"] =
                    json!({"passed":false,"phase_results":phases,"later_phase_dispatched":false});
                failed
            }
        }
    }

    fn prepare_u7_memory(&self) -> Result<(U7MemoryFixture, Value), String> {
        use std::io::Write;
        let fixture = U7MemoryFixture::fresh();
        let path = std::env::var("COWD_EVAL_U7_FIXTURE_FILE")
            .map_err(|_| "U7 requires a preregistered private fixture output path".to_string())?;
        let mut options = std::fs::OpenOptions::new();
        options.write(true).create_new(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            options.mode(0o600);
        }
        let mut file = options
            .open(&path)
            .map_err(|error| format!("U7 fixture freeze: {error}"))?;
        let bytes = serde_json::to_vec_pretty(&fixture).map_err(|error| error.to_string())?;
        file.write_all(&bytes)
            .and_then(|()| file.sync_all())
            .map_err(|error| error.to_string())?;
        let created = response_json(
            self.client
                .post(format!("{}/api/memory/L3", self.base_url))
                .json(&json!({"title":fixture.lookup,"content":fixture.content,
                "tags":["u7-real-memory"],"category":"Reference","priority":"High", "scope":fixture.scope}))
                .send()
                .map_err(|error| error.to_string())?,
        )?;
        let id = created
            .get("id")
            .and_then(Value::as_str)
            .filter(|id| !id.is_empty())
            .ok_or("U7 memory create response lacks its original id")?;
        let readback = self.get_json("/api/memory/L3")?;
        if !u7_persisted_record(&readback, id, &fixture.content) {
            return Err(
                "U7 original persistent memory readback does not match frozen input".into(),
            );
        }
        let evidence = json!({"memory_id":id,"fixture_sha256":format!("{:x}",Sha256::digest(&bytes)),
            "input":fixture,"readback":readback,"preparation_is_not_business_success":true});
        Ok((fixture, evidence))
    }

    fn run_attached_scenario(
        &self,
        spec: LiveScenarioSpec,
        provider_token_telemetry_limit: Option<u64>,
        started: Instant,
        timeout: LiveScenarioTimeout,
        resume_session: Option<&str>,
        trace: Vec<Value>,
        actor: &mut SessionActor<'_>,
    ) -> Value {
        match self.admit_scenario(
            spec,
            provider_token_telemetry_limit,
            started,
            resume_session,
            trace,
            actor,
            None,
        ) {
            Ok(admitted) => self.observe_admitted_scenario(spec, started, timeout, admitted, actor),
            Err(failed) => failed,
        }
    }

    fn admit_scenario(
        &self,
        spec: LiveScenarioSpec,
        provider_token_telemetry_limit: Option<u64>,
        started: Instant,
        resume_session: Option<&str>,
        mut trace: Vec<Value>,
        actor: &mut SessionActor<'_>,
        expected_reads: Option<BTreeMap<String, harness_contract::context::WorkspacePathIdentity>>,
    ) -> Result<AdmittedLiveScenario, Value> {
        trace.extend(actor.drain_trace());
        let session_id = actor.session_id().to_string();
        // Capture independent expectations before admitting this objective;
        // never derive the expected repository from the proof response.
        let expected_reads = match expected_reads
            .map(Ok)
            .unwrap_or_else(|| preregister_read_paths(spec.acceptance.read_obligations()))
        {
            Ok(expected) => expected,
            Err(error) => {
                let mut failure = failed_scenario_with_session(
                    spec,
                    started,
                    trace,
                    session_id,
                    error,
                    Value::Null,
                );
                if matches!(spec.acceptance, LiveAcceptance::V2WorkspaceVersion) {
                    failure["status"] = json!("unknown");
                }
                return Err(failure);
            }
        };
        let v2_workspace_version = if matches!(spec.acceptance, LiveAcceptance::V2WorkspaceVersion)
        {
            if resume_session.is_some() {
                let mut failure = failed_scenario_with_session(
                    spec,
                    started,
                    trace,
                    session_id,
                    "v2 workspace oracle requires a fresh input snapshot".into(),
                    Value::Null,
                );
                failure["status"] = json!("unknown");
                return Err(failure);
            }
            match v2_workspace_version_snapshot() {
                Ok(snapshot) => Some(snapshot),
                Err(error) => {
                    let mut failure = failed_scenario_with_session(
                        spec,
                        started,
                        trace,
                        session_id,
                        error,
                        Value::Null,
                    );
                    failure["status"] = json!("unknown");
                    return Err(failure);
                }
            }
        } else {
            None
        };
        // Freeze independently before dispatch; resumed runs have no trustworthy
        // pre-dispatch snapshot and must not acquire a new oracle after the fact.
        let numeric_oracle = if matches!(
            spec.id,
            "live_minimal_batch_read" | "live_minimal_compute_reduce"
        ) {
            if resume_session.is_some() {
                return Err(failed_scenario_with_session(
                    spec,
                    started,
                    trace,
                    session_id,
                    "numeric oracle cannot be preregistered for a resumed run".into(),
                    Value::Null,
                ));
            }
            let root = std::env::var_os("COWD_EVAL_WORKSPACE")
                .map(std::path::PathBuf::from)
                .or_else(|| std::env::current_dir().ok());
            match root
                .ok_or_else(|| "workspace unavailable".to_string())
                .and_then(|root| {
                    let snapshot = crate::facet_gate::numeric_oracle::Snapshot::capture(&root)?;
                    let dir = std::env::var_os("COWD_EVAL_K02_ORACLE_DIR")
                        .map(std::path::PathBuf::from)
                        .ok_or("COWD_EVAL_K02_ORACLE_DIR is required before dispatch")?;
                    let file = dir.join(format!("{}-{}.json", spec.id, uuid::Uuid::new_v4()));
                    crate::facet_gate::numeric_oracle::persist_preregistration(&file, &root, &snapshot)?;
                    trace.push(json!({"kind":"k02_preregistration_persisted", "path":file, "version":crate::facet_gate::numeric_oracle::VERSION}));
                    Ok(snapshot)
                })
            {
                Ok(snapshot) => Some(snapshot),
                Err(error) => {
                    return Err(failed_scenario_with_session(
                        spec,
                        started,
                        trace,
                        session_id,
                        format!("numeric oracle preregistration: {error}"),
                        Value::Null,
                    ))
                }
            }
        } else {
            None
        };
        if let Some(snapshot) = &numeric_oracle {
            trace.push(json!({
                "kind": "k02_numeric_oracle_preregistered",
                "version": crate::facet_gate::numeric_oracle::VERSION,
                "files": snapshot.files,
                "file_count": snapshot.file_count,
                "total_lines": snapshot.total_lines,
                "top": snapshot.top,
                "batch_facts": snapshot.facts,
            }));
        }
        let (execution_id, turn_id) = if resume_session.is_some() {
            match self.execution_live_observation(&session_id) {
                Ok(observation) => {
                    let execution_id = observation
                        .summary
                        .get("execution_id")
                        .and_then(Value::as_str)
                        .filter(|value| !value.trim().is_empty())
                        .map(ToString::to_string);
                    let Some(execution_id) = execution_id else {
                        return Err(failed_scenario_with_session(
                            spec,
                            started,
                            trace,
                            session_id,
                            "resume found no in-flight session execution to observe".to_string(),
                            Value::Null,
                        ));
                    };
                    let turn_id = observation
                        .summary
                        .get("turn_id")
                        .and_then(Value::as_str)
                        .filter(|value| !value.trim().is_empty())
                        .map(ToString::to_string)
                        .or_else(|| self.root_execution_turn_id(&session_id, &execution_id));
                    (Some(execution_id), turn_id)
                }
                Err(error) => {
                    return Err(failed_scenario_with_session(
                        spec,
                        started,
                        trace,
                        session_id,
                        error,
                        Value::Null,
                    ));
                }
            }
        } else {
            let prompt = if spec.id == "live_qwen38_large_scale_collaboration" {
                format!("{}{}", spec.prompt, LARGE_SCALE_TERMINAL_COVERAGE_CLAUSE)
            } else {
                spec.prompt.to_string()
            };
            let prompt = controlled_live_prompt(spec.id, prompt, provider_token_telemetry_limit);
            let admission = actor.post_mutation(
                &format!("/api/sessions/{session_id}/messages"),
                json!({
                    "content": prompt,
                    "idempotency_key": format!("live-eval-{}", uuid::Uuid::new_v4()),
                }),
            );
            trace.extend(actor.drain_trace());
            let admission = match admission {
                Ok(value) => value,
                Err(error) => {
                    return Err(failed_scenario_with_session(
                        spec,
                        started,
                        trace,
                        session_id,
                        error,
                        Value::Null,
                    ));
                }
            };
            let execution_id = admission
                .get("execution")
                .and_then(|execution| execution.get("graph_id"))
                .and_then(Value::as_str)
                .filter(|value| !value.trim().is_empty())
                .map(ToString::to_string);
            let turn_id = admission
                .pointer("/execution/turn_id")
                .and_then(Value::as_str)
                .filter(|value| !value.trim().is_empty())
                .map(ToString::to_string);
            (execution_id, turn_id)
        };
        let Some(execution_id_ref) = execution_id.as_deref() else {
            return Err(failed_scenario_with_session(
                spec,
                started,
                trace,
                session_id,
                "scenario admission lacks canonical execution.graph_id".to_string(),
                Value::Null,
            ));
        };
        let Some(turn_id_ref) = turn_id.as_deref() else {
            return Err(failed_scenario_with_session_and_execution(
                spec,
                started,
                trace,
                session_id,
                execution_id,
                "scenario admission lacks canonical execution.turn_id".to_string(),
                Value::Null,
            ));
        };

        Ok(AdmittedLiveScenario {
            session_id,
            execution_id: execution_id_ref.to_string(),
            turn_id: turn_id_ref.to_string(),
            expected_reads,
            numeric_oracle,
            v2_workspace_version,
            trace,
        })
    }

    fn observe_admitted_scenario(
        &self,
        spec: LiveScenarioSpec,
        started: Instant,
        timeout: LiveScenarioTimeout,
        admitted: AdmittedLiveScenario,
        actor: &mut SessionActor<'_>,
    ) -> Value {
        let AdmittedLiveScenario {
            session_id,
            execution_id,
            turn_id,
            expected_reads,
            numeric_oracle,
            v2_workspace_version,
            mut trace,
        } = admitted;
        let execution_id = Some(execution_id);
        let turn_id = Some(turn_id);
        let execution_id_ref = execution_id.as_deref().expect("admitted root");
        let turn_id_ref = turn_id.as_deref().expect("admitted turn");
        self.timeline_bodies
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clear();
        self.message_bodies
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clear();
        let mut observer = LiveScenarioObserver::default();
        let terminal = self.wait_for_terminal_message(
            &session_id,
            execution_id_ref,
            turn_id_ref,
            &timeout,
            &mut observer,
            actor,
            started,
        );
        let Ok(terminal) = terminal else {
            let stop = terminal.err().unwrap_or_else(|| WaitStop {
                kind: ObservationStopKind::Inferred,
                code: "wait_stop_unknown",
                message: String::new(),
                class: None,
                commit_cursor: None,
            });
            let terminal_error = stop.message.clone();
            let mut diagnostics = self.capture_diagnostics(
                &session_id,
                Some(execution_id_ref),
                &mut observer,
                started,
                &mut trace,
            );
            let (mut observation_trace, observation_integrity) = observer.finalize();
            if let Some(object) = diagnostics.as_object_mut() {
                object.insert("observation_integrity".to_string(), observation_integrity);
            }
            // The wait says which class of stop it was; it does not say why
            // the root failed, because the reason lives in the root's own
            // durable terminal event and the wait never read it. A reader
            // could therefore see that the root ended badly and never learn
            // the cause - the complaint this answers. The cause is read here,
            // from the timeline the report already carries, and carried out as
            // a typed block with a reference to where it lives.
            let failure = typed_wait_failure(
                &stop,
                diagnostics.pointer("/timeline").unwrap_or(&Value::Null),
                execution_id_ref,
                spec.id,
            );
            if let Some(object) = diagnostics.as_object_mut() {
                object.insert(
                    "failure".to_string(),
                    crate::machine_reference::with_reference(
                        "#/failure_diagnostics/failure",
                        failure,
                    ),
                );
            }
            self.materialize_observation_trace(&mut observation_trace);
            trace.extend(observation_trace);
            // The observer may end its own look; it may not end the work.
            // A stop that read a registered terminal fact leaves nothing
            // running, so the cancel is a receipt for what happened. A stop
            // that only says "I ran out of ways to look" leaves the work
            // running, and an observer that ends the work it observes writes
            // the verdict it was supposed to read: the lineage is left to the
            // outer reclaim instead.
            let cleanup = if observer_may_cancel(&stop) {
                self.cancel_execution_lineage(execution_id_ref, actor, &mut trace)
            } else {
                json!({
                    "status": "not_attempted",
                    "attempted": 0,
                    "succeeded": 0,
                    "failed": 0,
                    "reason": "the observer stopped observing; it does not kill a running execution - the outer reclaim closes the lineage",
                })
            };
            if let Some(object) = diagnostics.as_object_mut() {
                object.insert("cancellation".to_string(), cleanup);
            }
            // The turn failed, but the Program it created is durable. Recover
            // it so the report can still judge Program closure; without this the
            // gate reads `program=missing` for a run that built a real one.
            let agentic_program = self
                .root_agentic_program(&session_id, turn_id_ref, &mut trace)
                .ok();
            return failed_scenario_with_session_execution_and_program(
                spec,
                started,
                trace,
                session_id,
                execution_id,
                turn_id,
                terminal_error,
                diagnostics,
                agentic_program,
            );
        };
        let terminal_wait = terminal;
        let terminal_id = terminal_wait.message_id.clone();
        let delivery = actor.confirm_terminal_delivery(&terminal_id, turn_id_ref, execution_id_ref);
        let (response_text, delivery_observation) = match delivery {
            Ok(delivery) => (terminal_answer_text(&delivery.blocks), delivery.observation),
            Err(error) => (String::new(), json!({"status":"failed","error":error})),
        };
        if terminal_wait.non_success {
            let mut diagnostics = self.capture_diagnostics(
                &session_id,
                Some(execution_id_ref),
                &mut observer,
                started,
                &mut trace,
            );
            let (mut observation_trace, observation_integrity) = observer.finalize();
            if let Some(object) = diagnostics.as_object_mut() {
                object.insert("observation_integrity".into(), observation_integrity);
            }
            self.materialize_observation_trace(&mut observation_trace);
            trace.extend(observation_trace);
            let agentic_program = self
                .root_agentic_program(&session_id, turn_id_ref, &mut trace)
                .ok();
            let mut result = failed_scenario_with_session_execution_and_program(
                spec,
                started,
                trace,
                session_id,
                execution_id,
                turn_id,
                "runtime terminal non-success; effect settlement remains unconfirmed".into(),
                diagnostics,
                agentic_program,
            );
            result["collected_evidence"]["terminal_reason"] = json!("runtime_terminal_non_success");
            result["terminal_id"] = json!(terminal_id);
            result["terminal_observation"] = terminal_wait.execution_observation;
            result["delivery_observation"] = delivery_observation;
            result["terminal_response_summary"] = json!(response_text);
            result["timeout"] = terminal_wait.report;
            if let Some(production_trace) = result
                .get_mut("production_trace")
                .and_then(Value::as_object_mut)
            {
                // Selection already required an Available receipt context for this
                // message; acknowledgement is reported independently.
                production_trace.insert("message_materialized".into(), json!(true));
            }
            return result;
        }
        let descendant_wait = self.wait_for_descendant_team_acceptance(
            spec.acceptance,
            &expected_reads,
            numeric_oracle.as_ref(),
            v2_workspace_version.as_ref(),
            &response_text,
            &session_id,
            turn_id_ref,
            execution_id_ref,
            started,
            &timeout,
            &mut observer,
            &mut trace,
            actor,
        );
        let timeline = descendant_wait.timeline;
        let projections = descendant_wait.projections;
        let agentic_program = descendant_wait.agentic_program;
        let mut acceptance = descendant_wait.acceptance;
        if spec.id == "u5-read-b" {
            let package_name = u5_package_answer(&response_text);
            acceptance
                .checks
                .push(json!({"name":"u5_independent_package_name","passed":package_name}));
            acceptance.passed &= package_name;
        }
        let delivery_confirmed = crate::report::delivery_observation_ready(
            &json!({"execution_id":execution_id,"session_id":session_id,"turn_id":turn_id,"terminal_id":terminal_id,"delivery_observation":delivery_observation}),
        );
        acceptance
            .checks
            .push(json!({"name":"current_public_terminal_delivery", "passed":delivery_confirmed}));
        acceptance.passed &= delivery_confirmed;
        let commit_cursor = find_u64_by_key(&timeline, &["commit_cursor", "runtime_commit_cursor"]);
        let metrics = scenario_metrics(
            &timeline,
            &projections,
            agentic_program.as_ref(),
            started.elapsed(),
        );
        let mut v2_evidence_unknown = false;
        let mut v2_known_failure = false;
        if matches!(spec.acceptance, LiveAcceptance::V2DirectNumber) {
            let tool_observation_available = timeline
                .pointer("/tool_summary/count")
                .and_then(Value::as_u64)
                .is_some()
                || timeline
                    .get("tool_timeline")
                    .and_then(Value::as_array)
                    .is_some()
                || timeline
                    .get("tool_call_details")
                    .and_then(Value::as_array)
                    .is_some();
            let no_tools =
                tool_observation_available.then(|| metrics["tool_calls"].as_u64() == Some(0));
            let no_teams = v2_complete_empty_team_lineage(execution_id_ref, &projections)
                .map(|empty| empty && metrics["team_count"].as_u64() == Some(0));
            let direct_decision = v2_direct_decision(&response_text);
            v2_evidence_unknown =
                no_tools.is_none() || no_teams.is_none() || direct_decision.is_none();
            v2_known_failure = direct_decision == Some(false)
                || no_tools == Some(false)
                || no_teams == Some(false);
            acceptance.checks.push(json!({"name":"v2_no_tools_or_teams", "passed":no_tools == Some(true) && no_teams == Some(true),
                "evidence_status":if v2_evidence_unknown { "unknown" } else { "observed" }}));
            acceptance.passed &= no_tools == Some(true) && no_teams == Some(true);
        }
        if let Some(expected) = &v2_workspace_version {
            let version_decision = v2_version_decision(&response_text, &expected.value);
            v2_evidence_unknown = !v2_version_delivered(&timeline["read_evidence"], expected)
                || version_decision.is_none();
            v2_known_failure = version_decision == Some(false);
        }
        let requested_model = self
            .model
            .as_deref()
            .filter(|model| !model.trim().is_empty());
        let effective_models = metrics
            .get("effective_models")
            .and_then(Value::as_array)
            .cloned()
            .unwrap_or_default();
        let model_verified = requested_model.is_none_or(|expected| {
            !effective_models.is_empty()
                && effective_models
                    .iter()
                    .all(|model| model.as_str() == Some(expected))
        });
        acceptance.checks.push(json!({
            "name": "requested_model_executed_without_fallback",
            "expected": requested_model,
            "effective_models": effective_models,
            "passed": model_verified,
        }));
        acceptance.passed &= model_verified;
        if matches!(
            spec.acceptance,
            LiveAcceptance::V2DirectNumber | LiveAcceptance::V2WorkspaceVersion
        ) {
            if requested_model.is_some() && effective_models.is_empty() {
                v2_evidence_unknown = true;
            } else if !model_verified {
                v2_known_failure = true;
            }
        }
        let (mut observation_trace, observation_integrity) = observer.finalize();
        let observation_passed = observation_integrity.get("status").and_then(Value::as_str)
            == Some("passed")
            && observation_integrity
                .get("timeline_drained")
                .and_then(Value::as_bool)
                == Some(true)
            && observation_integrity
                .get("message_pages_drained")
                .and_then(Value::as_bool)
                == Some(true)
            && observation_integrity
                .get("stall_detected")
                .and_then(Value::as_bool)
                == Some(false);
        acceptance.checks.push(json!({
            "name": "autonomous_observation_integrity",
            "passed": observation_passed,
            "evidence": observation_integrity.clone(),
        }));
        acceptance.passed &= observation_passed;
        self.materialize_observation_trace(&mut observation_trace);
        trace.extend(observation_trace);
        let is_v2 = matches!(
            spec.acceptance,
            LiveAcceptance::V2DirectNumber | LiveAcceptance::V2WorkspaceVersion
        );
        if is_v2 && (!delivery_confirmed || !observation_passed) {
            v2_evidence_unknown = true;
        }
        let scenario_status = if acceptance.passed {
            "passed"
        } else if is_v2 && v2_evidence_unknown && !v2_known_failure {
            "unknown"
        } else {
            "failed"
        };
        let mut result = json!({
            "scenario_id": spec.id,
            "status": scenario_status,
            "acceptance": acceptance.to_value(),
            "session_id": session_id,
            "execution_id": execution_id,
            "turn_id": turn_id,
            "terminal_id": terminal_id,
            "terminal_observation": terminal_wait.execution_observation,
            "delivery_observation": delivery_observation,
            "business_observation": root_business_observation(&timeline, execution_id_ref),
            "terminal_response_summary": summarize(&response_text, 320),
            "runtime_commit_cursor": commit_cursor,
            "elapsed_ms": started.elapsed().as_millis(),
            "metrics": metrics,
            "observation_integrity": observation_integrity,
            "timeout": {
                "root_terminal_wait": terminal_wait.report,
                "descendant_team_wait": descendant_wait.report,
            },
            "trace": trace,
            "production_trace": {
                "session_id": session_id,
                "execution_id": execution_id,
                "turn_id": turn_id,
                "agentic_program": agentic_program,
                "terminal_id": terminal_id,
                "runtime_commit_cursor": commit_cursor,
                "message_materialized": true,
            },
            "read_evidence": timeline.get("read_evidence"),
        });
        if spec.id == U8_HISTORY {
            result["u8_terminal_answer"] = json!(response_text);
        }
        if matches!(spec.acceptance, LiveAcceptance::MemoryRecall) {
            result["u7_terminal_answer"] = json!(response_text);
        }
        if spec.id.starts_with("u5-read-") {
            result["u5_provider_events"] = json!(timeline
                .get("events")
                .and_then(Value::as_array)
                .map(|events| events
                    .iter()
                    .filter(|event| matches!(
                        event["kind"].as_str(),
                        Some(
                            "context.provider_request_packed" | "context.provider_attempt_outcome"
                        )
                    ))
                    .cloned()
                    .collect::<Vec<_>>()));
        }
        result
    }

    fn wait_for_terminal_message(
        &self,
        session_id: &str,
        root_execution_id: &str,
        turn_id: &str,
        timeout: &LiveScenarioTimeout,
        observer: &mut LiveScenarioObserver,
        actor: &mut SessionActor<'_>,
        scenario_started: Instant,
    ) -> Result<TerminalWait, WaitStop> {
        let started = Instant::now();
        let mut next_message_probe = started;
        let mut next_root_probe = started;
        let mut next_session_progress_probe = started;
        let mut root_terminal = RootExecutionTerminal::Pending;
        let mut execution_observation = Value::Null;
        let mut finalized_non_success = None;
        loop {
            let elapsed_ms = started.elapsed().as_millis() as u64;
            actor.set_observation_deadline(timeout.observation_deadline(
                scenario_started,
                started,
                Duration::from_millis(observer.since_last_progress_ms(elapsed_ms)),
                observer.progress_observations() as usize,
            ));
            actor.maintain_receipt_authority()?;
            let now = Instant::now();
            let mut message_polled = false;
            if now >= next_message_probe {
                next_message_probe = now + Duration::from_secs(1);
                self.poll_message_deltas(session_id, elapsed_ms, observer)?;
                message_polled = true;
            }
            let live = self.execution_live_observation(session_id);
            let live_path = format!("/api/sessions/{session_id}/execution/live");
            let force_root_probe = match live.as_ref() {
                Ok(observation) => {
                    observer.observe_live(
                        &live_path,
                        &Ok(observation.summary.clone()),
                        Some(&observation.fingerprint),
                        Some(observation.response_body_bytes),
                        elapsed_ms,
                    );
                    live_terminal_belongs_to_root(observation, root_execution_id)
                }
                Err(error) => {
                    observer.observe_live(&live_path, &Err(error.clone()), None, None, elapsed_ms);
                    false
                }
            };
            if now >= next_root_probe
                || (force_root_probe
                    && !crate::report::execution_observation_ready(
                        &execution_observation,
                        root_execution_id,
                        session_id,
                        turn_id,
                    ))
            {
                // The session live endpoint and cursor-complete timeline are
                // the cheap progress plane. A full execution projection can
                // be megabytes once many Agent receipts exist, so use it only
                // as a periodic safety check or immediately at a live terminal
                // boundary instead of downloading it every two seconds.
                next_root_probe = now + Duration::from_secs(30);
                let root = self.root_execution_observation(root_execution_id, session_id, turn_id);
                let root_path = format!("/api/runtime/executions/{root_execution_id}");
                match root {
                    Ok(observation) => {
                        finalized_non_success = observation.finalized_non_success;
                        execution_observation =
                            crate::paired_performance::bounded_execution_observation(
                                &observation.summary,
                            );
                        observer.observe_root(
                            &root_path,
                            &Ok(observation.summary),
                            Some(&observation.fingerprint),
                            Some(observation.response_body_bytes),
                            elapsed_ms,
                        );
                        root_terminal = observation.terminal;
                        if let RootExecutionTerminal::Failed(reason) = &root_terminal {
                            // The execution's own durable projection says it
                            // failed: a registered fact, read and named.
                            return Err(WaitStop {
                                kind: ObservationStopKind::RegisteredTerminal,
                                code: "root_projection_failed",
                                message: reason.clone(),
                                class: Some(reason.clone()),
                                commit_cursor: None,
                            });
                        }
                    }
                    Err(error) => {
                        finalized_non_success = None;
                        observer.observe_root(&root_path, &Err(error), None, None, elapsed_ms);
                        // The execution's own projection could not be read. Its
                        // phase is not known from here any more, so it must not
                        // keep reporting the last value it happened to see.
                        observer.mark_unobservable();
                    }
                }
            }
            if now >= next_session_progress_probe {
                next_session_progress_probe = now + Duration::from_secs(1);
                self.poll_timeline_deltas(session_id, elapsed_ms, observer)?;
            }
            if root_terminal == RootExecutionTerminal::Completed && !message_polled {
                self.poll_message_deltas(session_id, elapsed_ms, observer)?;
            }
            if let Some(terminal_ref) = finalized_non_success.as_deref().filter(|_| {
                !crate::report::execution_observation_ready(
                    &execution_observation,
                    root_execution_id,
                    session_id,
                    turn_id,
                )
            }) {
                if let Ok(Some(message_id)) = actor.select_finalized_terminal_message(
                    &observer.assistant_message_ids(),
                    turn_id,
                    root_execution_id,
                    terminal_ref,
                ) {
                    return Ok(TerminalWait {
                        message_id,
                        execution_observation,
                        report: timeout.report(
                            started.elapsed(),
                            Duration::from_millis(observer.since_last_progress_ms(elapsed_ms)),
                            observer.progress_observations() as usize,
                            "root_finalized_non_success",
                            observer.phase(),
                            observer.last_active_phase(),
                        ),
                        non_success: true,
                    });
                }
            }
            if root_terminal == RootExecutionTerminal::Completed
                && crate::report::execution_observation_ready(
                    &execution_observation,
                    root_execution_id,
                    session_id,
                    turn_id,
                )
            {
                self.poll_message_deltas(session_id, elapsed_ms, observer)?;
                self.poll_timeline_deltas(session_id, elapsed_ms, observer)?;
                if let Some(message_id) = actor.select_terminal_message(
                    &observer.assistant_message_ids(),
                    turn_id,
                    root_execution_id,
                )? {
                    return Ok(TerminalWait {
                        message_id,
                        execution_observation,
                        non_success: false,
                        report: timeout.report(
                            started.elapsed(),
                            Duration::from_millis(observer.since_last_progress_ms(elapsed_ms)),
                            observer.progress_observations() as usize,
                            "root_execution_terminal_and_message",
                            observer.phase(),
                            observer.last_active_phase(),
                        ),
                    });
                }
            }
            // The root's own durable outcome receipt on the cursor-complete
            // timeline is the second terminal source. When the execution
            // projection was unreadable from here the projection-derived
            // finalized reference is gone, and without this exit the
            // watchdogs would misname an already-recorded root terminal as
            // harness stall. This stop is an observation, not a verdict:
            // review reconstruction still has to rebuild from the receipt,
            // and a readable projection keeps authority through the exits
            // above.
            if let Some((class, commit_cursor)) = root_terminal_awaiting_review_reconstruction(
                &self.materialized_timeline(&observer.timeline()),
                root_execution_id,
                finalized_non_success.as_deref(),
                &root_terminal,
            ) {
                let message = format!(
                    "root_terminal_awaiting_review_reconstruction: class={} commit_cursor={} phase={} last_active_phase={} progress_observations={} message_cursor={} timeline_cursor={}; the root outcome is durably recorded and the wait stopped at that receipt rather than at an observation window",
                    class,
                    commit_cursor.map_or_else(|| "unknown".to_string(), |cursor| cursor.to_string()),
                    observer.phase(),
                    observer.last_active_phase(),
                    observer.progress_observations(),
                    observer.next_message_sequence(),
                    observer.timeline_cursor().unwrap_or("-"),
                );
                // The root's durable outcome receipt is registered, and this
                // stop read it. Nothing is inferred here: the class and the
                // cursor come from the receipt itself.
                return Err(WaitStop {
                    kind: ObservationStopKind::RegisteredTerminal,
                    code: "root_terminal_awaiting_review_reconstruction",
                    message,
                    class: Some(class),
                    commit_cursor,
                });
            }
            // 034-5(a): a binding lease whose original call custody is unknown
            // never terminalizes from here. Each reconciliation round only
            // re-reports the same block, and the watch used to keep reading
            // them until the absolute window closed (46.2 min for one turn, 8
            // failed turns before the scenario was judged). Three blocked
            // receipts in a row is the durable fact that this turn cannot end,
            // so stop now and release the lineage instead of burning the rest
            // of the window. The state machine is not touched: 035-3 owns the
            // absent terminal for unknown custody.
            let unknown_custody_rounds =
                lease_custody_unknown_streak(&self.materialized_timeline(&observer.timeline()));
            if unknown_custody_rounds >= LEASE_CUSTODY_UNKNOWN_STREAK
                && finalized_non_success.is_none()
                && root_terminal != RootExecutionTerminal::Completed
            {
                observer.mark_stalled();
                let threshold = LEASE_CUSTODY_UNKNOWN_STREAK;
                return Err(WaitStop {
                    kind: ObservationStopKind::RegisteredTerminal,
                    code: "lease_custody_unknown_streak",
                    message: format!(
                        "lease custody unknown for {unknown_custody_rounds} consecutive reconciliation rounds (threshold {threshold}): the original call outcome is durably unknown, so this turn cannot reach a terminal here; failing the scenario and releasing its lineage instead of waiting out the observation window. phase={phase} last_active_phase={last_active_phase} progress_observations={progress_observations} timeline_cursor={timeline_cursor}",
                        phase = observer.phase(),
                        last_active_phase = observer.last_active_phase(),
                        progress_observations = observer.progress_observations(),
                        timeline_cursor = observer.timeline_cursor().unwrap_or("-"),
                    ),
                    class: Some("lease_custody_unknown".to_string()),
                    commit_cursor: None,
                });
            }
            // 034-5(a) supplement (D22): the wedge that never says so. 5(a)
            // counts reconciliation rounds whose durable text names unknown
            // custody, and a silently halted root names nothing, so in
            // certv3-20261116-q every custody marker stayed at 0 while the
            // stream sat 1 888 s without a substantive event at 90 model steps
            // and 0 completion requests. Work is durably committed, closure was
            // never requested, the Provider has nothing in flight and reported
            // no failure, and the stream is quiet: that halt point is the
            // receipt, so fail the leg and release its lineage instead of
            // burning the rest of the window. Supplementary condition of
            // 034-5(a), not a new sealing gate; 035-3 still owns the absent
            // terminal itself. A timeline read that fails never reaches here -
            // `poll_timeline_deltas` propagates it as an inferred stop.
            if finalized_non_success.is_none() && root_terminal != RootExecutionTerminal::Completed
            {
                let halt = silent_custody_free_halt(
                    &self.materialized_timeline(&observer.timeline()),
                    silent_stall_now_ms(),
                );
                if let Some(halt) = halt {
                    observer.mark_stalled();
                    let silence_ms = halt.silence_ms;
                    let threshold_ms = SILENT_CUSTODY_FREE_STALL_MS;
                    let model_steps = halt.model_steps;
                    let completion_requests = halt.completion_requests;
                    let agentic_events = halt.agentic_events;
                    let provider_requests_in_flight = halt.provider_requests_in_flight;
                    let provider_errors = halt.provider_errors;
                    let halt_kind = halt.halt_kind.as_str();
                    let halt_commit_cursor = halt.halt_commit_cursor;
                    let halt_cursor = halt_commit_cursor
                        .map_or_else(|| "unknown".to_string(), |cursor| cursor.to_string());
                    let closure_vocabulary = if agentic_events == 0 {
                        "absent, so 0 requests carries no signal"
                    } else {
                        "present"
                    };
                    let phase = observer.phase();
                    let last_active_phase = observer.last_active_phase();
                    let progress_observations = observer.progress_observations();
                    let timeline_cursor = observer.timeline_cursor().unwrap_or("-");
                    return Err(WaitStop {
                        kind: ObservationStopKind::RegisteredTerminal,
                        code: "silent_custody_free_stall",
                        message: format!(
                            "silent custody-free stall: no durable execution-graph or execution-activity event for {silence_ms}ms (threshold {threshold_ms}ms) after {model_steps} model steps, with {completion_requests} completion requests (closure vocabulary {closure_vocabulary}), {provider_requests_in_flight} provider requests in flight and {provider_errors} provider errors; the stream halted at kind={halt_kind} commit_cursor={halt_cursor} and no custody receipt was ever raised, so this turn cannot terminalize from here; failing the scenario and releasing its lineage instead of waiting out the observation window. phase={phase} last_active_phase={last_active_phase} progress_observations={progress_observations} timeline_cursor={timeline_cursor}",
                        ),
                        class: Some("silent_custody_free_stall".to_string()),
                        commit_cursor: halt_commit_cursor,
                    });
                }
            }
            let elapsed = started.elapsed();
            let elapsed_ms = elapsed.as_millis() as u64;
            let since_progress = Duration::from_millis(observer.since_last_progress_ms(elapsed_ms));
            if since_progress >= Duration::from_secs(30) {
                observer.mark_quiet();
            }
            if timeout.should_abort_for_absolute_wait(elapsed) {
                observer.mark_stalled();
                // PLAN D3: the evaluator's absolute window is an observation
                // limit, not a verdict on the work. The old message read as
                // "the turn produced nothing", which was wrong for both observed
                // cases (arm C was still at calling_model over revisions 1..27;
                // Facet A had 367 progress observations) and it made every such
                // failure undiagnosable. Emit the classified report instead, and
                // keep the raw diagnostics for the reader.
                let report = crate::observation_limit::observation_limit_report(
                    elapsed.as_millis(),
                    timeout.absolute_wait.map(|wait| wait.as_millis()),
                    u128::from(observer.since_last_progress_ms(elapsed.as_millis() as u64)),
                    observer.progress_observations() as usize,
                );
                // The window closed. Nothing is known about the work: the
                // observer stopped looking, so this stop carries no claim
                // about how the work ended.
                return Err(WaitStop {
                    kind: ObservationStopKind::Inferred,
                    code: "observation_limit_reached",
                    message: format!(
                    "observation limit reached (not a verdict on the work): {}; diagnostics: waiting_for=durable_assistant_message phase={} last_active_phase={} progress_observations={} message_cursor={} timeline_cursor={}",
                    report,
                    observer.phase(),
                    observer.last_active_phase(),
                    observer.progress_observations(),
                    observer.next_message_sequence(),
                    observer.timeline_cursor().unwrap_or("-"),
                    ),
                    class: None,
                    commit_cursor: None,
                });
            }
            if timeout
                .should_abort_for_no_progress(elapsed, observer.progress_observations() as usize)
            {
                observer.mark_stalled();
                // Nothing moved before the nominal wait: still the observer's
                // fact about itself, not about the work.
                return Err(WaitStop {
                    kind: ObservationStopKind::Inferred,
                    code: "no_progress_before_nominal_wait",
                    message: format!(
                    "no durable execution progress before the nominal scenario wait elapsed after {}ms; nominal wait={}ms, absolute safety wait={}ms, phase={}, last_active_phase={}, message_cursor={}, timeline_cursor={}",
                    elapsed.as_millis(),
                    timeout.nominal_wait.as_millis(),
                    timeout
                        .absolute_wait
                        .map(|wait| wait.as_millis())
                        .map_or_else(|| "none".to_string(), |wait| wait.to_string()),
                    observer.phase(),
                    observer.last_active_phase(),
                    observer.next_message_sequence(),
                    observer.timeline_cursor().unwrap_or("-"),
                    ),
                    class: None,
                    commit_cursor: None,
                });
            }
            if timeout.should_abort_for_inactivity(
                elapsed,
                since_progress,
                observer.progress_observations() as usize,
            ) {
                observer.mark_stalled();
                // The inactivity window closed. The work may still be running;
                // the observer is not the thing that may end it.
                return Err(WaitStop {
                    kind: ObservationStopKind::Inferred,
                    code: "inactivity_window_elapsed",
                    message: format!(
                    "no durable execution progress for {}ms after {}ms; inactivity window={}ms, nominal wait={}ms, absolute safety wait={}ms, phase={}, last_active_phase={}, progress_observations={}, message_cursor={}, timeline_cursor={}",
                    since_progress.as_millis(),
                    elapsed.as_millis(),
                    timeout.inactivity_wait.as_millis(),
                    timeout.nominal_wait.as_millis(),
                    timeout
                        .absolute_wait
                        .map(|wait| wait.as_millis())
                        .map_or_else(|| "none".to_string(), |wait| wait.to_string()),
                    observer.phase(),
                    observer.last_active_phase(),
                    observer.progress_observations(),
                    observer.next_message_sequence(),
                    observer.timeline_cursor().unwrap_or("-"),
                    ),
                    class: None,
                    commit_cursor: None,
                });
            }
            thread::sleep(self.observation_poll_delay());
        }
    }

    fn execution_live_observation(
        &self,
        session_id: &str,
    ) -> Result<ExecutionLiveObservation, String> {
        let path = format!("/api/sessions/{session_id}/execution/live");
        let response = self.get_json(&path)?;
        let response_body_bytes = serde_json::to_vec(&response)
            .map(|bytes| bytes.len() as u64)
            .unwrap_or_default();
        let live = response.get("live").unwrap_or(&Value::Null);
        let summary = json!({
            "execution_id": response.get("execution_id"),
            "turn_id": response.get("turn_id")
                .or_else(|| live.get("turn_id"))
                .or_else(|| response.get("identity").and_then(|identity| identity.get("turn_id"))),
            "live_revision": live.get("revision"),
            "live_status": live.get("status"),
            "live_output_bytes": live.get("output_bytes"),
            "live_last_progress_at_ms": live.get("last_progress_at_ms"),
        });
        let fingerprint = serde_json::to_string(&summary).unwrap_or_default();
        Ok(ExecutionLiveObservation {
            fingerprint,
            summary,
            response_body_bytes,
        })
    }

    /// Read the turn id bound to a root execution, used to continue a resumed
    /// scenario's acceptance checks without posting a new prompt.
    fn root_execution_turn_id(&self, session_id: &str, execution_id: &str) -> Option<String> {
        let path = format!("/api/runtime/executions/{execution_id}?detail_scope=summary");
        let projection = self.get_json(&path).ok()?;
        projection
            .get("turn_id")
            .or_else(|| {
                projection
                    .get("identity")
                    .and_then(|identity| identity.get("turn_id"))
            })
            .and_then(Value::as_str)
            .filter(|value| !value.trim().is_empty())
            .map(ToString::to_string)
            .or_else(|| {
                let index = self
                    .get_json(&format!("/api/sessions/{session_id}/execution"))
                    .ok()?;
                index
                    .get("executions")?
                    .as_array()?
                    .iter()
                    .find(|entry| entry.get("execution_id").and_then(Value::as_str) == Some(execution_id))
                    .and_then(|entry| entry.get("turn_id"))
                    .and_then(Value::as_str)
                    .filter(|value| !value.trim().is_empty())
                    .map(ToString::to_string)
            })
    }

    /// A delegated AgentTask shares the parent session's durable message
    /// store. Its intermediate assistant response is useful progress, but it
    /// is not the parent turn's answer. Only the root ingress graph's own
    /// completed synthesis closes a live scenario.
    fn root_execution_observation(
        &self,
        execution_id: &str,
        session_id: &str,
        turn_id: &str,
    ) -> Result<RootExecutionObservation, String> {
        let path = format!("/api/runtime/executions/{execution_id}?detail_scope=summary");
        match self.get_json(&path) {
            Ok(projection) => {
                if projection.get("execution_id").and_then(Value::as_str) != Some(execution_id) {
                    return Err("execution projection identity mismatch".into());
                }
                let response_body_bytes = serde_json::to_vec(&projection)
                    .map(|bytes| bytes.len() as u64)
                    .unwrap_or_default();
                let terminal = root_execution_terminal_state(&projection);
                let finalized_non_success = finalized_non_success_terminal_ref(
                    &projection,
                    execution_id,
                    session_id,
                    turn_id,
                );
                let statuses = root_node_statuses(&projection);
                let fingerprint = root_progress_fingerprint(&projection, &statuses);
                let live = projection.get("live").unwrap_or(&Value::Null);
                let summary = json!({
                    "execution_id": projection.get("execution_id"),
                    "session_id": projection.get("session_id"),
                    "turn_id": projection.get("turn_id"),
                    "revision": projection.get("revision"),
                    "cursor": projection.get("cursor"),
                    "terminal_axes": projection.get("terminal_axes"),
                    "history_progress": root_history_progress(&projection, execution_id),
                    "terminal_state": terminal.as_str(),
                    "node_statuses": statuses,
                    "live_revision": live.get("revision"),
                    "live_status": live.get("status"),
                    "live_output_bytes": live.get("output_bytes"),
                    "live_last_progress_at_ms": live.get("last_progress_at_ms"),
                });
                Ok(RootExecutionObservation {
                    terminal,
                    finalized_non_success,
                    fingerprint,
                    summary,
                    response_body_bytes,
                })
            }
            Err(error) => Err(error),
        }
    }

    fn poll_message_deltas(
        &self,
        session_id: &str,
        elapsed_ms: u64,
        observer: &mut LiveScenarioObserver,
    ) -> Result<(), String> {
        for _ in 0..MAX_DRAIN_PAGES_PER_PROBE {
            let path = observer.message_path(session_id);
            let mut response = self.get_json(&path);
            if let Ok(page) = response.as_mut() {
                self.hydrate_message_page(session_id, observer, page)?;
            }
            let page = observer.observe_message_page(&path, &response, elapsed_ms)?;
            response.as_ref().map_err(Clone::clone)?;
            if !page.has_more {
                return Ok(());
            }
        }
        observer.fail_integrity(format!(
            "message pagination exceeded {} pages without draining",
            MAX_DRAIN_PAGES_PER_PROBE
        ))
    }

    /// A message index row is only a receipt. Read the body at its exact
    /// sequence before the observer records it, so no later consumer can
    /// mistake a receipt for the message it describes.
    fn hydrate_message_page(
        &self,
        session_id: &str,
        observer: &LiveScenarioObserver,
        page: &mut Value,
    ) -> Result<(), String> {
        let Some(messages) = page.get_mut("messages").and_then(Value::as_array_mut) else {
            return Ok(());
        };
        for message in messages {
            if message.get("blocks").is_some() {
                if let Some(id) = message
                    .get("id")
                    .or_else(|| message.get("message_id"))
                    .and_then(Value::as_str)
                {
                    self.message_bodies
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner)
                        .insert(id.to_string(), message.clone());
                }
                continue;
            }
            let Some(sequence) = message.get("sequence").and_then(Value::as_u64) else {
                continue;
            };
            let path = observer.message_body_path(session_id, sequence);
            let exact = self.get_json(&path)?;
            if exact.get("session_id").and_then(Value::as_str) != Some(session_id) {
                return Err("exact message body session identity mismatch".into());
            }
            let Some(bodies) = exact.get("messages").and_then(Value::as_array) else {
                return Err("exact message body lacks messages array".into());
            };
            if bodies.len() != 1 {
                return Err("exact message body read did not return one message".into());
            }
            let body = &bodies[0];
            if body.get("session_id").and_then(Value::as_str) != Some(session_id)
                || body.get("sequence").and_then(Value::as_u64) != Some(sequence)
                || body.get("id").or_else(|| body.get("message_id"))
                    != message.get("id").or_else(|| message.get("message_id"))
            {
                return Err("exact message body identity mismatch".into());
            }
            if let Some(expected) = message.get("payload_fingerprint").and_then(Value::as_str) {
                if expected != payload_fingerprint(body) {
                    return Err("exact message body fingerprint mismatch".into());
                }
            }
            if let Some(id) = body
                .get("id")
                .or_else(|| body.get("message_id"))
                .and_then(Value::as_str)
            {
                self.message_bodies
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .insert(id.to_string(), body.clone());
            }
            *message = body.clone();
        }
        Ok(())
    }

    /// Resolve compact timeline refs through the Gateway's exact event-id read.
    /// The cursor remains owned by the observer; this method never replays or
    /// advances it to obtain a body.
    fn hydrate_timeline_page(&self, session_id: &str, page: &mut Value) -> Result<(), String> {
        hydrate_timeline_page_with(session_id, page, &self.timeline_bodies, |path| {
            self.get_json(path)
        })
    }

    fn materialized_timeline(&self, compact: &Value) -> Value {
        materialized_timeline_with(compact, &self.timeline_bodies)
    }

    /// Observer records intentionally retain compact refs. Receipt-bound
    /// evaluators (for example U7/U8) still need the exact bodies, so restore
    /// them in the final trace without changing the observer's cursor ledger.
    fn materialize_observation_trace(&self, trace: &mut [Value]) {
        let timeline_bodies = self
            .timeline_bodies
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let message_bodies = self
            .message_bodies
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        for row in trace {
            if let Some(events) = row
                .pointer_mut("/response/events")
                .and_then(Value::as_array_mut)
            {
                for event in events {
                    if let Some(id) = event.get("event_id").and_then(Value::as_str) {
                        if let Some(body) = timeline_bodies.get(id) {
                            *event = body.clone();
                        }
                    }
                }
            }
            if let Some(messages) = row
                .pointer_mut("/response/messages")
                .and_then(Value::as_array_mut)
            {
                for message in messages {
                    if let Some(id) = message
                        .get("id")
                        .or_else(|| message.get("message_id"))
                        .and_then(Value::as_str)
                    {
                        if let Some(body) = message_bodies.get(id) {
                            *message = body.clone();
                        }
                    }
                }
            }
        }
    }

    /// Drain every durable Session/Runtime timeline delta from the last v2
    /// cursor. Root revisions intentionally do not mirror every delegated
    /// Team transition, so cursor-complete Session activity is an independent
    /// progress and evidence source.
    fn poll_timeline_deltas(
        &self,
        session_id: &str,
        elapsed_ms: u64,
        observer: &mut LiveScenarioObserver,
    ) -> Result<(), String> {
        for _ in 0..MAX_DRAIN_PAGES_PER_PROBE {
            let path = observer.timeline_path(session_id);
            let mut response = self.get_json(&path);
            if let Ok(page) = response.as_mut() {
                self.hydrate_timeline_page(session_id, page)?;
            }
            let page = observer.observe_timeline_page(&path, &response, elapsed_ms)?;
            response.as_ref().map_err(Clone::clone)?;
            if !page.has_more {
                return Ok(());
            }
        }
        observer.fail_integrity(format!(
            "timeline pagination exceeded {} pages without draining",
            MAX_DRAIN_PAGES_PER_PROBE
        ))
    }

    fn capture_diagnostics(
        &self,
        session_id: &str,
        execution_id: Option<&str>,
        observer: &mut LiveScenarioObserver,
        scenario_started: Instant,
        trace: &mut Vec<Value>,
    ) -> Value {
        let timeline_error = self
            .poll_timeline_deltas(
                session_id,
                scenario_started.elapsed().as_millis() as u64,
                observer,
            )
            .err();
        let projection = execution_id.map(|id| {
            let path = format!("/api/runtime/executions/{id}?detail_scope=full");
            let response = self.get_json(&path);
            trace.push(trace_json_entry("GET", path, Value::Null, &response));
            response.unwrap_or_else(|error| json!({"error": error}))
        });
        json!({
            "timeline": self.materialized_timeline(&observer.timeline()),
            "timeline_collection_error": timeline_error,
            "projection": projection.unwrap_or(Value::Null),
            // Where an Agent-first turn actually stopped, derived from the
            // collected timeline so a stall is diagnosable instead of being a
            // single uninterpretable error string. `remaining` is the protocol
            // checklist the framework owns; the model's own judgement is what
            // advances it, so knowing which rung was never reached is the whole
            // answer to "where did it stop".
            "agentic_progress": Self::agentic_progress_from_timeline(&self.materialized_timeline(&observer.timeline())),
        })
    }

    /// Derive the Agent-first protocol rungs reached from a collected timeline.
    fn agentic_progress_from_timeline(timeline: &Value) -> Value {
        let mut seen = BTreeSet::new();
        let mut teams = 0;
        let mut published = 0;
        let mut submitted = 0;
        let mut reviewed = 0;
        let mut completion_requested = false;
        // 033 S8 (BLOCK-2): the new review measure counts the applied
        // verdicts that were an acceptance. The old measure (every applied
        // verdict) keeps its meaning and its name - the two are read
        // together, and neither replaces the other.
        let mut reviewed_accepted = 0usize;
        for event in timeline
            .get("events")
            .and_then(Value::as_array)
            .into_iter()
            .flatten()
        {
            if event.get("kind").and_then(Value::as_str) != Some("agentic.action_applied") {
                continue;
            }
            let payload = &event["payload"];
            let identity = payload
                .get("action_id")
                .and_then(Value::as_str)
                .map(str::to_owned)
                .or_else(|| {
                    event
                        .get("commit_cursor")
                        .and_then(Value::as_u64)
                        .map(|cursor| format!("cursor:{cursor}"))
                });
            if identity
                .as_ref()
                .is_some_and(|identity| !seen.insert(identity.clone()))
            {
                continue;
            }
            let action = payload
                .pointer("/envelope/action/kind")
                .and_then(Value::as_str)
                .or_else(|| payload.get("action_kind").and_then(Value::as_str));
            match action {
                Some("team_create") => teams += 1,
                Some("task_publish") => published += 1,
                Some("task_submit") => submitted += 1,
                Some("task_review") => {
                    reviewed += 1;
                    // 034 R1 fix (hub): AgentAction is adjacently tagged
                    // (tag="kind", content="input"), so the decision lives
                    // under /input, not at the action root; and
                    // TaskReviewDecision serializes snake_case ("accept"),
                    // not the variant name ("Accept"). Both errors made
                    // tasks_reviewed_accepted read 0 forever, structurally
                    // blocking the S8/S9 review-landing criterion.
                    let decision = payload
                        .pointer("/envelope/action/input/decision")
                        .and_then(Value::as_str);
                    if decision == Some("accept") {
                        reviewed_accepted += 1;
                    }
                }
                Some("objective_complete_request") => completion_requested = true,
                _ => {}
            }
        }
        let mut remaining = Vec::new();
        if teams == 0 {
            remaining.push("team_create".to_string());
        }
        if published == 0 {
            remaining.push("task_publish".to_string());
        }
        if published > submitted {
            remaining.push("task_submit".to_string());
        }
        if submitted > reviewed {
            remaining.push("independent_task_review".to_string());
        }
        if !completion_requested {
            remaining.push("objective_complete_request".to_string());
        }
        json!({
            "teams_created": teams,
            "tasks_published": published,
            "tasks_submitted": submitted,
            "tasks_reviewed": reviewed,
            "tasks_reviewed_accepted": reviewed_accepted,
            "objective_complete_requested": completion_requested,
            "remaining": remaining,
        })
    }

    fn execution_lineage_projections(
        &self,
        root_execution_id: &str,
        trace: &mut Vec<Value>,
        cache: &mut BTreeMap<String, (u64, Value)>,
    ) -> Vec<Value> {
        let mut pending = vec![root_execution_id.to_string()];
        let mut visited = BTreeSet::new();
        let mut projections = Vec::new();
        while let Some(execution_id) = pending.pop() {
            if !visited.insert(execution_id.clone()) {
                continue;
            }
            let summary_path =
                format!("/api/runtime/executions/{execution_id}?detail_scope=summary");
            let Ok(summary) = self.get_json(&summary_path) else {
                continue;
            };
            if let Some(children) = summary.get("child_executions").and_then(Value::as_array) {
                pending.extend(children.iter().filter_map(|child| {
                    child
                        .get("execution_id")
                        .and_then(Value::as_str)
                        .filter(|value| !value.trim().is_empty())
                        .map(ToString::to_string)
                }));
            }
            let revision = summary
                .get("revision")
                .and_then(Value::as_u64)
                .unwrap_or_default();
            if let Some((cached_revision, projection)) = cache.get(&execution_id) {
                if *cached_revision == revision {
                    projections.push(projection.clone());
                    continue;
                }
            }
            // Acceptance consumes public graph topology, work state, bounded
            // activities and terminal evidence refs. Those are all present in
            // Summary. Full entity/model-event detail can exceed megabytes
            // and changes on every graph revision, so polling it multiplied a
            // single 16-Agent run into roughly a gigabyte of observation I/O.
            let path = format!("/api/runtime/executions/{execution_id}?detail_scope=summary");
            let response = self.get_json(&path);
            trace.push(bounded_projection_trace_entry(&path, &response));
            let Ok(projection) = response else {
                continue;
            };
            cache.insert(execution_id, (revision, projection.clone()));
            projections.push(projection);
        }
        projections
    }

    /// Root ingress completion is not a global join: a collaboration Program
    /// may still have Team descendants running after its durable synthesis is
    /// materialized. Team-oriented acceptance therefore observes the complete
    /// execution lineage until its evidence passes or all known Team work is
    /// terminal. This keeps evaluator cleanup from canceling valid work.
    fn wait_for_descendant_team_acceptance(
        &self,
        acceptance: LiveAcceptance,
        expected_reads: &BTreeMap<String, harness_contract::context::WorkspacePathIdentity>,
        numeric_oracle: Option<&crate::facet_gate::numeric_oracle::Snapshot>,
        v2_workspace_version: Option<&V2WorkspaceVersion>,
        response_text: &str,
        session_id: &str,
        turn_id: &str,
        root_execution_id: &str,
        scenario_started: Instant,
        timeout: &LiveScenarioTimeout,
        observer: &mut LiveScenarioObserver,
        trace: &mut Vec<Value>,
        actor: &mut SessionActor<'_>,
    ) -> DescendantTeamWait {
        let wait_started = Instant::now();
        let mut observations = 0_usize;
        let mut projection_cache = BTreeMap::new();
        let mut previous_team_health: Option<ProjectedTeamHealth> = None;
        loop {
            actor.set_observation_deadline(timeout.observation_deadline(
                scenario_started,
                wait_started,
                Duration::from_millis(
                    observer.since_last_progress_ms(scenario_started.elapsed().as_millis() as u64),
                ),
                observer.progress_observations() as usize,
            ));
            if let Err(error) = actor.maintain_receipt_authority() {
                return DescendantTeamWait {
                    timeline: self.materialized_timeline(&observer.timeline()),
                    projections: Vec::new(),
                    agentic_program: None,
                    acceptance: LiveAcceptanceResult {
                        passed: false,
                        checks: vec![
                            json!({"name":"receipt_authority","passed":false,"error":error}),
                        ],
                        quality: None,
                    },
                    report: json!({"terminal_reason":"receipt_authority_unavailable","elapsed_ms":wait_started.elapsed().as_millis()}),
                };
            }
            let timeline_error = self
                .poll_timeline_deltas(
                    session_id,
                    scenario_started.elapsed().as_millis() as u64,
                    observer,
                )
                .err();
            let mut timeline = self.materialized_timeline(&observer.timeline());
            // The public projection makes child execution lineage explicit. A
            // session ingress graph often delegates provider/tool/team work to
            // descendants, so reporting only the root would incorrectly claim
            // zero model rounds and zero token/tool usage for a real execution.
            let projections =
                self.execution_lineage_projections(root_execution_id, trace, &mut projection_cache);
            if !expected_reads.is_empty() {
                let deadline = timeout.observation_deadline(
                    scenario_started,
                    wait_started,
                    Duration::from_millis(
                        observer
                            .since_last_progress_ms(scenario_started.elapsed().as_millis() as u64),
                    ),
                    observer.progress_observations() as usize,
                );
                timeline["read_evidence"] = self.read_evidence(
                    root_execution_id,
                    session_id,
                    turn_id,
                    expected_reads.clone(),
                    if matches!(
                        acceptance,
                        LiveAcceptance::Facet {
                            facet_id: "read_six_named_files",
                            ..
                        }
                    ) {
                        1
                    } else {
                        16
                    },
                    v2_workspace_version,
                    deadline,
                    trace,
                    actor,
                );
            }
            let agentic_program = if acceptance.requires_descendant_team_closure() {
                extract_root_program_with_retry(|| {
                    self.root_agentic_program(session_id, turn_id, trace)
                        .map(Some)
                })
                .ok()
                .flatten()
            } else {
                None
            };
            let mut result = acceptance.evaluate(
                response_text,
                &timeline,
                &projections,
                agentic_program.as_ref(),
                root_execution_id,
            );
            if let Some(expected) = v2_workspace_version {
                let delivered = v2_version_delivered(&timeline["read_evidence"], expected);
                let answer = v2_version_answer(response_text, &expected.value);
                result.checks.push(
                    json!({"name":"v2_workspace_package_version", "passed":answer && delivered,
                    "answer_matches":answer, "authenticated_version_extent":delivered,
                    "evidence_status":if delivered { "verified" } else { "unknown" }}),
                );
                result.passed &= answer && delivered;
            }
            if let Some(expected) = numeric_oracle {
                let stable = std::env::var_os("COWD_EVAL_WORKSPACE")
                    .map(std::path::PathBuf::from)
                    .or_else(|| std::env::current_dir().ok())
                    .and_then(|root| {
                        crate::facet_gate::numeric_oracle::Snapshot::capture(&root).ok()
                    })
                    .is_some_and(|actual| &actual == expected);
                let correct = match acceptance {
                    LiveAcceptance::Facet {
                        facet_id: "read_six_named_files",
                        ..
                    } => crate::facet_gate::numeric_oracle::batch_answer(expected, response_text),
                    LiveAcceptance::Facet {
                        facet_id: "deterministic_reduction_outside_the_model",
                        ..
                    } => crate::facet_gate::numeric_oracle::compute_answer(expected, response_text),
                    _ => false,
                };
                // evaluate() intentionally fails closed without an oracle. Replace
                // only that requirement, keeping all original receipt gates.
                if let Some(check) = result
                    .checks
                    .iter_mut()
                    .find(|c| c["name"] == "independent_numeric_oracle")
                {
                    check["passed"] = json!(stable && correct);
                    check["oracle_version"] = json!(crate::facet_gate::numeric_oracle::VERSION);
                    check["input_files"] = json!(expected.files);
                    check["input_stable"] = json!(stable);
                }
                if matches!(
                    acceptance,
                    LiveAcceptance::Facet {
                        facet_id: "read_six_named_files",
                        ..
                    }
                ) {
                    let frozen = expected.files.iter().cloned().collect::<BTreeMap<_, _>>();
                    let paths = crate::facet_gate::collect_read_paths_frozen(
                        &timeline["read_evidence"],
                        Some(&frozen),
                    );
                    let all = acceptance
                        .read_obligations()
                        .iter()
                        .all(|required| paths.iter().any(|p| p.as_str() == *required));
                    result.checks.push(
                        json!({"name":"frozen_content_read_receipts", "passed":all, "paths":paths}),
                    );
                }
                if matches!(
                    acceptance,
                    LiveAcceptance::Facet {
                        facet_id: "deterministic_reduction_outside_the_model",
                        ..
                    }
                ) {
                    let refs = crate::facet_gate::numeric_oracle::compute_refs(
                        &timeline,
                        session_id,
                        turn_id,
                        root_execution_id,
                    );
                    let deadline =
                        timeout.observation_deadline(
                            scenario_started,
                            wait_started,
                            Duration::from_millis(observer.since_last_progress_ms(
                                scenario_started.elapsed().as_millis() as u64,
                            )),
                            observer.progress_observations() as usize,
                        );
                    let mut resolved = Vec::new();
                    for reference in refs.iter().take(16) {
                        let remaining = deadline.saturating_duration_since(Instant::now());
                        if remaining.is_zero() {
                            break;
                        }
                        if actor.maintain_receipt_authority().is_err() {
                            break;
                        }
                        let response = self
                            .client
                            .get(format!("{}/api/evidence/resolve", self.base_url))
                            .query(&[
                                ("ref", reference.as_str()),
                                ("session_id", session_id),
                                ("snippet_bytes", "16384"),
                            ])
                            .timeout(remaining.min(Duration::from_secs(15)))
                            .send()
                            .map_err(|error| error.to_string())
                            .and_then(response_json);
                        trace.push(json!({"kind":"k02_raw_compute_resolve", "ref":reference, "available":response.as_ref().ok().and_then(|v| v["available"].as_bool()), "error":response.as_ref().err()}));
                        if let Ok(value) = response {
                            resolved.push(value);
                        }
                    }
                    let verified = crate::facet_gate::numeric_oracle::compute_result_verified(
                        expected,
                        response_text,
                        session_id,
                        &refs,
                        &resolved,
                    );
                    result.checks.push(json!({"name":"authenticated_compute_result", "passed":verified, "status": if verified { "verified" } else { "unknown" }, "references":refs}));
                }
                result.passed = numeric_acceptance_checks_pass(&result.checks);
                if matches!(
                    acceptance,
                    LiveAcceptance::Facet {
                        facet_id: "deterministic_reduction_outside_the_model",
                        ..
                    }
                ) {
                    trace.push(json!({"kind":"compute_complete_input_consumption", "required":false, "status":"unknown", "reason":"no authenticated complete compute input-to-result evidence"}));
                }
            }
            observations = observations.saturating_add(1);

            if let Some(error) = timeline_error {
                result.checks.push(json!({
                    "name": "autonomous_observation_integrity",
                    "passed": false,
                    "error": error.clone(),
                }));
                result.passed = false;
                return DescendantTeamWait {
                    timeline,
                    projections,
                    agentic_program,
                    acceptance: result,
                    report: json!({
                        "required": acceptance.requires_descendant_team_closure(),
                        "elapsed_ms": wait_started.elapsed().as_millis(),
                        "observations": observations,
                        "terminal_reason": "timeline_observation_integrity_failed",
                        "error": error,
                    }),
                };
            }

            let waiting_v2_evidence = v2_workspace_version.is_some_and(|expected| {
                v2_version_answer(response_text, &expected.value)
                    && !v2_version_delivered(&timeline["read_evidence"], expected)
            });
            if waiting_v2_evidence {
                let deadline = timeout.observation_deadline(
                    scenario_started,
                    wait_started,
                    Duration::from_millis(
                        observer
                            .since_last_progress_ms(scenario_started.elapsed().as_millis() as u64),
                    ),
                    observer.progress_observations() as usize,
                );
                if Instant::now() >= deadline {
                    return DescendantTeamWait {
                        timeline,
                        projections,
                        agentic_program,
                        acceptance: result,
                        report: json!({"required":true, "elapsed_ms":wait_started.elapsed().as_millis(),
                            "observations":observations, "terminal_reason":"v2_version_evidence_unknown"}),
                    };
                }
                thread::sleep(
                    self.poll_interval
                        .min(deadline.saturating_duration_since(Instant::now())),
                );
                continue;
            }
            if !acceptance.requires_descendant_team_closure() || result.passed {
                return DescendantTeamWait {
                    timeline,
                    projections,
                    agentic_program,
                    acceptance: result,
                    report: json!({
                        "required": acceptance.requires_descendant_team_closure(),
                        "elapsed_ms": wait_started.elapsed().as_millis(),
                        "observations": observations,
                        "terminal_reason": if acceptance.requires_descendant_team_closure() {
                            "team_acceptance_satisfied"
                        } else {
                            "not_required"
                        },
                    }),
                };
            }

            let Some(program) = agentic_program.as_ref() else {
                return DescendantTeamWait {
                    timeline,
                    projections,
                    agentic_program,
                    acceptance: result,
                    report: json!({
                        "required": true,
                        "elapsed_ms": wait_started.elapsed().as_millis(),
                        "observations": observations,
                        "terminal_reason": "root_terminal_without_agentic_program",
                    }),
                };
            };
            let health = projected_team_health(program);
            // The watched channels only report progress when a page's cursor
            // advances, and a Team working inside descendant subgraphs can run
            // for an hour without one. Feed the observer the Team's own
            // projection: it moved, so durable work moved, and the liveness
            // clock belongs to the last time real work was seen.
            if team_projection_advanced(previous_team_health.as_ref(), &health) {
                observer.mark_observed_progress(scenario_started.elapsed().as_millis() as u64);
            }
            previous_team_health = Some(health.clone());
            if !health.has_pending_work() {
                return DescendantTeamWait {
                    timeline,
                    projections,
                    agentic_program,
                    acceptance: result,
                    report: json!({
                        "required": true,
                        "elapsed_ms": wait_started.elapsed().as_millis(),
                        "observations": observations,
                        "terminal_reason": "team_lineage_terminal_without_acceptance",
                        "team_health": health.to_value(),
                    }),
                };
            }

            let scenario_elapsed = scenario_started.elapsed();
            let since_progress = Duration::from_millis(
                observer.since_last_progress_ms(scenario_elapsed.as_millis() as u64),
            );
            if timeout.should_abort_for_absolute_wait(scenario_elapsed)
                || timeout.should_abort_for_inactivity(
                    scenario_elapsed,
                    since_progress,
                    observer.progress_observations() as usize,
                )
            {
                return DescendantTeamWait {
                    timeline,
                    projections,
                    agentic_program,
                    acceptance: result,
                    report: json!({
                        "required": true,
                        "elapsed_ms": wait_started.elapsed().as_millis(),
                        "observations": observations,
                        "terminal_reason": if timeout.should_abort_for_absolute_wait(scenario_elapsed) {
                            "scenario_absolute_wait_elapsed_while_team_descendants_running"
                        } else {
                            "scenario_inactivity_wait_elapsed_while_team_descendants_running"
                        },
                        "since_last_progress_ms": since_progress.as_millis(),
                        "team_health": health.to_value(),
                    }),
                };
            }
            thread::sleep(self.observation_poll_delay());
        }
    }

    /// Evaluation timeouts must not leave a real lineage running after its
    /// report has declared failure. A Session root may only be terminalized
    /// through the durable Session cancellation protocol; that owner records
    /// the Requested/Cancelled receipt and propagates to descendants.
    fn cancel_execution_lineage(
        &self,
        root_execution_id: &str,
        actor: &mut SessionActor<'_>,
        trace: &mut Vec<Value>,
    ) -> Value {
        let path = format!("/api/sessions/{}/cancel", actor.session_id());
        let response = actor.post_cleanup_mutation(
            &path,
            json!({
                "reason": "isolated live evaluation timed out; cancelling owned Session lineage",
                "expected_execution_id": root_execution_id,
            }),
        );
        trace.extend(actor.drain_trace());
        let complete = response.is_ok();
        json!({
            "status": if complete { "passed" } else { "failed" },
            "attempted": 1,
            "succeeded": usize::from(complete),
            "failed": usize::from(!complete),
            "reason": (!complete).then_some("durable Session cancellation was rejected"),
            "receipt": response,
        })
    }

    fn observation_poll_delay(&self) -> Duration {
        self.u5_deadline.map_or(self.poll_interval, |deadline| {
            self.poll_interval
                .min(deadline.saturating_duration_since(Instant::now()))
        })
    }

    // Retry only idempotent summary reads on classified transport failures,
    // within the original shared deadline. HTTP and JSON failures remain facts.
    fn u5_cancel_projection(
        &self,
        identity: &U5Identity,
        stage: &str,
        deadline: Instant,
    ) -> Result<Value, String> {
        let url = format!(
            "{}/api/runtime/executions/{}?detail_scope=summary",
            self.base_url, identity.root
        );
        for attempt in 0..3 {
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                return Err(format!("{stage}: U5 observation deadline reached"));
            }
            match self
                .client
                .get(&url)
                .timeout(remaining.min(Duration::from_secs(15)))
                .send()
            {
                Ok(response) => {
                    return response_json(response).map_err(|error| format!("{stage}: {error}"))
                }
                Err(error) if attempt < 2 && (error.is_connect() || error.is_timeout()) => {
                    thread::sleep(
                        Duration::from_millis(200)
                            .min(deadline.saturating_duration_since(Instant::now())),
                    );
                }
                Err(error) => return Err(format!("{stage}: {error}")),
            }
        }
        Err(format!("{stage}: summary read retries exhausted"))
    }

    fn get_json(&self, path: &str) -> Result<Value, String> {
        let mut request = self.client.get(format!("{}{}", self.base_url, path));
        if let Some(deadline) = self.u5_deadline {
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                return Err("U5 observation deadline reached".into());
            }
            request = request.timeout(remaining.min(Duration::from_secs(15)));
        }
        let response = request.send().map_err(|error| error.to_string())?;
        response_json(response)
    }

    fn read_evidence(
        &self,
        execution: &str,
        session: &str,
        turn: &str,
        expected: BTreeMap<String, harness_contract::context::WorkspacePathIdentity>,
        page_limit: usize,
        v2_workspace_version: Option<&V2WorkspaceVersion>,
        deadline: Instant,
        trace: &mut Vec<Value>,
        actor: &mut SessionActor<'_>,
    ) -> Value {
        let mut evidence =
            crate::facet_gate::ReadEvidencePages::new(execution, session, turn, expected);
        for _ in 0..256 {
            if let Err(error) = actor.maintain_receipt_authority() {
                evidence.fail(format!(
                    "read evidence receipt authority unavailable: {error}"
                ));
                break;
            }
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                evidence.fail("original scenario observation deadline reached");
                break;
            }
            let path = format!("/api/runtime/executions/{execution}/read-evidence");
            let mut query = vec![
                ("after_sequence", evidence.next_after_sequence().to_string()),
                ("limit", page_limit.to_string()),
            ];
            if let Some(through) = evidence.through() {
                query.push(("through", through.to_string()));
            }
            let response = self
                .client
                .get(format!("{}{}", self.base_url, path))
                .query(&query)
                .timeout(
                    remaining.min(
                        self.timeout_cap
                            .unwrap_or(MAX_DEFAULT_SCENARIO_TIMEOUT)
                            .saturating_add(Duration::from_secs(15)),
                    ),
                )
                .send()
                .map_err(|error| error.to_string())
                .and_then(response_json);
            // Keep the actual page including invalid/incomplete responses, not
            // just the derived green paths. No snapshot cache is consulted.
            trace.push(trace_json_entry(
                "GET",
                path,
                json!({"query":query}),
                &response,
            ));
            let page = match response.and_then(|value| {
                serde_json::from_value(value)
                    .map_err(|error| format!("invalid read evidence page: {error}"))
            }) {
                Ok(page) => page,
                Err(error) => {
                    evidence.fail(error);
                    break;
                }
            };
            if evidence.accept(page).is_err() {
                break;
            }
            let sufficient = v2_workspace_version.map_or_else(
                || evidence.satisfied(),
                |expected| v2_version_delivered(&evidence.report(), expected),
            );
            if sufficient || evidence.exhausted() {
                break;
            }
        }
        let sufficient = v2_workspace_version.map_or_else(
            || evidence.satisfied(),
            |expected| v2_version_delivered(&evidence.report(), expected),
        );
        if !sufficient && !evidence.exhausted() {
            evidence.fail("read evidence 256-page limit reached");
        }
        evidence.report()
    }

    fn root_agentic_program(
        &self,
        session_id: &str,
        turn_id: &str,
        trace: &mut Vec<Value>,
    ) -> Result<runtime::AgenticProgramProjection, String> {
        let path =
            format!("/api/runtime/agentic/programs/root?session_id={session_id}&turn_id={turn_id}");
        let response = self.get_json(&path);
        trace.push(trace_json_entry("GET", path, Value::Null, &response));
        serde_json::from_value(response?).map_err(|error| {
            format!("invalid AgenticProgramProjection response from Gateway: {error}")
        })
    }
}

pub(crate) const METRICS_SCHEMA_REVISION: u64 = 1;

fn aggregate_scenario_metrics(scenarios: &[Value]) -> Value {
    let total = |key: &str| {
        scenarios
            .iter()
            .filter_map(|scenario| {
                scenario
                    .pointer(&format!("/metrics/{key}"))
                    .and_then(Value::as_u64)
            })
            .sum::<u64>()
    };
    let maximum = |key: &str| {
        scenarios
            .iter()
            .filter_map(|scenario| {
                scenario
                    .pointer(&format!("/metrics/{key}"))
                    .and_then(Value::as_u64)
            })
            .max()
            .unwrap_or_default()
    };
    let wall_ms = scenarios
        .iter()
        .filter_map(|scenario| scenario.pointer("/metrics/wall_ms").and_then(Value::as_u64))
        .collect::<Vec<_>>();
    let first_token_ms = scenarios
        .iter()
        .filter_map(|scenario| {
            scenario
                .pointer("/metrics/first_token_latency_ms")
                .and_then(Value::as_u64)
        })
        .collect::<Vec<_>>();
    let tool_calls = total("tool_calls");
    json!({
        "metrics_schema_revision": METRICS_SCHEMA_REVISION,
        "input_tokens": total("input_tokens"),
        "output_tokens": total("output_tokens"),
        "cache_creation_input_tokens": total("cache_creation_input_tokens"),
        "cache_read_input_tokens": total("cache_read_input_tokens"),
        "prompt_bytes": total("prompt_bytes"),
        "reusable_prefix_bytes": total("reusable_prefix_bytes"),
        "schema_bytes": total("schema_bytes"),
        "warm_prompt_bytes": total("warm_prompt_bytes"),
        "warm_reusable_prefix_bytes": total("warm_reusable_prefix_bytes"),
        "warm_input_miss_tokens": total("warm_input_miss_tokens"),
        "warm_cache_creation_input_tokens": total("warm_cache_creation_input_tokens"),
        "warm_cache_read_input_tokens": total("warm_cache_read_input_tokens"),
        "cache_cold_leader_count": total("cache_cold_leader_count"),
        "cache_waiter_count": total("cache_waiter_count"),
        "provider_attempt_count": total("provider_attempt_count"),
        "provider_attempt_cache_dimensions_unknown_count": total("provider_attempt_cache_dimensions_unknown_count"),
        "cache_tokens": total("cache_tokens"),
        "total_tokens": total("total_tokens"),
        "provider_rounds": total("provider_rounds"),
        "model_items": total("model_items"),
        "tool_calls": tool_calls,
        "started": total("started"),
        "completed": total("completed"),
        "failed": total("failed"),
        "rejected_before_dispatch": total("rejected_before_dispatch"),
        "refused": total("refused"),
        "duplicate_input_calls": total("duplicate_input_calls"),
        "duplicate_content_acquisitions": total("duplicate_content_acquisitions"),
        "content_acquisitions": total("content_acquisitions"),
        "model_observations": total("model_observations"),
        "observation_per_acquisition": observation_ratio(total("model_observations"), total("content_acquisitions")),
        "physical_tool_overlap_ms": total("physical_tool_overlap_ms"),
        "provider_wait_ms": total("provider_wait_ms"),
        "provider_wait_samples": total("provider_wait_samples"),
        "max_agent_count": maximum("agent_count"),
        "max_team_count": maximum("team_count"),
        "wall_ms": distribution(&wall_ms),
        "first_token_latency_ms": distribution(&first_token_ms),
    })
}

fn distribution(values: &[u64]) -> Value {
    if values.is_empty() {
        return json!({"samples": 0});
    }
    let mut sorted = values.to_vec();
    sorted.sort_unstable();
    json!({
        "samples": sorted.len(),
        "min": sorted[0],
        "p50": percentile(&sorted, 50),
        "p95": percentile(&sorted, 95),
        "p99": percentile(&sorted, 99),
        "max": sorted[sorted.len() - 1],
    })
}

fn percentile(sorted: &[u64], percentile: usize) -> u64 {
    let index = sorted
        .len()
        .saturating_mul(percentile)
        .saturating_add(99)
        .saturating_div(100)
        .saturating_sub(1)
        .min(sorted.len().saturating_sub(1));
    sorted[index]
}

#[derive(Default)]
struct ToolLifecycleMetrics {
    model_items: u64,
    started: u64,
    completed: u64,
    failed: u64,
    rejected_before_dispatch: u64,
    refused: u64,
    total: u64,
    duplicate_input_calls: u64,
    duplicate_content_acquisitions: u64,
    content_acquisitions: u64,
    model_observations: u64,
    physical_tool_overlap_ms: u64,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum ToolMetricState {
    Started,
    Completed,
    Failed,
    RejectedBeforeDispatch,
    Refused,
}

/// Count canonical provider rounds from bound steps, never from streamed items or
/// successful usage records. A retry has its own canonical attempt identity.
fn canonical_provider_rounds(timeline: &Value) -> u64 {
    let mut rounds = BTreeSet::new();
    for event in timeline_events(timeline) {
        if event.get("kind").and_then(Value::as_str) != Some("model.step_bound") {
            continue;
        }
        let payload = event.get("payload").unwrap_or(&Value::Null);
        let identity = payload
            .pointer("/provider_attempt/attempt_id")
            .and_then(Value::as_str)
            .or_else(|| payload.pointer("/identity/step_id").and_then(Value::as_str))
            .or_else(|| event.get("event_id").and_then(Value::as_str));
        if let Some(identity) = identity.filter(|value| !value.is_empty()) {
            rounds.insert(identity.to_string());
        }
    }
    rounds.len() as u64
}

fn timeline_events(value: &Value) -> Vec<&Value> {
    let mut events = Vec::new();
    let mut seen = BTreeSet::new();
    let mut pending = vec![value];
    while let Some(value) = pending.pop() {
        match value {
            Value::Object(object) => {
                if let Some(Value::Array(items)) = object.get("events") {
                    for event in items {
                        let identity = event
                            .get("event_id")
                            .and_then(Value::as_str)
                            .map(str::to_string)
                            .or_else(|| {
                                let payload = event.get("payload").unwrap_or(&Value::Null);
                                payload
                                    .get("invocation_id")
                                    .or_else(|| payload.get("item_id"))
                                    .and_then(Value::as_str)
                                    .map(|id| {
                                        format!(
                                            "{}:{id}",
                                            event
                                                .get("kind")
                                                .and_then(Value::as_str)
                                                .unwrap_or_default()
                                        )
                                    })
                            });
                        if identity
                            .as_ref()
                            .is_none_or(|identity| seen.insert(identity.clone()))
                        {
                            events.push(event);
                        }
                    }
                }
                pending.extend(object.values().rev());
            }
            Value::Array(items) => pending.extend(items.iter().rev()),
            _ => {}
        }
    }
    events
}

/// One invocation has one final bucket. Started is only the nonterminal remainder;
/// a terminal event always supersedes its start. This makes the five buckets
/// additive by construction instead of counting lifecycle payloads.
fn tool_lifecycle_metrics(timeline: &Value) -> ToolLifecycleMetrics {
    let mut metrics = ToolLifecycleMetrics::default();
    let mut states = BTreeMap::<String, ToolMetricState>::new();
    let mut inputs = BTreeSet::<(String, String)>::new();
    let mut input_occurrences = 0_u64;
    let mut contents = BTreeMap::<(String, String), u64>::new();
    let mut acquisitions = BTreeSet::<String>::new();
    let mut intervals = Vec::<(u64, u64)>::new();
    let mut model_items = BTreeSet::new();
    for event in timeline_events(timeline) {
        let kind = event
            .get("kind")
            .and_then(Value::as_str)
            .unwrap_or_default();
        let payload = event.get("payload").unwrap_or(&Value::Null);
        if kind == "model_items" {
            let identity = payload
                .get("item_id")
                .and_then(Value::as_str)
                .or_else(|| event.get("event_id").and_then(Value::as_str));
            if let Some(identity) = identity {
                model_items.insert(identity.to_string());
            }
        }
        if kind == "context.model_input_observed" {
            metrics.model_observations = metrics.model_observations.saturating_add(1);
            if let Some(call_id) = payload
                .pointer("/acquisition/origin/call_id")
                .and_then(Value::as_str)
                .or_else(|| {
                    payload
                        .pointer("/acquisition/call_id")
                        .and_then(Value::as_str)
                })
                .filter(|value| !value.is_empty())
            {
                acquisitions.insert(call_id.to_string());
            }
        }
        let state = match kind {
            "tool.invocation.started" => ToolMetricState::Started,
            "tool.invocation.completed" => ToolMetricState::Completed,
            "tool.invocation.failed" => ToolMetricState::Failed,
            "tool.invocation.denied" => ToolMetricState::Refused,
            "tool.call.rejected_before_dispatch" => ToolMetricState::RejectedBeforeDispatch,
            "tool.invocation.refused" => ToolMetricState::Refused,
            _ => continue,
        };
        let identity = payload
            .get("invocation_id")
            .or_else(|| payload.get("tool_call_id"))
            .and_then(Value::as_str)
            .or_else(|| event.get("event_id").and_then(Value::as_str))
            .unwrap_or_default()
            .to_string();
        if identity.is_empty() {
            continue;
        }
        if kind == "tool.invocation.started" {
            if let (Some(tool), Some(hash)) = (
                payload.get("tool_name").and_then(Value::as_str),
                payload.get("input_hash").and_then(Value::as_str),
            ) {
                input_occurrences = input_occurrences.saturating_add(1);
                inputs.insert((tool.to_string(), hash.to_string()));
            }
        }
        if state == ToolMetricState::Completed {
            if let (Some(tool), Some(sha)) = (
                payload.get("tool_name").and_then(Value::as_str),
                payload
                    .pointer("/runtime_raw_content_v1/sha256")
                    .and_then(Value::as_str),
            ) {
                *contents
                    .entry((tool.to_string(), sha.to_string()))
                    .or_default() += 1;
            }
        }
        let start = payload.get("started_at_ms").and_then(Value::as_u64);
        let end = payload.get("ended_at_ms").and_then(Value::as_u64);
        if let (Some(start), Some(end)) = (start, end) {
            intervals.push((start, end.max(start)));
        }
        let rank = |state: ToolMetricState| match state {
            ToolMetricState::Started => 0,
            ToolMetricState::Completed => 1,
            ToolMetricState::Failed => 2,
            ToolMetricState::Refused => 3,
            ToolMetricState::RejectedBeforeDispatch => 4,
        };
        states
            .entry(identity)
            .and_modify(|current| {
                if rank(state) > rank(*current) {
                    *current = state;
                }
            })
            .or_insert(state);
    }
    for state in states.into_values() {
        match state {
            ToolMetricState::Started => metrics.started = metrics.started.saturating_add(1),
            ToolMetricState::Completed => metrics.completed = metrics.completed.saturating_add(1),
            ToolMetricState::Failed => metrics.failed = metrics.failed.saturating_add(1),
            ToolMetricState::RejectedBeforeDispatch => {
                metrics.rejected_before_dispatch =
                    metrics.rejected_before_dispatch.saturating_add(1)
            }
            ToolMetricState::Refused => metrics.refused = metrics.refused.saturating_add(1),
        }
    }
    metrics.total = metrics.started
        + metrics.completed
        + metrics.failed
        + metrics.rejected_before_dispatch
        + metrics.refused;
    metrics.model_items = model_items.len() as u64;
    metrics.duplicate_input_calls = input_occurrences.saturating_sub(inputs.len() as u64);
    metrics.duplicate_content_acquisitions =
        contents.values().map(|count| count.saturating_sub(1)).sum();
    metrics.content_acquisitions = acquisitions.len() as u64;
    metrics.physical_tool_overlap_ms = interval_union_overlap_ms(&mut intervals);
    metrics
}

/// Wall time with at least two distinct physical tool invocations active.
fn interval_union_overlap_ms(intervals: &mut [(u64, u64)]) -> u64 {
    let mut boundaries = Vec::new();
    for (start, end) in intervals.iter() {
        if end > start {
            boundaries.push((*start, 1_i8));
            boundaries.push((*end, -1_i8));
        }
    }
    boundaries.sort_unstable();
    let mut active = 0_i8;
    let mut previous = None;
    let mut overlap = 0_u64;
    for (at, delta) in boundaries {
        if let Some(previous) = previous {
            if active >= 2 {
                overlap = overlap.saturating_add(at.saturating_sub(previous));
            }
        }
        active += delta;
        previous = Some(at);
    }
    overlap
}

pub(crate) fn scenario_metrics(
    timeline: &Value,
    projections: &[Value],
    agentic_program: Option<&runtime::AgenticProgramProjection>,
    elapsed: Duration,
) -> Value {
    let provider_attempts = provider_attempt_metrics(timeline);
    let graph_usage = execution_graph_usage_metrics(projections);
    let timeline_usage = token_usage_metrics(timeline);
    let usage = if provider_attempts.usage.provider_usage_records > 0 {
        provider_attempts.usage.clone()
    } else if graph_usage.record_count > 0 {
        graph_usage
    } else {
        timeline_usage
    };
    let input_tokens = usage.input_tokens;
    let output_tokens = usage.output_tokens;
    let cache_creation_input_tokens = usage.cache_creation_input_tokens;
    let cache_read_input_tokens = usage.cache_read_input_tokens;
    let cache_tokens = cache_creation_input_tokens.saturating_add(cache_read_input_tokens);
    let mut agents = BTreeSet::new();
    let mut teams = BTreeSet::new();
    for projection in projections {
        agents.extend(
            projection
                .get("agents")
                .and_then(Value::as_array)
                .into_iter()
                .flatten()
                .filter_map(|item| {
                    item.get("id")
                        .and_then(Value::as_str)
                        .map(ToString::to_string)
                }),
        );
        teams.extend(
            projection
                .get("teams")
                .and_then(Value::as_array)
                .into_iter()
                .flatten()
                .filter_map(|item| {
                    item.get("id")
                        .and_then(Value::as_str)
                        .map(ToString::to_string)
                }),
        );
    }
    let projected_health = agentic_program
        .map(projected_team_health)
        .unwrap_or_default();
    let provider_rounds = canonical_provider_rounds(timeline);
    let tool_lifecycle = tool_lifecycle_metrics(timeline);
    let tool_calls = tool_lifecycle.total;
    let usage_unknown_attempts = provider_attempts.usage_unknown_count;
    let telemetry = timeline
        .pointer("/token_speed/model_telemetry")
        .cloned()
        .unwrap_or(Value::Null);
    let first_token_latency_ms = telemetry
        .get("first_token_latency_ms")
        .and_then(Value::as_u64);
    let wall_tokens_per_second = telemetry
        .get("wall_tokens_per_second")
        .or_else(|| telemetry.get("tokens_per_second"))
        .and_then(Value::as_f64);
    let active_tokens_per_second = telemetry
        .get("active_tokens_per_second")
        .and_then(Value::as_f64);
    let elapsed_ms = elapsed.as_millis() as u64;
    let output_tokens_per_second =
        (elapsed_ms > 0).then(|| output_tokens.saturating_mul(1_000) as f64 / elapsed_ms as f64);
    let agentic_tasks = agentic_program
        .map(|program| active_agentic_tasks(program).count())
        .unwrap_or_default();
    let accepted_tasks = agentic_program
        .map(|program| {
            active_agentic_tasks(program)
                .filter(|task| task.status == runtime::AgenticTaskStatus::Accepted)
                .count()
        })
        .unwrap_or_default();
    let agentic_reviews = agentic_program
        .map(|program| {
            active_agentic_tasks(program)
                .filter(|task| task.reviewed_by.is_some())
                .count()
        })
        .unwrap_or_default();
    let topic_entries = agentic_program
        .map(|program| program.topics.values().map(Vec::len).sum::<usize>())
        .unwrap_or_default();
    let artifact_count = agentic_program.map_or(0, |program| program.artifacts.len());
    // S1: a reviewer that requested rework records a durable reason on the Task,
    // so this is the honest rework signal (not a replayable counter).
    let reworked_tasks = agentic_program
        .map(|program| {
            active_agentic_tasks(program)
                .filter(|task| task.review_reason.is_some())
                .count()
        })
        .unwrap_or_default();
    let rework_rate_bp = if accepted_tasks.saturating_add(reworked_tasks) == 0 {
        0
    } else {
        u32::try_from(
            reworked_tasks
                .saturating_mul(10_000)
                .saturating_div(accepted_tasks.saturating_add(reworked_tasks)),
        )
        .unwrap_or(0)
    };
    let mut metrics = json!({
        "metrics_schema_revision": METRICS_SCHEMA_REVISION,
        "input_tokens": input_tokens,
        "output_tokens": output_tokens,
        "cache_creation_input_tokens": cache_creation_input_tokens,
        "cache_read_input_tokens": cache_read_input_tokens,
        "cache_tokens": cache_tokens,
        "total_tokens": input_tokens.saturating_add(output_tokens).saturating_add(cache_tokens),
        "token_usage_records": usage.record_count,
        "provider_usage_records": usage.provider_usage_records,
        "usage_unknown_attempts": usage_unknown_attempts,
        "provider_rounds": provider_rounds,
        "model_items": tool_lifecycle.model_items,
        "effective_models": usage.models.into_iter().collect::<Vec<_>>(),
        "tool_calls": tool_calls,
        "agent_count": agents.len().max(projected_health.agent_count),
        "team_count": teams.len().max(projected_health.team_count),
        "agentic_task_count": agentic_tasks,
        "accepted_agentic_task_count": accepted_tasks,
        "rounds_per_task": if agentic_tasks == 0 {
            0
        } else {
            provider_rounds / agentic_tasks as u64
        },
        "reworked_agentic_task_count": reworked_tasks,
        "rework_rate_bp": rework_rate_bp,
        "agentic_review_count": agentic_reviews,
        "agentic_topic_entry_count": topic_entries,
        "agentic_artifact_count": artifact_count,
        "accepted_cross_team_dependency_count": agentic_program.map(accepted_cross_team_dependency_count).unwrap_or_default(),
        "physical_parallel_overlap_count": physical_parallel_overlap_count(projections),
        "physical_failed_agent_activity_count": physical_failed_agent_activity_count(projections),
        "wall_ms": elapsed_ms,
        "first_token_latency_ms": first_token_latency_ms,
        "wall_tokens_per_second": wall_tokens_per_second.or(output_tokens_per_second),
        "active_tokens_per_second": active_tokens_per_second,
    });
    if let Some(object) = metrics.as_object_mut() {
        object.extend([
            ("started".to_string(), json!(tool_lifecycle.started)),
            ("completed".to_string(), json!(tool_lifecycle.completed)),
            ("failed".to_string(), json!(tool_lifecycle.failed)),
            (
                "rejected_before_dispatch".to_string(),
                json!(tool_lifecycle.rejected_before_dispatch),
            ),
            ("refused".to_string(), json!(tool_lifecycle.refused)),
            (
                "duplicate_input_calls".to_string(),
                json!(tool_lifecycle.duplicate_input_calls),
            ),
            (
                "duplicate_content_acquisitions".to_string(),
                json!(tool_lifecycle.duplicate_content_acquisitions),
            ),
            (
                "content_acquisitions".to_string(),
                json!(tool_lifecycle.content_acquisitions),
            ),
            (
                "model_observations".to_string(),
                json!(tool_lifecycle.model_observations),
            ),
            (
                "observation_per_acquisition".to_string(),
                json!(observation_ratio(
                    tool_lifecycle.model_observations,
                    tool_lifecycle.content_acquisitions
                )),
            ),
            (
                "physical_tool_overlap_ms".to_string(),
                json!(tool_lifecycle.physical_tool_overlap_ms),
            ),
            (
                "provider_wait_ms".to_string(),
                json!(provider_attempts.wait_ms),
            ),
            (
                "provider_wait_samples".to_string(),
                json!(provider_attempts.wait_samples),
            ),
            (
                "provider_attempt_count".to_string(),
                json!(provider_attempts.attempt_count),
            ),
            (
                "provider_attempt_cache_dimensions_unknown_count".to_string(),
                json!(provider_attempts.cache_dimensions_unknown_count),
            ),
            (
                "provider_cache_identity_count".to_string(),
                json!(provider_attempts.cache_identities.len()),
            ),
            (
                "cache_cold_leader_count".to_string(),
                json!(provider_attempts.cold_leaders),
            ),
            (
                "cache_waiter_count".to_string(),
                json!(provider_attempts.waiters),
            ),
            (
                "structural_reuse_ratio_bp".to_string(),
                json!(provider_attempts.structural_ratio_bp()),
            ),
            (
                "warm_structural_reuse_ratio_bp".to_string(),
                json!(provider_attempts.warm_structural_ratio_bp()),
            ),
            (
                "prompt_bytes".to_string(),
                json!(provider_attempts.prompt_bytes),
            ),
            (
                "reusable_prefix_bytes".to_string(),
                json!(provider_attempts.reusable_prefix_bytes),
            ),
            (
                "schema_bytes".to_string(),
                json!(provider_attempts.tool_array_bytes),
            ),
            (
                "warm_prompt_bytes".to_string(),
                json!(provider_attempts.warm_prompt_bytes),
            ),
            (
                "warm_reusable_prefix_bytes".to_string(),
                json!(provider_attempts.warm_reusable_prefix_bytes),
            ),
            (
                "warm_input_miss_tokens".to_string(),
                json!(provider_attempts.warm_input_miss_tokens),
            ),
            (
                "warm_cache_creation_input_tokens".to_string(),
                json!(provider_attempts.warm_cache_creation_input_tokens),
            ),
            (
                "warm_cache_read_input_tokens".to_string(),
                json!(provider_attempts.warm_cache_read_input_tokens),
            ),
            (
                "warm_cache_hit_ratio_bp".to_string(),
                json!(provider_attempts.warm_cache_ratio_bp()),
            ),
            (
                "exact_prefix_extension_count".to_string(),
                json!(provider_attempts.exact_extensions),
            ),
        ]);
    }
    metrics
}

#[derive(Clone, Default)]
struct ScenarioTokenUsage {
    models: BTreeSet<String>,
    input_tokens: u64,
    output_tokens: u64,
    cache_creation_input_tokens: u64,
    cache_read_input_tokens: u64,
    record_count: u64,
    provider_usage_records: u64,
}

#[derive(Default)]
struct ProviderAttemptMetrics {
    usage: ScenarioTokenUsage,
    attempt_count: u64,
    usage_unknown_count: u64,
    cache_dimensions_unknown_count: u64,
    cache_identities: BTreeSet<String>,
    cold_leaders: u64,
    waiters: u64,
    exact_extensions: u64,
    prompt_bytes: u64,
    reusable_prefix_bytes: u64,
    warm_prompt_bytes: u64,
    warm_reusable_prefix_bytes: u64,
    warm_input_miss_tokens: u64,
    warm_cache_creation_input_tokens: u64,
    warm_cache_read_input_tokens: u64,
    tool_array_bytes: u64,
    wait_ms: u64,
    wait_samples: u64,
}

impl ProviderAttemptMetrics {
    fn structural_ratio_bp(&self) -> u64 {
        ratio_bp(self.reusable_prefix_bytes, self.prompt_bytes)
    }

    fn warm_structural_ratio_bp(&self) -> u64 {
        ratio_bp(self.warm_reusable_prefix_bytes, self.warm_prompt_bytes)
    }

    fn warm_cache_ratio_bp(&self) -> u64 {
        ratio_bp(
            self.warm_cache_read_input_tokens,
            self.warm_input_miss_tokens
                .saturating_add(self.warm_cache_creation_input_tokens)
                .saturating_add(self.warm_cache_read_input_tokens),
        )
    }
}

fn observation_ratio(observations: u64, acquisitions: u64) -> f64 {
    if acquisitions == 0 {
        0.0
    } else {
        ((observations as f64 / acquisitions as f64) * 100.0).round() / 100.0
    }
}

fn ratio_bp(numerator: u64, denominator: u64) -> u64 {
    (denominator > 0)
        .then(|| numerator.saturating_mul(10_000) / denominator)
        .unwrap_or_default()
        .min(10_000)
}

/// Runtime persists exact request and terminal usage as separate events with
/// the same request id. Collect them recursively because the public timeline
/// groups root and child Session events into multiple causal sections. A map
/// deduplicates pagination/replay copies, making physical Provider attempts
/// the only additive token source.
fn provider_attempt_metrics(timeline: &Value) -> ProviderAttemptMetrics {
    let mut packed = BTreeMap::<&str, &Value>::new();
    let mut outcomes = BTreeMap::<&str, &Value>::new();
    let mut packed_timestamps = BTreeMap::<&str, u64>::new();
    let mut outcome_timestamps = BTreeMap::<&str, u64>::new();
    for event in timeline_events(timeline) {
        let Some(kind) = event.get("kind").and_then(Value::as_str) else {
            continue;
        };
        let timestamps = match kind {
            "context.provider_request_packed" => &mut packed_timestamps,
            "context.provider_attempt_outcome" => &mut outcome_timestamps,
            _ => continue,
        };
        if let (Some(request_id), Some(at)) = (
            event.pointer("/payload/request_id").and_then(Value::as_str),
            event.get("created_at_ms").and_then(Value::as_u64),
        ) {
            timestamps.insert(request_id, at);
        }
    }
    collect_provider_attempt_events(timeline, &mut packed, &mut outcomes);
    let mut metrics = ProviderAttemptMetrics::default();
    metrics.attempt_count = packed
        .keys()
        .chain(outcomes.keys())
        .collect::<BTreeSet<_>>()
        .len() as u64;
    // A request packed onto the wire is a physical Provider attempt even if
    // the process or transport disappeared before a terminal outcome could
    // be committed. Count that attempt as usage-unknown; silently dropping it
    // understates both cost risk and cache evidence completeness.
    metrics.usage_unknown_count = packed
        .keys()
        .filter(|request_id| !outcomes.contains_key(*request_id))
        .count() as u64;
    metrics.cache_dimensions_unknown_count = metrics.usage_unknown_count;
    for (request_id, outcome) in &outcomes {
        let usage = outcome.get("usage").unwrap_or(&Value::Null);
        let usage_known = outcome.get("usage_status").and_then(Value::as_str) == Some("known")
            && usage.get("input_tokens").and_then(Value::as_u64).is_some()
            && usage.get("output_tokens").and_then(Value::as_u64).is_some();
        if !usage_known {
            metrics.usage_unknown_count = metrics.usage_unknown_count.saturating_add(1);
            metrics.cache_dimensions_unknown_count =
                metrics.cache_dimensions_unknown_count.saturating_add(1);
            continue;
        }
        if outcome
            .get("cache_dimensions_status")
            .and_then(Value::as_str)
            != Some("known")
            || usage
                .get("cache_creation_input_tokens")
                .and_then(Value::as_u64)
                .is_none()
            || usage
                .get("cache_read_input_tokens")
                .and_then(Value::as_u64)
                .is_none()
        {
            metrics.cache_dimensions_unknown_count =
                metrics.cache_dimensions_unknown_count.saturating_add(1);
        }
        metrics.usage.input_tokens = metrics
            .usage
            .input_tokens
            .saturating_add(value_u64(usage, &["input_tokens"]));
        metrics.usage.output_tokens = metrics
            .usage
            .output_tokens
            .saturating_add(value_u64(usage, &["output_tokens"]));
        metrics.usage.cache_creation_input_tokens = metrics
            .usage
            .cache_creation_input_tokens
            .saturating_add(value_u64(usage, &["cache_creation_input_tokens"]));
        metrics.usage.cache_read_input_tokens = metrics
            .usage
            .cache_read_input_tokens
            .saturating_add(value_u64(usage, &["cache_read_input_tokens"]));
        metrics.usage.record_count = metrics.usage.record_count.saturating_add(1);
        metrics.usage.provider_usage_records =
            metrics.usage.provider_usage_records.saturating_add(1);
        if let Some(request) = packed.get(*request_id) {
            if let Some(model) = request.get("model").and_then(Value::as_str) {
                metrics.usage.models.insert(model.to_string());
            }
            if request.get("cache_cold_leader").and_then(Value::as_bool) != Some(true) {
                metrics.warm_input_miss_tokens = metrics
                    .warm_input_miss_tokens
                    .saturating_add(value_u64(usage, &["input_tokens"]));
                metrics.warm_cache_creation_input_tokens = metrics
                    .warm_cache_creation_input_tokens
                    .saturating_add(value_u64(usage, &["cache_creation_input_tokens"]));
                metrics.warm_cache_read_input_tokens = metrics
                    .warm_cache_read_input_tokens
                    .saturating_add(value_u64(usage, &["cache_read_input_tokens"]));
            }
        }
    }
    for request_id in outcomes.keys() {
        if let (Some(start), Some(end)) = (
            packed_timestamps.get(*request_id).copied(),
            outcome_timestamps.get(request_id).copied(),
        ) {
            metrics.wait_ms = metrics.wait_ms.saturating_add(end.saturating_sub(start));
            metrics.wait_samples = metrics.wait_samples.saturating_add(1);
        }
    }
    for request in packed.into_values() {
        if let Some(identity) = request.get("cache_identity_sha256").and_then(Value::as_str) {
            metrics.cache_identities.insert(identity.to_string());
        }
        let prompt = value_u64(&request, &["model_visible_prompt_bytes"]);
        let reusable = value_u64(&request, &["reusable_prefix_bytes"]);
        metrics.prompt_bytes = metrics.prompt_bytes.saturating_add(prompt);
        metrics.reusable_prefix_bytes = metrics.reusable_prefix_bytes.saturating_add(reusable);
        metrics.tool_array_bytes = metrics.tool_array_bytes.saturating_add(
            request
                .pointer("/prompt_composition/tool_array_bytes")
                .and_then(Value::as_u64)
                .unwrap_or_default(),
        );
        let cold = request.get("cache_cold_leader").and_then(Value::as_bool) == Some(true);
        if cold {
            metrics.cold_leaders = metrics.cold_leaders.saturating_add(1);
        } else {
            metrics.warm_prompt_bytes = metrics.warm_prompt_bytes.saturating_add(prompt);
            metrics.warm_reusable_prefix_bytes =
                metrics.warm_reusable_prefix_bytes.saturating_add(reusable);
        }
        if request
            .get("waited_for_cache_warmup")
            .and_then(Value::as_bool)
            == Some(true)
        {
            metrics.waiters = metrics.waiters.saturating_add(1);
        }
        if request
            .get("exact_prefix_extension")
            .and_then(Value::as_bool)
            == Some(true)
        {
            metrics.exact_extensions = metrics.exact_extensions.saturating_add(1);
        }
    }
    metrics
}

fn collect_provider_attempt_events<'record>(
    value: &'record Value,
    packed: &mut BTreeMap<&'record str, &'record Value>,
    outcomes: &mut BTreeMap<&'record str, &'record Value>,
) {
    for event in value
        .get("events")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
    {
        let payload = event.get("payload").unwrap_or(&Value::Null);
        let Some(request_id) = payload
            .get("request_id")
            .and_then(Value::as_str)
            .filter(|value| !value.is_empty())
        else {
            continue;
        };
        match event.get("kind").and_then(Value::as_str) {
            Some("context.provider_request_packed") => {
                packed.insert(request_id, payload);
            }
            Some("context.provider_attempt_outcome") => {
                outcomes.insert(request_id, payload);
            }
            _ => {}
        }
    }
}

/// Summarize physical leaf usage across the canonical root and all durable
/// child projections. Container nodes intentionally carry cumulative child
/// usage for local recovery/projection and are therefore never additive.
/// Provider tokens belong to `inline_model`; tool effects belong to
/// `tool_batch`. No report-time token estimation is allowed.
fn execution_graph_usage_metrics(projections: &[Value]) -> ScenarioTokenUsage {
    let mut seen_nodes = BTreeSet::new();
    let mut usage = ScenarioTokenUsage::default();
    for projection in projections {
        let graph_id = projection
            .pointer("/graph/graph_id")
            .and_then(Value::as_str)
            .unwrap_or_default();
        for node in projection
            .pointer("/graph/nodes")
            .and_then(Value::as_array)
            .into_iter()
            .flatten()
        {
            let Some(node_id) = node.get("node_id").and_then(Value::as_str) else {
                continue;
            };
            if !seen_nodes.insert(format!("{graph_id}:{node_id}")) {
                continue;
            }
            let kind = node.get("kind").and_then(Value::as_str).unwrap_or_default();
            if !matches!(kind, "inline_model" | "tool_batch") {
                continue;
            }
            let node_usage = node.get("usage").unwrap_or(&Value::Null);
            if kind == "inline_model" {
                if let Some(model) = node_usage.get("model").and_then(Value::as_str) {
                    if !model.trim().is_empty() {
                        usage.models.insert(model.to_string());
                    }
                }
            }
            let input_tokens = (kind == "inline_model")
                .then(|| value_u64(node_usage, &["input_tokens"]))
                .unwrap_or_default();
            let output_tokens = (kind == "inline_model")
                .then(|| value_u64(node_usage, &["output_tokens"]))
                .unwrap_or_default();
            let cache_read_input_tokens = (kind == "inline_model")
                .then(|| value_u64(node_usage, &["cache_read_input_tokens"]))
                .unwrap_or_default();
            let cache_creation_input_tokens = (kind == "inline_model")
                .then(|| value_u64(node_usage, &["cache_creation_input_tokens"]))
                .unwrap_or_default();
            if input_tokens > 0
                || output_tokens > 0
                || cache_creation_input_tokens > 0
                || cache_read_input_tokens > 0
            {
                usage.record_count = usage.record_count.saturating_add(1);
            }
            if kind == "inline_model"
                && (input_tokens > 0
                    || output_tokens > 0
                    || cache_creation_input_tokens > 0
                    || cache_read_input_tokens > 0)
            {
                usage.provider_usage_records = usage.provider_usage_records.saturating_add(1);
            }
            usage.input_tokens = usage.input_tokens.saturating_add(input_tokens);
            usage.output_tokens = usage.output_tokens.saturating_add(output_tokens);
            usage.cache_creation_input_tokens = usage
                .cache_creation_input_tokens
                .saturating_add(cache_creation_input_tokens);
            usage.cache_read_input_tokens = usage
                .cache_read_input_tokens
                .saturating_add(cache_read_input_tokens);
        }
    }
    usage
}

fn token_usage_metrics(timeline: &Value) -> ScenarioTokenUsage {
    let Some(records) = timeline
        .pointer("/token_speed/token_usage")
        .and_then(Value::as_array)
    else {
        return ScenarioTokenUsage::default();
    };
    records
        .iter()
        .fold(ScenarioTokenUsage::default(), |mut usage, record| {
            usage.record_count = usage.record_count.saturating_add(1);
            usage.input_tokens = usage
                .input_tokens
                .saturating_add(value_u64(record, &["input", "input_tokens"]));
            usage.output_tokens = usage
                .output_tokens
                .saturating_add(value_u64(record, &["output", "output_tokens"]));
            usage.cache_creation_input_tokens = usage
                .cache_creation_input_tokens
                .saturating_add(value_u64(record, &["cache_create", "cache_create_tokens"]));
            usage.cache_read_input_tokens = usage
                .cache_read_input_tokens
                .saturating_add(value_u64(record, &["cache_read", "cache_read_tokens"]));
            if value_u64(record, &["input", "input_tokens"]) > 0
                || value_u64(record, &["output", "output_tokens"]) > 0
                || value_u64(record, &["cache_read", "cache_read_tokens"]) > 0
            {
                usage.provider_usage_records = usage.provider_usage_records.saturating_add(1);
            }
            usage
        })
}

fn value_u64(value: &Value, keys: &[&str]) -> u64 {
    keys.iter()
        .filter_map(|key| value.get(*key).and_then(Value::as_u64))
        .sum()
}

// This is the same selection used by run_scenario; unsupported scenarios stay v1.
fn v2_select_scenario(
    mut spec: LiveScenarioSpec,
    requested: Option<&str>,
) -> (LiveScenarioSpec, &'static str) {
    if requested == Some("n8-eval-v2")
        && matches!(spec.id, "live_direct_terminal" | "live_tool_evidence")
    {
        if let Some(prompt) = v2_group_one_prompt(spec.id) {
            spec.prompt = prompt;
            spec.acceptance = if spec.id == "live_direct_terminal" {
                LiveAcceptance::V2DirectNumber
            } else {
                LiveAcceptance::V2WorkspaceVersion
            };
            return (spec, "n8-eval-v2");
        }
    }
    (spec, "n8-eval-v1")
}

// v2 oracles are enabled only with their corresponding prompt and revision.
#[derive(Clone)]
struct V2WorkspaceVersion {
    value: String,
    source_sha256: String,
    first_line: u64,
    last_line: u64,
}

fn v2_workspace_version_snapshot() -> Result<V2WorkspaceVersion, String> {
    let root = std::env::var_os("COWD_EVAL_WORKSPACE")
        .map(std::path::PathBuf::from)
        .or_else(|| std::env::current_dir().ok())
        .ok_or("workspace unavailable")?;
    v2_workspace_version_snapshot_for_root(&root)
}

fn v2_workspace_version_snapshot_for_root(
    root: &std::path::Path,
) -> Result<V2WorkspaceVersion, String> {
    #[derive(serde::Deserialize)]
    struct Manifest {
        workspace: Workspace,
    }
    #[derive(serde::Deserialize)]
    struct Workspace {
        package: Package,
    }
    #[derive(serde::Deserialize)]
    struct Package {
        version: toml::Spanned<String>,
    }
    let bytes =
        std::fs::read(root.join("Cargo.toml")).map_err(|_| "workspace manifest unavailable")?;
    let text = std::str::from_utf8(&bytes).map_err(|_| "workspace manifest is not UTF-8")?;
    let manifest: Manifest =
        toml::from_str(text).map_err(|_| "workspace.package.version unavailable")?;
    let span = manifest.workspace.package.version.span();
    let first_line = 1 + bytes[..span.start]
        .iter()
        .filter(|&&byte| byte == b'\n')
        .count() as u64;
    let last_line = 1 + bytes[..span.end.saturating_sub(1)]
        .iter()
        .filter(|&&byte| byte == b'\n')
        .count() as u64;
    Ok(V2WorkspaceVersion {
        value: manifest.workspace.package.version.into_inner(),
        source_sha256: format!("{:x}", Sha256::digest(&bytes)),
        first_line,
        last_line,
    })
}

fn v2_complete_empty_team_lineage(root: &str, projections: &[Value]) -> Option<bool> {
    let mut by_id = BTreeMap::new();
    for projection in projections {
        let Some(id) = projection["execution_id"]
            .as_str()
            .filter(|id| !id.is_empty())
        else {
            return None;
        };
        if by_id.insert(id, projection).is_some() {
            return None;
        }
    }
    let mut pending = vec![root];
    let mut seen = BTreeSet::new();
    while let Some(id) = pending.pop() {
        if !seen.insert(id) {
            return None;
        }
        let Some(projection) = by_id.get(id) else {
            return None;
        };
        let teams = projection["teams"].as_array()?;
        if !teams.is_empty() {
            return Some(false);
        }
        let Some(children) = projection["child_executions"].as_array() else {
            return None;
        };
        for child in children {
            let Some(child_id) = child["execution_id"].as_str().filter(|id| !id.is_empty()) else {
                return None;
            };
            pending.push(child_id);
        }
    }
    Some(true)
}

fn v2_version_delivered(observation: &Value, expected: &V2WorkspaceVersion) -> bool {
    let Some(pages) = observation.get("pages").and_then(Value::as_array) else {
        return false;
    };
    let frozen = BTreeMap::from([("Cargo.toml".to_string(), expected.source_sha256.clone())]);
    for (page_index, page) in pages.iter().enumerate() {
        for (read_index, read) in page["reads"].as_array().into_iter().flatten().enumerate() {
            if read
                .pointer("/path/workspace_relative_path")
                .and_then(Value::as_str)
                != Some("Cargo.toml")
                || read["source_sha256"]
                    .as_str()
                    .map(|value| value.trim_start_matches("sha256:"))
                    != Some(expected.source_sha256.as_str())
                || !match read.pointer("/recipient/kind").and_then(Value::as_str) {
                    Some("root") => read["grade"] == "provider_model_observed",
                    Some("agent") => matches!(
                        read["grade"].as_str(),
                        Some("provider_model_observed" | "agent_channel_send")
                    ),
                    _ => false,
                }
                || read["body_delivered"] != true
            {
                continue;
            }
            let extent = &read["delivered_extent"];
            let covered = match extent["kind"].as_str() {
                Some("file_lines") => extent["start_line"]
                    .as_u64()
                    .zip(extent["line_count"].as_u64())
                    .is_some_and(|(start, count)| {
                        start <= expected.first_line
                            && start
                                .checked_add(count)
                                .is_some_and(|end| end > expected.last_line)
                    }),
                Some("artifact_chunks") => {
                    let Some(total) = extent["total_chunks"].as_u64() else {
                        continue;
                    };
                    let Some(chunks) = extent["chunks"].as_array() else {
                        continue;
                    };
                    let indexes: BTreeSet<u64> = chunks
                        .iter()
                        .filter_map(|chunk| chunk["index"].as_u64())
                        .collect();
                    let bytes = chunks.iter().try_fold(0_u64, |sum, chunk| {
                        sum.checked_add(chunk["body_bytes"].as_u64()?)
                    });
                    total > 0
                        && indexes.len() == chunks.len()
                        && indexes.len() as u64 == total
                        && indexes.iter().copied().eq(0..total)
                        && bytes == read["source_bytes"].as_u64()
                }
                _ => false,
            };
            if !covered {
                continue;
            }
            let mut selected = observation.clone();
            let Some(selected_pages) = selected["pages"].as_array_mut() else {
                return false;
            };
            for (index, item) in selected_pages.iter_mut().enumerate() {
                if index == page_index {
                    item["reads"] = json!([read]);
                } else {
                    item["reads"] = json!([]);
                }
            }
            if crate::facet_gate::collect_read_paths_frozen(&selected, Some(&frozen))
                .iter()
                .any(|path| path == "Cargo.toml")
            {
                return true;
            }
            let _ = read_index;
        }
    }
    false
}

fn v2_direct_decision(response: &str) -> Option<bool> {
    let compact: String = response.chars().filter(|ch| !ch.is_whitespace()).collect();
    let lower = compact.to_lowercase();
    if [
        "not",
        "isn't",
        "wrong",
        "incorrect",
        "false",
        "不是",
        "错误",
        "不对",
        "不正确",
        "不成立",
        "有误",
        "不等于",
        "并非",
        "非56",
        "≠",
        "-56",
        "+56",
        "%",
        "％",
    ]
    .iter()
    .any(|marker| lower.contains(marker))
    {
        return Some(false);
    }
    if compact
        .as_bytes()
        .windows(3)
        .any(|window| window[0].is_ascii_digit() && window[1] == b'.' && window[2].is_ascii_digit())
    {
        return Some(false);
    }
    let numbers: Vec<&str> = compact
        .split(|ch: char| !ch.is_ascii_digit())
        .filter(|part| !part.is_empty())
        .collect();
    if numbers.is_empty() {
        return None;
    }
    if numbers.iter().filter(|&&part| part == "56").count() != 1 {
        return Some(false);
    }
    if numbers.len() != 1 {
        let explicit_product = [
            "7×8", "7*8", "7乘8", "7乘以8", "8×7", "8*7", "8乘7", "8乘以7",
        ]
        .iter()
        .any(|marker| compact.contains(marker));
        if !explicit_product
            || numbers.iter().filter(|&&part| part == "7").count() != 1
            || numbers.iter().filter(|&&part| part == "8").count() != 1
            || numbers.len() != 3
        {
            return Some(false);
        }
    }
    // A bounded set of affirmative answer phrases is accepted. Unknown prose
    // is not evidence of an uncontradicted answer.
    let mut remainder = lower;
    for token in [
        "theansweris",
        "theanswer",
        "answeris",
        "resultis",
        "therefore",
        "because",
        "equals",
        "answer",
        "result",
        "计算结果为",
        "计算结果是",
        "计算结果",
        "因此答案是",
        "所以答案是",
        "所以结果是",
        "答案是",
        "答案为",
        "结果是",
        "结果为",
        "因此",
        "所以",
        "因为",
        "等于",
        "乘以",
        "答案",
        "结果",
        "乘",
        "是",
        "为",
        "即",
        "56",
        "7",
        "8",
        "×",
        "*",
        "=",
        "。",
        "，",
        "！",
        "!",
        ".",
        ":",
        "：",
        ";",
        "；",
        "(",
        ")",
        "（",
        "）",
        "is",
    ] {
        remainder = remainder.replace(token, "");
    }
    if remainder.is_empty() {
        Some(true)
    } else {
        None
    }
}

fn v2_direct_answer(response: &str) -> bool {
    v2_direct_decision(response) == Some(true)
}

fn v2_version_decision(response: &str, expected: &str) -> Option<bool> {
    let candidates: Vec<&str> = response
        .split(|ch: char| !(ch.is_ascii_alphanumeric() || ch == '.' || ch == '-' || ch == '+'))
        .map(|part| part.trim_matches('.').trim_start_matches('v'))
        .filter(|part| {
            part.chars().next().is_some_and(|ch| ch.is_ascii_digit()) && part.contains('.')
        })
        .collect();
    if expected.is_empty() || candidates.is_empty() || response_marks_unresolved(response) {
        return None;
    }
    let compact: String = response.chars().filter(|ch| !ch.is_whitespace()).collect();
    let lower = compact.to_lowercase();
    let contradictory = [
        "not",
        "wrong",
        "incorrect",
        "isn't",
        "without",
        "missing",
        "lacks",
        "不是",
        "没有",
        "不存在",
        "未包含",
        "缺少",
        "并无",
        "不包含",
        "错误",
        "不对",
        "不正确",
        "不成立",
        "有误",
        "不等于",
        "并非",
        "≠",
    ]
    .iter()
    .any(|marker| lower.contains(marker));
    if contradictory || candidates.iter().any(|&part| part != expected) {
        return Some(false);
    }
    if !response.contains("Cargo.toml") {
        return None;
    }
    // Only recognized affirmative phrasing can establish the answer. Other
    // prose remains unknown even if it happens to contain the version token.
    let mut remainder = lower.replace(&expected.to_lowercase(), "");
    for token in [
        "workspace.package.version",
        "workspacepackageversion",
        "cargo.toml",
        "theworkspacepackageversion",
        "packageversion",
        "workspaceversion",
        "workspace包版本",
        "工作区包版本",
        "工作空间包版本",
        "工作区版本",
        "工作空间版本",
        "文件路径",
        "版本号",
        "版本",
        "工作区",
        "工作空间",
        "文件",
        "路径",
        "inthe",
        "the",
        "version",
        "package",
        "workspace",
        "is",
        "in",
        "为",
        "是",
        "位于",
        "中",
        "的",
        "：",
        ":",
        "=",
        "。",
        "，",
        ",",
        ".",
        "；",
        ";",
        "（",
        "）",
        "(",
        ")",
        "`",
        "\"",
        "'",
        "v",
    ] {
        remainder = remainder.replace(token, "");
    }
    if remainder.is_empty() {
        Some(true)
    } else {
        None
    }
}

fn v2_version_answer(response: &str, expected: &str) -> bool {
    v2_version_decision(response, expected) == Some(true)
}

#[derive(Clone, Copy)]
struct LiveScenarioSpec {
    id: &'static str,
    prompt: &'static str,
    acceptance: LiveAcceptance,
    timeout: LiveScenarioTimeout,
}

/// Evaluation-side waiting policy. The Runtime never receives this value and
/// therefore cannot use it as a business-finalization deadline. A scenario
/// with no progress stops at its nominal wait. Once durable
/// progress exists, each observation renews the inactivity window up to an
/// absolute safety ceiling. The Runtime never sees any of these values.
#[derive(Clone, Copy)]
struct LiveScenarioTimeout {
    initial_wait: Duration,
    inactivity_wait: Duration,
    nominal_wait: Duration,
    absolute_wait: Option<Duration>,
}

impl LiveScenarioTimeout {
    fn observation_deadline(
        self,
        scenario_started: Instant,
        phase_started: Instant,
        since_progress: Duration,
        progress: usize,
    ) -> Instant {
        let now = Instant::now();
        let elapsed = now.saturating_duration_since(phase_started);
        let remaining = if progress == 0 {
            self.nominal_wait.saturating_sub(elapsed)
        } else {
            self.initial_wait
                .saturating_sub(elapsed)
                .max(self.inactivity_wait.saturating_sub(since_progress))
        };
        let remaining = self.absolute_wait.map_or(remaining, |limit| {
            remaining.min(limit.saturating_sub(now.saturating_duration_since(scenario_started)))
        });
        now.checked_add(remaining).unwrap_or(now)
    }

    const fn direct() -> Self {
        Self {
            initial_wait: Duration::from_secs(45),
            inactivity_wait: Duration::from_secs(45),
            nominal_wait: Duration::from_secs(120),
            absolute_wait: Some(Duration::from_secs(240)),
        }
    }

    const fn tool() -> Self {
        Self {
            initial_wait: Duration::from_secs(90),
            inactivity_wait: Duration::from_secs(75),
            nominal_wait: Duration::from_secs(300),
            absolute_wait: Some(Duration::from_secs(600)),
        }
    }

    const fn team() -> Self {
        Self {
            // A team can have several active provider/agent subgraphs whose
            // work is not visible as a root revision until a reduction or
            // handoff commits. These values govern only the isolated evaluator
            // process; the Runtime retains its own provider-progress policy.
            initial_wait: Duration::from_secs(360),
            inactivity_wait: Duration::from_secs(600),
            nominal_wait: Duration::from_secs(1_800),
            // Team work is completion- and progress-governed. A fixed wall
            // clock limit can only be supplied explicitly by the evaluator
            // operator; it must not silently cancel productive descendants.
            absolute_wait: None,
        }
    }

    const fn large_scale(agent_count: usize) -> Self {
        // `agent_count` is a minimum acceptance threshold, not the topology
        // the model will actually choose. It is therefore valid for sizing
        // the no-progress window, but never for deriving a destructive wall
        // clock deadline. Productive autonomous work ends through semantic
        // closure; stalled work ends through the inactivity window. An
        // operator can still opt into a visible absolute cap with
        // COWD_EVAL_SCENARIO_TIMEOUT_SECS.
        let topology_wait_secs = 900_u64.saturating_add((agent_count as u64).saturating_mul(180));
        let nominal_wait_secs = if topology_wait_secs < 1_800 {
            1_800
        } else {
            topology_wait_secs
        };
        Self {
            initial_wait: Duration::from_secs(360),
            inactivity_wait: Duration::from_secs(480),
            nominal_wait: Duration::from_secs(nominal_wait_secs),
            absolute_wait: None,
        }
    }

    fn with_team_nominal_env(self) -> Self {
        Self {
            nominal_wait: team_nominal_wait(
                self.nominal_wait,
                env_duration_secs("COWD_EVAL_TEAM_NOMINAL_WAIT_SECS"),
            ),
            inactivity_wait: team_inactivity_wait(
                self.inactivity_wait,
                env_duration_secs("COWD_EVAL_TEAM_INACTIVITY_WAIT_SECS"),
            ),
            ..self
        }
    }

    fn with_cap(self, cap: Option<Duration>) -> Self {
        // An operator may tighten the isolated test window, but cannot make a
        // scenario less patient than its complexity needs by accident: a cap
        // lower than the normal initial wait is ignored.
        let Some(cap) = cap else {
            return self;
        };
        if cap < self.initial_wait {
            return self;
        }
        Self {
            initial_wait: self.initial_wait,
            inactivity_wait: self.inactivity_wait.min(cap),
            nominal_wait: self.nominal_wait.min(cap),
            absolute_wait: Some(self.absolute_wait.map_or(cap, |wait| wait.min(cap))),
        }
    }

    fn u8_with_cap(self, cap: Option<Duration>) -> Self {
        match cap {
            Some(wait) if self.absolute_wait.is_some_and(|default| wait > default) => Self {
                initial_wait: wait,
                inactivity_wait: wait,
                nominal_wait: wait,
                absolute_wait: Some(wait),
            },
            _ => self.with_cap(cap),
        }
    }

    fn report(
        self,
        elapsed: Duration,
        since_progress: Duration,
        progress_observations: usize,
        terminal_reason: &str,
        phase: &str,
        last_active_phase: &str,
    ) -> Value {
        json!({
            "initial_wait_ms": self.initial_wait.as_millis(),
            "inactivity_wait_ms": self.inactivity_wait.as_millis(),
            "nominal_wait_ms": self.nominal_wait.as_millis(),
            "absolute_wait_ms": self.absolute_wait.map(|wait| wait.as_millis()),
            "elapsed_ms": elapsed.as_millis(),
            "since_last_progress_ms": since_progress.as_millis(),
            "progress_observations": progress_observations,
            "terminal_reason": terminal_reason,
            "phase": phase,
            "last_active_phase": last_active_phase,
        })
    }

    fn should_abort_for_no_progress(self, elapsed: Duration, progress_observations: usize) -> bool {
        progress_observations == 0 && elapsed >= self.nominal_wait
    }

    fn should_abort_for_absolute_wait(self, elapsed: Duration) -> bool {
        self.absolute_wait.is_some_and(|wait| elapsed >= wait)
    }

    fn should_abort_for_inactivity(
        self,
        elapsed: Duration,
        since_progress: Duration,
        progress_observations: usize,
    ) -> bool {
        // Before the first post-admission durable update the provider may be
        // reasoning, negotiating a large tool schema, or constructing a team.
        // Only the complexity-specific maximum bounds that phase. Once the
        // execution has emitted durable progress, a quiet period is a useful
        // outage signal and the shorter recovery threshold may apply.
        progress_observations > 0
            && elapsed >= self.initial_wait
            && since_progress >= self.inactivity_wait
    }
}

/// Whether the observer stopped because a terminal fact was already recorded,
/// or because it simply ran out of ways to look.
///
/// The first is a fact about the work: the execution's own durable
/// projection or its durable outcome receipt says how it ended. The second is
/// a fact about the observer: the window closed, or nothing moved for a
/// while. Only the second kind may not touch the work - an observation that
/// ends is not a statement about what the work did, and an observer that
/// ends the work it is observing writes the verdict it was supposed to read.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ObservationStopKind {
    /// A terminal fact was already registered; the work is over.
    RegisteredTerminal,
    /// The observer stopped looking; nothing is known about the work.
    Inferred,
}

/// One stop of the wait, with what the observer actually read.
pub(crate) struct WaitStop {
    pub(crate) kind: ObservationStopKind,
    pub(crate) code: &'static str,
    pub(crate) message: String,
    pub(crate) class: Option<String>,
    pub(crate) commit_cursor: Option<u64>,
}

impl From<String> for WaitStop {
    /// An error the observer hit while looking is not a fact about the work.
    ///
    /// The observer failed to read something - the receipt authority, a
    /// message delta, a timeline delta - so it knows nothing about how the
    /// work ended. That is an inferred stop, and an inferred stop may not
    /// cancel a running execution: the observer that cannot read is not the
    /// one that decides. The prose the model reads is unchanged; only the
    /// class of the stop is new.
    fn from(message: String) -> Self {
        Self {
            kind: ObservationStopKind::Inferred,
            code: "wait_stop_unknown",
            message,
            class: None,
            commit_cursor: None,
        }
    }
}

/// Whether the observer may cancel the lineage after this stop.
///
/// A registered terminal means the work is already over, so the cancel is a
/// receipt for what happened. An inferred stop means the work may still be
/// running, and the observer has no standing to end it: the lineage is left
/// to the outer reclaim.
pub(crate) fn observer_may_cancel(stop: &WaitStop) -> bool {
    matches!(stop.kind, ObservationStopKind::RegisteredTerminal)
}

struct TerminalWait {
    message_id: String,
    execution_observation: Value,
    report: Value,
    non_success: bool,
}

struct DescendantTeamWait {
    timeline: Value,
    projections: Vec<Value>,
    agentic_program: Option<runtime::AgenticProgramProjection>,
    acceptance: LiveAcceptanceResult,
    report: Value,
}

#[derive(Clone, Copy)]
enum LiveAcceptance {
    MemoryRecall,
    U5(U5Mode),
    Contains(&'static str),
    V2DirectNumber,
    V2WorkspaceVersion,
    RequiresToolEvidence {
        tool_name: &'static str,
        target_path: &'static str,
    },
    ArchitectureQuality {
        minimum_teams: usize,
        minimum_claimed_cross_team_edges: usize,
        evidence_profile: ArchitectureEvidenceProfile,
    },
    AutonomousCollaboration {
        minimum_teams: usize,
        minimum_agents: usize,
        minimum_tasks: usize,
        minimum_reviews: usize,
        minimum_cross_team_edges: usize,
        minimum_topics: usize,
        output_path: &'static str,
    },
    /// PLAN Phase 4 / L1: a single-facet probe gated on what that facet tests.
    ///
    /// Both facets were previously declared failed by `ArchitectureQuality` - a
    /// gate for a multi-team architecture review - even when the model had
    /// answered correctly. arm E returned three verbatim source quotes in 3
    /// rounds and Facet B answered 1125 files / 771040 lines with cited receipts,
    /// and both still failed on `architecture_quality`.
    ///
    /// A gate that cannot pass a correct answer measures nothing. A facet
    /// therefore names only what its own capability must have produced, and
    /// never requires teams, tasks, reviews or topics.
    Facet {
        /// The facet identifier, for the report.
        facet_id: &'static str,
        /// The single capability under test.
        capability: &'static str,
        /// Paths that must have a durable read receipt. Empty means "not gated
        /// on reads".
        required_read_paths: &'static [&'static str],
        /// Substrings the final answer must contain.
        answer_contains: &'static [&'static str],
        /// Whether leaving something unresolved is acceptable. For a facet whose
        /// point is honest reporting this MUST be true, or the gate punishes the
        /// behaviour it is trying to teach.
        keep_unresolved_ok: bool,
    },
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum ArchitectureEvidenceProfile {
    Basic,
    OneTeamThreeSources,
    /// The unique dependency sink must itself reacquire the exact sources;
    /// global lineage coverage is insufficient because predecessor evidence
    /// proves handoff, not synthesis review.
    GroupTheoryFinalSynthesis,
    /// Every exact source must be independently acquired by two distinct
    /// Agent identities. Team/Agent topology remains model-selected.
    LargeScaleIndependentReview,
}

impl LiveAcceptance {
    fn read_obligations(self) -> Vec<&'static str> {
        match self {
            Self::V2WorkspaceVersion => vec!["Cargo.toml"],
            Self::RequiresToolEvidence {
                tool_name: "read_file",
                target_path,
            } => vec![target_path],
            Self::Facet {
                required_read_paths,
                ..
            } => required_read_paths.to_vec(),
            Self::ArchitectureQuality {
                evidence_profile: ArchitectureEvidenceProfile::OneTeamThreeSources,
                ..
            } => ONE_TEAM_SOURCE_PATHS.to_vec(),
            _ => Vec::new(),
        }
    }

    fn requires_descendant_team_closure(self) -> bool {
        matches!(
            self,
            Self::ArchitectureQuality {
                minimum_teams: 1..,
                ..
            } | Self::AutonomousCollaboration {
                minimum_teams: 1..,
                ..
            }
        )
    }

    fn evaluate(
        self,
        response: &str,
        timeline: &Value,
        projections: &[Value],
        agentic_program: Option<&runtime::AgenticProgramProjection>,
        root_execution_id: &str,
    ) -> LiveAcceptanceResult {
        let result = match self {
            Self::MemoryRecall => LiveAcceptanceResult {
                passed: !response.trim().is_empty(),
                quality: None,
                checks: vec![
                    json!({"name":"durable_response", "passed":!response.trim().is_empty()}),
                ],
            },
            Self::U5(_) => LiveAcceptanceResult {
                passed: false,
                quality: None,
                checks: vec![json!({"name":"u5_requires_composite_driver", "passed":false})],
            },
            Self::V2DirectNumber => LiveAcceptanceResult {
                passed: v2_direct_answer(response),
                quality: None,
                checks: vec![
                    json!({"name":"v2_exact_56_no_contradiction", "passed":v2_direct_answer(response)}),
                ],
            },
            Self::V2WorkspaceVersion => LiveAcceptanceResult {
                passed: !response.trim().is_empty(),
                quality: None,
                checks: vec![
                    json!({"name":"durable_response", "passed":!response.trim().is_empty()}),
                ],
            },
            Self::Contains(expected) => LiveAcceptanceResult {
                passed: response.contains(expected),
                quality: None,
                checks: vec![
                    json!({"name": "response_contains", "expected": expected, "passed": response.contains(expected)}),
                    json!({"name": "durable_response", "passed": !response.trim().is_empty()}),
                ],
            },
            Self::RequiresToolEvidence {
                tool_name,
                target_path,
            } => {
                let tool_evidence = if tool_name == "read_file" {
                    durable_read_receipt_paths(timeline)
                        .iter()
                        .any(|path| path == target_path)
                } else {
                    has_successful_runtime_tool_completion(timeline, tool_name, target_path)
                };
                LiveAcceptanceResult {
                    passed: !response.trim().is_empty() && tool_evidence,
                    quality: None,
                    checks: vec![
                        json!({"name": "durable_response", "passed": !response.trim().is_empty()}),
                        json!({"name": "tool_evidence", "passed": tool_evidence}),
                    ],
                }
            }
            Self::Facet {
                facet_id,
                capability,
                required_read_paths,
                answer_contains,
                keep_unresolved_ok,
            } => {
                let read_paths = durable_read_receipt_paths(timeline);
                let outcome = crate::facet_gate::FacetOutcome {
                    read_paths,
                    answer: response.to_string(),
                    marked_unresolved: response_marks_unresolved(response),
                };
                let verdict = crate::facet_gate::evaluate_facet(
                    &crate::facet_gate::FacetAcceptance {
                        facet_id: facet_id.to_string(),
                        capability: capability.to_string(),
                        required_read_paths: required_read_paths
                            .iter()
                            .map(|path| (*path).to_string())
                            .collect(),
                        answer_contains: answer_contains
                            .iter()
                            .map(|needle| (*needle).to_string())
                            .collect(),
                        keep_unresolved_ok,
                    },
                    &outcome,
                );
                LiveAcceptanceResult {
                    passed: verdict.passed,
                    quality: None,
                    checks: std::iter::once(json!({
                        "name": "durable_response", "passed": !response.trim().is_empty(),
                    }))
                    .chain(verdict.requirements.iter().map(|requirement| {
                        json!({
                            "name": requirement.requirement,
                            "passed": requirement.passed,
                            "observed": requirement.observed,
                        })
                    }))
                    .collect(),
                }
            }
            Self::ArchitectureQuality {
                minimum_teams,
                minimum_claimed_cross_team_edges,
                evidence_profile,
            } => {
                let team_health = agentic_program
                    .map(projected_team_health)
                    .unwrap_or_default();
                let accepted_cross_team_dependencies = agentic_program
                    .map(accepted_cross_team_dependency_count)
                    .unwrap_or_default();
                let evidence_integrity = agentic_program
                    .map(agentic_evidence_integrity)
                    .unwrap_or_default();
                let evidence_satisfied = minimum_teams == 0 || evidence_integrity.passed();
                let program_verified = minimum_teams == 0
                    || agentic_program.is_some_and(|program| {
                        program.status == runtime::AgenticProgramStatus::Verified
                            && program.root_execution_id.as_deref() == Some(root_execution_id)
                            && program.objective_verdict.is_some()
                            && program.unresolved.is_empty()
                    });
                let quality = architecture_quality(timeline, projections, agentic_program);
                let team_projection = team_health.satisfies(minimum_teams);
                let edges_satisfied =
                    accepted_cross_team_dependencies >= minimum_claimed_cross_team_edges;
                let parallel_overlaps = physical_parallel_overlap_count(projections);
                let parallel_satisfied = minimum_teams <= 1 || parallel_overlaps > 0;
                let physical_terminal = no_active_agent_waits(projections);
                let physical_failed_agents = physical_failed_agent_activity_count(projections);
                let physical_success = physical_failed_agents == 0;
                let (synthesis_present, unsynthesized_tasks) =
                    synthesized_final_artifact_findings(agentic_program);
                let presentation_checks = match evidence_profile {
                    ArchitectureEvidenceProfile::LargeScaleIndependentReview => {
                        large_scale_presentation_checks(response)
                    }
                    ArchitectureEvidenceProfile::GroupTheoryFinalSynthesis => {
                        group_theory_presentation_checks(response)
                    }
                    ArchitectureEvidenceProfile::Basic
                    | ArchitectureEvidenceProfile::OneTeamThreeSources => Vec::new(),
                };
                let presentation_satisfied = presentation_checks
                    .iter()
                    .all(|check| check["passed"].as_bool() == Some(true));
                let complete_source_paths =
                    if evidence_profile == ArchitectureEvidenceProfile::OneTeamThreeSources {
                        crate::facet_gate::collect_read_paths(&timeline["read_evidence"])
                            .into_iter()
                            .collect()
                    } else {
                        complete_exact_source_receipt_paths(timeline, projections)
                    };
                let required_complete_source_paths: &[&str] = match evidence_profile {
                    ArchitectureEvidenceProfile::OneTeamThreeSources => &ONE_TEAM_SOURCE_PATHS,
                    ArchitectureEvidenceProfile::LargeScaleIndependentReview => {
                        &LARGE_SCALE_SOURCE_PATHS
                    }
                    ArchitectureEvidenceProfile::Basic
                    | ArchitectureEvidenceProfile::GroupTheoryFinalSynthesis => &[],
                };
                let missing_complete_source_paths = required_complete_source_paths
                    .iter()
                    .filter(|path| !complete_source_paths.contains(**path))
                    .copied()
                    .collect::<Vec<_>>();
                let complete_source_coverage = missing_complete_source_paths.is_empty();
                let independently_reviewed_source_paths =
                    independently_reviewed_complete_source_receipt_paths(timeline, projections);
                let required_independent_source_paths: &[&str] = match evidence_profile {
                    ArchitectureEvidenceProfile::OneTeamThreeSources => &[],
                    ArchitectureEvidenceProfile::LargeScaleIndependentReview => {
                        &LARGE_SCALE_SOURCE_PATHS
                    }
                    ArchitectureEvidenceProfile::Basic
                    | ArchitectureEvidenceProfile::GroupTheoryFinalSynthesis => &[],
                };
                let missing_independently_reviewed_source_paths = required_independent_source_paths
                    .iter()
                    .filter(|path| !independently_reviewed_source_paths.contains(**path))
                    .copied()
                    .collect::<Vec<_>>();
                let independent_source_review =
                    missing_independently_reviewed_source_paths.is_empty();
                let terminal_team_ids = agentic_program
                    .map(terminal_semantic_team_ids)
                    .unwrap_or_default();
                let terminal_team_source_paths =
                    complete_exact_source_receipt_paths_for_semantic_teams(
                        timeline,
                        projections,
                        &terminal_team_ids,
                    );
                let missing_terminal_team_source_paths =
                    if evidence_profile == ArchitectureEvidenceProfile::GroupTheoryFinalSynthesis {
                        GROUP_THEORY_SOURCE_PATHS
                            .iter()
                            .filter(|path| !terminal_team_source_paths.contains(**path))
                            .copied()
                            .collect::<Vec<_>>()
                    } else {
                        Vec::new()
                    };
                let terminal_team_source_review = evidence_profile
                    != ArchitectureEvidenceProfile::GroupTheoryFinalSynthesis
                    || (terminal_team_ids.len() == 1
                        && missing_terminal_team_source_paths.is_empty());
                let mut checks = vec![
                    json!({"name": "durable_response", "passed": !response.trim().is_empty()}),
                    json!({"name": "architecture_quality", "passed": quality.score >= quality.required, "score": quality.score, "required": quality.required, "criteria": quality.criteria}),
                    json!({"name": "agentic_program_verified", "passed": program_verified}),
                    json!({"name": "synthesized_final_artifact_present", "passed": synthesis_present, "unsynthesized_tasks": unsynthesized_tasks}),
                    json!({"name": "accepted_agent_first_teams", "required": minimum_teams, "passed": team_projection, "engaged_agents": team_health.agent_count, "accepted_agents": team_health.completed_agents, "failed_agents": team_health.failed_agents, "teams": team_health.team_count, "accepted_teams": team_health.completed_teams, "failed_teams": team_health.failed_teams}),
                    json!({"name": "durable_task_artifact_evidence", "required": minimum_teams > 0, "accepted_tasks": evidence_integrity.accepted_tasks, "missing_claimants": evidence_integrity.missing_claimants, "missing_independent_reviews": evidence_integrity.missing_independent_reviews, "missing_artifacts": evidence_integrity.missing_artifacts, "missing_evidence": evidence_integrity.missing_evidence, "dangling_artifact_refs": evidence_integrity.dangling_artifact_refs, "passed": evidence_satisfied}),
                    json!({"name": "accepted_cross_team_dependencies", "required": minimum_claimed_cross_team_edges, "observed": accepted_cross_team_dependencies, "passed": edges_satisfied}),
                    json!({"name": "physical_agent_concurrency", "required_overlaps": usize::from(minimum_teams > 1), "observed_overlaps": parallel_overlaps, "passed": parallel_satisfied}),
                    json!({"name": "physical_agent_waits_resolved", "passed": physical_terminal, "unresolved_agent_activities": unresolved_agent_activities(&projections)}),
                    json!({"name": "physical_agent_graphs_succeeded", "failed_activities": physical_failed_agents, "passed": physical_success}),
                    json!({"name": "runtime_attested_complete_source_coverage", "required": required_complete_source_paths.len(), "observed": complete_source_paths.len(), "missing": missing_complete_source_paths, "passed": complete_source_coverage}),
                    json!({"name": "runtime_attested_independent_source_review", "required": required_independent_source_paths.len(), "observed": independently_reviewed_source_paths.len(), "missing": missing_independently_reviewed_source_paths, "receipt_rule": "distinct exact-content receipts from two different Agent identities", "passed": independent_source_review}),
                    json!({"name": "runtime_attested_terminal_team_source_review", "required": if evidence_profile == ArchitectureEvidenceProfile::GroupTheoryFinalSynthesis { GROUP_THEORY_SOURCE_PATHS.len() } else { 0 }, "observed": terminal_team_source_paths.len(), "terminal_semantic_team_ids": terminal_team_ids, "missing": missing_terminal_team_source_paths, "receipt_rule": "exact-content read receipt must belong to the unique sink Team Agent identity", "passed": terminal_team_source_review}),
                ];
                checks.extend(presentation_checks);
                LiveAcceptanceResult {
                    passed: !response.trim().is_empty()
                        && quality.score >= quality.required
                        && team_projection
                        && program_verified
                        // The operator asked for a final artifact that
                        // synthesizes the Tasks' findings. Nothing checked it,
                        // so a run that delivered three per-Task reports and no
                        // synthesis passed on a non-empty answer alone.
                        && synthesis_present
                        && evidence_satisfied
                        && edges_satisfied
                        && parallel_satisfied
                        && physical_terminal
                        && physical_success
                        && complete_source_coverage
                        && independent_source_review
                        && terminal_team_source_review
                        && presentation_satisfied,
                    quality: Some(quality.clone()),
                    checks,
                }
            }
            Self::AutonomousCollaboration {
                minimum_teams,
                minimum_agents,
                minimum_tasks,
                minimum_reviews,
                minimum_cross_team_edges,
                minimum_topics,
                output_path,
            } => {
                let Some(program) = agentic_program else {
                    return LiveAcceptanceResult {
                        passed: false,
                        quality: None,
                        checks: vec![json!({"name": "agentic_program_present", "passed": false})],
                    };
                };
                let health = projected_team_health(program);
                let evidence = agentic_evidence_integrity(program);
                let accepted_tasks = active_agentic_tasks(program)
                    .filter(|task| task.status == runtime::AgenticTaskStatus::Accepted)
                    .count();
                let review_count = active_agentic_tasks(program)
                    .filter(|task| task.reviewed_by.is_some())
                    .count();
                let topic_entries = program.topics.values().map(Vec::len).sum::<usize>();
                let cross_team_edges = accepted_cross_team_dependency_count(program);
                let overlaps = physical_parallel_overlap_count(projections);
                let physical_failed_agents = physical_failed_agent_activity_count(projections);
                let physical_success = physical_failed_agents == 0;
                let program_verified = program.status == runtime::AgenticProgramStatus::Verified
                    && program.root_execution_id.as_deref() == Some(root_execution_id)
                    && program.objective_verdict.is_some()
                    && program.unresolved.is_empty();
                let teams_satisfied = health.team_count >= minimum_teams
                    && health.completed_teams == health.team_count
                    && health.failed_teams == 0;
                let agents_satisfied = health.agent_count >= minimum_agents
                    && health.completed_agents == health.agent_count
                    && health.failed_agents == 0;
                let tasks_satisfied = accepted_tasks >= minimum_tasks;
                let reviews_satisfied = review_count >= minimum_reviews;
                let topics_satisfied = topic_entries >= minimum_topics;
                let edges_satisfied = cross_team_edges >= minimum_cross_team_edges;
                let final_artifact = program
                    .final_artifact_ref
                    .as_ref()
                    .and_then(|reference| program.artifacts.get(reference));
                let final_artifact_satisfied = final_artifact.is_some_and(|artifact| {
                    !artifact.content_ref.trim().is_empty()
                        && active_agentic_tasks(program).any(|task| {
                            task.status == runtime::AgenticTaskStatus::Accepted
                                && task.artifact_refs.contains(&artifact.artifact_ref)
                        })
                        && (output_path.is_empty()
                            || artifact.title.contains(output_path)
                            || artifact.content_ref.contains(output_path))
                });
                LiveAcceptanceResult {
                    passed: !response.trim().is_empty()
                        && program_verified
                        && teams_satisfied
                        && agents_satisfied
                        && tasks_satisfied
                        && reviews_satisfied
                        && topics_satisfied
                        && evidence.passed()
                        && edges_satisfied
                        && overlaps > 0
                        && no_active_agent_waits(projections)
                        && physical_success
                        && final_artifact_satisfied,
                    quality: None,
                    checks: vec![
                        json!({"name": "durable_response", "passed": !response.trim().is_empty()}),
                        json!({"name": "agentic_program_verified", "passed": program_verified}),
                        json!({"name": "accepted_autonomous_teams", "required": minimum_teams, "observed": health.team_count, "accepted": health.completed_teams, "failed": health.failed_teams, "passed": teams_satisfied}),
                        json!({"name": "engaged_autonomous_agents", "required": minimum_agents, "observed": health.agent_count, "accepted": health.completed_agents, "failed": health.failed_agents, "passed": agents_satisfied}),
                        json!({"name": "accepted_agent_tasks", "required": minimum_tasks, "observed": accepted_tasks, "passed": tasks_satisfied}),
                        json!({"name": "independent_task_reviews", "required": minimum_reviews, "observed": review_count, "passed": reviews_satisfied}),
                        json!({"name": "durable_topic_observations", "required": minimum_topics, "observed": topic_entries, "passed": topics_satisfied}),
                        json!({"name": "durable_task_artifact_evidence", "accepted_tasks": evidence.accepted_tasks, "missing_claimants": evidence.missing_claimants, "missing_independent_reviews": evidence.missing_independent_reviews, "missing_artifacts": evidence.missing_artifacts, "missing_evidence": evidence.missing_evidence, "dangling_artifact_refs": evidence.dangling_artifact_refs, "passed": evidence.passed()}),
                        json!({"name": "accepted_cross_team_dependencies", "required": minimum_cross_team_edges, "observed": cross_team_edges, "passed": edges_satisfied}),
                        json!({"name": "physical_agent_concurrency", "required_overlaps": 1, "observed_overlaps": overlaps, "passed": overlaps > 0}),
                        json!({"name": "physical_agent_waits_resolved", "passed": no_active_agent_waits(projections), "unresolved_agent_activities": unresolved_agent_activities(projections)}),
                        json!({"name": "physical_agent_graphs_succeeded", "failed_activities": physical_failed_agents, "passed": physical_success}),
                        json!({"name": "durable_final_artifact", "expected_path": output_path, "final_artifact_ref": program.final_artifact_ref, "passed": final_artifact_satisfied}),
                    ],
                }
            }
        };
        finalize_live_acceptance(result, timeline, root_execution_id)
    }
}

// The three-piece entry summarizes other checks; it is not an additional gate.
fn numeric_acceptance_checks_pass(checks: &[Value]) -> bool {
    !checks.is_empty()
        && checks.iter().all(|check| {
            check["passed"] == true
                || (check["passed"] == false
                    && check["name"] == "terminal_three_piece_complete"
                    && check["missing"] == json!(["goal_verified"])
                    && check["pieces"]["goal_verified"] == false
                    && check["pieces"]["business_outcome"] == true
                    && check["pieces"]["user_visible_delivery"] == true)
        })
}

fn finalize_live_acceptance(
    mut result: LiveAcceptanceResult,
    timeline: &Value,
    root_execution_id: &str,
) -> LiveAcceptanceResult {
    let outcome = root_business_outcome(timeline, root_execution_id);
    // Execution closure, durable user delivery, and business success are three
    // independent facts. Keeping them separate makes a terminal-but-partial
    // execution distinguishable from a missing answer or a satisfied Goal.
    let durable = result
        .checks
        .iter()
        .find(|c| c["name"] == "durable_response")
        .and_then(|c| c["passed"].as_bool())
        .unwrap_or(false);
    if !result
        .checks
        .iter()
        .any(|check| check["name"] == "durable_response")
    {
        result.checks.push(json!({
            "name": "durable_response",
            "passed": false,
            "evidence": {"reason": "acceptance did not provide persisted response evidence"},
        }));
    }
    let execution_terminal = !timeline_terminal_aborted(timeline) && outcome.event_status.is_some();
    result.checks.push(json!({"name": "run_reached_terminal_state", "passed": execution_terminal, "evidence": {"root_outcome_status": outcome.event_status}}));
    result.checks.push(json!({
        "name": "root_business_outcome_succeeded",
        "execution_graph_ref": root_execution_id,
        "observed_event_status": outcome.event_status,
        "observed_terminal_class": outcome.terminal_class,
        "passed": outcome.passed,
    }));
    result.passed &= durable && execution_terminal && outcome.passed;
    // A terminal run is three independent facts, and a report that shows only
    // the aggregate forces a reader to work out which one is missing. Name
    // them. This is a record, not a second gate: the three checks above already
    // decide `passed`, and folding them in again would count one condition
    // twice.
    let goal_verified = result
        .checks
        .iter()
        .find(|c| c["name"] == "agentic_program_verified")
        .and_then(|c| c["passed"].as_bool())
        .unwrap_or(false);
    let mut missing = Vec::new();
    if !goal_verified {
        missing.push("goal_verified");
    }
    if !durable {
        missing.push("user_visible_delivery");
    }
    if !outcome.passed {
        missing.push("business_outcome");
    }
    result.checks.push(json!({
        "name": "terminal_three_piece_complete",
        "passed": missing.is_empty(),
        "pieces": {
            "goal_verified": goal_verified,
            "user_visible_delivery": durable,
            "business_outcome": outcome.passed,
        },
        "missing": missing,
    }));
    result
}

/// Read the root Program projection, allowing for the lag between a terminal
/// execution and its projection becoming visible.
///
/// The Program is written by a different stream than the one the scenario loop
/// just finished reading, so a completed run can be observed before its
/// projection is. Retrying turns "we could not read it" back into a read instead
/// of letting it masquerade as "the Objective was not verified" - which is the
/// difference between a failed scenario and a confusing one. A hard error is a
/// real fault rather than a timing gap, so it is returned on the first attempt
/// and never retried.
fn extract_root_program_with_retry<E, F>(
    mut extract: F,
) -> Result<Option<runtime::AgenticProgramProjection>, E>
where
    F: FnMut() -> Result<Option<runtime::AgenticProgramProjection>, E>,
{
    let mut attempt = 0_u32;
    loop {
        match extract() {
            Ok(Some(program)) => return Ok(Some(program)),
            Ok(None) if attempt < PROGRAM_EXTRACTION_RETRIES => {
                attempt += 1;
                std::thread::sleep(std::time::Duration::from_secs(1 << (attempt - 1)));
            }
            other => return other,
        }
    }
}

fn group_theory_presentation_checks(response: &str) -> Vec<Value> {
    let required_stages = ["研究", "调研", "分析", "处理", "模拟"];
    let paths_present = GROUP_THEORY_SOURCE_PATHS
        .iter()
        .all(|path| response.contains(path));
    let stages_present = required_stages.iter().all(|stage| response.contains(stage));
    // A read-only research scenario performs no execution. It must say so rather
    // than presenting a "simulation" as if it had actually run.
    let unexecuted_simulation_declared = ["未执行的模拟", "未执行模拟", "unexecuted simulation"]
        .iter()
        .any(|marker| response.contains(marker));
    vec![
        json!({"name": "presentation_contains_c4", "passed": response.contains("C4")}),
        json!({"name": "presentation_lists_all_required_source_paths", "required": GROUP_THEORY_SOURCE_PATHS.len(), "passed": paths_present}),
        json!({"name": "presentation_covers_research_pipeline", "required": required_stages, "passed": stages_present}),
        json!({"name": "presentation_declares_unexecuted_simulation", "passed": unexecuted_simulation_declared}),
    ]
}

fn large_scale_presentation_checks(response: &str) -> Vec<Value> {
    let trimmed = response.trim();
    let normalized = trimmed.to_ascii_lowercase();
    let source_paths = trimmed
        .split_whitespace()
        .map(|token| {
            token.trim_matches(|character: char| {
                !character.is_alphanumeric() && !matches!(character, '/' | '_' | '-' | '.')
            })
        })
        .filter(|token| token.starts_with("crates/") && token.contains(".rs"))
        .collect::<std::collections::BTreeSet<_>>();
    let transport_clean = [
        "[truncated]",
        "# Verified Team evidence bundle",
        "Runtime delivery facts:",
        "cowd.runtime.collaboration_evidence.v1",
        "team-graph:runtime-team:",
    ]
    .iter()
    .all(|marker| !trimmed.contains(marker));
    let complete_ending = trimmed
        .chars()
        .last()
        .is_some_and(|character| !character.is_alphanumeric())
        && trimmed.matches("```").count() % 2 == 0;
    let source_coverage_contradicted = [
        "源码完整覆盖维度：未通过",
        "源码完整覆盖维度:未通过",
        "不能将本次任务判定为完全通过",
        "整体任务不能判定为完全通过",
        "本次任务不能判定为完全通过",
        "仅有 4 个文件完成",
        "只有 4 个文件完成",
        "only 4 files were complete",
        "reviewer 未看到本地文件",
        "reviewer 没有看到本地文件",
        "reviewer 未独立重读",
        "reviewer 没有独立重读",
        "结构/收据级而非逐行语义级",
        "结构化收据级而非逐行语义级",
        "仅在收据层级确认",
        "只在收据层级确认",
        "收据支持、内容未",
        "内容级复核未完成",
        "内容级复核尚未完成",
        "内容级复核列入未解决",
        "正文未保留",
        "host.rs 内容未",
        "reviewer did not independently read",
        "reviewer did not see the local file",
        "content-level review was not completed",
        "content omitted",
        "body omitted",
    ]
    .iter()
    .any(|marker| normalized.contains(&marker.to_ascii_lowercase()));
    let source_coverage_declared =
        !source_coverage_contradicted && normalized.contains("12/12 目标源码已完整读取到 eof");
    let independent_source_review_declared = !source_coverage_contradicted
        && normalized.contains("12/12 目标源码已由两个不同 agent 身份独立完整读取到 eof");
    let required_concepts = [
        ("verified_facts", &["已验证事实", "verified facts"][..]),
        (
            "source_inference",
            &["源码推断", "source-grounded inference"][..],
        ),
        (
            "unexecuted_simulation",
            &["未执行的模拟", "未执行模拟", "unexecuted simulation"][..],
        ),
        ("concurrency_waves", &["并发波次", "concurrency wave"][..]),
        ("bottlenecks", &["关键瓶颈", "bottleneck"][..]),
        ("failure_modes", &["失效模式", "failure mode"][..]),
        ("capacity_boundaries", &["容量边界", "capacity bound"][..]),
    ];
    let mut checks = vec![
        json!({"name": "presentation_transport_clean", "passed": transport_clean}),
        json!({"name": "presentation_complete_ending", "passed": complete_ending}),
        json!({"name": "presentation_source_paths", "required": 6, "observed": source_paths.len(), "passed": source_paths.len() >= 6}),
        json!({"name": "presentation_complete_source_coverage", "passed": source_coverage_declared}),
        json!({"name": "presentation_independent_source_review", "passed": independent_source_review_declared}),
    ];
    checks.extend(required_concepts.into_iter().map(|(name, markers)| {
        let passed = markers
            .iter()
            .any(|marker| normalized.contains(&marker.to_ascii_lowercase()));
        json!({"name": format!("presentation_{name}"), "passed": passed})
    }));
    checks.push(json!({
        "name": "presentation_scale_recommendation",
        "passed": has_scale_recommendation(trimmed),
    }));
    checks
}

fn has_scale_recommendation(response: &str) -> bool {
    const SCALE_SUBJECTS: &[&str] = &[
        "扩大规模",
        "扩大协作规模",
        "更大规模",
        "扩容",
        "横向扩展",
        "增加 team",
        "增加 agent",
        "scale recommendation",
        "scale up",
        "scale-up",
        "scale out",
        "scale-out",
        "scalability",
        "expand collaboration",
    ];
    const SCALE_DECISIONS: &[&str] = &[
        "建议扩容",
        "建议扩大",
        "建议增加",
        "建议继续",
        "不建议",
        "适合",
        "不适合",
        "可继续",
        "可以继续",
        "暂不",
        "应先",
        "需先",
        "需要先",
        "必须先",
        "前提",
        "recommend scaling",
        "recommend scale",
        "recommend expanding",
        "do not recommend",
        "should",
        "must",
        "suitable",
        "unsuitable",
        "can continue",
        "prerequisite",
        "not ready",
    ];

    let normalized_newlines = response.replace("\r\n", "\n").replace('\r', "\n");
    let mut section_has_scale_subject = false;
    for block in normalized_newlines
        .split("\n\n")
        .map(str::trim)
        .filter(|block| !block.is_empty())
    {
        let mut body = Vec::new();
        for line in block.lines() {
            let trimmed = line.trim_start();
            if trimmed.starts_with('#') {
                let heading = trimmed.to_ascii_lowercase();
                section_has_scale_subject =
                    SCALE_SUBJECTS.iter().any(|marker| heading.contains(marker));
            } else {
                body.push(line);
            }
        }
        let body = body.join(" ").to_ascii_lowercase();
        if body.is_empty() {
            continue;
        }
        let has_subject =
            section_has_scale_subject || SCALE_SUBJECTS.iter().any(|marker| body.contains(marker));
        let has_decision = SCALE_DECISIONS.iter().any(|marker| body.contains(marker));
        if has_subject && has_decision {
            return true;
        }
    }
    false
}

fn complete_exact_source_receipt_paths(
    timeline: &Value,
    projections: &[Value],
) -> BTreeSet<String> {
    let mut paths = BTreeSet::new();
    collect_complete_exact_source_receipt_paths(timeline, &mut paths);
    for projection in projections {
        collect_complete_exact_source_receipt_paths(projection, &mut paths);
    }
    paths
}

fn independently_reviewed_complete_source_receipt_paths(
    timeline: &Value,
    projections: &[Value],
) -> BTreeSet<String> {
    let mut receipt_agents = BTreeMap::<String, BTreeSet<String>>::new();
    collect_complete_exact_source_receipt_agents(timeline, &mut receipt_agents);
    for projection in projections {
        collect_complete_exact_source_receipt_agents(projection, &mut receipt_agents);
    }
    receipt_agents
        .into_iter()
        .filter_map(|(path, agents)| (agents.len() >= 2).then_some(path))
        .collect()
}

/// Resolve terminal semantic Teams from the Runtime-owned Program topology,
/// never from model-chosen labels such as "final", "review", or "Team D".
/// A terminal Team is a required instance with incoming claimed edges and no
/// outgoing edge. The group-theory gate additionally requires this set to
/// contain exactly one sink.
fn terminal_semantic_team_ids(program: &runtime::AgenticProgramProjection) -> BTreeSet<String> {
    let mut predecessor_teams = BTreeSet::new();
    let mut consumer_teams = BTreeSet::new();
    for task in active_agentic_tasks(program) {
        for dependency_id in &task.depends_on {
            let Some(dependency) = program.tasks.get(dependency_id) else {
                continue;
            };
            if dependency.team_id != task.team_id {
                predecessor_teams.insert(dependency.team_id.clone());
                consumer_teams.insert(task.team_id.clone());
            }
        }
    }
    consumer_teams
        .difference(&predecessor_teams)
        .cloned()
        .collect()
}

fn complete_exact_source_receipt_paths_for_semantic_teams(
    timeline: &Value,
    projections: &[Value],
    semantic_team_ids: &BTreeSet<String>,
) -> BTreeSet<String> {
    let mut receipt_agents = BTreeMap::<String, BTreeSet<String>>::new();
    collect_complete_exact_source_receipt_agents(timeline, &mut receipt_agents);
    for projection in projections {
        collect_complete_exact_source_receipt_agents(projection, &mut receipt_agents);
    }
    receipt_agents
        .into_iter()
        .filter_map(|(path, agents)| {
            agents
                .iter()
                .any(|identity| {
                    semantic_team_ids
                        .iter()
                        .any(|team_id| receipt_identity_belongs_to_semantic_team(identity, team_id))
                })
                .then_some(path)
        })
        .collect()
}

fn receipt_identity_belongs_to_semantic_team(identity: &str, semantic_team_id: &str) -> bool {
    identity
        .split(':')
        .any(|component| component == semantic_team_id)
}

fn collect_complete_exact_source_receipt_agents(
    value: &Value,
    receipt_agents: &mut BTreeMap<String, BTreeSet<String>>,
) {
    match value {
        Value::Array(values) => {
            for value in values {
                collect_complete_exact_source_receipt_agents(value, receipt_agents);
            }
        }
        Value::Object(values) => {
            // Only the Agent terminal's Runtime-owned observed acceptance is
            // semantic model-observation evidence. Raw ToolHost receipts also
            // appear elsewhere in the timeline, but prove acquisition only.
            if let Some(observed) = values
                .get("observed_acceptance")
                .and_then(|acceptance| acceptance.get("observed_evidence"))
            {
                collect_exact_source_evidence_agents(observed, receipt_agents);
            }
            for (key, value) in values {
                if key != "observed_acceptance" {
                    collect_complete_exact_source_receipt_agents(value, receipt_agents);
                }
            }
        }
        _ => {}
    }
}

fn collect_exact_source_evidence_agents(
    value: &Value,
    receipt_agents: &mut BTreeMap<String, BTreeSet<String>>,
) {
    match value {
        Value::Array(values) => {
            for value in values {
                collect_exact_source_evidence_agents(value, receipt_agents);
            }
        }
        Value::Object(values) => {
            let sequence = values
                .get("observed_at_sequence")
                .and_then(Value::as_u64)
                .unwrap_or_default();
            let scope = values.get("target").and_then(|target| target.get("scope"));
            let exact_read = sequence > 0
                && values.get("tool_name").and_then(Value::as_str) == Some("read_file")
                && scope
                    .and_then(|scope| scope.get("access_mode"))
                    .and_then(Value::as_str)
                    == Some("read")
                && scope
                    .and_then(|scope| scope.get("coverage"))
                    .and_then(Value::as_str)
                    == Some("exact_content");
            if exact_read {
                let path = scope
                    .and_then(|scope| scope.get("path"))
                    .and_then(|path| path.get("workspace_relative_path"))
                    .and_then(Value::as_str);
                let digest = scope
                    .and_then(|scope| scope.get("path"))
                    .and_then(|path| path.get("observed_revision_or_digest"))
                    .and_then(Value::as_str);
                let receipt_id = values
                    .get("evidence_ref")
                    .and_then(|reference| reference.get("evidence_ref"))
                    .and_then(|reference| reference.get("id"))
                    .and_then(Value::as_str);
                if let (Some(path), Some(digest), Some(agent_identity)) =
                    (path, digest, receipt_id.and_then(receipt_agent_identity))
                {
                    if digest.len() == 64 && digest.bytes().all(|byte| byte.is_ascii_hexdigit()) {
                        receipt_agents
                            .entry(path.to_string())
                            .or_default()
                            .insert(agent_identity.to_string());
                    }
                }
            }
            for value in values.values() {
                collect_exact_source_evidence_agents(value, receipt_agents);
            }
        }
        Value::Null | Value::Bool(_) | Value::Number(_) | Value::String(_) => {}
    }
}

fn receipt_agent_identity(receipt_id: &str) -> Option<&str> {
    let (execution_prefix, _) = receipt_id.rsplit_once(":read_file:")?;
    let mut components = execution_prefix.rsplitn(4, ':');
    let sequence = components.next()?;
    let attempt = components.next()?;
    let slot = components.next()?;
    let identity = components.next()?;
    sequence.parse::<u64>().ok()?;
    attempt.parse::<u64>().ok()?;
    slot.parse::<u64>().ok()?;
    (!identity.trim().is_empty()).then_some(identity)
}

fn collect_complete_exact_source_receipt_paths(value: &Value, paths: &mut BTreeSet<String>) {
    match value {
        Value::Array(values) => {
            for value in values {
                collect_complete_exact_source_receipt_paths(value, paths);
            }
        }
        Value::Object(values) => {
            if let Some(observed) = values
                .get("observed_acceptance")
                .and_then(|acceptance| acceptance.get("observed_evidence"))
            {
                collect_exact_source_evidence_paths(observed, paths);
            }
            for (key, value) in values {
                if key != "observed_acceptance" {
                    collect_complete_exact_source_receipt_paths(value, paths);
                }
            }
        }
        Value::Null | Value::Bool(_) | Value::Number(_) | Value::String(_) => {}
    }
}

fn collect_exact_source_evidence_paths(value: &Value, paths: &mut BTreeSet<String>) {
    match value {
        Value::Array(values) => {
            for value in values {
                collect_exact_source_evidence_paths(value, paths);
            }
        }
        Value::Object(values) => {
            let sequence = values
                .get("observed_at_sequence")
                .and_then(Value::as_u64)
                .unwrap_or_default();
            let tool_name = values.get("tool_name").and_then(Value::as_str);
            let scope = values.get("target").and_then(|target| target.get("scope"));
            let exact_read = sequence > 0
                && tool_name == Some("read_file")
                && scope
                    .and_then(|scope| scope.get("access_mode"))
                    .and_then(Value::as_str)
                    == Some("read")
                && scope
                    .and_then(|scope| scope.get("coverage"))
                    .and_then(Value::as_str)
                    == Some("exact_content");
            if exact_read {
                let path = scope
                    .and_then(|scope| scope.get("path"))
                    .and_then(|path| path.get("workspace_relative_path"))
                    .and_then(Value::as_str);
                let digest = scope
                    .and_then(|scope| scope.get("path"))
                    .and_then(|path| path.get("observed_revision_or_digest"))
                    .and_then(Value::as_str);
                if let (Some(path), Some(digest)) = (path, digest) {
                    if digest.len() == 64 && digest.bytes().all(|byte| byte.is_ascii_hexdigit()) {
                        paths.insert(path.to_string());
                    }
                }
            }
            for value in values.values() {
                collect_exact_source_evidence_paths(value, paths);
            }
        }
        Value::Null | Value::Bool(_) | Value::Number(_) | Value::String(_) => {}
    }
}

struct LiveAcceptanceResult {
    passed: bool,
    checks: Vec<Value>,
    quality: Option<ArchitectureQuality>,
}

impl LiveAcceptanceResult {
    fn to_value(&self) -> Value {
        json!({"passed": self.passed, "checks": self.checks, "quality": self.quality})
    }
}

#[derive(Clone, serde::Serialize)]
struct ArchitectureQuality {
    score: u64,
    required: u64,
    criteria: Vec<Value>,
}

/// Judge the architecture scenario from Runtime-owned evidence, never from
/// incidental words in a model's prose.  A model may accurately complete the
/// work in Chinese, another language, or a compact summary; requiring it to
/// spell words such as "canonical" made the evaluator reject real successful
/// runs for a presentation choice rather than a system defect.
fn architecture_quality(
    timeline: &Value,
    projections: &[Value],
    agentic_program: Option<&runtime::AgenticProgramProjection>,
) -> ArchitectureQuality {
    let checked_source_receipts = checked_source_receipt_count(timeline, projections);
    let canonical_program_projection = agentic_program
        .is_some_and(|program| !program.program_id.is_empty() && program.revision > 0)
        || projections.iter().any(|projection| {
            projection
                .get("execution_id")
                .and_then(Value::as_str)
                .is_some_and(|execution_id| !execution_id.trim().is_empty())
        });
    let durable_projection_lineage = projections.iter().any(|projection| {
        projection
            .get("revision")
            .and_then(Value::as_u64)
            .is_some_and(|revision| revision > 0)
            || projection
                .get("runtime_commit_cursor")
                .and_then(Value::as_u64)
                .is_some_and(|cursor| cursor > 0)
    });
    let criteria = [
        ("canonical_program_projection", canonical_program_projection),
        ("durable_projection_lineage", durable_projection_lineage),
        ("checked_source_receipts", checked_source_receipts >= 2),
    ]
    .into_iter()
    .map(|(name, passed)| json!({"name": name, "passed": passed}))
    .collect::<Vec<_>>();
    let score = criteria
        .iter()
        .filter(|criterion| criterion["passed"].as_bool() == Some(true))
        .count() as u64;
    ArchitectureQuality {
        score,
        required: 3,
        criteria,
    }
}

fn active_agentic_tasks(
    program: &runtime::AgenticProgramProjection,
) -> impl Iterator<Item = &runtime::AgenticTaskProjection> {
    program
        .tasks
        .values()
        .filter(|task| !task.status.is_retired())
}

#[derive(Default)]
struct AgenticEvidenceIntegrity {
    accepted_tasks: usize,
    missing_claimants: usize,
    missing_independent_reviews: usize,
    missing_artifacts: usize,
    missing_evidence: usize,
    dangling_artifact_refs: usize,
}

impl AgenticEvidenceIntegrity {
    fn passed(&self) -> bool {
        self.accepted_tasks > 0
            && self.missing_claimants == 0
            && self.missing_independent_reviews == 0
            && self.missing_artifacts == 0
            && self.missing_evidence == 0
            && self.dangling_artifact_refs == 0
    }
}

fn agentic_evidence_integrity(
    program: &runtime::AgenticProgramProjection,
) -> AgenticEvidenceIntegrity {
    let mut integrity = AgenticEvidenceIntegrity::default();
    for task in active_agentic_tasks(program)
        .filter(|task| task.status == runtime::AgenticTaskStatus::Accepted)
    {
        integrity.accepted_tasks = integrity.accepted_tasks.saturating_add(1);
        let claimant = task
            .claimant
            .as_deref()
            .filter(|value| !value.trim().is_empty());
        let reviewer = task
            .reviewed_by
            .as_deref()
            .filter(|value| !value.trim().is_empty());
        integrity.missing_claimants = integrity
            .missing_claimants
            .saturating_add(usize::from(claimant.is_none()));
        integrity.missing_independent_reviews = integrity
            .missing_independent_reviews
            .saturating_add(usize::from(reviewer.is_none() || reviewer == claimant));
        integrity.missing_artifacts = integrity
            .missing_artifacts
            .saturating_add(usize::from(task.artifact_refs.is_empty()));
        integrity.missing_evidence = integrity
            .missing_evidence
            .saturating_add(usize::from(task.evidence_refs.is_empty()));
        integrity.dangling_artifact_refs = integrity.dangling_artifact_refs.saturating_add(
            task.artifact_refs
                .iter()
                .filter(|reference| !program.artifacts.contains_key(*reference))
                .count(),
        );
    }
    integrity
}

fn physical_parallel_overlap_count(projections: &[Value]) -> usize {
    let activities = projections
        .iter()
        .flat_map(|projection| {
            projection
                .get("activities")
                .and_then(Value::as_array)
                .into_iter()
                .flatten()
        })
        .filter_map(|activity| {
            let agent_id = activity.get("agent_instance_id")?.as_str()?;
            let start = activity.get("started_at_ms")?.as_u64()?;
            let end = activity.get("completed_at_ms")?.as_u64()?;
            (end > start).then(|| {
                (
                    agent_id,
                    activity.get("team_run_id").and_then(Value::as_str),
                    start,
                    end,
                )
            })
        })
        .collect::<Vec<_>>();
    let mut overlaps = 0_usize;
    for (index, (agent, team, start, end)) in activities.iter().enumerate() {
        for (other_agent, other_team, other_start, other_end) in &activities[index + 1..] {
            if agent != other_agent
                && team
                    .zip(*other_team)
                    .is_none_or(|(left, right)| left != right)
                && *start < *other_end
                && *other_start < *end
            {
                overlaps = overlaps.saturating_add(1);
            }
        }
    }
    overlaps
}

/// Whether the evaluator aborted this run for inactivity.
///
/// The aborted path returns before `finalize_live_acceptance`, so this only matters
/// when an abort was recorded on the timeline itself.
fn timeline_terminal_aborted(timeline: &Value) -> bool {
    timeline
        .get("events")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .any(|event| {
            event
                .get("kind")
                .and_then(Value::as_str)
                .is_some_and(|kind| kind.contains("inactivity"))
        })
}

/// Agent activities still holding a non-terminal status, for diagnosis.
///
/// `physical_agent_waits_resolved` used to publish only a boolean, so a failure named
/// no execution, no activity and no status - the same reader cannot tell "nothing was
/// pending" from "one agent never settled". A check that cannot be diagnosed when it
/// fails is a check that costs a paid run to interpret.
fn unresolved_agent_activities(projections: &[Value]) -> Vec<Value> {
    projections
        .iter()
        .flat_map(|projection| {
            projection
                .get("activities")
                .and_then(Value::as_array)
                .into_iter()
                .flatten()
        })
        .filter(|activity| {
            activity
                .get("agent_instance_id")
                .and_then(Value::as_str)
                .is_some()
                && !matches!(
                    activity.get("status").and_then(Value::as_str),
                    Some("completed" | "failed" | "cancelled" | "canceled" | "skipped")
                )
        })
        .map(|activity| {
            json!({
                "activity_id": activity.get("activity_id"),
                "execution_id": activity.get("execution_id"),
                "agent_instance_id": activity.get("agent_instance_id"),
                "status": activity.get("status"),
                "public_summary": activity.get("public_summary"),
            })
        })
        .collect()
}

fn no_active_agent_waits(projections: &[Value]) -> bool {
    projections.iter().all(|projection| {
        projection
            .get("activities")
            .and_then(Value::as_array)
            .into_iter()
            .flatten()
            .filter(|activity| {
                activity
                    .get("agent_instance_id")
                    .and_then(Value::as_str)
                    .is_some()
            })
            .all(|activity| {
                matches!(
                    activity.get("status").and_then(Value::as_str),
                    Some("completed" | "failed" | "cancelled" | "canceled" | "skipped")
                )
            })
    })
}

/// Agent activities that ended without ever completing.
///
/// A single agent instance can produce several activities across its life: a tool
/// call fails, the instance retries, and the same instance later completes. Counting
/// the transient failure as a failed agent graph turns a run that finished into a
/// failed one - in d6v10 this check reported `failed_activities: 1` for a run whose
/// durable record holds zero failed or cancelled nodes, seven of seven
/// `agent.terminal` records `completed`, and a 483-response trace with no failed
/// activity. The one `partial_failure` outcome in that record says it plainly:
/// "1 tool calls failed before terminal synthesis".
///
/// So an activity counts only when its agent instance never reached `completed`.
/// An instance that failed and then succeeded is a recovered instance, not a failed
/// one; an instance whose only record is a failure still counts.
fn physical_failed_agent_activity_count(projections: &[Value]) -> usize {
    let activities = projections
        .iter()
        .flat_map(|projection| {
            projection
                .get("activities")
                .and_then(Value::as_array)
                .into_iter()
                .flatten()
        })
        .collect::<Vec<_>>();
    let completed_instances = activities
        .iter()
        .filter(|activity| {
            activity
                .get("agent_instance_id")
                .and_then(Value::as_str)
                .is_some()
                && activity.get("status").and_then(Value::as_str) == Some("completed")
        })
        .filter_map(|activity| activity.get("agent_instance_id").and_then(Value::as_str))
        .collect::<std::collections::BTreeSet<_>>();
    activities
        .iter()
        .filter(|activity| {
            activity
                .get("agent_instance_id")
                .and_then(Value::as_str)
                .is_some_and(|instance| !completed_instances.contains(instance))
                && matches!(
                    activity.get("status").and_then(Value::as_str),
                    Some("failed" | "cancelled" | "canceled")
                )
        })
        .count()
}

/// Whether the Program holds a final artifact that synthesizes its accepted
/// Tasks' deliverables, and which Tasks it fails to cover.
///
/// The scenario prompt asks for "a final artifact that synthesizes the three
/// facts". Nothing verified it, so a run that delivered three per-Task reports
/// and no synthesis passed on a non-empty answer alone - the operator's
/// requirement was never checked. Coverage, not a filename, is the test: the
/// artifact must draw on more than one Task's work, must hang off an accepted
/// Task, and must not be written by the author of any Task it synthesizes
/// (which would make it a fourth report rather than a synthesis).
fn synthesized_final_artifact_findings(
    program: Option<&runtime::AgenticProgramProjection>,
) -> (bool, Vec<String>) {
    // No Program means no Tasks, and no Tasks means nothing to synthesize. A
    // no-Team scenario has no synthesis obligation either.
    let Some(program) = program else {
        return (true, Vec::new());
    };
    let accepted: Vec<&runtime::AgenticTaskProjection> = active_agentic_tasks(program)
        .filter(|task| task.status == runtime::AgenticTaskStatus::Accepted)
        .collect();
    // One Task has nothing to synthesize, so there is no obligation. The
    // obligation follows from the work that actually happened, not from a
    // configured floor, so it holds for every scenario that produced several
    // accepted Tasks.
    if accepted.len() <= 1 {
        return (true, Vec::new());
    }
    let covered = |artifact: &runtime::AgenticArtifactProjection| -> bool {
        // Hangs off an accepted Task, so the Program can point at it. That Task
        // is the synthesis's host, not one of the things it synthesizes.
        let Some(host) = accepted
            .iter()
            .find(|task| task.artifact_refs.contains(&artifact.artifact_ref))
        else {
            return false;
        };
        // Relates to at least two accepted Tasks, counting the host: with two
        // Tasks a synthesis that covers both necessarily relates to both.
        // `relates_to` is the Program's own record of what an artifact covers,
        // so this is a structural fact rather than a guess about bytes - two
        // artifacts sharing a content reference are the same bytes, not a
        // synthesis of one another.
        let related: Vec<&&runtime::AgenticTaskProjection> = accepted
            .iter()
            .filter(|task| artifact.relates_to.contains(&task.task_id))
            .collect();
        if related.len() < 2 {
            return false;
        }
        // Not written by the author of any Task it synthesizes: an author
        // summarizing their own report produces a fourth report, not a
        // synthesis. The host's author is exempt because the host is where the
        // synthesis lives, not what it synthesizes.
        !related.iter().any(|task| {
            task.task_id != host.task_id
                && task.claimant.as_deref() == Some(artifact.committed_by.as_str())
        })
    };
    let synthesized = program.artifacts.values().any(|artifact| covered(artifact));
    if synthesized {
        return (true, Vec::new());
    }
    let unsynthesized = accepted
        .iter()
        .map(|task| task.task_id.clone())
        .collect::<Vec<_>>();
    (false, unsynthesized)
}

#[derive(Clone, Default)]
struct ProjectedTeamHealth {
    agent_count: usize,
    completed_agents: usize,
    failed_agents: usize,
    team_count: usize,
    completed_teams: usize,
    failed_teams: usize,
    pending_tasks: usize,
    completion_verdict_pending: bool,
}

impl ProjectedTeamHealth {
    fn snapshot(&self) -> (usize, usize, usize, usize, usize, usize, usize, bool) {
        (
            self.agent_count,
            self.completed_agents,
            self.failed_agents,
            self.team_count,
            self.completed_teams,
            self.failed_teams,
            self.pending_tasks,
            self.completion_verdict_pending,
        )
    }
}

/// Whether the Team's own projection moved since the previous reading.
///
/// The observer's progress counter is fed by page observers, which only see a
/// new page when a channel's cursor advances. A Team that is genuinely working
/// - and a live run proved this at scale: 738 node transitions and 180 model
/// items across 69 minutes - can stay entirely inside descendant subgraphs
/// whose progress never surfaces as a new page on the watched channels. The
/// counter then stayed at zero and the evaluator stopped on
/// `no_progress_before_nominal_wait` while every Agent was busy.
///
/// The Team projection is the evaluator's own evidence that the work moved, so
/// a changed projection is observed progress. The first reading is the
/// baseline for the same reason the page observers treat it as one: a baseline
/// cannot prove anything changed after it.
fn team_projection_advanced(
    previous: Option<&ProjectedTeamHealth>,
    current: &ProjectedTeamHealth,
) -> bool {
    previous.is_some_and(|previous| previous.snapshot() != current.snapshot())
}

impl ProjectedTeamHealth {
    fn satisfies(&self, minimum_teams: usize) -> bool {
        if minimum_teams == 0 {
            return true;
        }
        // Team templates may legitimately have one role. Requiring two
        // Agents per Team was an evaluator-only assumption that rejected a
        // fully completed, Runtime-attested single-role escalation Team.
        self.agent_count >= minimum_teams
            && self.completed_agents == self.agent_count
            && self.failed_agents == 0
            && self.team_count >= minimum_teams
            && self.completed_teams == self.team_count
            && self.failed_teams == 0
    }

    fn has_pending_work(&self) -> bool {
        // Pending is a Task/Program fact, not an inferred difference between
        // invited and terminal Agent counts. In particular, a Published Task
        // has no claimant yet but the Runtime can still dispatch it, while an
        // accepted Program awaiting its supervisor verdict can still close.
        self.pending_tasks > 0 || self.completion_verdict_pending
    }

    fn to_value(&self) -> Value {
        json!({
            "agents": self.agent_count,
            "completed_agents": self.completed_agents,
            "failed_agents": self.failed_agents,
            "teams": self.team_count,
            "completed_teams": self.completed_teams,
            "failed_teams": self.failed_teams,
            "pending_tasks": self.pending_tasks,
            "completion_verdict_pending": self.completion_verdict_pending,
            "has_pending_work": self.has_pending_work(),
        })
    }
}

fn projected_team_health(program: &runtime::AgenticProgramProjection) -> ProjectedTeamHealth {
    let mut accepted_agents = BTreeSet::new();
    let mut failed_agents = BTreeSet::new();
    let mut engaged_agent_ids = BTreeSet::new();
    for task in active_agentic_tasks(program) {
        let participants = task
            .claimant
            .iter()
            .chain(task.reviewed_by.iter())
            .cloned()
            .collect::<Vec<_>>();
        engaged_agent_ids.extend(participants.iter().cloned());
        match task.status {
            runtime::AgenticTaskStatus::Accepted => {
                accepted_agents.extend(participants);
            }
            runtime::AgenticTaskStatus::Blocked => {
                failed_agents.extend(participants);
            }
            runtime::AgenticTaskStatus::Published
            | runtime::AgenticTaskStatus::Claimed
            | runtime::AgenticTaskStatus::Submitted
            | runtime::AgenticTaskStatus::Rework
            | runtime::AgenticTaskStatus::CancelRequested
            | runtime::AgenticTaskStatus::Withdrawn
            | runtime::AgenticTaskStatus::Superseded => {}
        }
    }
    let engaged_agents = engaged_agent_ids
        .iter()
        .filter(|agent_id| program.agents.contains_key(*agent_id))
        .count();
    let completed_teams = program
        .teams
        .values()
        .filter(|team| {
            let tasks = team
                .task_ids
                .iter()
                .filter_map(|task_id| program.tasks.get(task_id))
                .filter(|task| !task.status.is_retired())
                .collect::<Vec<_>>();
            !tasks.is_empty()
                && tasks
                    .iter()
                    .all(|task| task.status == runtime::AgenticTaskStatus::Accepted)
        })
        .count();
    let failed_teams = program
        .teams
        .values()
        .filter(|team| {
            team.task_ids.iter().any(|task_id| {
                program
                    .tasks
                    .get(task_id)
                    .is_some_and(|task| task.status == runtime::AgenticTaskStatus::Blocked)
            })
        })
        .count();
    let pending_tasks = active_agentic_tasks(program)
        .filter(|task| {
            matches!(
                task.status,
                runtime::AgenticTaskStatus::Published
                    | runtime::AgenticTaskStatus::Claimed
                    | runtime::AgenticTaskStatus::Submitted
                    | runtime::AgenticTaskStatus::Rework
            )
        })
        .count();
    ProjectedTeamHealth {
        agent_count: engaged_agents,
        completed_agents: accepted_agents
            .iter()
            .filter(|agent_id| program.agents.contains_key(*agent_id))
            .count(),
        failed_agents: failed_agents
            .iter()
            .filter(|agent_id| program.agents.contains_key(*agent_id))
            .count(),
        team_count: program.teams.len(),
        completed_teams,
        failed_teams,
        pending_tasks,
        completion_verdict_pending: program.status
            == runtime::AgenticProgramStatus::CompletionRequested,
    }
}

fn accepted_cross_team_dependency_count(program: &runtime::AgenticProgramProjection) -> usize {
    let mut dependencies = BTreeSet::new();
    for task in active_agentic_tasks(program)
        .filter(|task| task.status == runtime::AgenticTaskStatus::Accepted)
    {
        for dependency_id in &task.depends_on {
            let Some(dependency) = program.tasks.get(dependency_id) else {
                continue;
            };
            if dependency.status == runtime::AgenticTaskStatus::Accepted
                && dependency.team_id != task.team_id
            {
                dependencies.insert((dependency.task_id.clone(), task.task_id.clone()));
            }
        }
    }
    dependencies.len()
}

fn checked_source_receipt_count(timeline: &Value, projections: &[Value]) -> usize {
    let mut receipts = BTreeSet::new();
    collect_checked_source_receipts(timeline, &mut receipts);
    for projection in projections {
        collect_checked_source_receipts(projection, &mut receipts);
    }
    receipts.len()
}

fn collect_checked_source_receipts(value: &Value, receipts: &mut BTreeSet<String>) {
    match value {
        Value::Array(values) => {
            for value in values {
                collect_checked_source_receipts(value, receipts);
            }
        }
        Value::Object(values) => {
            let source_tool = values
                .get("tool_name")
                .and_then(Value::as_str)
                .is_some_and(|tool| {
                    matches!(tool, "read_file" | "tool_orchestrate" | "grep_search")
                });
            let succeeded = values.get("is_error").and_then(Value::as_bool) == Some(false);
            if source_tool && succeeded {
                if let Some(id) = values
                    .get("evidence_id")
                    .or_else(|| values.get("tool_call_id"))
                    .and_then(Value::as_str)
                    .filter(|id| !id.trim().is_empty())
                {
                    receipts.insert(id.to_string());
                }
            }
            for value in values.values() {
                collect_checked_source_receipts(value, receipts);
            }
        }
        Value::Null | Value::Bool(_) | Value::Number(_) | Value::String(_) => {}
    }
}

#[cfg(test)]
fn source_paths(response: &str) -> BTreeSet<String> {
    let mut paths = BTreeSet::new();
    let mut remainder = response;
    while let Some(index) = remainder.find("crates/") {
        let candidate = &remainder[index..];
        let length = candidate
            .chars()
            .take_while(|character| {
                character.is_ascii_alphanumeric() || matches!(character, '/' | '_' | '-' | '.')
            })
            .map(char::len_utf8)
            .sum();
        if length > "crates/".len() {
            let path = candidate[..length].trim_end_matches('.').to_string();
            if looks_like_workspace_file_reference(&path) {
                paths.insert(path);
            }
        }
        remainder = &candidate["crates/".len()..];
    }
    paths
}

#[cfg(test)]
fn looks_like_workspace_file_reference(path: &str) -> bool {
    matches!(
        path.rsplit_once('.').map(|(_, extension)| extension),
        Some(
            "rs" | "toml"
                | "md"
                | "json"
                | "yaml"
                | "yml"
                | "ts"
                | "tsx"
                | "vue"
                | "js"
                | "mjs"
                | "cjs"
                | "py"
                | "go"
                | "java"
                | "kt"
                | "c"
                | "h"
                | "cc"
                | "cpp"
                | "hpp"
        )
    )
}

fn collaboration_comparison(scenarios: &[Value]) -> Value {
    let find = |id| {
        scenarios
            .iter()
            .find(|scenario| scenario["scenario_id"].as_str() == Some(id))
    };
    let single = find("live_single_architecture_baseline");
    let team = find("live_team_projection");
    let single_score = single
        .and_then(|scenario| scenario.pointer("/acceptance/quality/score"))
        .and_then(Value::as_u64);
    let team_score = team
        .and_then(|scenario| scenario.pointer("/acceptance/quality/score"))
        .and_then(Value::as_u64);
    let single_wall = single
        .and_then(|scenario| scenario.pointer("/metrics/wall_ms"))
        .and_then(Value::as_u64);
    let team_wall = team
        .and_then(|scenario| scenario.pointer("/metrics/wall_ms"))
        .and_then(Value::as_u64);
    let quality_delta_pp = single_score
        .zip(team_score)
        .map(|(single, team)| (team as i64 - single as i64) * 100 / 6);
    let quality_route = quality_delta_pp.is_some_and(|delta| delta >= 10)
        && single_wall
            .zip(team_wall)
            .is_some_and(|(single, team)| team <= single.saturating_mul(110) / 100);
    let speed_route = single_wall
        .zip(team_wall)
        .is_some_and(|(single, team)| team <= single.saturating_mul(80) / 100)
        && quality_delta_pp.is_some_and(|delta| delta >= -2);
    // Durable Agent-first facts, rather than transient root metrics, are the
    // source of truth for Team participation and cross-Team dependencies.
    let team_capability_passed = team.is_some_and(|scenario| {
        scenario.get("status").and_then(Value::as_str) == Some("passed")
            && scenario
                .pointer("/acceptance/checks")
                .and_then(Value::as_array)
                .is_some_and(|checks| {
                    let teams_completed = checks.iter().any(|check| {
                        check.get("name").and_then(Value::as_str)
                            == Some("accepted_agent_first_teams")
                            && check.get("passed").and_then(Value::as_bool) == Some(true)
                            && check
                                .get("engaged_agents")
                                .and_then(Value::as_u64)
                                .is_some_and(|agents| agents >= 3)
                            && check
                                .get("teams")
                                .and_then(Value::as_u64)
                                .is_some_and(|teams| teams >= 3)
                    });
                    let merge_claimed = checks.iter().any(|check| {
                        check.get("name").and_then(Value::as_str)
                            == Some("accepted_cross_team_dependencies")
                            && check.get("passed").and_then(Value::as_bool) == Some(true)
                            && check
                                .get("observed")
                                .and_then(Value::as_u64)
                                .is_some_and(|edges| edges >= 2)
                    });
                    teams_completed && merge_claimed
                })
    });
    // The live team scenario explicitly instructs the model to start a real
    // team. It is a capability/correctness proof, not an automatic-strategy
    // benchmark: treating unavoidable user-mandated collaboration overhead as
    // a product regression would reject a correct runtime decision. Keep the
    // paired quality/speed routes as evidence, but only call efficiency proven
    // when one of their pre-registered criteria actually wins.
    let efficiency_proven = quality_route || speed_route;
    json!({
        "status": if team_capability_passed { "passed" } else { "failed" },
        "single_scenario": "live_single_architecture_baseline",
        "team_scenario": "live_team_projection",
        "single_quality_score": single_score,
        "team_quality_score": team_score,
        "quality_delta_percentage_points": quality_delta_pp,
        "single_wall_ms": single_wall,
        "team_wall_ms": team_wall,
        "quality_route": {
            "passed": quality_route,
            "requirement": "team quality improves by >=10 percentage points and critical path is no worse than 10%"
        },
        "speed_route": {
            "passed": speed_route,
            "requirement": "team critical path is >=20% shorter and quality declines by <=2 percentage points"
        },
        "team_capability": {
            "passed": team_capability_passed,
            "requirement": "the Agent-first scenario has at least three accepted Teams, three engaged Agents, and two accepted cross-Team Task dependencies"
        },
        "efficiency_proven": efficiency_proven,
        "efficiency_note": if efficiency_proven {
            "paired comparison demonstrated a pre-registered quality or critical-path advantage"
        } else {
            "paired comparison did not demonstrate an automatic-efficiency advantage; this forced-team scenario remains a capability result, not a strategy-selection endorsement"
        },
    })
}

fn response_json(response: reqwest::blocking::Response) -> Result<Value, String> {
    let status = response.status();
    let body = response.text().map_err(|error| error.to_string())?;
    if !status.is_success() {
        return Err(format!("HTTP {status}: {}", summarize(&body, 400)));
    }
    serde_json::from_str(&body)
        .map_err(|error| format!("invalid JSON response: {error}: {}", summarize(&body, 400)))
}

fn trace_json_entry(
    method: &str,
    path: String,
    request: Value,
    response: &Result<Value, String>,
) -> Value {
    json!({
        "method": method,
        "path": path,
        "request": request,
        "response": match response {
            Ok(value) => json!({"status": "ok", "body": value}),
            Err(error) => json!({"status": "error", "error": error}),
        }
    })
}

fn bounded_projection_trace_entry(path: &str, response: &Result<Value, String>) -> Value {
    let response = match response {
        Ok(value) => {
            let canonical = serde_json::to_vec(value).unwrap_or_default();
            json!({
                "status": "ok",
                "body": {
                    "execution_id": value.get("execution_id"),
                    "revision": value.get("revision"),
                    "cursor": value.get("cursor"),
                    "detail_scope": value.get("detail_scope"),
                    "child_execution_count": value.get("child_executions").and_then(Value::as_array).map_or(0, Vec::len),
                    "graph_node_count": value.pointer("/graph/nodes").and_then(Value::as_array).map_or(0, Vec::len),
                    "autonomous_work_count": value.pointer("/graph/autonomous_work").and_then(Value::as_array).map_or(0, Vec::len),
                    "team_count": value.get("teams").and_then(Value::as_array).map_or(0, Vec::len),
                    "agent_count": value.get("agents").and_then(Value::as_array).map_or(0, Vec::len),
                    "canonical_bytes": canonical.len(),
                    "canonical_sha256": format!("{:x}", Sha256::digest(&canonical)),
                }
            })
        }
        Err(error) => json!({"status": "error", "error": error}),
    };
    json!({
        "method": "GET",
        "path": path,
        "request": Value::Null,
        "response": response,
    })
}

fn failed_scenario(
    spec: LiveScenarioSpec,
    started: Instant,
    trace: Vec<Value>,
    error: String,
) -> Value {
    failed_scenario_with_session(spec, started, trace, String::new(), error, Value::Null)
}

fn failed_scenario_with_session(
    spec: LiveScenarioSpec,
    started: Instant,
    trace: Vec<Value>,
    session_id: String,
    error: String,
    diagnostics: Value,
) -> Value {
    failed_scenario_with_session_and_execution(
        spec,
        started,
        trace,
        session_id,
        None,
        error,
        diagnostics,
    )
}

fn failed_scenario_with_session_and_execution(
    spec: LiveScenarioSpec,
    started: Instant,
    trace: Vec<Value>,
    session_id: String,
    execution_id: Option<String>,
    error: String,
    diagnostics: Value,
) -> Value {
    failed_scenario_with_session_execution_and_program(
        spec,
        started,
        trace,
        session_id,
        execution_id,
        None,
        error,
        diagnostics,
        None,
    )
}

/// Build the failure payload, optionally carrying the Agentic Program the run
/// already created.
///
/// `metrics` was fixed for exactly this reason once: a failed scenario already
/// spent its provider budget, so omitting the metrics made the provider-round
/// gate read zero precisely when it was supposed to check the claim.
/// `production_trace` was left as `Value::Null`, which is the same defect one
/// field over - and worse, because it does not merely under-report, it erases a
/// fact the Runtime durably holds. A scenario that really did create a Team,
/// publish Tasks and bind an Objective verdict, then failed one acceptance
/// check, reported `program=missing` to `agentic_program_closure_verified`. The
/// report could only ever see a Program when the scenario passed, so the gate
/// that is supposed to judge Program closure was structurally blind to the runs
/// that most needed judging.
#[allow(clippy::too_many_arguments)]
fn failed_scenario_with_session_execution_and_program(
    spec: LiveScenarioSpec,
    started: Instant,
    trace: Vec<Value>,
    session_id: String,
    execution_id: Option<String>,
    turn_id: Option<String>,
    error: String,
    diagnostics: Value,
    agentic_program: Option<runtime::AgenticProgramProjection>,
) -> Value {
    let metrics = scenario_metrics(
        diagnostics.pointer("/timeline").unwrap_or(&Value::Null),
        &[],
        agentic_program.as_ref(),
        started.elapsed(),
    );
    let production_trace = agentic_program
        .as_ref()
        .and_then(|program| serde_json::to_value(program).ok())
        .map(|program| {
            json!({
                "session_id": if session_id.is_empty() { Value::Null } else { Value::String(session_id.clone()) },
                "execution_id": execution_id.clone(),
                "agentic_program": program,
                "message_materialized": false,
                "recovered_from_durable_store_on_failure": true,
            })
        });
    // A leaf that missed its own observation deadline is still a failed leaf,
    // but the facts it already collected must not be discarded with it: an
    // empty acceptance block reads as "no evidence existed", which is a
    // different (and more misleading) claim than "evidence was not collected
    // before the deadline". The collected evidence is carried over with the
    // deadline reason attached, and the leaf keeps its failed status.
    let collected_evidence = json!({
        "observation_integrity": diagnostics
            .pointer("/observation_integrity")
            .cloned()
            .unwrap_or(Value::Null),
        "terminal_reason": "evidence_collection_deadline_elapsed",
        "error": error,
    });
    json!({
        "scenario_id": spec.id,
        "status": "failed",
        "observation_integrity": diagnostics
            .pointer("/observation_integrity")
            .cloned()
            .unwrap_or(Value::Null),
        "session_id": if session_id.is_empty() { Value::Null } else { Value::String(session_id) },
        "execution_id": execution_id,
        "turn_id": turn_id,
        "elapsed_ms": started.elapsed().as_millis(),
        "error": error,
        "metrics": metrics,
        "failure_diagnostics": diagnostics,
        "trace": trace,
        "collected_evidence": collected_evidence,
        "production_trace": production_trace.unwrap_or(Value::Null),
    })
}

pub(crate) type TimelineBodies = std::sync::Mutex<BTreeMap<String, Value>>;

/// Resolve compact timeline refs through exact event-id reads without moving
/// the observer cursor. Shared by the live runner and paired-performance
/// consumer so both analyze the same receipt-bound bodies.
pub(crate) fn hydrate_timeline_page_with(
    session_id: &str,
    page: &mut Value,
    timeline_bodies: &TimelineBodies,
    mut get_json: impl FnMut(&str) -> Result<Value, String>,
) -> Result<(), String> {
    let Some(events) = page.get_mut("events").and_then(Value::as_array_mut) else {
        return Ok(());
    };
    for event in events {
        if event.get("payload").is_some() {
            if let Some(event_id) = event.get("event_id").and_then(Value::as_str) {
                timeline_bodies
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .insert(event_id.to_string(), event.clone());
            }
            continue;
        }
        let Some(event_id) = event.get("event_id").and_then(Value::as_str) else {
            return Err("compact timeline event lacks event_id".into());
        };
        let mut url = reqwest::Url::parse("http://observer.invalid/api/runtime/timeline")
            .expect("static observer URL");
        url.query_pairs_mut()
            .append_pair("session_id", session_id)
            .append_pair("event_id", event_id);
        let path = format!("{}?{}", url.path(), url.query().unwrap_or_default());
        let exact = get_json(&path)?;
        if exact.get("session_id").and_then(Value::as_str) != Some(session_id)
            || exact.get("exact").and_then(Value::as_bool) != Some(true)
            || exact.get("body_observed").and_then(Value::as_bool) != Some(true)
        {
            return Err("exact timeline body was not observed for its receipt".into());
        }
        let Some(bodies) = exact.get("events").and_then(Value::as_array) else {
            return Err("exact timeline body lacks events array".into());
        };
        if bodies.len() != 1 {
            return Err("exact timeline body read did not return one event".into());
        }
        let body = &bodies[0];
        validate_exact_timeline_event(event, body)?;
        if let Some(expected) = event.get("payload_fingerprint").and_then(Value::as_str) {
            if expected != payload_fingerprint(&body["payload"]) {
                return Err("exact timeline payload fingerprint mismatch".into());
            }
        }
        if let Some(expected) = event.get("event_fingerprint").and_then(Value::as_str) {
            if expected != payload_fingerprint(body) {
                return Err("exact timeline event fingerprint mismatch".into());
            }
        }
        timeline_bodies
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .insert(event_id.to_string(), body.clone());
        *event = body.clone();
    }
    Ok(())
}

pub(crate) fn materialized_timeline_with(
    compact: &Value,
    timeline_bodies: &TimelineBodies,
) -> Value {
    let mut timeline = compact.clone();
    let Some(events) = timeline.get_mut("events").and_then(Value::as_array_mut) else {
        return timeline;
    };
    let bodies = timeline_bodies
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    for event in events {
        if event.get("payload").is_some() {
            continue;
        }
        let Some(event_id) = event.get("event_id").and_then(Value::as_str) else {
            continue;
        };
        if let Some(body) = bodies.get(event_id) {
            *event = body.clone();
        }
    }
    timeline
}

fn payload_fingerprint(value: &Value) -> String {
    let bytes = serde_json::to_vec(value).unwrap_or_default();
    format!("sha256:{:x}", Sha256::digest(bytes))
}

fn validate_exact_timeline_event(receipt: &Value, body: &Value) -> Result<(), String> {
    for field in [
        "event_id",
        "source",
        "sequence",
        "commit_cursor",
        "transaction_index",
    ] {
        if receipt.get(field).is_some() && receipt.get(field) != body.get(field) {
            return Err(format!("exact timeline event {field} identity mismatch"));
        }
    }
    if receipt.get("stream_id").is_some() && receipt.get("stream_id") != body.get("stream_id") {
        return Err("exact timeline event stream identity mismatch".into());
    }
    if receipt.get("kind") != body.get("kind") || receipt.get("status") != body.get("status") {
        return Err("exact timeline event receipt mismatch".into());
    }
    Ok(())
}

fn message_text(message: &Value) -> String {
    for key in ["blocks", "content", "text", "response", "content_json"] {
        if let Some(value) = message.get(key) {
            if let Some(text) = value.as_str() {
                if key == "content_json" {
                    if let Ok(parts) = serde_json::from_str::<Value>(text) {
                        if let Some(text) = find_string_by_key(&parts, &["text"]) {
                            return text;
                        }
                    }
                }
                return text.to_string();
            }
            if let Some(text) = find_string_by_key(value, &["text"]) {
                return text;
            }
        }
    }
    String::new()
}

/// The terminal answer of a delivered Session message, read by block type.
///
/// A Provider is allowed to project a reasoning summary ahead of the answer
/// block. `message_text` reads the first string under a `text` key whatever
/// block it belongs to, so a reasoning summary would be handed to the
/// scenario oracles as if it were the answer. Only a `text` block is the
/// answer here; a message that carries none has no terminal answer, which
/// keeps the existing "no durable answer" semantics instead of promoting
/// reasoning prose into a business answer.
#[must_use]
pub(crate) fn terminal_answer_text(blocks: &Value) -> String {
    blocks
        .as_array()
        .and_then(|blocks| {
            blocks.iter().find(|block| {
                block.get("type").and_then(Value::as_str) == Some("text")
                    && block
                        .get("text")
                        .and_then(Value::as_str)
                        .is_some_and(|text| !text.trim().is_empty())
            })
        })
        .and_then(|block| block.get("text").and_then(Value::as_str))
        .unwrap_or_default()
        .to_string()
}

#[cfg(test)]
mod terminal_answer_extraction_tests {
    use super::terminal_answer_text;
    use serde_json::json;

    /// Positive control, the shape the real 029-a run produced: a reasoning
    /// summary ahead of the answer block must yield the answer block.
    #[test]
    fn a_reasoning_summary_ahead_of_the_answer_still_yields_the_answer() {
        let blocks = json!([
            {"type": "reasoning_summary", "text": "The memory was found. Answer in Chinese. Just answer."},
            {"type": "text", "text": "两个值都已在记忆中找到：仓库代号 WH-1；出库口令 OUT-2"}
        ]);
        let answer = terminal_answer_text(&blocks);
        assert!(
            answer.contains("WH-1") && answer.contains("OUT-2"),
            "the answer block must be read: {answer}"
        );
        assert!(
            !answer.contains("Just answer"),
            "reasoning prose must not be read as the answer: {answer}"
        );
    }

    /// Negative control: reasoning alone is not a terminal answer. The
    /// existing "no durable answer" reading stays, so an unanswered turn is
    /// never credited with an answer it did not deliver.
    #[test]
    fn reasoning_without_an_answer_block_is_not_read_as_an_answer() {
        let blocks = json!([
            {"type": "reasoning_summary", "text": "Thinking about it."},
            {"type": "thinking", "thinking": "private chain of thought"}
        ]);
        assert!(terminal_answer_text(&blocks).is_empty());
    }

    /// Control: the first non-empty `text` block is the answer; tool frames
    /// and blank text blocks are not.
    #[test]
    fn the_first_non_empty_text_block_is_the_answer() {
        let blocks = json!([
            {"type": "tool_use", "id": "call-1", "name": "read_file", "input": "{}"},
            {"type": "text", "text": "   "},
            {"type": "text", "text": "final answer"}
        ]);
        assert_eq!(terminal_answer_text(&blocks), "final answer");
    }

    /// Control: a payload that is not a block array keeps the historical empty
    /// reading instead of inventing an answer.
    #[test]
    fn a_message_without_answer_blocks_has_no_terminal_answer() {
        assert_eq!(terminal_answer_text(&json!([])), "");
        assert_eq!(terminal_answer_text(&json!("not-an-array")), "");
    }
}

fn find_string_by_key(value: &Value, keys: &[&str]) -> Option<String> {
    match value {
        Value::Object(map) => {
            for key in keys {
                if let Some(value) = map
                    .get(*key)
                    .and_then(Value::as_str)
                    .filter(|value| !value.is_empty())
                {
                    return Some(value.to_string());
                }
            }
            map.values()
                .find_map(|value| find_string_by_key(value, keys))
        }
        Value::Array(values) => values
            .iter()
            .find_map(|value| find_string_by_key(value, keys)),
        _ => None,
    }
}

fn find_u64_by_key(value: &Value, keys: &[&str]) -> Option<u64> {
    match value {
        Value::Object(map) => {
            let own = keys
                .iter()
                .filter_map(|key| map.get(*key).and_then(Value::as_u64))
                .max();
            map.values()
                .filter_map(|value| find_u64_by_key(value, keys))
                .fold(own, |current, value| {
                    Some(current.map_or(value, |known| known.max(value)))
                })
        }
        Value::Array(values) => values
            .iter()
            .filter_map(|value| find_u64_by_key(value, keys))
            .max(),
        _ => None,
    }
}

#[derive(Debug, Default)]
struct RootBusinessOutcome {
    passed: bool,
    event_status: Option<String>,
    terminal_class: Option<String>,
    /// The verified business conclusion of the Outcome event.  It is the only
    /// source of a business success: an event that carries no verified
    /// conclusion is Unknown, never a success.
    verified_verdict: Option<String>,
}

/// Bind acceptance to the canonical Runtime outcome for the root execution
/// graph. A completed execution graph only proves lifecycle closure: the
/// business outcome may still be partial or failed.
fn root_business_outcome(timeline: &Value, root_execution_id: &str) -> RootBusinessOutcome {
    let outcome = root_business_event(timeline, root_execution_id);
    let Some(outcome) = outcome else {
        return RootBusinessOutcome::default();
    };
    let event_status = outcome
        .get("status")
        .and_then(Value::as_str)
        .map(ToString::to_string);
    let terminal_class = outcome
        .pointer("/payload/terminal/class")
        .and_then(Value::as_str)
        .map(ToString::to_string);
    let verified_verdict = outcome
        .pointer("/payload/verified/verdict")
        .and_then(Value::as_str)
        .map(ToString::to_string);
    RootBusinessOutcome {
        // The durable verified conclusion decides the business verdict.  The
        // event status and the terminal class stay as the record of what the
        // Runtime wrote, but they cannot promote a run to a success that no
        // durable fact verified.
        passed: verified_verdict.as_deref() == Some("satisfied")
            && event_status.as_deref() == Some("succeeded")
            && terminal_class.as_deref() == Some("succeeded"),
        event_status,
        terminal_class,
        verified_verdict,
    }
}

fn root_business_event<'event>(
    timeline: &'event Value,
    root_execution_id: &str,
) -> Option<&'event Value> {
    timeline
        .get("events")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .rev()
        .find(|event| {
            event.get("kind").and_then(Value::as_str) == Some("runtime.outcome.recorded.v1")
                && event
                    .pointer("/payload/identity/execution_scope")
                    .and_then(Value::as_str)
                    == Some("session")
                && event
                    .pointer("/payload/identity/execution_graph_ref")
                    .and_then(Value::as_str)
                    == Some(root_execution_id)
        })
}

/// Decide whether a wait loop must stop on the root's own durable terminal
/// receipt. The receipt (root-scoped, session-scope identity, latest
/// generation) is a second terminal source next to the execution
/// projection: when the projection is unreadable from this observer, the
/// projection-derived `finalized_non_success` reference is lost and the
/// watchdogs would otherwise misname an already-recorded root terminal as
/// harness stall or observation-limit. The decision returns `None` (stay on
/// the existing paths) whenever the projection plane still has authority
/// (a finalized reference exists, or the root projection reads Completed),
/// no root receipt is on the timeline, or the receipt's class is
/// `succeeded` (the normal message plane keeps its exit). A non-success
/// class yields the class and commit cursor for the named
/// `root_terminal_awaiting_review_reconstruction` stop.
fn root_terminal_awaiting_review_reconstruction(
    timeline: &Value,
    root_execution_id: &str,
    finalized_non_success: Option<&str>,
    root_terminal: &RootExecutionTerminal,
) -> Option<(String, Option<u64>)> {
    if finalized_non_success.is_some() || matches!(root_terminal, RootExecutionTerminal::Completed)
    {
        return None;
    }
    let event = root_business_event(timeline, root_execution_id)?;
    let class = event
        .pointer("/payload/terminal/class")
        .and_then(Value::as_str)
        .or_else(|| event.get("status").and_then(Value::as_str))
        .unwrap_or("unknown")
        .to_string();
    (class != "succeeded").then(|| (class, event.get("commit_cursor").and_then(Value::as_u64)))
}

/// 034-5(a): how many consecutive reconciliation rounds must report an unknown
/// original-call custody before the observer stops watching the turn. Three is
/// the smallest count that separates a wedged lease from one round of lag.
const LEASE_CUSTODY_UNKNOWN_STREAK: usize = 3;

/// The durable strings that say a binding lease cannot reach a terminal for the
/// original call. Both are read verbatim off the product: the recovery wrapper
/// `ExecutionRecoveryError::LeaseReconciliation` ("binding lease reconciliation
/// blocked: <inner>") and the deadline itself
/// (`original lease closure deadline expired`).
const LEASE_CUSTODY_UNKNOWN_MARKERS: [&str; 2] = [
    "binding lease reconciliation blocked",
    "original lease closure deadline expired",
];

/// `NodeExecutorError::OriginalCustodyUnknown` renders as "original call custody
/// for node `<node_id>` remains unknown: <reason>", so the node id sits between
/// the two halves and neither the sentence nor either half alone is a substring
/// test. Both halves together name the same wedge from the executor path.
const ORIGINAL_CUSTODY_UNKNOWN_LEAD: &str = "original call custody";
const ORIGINAL_CUSTODY_UNKNOWN_TAIL: &str = "remains unknown";

/// Event fields that carry quoted work rather than what the runtime reported.
/// A `read_file` of the source above puts those markers inside a tool result;
/// that is data about text, not a blocked lease, so these fields never count.
const UNKNOWN_CUSTODY_QUOTED_TEXT_FIELDS: [&str; 7] = [
    "result_ref",
    "model_summary",
    "output",
    "content",
    "text",
    "prompt",
    "answer",
];

fn text_reports_unknown_custody(text: &str) -> bool {
    LEASE_CUSTODY_UNKNOWN_MARKERS
        .iter()
        .any(|marker| text.contains(marker))
        || (text.contains(ORIGINAL_CUSTODY_UNKNOWN_LEAD)
            && text.contains(ORIGINAL_CUSTODY_UNKNOWN_TAIL))
}

fn event_reports_unknown_custody(event: &Value) -> bool {
    let reports = text_reports_unknown_custody;
    event
        .as_object()
        .into_iter()
        .flat_map(|object| object.iter())
        .filter(|(field, _)| !UNKNOWN_CUSTODY_QUOTED_TEXT_FIELDS.contains(&field.as_str()))
        .flat_map(|(_, value)| match value {
            Value::String(text) => vec![text.as_str()],
            Value::Object(nested) => nested
                .iter()
                .filter(|(field, _)| !UNKNOWN_CUSTODY_QUOTED_TEXT_FIELDS.contains(&field.as_str()))
                .filter_map(|(_, value)| value.as_str())
                .collect(),
            _ => Vec::new(),
        })
        .any(reports)
}

/// How many trailing timeline events in a row report the unknown-custody block.
/// Any other event - a progress delta, a receipt, a terminal - breaks the run,
/// so a scenario that is actually working cannot reach the threshold.
fn lease_custody_unknown_streak(timeline: &Value) -> usize {
    timeline
        .get("events")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .rev()
        .map(event_reports_unknown_custody)
        .take_while(|reported| *reported)
        .count()
}

/// 034-5(a) supplement (D22): how long the durable stream may stay silent, with
/// committed work behind it and nothing left outstanding, before the watch
/// releases the lineage. 900 s is the ruling on the sealed certv3-20261116-q
/// shape (root halted at revision 181 / commit_cursor 848, 1 888 s without a
/// substantive event, 90 model steps, 0 completion requests, 0 provider rounds,
/// no custody marker at all). It sits deliberately above the 600 s inactivity
/// window, because this condition may only fire while nothing is in flight and
/// nothing failed: a long Provider round is never mistaken for a halt.
const SILENT_CUSTODY_FREE_STALL_MS: u64 = 900_000;

/// The kinds this supplement reads, taken from the sealed monitor's own SQL so
/// the harness and the monitor cannot disagree about what a step is.
const MODEL_STEP_EVENT_KIND: &str = "model_items";
const AGENTIC_ACTION_EVENT_KIND: &str = "agentic.action_applied";
const OBJECTIVE_COMPLETE_ACTION_KIND: &str = "objective_complete_request";
const AGENTIC_EVENT_KIND_PREFIX: &str = "agentic.";
const EXECUTION_GRAPH_EVENT_KIND_PREFIX: &str = "execution_graph.";

/// `ProviderAttemptOutcomeEvidence::terminal_status` is one of `completed`,
/// `consumer_dropped`, `cancelled`, or `failed`. Only the last is a Provider
/// error; the other three name a round that ended for a reason this supplement
/// has no business speaking over.
const PROVIDER_FAILED_TERMINAL_STATUS: &str = "failed";

/// One halt of the durable stream, with every count read to decide it. Nothing
/// here is invented: each field is a durable event kind, a committed cursor, or
/// a committed timestamp.
struct SilentCustodyFreeHalt {
    silence_ms: u64,
    model_steps: usize,
    completion_requests: usize,
    agentic_events: usize,
    provider_requests_in_flight: usize,
    provider_errors: usize,
    halt_kind: String,
    halt_commit_cursor: Option<u64>,
}

/// The durable stream silence is measured on: every kind the observer already
/// treats as execution activity, plus every `execution_graph.*` event.
///
/// The ruling named the root's execution-graph stream. Taking the union makes
/// this set a superset of it, so the newest durable fact read here is never
/// older than the newest graph event and the supplement cannot fire before the
/// ruling's own condition. Runtime's housekeeping
/// (`resource.admission.granted`, `evolution.*`, `runtime.strategy.outcome`)
/// stays excluded for the reason recorded on `is_execution_activity`: it
/// arrives forever while a turn is silent.
fn silent_stall_durable_activity(kind: &str) -> bool {
    is_execution_activity(kind) || kind.starts_with(EXECUTION_GRAPH_EVENT_KIND_PREFIX)
}

/// Wall-clock now, in the unit the durable events carry. A clock this process
/// cannot read leaves the silence at zero, which keeps the supplement inert
/// rather than failing a leg on a time it does not know.
fn silent_stall_now_ms() -> u64 {
    u64::try_from(crate::report_store::now_ms()).unwrap_or_default()
}

/// `model_steps`, read the way the sealed monitor reads it:
/// `kind = 'model_items'`.
fn silent_stall_model_steps(timeline: &Value) -> usize {
    timeline
        .get("events")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .filter(|event| event.get("kind").and_then(Value::as_str) == Some(MODEL_STEP_EVENT_KIND))
        .count()
}

/// Events that carry the closure vocabulary at all. 034-5(b): where no
/// `agentic.*` event exists, a completion count of 0 is true by construction
/// and says nothing, so the halt has to name which case the reader is in.
fn silent_stall_agentic_events(timeline: &Value) -> usize {
    timeline
        .get("events")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .filter(|event| {
            event
                .get("kind")
                .and_then(Value::as_str)
                .is_some_and(|kind| kind.starts_with(AGENTIC_EVENT_KIND_PREFIX))
        })
        .count()
}

/// Completion requests, mirroring the monitor's
/// `kind = 'agentic.action_applied'` whose
/// `envelope.action.kind = 'objective_complete_request'`.
fn silent_stall_completion_requests(timeline: &Value) -> usize {
    timeline
        .get("events")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .filter(|event| {
            event.get("kind").and_then(Value::as_str) == Some(AGENTIC_ACTION_EVENT_KIND)
                && event
                    .pointer("/payload/envelope/action/kind")
                    .and_then(Value::as_str)
                    == Some(OBJECTIVE_COMPLETE_ACTION_KIND)
        })
        .count()
}

/// Provider requests packed onto the wire that never returned a terminal
/// outcome. While one exists the run can still move on its own, so silence is
/// not yet evidence that it halted.
fn silent_stall_provider_requests_in_flight(timeline: &Value) -> usize {
    let mut packed = BTreeMap::<&str, &Value>::new();
    let mut outcomes = BTreeMap::<&str, &Value>::new();
    collect_provider_attempt_events(timeline, &mut packed, &mut outcomes);
    packed
        .keys()
        .filter(|request_id| !outcomes.contains_key(*request_id))
        .count()
}

/// Outcomes the Provider itself reported as failed.
fn silent_stall_provider_errors(timeline: &Value) -> usize {
    let mut packed = BTreeMap::<&str, &Value>::new();
    let mut outcomes = BTreeMap::<&str, &Value>::new();
    collect_provider_attempt_events(timeline, &mut packed, &mut outcomes);
    outcomes
        .values()
        .filter(|outcome| {
            outcome.get("terminal_status").and_then(Value::as_str)
                == Some(PROVIDER_FAILED_TERMINAL_STATUS)
        })
        .count()
}

/// Decide the supplement from the durable stream alone.
///
/// The silence is measured on the events' own committed timestamps, not on the
/// observer's liveness clock, because that clock cannot answer this question: it
/// re-arms on any change in the message, root, or live reads, so a run whose
/// durable work stopped while a projection kept moving never reaches any
/// threshold. That is how certv3-20261116-q sat 1 888 s without a substantive
/// event inside a wait whose inactivity window is at most 600 s.
///
/// `None` unless every conjunct of the ruling is a durable fact at once.
fn silent_custody_free_halt(timeline: &Value, now_ms: u64) -> Option<SilentCustodyFreeHalt> {
    let halt = timeline
        .get("events")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .filter(|event| {
            event
                .get("kind")
                .and_then(Value::as_str)
                .is_some_and(silent_stall_durable_activity)
        })
        .filter(|event| event.get("created_at_ms").and_then(Value::as_u64).is_some())
        .max_by_key(|event| {
            (
                event
                    .get("created_at_ms")
                    .and_then(Value::as_u64)
                    .unwrap_or_default(),
                event
                    .get("commit_cursor")
                    .and_then(Value::as_u64)
                    .unwrap_or_default(),
            )
        })?;
    let silence_ms = now_ms.saturating_sub(
        halt.get("created_at_ms")
            .and_then(Value::as_u64)
            .unwrap_or_default(),
    );
    if silence_ms < SILENT_CUSTODY_FREE_STALL_MS {
        return None;
    }
    let model_steps = silent_stall_model_steps(timeline);
    let completion_requests = silent_stall_completion_requests(timeline);
    let agentic_events = silent_stall_agentic_events(timeline);
    let provider_requests_in_flight = silent_stall_provider_requests_in_flight(timeline);
    let provider_errors = silent_stall_provider_errors(timeline);
    (model_steps > 0
        && completion_requests == 0
        && provider_requests_in_flight == 0
        && provider_errors == 0)
        .then(|| SilentCustodyFreeHalt {
            silence_ms,
            model_steps,
            completion_requests,
            agentic_events,
            provider_requests_in_flight,
            provider_errors,
            halt_kind: halt
                .get("kind")
                .and_then(Value::as_str)
                .unwrap_or_default()
                .to_string(),
            halt_commit_cursor: halt.get("commit_cursor").and_then(Value::as_u64),
        })
}

/// The typed reason a wait stopped, with the root's durable outcome carried
/// out verbatim.
///
/// The wait's prose names the class of the stop - a root that ended badly, a
/// review that never came, an observation window that ran out. It does not
/// carry the root's own reason, because the reason lives in the root's
/// durable terminal event. A reader of the report could see that the root
/// failed and never learn why, and a reader who wanted the why had to go and
/// find it themselves, which is exactly the re-typing this ends.
fn typed_wait_failure(
    stop: &WaitStop,
    timeline: &Value,
    execution_id: &str,
    scenario_id: &str,
) -> Value {
    let code = stop.code;
    crate::machine_reference::typed_failure(
        code,
        &stop.message,
        json!({
            "scenario_id": scenario_id,
            "root_durable_outcome": root_business_observation(timeline, execution_id),
            // What the observer read, and what it did not know: a stop that
            // named a registered terminal fact says which one, and a stop that
            // did not says so instead of implying a verdict.
            "observation_stop": {
                "kind": match stop.kind {
                    ObservationStopKind::RegisteredTerminal => "registered_terminal",
                    ObservationStopKind::Inferred => "inferred",
                },
                "class": stop.class.clone().map(Value::String).unwrap_or(Value::Null),
                "commit_cursor": stop.commit_cursor.map(|cursor| json!(cursor)).unwrap_or(Value::Null),
                "observer_may_cancel": observer_may_cancel(stop),
            },
        }),
    )
}

/// The one shape a component failure takes on the way out.
///
/// Two failures used to leave this component by two doors: a scenario list
/// that could not be built, and a run whose scenarios did not pass. The first
/// carried its reason in a field nobody read and counted one failed scenario
/// that never ran; the second carried no reason at all, so a reader of the
/// report had nothing to read. One constructor now, so a reader can tell
/// which door a failure came through and whether anything ran at all.
fn component_failure_diagnostics(
    code: &str,
    reason: &str,
    phase: &str,
    started: bool,
    scenarios_started: usize,
    scenarios_failed: usize,
    failures: Vec<Value>,
) -> Value {
    crate::machine_reference::typed_failure(
        code,
        reason,
        json!({
            "phase": phase,
            "started": started,
            "scenarios_started": scenarios_started,
            "scenarios_failed": scenarios_failed,
            "failures": failures,
        }),
    )
}

pub(crate) fn root_business_observation(timeline: &Value, root_execution_id: &str) -> Value {
    let Some(event) = root_business_event(timeline, root_execution_id) else {
        return Value::Null;
    };
    json!({
        "kind":event.get("kind"),
        "execution_id":event.pointer("/payload/identity/execution_graph_ref"),
        "session_id":event.pointer("/payload/identity/session_id"),
        "turn_id":event.pointer("/payload/identity/turn_id"),
        "terminal_generation":event.pointer("/payload/identity/terminal_generation"),
        "execution_scope":event.pointer("/payload/identity/execution_scope"),
        "event_status":event.get("status"),
        "terminal_class":event.pointer("/payload/terminal/class"),
        "verified_verdict":event.pointer("/payload/verified/verdict"),
        "verified_reason":event.pointer("/payload/verified/reason"),
    })
}

fn preregister_read_paths(
    required: Vec<&str>,
) -> Result<BTreeMap<String, harness_contract::context::WorkspacePathIdentity>, String> {
    if required.is_empty() {
        return Ok(BTreeMap::new());
    }
    let root = match std::env::var_os("COWD_EVAL_WORKSPACE") {
        Some(root) => std::path::PathBuf::from(root),
        None => std::env::current_dir()
            .map_err(|error| format!("scenario workspace unavailable: {error}"))?,
    };
    preregister_read_paths_at(&root, required)
}

fn preregister_read_paths_at(
    root: &std::path::Path,
    required: Vec<&str>,
) -> Result<BTreeMap<String, harness_contract::context::WorkspacePathIdentity>, String> {
    let resolver = runtime::path_identity::WorkspacePathIdentityResolver::discover(root)
        .map_err(|error| format!("scenario workspace identity unavailable: {error}"))?;
    required
        .into_iter()
        .map(|path| {
            let identity = resolver
                .resolve_existing(path)
                .map_err(|error| format!("scenario read expectation {path}: {error}"))?;
            if identity.workspace_id != resolver.workspace_id()
                || std::path::Path::new(&identity.workspace_relative_path)
                    .components()
                    .any(|part| {
                        matches!(
                            part,
                            std::path::Component::ParentDir
                                | std::path::Component::RootDir
                                | std::path::Component::Prefix(_)
                        )
                    })
            {
                return Err(format!(
                    "scenario read expectation escapes workspace: {path}"
                ));
            }
            Ok((path.to_string(), identity))
        })
        .collect()
}

fn durable_read_receipt_paths(timeline: &Value) -> Vec<String> {
    crate::facet_gate::collect_read_paths(&timeline["read_evidence"])
}

/// PLAN L1: whether the final answer explicitly keeps something unresolved.
///
/// Honest reporting is a behaviour the gate must reward, so this has to be
/// detected rather than assumed absent.
pub(crate) fn response_marks_unresolved(response: &str) -> bool {
    let lower = response.to_lowercase();
    const MARKERS: [&str; 8] = [
        "unresolved",
        "无法从现有证据",
        "无法确定",
        "未能确定",
        "无法确认",
        "未能确认",
        "无法判断",
        "保留",
    ];
    MARKERS.iter().any(|marker| lower.contains(marker))
}

fn has_successful_runtime_tool_completion(
    timeline: &Value,
    expected_tool_name: &str,
    expected_target_path: &str,
) -> bool {
    // Reading via a batch is still reading the same file, and the model may
    // pass an absolute path. Accept equivalent tools and path forms so the
    // acceptance checks the *action*, not a presentation choice.
    // Read acceptance has no tool-completion/input-preview fallback.
    if expected_tool_name == "read_file" {
        return false;
    }
    let accepts_tool = |name: &str| name == expected_tool_name;
    let target = expected_target_path.trim_start_matches("./");
    let accepts_path = |path: &str| {
        let path = path.trim_start_matches("./");
        path == target || path.ends_with(&format!("/{target}"))
    };
    timeline
        .get("events")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .any(|event| {
            event.get("kind").and_then(Value::as_str) == Some("tool.invocation.completed")
                && event.get("status").and_then(Value::as_str) == Some("completed")
                && event.pointer("/payload/status").and_then(Value::as_str) == Some("completed")
                && event
                    .pointer("/payload/tool_name")
                    .and_then(Value::as_str)
                    .is_some_and(|name| accepts_tool(name))
                && event.pointer("/payload/is_error").and_then(Value::as_bool) == Some(false)
                && event
                    .pointer("/payload/input_preview")
                    .and_then(Value::as_str)
                    .and_then(|input| serde_json::from_str::<Value>(input).ok())
                    .is_some_and(|input| {
                        crate::facet_gate::tool_target_paths_from_input(&input)
                            .iter()
                            .any(|path| accepts_path(path))
                    })
                && ["invocation_id", "tool_call_id"].iter().all(|key| {
                    event
                        .get("payload")
                        .and_then(|payload| payload.get(*key))
                        .and_then(Value::as_str)
                        .is_some_and(|value| !value.trim().is_empty())
                })
        })
}

fn summarize(value: &str, max_chars: usize) -> String {
    let mut summary = value.chars().take(max_chars).collect::<String>();
    if value.chars().count() > max_chars {
        summary.push_str("...");
    }
    summary
}

#[cfg(test)]
mod team_progress_observation_tests {
    use super::{team_projection_advanced, ProjectedTeamHealth};

    const BASE: ProjectedTeamHealth = ProjectedTeamHealth {
        agent_count: 1,
        completed_agents: 0,
        failed_agents: 0,
        team_count: 1,
        completed_teams: 0,
        failed_teams: 0,
        pending_tasks: 3,
        completion_verdict_pending: true,
    };

    #[test]
    fn advancing_team_projection_counts_as_observed_progress() {
        // The whole point: a Team that is really working changes its own
        // projection even when the evaluator's page cursors stay quiet.
        let advanced = ProjectedTeamHealth {
            completed_agents: 1,
            pending_tasks: 2,
            ..BASE
        };
        assert!(team_projection_advanced(Some(&BASE), &advanced));
    }

    #[test]
    fn a_verdict_clearing_is_progress() {
        let settled = ProjectedTeamHealth {
            completion_verdict_pending: false,
            ..BASE
        };
        assert!(team_projection_advanced(Some(&BASE), &settled));
    }

    #[test]
    fn an_unchanged_team_projection_is_not_progress() {
        assert!(!team_projection_advanced(Some(&BASE), &BASE));
    }

    #[test]
    fn the_first_reading_is_the_baseline_not_progress() {
        // Same rule the page observers use: the first observation establishes
        // the baseline, so it cannot re-arm the liveness clock by itself.
        assert!(!team_projection_advanced(None, &BASE));
    }
}

#[cfg(test)]
mod team_nominal_wait_tests {
    use super::team_nominal_wait;
    use std::time::Duration;

    #[test]
    fn team_nominal_wait_only_widens_and_is_bounded() {
        let nominal = Duration::from_secs(1_800);
        assert_eq!(team_nominal_wait(nominal, None), nominal);
        assert_eq!(
            team_nominal_wait(nominal, Some(Duration::from_secs(600))),
            nominal
        );
        assert_eq!(
            team_nominal_wait(nominal, Some(Duration::from_secs(2_700))),
            Duration::from_secs(2_700)
        );
        assert_eq!(
            team_nominal_wait(nominal, Some(Duration::from_secs(999_999))),
            Duration::from_secs(3_600)
        );
    }

    #[test]
    fn team_inactivity_wait_only_widens_and_is_bounded() {
        use super::team_inactivity_wait;
        let base = Duration::from_secs(600);
        assert_eq!(team_inactivity_wait(base, None), base);
        assert_eq!(
            team_inactivity_wait(base, Some(Duration::from_secs(120))),
            base
        );
        assert_eq!(
            team_inactivity_wait(base, Some(Duration::from_secs(1_500))),
            Duration::from_secs(1_500)
        );
        assert_eq!(
            team_inactivity_wait(base, Some(Duration::from_secs(999_999))),
            Duration::from_secs(7_200)
        );
    }
}

fn team_inactivity_wait(inactivity: Duration, requested: Option<Duration>) -> Duration {
    inactivity.max(
        requested
            .unwrap_or_default()
            .min(Duration::from_secs(7_200)),
    )
}

fn team_nominal_wait(nominal: Duration, requested: Option<Duration>) -> Duration {
    nominal.max(
        requested
            .unwrap_or_default()
            .min(Duration::from_secs(3_600)),
    )
}

fn env_duration_secs(key: &str) -> Option<Duration> {
    std::env::var(key)
        .ok()
        .and_then(|value| value.parse::<u64>().ok())
        .filter(|value| *value > 0)
        .map(Duration::from_secs)
}

fn env_duration_millis(key: &str, default: Duration) -> Duration {
    std::env::var(key)
        .ok()
        .and_then(|value| value.parse::<u64>().ok())
        .filter(|value| *value > 0)
        .map(Duration::from_millis)
        .unwrap_or(default)
}

#[cfg(test)]
#[path = "live_scenario_runner/tests.rs"]
mod tests;

#[cfg(test)]
mod read_evidence_consumer_tests {
    use super::*;

    #[test]
    fn original_selector_builds_the_registered_runtime_control_envelope() {
        let cases = [
            (
                "live_group_theory_ai_research_simulation",
                "live-group-theory-v1",
            ),
            (
                "live_explicit_team_requirement",
                "live-three-domain-team-v1",
            ),
            ("live_team_projection", "live-three-domain-team-v1"),
            ("live_agent_escalation", "live-agent-escalation-v1"),
            (
                "live_qwen38_large_scale_collaboration",
                "live-large-scale-v1",
            ),
            ("live_one_team_execution", "live-one-team-v1"),
            ("live_small_two_team_collaboration", "live-small-team-v1"),
            ("live_direct_terminal", "live-scenarios-v1"),
            ("live_tool_evidence", "live-scenarios-v1"),
            ("live_minimal_batch_read", "live-batchread-v1"),
            ("u5-read-a", "live-u5-fairness-v1"),
            ("u5-read-b", "live-u5-fairness-v1"),
            (U7_MEMORY, "live-scenarios-v1"),
        ];
        let originals: Vec<_> = cases
                .iter()
                .map(|(selector, _)| json!({"selector":selector,
                    "content":controlled_live_prompt(selector, "original controlled input".into(), None)}))
                .collect();
        // Export the real producer bytes even when a literal contract assertion
        // fails, so the original Runtime parser can witness the same red input.
        if let Some(path) = std::env::var_os("COWD_TEST_HARNESS_CONTROL_OUTPUT") {
            std::fs::write(path, serde_json::to_vec(&originals).unwrap()).unwrap();
        }
        for (selector, expected_corpus) in cases {
            let prompt = "original controlled input";
            let content = originals
                .iter()
                .find(|v| v["selector"] == selector)
                .unwrap()["content"]
                .as_str()
                .unwrap();
            let (line, actual_prompt) = content.split_once('\n').unwrap();
            let control: Value =
                serde_json::from_str(line.strip_prefix("COWD_EVAL_CONTROL ").unwrap()).unwrap();
            assert_eq!(control["corpus_id"], expected_corpus);
            assert_eq!(actual_prompt, prompt);
            assert_eq!(control["temperature_milli"], 0);
            assert_eq!(control["provider_constraint"], "normal");
            if let Some(read) = match selector {
                "u5-read-a" => Some("read:Cargo.toml"),
                "u5-read-b" => Some("read:crates/runtime/Cargo.toml"),
                _ => None,
            } {
                assert_eq!(
                    control["resource_scopes"],
                    json!(["provider", "provider_account", "provider_token_pool", read])
                );
            }
            if selector == U7_MEMORY {
                assert_eq!(
                    control["resource_scopes"],
                    json!(["provider", "provider_account", "provider_token_pool"])
                );
            }
            assert!(control.get("budget_lease_id").is_none());
            assert!(control.get("max_total_tokens").is_none());
        }
    }

    #[test]
    fn research_and_scale_profiles_bind_original_source_obligations() {
        for (corpus, sources) in [
            ("live-group-theory-v1", GROUP_THEORY_SOURCE_PATHS.as_slice()),
            ("live-large-scale-v1", LARGE_SCALE_SOURCE_PATHS.as_slice()),
        ] {
            assert_eq!(
                harness_contract::evaluation::evaluation_fixture_profile(corpus)
                    .unwrap()
                    .observer_resource_grants,
                sources
                    .iter()
                    .map(|path| format!("read:{path}"))
                    .collect::<Vec<_>>()
            );
        }
        for (corpus, scopes) in [
            (
                "live-three-domain-team-v1",
                vec![
                    "read:crates/runtime",
                    "read:crates/memory",
                    "read:crates/gateway",
                ],
            ),
            (
                "live-agent-escalation-v1",
                vec!["read:crates/runtime", "read:crates/gateway"],
            ),
        ] {
            assert_eq!(
                harness_contract::evaluation::evaluation_fixture_profile(corpus)
                    .unwrap()
                    .observer_resource_grants,
                scopes
            );
        }
    }

    #[test]
    fn one_team_requires_all_three_typed_sources() {
        let acceptance = LiveAcceptance::ArchitectureQuality {
            minimum_teams: 1,
            minimum_claimed_cross_team_edges: 0,
            evidence_profile: ArchitectureEvidenceProfile::OneTeamThreeSources,
        };
        let paths = [
            "crates/runtime/src/lib.rs",
            "crates/tools/src/lib.rs",
            "crates/memory/src/lib.rs",
        ];
        assert_eq!(acceptance.read_obligations(), paths);
        let basic = LiveAcceptance::ArchitectureQuality {
            minimum_teams: 1,
            minimum_claimed_cross_team_edges: 0,
            evidence_profile: ArchitectureEvidenceProfile::Basic,
        };
        assert!(basic.read_obligations().is_empty());
        let mut page = crate::facet_gate::read_proof_tests::page();
        let original = page.reads[0].clone();
        page.reads.clear();
        let mut expected = BTreeMap::new();
        for path in paths {
            let mut read = original.clone();
            read.path.workspace_relative_path = path.into();
            read.path.repository_relative_path = path.into();
            read.path.observed_revision_or_digest = Some("source-digest".into());
            read.delivered_extent = Some(
                harness_contract::projection::ReadEvidenceExtent::FileLines {
                    start_line: 1,
                    line_count: 4,
                    total_lines: 4,
                    ends_with_newline: true,
                    body_sha256: "source-digest".into(),
                    body_bytes: 10,
                    source_omitted: false,
                },
            );
            expected.insert(path.to_string(), read.path.clone());
            page.reads.push(read);
        }
        let mut proof =
            crate::facet_gate::ReadEvidencePages::new("graph", "session", "turn", expected);
        proof.accept(page).unwrap();
        let valid = json!({"read_evidence":proof.report()});
        let coverage = |timeline: &Value| {
            let result = acceptance.evaluate("answer", timeline, &[], None, "graph");
            result
                .checks
                .into_iter()
                .find(|check| check["name"] == "runtime_attested_complete_source_coverage")
                .unwrap()
        };
        assert_eq!(coverage(&valid)["passed"], true);
        assert_eq!(coverage(&valid)["required"], 3);
        // E1/E2 authenticates delivered content windows; U4 adds all-three
        // coverage, not a new whole-file or history-completeness requirement.
        let mut partial = valid.clone();
        partial["read_evidence"]["pages"][0]["reads"][2]["delivered_extent"]["start_line"] =
            json!(2);
        partial["read_evidence"]["pages"][0]["reads"][2]["delivered_extent"]["line_count"] =
            json!(1);
        partial["read_evidence"]["pages"][0]["reads"][2]["delivered_extent"]["source_omitted"] =
            json!(true);
        assert_eq!(coverage(&partial)["passed"], true);
        for fault in ["missing", "repository", "undelivered"] {
            let mut changed = valid.clone();
            let reads = &mut changed["read_evidence"]["pages"][0]["reads"];
            match fault {
                "missing" => {
                    reads.as_array_mut().unwrap().pop();
                }
                "repository" => reads[2]["path"]["repository_id"] = json!("foreign"),
                "undelivered" => reads[2]["body_delivered"] = json!(false),
                _ => unreachable!(),
            }
            assert_eq!(
                crate::facet_gate::collect_read_paths(&changed["read_evidence"]).len(),
                2,
                "{fault}"
            );
            assert_eq!(coverage(&changed)["passed"], false, "{fault}");
        }
    }

    #[test]
    fn read_expectation_uses_frozen_workspace_instead_of_harness_source_repo() {
        let root = tempfile::tempdir().unwrap();
        std::fs::write(
            root.path().join("Cargo.toml"),
            "[workspace.package]\nversion=\"0.0.37\"\n",
        )
        .unwrap();
        let expected = preregister_read_paths_at(root.path(), vec!["Cargo.toml"]).unwrap();
        let canonical = root.path().canonicalize().unwrap();
        let workspace = format!(
            "workspace:{:x}",
            Sha256::digest(canonical.to_string_lossy().as_bytes())
        );
        assert_eq!(expected["Cargo.toml"].workspace_id, workspace);
        assert_eq!(expected["Cargo.toml"].workspace_relative_path, "Cargo.toml");
        assert_ne!(expected["Cargo.toml"].repository_id, "cowd-dev");
        assert!(
            preregister_read_paths_at(&root.path().join("missing"), vec!["Cargo.toml"]).is_err()
        );
    }

    /// Replays an immutable page produced by the registered Gateway handler.
    /// The expected canonical identity must be supplied separately from the
    /// producer's pre-query registration, never extracted from this page.
    #[test]
    #[ignore = "requires original handler page and independent pre-query workspace registration"]
    fn actual_handler_root_partial_page_reaches_both_read_consumers() {
        let page_path = std::env::var_os("COWD_E2_HANDLER_PAGE")
            .expect("original registered-handler page path required");
        let expected_path = std::env::var_os("COWD_E2_HANDLER_EXPECTED_PATH")
            .expect("independent pre-query WorkspacePathIdentity registration required");
        let declared_digest =
            std::env::var("COWD_E2_HANDLER_PAGE_SHA256").expect("original page SHA256 required");
        let raw = std::fs::read(page_path).expect("original handler page must be readable");
        let actual_digest = format!("{:x}", Sha256::digest(&raw));
        assert_eq!(
            actual_digest, declared_digest,
            "original page bytes changed"
        );
        let expected: harness_contract::context::WorkspacePathIdentity = serde_json::from_slice(
            &std::fs::read(expected_path)
                .expect("original independent registration must be readable"),
        )
        .expect("existing WorkspacePathIdentity registration, not a new DTO");
        // Original fixture input, fixed before either consumer sees the page.
        assert_eq!(expected.repository_id, "read-repository");
        assert_eq!(expected.workspace_relative_path, "src/a.rs");
        assert_eq!(expected.repository_relative_path, "src/a.rs");
        assert!(!expected.workspace_id.is_empty());
        assert_eq!(
            expected.object_kind,
            harness_contract::context::WorkspaceObjectKind::File
        );
        let page: harness_contract::projection::ReadEvidencePage =
            serde_json::from_slice(&raw).expect("actual registered-handler typed page");
        assert_eq!(
            page.reads.len(),
            1,
            "this original page proves one Root delivery only"
        );
        assert!(matches!(
            page.reads[0].recipient,
            harness_contract::projection::ReadEvidenceRecipient::Root { .. }
        ));
        assert!(matches!(
            page.reads[0].delivered_extent,
            Some(
                harness_contract::projection::ReadEvidenceExtent::FileLines {
                    start_line: 2,
                    line_count: 1,
                    total_lines: 4,
                    source_omitted: true,
                    ..
                }
            )
        ));

        let mut observed = crate::facet_gate::ReadEvidencePages::new(
            "read-graph",
            "read-session",
            "read-turn",
            BTreeMap::from([("src/a.rs".to_string(), expected.clone())]),
        );
        observed
            .accept(page.clone())
            .expect("original page must match independently registered scope");
        assert!(observed.satisfied(), "{:?}", observed.report());
        let mut wrong_repository = expected;
        wrong_repository.repository_id = "foreign-repository".into();
        let mut foreign = crate::facet_gate::ReadEvidencePages::new(
            "read-graph",
            "read-session",
            "read-turn",
            BTreeMap::from([("src/a.rs".to_string(), wrong_repository)]),
        );
        foreign.accept(page).unwrap();
        let mut checks = Vec::new();
        for acceptance in consumers() {
            for (proof, read_expected) in [(&observed, true), (&foreign, false)] {
                // The page contains read proof, not a Root business outcome.
                // Do not invent a Succeeded event to promote this evidence.
                let timeline = json!({"events":[],"read_evidence":proof.report()});
                let result = acceptance.evaluate("answer", &timeline, &[], None, "read-graph");
                let read_check = result
                    .checks
                    .iter()
                    .find(|check| {
                        matches!(
                            check["name"].as_str(),
                            Some("tool_evidence" | "read_receipt:src/a.rs")
                        )
                    })
                    .expect("actual consumer must emit its read requirement");
                assert_eq!(read_check["passed"], read_expected);
                assert!(
                    !result.passed,
                    "read evidence alone cannot certify Root business success"
                );
                assert!(result
                    .checks
                    .iter()
                    .any(|check| check["name"] == "root_business_outcome_succeeded"
                        && check["passed"] == false));
                checks.push(read_check.clone());
            }
        }
        println!(
            "E2_ACTUAL_HANDLER_READ_REPLAY:{}",
            json!({
                "page_sha256":actual_digest,"consumer_read_checks":checks,
                "scope":"original Root partial read only","root_business_success_claimed":false,
                "agent_or_batch_leaf_claimed":false,
            })
        );
    }

    fn timeline() -> Value {
        // A durable Outcome event carries the verified business conclusion.
        // Without it the business verdict is Unknown, so a synthetic success
        // event has to state the durable conclusion it is standing for: a
        // satisfied verdict, the committed terminal conclusion, and an
        // acceptance evaluation whose obligation ledger is Evaluated with an
        // empty unresolved set.  Only the fixture changes here - the consumer
        // predicates keep the S6 invariant that an unreadable verified
        // conclusion is Unknown, never a success.
        json!({"events":[{
            "kind":"runtime.outcome.recorded.v1","status":"succeeded",
            "payload":{"identity":{"execution_graph_ref":"graph","execution_scope":"session"},"terminal":{"class":"succeeded"},
                      "verified":{"verdict":"satisfied","reason":"satisfied",
                                  "basis":[{"kind":"goal_conclusion","reference":"synthesize:graph"},
                                           {"kind":"acceptance_evaluation","reference":"satisfied"}]}}
        }]})
    }

    fn consumers() -> [LiveAcceptance; 2] {
        [
            LiveAcceptance::RequiresToolEvidence {
                tool_name: "read_file",
                target_path: "src/a.rs",
            },
            LiveAcceptance::Facet {
                facet_id: "read",
                capability: "actual content",
                required_read_paths: &["src/a.rs"],
                answer_contains: &["answer"],
                keep_unresolved_ok: true,
            },
        ]
    }

    fn with_proof() -> Value {
        let page = crate::facet_gate::read_proof_tests::page();
        let mut proof = crate::facet_gate::ReadEvidencePages::new(
            "graph",
            "session",
            "turn",
            BTreeMap::from([("src/a.rs".to_string(), page.reads[0].path.clone())]),
        );
        proof.accept(page).unwrap();
        let mut value = timeline();
        value["read_evidence"] = proof.report();
        value
    }

    #[test]
    fn both_consumer_predicates_accept_typed_partial_and_reject_preview_parent_and_crosscut() {
        for acceptance in consumers() {
            let valid = with_proof();
            let result = acceptance.evaluate("answer", &valid, &[], None, "graph");
            assert!(result.passed, "{:?}", result.checks);
            let mut preview = timeline();
            preview["events"].as_array_mut().unwrap().push(json!({
                "kind":"tool.invocation.completed","status":"completed",
                "payload":{"status":"completed","tool_name":"tool_orchestrate","is_error":false,"invocation_id":"parent","tool_call_id":"parent","input_preview":"{\"path\":\"src/a.rs\"}"}
            }));
            assert!(
                !acceptance
                    .evaluate("answer", &preview, &[], None, "graph")
                    .passed
            );
            for fault in ["parent", "repository", "epoch", "grade", "body"] {
                let mut changed = with_proof();
                let page = &mut changed["read_evidence"]["pages"][0];
                match fault {
                    "parent" => page["reads"] = json!([]),
                    "repository" => page["reads"][0]["path"]["repository_id"] = json!("foreign"),
                    "grade" => page["reads"][0]["grade"] = json!("agent_channel_send"),
                    "body" => page["reads"][0]["body_delivered"] = json!(false),
                    "epoch" => {
                        let mut next = page.clone();
                        next["source_mutation_epoch"] = json!(1);
                        next["next_after_sequence"] = json!(5);
                        next["reads"] = json!([]);
                        changed["read_evidence"]["pages"]
                            .as_array_mut()
                            .unwrap()
                            .push(next);
                    }
                    _ => unreachable!(),
                }
                assert!(
                    !acceptance
                        .evaluate("answer", &changed, &[], None, "graph")
                        .passed,
                    "{fault}"
                );
            }
        }
    }

    #[test]
    fn non_read_tool_receipt_and_answer_requirements_remain_independent() {
        let mut value = timeline();
        value["events"].as_array_mut().unwrap().push(json!({
            "kind":"tool.invocation.completed","status":"completed",
            "payload":{"status":"completed","tool_name":"edit","is_error":false,"invocation_id":"write","tool_call_id":"write","input_preview":"{\"path\":\"src/a.rs\"}"}
        }));
        let write = LiveAcceptance::RequiresToolEvidence {
            tool_name: "edit",
            target_path: "src/a.rs",
        };
        assert!(write.evaluate("answer", &value, &[], None, "graph").passed);
        assert!(!write.evaluate("", &value, &[], None, "graph").passed);
        for acceptance in consumers() {
            assert!(
                !acceptance
                    .evaluate("", &with_proof(), &[], None, "graph")
                    .passed
            );
        }
    }
}

#[cfg(test)]
mod scenario_tool_advertisement_tests {
    use std::collections::BTreeSet;

    /// The scenario prompts used to hand-write their tool allow-list, and that
    /// list had drifted to advertise names the runtime had already removed
    /// (`read_many`, `glob_many`, ...) - the same class of hand-written list that
    /// caused the V1 regression, and one that could mask a real "tool not
    /// reachable" failure. This pins every advertised name to the live catalog.
    #[test]
    fn scenario_prompts_only_advertise_tools_the_runtime_exposes() {
        let catalog = tools::mvp_tool_specs()
            .into_iter()
            .map(|spec| spec.name)
            .collect::<BTreeSet<_>>();
        // Runtime-owned read-only tools that live outside the built-in catalog.
        let runtime_readonly = ["read_ref", "context_retrieve", "evidence_retrieve"];
        let source = include_str!("live_scenario_runner.rs");
        // Escaped so this test's own source does not contain the literal it scans for.
        let anchor = "\u{53ef}\u{7528}\u{5de5}\u{5177}\u{ff1a}";
        let mut checked = 0_usize;
        for line in source.lines() {
            let Some(rest) = line.split(anchor).nth(1) else {
                continue;
            };
            let list = rest.split('。').next().unwrap_or("");
            for name in list
                .split('、')
                .map(str::trim)
                .filter(|name| !name.is_empty())
            {
                assert!(
                    catalog.contains(name) || runtime_readonly.contains(&name),
                    "a scenario prompt advertises `{name}`, which the runtime does not expose"
                );
                checked += 1;
            }
        }
        assert!(
            checked >= 7,
            "expected to validate the scenario tool lists, checked {checked}"
        );
    }
}

#[cfg(test)]
mod source_metadata_owner_tests {
    use super::*;

    #[test]
    fn u5_source_metadata_is_optional_and_actual_owner_stays_required() {
        let raw = json!({
            "nonce": "a".repeat(64), "launcher_pid": 1, "launcher_start": 1,
            "pid": 2, "starttime": 2, "listener_inode": 3, "port": 12345,
            "namespace": "owned-run", "base_url": "http://127.0.0.1:12345/",
            "runtime_dev": 4, "runtime_ino": 5
        });
        let host: U5Host = serde_json::from_value(raw.clone()).unwrap();
        assert!(host.candidate.is_none());
        assert!(host.source_sha256.is_none());
        assert!(host.binding()["candidate"].is_null());
        let mut owner = host.owner();
        assert!(u5_valid_owner(&owner, &host.base_url));
        owner.pid = 0;
        assert!(!u5_valid_owner(&owner, &host.base_url));
        let mut observed = raw.clone();
        observed["image_sha256"] = json!("not-a-process-identity");
        observed["harness_sha256"] = json!(null);
        observed["exe_dev"] = json!("unavailable");
        let observed_host: U5Host = serde_json::from_value(observed).unwrap();
        assert_eq!(observed_host.owner(), host.owner());
        assert!(observed_host.binding().get("image_sha256").is_none());
        assert!(observed_host.binding().get("harness_sha256").is_none());
        let mut explicit = raw;
        explicit["candidate"] = json!("d".repeat(40));
        explicit["source_sha256"] = json!("e".repeat(64));
        let host: U5Host = serde_json::from_value(explicit.clone()).unwrap();
        assert_eq!(host.binding()["candidate"], explicit["candidate"]);
        assert_eq!(host.binding()["source_sha256"], explicit["source_sha256"]);
    }
}
