//! Repetition and stall supervision for tool execution.
//!
//! A live one-team run spent 105 minutes producing 4 tasks that never left
//! `running`. The durable journal shows why: 150 failed tool invocations, of
//! which the same two errors repeat. `task_review` failed 30+ times with a
//! byte-identical `execution graph ... does not exist`, and `read_ref` failed
//! with `invalid MCP tool name` - and the model saw every one of them, 179
//! occurrences of the same text in its context envelopes. Knowing was not
//! enough: nothing told it that retrying the same call could not help, and
//! nothing told the Runtime to stop re-dispatching it.
//!
//! The framework already had repetition supervision, keyed on
//! `program|task|mode` (`agentic/execution/dispatch.rs`). It could not see this
//! loop for two reasons: every replan mints a new graph, so the key changes on
//! every iteration; and the mechanism governs *dispatch deferral*, not
//! *execution failure*. A content-addressed key with the right event type is
//! what was missing.
//!
//! Three questions decide whether this is safe, and each has a concrete answer:
//!
//! 1. **Does the key survive replanning?** A content hash does not, because the
//!    model rewords its call. The key is therefore the tool name plus a
//!    normalized error signature, which is invariant under rewording.
//! 2. **Does it kill legitimate retries?** It would, so only *deterministic*
//!    failures count. `Timeout` and `Panic` describe a transient condition and
//!    are excluded; a permission denial is deterministic but the model can fix
//!    it, so the breaker reports it without blocking.
//! 3. **Who lifts the breaker?** Progress does. Any accepted task transition
//!    clears the ledger, so a breaker can never outlive the state it was filed
//!    under.
//!
//! Nothing here forbids an action. A tripped breaker converts a repeat
//! invocation into a diagnosis, which is the framework stating what it already
//! knows and leaving the judgment to the model.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::OnceLock;

use crate::tool_invocation::ToolFailureKind;

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct RepetitionScope(String);

impl RepetitionScope {
    pub(crate) fn in_namespace(self, namespace: &str) -> Self {
        Self(serde_json::json!(["runtime", namespace, self.0]).to_string())
    }

    pub fn turn(session_id: &str, turn_id: &str) -> Self {
        Self(serde_json::json!(["turn", session_id, turn_id]).to_string())
    }

    pub fn execution(session_id: &str, execution_id: &str) -> Self {
        Self(serde_json::json!(["execution", session_id, execution_id]).to_string())
    }

    pub fn reader(session_id: Option<&str>, agent_id: Option<&str>) -> Self {
        Self(serde_json::json!(["reader", session_id, agent_id]).to_string())
    }
}

impl std::fmt::Display for RepetitionScope {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.0.fmt(formatter)
    }
}

/// Consecutive identical failures tolerated before the breaker trips. The
/// second failure is already evidence that retrying changes nothing, so the
/// default is deliberately lower than the dispatch-starvation bound.
pub(crate) fn repetition_bound() -> usize {
    std::env::var("COWD_TOOL_REPETITION_LIMIT")
        .ok()
        .and_then(|value| value.trim().parse::<usize>().ok())
        .filter(|value| *value > 0)
        .unwrap_or(2)
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct RepetitionState {
    count: usize,
    signature: String,
    /// Whether the cause named something the model could not have put in its own
    /// input. Only these causes may refuse a call that differs in wording.
    state_derived: bool,
    /// First proven pre-effect failure receipt for this exact semantic call.
    /// Process-local optimization only; the durable invocation receipt is authoritative.
    pre_effect_receipt: Option<(ToolFailureKind, String)>,
}

fn repetition_ledger() -> &'static std::sync::Mutex<BTreeMap<String, RepetitionState>> {
    static LEDGER: OnceLock<std::sync::Mutex<BTreeMap<String, RepetitionState>>> = OnceLock::new();
    LEDGER.get_or_init(|| std::sync::Mutex::new(BTreeMap::new()))
}

/// The namespaces this ledger is divided into, and the one place each is spelled.
///
/// Four questions are asked of one map, and each used to write its own prefix as a
/// string literal at every construction and read site. That is how a clear rule
/// drifts: `clear_failure_breakers` preserves the successful-repeat count across a
/// Task accept because a call issued ten times must still reach its block bound, and
/// it spelled that exception as `key.starts_with("repeat:")`. When the refused-frame
/// namespace was added it answered the same question - a call that never produced a
/// side effect - but it was not in the exception, so an accept silently reset the
/// count and a model could re-send one malformed frame two at a time forever, as long
/// as a Task was accepted in between. Deriving the prefix and the clear rule from one
/// enum makes that class of drift impossible to introduce quietly.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum LedgerNamespace {
    /// The same call again, after it failed to execute.
    Call,
    /// The same dead end again, however the model rewords its prose.
    Cause,
    /// The same *successful* call, counted in total rather than as a streak.
    Repeat,
    /// The same *refused* frame, counted before it ever reached an executor.
    Refused,
}

impl LedgerNamespace {
    /// The literal prefix. Every key in the ledger starts with one of these, and
    /// nothing else may.
    pub(crate) const fn prefix(self) -> &'static str {
        match self {
            Self::Call => "call:",
            Self::Cause => "cause:",
            Self::Repeat => "repeat:",
            Self::Refused => "refused:",
        }
    }

    /// Assemble one key. The discriminator is an input hash, an error signature, or
    /// whatever else separates two entries inside the namespace.
    pub(crate) fn key(
        self,
        turn_id: &RepetitionScope,
        tool_name: &str,
        discriminator: &str,
    ) -> String {
        format!("{}{turn_id}:{tool_name}:{discriminator}", self.prefix())
    }

    /// The prefix every key of one namespace under one turn and tool shares, for
    /// range scans.
    pub(crate) fn scan_prefix(self, turn_id: &RepetitionScope, tool_name: &str) -> String {
        format!("{}{turn_id}:{tool_name}:", self.prefix())
    }

    /// Whether a Task accept preserves this namespace.
    ///
    /// An accept is durable progress, and progress invalidates a failure breaker: a
    /// call that failed before the accept must not be suppressed by it. It says
    /// nothing about a protocol count, because a call that was refused never reached
    /// an executor and a call that succeeded and returned the same bytes did not
    /// change anything either. Those two keep counting across an accept for the same
    /// reason: the model really did emit them that many times.
    pub(crate) const fn survives_failure_breaker_clear(self) -> bool {
        matches!(self, Self::Repeat | Self::Refused)
    }
}

/// Every namespace, so a clear rule can be written against all of them at once.
pub(crate) const LEDGER_NAMESPACES: [LedgerNamespace; 4] = [
    LedgerNamespace::Call,
    LedgerNamespace::Cause,
    LedgerNamespace::Repeat,
    LedgerNamespace::Refused,
];

/// How many recent calls the pattern window holds.
const PATTERN_WINDOW: usize = 12;

/// How many of those may be the same tool before the window is a loop.
///
/// The per-input bound cannot see a model that rotates: one live run read eight
/// different artifacts in rotation, every single input staying under its own
/// bound of six, so no breaker fired while the turn made no progress. The
/// stagnation monitor saw it and stopped the run; the framework's own guard did
/// not. A pattern bound closes that gap without touching the per-input one.
const PATTERN_DOMINANCE: usize = 9;

/// Recent tool names for one turn, oldest first.
fn pattern_window(
    turn_id: &RepetitionScope,
) -> &'static std::sync::Mutex<BTreeMap<String, Vec<String>>> {
    static WINDOWS: OnceLock<std::sync::Mutex<BTreeMap<String, Vec<String>>>> = OnceLock::new();
    WINDOWS.get_or_init(|| std::sync::Mutex::new(BTreeMap::new()))
}

/// Record one call in the turn's pattern window and report whether that tool now
/// dominates it.
///
/// Dominance, not identity: the inputs may all differ and the turn is still
/// going nowhere, which is precisely the case the per-input ledger is blind to.
pub fn observe_call_pattern(turn_id: &RepetitionScope, tool_name: &str) -> bool {
    let mut windows = pattern_window(turn_id)
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let window = windows.entry(turn_id.to_string()).or_default();
    window.push(tool_name.to_string());
    if window.len() > PATTERN_WINDOW {
        let excess = window.len() - PATTERN_WINDOW;
        window.drain(..excess);
    }
    let occurrences = window.iter().filter(|name| *name == tool_name).count();
    occurrences >= PATTERN_DOMINANCE
}

/// Record one `state_inspect` read and report whether it returned the revision it
/// returned last time.
///
/// A model waiting for a worker polls. Each poll pulls the whole state back into
/// context, and because the state carries the program revision the bytes are never
/// identical, so the duplicate-result stub cannot see a repeat - one live run issued
/// the same `state_inspect` on one `task_ref` eleven times, another ten, and every
/// one of them re-sent the full state.
///
/// The revision is the progress signal Runtime already owns. Unchanged revision
/// means unchanged state, whatever the model asked about, so the honest thing to say
/// is not "you repeated yourself" but "nothing moved, and here is the cheap way to
/// ask next time". `state_inspect` already answers `{unchanged: true, revision}` in a
/// few bytes when the caller passes `after_revision`; this is what tells the caller
/// that parameter exists.
/// The one table of last-seen revisions. Two `static` items in two functions would
/// be two different tables, and the clear would silently not clear.
fn inspection_memory() -> &'static std::sync::Mutex<BTreeMap<String, String>> {
    static LAST_REVISION: OnceLock<std::sync::Mutex<BTreeMap<String, String>>> = OnceLock::new();
    LAST_REVISION.get_or_init(|| std::sync::Mutex::new(BTreeMap::new()))
}

pub fn record_unchanged_inspection(
    turn_id: &RepetitionScope,
    input_hash: &str,
    state_token: &str,
) -> bool {
    let seen = inspection_memory();
    let key = format!("inspect:{turn_id}:{input_hash}");
    let mut seen = seen
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    match seen.get(&key) {
        Some(previous) if previous == state_token => true,
        _ => {
            seen.insert(key, state_token.to_string());
            false
        }
    }
}

/// The one table of reads already served. Two `static` items in two functions would
/// be two different tables, and the clear would silently clear nothing.
fn served_reads() -> &'static std::sync::Mutex<BTreeMap<String, usize>> {
    static SERVED: OnceLock<std::sync::Mutex<BTreeMap<String, usize>>> = OnceLock::new();
    SERVED.get_or_init(|| std::sync::Mutex::new(BTreeMap::new()))
}

/// Count one read of an immutable reference and report whether it is a repeat.
///
/// `read_ref` answers from durable content, so the same reference at the same paging
/// position has the same answer forever. One live run issued the identical
/// `{"limit": 64, "reference": "artifact:..."}` six times, and the byte-identical
/// result stub never fired - a paged read is not byte-identical across calls once the
/// envelope carries a cursor or a receipt id.
///
/// This is not the revision-based stall check: an immutable reference has no
/// revision to compare, so "already served" is the whole observation.
pub fn record_repeated_read(scope: &RepetitionScope, key: &str) -> bool {
    served_read_count(scope, key) > 1
}

/// The running count of this exact read, after recording this one.
///
/// `2` is the ask that gets the cheap answer: the first read served the content,
/// the second is told it already has it, and the third and later are served again.
/// Answering every repeat is what trapped a model - a hint is not a substitute for
/// content it needs in order to write what it is writing.
pub fn served_read_count(scope: &RepetitionScope, key: &str) -> usize {
    let entry_key = format!("served:{scope}:{key}");
    let mut served = served_reads()
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let count = served.entry(entry_key).or_insert(0);
    *count = count.saturating_add(1);
    *count
}

/// Forget one scope's served reads, so a later turn or Agent starts clean.
pub fn clear_served_reads(scope: &RepetitionScope) {
    let needle = format!("served:{scope}:");
    served_reads()
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .retain(|key, _| !key.starts_with(&needle));
}

/// Forget one turn's inspection memory, so a later turn starts clean.
pub fn clear_inspection_memory(turn_id: &RepetitionScope) {
    let seen = inspection_memory();
    let needle = format!("inspect:{turn_id}:");
    seen.lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .retain(|key, _| !key.starts_with(&needle));
}

/// Forget one turn's pattern window, so a later turn starts clean.
pub fn clear_call_pattern(turn_id: &RepetitionScope) {
    pattern_window(turn_id)
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .remove(&turn_id.0);
}

/// Consecutive identical **successful** calls tolerated before the model is told
/// the call is not producing new information.
///
/// The existing ledgers answer two questions - "the same call again" and "the
/// same dead end again" - and both key on *consecutive* evidence. Neither can see
/// the shape a real loop takes inside an Agentic Program: the same call repeated
/// across attempts. Run one20 issued 458 tool calls of which only 179 were
/// distinct, and 31 byte-identical `state_inspect` point queries spread over five
/// agent graphs, because every re-dispatch opens a new graph and resets every
/// streak counter. Nothing refused, nothing nudged, nothing even measured it.
///
/// This is a total count within the turn, not a streak. The default matches
/// `loop_nudge_after` so the two guards speak with one voice.
pub(crate) fn repeated_call_bound() -> usize {
    std::env::var("COWD_TOOL_REPEAT_LIMIT")
        .ok()
        .and_then(|value| value.trim().parse::<usize>().ok())
        .filter(|value| *value > 0)
        .unwrap_or(3)
}

/// Count one successful call and return the running total once it reaches the
/// bound.
///
/// Returns `Some(count)` on the call that reaches the bound and on every call
/// after it, so the caller can decide whether to say it once or every time.
/// The cumulative count at which an identical call stops being dispatched.
///
/// Deliberately above `repeated_call_bound`, so the model is told first and
/// refused second. Run one23 was diagnosed eight times and issued the same
/// `read_ref` twenty-one times anyway: a diagnosis the model can ignore is not a
/// bound. The refusal path is the one this module already uses for deterministic
/// failures, and it is the only thing in the framework that has ever actually
/// stopped a loop.
pub(crate) fn repeated_call_block_bound() -> usize {
    repeated_call_block_bound_for("", "{}")
}

/// The block bound for one tool.
///
/// A wait is not a loop. `state_inspect` point queries are how a model polls for a
/// worker to advance, and the documented primitive for that
/// (`wait_for_workers: true`) is already exempt from the streak guard. Run one28
/// polled a Task thirteen times, was refused thirteen times, and kept polling -
/// the bound was stopping the symptom while the model still had nowhere to wait.
/// Polling therefore gets four times the diagnostic bound rather than two, which
/// is a bound and not a licence: the turn still ends, and the scenario timeout
/// still applies.
pub(crate) fn repeated_call_block_bound_for(tool_name: &str, input: &str) -> usize {
    // `state_inspect(wait_for_workers: true)` is the documented wait: the model
    // parks on it until a worker moves, so an unchanged answer is its normal
    // contract and it earns the wider bound. A point lookup of one entry is a
    // different thing entirely - one live run polled `{"query": "task:..."}`
    // five times with nothing in flight while the wider bound let it keep
    // going to twelve, and the stagnation monitor stopped the run first.
    let multiplier = if tool_name == "state_inspect" && input_declares_wait_for_workers(input) {
        4
    } else {
        2
    };
    std::env::var("COWD_TOOL_REPEAT_BLOCK_LIMIT")
        .ok()
        .and_then(|value| value.trim().parse::<usize>().ok())
        .filter(|value| *value > 0)
        .unwrap_or_else(|| repeated_call_bound().saturating_mul(multiplier))
}

/// Report a counter written under one turn and read under another.
///
/// The writer keys on the turn backend's `state.turn_id`; the reader keys on
/// `ConversationRuntime::active_turn_id()`, which falls back to the session id
/// when the input stream holds no active turn. When those two disagree the
/// breaker is blind to the very loop it exists to stop, and nothing in the run
/// says so. This makes the disagreement loud instead of silent.
pub fn trace_repeated_call_key_mismatch(
    writer_turn_id: &RepetitionScope,
    reader_turn_id: &RepetitionScope,
    tool_name: &str,
    input_hash: &str,
) {
    if writer_turn_id != reader_turn_id {
        tracing::warn!(
            %writer_turn_id,
            %reader_turn_id,
            tool_name,
            input_hash,
            "repeated-call key mismatch: the counter is written under one turn and read under another, so this loop cannot be bounded"
        );
    }
}

/// Whether this input asks Runtime to wait for workers.
///
/// Same question `call_declares_wait_for_workers` answers for a `ModelToolCall`,
/// asked of the raw input string so the breaker can consult it before the call
/// is admitted. An unparseable input is not a wait.
fn input_declares_wait_for_workers(input: &str) -> bool {
    serde_json::from_str::<serde_json::Value>(input)
        .ok()
        .and_then(|value| {
            value
                .get("wait_for_workers")
                .and_then(serde_json::Value::as_bool)
        })
        .unwrap_or(false)
}

/// The one place a repeated-call key is assembled.
///
/// It was written twice in this file and derived a third time by each caller,
/// which is how a counter can be written under one turn and read under another:
/// a live run showed the same `read_ref` dispatched eight times, refused, then
/// dispatched again eighty milliseconds later. One assembly makes that drift
/// impossible rather than merely unlikely.
fn repeated_call_key(turn_id: &RepetitionScope, tool_name: &str, input_hash: &str) -> String {
    LedgerNamespace::Repeat.key(turn_id, tool_name, input_hash)
}

/// Count one frame Runtime refused before dispatch, under its own namespace.
///
/// A refused frame must be answered in-step so the model can fix it, and it
/// must also be bounded so a model that cannot fix it does not spin. Those are
/// two different obligations and this counter exists for the second: the first
/// identical refusal is answered, the second fails closed. It deliberately does
/// not share the per-input ledger - a frame that was never dispatched has no
/// business consuming the bound of a call that might later succeed.
pub fn record_refused_frame(turn_id: &RepetitionScope, tool_name: &str, input: &str) -> usize {
    let key = LedgerNamespace::Refused.key(
        turn_id,
        tool_name,
        &crate::tool_invocation::stable_hash(input),
    );
    let mut ledger = repetition_ledger()
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let entry = ledger.entry(key).or_default();
    entry.count = entry.count.saturating_add(1);
    entry.count
}

/// The cumulative count so far, without recording a new call.
pub fn repeated_call_count(turn_id: &RepetitionScope, tool_name: &str, input_hash: &str) -> usize {
    let key = repeated_call_key(turn_id, tool_name, input_hash);
    repetition_ledger()
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .get(&key)
        .map_or(0, |entry| entry.count)
}

pub fn record_repeated_call(
    turn_id: &RepetitionScope,
    tool_name: &str,
    input_hash: &str,
) -> Option<usize> {
    let key = repeated_call_key(turn_id, tool_name, input_hash);
    let mut ledger = repetition_ledger()
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let entry = ledger.entry(key).or_default();
    entry.count = entry.count.saturating_add(1);
    let count = entry.count;
    (count >= repeated_call_bound()).then_some(count)
}

/// A retryable failure is not a repetition. Timeouts and panics describe a
/// transient condition, so they never count toward the breaker; a permission
/// denial is deterministic but actionable, so it is reported rather than
/// blocked.
fn counts_toward_breaker(kind: ToolFailureKind) -> bool {
    matches!(
        kind,
        ToolFailureKind::ExecutionError | ToolFailureKind::Unknown
    )
}

/// Normalize an error message into a signature.
///
/// Identifiers are replaced because the message names the thing that died - the
/// graph id, the artifact id - and those change on every replan while the cause
/// does not. Masking is what makes the same failure recognizable across replans
/// and across the model rewording its call.
///
/// A hex run containing a digit is an identifier; a hex run without one is
/// prose. Masking only decimal digits is not enough (`run:abc123` vs
/// `run:9f8e7d` differ in their letters too), and masking every hex run is too
/// much (`execution` would become `#x#ution`, making unrelated causes compare
/// equal and tripping the breaker on the wrong failures). Requiring a digit is
/// what separates the two.
fn error_signature(message: &str) -> String {
    // An identifier is a run of hex characters that is NOT an English word:
    // `run:abc123` is an id, `execution` is prose. Masking every hex run would
    // turn the message into `#x#ution gr#ph` and make two different causes
    // compare equal - which would trip the breaker on unrelated failures.
    //
    // The discriminator is that identifiers contain a digit. `9f8e7d` has one,
    // `execution` does not. So: collect hex runs, and mask only those
    // containing at least one digit.
    let mut signature = String::new();
    let mut run = String::new();
    let flush = |run: &str, signature: &mut String| {
        if run.is_empty() {
            return;
        }
        if is_identifier(run) {
            signature.push('#');
        } else {
            signature.push_str(run);
        }
    };
    for ch in message.chars().take(200) {
        if ch.is_ascii_hexdigit() {
            run.push(ch);
        } else {
            flush(&run, &mut signature);
            run.clear();
            signature.push(ch.to_ascii_lowercase());
        }
    }
    flush(&run, &mut signature);
    // A longer id must not read as a different signature.
    let mut collapsed = String::with_capacity(signature.len());
    let mut prev_hash = false;
    for ch in signature.chars() {
        if ch == '#' {
            if !prev_hash {
                collapsed.push('#');
            }
            prev_hash = true;
        } else {
            collapsed.push(ch);
            prev_hash = false;
        }
    }
    collapsed.split_whitespace().collect::<Vec<_>>().join(" ")
}

pub(crate) const SCOPED_RECOVERY_GUIDANCE: &str = "Use a different valid action or existing durable observations. Report a genuine blocker only through the protocol owned by your current role; do not claim another role's authority.";

/// Semantic input identity: object key order and insignificant whitespace do not
/// make a new invocation. Invalid JSON retains its exact byte identity.
pub(crate) fn semantic_input_hash(input: &str) -> String {
    match serde_json::from_str::<serde_json::Value>(input) {
        Ok(value) => crate::tool_invocation::stable_hash(
            &serde_json::to_string(&value).unwrap_or_else(|_| input.to_string()),
        ),
        Err(_) => crate::tool_invocation::stable_hash(input),
    }
}

fn failed_call_key(turn_id: &RepetitionScope, tool_name: &str, input: &str) -> String {
    LedgerNamespace::Call.key(turn_id, tool_name, &semantic_input_hash(input))
}

/// Only failures proven to precede the effect may skip a later dispatch.
/// Unknown/execution failures may have produced an effect and must retain the
/// ordinary durable reconciliation and repetition-bound semantics.
fn failure_precedes_effect(kind: ToolFailureKind) -> bool {
    matches!(
        kind,
        ToolFailureKind::PermissionDenied
            | ToolFailureKind::ApprovalDenied
            | ToolFailureKind::HookDenied
            | ToolFailureKind::InputContractRejected
    )
}

/// Process-local optimization: retain the first receipt for a deterministic
/// pre-effect failure. A later identical semantic call in this live turn is
/// answered from that receipt instead of dispatch. The RepetitionScope includes
/// the owning RuntimeEventStore namespace; after restart this cache is empty and
/// durable invocation idempotency remains authoritative. This is not a durable
/// repetition ledger.
pub(crate) fn record_failed_call_receipt(
    turn_id: &RepetitionScope,
    tool_name: &str,
    input: &str,
    kind: ToolFailureKind,
    receipt: &str,
) {
    if !failure_precedes_effect(kind) {
        return;
    }
    repetition_ledger()
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .entry(failed_call_key(turn_id, tool_name, input))
        .or_default()
        .pre_effect_receipt
        .get_or_insert_with(|| (kind, receipt.to_string()));
}

/// Return the first receipt only for the same semantic input. The typed kind is
/// retained so the refusal identifies the pre-effect failure being replayed.
pub(crate) fn failed_call_receipt_for(
    turn_id: &RepetitionScope,
    tool_name: &str,
    input: &str,
) -> Option<(ToolFailureKind, String)> {
    repetition_ledger()
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .get(&failed_call_key(turn_id, tool_name, input))
        .and_then(|entry| entry.pre_effect_receipt.clone())
}

/// Record a failure and decide what the next attempt should be told.
///
/// Returns `Some(diagnosis)` when the breaker has tripped: the caller should
/// refuse to re-dispatch the same call and surface the diagnosis instead. The
/// diagnosis names what did not change, because that is the fact the model was
/// missing when it retried.
pub fn record_tool_failure(
    turn_id: &RepetitionScope,
    tool_name: &str,
    input_hash: &str,
    input_refs: &[String],
    kind: ToolFailureKind,
    message: &str,
) -> Option<String> {
    if !counts_toward_breaker(kind) {
        return None;
    }
    // Two ledgers over one failure, answering two different questions.
    //
    // `call:` answers "the same call again". The live journal shows why the input
    // is needed: 106 failed `task_review` calls carried the same input hash but
    // distinct tool call ids, so the model re-decided the same call 106 times
    // rather than retrying one.
    //
    // `cause:` answers "the same dead end again". A key that carries the input
    // cannot answer this, because the model can reword its own prose and buy a
    // fresh attempt - one live run reworded `reason` 28 times over one cause.
    //
    // The two are not interchangeable, and the difference is what makes a refusal
    // safe: a cause the model could not have named in its own input is a
    // runtime-state condition, so no rewording can make it succeed and refusing
    // it refuses nothing that could have worked. A cause the model *did* name is
    // fixable by naming something else, and must not be refused.
    let call_key = LedgerNamespace::Call.key(turn_id, tool_name, input_hash);
    let signature = error_signature(message);
    let cause_key = LedgerNamespace::Cause.key(turn_id, tool_name, &signature);
    let state_derived = state_derived_cause(message, input_refs);
    let mut ledger = repetition_ledger()
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let bound = repetition_bound();
    let call_entry = ledger.entry(call_key).or_default();
    call_entry.count = call_entry.count.saturating_add(1);
    call_entry.signature = signature.clone();
    // The same failure has the same classification under both keys; a refusal that
    // reports `state_derived` from the call entry would otherwise always say false.
    call_entry.state_derived = state_derived;
    let call_count = call_entry.count;
    let cause_entry = ledger.entry(cause_key).or_default();
    cause_entry.count = cause_entry.count.saturating_add(1);
    cause_entry.signature = signature;
    cause_entry.state_derived = state_derived;
    let count = cause_entry.count.max(call_count);
    if count < bound {
        return None;
    }
    // Quote the failure itself. A diagnosis that only says "do not repeat" leaves
    // a model that cannot construct a valid call with nowhere to go: one live run
    // re-sent `{}` to `artifact_publish` twelve times while being told to change
    // the input, because nothing said the input was missing `path`. The schema
    // validator already names the field; repeating its words is the whole fix.
    let first_line = message
        .lines()
        .find(|line| !line.trim().is_empty())
        .unwrap_or_default()
        .trim();
    let detail = if first_line.is_empty() {
        String::new()
    } else {
        format!("\nFramework reported: {first_line}")
    };
    // The sentence has to match what Runtime will actually do. When the cause
    // names something the model could not have put in its own input, changing the
    // wording cannot change the outcome, so a different call to the same tool in
    // this turn is refused too - and saying "a different call will go through"
    // would be a promise Runtime cannot keep.
    let scope = if state_derived {
        "The cause names an object that was not in the input, so no wording of the \
         input can change it: Runtime will not re-dispatch this tool in this turn \
         while the cause stands."
    } else {
        "Runtime will keep re-dispatching a different call; it will not re-dispatch \
         this one."
    };
    Some(format!(
        "This exact failure has now occurred {count} times and the cause has not \
         changed. Re-issuing the same call cannot produce a different result. \
         {SCOPED_RECOVERY_GUIDANCE} {scope}{detail}"
    ))
}

/// Clear the breakers filed under one turn.
///
/// Scoped to a turn rather than clearing the whole map: a global clear is a
/// process-wide side effect, and in a test binary where every test shares one
/// process it wipes breakers another test is mid-way through asserting on. Keys
/// already carry the turn id, so a turn-scoped clear is both sufficient and
/// free of that interference.
/// Whether dispatching this exact call again is refused.
///
/// A diagnosis is advice; a refusal is what stops a loop. When the same call in
/// the same turn has already failed deterministically this many times, Runtime
/// will not run it again, because a deterministic failure cannot start succeeding
/// on the next attempt - one live run re-sent one review call one hundred and
/// twenty-two times for exactly that reason. Transient failures never count, so a
/// retry that can legitimately succeed is never refused.
/// What a refusal is worth recording: the cause it refused and the count that
/// triggered it. A refusal that is only a log line cannot be reconciled with the
/// ledger, and a report built from tool events cannot show that Runtime refused at
/// all - the tool result the model saw was produced without an invocation record.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RefusalRecord {
    pub cause_signature: String,
    pub count: usize,
    pub state_derived: bool,
}

pub fn refusal_for(
    turn_id: &RepetitionScope,
    tool_name: &str,
    input_hash: &str,
) -> Option<RefusalRecord> {
    // A poller legitimately re-issues identical calls while waiting on external
    // progress (`host_backend.rs:2876-2879` exempts them from the loop guard), and
    // the closure tools are the model's last exit - the diagnosis itself directs
    // the model to `objective_complete_request`. Refusing either would contradict
    // the guard's own intent or deadlock the turn.
    if is_exempt_tool(tool_name) {
        return None;
    }
    let bound = repetition_bound();
    let ledger = repetition_ledger()
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    if let Some(entry) = ledger.get(&LedgerNamespace::Call.key(turn_id, tool_name, input_hash)) {
        if entry.count >= bound {
            return Some(RefusalRecord {
                cause_signature: entry.signature.clone(),
                count: entry.count,
                state_derived: entry.state_derived,
            });
        }
    }
    let prefix = LedgerNamespace::Cause.scan_prefix(turn_id, tool_name);
    ledger
        .range(prefix.clone()..)
        .take_while(|(key, _)| key.starts_with(&prefix))
        .find(|(_, entry)| entry.state_derived && entry.count >= bound)
        .map(|(_, entry)| RefusalRecord {
            cause_signature: entry.signature.clone(),
            count: entry.count,
            state_derived: entry.state_derived,
        })
}

pub fn is_dispatch_blocked(turn_id: &RepetitionScope, tool_name: &str, input_hash: &str) -> bool {
    refusal_for(turn_id, tool_name, input_hash).is_some()
}

/// Whether this tool is already blocked in this turn by a recorded cause, independent of the
/// exact input.
///
/// A caller that must decide *before* the model writes the next input cannot name an input
/// hash, so it asks the question the ledger can answer: has this tool reached the bound for a
/// deterministic cause in this turn. The protocol-closure rule needs exactly this, because
/// when the closure action is cause-blocked the protocol cannot be closed by it and
/// re-dispatching it only re-produces the refusal.
pub fn cause_blocked_for_tool(turn_id: &RepetitionScope, tool_name: &str) -> bool {
    if is_exempt_tool(tool_name) {
        return false;
    }
    let bound = repetition_bound();
    let prefix = LedgerNamespace::Cause.scan_prefix(turn_id, tool_name);
    repetition_ledger()
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .range(prefix.clone()..)
        .take_while(|(key, _)| key.starts_with(&prefix))
        .any(|(_, entry)| entry.state_derived && entry.count >= bound)
}

/// Whether a tool is never refused: pollers (waiting on external progress) and the
/// closure tools (the model's exit path).
fn is_exempt_tool(tool_name: &str) -> bool {
    let lower = tool_name.to_ascii_lowercase();
    lower == "process"
        || lower.ends_with("_get_result")
        || lower.ends_with("_poll")
        || lower == "objective_complete_request"
        || lower == "objective_review"
}

/// Whether the cause names something the model could not have put in its own input.
///
/// An identifier in the message that is absent from the input's canonical refs was
/// resolved by Runtime, not sent by the model - so the cause is a state condition,
/// and no rewording of the input can make the call succeed. When the identifier is
/// in the input, the model can name something else, and the call must not be
/// refused.
fn is_identifier(run: &str) -> bool {
    run.len() >= 4 && run.chars().any(|ch| ch.is_ascii_digit())
}

pub(crate) fn runtime_identity_refs(text: &str) -> impl Iterator<Item = &str> {
    const TYPED_PREFIXES: &[&str] = &[
        "run:",
        "graph:",
        "execution-graph:",
        "session-ingress-graph:",
        "task:",
        "agent:",
        "team:",
        "program:",
        "mission:",
        "session:",
        "turn:",
        "artifact://",
        "tool://",
    ];
    text.split_whitespace().flat_map(|raw_token| {
        let token = raw_token.trim_matches(|character: char| "`'\"()[]{}<>,.;".contains(character));
        TYPED_PREFIXES.iter().filter_map(move |prefix| {
            let start = token.find(prefix)?;
            if token[..start]
                .chars()
                .last()
                .is_some_and(|character| character.is_ascii_alphanumeric() || character == '_')
            {
                return None;
            }
            let suffix = &token[start + prefix.len()..];
            let length = suffix
                .find(|character: char| {
                    !(character.is_ascii_alphanumeric() || "_-/.".contains(character))
                })
                .unwrap_or(suffix.len());
            is_identifier(&suffix[..length]).then_some(&token[start..start + prefix.len() + length])
        })
    })
}

/// Whether the cause names something the model could not have put in its own input.
///
/// An identifier in the message that is absent from the input's canonical refs was
/// resolved by Runtime, not sent by the model - so the cause is a state condition,
/// and no rewording of the input can make the call succeed. When the identifier is
/// in the input, the model can name something else, and the call must not be
/// refused. This is the same identifier rule `error_signature` uses, so the
/// classification cannot drift from the signature it is meant to explain.
fn state_derived_cause(message: &str, input_refs: &[String]) -> bool {
    message
        .split_whitespace()
        .take(40)
        .flat_map(runtime_identity_refs)
        .any(|reference| {
            !input_refs
                .iter()
                .any(|input_ref| input_ref.contains(reference))
        })
}

/// Clear the failure breakers filed under one turn, leaving the cumulative
/// repeat counts alone.
///
/// An accept makes a *failure* breaker stale: a call that failed before the accept
/// must not be suppressed by a pre-accept failure. It does nothing to a call that
/// succeeded. Run one25's repeat counter was reset by every accepted Task review,
/// so a call issued ten times never reached the block bound of six and the
/// dispatch was never refused - the diagnostic fired seven times and the model
/// issued the call ten times anyway.
///
/// Progress invalidates a conclusion about failure. It does not invalidate the
/// observation that the same call keeps returning the same bytes.
pub fn clear_failure_breakers(turn_id: &RepetitionScope) {
    let needle = format!(":{turn_id}:");
    repetition_ledger()
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .retain(|key, _| {
            !key.contains(needle.as_str())
                || LEDGER_NAMESPACES.iter().any(|namespace| {
                    key.starts_with(namespace.prefix())
                        && namespace.survives_failure_breaker_clear()
                })
        });
    clear_ignored_refusal(turn_id);
}

/// Turns whose model answered a refusal by issuing the same call again.
///
/// A refusal the model does not read is a refusal that costs a provider round
/// every time it is ignored: run one31 read one file seven times, was refused
/// for the fifth, sixth and seventh, and issued them anyway. The tool plane
/// marks the turn here and the model-step preparation consumes the mark by
/// forcing a text-only step, so the model must conclude instead of re-issuing.
fn ignored_refusal_turns() -> &'static std::sync::Mutex<BTreeSet<String>> {
    static TURNS: OnceLock<std::sync::Mutex<BTreeSet<String>>> = OnceLock::new();
    TURNS.get_or_init(|| std::sync::Mutex::new(BTreeSet::new()))
}

pub fn mark_refusal_ignored(turn_id: &RepetitionScope) {
    ignored_refusal_turns()
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .insert(turn_id.to_string());
}

/// Read and clear the mark: the escalation applies to exactly one step, like
/// every other one-request override in the turn state.
pub fn take_refusal_ignored(turn_id: &RepetitionScope) -> bool {
    ignored_refusal_turns()
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .remove(&turn_id.0)
}

fn clear_ignored_refusal(turn_id: &RepetitionScope) {
    ignored_refusal_turns()
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .remove(&turn_id.0);
}

pub fn clear_turn(turn_id: &RepetitionScope) {
    // Keys carry a type prefix (`call:` / `cause:`) before the turn, so the turn
    // is not at the start of the key.
    let needle = format!(":{turn_id}:");
    repetition_ledger()
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .retain(|key, _| !key.contains(needle.as_str()));
    // The pattern window is keyed by the bare turn id, so it needs its own
    // clear: a turn that inherits the previous turn's window starts already
    // dominant and is refused for work it never did.
    clear_call_pattern(turn_id);
    // Same for the inspection memory: a turn that inherited the previous turn's
    // last-seen revision would be told "nothing moved" about a state it never read.
    clear_inspection_memory(turn_id);
}

/// Clear the breakers filed under one turn, but only for the role that owns it.
///
/// The ledger key is the session turn, and a delegated Agent's graph turn is inside
/// that turn, so a delegated finalize clearing here resets a breaker the root turn
/// is still relying on. One live run cleared the same ledger 48 times inside one
/// turn: the count never grew past the bound, the same failing call was refused 62
/// times, and the loop never closed. Returns whether the clear happened so the
/// boundary can be asserted.
pub fn clear_breakers_for_role(turn_id: &RepetitionScope, owns_root_presentation: bool) -> bool {
    if !owns_root_presentation {
        return false;
    }
    clear_turn(turn_id);
    true
}

/// Clear every breaker. Test-only: production clears one turn at a time.
#[cfg(test)]
pub fn clear_all() {
    repetition_ledger()
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .clear();
}

impl Default for RepetitionState {
    fn default() -> Self {
        Self {
            count: 0,
            signature: String::new(),
            state_derived: false,
            pre_effect_receipt: None,
        }
    }
}

#[cfg(test)]
mod repetition_guard_tests {
    use super::*;

    /// A unique turn id per test.
    ///
    /// The ledger keys on the turn, so two tests sharing one would interfere
    /// exactly as they did before the key carried a turn - and clearing the map
    /// between tests is itself a race, because libtest runs them on parallel
    /// threads. Unique ids make the tests independent by construction, with no
    /// shared reset at all.
    ///
    /// The macro must be invoked in the test body, not inside a shared helper:
    /// `line!()`/`column!()` resolve at the macro's call site, so a helper that
    /// called it once gave every test the same turn and the tests interfered again.
    macro_rules! turn {
        () => {
            &RepetitionScope::turn(
                "guard-test-session",
                concat!("turn-", line!(), "-", column!()),
            )
        };
    }

    #[test]
    fn an_ignored_refusal_mark_is_consumed_by_exactly_one_step() {
        let t = turn!();
        // Nothing marked: nothing to consume.
        assert!(!take_refusal_ignored(t));
        mark_refusal_ignored(t);
        // The first reader consumes it, like every one-request override.
        assert!(take_refusal_ignored(t));
        assert!(
            !take_refusal_ignored(t),
            "the mark must apply to exactly one step"
        );
        // Another turn is unaffected.
        mark_refusal_ignored(t);
        assert!(
            take_refusal_ignored(&RepetitionScope::turn(
                "guard-test-session",
                &format!("{t}-other")
            )) == false
        );
    }

    #[test]
    fn r1_inspection_preserves_execution_partition_with_runtime_namespace() {
        let store = crate::RuntimeEventStore::for_test();
        let first = store.repetition_execution_scope("session-dispatch", "reviewer-first");
        let second = store.repetition_execution_scope("session-dispatch", "reviewer-second");
        let same_execution = store.repetition_execution_scope("session-dispatch", "reviewer-first");
        let turn = store.repetition_scope("session-dispatch", "turn-dispatch");
        let other_store = crate::RuntimeEventStore::for_test();
        let other_runtime =
            other_store.repetition_execution_scope("session-dispatch", "reviewer-first");
        assert_eq!(first, same_execution);
        assert_ne!(first, second);
        assert_ne!(first, turn);
        assert_ne!(first, other_runtime);
        assert!(!record_unchanged_inspection(&first, "input", "answer"));
        assert!(record_unchanged_inspection(
            &same_execution,
            "input",
            "answer"
        ));
        assert!(!record_unchanged_inspection(&second, "input", "answer"));
        assert!(!record_unchanged_inspection(&turn, "input", "answer"));
        assert!(!record_unchanged_inspection(
            &other_runtime,
            "input",
            "answer"
        ));
        clear_inspection_memory(&second);
        clear_inspection_memory(&other_runtime);
        assert!(record_unchanged_inspection(&first, "input", "answer"));
        clear_inspection_memory(&first);
        clear_inspection_memory(&turn);
    }

    #[test]
    fn r1_runtime_namespace_isolates_every_guard_memory_and_clear() {
        let first_store = crate::RuntimeEventStore::for_test();
        let first = first_store.repetition_scope("session-dispatch", "turn-dispatch");
        for _ in 0..repetition_bound() {
            record_tool_failure(
                &first,
                "read_file",
                "input",
                &[],
                ToolFailureKind::ExecutionError,
                "graph run:abc123 is missing",
            );
        }
        record_repeated_call(&first, "read_file", "input");
        assert_eq!(record_refused_frame(&first, "read_file", "{}"), 1);
        for _ in 0..PATTERN_DOMINANCE {
            observe_call_pattern(&first, "read_file");
        }
        assert!(!record_unchanged_inspection(&first, "input", "revision"));
        assert!(!record_repeated_read(&first, "reference"));
        mark_refusal_ignored(&first);
        let second_store = crate::RuntimeEventStore::for_test();
        let second = second_store.repetition_scope("session-dispatch", "turn-dispatch");
        assert_ne!(first, second);
        assert!(!cause_blocked_for_tool(&second, "read_file"));
        assert!(refusal_for(&second, "read_file", "input").is_none());
        assert_eq!(repeated_call_count(&second, "read_file", "input"), 0);
        assert_eq!(record_refused_frame(&second, "read_file", "{}"), 1);
        assert!(!observe_call_pattern(&second, "read_file"));
        assert!(!record_unchanged_inspection(&second, "input", "revision"));
        assert!(!record_repeated_read(&second, "reference"));
        assert!(!take_refusal_ignored(&second));
        clear_failure_breakers(&second);
        clear_breakers_for_role(&second, true);
        clear_served_reads(&second);
        assert!(cause_blocked_for_tool(&first, "read_file"));
        assert_eq!(repeated_call_count(&first, "read_file", "input"), 1);
        assert_eq!(record_refused_frame(&first, "read_file", "{}"), 2);
        assert!(observe_call_pattern(&first, "read_file"));
        assert!(record_unchanged_inspection(&first, "input", "revision"));
        assert!(record_repeated_read(&first, "reference"));
        assert!(take_refusal_ignored(&first));
        clear_turn(&first);
        clear_served_reads(&first);
    }

    #[test]
    fn different_sessions_cannot_consume_or_clear_each_others_guard_state() {
        let first = RepetitionScope::turn("scope-session-first", "same-turn");
        let second = RepetitionScope::turn("scope-session-second", "same-turn");
        for _ in 0..repetition_bound() {
            record_tool_failure(
                &first,
                "read_file",
                "scope-input",
                &[],
                ToolFailureKind::ExecutionError,
                "graph run:abc123 is missing",
            );
        }
        assert!(cause_blocked_for_tool(&first, "read_file"));
        assert!(!cause_blocked_for_tool(&second, "read_file"));
        assert!(refusal_for(&second, "read_file", "scope-input").is_none());
        record_repeated_call(&first, "read_file", "scope-input");
        assert_eq!(repeated_call_count(&second, "read_file", "scope-input"), 0);
        assert_eq!(record_refused_frame(&first, "read_file", "{}"), 1);
        assert_eq!(record_refused_frame(&first, "read_file", "{}"), 2);
        assert_eq!(record_refused_frame(&second, "read_file", "{}"), 1);
        for _ in 0..PATTERN_DOMINANCE {
            observe_call_pattern(&first, "read_file");
        }
        assert!(observe_call_pattern(&first, "read_file"));
        assert!(!observe_call_pattern(&second, "read_file"));
        assert!(!record_unchanged_inspection(
            &first,
            "scope-input",
            "revision-1"
        ));
        assert!(record_unchanged_inspection(
            &first,
            "scope-input",
            "revision-1"
        ));
        assert!(!record_unchanged_inspection(
            &second,
            "scope-input",
            "revision-1"
        ));
        mark_refusal_ignored(&first);
        assert!(!take_refusal_ignored(&second));
        clear_failure_breakers(&second);
        clear_turn(&second);
        assert!(take_refusal_ignored(&first));
        assert!(cause_blocked_for_tool(&first, "read_file"));
        assert_eq!(repeated_call_count(&first, "read_file", "scope-input"), 1);
        assert_eq!(record_refused_frame(&first, "read_file", "{}"), 3);
        assert!(record_unchanged_inspection(
            &first,
            "scope-input",
            "revision-1"
        ));
        clear_turn(&first);
        assert!(!cause_blocked_for_tool(&first, "read_file"));
    }

    #[test]
    fn reader_scope_distinguishes_missing_ids_domains_and_ambiguous_delimiters() {
        let first = RepetitionScope::reader(Some("reader:session"), Some("agent"));
        let second = RepetitionScope::reader(Some("reader"), Some("session:agent"));
        assert_ne!(first, second);
        assert_ne!(
            RepetitionScope::reader(None, None),
            RepetitionScope::reader(Some("no-session"), Some("no-agent"))
        );
        assert_ne!(
            RepetitionScope::turn("same-session", "same-id"),
            RepetitionScope::execution("same-session", "same-id")
        );
        assert_eq!(served_read_count(&first, "reference"), 1);
        assert_eq!(served_read_count(&first, "reference"), 2);
        assert_eq!(served_read_count(&second, "reference"), 1);
        clear_served_reads(&second);
        assert_eq!(served_read_count(&first, "reference"), 3);
        clear_served_reads(&first);
    }

    #[test]
    fn progress_clears_the_ignored_refusal_mark() {
        let t = turn!();
        mark_refusal_ignored(t);
        // An accepted task transition is progress; a mark filed under the old
        // state must not outlive it.
        clear_failure_breakers(t);
        assert!(!take_refusal_ignored(t));
    }

    fn err(turn: &RepetitionScope, kind: ToolFailureKind, msg: &str) -> Option<String> {
        record_tool_failure(turn, "task_review", "hash-1", &[], kind, msg)
    }

    #[test]
    fn duplicate_pre_effect_failure_reuses_the_first_receipt_without_dispatch() {
        let turn = turn!();
        let first = r#"{"path":"a.rs","line":1}"#;
        let reordered = r#"{ "line": 1, "path": "a.rs" }"#;
        assert!(super::failed_call_receipt_for(&turn, "read_file", first).is_none());
        super::record_failed_call_receipt(
            &turn,
            "read_file",
            first,
            ToolFailureKind::PermissionDenied,
            "tool://first-receipt",
        );
        assert_eq!(
            super::failed_call_receipt_for(&turn, "read_file", reordered),
            Some((
                ToolFailureKind::PermissionDenied,
                "tool://first-receipt".to_string()
            )),
        );
        assert!(super::failed_call_receipt_for(&turn, "read_file", r#"{"path":"b.rs"}"#).is_none());
        clear_failure_breakers(&turn);
        assert!(super::failed_call_receipt_for(&turn, "read_file", first).is_none());
    }

    #[test]
    fn only_pre_effect_failure_classes_get_duplicate_dispatch_receipts() {
        let turn = turn!();
        for kind in [
            ToolFailureKind::PermissionDenied,
            ToolFailureKind::ApprovalDenied,
            ToolFailureKind::HookDenied,
            ToolFailureKind::InputContractRejected,
        ] {
            let input = format!("{kind:?}");
            super::record_failed_call_receipt(&turn, "tool", &input, kind, "tool://pre-effect");
            assert_eq!(
                super::failed_call_receipt_for(&turn, "tool", &input),
                Some((kind, "tool://pre-effect".to_string())),
            );
        }
        for kind in [
            ToolFailureKind::ExecutionError,
            ToolFailureKind::Unknown,
            ToolFailureKind::Timeout,
            ToolFailureKind::Panic,
        ] {
            let input = format!("{kind:?}");
            super::record_failed_call_receipt(&turn, "tool", &input, kind, "tool://must-reconcile");
            assert!(
                super::failed_call_receipt_for(&turn, "tool", &input).is_none(),
                "{kind:?}"
            );
        }
    }

    #[test]
    fn the_same_failure_trips_on_the_second_occurrence() {
        let turn = turn!();
        // First failure: advice, not a verdict. The model has not yet seen that
        // retrying changes nothing.
        assert!(err(
            turn,
            ToolFailureKind::ExecutionError,
            "execution graph `run:abc123` does not exist"
        )
        .is_none());
        // Second: the graph id differs - a replan minted a new one - but the
        // message normalizes identifiers, so the cause is recognized.
        let tripped = err(
            turn,
            ToolFailureKind::ExecutionError,
            "execution graph `run:9f8e7d` does not exist",
        )
        .expect("the second identical failure must trip the breaker");
        assert!(tripped.contains("cannot produce a different result"));
        assert!(tripped.contains("protocol owned by your current role"));
        assert!(!tripped.contains("objective_complete_request"));
    }

    /// The whole point: a replan changes the identifier but not the cause, so a
    /// key that includes the raw id would never trip.
    #[test]
    fn a_new_identifier_does_not_reset_the_breaker() {
        let turn = turn!();
        err(
            turn,
            ToolFailureKind::ExecutionError,
            "graph `run:4f9a2b` does not exist",
        );
        assert!(
            err(
                turn,
                ToolFailureKind::ExecutionError,
                "graph `run:7c1e08` does not exist"
            )
            .is_some(),
            "identifier changes must not buy the loop a fresh budget"
        );
    }

    /// A transient failure must never be counted. A timeout that is retried
    /// successfully is the common case, and blocking it would break work.
    #[test]
    fn transient_failures_never_trip_the_breaker() {
        let turn = turn!();
        for _ in 0..8 {
            assert!(err(turn, ToolFailureKind::Timeout, "request timed out").is_none());
            assert!(err(turn, ToolFailureKind::Panic, "worker panicked").is_none());
        }
    }

    /// A denial is deterministic but the model can fix it, so it is reported
    /// rather than blocked.
    #[test]
    fn denials_are_reported_but_never_blocked() {
        let turn = turn!();
        for _ in 0..6 {
            assert!(err(turn, ToolFailureKind::PermissionDenied, "permission denied").is_none());
        }
    }

    /// A breaker must not outlive its turn: once the task transitions, a later
    /// legitimate call to the same tool must go through.
    /// A diagnosis is advice a model may ignore; a refusal is what ends a loop.
    /// One live run re-sent one review call one hundred and twenty-two times
    /// against a graph it could not name, because nothing refused it.
    #[test]
    fn a_repeatedly_failing_call_is_refused_before_it_is_dispatched() {
        let turn = turn!();
        let tool = "task_review";
        let input = "hash-1";
        assert!(
            !is_dispatch_blocked(turn, tool, input),
            "nothing has failed yet"
        );
        for _ in 0..repetition_bound() {
            record_tool_failure(
                turn,
                tool,
                input,
                &[],
                ToolFailureKind::ExecutionError,
                "execution graph `run:abc` does not exist",
            );
        }
        assert!(
            is_dispatch_blocked(turn, tool, input),
            "the same call has failed deterministically past the bound and must be refused"
        );
    }

    /// Rewording the input must not buy a fresh attempt when the cause names
    /// something the model never sent.
    ///
    /// Live run 1006c, `live_one_team_execution`, step-3.7-flash: 28 `task_review`
    /// failures over 19 turns, 6 distinct input hashes, one cause. The model
    /// reworded its own `reason` field and bought a fresh attempt every time,
    /// because both keys carried the input hash. The failing graph id was never in
    /// the input - Runtime resolved it from the actor binding - so no wording could
    /// have changed the outcome.
    #[test]
    fn rewording_the_input_does_not_buy_a_fresh_attempt_for_a_state_derived_cause() {
        let turn = turn!();
        record_tool_failure(
            turn,
            "task_review",
            "hash-a",
            &[],
            ToolFailureKind::ExecutionError,
            "execution graph `run:abc123` does not exist",
        );
        let diagnosis = record_tool_failure(
            turn,
            "task_review",
            "hash-b",
            &[],
            ToolFailureKind::ExecutionError,
            "execution graph `run:9f8e7d` does not exist",
        );
        assert!(
            diagnosis.is_some(),
            "the same cause under a reworded input must still be recognized"
        );
        assert!(
            is_dispatch_blocked(turn, "task_review", "hash-b"),
            "the cause names an object the model did not send, so a reworded call \
             could not have succeeded either"
        );
    }

    #[test]
    fn schema_word_sha256_does_not_block_a_different_recovery_reference() {
        let turn = turn!();
        let message = "Runtime did not execute `artifact_commit`: content_ref_unresolved: Commit a non-empty deliverable. Three shapes work: `artifact_publish` with `MessageBlock{message_id, block_index, sha256, media_type}";
        record_tool_failure(
            turn,
            "artifact_commit",
            "bad-current-block",
            &[],
            ToolFailureKind::ExecutionError,
            message,
        );
        let diagnosis = record_tool_failure(
            turn,
            "artifact_commit",
            "recover-from-current-draft",
            &[],
            ToolFailureKind::ExecutionError,
            message,
        );
        assert!(diagnosis.is_some(), "the common cause remains observable");
        assert!(
            !is_dispatch_blocked(turn, "artifact_commit", "recover-from-current-draft"),
            "the cause has no typed state reference, so a changed input must reach the resolver"
        );
        record_tool_failure(
            turn,
            "artifact_commit",
            "bad-current-block",
            &[],
            ToolFailureKind::ExecutionError,
            message,
        );
        assert!(
            is_dispatch_blocked(turn, "artifact_commit", "bad-current-block"),
            "the identical deterministic call must still be refused"
        );
    }

    #[test]
    fn state_derived_causes_require_a_typed_runtime_reference() {
        let turn = turn!();
        record_tool_failure(
            turn,
            "task_review",
            "first-input",
            &[],
            ToolFailureKind::ExecutionError,
            "review physical Agent packet missing:run:abc123",
        );
        record_tool_failure(
            turn,
            "task_review",
            "different-input",
            &[],
            ToolFailureKind::ExecutionError,
            "review physical Agent packet missing:run:9f8e7d",
        );
        assert!(is_dispatch_blocked(turn, "task_review", "different-input"));
    }

    /// Characterization (same run): the same input hash repeated across turns
    /// never accumulates, because the ledger is turn-scoped and `clear_turn` runs
    /// at each turn boundary. The live data shows a single input hash failing 12
    /// times over 19 turns with a maximum of 2 per turn - exactly one short of the
    /// bound, so no refusal was possible.
    #[test]
    fn the_same_cause_across_turns_never_accumulates() {
        let tool = "task_review";
        let input = "hash-cross-turn";
        let message = "execution graph `run:abc123` does not exist";
        for turn_index in 0..19 {
            let turn =
                RepetitionScope::turn("guard-test-session", &format!("turn-cross-{turn_index}"));
            record_tool_failure(
                &turn,
                tool,
                input,
                &[],
                ToolFailureKind::ExecutionError,
                message,
            );
            assert!(
                !is_dispatch_blocked(&turn, tool, input),
                "characterized: turn {turn_index} sees only its own failure"
            );
        }
    }

    /// A refusal must name what it rejected. A log line cannot be reconciled with
    /// the ledger, and a report built from tool events cannot show that Runtime
    /// refused at all.
    #[test]
    fn a_refusal_names_the_cause_and_the_count_it_refused_on() {
        let turn = turn!();
        for _ in 0..repetition_bound() {
            record_tool_failure(
                turn,
                "task_review",
                "hash-r",
                &[],
                ToolFailureKind::ExecutionError,
                "graph `run:4f9a2b` does not exist",
            );
        }
        let refusal =
            refusal_for(turn, "task_review", "hash-r").expect("the refusal must be reportable");
        assert_eq!(refusal.count, repetition_bound());
        assert!(
            refusal.cause_signature.contains('#'),
            "the cause must be the masked signature, not one message: {refusal:?}"
        );
        assert!(refusal.state_derived);
        // Recording a refusal must not change what the ledger counts, or the report
        // and the ledger would disagree about how many times the call failed.
        let again = refusal_for(turn, "task_review", "hash-r").expect("still refused");
        assert_eq!(again.count, refusal.count, "a refusal is not a failure");
    }

    /// A transient failure can succeed on retry, so it must never buy a refusal.
    #[test]
    fn a_transient_failures_never_refuse_a_call() {
        let turn = turn!();
        for _ in 0..16 {
            record_tool_failure(
                turn,
                "task_review",
                "hash-t",
                &[],
                ToolFailureKind::Timeout,
                "request timed out",
            );
        }
        assert!(!is_dispatch_blocked(turn, "task_review", "hash-t"));
    }

    /// A refusal must be per cause, never per tool.
    ///
    /// The distinction that makes this safe: a cause the model named in its own
    /// input is fixable by naming something else, so a different input must still
    /// be dispatched. A cause the model could not have named is a state condition,
    /// and that case is covered by the state-derived test above.
    #[test]
    fn a_refusal_is_per_cause_not_per_tool() {
        let turn = turn!();
        for _ in 0..8 {
            // No identifier in the message: the cause came from the input itself,
            // so a different input is a different call.
            record_tool_failure(
                turn,
                "task_review",
                "hash-a",
                &[],
                ToolFailureKind::ExecutionError,
                "invalid tool arguments\nmissing field `decision`",
            );
        }
        assert!(
            !is_dispatch_blocked(turn, "task_review", "hash-b"),
            "a different input is a different call"
        );
        assert!(
            !is_dispatch_blocked(turn, "task_submit", "hash-a"),
            "a different tool is a different call"
        );
    }

    /// A different reference the model names in its own input is a different call
    /// and must go through: the model can change what it names, so the call could
    /// succeed. A reference the model did not name is not its input to change.
    #[test]
    fn a_different_reference_named_in_the_input_must_still_be_dispatched() {
        let turn = turn!();
        for _ in 0..6 {
            record_tool_failure(
                turn,
                "task_review",
                "ref-a",
                &["art_c6fa4a80c9334e14ad4a5a1d34ebb888".to_string()],
                ToolFailureKind::ExecutionError,
                "artifact `art_c6fa4a80c9334e14ad4a5a1d34ebb888` does not exist",
            );
        }
        assert!(
            !is_dispatch_blocked(turn, "task_review", "ref-b"),
            "the model changed what it names, so the call could succeed"
        );
    }

    /// E2.2 - pollers legitimately re-issue identical calls while waiting on
    /// external progress (`host_backend.rs:2876-2879` exempts them from the loop
    /// guard). The breaker has no matching exemption, so a poller that fails twice
    /// with an ExecutionError is refused today. RED until the exemption is added.
    #[test]
    fn a_poller_must_never_be_refused() {
        let turn = turn!();
        for _ in 0..6 {
            record_tool_failure(
                turn,
                "process_get_result",
                "poll-hash",
                &[],
                ToolFailureKind::ExecutionError,
                "worker handle `run:9f8e7d` does not exist yet",
            );
        }
        assert!(
            !is_dispatch_blocked(turn, "process_get_result", "poll-hash"),
            "waiting on external progress is not a loop"
        );
    }

    /// E2.3 - the closure tools are the model's last exit. The diagnosis already
    /// directs the model to `objective_complete_request with blocked=true`
    /// (`repetition_guard.rs:198`); if that call itself can be refused, the model
    /// has no exit and the turn deadlocks. RED until the exemption is added.
    #[test]
    fn the_closure_tools_must_never_be_refused() {
        let turn = turn!();
        for _ in 0..6 {
            record_tool_failure(
                turn,
                "objective_complete_request",
                "closure-hash",
                &[],
                ToolFailureKind::ExecutionError,
                "goal `goal:run:4f9a2b` does not exist",
            );
        }
        assert!(
            !is_dispatch_blocked(turn, "objective_complete_request", "closure-hash"),
            "blocking the exit path is a deadlock, not a guard"
        );
    }

    /// The live run this came from: one input was refused 12 times while four calls
    /// for it actually executed, and every refusal reported count exactly 2. The
    /// count could not grow past the bound because the ledger was cleared inside the
    /// turn - by delegated graph turns that share the root turn's key.
    #[test]
    fn a_delegated_graph_turn_does_not_clear_the_root_turns_breaker() {
        let root = &RepetitionScope::turn("guard-test-session", "turn-delegated-clear");
        let fail = |msg: &str| {
            record_tool_failure(
                root,
                "task_review",
                "h-delegated",
                &[],
                ToolFailureKind::ExecutionError,
                msg,
            )
        };
        fail("graph `run:4f9a2b` does not exist");
        assert!(fail("graph `run:7c1e08` does not exist").is_some());
        assert!(
            !clear_breakers_for_role(root, false),
            "a delegated graph turn is inside the root turn and must not clear its ledger"
        );
        assert!(
            is_dispatch_blocked(root, "task_review", "h-delegated"),
            "the breaker the delegated turn could not clear must still refuse"
        );
        assert!(
            clear_breakers_for_role(root, true),
            "the root turn owns the clear"
        );
        assert!(
            !is_dispatch_blocked(root, "task_review", "h-delegated"),
            "at the boundary the breaker is stale and must be released"
        );
    }

    #[test]
    fn durable_progress_clears_the_breaker() {
        // This test owns a turn nobody else uses, because it is the one test that
        // clears - and clearing is scoped to a turn.
        let turn = &RepetitionScope::turn("guard-test-session", "turn-clearing-case");
        let fail = |msg: &str| {
            record_tool_failure(
                turn,
                "task_review",
                "h1",
                &[],
                ToolFailureKind::ExecutionError,
                msg,
            )
        };
        // Real ids always contain a digit, which is what marks them as ids.
        fail("graph `run:4f9a2b` does not exist");
        assert!(fail("graph `run:7c1e08` does not exist").is_some());
        clear_turn(turn);
        assert!(
            fail("graph `run:9b3d55` does not exist").is_none(),
            "after progress the same call must be attempted again"
        );
    }

    /// Two different turns must not share one budget: a failure observed under
    /// one plan says nothing about the next turn, which replans anyway.
    #[test]
    fn different_turns_do_not_share_a_budget() {
        record_tool_failure(
            turn!(),
            "task_review",
            "h1",
            &[],
            ToolFailureKind::ExecutionError,
            "graph `run:4f9a2b` gone",
        );
        assert!(
            record_tool_failure(
                &RepetitionScope::turn("guard-test-session", "turn-other"),
                "task_review",
                "h1",
                &[],
                ToolFailureKind::ExecutionError,
                "graph `run:7c1e08` gone"
            )
            .is_none(),
            "a later turn must not inherit an earlier turn's failures"
        );
    }

    /// Two different tools failing must not share one budget.
    #[test]
    fn different_tools_do_not_share_a_budget() {
        record_tool_failure(
            turn!(),
            "read_ref",
            "h",
            &[],
            ToolFailureKind::ExecutionError,
            "bad id",
        );
        assert!(
            record_tool_failure(
                turn!(),
                "task_review",
                "h",
                &[],
                ToolFailureKind::ExecutionError,
                "bad id"
            )
            .is_none(),
            "one tool's failures must not block another's"
        );
    }

    /// A blocked call must be told what the framework actually rejected. The
    /// breaker can only redirect work if it names the obstacle; "change the
    /// input" is useless to a model that cannot see which input was wrong.
    #[test]
    fn the_diagnosis_quotes_the_failure_it_blocks() {
        let turn = turn!();
        let message = "invalid tool arguments\nmissing field `path` at line 1 column 3";
        assert!(err(turn, ToolFailureKind::ExecutionError, message).is_none());
        let tripped = err(turn, ToolFailureKind::ExecutionError, message)
            .expect("the second identical failure trips the breaker");
        assert!(
            tripped.contains("Framework reported: invalid tool arguments"),
            "the diagnosis must repeat the framework's own words: {tripped}"
        );
    }

    /// The protocol-closure rule decides before the model writes the next input, so it cannot
    /// name an input hash. It must still be able to ask whether this tool is already blocked
    /// by a recorded cause - that is the only question that can stop it from re-dispatching a
    /// call the guard would refuse.
    #[test]
    fn a_tripped_cause_blocks_the_tool_for_a_caller_that_cannot_name_the_input() {
        let turn = turn!();
        assert!(!cause_blocked_for_tool(&turn, "task_review"));
        err(
            turn,
            ToolFailureKind::ExecutionError,
            "review physical Agent packet missing:run:abc123",
        );
        err(
            turn,
            ToolFailureKind::ExecutionError,
            "review physical Agent packet missing:run:9f8e7d",
        );
        assert!(cause_blocked_for_tool(&turn, "task_review"));
        // A tool with no recorded cause is not blocked.
        assert!(!cause_blocked_for_tool(&turn, "read_file"));
        // The closure tools are the model's exit and are never blocked.
        assert!(!cause_blocked_for_tool(&turn, "objective_complete_request"));
    }

    /// The cumulative counter exists because the streak counters cannot see the
    /// shape a real loop takes. Run one20 issued 31 byte-identical `state_inspect`
    /// point queries spread over five agent graphs: every re-dispatch opens a new
    /// graph and resets every streak, and within one graph the calls were
    /// interleaved so nothing was ever consecutive. A total count sees all of it.
    #[test]
    fn a_repeated_call_is_counted_in_total_not_as_a_streak() {
        let turn = &RepetitionScope::turn("guard-test-session", "v22-repeat-cumulative");
        clear_turn(turn);
        let bound = repeated_call_bound();
        // Below the bound: silent. The first repeat is not yet evidence.
        for _ in 1..bound {
            assert!(record_repeated_call(turn, "state_inspect", "hash-task").is_none());
        }
        // At the bound: the caller is told, and keeps being told.
        assert_eq!(
            record_repeated_call(turn, "state_inspect", "hash-task"),
            Some(bound)
        );
        assert_eq!(
            record_repeated_call(turn, "state_inspect", "hash-task"),
            Some(bound + 1)
        );
        clear_turn(turn);
    }

    #[test]
    fn a_different_input_is_a_different_call() {
        let turn = &RepetitionScope::turn("guard-test-session", "v22-repeat-distinct-inputs");
        clear_turn(turn);
        // One below the bound stays silent; the bound-th call is the one that speaks.
        for _ in 1..repeated_call_bound() {
            assert!(record_repeated_call(turn, "read_file", "hash-a").is_none());
        }
        // A different argument is a different question, even for the same tool.
        assert!(record_repeated_call(turn, "read_file", "hash-b").is_none());
        // The bound-th call of THIS input is the one that speaks.
        assert_eq!(
            record_repeated_call(turn, "read_file", "hash-a"),
            Some(repeated_call_bound())
        );
        clear_turn(turn);
    }

    #[test]
    fn the_cumulative_count_does_not_cross_turns() {
        // Cross-turn repetition can be the operator retrying with the same input,
        // which is not a loop. The counter dies with the turn, like every other
        // guard here.
        let first = &RepetitionScope::turn("guard-test-session", "v22-repeat-first");
        let second = &RepetitionScope::turn("guard-test-session", "v22-repeat-second");
        clear_turn(first);
        clear_turn(second);
        for _ in 1..repeated_call_bound() {
            assert!(record_repeated_call(first, "read_file", "hash").is_none());
        }
        assert!(record_repeated_call(second, "read_file", "hash").is_none());
        clear_turn(first);
        clear_turn(second);
    }

    /// Diagnosing is not bounding. Run one23 was told eight times that its
    /// `read_ref` was repeating and issued it twenty-one times anyway, so the
    /// block bound has to sit above the diagnostic bound and the dispatch has to
    /// actually stop.
    #[test]
    fn the_block_bound_sits_above_the_diagnostic_bound() {
        assert!(
            repeated_call_block_bound() > repeated_call_bound(),
            "the model must be told before it is refused: {} vs {}",
            repeated_call_block_bound(),
            repeated_call_bound()
        );
    }

    #[test]
    fn the_cumulative_count_is_readable_without_recording_a_call() {
        let turn = &RepetitionScope::turn("guard-test-session", "v22-repeat-count-read");
        clear_turn(turn);
        assert_eq!(repeated_call_count(turn, "read_ref", "hash"), 0);
        for _ in 1..repeated_call_bound() {
            record_repeated_call(turn, "read_ref", "hash");
        }
        assert_eq!(
            repeated_call_count(turn, "read_ref", "hash"),
            repeated_call_bound() - 1
        );
        // Reading must not itself count.
        assert_eq!(
            repeated_call_count(turn, "read_ref", "hash"),
            repeated_call_bound() - 1
        );
        clear_turn(turn);
    }

    /// Progress invalidates a conclusion about failure, not the observation that
    /// the same call keeps returning the same bytes.
    ///
    /// An accept used to clear the whole ledger, which reset the cumulative repeat
    /// count with it. Run one25 issued the same `glob_search` ten times across a
    /// collaboration that accepted several Tasks: the count was wiped on every
    /// accept, never reached the block bound of six, and the call was never
    /// refused - the model was diagnosed seven times and kept going.
    #[test]
    fn an_accept_clears_failure_breakers_but_not_the_repeat_count() {
        let turn = &RepetitionScope::turn("guard-test-session", "v22-clear-scope");
        clear_turn(turn);
        // A failure breaker filed under this turn. The breaker needs
        // `repetition_bound()` consecutive identical failures before it trips, so
        // the last one is the one that reports.
        let mut tripped = None;
        for _ in 0..repetition_bound() {
            tripped = record_tool_failure(
                turn,
                "read_file",
                "hash-fail",
                &[],
                ToolFailureKind::ExecutionError,
                "deterministic boom",
            );
        }
        assert!(tripped.is_some(), "the failure breaker must be filed");
        // A cumulative repeat count filed under the same turn.
        for _ in 0..repeated_call_block_bound() {
            record_repeated_call(turn, "glob_search", "hash-repeat");
        }
        let before = repeated_call_count(turn, "glob_search", "hash-repeat");
        assert!(before >= repeated_call_block_bound());

        clear_failure_breakers(turn);

        // The failure breaker is gone: a fresh attempt is not suppressed.
        assert!(
            refusal_for(turn, "read_file", "hash-fail").is_none(),
            "an accept must clear the failure breaker"
        );
        // The repeat count survives: the call really was issued that many times.
        assert_eq!(
            repeated_call_count(turn, "glob_search", "hash-repeat"),
            before,
            "an accept must not reset the cumulative repeat count"
        );
        clear_turn(turn);
    }

    /// The four namespaces spell their keys in exactly one place, and the spelling
    /// is the one the ledger already used.
    ///
    /// These strings are not free to change: a key that moves is a counter that
    /// silently restarts, which is the failure this enum exists to prevent. Pinning
    /// them turns "someone renames a prefix" from a silent reset into a test failure.
    #[test]
    fn every_namespace_key_is_stable_and_unambiguous() {
        let scope = RepetitionScope::turn("session-1", "t1");
        assert_eq!(
            LedgerNamespace::Call.key(&scope, "read_file", "h1"),
            format!("call:{scope}:read_file:h1")
        );
        assert_eq!(
            LedgerNamespace::Cause.key(&scope, "read_file", "sig"),
            format!("cause:{scope}:read_file:sig")
        );
        assert_eq!(
            LedgerNamespace::Repeat.key(&scope, "read_file", "h1"),
            format!("repeat:{scope}:read_file:h1")
        );
        assert_eq!(
            LedgerNamespace::Refused.key(&scope, "read_file", "h1"),
            format!("refused:{scope}:read_file:h1")
        );
        assert_eq!(
            LedgerNamespace::Cause.scan_prefix(&scope, "read_file"),
            format!("cause:{scope}:read_file:")
        );
        // No namespace may be a prefix of another, or a range scan over one would
        // silently read another's entries.
        for left in LEDGER_NAMESPACES {
            for right in LEDGER_NAMESPACES {
                if left == right {
                    continue;
                }
                assert!(
                    !right.prefix().starts_with(left.prefix()),
                    "{:?} is a prefix of {:?}",
                    left,
                    right
                );
            }
        }
    }

    /// An accept clears failure breakers and preserves every protocol count.
    ///
    /// The refused-frame namespace used to be cleared too, because the exception was
    /// spelled as a literal that only named the successful-repeat prefix. A model
    /// could then re-send one malformed frame two at a time, indefinitely, as long as
    /// a Task was accepted in between - the same "the count never reaches its bound"
    /// defect the repeat namespace was already exempted for. The rule now comes from
    /// the namespace, so a namespace added later inherits the right answer instead of
    /// having to be remembered.
    #[test]
    fn an_accept_preserves_the_refused_frame_count() {
        let turn = &RepetitionScope::turn("guard-test-session", "v23-refused-accept");
        clear_turn(turn);
        // A failure breaker, which the accept must clear.
        for _ in 0..repetition_bound() {
            record_tool_failure(
                turn,
                "read_file",
                "hash-fail",
                &[],
                ToolFailureKind::ExecutionError,
                "deterministic boom",
            );
        }
        assert!(
            refusal_for(turn, "read_file", "hash-fail").is_some(),
            "the failure breaker must be filed"
        );
        // A refused frame, which the accept must not clear.
        let before = record_refused_frame(turn, "agent_action_batch", "{}");
        assert_eq!(before, 1);

        clear_failure_breakers(turn);

        assert!(
            refusal_for(turn, "read_file", "hash-fail").is_none(),
            "an accept must clear the failure breaker"
        );
        assert_eq!(
            record_refused_frame(turn, "agent_action_batch", "{}"),
            before + 1,
            "an accept must not reset the refused-frame count: a model that re-sends \
             one malformed frame between accepts must still hit its bound"
        );
        clear_turn(turn);
    }

    /// The clear rule is a property of the namespace, not a remembered string.
    ///
    /// Written as an exhaustive assertion over all four so that adding a fifth
    /// namespace fails here until someone decides, deliberately, which side of the
    /// accept boundary it belongs on.
    #[test]
    fn the_accept_boundary_is_classified_for_every_namespace() {
        for namespace in LEDGER_NAMESPACES {
            let survives = namespace.survives_failure_breaker_clear();
            match namespace {
                LedgerNamespace::Call | LedgerNamespace::Cause => {
                    assert!(
                        !survives,
                        "{:?} counts execution failures, which durable progress invalidates",
                        namespace
                    );
                }
                LedgerNamespace::Repeat | LedgerNamespace::Refused => {
                    assert!(
                        survives,
                        "{:?} counts protocol repeats that never changed any state, \
                         so progress says nothing about them",
                        namespace
                    );
                }
            }
        }
    }

    /// An unchanged revision is the honest signal that asking again is pointless.
    ///
    /// The duplicate-result stub cannot see a polling loop: the state carries the
    /// program revision, so the bytes differ every round even though nothing moved.
    /// One live run issued the same `state_inspect` on one `task_ref` eleven times
    /// and another ten, each time re-sending the full state.
    #[test]
    fn an_unchanged_revision_is_reported_so_the_model_can_wait_cheaply() {
        let turn = &RepetitionScope::execution("guard-test-session", "v17-inspect-stall");
        clear_turn(turn);
        assert!(
            !record_unchanged_inspection(turn, "hash-a", "rev-7"),
            "the first read establishes the revision"
        );
        assert!(
            record_unchanged_inspection(turn, "hash-a", "rev-7"),
            "the same input at the same revision is the observation worth reporting"
        );
        assert!(
            !record_unchanged_inspection(turn, "hash-a", "rev-8"),
            "a moved revision is progress, and must not be reported as a stall"
        );
        assert!(
            !record_unchanged_inspection(turn, "hash-b", "rev-8"),
            "a different input is a different question, even at the same revision"
        );
        clear_turn(turn);
        assert!(
            !record_unchanged_inspection(turn, "hash-a", "rev-8"),
            "a fresh turn must not inherit the previous turn's last-seen revision"
        );
        clear_turn(turn);
    }

    /// An immutable reference read twice is a repeat, whatever the paging.
    ///
    /// The byte-identical stub cannot see this shape: a paged read is not
    /// byte-identical once the envelope carries a cursor or a receipt id. One live
    /// run issued the identical `{"limit": 64, "reference": "artifact:..."}` six
    /// times against exactly that blind spot.
    #[test]
    fn an_immutable_reference_read_twice_is_a_repeat() {
        let scope = &RepetitionScope::reader(Some("guard-test-session"), Some("v17-served-reads"));
        clear_served_reads(scope);
        assert!(
            !record_repeated_read(scope, "artifact://a|64|"),
            "the first read is served in full"
        );
        assert!(
            record_repeated_read(scope, "artifact://a|64|"),
            "the identical read is a repeat"
        );
        assert!(
            !record_repeated_read(scope, "artifact://a|cursor-2|64|"),
            "paging further is a different question"
        );
        assert!(
            !record_repeated_read(scope, "artifact://b|64|"),
            "a different reference is a different question"
        );
        clear_served_reads(scope);
        assert!(
            !record_repeated_read(scope, "artifact://a|64|"),
            "a fresh scope must not inherit served reads"
        );
        clear_served_reads(scope);
    }

    /// Polling is waiting, not looping. `state_inspect` point queries are how a
    /// model waits for a worker to advance, and the documented primitive for it
    /// (`wait_for_workers: true`) is already exempt from the streak guard. Run
    /// one28 polled a Task thirteen times, was refused thirteen times, and kept
    /// polling - the bound stopped the symptom while the model had nowhere to wait.
    #[test]
    fn a_polling_tool_gets_a_wider_block_bound_than_a_reading_tool() {
        assert_eq!(
            repeated_call_block_bound_for("", "{}"),
            repeated_call_bound() * 2
        );
        assert_eq!(
            repeated_call_block_bound_for("read_file", "{}"),
            repeated_call_bound() * 2
        );
        // A wider bound is still a bound.
        assert!(repeated_call_block_bound_for("state_inspect", "{}") > 0);
    }

    /// Only the documented wait earns the wider bound.
    ///
    /// The wider bound exists because parking on `wait_for_workers` until a
    /// worker moves is the tool's contract, so an unchanged answer is normal. A
    /// point lookup is not a wait: one live run polled `{"query": "task:..."}`
    /// five times with nothing in flight while the wider bound let it keep
    /// going to twelve, and the stagnation monitor stopped the run first.
    #[test]
    fn only_the_documented_wait_earns_the_wider_block_bound() {
        let wait = r#"{"wait_for_workers": true}"#;
        let point_lookup = r#"{"query": "task:26efb4ebc0ebaadef83d66fd"}"#;
        assert_eq!(
            repeated_call_block_bound_for("state_inspect", wait),
            repeated_call_bound() * 4
        );
        assert_eq!(
            repeated_call_block_bound_for("state_inspect", point_lookup),
            repeated_call_bound() * 2,
            "a point lookup is polling, not waiting, and must not get the wait's bound"
        );
        // An unparseable input is not a wait either.
        assert_eq!(
            repeated_call_block_bound_for("state_inspect", "not json"),
            repeated_call_bound() * 2
        );
        // A different tool that happens to carry the flag is still not a wait.
        assert_eq!(
            repeated_call_block_bound_for("read_file", wait),
            repeated_call_bound() * 2
        );
    }
}

#[cfg(test)]
mod pattern_window_tests {
    use super::*;

    /// A model that rotates inputs never trips a per-input bound. One live run
    /// read eight different artifacts in turn, each under its own bound of six,
    /// so nothing fired while the turn stood still - and the stagnation monitor
    /// stopped the run because the framework's own guard would not.
    #[test]
    fn a_rotating_model_is_caught_by_the_pattern_window() {
        let turn = &RepetitionScope::turn("guard-test-session", "pattern-rotate");
        clear_call_pattern(turn);
        let mut tripped = false;
        for index in 0..PATTERN_DOMINANCE {
            // Every call is a different input, so the per-input ledger sees nine
            // distinct calls and refuses none of them.
            let tool = format!("read_ref-{index}");
            tripped = observe_call_pattern(turn, &tool);
        }
        assert!(!tripped, "distinct tools are not a pattern");
        for _ in 0..PATTERN_DOMINANCE {
            if observe_call_pattern(turn, "read_ref") {
                tripped = true;
            }
        }
        assert!(tripped, "one tool dominating the window is a loop");
        clear_call_pattern(turn);
    }

    /// The window must slide: a tool that was dominant long ago is not a loop
    /// now, and a turn that inherits the previous turn's window would be refused
    /// for work it never did.
    #[test]
    fn the_window_slides_and_a_turn_starts_clean() {
        let turn = &RepetitionScope::turn("guard-test-session", "pattern-slide");
        clear_call_pattern(turn);
        for issued in 1..PATTERN_DOMINANCE {
            assert!(
                !observe_call_pattern(turn, "read_ref"),
                "call {issued} of {PATTERN_DOMINANCE} is not yet a loop"
            );
        }
        assert!(
            observe_call_pattern(turn, "read_ref"),
            "the call that reaches dominance is the loop"
        );
        // Push the dominant tool out of the window with other work.
        for index in 0..PATTERN_WINDOW {
            observe_call_pattern(turn, &format!("other-{index}"));
        }
        assert!(
            !observe_call_pattern(turn, "read_ref"),
            "a tool pushed out of the window is no longer dominant"
        );
        clear_call_pattern(turn);
        assert!(
            !observe_call_pattern(turn, "read_ref"),
            "a cleared turn starts empty"
        );
        clear_call_pattern(turn);
    }

    /// Dominance is a measurement, not a verdict.
    ///
    /// An independent reviewer reading nine artifacts in a row produces exactly
    /// the dominance a rotating loop does, and refusing it costs a real review.
    /// The per-input breaker must stay the only thing that refuses a call; the
    /// window exists so the guard that measures progress can see the pattern.
    #[test]
    fn dominance_alone_does_not_refuse_a_call() {
        let turn = &RepetitionScope::turn("guard-test-session", "pattern-reviewer");
        clear_call_pattern(turn);
        // A reviewer's legitimate sequence: the same tool, nine *different*
        // artifacts. Every input is seen once, so no per-input bound is anywhere
        // near tripping - and this is exactly the shape a rotating loop takes,
        // which is why the two need separating.
        for index in 0..PATTERN_DOMINANCE {
            let input = format!("{{\"reference\": \"artifact:{index}\"}}");
            let hash = crate::tool_invocation::stable_hash(&input);
            assert_eq!(
                repeated_call_count(turn, "read_ref", &hash),
                0,
                "a first read of an artifact is not a repeat"
            );
            observe_call_pattern(turn, "read_ref");
        }
        // The window reports dominance: the signal now exists where it previously
        // did not, which is the whole point of measuring it.
        assert!(
            observe_call_pattern(turn, "read_ref"),
            "the tool dominates the window"
        );
        // And the per-input breaker, asked about any one of those inputs, still
        // admits it - dominance has not silently become a bound.
        let input = format!("{{\"reference\": \"artifact:0\"}}");
        let hash = crate::tool_invocation::stable_hash(&input);
        assert_eq!(repeated_call_count(turn, "read_ref", &hash), 0);
        clear_call_pattern(turn);
    }

    /// A healthy mix of work never trips the window.
    #[test]
    fn a_healthy_mix_never_trips() {
        let turn = &RepetitionScope::turn("guard-test-session", "pattern-healthy");
        clear_call_pattern(turn);
        let tools = [
            "read_file",
            "grep_search",
            "read_ref",
            "edit",
            "state_inspect",
        ];
        for round in 0..40 {
            let tool = tools[round % tools.len()];
            assert!(
                !observe_call_pattern(turn, tool),
                "a balanced mix is not a loop: {tool} at round {round}"
            );
        }
        clear_call_pattern(turn);
    }
}
