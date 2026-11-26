//! Step-catalog (`StepSnapshot.tools`) payload references (v59).
//!
//! A Step snapshot repeats the whole tool catalog in every event that carries
//! it (run10: 285 copies / 4870kB, 3912kB redundant). The codec replaces the
//! array, only inside objects that are shaped like a StepSnapshot (they also
//! carry `catalog_digest` and `contract_version`), with a digest pointer. The
//! rest of the payload JSON is untouched and round-trips exactly.

use serde_json::Value;

pub(crate) const TOOLS_REF_KEY: &str = "__cowd_tools_ref__";

/// One content plane per process serves both tool-batch bodies and tool
/// catalogs; composition installs it once. Absent/collected store resolves to
/// None so a referenced catalog fails closed instead of guessing.
// Last install wins: one process normally assembles one content plane, while
// tests and chained services may legitimately rebuild it. A OnceLock pinned
// the first store forever and made later tests' pointers unresolvable.
static TOOLS_BODY_STORE: std::sync::RwLock<
    Option<std::sync::Weak<crate::ArtifactStore>>,
> = std::sync::RwLock::new(None);

pub(crate) fn install_tools_body_store(store: &std::sync::Arc<crate::ArtifactStore>) {
    if let Ok(mut slot) = TOOLS_BODY_STORE.write() {
        *slot = Some(std::sync::Arc::downgrade(store));
    }
}

/// Read one compact body by digest (shared by catalog references).
pub(crate) fn resolve_compact_body(
    store: &crate::ArtifactStore,
    sha256: &str,
    bytes: u64,
) -> Option<Vec<u8>> {
    let record = store
        .repository()
        .object(sha256)
        .ok()
        .flatten()
        .or_else(|| {
            let hex = sha256.strip_prefix("sha256:").unwrap_or(sha256);
            store.repository().object(hex).ok().flatten()
        })?;
    let body = record.compact_body?;
    (body.len() as u64 == bytes).then_some(body)
}

/// Runtime-side write gate. Off by default until every read wrapper expands
/// catalogs; enabling early would let a raw pointer reach a reader that does
/// not know it and lose `tools` silently.
pub(crate) fn tools_refs_write_enabled() -> bool {
    // Production defaults on (all event-returning readers now expand the
    // pointer). Runtime unit tests stay inline unless explicitly opted in so
    // fixture payloads remain deterministic.
    #[cfg(test)]
    {
        std::env::var_os("COWD_TOOLS_REFS").is_some()
    }
    // Opt-in until a live run proves the pointer path end-to-end. Catalog
    // refs are a storage optimization, not a liveness requirement, so the
    // certification run must not risk an unvalidated reader on them.
    #[cfg(not(test))]
    {
        std::env::var_os("COWD_TOOLS_REFS").is_some()
    }
}

/// Expand one event payload in place. Returning false means an unresolvable
/// pointer: callers must fail closed instead of handing out a payload whose
/// Step snapshots silently lack their tool catalogs.
pub(crate) fn expand_event_tools(event: &mut crate::DurableRuntimeEvent) -> bool {
    expand_tools_refs(&mut event.payload)
}

/// Expand tool-catalog pointers in one value through the process content plane.
/// Callers must fail closed when this returns false.
pub(crate) fn expand_tools_refs(value: &mut serde_json::Value) -> bool {
    decode_tools_refs(value, &resolve_tools_body_global)
}

/// Same expansion with an explicit content-plane resolver (batch decoders pass
/// the store they already hold; production uses the process tools store).
pub(crate) fn expand_tools_refs_with(
    value: &mut serde_json::Value,
    resolve: &dyn Fn(&str, u64) -> Option<Vec<u8>>,
) -> bool {
    decode_tools_refs(value, resolve)
}

pub(crate) fn resolve_tools_body_global(sha256: &str, bytes: u64) -> Option<Vec<u8>> {
    let store = TOOLS_BODY_STORE.read().ok()?.as_ref()?.upgrade()?;
    resolve_compact_body(&store, sha256, bytes)
}

/// Publish a catalog and turn it into a pointer using the process content
/// plane. Returns the saved bytes (0 when the store is unavailable or the
/// body did not land in the compact tier, so the caller keeps it inline).
pub(crate) fn encode_tools_refs_with_global_store(
    value: &mut serde_json::Value,
    stream_id: &str,
    idempotency_key: &str,
) -> u64 {
    let Some(store) = TOOLS_BODY_STORE
        .read()
        .ok()
        .and_then(|slot| slot.as_ref().and_then(std::sync::Weak::upgrade))
    else {
        return 0;
    };
    let origin = crate::PreparedArtifactOrigin::EventBody {
        stream_id: stream_id.to_string(),
        idempotency_key: idempotency_key.to_string(),
        kind: "step_tools".to_string(),
    };
    let publish = |bytes: &[u8]| -> Option<String> {
        let sha256 = format!("sha256:{:x}", {
            use sha2::Digest;
            sha2::Sha256::digest(bytes)
        });
        store
            .write_pre_pinned_blocking(
                "session:tools-catalog",
                &format!("step-tools:{sha256}"),
                bytes,
                &origin,
            )
            .ok()?;
        resolve_compact_body(&store, &sha256, bytes.len() as u64)?;
        Some(sha256)
    };
    let saved = encode_tools_refs(value, &publish);
    if saved > 0 {
        crate::execution_core::performance::observe_count("tools_ref_saved_bytes", saved);
        crate::execution_core::performance::observe_count("tools_ref_encoded_batches", 1);
    }
    saved
}

fn is_step_snapshot(object: &serde_json::Map<String, Value>) -> bool {
    object.contains_key("catalog_digest")
        && object.contains_key("contract_version")
        && object.get("tools").is_some_and(Value::is_array)
}

/// Replace StepSnapshot tool catalogs with digest pointers. `publish` returns
/// the digest when the exact bytes were durably stored; a `false` leaves that
/// snapshot inline (fail-open to the old format). Returns the saved byte count.
pub(crate) fn encode_tools_refs(
    value: &mut Value,
    publish: &dyn Fn(&[u8]) -> Option<String>,
) -> u64 {
    match value {
        Value::Array(items) => items
            .iter_mut()
            .map(|item| encode_tools_refs(item, publish))
            .sum(),
        Value::Object(object) => {
            if is_step_snapshot(object) {
                let tools = object.get("tools").cloned().unwrap_or(Value::Null);
                let bytes = serde_json::to_vec(&tools).unwrap_or_default();
                if !bytes.is_empty() {
                    if let Some(sha256) = publish(&bytes) {
                        object.insert(
                            TOOLS_REF_KEY.to_string(),
                            serde_json::json!({
                                "sha256": sha256,
                                "bytes": bytes.len(),
                            }),
                        );
                        object.remove("tools");
                        let mut saved = bytes.len() as u64;
                        saved += object
                            .values_mut()
                            .map(|item| encode_tools_refs(item, publish))
                            .sum::<u64>();
                        return saved;
                    }
                }
            }
            object
                .values_mut()
                .map(|item| encode_tools_refs(item, publish))
                .sum()
        }
        _ => 0,
    }
}

/// Restore every referenced tool catalog. Returns `None` and leaves the value
/// untouched when a reference cannot be resolved (callers must fail closed).
pub(crate) fn decode_tools_refs(
    value: &mut Value,
    resolve: &dyn Fn(&str, u64) -> Option<Vec<u8>>,
) -> bool {
    match value {
        Value::Array(items) => items
            .iter_mut()
            .all(|item| decode_tools_refs(item, resolve)),
        Value::Object(object) => {
            if let Some(reference) = object.get(TOOLS_REF_KEY).cloned() {
                let Some(sha256) = reference.get("sha256").and_then(Value::as_str) else {
                    return false;
                };
                let Some(bytes) = reference.get("bytes").and_then(Value::as_u64) else {
                    return false;
                };
                let Some(body) = resolve(sha256, bytes) else {
                    return false;
                };
                let Ok(tools) = serde_json::from_slice::<Value>(&body) else {
                    return false;
                };
                if !tools.is_array() {
                    return false;
                }
                object.remove(TOOLS_REF_KEY);
                object.insert("tools".to_string(), tools);
            }
            object
                .values_mut()
                .all(|item| decode_tools_refs(item, resolve))
        }
        _ => true,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use sha2::Digest;
    use std::collections::BTreeMap;

    fn step(tools: Value) -> Value {
        serde_json::json!({
            "contract_version": 1,
            "catalog_digest": "sha256:catalog",
            "tools": tools,
            "identity": {"step_id": "s1"},
        })
    }

    #[test]
    fn step_catalogs_round_trip_through_the_pointer() {
        let tools = serde_json::json!([{"tool_id": "read_file", "schema_digest": "sha256:s"}]);
        let mut payload = serde_json::json!({
            "step_snapshots": {"s1": step(tools.clone())},
            "calls": [],
        });
        let published: std::cell::RefCell<BTreeMap<String, Vec<u8>>> = Default::default();
        let saved = encode_tools_refs(&mut payload, &|bytes| {
            let sha = format!("sha256:{:x}", sha2::Sha256::digest(bytes));
            published.borrow_mut().insert(sha.clone(), bytes.to_vec());
            Some(sha)
        });
        assert!(saved > 0);
        assert!(payload.pointer("/step_snapshots/s1/tools").is_none());
        assert!(payload.pointer("/step_snapshots/s1/__cowd_tools_ref__").is_some());
        assert!(decode_tools_refs(&mut payload, &|sha, bytes| {
            published.borrow().get(sha).filter(|body| body.len() as u64 == bytes).cloned()
        }));
        assert_eq!(payload.pointer("/step_snapshots/s1/tools"), Some(&tools));
    }

    #[test]
    fn unrelated_tools_arrays_and_unresolvable_references_stay_inert() {
        let mut payload = serde_json::json!({
            "tools": [{"name": "not-a-step-snapshot"}],
            "list": [{"tools": [], "other": true}],
        });
        assert_eq!(encode_tools_refs(&mut payload, &|_| Some("sha256:x".into())), 0);
        assert!(payload.get("tools").is_some());
        let mut referenced = serde_json::json!({
            "__cowd_tools_ref__": {"sha256": "sha256:missing", "bytes": 3},
        });
        assert!(!decode_tools_refs(&mut referenced, &|_, _| None));
    }
}