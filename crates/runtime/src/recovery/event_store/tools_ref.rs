//! Step-catalog (`StepSnapshot.tools`) payload references (v59).
//!
//! A Step snapshot repeats the whole tool catalog in every event that carries
//! it (run10: 285 copies / 4870kB, 3912kB redundant). The codec replaces the
//! array, only inside objects that are shaped like a StepSnapshot (they also
//! carry `catalog_digest` and `contract_version`), with a digest pointer. The
//! rest of the payload JSON is untouched and round-trips exactly.

use serde_json::Value;

pub(crate) const TOOLS_REF_KEY: &str = "__cowd_tools_ref__";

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