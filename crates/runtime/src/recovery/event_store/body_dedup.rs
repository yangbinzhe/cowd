//! Cross-event content-body de-duplication (codec step 1).
//!
//! A transaction may carry several content envelopes whose inline bodies are
//! byte-identical (for example a tool result repeated in an effect intent and
//! a batch manifest). This module is the pure planning layer: it identifies
//! those bodies by their canonical `(sha256, bytes)` identity and returns a
//! plan which copies can be replaced by a reference to the first occurrence.
//! It does not change any wire format or read path yet; the resolver and the
//! publication hook land separately with their own tests.

use std::collections::BTreeMap;

use serde_json::Value;

/// A body is addressable when it is a schema-2 content envelope with an inline
/// body. Artifact-backed bodies are already references and must not be deduped.
pub(crate) fn inline_body_identity(value: &Value) -> Option<(String, u64)> {
    if value.get("content_schema")?.as_u64()? != 2 {
        return None;
    }
    let body = value.get("body")?;
    if body.get("kind")?.as_str()? != "inline" {
        return None;
    }
    let sha256 = value.get("sha256")?.as_str()?;
    if sha256.len() != 71 || !sha256.starts_with("sha256:") {
        return None;
    }
    let bytes = value.get("bytes")?.as_u64()?;
    Some((sha256.to_string(), bytes))
}

/// Which later bodies can reference an earlier identical body.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct BodyDedupPlan {
    /// Indexes of bodies that must be kept in full.
    pub originals: Vec<usize>,
    /// `duplicate index -> original index`, in increasing duplicate order.
    pub references: BTreeMap<usize, usize>,
}

impl BodyDedupPlan {
    pub(crate) fn is_empty(&self) -> bool {
        self.references.is_empty()
    }

    /// Bytes saved in the transaction body before any envelope overhead.
    pub(crate) fn saved_bytes(&self, bodies: &[Value]) -> u64 {
        self.references
            .keys()
            .filter_map(|index| bodies.get(*index))
            .filter_map(|value| value.get("bytes").and_then(Value::as_u64))
            .sum()
    }
}

pub(crate) fn plan_body_dedup(bodies: &[Value]) -> BodyDedupPlan {
    let mut first_seen: BTreeMap<(String, u64), usize> = BTreeMap::new();
    let mut plan = BodyDedupPlan::default();
    for (index, body) in bodies.iter().enumerate() {
        let Some(identity) = inline_body_identity(body) else {
            continue;
        };
        match first_seen.get(&identity) {
            Some(original) => {
                plan.references.insert(index, *original);
            }
            None => {
                first_seen.insert(identity, index);
                plan.originals.push(index);
            }
        }
    }
    plan
}

/// Resolve a planned layer back to the original bodies (the read-side contract
/// the future resolver must satisfy). Duplicates are replaced by clones of the
/// body they reference; originals stay untouched.
pub(crate) fn expand_deduped_bodies(
    bodies: &[Value],
    plan: &BodyDedupPlan,
) -> Option<Vec<Value>> {
    let mut resolved = Vec::with_capacity(bodies.len());
    for (index, body) in bodies.iter().enumerate() {
        match plan.references.get(&index) {
            None => resolved.push(body.clone()),
            Some(original) => resolved.push(bodies.get(*original)?.clone()),
        }
    }
    Some(resolved)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn envelope(sha: &str, bytes: u64, value: Value) -> Value {
        json!({
            "content_schema": 2,
            "sha256": sha,
            "bytes": bytes,
            "body": {"kind": "inline", "value": value},
        })
    }

    #[test]
    fn identical_inline_bodies_reference_the_first_copy() {
        let sha = format!("sha256:{}", "a".repeat(64));
        let bodies = vec![
            envelope(&sha, 42, json!({"tool": "read_file"})),
            envelope(&sha, 42, json!({"tool": "read_file"})),
            envelope(&sha, 42, json!({"tool": "read_file"})),
        ];
        let plan = plan_body_dedup(&bodies);
        assert_eq!(plan.originals, vec![0]);
        assert_eq!(plan.references.get(&1), Some(&0));
        assert_eq!(plan.references.get(&2), Some(&0));
        assert_eq!(plan.saved_bytes(&bodies), 84);
        assert_eq!(expand_deduped_bodies(&bodies, &plan), Some(bodies.clone()));
    }

    #[test]
    fn different_bytes_or_digests_are_not_merged() {
        let sha_a = format!("sha256:{}", "a".repeat(64));
        let sha_b = format!("sha256:{}", "b".repeat(64));
        let bodies = vec![
            envelope(&sha_a, 10, json!({"x": 1})),
            envelope(&sha_b, 10, json!({"x": 2})),
            envelope(&sha_a, 11, json!({"x": 1})),
        ];
        let plan = plan_body_dedup(&bodies);
        assert_eq!(plan.originals, vec![0, 1, 2]);
        assert!(plan.is_empty());
    }

    #[test]
    fn artifact_backed_and_malformed_bodies_are_ignored() {
        let sha = format!("sha256:{}", "a".repeat(64));
        let bodies = vec![
            json!({"content_schema": 2, "sha256": sha, "bytes": 4,
                   "body": {"kind": "artifact_ref", "artifact": {"selector": "artifact://x"}}}),
            json!({"plain": true}),
            json!({"content_schema": 2, "sha256": "short", "bytes": 4,
                   "body": {"kind": "inline", "value": {"x": 1}}}),
        ];
        assert_eq!(plan_body_dedup(&bodies), BodyDedupPlan::default());
    }
}