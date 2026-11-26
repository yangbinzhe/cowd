//! Canonical tool-catalog digest (v59 payload-ref step).
//!
//! Step snapshots repeat the same tool catalog in many payloads. A canonical
//! digest over the catalog JSON lets a future writer publish the catalog once
//! and carry `digest` elsewhere. This module is only the identity primitive:
//! object key order is irrelevant, array order and every value are not.

use serde_json::Value;

pub(crate) fn canonical_json(value: &Value) -> String {
    match value {
        Value::Object(map) => {
            let mut entries: Vec<(&String, &Value)> = map.iter().collect();
            entries.sort_by(|left, right| left.0.cmp(right.0));
            let mut out = String::from("{");
            for (index, (key, value)) in entries.into_iter().enumerate() {
                if index > 0 {
                    out.push(',');
                }
                out.push_str(&serde_json::to_string(key).unwrap_or_default());
                out.push(':');
                out.push_str(&canonical_json(value));
            }
            out.push('}');
            out
        }
        Value::Array(items) => {
            let rendered: Vec<String> = items.iter().map(canonical_json).collect();
            format!("[{}]", rendered.join(","))
        }
        other => serde_json::to_string(other).unwrap_or_default(),
    }
}

pub(crate) fn tool_catalog_digest(value: &Value) -> String {
    crate::context_evidence::read_sha256(canonical_json(value).as_bytes())
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn object_key_order_does_not_change_the_digest() {
        let a = json!({"tools": [{"name": "read_file", "parameters": {"path": "p"}}], "version": 1});
        let b = json!({"version": 1, "tools": [{"parameters": {"path": "p"}, "name": "read_file"}]});
        assert_eq!(tool_catalog_digest(&a), tool_catalog_digest(&b));
    }

    #[test]
    fn array_order_and_values_are_part_of_the_identity() {
        let base = json!({"tools": [{"name": "a"}, {"name": "b"}]});
        let reordered = json!({"tools": [{"name": "b"}, {"name": "a"}]});
        let changed = json!({"tools": [{"name": "a"}, {"name": "c"}]});
        assert_ne!(tool_catalog_digest(&base), tool_catalog_digest(&reordered));
        assert_ne!(tool_catalog_digest(&base), tool_catalog_digest(&changed));
        assert!(tool_catalog_digest(&base).starts_with("sha256:"));
    }
}