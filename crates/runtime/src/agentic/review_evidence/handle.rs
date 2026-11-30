//! Chapter 84: the proof handle.
//!
//! A citation is a handle: `<receipt event id>:<content sha256>` signed by the
//! runtime when it returned the content. Verification therefore loads ONE durable
//! receipt and checks ownership plus content — instead of re-deriving the whole
//! provenance chain for every cited reference (the 522-refusal machine).

use std::fmt;

/// What the handle was issued for.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ProofSurface {
    /// Content returned by a read tool (`read_ref`, `read_file`, ...).
    Read,
    /// A write effect committed by this execution.
    Write,
    /// A committed artifact (the only surface a result may cite).
    Artifact,
}

impl ProofSurface {
    pub(crate) const fn as_str(self) -> &'static str {
        match self {
            Self::Read => "read",
            Self::Write => "write",
            Self::Artifact => "artifact",
        }
    }

    pub(crate) fn parse(text: &str) -> Option<Self> {
        match text {
            "read" => Some(Self::Read),
            "write" => Some(Self::Write),
            "artifact" => Some(Self::Artifact),
            _ => None,
        }
    }
}

/// One issued handle: owner + receipt identity + content digest.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ProofHandle {
    pub receipt_event_id: String,
    pub transaction_id: String,
    pub commit_cursor: u64,
    pub content_sha256: String,
    pub actor_id: String,
    pub graph_id: String,
    pub attempt: u32,
    pub surface: ProofSurface,
}

impl ProofHandle {
    pub(crate) const PREFIX: &'static str = "proof://";

    /// The citation string the model copies back: receipt id + content digest.
    /// The owner is not encoded: verification reads it from the receipt, so a
    /// model cannot claim an owner it does not have.
    pub(crate) fn encode(&self) -> String {
        format!("{}{}:{}", Self::PREFIX, self.receipt_event_id, self.content_sha256)
    }

    /// Decode `proof://<receipt>:<sha256>` into (receipt, sha).
    pub(crate) fn decode(reference: &str) -> Option<(String, String)> {
        let rest = reference.strip_prefix(Self::PREFIX)?;
        let (receipt, sha) = rest.rsplit_once(':')?;
        if receipt.is_empty() || sha.len() != 64 || !sha.chars().all(|c| c.is_ascii_hexdigit()) {
            return None;
        }
        Some((receipt.to_string(), sha.to_ascii_lowercase()))
    }

    /// Whether this handle belongs to the given execution attempt.
    pub(crate) fn belongs_to(&self, actor_id: &str, graph_id: &str, attempt: u32) -> bool {
        self.actor_id == actor_id && self.graph_id == graph_id && self.attempt == attempt
    }
}

impl fmt::Display for ProofHandle {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.encode())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn handle() -> ProofHandle {
        ProofHandle {
            receipt_event_id: "event-1".into(),
            transaction_id: "txn-1".into(),
            commit_cursor: 42,
            content_sha256: "a".repeat(64),
            actor_id: "agent:reviewer".into(),
            graph_id: "agentic-graph:x".into(),
            attempt: 3,
            surface: ProofSurface::Read,
        }
    }

    #[test]
    fn a_handle_round_trips_through_its_citation_string() {
        let handle = handle();
        let encoded = handle.encode();
        assert!(encoded.starts_with("proof://event-1:"));
        let (receipt, sha) = ProofHandle::decode(&encoded).expect("decodes");
        assert_eq!(receipt, "event-1");
        assert_eq!(sha, handle.content_sha256);
    }

    #[test]
    fn a_malformed_handle_is_refused() {
        assert!(ProofHandle::decode("tool://event-1").is_none());
        assert!(ProofHandle::decode("proof://event-1").is_none());
        assert!(ProofHandle::decode("proof://event-1:nothex").is_none());
        assert!(ProofHandle::decode("proof://:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa").is_none());
    }

    #[test]
    fn ownership_is_the_three_part_binding() {
        let handle = handle();
        assert!(handle.belongs_to("agent:reviewer", "agentic-graph:x", 3));
        assert!(!handle.belongs_to("agent:other", "agentic-graph:x", 3));
        assert!(!handle.belongs_to("agent:reviewer", "agentic-graph:y", 3));
        assert!(!handle.belongs_to("agent:reviewer", "agentic-graph:x", 4));
    }
}