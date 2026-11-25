//! Original Memory lifecycle transaction inputs and durable derived-cleanup facts.
//! These records belong to MemoryStore, never to a Gateway retry or a projection.
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use super::Result;
use crate::{MemoryEntry, MemoryError, MemoryId, MemoryLifecycleEvent, MemoryState};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MemorySourceFence {
    pub source_ref: String,
    pub scope_key: String,
    pub delete_epoch: u64,
    pub retired: bool,
}

impl MemorySourceFence {
    /// Reserve borrowed metadata before cloning it into a source snapshot.
    pub fn read_bytes(&self, budget_bytes: usize) -> Result<usize> {
        reserved_source_bytes(self, budget_bytes)
    }

    /// A committed typed retirement never becomes live again. Later epochs
    /// preserve all earlier retirement proofs within the exact immutable scope.
    pub fn verifies_retirement(&self, expected: &Self) -> Result<()> {
        let id = expected
            .source_ref
            .strip_prefix("memory:")
            .and_then(|id| uuid::Uuid::parse_str(id).ok())
            .ok_or_else(|| MemoryError::Store("invalid Memory retirement source".into()))?;
        if expected.source_ref != format!("memory:{id}")
            || !expected.retired
            || expected.delete_epoch == 0
            || expected.scope_key.is_empty()
            || self.source_ref != expected.source_ref
            || self.scope_key != expected.scope_key
            || !self.retired
            || self.delete_epoch < expected.delete_epoch
        {
            return Err(MemoryError::Store(
                "foreign or stale Memory retirement proof".into(),
            ));
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct MemoryLifecycleMutation {
    pub mutation_id: String,
    pub scope_key: String,
    pub expected_entry_digest: String,
    pub expected_history: Option<String>,
    pub event: MemoryLifecycleEvent,
    #[serde(default = "origin_revocation_default", skip_deserializing)]
    revoke_origin: bool,
    #[serde(default, skip_serializing_if = "is_false")]
    erase_body: bool,
    #[serde(default, skip_serializing_if = "is_false")]
    legacy_adoption: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MemoryCleanupPending {
    pub mutation_id: String,
    pub memory_id: MemoryId,
    pub source: MemorySourceFence,
    #[serde(default)]
    pub knowledge_receipt_digest: Option<String>,
    pub auxiliary_confirmed: bool,
}

impl MemoryCleanupPending {
    pub fn validate_receipt(&self, receipt: &MemoryLifecycleReceipt) -> Result<()> {
        self.validate()?;
        receipt.source.verifies_retirement(&receipt.source)?;
        if self.mutation_id != receipt.mutation_id
            || self.memory_id != receipt.event.memory_id
            || self.source != receipt.source
        {
            return Err(MemoryError::StaleSource);
        }
        Ok(())
    }

    pub fn validate(&self) -> Result<()> {
        self.source.verifies_retirement(&self.source)?;
        if self.mutation_id.is_empty()
            || self.source.source_ref != format!("memory:{}", self.memory_id)
            || self
                .knowledge_receipt_digest
                .as_ref()
                .is_some_and(|digest| {
                    digest.len() != 64
                        || !digest
                            .bytes()
                            .all(|c| c.is_ascii_digit() || (b'a'..=b'f').contains(&c))
                })
        {
            return Err(MemoryError::Store("invalid Memory cleanup binding".into()));
        }
        Ok(())
    }

    pub fn confirm_knowledge(
        &mut self,
        receipt: Option<&crate::knowledge::MemorySourceQuarantineReceipt>,
    ) -> Result<()> {
        self.validate()?;
        if let Some(receipt) = receipt {
            let digest = receipt
                .digest()
                .map_err(|_| MemoryError::Store("invalid Knowledge retirement receipt".into()))?;
            if receipt.source != self.source
                || self
                    .knowledge_receipt_digest
                    .as_ref()
                    .is_some_and(|old| old != &digest)
            {
                return Err(MemoryError::Store(
                    "foreign Knowledge retirement receipt".into(),
                ));
            }
            self.knowledge_receipt_digest = Some(digest);
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct MemoryLifecycleReceipt {
    pub mutation_id: String,
    pub command_digest: String,
    pub event: MemoryLifecycleEvent,
    pub source: MemorySourceFence,
    /// Physical body/verbatim removal only. Derived cleanup remains pending
    /// until the original Knowledge and auxiliary receipts are confirmed.
    #[serde(default, skip_serializing_if = "is_false")]
    pub body_erased: bool,
}

/// Read-only observation of an original Erase. The receipt is immutable;
/// cleanup is the exact original obligation, including a confirmed record.
/// Missing/unreadable cleanup is unknown, never inferred from an empty page.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct MemoryErasureResult {
    pub receipt: MemoryLifecycleReceipt,
    pub cleanup: Option<MemoryCleanupPending>,
    /// These materials may remain. Neither body_erased nor cleanup confirmation
    /// claims their physical deletion, or that they currently exist.
    pub may_retain: [&'static str; 3],
}

impl MemoryErasureResult {
    pub fn observe(
        receipt: MemoryLifecycleReceipt,
        cleanup: Option<MemoryCleanupPending>,
    ) -> Result<Self> {
        if !receipt.body_erased
            || receipt.mutation_id.is_empty()
            || receipt.source.source_ref != format!("memory:{}", receipt.event.memory_id)
        {
            return Err(MemoryError::StaleSource);
        }
        receipt.source.verifies_retirement(&receipt.source)?;
        if let Some(pending) = &cleanup {
            pending.validate_receipt(&receipt)?;
        }
        Ok(Self {
            receipt,
            cleanup,
            may_retain: [
                "historical_audit_summaries",
                "immutable_knowledge_evidence",
                "derived_memory_and_historical_projections",
            ],
        })
    }

    /// Only the original Knowledge/auxiliary obligations, not all retained
    /// material. None means the confirmation state could not be established.
    pub fn cleanup_confirmed(&self) -> Option<bool> {
        self.cleanup.as_ref().map(|pending| {
            pending.knowledge_receipt_digest.is_some() && pending.auxiliary_confirmed
        })
    }
}

/// A read-only migration page. Unmaterializable rows stay unavailable, but
/// their identities advance the scan so an independent source is not starved.
#[derive(Debug, Default)]
pub struct MemoryLegacyLifecyclePage {
    pub after_id: Option<String>,
    pub entries: Vec<(MemoryEntry, String)>,
    pub unavailable_ids: Vec<String>,
}

/// A synchronous, narrow read port for the synchronous Knowledge owner. Both
/// adapters read their original Memory state; no writable mirror is permitted.
pub trait MemorySourceFenceReader: Send + Sync {
    fn read_source_fence(&self, source_ref: &str) -> Result<Option<MemorySourceFence>>;

    /// Original live body cut, reserved before materialization. A missing or
    /// retired source cannot authorize a newly prepared derived write.
    fn read_source_revision(
        &self,
        source_ref: &str,
        budget_bytes: usize,
    ) -> Result<Option<MemorySourceRevisionRead>>;

    /// Read one bounded original frame. Native owners override this with one
    /// guard/transaction and charge shared ancestry once. The fallback is
    /// conservative for custom readers, without inventing reusable read credit.
    fn read_source_revisions(
        &self,
        roots: &[MemoryId],
        budget_bytes: usize,
    ) -> Result<(
        std::collections::BTreeMap<MemoryId, Option<MemorySourceRevisionRead>>,
        usize,
    )> {
        if roots.len() > crate::knowledge::KNOWLEDGE_READ_MAX_ROWS {
            return Err(MemoryError::SourceReadLimit);
        }
        let mut remaining = budget_bytes;
        let mut frame = std::collections::BTreeMap::new();
        for id in roots {
            if frame.contains_key(id) {
                continue;
            }
            let read = self.read_source_revision(&format!("memory:{id}"), remaining)?;
            if let Some(read) = &read {
                remaining = remaining
                    .checked_sub(read.materialized_bytes)
                    .ok_or(MemoryError::SourceReadLimit)?;
            }
            frame.insert(*id, read);
        }
        Ok((frame, budget_bytes - remaining))
    }

    /// Typed retirement is irreversible in the original owner. An older epoch
    /// remains retired after a later retirement; it must not strand its own
    /// durable cleanup obligation. Legacy epoch-zero observations are not proofs.
    fn verify_retirement(
        &self,
        expected: &MemorySourceFence,
    ) -> std::result::Result<VerifiedMemoryRetirement, MemoryRetirementVerificationError> {
        expected
            .verifies_retirement(expected)
            .map_err(|_| MemoryRetirementVerificationError::Stale)?;
        let current = self
            .read_source_fence(&expected.source_ref)
            .map_err(MemoryRetirementVerificationError::Read)?
            .ok_or(MemoryRetirementVerificationError::Unknown)?;
        current
            .verifies_retirement(expected)
            .map_err(|_| MemoryRetirementVerificationError::Stale)?;
        Ok(VerifiedMemoryRetirement {
            source: expected.clone(),
        })
    }
}

#[derive(Debug, thiserror::Error)]
pub enum MemoryRetirementVerificationError {
    #[error("Memory retirement source read failed")]
    Read(#[source] MemoryError),
    #[error("Memory retirement source is unknown")]
    Unknown,
    #[error("Memory retirement source does not match the proof")]
    Stale,
}

/// Transient proof from the original Memory reader, never deserializable input
/// or a writable mirror. Its constructor stays inside this owner module.
#[derive(Debug, Clone)]
pub struct VerifiedMemoryRetirement {
    source: MemorySourceFence,
}
impl VerifiedMemoryRetirement {
    pub fn source(&self) -> &MemorySourceFence {
        &self.source
    }
}

/// Read-only source facts, never an authorization grant. The current caller's
/// scope and cognitive read leases are checked at the actual use boundary.
#[derive(Debug, Clone)]
pub struct MemorySourceAccess {
    pub scope: crate::MemoryScope,
    pub visibility: crate::AgentVisibility,
    pub source_agent: Option<String>,
    pub layer: crate::MemoryLayer,
    pub source: crate::MemorySource,
    pub always_active: bool,
}
impl MemorySourceAccess {
    pub fn of(entry: &MemoryEntry) -> Self {
        Self {
            scope: entry.scope.clone(),
            visibility: entry.visibility.clone(),
            source_agent: entry.source_agent.clone(),
            layer: entry.layer,
            source: entry.source,
            always_active: entry
                .tags
                .iter()
                .any(|tag| matches!(tag.as_str(), "memory-policy:always" | "always-active")),
        }
    }
}

/// Ephemeral eligibility of an original source frame, never a writable state.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MemorySourceEligibility {
    Current,
    Obsolete,
    LegacyUnknown,
}

#[derive(Debug, Clone)]
pub struct MemorySourceRevisionRead {
    /// Specifically old automatic bodies without their original input binding.
    pub legacy_provenance_unknown: bool,
    pub origin_retired: bool,
    /// Facts read from the original body in the same cut as its revision.
    pub access: Option<MemorySourceAccess>,
    pub packet_content_digest: Option<String>,
    pub packet_atom: Option<crate::MemoryAtomView>,
    pub revision: Option<MemoryEntryRevision>,
    pub fence: MemorySourceFence,
    pub materialized_bytes: usize,
}

pub(crate) fn reserved_source_bytes(value: &impl Serialize, budget_bytes: usize) -> Result<usize> {
    struct Reserved {
        used: usize,
        limit: usize,
    }
    impl std::io::Write for Reserved {
        fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
            let next = self
                .used
                .checked_add(bytes.len())
                .filter(|n| *n <= self.limit)
                .ok_or_else(|| std::io::Error::other("Memory source read budget exceeded"))?;
            self.used = next;
            Ok(bytes.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }
    let mut reserved = Reserved {
        used: 0,
        limit: budget_bytes,
    };
    serde_json::to_writer(&mut reserved, value).map_err(|error| {
        if error.is_io() {
            MemoryError::SourceReadLimit
        } else {
            MemoryError::Serialisation(error)
        }
    })?;
    Ok(reserved.used)
}

/// Shared native predicate; callers must hold the original body/history/fence
/// read cut until their dependent commit, rather than reloading a later head.
pub fn live_source_revision(
    source_ref: &str,
    entry: &MemoryEntry,
    history: Option<&str>,
    fence: Option<&MemorySourceFence>,
    budget_bytes: usize,
) -> Result<MemorySourceRevisionRead> {
    let materialized_bytes = reserved_source_bytes(&(entry, history, fence), budget_bytes)?;
    if source_ref != format!("memory:{}", entry.id)
        || fence.is_some_and(|fence| {
            fence.source_ref != source_ref || fence.scope_key != entry.scope.scope_key()
        })
    {
        return Err(MemoryError::Store(
            "Memory source/body identity mismatch".into(),
        ));
    }
    let mut source = fence.cloned().unwrap_or(MemorySourceFence {
        source_ref: source_ref.into(),
        scope_key: entry.scope.scope_key(),
        delete_epoch: 0,
        retired: false,
    });
    source.retired |= lifecycle_retired(entry.id, history)?;
    let mut atom =
        crate::MemoryAtomView::from_entry(entry, crate::MemoryInformationState::Orientation);
    if let Some(history) = history {
        let events: Vec<MemoryLifecycleEvent> = serde_json::from_str(history)?;
        if let Some(event) = events.last() {
            atom.state = event.to;
        }
    }
    Ok(MemorySourceRevisionRead {
        legacy_provenance_unknown: false,
        origin_retired: false,
        packet_atom: Some(atom),
        access: (!source.retired).then(|| MemorySourceAccess::of(entry)),
        packet_content_digest: (!source.retired).then(|| {
            crate::kernel::packet_content_digest(
                &entry.title,
                &crate::kernel::truncate_memory_content_preview(&entry.content),
            )
        }),
        revision: if source.retired {
            None
        } else {
            Some(MemoryEntryRevision::of(entry)?)
        },
        fence: source,
        materialized_bytes,
    })
}

/// Immutable identity of one automatic extraction input in the original owner.
/// Retirement is recorded against this origin, so a late paraphrase/new UUID
/// cannot turn the same deleted input into a fresh source.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MemoryExtractionOrigin {
    scope_key: String,
    session_id: String,
    agent_id: String,
    batch_tag: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    turn_ref: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    source_readset: Vec<MemoryEntryRevision>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    target_memory_id: Option<MemoryId>,
}
impl MemoryExtractionOrigin {
    /// Runtime mutation targets are stable producer identities. For example,
    /// private_note derives its ID from the authenticated Session/Agent/action
    /// and journals that exact ID before this original native transaction.
    pub fn for_turn_entry(
        turn: &crate::MemoryTurnContext,
        entry: &mut MemoryEntry,
    ) -> Result<Self> {
        reserved_source_bytes(
            &(turn, entry.id),
            crate::knowledge::KNOWLEDGE_READ_MAX_BYTES,
        )?;
        let seed = Sha256::digest(serde_json::to_vec(&(
            "cowd.memory.turn-write.v1",
            turn,
            entry.id,
        ))?);
        let id = uuid::Uuid::from_slice(&seed[..16]).map_err(|_| MemoryError::StaleSource)?;
        let tag = format!("memory-turn:{id}");
        if !entry.tags.contains(&tag) {
            entry.tags.push(tag.clone());
        }
        Self::capture(turn, entry, &tag, Some(entry.id))
    }

    pub fn for_entry(
        turn: &crate::MemoryTurnContext,
        entry: &MemoryEntry,
        batch_tag: &str,
    ) -> Result<Self> {
        Self::capture(turn, entry, batch_tag, None)
    }

    fn capture(
        turn: &crate::MemoryTurnContext,
        entry: &MemoryEntry,
        batch_tag: &str,
        target_memory_id: Option<MemoryId>,
    ) -> Result<Self> {
        reserved_source_bytes(
            &turn.source_readset,
            crate::knowledge::KNOWLEDGE_READ_MAX_BYTES,
        )?;
        let mut cuts = turn
            .source_readset
            .clone()
            .ok_or(MemoryError::StaleSource)?;
        cuts.sort_by(|a, b| {
            (&a.memory_id, &a.scope_key, &a.body_digest).cmp(&(
                &b.memory_id,
                &b.scope_key,
                &b.body_digest,
            ))
        });
        cuts.dedup();
        let origin = Self {
            scope_key: entry.scope.scope_key(),
            session_id: turn.session_id.clone(),
            agent_id: turn.agent_id.clone(),
            batch_tag: batch_tag.into(),
            turn_ref: turn.turn_ref.clone(),
            source_readset: cuts,
            target_memory_id,
        };
        origin.validate_entry(entry)?;
        Ok(origin)
    }
    pub fn validate_entry(&self, entry: &MemoryEntry) -> Result<()> {
        let automatic = self.batch_tag.starts_with("extraction-batch:");
        let prefix = if automatic {
            "extraction-batch:"
        } else {
            "memory-turn:"
        };
        let batch = self
            .batch_tag
            .strip_prefix(prefix)
            .and_then(|id| uuid::Uuid::parse_str(id).ok());
        if batch.is_none_or(|id| self.batch_tag != format!("{prefix}{id}"))
            || (automatic
                && (entry.source != crate::MemorySource::AutoExtracted
                    || self.target_memory_id.is_some()))
            || (!automatic && self.target_memory_id != Some(entry.id))
            || self.scope_key != entry.scope.scope_key()
            || entry.session_id.as_deref() != Some(self.session_id.as_str())
            || entry.source_agent.as_deref() != Some(self.agent_id.as_str())
            || !entry.tags.contains(&self.batch_tag)
            || entry.tags.iter().any(|tag| {
                (tag.starts_with("extraction-batch:") || tag.starts_with("memory-turn:"))
                    && tag != &self.batch_tag
            })
        {
            return Err(MemoryError::StaleSource);
        }
        Ok(())
    }
    pub fn source_readset(&self) -> &[MemoryEntryRevision] {
        &self.source_readset
    }
    pub fn binding_key(id: MemoryId) -> String {
        format!("memory_extraction_origin:{id}")
    }
    pub fn retirement_fence(&self, original: &MemorySourceFence) -> Result<MemorySourceFence> {
        Ok(MemorySourceFence {
            source_ref: format!("memory-origin:{}", self.key()?),
            scope_key: self.scope_key.clone(),
            delete_epoch: original.delete_epoch,
            retired: true,
        })
    }
    pub fn retirement_ref(&self) -> Result<String> {
        Ok(format!("memory-origin:{}", self.key()?))
    }
    pub fn key(&self) -> Result<String> {
        let mut hash = Sha256::new();
        hash.update(b"cowd:memory-extraction-origin:v1\0");
        hash.update(serde_json::to_vec(self)?);
        Ok(format!("sha256:{:x}", hash.finalize()))
    }
}

/// A compare-and-swap witness for the original body, not an authorization grant.
/// Accepted-use observations do not change the body's semantic revision.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MemoryEntryRevision {
    pub memory_id: MemoryId,
    pub scope_key: String,
    pub body_digest: String,
}

impl MemoryEntryRevision {
    /// Reserve a borrowed accumulated readset before extending its carrier.
    pub fn reserve_extension(cuts: &[Self], next: &Self, budget_bytes: usize) -> Result<()> {
        reserved_source_bytes(&(cuts, next), budget_bytes).map(|_| ())
    }

    pub fn of(entry: &MemoryEntry) -> Result<Self> {
        let mut body = serde_json::to_value(entry).map_err(MemoryError::Serialisation)?;
        if let Some(body) = body.as_object_mut() {
            body.remove("access_count");
            body.remove("last_accessed_at");
        }
        Ok(Self {
            memory_id: entry.id,
            scope_key: entry.scope.scope_key(),
            body_digest: typed_digest("cowd.memory.body-revision.v1", &body)?,
        })
    }

    pub fn validate_replace(
        &self,
        current: &MemoryEntry,
        next: &MemoryEntry,
    ) -> Result<MemoryEntry> {
        if self != &Self::of(current)?
            || next.id != self.memory_id
            || next.scope.scope_key() != self.scope_key
            || next.source != current.source
        {
            return Err(MemoryError::Store(
                "stale or foreign Memory target revision".into(),
            ));
        }
        let mut next = next.clone();
        next.access_count = next.access_count.max(current.access_count);
        next.last_accessed_at = next.last_accessed_at.max(current.last_accessed_at);
        Ok(next)
    }
}

/// Legacy/imported lifecycle bytes are still source evidence. Missing new
/// receipt tables cannot turn an archived old snapshot into an active source.
pub fn lifecycle_retired(memory_id: MemoryId, raw: Option<&str>) -> Result<bool> {
    let events = read_lifecycle_history(memory_id, raw)?;
    Ok(events
        .last()
        .is_some_and(|event| matches!(event.to, MemoryState::Archived | MemoryState::Superseded)))
}

/// Original lifecycle bytes have one interpretation for migration, recall and
/// source CAS. A retired history cannot become live through a malformed tail.
pub fn read_lifecycle_history(
    memory_id: MemoryId,
    raw: Option<&str>,
) -> Result<Vec<MemoryLifecycleEvent>> {
    let events: Vec<MemoryLifecycleEvent> = raw
        .map(serde_json::from_str)
        .transpose()
        .map_err(|error| MemoryError::Store(format!("decode lifecycle history: {error}")))?
        .unwrap_or_default();
    let mut previous = None;
    for event in &events {
        if event.memory_id != memory_id
            || event.from != previous
            || event.session_id.is_empty()
            || event.agent_id.is_empty()
            || previous.is_some_and(|state| {
                matches!(state, MemoryState::Archived | MemoryState::Superseded)
                    && !matches!(event.to, MemoryState::Archived | MemoryState::Superseded)
            })
        {
            return Err(MemoryError::StaleSource);
        }
        previous = Some(event.to);
    }
    Ok(events)
}

fn typed_digest(domain: &str, value: &impl Serialize) -> Result<String> {
    let mut digest = Sha256::new();
    digest.update(domain.as_bytes());
    digest.update([0]);
    digest.update(serde_json::to_vec(value).map_err(MemoryError::Serialisation)?);
    Ok(format!("{:x}", digest.finalize()))
}

fn is_false(value: &bool) -> bool {
    !*value
}

fn auxiliary_memory_id(source: &str, declared_memory: bool) -> Result<Option<MemoryId>> {
    let explicit = source.strip_prefix("memory:");
    if !declared_memory && explicit.is_none() {
        return Ok(None);
    }
    let raw = explicit.unwrap_or(source);
    let id = raw
        .parse::<MemoryId>()
        .map_err(|_| MemoryError::StaleSource)?;
    if raw != id.to_string() {
        return Err(MemoryError::StaleSource);
    }
    Ok(Some(id))
}

/// Validate the original auxiliary provenance without guessing that file,
/// conversation or orphan-placeholder UUIDs name Memory bodies.
pub fn auxiliary_source_cuts(
    entities: &[crate::entity::Entity],
    triples: &[crate::entity::Triple],
) -> Result<std::collections::BTreeMap<MemoryId, MemoryEntryRevision>> {
    if entities.len().saturating_add(triples.len()) > crate::knowledge::KNOWLEDGE_READ_MAX_ROWS {
        return Err(MemoryError::SourceReadLimit);
    }
    reserved_source_bytes(
        &(entities, triples),
        crate::knowledge::KNOWLEDGE_READ_MAX_BYTES,
    )?;
    if entities
        .iter()
        .map(|value| &value.id)
        .collect::<std::collections::BTreeSet<_>>()
        .len()
        != entities.len()
        || triples
            .iter()
            .map(|value| &value.id)
            .collect::<std::collections::BTreeSet<_>>()
            .len()
            != triples.len()
        || entities.iter().any(|value| value.id.is_empty())
        || triples.iter().any(|value| value.id.is_empty())
    {
        return Err(MemoryError::StaleSource);
    }
    let mut cuts = std::collections::BTreeMap::new();
    let mut add = |cut: &MemoryEntryRevision| -> Result<()> {
        if cuts.get(&cut.memory_id).is_some_and(|old| old != cut) {
            return Err(MemoryError::StaleSource);
        }
        cuts.insert(cut.memory_id, cut.clone());
        Ok(())
    };
    for entity in entities {
        let ids = entity
            .source_ids
            .iter()
            .map(|source| auxiliary_memory_id(source, entity.source_type == "memory"))
            .collect::<Result<Vec<_>>>()?
            .into_iter()
            .flatten()
            .collect::<std::collections::BTreeSet<_>>();
        let cut_ids = entity
            .memory_source_revisions
            .iter()
            .map(|cut| cut.memory_id)
            .collect::<std::collections::BTreeSet<_>>();
        if (entity.source_type == "memory" && ids.is_empty())
            || ids != cut_ids
            || cut_ids.len() != entity.memory_source_revisions.len()
        {
            // Historical missing cuts are unknown. Never adopt a fresh head.
            return Err(MemoryError::StaleSource);
        }
        for cut in &entity.memory_source_revisions {
            add(cut)?;
        }
    }
    for triple in triples {
        let id = triple
            .source
            .as_deref()
            .map(|source| auxiliary_memory_id(source, triple.memory_source_revision.is_some()))
            .transpose()?
            .flatten();
        if id
            != triple
                .memory_source_revision
                .as_ref()
                .map(|cut| cut.memory_id)
        {
            return Err(MemoryError::StaleSource);
        }
        if let Some(cut) = &triple.memory_source_revision {
            add(cut)?;
        }
    }
    Ok(cuts)
}

/// Filter only known obsolete support from one original captured snapshot.
/// Unknown input remains an error; no new source cut is manufactured here.
pub fn filter_auxiliary_source_frame(
    scope_key: &str,
    entities: &[crate::entity::Entity],
    triples: &[crate::entity::Triple],
    frame: &std::collections::BTreeMap<MemoryId, Option<MemorySourceRevisionRead>>,
) -> Result<(Vec<crate::entity::Entity>, Vec<crate::entity::Triple>)> {
    let cuts = auxiliary_source_cuts(entities, triples)?;
    let mut live = std::collections::BTreeSet::new();
    for (id, cut) in cuts {
        let read = frame
            .get(&id)
            .and_then(Option::as_ref)
            .ok_or(MemoryError::StaleSource)?;
        if read.fence.source_ref != format!("memory:{id}")
            || read.fence.scope_key != cut.scope_key
            || cut.scope_key != scope_key
            || cut.scope_key.starts_with("legacy_agent_")
        {
            return Err(MemoryError::StaleSource);
        }
        if read.fence.retired || read.origin_retired || read.legacy_provenance_unknown {
            continue;
        }
        let actual = read.revision.as_ref().ok_or(MemoryError::StaleSource)?;
        if actual == &cut {
            live.insert(id);
        }
    }
    let mut kept_entities = Vec::new();
    for original in entities {
        let mut entity = original.clone();
        let mut kept_sources = Vec::new();
        for source in &entity.source_ids {
            let id = auxiliary_memory_id(source, entity.source_type == "memory")?;
            if id.is_none_or(|id| live.contains(&id)) {
                kept_sources.push(source.clone());
            }
        }
        if !entity.source_ids.is_empty() && kept_sources.is_empty() {
            continue;
        }
        entity.source_ids = kept_sources;
        entity
            .memory_source_revisions
            .retain(|cut| live.contains(&cut.memory_id));
        kept_entities.push(entity);
    }
    let mut kept_triples = Vec::new();
    for triple in triples {
        if triple
            .memory_source_revision
            .as_ref()
            .is_none_or(|cut| live.contains(&cut.memory_id))
        {
            kept_triples.push(triple.clone());
        }
    }
    Ok((kept_entities, kept_triples))
}

/// Preserve original held rows omitted by the active projection. This does
/// not admit them as readable/new inputs. Only original retirement cleanup can
/// remove their unresolved source support; a filtered snapshot is not Erase.
pub fn retain_held_auxiliary(
    old_entities: &[crate::entity::Entity],
    old_triples: &[crate::entity::Triple],
    active_old_entities: &[crate::entity::Entity],
    entities: &[crate::entity::Entity],
    triples: &[crate::entity::Triple],
    held_sources: &std::collections::BTreeSet<MemoryId>,
) -> Result<(Vec<crate::entity::Entity>, Vec<crate::entity::Triple>)> {
    let held_entities = old_entities
        .iter()
        .filter(|old| {
            old.memory_source_revisions
                .iter()
                .any(|cut| held_sources.contains(&cut.memory_id))
        })
        .collect::<Vec<_>>();
    let held_triples = old_triples
        .iter()
        .filter(|old| {
            !triples.iter().any(|new| new.id == old.id)
                && old
                    .memory_source_revision
                    .as_ref()
                    .is_some_and(|cut| held_sources.contains(&cut.memory_id))
        })
        .collect::<Vec<_>>();
    reserved_source_bytes(
        &(entities, triples, &held_entities, &held_triples),
        crate::knowledge::KNOWLEDGE_READ_MAX_BYTES,
    )?;
    let mut entities = entities.to_vec();
    for old in held_entities {
        if let Some(next) = entities.iter_mut().find(|next| next.id == old.id) {
            if active_old_entities
                .iter()
                .find(|active| active.id == old.id)
                .map(serde_json::to_value)
                .transpose()?
                .as_ref()
                == Some(&serde_json::to_value(&*next)?)
            {
                // Exact read/maintenance roundtrip preserves the original
                // unresolved support. This accepts no changed metadata/cut.
                *next = old.clone();
            }
        } else {
            entities.push(old.clone());
        }
    }
    let mut triples = triples.to_vec();
    triples.extend(held_triples.into_iter().cloned());
    Ok((entities, triples))
}

/// Compile the existing maintenance/recall snapshot before native commit/use.
/// Native writers still revalidate these exact cuts under their original locks.
pub fn filter_auxiliary_snapshot(
    reader: &dyn MemorySourceFenceReader,
    scope_key: &str,
    entities: &[crate::entity::Entity],
    triples: &[crate::entity::Triple],
) -> Result<(Vec<crate::entity::Entity>, Vec<crate::entity::Triple>)> {
    let cuts = auxiliary_source_cuts(entities, triples)?;
    let bytes = reserved_source_bytes(
        &(entities, triples),
        crate::knowledge::KNOWLEDGE_READ_MAX_BYTES,
    )?;
    let remaining = crate::knowledge::KNOWLEDGE_READ_MAX_BYTES - bytes;
    let (frame, spent) =
        reader.read_source_revisions(&cuts.keys().copied().collect::<Vec<_>>(), remaining)?;
    if spent > remaining {
        return Err(MemoryError::SourceReadLimit);
    }
    filter_auxiliary_source_frame(scope_key, entities, triples, &frame)
}

/// Remove only the exact retired Memory support. External UUIDs and other
/// scopes are not reclassified as Memory by this cleanup operation.
pub fn retire_auxiliary_support(
    source: &MemorySourceFence,
    entities: &[crate::entity::Entity],
    triples: &[crate::entity::Triple],
) -> Result<(Vec<crate::entity::Entity>, Vec<crate::entity::Triple>)> {
    source.verifies_retirement(source)?;
    let id = auxiliary_memory_id(&source.source_ref, true)?.ok_or(MemoryError::StaleSource)?;
    let raw = id.to_string();
    let mut kept = Vec::new();
    for original in entities {
        let mut entity = original.clone();
        let typed = entity.source_type == "memory"
            || entity
                .memory_source_revisions
                .iter()
                .any(|cut| cut.memory_id == id);
        entity
            .source_ids
            .retain(|value| value != &source.source_ref && (!typed || value != &raw));
        entity
            .memory_source_revisions
            .retain(|cut| cut.memory_id != id);
        if !original.source_ids.is_empty() && entity.source_ids.is_empty() {
            continue;
        }
        kept.push(entity);
    }
    let triples = triples
        .iter()
        .filter(|triple| {
            triple.source.as_deref() != Some(source.source_ref.as_str())
                && !triple
                    .memory_source_revision
                    .as_ref()
                    .is_some_and(|cut| cut.memory_id == id)
        })
        .cloned()
        .collect();
    Ok((kept, triples))
}

/// A snapshot replacement cannot turn an existing Memory-backed identity into
/// an unrelated external entity by dropping or replacing its original cuts.
/// Native retirement cleanup is the owner of removing that support.
pub fn validate_auxiliary_replacement(
    old_entities: &[crate::entity::Entity],
    old_triples: &[crate::entity::Triple],
    entities: &[crate::entity::Entity],
    triples: &[crate::entity::Triple],
) -> Result<()> {
    for next in entities {
        if let Some(old) = old_entities.iter().find(|old| old.id == next.id) {
            let old = auxiliary_source_cuts(std::slice::from_ref(old), &[])?;
            let new = auxiliary_source_cuts(std::slice::from_ref(next), &[])?;
            if old.iter().any(|(id, cut)| new.get(id) != Some(cut)) {
                return Err(MemoryError::StaleSource);
            }
        }
    }
    for next in triples {
        if let Some(old) = old_triples.iter().find(|old| old.id == next.id) {
            let old = auxiliary_source_cuts(&[], std::slice::from_ref(old))?;
            let new = auxiliary_source_cuts(&[], std::slice::from_ref(next))?;
            if old.iter().any(|(id, cut)| new.get(id) != Some(cut)) {
                return Err(MemoryError::StaleSource);
            }
        }
    }
    Ok(())
}

fn origin_revocation_default() -> bool {
    true
}

impl MemoryLifecycleMutation {
    /// A retry carries the original source cut. Observation time is assigned by
    /// the first commit, while a later transition over a different history is
    /// a different command even when its actor, reason and target state match.
    pub fn new(
        entry: &MemoryEntry,
        expected_history: Option<String>,
        event: MemoryLifecycleEvent,
    ) -> Result<Self> {
        let mut command = Self {
            mutation_id: String::new(),
            scope_key: entry.scope.scope_key(),
            expected_entry_digest: MemoryEntryRevision::of(entry)?.body_digest,
            expected_history,
            event,
            revoke_origin: true,
            erase_body: false,
            legacy_adoption: false,
        };
        let mutation_id = if matches!(
            command.event.to,
            MemoryState::Archived | MemoryState::Superseded
        ) {
            // Irreversible retirement is a stable user operation. Confirming it
            // later uses the original receipt, never a newly rebound read cut.
            typed_digest(
                "cowd.memory.retirement.id.v2",
                &(
                    &command.scope_key,
                    command.event.memory_id,
                    &command.event.session_id,
                    &command.event.agent_id,
                    command.event.to,
                    &command.event.reason,
                ),
            )?
        } else {
            typed_digest("cowd.memory.lifecycle.id.v2", &command.input_cut())?
        };
        command.mutation_id = mutation_id;
        Ok(command)
    }

    /// Adopt only an original, fully identified retired history. This is a
    /// migration of an existing retirement, never a grant to reconstruct lost
    /// provenance or to classify an unresolved legacy Agent scope.
    pub fn adopt_legacy_retirement(entry: &MemoryEntry, history: &str) -> Result<Option<Self>> {
        if matches!(entry.scope, crate::MemoryScope::LegacyUnresolvedAgent(_)) {
            return Ok(None);
        }
        let events = read_lifecycle_history(entry.id, Some(history))?;
        let Some(last) = events
            .last()
            .filter(|event| matches!(event.to, MemoryState::Archived | MemoryState::Superseded))
        else {
            return Ok(None);
        };
        let mut event = last.clone();
        event.from = Some(last.to);
        event.reason = "adopt original legacy retirement fence".into();
        // Preserve the original actor and observation time. The captured body
        // and complete history are checked again by the native commit owner.
        let mut command = Self::new(entry, Some(history.to_owned()), event)?;
        command.legacy_adoption = true;
        let mutation_id =
            typed_digest("cowd.memory.legacy-retirement.id.v1", &command.input_cut())?;
        command.mutation_id = mutation_id;
        Ok(Some(command))
    }

    pub fn erase(
        entry: &MemoryEntry,
        expected_history: Option<String>,
        event: MemoryLifecycleEvent,
    ) -> Result<Self> {
        if event.to != MemoryState::Archived {
            return Err(MemoryError::StaleSource);
        }
        let mut command = Self::new(entry, expected_history, event)?;
        command.erase_body = true;
        command.mutation_id = Self::erasure_id(
            &command.scope_key,
            command.event.memory_id,
            &command.event.session_id,
            &command.event.agent_id,
            &command.event.reason,
        )?;
        Ok(command)
    }

    pub fn erases_body(&self) -> bool {
        self.erase_body
    }

    pub fn erasure_id(
        scope_key: &str,
        memory_id: MemoryId,
        session_id: &str,
        agent_id: &str,
        reason: &str,
    ) -> Result<String> {
        typed_digest(
            "cowd.memory.erasure.id.v1",
            &(scope_key, memory_id, session_id, agent_id, reason),
        )
    }

    pub fn validate_erasure_confirmation(
        scope_key: &str,
        memory_id: MemoryId,
        ctx: &crate::MemoryTurnContext,
        reason: &str,
        receipt: &MemoryLifecycleReceipt,
    ) -> Result<()> {
        receipt.source.verifies_retirement(&receipt.source)?;
        if !receipt.body_erased
            || receipt.mutation_id
                != Self::erasure_id(scope_key, memory_id, &ctx.session_id, &ctx.agent_id, reason)?
            || receipt.source.source_ref != format!("memory:{memory_id}")
            || receipt.source.scope_key != scope_key
            || receipt.event.memory_id != memory_id
            || receipt.event.to != MemoryState::Archived
            || receipt.event.session_id != ctx.session_id
            || receipt.event.agent_id != ctx.agent_id
            || receipt.event.reason != reason
        {
            return Err(MemoryError::StaleSource);
        }
        Ok(())
    }

    /// Retiring a redundant projection is not revoking its original input.
    pub(crate) fn redundant_projection(
        entry: &MemoryEntry,
        history: Option<String>,
        event: MemoryLifecycleEvent,
    ) -> Result<Self> {
        let mut command = Self::new(entry, history, event)?;
        command.revoke_origin = false;
        let mutation_id = typed_digest(
            "cowd.memory.redundant-projection.id.v1",
            &command.input_cut(),
        )?;
        command.mutation_id = mutation_id;
        Ok(command)
    }
    pub fn revokes_origin(&self) -> bool {
        self.revoke_origin
    }

    fn input_cut(&self) -> impl Serialize + '_ {
        (
            &self.scope_key,
            &self.expected_entry_digest,
            &self.expected_history,
            self.event.memory_id,
            self.event.from,
            self.event.to,
            &self.event.session_id,
            &self.event.agent_id,
            &self.event.reason,
        )
    }

    pub fn command_digest(&self) -> Result<String> {
        typed_digest(
            if self.legacy_adoption {
                "cowd.memory.legacy-retirement.command.v1"
            } else if self.erase_body {
                "cowd.memory.erasure.command.v1"
            } else if self.revoke_origin {
                "cowd.memory.lifecycle.command.v2"
            } else {
                "cowd.memory.redundant-projection.command.v1"
            },
            &(&self.mutation_id, self.input_cut()),
        )
    }

    pub fn validate_replay(&self, receipt: &MemoryLifecycleReceipt) -> Result<()> {
        if receipt.mutation_id != self.mutation_id
            || receipt.command_digest != self.command_digest()?
            || receipt.event.memory_id != self.event.memory_id
            || receipt.source.scope_key != self.scope_key
            || receipt.body_erased != self.erase_body
        {
            return Err(MemoryError::Store(
                "Memory lifecycle mutation identity collision".into(),
            ));
        }
        Ok(())
    }

    /// A read-only confirmation of an irreversible original operation is not
    /// admission of this newly assembled command or its current read cut.
    pub fn validate_retirement_confirmation(&self, receipt: &MemoryLifecycleReceipt) -> Result<()> {
        receipt.source.verifies_retirement(&receipt.source)?;
        if !matches!(
            self.event.to,
            MemoryState::Archived | MemoryState::Superseded
        ) || receipt.mutation_id != self.mutation_id
            || receipt.source.source_ref != format!("memory:{}", self.event.memory_id)
            || receipt.source.scope_key != self.scope_key
            || receipt.event.memory_id != self.event.memory_id
            || receipt.event.to != self.event.to
            || receipt.event.session_id != self.event.session_id
            || receipt.event.agent_id != self.event.agent_id
            || receipt.event.reason != self.event.reason
            || receipt.body_erased != self.erase_body
        {
            return Err(MemoryError::Store(
                "foreign Memory retirement confirmation".into(),
            ));
        }
        Ok(())
    }

    /// Called inside the native store transaction/guard, over its actual body,
    /// history and source epoch. All validation precedes native writes.
    pub fn validate_cut(
        &self,
        entry: &MemoryEntry,
        history: Option<&str>,
        source: Option<&MemorySourceFence>,
    ) -> Result<(String, MemoryLifecycleReceipt, Option<MemoryCleanupPending>)> {
        if self.legacy_adoption {
            let original = history
                .map(|history| Self::adopt_legacy_retirement(entry, history))
                .transpose()?
                .flatten();
            if source.is_some() || original.as_ref() != Some(self) {
                return Err(MemoryError::StaleSource);
            }
        }
        if (self.erase_body
            && (self.event.to != MemoryState::Archived
                || self.mutation_id
                    != Self::erasure_id(
                        &self.scope_key,
                        self.event.memory_id,
                        &self.event.session_id,
                        &self.event.agent_id,
                        &self.event.reason,
                    )?))
            || self.mutation_id.is_empty()
            || self.event.session_id.is_empty()
            || self.event.agent_id.is_empty()
            || entry.id != self.event.memory_id
            || entry.scope.scope_key() != self.scope_key
            || MemoryEntryRevision::of(entry)?.body_digest != self.expected_entry_digest
            || history != self.expected_history.as_deref()
        {
            return Err(MemoryError::Store(
                "stale or foreign Memory lifecycle read set".into(),
            ));
        }
        let mut events = read_lifecycle_history(entry.id, history)?;
        if events.last().map(|e| e.to) != self.event.from
            || events.iter().any(|e| e.memory_id != entry.id)
        {
            return Err(MemoryError::Store(
                "Memory lifecycle history identity/state mismatch".into(),
            ));
        }
        let mut fence = source.cloned().unwrap_or(MemorySourceFence {
            source_ref: format!("memory:{}", entry.id),
            scope_key: self.scope_key.clone(),
            delete_epoch: 0,
            retired: false,
        });
        if fence.scope_key != self.scope_key || fence.source_ref != format!("memory:{}", entry.id) {
            return Err(MemoryError::Store("foreign Memory source fence".into()));
        }
        fence.retired |= lifecycle_retired(entry.id, history)?;
        let retiring = matches!(
            self.event.to,
            MemoryState::Archived | MemoryState::Superseded
        );
        if fence.retired && !retiring {
            return Err(MemoryError::Store(
                "retired Memory source cannot be reactivated by lifecycle append".into(),
            ));
        }
        let pending = if retiring {
            fence.delete_epoch = fence
                .delete_epoch
                .checked_add(1)
                .ok_or_else(|| MemoryError::Store("Memory delete epoch overflow".into()))?;
            fence.retired = true;
            Some(MemoryCleanupPending {
                mutation_id: self.mutation_id.clone(),
                memory_id: entry.id,
                source: fence.clone(),
                knowledge_receipt_digest: None,
                auxiliary_confirmed: false,
            })
        } else {
            None
        };
        events.push(self.event.clone());
        let raw = serde_json::to_string(&events).map_err(MemoryError::Serialisation)?;
        let receipt = MemoryLifecycleReceipt {
            mutation_id: self.mutation_id.clone(),
            command_digest: self.command_digest()?,
            event: self.event.clone(),
            source: fence,
            body_erased: self.erase_body,
        };
        Ok((raw, receipt, pending))
    }
}

/// Pure check over a native transaction's original bounded frame. Missing,
/// conflicting, cyclic or retired ancestral cuts cannot authorize a derivative.
/// Classify one root against the same complete native source frame. Known
/// superseded/retired support is ineligible; missing, foreign or cyclic input
/// remains unknown and cannot be filtered into success.
pub fn source_root_eligibility(
    root: MemoryId,
    origins: &std::collections::BTreeMap<MemoryId, Option<MemoryExtractionOrigin>>,
    frame: &std::collections::BTreeMap<MemoryId, Option<MemorySourceRevisionRead>>,
) -> Result<MemorySourceEligibility> {
    let mut current = true;
    let mut legacy_unknown = false;
    let mut done = std::collections::BTreeSet::new();
    let mut active = std::collections::BTreeSet::new();
    let mut todo = vec![(root, false)];
    while let Some((id, leaving)) = todo.pop() {
        if leaving {
            active.remove(&id);
            done.insert(id);
            continue;
        }
        if active.contains(&id) {
            return Err(MemoryError::StaleSource);
        }
        if done.contains(&id) {
            continue;
        }
        let read = frame
            .get(&id)
            .and_then(Option::as_ref)
            .ok_or(MemoryError::StaleSource)?;
        if read.fence.source_ref != format!("memory:{id}") {
            return Err(MemoryError::StaleSource);
        }
        if read.fence.retired || read.origin_retired {
            current = false;
            done.insert(id);
            continue;
        }
        if read.legacy_provenance_unknown {
            legacy_unknown = true;
            done.insert(id);
            continue;
        }
        let actual = read.revision.as_ref().ok_or(MemoryError::StaleSource)?;
        if actual.memory_id != id || actual.scope_key != read.fence.scope_key {
            return Err(MemoryError::StaleSource);
        }
        let origin = origins.get(&id).ok_or(MemoryError::StaleSource)?;
        active.insert(id);
        todo.push((id, true));
        if let Some(origin) = origin {
            if origin.scope_key != actual.scope_key {
                return Err(MemoryError::StaleSource);
            }
            for expected in origin.source_readset() {
                let ancestor = frame
                    .get(&expected.memory_id)
                    .and_then(Option::as_ref)
                    .ok_or(MemoryError::StaleSource)?;
                if ancestor.fence.source_ref != format!("memory:{}", expected.memory_id)
                    || ancestor.fence.scope_key != expected.scope_key
                {
                    return Err(MemoryError::StaleSource);
                }
                if ancestor.fence.retired || ancestor.origin_retired {
                    current = false;
                    continue;
                }
                if ancestor.legacy_provenance_unknown {
                    legacy_unknown = true;
                    continue;
                }
                let actual = ancestor.revision.as_ref().ok_or(MemoryError::StaleSource)?;
                if actual != expected {
                    current = false;
                    continue;
                }
                todo.push((expected.memory_id, false));
            }
        }
    }
    Ok(if legacy_unknown {
        MemorySourceEligibility::LegacyUnknown
    } else if current {
        MemorySourceEligibility::Current
    } else {
        MemorySourceEligibility::Obsolete
    })
}

pub fn source_frame_matches_original_lineage(
    origins: &std::collections::BTreeMap<MemoryId, Option<MemoryExtractionOrigin>>,
    frame: &std::collections::BTreeMap<MemoryId, Option<MemorySourceRevisionRead>>,
) -> bool {
    origins.keys().all(|root| {
        matches!(
            source_root_eligibility(*root, origins, frame),
            Ok(MemorySourceEligibility::Current)
        )
    })
}

#[cfg(test)]
mod original_lineage_frame_tests {
    use super::*;
    use std::collections::BTreeMap;
    fn cut(id: u128) -> MemoryEntryRevision {
        MemoryEntryRevision {
            memory_id: uuid::Uuid::from_u128(id),
            scope_key: "project:a".into(),
            body_digest: format!("body-{id}"),
        }
    }
    fn read(cut: MemoryEntryRevision) -> MemorySourceRevisionRead {
        MemorySourceRevisionRead {
            legacy_provenance_unknown: false,
            origin_retired: false,
            access: None,
            packet_content_digest: None,
            packet_atom: None,
            fence: MemorySourceFence {
                source_ref: format!("memory:{}", cut.memory_id),
                scope_key: cut.scope_key.clone(),
                delete_epoch: 0,
                retired: false,
            },
            revision: Some(cut),
            materialized_bytes: 1,
        }
    }
    #[test]
    fn shared_ancestors_are_legal_but_missing_foreign_conflicting_and_cyclic_cuts_are_not() {
        let a = cut(1);
        let b = cut(2);
        let c = cut(3);
        let origin = MemoryExtractionOrigin {
            scope_key: "project:a".into(),
            session_id: "s".into(),
            agent_id: "a".into(),
            batch_tag: "batch".into(),
            target_memory_id: None,
            turn_ref: None,
            source_readset: vec![a.clone()],
        };
        let mut origins = BTreeMap::from([
            (a.memory_id, None),
            (b.memory_id, Some(origin.clone())),
            (c.memory_id, Some(origin.clone())),
        ]);
        let frame = BTreeMap::from([
            (a.memory_id, Some(read(a.clone()))),
            (b.memory_id, Some(read(b.clone()))),
            (c.memory_id, Some(read(c.clone()))),
        ]);
        assert!(source_frame_matches_original_lineage(&origins, &frame));
        let mut missing = frame.clone();
        missing.remove(&a.memory_id);
        assert!(!source_frame_matches_original_lineage(&origins, &missing));
        let mut foreign = frame.clone();
        foreign
            .get_mut(&a.memory_id)
            .unwrap()
            .as_mut()
            .unwrap()
            .revision
            .as_mut()
            .unwrap()
            .scope_key = "project:foreign".into();
        assert!(!source_frame_matches_original_lineage(&origins, &foreign));
        let mut retired = frame.clone();
        retired
            .get_mut(&a.memory_id)
            .unwrap()
            .as_mut()
            .unwrap()
            .origin_retired = true;
        assert!(!source_frame_matches_original_lineage(&origins, &retired));
        let mut conflict = origin.clone();
        conflict.source_readset.push(MemoryEntryRevision {
            body_digest: "different-old-cut".into(),
            ..a.clone()
        });
        origins.insert(b.memory_id, Some(conflict));
        assert!(!source_frame_matches_original_lineage(&origins, &frame));
        origins.insert(b.memory_id, Some(origin.clone()));
        let mut cycle = origin;
        cycle.source_readset = vec![b];
        origins.insert(a.memory_id, Some(cycle));
        assert!(!source_frame_matches_original_lineage(&origins, &frame));
    }
}
