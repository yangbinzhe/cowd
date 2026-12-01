//! Runtime-owned immutable read cache and per-actor read receipts.
//!
//! Authorization is deliberately absent: every caller resolves the current source and
//! checks its visibility before entering this plane. Only immutable byte windows and
//! receipts derived from them are retained here.

use harness_contract::context::ArtifactRef;
use sha2::{Digest, Sha256};
use std::{
    collections::{BTreeMap, VecDeque},
    sync::{Arc, Mutex},
};

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub struct ReadSourceKey {
    pub visibility_scope: String,
    pub canonical_source_id: String,
    pub source_sha256: String,
    /// Canonical byte extent, or a canonical line extent for workspace reads.
    pub extent: String,
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub struct ReadActor {
    pub session_id: String,
    pub actor_id: String,
    /// Physical execution/node identity, or the durable action identity for a root call.
    pub owner_id: String,
    pub attempt: u32,
}

#[derive(Debug)]
pub struct ImmutableReadWindow {
    pub bytes: Arc<[u8]>,
    pub cache_hit: bool,
}

#[derive(Debug, Clone)]
pub struct ArtifactTextRepresentation {
    pub media_type: String,
    pub charset: String,
    pub content_encoding: String,
    pub compression: String,
    pub raw_sha256: String,
    pub decoded_sha256: String,
    pub decoded_bytes: u64,
}

impl ArtifactTextRepresentation {
    /// A partial identity-encoded window cannot recompute the full raw digest.
    /// Validate the exact window digest supplied by the physical reader instead.
    pub fn for_window(
        source: &ArtifactRef,
        bytes: &[u8],
        expected_window_sha256: &str,
    ) -> Result<Self, String> {
        if digest_bytes(bytes) != expected_window_sha256 {
            return Err(
                "reference_not_replayable: source_version_conflict (window SHA-256 mismatch)"
                    .into(),
            );
        }
        if !source
            .media_type
            .to_ascii_lowercase()
            .contains("content-encoding")
        {
            let (media_type, parameters) = parse_media_type(&source.media_type);
            let charset = parameters
                .get("charset")
                .cloned()
                .unwrap_or_else(|| "utf-8".into());
            return Ok(Self {
                media_type,
                charset,
                content_encoding: "identity".into(),
                compression: "none".into(),
                raw_sha256: normalize_sha256(&source.sha256),
                decoded_sha256: normalize_sha256(&source.sha256),
                decoded_bytes: source.bytes,
            });
        }
        Self::for_bytes(source, bytes)
    }

    pub fn is_text(&self) -> bool {
        self.charset.eq_ignore_ascii_case("utf-8")
            && matches!(self.content_encoding.as_str(), "" | "identity" | "gzip")
    }

    /// Decodes one already-budgeted window. Gzip windows arrive decoded from the reader.
    pub fn window_text<'a>(&self, bytes: &'a [u8]) -> Option<&'a str> {
        self.is_text()
            .then(|| std::str::from_utf8(bytes).ok())
            .flatten()
    }

    pub fn for_bytes(source: &ArtifactRef, bytes: &[u8]) -> Result<Self, String> {
        let (_, parameters) = parse_media_type(&source.media_type);
        let encoding = parameters
            .get("content-encoding")
            .map_or("identity", String::as_str);
        let decoded = decode_content(encoding, bytes);
        Self::from_decoded(source, bytes, decoded.as_deref())
    }

    /// Builds representation metadata from one decoded view; never retains the view.
    pub fn from_decoded(
        source: &ArtifactRef,
        bytes: &[u8],
        decoded: Option<&[u8]>,
    ) -> Result<Self, String> {
        let actual_raw = digest_bytes(bytes);
        if actual_raw != normalize_sha256(&source.sha256) {
            return Err(
                "reference_not_replayable: source_version_conflict (raw SHA-256 mismatch)".into(),
            );
        }
        Self::from_decoded_source(source, actual_raw, decoded)
    }

    /// The caller has re-resolved and authorized the immutable source already.
    pub fn from_decoded_source(
        source: &ArtifactRef,
        actual_raw: String,
        decoded: Option<&[u8]>,
    ) -> Result<Self, String> {
        let (media_type, parameters) = parse_media_type(&source.media_type);
        let charset = parameters
            .get("charset")
            .cloned()
            .unwrap_or_else(|| "utf-8".into());
        let content_encoding = parameters
            .get("content-encoding")
            .cloned()
            .unwrap_or_else(|| "identity".into());
        let compression = if content_encoding.eq_ignore_ascii_case("gzip") {
            "gzip"
        } else {
            "none"
        };
        Ok(Self {
            media_type,
            charset,
            content_encoding,
            compression: compression.to_string(),
            raw_sha256: actual_raw,
            decoded_sha256: decoded.map_or_else(|| normalize_sha256(&source.sha256), digest_bytes),
            decoded_bytes: decoded.map_or(source.bytes, |body| body.len() as u64),
        })
    }
}

fn parse_media_type(value: &str) -> (String, BTreeMap<String, String>) {
    let mut parts = value.split(";").map(str::trim);
    let media_type = parts
        .next()
        .unwrap_or("application/octet-stream")
        .to_ascii_lowercase();
    let parameters = parts
        .filter_map(|part| part.split_once("="))
        .map(|(key, value)| {
            (
                key.trim().to_ascii_lowercase(),
                value.trim().trim_matches('"').to_string(),
            )
        })
        .collect();
    (media_type, parameters)
}

pub fn decode_content(encoding: &str, bytes: &[u8]) -> Option<Vec<u8>> {
    if encoding.eq_ignore_ascii_case("identity") || encoding.is_empty() {
        return Some(bytes.to_vec());
    }
    if encoding.eq_ignore_ascii_case("gzip") {
        use std::io::Read;
        let mut decoder = flate2::read::GzDecoder::new(bytes);
        let mut decoded = Vec::new();
        decoder
            .take((64 * 1024 * 1024u64).saturating_add(1))
            .read_to_end(&mut decoded)
            .ok()?;
        (decoded.len() <= 64 * 1024 * 1024).then_some(decoded)
    } else {
        None
    }
}

pub fn normalize_sha256(value: &str) -> String {
    value.strip_prefix("sha256:").unwrap_or(value).to_owned()
}
pub fn digest_bytes(bytes: &[u8]) -> String {
    format!("{:x}", Sha256::digest(bytes))
}

#[derive(Debug, Clone)]
pub struct ReadReceipt {
    /// Durable tool-call receipt for this acquisition; never a process-local authority.
    pub receipt_ref: String,
    pub(crate) projection_id: String,
    pub window_sha256: String,
    pub range_start: u64,
    pub range_end: u64,
    pub total_units: u64,
    pub actor: ReadActor,
    pub source: ReadSourceKey,
    pub reused_acquisition_ref: Option<String>,
    pub representation: ArtifactTextRepresentation,
}

#[derive(Debug, Default)]
pub struct ReadPlane {
    inner: Mutex<ReadPlaneState>,
}

#[derive(Debug, Default)]
struct ReadPlaneState {
    windows: BTreeMap<ReadSourceKey, Arc<[u8]>>,
    window_hashes: BTreeMap<ReadSourceKey, String>,
    order: VecDeque<ReadSourceKey>,
    resident_bytes: usize,
    receipts: BTreeMap<(ReadActor, ReadSourceKey), String>,
    receipt_values: BTreeMap<String, ReadReceipt>,
    receipt_order: VecDeque<String>,
    fingerprints: BTreeMap<String, ReadSourceKey>,
    fingerprint_order: VecDeque<String>,
    aliases: BTreeMap<ReadSourceKey, ReadSourceKey>,
}

pub const MAX_CACHED_BYTES: usize = 16 * 1024 * 1024;
const MAX_CACHED_WINDOWS: usize = 256;
const MAX_RECEIPTS: usize = 4096;
const MAX_FINGERPRINTS: usize = 4096;

impl ReadPlane {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn read_window(
        &self,
        key: ReadSourceKey,
        expected_bytes_sha256: &str,
        load: impl FnOnce() -> Result<Vec<u8>, String>,
    ) -> Result<ImmutableReadWindow, String> {
        let cached = self
            .inner
            .lock()
            .map_err(|_| "read plane lock poisoned")?
            .windows
            .get(&key)
            .cloned();
        if let Some(bytes) = cached {
            if digest_bytes(&bytes) != expected_bytes_sha256 {
                return Err("reference_not_replayable: source_version_conflict (cached window SHA-256 mismatch)".into());
            }
            return Ok(ImmutableReadWindow {
                bytes,
                cache_hit: true,
            });
        }
        let bytes = load()?;
        if digest_bytes(&bytes) != expected_bytes_sha256 {
            return Err(
                "reference_not_replayable: source_version_conflict (loaded bytes SHA-256 mismatch)"
                    .into(),
            );
        }
        let bytes: Arc<[u8]> = Arc::from(bytes.into_boxed_slice());
        let cacheable = bytes.len() <= MAX_CACHED_BYTES;
        if cacheable {
            let mut state = self.inner.lock().map_err(|_| "read plane lock poisoned")?;
            let cached = state.windows.get(&key).cloned();
            drop(state);
            if let Some(cached) = cached {
                if digest_bytes(&cached) != expected_bytes_sha256 {
                    return Err("reference_not_replayable: source_version_conflict (cached window SHA-256 mismatch)".into());
                }
                return Ok(ImmutableReadWindow {
                    bytes: cached,
                    cache_hit: true,
                });
            }
            let mut state = self.inner.lock().map_err(|_| "read plane lock poisoned")?;
            if let Some(cached) = state.windows.get(&key).cloned() {
                drop(state);
                if digest_bytes(&cached) != expected_bytes_sha256 {
                    return Err("reference_not_replayable: source_version_conflict (cached window SHA-256 mismatch)".into());
                }
                return Ok(ImmutableReadWindow {
                    bytes: cached,
                    cache_hit: true,
                });
            }
            state.resident_bytes = state.resident_bytes.saturating_add(bytes.len());
            state
                .window_hashes
                .insert(key.clone(), expected_bytes_sha256.to_string());
            state.windows.insert(key.clone(), bytes.clone());
            state.order.push_back(key);
            while state.resident_bytes > MAX_CACHED_BYTES || state.order.len() > MAX_CACHED_WINDOWS
            {
                let Some(oldest) = state.order.pop_front() else {
                    break;
                };
                if let Some(removed) = state.windows.remove(&oldest) {
                    state.resident_bytes = state.resident_bytes.saturating_sub(removed.len());
                    state.window_hashes.remove(&oldest);
                    state.fingerprints.retain(|_, key| *key != oldest);
                    state
                        .aliases
                        .retain(|alias, actual| *alias != oldest && *actual != oldest);
                }
            }
        }
        Ok(ImmutableReadWindow {
            bytes,
            cache_hit: false,
        })
    }

    /// Bounded metadata index only; bytes always live in the one window cache.
    pub fn window_by_fingerprint(&self, fingerprint: &str) -> Option<(ReadSourceKey, Arc<[u8]>)> {
        let (key, bytes) = {
            let state = self.inner.lock().ok()?;
            let key = state.fingerprints.get(fingerprint)?;
            (key.clone(), state.windows.get(key)?.clone())
        };
        if digest_bytes(&bytes) != key.source_sha256 {
            return None;
        }
        Some((key, bytes))
    }

    pub fn bind_fingerprint(&self, fingerprint: String, key: ReadSourceKey) {
        let Ok(mut state) = self.inner.lock() else {
            return;
        };
        if !state.windows.contains_key(&key) {
            return;
        }
        state.fingerprints.insert(fingerprint.clone(), key);
        state.fingerprint_order.push_back(fingerprint);
        while state.fingerprint_order.len() > MAX_FINGERPRINTS {
            let Some(oldest) = state.fingerprint_order.pop_front() else {
                break;
            };
            state.fingerprints.remove(&oldest);
        }
    }

    pub fn alias_window(&self, alias: ReadSourceKey, actual: ReadSourceKey) {
        let Ok(mut state) = self.inner.lock() else {
            return;
        };
        if state.windows.contains_key(&actual) && state.aliases.len() < MAX_FINGERPRINTS {
            state.aliases.insert(alias, actual);
        }
    }

    pub fn cached_window(&self, key: &ReadSourceKey) -> Option<(Arc<[u8]>, String, ReadSourceKey)> {
        let (bytes, expected, actual) = {
            let state = self.inner.lock().ok()?;
            let actual = state.aliases.get(key).unwrap_or(key);
            (
                state.windows.get(actual)?.clone(),
                state.window_hashes.get(actual)?.clone(),
                actual.clone(),
            )
        };
        if digest_bytes(&bytes) != expected {
            return None;
        }
        Some((bytes, expected, actual))
    }

    pub fn receipt(
        &self,
        actor: ReadActor,
        source: ReadSourceKey,
        durable_receipt_ref: String,
        representation: ArtifactTextRepresentation,
        window_sha256: String,
        range_start: u64,
        range_end: u64,
        total_units: u64,
    ) -> Result<ReadReceipt, String> {
        let mut state = self.inner.lock().map_err(|_| "read plane lock poisoned")?;
        let receipt_key = (actor.clone(), source.clone());
        let reused_acquisition_ref = state
            .receipts
            .get(&receipt_key)
            .and_then(|projection| state.receipt_values.get(projection))
            .map(|previous| previous.receipt_ref.clone());
        let projection_id = format!("read-projection:{}", uuid::Uuid::new_v4());
        let receipt = ReadReceipt {
            receipt_ref: durable_receipt_ref,
            projection_id: projection_id.clone(),
            window_sha256,
            range_start,
            range_end,
            total_units,
            actor,
            source,
            reused_acquisition_ref,
            representation,
        };
        state.receipts.insert(receipt_key, projection_id.clone());
        state
            .receipt_values
            .insert(projection_id.clone(), receipt.clone());
        state.receipt_order.push_back(projection_id);
        while state.receipt_order.len() > MAX_RECEIPTS {
            if let Some(oldest) = state.receipt_order.pop_front() {
                state.receipt_values.remove(&oldest);
                state.receipts.retain(|_, current| *current != oldest);
            }
        }
        Ok(receipt)
    }

    #[cfg(test)]
    pub fn cached_window_count(&self) -> usize {
        self.inner.lock().map_or(0, |state| state.windows.len())
    }

    #[cfg(test)]
    pub fn projection_by_id(&self, projection_id: &str) -> Option<ReadReceipt> {
        self.inner
            .lock()
            .ok()?
            .receipt_values
            .get(projection_id)
            .cloned()
    }
}

pub fn read_receipt_projection(receipt: &ReadReceipt) -> serde_json::Value {
    serde_json::json!({
        "authority":"durable_acquisition","projection":"process_local",
        "receipt_ref":receipt.receipt_ref,"reused_acquisition_ref":receipt.reused_acquisition_ref,
        "window_sha256":receipt.window_sha256,"range_start":receipt.range_start,"range_end":receipt.range_end,"total_units":receipt.total_units,
        "range_unit":if receipt.source.extent.starts_with("lines:") { "lines" } else { "bytes" },
        "media_type":receipt.representation.media_type,"charset":receipt.representation.charset,
        "content_encoding":receipt.representation.content_encoding,"compression":receipt.representation.compression,
        "raw_sha256":receipt.representation.raw_sha256,"decoded_sha256":receipt.representation.decoded_sha256,"decoded_bytes":receipt.representation.decoded_bytes,
        "source":{"visibility_scope":receipt.source.visibility_scope,"canonical_source_id":receipt.source.canonical_source_id,
            "source_sha256":receipt.source.source_sha256,"extent":receipt.source.extent},
        "actor":{"session_id":receipt.actor.session_id,"actor_id":receipt.actor.actor_id,"owner_id":receipt.actor.owner_id,"attempt":receipt.actor.attempt}
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    fn source() -> ArtifactRef {
        ArtifactRef::durable(
            "artifact://a",
            &format!("sha256:{}", digest_bytes(b"text")),
            4,
            "text/plain",
            "session:s",
        )
    }
    fn key() -> ReadSourceKey {
        ReadSourceKey {
            visibility_scope: "session:s".into(),
            canonical_source_id: "artifact://a".into(),
            source_sha256: digest_bytes(b"text"),
            extent: "bytes:0..4".into(),
        }
    }
    fn actor(name: &str) -> ReadActor {
        ReadActor {
            session_id: "s".into(),
            actor_id: name.into(),
            owner_id: format!("node:{name}"),
            attempt: 1,
        }
    }
    #[test]
    fn cache_is_shared_but_every_acquisition_has_a_new_actor_receipt() {
        let plane = ReadPlane::new();
        let loads = std::sync::atomic::AtomicUsize::new(0);
        let window = plane
            .read_window(key(), &digest_bytes(b"text"), || {
                loads.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                Ok(b"text".to_vec())
            })
            .unwrap();
        let second = plane
            .read_window(key(), &digest_bytes(b"text"), || panic!("cache miss"))
            .unwrap();
        assert!(second.cache_hit);
        assert_eq!(loads.load(std::sync::atomic::Ordering::SeqCst), 1);
        let receipt = |actor: ReadActor| {
            plane
                .receipt(
                    actor,
                    key(),
                    format!("tool://{}", uuid::Uuid::new_v4()),
                    ArtifactTextRepresentation::for_bytes(&source(), &window.bytes).unwrap(),
                    digest_bytes(&window.bytes),
                    0,
                    4,
                    4,
                )
                .unwrap()
        };
        let first = receipt(actor("root"));
        assert_eq!(first.reused_acquisition_ref, None);
        let repeated = receipt(actor("root"));
        assert_ne!(repeated.receipt_ref, first.receipt_ref);
        assert_ne!(repeated.projection_id, first.projection_id);
        assert_eq!(
            repeated.reused_acquisition_ref.as_deref(),
            Some(first.receipt_ref.as_str())
        );
        assert_eq!(receipt(actor("reviewer")).reused_acquisition_ref, None);
        let mut next_attempt = actor("root");
        next_attempt.attempt = 2;
        assert_eq!(receipt(next_attempt).reused_acquisition_ref, None);
        assert!(ReadPlane::new()
            .projection_by_id(&first.projection_id)
            .is_none());
    }
    #[test]
    fn evicted_receipt_projection_can_be_rebuilt_from_durable_source() {
        let plane = ReadPlane::new();
        let window = plane
            .read_window(key(), &digest_bytes(b"text"), || Ok(b"text".to_vec()))
            .unwrap();
        let representation =
            ArtifactTextRepresentation::for_bytes(&source(), &window.bytes).unwrap();
        let first = plane
            .receipt(
                actor("root"),
                key(),
                "tool://first".into(),
                representation.clone(),
                digest_bytes(&window.bytes),
                0,
                4,
                4,
            )
            .unwrap();
        for index in 0..MAX_RECEIPTS {
            let mut other = key();
            other.extent = format!("bytes:{index}..{}", index + 4);
            plane
                .receipt(
                    actor("other"),
                    other,
                    format!("tool://other-{index}"),
                    representation.clone(),
                    digest_bytes(&window.bytes),
                    index as u64,
                    index as u64 + 4,
                    4,
                )
                .unwrap();
        }
        assert!(plane.projection_by_id(&first.projection_id).is_none());
        let restored = plane
            .read_window(key(), &digest_bytes(b"text"), || Ok(b"text".to_vec()))
            .unwrap();
        let rebuilt = plane
            .receipt(
                actor("root"),
                key(),
                "tool://rebuilt".into(),
                ArtifactTextRepresentation::for_bytes(&source(), &restored.bytes).unwrap(),
                digest_bytes(&restored.bytes),
                0,
                4,
                4,
            )
            .unwrap();
        assert_eq!(rebuilt.reused_acquisition_ref, None);
        assert_eq!(rebuilt.window_sha256, digest_bytes(b"text"));
    }
    #[test]
    fn concurrent_same_key_reads_insert_one_accounted_window() {
        let plane = Arc::new(ReadPlane::new());
        let barrier = Arc::new(std::sync::Barrier::new(8));
        let threads = (0..8)
            .map(|_| {
                let plane = Arc::clone(&plane);
                let barrier = Arc::clone(&barrier);
                std::thread::spawn(move || {
                    barrier.wait();
                    plane
                        .read_window(key(), &digest_bytes(b"text"), || Ok(b"text".to_vec()))
                        .unwrap();
                })
            })
            .collect::<Vec<_>>();
        for thread in threads {
            thread.join().unwrap();
        }
        assert_eq!(plane.cached_window_count(), 1);
        assert_eq!(plane.inner.lock().unwrap().resident_bytes, 4);
        assert_eq!(plane.inner.lock().unwrap().order.len(), 1);
    }
    #[test]
    fn different_file_windows_share_one_full_byte_cache_entry() {
        let plane = ReadPlane::new();
        let loads = std::sync::atomic::AtomicUsize::new(0);
        let read = |fingerprint: &str| {
            if let Some((_, bytes)) = plane.window_by_fingerprint(fingerprint) {
                return bytes;
            }
            let bytes = plane
                .read_window(key(), &digest_bytes(b"text"), || {
                    loads.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                    Ok(b"text".to_vec())
                })
                .unwrap()
                .bytes;
            plane.bind_fingerprint(fingerprint.to_string(), key());
            bytes
        };
        let first = read("window:0..2");
        let second = read("window:2..4");
        assert_eq!(first, second);
        assert_eq!(loads.load(std::sync::atomic::Ordering::SeqCst), 1);
        assert_eq!(plane.cached_window_count(), 1);
    }
    #[test]
    fn representation_defaults_to_utf8_and_rejects_raw_hash_mismatch() {
        let text = "你好";
        let artifact = ArtifactRef::durable(
            "artifact://u",
            &format!("sha256:{}", digest_bytes(text.as_bytes())),
            text.len() as u64,
            "text/plain",
            "session:s",
        );
        let view = ArtifactTextRepresentation::for_bytes(&artifact, text.as_bytes()).unwrap();
        assert_eq!(view.charset, "utf-8");
        assert_eq!(view.raw_sha256, view.decoded_sha256);
        let mut wrong = artifact.clone();
        wrong.sha256 = "sha256:wrong".into();
        assert!(
            ArtifactTextRepresentation::for_bytes(&wrong, text.as_bytes())
                .unwrap_err()
                .contains("source_version_conflict")
        );
        let binary_bytes = [0u8, 255];
        let binary = ArtifactRef::durable(
            "artifact://b",
            &format!("sha256:{}", digest_bytes(&binary_bytes)),
            2,
            "application/octet-stream",
            "session:s",
        );
        assert!(ArtifactTextRepresentation::for_bytes(&binary, &binary_bytes).is_ok());
    }
    #[test]
    fn gzip_representation_keeps_raw_and_decoded_hashes_distinct() {
        use std::io::Write;
        let mut encoder = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
        encoder.write_all(b"{\"ok\":true}").unwrap();
        let bytes = encoder.finish().unwrap();
        let artifact = ArtifactRef::durable(
            "artifact://g",
            &format!("sha256:{}", digest_bytes(&bytes)),
            bytes.len() as u64,
            "application/json; content-encoding=gzip",
            "session:s",
        );
        let view = ArtifactTextRepresentation::for_bytes(&artifact, &bytes).unwrap();
        assert_eq!(view.decoded_bytes, 11);
        assert_eq!(view.compression, "gzip");
        assert_ne!(view.raw_sha256, view.decoded_sha256);
    }
    #[test]
    fn cache_rejects_bytes_that_do_not_match_the_source() {
        let plane = ReadPlane::new();
        let error = plane
            .read_window(key(), &digest_bytes(b"other"), || Ok(b"text".to_vec()))
            .unwrap_err();
        assert!(error.contains("source_version_conflict"));
        plane
            .read_window(key(), &digest_bytes(b"text"), || Ok(b"text".to_vec()))
            .unwrap();
        let cached = plane
            .read_window(key(), &digest_bytes(b"text"), || panic!("must hit"))
            .unwrap();
        assert!(cached.cache_hit);
        assert!(plane
            .read_window(key(), &digest_bytes(b"wrong"), || panic!("must not load"))
            .unwrap_err()
            .contains("cached window SHA-256 mismatch"));
    }
}
