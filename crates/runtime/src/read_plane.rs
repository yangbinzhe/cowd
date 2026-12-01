//! Runtime adapter for the shared immutable read plane owned by the ToolHost.

use crate::content_publication::PublicationContinuation;
use harness_contract::context::ArtifactRef;
use std::sync::Arc;
pub use tools::read_plane::*;

pub struct ArtifactReadPage {
    pub source: ArtifactRef,
    pub body: Arc<[u8]>,
    pub start: u64,
    pub end: u64,
    pub total_bytes: u64,
    pub continuation: Option<PublicationContinuation>,
    pub receipt: ReadReceipt,
}

impl crate::RuntimeServices {
    /// The caller has already resolved `artifact` and checked current visibility.
    /// This method never treats a cache hit as authorization.
    pub async fn read_artifact_page(
        &self,
        artifact: &ArtifactRef,
        session_id: &str,
        authorized_scopes: &[String],
        actor: ReadActor,
        durable_receipt_ref: &str,
        max_bytes: u64,
        continuation: Option<&PublicationContinuation>,
    ) -> Result<ArtifactReadPage, String> {
        if max_bytes == 0 || max_bytes > 64 * 1024 {
            return Err("publication page max_bytes must be 1..=65536".into());
        }
        let encoded_gzip = artifact.media_type.split(";").skip(1).any(|parameter| {
            parameter.trim().to_ascii_lowercase().replace(" ", "") == "content-encoding=gzip"
        });
        if encoded_gzip {
            let current = self
                .authorized_publication_source(
                    &artifact.selector,
                    &artifact.sha256,
                    session_id,
                    authorized_scopes,
                )
                .map_err(|error| error.to_string())?;
            if current != *artifact {
                return Err("source_version_conflict".into());
            }
            let full_key = Self::artifact_read_key(artifact, "decoded-full");
            let (decoded, representation) = if let Some((bytes, _, _)) =
                self.read_plane().cached_window(&full_key)
            {
                let representation = ArtifactTextRepresentation::from_decoded_source(
                    artifact,
                    normalize_sha256(&artifact.sha256),
                    Some(&bytes),
                )?;
                (bytes, representation)
            } else {
                let (_, raw) = self
                    .read_authorized_publication(
                        &artifact.selector,
                        &artifact.sha256,
                        session_id,
                        authorized_scopes,
                    )
                    .await
                    .map_err(|error| error.to_string())?;
                let decoded = decode_content("gzip", &raw)
                    .ok_or("reference_not_replayable: gzip decode failed")?;
                if decoded.len() > MAX_CACHED_BYTES {
                    return Err(
                        "reference_not_replayable: decoded gzip exceeds the bounded reader view"
                            .into(),
                    );
                }
                let representation =
                    ArtifactTextRepresentation::from_decoded(artifact, &raw, Some(&decoded))?;
                let decoded = self
                    .read_plane()
                    .read_window(full_key, &representation.decoded_sha256, || Ok(decoded))?
                    .bytes;
                (decoded, representation)
            };
            if std::str::from_utf8(&decoded).is_err() {
                return Err("reference_not_replayable: gzip content is not UTF-8 text".into());
            }
            let total_bytes = decoded.len() as u64;
            if continuation.is_some_and(|cursor| cursor.source != *artifact) {
                return Err("publication continuation source revision/range changed".into());
            }
            let start = continuation.map_or(0, |cursor| cursor.next_byte);
            if start > total_bytes {
                return Err("publication continuation source revision/range changed".into());
            }
            let mut end = start.saturating_add(max_bytes).min(total_bytes);
            while end > start
                && std::str::from_utf8(&decoded[start as usize..end as usize]).is_err()
            {
                end -= 1;
            }
            if end == start && start < total_bytes {
                return Err("reference_not_replayable: zero-progress UTF-8 window".into());
            }
            let window = decoded[start as usize..end as usize].to_vec();
            let key = Self::artifact_read_key(artifact, &format!("decoded-bytes:{start}..{end}"));
            let window =
                self.read_plane()
                    .read_window(key.clone(), &digest_bytes(&window), || Ok(window))?;
            let receipt = self.read_plane().receipt(
                actor,
                key,
                durable_receipt_ref.to_string(),
                representation,
                digest_bytes(&window.bytes),
                start,
                end,
                total_bytes,
            )?;
            return Ok(ArtifactReadPage {
                source: artifact.clone(),
                body: window.bytes,
                start,
                end,
                total_bytes,
                continuation: (end < total_bytes).then_some(PublicationContinuation {
                    source: artifact.clone(),
                    next_byte: end,
                }),
                receipt,
            });
        }
        let current = self
            .authorized_publication_source(
                &artifact.selector,
                &artifact.sha256,
                session_id,
                authorized_scopes,
            )
            .map_err(|error| error.to_string())?;
        if current != *artifact {
            return Err("source_version_conflict".into());
        }
        let start = match continuation {
            None => 0,
            Some(cursor) if cursor.source == *artifact && cursor.next_byte <= artifact.bytes => {
                cursor.next_byte
            }
            Some(_) => return Err("publication continuation source revision/range changed".into()),
        };
        let end = start.saturating_add(max_bytes).min(artifact.bytes);
        let key = Self::artifact_read_key(artifact, &format!("bytes:{start}..{end}"));
        if let Some((bytes, window_sha256, actual_key)) = self.read_plane().cached_window(&key) {
            let actual_end = actual_key
                .extent
                .strip_prefix("bytes:")
                .and_then(|extent| extent.split_once(".."))
                .and_then(|(_, end)| end.parse::<u64>().ok())
                .ok_or("read cache extent is inconsistent")?;
            let representation =
                ArtifactTextRepresentation::for_window(artifact, &bytes, &window_sha256)?;
            let receipt = self.read_plane().receipt(
                actor,
                actual_key,
                durable_receipt_ref.to_string(),
                representation,
                window_sha256,
                start,
                actual_end,
                artifact.bytes,
            )?;
            return Ok(ArtifactReadPage {
                source: artifact.clone(),
                body: bytes,
                start,
                end: actual_end,
                total_bytes: artifact.bytes,
                continuation: (actual_end < artifact.bytes).then_some(PublicationContinuation {
                    source: artifact.clone(),
                    next_byte: actual_end,
                }),
                receipt,
            });
        }
        let page = self
            .read_authorized_publication_page(
                &artifact.selector,
                &artifact.sha256,
                session_id,
                authorized_scopes,
                max_bytes,
                continuation,
            )
            .await
            .map_err(|error| error.to_string())?;
        let key =
            Self::artifact_read_key(&page.source, &format!("bytes:{}..{}", page.start, page.end));
        let window =
            self.read_plane()
                .read_window(key.clone(), &digest_bytes(&page.body), || {
                    Ok(page.body.to_vec())
                })?;
        let representation = ArtifactTextRepresentation::for_window(
            &page.source,
            &window.bytes,
            &digest_bytes(&window.bytes),
        )?;
        if page.end != end {
            self.read_plane().alias_window(
                Self::artifact_read_key(&page.source, &format!("bytes:{start}..{end}")),
                key.clone(),
            );
        }
        let receipt = self.read_plane().receipt(
            actor,
            key,
            durable_receipt_ref.to_string(),
            representation,
            digest_bytes(&window.bytes),
            page.start,
            page.end,
            page.total_bytes,
        )?;
        Ok(ArtifactReadPage {
            source: page.source,
            body: window.bytes,
            start: page.start,
            end: page.end,
            total_bytes: page.total_bytes,
            continuation: page.continuation,
            receipt,
        })
    }

    /// Projects one already-authorized workspace read into the shared receipt plane.
    /// The durable authority remains the original Session tool receipt.
    pub fn record_workspace_read(
        &self,
        session_id: Option<&str>,
        actor_id: &str,
        tool_use_id: &str,
        output: &serde_json::Value,
    ) -> Result<serde_json::Value, String> {
        let file = output.get("file").ok_or("read_file output missing file")?;
        let path = file
            .get("filePath")
            .and_then(serde_json::Value::as_str)
            .ok_or("read_file output missing path")?;
        let content = file
            .get("content")
            .and_then(serde_json::Value::as_str)
            .ok_or("read_file output missing content")?;
        let sha256 = file
            .get("sha256")
            .and_then(serde_json::Value::as_str)
            .ok_or("read_file output missing source hash")?;
        let start_line = file
            .get("startLine")
            .and_then(serde_json::Value::as_u64)
            .ok_or("read_file output missing start line")?;
        let num_lines = file
            .get("numLines")
            .and_then(serde_json::Value::as_u64)
            .ok_or("read_file output missing line count")?;
        let source = ArtifactRef::durable(
            path,
            format!("sha256:{}", normalize_sha256(sha256)),
            file.get("byteLength")
                .and_then(serde_json::Value::as_u64)
                .unwrap_or_default(),
            "text/plain; charset=utf-8",
            format!("workspace:{}", self.workspace_key()),
        );
        let key = ReadSourceKey {
            visibility_scope: source.visibility_scope.clone(),
            canonical_source_id: path.to_string(),
            source_sha256: normalize_sha256(sha256),
            extent: format!(
                "lines:{start_line}..{}",
                start_line.saturating_add(num_lines)
            ),
        };
        let window = self.read_plane().read_window(
            key.clone(),
            &digest_bytes(content.as_bytes()),
            || Ok(content.as_bytes().to_vec()),
        )?;
        let representation = ArtifactTextRepresentation::for_window(
            &source,
            &window.bytes,
            &digest_bytes(&window.bytes),
        )?;
        let actor = ReadActor {
            session_id: session_id.unwrap_or_default().to_string(),
            actor_id: actor_id.to_string(),
            owner_id: session_id.unwrap_or_default().to_string(),
            attempt: 1,
        };
        let total_lines = file
            .get("totalLines")
            .and_then(serde_json::Value::as_u64)
            .ok_or("read_file output missing total lines")?;
        let receipt = self.read_plane().receipt(
            actor,
            key,
            format!("tool://{tool_use_id}"),
            representation,
            digest_bytes(&window.bytes),
            start_line,
            start_line.saturating_add(num_lines),
            total_lines,
        )?;
        Ok(read_receipt_projection(&receipt))
    }

    fn artifact_read_key(source: &ArtifactRef, extent: &str) -> ReadSourceKey {
        ReadSourceKey {
            visibility_scope: source.visibility_scope.clone(),
            canonical_source_id: source.selector.clone(),
            source_sha256: normalize_sha256(&source.sha256),
            extent: extent.to_string(),
        }
    }
}
