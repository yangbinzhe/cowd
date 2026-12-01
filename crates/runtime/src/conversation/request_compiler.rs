use std::collections::{BTreeSet, VecDeque};
use std::sync::Mutex;

use crate::context_tool_exposure::IntentProfile;
use crate::{HistoryView, PromptAssembly, ProviderContextInventory};

/// The resolved, immutable inputs to one provider request. There is no
/// legacy basis constructor: every caller supplies the same contract.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PreparedRequestContract {
    pub profile: IntentProfile,
    pub exposure_digest: String,
    pub schema_ids: BTreeSet<String>,
    pub selected_receipt_ids: BTreeSet<String>,
    pub fallback: Option<crate::context_tool_exposure::FallbackPolicy>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct RequestCompilationKey {
    canonical_model_visible_digest: String,
    provider_registry_revision: u64,
}

#[derive(Debug, Clone)]
struct CachedPreparedRequest {
    key: RequestCompilationKey,
    fixed_input_tokens: u64,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct RequestCompilerStats {
    pub compilations: u64,
    pub cache_hits: u64,
    pub cache_entries: usize,
}

/// Durable audit projection of the exact compiled request. It contains no
/// prompt or tool body and is safe to attach to Provider wire evidence.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct PreparedRequestAudit {
    pub canonical_model_visible_digest: String,
    pub schema_digest: String,
    pub profile_id: Option<String>,
    pub profile_digest: Option<String>,
    pub exposure_digest: Option<String>,
    pub schema_ids: BTreeSet<String>,
    pub selected_receipt_ids: BTreeSet<String>,
    pub fallback_id: Option<String>,
}

#[derive(Debug, Clone)]
pub struct PreparedProviderRequest {
    pub history: HistoryView,
    pub fixed_input_tokens: u64,
    pub cache_hit: bool,
    pub canonical_model_visible_digest: String,
    pub schema_digest: String,
    pub profile_id: Option<String>,
    pub profile_digest: Option<String>,
    pub exposure_digest: Option<String>,
    pub schema_ids: BTreeSet<String>,
    pub selected_receipt_ids: BTreeSet<String>,
    pub audit: PreparedRequestAudit,
}

#[derive(Debug)]
pub struct PreparedRequestCompiler {
    capacity: usize,
    cache: Mutex<VecDeque<CachedPreparedRequest>>,
    stats: Mutex<RequestCompilerStats>,
}

impl PreparedRequestCompiler {
    #[must_use]
    pub fn new(capacity: usize) -> Self {
        Self {
            capacity: capacity.max(1),
            cache: Mutex::new(VecDeque::with_capacity(capacity.max(1))),
            stats: Mutex::new(RequestCompilerStats::default()),
        }
    }

    #[must_use]
    pub fn prepare(
        &self,
        prompt: &PromptAssembly,
        history: &HistoryView,
        inventory: &ProviderContextInventory,
        permission_fingerprint: u64,
        model: &str,
    ) -> PreparedProviderRequest {
        let audit = compile_audit(prompt, history, inventory, permission_fingerprint, model, None);
        let PreparedRequestAudit {
            canonical_model_visible_digest,
            schema_digest,
            profile_id,
            profile_digest,
            exposure_digest,
            schema_ids,
            selected_receipt_ids,
            fallback_id: _,
        } = audit.clone();
        let key = RequestCompilationKey {
            canonical_model_visible_digest: canonical_model_visible_digest.clone(),
            provider_registry_revision: inventory.provider_registry_revision,
        };
        let mut cache = self
            .cache
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some(index) = cache.iter().position(|entry| entry.key == key) {
            if let Some(entry) = cache.remove(index) {
                let fixed_input_tokens = entry.fixed_input_tokens;
                cache.push_front(entry);
                let mut stats = self
                    .stats
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                stats.cache_hits = stats.cache_hits.saturating_add(1);
                stats.cache_entries = cache.len();
                return PreparedProviderRequest {
                    history: history.clone(),
                    fixed_input_tokens,
                    cache_hit: true,
                    canonical_model_visible_digest,
                    schema_digest,
                    profile_id,
                    profile_digest,
                    exposure_digest,
                    schema_ids,
                    selected_receipt_ids,
                    audit,
                };
            }
        }
        let fixed_input_tokens = prompt
            .trusted_system_token_estimate()
            .saturating_add(prompt.immutable_user_prefix_token_estimate())
            .saturating_add(history.weight().tokens)
            .saturating_add(inventory.tool_schema_tokens);
        cache.push_front(CachedPreparedRequest {
            key,
            fixed_input_tokens,
        });
        while cache.len() > self.capacity {
            cache.pop_back();
        }
        let mut stats = self
            .stats
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        stats.compilations = stats.compilations.saturating_add(1);
        stats.cache_entries = cache.len();
        PreparedProviderRequest {
            history: history.clone(),
            fixed_input_tokens,
            cache_hit: false,
            canonical_model_visible_digest,
            schema_digest,
            profile_id,
            profile_digest,
            exposure_digest,
            schema_ids,
            selected_receipt_ids,
            audit,
        }
    }

    /// Recompute the durable audit after hard-cap packing. The preparation
    /// cache remains an estimate cache; this final identity covers exactly the
    /// packets and receipt references that survived packing.
    #[must_use]
    pub fn final_audit(
        &self,
        prompt: &PromptAssembly,
        history: &HistoryView,
        inventory: &ProviderContextInventory,
        permission_fingerprint: u64,
        model: &str,
    ) -> PreparedRequestAudit {
        let mut selected_receipt_ids = prompt.contextual_packets.iter()
            .flat_map(|packet| packet.evidence.iter().cloned())
            .filter(|evidence| evidence.starts_with("tool://"))
            .collect::<BTreeSet<_>>();
        for segment in &prompt.volatile_tail {
            let Some((_, goal_state)) = segment.split_once("#GoalState ") else { continue };
            let Some(Ok(value)) = serde_json::Deserializer::from_str(goal_state)
                .into_iter::<serde_json::Value>().next() else { continue };
            if let Some(held) = value.get("held_receipts").and_then(serde_json::Value::as_array) {
                selected_receipt_ids.extend(held.iter().filter_map(serde_json::Value::as_str)
                    .filter(|receipt| receipt.starts_with("tool://"))
                    .map(ToString::to_string));
            }
        }
        compile_audit(prompt, history, inventory, permission_fingerprint, model,
            Some(&selected_receipt_ids))
    }

    #[must_use]
    pub fn stats(&self) -> RequestCompilerStats {
        *self
            .stats
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }
}


fn compile_audit(
    prompt: &PromptAssembly,
    history: &HistoryView,
    inventory: &ProviderContextInventory,
    permission_fingerprint: u64,
    model: &str,
    final_receipt_ids: Option<&BTreeSet<String>>,
) -> PreparedRequestAudit {
    let history_digest = model_protocol::fingerprint::stable_hash_bytes(
        history.iter().map(|message| format!("{message:?}")).collect::<Vec<_>>().join("\n").as_bytes(),
    );
    let schema_digest = format!("{:016x}", inventory.schema_fingerprint);
    let (profile_id, profile_digest, exposure_digest, schema_ids, selected_receipt_ids, fallback_id) =
        inventory.intent.as_ref().map_or(
            (None, None, None, BTreeSet::new(), BTreeSet::new(), None),
            |contract| (
                Some(contract.profile.profile_id.clone()),
                Some(contract.profile.digest.clone()),
                Some(contract.exposure_digest.clone()),
                contract.schema_ids.clone(),
                contract.selected_receipt_ids.clone(),
                contract.fallback.as_ref().map(|fallback| fallback.mode.to_string()),
            ),
        );
    let selected_receipt_ids = final_receipt_ids.cloned().unwrap_or(selected_receipt_ids);
    let prompt_digest = model_protocol::fingerprint::hash_serializable(&(
        &prompt.trusted_system,
        &prompt.cache_cohort_user_prefix,
        &prompt.immutable_user_prefix,
        &prompt.runtime_context,
        &prompt.contextual_packets.iter().map(crate::PromptContextPacket::render_for_user_context).collect::<Vec<_>>(),
        &prompt.volatile_tail,
    ));
    let canonical_model_visible_digest = model_protocol::fingerprint::hash_serializable(&(
        prompt_digest, history_digest, inventory.schema_fingerprint, permission_fingerprint,
        model, &profile_digest, &exposure_digest, &schema_ids, &selected_receipt_ids, &fallback_id,
    )).to_string();
    PreparedRequestAudit {
        canonical_model_visible_digest, schema_digest, profile_id, profile_digest,
        exposure_digest, schema_ids, selected_receipt_ids, fallback_id,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::context_tool_exposure::{IntentProfile, SERIAL_READ_ONLY_MINIMAL};
    use crate::{ConversationMessage, SessionHistory, SessionHistoryConfig};

    fn contract() -> PreparedRequestContract {
        PreparedRequestContract {
            profile: IntentProfile::new(
                "profile".into(),
                "code".into(),
                harness_contract::tool::ToolPermissionMode::WorkspaceWrite,
                "normal".into(),
                "evidence".into(),
                "exposure".into(),
                "parallel".into(),
                SERIAL_READ_ONLY_MINIMAL.into(),
            )
            .unwrap(),
            exposure_digest: "exposure".into(),
            schema_ids: BTreeSet::from(["read_file".into()]),
            selected_receipt_ids: BTreeSet::from(["receipt".into()]),
            fallback: None,
        }
    }

    #[test]
    fn cache_uses_model_visible_schema_digest_not_control_revisions() {
        let compiler = PreparedRequestCompiler::new(16);
        let prompt = PromptAssembly::new(vec!["system".to_string()]);
        let mut session_history = SessionHistory::new(SessionHistoryConfig::default());
        session_history.append(ConversationMessage::user_text("hello"));
        let history = session_history.snapshot();
        let inventory = ProviderContextInventory {
            tool_count: 1,
            tool_schema_tokens: 20,
            catalog_revision: 1,
            exposure_revision: 1,
            schema_fingerprint: 1,
            provider_registry_revision: 1,
            intent: Some(contract()),
        };
        assert!(
            !compiler
                .prepare(&prompt, &history, &inventory, 1, "model-a")
                .cache_hit
        );
        assert!(
            compiler
                .prepare(&prompt, &history, &inventory, 1, "model-a")
                .cache_hit
        );
        assert!(
            compiler
                .prepare(
                    &prompt,
                    &history,
                    &ProviderContextInventory {
                        exposure_revision: 2,
                        ..inventory.clone()
                    },
                    1,
                    "model-a"
                )
                .cache_hit
        );
        assert!(
            !compiler
                .prepare(&prompt, &history, &inventory, 2, "model-a")
                .cache_hit
        );
        assert!(
            !compiler
                .prepare(&prompt, &history, &inventory, 1, "model-b")
                .cache_hit
        );
        assert!(
            !compiler
                .prepare(
                    &PromptAssembly::new(vec!["changed-system".into()]),
                    &history,
                    &inventory,
                    1,
                    "model-a"
                )
                .cache_hit
        );
        session_history.append(ConversationMessage::user_text("changed history"));
        assert!(
            !compiler
                .prepare(
                    &prompt,
                    &session_history.snapshot(),
                    &inventory,
                    1,
                    "model-a"
                )
                .cache_hit
        );
        assert!(
            compiler
                .prepare(
                    &prompt,
                    &history,
                    &ProviderContextInventory {
                        catalog_revision: 2,
                        ..inventory.clone()
                    },
                    1,
                    "model-a"
                )
                .cache_hit
        );
        assert!(
            !compiler
                .prepare(
                    &prompt,
                    &history,
                    &ProviderContextInventory {
                        schema_fingerprint: 2,
                        ..inventory.clone()
                    },
                    1,
                    "model-a"
                )
                .cache_hit
        );
        assert!(
            !compiler
                .prepare(
                    &prompt,
                    &history,
                    &ProviderContextInventory {
                        provider_registry_revision: 2,
                        ..inventory.clone()
                    },
                    1,
                    "model-a"
                )
                .cache_hit
        );
        let mut control_only_prompt = prompt.clone();
        control_only_prompt.context_policy_revision = Some(99);
        assert!(compiler.prepare(&control_only_prompt, &history, &inventory, 1, "model-a").cache_hit);
        assert_eq!(compiler.stats().cache_hits, 4);
        assert_eq!(compiler.stats().compilations, 7);
    }

    #[test]
    fn final_audit_tracks_only_receipts_that_survive_hard_cap_packing() {
        let compiler = PreparedRequestCompiler::new(8);
        let mut prompt = PromptAssembly::new(vec!["system".into()]);
        for id in ["receipt-a", "receipt-b"] {
            let mut item = crate::context_runtime::ContextItem::new(
                id, crate::context_runtime::ContextSourceKind::ToolTrace,
                crate::context_runtime::ContextRole::Evidence, "optional evidence ".repeat(100),
            );
            item.evidence = vec![format!("tool://{id}")];
            prompt.push_context_item(&item);
        }
        let history = HistoryView::empty(1, 1);
        let mut contract = contract();
        contract.selected_receipt_ids = BTreeSet::from(["tool://receipt-a".into(), "tool://receipt-b".into()]);
        let inventory = ProviderContextInventory {
            intent: Some(contract), ..Default::default()
        };
        let prepared = compiler.prepare(&prompt, &history, &inventory, 1, "model-a");
        assert_eq!(prepared.audit.selected_receipt_ids.len(), 2);
        let (mut packed, _, omitted, _) = prompt.pack_for_hard_cap(0).unwrap();
        assert!(!omitted.is_empty());
        let final_audit = compiler.final_audit(&packed, &history, &inventory, 1, "model-a");
        assert!(final_audit.selected_receipt_ids.is_empty());
        packed.push_volatile_tail("## Runtime context data\n#GoalState {\"held_receipts\":[\"tool://held-a\",\"artifact://not-a-receipt\"]}");
        let with_goal_state = compiler.final_audit(&packed, &history, &inventory, 1, "model-a");
        assert_eq!(with_goal_state.selected_receipt_ids, BTreeSet::from(["tool://held-a".into()]));
        assert_ne!(with_goal_state.canonical_model_visible_digest,
            final_audit.canonical_model_visible_digest);
        assert_ne!(final_audit.canonical_model_visible_digest,
            prepared.audit.canonical_model_visible_digest);
        assert_eq!(final_audit.schema_ids, prepared.audit.schema_ids);
    }

    #[test]
    fn cache_and_prepared_output_bind_intent_receipts_and_exposure() {
        let compiler = PreparedRequestCompiler::new(8);
        let prompt = PromptAssembly::new(vec!["system".into()]);
        let history = HistoryView::empty(1, 1);
        let mut input = ProviderContextInventory {
            schema_fingerprint: 9,
            provider_registry_revision: 1,
            intent: Some(contract()),
            ..Default::default()
        };
        let first = compiler.prepare(&prompt, &history, &input, 1, "model-a");
        assert_eq!(first.profile_id.as_deref(), Some("profile"));
        assert_eq!(first.schema_digest, format!("{:016x}", 9));
        assert!(first.schema_ids.contains("read_file"));
        assert!(first.selected_receipt_ids.contains("receipt"));
        assert!(
            compiler
                .prepare(&prompt, &history, &input, 1, "model-a")
                .cache_hit
        );
        input
            .intent
            .as_mut()
            .unwrap()
            .selected_receipt_ids
            .insert("another-receipt".into());
        assert!(
            !compiler
                .prepare(&prompt, &history, &input, 1, "model-a")
                .cache_hit
        );
        input.intent.as_mut().unwrap().exposure_digest = "changed".into();
        assert!(
            !compiler
                .prepare(&prompt, &history, &input, 1, "model-a")
                .cache_hit
        );
    }
}
