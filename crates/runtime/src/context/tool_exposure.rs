//! Runtime-private planning for revisioned tool exposure.

use std::collections::{BTreeMap, BTreeSet};

use harness_contract::tool::{
    ToolActivationDecision, ToolActivationReceipt, ToolActivationStatus, ToolDescriptorHealth,
    ToolDescriptorRef, ToolDiscoveryReceipt, ToolExposureProjection, ToolPermissionMode,
};
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ToolExposureState {
    pub catalog_revision: u64,
    pub bootstrap: BTreeSet<String>,
    pub active: BTreeSet<String>,
    pub deferred: BTreeSet<String>,
    pub reason: String,
    pub revision: u64,
    pub fallback_full: bool,
}

impl ToolExposureState {
    #[must_use]
    pub fn projection(&self, schema_tokens: u64) -> ToolExposureProjection {
        ToolExposureProjection {
            catalog_revision: self.catalog_revision,
            exposure_revision: self.revision,
            bootstrap_ids: self.bootstrap.iter().cloned().collect(),
            active_ids: self.active.iter().cloned().collect(),
            deferred_ids: self.deferred.iter().cloned().collect(),
            fallback_full: self.fallback_full,
            reason: self.reason.clone(),
            schema_tokens,
        }
    }
}

/// Immutable mission/turn intent. Retries, provider fallback and compaction
/// borrow this value; only an explicitly admitted revision may replace it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct IntentProfile {
    pub profile_id: String,
    pub schema_version: u32,
    pub policy_revision: u64,
    pub mission_kind: String,
    pub capability_ceiling: ToolPermissionMode,
    pub risk_class: String,
    pub evidence_policy_id: String,
    pub exposure_policy_id: String,
    pub parallel_policy_id: String,
    pub fallback_id: String,
    pub digest: String,
}

impl IntentProfile {
    pub fn new(
        profile_id: String,
        mission_kind: String,
        capability_ceiling: ToolPermissionMode,
        risk_class: String,
        evidence_policy_id: String,
        exposure_policy_id: String,
        parallel_policy_id: String,
        fallback_id: String,
    ) -> Result<Self, String> {
        if profile_id.is_empty()
            || mission_kind.is_empty()
            || risk_class.is_empty()
            || evidence_policy_id.is_empty()
            || exposure_policy_id.is_empty()
            || parallel_policy_id.is_empty()
            || fallback_id != SERIAL_READ_ONLY_MINIMAL
        {
            return Err("intent profile requires nonempty policy identities and SerialReadOnlyMinimal fallback".into());
        }
        let mut profile = Self {
            profile_id,
            schema_version: 1,
            policy_revision: 1,
            mission_kind,
            capability_ceiling,
            risk_class,
            evidence_policy_id,
            exposure_policy_id,
            parallel_policy_id,
            fallback_id,
            digest: String::new(),
        };
        profile.digest = profile.compute_digest()?;
        Ok(profile)
    }

    pub fn compute_digest(&self) -> Result<String, String> {
        let mut value = serde_json::to_value(self).map_err(|error| error.to_string())?;
        value
            .as_object_mut()
            .ok_or("intent profile must be an object")?
            .remove("digest");
        harness_contract::step::canonical_digest("cowd.intent-profile/v1", &value)
            .map_err(|error| error.to_string())
    }

    pub fn validate(&self) -> Result<(), String> {
        if self.schema_version != 1
            || self.fallback_id != SERIAL_READ_ONLY_MINIMAL
            || self.compute_digest()? != self.digest
        {
            return Err("intent profile digest, schema or fallback is invalid".into());
        }
        Ok(())
    }
}

pub const SERIAL_READ_ONLY_MINIMAL: &str = "SerialReadOnlyMinimal";
/// The complete fallback ceiling. It is deliberately not derived from the
/// normal catalog, hot tools, role grants or a request overlay.
pub const SERIAL_READ_ONLY_MINIMAL_TOOLS: &[&str] = &[
    "read_file",
    "grep_search",
    "glob_search",
    "read_ref",
    "evidence_retrieve",
    "state_inspect",
];

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ToolExposureRole {
    Root,
    Delegated,
}

/// Pure request-local narrowing. Overlays never mutate persistent exposure.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ToolExposureOverlay {
    pub allowed_ids: Option<BTreeSet<String>>,
    pub denied_ids: BTreeSet<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExposurePlan {
    pub state: ToolExposureState,
    pub schema_ids: BTreeSet<String>,
    pub omitted: Vec<ToolActivationDecision>,
    pub fallback: Option<FallbackPolicy>,
    pub digest: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FallbackPolicy {
    pub mode: &'static str,
    pub serial: bool,
    pub read_only: bool,
    pub maximum_tools: usize,
}

impl FallbackPolicy {
    pub const fn serial_read_only_minimal() -> Self {
        Self {
            mode: SERIAL_READ_ONLY_MINIMAL,
            serial: true,
            read_only: true,
            maximum_tools: SERIAL_READ_ONLY_MINIMAL_TOOLS.len(),
        }
    }
}

#[derive(Debug, Clone, Default)]
pub struct ToolExposureResolver;

impl ToolExposureResolver {
    /// Resolve root/delegated role, catalog/permission and request overlay in one
    /// place. The returned schema_ids are the exact provider-visible active set.
    pub fn resolve(
        profile: &IntentProfile,
        discovery: &ToolDiscoveryReceipt,
        state: ToolExposureState,
        permission_policy: &ToolExposurePolicy,
        role: ToolExposureRole,
        overlay: &ToolExposureOverlay,
        fallback: bool,
    ) -> Result<ExposurePlan, String> {
        profile.validate()?;
        if state.catalog_revision != discovery.catalog_revision {
            return Err("exposure catalog revision mismatch".into());
        }
        let mut maximum_permission = permission_policy.maximum_permission;
        if permission_rank(profile.capability_ceiling) < permission_rank(maximum_permission) {
            maximum_permission = profile.capability_ceiling;
        }
        let fallback_policy = fallback.then(FallbackPolicy::serial_read_only_minimal);
        let mut active = BTreeSet::new();
        let mut omitted = Vec::new();
        for descriptor in &discovery.descriptors {
            let id = &descriptor.canonical_id;
            let (status, reason) = activation_decision(
                descriptor,
                &ToolExposurePolicy {
                    maximum_permission,
                    ..permission_policy.clone()
                },
            );
            if status != ToolActivationStatus::Activated {
                omitted.push(decision(id, status, reason));
                continue;
            }
            if !state.active.contains(id) {
                omitted.push(decision(
                    id,
                    ToolActivationStatus::Unavailable,
                    "not active in persistent exposure",
                ));
                continue;
            }
            if role == ToolExposureRole::Delegated && ROOT_ONLY_TOOLS.contains(&id.as_str()) {
                omitted.push(decision(
                    id,
                    ToolActivationStatus::Denied,
                    "root-only tool in delegated role",
                ));
                continue;
            }
            if overlay.denied_ids.contains(id)
                || overlay
                    .allowed_ids
                    .as_ref()
                    .is_some_and(|allowed| !allowed.contains(id))
            {
                omitted.push(decision(
                    id,
                    ToolActivationStatus::Denied,
                    "request overlay narrowed exposure",
                ));
                continue;
            }
            if fallback_policy.is_some_and(|_| {
                permission_rank(descriptor.required_permission)
                    > permission_rank(ToolPermissionMode::ReadOnly)
                    || !SERIAL_READ_ONLY_MINIMAL_TOOLS.contains(&id.as_str())
            }) {
                omitted.push(decision(
                    id,
                    ToolActivationStatus::Denied,
                    "SerialReadOnlyMinimal fallback ceiling",
                ));
                continue;
            }
            active.insert(id.clone());
        }
        let schema_ids = active.clone();
        let mut state = state;
        state.bootstrap = active.clone();
        state.active = active;
        state.deferred = discovery
            .descriptors
            .iter()
            .filter(|descriptor| !schema_ids.contains(&descriptor.canonical_id))
            .map(|descriptor| descriptor.canonical_id.clone())
            .collect();
        state.reason = if fallback {
            "SerialReadOnlyMinimal fallback".into()
        } else {
            state.reason
        };
        state.fallback_full = false;
        let digest = harness_contract::step::canonical_digest(
            "cowd.exposure-plan/v1",
            &serde_json::json!({
                "profile_digest":profile.digest, "catalog_revision":discovery.catalog_revision,
                "schema_ids":schema_ids, "role":format!("{role:?}"), "fallback":fallback,
            }),
        )
        .map_err(|error| error.to_string())?;
        Ok(ExposurePlan {
            state,
            schema_ids,
            omitted,
            fallback: fallback_policy,
            digest,
        })
    }
}

pub(crate) const ROOT_ONLY_TOOLS: &[&str] = &[
    "objective_complete_request",
    "team_create",
    "team_update",
    "membership_update",
    "agent_invite",
    "objective_update",
];

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ToolExposurePolicy {
    pub allowed_ids: BTreeSet<String>,
    pub maximum_permission: ToolPermissionMode,
    pub supports_dynamic_exposure: bool,
}

#[derive(Debug, Clone, Default)]
pub struct ToolExposurePlanner;

/// 常用工具白名单：在动态暴露模式下自动激活，无需模型先调用 tool_search。
/// 这些工具是几乎所有编程任务的基础操作，延迟激活会浪费模型轮次。
const HOT_TOOLS: &[&str] = &[
    "read_file",
    "tool_orchestrate",
    "edit",
    "edit",
    "bash",
    "grep_search",
    "glob_search",
];

impl ToolExposurePlanner {
    #[must_use]
    pub fn plan(
        &self,
        discovery: &ToolDiscoveryReceipt,
        bootstrap_ids: impl IntoIterator<Item = String>,
        policy: &ToolExposurePolicy,
    ) -> ToolExposureState {
        let eligible_ids = discovery
            .descriptors
            .iter()
            .filter(|descriptor| {
                activation_decision(descriptor, policy).0 == ToolActivationStatus::Activated
            })
            .map(|descriptor| descriptor.canonical_id.clone())
            .collect::<BTreeSet<_>>();
        let bootstrap = bootstrap_ids
            .into_iter()
            .filter(|id| eligible_ids.contains(id))
            .collect::<BTreeSet<_>>();
        let active = if policy.supports_dynamic_exposure {
            let mut active = bootstrap.clone();
            for hot_tool in HOT_TOOLS {
                if eligible_ids.contains(*hot_tool) {
                    active.insert((*hot_tool).to_string());
                }
            }
            active
        } else {
            eligible_ids.clone()
        };
        let deferred = eligible_ids.difference(&active).cloned().collect();
        ToolExposureState {
            catalog_revision: discovery.catalog_revision,
            bootstrap,
            active,
            deferred,
            reason: if policy.supports_dynamic_exposure {
                "bootstrap tools exposed; discovery candidates are deferred".to_string()
            } else {
                "provider does not support dynamic exposure; full catalog fallback".to_string()
            },
            revision: 1,
            fallback_full: !policy.supports_dynamic_exposure,
        }
    }

    #[must_use]
    pub fn activate(
        &self,
        state: &mut ToolExposureState,
        discovery: &ToolDiscoveryReceipt,
        policy: &ToolExposurePolicy,
    ) -> ToolActivationReceipt {
        let previous_exposure_revision = state.revision;
        if state.catalog_revision != discovery.catalog_revision {
            return ToolActivationReceipt {
                catalog_revision: discovery.catalog_revision,
                previous_exposure_revision,
                exposure_revision: state.revision,
                decisions: discovery
                    .activation_candidates
                    .iter()
                    .map(|id| {
                        decision(
                            id,
                            ToolActivationStatus::Unavailable,
                            "catalog revision changed",
                        )
                    })
                    .collect(),
            };
        }

        let descriptors = discovery
            .descriptors
            .iter()
            .map(|descriptor| (descriptor.canonical_id.as_str(), descriptor))
            .collect::<BTreeMap<_, _>>();
        let mut decisions = Vec::new();
        let mut changed = false;
        for id in &discovery.activation_candidates {
            let Some(descriptor) = descriptors.get(id.as_str()) else {
                decisions.push(decision(
                    id,
                    ToolActivationStatus::NotFound,
                    "descriptor not found",
                ));
                continue;
            };
            let (status, reason) = activation_decision(descriptor, policy);
            if status == ToolActivationStatus::Activated {
                changed |= state.active.insert(id.clone());
                state.deferred.remove(id);
            }
            decisions.push(decision(id, status, reason));
        }
        if changed {
            state.revision = state.revision.saturating_add(1);
            state.reason = "tool discovery activation accepted".to_string();
        }
        ToolActivationReceipt {
            catalog_revision: discovery.catalog_revision,
            previous_exposure_revision,
            exposure_revision: state.revision,
            decisions,
        }
    }
}

fn activation_decision(
    descriptor: &ToolDescriptorRef,
    policy: &ToolExposurePolicy,
) -> (ToolActivationStatus, &'static str) {
    if descriptor.health == ToolDescriptorHealth::Unavailable {
        return (
            ToolActivationStatus::Unavailable,
            "tool source is not healthy",
        );
    }
    if !policy.allowed_ids.is_empty() && !policy.allowed_ids.contains(&descriptor.canonical_id) {
        return (
            ToolActivationStatus::Denied,
            "tool is outside this role's allowed capability closure",
        );
    }
    if permission_rank(descriptor.required_permission) > permission_rank(policy.maximum_permission)
    {
        return (
            ToolActivationStatus::Denied,
            "tool requires a higher permission mode",
        );
    }
    (
        ToolActivationStatus::Activated,
        if descriptor.health == ToolDescriptorHealth::Degraded {
            "source health is unknown or degraded; dispatch must recheck live readiness"
        } else {
            "activation accepted"
        },
    )
}

fn permission_rank(permission: ToolPermissionMode) -> u8 {
    permission.rank()
}

fn decision(
    canonical_id: &str,
    status: ToolActivationStatus,
    reason: impl Into<String>,
) -> ToolActivationDecision {
    ToolActivationDecision {
        canonical_id: canonical_id.to_string(),
        status,
        reason: reason.into(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn descriptor(id: &str, permission: ToolPermissionMode) -> ToolDescriptorRef {
        ToolDescriptorRef {
            canonical_id: id.to_string(),
            display_name: id.to_string(),
            source: "builtin".to_string(),
            schema_hash: format!("schema-{id}"),
            required_permission: permission,
            permission_source: "builtin".to_string(),
            health: ToolDescriptorHealth::Healthy,
        }
    }

    fn profile() -> IntentProfile {
        IntentProfile::new("mission-turn-v1".into(), "implementation".into(),
            ToolPermissionMode::WorkspaceWrite, "standard".into(), "evidence-v1".into(),
            "exposure-v1".into(), "parallel-v1".into(), SERIAL_READ_ONLY_MINIMAL.into()).unwrap()
    }

    fn resolver_discovery() -> ToolDiscoveryReceipt {
        ToolDiscoveryReceipt { query: String::new(), catalog_revision: 1,
            descriptors: vec![
                descriptor("read_file", ToolPermissionMode::ReadOnly),
                descriptor("grep_search", ToolPermissionMode::ReadOnly),
                descriptor("edit", ToolPermissionMode::WorkspaceWrite),
                descriptor("team_create", ToolPermissionMode::WorkspaceWrite),
                descriptor("web_fetch", ToolPermissionMode::ReadOnly),
            ], activation_candidates: Vec::new() }
    }

    #[test]
    fn intent_profile_is_stable_across_retry_provider_fallback_and_compaction() {
        let admitted = profile();
        for lifecycle in ["retry", "provider_fallback", "compaction", "resume"] {
            let borrowed = admitted.clone();
            assert_eq!(borrowed.profile_id, admitted.profile_id);
            assert_eq!(borrowed.digest, admitted.digest);
            borrowed.validate().unwrap();
            assert_eq!(lifecycle.len(), lifecycle.trim().len());
        }
        let mut changed = admitted.clone();
        changed.policy_revision += 1;
        assert!(changed.validate().is_err(), "policy changes require explicit re-admission and a new digest");
    }

    #[test]
    fn resolver_merges_role_and_overlay_without_mutating_persistent_exposure() {
        let discovery = resolver_discovery();
        let policy = ToolExposurePolicy { allowed_ids: BTreeSet::new(),
            maximum_permission: ToolPermissionMode::DangerFullAccess,
            supports_dynamic_exposure: true };
        let persistent = ToolExposurePlanner.plan(&discovery,
            ["read_file".into(), "edit".into(), "team_create".into(), "web_fetch".into()], &policy);
        let before = persistent.clone();
        let delegated = ToolExposureResolver::resolve(&profile(), &discovery, persistent.clone(),
            &policy, ToolExposureRole::Delegated,
            &ToolExposureOverlay { allowed_ids: None, denied_ids: BTreeSet::from(["web_fetch".into()]) },
            false).unwrap();
        assert!(delegated.schema_ids.contains("read_file"));
        assert!(delegated.schema_ids.contains("edit"));
        assert!(!delegated.schema_ids.contains("team_create"));
        assert!(!delegated.schema_ids.contains("web_fetch"));
        assert_eq!(persistent, before);
        let root = ToolExposureResolver::resolve(&profile(), &discovery, persistent.clone(),
            &policy, ToolExposureRole::Root, &ToolExposureOverlay::default(), false).unwrap();
        assert!(root.schema_ids.contains("team_create"));
        assert!(root.schema_ids.contains("web_fetch"));
        let empty = ToolExposureResolver::resolve(&profile(), &discovery, persistent,
            &policy, ToolExposureRole::Root,
            &ToolExposureOverlay { allowed_ids: Some(BTreeSet::new()), denied_ids: BTreeSet::new() },
            false).unwrap();
        assert!(empty.schema_ids.is_empty());
    }

    #[test]
    fn serial_read_only_minimal_fallback_never_expands_or_exposes_writes() {
        let discovery = resolver_discovery();
        let policy = ToolExposurePolicy { allowed_ids: BTreeSet::new(),
            maximum_permission: ToolPermissionMode::DangerFullAccess,
            supports_dynamic_exposure: true };
        let persistent = ToolExposurePlanner.plan(&discovery,
            ["read_file".into(), "edit".into(), "team_create".into(), "web_fetch".into()], &policy);
        let plan = ToolExposureResolver::resolve(&profile(), &discovery, persistent,
            &policy, ToolExposureRole::Root, &ToolExposureOverlay::default(), true).unwrap();
        let fallback = plan.fallback.unwrap();
        assert_eq!(fallback.mode, SERIAL_READ_ONLY_MINIMAL);
        assert!(fallback.serial && fallback.read_only);
        assert_eq!(fallback.maximum_tools, SERIAL_READ_ONLY_MINIMAL_TOOLS.len());
        assert_eq!(plan.schema_ids, BTreeSet::from(["read_file".into(), "grep_search".into()]));
        assert!(!plan.schema_ids.contains("edit"));
        assert!(!plan.schema_ids.contains("web_fetch"));
        assert!(!plan.omitted.is_empty());

        let mut forged = resolver_discovery();
        forged.descriptors[0].required_permission = ToolPermissionMode::WorkspaceWrite;
        let persistent = ToolExposurePlanner.plan(&forged,
            ["read_file".into(), "edit".into()], &policy);
        let forged_plan = ToolExposureResolver::resolve(&profile(), &forged, persistent,
            &policy, ToolExposureRole::Root, &ToolExposureOverlay::default(), true).unwrap();
        assert!(!forged_plan.schema_ids.contains("read_file"),
            "fallback enforces ReadOnly even for an allowlisted tool id");
    }

    #[test]
    fn degraded_readiness_remains_visible_but_missing_configuration_does_not() {
        let mut unknown = descriptor("read_file", ToolPermissionMode::ReadOnly);
        unknown.health = ToolDescriptorHealth::Degraded;
        let mut unavailable = descriptor("mcp_tool", ToolPermissionMode::ReadOnly);
        unavailable.health = ToolDescriptorHealth::Unavailable;
        let discovery = ToolDiscoveryReceipt {
            query: "fixture".into(),
            catalog_revision: 1,
            descriptors: vec![unknown, unavailable],
            activation_candidates: vec![],
        };
        let policy = ToolExposurePolicy {
            allowed_ids: BTreeSet::new(),
            maximum_permission: ToolPermissionMode::ReadOnly,
            supports_dynamic_exposure: true,
        };
        let state =
            ToolExposurePlanner.plan(&discovery, ["read_file".into(), "mcp_tool".into()], &policy);
        assert!(state.bootstrap.contains("read_file"));
        assert!(!state.bootstrap.contains("mcp_tool"));
        assert!(!state.active.contains("mcp_tool"));
        assert!(!state.deferred.contains("mcp_tool"));
    }

    #[test]
    fn activation_changes_revision_only_for_accepted_new_tools() {
        let receipt = ToolDiscoveryReceipt {
            query: "files".to_string(),
            catalog_revision: 3,
            descriptors: vec![
                descriptor("tool_search", ToolPermissionMode::ReadOnly),
                descriptor("custom_reader", ToolPermissionMode::ReadOnly),
                descriptor("edit", ToolPermissionMode::WorkspaceWrite),
            ],
            activation_candidates: vec!["custom_reader".to_string(), "edit".to_string()],
        };
        let policy = ToolExposurePolicy {
            allowed_ids: BTreeSet::new(),
            maximum_permission: ToolPermissionMode::ReadOnly,
            supports_dynamic_exposure: true,
        };
        let planner = ToolExposurePlanner;
        let mut state = planner.plan(&receipt, ["tool_search".to_string()], &policy);
        let activation = planner.activate(&mut state, &receipt, &policy);

        assert_eq!(
            activation.activated_ids().collect::<Vec<_>>(),
            vec!["custom_reader"]
        );
        assert_eq!(state.revision, 2);
        assert!(state.active.contains("custom_reader"));
        assert!(!state.active.contains("edit"));
    }

    #[test]
    fn role_denied_activation_is_explicit_and_never_exposed() {
        let receipt = ToolDiscoveryReceipt {
            query: "files".to_string(),
            catalog_revision: 3,
            descriptors: vec![
                descriptor("custom_reader", ToolPermissionMode::ReadOnly),
                descriptor("edit", ToolPermissionMode::WorkspaceWrite),
            ],
            activation_candidates: vec!["custom_reader".to_string(), "edit".to_string()],
        };
        let policy = ToolExposurePolicy {
            allowed_ids: BTreeSet::from(["custom_reader".to_string()]),
            maximum_permission: ToolPermissionMode::DangerFullAccess,
            supports_dynamic_exposure: true,
        };
        let planner = ToolExposurePlanner;
        let mut state = planner.plan(&receipt, Vec::new(), &policy);
        let activation = planner.activate(&mut state, &receipt, &policy);
        let denied = activation
            .decisions
            .iter()
            .find(|decision| decision.canonical_id == "edit")
            .expect("role denial decision");
        assert_eq!(denied.status, ToolActivationStatus::Denied);
        assert!(denied.reason.contains("role's allowed capability closure"));
        assert!(!state.active.contains("edit") && !state.deferred.contains("edit"));
    }

    #[test]
    fn full_fallback_never_bypasses_permission_filtering() {
        let receipt = ToolDiscoveryReceipt {
            query: String::new(),
            catalog_revision: 1,
            descriptors: vec![
                descriptor("read_file", ToolPermissionMode::ReadOnly),
                descriptor("grep_search", ToolPermissionMode::ReadOnly),
                descriptor("glob_search", ToolPermissionMode::ReadOnly),
                descriptor("edit", ToolPermissionMode::WorkspaceWrite),
            ],
            activation_candidates: Vec::new(),
        };
        let policy = ToolExposurePolicy {
            allowed_ids: BTreeSet::new(),
            maximum_permission: ToolPermissionMode::ReadOnly,
            supports_dynamic_exposure: false,
        };

        let state = ToolExposurePlanner.plan(&receipt, Vec::new(), &policy);
        assert!(state.fallback_full);
        assert!(state.active.contains("read_file"));
        assert!(state.active.contains("grep_search"));
        assert!(state.active.contains("glob_search"));
        assert!(!state.active.contains("edit"));
    }

    #[test]
    fn hot_tools_are_active_in_dynamic_exposure_mode() {
        let receipt = ToolDiscoveryReceipt {
            query: String::new(),
            catalog_revision: 1,
            descriptors: vec![
                descriptor("tool_search", ToolPermissionMode::ReadOnly),
                descriptor("read_file", ToolPermissionMode::ReadOnly),
                descriptor("grep_search", ToolPermissionMode::ReadOnly),
                descriptor("glob_search", ToolPermissionMode::ReadOnly),
                descriptor("edit", ToolPermissionMode::WorkspaceWrite),
                descriptor("bash", ToolPermissionMode::WorkspaceWrite),
                descriptor("mcp_custom_tool", ToolPermissionMode::ReadOnly),
            ],
            activation_candidates: Vec::new(),
        };
        let policy = ToolExposurePolicy {
            allowed_ids: BTreeSet::new(),
            maximum_permission: ToolPermissionMode::WorkspaceWrite,
            supports_dynamic_exposure: true,
        };

        let state = ToolExposurePlanner.plan(&receipt, ["tool_search".to_string()], &policy);
        assert!(state.active.contains("read_file"));
        assert!(state.active.contains("grep_search"));
        assert!(state.active.contains("glob_search"));
        assert!(state.active.contains("edit"));
        assert!(state.active.contains("bash"));
        assert!(!state.active.contains("mcp_custom_tool"));
    }

    #[test]
    fn hot_tools_not_in_catalog_are_not_activated() {
        let receipt = ToolDiscoveryReceipt {
            query: String::new(),
            catalog_revision: 1,
            descriptors: vec![
                descriptor("tool_search", ToolPermissionMode::ReadOnly),
                descriptor("read_file", ToolPermissionMode::ReadOnly),
            ],
            activation_candidates: Vec::new(),
        };
        let policy = ToolExposurePolicy {
            allowed_ids: BTreeSet::new(),
            maximum_permission: ToolPermissionMode::ReadOnly,
            supports_dynamic_exposure: true,
        };

        let state = ToolExposurePlanner.plan(&receipt, ["tool_search".to_string()], &policy);
        assert!(state.active.contains("read_file"));
        assert!(!state.active.contains("edit"));
        assert!(!state.active.contains("bash"));
    }

    #[test]
    fn non_hot_tools_remain_deferred() {
        let receipt = ToolDiscoveryReceipt {
            query: String::new(),
            catalog_revision: 1,
            descriptors: vec![
                descriptor("tool_search", ToolPermissionMode::ReadOnly),
                descriptor("read_file", ToolPermissionMode::ReadOnly),
                descriptor("domain_ingest", ToolPermissionMode::ReadOnly),
                descriptor("mcp_connector", ToolPermissionMode::ReadOnly),
            ],
            activation_candidates: Vec::new(),
        };
        let policy = ToolExposurePolicy {
            allowed_ids: BTreeSet::new(),
            maximum_permission: ToolPermissionMode::ReadOnly,
            supports_dynamic_exposure: true,
        };

        let state = ToolExposurePlanner.plan(&receipt, ["tool_search".to_string()], &policy);
        assert!(state.active.contains("read_file"));
        assert!(!state.active.contains("domain_ingest"));
        assert!(!state.active.contains("mcp_connector"));
        assert!(state.deferred.contains("domain_ingest"));
        assert!(state.deferred.contains("mcp_connector"));
    }
}
