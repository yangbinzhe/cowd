//! Canonical resource-footprint conflict graph and physical overlap evidence.
use harness_contract::tool::{ToolEffectDescriptor, ToolEffectKind, ToolIdempotency};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ResourceFootprintMode {
    Read,
    Write,
}

/// Normalized scheduling fact; runtime/global resources use namespaced keys.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ResourceFootprint {
    pub resource_key: String,
    pub mode: ResourceFootprintMode,
    pub idempotency: ToolIdempotency,
    pub generation: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResourceConflict {
    pub left_index: usize,
    pub right_index: usize,
    pub kind: String,
    pub reason: String,
}

pub fn canonical_resource_key(
    resource: &str,
    target: Option<&str>,
    workspace_generation: &str,
) -> String {
    let normalized = target.unwrap_or(".").trim().replace('\\', "/");
    if resource == "file" {
        format!(
            "file:{workspace_generation}:{}",
            normalized.trim_matches('/')
        )
    } else {
        format!(
            "{resource}:{workspace_generation}:{}",
            target.unwrap_or(resource)
        )
    }
}

/// Derive footprints only from registered effects and normalized resource scopes.
/// Unknown/missing scope is conservative, never inferred from a tool name.
pub fn footprints_for_effect(
    effect: &ToolEffectDescriptor,
    workspace_generation: &str,
) -> Vec<ResourceFootprint> {
    if effect.effect_kind == ToolEffectKind::Unknown {
        return vec![ResourceFootprint {
            resource_key: format!("unknown:{workspace_generation}"),
            mode: ResourceFootprintMode::Write,
            idempotency: ToolIdempotency::Unknown,
            generation: effect.descriptor_hash.clone(),
        }];
    }
    let mode = if effect.effect_kind == ToolEffectKind::Read
        && !effect.uses_network
        && !effect.spawns_process
        && !effect.mutates_packages
        && !effect.mutates_system
    {
        ResourceFootprintMode::Read
    } else {
        ResourceFootprintMode::Write
    };
    let mut scopes = effect
        .scopes
        .iter()
        .map(|scope| {
            let mut resource = format!("{:?}", scope.resource).to_ascii_lowercase();
            if resource != "network" && scope.target.is_some() {
                resource = "file".into();
            }
            canonical_resource_key(&resource, scope.target.as_deref(), workspace_generation)
        })
        .collect::<Vec<_>>();
    if effect.uses_network {
        scopes.push(format!("network:{workspace_generation}:network"));
    }
    if effect.spawns_process {
        scopes.push(format!("process:{workspace_generation}:process"));
    }
    if effect.mutates_packages {
        scopes.push(format!("package:{workspace_generation}:package"));
    }
    if effect.mutates_system {
        scopes.push(format!("system:{workspace_generation}:system"));
    }
    if matches!(
        effect.effect_kind,
        ToolEffectKind::Process
            | ToolEffectKind::Package
            | ToolEffectKind::System
            | ToolEffectKind::Destructive
    ) && !effect.spawns_process
        && !effect.mutates_packages
        && !effect.mutates_system
    {
        scopes.push(format!(
            "runtime:{workspace_generation}:{}",
            format!("{:?}", effect.effect_kind).to_ascii_lowercase()
        ));
    }
    scopes.sort();
    scopes.dedup();
    if scopes.is_empty() {
        scopes.push(if mode == ResourceFootprintMode::Read {
            format!("file:{workspace_generation}:.")
        } else {
            format!("unknown:{workspace_generation}")
        });
    }
    scopes
        .into_iter()
        .map(|resource_key| ResourceFootprint {
            resource_key,
            mode,
            idempotency: effect.idempotency,
            generation: effect.descriptor_hash.clone(),
        })
        .collect()
}

fn path_conflicts(left: &str, right: &str) -> bool {
    let Some((_, left)) = left
        .split_once(':')
        .and_then(|(_, rest)| rest.split_once(':'))
    else {
        return left == right;
    };
    let Some((_, right)) = right
        .split_once(':')
        .and_then(|(_, rest)| rest.split_once(':'))
    else {
        return left == right;
    };
    left == right
        || left == "."
        || right == "."
        || left.starts_with(&format!("{right}/"))
        || right.starts_with(&format!("{left}/"))
}

pub fn footprints_conflict(left: &ResourceFootprint, right: &ResourceFootprint) -> bool {
    if left.mode == ResourceFootprintMode::Read && right.mode == ResourceFootprintMode::Read {
        return false;
    }
    left.resource_key == right.resource_key
        || left.resource_key.starts_with("unknown:")
        || right.resource_key.starts_with("unknown:")
        || (left.resource_key.starts_with("file:")
            && right.resource_key.starts_with("file:")
            && path_conflicts(&left.resource_key, &right.resource_key))
}

pub fn conflict_graph(
    left: &[ResourceFootprint],
    right: &[ResourceFootprint],
    left_index: usize,
    right_index: usize,
) -> Option<ResourceConflict> {
    left.iter().find_map(|a| {
        right.iter().find_map(|b| {
            footprints_conflict(a, b).then(|| ResourceConflict {
                left_index,
                right_index,
                kind: "resource_footprint".into(),
                reason: format!(
                    "resource {} ({:?}) conflicts with {} ({:?})",
                    a.resource_key, a.mode, b.resource_key, b.mode
                ),
            })
        })
    })
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TaskLifecycle {
    pub plan_id: String,
    pub task_id: String,
    pub attempt_id: String,
    pub admission_id: String,
    pub ready_at_ms: u64,
    pub admitted_at_ms: Option<u64>,
    pub physical_started_at_ms: Option<u64>,
    pub physical_finished_at_ms: Option<u64>,
    pub terminal_committed_at_ms: Option<u64>,
    pub outcome: String,
    pub footprints: Vec<ResourceFootprint>,
}

pub fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis()
        .min(u64::MAX as u128) as u64
}

impl TaskLifecycle {
    pub fn admission_wait_ms(&self) -> Option<u64> {
        self.admitted_at_ms
            .map(|a| a.saturating_sub(self.ready_at_ms))
    }
    pub fn physical_interval(&self) -> Option<(u64, u64)> {
        self.physical_started_at_ms
            .zip(self.physical_finished_at_ms)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
pub struct OverlapObservation {
    pub eligible_pairs: Vec<[String; 2]>,
    pub realized_overlap_pairs: Vec<[String; 2]>,
    pub overlap_ms: u64,
    pub forbidden_overlap_count: usize,
    pub serialized_reason: BTreeMap<String, String>,
    pub admission_wait_p50_ms: Option<u64>,
    pub admission_wait_p95_ms: Option<u64>,
    /// Missing physical bounds are unknown, never silently zero.
    pub observation_unknown: bool,
}

#[derive(Debug, Default)]
pub struct OverlapObserver;

impl OverlapObserver {
    pub fn observe(
        &self,
        plan_id: &str,
        lifecycles: &[TaskLifecycle],
        conflicts: &[ResourceConflict],
    ) -> OverlapObservation {
        let mut observation = OverlapObservation::default();
        let conflicting = conflicts
            .iter()
            .map(|c| {
                pair_key(
                    &lifecycles[c.left_index].task_id,
                    &lifecycles[c.right_index].task_id,
                )
            })
            .collect::<BTreeSet<_>>();
        for left in 0..lifecycles.len() {
            for right in (left + 1)..lifecycles.len() {
                let a = &lifecycles[left];
                let b = &lifecycles[right];
                let key = pair_key(&a.task_id, &b.task_id);
                if !conflicting.contains(&key) {
                    observation
                        .eligible_pairs
                        .push([a.task_id.clone(), b.task_id.clone()]);
                }
                let Some((a_start, a_end)) = a.physical_interval() else {
                    if a.physical_started_at_ms.is_some() || a.physical_finished_at_ms.is_some() {
                        observation.observation_unknown = true;
                    }
                    continue;
                };
                let Some((b_start, b_end)) = b.physical_interval() else {
                    if b.physical_started_at_ms.is_some() || b.physical_finished_at_ms.is_some() {
                        observation.observation_unknown = true;
                    }
                    continue;
                };
                let overlap = a_end.min(b_end).saturating_sub(a_start.max(b_start));
                if overlap > 0 {
                    if conflicting.contains(&key) {
                        observation.forbidden_overlap_count += 1;
                    } else {
                        observation
                            .realized_overlap_pairs
                            .push([a.task_id.clone(), b.task_id.clone()]);
                        observation.overlap_ms += overlap;
                    }
                } else if conflicting.contains(&key) {
                    observation.serialized_reason.insert(
                        format!("{}\n{}", a.task_id, b.task_id),
                        format!("resource conflict in plan {plan_id}"),
                    );
                }
            }
        }
        observation.admission_wait_p50_ms = admission_wait_percentile(lifecycles, 50).map(|wait| wait.as_millis().min(u64::MAX as u128) as u64);
        observation.admission_wait_p95_ms = admission_wait_percentile(lifecycles, 95).map(|wait| wait.as_millis().min(u64::MAX as u128) as u64);
        observation
    }
}

fn pair_key(a: &str, b: &str) -> [String; 2] {
    if a <= b {
        [a.into(), b.into()]
    } else {
        [b.into(), a.into()]
    }
}

pub fn admission_wait_percentile(
    lifecycles: &[TaskLifecycle],
    percentile: usize,
) -> Option<Duration> {
    let mut waits = lifecycles
        .iter()
        .filter_map(TaskLifecycle::admission_wait_ms)
        .collect::<Vec<_>>();
    if waits.is_empty() {
        return None;
    }
    waits.sort_unstable();
    let index = (waits.len() - 1) * percentile.min(100) / 100;
    Some(Duration::from_millis(waits[index]))
}

#[cfg(test)]
mod tests {
    use super::*;
    fn footprint(key: &str, mode: ResourceFootprintMode) -> ResourceFootprint {
        ResourceFootprint {
            resource_key: key.into(),
            mode,
            idempotency: ToolIdempotency::Idempotent,
            generation: "g".into(),
        }
    }
    #[test]
    fn reads_share_but_read_write_conflicts_only_on_same_resource() {
        let a = footprint("file:g:a", ResourceFootprintMode::Read);
        let b = footprint("file:g:a", ResourceFootprintMode::Read);
        let c = footprint("file:g:a", ResourceFootprintMode::Write);
        assert!(!footprints_conflict(&a, &b));
        assert!(footprints_conflict(&a, &c));
        assert!(!footprints_conflict(
            &a,
            &footprint("file:g:b", ResourceFootprintMode::Write)
        ));
    }
    #[test]
    fn unknown_global_footprint_is_serial_and_independent_files_are_not() {
        let unknown = footprint("unknown:g", ResourceFootprintMode::Write);
        let a = footprint("file:g:a", ResourceFootprintMode::Read);
        let b = footprint("file:g:b", ResourceFootprintMode::Write);
        assert!(footprints_conflict(&unknown, &a));
        assert!(!footprints_conflict(&a, &b));
    }
    #[test]
    fn observer_counts_real_and_forbidden_overlap_and_missing_is_unknown() {
        let life = |id: &str, start: u64, end: u64| TaskLifecycle {
            plan_id: "p".into(),
            task_id: id.into(),
            attempt_id: "a".into(),
            admission_id: "x".into(),
            ready_at_ms: 0,
            admitted_at_ms: Some(1),
            physical_started_at_ms: Some(start),
            physical_finished_at_ms: Some(end),
            terminal_committed_at_ms: Some(end),
            outcome: "succeeded".into(),
            footprints: vec![],
        };
        let observer = OverlapObserver;
        let result = observer.observe("p", &[life("a", 10, 20), life("b", 15, 25)], &[]);
        assert_eq!(result.realized_overlap_pairs.len(), 1);
        assert_eq!(result.overlap_ms, 5);
        let forbidden = observer.observe(
            "p",
            &[life("a", 10, 20), life("b", 15, 25)],
            &[ResourceConflict {
                left_index: 0,
                right_index: 1,
                kind: "x".into(),
                reason: "x".into(),
            }],
        );
        assert_eq!(forbidden.forbidden_overlap_count, 1);
        let mut missing = life("a", 10, 20);
        missing.physical_finished_at_ms = None;
        assert!(
            observer
                .observe("p", &[missing, life("b", 15, 25)], &[])
                .observation_unknown
        );
    }
}
