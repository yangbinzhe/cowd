//! Cursor-first admission for Execution projection frames.
//!
//! The live multiplexer owns subscription-revision barriers. This gate owns the
//! durable projection cursor once such a barrier has opened: deltas reconcile
//! from the exact applied cursor, while snapshots may confirm or repair state
//! but never advance it. A stale snapshot therefore cannot terminalize a turn.

use harness_contract::projection::{ExecutionProjection, ProjectionDelta};
use runtime::observer_cursor::{
    ObserverConnection, ObserverConnectionPhase, ObserverCursor, ObserverEventDomain,
    ObserverEventRef, ObserverReconcilePage,
};

#[derive(Debug, Clone)]
#[derive(Default)]
pub(crate) struct ExecutionProjectionGate {
    connection: ObserverConnection,
    initialized: bool,
}

impl ExecutionProjectionGate {
    pub(crate) fn new(after_cursor: Option<u64>) -> Result<Self, String> {
        let initialized = after_cursor.is_some();
        // Projection streams do not expose the Session/Runtime subscription
        // revision in their typed payload. The multiplexer has already
        // enforced that barrier; use a positive internal token here.
        let connection = after_cursor
            .map(|cursor| Self::connected_at(Self::observer_cursor(cursor)))
            .transpose()?
            .unwrap_or_default();
        Ok(Self {
            connection,
            initialized,
        })
    }

    /// Open a local barrier at an already-proven complete cursor. This never
    /// advances the cursor; it only retires an older safety snapshot and resets
    /// the bounded replay budget after a complete reconcile.
    fn connected_at(cursor: ObserverCursor) -> Result<ObserverConnection, String> {
        let mut connection = ObserverConnection::default();
        connection.subscribe(cursor.subscription_revision)?;
        connection.begin_replay(cursor)?;
        connection.apply_reconcile(
            cursor,
            1,
            ObserverReconcilePage {
                complete_through: cursor,
                ..ObserverReconcilePage::default()
            },
        )?;
        connection.connected(cursor)?;
        Ok(connection)
    }

    fn observer_cursor(cursor: u64) -> ObserverCursor {
        ObserverCursor {
            runtime_commit_cursor: cursor,
            subscription_revision: 1,
            ..ObserverCursor::default()
        }
    }

    pub(crate) fn cursor(&self) -> u64 {
        self.connection.applied_cursor.runtime_commit_cursor
    }

    pub(crate) fn can_terminalize(&self) -> bool {
        self.initialized && self.connection.can_terminalize()
    }

    pub(crate) fn requires_resubscribe(&self) -> bool {
        self.connection.phase == ObserverConnectionPhase::ResyncRequired
    }

    pub(crate) fn require_resync(&mut self) {
        self.connection.require_resync();
    }

    /// Returns true only when the snapshot confirms the applied cursor. An
    /// ahead snapshot is a resync baseline for the next subscription, not proof
    /// that intervening deltas were observed.
    pub(crate) fn apply_snapshot(
        &mut self,
        snapshot: &ExecutionProjection,
    ) -> Result<bool, String> {
        if !self.initialized {
            self.connection = Self::connected_at(Self::observer_cursor(snapshot.cursor))?;
            self.initialized = true;
        }
        if snapshot.cursor < self.cursor() {
            self.connection.require_resync();
            return Ok(false);
        }
        Ok(self
            .connection
            .safety_snapshot(Self::observer_cursor(snapshot.cursor))?
            && self.connection.can_terminalize())
    }

    /// A typed delta is a bounded reconcile page only when its base is the
    /// exact last applied cursor. A gap returns false and the caller fetches a
    /// canonical snapshot before resubscribing.
    pub(crate) fn apply_delta(&mut self, delta: &ProjectionDelta) -> Result<bool, String> {
        if !self.initialized || delta.base_cursor != self.cursor() {
            self.connection.require_resync();
            return Ok(false);
        }
        let after = self.connection.applied_cursor;
        let event = ObserverEventRef {
            domain: ObserverEventDomain::Runtime,
            stream_id: format!("execution:{}", delta.execution_id),
            sequence: delta.target_cursor,
            commit_cursor: delta.target_cursor,
            transaction_index: 0,
            receipt_event_id: Some(format!(
                "{}:{}:{}",
                delta.execution_id, delta.base_cursor, delta.target_cursor
            )),
            fingerprint: None,
        };
        let result = self.connection.apply_reconcile(
            after,
            1,
            ObserverReconcilePage {
                events: vec![event],
                complete_through: Self::observer_cursor(delta.target_cursor),
                has_more: false,
                requires_resync: false,
            },
        )?;
        if !result.cursor_is_complete() {
            self.connection.require_resync();
            return Ok(false);
        }
        // The typed delta itself proved completeness through its target. Retire
        // the previous snapshot witness and reopen at that proven cursor; a
        // stale snapshot must not shadow a newer complete reconcile forever.
        self.connection = Self::connected_at(result.next_cursor)?;
        Ok(true)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use runtime::observer_cursor::MAX_RECONCILE_PAGES_PER_RESYNC;

    fn snapshot(cursor: u64, revision: u64) -> ExecutionProjection {
        use harness_contract::execution_graph::ExecutionGraph;
        use harness_contract::projection::{
            ExecutionLiveState, ProjectionCommandAvailability, ProjectionDetailScope,
        };
        ExecutionProjection {
            schema_version: harness_contract::projection::EXECUTION_PROJECTION_SCHEMA_VERSION,
            execution_id: "execution-1".to_string(),
            agentic_collaboration: Default::default(),
            terminal_axes: Default::default(),
            history_verification_progress: None,
            revision,
            cursor,
            detail_scope: ProjectionDetailScope::Summary,
            authorization_revision: 1,
            redaction_revision: "sha256:test".to_string(),
            session_id: Some("session-1".to_string()),
            mission_id: None,
            task_id: None,
            turn_id: Some("turn-1".to_string()),
            strategy: None,
            graph: harness_contract::execution_graph::project_execution_graph(
                &ExecutionGraph::new("g"),
            ),
            concurrency: Default::default(),
            child_executions: Vec::new(),
            activities: Vec::new(),
            activity_relations: Vec::new(),
            goals: Vec::new(),
            agents: Vec::new(),
            teams: Vec::new(),
            relations: Vec::new(),
            approvals: Vec::new(),
            admissions: Vec::new(),
            outcomes: Vec::new(),
            interventions: Vec::new(),
            usage: Vec::new(),
            context: Vec::new(),
            evidence: Vec::new(),
            health: Vec::new(),
            recovery: Vec::new(),
            live: Some(ExecutionLiveState {
                revision,
                status: harness_contract::projection::ExecutionLiveStatus::CallingModel,
                status_detail: None,
                turn_id: Some("turn-1".to_string()),
                started_at_ms: 1,
                updated_at_ms: revision,
                last_progress_at_ms: revision,
                context_usage: None,
                metrics: Default::default(),
                latency: Default::default(),
                output_preview: None,
                output_preview_start_bytes: 0,
                output_bytes: 0,
                output_parts: Vec::new(),
                terminal_ref: None,
                error: None,
            }),
            delivery_envelope: None,
            terminal_presentation: None,
            cancellation_receipt: None,
            available_commands: Vec::<ProjectionCommandAvailability>::new(),
        }
    }

    fn delta(base_cursor: u64, target_cursor: u64) -> ProjectionDelta {
        serde_json::from_value(serde_json::json!({
            "schema_version": harness_contract::projection::EXECUTION_PROJECTION_SCHEMA_VERSION,
            "reducer_version": harness_contract::projection::EXECUTION_PROJECTION_REDUCER_VERSION,
            "execution_id": "execution-1",
            "from_revision": 1,
            "target_revision": 2,
            "base_cursor": base_cursor,
            "target_cursor": target_cursor,
            "detail_scope": "summary",
            "authorization_revision": 1,
            "redaction_revision": "sha256:test",
            "source_health": "fresh",
            "operations": []
        }))
        .expect("delta fixture")
    }

    #[test]
    fn first_snapshot_establishes_barrier_and_later_stale_snapshot_cannot_terminalize() {
        let mut gate = ExecutionProjectionGate::new(None).unwrap();
        assert!(gate.apply_snapshot(&snapshot(4, 1)).unwrap());
        assert!(gate.apply_delta(&delta(4, 5)).unwrap());
        assert!(!gate.apply_snapshot(&snapshot(4, 2)).unwrap());
        assert!(!gate.can_terminalize());
        assert_eq!(gate.cursor(), 5);
    }

    #[test]
    fn delta_gap_requires_canonical_resync_without_advancing_cursor() {
        let mut gate = ExecutionProjectionGate::new(Some(4)).unwrap();
        assert!(!gate.apply_delta(&delta(2, 5)).unwrap());
        assert_eq!(gate.cursor(), 4);
        assert!(!gate.can_terminalize());
    }

    #[test]
    fn connected_reconcile_renews_its_bounded_page_budget_without_losing_cursor() {
        let mut gate = ExecutionProjectionGate::new(None).unwrap();
        assert!(gate.apply_snapshot(&snapshot(0, 0)).unwrap());
        for cursor in 1..=(MAX_RECONCILE_PAGES_PER_RESYNC as u64 + 8) {
            assert!(gate.apply_delta(&delta(cursor - 1, cursor)).unwrap());
            assert_eq!(gate.cursor(), cursor);
        }
    }

    #[test]
    fn ahead_snapshot_does_not_skip_unobserved_deltas() {
        let mut gate = ExecutionProjectionGate::new(Some(4)).unwrap();
        assert!(!gate.apply_snapshot(&snapshot(9, 2)).unwrap());
        assert_eq!(gate.cursor(), 4);
        assert!(!gate.can_terminalize());
    }
}
