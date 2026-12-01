//! Cursor-first observer recovery contract.
//!
//! Runtime and Session remain the fact owners. This module only validates a
//! bounded replay and decides whether a notification may be applied. Payloads
//! never enter the cursor: consumers retain receipts and fetch a body by its
//! exact receipt/cursor when needed.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

pub const OBSERVER_CURSOR_SCHEMA_VERSION: u32 = 1;
pub const DEFAULT_RECONCILE_LIMIT: usize = 500;
pub const MAX_RECONCILE_PAGES_PER_RESYNC: usize = 64;

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub struct ObserverCursor {
    pub session_sequence: u64,
    pub runtime_commit_cursor: u64,
    pub runtime_transaction_index: u32,
    pub subscription_revision: u64,
}

impl ObserverCursor {
    pub const fn runtime_position(self) -> (u64, u32) {
        (self.runtime_commit_cursor, self.runtime_transaction_index)
    }

    pub fn same_source_position(self, other: Self) -> bool {
        self.session_sequence == other.session_sequence
            && self.runtime_position() == other.runtime_position()
    }

    /// Wire shape shared by the Gateway timeline and observer checkpoints.
    pub fn encode_timeline_cursor(self) -> String {
        if self.runtime_commit_cursor == 0 && self.runtime_transaction_index == 0 {
            format!("v2:{}:-:-", self.session_sequence)
        } else {
            format!(
                "v2:{}:{}:{}",
                self.session_sequence, self.runtime_commit_cursor, self.runtime_transaction_index
            )
        }
    }

    pub fn parse_timeline_cursor(value: &str) -> Result<Self, String> {
        let mut parts = value.split(':');
        if parts.next() != Some("v2") {
            return Err("unsupported observer timeline cursor version".into());
        }
        let session_sequence = parts
            .next()
            .ok_or("observer cursor lacks session sequence")?
            .parse::<u64>()
            .map_err(|_| "observer cursor has invalid session sequence")?;
        let commit = parts.next().ok_or("observer cursor lacks runtime commit")?;
        let transaction = parts
            .next()
            .ok_or("observer cursor lacks runtime transaction")?;
        if parts.next().is_some() {
            return Err("observer cursor has trailing fields".into());
        }
        let (runtime_commit_cursor, runtime_transaction_index) = match (commit, transaction) {
            ("-", "-") => (0, 0),
            ("-", _) | (_, "-") => {
                return Err("observer cursor has partial runtime position".into())
            }
            (commit, transaction) => (
                commit
                    .parse::<u64>()
                    .map_err(|_| "observer cursor has invalid runtime commit")?,
                transaction
                    .parse::<u32>()
                    .map_err(|_| "observer cursor has invalid runtime transaction")?,
            ),
        };
        Ok(Self {
            session_sequence,
            runtime_commit_cursor,
            runtime_transaction_index,
            subscription_revision: 0,
        })
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ObserverEventDomain {
    Session,
    Runtime,
}

/// Stable event identity plus compact evidence only. No message/timeline body.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ObserverEventRef {
    pub domain: ObserverEventDomain,
    pub stream_id: String,
    pub sequence: u64,
    pub commit_cursor: u64,
    pub transaction_index: u32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub receipt_event_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub fingerprint: Option<String>,
}

impl ObserverEventRef {
    pub fn identity(&self) -> (String, u64, u64, u32) {
        (
            self.stream_id.clone(),
            self.sequence,
            self.commit_cursor,
            self.transaction_index,
        )
    }

    pub fn is_after(&self, cursor: ObserverCursor) -> bool {
        match self.domain {
            ObserverEventDomain::Session => self.sequence >= cursor.session_sequence,
            ObserverEventDomain::Runtime => {
                (self.commit_cursor, self.transaction_index) > cursor.runtime_position()
            }
        }
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ObserverReconcilePage {
    pub events: Vec<ObserverEventRef>,
    /// Position through which every event was observed. Never inferred from a
    /// notification, a snapshot, or wall-clock order.
    pub complete_through: ObserverCursor,
    pub has_more: bool,
    /// Set by a read that hit its byte budget or retention horizon.
    #[serde(default)]
    pub requires_resync: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ObserverReconcileResult {
    pub events: Vec<ObserverEventRef>,
    pub next_cursor: ObserverCursor,
    pub complete_through: ObserverCursor,
    pub has_more: bool,
    pub requires_resync: bool,
    pub duplicates_dropped: usize,
    pub stale_events_dropped: usize,
}

impl ObserverReconcileResult {
    pub fn cursor_is_complete(&self) -> bool {
        !self.requires_resync
            && !self.has_more
            && self.complete_through.same_source_position(self.next_cursor)
    }
}

/// Apply only the contiguous prefix in each independent source domain.
/// Session sequence numbers are dense. Runtime transaction indexes are dense
/// within a commit and restart at zero in a later commit; global commit cursors
/// may skip commits that contain no event for this Session.
fn apply_contiguous_events(
    after: ObserverCursor,
    mut events: Vec<ObserverEventRef>,
) -> (Vec<ObserverEventRef>, ObserverCursor, bool) {
    events.sort_by_key(|event| match event.domain {
        ObserverEventDomain::Session => (0, event.sequence, 0),
        ObserverEventDomain::Runtime => {
            (1, event.commit_cursor, u64::from(event.transaction_index))
        }
    });
    let mut next = after;
    let mut applied = Vec::new();
    let mut gap = false;
    for event in events {
        match event.domain {
            ObserverEventDomain::Session => {
                if event.sequence != next.session_sequence {
                    gap = true;
                    continue;
                }
                next.session_sequence = next.session_sequence.saturating_add(1);
            }
            ObserverEventDomain::Runtime => {
                let current = next.runtime_position();
                let expected = if event.commit_cursor == current.0 {
                    current.1.checked_add(1).map(|index| (current.0, index))
                } else if event.commit_cursor > current.0 {
                    Some((event.commit_cursor, 0))
                } else {
                    None
                };
                if expected != Some((event.commit_cursor, event.transaction_index)) {
                    gap = true;
                    continue;
                }
                next.runtime_commit_cursor = event.commit_cursor;
                next.runtime_transaction_index = event.transaction_index;
            }
        }
        applied.push(event);
    }
    (applied, next, gap)
}

/// Pure bounded replay. The caller supplies `after` and the page read at that
/// exact position. `limit` is a hard bound, not a hint.
pub fn reconcile(
    after: ObserverCursor,
    limit: usize,
    page: ObserverReconcilePage,
) -> Result<ObserverReconcileResult, String> {
    if limit == 0 || page.events.len() > limit {
        return Err("observer reconcile page exceeds its hard limit".into());
    }
    if page.has_more && page.requires_resync {
        return Err("observer reconcile cannot promise both continuation and resync".into());
    }
    let complete_through = ObserverCursor {
        subscription_revision: after.subscription_revision,
        ..page.complete_through
    };
    if complete_through.session_sequence < after.session_sequence
        || complete_through.runtime_position() < after.runtime_position()
    {
        return Err("observer reconcile complete_through regressed behind after".into());
    }
    let mut seen: BTreeMap<(String, u64, u64, u32), (Option<String>, Option<String>)> =
        BTreeMap::new();
    let mut events = Vec::new();
    let mut duplicates_dropped = 0;
    let mut stale_events_dropped = 0;
    for event in page.events {
        if event.stream_id.is_empty() {
            return Err("observer event lacks stream_id".into());
        }
        if let Some(previous) = seen.get(&event.identity()) {
            if previous.0.is_some()
                && event.fingerprint.is_some()
                && previous.0 != event.fingerprint
            {
                return Err(
                    "observer event identity was reused with a different fingerprint".into(),
                );
            }
            if previous.1.is_some()
                && event.receipt_event_id.is_some()
                && previous.1 != event.receipt_event_id
            {
                return Err("observer event identity was reused with a different receipt".into());
            }
            duplicates_dropped += 1;
            continue;
        }
        seen.insert(
            event.identity(),
            (event.fingerprint.clone(), event.receipt_event_id.clone()),
        );
        if !event.is_after(after) {
            stale_events_dropped += 1;
            continue;
        }
        events.push(event);
    }
    let (events, next, continuity_gap) = apply_contiguous_events(after, events);
    // A page can only prove continuity through the events it actually
    // delivered. A later complete_through is useful for an empty page, but it
    // cannot jump over an unobserved event.
    let unproven_continuation = (complete_through.session_sequence > after.session_sequence
        && events.is_empty()
        || complete_through.runtime_position() > after.runtime_position()
            && events
                .iter()
                .all(|event| event.domain == ObserverEventDomain::Session))
        && page.has_more;
    let next = ObserverCursor {
        subscription_revision: after.subscription_revision,
        ..next
    };
    if next.session_sequence > complete_through.session_sequence
        || next.runtime_position() > complete_through.runtime_position()
    {
        return Err("observer reconcile event exceeds complete_through".into());
    }
    let requires_resync = page.requires_resync
        || continuity_gap
        || unproven_continuation
        || (page.has_more && complete_through.same_source_position(after));
    Ok(ObserverReconcileResult {
        events,
        next_cursor: next,
        complete_through,
        has_more: page.has_more,
        requires_resync,
        duplicates_dropped,
        stale_events_dropped,
    })
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ObserverResyncBudget {
    pub pages_used: usize,
}

impl ObserverResyncBudget {
    pub fn begin_page(&mut self) -> Result<usize, String> {
        if self.pages_used >= MAX_RECONCILE_PAGES_PER_RESYNC {
            return Err("observer resync page budget exhausted".into());
        }
        self.pages_used += 1;
        Ok(self.pages_used)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ObserverConnectionPhase {
    Disconnected,
    Subscribing,
    Replaying,
    Connected,
    ResyncRequired,
}

/// Transport-independent subscribe/replay/barrier/notification ordering.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ObserverConnection {
    pub phase: ObserverConnectionPhase,
    pub applied_cursor: ObserverCursor,
    pub replay_cursor: Option<ObserverCursor>,
    pub observed_snapshot_cursor: Option<ObserverCursor>,
    pub resync: ObserverResyncBudget,
    pub last_event_id: Option<String>,
    pub recovery_complete: bool,
}

impl Default for ObserverConnection {
    fn default() -> Self {
        Self {
            phase: ObserverConnectionPhase::Disconnected,
            applied_cursor: ObserverCursor::default(),
            replay_cursor: None,
            observed_snapshot_cursor: None,
            resync: ObserverResyncBudget::default(),
            last_event_id: None,
            recovery_complete: false,
        }
    }
}

impl ObserverConnection {
    pub fn subscribe(&mut self, revision: u64) -> Result<(), String> {
        if revision == 0 {
            return Err("observer subscription revision must be positive".into());
        }
        if self.phase != ObserverConnectionPhase::Disconnected
            && self.phase != ObserverConnectionPhase::ResyncRequired
        {
            return Err("observer can subscribe only while disconnected".into());
        }
        self.phase = ObserverConnectionPhase::Subscribing;
        self.resync = ObserverResyncBudget::default();
        self.applied_cursor.subscription_revision = revision;
        self.replay_cursor = None;
        self.observed_snapshot_cursor = None;
        self.recovery_complete = false;
        Ok(())
    }

    pub fn begin_replay(&mut self, after: ObserverCursor) -> Result<(), String> {
        if self.phase != ObserverConnectionPhase::Subscribing
            && self.phase != ObserverConnectionPhase::ResyncRequired
        {
            return Err("observer replay must follow subscribe or resync request".into());
        }
        if after.subscription_revision != self.applied_cursor.subscription_revision
            || after < self.applied_cursor
        {
            return Err("observer replay cursor has wrong revision or regressed".into());
        }
        self.phase = ObserverConnectionPhase::Replaying;
        self.replay_cursor = Some(after);
        Ok(())
    }

    pub fn connected(&mut self, through: ObserverCursor) -> Result<(), String> {
        if self.phase != ObserverConnectionPhase::Replaying {
            return Err("Connected baseline requires completed replay".into());
        }
        let Some(replay) = self.replay_cursor else {
            return Err("Connected baseline lacks replay cursor".into());
        };
        if through.subscription_revision != self.applied_cursor.subscription_revision
            || through != replay
        {
            return Err("Connected baseline does not match the completed replay cursor".into());
        }
        if !self.recovery_complete {
            return Err("Connected baseline lacks a complete bounded reconcile".into());
        }
        self.applied_cursor = through;
        self.phase = ObserverConnectionPhase::Connected;
        self.replay_cursor = None;
        Ok(())
    }

    pub fn notification(&mut self, event: &ObserverEventRef) -> Result<bool, String> {
        if self.phase != ObserverConnectionPhase::Connected {
            return Err("observer notification arrived before Connected barrier".into());
        }
        if !event.is_after(self.applied_cursor) {
            return Ok(false);
        }
        self.recovery_complete = false;
        match event.domain {
            ObserverEventDomain::Session => {
                self.applied_cursor.session_sequence = event.sequence.saturating_add(1);
            }
            ObserverEventDomain::Runtime => {
                self.applied_cursor.runtime_commit_cursor = event.commit_cursor;
                self.applied_cursor.runtime_transaction_index = event.transaction_index;
            }
        }
        Ok(true)
    }

    /// A safety snapshot may confirm the applied cursor or repair a projection.
    /// It never advances the durable cursor and therefore cannot terminalize a
    /// run whose earlier notifications remain unread.
    pub fn safety_snapshot(&mut self, cursor: ObserverCursor) -> Result<bool, String> {
        if self.phase != ObserverConnectionPhase::Connected {
            return Err("observer safety snapshot requires Connected barrier".into());
        }
        if cursor.subscription_revision != self.applied_cursor.subscription_revision {
            return Err("observer safety snapshot revision changed; resubscribe".into());
        }
        if cursor < self.applied_cursor {
            self.phase = ObserverConnectionPhase::ResyncRequired;
            self.recovery_complete = false;
            return Ok(false);
        }
        self.observed_snapshot_cursor = Some(cursor);
        self.recovery_complete = cursor == self.applied_cursor;
        Ok(self.recovery_complete)
    }

    pub fn require_resync(&mut self) {
        self.phase = ObserverConnectionPhase::ResyncRequired;
        self.observed_snapshot_cursor = None;
        self.recovery_complete = false;
        // A newly requested recovery episode gets its own hard page budget.
        // Replaying that same episode never resets the budget.
        self.resync = ObserverResyncBudget::default();
    }

    pub fn apply_reconcile(
        &mut self,
        after: ObserverCursor,
        limit: usize,
        page: ObserverReconcilePage,
    ) -> Result<ObserverReconcileResult, String> {
        if !matches!(
            self.phase,
            ObserverConnectionPhase::Replaying
                | ObserverConnectionPhase::ResyncRequired
                | ObserverConnectionPhase::Connected
        ) {
            return Err("observer reconcile requires replay, Connected, or ResyncRequired".into());
        }
        let expected = if self.phase == ObserverConnectionPhase::Replaying {
            self.replay_cursor.unwrap_or(self.applied_cursor)
        } else {
            self.applied_cursor
        };
        if after != expected {
            return Err("observer reconcile must start at last applied cursor".into());
        }
        self.resync.begin_page()?;
        let result = reconcile(after, limit, page)?;
        self.applied_cursor = result.next_cursor;
        if self.phase == ObserverConnectionPhase::Replaying {
            self.replay_cursor = Some(result.next_cursor);
        }
        self.recovery_complete = result.cursor_is_complete();
        if self.phase == ObserverConnectionPhase::Replaying {
            if result.requires_resync {
                self.phase = ObserverConnectionPhase::ResyncRequired;
            }
            return Ok(result);
        }
        if result.requires_resync || result.has_more {
            self.phase = ObserverConnectionPhase::ResyncRequired;
        } else if result.cursor_is_complete() {
            self.phase = ObserverConnectionPhase::Connected;
        } else {
            self.phase = ObserverConnectionPhase::ResyncRequired;
        }
        Ok(result)
    }

    pub fn can_terminalize(&self) -> bool {
        self.phase == ObserverConnectionPhase::Connected
            && self.recovery_complete
            && self
                .observed_snapshot_cursor
                .is_none_or(|snapshot| snapshot == self.applied_cursor)
    }

    /// Restore only after the Gateway has verified the signed Last-Event-ID and
    /// bound it to this subscription/principal/surface. The opaque token is
    /// retained for diagnostics; it is never treated as an event position.
    pub fn restore_last_event_id(
        &mut self,
        token: &str,
        verified: ObserverCursor,
        revision: u64,
    ) -> Result<(), String> {
        if token.trim().is_empty() || revision == 0 {
            return Err("observer Last-Event-ID recovery requires token and revision".into());
        }
        if verified.subscription_revision != revision {
            return Err("observer Last-Event-ID revision mismatch".into());
        }
        self.applied_cursor = verified;
        self.resync = ObserverResyncBudget::default();
        self.phase = ObserverConnectionPhase::Subscribing;
        self.replay_cursor = None;
        self.observed_snapshot_cursor = None;
        self.last_event_id = Some(token.to_string());
        self.recovery_complete = false;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn session_event(sequence: u64) -> ObserverEventRef {
        ObserverEventRef {
            domain: ObserverEventDomain::Session,
            stream_id: "session:test".into(),
            sequence,
            commit_cursor: 0,
            transaction_index: 0,
            receipt_event_id: Some(format!("session-event-{sequence}")),
            fingerprint: None,
        }
    }

    fn runtime_event(sequence: u64, commit: u64, transaction: u32) -> ObserverEventRef {
        ObserverEventRef {
            domain: ObserverEventDomain::Runtime,
            stream_id: "session:test".into(),
            sequence,
            commit_cursor: commit,
            transaction_index: transaction,
            receipt_event_id: Some(format!("event-{sequence}")),
            fingerprint: None,
        }
    }

    fn revision_cursor() -> ObserverCursor {
        ObserverCursor {
            subscription_revision: 7,
            ..ObserverCursor::default()
        }
    }

    fn connected() -> ObserverConnection {
        let mut connection = ObserverConnection::default();
        connection.subscribe(7).unwrap();
        connection.begin_replay(revision_cursor()).unwrap();
        connection
            .apply_reconcile(
                connection.applied_cursor,
                1,
                ObserverReconcilePage::default(),
            )
            .unwrap();
        connection.connected(revision_cursor()).unwrap();
        connection
    }

    #[test]
    fn subscribe_replay_connected_barrier_prevents_notification_gap() {
        let mut connection = ObserverConnection::default();
        connection.subscribe(7).unwrap();
        assert!(connection.notification(&runtime_event(1, 1, 0)).is_err());
        connection.begin_replay(revision_cursor()).unwrap();
        assert!(connection.connected(revision_cursor()).is_err());
        connection
            .apply_reconcile(
                connection.applied_cursor,
                1,
                ObserverReconcilePage::default(),
            )
            .unwrap();
        assert!(connection.connected(revision_cursor()).is_ok());
        assert!(connection.notification(&runtime_event(1, 1, 0)).unwrap());
    }

    #[test]
    fn duplicate_and_out_of_order_notifications_are_idempotent() {
        let mut connection = connected();
        let first = runtime_event(1, 2, 1);
        let second = runtime_event(2, 2, 2);
        assert!(connection.notification(&first).unwrap());
        assert!(connection.notification(&second).unwrap());
        assert!(!connection.notification(&first).unwrap());
        assert!(!connection.notification(&second).unwrap());
        assert_eq!(connection.applied_cursor.runtime_position(), (2, 2));
        assert_eq!(connection.applied_cursor.subscription_revision, 7);
    }

    #[test]
    fn reconcile_repairs_lost_notification_and_deduplicates_replay() {
        let mut connection = connected();
        let event = runtime_event(1, 1, 0);
        let page = ObserverReconcilePage {
            events: vec![event.clone(), event],
            complete_through: ObserverCursor {
                runtime_commit_cursor: 1,
                ..ObserverCursor::default()
            },
            has_more: false,
            requires_resync: false,
        };
        let result = connection
            .apply_reconcile(connection.applied_cursor, 2, page)
            .unwrap();
        assert_eq!(result.duplicates_dropped, 1);
        assert!(result.cursor_is_complete());
        assert_eq!(connection.phase, ObserverConnectionPhase::Connected);
    }

    #[test]
    fn public_reconcile_session_sequence_gap_requires_resync_without_advancing() {
        let after = ObserverCursor {
            session_sequence: 1,
            subscription_revision: 7,
            ..ObserverCursor::default()
        };
        let page = ObserverReconcilePage {
            events: vec![session_event(5)],
            complete_through: ObserverCursor {
                session_sequence: 6,
                ..after
            },
            has_more: false,
            requires_resync: false,
        };
        let result = reconcile(after, 1, page).unwrap();
        assert!(result.requires_resync);
        assert!(!result.cursor_is_complete());
        assert_eq!(result.next_cursor, after);
        assert!(result.events.is_empty());
    }

    #[test]
    fn reconcile_gap_moves_connection_to_resync_required() {
        let mut connection = connected();
        let after = connection.applied_cursor;
        let page = ObserverReconcilePage {
            events: vec![session_event(5)],
            complete_through: ObserverCursor {
                session_sequence: 6,
                ..after
            },
            has_more: false,
            requires_resync: false,
        };
        let result = connection.apply_reconcile(after, 1, page).unwrap();
        assert!(result.requires_resync);
        assert_eq!(connection.phase, ObserverConnectionPhase::ResyncRequired);
        assert_eq!(connection.applied_cursor, after);
        assert!(!connection.can_terminalize());
    }

    #[test]
    fn public_reconcile_accepts_contiguous_out_of_order_session_events() {
        let after = ObserverCursor {
            session_sequence: 1,
            subscription_revision: 7,
            ..ObserverCursor::default()
        };
        let page = ObserverReconcilePage {
            events: vec![session_event(2), session_event(1)],
            complete_through: ObserverCursor {
                session_sequence: 3,
                ..after
            },
            has_more: false,
            requires_resync: false,
        };
        let result = reconcile(after, 2, page).unwrap();
        assert!(!result.requires_resync);
        assert!(result.cursor_is_complete());
        assert_eq!(result.next_cursor.session_sequence, 3);
        assert_eq!(result.events.len(), 2);
    }

    #[test]
    fn public_reconcile_runtime_transaction_gap_requires_resync() {
        let after = ObserverCursor {
            runtime_commit_cursor: 2,
            runtime_transaction_index: 1,
            subscription_revision: 7,
            ..ObserverCursor::default()
        };
        for event in [runtime_event(4, 2, 3), runtime_event(4, 3, 1)] {
            let page = ObserverReconcilePage {
                events: vec![event.clone()],
                complete_through: ObserverCursor {
                    runtime_commit_cursor: event.commit_cursor,
                    runtime_transaction_index: event.transaction_index,
                    ..after
                },
                has_more: false,
                requires_resync: false,
            };
            let result = reconcile(after, 1, page).unwrap();
            assert!(result.requires_resync);
            assert_eq!(result.next_cursor, after);
            assert!(result.events.is_empty());
        }
    }

    #[test]
    fn public_reconcile_runtime_allows_commit_jump_only_at_transaction_zero() {
        let after = ObserverCursor {
            runtime_commit_cursor: 2,
            runtime_transaction_index: 1,
            subscription_revision: 7,
            ..ObserverCursor::default()
        };
        let page = ObserverReconcilePage {
            events: vec![runtime_event(4, 4, 0)],
            complete_through: ObserverCursor {
                runtime_commit_cursor: 4,
                ..after
            },
            has_more: false,
            requires_resync: false,
        };
        let result = reconcile(after, 1, page).unwrap();
        assert!(!result.requires_resync);
        assert_eq!(result.next_cursor.runtime_position(), (4, 0));
    }

    #[test]
    fn public_reconcile_runtime_keeps_only_contiguous_prefix_before_gap() {
        let after = ObserverCursor {
            runtime_commit_cursor: 2,
            runtime_transaction_index: 1,
            subscription_revision: 7,
            ..ObserverCursor::default()
        };
        let page = ObserverReconcilePage {
            events: vec![
                runtime_event(5, 3, 2),
                runtime_event(4, 2, 2),
                runtime_event(3, 3, 0),
            ],
            complete_through: ObserverCursor {
                runtime_commit_cursor: 3,
                runtime_transaction_index: 2,
                ..after
            },
            has_more: false,
            requires_resync: false,
        };
        let result = reconcile(after, 3, page).unwrap();
        assert!(result.requires_resync);
        assert_eq!(result.next_cursor.runtime_position(), (3, 0));
        assert_eq!(result.events.len(), 2);
    }

    #[test]
    fn conflicting_duplicate_reconcile_identity_fails_closed() {
        let after = ObserverCursor {
            subscription_revision: 7,
            ..ObserverCursor::default()
        };
        let mut original = runtime_event(1, 1, 0);
        original.fingerprint = Some("original".into());
        let mut conflicting = original.clone();
        conflicting.fingerprint = Some("different".into());
        let page = ObserverReconcilePage {
            events: vec![original, conflicting],
            complete_through: ObserverCursor {
                runtime_commit_cursor: 1,
                ..ObserverCursor::default()
            },
            has_more: false,
            requires_resync: false,
        };
        assert!(reconcile(after, 2, page).is_err());
    }

    #[test]
    fn resync_is_bounded_and_resumes_from_last_applied_cursor() {
        let mut connection = connected();
        assert!(connection.notification(&runtime_event(1, 1, 0)).unwrap());
        let after = connection.applied_cursor;
        connection.require_resync();
        assert!(connection
            .apply_reconcile(
                ObserverCursor::default(),
                1,
                ObserverReconcilePage::default(),
            )
            .is_err());
        for _ in 0..MAX_RECONCILE_PAGES_PER_RESYNC {
            connection.begin_replay(after).unwrap();
            let page = ObserverReconcilePage {
                complete_through: after,
                has_more: true,
                ..ObserverReconcilePage::default()
            };
            assert!(connection.apply_reconcile(after, 1, page).is_ok());
        }
        assert!(connection
            .apply_reconcile(after, 1, ObserverReconcilePage::default())
            .is_err());
        assert_eq!(connection.applied_cursor, after);
    }

    #[test]
    fn stale_and_ahead_safety_snapshots_cannot_terminalize() {
        let mut connection = connected();
        assert!(connection.can_terminalize());
        assert!(connection.notification(&runtime_event(1, 2, 0)).unwrap());
        let stale = ObserverCursor {
            runtime_commit_cursor: 1,
            ..connection.applied_cursor
        };
        assert!(!connection.safety_snapshot(stale).unwrap());
        assert_eq!(connection.phase, ObserverConnectionPhase::ResyncRequired);
        assert!(!connection.can_terminalize());
        connection.begin_replay(connection.applied_cursor).unwrap();
        assert!(connection.connected(connection.applied_cursor).is_err());
        let mut connection = connected();
        assert!(connection.can_terminalize());
        let ahead = ObserverCursor {
            runtime_commit_cursor: 3,
            ..connection.applied_cursor
        };
        assert!(!connection.safety_snapshot(ahead).unwrap());
        assert!(!connection.can_terminalize());
        assert_eq!(connection.applied_cursor.runtime_commit_cursor, 0);
    }

    #[test]
    fn last_event_id_recovery_replays_from_verified_cursor() {
        let mut connection = ObserverConnection::default();
        let verified = ObserverCursor {
            session_sequence: 10,
            runtime_commit_cursor: 9,
            runtime_transaction_index: 2,
            subscription_revision: 7,
        };
        connection
            .restore_last_event_id("signed-opaque-token", verified, 7)
            .unwrap();
        assert_eq!(
            connection.last_event_id.as_deref(),
            Some("signed-opaque-token")
        );
        connection.begin_replay(verified).unwrap();
        connection
            .apply_reconcile(
                verified,
                1,
                ObserverReconcilePage {
                    complete_through: verified,
                    ..ObserverReconcilePage::default()
                },
            )
            .unwrap();
        assert!(connection.notification(&runtime_event(3, 9, 2)).is_err());
        connection.connected(verified).unwrap();
        assert!(connection.can_terminalize());
    }

    #[test]
    fn cursor_wire_shape_round_trips_and_rejects_partial_runtime_position() {
        let cursor = ObserverCursor {
            session_sequence: 4,
            runtime_commit_cursor: 9,
            runtime_transaction_index: 2,
            subscription_revision: 7,
        };
        let mut decoded =
            ObserverCursor::parse_timeline_cursor(&cursor.encode_timeline_cursor()).unwrap();
        decoded.subscription_revision = 7;
        assert_eq!(decoded, cursor);
        assert!(ObserverCursor::parse_timeline_cursor("v2:4:9:-").is_err());
        assert!(ObserverCursor::parse_timeline_cursor("v1:4:9:2").is_err());
    }

    #[test]
    fn notification_alone_does_not_prove_terminal_cursor_completeness() {
        let mut connection = connected();
        assert!(connection.can_terminalize());
        assert!(connection.notification(&runtime_event(1, 1, 0)).unwrap());
        assert!(!connection.can_terminalize());
    }

    #[test]
    fn stale_snapshot_after_reconcile_still_cannot_terminalize() {
        let mut connection = connected();
        let page = ObserverReconcilePage {
            events: vec![runtime_event(1, 1, 0)],
            complete_through: ObserverCursor {
                runtime_commit_cursor: 1,
                ..ObserverCursor::default()
            },
            has_more: false,
            requires_resync: false,
        };
        connection
            .apply_reconcile(connection.applied_cursor, 1, page)
            .unwrap();
        let stale = ObserverCursor {
            subscription_revision: 7,
            ..ObserverCursor::default()
        };
        assert!(!connection.safety_snapshot(stale).unwrap());
        assert!(!connection.can_terminalize());
    }
}
