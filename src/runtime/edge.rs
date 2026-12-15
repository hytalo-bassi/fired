//! Edge-trigger state.
//!
//! Edge state is scoped to `(Receiver, object)` so one object's transition
//! cannot suppress another object's action. The map is bounded and entries
//! expire so long-lived daemons cannot accumulate per-object history.

use std::collections::BTreeMap;
use std::time::{Duration, Instant};

use crate::event::{EventKind, ObjectId};

use super::filter::FilterResult;

/// Maximum tracked objects per Receiver by default.
pub const DEFAULT_EDGE_ENTRIES: usize = 64;
/// Maximum lifetime of an idle edge entry.
pub const DEFAULT_EDGE_TTL: Duration = Duration::from_secs(300);

/// One object's last known condition result.
#[derive(Debug, Clone, Copy)]
struct EdgeEntry {
    last: Option<bool>,
    seen: bool,
    updated_at: Instant,
}

/// Bounded per-object edge history.
#[derive(Debug)]
pub struct EdgeTracker {
    entries: BTreeMap<Option<ObjectId>, EdgeEntry>,
    max_entries: usize,
    ttl: Duration,
    rejected: u64,
}

impl EdgeTracker {
    /// Create a tracker with an explicit bound.
    #[must_use]
    pub fn new(max_entries: usize, ttl: Duration) -> Self {
        Self {
            entries: BTreeMap::new(),
            max_entries,
            ttl,
            rejected: 0,
        }
    }

    /// Return the number of tracked objects.
    #[must_use]
    pub fn len(&self) -> usize {
        self.entries.len()
    }

    /// Return whether no object is tracked.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    /// Return the number of rejected entries caused by the bound.
    #[must_use]
    pub fn rejected(&self) -> u64 {
        self.rejected
    }

    /// Evaluate a trigger transition and update the stored result.
    ///
    /// `startup` permits `include_initial` on the first snapshot. A Receiver
    /// that appears during reload has no entry and therefore establishes a
    /// baseline without firing, regardless of `include_initial`.
    #[allow(clippy::too_many_arguments)]
    pub fn evaluate(
        &mut self,
        object: Option<&ObjectId>,
        current: FilterResult,
        kind: EventKind,
        include_initial: bool,
        include_resync: bool,
        startup: bool,
        target: bool,
        now: Instant,
    ) -> bool {
        self.expire(now);
        let key = object.cloned();
        let current_value = current.as_known();
        let Some(entry) = self.entries.get_mut(&key) else {
            if self.entries.len() >= self.max_entries {
                self.rejected = self.rejected.saturating_add(1);
                return false;
            }
            let fire = target
                && startup
                && kind == EventKind::Snapshot
                && include_initial
                && current_value == Some(true);
            self.entries.insert(
                key,
                EdgeEntry {
                    last: current_value,
                    seen: true,
                    updated_at: now,
                },
            );
            return fire;
        };
        let previous = entry.last;
        let fire = match current_value {
            None => false,
            Some(value) if value == target => match previous {
                Some(previous) => previous != target,
                None => {
                    if !entry.seen || !target {
                        false
                    } else {
                        match kind {
                            EventKind::Snapshot => startup && include_initial,
                            EventKind::Resync => include_resync,
                            _ => false,
                        }
                    }
                }
            },
            Some(_) => false,
        };
        if let Some(value) = current_value {
            entry.last = Some(value);
        }
        entry.seen = true;
        entry.updated_at = now;
        fire
    }

    /// Cancel all edge history so the next Event establishes a baseline.
    pub fn reset(&mut self) {
        self.entries.clear();
    }

    /// Remove entries that have been idle beyond their lifetime.
    pub fn expire(&mut self, now: Instant) {
        self.entries
            .retain(|_, entry| now.saturating_duration_since(entry.updated_at) <= self.ttl);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn object() -> ObjectId {
        ObjectId::new("/d").expect("object")
    }

    fn evaluate(
        tracker: &mut EdgeTracker,
        object: Option<&ObjectId>,
        current: FilterResult,
        kind: EventKind,
        startup: bool,
        target: bool,
        now: Instant,
    ) -> bool {
        tracker.evaluate(object, current, kind, true, true, startup, target, now)
    }

    #[test]
    fn transitions_fire_only_on_edges() {
        let mut tracker = EdgeTracker::new(4, DEFAULT_EDGE_TTL);
        let now = Instant::now();
        assert!(!evaluate(
            &mut tracker,
            Some(&object()),
            FilterResult::NoMatch,
            EventKind::Change,
            false,
            true,
            now
        ));
        assert!(evaluate(
            &mut tracker,
            Some(&object()),
            FilterResult::Match,
            EventKind::Change,
            false,
            true,
            now
        ));
        assert!(!evaluate(
            &mut tracker,
            Some(&object()),
            FilterResult::Match,
            EventKind::Change,
            false,
            true,
            now
        ));
        assert!(!evaluate(
            &mut tracker,
            Some(&object()),
            FilterResult::NoMatch,
            EventKind::Change,
            false,
            true,
            now
        ));
        assert!(evaluate(
            &mut tracker,
            Some(&object()),
            FilterResult::Match,
            EventKind::Change,
            false,
            true,
            now
        ));
        assert_eq!(tracker.len(), 1);
    }

    #[test]
    fn becomes_false_fires_on_true_to_false() {
        let mut tracker = EdgeTracker::new(4, DEFAULT_EDGE_TTL);
        let now = Instant::now();
        assert!(!evaluate(
            &mut tracker,
            Some(&object()),
            FilterResult::NoMatch,
            EventKind::Change,
            false,
            false,
            now
        ));
        assert!(!evaluate(
            &mut tracker,
            Some(&object()),
            FilterResult::Match,
            EventKind::Change,
            false,
            false,
            now
        ));
        assert!(evaluate(
            &mut tracker,
            Some(&object()),
            FilterResult::NoMatch,
            EventKind::Change,
            false,
            false,
            now
        ));
    }

    #[test]
    fn unknown_previous_never_fires_an_edge_except_on_policy_snapshots() {
        let now = Instant::now();
        let mut tracker = EdgeTracker::new(4, DEFAULT_EDGE_TTL);
        assert!(!evaluate(
            &mut tracker,
            Some(&object()),
            FilterResult::Unknown,
            EventKind::Change,
            true,
            true,
            now
        ));
        assert!(evaluate(
            &mut tracker,
            Some(&object()),
            FilterResult::Match,
            EventKind::Snapshot,
            true,
            true,
            now
        ));

        let mut tracker = EdgeTracker::new(4, DEFAULT_EDGE_TTL);
        assert!(!evaluate(
            &mut tracker,
            Some(&object()),
            FilterResult::Unknown,
            EventKind::Change,
            true,
            true,
            now
        ));
        assert!(!evaluate(
            &mut tracker,
            Some(&object()),
            FilterResult::Match,
            EventKind::Change,
            true,
            true,
            now
        ));
    }

    #[test]
    fn startup_initial_and_resync_policies_are_respected() {
        let now = Instant::now();
        let mut tracker = EdgeTracker::new(4, DEFAULT_EDGE_TTL);
        assert!(tracker.evaluate(
            Some(&object()),
            FilterResult::Match,
            EventKind::Snapshot,
            true,
            false,
            true,
            true,
            now
        ));
        let mut tracker = EdgeTracker::new(4, DEFAULT_EDGE_TTL);
        assert!(!tracker.evaluate(
            Some(&object()),
            FilterResult::Match,
            EventKind::Snapshot,
            false,
            false,
            true,
            true,
            now
        ));

        let mut tracker = EdgeTracker::new(4, DEFAULT_EDGE_TTL);
        assert!(!evaluate(
            &mut tracker,
            Some(&object()),
            FilterResult::NoMatch,
            EventKind::Change,
            true,
            true,
            now
        ));
        assert!(tracker.evaluate(
            Some(&object()),
            FilterResult::Match,
            EventKind::Resync,
            false,
            true,
            true,
            true,
            now
        ));
    }

    #[test]
    fn reload_baseline_does_not_fire() {
        let mut tracker = EdgeTracker::new(4, DEFAULT_EDGE_TTL);
        let now = Instant::now();
        assert!(!evaluate(
            &mut tracker,
            Some(&object()),
            FilterResult::Match,
            EventKind::Snapshot,
            false,
            true,
            now
        ));
        assert!(!evaluate(
            &mut tracker,
            Some(&object()),
            FilterResult::Match,
            EventKind::Change,
            false,
            true,
            now
        ));
    }

    #[test]
    fn entries_are_bounded_and_expire() {
        let mut tracker = EdgeTracker::new(1, Duration::from_millis(1));
        let now = Instant::now();
        tracker.evaluate(
            Some(&ObjectId::new("/a").expect("a")),
            FilterResult::NoMatch,
            EventKind::Change,
            false,
            false,
            false,
            true,
            now,
        );
        let later = now + Duration::from_millis(2);
        assert!(!evaluate(
            &mut tracker,
            Some(&ObjectId::new("/b").expect("b")),
            FilterResult::Match,
            EventKind::Change,
            false,
            true,
            later
        ));
        assert_eq!(tracker.len(), 1, "the expired entry is reclaimed");
        assert!(tracker
            .entries
            .contains_key(&Some(ObjectId::new("/b").expect("b"))));
        let much_later = later + Duration::from_millis(2);
        assert!(!evaluate(
            &mut tracker,
            None,
            FilterResult::NoMatch,
            EventKind::Change,
            false,
            true,
            much_later
        ));
        tracker.reset();
        assert!(tracker.is_empty());
    }

    #[test]
    fn bound_rejections_are_counted() {
        let mut tracker = EdgeTracker::new(1, DEFAULT_EDGE_TTL);
        let now = Instant::now();
        tracker.evaluate(
            Some(&ObjectId::new("/a").expect("a")),
            FilterResult::NoMatch,
            EventKind::Change,
            false,
            false,
            false,
            true,
            now,
        );
        assert!(!evaluate(
            &mut tracker,
            Some(&ObjectId::new("/b").expect("b")),
            FilterResult::Match,
            EventKind::Change,
            false,
            true,
            now
        ));
        assert_eq!(tracker.rejected(), 1);
        assert_eq!(tracker.len(), 1);
    }

    #[test]
    fn unknown_transitions_and_target_mismatches_do_not_fire() {
        let now = Instant::now();
        let mut tracker = EdgeTracker::new(4, DEFAULT_EDGE_TTL);
        // Establish a baseline, then lose the value entirely.
        assert!(!evaluate(
            &mut tracker,
            Some(&object()),
            FilterResult::Match,
            EventKind::Change,
            false,
            true,
            now
        ));
        assert!(!evaluate(
            &mut tracker,
            Some(&object()),
            FilterResult::Unknown,
            EventKind::Change,
            false,
            true,
            now
        ));
        // A becomes-false trigger never fires from an unknown baseline.
        let mut tracker = EdgeTracker::new(4, DEFAULT_EDGE_TTL);
        assert!(!evaluate(
            &mut tracker,
            Some(&object()),
            FilterResult::Unknown,
            EventKind::Change,
            false,
            false,
            now
        ));
        assert!(!evaluate(
            &mut tracker,
            Some(&object()),
            FilterResult::Match,
            EventKind::Change,
            false,
            false,
            now
        ));
        // A resync can fire from an unknown baseline when permitted.
        let mut tracker = EdgeTracker::new(4, DEFAULT_EDGE_TTL);
        assert!(!evaluate(
            &mut tracker,
            Some(&object()),
            FilterResult::Unknown,
            EventKind::Change,
            false,
            true,
            now
        ));
        assert!(evaluate(
            &mut tracker,
            Some(&object()),
            FilterResult::Match,
            EventKind::Resync,
            false,
            true,
            now
        ));
    }
}
