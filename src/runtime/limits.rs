//! Bounded rate limiting, cooldown, and debounce bookkeeping.

use std::collections::{BTreeMap, VecDeque};
use std::time::{Duration, Instant};

use crate::config::{CooldownPolicy, CooldownScope, RateLimitPolicy};
use crate::event::ObjectId;

use crate::execution::action::PreparedAction;

/// Maximum pending debounce entries per Receiver.
pub const MAX_DEBOUNCE_ENTRIES: usize = 32;

/// Sliding-window rate limiter keyed by Receiver.
#[derive(Debug)]
pub struct RateLimiter {
    policy: RateLimitPolicy,
    actions: VecDeque<Instant>,
    suppressed: u64,
}

impl RateLimiter {
    /// Construct a limiter.
    #[must_use]
    pub fn new(policy: RateLimitPolicy) -> Self {
        Self {
            policy,
            actions: VecDeque::new(),
            suppressed: 0,
        }
    }

    /// Replace the configured policy without losing recent history.
    pub fn set_policy(&mut self, policy: RateLimitPolicy) {
        self.policy = policy;
        self.prune(Instant::now());
    }

    /// Return the active policy.
    #[must_use]
    pub fn policy(&self) -> RateLimitPolicy {
        self.policy
    }

    /// Return whether an action may be submitted at `now`.
    pub fn allow(&mut self, now: Instant) -> bool {
        self.prune(now);
        let Some(max_actions) = self.policy.max_actions else {
            return true;
        };
        if self.actions.len() < max_actions {
            self.actions.push_back(now);
            true
        } else {
            self.suppressed = self.suppressed.saturating_add(1);
            false
        }
    }

    /// Return the number of suppressed submissions.
    #[must_use]
    pub fn suppressed(&self) -> u64 {
        self.suppressed
    }

    /// Remove entries outside the configured window.
    pub fn prune(&mut self, now: Instant) {
        let window = Duration::from_millis(self.policy.window_ms);
        while self
            .actions
            .front()
            .is_some_and(|at| now.saturating_duration_since(*at) >= window)
        {
            self.actions.pop_front();
        }
    }
}

/// Cooldown state: one timestamp per Receiver or a bounded object map.
#[derive(Debug)]
pub enum CooldownTracker {
    /// Cooldown disabled.
    Disabled,
    /// One timestamp for the whole Receiver.
    Receiver {
        /// Last action time.
        last: Option<Instant>,
        /// Cooldown duration.
        duration: Duration,
        /// Total suppressions.
        suppressed: u64,
    },
    /// Per-object timestamps with TTL and a hard bound.
    Objects {
        /// Object timestamps.
        entries: BTreeMap<ObjectId, Instant>,
        /// Cooldown duration.
        duration: Duration,
        /// Hard entry bound.
        max_entries: usize,
        /// Idle entry lifetime.
        entry_ttl: Duration,
        /// Total suppressions.
        suppressed: u64,
        /// Entries rejected because the map was full.
        rejected: u64,
    },
}

impl CooldownTracker {
    /// Construct cooldown state for a policy.
    #[must_use]
    pub fn new(policy: Option<CooldownPolicy>) -> Self {
        match policy {
            None => Self::Disabled,
            Some(policy) => {
                let duration = Duration::from_millis(policy.duration_ms);
                match policy.scope {
                    CooldownScope::Receiver => Self::Receiver {
                        last: None,
                        duration,
                        suppressed: 0,
                    },
                    CooldownScope::Object => Self::Objects {
                        entries: BTreeMap::new(),
                        duration,
                        max_entries: policy.max_entries,
                        entry_ttl: Duration::from_millis(policy.entry_ttl_ms),
                        suppressed: 0,
                        rejected: 0,
                    },
                }
            }
        }
    }

    /// Return whether an action may be submitted, and record it when allowed.
    pub fn allow(&mut self, object: Option<&ObjectId>, now: Instant) -> bool {
        match self {
            Self::Disabled => true,
            Self::Receiver {
                last,
                duration,
                suppressed,
            } => {
                if last.is_some_and(|at| now.saturating_duration_since(at) < *duration) {
                    *suppressed = suppressed.saturating_add(1);
                    return false;
                }
                *last = Some(now);
                true
            }
            Self::Objects {
                entries,
                duration,
                max_entries,
                entry_ttl,
                suppressed,
                rejected,
            } => {
                entries.retain(|_, at| now.saturating_duration_since(*at) <= *entry_ttl);
                let Some(object) = object else {
                    return true;
                };
                if let Some(at) = entries.get(object) {
                    if now.saturating_duration_since(*at) < *duration {
                        *suppressed = suppressed.saturating_add(1);
                        return false;
                    }
                    entries.insert(object.clone(), now);
                    return true;
                }
                if entries.len() >= *max_entries {
                    *rejected = rejected.saturating_add(1);
                    return false;
                }
                entries.insert(object.clone(), now);
                true
            }
        }
    }

    /// Return the configured cooldown policy.
    #[must_use]
    pub fn policy(&self) -> Option<CooldownPolicy> {
        match self {
            Self::Disabled => None,
            Self::Receiver { duration, .. } => Some(CooldownPolicy {
                duration_ms: u64::try_from(duration.as_millis()).unwrap_or(u64::MAX),
                scope: CooldownScope::Receiver,
                max_entries: 1,
                entry_ttl_ms: u64::try_from(duration.as_millis()).unwrap_or(u64::MAX),
            }),
            Self::Objects {
                duration,
                max_entries,
                entry_ttl,
                ..
            } => Some(CooldownPolicy {
                duration_ms: u64::try_from(duration.as_millis()).unwrap_or(u64::MAX),
                scope: CooldownScope::Object,
                max_entries: *max_entries,
                entry_ttl_ms: u64::try_from(entry_ttl.as_millis()).unwrap_or(u64::MAX),
            }),
        }
    }

    /// Apply a new policy while preserving compatible timestamps and counters.
    pub fn reconfigure(&mut self, policy: Option<CooldownPolicy>) {
        match (self.policy(), policy) {
            (None, None) => {}
            (
                Some(CooldownPolicy {
                    scope: CooldownScope::Receiver,
                    ..
                }),
                Some(CooldownPolicy {
                    duration_ms,
                    scope: CooldownScope::Receiver,
                    ..
                }),
            ) => {
                if let Self::Receiver { duration, .. } = self {
                    *duration = Duration::from_millis(duration_ms);
                }
            }
            (
                Some(CooldownPolicy {
                    scope: CooldownScope::Object,
                    ..
                }),
                Some(CooldownPolicy {
                    duration_ms,
                    scope: CooldownScope::Object,
                    max_entries,
                    entry_ttl_ms,
                }),
            ) => {
                if let Self::Objects {
                    entries,
                    duration,
                    max_entries: current_max,
                    entry_ttl,
                    ..
                } = self
                {
                    *duration = Duration::from_millis(duration_ms);
                    *current_max = max_entries;
                    *entry_ttl = Duration::from_millis(entry_ttl_ms);
                    while entries.len() > max_entries {
                        if let Some(key) = entries.keys().next().cloned() {
                            entries.remove(&key);
                        }
                    }
                }
            }
            (_, policy) => *self = Self::new(policy),
        }
    }

    /// Return the number of suppressed actions.
    #[must_use]
    pub fn suppressed(&self) -> u64 {
        match self {
            Self::Disabled => 0,
            Self::Receiver { suppressed, .. } | Self::Objects { suppressed, .. } => *suppressed,
        }
    }

    /// Return the number of rejected object entries.
    #[must_use]
    pub fn rejected(&self) -> u64 {
        match self {
            Self::Objects { rejected, .. } => *rejected,
            Self::Disabled | Self::Receiver { .. } => 0,
        }
    }
}

/// One pending debounced action.
#[derive(Debug, Clone)]
pub struct PendingAction {
    /// Latest rendered action.
    pub action: PreparedAction,
    /// First matching Event time.
    pub first_at: Instant,
    /// Latest matching Event time.
    pub last_at: Instant,
    /// Earliest deadline after applying `max_wait_ms`.
    pub deadline: Instant,
}

/// Per-object debounce queue.
#[derive(Debug)]
pub struct DebounceQueue {
    entries: BTreeMap<Option<ObjectId>, PendingAction>,
    window: Duration,
    max_wait: Option<Duration>,
    suppressed: u64,
}

impl DebounceQueue {
    /// Construct a queue from a window and optional maximum wait.
    #[must_use]
    pub fn new(window_ms: u64, max_wait_ms: Option<u64>) -> Self {
        Self {
            entries: BTreeMap::new(),
            window: Duration::from_millis(window_ms),
            max_wait: max_wait_ms.map(Duration::from_millis),
            suppressed: 0,
        }
    }

    /// Add or replace a pending action for an object.
    pub fn push(&mut self, object: Option<&ObjectId>, action: PreparedAction, now: Instant) {
        let key = object.cloned();
        if let Some(entry) = self.entries.get_mut(&key) {
            let first_at = entry.first_at;
            entry.action = action;
            entry.last_at = now;
            entry.deadline = deadline_for(first_at, now, self.window, self.max_wait);
            return;
        }
        if self.entries.len() >= MAX_DEBOUNCE_ENTRIES {
            self.suppressed = self.suppressed.saturating_add(1);
            return;
        }
        let deadline = deadline_for(now, now, self.window, self.max_wait);
        self.entries.insert(
            key,
            PendingAction {
                action,
                first_at: now,
                last_at: now,
                deadline,
            },
        );
    }

    /// Cancel a pending action for an object.
    pub fn cancel(&mut self, object: Option<&ObjectId>) -> bool {
        let key = object.cloned();
        self.entries.remove(&key).is_some()
    }

    /// Remove and return every action whose deadline is reached.
    pub fn expire(&mut self, now: Instant) -> Vec<(Option<ObjectId>, PreparedAction)> {
        let mut ready = Vec::new();
        let keys: Vec<Option<ObjectId>> = self
            .entries
            .iter()
            .filter(|(_, entry)| now >= entry.deadline)
            .map(|(key, _)| key.clone())
            .collect();
        for key in keys {
            if let Some(entry) = self.entries.remove(&key) {
                ready.push((key, entry.action));
            }
        }
        ready
    }

    /// Return the earliest pending deadline.
    #[must_use]
    pub fn next_deadline(&self) -> Option<Instant> {
        self.entries.values().map(|entry| entry.deadline).min()
    }

    /// Return the number of pending actions.
    #[must_use]
    pub fn len(&self) -> usize {
        self.entries.len()
    }

    /// Return whether no action is pending.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    /// Return the number of actions rejected by the entry bound.
    #[must_use]
    pub fn suppressed(&self) -> u64 {
        self.suppressed
    }
}

fn deadline_for(
    first_at: Instant,
    last_at: Instant,
    window: Duration,
    max_wait: Option<Duration>,
) -> Instant {
    let quiet = last_at + window;
    match max_wait {
        Some(max_wait) => quiet.min(first_at + max_wait),
        None => quiet,
    }
}

#[cfg(test)]
mod tests {
    use std::path::PathBuf;

    use crate::config::RunMode;

    use super::*;

    fn action(receiver: &str, argument: &str) -> PreparedAction {
        PreparedAction::new(
            receiver.to_string(),
            PathBuf::from("/bin/true"),
            vec![argument.to_string()],
            BTreeMap::new(),
            RunMode::Waiting,
            1000,
        )
    }

    #[test]
    fn rate_limit_slides_and_counts() {
        let mut limiter = RateLimiter::new(RateLimitPolicy {
            max_actions: Some(2),
            window_ms: 1000,
        });
        let now = Instant::now();
        assert!(limiter.allow(now));
        assert!(limiter.allow(now));
        assert!(!limiter.allow(now));
        assert_eq!(limiter.suppressed(), 1);
        assert!(limiter.allow(now + Duration::from_millis(1000)));
        limiter.set_policy(RateLimitPolicy::disabled());
        assert!(limiter.allow(now));
        let mut disabled = RateLimiter::new(RateLimitPolicy::disabled());
        assert!(disabled.allow(now));
    }

    #[test]
    fn receiver_cooldown_suppresses_until_duration() {
        let now = Instant::now();
        let mut cooldown = CooldownTracker::new(Some(CooldownPolicy {
            duration_ms: 100,
            scope: CooldownScope::Receiver,
            max_entries: 4,
            entry_ttl_ms: 1000,
        }));
        assert!(cooldown.allow(None, now));
        assert!(!cooldown.allow(None, now + Duration::from_millis(50)));
        assert_eq!(cooldown.suppressed(), 1);
        assert!(cooldown.allow(None, now + Duration::from_millis(100)));
        assert_eq!(cooldown.rejected(), 0);
    }

    #[test]
    fn object_cooldown_is_bounded_and_expires() {
        let now = Instant::now();
        let object = ObjectId::new("/a").expect("object");
        let other = ObjectId::new("/b").expect("object");
        let mut cooldown = CooldownTracker::new(Some(CooldownPolicy {
            duration_ms: 100,
            scope: CooldownScope::Object,
            max_entries: 1,
            entry_ttl_ms: 1000,
        }));
        assert!(cooldown.allow(Some(&object), now));
        assert!(!cooldown.allow(Some(&object), now + Duration::from_millis(50)));
        assert!(!cooldown.allow(Some(&other), now));
        assert_eq!(cooldown.rejected(), 1);
        assert!(cooldown.allow(None, now));
        assert!(cooldown.allow(Some(&other), now + Duration::from_millis(1001)));
        assert_eq!(
            cooldown.suppressed(),
            1,
            "only actual cooldown suppressions are counted"
        );
    }

    #[test]
    fn disabled_cooldown_always_allows() {
        let mut cooldown = CooldownTracker::new(None);
        assert!(cooldown.allow(None, Instant::now()));
        assert_eq!(cooldown.suppressed(), 0);
        assert_eq!(cooldown.rejected(), 0);
    }

    #[test]
    fn debounce_replaces_pending_and_expires() {
        let now = Instant::now();
        let object = ObjectId::new("/a").expect("object");
        let mut queue = DebounceQueue::new(100, Some(250));
        queue.push(Some(&object), action("r", "first"), now);
        assert_eq!(queue.len(), 1);
        assert_eq!(
            queue.next_deadline(),
            Some(now + Duration::from_millis(100))
        );
        queue.push(
            Some(&object),
            action("r", "second"),
            now + Duration::from_millis(50),
        );
        assert!(queue.expire(now + Duration::from_millis(100)).is_empty());
        let ready = queue.expire(now + Duration::from_millis(150));
        assert_eq!(ready.len(), 1);
        assert_eq!(ready[0].1.arguments, vec!["second".to_string()]);
        assert!(queue.is_empty());
    }

    #[test]
    fn debounce_max_wait_bounds_postponement() {
        let now = Instant::now();
        let mut queue = DebounceQueue::new(100, Some(150));
        queue.push(None, action("r", "a"), now);
        queue.push(None, action("r", "b"), now + Duration::from_millis(100));
        assert_eq!(
            queue.next_deadline(),
            Some(now + Duration::from_millis(150))
        );
        assert_eq!(queue.expire(now + Duration::from_millis(150)).len(), 1);
    }

    #[test]
    fn debounce_cancel_bound_and_no_wait_are_supported() {
        let now = Instant::now();
        let object = ObjectId::new("/a").expect("object");
        let mut queue = DebounceQueue::new(10, None);
        queue.push(Some(&object), action("r", "a"), now);
        assert!(queue.cancel(Some(&object)));
        assert!(!queue.cancel(Some(&object)));
        for index in 0..MAX_DEBOUNCE_ENTRIES {
            queue.push(
                Some(&ObjectId::new(format!("/{index}")).expect("object")),
                action("r", "x"),
                now,
            );
        }
        queue.push(
            Some(&ObjectId::new("/extra").expect("object")),
            action("r", "x"),
            now,
        );
        assert_eq!(queue.len(), MAX_DEBOUNCE_ENTRIES);
        assert_eq!(queue.suppressed(), 1);
        assert_eq!(queue.next_deadline(), Some(now + Duration::from_millis(10)));
    }

    #[test]
    fn cooldown_reconfigure_preserves_and_resizes_state() {
        let now = Instant::now();
        let receiver = CooldownPolicy {
            duration_ms: 100,
            scope: CooldownScope::Receiver,
            max_entries: 1,
            entry_ttl_ms: 100,
        };
        let mut tracker = CooldownTracker::new(Some(receiver));
        assert_eq!(tracker.policy(), Some(receiver));
        tracker.reconfigure(Some(CooldownPolicy {
            duration_ms: 500,
            ..receiver
        }));
        assert_eq!(tracker.policy().map(|policy| policy.duration_ms), Some(500));

        let objects = CooldownPolicy {
            duration_ms: 100,
            scope: CooldownScope::Object,
            max_entries: 3,
            entry_ttl_ms: 1000,
        };
        let mut tracker = CooldownTracker::new(Some(objects));
        assert_eq!(tracker.policy(), Some(objects));
        for index in 0..3 {
            assert!(tracker.allow(
                Some(&ObjectId::new(format!("/{index}")).expect("object")),
                now
            ));
        }
        tracker.reconfigure(Some(CooldownPolicy {
            duration_ms: 50,
            scope: CooldownScope::Object,
            max_entries: 2,
            entry_ttl_ms: 2000,
        }));
        let policy = tracker.policy().expect("object policy");
        assert_eq!(policy.max_entries, 2);
        assert_eq!(policy.duration_ms, 50);
        // Growing the bound leaves room for another object.
        tracker.reconfigure(Some(CooldownPolicy {
            duration_ms: 50,
            scope: CooldownScope::Object,
            max_entries: 3,
            entry_ttl_ms: 2000,
        }));
        assert!(tracker.allow(Some(&ObjectId::new("/new").expect("object")), now));
        // Shrinking to one entry is observable through the next rejection.
        tracker.reconfigure(Some(CooldownPolicy {
            duration_ms: 50,
            scope: CooldownScope::Object,
            max_entries: 1,
            entry_ttl_ms: 2000,
        }));
        assert_eq!(tracker.policy().expect("object policy").max_entries, 1);
        assert!(!tracker.allow(Some(&ObjectId::new("/full").expect("object")), now));

        let object = ObjectId::new("/a").expect("object");
        let mut tracker = CooldownTracker::new(Some(CooldownPolicy {
            duration_ms: 100,
            scope: CooldownScope::Object,
            max_entries: 2,
            entry_ttl_ms: 1000,
        }));
        assert!(tracker.allow(Some(&object), now));
        assert!(tracker.allow(Some(&object), now + Duration::from_millis(100)));

        tracker.reconfigure(None);
        assert_eq!(tracker.policy(), None);
        assert!(tracker.allow(Some(&object), now));
        tracker.reconfigure(Some(CooldownPolicy {
            duration_ms: 100,
            scope: CooldownScope::Receiver,
            max_entries: 1,
            entry_ttl_ms: 100,
        }));
        assert_eq!(
            tracker.policy().map(|policy| policy.scope),
            Some(CooldownScope::Receiver)
        );
    }
}
