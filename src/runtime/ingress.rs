//! Bounded Event ingress shared by Beacon adapters and the runtime.
//!
//! Every source has an independent item count and byte budget. Adapters never
//! wait for Receiver execution: once a bound is reached the newest Event is
//! rejected and counted.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use tokio::sync::mpsc;

use crate::config::IngressSettings;
use crate::event::{EventEnvelope, ObjectId, SourceId};

/// A non-Event source notification.
#[derive(Debug)]
pub enum SourceNotice {
    /// A validated Event.
    Event(EventEnvelope),
    /// The source lost its connection or owner; retained values are stale.
    Stale {
        /// Source that became unavailable.
        source: SourceId,
        /// Generation of the adapter instance.
        generation: u64,
    },
    /// A snapshot or resynchronization completed.
    Synchronized {
        /// Source that completed synchronization.
        source: SourceId,
        /// Generation of the adapter instance.
        generation: u64,
        /// Objects observed in the completed snapshot.
        observed: BTreeSet<ObjectId>,
    },
}

/// Visible ingress counters.
#[derive(Debug, Default)]
pub struct IngressCounters {
    accepted: AtomicU64,
    dropped_count: AtomicU64,
    dropped_bytes: AtomicU64,
    notice_drops: AtomicU64,
}

/// Snapshot of ingress counters.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct IngressSnapshot {
    /// Events accepted into the ingress channel.
    pub accepted: u64,
    /// Events rejected by a per-source count bound.
    pub dropped_count: u64,
    /// Events rejected by a per-source byte bound.
    pub dropped_bytes: u64,
    /// Non-Event notices lost because the runtime was unavailable.
    pub notice_drops: u64,
}

impl IngressCounters {
    fn snapshot(&self) -> IngressSnapshot {
        IngressSnapshot {
            accepted: self.accepted.load(Ordering::Relaxed),
            dropped_count: self.dropped_count.load(Ordering::Relaxed),
            dropped_bytes: self.dropped_bytes.load(Ordering::Relaxed),
            notice_drops: self.notice_drops.load(Ordering::Relaxed),
        }
    }
}

#[derive(Debug, Default)]
struct Usage {
    events: usize,
    bytes: usize,
}

#[derive(Debug)]
struct Inner {
    limits: IngressSettings,
    usage: Mutex<BTreeMap<SourceId, Usage>>,
    counters: IngressCounters,
}

/// Cloneable adapter handle for submitting Events.
#[derive(Clone, Debug)]
pub struct IngressHandle {
    inner: Arc<Inner>,
    sender: mpsc::Sender<SourceNotice>,
}

/// Runtime half of the ingress, owning the receiver and accounting state.
#[derive(Debug)]
pub struct Ingress {
    receiver: mpsc::Receiver<SourceNotice>,
    inner: Arc<Inner>,
}

impl Ingress {
    /// Create a bounded ingress channel.
    ///
    /// `capacity` bounds the total number of buffered Events across all
    /// sources in addition to the per-source limits.
    #[must_use]
    pub fn new(limits: IngressSettings, capacity: usize) -> (Self, IngressHandle) {
        let (sender, receiver) = mpsc::channel(capacity.max(1));
        let handle = IngressHandle {
            inner: Arc::new(Inner {
                limits,
                usage: Mutex::new(BTreeMap::new()),
                counters: IngressCounters::default(),
            }),
            sender: sender.clone(),
        };
        (
            Self {
                receiver,
                inner: Arc::clone(&handle.inner),
            },
            handle,
        )
    }

    /// Receive the next source notification.
    pub async fn recv(&mut self) -> Option<SourceNotice> {
        self.receiver.recv().await
    }

    /// Release per-source accounting for a consumed Event.
    pub fn release(&self, source: &SourceId, bytes: usize) {
        if let Ok(mut usage) = self.inner.usage.lock() {
            if let Some(current) = usage.get_mut(source) {
                current.events = current.events.saturating_sub(1);
                current.bytes = current.bytes.saturating_sub(bytes);
                if current.events == 0 && current.bytes == 0 {
                    usage.remove(source);
                }
            }
        }
    }

    /// Return a snapshot of ingress counters.
    #[must_use]
    pub fn counters(&self) -> IngressSnapshot {
        self.inner.counters.snapshot()
    }

    /// Return the number of buffered Events across all sources.
    #[must_use]
    pub fn buffered(&self) -> usize {
        self.inner
            .usage
            .lock()
            .map_or(0, |usage| usage.values().map(|entry| entry.events).sum())
    }
}

impl IngressHandle {
    /// Try to submit an Event without waiting.
    ///
    /// Returns `false` when a per-source count or byte bound, or the shared
    /// channel capacity, rejected the Event.
    pub fn try_event(&self, envelope: EventEnvelope) -> bool {
        let source = envelope.event.source.clone();
        let bytes = envelope.bytes;
        let Ok(mut usage) = self.inner.usage.lock() else {
            self.inner
                .counters
                .dropped_count
                .fetch_add(1, Ordering::Relaxed);
            return false;
        };
        let current = usage.entry(source.clone()).or_default();
        if current.events >= self.inner.limits.max_events_per_beacon {
            self.inner
                .counters
                .dropped_count
                .fetch_add(1, Ordering::Relaxed);
            return false;
        }
        if current
            .bytes
            .saturating_add(bytes)
            .gt(&self.inner.limits.max_bytes_per_beacon)
        {
            self.inner
                .counters
                .dropped_bytes
                .fetch_add(1, Ordering::Relaxed);
            return false;
        }
        match self.sender.try_send(SourceNotice::Event(envelope)) {
            Ok(()) => {
                current.events += 1;
                current.bytes += bytes;
                self.inner.counters.accepted.fetch_add(1, Ordering::Relaxed);
                true
            }
            Err(mpsc::error::TrySendError::Full(_)) => {
                self.inner
                    .counters
                    .dropped_count
                    .fetch_add(1, Ordering::Relaxed);
                false
            }
            Err(mpsc::error::TrySendError::Closed(_)) => {
                self.inner
                    .counters
                    .dropped_count
                    .fetch_add(1, Ordering::Relaxed);
                false
            }
        }
    }

    /// Submit a source lifecycle notice, waiting for the runtime to accept it.
    ///
    /// Returns `false` only when the runtime has stopped.
    pub async fn notice(&self, notice: SourceNotice) -> bool {
        match self.sender.send(notice).await {
            Ok(()) => true,
            Err(_) => {
                self.inner
                    .counters
                    .notice_drops
                    .fetch_add(1, Ordering::Relaxed);
                false
            }
        }
    }

    /// Return a snapshot of counters.
    #[must_use]
    pub fn counters(&self) -> IngressSnapshot {
        self.inner.counters.snapshot()
    }
}

#[cfg(test)]
mod tests {
    use std::time::Instant;

    use crate::event::{Event, EventData, EventKind, EventName};

    use super::*;

    fn limits(events: usize, bytes: usize) -> IngressSettings {
        IngressSettings {
            max_events_per_beacon: events,
            max_bytes_per_beacon: bytes,
        }
    }

    fn envelope(source: &str, data: EventData) -> EventEnvelope {
        let source = SourceId::new(source).expect("source");
        let event = Event::new(
            source,
            EventName::new("event").expect("name"),
            Some(ObjectId::new("/o").expect("object")),
            None,
            EventKind::Signal,
            data,
            Instant::now(),
        );
        EventEnvelope::new(event, 1)
    }

    #[tokio::test]
    async fn per_source_count_and_byte_bounds_reject_newest() {
        let (mut ingress, handle) = Ingress::new(limits(1, 100_000), 8);
        assert!(handle.try_event(envelope("a", EventData::new())));
        assert!(!handle.try_event(envelope("a", EventData::new())));
        assert!(handle.try_event(envelope("b", EventData::new())));
        assert_eq!(handle.counters().dropped_count, 1);
        let first = ingress.recv().await.expect("event");
        match first {
            SourceNotice::Event(event) => ingress.release(&event.event.source, event.bytes),
            _ => panic!("expected event"),
        }
        assert!(handle.try_event(envelope("a", EventData::new())));

        let (mut ingress, handle) = Ingress::new(limits(4, 1), 8);
        assert!(!handle.try_event(envelope("a", EventData::new())));
        assert_eq!(handle.counters().dropped_bytes, 1);
        drop(handle);
        assert!(ingress.recv().await.is_none());
    }

    #[tokio::test]
    async fn shared_capacity_rejects_without_waiting() {
        let (mut ingress, handle) = Ingress::new(limits(8, 1_000_000), 1);
        assert!(handle.try_event(envelope("a", EventData::new())));
        assert!(!handle.try_event(envelope("b", EventData::new())));
        assert_eq!(ingress.buffered(), 1);
        let _ = ingress.recv().await;
    }

    #[tokio::test]
    async fn notices_wait_and_report_runtime_closure() {
        let (ingress, handle) = Ingress::new(limits(4, 1_000_000), 4);
        let source = SourceId::new("a").expect("source");
        assert!(
            handle
                .notice(SourceNotice::Stale {
                    source: source.clone(),
                    generation: 1,
                })
                .await
        );
        drop(ingress);
        assert!(
            !handle
                .notice(SourceNotice::Stale {
                    source,
                    generation: 1,
                })
                .await
        );
        assert_eq!(handle.counters().notice_drops, 1);
    }

    #[tokio::test]
    async fn runtime_counters_and_closed_channels_are_reported() {
        let (ingress, handle) = Ingress::new(limits(4, 1_000_000), 4);
        assert_eq!(ingress.counters(), IngressSnapshot::default());
        drop(ingress);
        assert!(!handle.try_event(envelope("a", EventData::new())));
        assert_eq!(handle.counters().dropped_count, 1);
    }
}
