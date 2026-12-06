//! Bounded admission control and load shedding for upstream inference requests.
//!
//! Two semaphores work together to bound both active concurrency and queue depth
//! without locks or polling:
//! - `in_system` has `max_active_requests + max_queued_requests` permits and is
//!   acquired non-blockingly (`try_acquire_owned`). If none are available, the
//!   waiting queue is full and the request is shed immediately (`503`).
//! - `active_slots` has `max_active_requests` permits and is awaited up to
//!   `max_queue_wait`. If the timer expires first, the request is shed (`503`)
//!   and its `in_system` permit is released automatically.

use std::{sync::Arc, time::Duration};

use tokio::sync::{OwnedSemaphorePermit, Semaphore};

use crate::observability::{ActiveRequestGuard, Metrics};

/// Why a request was rejected by admission control (`503 Service Unavailable`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum AdmissionRejected {
    /// Active slots and all waiting-queue slots are currently occupied.
    QueueFull,
    /// The request waited longer than `max_queue_wait` for an active slot.
    QueueTimeout,
}

/// RAII token representing one admitted upstream request.
///
/// Capacity is released only when this value is dropped — for streaming responses,
/// it lives inside the chunk-relay task until the stream finishes or disconnects.
#[derive(Debug)]
pub(crate) struct ActivePermit {
    _active: OwnedSemaphorePermit,
    _in_system: OwnedSemaphorePermit,
    _active_metric: ActiveRequestGuard,
}

/// Enforces `max_active_requests`, `max_queued_requests`, and `max_queue_wait`.
#[derive(Debug)]
pub(crate) struct AdmissionController {
    in_system: Arc<Semaphore>,
    active_slots: Arc<Semaphore>,
    max_queue_wait: Duration,
    metrics: Metrics,
}

impl AdmissionController {
    /// Creates an admission controller for the given limits.
    pub(crate) fn new(
        max_active_requests: usize,
        max_queued_requests: usize,
        max_queue_wait: Duration,
        metrics: Metrics,
    ) -> Self {
        let total_permits = max_active_requests
            .saturating_add(max_queued_requests)
            .min(Semaphore::MAX_PERMITS);
        let active_permits = max_active_requests.min(Semaphore::MAX_PERMITS);

        Self {
            in_system: Arc::new(Semaphore::new(total_permits)),
            active_slots: Arc::new(Semaphore::new(active_permits)),
            max_queue_wait,
            metrics,
        }
    }

    /// Admits a request immediately if an active slot is free, queues it if queue
    /// space remains (up to `max_queue_wait`), or rejects it promptly.
    pub(crate) async fn acquire(&self) -> Result<ActivePermit, AdmissionRejected> {
        let Ok(in_system) = Arc::clone(&self.in_system).try_acquire_owned() else {
            return Err(AdmissionRejected::QueueFull);
        };

        if let Ok(active) = Arc::clone(&self.active_slots).try_acquire_owned() {
            return Ok(ActivePermit {
                _active: active,
                _in_system: in_system,
                _active_metric: self.metrics.track_active_request(),
            });
        }

        match tokio::time::timeout(
            self.max_queue_wait,
            Arc::clone(&self.active_slots).acquire_owned(),
        )
        .await
        {
            Ok(Ok(active)) => Ok(ActivePermit {
                _active: active,
                _in_system: in_system,
                _active_metric: self.metrics.track_active_request(),
            }),
            Ok(Err(_closed)) => Err(AdmissionRejected::QueueFull),
            Err(_elapsed) => Err(AdmissionRejected::QueueTimeout),
        }
    }
}
