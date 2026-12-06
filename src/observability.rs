//! Request IDs, structured request logs, and Prometheus metrics.

use std::{
    fmt::Write as FmtWrite,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    time::Instant,
};

use axum::{
    body::Body,
    extract::State,
    http::{HeaderMap, HeaderValue, Request, StatusCode},
    middleware::Next,
    response::Response,
};

use crate::state::SharedState;

const DURATION_BUCKETS_SECONDS: [f64; 11] = [
    0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0,
];

static NEXT_REQUEST_ID: AtomicU64 = AtomicU64::new(1);

/// Request metadata attached by [`track_chat_request`] and consumed by the chat handler.
#[derive(Debug, Clone)]
pub(crate) struct RequestMetadata {
    /// Validated header value corresponding to `request_id`.
    pub(crate) header_value: HeaderValue,
}

/// Cloneable handle to the gateway's process-local metrics.
#[derive(Debug, Clone)]
pub(crate) struct Metrics {
    inner: Arc<MetricsInner>,
}

#[derive(Debug)]
struct MetricsInner {
    requests_total: AtomicU64,
    requests_completed_total: AtomicU64,
    requests_rejected_total: AtomicU64,
    requests_timed_out_total: AtomicU64,
    active_requests: AtomicU64,
    duration_count: AtomicU64,
    duration_sum_nanoseconds: AtomicU64,
    duration_buckets: [AtomicU64; DURATION_BUCKETS_SECONDS.len()],
}

impl Metrics {
    /// Creates an empty metric set.
    pub(crate) fn new() -> Self {
        Self {
            inner: Arc::new(MetricsInner {
                requests_total: AtomicU64::new(0),
                requests_completed_total: AtomicU64::new(0),
                requests_rejected_total: AtomicU64::new(0),
                requests_timed_out_total: AtomicU64::new(0),
                active_requests: AtomicU64::new(0),
                duration_count: AtomicU64::new(0),
                duration_sum_nanoseconds: AtomicU64::new(0),
                duration_buckets: std::array::from_fn(|_| AtomicU64::new(0)),
            }),
        }
    }

    /// Counts a request when it enters the chat-completions route.
    pub(crate) fn request_started(&self) {
        self.inner.requests_total.fetch_add(1, Ordering::Relaxed);
    }

    /// Records a terminal HTTP outcome and the time to produce its response headers.
    pub(crate) fn record_response(&self, status: StatusCode, duration: std::time::Duration) {
        match status {
            StatusCode::GATEWAY_TIMEOUT => {
                self.inner
                    .requests_timed_out_total
                    .fetch_add(1, Ordering::Relaxed);
            }
            StatusCode::BAD_REQUEST | StatusCode::SERVICE_UNAVAILABLE => {
                self.inner
                    .requests_rejected_total
                    .fetch_add(1, Ordering::Relaxed);
            }
            _ => {
                self.inner
                    .requests_completed_total
                    .fetch_add(1, Ordering::Relaxed);
            }
        }

        let seconds = duration.as_secs_f64();
        self.inner.duration_count.fetch_add(1, Ordering::Relaxed);
        self.inner.duration_sum_nanoseconds.fetch_add(
            duration.as_nanos().min(u64::MAX as u128) as u64,
            Ordering::Relaxed,
        );
        for (index, upper_bound) in DURATION_BUCKETS_SECONDS.iter().enumerate() {
            if seconds <= *upper_bound {
                self.inner.duration_buckets[index].fetch_add(1, Ordering::Relaxed);
            }
        }
    }

    /// Starts tracking one admitted upstream request. The returned guard decrements
    /// the gauge when its admission permit is released, including for SSE streams.
    pub(crate) fn track_active_request(&self) -> ActiveRequestGuard {
        self.inner.active_requests.fetch_add(1, Ordering::Relaxed);
        ActiveRequestGuard {
            metrics: self.clone(),
        }
    }

    /// Renders the current metrics using Prometheus text exposition format 0.0.4.
    pub(crate) fn render(&self) -> String {
        let mut output = String::new();
        writeln!(output, "# TYPE gatekeep_requests_total counter").ok();
        writeln!(
            output,
            "gatekeep_requests_total {}",
            self.inner.requests_total.load(Ordering::Relaxed)
        )
        .ok();
        writeln!(output, "# TYPE gatekeep_requests_completed_total counter").ok();
        writeln!(
            output,
            "gatekeep_requests_completed_total {}",
            self.inner.requests_completed_total.load(Ordering::Relaxed)
        )
        .ok();
        writeln!(output, "# TYPE gatekeep_requests_rejected_total counter").ok();
        writeln!(
            output,
            "gatekeep_requests_rejected_total {}",
            self.inner.requests_rejected_total.load(Ordering::Relaxed)
        )
        .ok();
        writeln!(output, "# TYPE gatekeep_requests_timed_out_total counter").ok();
        writeln!(
            output,
            "gatekeep_requests_timed_out_total {}",
            self.inner.requests_timed_out_total.load(Ordering::Relaxed)
        )
        .ok();
        writeln!(output, "# TYPE gatekeep_active_requests gauge").ok();
        writeln!(
            output,
            "gatekeep_active_requests {}",
            self.inner.active_requests.load(Ordering::Relaxed)
        )
        .ok();
        writeln!(output, "# TYPE gatekeep_request_duration_seconds histogram").ok();

        for (index, upper_bound) in DURATION_BUCKETS_SECONDS.iter().enumerate() {
            writeln!(
                output,
                "gatekeep_request_duration_seconds_bucket{{le=\"{upper_bound}\"}} {}",
                self.inner.duration_buckets[index].load(Ordering::Relaxed)
            )
            .ok();
        }
        let duration_count = self.inner.duration_count.load(Ordering::Relaxed);
        writeln!(
            output,
            "gatekeep_request_duration_seconds_bucket{{le=\"+Inf\"}} {duration_count}"
        )
        .ok();
        writeln!(
            output,
            "gatekeep_request_duration_seconds_sum {:.9}",
            self.inner.duration_sum_nanoseconds.load(Ordering::Relaxed) as f64 / 1_000_000_000.0
        )
        .ok();
        writeln!(
            output,
            "gatekeep_request_duration_seconds_count {duration_count}"
        )
        .ok();
        output
    }
}

/// RAII gauge token associated with an admitted upstream request.
#[derive(Debug)]
pub(crate) struct ActiveRequestGuard {
    metrics: Metrics,
}

impl Drop for ActiveRequestGuard {
    fn drop(&mut self) {
        self.metrics
            .inner
            .active_requests
            .fetch_sub(1, Ordering::Relaxed);
    }
}

/// Adds request IDs, counters, duration observations, and body-free structured logs
/// to the chat-completions route.
pub(crate) async fn track_chat_request(
    State(state): State<SharedState>,
    mut request: Request<Body>,
    next: Next,
) -> Response {
    let started = Instant::now();
    let metrics = state.metrics();
    metrics.request_started();

    let (request_id, request_id_header) = request_id(request.headers());
    let metadata = RequestMetadata {
        header_value: request_id_header.clone(),
    };
    let method = request.method().to_string();
    let path = request.uri().path().to_owned();
    request.extensions_mut().insert(metadata);

    let mut response = next.run(request).await;
    let duration = started.elapsed();
    let status = response.status();
    metrics.record_response(status, duration);
    response
        .headers_mut()
        .insert("x-request-id", request_id_header);

    tracing::info!(
        request_id = %request_id,
        method = %method,
        path = %path,
        status = status.as_u16(),
        duration_ms = duration.as_millis() as u64,
        "request completed"
    );

    response
}

fn request_id(headers: &HeaderMap) -> (String, HeaderValue) {
    if let Some(value) = headers.get("x-request-id")
        && let Ok(request_id) = value.to_str()
        && !request_id.trim().is_empty()
    {
        return (request_id.to_owned(), value.clone());
    }

    let request_id = format!(
        "gatekeep-{}",
        NEXT_REQUEST_ID.fetch_add(1, Ordering::Relaxed)
    );
    let header_value = request_id
        .parse::<HeaderValue>()
        .unwrap_or_else(|_| HeaderValue::from_static("gatekeep"));
    (request_id, header_value)
}
