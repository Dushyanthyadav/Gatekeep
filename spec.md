# Rust AI Inference Gateway — MVP Specification

## Project goal

Build a small, reliable AI inference gateway in Rust that forwards OpenAI-style chat-completion requests to the local `llm-d-inference-sim` server and protects that upstream from overload.

The MVP should demonstrate backend and systems-design fundamentals: HTTP proxying, bounded admission control, streaming, timeout and failure handling, observability, and repeatable tests. It must run locally without a paid model API or GPU.

## Users and use case

A local application sends chat-completion requests to the gateway instead of connecting directly to an inference server. The gateway forwards accepted requests, streams responses when requested, and handles excess traffic predictably.

## MVP scope

### 1. OpenAI-style chat-completions proxy

- Implement `POST /v1/chat/completions`.
- Support the basic request fields needed by the simulator, including `model`, `messages`, and optional `stream`.
- Forward requests to one configured upstream: `llm-d-inference-sim`.
- For non-streaming requests, return the upstream response status, body, and relevant headers to the caller.
- For streaming requests, relay Server-Sent Events (SSE) incrementally; do not buffer the entire response before sending it.
- Document the exact subset supported. Do not claim complete OpenAI API compatibility.

### 2. Admission control and load shedding

- Limit the number of active upstream requests using a configurable concurrency limit.
- Permit only a configurable, bounded number of requests to wait for capacity.
- If the waiting queue is full, reject the new request promptly with `503 Service Unavailable` and a clear error response.
- If a request waits longer than the configured queue-wait limit, reject it with `503 Service Unavailable`.
- Keep a request counted as active for the full lifetime of its response. For streaming, release capacity only when the stream ends or the client disconnects.
- Cancel upstream work when practical if the downstream client disconnects.

### 3. Timeouts and upstream failures

- Configure an upstream request timeout.
- Return `504 Gateway Timeout` when the upstream exceeds that timeout.
- Return `502 Bad Gateway` when the gateway cannot connect to the upstream or receives an unusable upstream response.
- When the upstream returns a valid HTTP error response, pass its status and response body through to the client.
- Reject malformed JSON requests with `400 Bad Request`.

### 4. Operational endpoints

- `GET /health`: report that the gateway process is running.
- `GET /ready`: report whether gateway configuration is valid and the configured upstream readiness probe succeeds.
- `GET /metrics`: expose basic Prometheus-format metrics for request totals, completed/rejected/timed-out requests, active requests, and request duration.

These endpoints belong to the gateway; they are not OpenAI API endpoints.

### 5. Configuration

Configuration must include:

- Gateway listen address (bind to localhost by default for the MVP).
- Upstream base URL.
- Maximum active requests.
- Maximum queued requests.
- Maximum queue-wait duration.
- Upstream request timeout.

Use environment variables or a configuration file. Keep configuration documented and validate invalid values at startup. Exact default limits should be selected and recorded during implementation and testing.

## Out of scope

Do not include these in the MVP:

- OpenAI Responses API, legacy Completions API, embeddings, images, audio, or tool calling.
- Multiple upstream providers or automatic model routing.
- Retries, circuit breakers, dynamic batching, or semantic caching.
- User accounts, authentication, billing, persistent usage storage, or a frontend.
- Distributed deployment, Kubernetes, or autoscaling.
- Running or training a model inside the gateway.

## High-level architecture

```text
Client
  │ POST /v1/chat/completions (JSON or stream=true)
  ▼
Axum HTTP server
  │ request validation, request ID, tracing
  ▼
Admission control
  │ bounded wait queue + active-request limit
  │ reject promptly when full
  ▼
Reqwest upstream client
  │ forward request; apply timeout
  ▼
llm-d-inference-sim
  │ JSON response or SSE stream
  ▼
Gateway relays response to client
```

Metrics and structured logs observe the request path. Prompt and response contents should not be logged by default.

## Technology direction

- Rust stable
- Tokio for async runtime
- Axum for HTTP routing
- Reqwest for upstream HTTP requests and streaming
- Serde / `serde_json` for request validation and error bodies
- Tracing for structured logs
- Prometheus-compatible metrics endpoint

Dependencies may change if there is a clear technical reason; keep the architecture and behavior in this spec unless the spec is deliberately revised.

## Acceptance criteria

The MVP is complete when all of the following are demonstrated locally:

1. A non-streaming chat request sent to the gateway reaches `llm-d-inference-sim`, and the response is returned correctly.
2. A streaming request begins delivering SSE chunks before the upstream stream finishes.
3. The configured active-request limit is never exceeded.
4. The queue never exceeds its configured capacity; requests beyond capacity receive a prompt `503`.
5. A request that exceeds the queue-wait limit is rejected as specified.
6. An upstream timeout produces `504`; an upstream connection failure produces `502`.
7. A streaming request remains counted as active until its stream ends or is cancelled.
8. `/health`, `/ready`, and `/metrics` behave as documented.
9. Automated tests cover the key success, overload, timeout, failure, and streaming behaviors.
10. A repeatable load-test report records the machine, gateway configuration, workload, and observed results. Results must not be described as production-scale benchmarks.

## Development and testing approach

Use test-driven development for behavior changes:

1. Choose one behavior from this spec.
2. Write a focused test and run it; verify it fails for the expected reason.
3. Implement the smallest change that passes the test.
4. Run the focused test and the full test suite, then refactor while tests remain green.

Use `llm-d-inference-sim` as the local upstream. Exercise its delay and streaming behavior for integration and load tests. No paid API credentials should be needed.

## MVP deliverables

- Rust gateway source code.
- Automated unit and integration tests.
- Configuration example and local run instructions.
- README documenting supported API subset, architecture, overload policy, limitations, and how to run against `llm-d-inference-sim`.
- Reproducible load-test script and a short report with methodology and results.
