# gatekeep

A lightweight Rust HTTP inference gateway for forwarding OpenAI-style chat-completion requests to a local [`llm-d-inference-sim`](https://github.com/llm-d/llm-d-inference-sim) (or vLLM-compatible) upstream server.

## Project Structure

```text
src/
├── main.rs              # Binary entrypoint: loads env config, binds listener, starts server
├── lib.rs               # Public library crate exports (`GatewayConfig`, `ConfigError`, `build_router`)
├── config.rs            # Environment variable parsing and startup validation
├── router.rs            # Axum route table wiring
├── state.rs             # Shared application state (`AppState`)
├── error.rs             # Gateway error types and JSON HTTP error mapping
├── handlers/
│   ├── chat.rs          # `POST /v1/chat/completions` HTTP handler
│   ├── health.rs        # `GET /health` and `GET /ready` HTTP handlers
│   └── models.rs        # `GET /v1/models` HTTP handler
├── models/
│   ├── chat.rs          # Chat-completion request schema and validation
│   └── responses.rs     # Gateway JSON response and error envelopes
└── services/
    ├── upstream.rs      # Upstream HTTP client, readiness probe, and timeout enforcement
    └── streaming.rs     # Incremental SSE chunk relay and disconnect cancellation
```

## Supported Endpoints

| Method & Path | Description |
|---|---|
| `POST /v1/chat/completions` | Validates and proxies chat-completion requests (`model`, non-empty `messages`, optional boolean `stream`). Supports both buffered JSON responses and incremental Server-Sent Events (`"stream": true`) with downstream disconnect cancellation. |
| `GET /v1/models` | Proxies OpenAI/vLLM model catalog discovery to the configured upstream. |
| `GET /health` | Gateway liveness check (`200 OK` `{"status":"ok"}`, independent of upstream). |
| `GET /ready` | Gateway readiness check (`200 OK` `{"status":"ready"}` when config is valid and upstream `GET /health` succeeds; `503 Service Unavailable` otherwise). |
| `GET /metrics` | Gateway-local Prometheus metrics for chat request totals, outcomes, active upstream requests, and request duration. |

> **Scope note:** `gatekeep` implements a focused OpenAI `/v1/chat/completions` subset (`model`, `messages`, `stream`, plus pass-through of extra JSON fields) and does not implement the Responses API, embeddings, audio, images, or tool calling.

## Quickstart

1. **Start `llm-d-inference-sim` (default port `8000`)** — or point `GATEKEEP_UPSTREAM_BASE_URL` at any compatible local server.
2. **Configure and run `gatekeep`**:
   ```bash
   cp .env.example .env
   set -a && source .env && set +a
   cargo run
   ```
3. **Send requests**:
   ```bash
   # Liveness, readiness, and available models
   curl -i http://127.0.0.1:3000/health
   curl -i http://127.0.0.1:3000/ready
  curl -i http://127.0.0.1:3000/metrics
   curl -i http://127.0.0.1:3000/v1/models

   # Non-streaming chat completion
   curl -i http://127.0.0.1:3000/v1/chat/completions \
     -H "Content-Type: application/json" \
     -d '{
       "model": "qwen-0.5b",
       "messages": [{"role": "user", "content": "Say hello."}],
       "stream": false
     }'

   # Streaming SSE chat completion
   curl -N http://127.0.0.1:3000/v1/chat/completions \
     -H "Content-Type: application/json" \
     -d '{
       "model": "qwen-0.5b",
       "messages": [{"role": "user", "content": "Stream a greeting."}],
       "stream": true
     }'
   ```

## Configuration

All settings are read from environment variables at startup (invalid values exit immediately with a non-zero status). See [.env.example](.env.example) for a template.

| Variable | Default | Description |
|---|---|---|
| `GATEKEEP_LISTEN_ADDR` | `127.0.0.1:3000` | Local `IP:PORT` address to bind |
| `GATEKEEP_UPSTREAM_BASE_URL` | `http://127.0.0.1:8000` | Upstream `http://` or `https://` base URL |
| `GATEKEEP_MAX_ACTIVE_REQUESTS` | `16` | Max concurrent active upstream requests (`> 0`) |
| `GATEKEEP_MAX_QUEUED_REQUESTS` | `32` | Max queued requests waiting for capacity (`>= 0`) |
| `GATEKEEP_MAX_QUEUE_WAIT_MS` | `2000` | Max queue wait time in milliseconds (`> 0`) |
| `GATEKEEP_UPSTREAM_TIMEOUT_MS` | `30000` | Upstream request/chunk timeout in milliseconds (`> 0`) |

## Development & Tests

Chat-completion requests receive an `x-request-id`. A client-provided non-empty ID is preserved; otherwise the gateway generates one. The ID is returned to the client, forwarded upstream, and included in JSON structured request logs. Request and response bodies are not logged.

`/metrics` exposes `gatekeep_requests_total`, completed, rejected, and timed-out request counters, `gatekeep_active_requests`, and the `gatekeep_request_duration_seconds` histogram. A `400` or `503` increments rejected, a gateway `504` increments timed out, and other returned responses increment completed. Duration is measured until response headers are ready; for streaming requests, the active gauge remains elevated until the stream ends or the client disconnects. Metrics are process-local, exclude `/metrics` scrapes, and reset when the gateway restarts.

```bash
cargo test
cargo fmt --check
cargo clippy --all-targets --all-features --locked -- -D warnings
```

## Benchmarks & Load Testing

`gatekeep` was benchmarked locally against a multi-model GPU inference cluster simulated using [`llm-d-inference-sim`](https://github.com/llm-d/llm-d-inference-sim) behind an OpenResty model-aware router (`localhost:8000`) and load-tested via `k6` (`localhost:5000`). These results describe this local simulated setup and are not production-scale benchmarks.

### Test Environment & Simulated Cluster

* **Host System:** Arch Linux (Intel Core Ultra 5 125H, 16 GB RAM, `ulimit -n 65535`)
* **Simulated Models (`llm-d-inference-sim`):**
  * `llama-8b`: `120ms` TTFT (`±30ms`), `20ms` inter-token latency (`±5ms`), `max-num-seqs=64`
  * `llama-70b`: `600ms` TTFT (`±150ms`), `55ms` inter-token latency (`±15ms`), `max-num-seqs=16`
* **Gateway Configuration:**
  * `GATEKEEP_MAX_ACTIVE_REQUESTS=24`
  * `GATEKEEP_MAX_QUEUED_REQUESTS=16`
  * `GATEKEEP_MAX_QUEUE_WAIT_MS=1000`
  * `GATEKEEP_UPSTREAM_TIMEOUT_MS=15000`

### Benchmark Results

| Test Scenario | Workload Profile | Peak Throughput | Total Requests | Completed (`200`) | Shed (`503`) | Timeouts (`504`) | Latency (`med` / `p95`) | Leaked Permits (`gatekeep_active_requests`) |
| :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- |
| **1. Paced Multi-Model Overload** (`gatekeep_paced_load.js`) | 20 → 80 VUs over 40s (50/50 `llama-8b` & `llama-70b`, 75% SSE streaming, `500ms` client think time) | **28.10 req/s** | `1,173` | `733` (`62.5%`) | `440` (`37.5%`) | **`0`** | `637.02ms` / `2.63s` (incl. full LLM stream) | **`0`** |
| **2. Flash Crowd Spike** (`gatekeep_load.js`) | 15 → 400 VUs tight-loop burst over 45s (60% `llama-70b`, 40% `llama-8b`, 75% SSE streaming) | **17,787.26 req/s** | `869,561` | `559` | `868,979` (`99.93%`) | `23` (`0.0026%`) | **`4.45ms`** / **`18.67ms`** (admitted stream avg: `2.31s`) | **`0`** |
| **3. Aborted SSE Stream Churn** | 200 VUs abruptly disconnecting mid-stream at `150ms` for 15s (`llama-70b`, `max_tokens=256`) | **22,960.83 req/s** | `345,915` | `15,074` | `328,985` | **`0`** | **`4.96ms`** / **`40.90ms`** | **`0`** |

### Key Engineering Findings

1. **Zero Permit Leaks Under Heavy Churn:** Across 1.21M+ total requests—including `345,915` rapid mid-stream SSE client disconnects at `150ms` (prior to `llama-70b`'s `600ms` TTFT)—Rust RAII `Drop` guards reliably canceled upstream streams and returned `gatekeep_active_requests` to exactly **`0`**.
2. **Proportional Load Shedding Under Paced Overload:** Under realistic client pacing (80 VUs with `500ms` think time), `gatekeep` admitted `733` requests (`62.5%`) within upstream GPU capacity and cleanly shed `440` excess requests (`37.5%`) with `503 Service Unavailable`, achieving **`0` upstream `504` timeouts** and a `100%` check pass rate.
3. **Sub-5ms Shedding Latency During 17.7k+ RPS Spikes:** During an unpaced 400-VU flash crowd (`17,787 req/s`), `gatekeep` maintained a `4.45ms` median response latency (`18.67ms` $p_{95}$) while protecting active inference streams (`2.31s` mean completion time) from cascading queue collapse.
