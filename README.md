# Gatekeep

Gatekeep is a small Rust HTTP gateway that forwards OpenAI-style chat-completion requests to one configured inference server. It validates requests, limits upstream concurrency, relays SSE streams incrementally, and sheds excess traffic with clear errors.

The upstream can be [`llm-d-inference-sim`](https://github.com/llm-d/llm-d-inference-sim) or another compatible local server. Gatekeep does not run a model itself.

## API

| Endpoint | Behavior |
|---|---|
| `POST /v1/chat/completions` | Proxies `model`, non-empty `messages`, and optional `stream`; extra JSON fields pass through. |
| `GET /v1/models` | Proxies the upstream model list. |
| `GET /health` | Gateway liveness; does not contact the upstream. |
| `GET /ready` | Returns ready only when configuration is valid and the upstream health probe succeeds. |
| `GET /metrics` | Exposes gateway-local Prometheus metrics. |

Chat completions support buffered JSON responses and incremental SSE when `"stream": true`. This is a focused API subset, not full OpenAI compatibility; Responses, embeddings, audio, images, and tool calling are not implemented.

## Quick Start

1. Start an OpenAI-compatible upstream on `127.0.0.1:8000`.
2. Configure and run Gatekeep:

   ```bash
   cp .env.example .env
   set -a
   source .env
   set +a
   cargo run --release
   ```

3. Send a chat request:

   ```bash
   curl -i http://127.0.0.1:3000/v1/chat/completions \
     -H 'Content-Type: application/json' \
     -d '{"model":"qwen-0.5b","messages":[{"role":"user","content":"Say hello."}]}'
   ```

For streamed output, add `"stream": true` to the JSON body and use `curl -N`. The gateway defaults to `127.0.0.1:3000`; see [.env.example](.env.example) for all settings.

## Configuration

Settings are read from environment variables and validated at startup.

| Variable | Default | Purpose |
|---|---|---|
| `GATEKEEP_LISTEN_ADDR` | `127.0.0.1:3000` | Gateway bind address. |
| `GATEKEEP_UPSTREAM_BASE_URL` | `http://127.0.0.1:8000` | Upstream base URL. |
| `GATEKEEP_MAX_ACTIVE_REQUESTS` | `16` | Maximum active upstream requests; must be greater than zero. |
| `GATEKEEP_MAX_QUEUED_REQUESTS` | `32` | Maximum number waiting for capacity; may be zero. |
| `GATEKEEP_MAX_QUEUE_WAIT_MS` | `2000` | Maximum queue wait in milliseconds. |
| `GATEKEEP_UPSTREAM_TIMEOUT_MS` | `30000` | Upstream request or stream-chunk timeout in milliseconds. |

## Observability

Chat requests accept `x-request-id`. Gatekeep preserves a non-empty client value or generates one, then returns it, forwards it upstream, and includes it in JSON request logs. Request and response bodies are not logged.

`GET /metrics` exposes request totals, completed, rejected, and timed-out counters, the active-request gauge, and a duration histogram. HTTP `400` and `503` responses count as rejected; gateway `504` responses count as timed out. Duration measures time until response headers are ready. The active gauge stays elevated through an SSE stream and drops when it ends or the client disconnects. Metrics are process-local and exclude `/metrics` scrapes.

## Development

Run the test suite and quality checks:

```bash
cargo test
cargo fmt --check
cargo clippy --all-targets --all-features --locked -- -D warnings
```

## Benchmarks

These are local results from a simulated multi-model inference cluster, not production-scale benchmarks. The cluster uses `llm-d-inference-sim` behind an OpenResty model router; k6 sends traffic to Gatekeep.

### Environment

| Component | Setup |
|---|---|
| Host | Arch Linux, Intel Core Ultra 5 125H, 16 GB RAM, `ulimit -n 65535`. |
| `llama-8b` simulator | TTFT `120ms ±30ms`; inter-token latency `20ms ±5ms`; `max-num-seqs=64`. |
| `llama-70b` simulator | TTFT `600ms ±150ms`; inter-token latency `55ms ±15ms`; `max-num-seqs=16`. |
| Gatekeep limits | 24 active, 16 queued, 1000ms queue wait, 15000ms upstream timeout. |
| Services | OpenResty upstream router on `localhost:8000`; Gatekeep on `localhost:5000`; k6 load generator. |

The simulator and router configuration are in [`llm-sim-cluster/`](llm-sim-cluster/). Start the cluster from the repository root with `docker compose -f llm-sim-cluster/docker-compose.yml up -d`. Run Gatekeep with the benchmark settings above, then run either checked-in load profile:

```bash
k6 run llm-sim-cluster/gatekeep_paced_load.js
k6 run llm-sim-cluster/gatekeep_load.js
```

### Results

**Paced multi-model overload** · [`gatekeep_paced_load.js`](llm-sim-cluster/gatekeep_paced_load.js)

20 to 80 VUs over 40s; models split 50/50; 75% streaming; 500ms client think time. **1,173 requests**, `28.10 req/s`: 733 completed (`62.5%`), 440 shed (`37.5%`), 0 timeouts. Median / p95 latency: `637.02ms` / `2.63s` including full streams. Final active requests: **0**.

**Flash-crowd spike** · [`gatekeep_load.js`](llm-sim-cluster/gatekeep_load.js)

15 to 400 VUs over 45s with no client think time; 60% `llama-70b`, 40% `llama-8b`; 75% streaming. **869,561 requests**, `17,787.26 req/s`: 559 completed, 868,979 shed (`99.93%`), 23 timeouts (`0.0026%`). Median / p95 latency: `4.45ms` / `18.67ms`; admitted stream average: `2.31s`. Final active requests: **0**.

**Aborted SSE stream churn**

200 VUs disconnected after `150ms` for 15s while requesting `llama-70b` with `max_tokens=256`. **345,915 requests**, `22,960.83 req/s`: 15,074 completed, 328,985 shed, 0 timeouts. Median / p95 latency: `4.96ms` / `40.90ms`. Final active requests: **0**. This scenario's load-test script is not included in the repository.

### Takeaways

- Across the three reported runs, the active-request gauge returned to **0**, including after `345,915` client-aborted SSE requests.
- Under paced overload, Gatekeep admitted requests within the configured limits and shed excess requests with `503`; no upstream timeouts were observed.
- During the flash crowd, most requests were shed quickly. The reported `4.45ms` median and `18.67ms` p95 reflect the overall workload, which was dominated by shed requests; the admitted streams averaged `2.31s`.
