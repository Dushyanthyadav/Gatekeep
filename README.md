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

```bash
cargo test
cargo fmt --check
cargo clippy --all-targets --all-features --locked -- -D warnings
```
