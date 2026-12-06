//! `gatekeep`: a small HTTP gateway that forwards OpenAI-style chat-completion
//! requests to a single configured upstream inference server.
//!
//! # Architecture
//!
//! Each request passes through a few layers, and each layer has its own module:
//!
//! ```text
//! client ──► router ──► handlers ──► services ──► upstream server
//!                          │             │
//!                          └──► models ◄─┘   (data shapes + validation)
//! ```
//!
//! | Module     | Responsibility                                                     |
//! |------------|--------------------------------------------------------------------|
//! | `config`   | Load and validate `GATEKEEP_*` settings.                           |
//! | `router`   | Map URL paths to handlers.                                         |
//! | `state`    | Shared state given to every handler.                               |
//! | `handlers` | Thin HTTP adapters: read the request, call a service, reply.       |
//! | `services` | Upstream I/O: forwarding, SSE relay, readiness probe, timeouts.    |
//! | `models`   | Plain request/response data types and request validation.          |
//! | `error`    | Turn failures into consistent JSON error responses.                |

mod config;
mod error;
mod handlers;
mod models;
mod observability;
mod router;
mod services;
mod state;

pub use config::{ConfigError, GatewayConfig};
pub use router::build_router;
