//! HTTP handlers: read the request, call a service, turn the result into a response.
//!
//! Handlers hold no business logic of their own, so each one stays a few lines long.

pub(crate) mod chat;
pub(crate) mod health;
pub(crate) mod metrics;
pub(crate) mod models;
