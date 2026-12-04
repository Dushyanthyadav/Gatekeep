//! Runtime configuration, loaded from `GATEKEEP_*` environment variables.

use std::{
    error::Error,
    fmt,
    net::{Ipv4Addr, SocketAddr, SocketAddrV4},
    str::FromStr,
    time::Duration,
};

/// Names of the environment variables read by [`GatewayConfig::from_env`].
mod env_var {
    pub(super) const LISTEN_ADDR: &str = "GATEKEEP_LISTEN_ADDR";
    pub(super) const UPSTREAM_BASE_URL: &str = "GATEKEEP_UPSTREAM_BASE_URL";
    pub(super) const MAX_ACTIVE_REQUESTS: &str = "GATEKEEP_MAX_ACTIVE_REQUESTS";
    pub(super) const MAX_QUEUED_REQUESTS: &str = "GATEKEEP_MAX_QUEUED_REQUESTS";
    pub(super) const MAX_QUEUE_WAIT_MS: &str = "GATEKEEP_MAX_QUEUE_WAIT_MS";
    pub(super) const UPSTREAM_TIMEOUT_MS: &str = "GATEKEEP_UPSTREAM_TIMEOUT_MS";
}

const DEFAULT_LISTEN_ADDR: SocketAddr =
    SocketAddr::V4(SocketAddrV4::new(Ipv4Addr::LOCALHOST, 3000));
const DEFAULT_UPSTREAM_BASE_URL: &str = "http://127.0.0.1:8000";
const DEFAULT_MAX_ACTIVE_REQUESTS: usize = 16;
const DEFAULT_MAX_QUEUED_REQUESTS: usize = 32;
const DEFAULT_MAX_QUEUE_WAIT: Duration = Duration::from_secs(2);
const DEFAULT_UPSTREAM_TIMEOUT: Duration = Duration::from_secs(30);

/// Error returned when loading or validating [`GatewayConfig`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ConfigError {
    message: String,
}

impl ConfigError {
    /// Creates a new configuration error with a human-readable message.
    pub fn new(message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
        }
    }
}

impl fmt::Display for ConfigError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.message)
    }
}

impl Error for ConfigError {}

/// Configuration for running the gateway server and building its HTTP router.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GatewayConfig {
    /// Local socket address for the gateway HTTP server to bind (defaults to `127.0.0.1:3000`).
    pub listen_addr: SocketAddr,
    /// Base URL of the upstream OpenAI-compatible inference server (defaults to `http://127.0.0.1:8000`).
    pub upstream_base_url: String,
    /// Maximum number of concurrent active upstream requests (defaults to `16`).
    pub max_active_requests: usize,
    /// Maximum number of requests allowed to wait in the admission queue (defaults to `32`).
    pub max_queued_requests: usize,
    /// Maximum duration a request may wait in the admission queue (defaults to `2s`).
    pub max_queue_wait: Duration,
    /// Maximum duration allowed for an upstream request before returning `504 Gateway Timeout` (defaults to `30s`).
    pub upstream_timeout: Duration,
}

impl Default for GatewayConfig {
    fn default() -> Self {
        Self::new(DEFAULT_UPSTREAM_BASE_URL)
    }
}

impl GatewayConfig {
    /// Creates a [`GatewayConfig`] for `upstream_base_url` with default operational limits.
    pub fn new(upstream_base_url: impl Into<String>) -> Self {
        Self {
            listen_addr: DEFAULT_LISTEN_ADDR,
            upstream_base_url: upstream_base_url.into(),
            max_active_requests: DEFAULT_MAX_ACTIVE_REQUESTS,
            max_queued_requests: DEFAULT_MAX_QUEUED_REQUESTS,
            max_queue_wait: DEFAULT_MAX_QUEUE_WAIT,
            upstream_timeout: DEFAULT_UPSTREAM_TIMEOUT,
        }
    }

    /// Loads and validates [`GatewayConfig`] from process environment variables.
    pub fn from_env() -> Result<Self, ConfigError> {
        Self::from_pairs(std::env::vars())
    }

    /// Loads and validates [`GatewayConfig`] from `(key, value)` environment pairs.
    ///
    /// Unset variables keep their defaults; unknown keys are ignored.
    pub fn from_pairs<I, K, V>(vars: I) -> Result<Self, ConfigError>
    where
        I: IntoIterator<Item = (K, V)>,
        K: AsRef<str>,
        V: AsRef<str>,
    {
        let mut config = Self::default();

        for (key, value) in vars {
            let value = value.as_ref();
            match key.as_ref() {
                env_var::LISTEN_ADDR => {
                    config.listen_addr = parse(env_var::LISTEN_ADDR, value)?;
                }
                env_var::UPSTREAM_BASE_URL => {
                    config.upstream_base_url = value.to_owned();
                }
                env_var::MAX_ACTIVE_REQUESTS => {
                    config.max_active_requests = parse(env_var::MAX_ACTIVE_REQUESTS, value)?;
                }
                env_var::MAX_QUEUED_REQUESTS => {
                    config.max_queued_requests = parse(env_var::MAX_QUEUED_REQUESTS, value)?;
                }
                env_var::MAX_QUEUE_WAIT_MS => {
                    config.max_queue_wait = parse_millis(env_var::MAX_QUEUE_WAIT_MS, value)?;
                }
                env_var::UPSTREAM_TIMEOUT_MS => {
                    config.upstream_timeout = parse_millis(env_var::UPSTREAM_TIMEOUT_MS, value)?;
                }
                _ => {}
            }
        }

        config.validate()?;
        Ok(config)
    }

    /// Validates all configuration invariants required before starting the gateway.
    pub fn validate(&self) -> Result<(), ConfigError> {
        if !is_valid_upstream_base_url(&self.upstream_base_url) {
            return Err(ConfigError::new(format!(
                "invalid {} (upstream_base_url): {:?}",
                env_var::UPSTREAM_BASE_URL,
                self.upstream_base_url
            )));
        }

        if self.max_active_requests == 0 {
            return Err(must_be_positive(
                env_var::MAX_ACTIVE_REQUESTS,
                "max_active_requests",
            ));
        }

        if self.max_queue_wait.is_zero() {
            return Err(must_be_positive(
                env_var::MAX_QUEUE_WAIT_MS,
                "max_queue_wait",
            ));
        }

        if self.upstream_timeout.is_zero() {
            return Err(must_be_positive(
                env_var::UPSTREAM_TIMEOUT_MS,
                "upstream_timeout",
            ));
        }

        Ok(())
    }
}

/// Parses `value` as `T`, naming the environment variable in the error message.
fn parse<T>(key: &str, value: &str) -> Result<T, ConfigError>
where
    T: FromStr,
    T::Err: fmt::Display,
{
    value
        .parse()
        .map_err(|err| ConfigError::new(format!("invalid {key} {value:?}: {err}")))
}

/// Parses a whole number of milliseconds into a [`Duration`].
fn parse_millis(key: &str, value: &str) -> Result<Duration, ConfigError> {
    parse::<u64>(key, value).map(Duration::from_millis)
}

fn must_be_positive(key: &str, field: &str) -> ConfigError {
    ConfigError::new(format!("{key} ({field}) must be greater than 0"))
}

/// Accepts only `http`/`https` URLs that have a host and no query string or fragment,
/// because the gateway appends request paths directly to this base URL.
fn is_valid_upstream_base_url(raw: &str) -> bool {
    reqwest::Url::parse(raw.trim_end_matches('/')).is_ok_and(|url| {
        matches!(url.scheme(), "http" | "https")
            && url.has_host()
            && url.query().is_none()
            && url.fragment().is_none()
    })
}
