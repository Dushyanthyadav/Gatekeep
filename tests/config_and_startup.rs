//! Integration tests for `GatewayConfig` loading/validation and `gatekeep` binary startup.

use std::{
    error::Error,
    io::{BufRead, BufReader},
    net::SocketAddr,
    process::{Child, Command, Stdio},
    time::Duration,
};

use gatekeep::GatewayConfig;
use serde_json::{Value, json};

struct RunningBinary {
    child: Child,
}

impl Drop for RunningBinary {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

#[test]
fn from_pairs_should_use_localhost_and_simulator_defaults_when_unset() -> Result<(), Box<dyn Error>>
{
    let config = GatewayConfig::from_pairs(std::iter::empty::<(&str, &str)>())?;

    assert_eq!(config.listen_addr, "127.0.0.1:3000".parse::<SocketAddr>()?);
    assert_eq!(config.upstream_base_url, "http://127.0.0.1:8000");
    assert_eq!(config.max_active_requests, 16);
    assert_eq!(config.max_queued_requests, 32);
    assert_eq!(config.max_queue_wait, Duration::from_secs(2));
    assert_eq!(config.upstream_timeout, Duration::from_secs(30));

    Ok(())
}

#[test]
fn from_pairs_should_parse_all_six_configured_environment_variables() -> Result<(), Box<dyn Error>>
{
    let config = GatewayConfig::from_pairs([
        ("GATEKEEP_LISTEN_ADDR", "127.0.0.1:4100"),
        ("GATEKEEP_UPSTREAM_BASE_URL", "http://127.0.0.1:9000"),
        ("GATEKEEP_MAX_ACTIVE_REQUESTS", "8"),
        ("GATEKEEP_MAX_QUEUED_REQUESTS", "0"),
        ("GATEKEEP_MAX_QUEUE_WAIT_MS", "750"),
        ("GATEKEEP_UPSTREAM_TIMEOUT_MS", "15000"),
    ])?;

    assert_eq!(config.listen_addr, "127.0.0.1:4100".parse::<SocketAddr>()?);
    assert_eq!(config.upstream_base_url, "http://127.0.0.1:9000");
    assert_eq!(config.max_active_requests, 8);
    assert_eq!(config.max_queued_requests, 0);
    assert_eq!(config.max_queue_wait, Duration::from_millis(750));
    assert_eq!(config.upstream_timeout, Duration::from_millis(15_000));

    Ok(())
}

#[test]
fn from_pairs_should_reject_invalid_listen_address() {
    let err = GatewayConfig::from_pairs([("GATEKEEP_LISTEN_ADDR", "not-a-socket-addr")])
        .expect_err("invalid GATEKEEP_LISTEN_ADDR must fail validation");
    assert!(
        err.to_string().contains("GATEKEEP_LISTEN_ADDR"),
        "expected error mentioning GATEKEEP_LISTEN_ADDR, got: {err}"
    );
}

#[test]
fn from_pairs_should_reject_invalid_upstream_base_url() {
    let err = GatewayConfig::from_pairs([("GATEKEEP_UPSTREAM_BASE_URL", "ftp://127.0.0.1:8000")])
        .expect_err("non-HTTP upstream URL must fail validation");
    assert!(
        err.to_string().contains("upstream_base_url")
            || err.to_string().contains("GATEKEEP_UPSTREAM_BASE_URL"),
        "expected error mentioning upstream URL, got: {err}"
    );
}

#[test]
fn from_pairs_should_reject_zero_max_active_requests() {
    let err = GatewayConfig::from_pairs([("GATEKEEP_MAX_ACTIVE_REQUESTS", "0")])
        .expect_err("max_active_requests=0 must fail startup validation");
    assert!(
        err.to_string().contains("max_active_requests")
            || err.to_string().contains("GATEKEEP_MAX_ACTIVE_REQUESTS"),
        "expected error mentioning max_active_requests, got: {err}"
    );
}

#[test]
fn from_pairs_should_reject_zero_upstream_timeout() {
    let err = GatewayConfig::from_pairs([("GATEKEEP_UPSTREAM_TIMEOUT_MS", "0")])
        .expect_err("upstream_timeout=0ms must fail validation");
    assert!(
        err.to_string().contains("upstream_timeout")
            || err.to_string().contains("GATEKEEP_UPSTREAM_TIMEOUT_MS"),
        "expected error mentioning upstream_timeout, got: {err}"
    );
}

#[test]
fn from_pairs_should_reject_zero_max_queue_wait() {
    let err = GatewayConfig::from_pairs([("GATEKEEP_MAX_QUEUE_WAIT_MS", "0")])
        .expect_err("max_queue_wait=0ms must fail validation");
    assert!(
        err.to_string().contains("max_queue_wait")
            || err.to_string().contains("GATEKEEP_MAX_QUEUE_WAIT_MS"),
        "expected error mentioning max_queue_wait, got: {err}"
    );
}

#[test]
fn from_pairs_should_reject_non_numeric_duration_values() {
    let err = GatewayConfig::from_pairs([("GATEKEEP_MAX_QUEUE_WAIT_MS", "abc")])
        .expect_err("non-numeric queue wait must fail validation");
    assert!(
        err.to_string().contains("GATEKEEP_MAX_QUEUE_WAIT_MS"),
        "expected error mentioning GATEKEEP_MAX_QUEUE_WAIT_MS, got: {err}"
    );
}

#[test]
fn binary_should_exit_nonzero_at_startup_when_config_is_invalid() -> Result<(), Box<dyn Error>> {
    let output = Command::new(env!("CARGO_BIN_EXE_gatekeep"))
        .env_clear()
        .env("GATEKEEP_MAX_ACTIVE_REQUESTS", "0")
        .output()?;

    assert!(
        !output.status.success(),
        "binary should fail at startup when GATEKEEP_MAX_ACTIVE_REQUESTS=0"
    );
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        stderr.contains("max_active_requests") || stderr.contains("GATEKEEP_MAX_ACTIVE_REQUESTS"),
        "expected startup stderr to mention invalid max_active_requests, got: {stderr:?}"
    );

    Ok(())
}

#[tokio::test]
async fn binary_should_bind_configured_listen_addr_and_serve_health_endpoint()
-> Result<(), Box<dyn Error>> {
    let mut child = Command::new(env!("CARGO_BIN_EXE_gatekeep"))
        .env_clear()
        .env("GATEKEEP_LISTEN_ADDR", "127.0.0.1:0")
        .env("GATEKEEP_UPSTREAM_BASE_URL", "http://127.0.0.1:8000")
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()?;

    let stdout = child.stdout.take().expect("piped stdout");
    let _guard = RunningBinary { child };

    let startup_line = tokio::time::timeout(
        Duration::from_millis(500),
        tokio::task::spawn_blocking(move || {
            let mut reader = BufReader::new(stdout);
            let mut line = String::new();
            reader.read_line(&mut line)?;
            Ok::<_, std::io::Error>(line)
        }),
    )
    .await
    .expect("timed out waiting for gatekeep binary startup line")??;

    let bound_url = startup_line
        .split_whitespace()
        .find(|token| token.starts_with("http://"))
        .unwrap_or_else(|| {
            panic!("expected startup line containing bound http:// URL, got: {startup_line:?}")
        });

    let client = reqwest::Client::builder().no_proxy().build()?;
    let response = client.get(format!("{bound_url}/health")).send().await?;

    assert_eq!(response.status(), reqwest::StatusCode::OK);
    let body: Value = response.json().await?;
    assert_eq!(body, json!({ "status": "ok" }));

    Ok(())
}
