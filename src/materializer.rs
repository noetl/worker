//! CQRS event materializer — the durable `noetl.event` writer
//! ([noetl/ai-meta#103](https://github.com/noetl/ai-meta/issues/103)).
//!
//! ## Why this is a worker consume-loop and not a playbook
//!
//! Under `NOETL_EVENT_INGEST_PUBLISH_ONLY` the server stops writing
//! `noetl.event` synchronously and publishes every event to the
//! `noetl_events` JetStream stream instead; a drainer becomes the **sole**
//! writer. The drainer must do **ack-after-materialize**: ack a stream
//! message only AFTER its row is durably in `noetl.event`, so a transient
//! failure between drain and write redelivers the batch instead of losing it.
//!
//! The original drainer was the `system/event_materializer` playbook, which
//! acked **on fetch** (`ack: on_success`) — the durability hole this module
//! closes. The playbook step model can't hold an ack handle across the
//! drain→build→project steps cleanly: the handles (one per message) would
//! ride through playbook state across atomic blocks on different pods, where a
//! batch over the inline-context budget gets staged to the result store as a
//! `_ref` (the documented `{{ drain_events.count }}` stall), and concurrent
//! cron-triggered drains split batches. A single in-process loop has none of
//! that: it owns the consumer, drains a bounded batch with **deferred ack**
//! ([`AckMode::Defer`]), POSTs `events/project`, and acks **only on 2xx**.
//! On any failure it leaves the batch un-acked → JetStream redelivers after
//! the consumer's ack-wait. Serial by construction, so ordering holds and no
//! batch is split; idempotent `events/project` (`ON CONFLICT`) makes the
//! redelivery path a no-op double-write, never a duplicate row.
//!
//! Per [`data-access-boundary.md`](https://github.com/noetl/ai-meta/blob/main/agents/rules/data-access-boundary.md)
//! the loop never touches `noetl.*` directly — it drains a NATS stream and
//! writes through the server's `POST /api/internal/events/project` API.
//!
//! Opt-in: spawned only when `NOETL_MATERIALIZER_ENABLED` is truthy (set on
//! the system worker pool). Default off — every other worker is unaffected.

use std::time::{Duration, Instant};

use anyhow::{anyhow, Context, Result};
use noetl_tools::tools::source::{AckDisposition, AckMode, PollOptions, SourceClient};
use noetl_tools::tools::{build_source, SubscriptionConfig};
use noetl_tools::ExecutionContext;

use crate::config::WorkerConfig;

/// JetStream stream the server publishes events to (mirror of the server's
/// `EVENT_STREAM`).
pub const EVENT_STREAM: &str = "noetl_events";

/// Durable pull consumer the materializer drains. The server ensures this
/// consumer (ack-explicit) at startup; the loop is a pure consumer of it.
pub const MATERIALIZER_CONSUMER: &str = "noetl_materializer";

/// Default bounded-drain batch. Kept well under the source cap; ack-after
/// -materialize means a larger batch only widens the redelivery blast radius
/// on a failure, so we stay modest.
const DEFAULT_BATCH: u32 = 200;
/// Default bounded-drain wait.
const DEFAULT_TIMEOUT_MS: u64 = 2_000;
/// Sleep when a drain comes back empty — keeps the idle loop off the CPU
/// without adding meaningful materialization latency.
const DEFAULT_IDLE_SLEEP_MS: u64 = 500;
/// Backoff after a project failure before the next drain attempt. The real
/// redelivery delay is the consumer's ack-wait; this just avoids hot-looping
/// against a down server.
const DEFAULT_ERROR_BACKOFF_MS: u64 = 2_000;

/// Resolved materializer configuration.
pub struct MaterializerConfig {
    /// NATS connection (creds parsed out of the worker's `NATS_URL`).
    pub nats_url: String,
    pub nats_user: Option<String>,
    pub nats_password: Option<String>,
    /// Stream + durable consumer to drain.
    pub stream: String,
    pub consumer: String,
    /// Control-plane base URL for `events/project`.
    pub server_url: String,
    /// Bearer for the internal API. Passed in from startup; this config does
    /// not read `NOETL_INTERNAL_API_TOKEN` from the environment.
    pub internal_token: crate::secrets::internal_token::InternalApiToken,
    pub batch: u32,
    pub timeout_ms: u64,
    pub idle_sleep: Duration,
    pub error_backoff: Duration,
    /// noetl/ai-meta#212 T3 — which transport this materializer drains.
    /// `NOETL_MATERIALIZER_SOURCE`: `nats` (default) or `ehdb`. Independent of
    /// the server's `NOETL_EVENT_BUS` publish mode on purpose, so a consumer can
    /// be cut over one at a time while publish stays in `shadow`.
    pub source_mode: crate::event_bus::EventSourceMode,
    /// `NOETL_EVENT_BUS_CLAIM_ADDR` — the events feed's group-claim address.
    pub event_claim_addr: Option<String>,

    /// Chaos / validation knob: fail (skip the POST + leave the batch
    /// un-acked) the first N non-empty cycles, to exercise the redelivery
    /// path deterministically. `NOETL_MATERIALIZER_FAULT_FAIL_FIRST`, default
    /// 0 (disabled). Never set in production.
    pub fault_fail_first: u32,
}

/// True when `NOETL_MATERIALIZER_ENABLED` is set to a truthy value.
pub fn enabled() -> bool {
    matches!(
        std::env::var("NOETL_MATERIALIZER_ENABLED")
            .unwrap_or_default()
            .trim()
            .to_ascii_lowercase()
            .as_str(),
        "1" | "true" | "yes" | "on"
    )
}

impl MaterializerConfig {
    /// Build the config from the worker config + env. Returns `Ok(None)` when
    /// the materializer is disabled; `Err` when it's enabled but missing a
    /// hard requirement (the internal token), so a misconfigured system pool
    /// fails loud instead of silently not materializing.
    ///
    /// `internal_token` is the value startup scrubbed out of the environment.
    /// `None` — unset, empty, or whitespace-only — is the same missing token
    /// the projector rejects, via [`crate::secrets::internal_token::require`].
    /// An invalid header value never reaches here: startup already returned
    /// that error.
    pub fn from_env(
        worker: &WorkerConfig,
        internal_token: Option<&crate::secrets::internal_token::InternalApiToken>,
    ) -> Result<Option<Self>> {
        if !enabled() {
            return Ok(None);
        }

        let internal_token = crate::secrets::internal_token::require(internal_token).context(
            "NOETL_MATERIALIZER_ENABLED is set but NOETL_INTERNAL_API_TOKEN is empty — \
             the materializer needs it to call /api/internal/events/project",
        )?;

        let (nats_url, nats_user, nats_password) = parse_nats_credentials(&worker.nats_url);

        let batch = env_u32("NOETL_MATERIALIZER_BATCH", DEFAULT_BATCH).clamp(1, 1000);
        let timeout_ms = env_u64("NOETL_MATERIALIZER_TIMEOUT_MS", DEFAULT_TIMEOUT_MS);
        let idle_sleep = Duration::from_millis(env_u64(
            "NOETL_MATERIALIZER_IDLE_SLEEP_MS",
            DEFAULT_IDLE_SLEEP_MS,
        ));
        let error_backoff = Duration::from_millis(env_u64(
            "NOETL_MATERIALIZER_ERROR_BACKOFF_MS",
            DEFAULT_ERROR_BACKOFF_MS,
        ));
        let fault_fail_first = env_u32("NOETL_MATERIALIZER_FAULT_FAIL_FIRST", 0);

        Ok(Some(Self {
            nats_url,
            nats_user,
            nats_password,
            stream: std::env::var("NOETL_MATERIALIZER_STREAM")
                .unwrap_or_else(|_| EVENT_STREAM.to_string()),
            consumer: std::env::var("NOETL_MATERIALIZER_CONSUMER")
                .unwrap_or_else(|_| MATERIALIZER_CONSUMER.to_string()),
            server_url: worker.server_url.trim_end_matches('/').to_string(),
            internal_token,
            batch,
            timeout_ms,
            idle_sleep,
            error_backoff,
            fault_fail_first,
            source_mode: crate::event_bus::EventSourceMode::from_env_strict(
                "NOETL_MATERIALIZER_SOURCE",
            )?,
            event_claim_addr: std::env::var("NOETL_EVENT_BUS_CLAIM_ADDR")
                .ok()
                .map(|v| v.trim().to_string())
                .filter(|s| !s.is_empty()),
        }))
    }

    /// The `SubscriptionConfig` the `noetl_tools` NATS source is built from.
    fn source_config(&self) -> Result<SubscriptionConfig> {
        let mut cfg = serde_json::Map::new();
        cfg.insert("source".into(), serde_json::json!("nats"));
        cfg.insert("url".into(), serde_json::json!(self.nats_url));
        if let Some(u) = &self.nats_user {
            cfg.insert("user".into(), serde_json::json!(u));
        }
        if let Some(p) = &self.nats_password {
            cfg.insert("password".into(), serde_json::json!(p));
        }
        cfg.insert("stream".into(), serde_json::json!(self.stream));
        cfg.insert("consumer".into(), serde_json::json!(self.consumer));
        serde_json::from_value(serde_json::Value::Object(cfg))
            .context("materializer source config invalid")
    }
}

impl std::fmt::Debug for MaterializerConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        // The NATS password is a credential that rides along in this struct.
        // Debug of the token is the audit target; printing the password beside
        // a redacted token would defeat the point of the impl.
        let nats_password = self.nats_password.as_ref().map(|_| "[REDACTED]");
        f.debug_struct("MaterializerConfig")
            .field("nats_url", &self.nats_url)
            .field("nats_user", &self.nats_user)
            .field("nats_password", &nats_password)
            .field("stream", &self.stream)
            .field("consumer", &self.consumer)
            .field(
                "server_url",
                &crate::scrub::redact_url_for_log(&self.server_url),
            )
            .field("internal_token", &self.internal_token)
            .field("batch", &self.batch)
            .field("timeout_ms", &self.timeout_ms)
            .field("idle_sleep", &self.idle_sleep)
            .field("error_backoff", &self.error_backoff)
            .field("source_mode", &self.source_mode)
            .field("event_claim_addr", &self.event_claim_addr)
            .field("fault_fail_first", &self.fault_fail_first)
            .finish()
    }
}

/// Spawn the materializer loop, returning the join handle so the worker can
/// `abort()` it on shutdown.
pub fn spawn(config: MaterializerConfig) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        if let Err(e) = run_loop(config).await {
            tracing::error!(error = %crate::scrub::error_for_log(e.as_ref()), "materializer loop exited with error");
        }
    })
}

/// The drain → project → ack loop. Runs forever; the worker aborts it on
/// shutdown.
async fn run_loop(config: MaterializerConfig) -> Result<()> {
    if config.source_mode.is_ehdb() {
        return run_loop_ehdb(config).await;
    }
    run_loop_nats(config).await
}

/// The EHDB-sourced drain: same project → ack commit point as the NATS loop,
/// over a named durable group on the events feed instead of a JetStream
/// consumer.
///
/// Deliberately a sibling function rather than a generic over the two sources.
/// The loops share their *contract* (drain → project → ack only on 2xx) but not
/// their mechanics — poll options, ack handles and error taxonomy all differ —
/// and threading a trait through would have obscured the one line that actually
/// matters here: the batch is acked ONLY after `events/project` returns 2xx, so
/// How long a materializer HTTP call may take before it is abandoned.
///
/// ⚠ `test_http()` has **no timeout at all**, and both drain loops
/// used one. A control-plane that accepts the connection and then stalls would
/// park the loop forever: no completion, no error, no retry — the drain simply
/// stops, and because it is a background task nothing reports it. Projections
/// then fall behind silently, which is the failure this codebase keeps paying
/// for (see noetl/worker#316's symptom profile).
///
/// ⚠⚠ Deliberately generous rather than matching the control-plane client's 30s.
/// `project` posts a whole batch, and a timeout shorter than a legitimate slow
/// batch would convert a working-but-slow drain into a failing one — trading an
/// unbounded hang for manufactured errors. Five minutes is far above any healthy
/// projection POST and still bounded, so a genuine stall now fails and retries
/// instead of wedging.
const MATERIALIZER_HTTP_TIMEOUT: Duration = Duration::from_secs(300);

/// A bounded HTTP client for the drain loops.
fn materializer_http() -> Result<reqwest::Client> {
    reqwest::Client::builder()
        .timeout(MATERIALIZER_HTTP_TIMEOUT)
        .build()
        .map_err(|e| anyhow!("materializer: could not build HTTP client: {e}"))
}

/// a crash mid-batch redelivers rather than losing rows from the durable log.
async fn run_loop_ehdb(config: MaterializerConfig) -> Result<()> {
    let claim_addr = config.event_claim_addr.clone().ok_or_else(|| {
        anyhow!("NOETL_MATERIALIZER_SOURCE=ehdb requires NOETL_EVENT_BUS_CLAIM_ADDR")
    })?;
    let member = member_id(&config.consumer);
    let source = crate::event_bus::EhdbGroupSource::connect(
        claim_addr.clone(),
        config.consumer.clone(),
        crate::event_bus::ALL_EVENTS_FILTER.to_string(),
        member,
        (config.batch as usize).max(1),
    )
    .await?;
    let http = materializer_http()?;
    let project_url = format!("{}/api/internal/events/project", config.server_url);
    let dead_letter_url = format!("{}/api/internal/events/dead-letter", config.server_url);

    tracing::info!(
        %claim_addr,
        group = %config.consumer,
        batch = config.batch,
        "CQRS event materializer started on the EHDB events feed (ack-after-materialize)"
    );

    let poll_timeout = Duration::from_millis(config.timeout_ms);
    let mut faults_remaining = config.fault_fail_first;

    loop {
        let cycle_start = Instant::now();
        let drained_batch = source.poll(config.batch as usize, poll_timeout).await;
        let drained = drained_batch.len();
        if drained == 0 {
            if source.is_finished() {
                return Err(anyhow!(
                    "events-feed claim task exited; materializer cannot drain"
                ));
            }
            tokio::time::sleep(config.idle_sleep).await;
            continue;
        }

        let payloads: Vec<serde_json::Value> =
            drained_batch.iter().map(|d| d.payload.clone()).collect();
        let sort_keys: Vec<u64> = drained_batch.iter().map(|d| d.sort_key).collect();
        let (events, skipped) = build_envelopes_from_payloads(&payloads);
        if skipped > 0 {
            crate::metrics::record_materializer_skipped(skipped as u64);
            tracing::warn!(
                skipped,
                drained,
                "materializer skipped messages with no event_id (not materializable)"
            );
        }

        if faults_remaining > 0 {
            faults_remaining -= 1;
            crate::metrics::record_materializer_project_error();
            tracing::warn!(
                drained,
                faults_remaining,
                "materializer FAULT-INJECT: skipping project + ack; batch will redeliver"
            );
            tokio::time::sleep(config.error_backoff).await;
            continue;
        }

        if events.is_empty() {
            // Nothing materializable — ack to advance the cursor, else the same
            // batch poison-loops forever.
            if let Err(error) = source.ack(&sort_keys).await {
                crate::metrics::record_materializer_ack_failed("non_event_batch");
                tracing::warn!(%error, "materializer ack failed on a non-event batch");
            }
            continue;
        }

        match project(&http, &project_url, &config.internal_token, &events).await {
            Ok((projected, duplicates)) => {
                let acked = match source.ack(&sort_keys).await {
                    Ok(n) => n,
                    Err(error) => {
                        // The rows ARE durable; only the ack failed. Those
                        // records redeliver and `events/project` dedupes them by
                        // event_id, so this costs a repeat, never a row.
                        crate::metrics::record_materializer_ack_failed("after_project");
                        tracing::warn!(%error, "materializer ack failed after a durable project");
                        0
                    }
                };
                tracing::debug!(
                    drained,
                    projected,
                    duplicates,
                    acked,
                    executions = distinct_execution_ids(&events).len(),
                    "materializer cycle (ehdb): drained → projected → acked"
                );
                crate::metrics::record_materializer_cycle(
                    drained as u64,
                    projected as u64,
                    duplicates as u64,
                    acked as u64,
                    cycle_start.elapsed().as_secs_f64(),
                );
            }
            Err(e) => {
                crate::metrics::record_materializer_project_error();
                // A deterministic constraint rejection cannot be retried out of
                // existence: it holds the head of the ordered drain for ever and
                // every other execution's events queue behind it.  Isolate the
                // offenders, land their healthy neighbours, park the offenders,
                // then ack so the cursor advances.
                let salvage = salvage_rejected_batch(
                    &http,
                    &project_url,
                    &config.internal_token,
                    &events,
                    &e.to_string(),
                )
                .await;
                // The ack is gated on a CONFIRMED durable row: acking removes the
                // event from the stream, so the dead-letter row is its only
                // remaining copy.  A park that cannot be confirmed leaves the batch
                // in flight — the drain stays blocked, which is the right trade
                // against dropping a durable event with nowhere to land.
                if salvage.ackable
                    && park_dead_lettered(
                        &http,
                        &dead_letter_url,
                        &config.internal_token,
                        &salvage.poison,
                        &config.consumer,
                    )
                    .await
                {
                    if let Err(error) = source.ack(&sort_keys).await {
                        crate::metrics::record_materializer_ack_failed("after_dead_letter");
                        tracing::warn!(%error, "materializer ack failed after dead-lettering");
                    }
                    continue;
                }
                // DO NOT ack — the batch redelivers after ack_wait. No row lost.
                tracing::warn!(
                    drained,
                    error = %crate::scrub::error_for_log(e.as_ref()),
                    "materializer project failed; batch NOT acked, will redeliver"
                );
                tokio::time::sleep(config.error_backoff).await;
            }
        }
    }
}

/// Stable non-zero member id for a group member, derived from the group name.
fn member_id(name: &str) -> u32 {
    use std::hash::{Hash, Hasher};
    let mut h = std::collections::hash_map::DefaultHasher::new();
    name.hash(&mut h);
    (h.finish() as u32) | 1
}

/// The NATS-sourced drain — unchanged.
async fn run_loop_nats(config: MaterializerConfig) -> Result<()> {
    let source = build_source(&config.source_config()?, &ExecutionContext::default())
        .map_err(|e| anyhow!("materializer build_source failed: {e}"))?;
    let http = materializer_http()?;
    let project_url = format!("{}/api/internal/events/project", config.server_url);
    let dead_letter_url = format!("{}/api/internal/events/dead-letter", config.server_url);

    tracing::info!(
        stream = %config.stream,
        consumer = %config.consumer,
        batch = config.batch,
        server_url = %crate::scrub::redact_url_for_log(&config.server_url),
        fault_fail_first = config.fault_fail_first,
        "CQRS event materializer started (ack-after-materialize, deferred ack)"
    );

    // Deferred ack: poll does NOT ack; we ack only after events/project 2xx.
    let opts = PollOptions::new(Some(config.batch), Some(config.timeout_ms), AckMode::Defer);
    let mut faults_remaining = config.fault_fail_first;

    loop {
        let cycle_start = Instant::now();

        let outcome = match source.poll(&opts).await {
            Ok(o) => o,
            Err(e) => {
                crate::metrics::record_materializer_drain_failed();
                tracing::warn!(error = %crate::scrub::error_for_log(&e), "materializer drain failed; backing off");
                tokio::time::sleep(config.error_backoff).await;
                continue;
            }
        };

        let drained = outcome.messages.len();
        if drained == 0 {
            tokio::time::sleep(config.idle_sleep).await;
            continue;
        }

        let (events, skipped) = build_envelopes(&outcome.messages);
        if skipped > 0 {
            crate::metrics::record_materializer_skipped(skipped as u64);
            tracing::warn!(
                skipped,
                drained,
                "materializer skipped messages with no event_id (not materializable)"
            );
        }

        // Chaos hook: simulate a transient project failure BEFORE the ack so
        // the redelivery path can be exercised deterministically. The batch is
        // left un-acked → JetStream redelivers after ack-wait.
        if faults_remaining > 0 {
            faults_remaining -= 1;
            crate::metrics::record_materializer_project_error();
            tracing::warn!(
                drained,
                faults_remaining,
                "materializer FAULT-INJECT: skipping project + ack; batch will redeliver"
            );
            tokio::time::sleep(config.error_backoff).await;
            continue;
        }

        if events.is_empty() {
            // Nothing materializable in this batch — ack to advance the cursor
            // (leaving them un-acked would poison-loop forever).
            dispose(
                &*source,
                &outcome.ack_ids,
                AckDisposition::Ack,
                "non-event batch",
            )
            .await;
            continue;
        }

        match project(&http, &project_url, &config.internal_token, &events).await {
            Ok((projected, duplicates)) => {
                // Ack ONLY now that the rows are durable. This is the
                // ack-after-materialize commit point.
                let report = source
                    .ack(&outcome.ack_ids, AckDisposition::Ack)
                    .await
                    .unwrap_or_default();
                if !report.is_clean() {
                    crate::metrics::record_materializer_ack_failed("per_handle");
                    tracing::warn!(
                        errors = ?report.errors,
                        "materializer ack reported per-handle errors"
                    );
                }
                let execution_ids = distinct_execution_ids(&events);
                tracing::debug!(
                    drained,
                    projected,
                    duplicates,
                    acked = report.disposed,
                    executions = execution_ids.len(),
                    "materializer cycle: drained → projected → acked"
                );
                crate::metrics::record_materializer_cycle(
                    drained as u64,
                    projected as u64,
                    duplicates as u64,
                    report.disposed as u64,
                    cycle_start.elapsed().as_secs_f64(),
                );
            }
            Err(e) => {
                crate::metrics::record_materializer_project_error();
                // See the EHDB drain above: a deterministic constraint rejection
                // parks the ordered drain for ever unless it is isolated.
                let salvage = salvage_rejected_batch(
                    &http,
                    &project_url,
                    &config.internal_token,
                    &events,
                    &e.to_string(),
                )
                .await;
                // Same durability gate as the EHDB drain above.
                if salvage.ackable
                    && park_dead_lettered(
                        &http,
                        &dead_letter_url,
                        &config.internal_token,
                        &salvage.poison,
                        &config.consumer,
                    )
                    .await
                {
                    dispose(
                        &*source,
                        &outcome.ack_ids,
                        AckDisposition::Ack,
                        "dead-lettered batch",
                    )
                    .await;
                    continue;
                }
                // DO NOT ack — the batch stays in-flight and redelivers after
                // the consumer's ack-wait. No event is lost.
                tracing::warn!(
                    drained,
                    error = %crate::scrub::error_for_log(e.as_ref()),
                    "materializer project failed; batch NOT acked, will redeliver"
                );
                tokio::time::sleep(config.error_backoff).await;
            }
        }
    }
}

/// Map drained stream messages to `events/project` envelopes.
///
/// Each `noetl_events` payload is the published `to_jsonb(event_row)` shape;
/// the envelope reads typed fields and flattens the rest. The only transform
/// is `created_at → timestamp` (the envelope's typed time field) so the
/// materialized row keeps its original time. Messages whose payload isn't an
/// object or carries no `event_id` are not materializable and are dropped
/// (counted in the returned `skipped`).
fn build_envelopes(
    messages: &[noetl_tools::tools::source::PolledMessage],
) -> (Vec<serde_json::Value>, usize) {
    let payloads: Vec<serde_json::Value> = messages.iter().map(|m| m.data.clone()).collect();
    build_envelopes_from_payloads(&payloads)
}

/// The transport-independent half of [`build_envelopes`]: map raw payloads to
/// `events/project` envelopes.
///
/// Split out so the EHDB feed drain shares the EXACT same envelope construction
/// as the NATS drain. That identity is what makes the shadow comparison
/// meaningful — if the two transports built envelopes differently, a parity
/// check would be comparing the adapters, not the buses.
fn build_envelopes_from_payloads(
    payloads: &[serde_json::Value],
) -> (Vec<serde_json::Value>, usize) {
    let mut events = Vec::with_capacity(payloads.len());
    let mut skipped = 0usize;
    for data in payloads {
        // `data` may already be a JSON object, or a string holding JSON.
        let obj = match data {
            serde_json::Value::Object(_) => Some(data.clone()),
            serde_json::Value::String(s) => serde_json::from_str::<serde_json::Value>(s).ok(),
            _ => None,
        };
        let Some(serde_json::Value::Object(mut map)) = obj else {
            skipped += 1;
            continue;
        };
        if map.get("event_id").map(|v| v.is_null()).unwrap_or(true) {
            skipped += 1;
            continue;
        }
        if !map.contains_key("timestamp") {
            if let Some(created) = map.remove("created_at") {
                map.insert("timestamp".into(), created);
            }
        }
        events.push(serde_json::Value::Object(map));
    }
    (events, skipped)
}

/// Distinct `execution_id`s in a batch — for the debug correlation line.
fn distinct_execution_ids(events: &[serde_json::Value]) -> Vec<i64> {
    let mut ids: Vec<i64> = events
        .iter()
        .filter_map(|e| e.get("execution_id").and_then(|v| v.as_i64()))
        .collect();
    ids.sort_unstable();
    ids.dedup();
    ids
}

/// POST one batch to `events/project`. Returns `(projected, duplicates)`.
/// Is `NOETL_MATERIALIZER_DEAD_LETTER` on?
///
/// Default OFF, for the same reason poison-command dead-lettering is
/// (noetl/ai-meta#249): enabling it changes DELIVERY GUARANTEES.  An event that
/// would have been redelivered for ever is instead acked and parked.  That is
/// the point — one un-insertable event holds the head of the ordered drain and
/// every other execution's `command.completed` queues behind it — but it is a
/// semantics change and must be a deliberate flip, not a side effect of a
/// deploy.
fn dead_letter_enabled() -> bool {
    matches!(
        std::env::var("NOETL_MATERIALIZER_DEAD_LETTER")
            .unwrap_or_default()
            .trim()
            .to_ascii_lowercase()
            .as_str(),
        "1" | "true" | "yes" | "on"
    )
}

/// Does this `events/project` error mean the server will NEVER accept this
/// payload, however many times it is redelivered?
///
/// Deliberately narrow: only Postgres constraint rejections, which are a pure
/// function of the row.  Everything else — connection resets, timeouts, 5xx
/// without a constraint, pool exhaustion — is transient and MUST keep today's
/// redelivery, because acking it would lose an event that a retry would have
/// landed.
///
/// The case that motivated this: `noetl.event.catalog_id` is
/// `NOT NULL REFERENCES noetl.catalog(catalog_id)` and there is no
/// `catalog_id = 0` row, so an event emitted with a zero catalog_id is
/// permanently un-insertable.  Five such `playbook.failed` events from
/// 2026-09-24 were still looping three days later (120k project errors across
/// two shards, 271s of projection lag on a 22s playbook).
fn is_permanent_rejection(error: &str) -> bool {
    const FATAL: &[&str] = &[
        "violates foreign key constraint",
        "violates check constraint",
        "violates not-null constraint",
        "violates unique constraint",
        "invalid input syntax",
        "value too long for type",
        "numeric field overflow",
    ];
    FATAL.iter().any(|needle| error.contains(needle))
}

/// What a salvage attempt concluded about a rejected batch.
#[derive(Debug, Default)]
struct Salvage {
    /// Events the server will never accept, each with the reason it gave.
    poison: Vec<(serde_json::Value, String)>,
    /// True only when every non-poison event in the batch is now durable, so
    /// the batch's handles may be acked without losing anything.
    ackable: bool,
}

/// Split a rejected batch into "will never land" and "landed on retry".
///
/// A batch is posted as one unit, so a single un-insertable event fails the
/// whole batch and takes its healthy neighbours down with it.  On a permanent
/// rejection we re-post each event ALONE: the healthy ones become durable, the
/// poison ones name themselves.  Only then may the batch be acked.
///
/// Bails out (`ackable: false`, no poison reported) the moment a single-event
/// post fails transiently — a flaky server mid-salvage must not be read as
/// "this event is poison", and leaving the batch un-acked is always safe.
async fn salvage_rejected_batch(
    http: &reqwest::Client,
    url: &str,
    token: &str,
    events: &[serde_json::Value],
    first_error: &str,
) -> Salvage {
    if !dead_letter_enabled() || !is_permanent_rejection(first_error) {
        return Salvage::default();
    }
    let mut poison = Vec::new();
    for event in events {
        match project(http, url, token, std::slice::from_ref(event)).await {
            Ok(_) => {}
            Err(e) => {
                let reason = e.to_string();
                if is_permanent_rejection(&reason) {
                    poison.push((event.clone(), reason));
                } else {
                    // Transient failure while isolating.  Everything stays
                    // in-flight and redelivers; we conclude nothing.
                    tracing::warn!(
                        error = %reason,
                        "materializer salvage aborted on a transient error; batch stays un-acked"
                    );
                    return Salvage::default();
                }
            }
        }
    }
    Salvage {
        poison,
        ackable: true,
    }
}

/// Park the poison in `noetl.event_dead_letter` and report whether EVERY event is
/// confirmed durable, which is the only condition under which the caller may ack.
///
/// Acking removes the event from the durable stream, so the dead-letter row
/// becomes its only remaining copy.  This is therefore a MOVE, not a delete, and
/// the order is load-bearing: write, have the server read the row back after its
/// commit, and only then ack.  A partial or unconfirmed result returns `false`
/// and the caller leaves the batch in flight — the drain stays blocked, which is
/// the correct trade against dropping a durable event with no landing spot.
///
/// The full payload is ALSO logged at ERROR, as a second independent record.
async fn park_dead_lettered(
    http: &reqwest::Client,
    dead_letter_url: &str,
    token: &str,
    poison: &[(serde_json::Value, String)],
    parked_by: &str,
) -> bool {
    if poison.is_empty() {
        return true;
    }
    // Log first: if the POST or the process dies here, the payload is still on
    // record, and nothing has been acked yet.
    for (event, reason) in poison {
        tracing::error!(
            event_id = ?event.get("event_id"),
            execution_id = ?event.get("execution_id"),
            event_type = ?event.get("event_type"),
            reason = %reason,
            payload = %event,
            "Poison event being parked to dead-letter: events/project rejected it with a \
             deterministic constraint violation, so redelivery can only fail again while \
             it holds the head of the ordered drain.  Full payload logged above; the \
             stream message is acked ONLY once the durable row is confirmed."
        );
    }

    let rows: Vec<serde_json::Value> = poison
        .iter()
        .map(|(event, reason)| {
            serde_json::json!({
                "execution_id": as_i64(event.get("execution_id")),
                "event_id": as_i64(event.get("event_id")),
                "catalog_id": as_i64(event.get("catalog_id")),
                "event_type": event.get("event_type").and_then(|v| v.as_str()),
                "node_name": event.get("node_name").and_then(|v| v.as_str()),
                "reason": reason,
                "payload": event,
                "parked_by": parked_by,
            })
        })
        .collect();

    let resp = match http
        .post(dead_letter_url)
        .bearer_auth(token)
        .json(&serde_json::json!({ "events": rows }))
        .send()
        .await
    {
        Ok(r) => r,
        Err(e) => {
            crate::metrics::record_materializer_dead_letter_unconfirmed();
            tracing::error!(
                error = %crate::scrub::error_for_log(&e),
                count = poison.len(),
                "dead-letter POST failed — NOT acking.  The drain stays blocked, which is \
                 correct: an un-ackable event must never be dropped without a landing spot."
            );
            return false;
        }
    };
    let status = resp.status();
    let body = resp.text().await.unwrap_or_default();
    if !status.is_success() {
        crate::metrics::record_materializer_dead_letter_unconfirmed();
        tracing::error!(
            status = status.as_u16(),
            body = %body,
            count = poison.len(),
            "dead-letter sink refused the rows — NOT acking."
        );
        return false;
    }
    // The sink reports per-event durability from a post-commit read-back.  Only a
    // full confirmation lets the whole batch be acked; anything less and we leave
    // it in flight rather than guess which message is safe to drop.
    let confirmed = serde_json::from_str::<serde_json::Value>(&body)
        .ok()
        .and_then(|v| v.get("durable").and_then(|d| d.as_u64()))
        .unwrap_or(0) as usize;
    if confirmed != poison.len() {
        crate::metrics::record_materializer_dead_letter_unconfirmed();
        tracing::error!(
            confirmed,
            requested = poison.len(),
            body = %body,
            "dead-letter sink could not confirm every row durable — NOT acking."
        );
        return false;
    }
    for _ in poison {
        crate::metrics::record_materializer_dead_lettered();
    }
    tracing::warn!(
        parked = poison.len(),
        "poison parked to noetl.event_dead_letter and confirmed durable; acking the \
         stream messages so the ordered drain can advance"
    );
    true
}

/// Read a JSON field that may be a number or a numeric string (the stream shape
/// uses both for snowflake ids, depending on producer).
fn as_i64(v: Option<&serde_json::Value>) -> Option<i64> {
    match v {
        Some(serde_json::Value::Number(n)) => n.as_i64(),
        Some(serde_json::Value::String(s)) => s.parse::<i64>().ok(),
        _ => None,
    }
}

async fn project(
    http: &reqwest::Client,
    url: &str,
    token: &str,
    events: &[serde_json::Value],
) -> Result<(i64, i64)> {
    let resp = http
        .post(url)
        .bearer_auth(token)
        .json(&serde_json::json!({ "events": events }))
        .send()
        .await
        .map_err(reqwest::Error::without_url)
        .context("events/project request failed")?;
    let status = resp.status();
    if !status.is_success() {
        let body = resp.text().await.unwrap_or_default();
        return Err(anyhow!("events/project HTTP {}: {}", status.as_u16(), body));
    }
    let parsed: serde_json::Value = resp
        .json()
        .await
        .map_err(reqwest::Error::without_url)
        .context("events/project decode")?;
    let projected = parsed
        .get("projected")
        .and_then(|v| v.as_i64())
        .unwrap_or(0);
    let duplicates = parsed
        .get("duplicates")
        .and_then(|v| v.as_i64())
        .unwrap_or(0);
    Ok((projected, duplicates))
}

/// Dispose a set of handles, logging (not failing the loop) on error.
async fn dispose(
    source: &dyn SourceClient,
    ack_ids: &[String],
    disposition: AckDisposition,
    reason: &str,
) {
    if ack_ids.is_empty() {
        return;
    }
    match source.ack(ack_ids, disposition).await {
        Ok(report) if report.is_clean() => {}
        Ok(report) => {
            tracing::warn!(reason, errors = ?report.errors, "materializer dispose partial")
        }
        Err(e) => {
            tracing::warn!(reason, error = %crate::scrub::error_for_log(&e), "materializer dispose failed")
        }
    }
}

/// Parse user/password out of a `nats://user:pass@host` URL, returning the
/// URL with the userinfo stripped (`async_nats::connect` ignores inline creds,
/// so they must be passed explicitly). Env `NATS_USER`/`NATS_PASSWORD` take
/// precedence (matching the worker's command-source convention).
pub(crate) fn parse_nats_credentials(nats_url: &str) -> (String, Option<String>, Option<String>) {
    let env_user = std::env::var("NATS_USER").ok().filter(|s| !s.is_empty());
    let env_pass = std::env::var("NATS_PASSWORD")
        .ok()
        .filter(|s| !s.is_empty());
    if let (Some(u), Some(p)) = (&env_user, &env_pass) {
        let clean = strip_userinfo(nats_url);
        return (clean, Some(u.clone()), Some(p.clone()));
    }
    match url::Url::parse(nats_url) {
        Ok(parsed) if !parsed.username().is_empty() && parsed.password().is_some() => {
            let user = urlencoding::decode(parsed.username())
                .map(|c| c.into_owned())
                .unwrap_or_else(|_| parsed.username().to_string());
            let pass = parsed.password().unwrap_or("");
            let pass = urlencoding::decode(pass)
                .map(|c| c.into_owned())
                .unwrap_or_else(|_| pass.to_string());
            (strip_userinfo(nats_url), Some(user), Some(pass))
        }
        // Password-only userinfo (`nats://:secret@host`) has an empty username,
        // so the branch above does not take it. Still drop the userinfo before
        // the string is handed to async-nats: its handshake-timeout log prints
        // the dial URL at DEBUG, and CONNECT does not read URL userinfo.
        _ => (strip_userinfo(nats_url), None, None),
    }
}

/// Drop the `user:pass@` portion of a NATS URL, including a password with an
/// empty username (`nats://:secret@host`).
///
/// Connect semantics are otherwise unchanged: a value that does not parse is
/// returned as given (callers still fail the dial on it), and a URL with no
/// userinfo is returned as given.
pub(crate) fn strip_userinfo(nats_url: &str) -> String {
    match url::Url::parse(nats_url) {
        Ok(mut u) if !u.username().is_empty() || u.password().is_some() => {
            let _ = u.set_username("");
            let _ = u.set_password(None);
            u.to_string()
        }
        _ => nats_url.to_string(),
    }
}

pub(crate) fn env_u32(key: &str, default: u32) -> u32 {
    std::env::var(key)
        .ok()
        .and_then(|s| s.trim().parse::<u32>().ok())
        .unwrap_or(default)
}

pub(crate) fn env_u64(key: &str, default: u64) -> u64 {
    std::env::var(key)
        .ok()
        .and_then(|s| s.trim().parse::<u64>().ok())
        .unwrap_or(default)
}

#[cfg(test)]
mod tests {

    /// A bounded HTTP client for these tests.
    ///
    /// `test_http()` has no timeout at all, and
    /// `tests/http_clients_are_bounded.rs` rejects it on purpose. That guard is
    /// right about test code too: `an_unconfirmed_park_must_never_permit_the_ack`
    /// deliberately points at an unreachable port, and without a bound a hang
    /// there would surface as a stuck CI job rather than a failed assertion.
    fn test_http() -> reqwest::Client {
        reqwest::Client::builder()
            .timeout(Duration::from_secs(5))
            .build()
            .expect("test client builds")
    }

    // ---------------------------------------------------------------------
    // Poison-batch escape (the 2026-09-27 prod stall).
    //
    // Five `playbook.failed` events emitted with `catalog_id = 0` on
    // 2026-09-24 were STILL being redelivered three days later:
    // `noetl.event.catalog_id` is `NOT NULL REFERENCES noetl.catalog(catalog_id)`
    // and no `catalog_id = 0` row exists, so `events/project` returned 500 for
    // every batch that carried one.  The materializer never acks a failed
    // batch, so the head of the ordered drain never moved: 120,545 project
    // errors against 24,888 successes across the two system shards, 271s of
    // projection lag, and a 22s playbook taking 290s because the off-server
    // drive could not read its own `command.completed` out of the WAL.
    // ---------------------------------------------------------------------

    /// The exact error Postgres/`events/project` returns for the poison shape.
    const FK_500: &str = "events/project HTTP 500: {\"error\":\"Database error: error returned \
from database: insert or update on table \\\"event_2026_q3\\\" violates foreign key constraint \
\\\"event_catalog_id_fkey\\\"\",\"status\":500}";

    #[test]
    fn the_prod_fk_rejection_is_classified_permanent() {
        assert!(
            is_permanent_rejection(FK_500),
            "the FK violation that stalled prod must be recognised as permanent"
        );
    }

    /// Transient failures must keep today's redelivery — acking one would lose
    /// an event that a retry would have landed.  This is the guard that keeps
    /// the escape hatch from becoming a data-loss hatch.
    #[test]
    fn transient_failures_are_not_permanent() {
        for transient in [
            "events/project request failed: connection reset by peer",
            "events/project HTTP 502: {\"error\":\"upstream unavailable\"}",
            "events/project HTTP 500: {\"error\":\"Database error: pool timed out\"}",
            "events/project HTTP 503: {}",
            "events/project decode: expected value",
        ] {
            assert!(
                !is_permanent_rejection(transient),
                "{transient:?} is retryable and must NOT be dead-lettered"
            );
        }
    }

    fn event(event_id: u64, catalog_id: u64) -> serde_json::Value {
        serde_json::json!({
            "event_id": event_id.to_string(),
            "execution_id": "360874172542361600",
            "catalog_id": catalog_id.to_string(),
            "event_type": "playbook.failed",
        })
    }

    /// A stub `events/project` with the real server's batch semantics: the whole
    /// batch is one transaction, so ONE event with `catalog_id == 0` fails all of
    /// it.  Returns the bound address and the list of event_ids that landed.
    async fn stub_project_server() -> (String, std::sync::Arc<std::sync::Mutex<Vec<String>>>) {
        use axum::{routing::post, Json, Router};
        let landed = std::sync::Arc::new(std::sync::Mutex::new(Vec::<String>::new()));
        let sink = landed.clone();
        let app = Router::new().route(
            "/api/internal/events/project",
            post(move |Json(body): Json<serde_json::Value>| {
                let sink = sink.clone();
                async move {
                    let events = body
                        .get("events")
                        .and_then(|v| v.as_array())
                        .cloned()
                        .unwrap_or_default();
                    // One bad row fails the batch — exactly like the real INSERT.
                    let poisoned = events.iter().any(|e| {
                        e.get("catalog_id").and_then(|c| c.as_str()) == Some("0")
                    });
                    if poisoned {
                        return (
                            axum::http::StatusCode::INTERNAL_SERVER_ERROR,
                            Json(serde_json::json!({
                                "error": "Database error: error returned from database: insert \
or update on table \"event_2026_q3\" violates foreign key constraint \"event_catalog_id_fkey\"",
                                "status": 500
                            })),
                        );
                    }
                    let mut g = sink.lock().unwrap();
                    for e in &events {
                        if let Some(id) = e.get("event_id").and_then(|v| v.as_str()) {
                            g.push(id.to_string());
                        }
                    }
                    (
                        axum::http::StatusCode::OK,
                        Json(serde_json::json!({
                            "projected": events.len(), "duplicates": 0
                        })),
                    )
                }
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });
        (format!("http://{addr}/api/internal/events/project"), landed)
    }

    /// The whole defect and the whole fix, in one test.
    ///
    /// The batch is 1 poison event + 2 healthy ones.  The DEFECT-PLANTING
    /// control is the first phase: with dead-lettering off (prod's state on
    /// 2026-09-27) the batch is rejected, NOTHING is ackable, and the two
    /// healthy events never land — that is the stalled drain, reproduced.  The
    /// second phase flips the one flag and asserts the poison is named, the
    /// healthy events become durable, and the batch may finally be acked.
    #[tokio::test]
    async fn a_poison_event_must_not_hold_the_drain_hostage() {
        const FLAG: &str = "NOETL_MATERIALIZER_DEAD_LETTER";
        let (url, landed) = stub_project_server().await;
        let http = test_http();
        let batch = vec![
            event(1001, 717028015384821801),
            event(1002, 0),
            event(1003, 717028015384821801),
        ];

        // Sanity: the batch really is rejected, and rejected for the prod reason.
        let err = project(&http, &url, "tok", &batch)
            .await
            .expect_err("a batch carrying catalog_id=0 must be rejected")
            .to_string();
        assert!(
            is_permanent_rejection(&err),
            "stub must reproduce the prod FK rejection, got: {err}"
        );

        // --- RED: the defect, as it ran on prod. ---
        std::env::remove_var(FLAG);
        let stuck = salvage_rejected_batch(&http, &url, "tok", &batch, &err).await;
        assert!(
            !stuck.ackable,
            "with dead-lettering OFF the batch must stay un-acked (today's guarantee)"
        );
        assert!(stuck.poison.is_empty(), "nothing may be parked while OFF");
        assert!(
            landed.lock().unwrap().is_empty(),
            "THE DEFECT: one poison event blocks its healthy neighbours too — \
             nothing lands, and the batch redelivers for ever"
        );

        // --- GREEN: one deliberate flip. ---
        std::env::set_var(FLAG, "true");
        let salvaged = salvage_rejected_batch(&http, &url, "tok", &batch, &err).await;
        std::env::remove_var(FLAG);

        assert!(
            salvaged.ackable,
            "the batch must become ackable so the ordered drain can advance"
        );
        assert_eq!(salvaged.poison.len(), 1, "exactly one event is poison");
        assert_eq!(
            salvaged.poison[0].0.get("event_id").unwrap().as_str(),
            Some("1002"),
            "the parked event must be the catalog_id=0 one, not a neighbour"
        );
        assert!(
            is_permanent_rejection(&salvaged.poison[0].1),
            "the parked event must carry the server's reason"
        );
        let mut landed_ids = landed.lock().unwrap().clone();
        landed_ids.sort();
        assert_eq!(
            landed_ids,
            vec!["1001".to_string(), "1003".to_string()],
            "both healthy events must be DURABLE before the batch is acked"
        );
    }

    // ---------------------------------------------------------------------
    // The durability gate (owner condition: verify the dead-letter row is
    // durably written BEFORE the ack; if it cannot be confirmed, do NOT ack).
    // ---------------------------------------------------------------------

    /// Stub dead-letter sink. `durable_of` decides how many rows it will confirm,
    /// mimicking the real endpoint's post-commit read-back count.
    async fn stub_dead_letter(
        mode: &'static str,
    ) -> (
        String,
        std::sync::Arc<std::sync::Mutex<Vec<serde_json::Value>>>,
    ) {
        use axum::{routing::post, Json, Router};
        let seen = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
        let sink = seen.clone();
        let app = Router::new().route(
            "/api/internal/events/dead-letter",
            post(move |Json(body): Json<serde_json::Value>| {
                let sink = sink.clone();
                async move {
                    let rows = body
                        .get("events")
                        .and_then(|v| v.as_array())
                        .cloned()
                        .unwrap_or_default();
                    sink.lock().unwrap().extend(rows.iter().cloned());
                    match mode {
                        // Every row committed and read back.
                        "all" => (
                            axum::http::StatusCode::OK,
                            Json(serde_json::json!({"durable": rows.len(), "outcomes": []})),
                        ),
                        // Wrote nothing durably (e.g. the commit was rolled back).
                        "none" => (
                            axum::http::StatusCode::OK,
                            Json(serde_json::json!({"durable": 0, "outcomes": []})),
                        ),
                        // The dangerous middle: SOME rows landed.
                        "partial" => (
                            axum::http::StatusCode::OK,
                            Json(serde_json::json!({
                                "durable": rows.len().saturating_sub(1), "outcomes": []
                            })),
                        ),
                        // The sink itself is down.
                        _ => (
                            axum::http::StatusCode::INTERNAL_SERVER_ERROR,
                            Json(serde_json::json!({"error": "sink down"})),
                        ),
                    }
                }
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });
        (
            format!("http://{addr}/api/internal/events/dead-letter"),
            seen,
        )
    }

    /// A confirmed park permits the ack, and the row carries everything needed to
    /// reconstruct the event — this is a MOVE, not a delete.
    #[tokio::test]
    async fn a_confirmed_park_permits_the_ack_and_preserves_the_event() {
        let (url, seen) = stub_dead_letter("all").await;
        let poison = vec![(event(4001, 0), FK_500.to_string())];
        assert!(
            park_dead_lettered(&test_http(), &url, "tok", &poison, "test-consumer").await,
            "a fully confirmed park must permit the ack"
        );
        let rows = seen.lock().unwrap().clone();
        assert_eq!(rows.len(), 1);
        let r = &rows[0];
        assert_eq!(r.get("event_id").unwrap().as_i64(), Some(4001));
        assert_eq!(r.get("catalog_id").unwrap().as_i64(), Some(0));
        assert_eq!(
            r.get("reason").unwrap().as_str().unwrap(),
            FK_500,
            "the row must carry the server's verbatim rejection"
        );
        assert_eq!(
            r.get("payload").unwrap(),
            &event(4001, 0),
            "the row must carry the COMPLETE payload byte-for-byte, or the event \
             is not reconstructable and the ack was a delete"
        );
        assert_eq!(
            r.get("parked_by").unwrap().as_str(),
            Some("test-consumer"),
            "the row must record who parked it"
        );
    }

    /// The hard line: nothing confirmed durable => NO ack, whatever the reason.
    ///
    /// Each arm is a distinct way the sink can fail to give a landing spot. All
    /// three must refuse the ack, because an ack removes the only other copy.
    #[tokio::test]
    async fn an_unconfirmed_park_must_never_permit_the_ack() {
        let poison = vec![
            (event(4002, 0), FK_500.to_string()),
            (event(4003, 0), FK_500.to_string()),
        ];

        for mode in ["none", "partial", "down"] {
            let (url, _) = stub_dead_letter(mode).await;
            assert!(
                !park_dead_lettered(&test_http(), &url, "tok", &poison, "t").await,
                "mode={mode}: an unconfirmed park MUST NOT permit the ack — the drain \
                 staying blocked is correct, dropping a durable event is not"
            );
        }

        // And an unreachable sink (nothing listening) is the same answer.
        assert!(
            !park_dead_lettered(
                &test_http(),
                "http://127.0.0.1:1/api/internal/events/dead-letter",
                "tok",
                &poison,
                "t",
            )
            .await,
            "an unreachable sink MUST NOT permit the ack"
        );
    }

    /// Empty poison is vacuously safe — nothing to park, nothing to lose.
    #[tokio::test]
    async fn an_empty_park_is_permitted() {
        assert!(
            park_dead_lettered(&test_http(), "http://127.0.0.1:1/unused", "tok", &[], "t").await,
            "no poison means there is nothing to confirm"
        );
    }

    /// A transient rejection mid-salvage must conclude nothing: no park, no ack.
    #[tokio::test]
    async fn a_transient_failure_never_parks_an_event() {
        const FLAG: &str = "NOETL_MATERIALIZER_DEAD_LETTER";
        use axum::{routing::post, Json, Router};
        let app = Router::new().route(
            "/api/internal/events/project",
            post(|| async {
                (
                    axum::http::StatusCode::SERVICE_UNAVAILABLE,
                    Json(serde_json::json!({"error": "upstream unavailable"})),
                )
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });
        let url = format!("http://{addr}/api/internal/events/project");

        std::env::set_var(FLAG, "true");
        // Enter salvage on a permanent first error, then hit a transient one.
        let out =
            salvage_rejected_batch(&test_http(), &url, "tok", &[event(2001, 0)], FK_500).await;
        std::env::remove_var(FLAG);

        assert!(
            !out.ackable,
            "a transient error mid-salvage must leave the batch in-flight"
        );
        assert!(
            out.poison.is_empty(),
            "a flaky server must never be read as 'this event is poison'"
        );
    }
    use super::*;
    use noetl_tools::tools::source::PolledMessage;

    fn msg(data: serde_json::Value) -> PolledMessage {
        PolledMessage {
            id: "1".into(),
            data,
            headers: serde_json::Map::new(),
            attributes: serde_json::Value::Null,
            metadata: serde_json::Value::Null,
            ack_id: Some("$JS.ACK.x".into()),
        }
    }

    #[test]
    fn build_envelopes_maps_created_at_and_drops_invalid() {
        let messages = vec![
            msg(
                serde_json::json!({"event_id": 1, "execution_id": 9, "created_at": "2026-06-18T00:00:00Z"}),
            ),
            // string-encoded JSON payload
            msg(serde_json::Value::String(
                r#"{"event_id": 2, "execution_id": 9, "timestamp": "2026-06-18T00:00:01Z"}"#.into(),
            )),
            // no event_id → dropped
            msg(serde_json::json!({"execution_id": 9})),
            // not an object → dropped
            msg(serde_json::json!(42)),
        ];
        let (events, skipped) = build_envelopes(&messages);
        assert_eq!(events.len(), 2);
        assert_eq!(skipped, 2);
        // created_at renamed to timestamp; no created_at remains.
        assert_eq!(events[0]["timestamp"], "2026-06-18T00:00:00Z");
        assert!(events[0].get("created_at").is_none());
        // existing timestamp preserved.
        assert_eq!(events[1]["timestamp"], "2026-06-18T00:00:01Z");
    }

    #[test]
    fn distinct_execution_ids_dedup_sorted() {
        let events = vec![
            serde_json::json!({"execution_id": 5}),
            serde_json::json!({"execution_id": 3}),
            serde_json::json!({"execution_id": 5}),
            serde_json::json!({"no_exec": true}),
        ];
        assert_eq!(distinct_execution_ids(&events), vec![3, 5]);
    }

    #[test]
    fn strip_userinfo_removes_creds() {
        assert_eq!(
            strip_userinfo("nats://noetl:noetl@host:4222"),
            "nats://host:4222"
        );
        assert_eq!(strip_userinfo("nats://host:4222"), "nats://host:4222");
        // Empty username, password only. The url crate reports username ""
        // and password Some; dropping only a non-empty username left the secret.
        let bare = strip_userinfo("nats://:secret@host:4222");
        assert_eq!(bare, "nats://host:4222");
        assert!(!bare.contains("secret"));
    }

    #[test]
    fn parse_creds_from_url() {
        // env not set in test → falls back to URL userinfo
        std::env::remove_var("NATS_USER");
        std::env::remove_var("NATS_PASSWORD");
        let (clean, u, p) = parse_nats_credentials("nats://alice:secret@h:4222");
        assert_eq!(clean, "nats://h:4222");
        assert_eq!(u.as_deref(), Some("alice"));
        assert_eq!(p.as_deref(), Some("secret"));
    }

    #[test]
    fn password_only_userinfo_is_stripped_from_the_dial_url() {
        std::env::remove_var("NATS_USER");
        std::env::remove_var("NATS_PASSWORD");
        let (clean, user, pass) = parse_nats_credentials("nats://:secret@h:4222");
        assert_eq!(clean, "nats://h:4222");
        assert!(user.is_none());
        assert!(pass.is_none());
        assert!(!clean.contains("secret"));
    }

    #[test]
    fn enabled_reads_truthy() {
        let _g = crate::secrets::internal_token::PROCESS_ENV_LOCK
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let _restore =
            crate::secrets::internal_token::EnvRestore::capture(&["NOETL_MATERIALIZER_ENABLED"]);
        std::env::set_var("NOETL_MATERIALIZER_ENABLED", "true");
        assert!(enabled());
        std::env::set_var("NOETL_MATERIALIZER_ENABLED", "0");
        assert!(!enabled());
        std::env::remove_var("NOETL_MATERIALIZER_ENABLED");
        assert!(!enabled());
    }
}

#[cfg(test)]
mod t3_source_tests {
    use super::*;

    /// The load-bearing property for shadow parity: the SAME payload must build
    /// the SAME `events/project` envelope whether it arrived over NATS or the
    /// EHDB feed.  If the two adapters diverged, a parity check would be
    /// comparing adapters rather than buses.
    #[test]
    fn both_transports_build_identical_envelopes() {
        let payload = serde_json::json!({
            "event_id": 42,
            "execution_id": 7,
            "event_type": "action_started",
            "created_at": "2026-07-31T00:00:00Z",
            "status": "STARTED",
        });

        // The NATS adapter path wraps the payload in a PolledMessage; the EHDB
        // adapter passes the payload directly.  Both must land on one envelope.
        let (from_payload, skipped_p) =
            build_envelopes_from_payloads(std::slice::from_ref(&payload));
        assert_eq!(skipped_p, 0);

        // Same input, expressed as the string form NATS sometimes carries.
        let as_string = serde_json::Value::String(payload.to_string());
        let (from_string, skipped_s) = build_envelopes_from_payloads(&[as_string]);
        assert_eq!(skipped_s, 0);

        assert_eq!(
            from_payload, from_string,
            "object and string payloads must produce identical envelopes"
        );
        // created_at is renamed to timestamp exactly once, on both paths.
        assert_eq!(from_payload[0]["timestamp"], "2026-07-31T00:00:00Z");
        assert!(from_payload[0].get("created_at").is_none());
        assert_eq!(from_payload[0]["event_id"], 42);
    }

    /// A payload with no `event_id` is not materializable and must be skipped
    /// rather than posted — identical on both transports.
    #[test]
    fn payloads_without_event_id_are_skipped() {
        let (events, skipped) = build_envelopes_from_payloads(&[
            serde_json::json!({"execution_id": 1}),
            serde_json::json!({"event_id": null, "execution_id": 1}),
            serde_json::Value::String("not json".into()),
            serde_json::json!(5),
        ]);
        assert!(events.is_empty());
        assert_eq!(skipped, 4);
    }

    /// H5 — the inversion of the old rule.
    ///
    /// While NATS existed, falling back to `nats` on an unset or garbage value
    /// was the safe direction: a typo could not move the sole writer of the
    /// durable event log onto an unproven transport.  Since the internal NATS
    /// bus was deleted (noetl/ai-meta#212) that fall-through points a
    /// materializer at a transport that is not there, and the failure is
    /// **silent** — the worker registers, heartbeats, reports ready, and its
    /// group cursor never moves while executions keep completing.
    ///
    /// So unset and unrecognised are now hard errors.  Explicit `nats` still
    /// parses: written out in a manifest it is an auditable operator choice,
    /// not a default nobody chose.
    #[test]
    fn an_unset_or_typod_source_is_a_hard_error() {
        use crate::event_bus::EventSourceMode as M;
        const V: &str = "NOETL_MATERIALIZER_SOURCE";

        // The whole point: unset no longer silently means NATS.
        let unset = M::parse_strict(V, "").unwrap_err().to_string();
        assert!(unset.contains(V), "the error must name the var: {unset}");
        assert!(
            unset.contains("unset"),
            "the error must say what is wrong: {unset}"
        );

        // A one-character typo must not resolve to anything at all.
        let typo = M::parse_strict(V, "ehbd").unwrap_err().to_string();
        assert!(
            typo.contains("ehbd"),
            "the error must echo the offending value: {typo}"
        );
        // Whitespace-only is the same as unset, not a valid value.
        assert!(M::parse_strict(V, "   ").is_err());

        // Valid values still resolve, case- and whitespace-insensitively.
        assert_eq!(M::parse_strict(V, "ehdb").unwrap(), M::Ehdb);
        assert_eq!(M::parse_strict(V, " EHDB ").unwrap(), M::Ehdb);
        assert_eq!(M::parse_strict(V, "nats").unwrap(), M::Nats);
        assert!(M::Ehdb.is_ehdb() && !M::Nats.is_ehdb());
    }

    /// The strict resolver must reach the config builder, so a misconfigured
    /// materializer fails on the startup path rather than inside its spawned
    /// task.  Uses the real env var, hence `serial` semantics via a unique
    /// value set and cleared within the test.
    #[test]
    fn from_env_strict_reads_the_real_var() {
        use crate::event_bus::EventSourceMode as M;
        // A var name nothing else in the test binary touches.
        const V: &str = "NOETL_TEST_H5_SOURCE_PROBE";
        assert!(
            M::from_env_strict(V).is_err(),
            "an unset var must be an error, not a default"
        );
        std::env::set_var(V, "ehdb");
        assert_eq!(M::from_env_strict(V).unwrap(), M::Ehdb);
        std::env::remove_var(V);
    }

    /// Each materializer group gets a distinct, non-zero member id, so the two
    /// system-pool pods compete correctly within a group and the three groups
    /// never collide.
    #[test]
    fn member_ids_are_distinct_and_non_zero() {
        let ids: Vec<u32> = [
            "noetl_materializer",
            "noetl_result_materializer",
            "noetl_state_materializer",
        ]
        .iter()
        .map(|g| member_id(g))
        .collect();
        assert!(ids.iter().all(|i| *i != 0), "member id must be non-zero");
        let mut sorted = ids.clone();
        sorted.sort_unstable();
        sorted.dedup();
        assert_eq!(
            sorted.len(),
            3,
            "group member ids must not collide: {ids:?}"
        );
    }
}

#[cfg(test)]
mod internal_token_tests {
    use super::*;

    #[test]
    fn debug_redacts_the_token_and_the_nats_password() {
        let secret = "materializer-secret-token";
        let password = "materializer-nats-password";
        let cfg = MaterializerConfig {
            nats_url: "nats://host:4222".into(),
            nats_user: Some("user".into()),
            nats_password: Some(password.into()),
            stream: "s".into(),
            consumer: "c".into(),
            server_url: "http://control.example/api?access=materializer-secret-token".into(),
            internal_token: crate::secrets::internal_token::normalize(Some(secret))
                .unwrap()
                .unwrap(),
            batch: 1,
            timeout_ms: 1,
            idle_sleep: Duration::from_millis(1),
            error_backoff: Duration::from_millis(1),
            source_mode: crate::event_bus::EventSourceMode::Ehdb,
            event_claim_addr: None,
            fault_fail_first: 0,
        };
        let rendered = format!("{cfg:?}");
        assert!(
            rendered.contains("internal_token: \"[REDACTED]\""),
            "{rendered}"
        );
        assert!(
            !rendered.contains("internal_token: Some("),
            "a non-Option token must not render as Some: {rendered}"
        );
        assert!(
            rendered.contains("http://control.example/***"),
            "{rendered}"
        );
        assert!(
            rendered.contains("nats_password: Some(\"[REDACTED]\")"),
            "{rendered}"
        );
        assert!(!rendered.contains(secret), "{rendered}");
        assert!(!rendered.contains(password), "{rendered}");
    }

    /// `None` is missing, for the materializer and the projector alike. A value
    /// left in the environment must not be read — startup already removed it.
    #[test]
    fn from_env_uses_the_passed_token_and_rejects_none_when_enabled() {
        let _g = crate::secrets::internal_token::PROCESS_ENV_LOCK
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let _restore = crate::secrets::internal_token::EnvRestore::capture(&[
            "NOETL_MATERIALIZER_ENABLED",
            "NOETL_MATERIALIZER_SOURCE",
            crate::secrets::internal_token::ENV_NAME,
        ]);
        let secret = "materializer-explicit-token";
        let env_secret = "materializer-env-token-must-not-win";
        let token = crate::secrets::internal_token::normalize(Some(secret))
            .unwrap()
            .unwrap();
        let worker = WorkerConfig::default();
        unsafe {
            std::env::set_var("NOETL_MATERIALIZER_ENABLED", "true");
            std::env::set_var("NOETL_MATERIALIZER_SOURCE", "ehdb");
            std::env::set_var(crate::secrets::internal_token::ENV_NAME, env_secret);
        }

        let err = MaterializerConfig::from_env(&worker, None)
            .unwrap_err()
            .to_string();
        assert!(err.contains("NOETL_INTERNAL_API_TOKEN is empty"), "{err}");
        assert!(!err.contains(env_secret), "{err}");

        let built = MaterializerConfig::from_env(&worker, Some(&token))
            .unwrap()
            .expect("enabled materializer");
        assert_eq!(built.internal_token.as_str(), secret);
        let rendered = format!("{built:?}");
        assert!(!rendered.contains(secret), "{rendered}");
        assert!(!rendered.contains(env_secret), "{rendered}");

        unsafe { std::env::remove_var("NOETL_MATERIALIZER_ENABLED") };
        assert!(
            MaterializerConfig::from_env(&worker, None)
                .unwrap()
                .is_none(),
            "disabled materializer must not require a token"
        );
        assert!(MaterializerConfig::from_env(&worker, Some(&token))
            .unwrap()
            .is_none());
    }
}
