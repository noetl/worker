//! Continuous subscription runtime (RFC Mode B).
//!
//! Phase 2 of the subscription/listener RFC
//! ([noetl/ai-meta#90](https://github.com/noetl/ai-meta/issues/90)).
//!
//! ### What this is
//!
//! A long-lived run-mode of the worker binary (selected by
//! `WORKER_MODE=subscription`).  Where the ordinary worker *pulls commands and
//! runs blocks*, this runtime *pulls source messages and emits executions*: it
//! holds a `kind: Subscription`'s source open and turns **each received
//! message into one `POST /api/execute`** on the subscription's **dedicated
//! pool segment** (`noetl.commands.<pool>.<eid>`), isolated from the shared
//! command stream.
//!
//! It reuses the Phase-1 [`SourceClient`](noetl_tools::tools::source::SourceClient)
//! `poll` in a loop (`build_source` factory) and the Phase-2 header-directive
//! engine ([`DirectiveSpec`]) to
//! resolve per-message redirect / pool / idempotency / content / W3C-trace
//! directives before dispatch.
//!
//! Pub/Sub subscriptions may opt into the persistent source from
//! noetl-tools 6.6.0 (`mode: persistent`, [noetl/tools#143](https://github.com/noetl/tools/issues/143)).
//! The default remains the bounded poll (`build_source`). Both modes keep the
//! crate's 5s [`POLL_TIMEOUT_MAX_MS`](noetl_tools::tools::source::POLL_TIMEOUT_MAX_MS) poll cap: the configured `timeout_ms`
//! is normalized once through [`PollOptions::new`].
//!
//! ### Source failures
//!
//! `spec.on_source_failure` makes the reaction to a failing source tunable.
//! Every key is optional; an absent block equals all defaults:
//!
//! ```yaml
//! on_source_failure:
//!   action: keep_running          # default; or `fail`
//!   after_consecutive_errors: 0   # default 0 = only a permanent failure triggers `action`
//!   backoff: { initial_ms: 500, max_ms: 30000 }  # persistent mode, once triggered
//!   alert:
//!     enabled: false              # default: no .alert/.recovered events, no playbook
//!     after: 3                    # consecutive transient errors before the first alert
//!     cooldown_secs: 300          # 0 = alert once per failure episode
//!     playbook: ops/alerts/source # optional, started via POST /api/execute
//!     execution_pool: alerts      # optional, falls back to dispatch.execution_pool
//! ```
//!
//! * **`action: keep_running`** (default): the runtime never exits because of
//!   the source.  A permanently failed persistent handle
//!   (`SourceHealth::Failed`, or `ShutDown` while the worker is not
//!   stopping, i.e. the driver exited unexpectedly) is shut down and rebuilt with exponential
//!   `backoff` (the `auth_alias` credential is re-resolved for every
//!   rebuild).  A bounded poll source (NATS, Kafka, timer, poll-mode
//!   Pub/Sub) keeps its fixed 500 ms retry, also once
//!   `after_consecutive_errors` is reached; `backoff` does not apply to it.
//! * **`action: fail`**: once triggered, emit `subscription.source.failed`
//!   (status `FAILED`, always, regardless of `alert.enabled`), shut the
//!   persistent handle down, `drain`, `deactivate` and exit the runtime with
//!   an error.  The event is always attempted, also when the worker
//!   shutdown signal interrupts its delivery or the alert before it; it is
//!   best-effort: a delivery still pending 2 s after shutdown is abandoned.
//! * **Alert events** (only with `alert.enabled: true`):
//!   `subscription.source.alert` (status `ALERT`; after `alert.after`
//!   consecutive errors, immediately on a permanent failure or a triggered
//!   action, repeated at most once per `cooldown_secs`) and
//!   `subscription.source.recovered` (`RECOVERED`; closes an episode that
//!   alerted).  `alert.playbook` is started with `{ "alert": <context> }`
//!   next to every `.alert` event, so NoETL DSL `next.arcs[].when` routing
//!   decides who is notified.  `alert.enabled: false` silences `.alert`,
//!   `.recovered` and the playbook (not `.failed`); the `source poll failed`
//!   warn log and the source-failure metric are kept.
//!
//! Known limitation: noetl-tools 6.6.0 records a persistent pull that hits
//! its client timeout only in `stats().pull_timeouts` (health and
//! `transient_errors` are unchanged).  Healthy idle long-polls time out too,
//! so the runtime does not alert on timeouts: an outage in which every pull
//! silently times out is not reported as a source failure.
//!
//! A persistent `poll` returns `Ok(empty)` while the handle is `Starting` or
//! retrying internally, so persistent failure tracking follows
//! [`SourceHealth`], not the poll result: new transient pull failures seen
//! while the handle is in `Backoff` (via `stats().transient_errors` / the
//! backoff `attempt`) count as transient poll errors, `Starting` / `Paused`
//! leave the failure episode untouched, and an episode only ends (and
//! `.recovered` is only emitted) once messages arrive from a handle that is
//! neither `Failed` nor in `Backoff`, or health reports `Connected`.
//! Messages a failed / backing-off handle still hands out from its buffer are
//! dispatched first; the failure is accounted afterwards.
//!
//! Crucially the runtime **does not execute playbook logic** and **never
//! touches `noetl.*` tables** — it calls the server API
//! (`agents/rules/data-access-boundary.md`).  It is an ingress producer; the
//! work runs on the dedicated worker pool.
//!
//! ### Lifecycle
//!
//! `register → activate` on startup; the loop honors `pause`/`resume` by
//! polling the subscription's server-side state; `drain → deactivate` on
//! shutdown.  Every transition is event-logged server-side.
//!
//! ### Ack semantics (Phase 2)
//!
//! The Phase-1 bounded `poll` acks per batch, so this runtime uses
//! **ack-on-fetch** (`AckMode::OnSuccess`): the drain acks the batch, then each
//! message is turned into an execution.  At-least-once with ack-after-dispatch
//! and durable store-and-forward (spool) is **Phase 4** (RFC §8, OQ14); a
//! dispatch failure here is logged + counted, and (until the spool lands) the
//! message is not redelivered.  Pull sources back-pressure naturally: the loop
//! fetches a bounded batch and waits when the source is empty.

use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result};
use async_trait::async_trait;
use noetl_tools::spool::SpoolSpec;
use noetl_tools::tools::source::{
    AckMode, DirectiveSpec, DispatchPlan, PersistentConfig, PersistentSource, PollOptions,
    PolledMessage, ShutdownMode, ShutdownReport, SourceClient, SourceHealth,
};
use noetl_tools::tools::{build_persistent_source, build_source, SubscriptionConfig};
use noetl_tools::ExecutionContext;
use serde::{Deserialize, Serialize};

use crate::client::{
    BatchItemOutcome, ControlPlaneClient, Credential, DispatchItem, ExecutorEvent,
    SubscriptionStatus,
};
use crate::config::WorkerConfig;
use crate::spool_runtime::{Routing, SpoolRuntime};

/// Hard cap on the runtime poll batch, mirroring the bounded-drain tool.
const RUNTIME_BATCH_DEFAULT: u32 = 100;
/// Idle backoff when a poll returns no messages (avoids a busy spin on an
/// empty source beyond the poll's own `timeout_ms`).  A persistent `poll`
/// with a positive wait already blocks on its local buffer, so persistent
/// mode idles the full interval only when the effective wait is `0`, the
/// remainder of it when the wait is below this value, and not at all
/// otherwise.
const POLL_IDLE_MS: u64 = 500;
/// How often the loop re-reads the subscription's lifecycle state to honor
/// pause/resume/drain without a server round-trip per message.
const STATE_CHECK_INTERVAL: Duration = Duration::from_secs(5);
/// Persistent-source shutdown grace, matching the 6.6.0 docs example.
const PERSISTENT_SHUTDOWN_WITHIN: Duration = Duration::from_secs(5);
/// How long `subscription.source.failed` delivery may extend a worker
/// shutdown that arrived before or during it (bounds a hung control plane).
const FAILED_EVENT_SHUTDOWN_GRACE: Duration = Duration::from_secs(2);

// ---------------------------------------------------------------------------
// Parsed spec
// ---------------------------------------------------------------------------

/// The fields the runtime needs from a `kind: Subscription` spec.
#[derive(Debug, Clone)]
pub struct ParsedSpec {
    /// Connection config for [`build_source`] (source + stream/consumer/…).
    pub source_cfg: SubscriptionConfig,
    /// Credential alias for the source (resolved via the server credentials API).
    pub auth_alias: Option<String>,
    /// Default target playbook to run per message.
    pub default_playbook: String,
    /// Which part of the message becomes the playbook body.
    pub payload_from: String,
    /// Default downstream command segment (`dispatch.execution_pool`).
    pub default_pool: Option<String>,
    /// The header-directive allowlist (RFC §7).
    pub directives: DirectiveSpec,
    /// Store-and-forward spool config (RFC §8, Phase 4). [`SpoolSpec::off`]
    /// when no `spool:` block is declared.
    pub spool: SpoolSpec,
    /// Poll batch size.
    pub batch: u32,
    /// Poll wait as configured (normalized to the 5s cap at loop start).
    pub timeout_ms: Option<u64>,
    /// Source runtime: bounded poll (default) or opt-in persistent Pub/Sub.
    pub mode: SourceMode,
    /// Persistent-source flow-control / lease policy, already clamped
    /// ([`PersistentConfig::validated`] + `limits.max_in_flight`).
    /// [`PersistentConfig::default`] (unused) in poll mode.
    pub persistent: PersistentConfig,
    /// Dispatch a drained batch via `POST /api/execute/batch` instead of one
    /// HTTP round-trip per message (noetl/ai-meta#90 Phase 7, RFC §10 OQ12).
    /// Default off — the per-message path stays the live-proven default.
    pub batch_dispatch: bool,
    /// Cap on messages per batch HTTP call when `batch_dispatch` is on.
    pub batch_max: u32,
    /// Opt-in exactly-once dedup window (noetl/ai-meta#90 Phase 7, RFC §10
    /// OQ1).  `None` → no dedup (the default).
    pub dedup: Option<DedupCfg>,
    /// Per-subscription rate limit / backpressure caps (RFC §9).
    pub limits: LimitsCfg,
    /// Alerting + fail/keep-running policy for source poll failures.
    pub on_source_failure: SourceFailureCfg,
}

/// Opt-in dedup config (noetl/ai-meta#90 Phase 7).  The runtime stamps a
/// `dedup` block onto every `/api/execute` so the server collapses a duplicate
/// delivery (same key within the window) to a single execution.
#[derive(Debug, Clone)]
pub struct DedupCfg {
    /// Bounded dedup window in seconds.
    pub window_secs: u64,
}

/// Per-subscription rate-limit / backpressure caps (noetl/ai-meta#90 Phase 7,
/// RFC §9).  Both default to unlimited (`None`).
#[derive(Debug, Clone, Default)]
pub struct LimitsCfg {
    /// Most un-dispatched messages held at once — clamps the poll batch.
    pub max_in_flight: Option<u32>,
    /// Token-bucket dispatch rate; when exhausted the runtime stops fetching.
    pub max_dispatch_per_sec: Option<u32>,
}

/// Default dedup window when `dedup.enabled` is set without a `window_secs`.
const DEFAULT_DEDUP_WINDOW_SECS: u64 = 300;

// ---------------------------------------------------------------------------
// on_source_failure
// ---------------------------------------------------------------------------

/// What the runtime does once a source failure triggers the action.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum FailureAction {
    /// Emit `subscription.source.failed` (regardless of `alert.enabled`) and
    /// exit the runtime with an error (persistent shutdown, `drain`, `deactivate`,
    /// non-zero exit).  Opt-in.
    Fail,
    /// Default: never exit because of the source.  A permanently failed
    /// persistent handle is shut down and rebuilt with exponential `backoff`
    /// (credential re-resolved each time); a triggered persistent episode
    /// retries with the same backoff.  A bounded poll source keeps its fixed
    /// [`POLL_IDLE_MS`] retry even once `after_consecutive_errors` is reached.
    #[default]
    KeepRunning,
}

impl FailureAction {
    fn as_str(self) -> &'static str {
        match self {
            Self::Fail => "fail",
            Self::KeepRunning => "keep_running",
        }
    }
}

/// Backoff between retries once the failure action triggered under
/// `keep_running` in persistent mode (bounded poll sources always retry
/// after [`POLL_IDLE_MS`]).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct FailureBackoffCfg {
    /// First delay (default 500 ms, must be > 0).
    pub initial_ms: u64,
    /// Largest delay (default 30 s, must be >= `initial_ms`).
    pub max_ms: u64,
}

impl Default for FailureBackoffCfg {
    fn default() -> Self {
        Self {
            initial_ms: 500,
            max_ms: 30_000,
        }
    }
}

impl FailureBackoffCfg {
    /// Delay for the `attempt`-th (0-based) backoff: `initial_ms * 2^attempt`,
    /// capped at `max_ms`.
    pub fn delay(&self, attempt: u32) -> Duration {
        let factor = 2u64.checked_pow(attempt).unwrap_or(u64::MAX);
        Duration::from_millis(self.initial_ms.saturating_mul(factor).min(self.max_ms))
    }
}

/// Alert policy for source failures.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct SourceAlertCfg {
    /// Emit `subscription.source.alert` / `.recovered` events and start
    /// `playbook` (default `false`, so existing subscriptions stay silent
    /// under the default `keep_running`).  `false` silences `.alert`,
    /// `.recovered` and the playbook only: `subscription.source.failed` is
    /// still written whenever `action: fail` triggers, and the warn log and
    /// the source-failure metric are emitted regardless.
    pub enabled: bool,
    /// Consecutive transient errors before the first alert (default 3).  A
    /// permanent failure alerts immediately.
    pub after: u32,
    /// Minimum seconds between repeated alerts in one failure episode
    /// (default 300; `0` = alert once per episode).
    pub cooldown_secs: u64,
    /// Optional alert playbook, dispatched via `/api/execute` with
    /// `{ "alert": <context> }`.
    pub playbook: Option<String>,
    /// Pool for the alert playbook (falls back to `dispatch.execution_pool`).
    pub execution_pool: Option<String>,
}

impl Default for SourceAlertCfg {
    fn default() -> Self {
        Self {
            enabled: false,
            after: 3,
            cooldown_secs: 300,
            playbook: None,
            execution_pool: None,
        }
    }
}

/// `spec.on_source_failure`: tunable reaction to source poll failures (see
/// the module docs for the YAML shape and events).  The default is silent
/// and resilient: `keep_running`, alerts disabled.
///
/// Limitation: a persistent pull that hits its client timeout is only
/// counted in the crate's `stats().pull_timeouts` (health stays as is), and
/// healthy idle long-polls time out too, so timeouts are not treated as
/// failures: an outage where every pull silently times out raises no alert.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct SourceFailureCfg {
    /// `keep_running` (default) or `fail`.
    pub action: FailureAction,
    /// `0` (default): only a permanent failure (`SourceHealth::Failed`)
    /// triggers `action`.  `> 0`: this many consecutive poll errors trigger it
    /// too (bounded sources never report a permanent failure).  A bounded
    /// source triggered under `keep_running` keeps retrying every
    /// [`POLL_IDLE_MS`]; it only changes behavior under `action: fail`.
    pub after_consecutive_errors: u32,
    /// Persistent-mode backoff once the action triggered under
    /// `keep_running` (rebuild / retry delay).
    pub backoff: FailureBackoffCfg,
    /// Alert events / playbook.
    pub alert: SourceAlertCfg,
}

fn parse_source_failure(spec: &serde_yaml::Value) -> Result<SourceFailureCfg> {
    let cfg: SourceFailureCfg = match spec.get("on_source_failure") {
        None | Some(serde_yaml::Value::Null) => SourceFailureCfg::default(),
        Some(v) => serde_yaml::from_value(v.clone())
            .map_err(|e| anyhow::anyhow!("invalid subscription 'on_source_failure' block: {e}"))?,
    };
    if cfg.backoff.initial_ms == 0 {
        anyhow::bail!("on_source_failure.backoff.initial_ms must be > 0");
    }
    if cfg.backoff.max_ms < cfg.backoff.initial_ms {
        anyhow::bail!("on_source_failure.backoff.max_ms must be >= backoff.initial_ms");
    }
    for (field, value) in [
        ("alert.playbook", &cfg.alert.playbook),
        ("alert.execution_pool", &cfg.alert.execution_pool),
    ] {
        if value.as_deref().is_some_and(|v| v.trim().is_empty()) {
            anyhow::bail!("on_source_failure.{field} must not be empty");
        }
    }
    Ok(cfg)
}

/// Whether the spec explicitly sets `on_source_failure.backoff` (only
/// meaningful for persistent sources; bounded sources ignore it).
fn source_failure_sets_backoff(spec: &serde_yaml::Value) -> bool {
    spec.get("on_source_failure")
        .and_then(|f| f.get("backoff"))
        .is_some_and(|b| !b.is_null())
}

// ---------------------------------------------------------------------------
// Source mode + persistent block
// ---------------------------------------------------------------------------

/// How the continuous runtime holds the source open.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SourceMode {
    /// Bounded `build_source` + `poll` loop. Today's default.
    Poll,
    /// Opt-in `build_persistent_source` (`mode: persistent`). Pub/Sub only.
    Persistent,
}

impl SourceMode {
    fn parse(raw: &str) -> Result<Self> {
        match raw {
            "poll" => Ok(Self::Poll),
            "persistent" => Ok(Self::Persistent),
            other => {
                anyhow::bail!("subscription mode must be 'poll' or 'persistent' (got '{other}')")
            }
        }
    }

    fn as_str(self) -> &'static str {
        match self {
            Self::Poll => "poll",
            Self::Persistent => "persistent",
        }
    }
}

fn yaml_type_name(v: &serde_yaml::Value) -> &'static str {
    match v {
        serde_yaml::Value::Null => "null",
        serde_yaml::Value::Bool(_) => "bool",
        serde_yaml::Value::Number(_) => "number",
        serde_yaml::Value::String(_) => "string",
        serde_yaml::Value::Sequence(_) => "sequence",
        serde_yaml::Value::Mapping(_) => "mapping",
        serde_yaml::Value::Tagged(_) => "tagged value",
    }
}

/// A present `mode` value must be a string; absent → `None`.
fn mode_field<'a>(value: Option<&'a serde_yaml::Value>, field: &str) -> Result<Option<&'a str>> {
    match value {
        None => Ok(None),
        Some(serde_yaml::Value::String(s)) => Ok(Some(s.as_str())),
        Some(other) => anyhow::bail!(
            "subscription {field} must be a string ('poll' or 'persistent'), got {}",
            yaml_type_name(other)
        ),
    }
}

/// Read `mode: persistent` from `spec.mode` or `spec.runtime.mode`.
/// Absent → [`SourceMode::Poll`]. Non-string values and disagreeing values
/// are errors.
fn parse_source_mode(spec: &serde_yaml::Value) -> Result<SourceMode> {
    let from_spec = mode_field(spec.get("mode"), "spec.mode")?;
    let from_runtime = mode_field(
        spec.get("runtime").and_then(|r| r.get("mode")),
        "spec.runtime.mode",
    )?;
    match (from_spec, from_runtime) {
        (Some(a), Some(b)) if a != b => {
            anyhow::bail!("subscription spec.mode '{a}' disagrees with runtime.mode '{b}'")
        }
        (Some(raw), _) | (None, Some(raw)) => SourceMode::parse(raw),
        (None, None) => Ok(SourceMode::Poll),
    }
}

/// The parsed `persistent:` block plus whether `max_outstanding_messages`
/// was set explicitly (an explicit value above `limits.max_in_flight` is
/// rejected; the crate default is clamped).
struct PersistentBlock {
    config: PersistentConfig,
    explicit_max_outstanding: bool,
}

/// Optional persistent-source policy from `spec.persistent` or
/// `spec.runtime.persistent` (not both).  Ignored (with a warning) in poll
/// mode; in persistent mode it must be a mapping of known
/// [`PersistentConfig`] keys.
fn parse_persistent_block(spec: &serde_yaml::Value, mode: SourceMode) -> Result<PersistentBlock> {
    let top = spec.get("persistent");
    let nested = spec.get("runtime").and_then(|r| r.get("persistent"));
    if top.is_some() && nested.is_some() {
        anyhow::bail!(
            "subscription sets both spec.persistent and spec.runtime.persistent; use only one"
        );
    }
    let default = PersistentBlock {
        config: PersistentConfig::default(),
        explicit_max_outstanding: false,
    };
    let Some(block) = top.or(nested) else {
        return Ok(default);
    };
    if mode == SourceMode::Poll {
        tracing::warn!(
            "subscription 'persistent' block is ignored in poll mode (set mode: persistent to use it)"
        );
        return Ok(default);
    }
    let map = block.as_mapping().with_context(|| {
        format!(
            "subscription 'persistent' block must be a mapping, got {}",
            yaml_type_name(block)
        )
    })?;
    let known_value = serde_yaml::to_value(PersistentConfig::default())
        .context("serialize default PersistentConfig")?;
    let known: Vec<&str> = known_value
        .as_mapping()
        .map(|m| m.keys().filter_map(|k| k.as_str()).collect())
        .unwrap_or_default();
    for key in map.keys() {
        let key = key
            .as_str()
            .context("subscription 'persistent' block keys must be strings")?;
        if !known.contains(&key) {
            anyhow::bail!(
                "subscription 'persistent' block has unknown key '{key}' (known: {})",
                known.join(", ")
            );
        }
    }
    let config: PersistentConfig = serde_yaml::from_value(block.clone())
        .context("subscription 'persistent' block is not a valid PersistentConfig")?;
    Ok(PersistentBlock {
        config,
        explicit_max_outstanding: map.contains_key("max_outstanding_messages"),
    })
}

/// Clamp the persistent config into its documented ranges, then bound the
/// prefetch by `limits.max_in_flight` so the background driver never leases
/// more than the worker may hold.
///
/// An explicit `persistent.max_outstanding_messages` above
/// `limits.max_in_flight` is a spec error.  The comparison uses the value as
/// written in the spec, before [`PersistentConfig::validated`] clamps it into
/// the crate's `1..=10000` range, so e.g. `20000` against a cap of `15000` is
/// rejected even though its clamped form (10000) would fit.  The crate
/// default (100) was not chosen by the author, so it is clamped down to
/// `max_in_flight` (info) instead of rejected.
fn effective_persistent_config(
    block: PersistentBlock,
    limits: &LimitsCfg,
) -> Result<PersistentConfig> {
    let configured = block.config.max_outstanding_messages;
    let (mut cfg, clamped) = block.config.validated();
    if !clamped.is_empty() {
        tracing::warn!(
            fields = ?clamped,
            "subscription persistent config fields clamped into their documented ranges"
        );
    }
    if let Some(cap) = limits.max_in_flight {
        if block.explicit_max_outstanding && configured > cap {
            anyhow::bail!(
                "subscription persistent.max_outstanding_messages ({configured}) is higher than limits.max_in_flight ({cap}); set it to at most {cap} or raise limits.max_in_flight"
            );
        }
        if cfg.max_outstanding_messages > cap {
            tracing::info!(
                default = cfg.max_outstanding_messages,
                max_in_flight = cap,
                "persistent.max_outstanding_messages defaulted above limits.max_in_flight; clamped"
            );
            cfg.max_outstanding_messages = cap;
        }
        if cfg.max_messages_per_pull > cfg.max_outstanding_messages {
            tracing::info!(
                configured = cfg.max_messages_per_pull,
                ceiling = cfg.max_outstanding_messages,
                "persistent.max_messages_per_pull clamped to the prefetch ceiling"
            );
            cfg.max_messages_per_pull = cfg.max_outstanding_messages;
        }
    }
    Ok(cfg)
}

/// The poll wait actually used: `timeout_ms` normalized once through
/// [`PollOptions::new`] (default 1s, capped at [`POLL_TIMEOUT_MAX_MS`](noetl_tools::tools::source::POLL_TIMEOUT_MAX_MS), with
/// the crate's truncation warning logged once rather than per poll).
pub fn effective_poll_timeout_ms(spec: &ParsedSpec) -> u64 {
    PollOptions::new(Some(spec.batch), spec.timeout_ms, AckMode::OnSuccess).timeout_ms
}

/// Parse a `kind: Subscription` catalog YAML into the runtime's [`ParsedSpec`].
pub fn parse_spec(yaml: &serde_yaml::Value) -> Result<ParsedSpec> {
    let spec = yaml
        .get("spec")
        .context("subscription YAML missing 'spec'")?;

    let source = spec
        .get("source")
        .and_then(|v| v.as_str())
        .context("subscription spec missing 'source'")?
        .to_string();

    let auth_alias = spec
        .get("auth")
        .and_then(|v| v.as_str())
        .map(str::to_string);

    if let Some(p) = spec.get("project") {
        if !p.is_string() {
            anyhow::bail!(
                "subscription spec 'project' must be a string, got {}",
                yaml_type_name(p)
            );
        }
    }

    // Connection config: copy the source + every connection key the
    // SubscriptionConfig understands.  build_source resolves the credential
    // alias (set as a secret on the context below) for the secret bits.
    // `project` lets Pub/Sub use a short subscription name in either mode.
    let mut cfg = serde_json::Map::new();
    cfg.insert("source".to_string(), serde_json::json!(source));
    for key in [
        "url",
        "user",
        "password",
        "token",
        "stream",
        "consumer",
        "subscription",
        "project",
        "endpoint",
        "topic",
        "group",
        "brokers",
    ] {
        if let Some(v) = spec.get(key) {
            cfg.insert(key.to_string(), serde_json::to_value(v)?);
        }
    }
    if let Some(alias) = &auth_alias {
        cfg.insert("auth".to_string(), serde_json::json!(alias));
    }

    // runtime.{batch,timeout_ms} knobs.
    let runtime = spec.get("runtime");
    let batch = runtime
        .and_then(|r| r.get("batch"))
        .and_then(|v| v.as_u64())
        .map(|b| b as u32)
        .unwrap_or(RUNTIME_BATCH_DEFAULT);
    let timeout_ms = runtime
        .and_then(|r| r.get("timeout_ms"))
        .and_then(|v| v.as_u64());

    let mode = parse_source_mode(spec)?;
    if mode == SourceMode::Persistent && source != "pubsub" {
        anyhow::bail!("mode: persistent is only supported for source: pubsub (got '{source}')");
    }
    let persistent_block = parse_persistent_block(spec, mode)?;

    let source_cfg: SubscriptionConfig = serde_json::from_value(serde_json::Value::Object(cfg))
        .context("subscription spec did not yield a valid source config")?;

    // dispatch block.
    let dispatch = spec
        .get("dispatch")
        .context("subscription spec missing 'dispatch'")?;
    let default_playbook = dispatch
        .get("playbook")
        .and_then(|v| v.as_str())
        .context("subscription spec missing 'dispatch.playbook'")?
        .to_string();
    let payload_from = dispatch
        .get("payload_from")
        .and_then(|v| v.as_str())
        .unwrap_or("message.json")
        .to_string();
    let default_pool = dispatch
        .get("execution_pool")
        .and_then(|v| v.as_str())
        .map(str::to_string);

    // Phase 7 scale knobs (noetl/ai-meta#90).
    let batch_dispatch = dispatch
        .get("batch_dispatch")
        .and_then(|v| v.as_bool())
        .unwrap_or(false);
    let batch_max = dispatch
        .get("batch_max")
        .and_then(|v| v.as_u64())
        .map(|n| n as u32)
        .filter(|n| *n > 0)
        .unwrap_or(batch);

    // dedup block (opt-in exactly-once window, RFC §10 OQ1) — only honored
    // when `enabled: true`.
    let dedup = match spec.get("dedup") {
        Some(d) if d.get("enabled").and_then(|v| v.as_bool()).unwrap_or(false) => {
            let window_secs = d
                .get("window_secs")
                .and_then(|v| v.as_u64())
                .filter(|n| *n > 0)
                .unwrap_or(DEFAULT_DEDUP_WINDOW_SECS);
            Some(DedupCfg { window_secs })
        }
        _ => None,
    };

    // limits block (rate limit / backpressure, RFC §9) — both optional.
    let limits = match spec.get("limits") {
        Some(l) => LimitsCfg {
            max_in_flight: l
                .get("max_in_flight")
                .and_then(|v| v.as_u64())
                .filter(|n| *n > 0)
                .map(|n| n as u32),
            max_dispatch_per_sec: l
                .get("max_dispatch_per_sec")
                .and_then(|v| v.as_u64())
                .filter(|n| *n > 0)
                .map(|n| n as u32),
        },
        None => LimitsCfg::default(),
    };

    let persistent = match mode {
        SourceMode::Persistent => effective_persistent_config(persistent_block, &limits)?,
        SourceMode::Poll => persistent_block.config,
    };

    let on_source_failure = parse_source_failure(spec)?;
    if mode == SourceMode::Poll && source_failure_sets_backoff(spec) {
        tracing::warn!(
            source = %source,
            "on_source_failure.backoff is ignored for bounded (non-persistent) sources; they retry every {POLL_IDLE_MS} ms"
        );
    }

    // headers (directive allowlist) — optional.
    let directives = match spec.get("headers") {
        Some(h) => {
            let json = serde_json::to_value(h)
                .context("subscription spec 'headers' is not serializable")?;
            DirectiveSpec::parse(&json)
                .map_err(|e| anyhow::anyhow!("invalid subscription 'headers' block: {e}"))?
        }
        None => DirectiveSpec::default(),
    };

    // spool block (RFC §8, Phase 4) — optional; absent → off.
    let spool = match spec.get("spool") {
        Some(s) => {
            let json =
                serde_json::to_value(s).context("subscription spec 'spool' is not serializable")?;
            SpoolSpec::parse(Some(&json))
                .map_err(|e| anyhow::anyhow!("invalid subscription 'spool' block: {e}"))?
        }
        None => SpoolSpec::off(),
    };

    Ok(ParsedSpec {
        source_cfg,
        auth_alias,
        default_playbook,
        payload_from,
        default_pool,
        directives,
        spool,
        batch,
        timeout_ms,
        mode,
        persistent,
        batch_dispatch,
        batch_max,
        dedup,
        limits,
        on_source_failure,
    })
}

/// The static source name of a persistent subscription (validated before the
/// spool is built, which needs it before the handle exists).
fn persistent_source_name(spec: &ParsedSpec) -> Result<&'static str> {
    match spec.source_cfg.source.as_str() {
        "pubsub" => Ok("pubsub"),
        other => {
            anyhow::bail!("mode: persistent is only supported for source: pubsub (got '{other}')")
        }
    }
}

/// Resolve the dedup key for a message: the `idempotency_key` header directive
/// wins, falling back to the source `message_id` (RFC §10 OQ8).  Returns the
/// `dedup` block to stamp on the execute request, or `None` when the
/// subscription hasn't opted in.
fn dedup_block(
    dedup: &Option<DedupCfg>,
    plan: &DispatchPlan,
    msg: &PolledMessage,
) -> Option<serde_json::Value> {
    dedup.as_ref().map(|cfg| {
        let key = plan
            .idempotency_key
            .clone()
            .unwrap_or_else(|| msg.id.clone());
        serde_json::json!({ "key": key, "window_secs": cfg.window_secs })
    })
}

/// Build the per-message execution payload from a polled message, honoring
/// `payload_from` and the resolved directive plan.
///
/// The dispatched playbook always sees the full normalized envelope under
/// `message` (`id` / `data` / `headers` / `attributes` / `metadata`); the
/// `payload_from` selection is merged to the top level (a JSON object body) or
/// placed under `body` (a scalar body), so both `{{ workload.message.data.x }}`
/// and `{{ workload.x }}` resolve.  Idempotency key + content type from
/// directives ride alongside.
pub fn build_payload(
    msg: &PolledMessage,
    payload_from: &str,
    plan: &DispatchPlan,
    subscription_path: &str,
    source: &str,
) -> serde_json::Value {
    let mut payload = serde_json::Map::new();
    payload.insert(
        "message".to_string(),
        serde_json::to_value(msg).unwrap_or(serde_json::Value::Null),
    );
    payload.insert(
        "subscription".to_string(),
        serde_json::json!(subscription_path),
    );
    payload.insert("source".to_string(), serde_json::json!(source));

    let primary = match payload_from {
        "message.attributes" => msg.attributes.clone(),
        "message.body" => match &msg.data {
            serde_json::Value::String(s) => serde_json::Value::String(s.clone()),
            other => serde_json::Value::String(other.to_string()),
        },
        // "message.json" (default): the decoded body.
        _ => msg.data.clone(),
    };
    match primary {
        serde_json::Value::Object(map) => {
            for (k, v) in map {
                payload.entry(k).or_insert(v);
            }
        }
        other => {
            payload.insert("body".to_string(), other);
        }
    }

    if let Some(k) = plan.idempotency_key.as_ref() {
        payload.insert("idempotency_key".to_string(), serde_json::json!(k));
    }
    if let Some(c) = plan.content_type.as_ref() {
        payload.insert("content_type".to_string(), serde_json::json!(c));
    }

    serde_json::Value::Object(payload)
}

// ---------------------------------------------------------------------------
// Injectable dependencies
// ---------------------------------------------------------------------------

/// The control-plane calls the subscription runtime makes.  Implemented by
/// [`ControlPlaneClient`]; tests substitute a recording fake.
#[async_trait]
pub(crate) trait SubscriptionControl: Send + Sync {
    async fn get_catalog_content(&self, path: &str) -> Result<String>;
    async fn get_credential(&self, alias: &str, execution_id: i64) -> Result<Option<Credential>>;
    async fn subscription_register(&self, path: &str) -> Result<SubscriptionStatus>;
    async fn subscription_lifecycle(
        &self,
        subscription_id: i64,
        action: &str,
    ) -> Result<SubscriptionStatus>;
    async fn subscription_get(&self, subscription_id: i64) -> Result<SubscriptionStatus>;
    async fn execute(
        &self,
        path: &str,
        payload: serde_json::Value,
        execution_pool: Option<&str>,
        trace: Option<&serde_json::Value>,
        parent_execution_id: Option<i64>,
        dedup: Option<&serde_json::Value>,
    ) -> Result<i64>;
    async fn execute_batch(&self, items: &[DispatchItem]) -> Result<Vec<BatchItemOutcome>>;
    async fn emit_event(&self, event: ExecutorEvent) -> Result<()>;
    /// The concrete client the store-and-forward spool needs; `None` for
    /// fakes (a spool-enabled spec then fails setup).
    fn spool_client(&self) -> Option<ControlPlaneClient>;
}

#[async_trait]
impl SubscriptionControl for ControlPlaneClient {
    async fn get_catalog_content(&self, path: &str) -> Result<String> {
        ControlPlaneClient::get_catalog_content(self, path).await
    }
    async fn get_credential(&self, alias: &str, execution_id: i64) -> Result<Option<Credential>> {
        ControlPlaneClient::get_credential(self, alias, execution_id).await
    }
    async fn subscription_register(&self, path: &str) -> Result<SubscriptionStatus> {
        ControlPlaneClient::subscription_register(self, path).await
    }
    async fn subscription_lifecycle(
        &self,
        subscription_id: i64,
        action: &str,
    ) -> Result<SubscriptionStatus> {
        ControlPlaneClient::subscription_lifecycle(self, subscription_id, action).await
    }
    async fn subscription_get(&self, subscription_id: i64) -> Result<SubscriptionStatus> {
        ControlPlaneClient::subscription_get(self, subscription_id).await
    }
    async fn execute(
        &self,
        path: &str,
        payload: serde_json::Value,
        execution_pool: Option<&str>,
        trace: Option<&serde_json::Value>,
        parent_execution_id: Option<i64>,
        dedup: Option<&serde_json::Value>,
    ) -> Result<i64> {
        ControlPlaneClient::execute(
            self,
            path,
            payload,
            execution_pool,
            trace,
            parent_execution_id,
            dedup,
        )
        .await
    }
    async fn execute_batch(&self, items: &[DispatchItem]) -> Result<Vec<BatchItemOutcome>> {
        ControlPlaneClient::execute_batch(self, items).await
    }
    async fn emit_event(&self, event: ExecutorEvent) -> Result<()> {
        ControlPlaneClient::emit_event(self, event).await
    }
    fn spool_client(&self) -> Option<ControlPlaneClient> {
        Some(self.clone())
    }
}

/// Builds the bounded / persistent sources.  [`ProductionSourceFactory`]
/// calls the noetl-tools factories; tests inject fakes.
pub(crate) trait SourceFactory: Send + Sync {
    fn build_poll(
        &self,
        cfg: &SubscriptionConfig,
        ctx: &ExecutionContext,
    ) -> Result<Box<dyn SourceClient>>;
    fn build_persistent(
        &self,
        cfg: &SubscriptionConfig,
        ctx: &ExecutionContext,
        persistent: PersistentConfig,
    ) -> Result<Arc<dyn PersistentSource>>;
}

/// The noetl-tools `build_source` / `build_persistent_source` factories.
pub(crate) struct ProductionSourceFactory;

impl SourceFactory for ProductionSourceFactory {
    fn build_poll(
        &self,
        cfg: &SubscriptionConfig,
        ctx: &ExecutionContext,
    ) -> Result<Box<dyn SourceClient>> {
        build_source(cfg, ctx).map_err(|e| anyhow::anyhow!("build source: {e}"))
    }
    fn build_persistent(
        &self,
        cfg: &SubscriptionConfig,
        ctx: &ExecutionContext,
        persistent: PersistentConfig,
    ) -> Result<Arc<dyn PersistentSource>> {
        build_persistent_source(cfg, ctx, persistent)
            .map_err(|e| anyhow::anyhow!("build persistent source: {e}"))
    }
}

// ---------------------------------------------------------------------------
// Shutdown report + failure tracking
// ---------------------------------------------------------------------------

/// Whether a persistent shutdown report signals trouble (logged at warn).
fn shutdown_report_needs_warn(r: &ShutdownReport) -> bool {
    r.timed_out
        || r.nack_errors > 0
        || r.settle_errors > 0
        || r.releases_unconfirmed > 0
        || r.unsettled_released > 0
        || r.left_to_direct_settles > 0
}

fn log_shutdown_report(subscription_id: i64, r: &ShutdownReport) {
    macro_rules! report {
        ($lvl:ident, $msg:literal) => {
            tracing::$lvl!(
                subscription_id,
                acks_flushed = r.acks_flushed,
                nacked_buffered = r.nacked_buffered,
                nack_errors = r.nack_errors,
                settle_errors = r.settle_errors,
                releases_unconfirmed = r.releases_unconfirmed,
                unsettled_released = r.unsettled_released,
                left_to_direct_settles = r.left_to_direct_settles,
                timed_out = r.timed_out,
                $msg
            )
        };
    }
    if shutdown_report_needs_warn(r) {
        report!(warn, "persistent source shutdown incomplete");
    } else {
        report!(info, "persistent source shutdown");
    }
}

async fn shutdown_persistent(subscription_id: i64, handle: &dyn PersistentSource) {
    let report = handle
        .shutdown(ShutdownMode::NackBuffered, PERSISTENT_SHUTDOWN_WITHIN)
        .await;
    log_shutdown_report(subscription_id, &report);
}

/// Per-episode source-failure state.  An episode starts at the first poll
/// error.  A bounded source ends it at the next successful poll (even an
/// empty one); a persistent source only when messages arrive or its health
/// reports `Connected` (episode, backoff and cooldown survive rebuilds).
#[derive(Debug, Default)]
struct FailureTracker {
    consecutive: u32,
    /// Monotonic episode counter (never reset).
    episode: u64,
    first_failure_at: Option<chrono::DateTime<chrono::Utc>>,
    last_alert_at: Option<tokio::time::Instant>,
    suppressed_since_last: u64,
    alerted: bool,
    /// Alerts emitted in this episode (part of the playbook dedup key, so a
    /// repeat after the cooldown is never collapsed by the server window).
    alert_seq: u32,
    rebuild_attempt: u32,
    backoff_attempt: u32,
}

impl FailureTracker {
    /// Count `n` poll errors (opening a new episode on the first).
    fn record_errors(&mut self, n: u32) {
        if n == 0 {
            return;
        }
        if self.consecutive == 0 {
            self.episode += 1;
            self.first_failure_at = Some(chrono::Utc::now());
        }
        self.consecutive = self.consecutive.saturating_add(n);
    }

    /// Whether an alert is due now (first of the episode, or cooldown
    /// elapsed; `cooldown_secs == 0` never repeats).
    fn alert_due(&self, cooldown_secs: u64, now: tokio::time::Instant) -> bool {
        match self.last_alert_at {
            None => true,
            Some(_) if cooldown_secs == 0 => false,
            Some(t) => now.duration_since(t) >= Duration::from_secs(cooldown_secs),
        }
    }

    /// Close the episode; returns whether an alert was sent during it.
    fn reset(&mut self) -> bool {
        let alerted = self.alerted;
        *self = Self {
            episode: self.episode,
            ..Self::default()
        };
        alerted
    }
}

/// Transient pull failures of the current persistent handle already counted
/// by the failure tracker (reset whenever a new handle is built).
#[derive(Debug, Default)]
struct TransientWatermark {
    transient_errors: u64,
    attempt: u32,
}

/// What a successful persistent poll says about the source.
#[derive(Debug, PartialEq, Eq)]
enum PersistentObservation {
    /// Messages arrived from a handle that is neither `Failed` nor in
    /// `Backoff`, or health is `Connected`: close the episode.
    Recovered,
    /// `Starting` / `Paused` / backoff already counted: leave the tracker.
    Unchanged,
    /// This many new transient pull failures since the last observation.
    Transient(u32),
    /// Health is `Failed` (the next poll would error).
    Failed,
    /// Health is `ShutDown`: the driver finished, panicked or was dropped, so
    /// polls only hand out what is left in the buffer and then return empty
    /// (at once if the handle was shut down, otherwise after waiting out the
    /// poll timeout; tools 6.6.0).  The loop treats it as a permanent failure
    /// unless the worker itself is shutting down.
    ShutDown,
}

/// Classify a successful persistent poll from the handle's health and its
/// `transient_errors` counter, advancing `mark` so one backoff attempt is
/// never counted twice across polls.  Messages handed out from the buffer of
/// a `Failed` / `Backoff` handle are not a recovery: health decides.
fn classify_persistent_poll(
    received: u64,
    health: &SourceHealth,
    transient_errors: u64,
    mark: &mut TransientWatermark,
) -> PersistentObservation {
    let by_counter = transient_errors.saturating_sub(mark.transient_errors);
    mark.transient_errors = mark.transient_errors.max(transient_errors);
    let by_attempt = match health {
        SourceHealth::Backoff { attempt, .. } => {
            let new = attempt.saturating_sub(mark.attempt);
            mark.attempt = *attempt;
            new
        }
        // The driver resets its attempt counter on a successful pull.
        SourceHealth::Connected => {
            mark.attempt = 0;
            0
        }
        _ => 0,
    };
    match health {
        SourceHealth::Connected => PersistentObservation::Recovered,
        SourceHealth::Failed { .. } => PersistentObservation::Failed,
        SourceHealth::ShutDown => PersistentObservation::ShutDown,
        SourceHealth::Backoff { .. } => {
            let new = by_counter.max(u64::from(by_attempt));
            if new == 0 {
                PersistentObservation::Unchanged
            } else {
                PersistentObservation::Transient(u32::try_from(new).unwrap_or(u32::MAX))
            }
        }
        // Delivered messages from any other state close the episode.
        _ if received > 0 => PersistentObservation::Recovered,
        // Starting, Paused (and future variants): no verdict yet.
        _ => PersistentObservation::Unchanged,
    }
}

/// One source failure to account for.
struct SourceFailure {
    /// Already scrubbed.
    error: String,
    permanent: bool,
    /// Consecutive failures this observation adds (>= 1).
    count: u32,
    health: Option<SourceHealth>,
}

/// Whether `shutdown` has already fired (polls it once, never waits).
async fn shutdown_fired<S>(shutdown: &mut std::pin::Pin<&mut S>) -> bool
where
    S: std::future::Future<Output = ()>,
{
    tokio::select! {
        biased;
        _ = shutdown.as_mut() => true,
        _ = std::future::ready(()) => false,
    }
}

/// Run `fut` unless `shutdown` fires first (`None`).  Best-effort
/// notifications and rebuild steps use this so a pending SIGTERM is never
/// held up by control-plane timeouts.
async fn unless_shutdown<S, T>(
    shutdown: &mut std::pin::Pin<&mut S>,
    fut: impl std::future::Future<Output = T>,
) -> Option<T>
where
    S: std::future::Future<Output = ()>,
{
    tokio::select! {
        biased;
        _ = shutdown.as_mut() => None,
        v = fut => Some(v),
    }
}

/// Lifecycle (server PAUSED) and rate-limit pause reasons, applied to the
/// persistent handle only on effective-pause transitions.
#[derive(Debug, Default)]
struct PauseState {
    lifecycle_paused: bool,
    rate_paused: bool,
    /// What the current persistent handle was last told.
    handle_paused: bool,
}

impl PauseState {
    fn effective(&self) -> bool {
        self.lifecycle_paused || self.rate_paused
    }

    async fn apply(&mut self, persistent: Option<&Arc<dyn PersistentSource>>) {
        let want = self.effective();
        if want == self.handle_paused {
            return;
        }
        if let Some(handle) = persistent {
            if want {
                handle.pause().await;
            } else {
                handle.resume().await;
            }
        }
        self.handle_paused = want;
    }
}

// ---------------------------------------------------------------------------
// Runtime
// ---------------------------------------------------------------------------

/// The continuous subscription runtime.
pub struct SubscriptionRuntime {
    client: Arc<dyn SubscriptionControl>,
    sources: Arc<dyn SourceFactory>,
    worker_id: String,
    subscription_path: String,
    metrics_bind: String,
    /// Platform NATS URL — the spool's `nats_object` backend + circuit KV
    /// connect here (a runtime credential, direct access allowed).
    nats_url: String,
}

impl SubscriptionRuntime {
    /// Build the runtime from worker config + `NOETL_SUBSCRIPTION_PATH`.
    pub fn new(
        worker_cfg: &WorkerConfig,
        internal_token: Option<crate::secrets::internal_token::InternalApiToken>,
    ) -> Result<Self> {
        let subscription_path = std::env::var("NOETL_SUBSCRIPTION_PATH").context(
            "WORKER_MODE=subscription requires NOETL_SUBSCRIPTION_PATH (the kind: Subscription \
             catalog path to activate)",
        )?;
        Ok(Self {
            client: Arc::new(ControlPlaneClient::with_internal_token(
                &worker_cfg.server_url,
                internal_token,
            )),
            sources: Arc::new(ProductionSourceFactory),
            worker_id: worker_cfg.worker_id.clone(),
            subscription_path,
            metrics_bind: worker_cfg.metrics_bind.clone(),
            nats_url: worker_cfg.nats_url.clone(),
        })
    }

    /// Run the continuous loop until `shutdown` resolves or the subscription is
    /// deactivated.  Honors pause/resume; drains + deactivates on exit.
    pub async fn run<F>(&self, shutdown: F) -> Result<()>
    where
        F: std::future::Future<Output = ()>,
    {
        // Expose the subscription counters at /metrics (observability.md P2).
        if let Err(e) = crate::metrics_server::spawn(&self.metrics_bind).await {
            tracing::warn!(bind = %self.metrics_bind, error = %crate::scrub::error_for_log(e.as_ref()), "metrics server bind failed (continuing)");
        }
        self.run_inner(shutdown).await
    }

    /// Everything after the metrics server: load, register, run, clean up.
    async fn run_inner<F>(&self, shutdown: F) -> Result<()>
    where
        F: std::future::Future<Output = ()>,
    {
        // 1. Load + parse the subscription spec.
        let yaml_str = self
            .client
            .get_catalog_content(&self.subscription_path)
            .await
            .with_context(|| format!("load subscription spec '{}'", self.subscription_path))?;
        let yaml: serde_yaml::Value = serde_yaml::from_str(&yaml_str)
            .with_context(|| format!("parse subscription YAML '{}'", self.subscription_path))?;
        let spec = parse_spec(&yaml)?;

        // 2. Resolve the credential alias up front.
        let ctx = self.resolve_context(spec.auth_alias.as_deref()).await?;

        // The bounded source does no I/O on construction, so build it now to
        // learn its name.  The persistent source starts leasing immediately,
        // so it is built only after register/activate/spool (below); its
        // name is static.
        let poll_source = match spec.mode {
            SourceMode::Poll => Some(self.sources.build_poll(&spec.source_cfg, &ctx)?),
            SourceMode::Persistent => None,
        };
        let source_name: &'static str = match poll_source.as_ref() {
            Some(s) => s.source_name(),
            None => persistent_source_name(&spec)?,
        };

        // 3. Register (event-logged server-side).
        let registered = self
            .client
            .subscription_register(&self.subscription_path)
            .await
            .context("register subscription")?;
        let subscription_id: i64 = registered
            .subscription_id
            .parse()
            .context("server returned a non-numeric subscription_id")?;

        // From here on, drain + deactivate (and persistent shutdown, once
        // built) run whatever happens.
        let mut persistent: Option<Arc<dyn PersistentSource>> = None;
        let result = async {
            self.client
                .subscription_lifecycle(subscription_id, "activate")
                .await
                .context("activate subscription")?;

            tracing::info!(
                subscription_id,
                path = %self.subscription_path,
                source = source_name,
                playbook = %spec.default_playbook,
                pool = spec.default_pool.as_deref().unwrap_or("(default)"),
                batch = spec.batch,
                mode = spec.mode.as_str(),
                "Subscription runtime activated"
            );

            // 3b. Store-and-forward spool (RFC §8, Phase 4) — `None` when the
            // spec declares no buffering (`spool.mode: off`).
            let mut spool = if spec.spool.buffers() {
                let client = self
                    .client
                    .spool_client()
                    .context("store-and-forward spool requires the control-plane client")?;
                SpoolRuntime::build(
                    &spec.spool,
                    &self.nats_url,
                    client,
                    self.worker_id.clone(),
                    self.subscription_path.clone(),
                    subscription_id,
                    source_name.to_string(),
                    spec.default_playbook.clone(),
                    spec.default_pool.clone(),
                )
                .await
                .context("build spool runtime")?
            } else {
                None
            };
            if let Some(s) = spool.as_mut() {
                tracing::info!(subscription_id, "store-and-forward spool enabled");
                // Cross-restart recovery (noetl/ai-meta#93): seed recv_seq from
                // any surviving backlog and auto-drain a spool that outlived a
                // restart mid-outage, before the live loop starts.
                if let Err(e) = s.recover_on_startup(&spec.payload_from).await {
                    tracing::warn!(
                        subscription_id,
                        error = %crate::scrub::error_for_log(e.as_ref()),
                        "spool startup recovery drain failed (will retry in loop)"
                    );
                }
            }

            // 3c. Persistent source, last: it leases as soon as it exists.
            if spec.mode == SourceMode::Persistent {
                persistent = Some(self.sources.build_persistent(
                    &spec.source_cfg,
                    &ctx,
                    spec.persistent.clone(),
                )?);
            }

            // 4. The loop.
            self.run_loop(
                poll_source.as_deref(),
                &mut persistent,
                &ctx,
                source_name,
                subscription_id,
                &spec,
                spool.as_mut(),
                shutdown,
            )
            .await
        }
        .await;

        if let Some(handle) = persistent.take() {
            shutdown_persistent(subscription_id, handle.as_ref()).await;
        }

        // 5. Drain + deactivate on the way out (best-effort).
        if let Err(e) = self
            .client
            .subscription_lifecycle(subscription_id, "drain")
            .await
        {
            tracing::warn!(subscription_id, error = %crate::scrub::error_for_log(e.as_ref()), "drain transition failed on shutdown");
        }
        if let Err(e) = self
            .client
            .subscription_lifecycle(subscription_id, "deactivate")
            .await
        {
            tracing::warn!(subscription_id, error = %crate::scrub::error_for_log(e.as_ref()), "deactivate transition failed on shutdown");
        }
        // The caller logs the error itself; only record the outcome here.
        tracing::info!(
            subscription_id,
            path = %self.subscription_path,
            failed = result.is_err(),
            "Subscription runtime stopped"
        );

        result
    }

    /// An [`ExecutionContext`] carrying the `auth_alias` credential (if any),
    /// freshly fetched from the server.
    async fn resolve_context(&self, auth_alias: Option<&str>) -> Result<ExecutionContext> {
        let mut ctx = ExecutionContext::default();
        if let Some(alias) = auth_alias {
            match self.client.get_credential(alias, 0).await {
                Ok(Some(cred)) => {
                    let cred_json = serde_json::to_string(&cred.data).unwrap_or_default();
                    ctx.set_secret(alias.to_string(), cred_json);
                }
                Ok(None) => {
                    anyhow::bail!("subscription credential alias '{alias}' not found");
                }
                Err(e) => return Err(e).with_context(|| format!("resolve credential '{alias}'")),
            }
        }
        Ok(ctx)
    }

    #[allow(clippy::too_many_arguments)]
    async fn run_loop<F>(
        &self,
        poll_source: Option<&dyn SourceClient>,
        persistent: &mut Option<Arc<dyn PersistentSource>>,
        ctx: &ExecutionContext,
        source_name: &str,
        subscription_id: i64,
        spec: &ParsedSpec,
        mut spool: Option<&mut SpoolRuntime>,
        shutdown: F,
    ) -> Result<()>
    where
        F: std::future::Future<Output = ()>,
    {
        use crate::ratelimit::{FetchPlan, RateGovernor};
        tokio::pin!(shutdown);
        let is_persistent = spec.mode == SourceMode::Persistent;
        let mut pause = PauseState::default();
        let mut failures = FailureTracker::default();
        let mut watermark = TransientWatermark::default();
        let mut last_state_check: Option<tokio::time::Instant> = None;
        // Normalized once: keeps the crate's 5s cap + truncation warning
        // without repeating it every iteration.
        let effective_timeout_ms = effective_poll_timeout_ms(spec);
        // tokio's clock (as std) so paused-time tests drive the governor too.
        let now_std = || tokio::time::Instant::now().into_std();

        // Per-subscription rate-limit / backpressure governor (RFC §9).  Both
        // caps default to unlimited; when set, they throttle the fetch side so
        // an over-limit subscription stops pulling (source keeps the backlog,
        // no loss) instead of flooding the control plane.
        let mut governor = RateGovernor::new(
            spec.limits.max_in_flight,
            spec.limits.max_dispatch_per_sec,
            now_std(),
        );
        if !governor.is_unlimited() {
            tracing::info!(
                subscription_id,
                max_in_flight = ?spec.limits.max_in_flight,
                max_dispatch_per_sec = ?spec.limits.max_dispatch_per_sec,
                "per-subscription rate limits engaged"
            );
        }

        loop {
            // Periodically reconcile lifecycle state (pause/resume/deactivate).
            let due = last_state_check.is_none_or(|t| t.elapsed() >= STATE_CHECK_INTERVAL);
            if due {
                last_state_check = Some(tokio::time::Instant::now());
                match self.client.subscription_get(subscription_id).await {
                    Ok(status) => match status.state.as_str() {
                        "PAUSED" => {
                            if !pause.lifecycle_paused {
                                tracing::info!(subscription_id, "subscription paused");
                            }
                            pause.lifecycle_paused = true;
                        }
                        "DRAINING" | "DEACTIVATED" => {
                            tracing::info!(subscription_id, state = %status.state, "subscription stopping");
                            break;
                        }
                        _ => {
                            if pause.lifecycle_paused {
                                tracing::info!(subscription_id, "subscription resumed");
                            }
                            pause.lifecycle_paused = false;
                        }
                    },
                    Err(e) => {
                        tracing::warn!(subscription_id, error = %crate::scrub::error_for_log(e.as_ref()), "lifecycle state check failed");
                    }
                }
                pause.apply(persistent.as_ref()).await;
            }

            if pause.lifecycle_paused {
                tokio::select! {
                    biased;
                    _ = &mut shutdown => { tracing::info!(subscription_id, "shutdown signal received"); break; }
                    _ = tokio::time::sleep(Duration::from_millis(POLL_IDLE_MS)) => {}
                }
                continue;
            }

            // Spool maintenance (RFC §8, Phase 4): probe declared downstreams
            // on the configured cadence; when one recovers (circuit closes),
            // drain its backlog in order before resuming live (or interleaved
            // per `drain.on_recovery`).
            if let Some(s) = spool.as_deref_mut() {
                let recovered = s.maybe_probe().await;
                if !recovered.is_empty() && s.drain_before_live() {
                    if let Err(e) = s.drain(&spec.payload_from).await {
                        tracing::warn!(subscription_id, error = %crate::scrub::error_for_log(e.as_ref()), "spool drain failed (will retry)");
                    }
                }
            }

            // Rate-limit / backpressure planning (RFC §9).  The governor decides
            // how deep the next poll may be; when the dispatch-rate budget is
            // exhausted it returns Throttle and we skip the poll entirely so the
            // unfetched messages stay in the source (no loss, source redelivers).
            // A persistent handle is paused meanwhile so its background driver
            // stops prefetching too (one in-flight pull may still land).
            let fetch_batch = match governor.plan_fetch(spec.batch, now_std()) {
                FetchPlan::Throttle {
                    wait,
                    newly_limited,
                } => {
                    pause.rate_paused = true;
                    pause.apply(persistent.as_ref()).await;
                    if newly_limited {
                        crate::metrics::record_subscription_rate_limited(
                            source_name,
                            "dispatch_rate",
                        );
                        self.emit_rate_limited(subscription_id, "dispatch_rate", &spec.limits)
                            .await;
                        tracing::info!(
                            subscription_id,
                            source = source_name,
                            wait_ms = wait.as_millis() as u64,
                            "rate limit engaged — pausing fetch (source retains backlog, no loss)"
                        );
                    }
                    tokio::select! {
                        biased;
                        _ = &mut shutdown => { tracing::info!(subscription_id, "shutdown signal received"); break; }
                        _ = tokio::time::sleep(wait) => {}
                    }
                    continue;
                }
                FetchPlan::Fetch {
                    batch,
                    newly_limited,
                } => {
                    pause.rate_paused = false;
                    pause.apply(persistent.as_ref()).await;
                    if newly_limited {
                        crate::metrics::record_subscription_rate_limited(
                            source_name,
                            "max_in_flight",
                        );
                        self.emit_rate_limited(subscription_id, "max_in_flight", &spec.limits)
                            .await;
                        tracing::info!(
                            subscription_id,
                            source = source_name,
                            batch,
                            "in-flight cap clamped the fetch batch (backpressure)"
                        );
                    }
                    batch
                }
            };
            let opts = PollOptions::new(
                Some(fetch_batch),
                Some(effective_timeout_ms),
                AckMode::OnSuccess,
            );

            // One bounded drain, racing the shutdown signal so a `poll`
            // waiting out its `timeout_ms` doesn't delay shutdown.  A
            // persistent handle missing after a failed rebuild counts as a
            // permanent poll error.
            let current = persistent.clone();
            let poll_started = tokio::time::Instant::now();
            let outcome: Result<_> = {
                let poll_span = tracing::info_span!(
                    "subscription.runtime.poll",
                    source = source_name,
                    subscription_id,
                );
                let _guard = poll_span.enter();
                let source: Option<&dyn SourceClient> = if is_persistent {
                    current.as_deref().map(|h| h.as_source_client())
                } else {
                    poll_source
                };
                match source {
                    Some(source) => tokio::select! {
                        biased;
                        _ = &mut shutdown => { tracing::info!(subscription_id, "shutdown signal received"); break; }
                        r = source.poll(&opts) => r.map_err(anyhow::Error::from),
                    },
                    None => Err(anyhow::anyhow!(
                        "persistent source unavailable (rebuild pending)"
                    )),
                }
            };
            // Classify the poll: a failure to account for, a recovery, or
            // neither.  Persistent health decides (an empty `Ok` from a
            // `Starting` / backing-off handle is not a recovery).
            let mut recovered = false;
            // Set when the shutdown signal was consumed while the poll still
            // handed out messages: dispatch them, then stop without polling
            // the (completed) signal again.
            let mut stop_after_batch = false;
            let (outcome, failure) = match outcome {
                Err(e) => {
                    let health = current.as_ref().map(|h| h.health());
                    let permanent = is_persistent
                        && match &health {
                            Some(h) => {
                                matches!(h, SourceHealth::Failed { .. } | SourceHealth::ShutDown)
                            }
                            None => true,
                        };
                    let failure = SourceFailure {
                        error: crate::scrub::error_for_log(e.as_ref()).to_string(),
                        permanent,
                        count: 1,
                        health,
                    };
                    (None, Some(failure))
                }
                Ok(o) => {
                    let received = o.count() as u64;
                    let failure = match current.as_deref() {
                        Some(h) if is_persistent => {
                            let health = h.health();
                            match classify_persistent_poll(
                                received,
                                &health,
                                h.stats().transient_errors,
                                &mut watermark,
                            ) {
                                PersistentObservation::Recovered => {
                                    recovered = true;
                                    None
                                }
                                PersistentObservation::Unchanged => None,
                                PersistentObservation::Transient(count) => {
                                    let error = match &health {
                                        SourceHealth::Backoff {
                                            attempt,
                                            retry_in_ms,
                                        } => format!(
                                            "persistent source retrying after transient pull failure (attempt {attempt}, retry in {retry_in_ms} ms)"
                                        ),
                                        _ => "persistent source transient pull failure".to_string(),
                                    };
                                    Some(SourceFailure {
                                        error,
                                        permanent: false,
                                        count,
                                        health: Some(health),
                                    })
                                }
                                PersistentObservation::ShutDown => {
                                    // The runtime never shuts the handle
                                    // down inside the loop, but a stop racing
                                    // the poll must not be misread as a
                                    // source failure: exit normally, after
                                    // dispatching anything already handed
                                    // out.  The signal has now completed and
                                    // must not be polled again, so the loop
                                    // stops right after this batch.
                                    if shutdown_fired(&mut shutdown).await {
                                        if received == 0 {
                                            tracing::info!(
                                                subscription_id,
                                                "shutdown signal received"
                                            );
                                            break;
                                        }
                                        stop_after_batch = true;
                                        None
                                    } else {
                                        Some(SourceFailure {
                                            error: "persistent source driver stopped unexpectedly (health ShutDown)".to_string(),
                                            permanent: true,
                                            count: 1,
                                            health: Some(health),
                                        })
                                    }
                                }
                                PersistentObservation::Failed => {
                                    let error = match &health {
                                        SourceHealth::Failed { reason } => {
                                            format!("persistent source failed: {reason}")
                                        }
                                        _ => "persistent source failed".to_string(),
                                    };
                                    Some(SourceFailure {
                                        error,
                                        permanent: true,
                                        count: 1,
                                        health: Some(health),
                                    })
                                }
                            }
                        }
                        _ => {
                            recovered = true;
                            None
                        }
                    };
                    (Some(o), failure)
                }
            };

            // A failure observed while the poll still delivered messages (a
            // failed / backing-off persistent handle handing out its buffer)
            // is accounted after the batch is dispatched, so those messages
            // are never dropped.
            let deferred_failure = match failure {
                Some(f) if outcome.as_ref().is_some_and(|o| o.count() > 0) => Some(f),
                Some(f) => {
                    if !self
                        .account_source_failure(
                            &mut failures,
                            &f,
                            persistent,
                            &mut watermark,
                            &mut pause,
                            ctx,
                            source_name,
                            subscription_id,
                            spec,
                            &mut shutdown,
                        )
                        .await?
                    {
                        break;
                    }
                    continue;
                }
                None => None,
            };
            let Some(outcome) = outcome else {
                continue;
            };

            // Close an open failure episode on a real recovery.  A shutdown
            // during the event emit stops the loop once this batch is handled.
            let mut stopping = stop_after_batch;
            if recovered && !stopping && failures.consecutive > 0 {
                let episode = failures.episode;
                let consecutive = failures.consecutive;
                if failures.reset() {
                    let context = serde_json::json!({
                        "subscription_path": self.subscription_path,
                        "source": source_name,
                        "mode": spec.mode.as_str(),
                        "episode": episode,
                        "consecutive_failures": consecutive,
                    });
                    stopping = unless_shutdown(
                        &mut shutdown,
                        self.emit_source_event(
                            subscription_id,
                            "subscription.source.recovered",
                            "RECOVERED",
                            context,
                        ),
                    )
                    .await
                    .is_none();
                }
                tracing::info!(
                    subscription_id,
                    source = source_name,
                    episode,
                    "source recovered"
                );
            }

            let received = outcome.count() as u64;
            // Charge the rate budget for what was actually pulled (RFC §9).
            governor.record_fetched(received as u32, now_std());

            if received == 0 {
                if stopping {
                    tracing::info!(subscription_id, "shutdown signal received");
                    break;
                }
                // A persistent poll with a positive wait already blocked on its
                // buffer; a zero wait (or a bounded source) returns at once, so
                // idle here instead of spinning.  Otherwise a persistent poll
                // idles only the part of POLL_IDLE_MS it did not already wait,
                // so an empty iteration takes >= POLL_IDLE_MS even if the
                // handle returns early (e.g. a driver that stopped).
                let idle_full = Duration::from_millis(POLL_IDLE_MS);
                let idle = if !is_persistent || effective_timeout_ms == 0 {
                    idle_full
                } else {
                    idle_full.saturating_sub(poll_started.elapsed())
                };
                if !idle.is_zero() {
                    tokio::select! {
                        biased;
                        _ = &mut shutdown => { tracing::info!(subscription_id, "shutdown signal received"); break; }
                        _ = tokio::time::sleep(idle) => {}
                    }
                }
                continue;
            }

            let mut dispatched = 0u64;
            let mut errors = 0u64;
            let mut spooled = 0u64;

            // Phase 1 — resolve each message's directive plan and route it
            // through the spool/circuit.  A message whose downstream circuit is
            // open is durably buffered here (already acked by the poll → no
            // loss); the rest are collected as dispatch-eligible.
            let mut eligible: Vec<(usize, DispatchPlan)> =
                Vec::with_capacity(outcome.messages.len());
            for (idx, msg) in outcome.messages.iter().enumerate() {
                let plan = spec.directives.resolve(&msg.headers);
                if let Some(s) = spool.as_deref_mut() {
                    match s.route_message(msg, &plan).await {
                        Routing::Spooled => {
                            spooled += 1;
                            continue;
                        }
                        Routing::Dropped => {
                            errors += 1;
                            continue;
                        }
                        Routing::Dispatch => {}
                    }
                }
                eligible.push((idx, plan));
            }

            // Phase 2 — dispatch the eligible messages.  When batch_dispatch is
            // on and there's more than one, collapse them into
            // `POST /api/execute/batch` calls of up to `batch_max`; each item
            // still carries its own directive-resolved playbook/pool/trace/dedup
            // so per-message traceability is intact.  Otherwise fall back to the
            // per-message path (the live-proven default).
            if spec.batch_dispatch && eligible.len() > 1 {
                for chunk in eligible.chunks(spec.batch_max.max(1) as usize) {
                    let (d, e) = self
                        .dispatch_chunk(
                            &outcome.messages,
                            chunk,
                            spec,
                            source_name,
                            subscription_id,
                            spool.as_deref_mut(),
                        )
                        .await;
                    dispatched += d;
                    errors += e;
                }
            } else {
                for (idx, plan) in &eligible {
                    let msg = &outcome.messages[*idx];
                    let res = self
                        .dispatch_message(msg, plan, spec, source_name, subscription_id)
                        .await;
                    if let Some(s) = spool.as_deref_mut() {
                        s.report_dispatch(plan, msg, res.is_ok()).await;
                    }
                    match res {
                        Ok(()) => dispatched += 1,
                        Err(e) => {
                            errors += 1;
                            tracing::warn!(
                                subscription_id,
                                source = source_name,
                                message_id = %msg.id,
                                error = %crate::scrub::error_for_log(e.as_ref()),
                                "message dispatch failed"
                            );
                        }
                    }
                }
            }
            crate::metrics::record_subscription_batch(source_name, received, dispatched, errors);
            if spooled > 0 {
                tracing::info!(
                    subscription_id,
                    source = source_name,
                    spooled,
                    "messages buffered to spool (circuit open)"
                );
            }
            if let Some(failure) = deferred_failure {
                if !self
                    .account_source_failure(
                        &mut failures,
                        &failure,
                        persistent,
                        &mut watermark,
                        &mut pause,
                        ctx,
                        source_name,
                        subscription_id,
                        spec,
                        &mut shutdown,
                    )
                    .await?
                {
                    break;
                }
                continue;
            }
            if stopping {
                tracing::info!(subscription_id, "shutdown signal received");
                break;
            }
        }
        Ok(())
    }

    /// Account for one observed source failure ([`Self::handle_poll_error`])
    /// and, for a permanent failure under `keep_running`, shut the persistent
    /// handle down and rebuild it.  Returns `Ok(false)` when the shutdown
    /// signal fired (stop the loop), `Ok(true)` to keep looping.
    #[allow(clippy::too_many_arguments)]
    async fn account_source_failure<S>(
        &self,
        failures: &mut FailureTracker,
        failure: &SourceFailure,
        persistent: &mut Option<Arc<dyn PersistentSource>>,
        watermark: &mut TransientWatermark,
        pause: &mut PauseState,
        ctx: &ExecutionContext,
        source_name: &str,
        subscription_id: i64,
        spec: &ParsedSpec,
        shutdown: &mut std::pin::Pin<&mut S>,
    ) -> Result<bool>
    where
        S: std::future::Future<Output = ()>,
    {
        if !self
            .handle_poll_error(
                failures,
                failure,
                source_name,
                subscription_id,
                spec,
                shutdown,
            )
            .await?
        {
            return Ok(false);
        }
        if failure.permanent && spec.on_source_failure.action == FailureAction::KeepRunning {
            // The handle cannot recover: release it and rebuild.
            if let Some(old) = persistent.take() {
                let released =
                    unless_shutdown(shutdown, shutdown_persistent(subscription_id, old.as_ref()))
                        .await;
                if released.is_none() {
                    // Hand it back: the final shutdown in `run_inner`
                    // completes the release (the crate keeps the
                    // first caller's deadline).
                    *persistent = Some(old);
                    tracing::info!(subscription_id, "shutdown signal received");
                    return Ok(false);
                }
            }
            if shutdown_fired(shutdown).await {
                tracing::info!(subscription_id, "shutdown signal received");
                return Ok(false);
            }
            failures.rebuild_attempt = failures.rebuild_attempt.saturating_add(1);
            // Re-resolve the alias credential so a rotated secret is
            // picked up; a lookup failure is a failed rebuild.
            let fresh_ctx;
            let build_ctx = match spec.auth_alias.as_deref() {
                None => ctx,
                Some(alias) => {
                    match unless_shutdown(shutdown, self.resolve_context(Some(alias))).await {
                        None => {
                            tracing::info!(subscription_id, "shutdown signal received");
                            return Ok(false);
                        }
                        Some(Ok(c)) => {
                            fresh_ctx = c;
                            &fresh_ctx
                        }
                        Some(Err(e)) => {
                            tracing::warn!(
                                subscription_id,
                                rebuild_attempt = failures.rebuild_attempt,
                                error = %crate::scrub::error_for_log(e.as_ref()),
                                "persistent source rebuild failed: credential lookup (retrying after backoff)"
                            );
                            return Ok(true);
                        }
                    }
                }
            };
            match self.sources.build_persistent(
                &spec.source_cfg,
                build_ctx,
                spec.persistent.clone(),
            ) {
                Ok(handle) => {
                    tracing::info!(
                        subscription_id,
                        rebuild_attempt = failures.rebuild_attempt,
                        "persistent source rebuilt"
                    );
                    *persistent = Some(handle);
                    *watermark = TransientWatermark::default();
                    pause.handle_paused = false;
                    pause.apply(persistent.as_ref()).await;
                }
                Err(e) => {
                    tracing::warn!(
                        subscription_id,
                        rebuild_attempt = failures.rebuild_attempt,
                        error = %crate::scrub::error_for_log(e.as_ref()),
                        "persistent source rebuild failed (retrying after backoff)"
                    );
                }
            }
        }
        Ok(true)
    }

    /// Account for a source failure: count it, alert (with cooldown +
    /// optional playbook; a triggered action always alerts once per
    /// cooldown; only with `alert.enabled`), apply `on_source_failure.action`
    /// (`fail` always emits `.failed`), and wait out the retry delay (persistent
    /// backoff once triggered, else [`POLL_IDLE_MS`]).  Returns `Err` when the runtime must fail, `Ok(false)` when the
    /// shutdown signal fired (notifications are raced against it), `Ok(true)`
    /// to keep looping.
    async fn handle_poll_error<S>(
        &self,
        failures: &mut FailureTracker,
        failure: &SourceFailure,
        source_name: &str,
        subscription_id: i64,
        spec: &ParsedSpec,
        shutdown: &mut std::pin::Pin<&mut S>,
    ) -> Result<bool>
    where
        S: std::future::Future<Output = ()>,
    {
        let cfg = &spec.on_source_failure;
        let permanent = failure.permanent;
        let health = failure.health.as_ref();
        let scrubbed = failure.error.as_str();
        failures.record_errors(failure.count.max(1));
        let kind = if permanent { "permanent" } else { "transient" };
        for _ in 0..failure.count.max(1) {
            crate::metrics::record_subscription_source_failure(source_name, kind);
        }
        tracing::warn!(
            subscription_id,
            source = source_name,
            failure_kind = kind,
            consecutive_failures = failures.consecutive,
            error = %scrubbed,
            "source poll failed"
        );

        let triggered = permanent
            || (cfg.after_consecutive_errors > 0
                && failures.consecutive >= cfg.after_consecutive_errors);
        let context = |failures: &FailureTracker| {
            serde_json::json!({
                "subscription_path": self.subscription_path,
                "source": source_name,
                "mode": spec.mode.as_str(),
                "failure_kind": kind,
                "consecutive_failures": failures.consecutive,
                "episode": failures.episode,
                "alert_seq": failures.alert_seq,
                "first_failure_at": failures.first_failure_at.map(|t| t.to_rfc3339()),
                "suppressed_since_last": failures.suppressed_since_last,
                "action": cfg.action.as_str(),
                "action_triggered": triggered,
                "health": health,
                "error": scrubbed,
                "cooldown_secs": cfg.alert.cooldown_secs,
                "rebuild_attempt": failures.rebuild_attempt,
            })
        };

        // A triggered action alerts even below `alert.after`, so a terminal
        // failure never skips the notification.
        let mut stopping = false;
        if cfg.alert.enabled && (triggered || failures.consecutive >= cfg.alert.after) {
            let now = tokio::time::Instant::now();
            if failures.alert_due(cfg.alert.cooldown_secs, now) {
                failures.alert_seq = failures.alert_seq.saturating_add(1);
                let ctx = context(failures);
                let episode = failures.episode;
                let alert_seq = failures.alert_seq;
                stopping = unless_shutdown(shutdown, async {
                    self.emit_source_event(
                        subscription_id,
                        "subscription.source.alert",
                        "ALERT",
                        ctx.clone(),
                    )
                    .await;
                    self.dispatch_alert_playbook(
                        subscription_id,
                        source_name,
                        episode,
                        alert_seq,
                        spec,
                        ctx,
                    )
                    .await;
                })
                .await
                .is_none();
                failures.last_alert_at = Some(now);
                failures.suppressed_since_last = 0;
                failures.alerted = true;
            } else {
                failures.suppressed_since_last += 1;
            }
        }

        if triggered && cfg.action == FailureAction::Fail {
            // `.failed` records the terminal action, so it is written whenever
            // `action: fail` triggers, regardless of `alert.enabled` (which
            // only gates `.alert`, `.recovered` and the alert playbook).
            // It is attempted even when shutdown interrupted the alert
            // (`stopping`) or fires during this delivery; from then on the
            // same request gets at most FAILED_EVENT_SHUTDOWN_GRACE, so a hung
            // control plane cannot hold up the shutdown.  Once `shutdown` has
            // completed it is never polled again.
            let emit = self.emit_source_event(
                subscription_id,
                "subscription.source.failed",
                "FAILED",
                context(failures),
            );
            tokio::pin!(emit);
            let delivered = !stopping && unless_shutdown(shutdown, emit.as_mut()).await.is_some();
            if !delivered
                && tokio::time::timeout(FAILED_EVENT_SHUTDOWN_GRACE, emit)
                    .await
                    .is_err()
            {
                tracing::debug!(
                    subscription_id,
                    "subscription.source.failed delivery abandoned at shutdown"
                );
            }
            anyhow::bail!(
                "subscription source '{source_name}' failed ({kind}, {} consecutive poll errors): {scrubbed}",
                failures.consecutive
            );
        }
        if stopping {
            tracing::info!(subscription_id, "shutdown signal received");
            return Ok(false);
        }

        // Exponential backoff is persistent-only: a bounded poll source keeps
        // its fixed retry under `keep_running`, also once triggered.
        let delay = if triggered && spec.mode == SourceMode::Persistent {
            let d = cfg.backoff.delay(failures.backoff_attempt);
            failures.backoff_attempt = failures.backoff_attempt.saturating_add(1);
            d
        } else {
            Duration::from_millis(POLL_IDLE_MS)
        };
        tokio::select! {
            biased;
            _ = shutdown.as_mut() => {
                tracing::info!(subscription_id, "shutdown signal received");
                Ok(false)
            }
            _ = tokio::time::sleep(delay) => Ok(true),
        }
    }

    /// Dispatch `on_source_failure.alert.playbook` (if any) with
    /// `{ "alert": <context> }`.  Non-fatal.
    async fn dispatch_alert_playbook(
        &self,
        subscription_id: i64,
        source_name: &str,
        episode: u64,
        alert_seq: u32,
        spec: &ParsedSpec,
        context: serde_json::Value,
    ) {
        let alert = &spec.on_source_failure.alert;
        let Some(playbook) = alert.playbook.as_deref() else {
            return;
        };
        let pool = alert
            .execution_pool
            .as_deref()
            .or(spec.default_pool.as_deref());
        // `alert_seq` makes each alert of an episode its own key: the window
        // only collapses retries of one alert, never a legitimate repeat
        // after the cooldown (worker vs server clock / network skew).
        let dedup = (alert.cooldown_secs > 0).then(|| {
            serde_json::json!({
                "key": format!("subscription-source-alert:{subscription_id}:{source_name}:{episode}:{alert_seq}"),
                "window_secs": alert.cooldown_secs,
            })
        });
        match self
            .client
            .execute(
                playbook,
                serde_json::json!({ "alert": context }),
                pool,
                None,
                Some(subscription_id),
                dedup.as_ref(),
            )
            .await
        {
            Ok(execution_id) => {
                tracing::info!(
                    subscription_id,
                    execution_id,
                    playbook,
                    "source alert playbook dispatched"
                )
            }
            Err(e) => {
                tracing::warn!(subscription_id, playbook, error = %crate::scrub::error_for_log(e.as_ref()), "source alert playbook dispatch failed (non-fatal)")
            }
        }
    }

    /// Emit a `subscription.source.*` event on the subscription's log.
    /// Best-effort.
    async fn emit_source_event(
        &self,
        subscription_id: i64,
        event_type: &str,
        status: &str,
        context: serde_json::Value,
    ) {
        let event = ExecutorEvent {
            execution_id: subscription_id,
            event_type: event_type.to_string(),
            step: "ingress".to_string(),
            status: status.to_string(),
            created_at: chrono::Utc::now(),
            context,
            event_id: None,
            worker_id: Some(self.worker_id.clone()),
            meta: Some(serde_json::json!({ "emitter": "subscription_runtime" })),
        };
        if let Err(e) = self.client.emit_event(event).await {
            tracing::debug!(subscription_id, event_type, error = %crate::scrub::error_for_log(e.as_ref()), "source event emit failed (non-fatal)");
        }
    }

    /// Dispatch a chunk of eligible messages via `POST /api/execute/batch`
    /// (noetl/ai-meta#90 Phase 7).  Builds one [`DispatchItem`] per message —
    /// each with its directive-resolved playbook / pool / trace / dedup — so a
    /// batch is N independent executions in one HTTP round-trip with per-message
    /// traceability intact.  Returns `(dispatched, errors)`.  A whole-batch HTTP
    /// failure reports every item failed to the circuit breaker (and, when a
    /// spool is configured, that signal is what trips it for the next round);
    /// per-item failures inside a 200 response are contained.
    async fn dispatch_chunk(
        &self,
        messages: &[PolledMessage],
        chunk: &[(usize, DispatchPlan)],
        spec: &ParsedSpec,
        source_name: &str,
        subscription_id: i64,
        mut spool: Option<&mut SpoolRuntime>,
    ) -> (u64, u64) {
        let items: Vec<crate::client::DispatchItem> = chunk
            .iter()
            .map(|(idx, plan)| {
                let msg = &messages[*idx];
                let playbook = plan
                    .playbook_override
                    .clone()
                    .unwrap_or_else(|| spec.default_playbook.clone());
                let pool = plan
                    .execution_pool_override
                    .clone()
                    .or_else(|| spec.default_pool.clone());
                let trace = plan
                    .trace
                    .as_ref()
                    .and_then(|t| serde_json::to_value(t).ok());
                let dedup = dedup_block(&spec.dedup, plan, msg);
                let payload = build_payload(
                    msg,
                    &spec.payload_from,
                    plan,
                    &self.subscription_path,
                    source_name,
                );
                crate::client::DispatchItem::new(
                    &playbook,
                    payload,
                    pool.as_deref(),
                    trace.as_ref(),
                    Some(subscription_id),
                    dedup.as_ref(),
                )
            })
            .collect();

        let batch_span = tracing::info_span!(
            "subscription.dispatch.batch",
            source = source_name,
            subscription_id,
            batch_size = items.len(),
        );
        let _g = batch_span.enter();

        crate::metrics::record_subscription_batch_dispatch(source_name, items.len() as u64);

        match self.client.execute_batch(&items).await {
            Ok(results) => {
                let mut dispatched = 0u64;
                let mut errors = 0u64;
                for (slot, (idx, plan)) in chunk.iter().enumerate() {
                    let msg = &messages[*idx];
                    // Results are returned in request order; correlate by slot.
                    let ok = results.get(slot).map(|r| r.is_ok()).unwrap_or(false);
                    if let Some(s) = spool.as_deref_mut() {
                        s.report_dispatch(plan, msg, ok).await;
                    }
                    match results.get(slot) {
                        Some(r) if r.is_ok() => {
                            dispatched += 1;
                            if let Some(eid) = r.execution_id_i64() {
                                self.audit_directives(eid, msg, plan).await;
                            }
                        }
                        Some(r) => {
                            errors += 1;
                            tracing::warn!(
                                subscription_id,
                                source = source_name,
                                message_id = %msg.id,
                                error = r.error.as_deref().unwrap_or("unknown"),
                                "batch item failed"
                            );
                        }
                        None => {
                            errors += 1;
                            tracing::warn!(
                                subscription_id,
                                source = source_name,
                                message_id = %msg.id,
                                "batch response missing item for slot {slot}"
                            );
                        }
                    }
                }
                tracing::info!(
                    subscription_id,
                    source = source_name,
                    dispatched,
                    errors,
                    "batch dispatch complete"
                );
                (dispatched, errors)
            }
            Err(e) => {
                // Whole-batch HTTP failure: report every item failed so the
                // circuit breaker sees the downstream as down for next round.
                tracing::warn!(
                    subscription_id,
                    source = source_name,
                    batch_size = chunk.len(),
                    error = %crate::scrub::error_for_log(e.as_ref()),
                    "batch dispatch failed (whole chunk)"
                );
                for (idx, plan) in chunk {
                    let msg = &messages[*idx];
                    if let Some(s) = spool.as_deref_mut() {
                        s.report_dispatch(plan, msg, false).await;
                    }
                }
                (0, chunk.len() as u64)
            }
        }
    }

    /// POST /api/execute for one message using a pre-resolved directive
    /// [`DispatchPlan`] (the caller resolves it once so the spool can route
    /// on the same plan before deciding dispatch-vs-spool).
    async fn dispatch_message(
        &self,
        msg: &PolledMessage,
        plan: &DispatchPlan,
        spec: &ParsedSpec,
        source_name: &str,
        subscription_id: i64,
    ) -> Result<()> {
        let playbook = plan
            .playbook_override
            .clone()
            .unwrap_or_else(|| spec.default_playbook.clone());
        let pool = plan
            .execution_pool_override
            .clone()
            .or_else(|| spec.default_pool.clone());
        let trace = plan
            .trace
            .as_ref()
            .and_then(|t| serde_json::to_value(t).ok());

        // Opt-in exactly-once dedup block (RFC §10 OQ1) — only stamped when the
        // subscription declared `dedup.enabled: true`.
        let dedup = dedup_block(&spec.dedup, plan, msg);

        let payload = build_payload(
            msg,
            &spec.payload_from,
            plan,
            &self.subscription_path,
            source_name,
        );

        let exec_span = tracing::info_span!(
            "subscription.dispatch",
            source = source_name,
            subscription_id,
            message_id = %msg.id,
            playbook = %playbook,
            pool = pool.as_deref().unwrap_or("(default)"),
        );
        let _g = exec_span.enter();

        let execution_id = self
            .client
            .execute(
                &playbook,
                payload,
                pool.as_deref(),
                trace.as_ref(),
                // The subscription is the parent execution; per-message runs
                // are its children (carries trace inheritance + audit lineage).
                Some(subscription_id),
                dedup.as_ref(),
            )
            .await?;

        tracing::info!(
            subscription_id,
            execution_id,
            message_id = %msg.id,
            playbook = %playbook,
            "dispatched one execution per message"
        );

        self.audit_directives(execution_id, msg, plan).await;

        Ok(())
    }

    /// Record directive metrics + emit the `directives_applied` audit event
    /// (RFC §7.6) for one dispatched execution.  Shared by the per-message and
    /// batch dispatch paths; best-effort.
    async fn audit_directives(&self, execution_id: i64, msg: &PolledMessage, plan: &DispatchPlan) {
        if plan.applied.is_empty() && plan.trace.is_none() {
            return;
        }
        for d in &plan.applied {
            crate::metrics::record_subscription_directive(&d.controls);
        }
        self.emit_directives_applied(execution_id, msg, plan).await;
    }

    /// Emit a `subscription.rate_limited` event (RFC §9) on the subscription's
    /// lifecycle log when a per-subscription limit engages.  Emitted on the
    /// off→on edge only (not per message) so it's an auditable signal without
    /// flooding the event log.  Best-effort.
    async fn emit_rate_limited(&self, subscription_id: i64, reason: &str, limits: &LimitsCfg) {
        let context = serde_json::json!({
            "reason": reason,
            "max_in_flight": limits.max_in_flight,
            "max_dispatch_per_sec": limits.max_dispatch_per_sec,
            "action": "stopped_fetching",
            "loss_safe": true,
        });
        let event = crate::client::ExecutorEvent {
            execution_id: subscription_id,
            event_type: "subscription.rate_limited".to_string(),
            step: "ingress".to_string(),
            status: "RATE_LIMITED".to_string(),
            created_at: chrono::Utc::now(),
            context,
            event_id: None,
            worker_id: Some(self.worker_id.clone()),
            meta: Some(serde_json::json!({ "emitter": "subscription_runtime" })),
        };
        if let Err(e) = self.client.emit_event(event).await {
            tracing::debug!(subscription_id, error = %crate::scrub::error_for_log(e.as_ref()), "rate_limited audit emit failed (non-fatal)");
        }
    }

    /// Emit a `subscription.message.directives_applied` event (RFC §7.6) keyed
    /// by the child execution id.  Best-effort: a failure here never blocks
    /// dispatch.
    async fn emit_directives_applied(
        &self,
        execution_id: i64,
        msg: &PolledMessage,
        plan: &DispatchPlan,
    ) {
        let context = serde_json::json!({
            "message_id": msg.id,
            "applied": plan.applied,
            "route_override": {
                "playbook": plan.playbook_override,
                "pool": plan.execution_pool_override,
            },
            "trace": plan.trace,
        });
        let event = crate::client::ExecutorEvent {
            execution_id,
            event_type: "subscription.message.directives_applied".to_string(),
            step: "ingress".to_string(),
            status: "APPLIED".to_string(),
            created_at: chrono::Utc::now(),
            context,
            event_id: None,
            worker_id: Some(self.worker_id.clone()),
            meta: Some(serde_json::json!({ "emitter": "subscription_runtime" })),
        };
        if let Err(e) = self.client.emit_event(event).await {
            tracing::debug!(execution_id, error = %crate::scrub::error_for_log(e.as_ref()), "directives_applied audit emit failed (non-fatal)");
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn yaml(s: &str) -> serde_yaml::Value {
        serde_yaml::from_str(s).unwrap()
    }

    fn msg(data: serde_json::Value, headers: serde_json::Value) -> PolledMessage {
        PolledMessage {
            id: "stream:1".to_string(),
            data,
            headers: headers.as_object().cloned().unwrap_or_default(),
            attributes: json!({}),
            metadata: json!({}),
            ack_id: None,
        }
    }

    #[test]
    fn parse_spec_extracts_dispatch_and_directives() {
        let spec = parse_spec(&yaml(
            r#"
kind: Subscription
spec:
  source: nats
  auth: nats_main
  stream: ORDERS
  consumer: orders-drain
  runtime: { batch: 50, timeout_ms: 3000 }
  dispatch: { playbook: domain/process_order, payload_from: message.json, execution_pool: iot }
  headers:
    directives:
      - header: x-noetl-route
        controls: dispatch.playbook
        allowed: ["domain/a", "domain/b"]
    trace: { propagate: w3c }
"#,
        ))
        .unwrap();
        assert_eq!(spec.source_cfg.source, "nats");
        assert_eq!(spec.auth_alias.as_deref(), Some("nats_main"));
        assert_eq!(spec.default_playbook, "domain/process_order");
        assert_eq!(spec.default_pool.as_deref(), Some("iot"));
        assert_eq!(spec.batch, 50);
        assert_eq!(spec.timeout_ms, Some(3000));
        assert_eq!(spec.source_cfg.stream.as_deref(), Some("ORDERS"));
        assert_eq!(spec.mode, SourceMode::Poll);
    }

    #[test]
    fn parse_spec_defaults_spool_off_when_absent() {
        let spec = parse_spec(&yaml(
            "kind: Subscription\nspec:\n  source: nats\n  stream: S\n  consumer: C\n  dispatch: { playbook: p }\n",
        ))
        .unwrap();
        assert!(!spec.spool.buffers());
    }

    #[test]
    fn parse_spec_extracts_spool_block() {
        let spec = parse_spec(&yaml(
            r#"
kind: Subscription
spec:
  source: nats
  stream: IOT
  consumer: iot-drain
  dispatch: { playbook: domain/ingest, execution_pool: iot }
  spool:
    mode: buffer_and_ack
    backend: nats_object
    bucket: noetl_spool_iot
    ordering: per_key
    ordering_key: device_id
    circuit:
      trip_after: 3
      probe_after_ms: 5000
      probe_interval_ms: 2000
      downstream:
        - { name: warehouse, type: http, target: "http://warehouse.svc/health" }
    retention: { max_bytes: 1048576, on_full: drop_to_dlq }
    drain: { max_replay_attempts: 4, on_recovery: ordered_then_live }
"#,
        ))
        .unwrap();
        assert!(spec.spool.buffers());
        assert_eq!(spec.spool.mode.as_str(), "buffer_and_ack");
        assert_eq!(spec.spool.backend.as_str(), "nats_object");
        assert_eq!(spec.spool.bucket.as_deref(), Some("noetl_spool_iot"));
        assert_eq!(spec.spool.ordering.as_str(), "per_key");
        assert_eq!(spec.spool.ordering_key.as_deref(), Some("device_id"));
        assert_eq!(spec.spool.circuit.trip_after, 3);
        assert_eq!(spec.spool.circuit.downstream.len(), 1);
        assert_eq!(spec.spool.circuit.downstream[0].name, "warehouse");
        assert_eq!(spec.spool.drain.max_replay_attempts, 4);
    }

    #[test]
    fn parse_spec_rejects_invalid_spool() {
        // buffer_and_ack with nats_object but no bucket → reject.
        let err = parse_spec(&yaml(
            "kind: Subscription\nspec:\n  source: nats\n  stream: S\n  consumer: C\n  dispatch: { playbook: p }\n  spool: { mode: buffer_and_ack, backend: nats_object }\n",
        ))
        .unwrap_err();
        assert!(format!("{err}").contains("spool"));
    }

    #[test]
    fn parse_spec_requires_dispatch_playbook() {
        let err = parse_spec(&yaml(
            "kind: Subscription\nspec:\n  source: nats\n  stream: S\n  consumer: C\n  dispatch: {}\n",
        ))
        .unwrap_err();
        assert!(format!("{err}").contains("dispatch.playbook"));
    }

    #[test]
    fn parse_spec_defaults_directives_off() {
        let spec = parse_spec(&yaml(
            "kind: Subscription\nspec:\n  source: nats\n  stream: S\n  consumer: C\n  dispatch: { playbook: p }\n",
        ))
        .unwrap();
        // No headers block → resolving any headers is a no-op.
        let plan = spec
            .directives
            .resolve(&json!({ "x-anything": "v" }).as_object().unwrap().clone());
        assert!(plan.is_noop());
        assert_eq!(spec.payload_from, "message.json");
    }

    #[test]
    fn build_payload_merges_json_body_to_top_level() {
        let spec = parse_spec(&yaml(
            "kind: Subscription\nspec:\n  source: nats\n  stream: S\n  consumer: C\n  dispatch: { playbook: p }\n",
        ))
        .unwrap();
        let m = msg(json!({ "order_id": 42, "amount": 9 }), json!({}));
        let plan = spec.directives.resolve(&m.headers);
        let payload = build_payload(
            &m,
            &spec.payload_from,
            &plan,
            "subscriptions/orders",
            "nats",
        );
        // Body merged to top level.
        assert_eq!(payload["order_id"], 42);
        assert_eq!(payload["amount"], 9);
        // Full envelope preserved.
        assert_eq!(payload["message"]["data"]["order_id"], 42);
        assert_eq!(payload["subscription"], "subscriptions/orders");
        assert_eq!(payload["source"], "nats");
    }

    #[test]
    fn build_payload_scalar_body_under_body_key() {
        let m = msg(json!("raw-text"), json!({}));
        let payload = build_payload(&m, "message.json", &DispatchPlan::default(), "p", "nats");
        assert_eq!(payload["body"], "raw-text");
    }

    // -----------------------------------------------------------------------
    // Phase 7 — batch dispatch / dedup / limits parsing + dedup key resolution
    // -----------------------------------------------------------------------

    #[test]
    fn parse_spec_defaults_phase7_off() {
        let spec = parse_spec(&yaml(
            "kind: Subscription\nspec:\n  source: nats\n  stream: S\n  consumer: C\n  dispatch: { playbook: p }\n",
        ))
        .unwrap();
        assert!(!spec.batch_dispatch);
        assert_eq!(spec.batch_max, spec.batch); // defaults to runtime batch
        assert!(spec.dedup.is_none());
        assert!(spec.limits.max_in_flight.is_none());
        assert!(spec.limits.max_dispatch_per_sec.is_none());
    }

    #[test]
    fn parse_spec_extracts_phase7_knobs() {
        let spec = parse_spec(&yaml(
            r#"
kind: Subscription
spec:
  source: nats
  stream: ORDERS
  consumer: orders-drain
  runtime: { batch: 500 }
  dispatch: { playbook: domain/order, batch_dispatch: true, batch_max: 100 }
  dedup: { enabled: true, window_secs: 600 }
  limits: { max_in_flight: 1000, max_dispatch_per_sec: 200 }
"#,
        ))
        .unwrap();
        assert!(spec.batch_dispatch);
        assert_eq!(spec.batch_max, 100);
        assert_eq!(spec.dedup.as_ref().unwrap().window_secs, 600);
        assert_eq!(spec.limits.max_in_flight, Some(1000));
        assert_eq!(spec.limits.max_dispatch_per_sec, Some(200));
    }

    #[test]
    fn parse_spec_dedup_disabled_when_enabled_false() {
        let spec = parse_spec(&yaml(
            "kind: Subscription\nspec:\n  source: nats\n  stream: S\n  consumer: C\n  dispatch: { playbook: p }\n  dedup: { enabled: false, window_secs: 99 }\n",
        ))
        .unwrap();
        assert!(spec.dedup.is_none(), "enabled: false → no dedup");
    }

    #[test]
    fn parse_spec_dedup_default_window() {
        let spec = parse_spec(&yaml(
            "kind: Subscription\nspec:\n  source: nats\n  stream: S\n  consumer: C\n  dispatch: { playbook: p }\n  dedup: { enabled: true }\n",
        ))
        .unwrap();
        assert_eq!(
            spec.dedup.as_ref().unwrap().window_secs,
            DEFAULT_DEDUP_WINDOW_SECS
        );
    }

    #[test]
    fn dedup_block_prefers_idempotency_key_over_message_id() {
        let cfg = Some(DedupCfg { window_secs: 120 });
        let m = msg(json!({}), json!({}));
        // With an idempotency_key on the plan → that key wins.
        let plan = DispatchPlan {
            idempotency_key: Some("idem-123".to_string()),
            ..Default::default()
        };
        let block = dedup_block(&cfg, &plan, &m).unwrap();
        assert_eq!(block["key"], "idem-123");
        assert_eq!(block["window_secs"], 120);
        // Without one → falls back to message_id (msg.id).
        let block = dedup_block(&cfg, &DispatchPlan::default(), &m).unwrap();
        assert_eq!(block["key"], m.id);
    }

    #[test]
    fn dedup_block_none_when_not_opted_in() {
        let m = msg(json!({}), json!({}));
        assert!(dedup_block(&None, &DispatchPlan::default(), &m).is_none());
    }

    #[test]
    fn directive_redirect_resolves_target() {
        let spec = parse_spec(&yaml(
            r#"
kind: Subscription
spec:
  source: nats
  stream: S
  consumer: C
  dispatch: { playbook: domain/default, execution_pool: shared }
  headers:
    directives:
      - header: x-noetl-route
        controls: dispatch.playbook
        allowed: ["domain/fraud", "domain/billing"]
      - header: x-noetl-pool
        controls: dispatch.execution_pool
        allowed: ["priority", "iot"]
"#,
        ))
        .unwrap();
        let m = msg(
            json!({}),
            json!({ "x-noetl-route": "domain/fraud", "x-noetl-pool": "priority" }),
        );
        let plan = spec.directives.resolve(&m.headers);
        assert_eq!(plan.playbook_override.as_deref(), Some("domain/fraud"));
        assert_eq!(plan.execution_pool_override.as_deref(), Some("priority"));
    }

    // -----------------------------------------------------------------------
    // Persistent mode, 5s poll cap, strict parsing (noetl/tools#143, #435 R2)
    // -----------------------------------------------------------------------

    fn nats_spec() -> &'static str {
        "kind: Subscription\nspec:\n  source: nats\n  stream: S\n  consumer: C\n  dispatch: { playbook: p }\n"
    }

    fn pubsub_spec(extra: &str) -> String {
        format!(
            "kind: Subscription\nspec:\n  source: pubsub\n  project: demo\n  subscription: orders\n  dispatch: {{ playbook: p }}\n{extra}"
        )
    }

    #[test]
    fn parse_spec_defaults_to_poll_mode() {
        let spec = parse_spec(&yaml(nats_spec())).unwrap();
        assert_eq!(spec.mode, SourceMode::Poll);
        assert_eq!(spec.persistent, PersistentConfig::default());
        assert_eq!(spec.on_source_failure, SourceFailureCfg::default());
    }

    #[test]
    fn parse_spec_reads_mode_persistent() {
        let spec = parse_spec(&yaml(&pubsub_spec("  mode: persistent\n"))).unwrap();
        assert_eq!(spec.mode, SourceMode::Persistent);
        assert_eq!(spec.source_cfg.source, "pubsub");
        assert_eq!(spec.source_cfg.project.as_deref(), Some("demo"));
        assert_eq!(spec.source_cfg.subscription.as_deref(), Some("orders"));
    }

    #[test]
    fn parse_spec_reads_runtime_mode_persistent() {
        let spec = parse_spec(&yaml(&pubsub_spec(
            "  runtime: { mode: persistent, batch: 10 }\n",
        )))
        .unwrap();
        assert_eq!(spec.mode, SourceMode::Persistent);
        assert_eq!(spec.batch, 10);
    }

    #[test]
    fn parse_spec_rejects_persistent_on_non_pubsub() {
        let err = parse_spec(&yaml(
            "kind: Subscription\nspec:\n  source: nats\n  stream: S\n  consumer: C\n  mode: persistent\n  dispatch: { playbook: p }\n",
        ))
        .unwrap_err();
        assert!(format!("{err}").contains("mode: persistent"));
    }

    #[test]
    fn parse_spec_rejects_unknown_mode() {
        let err = parse_spec(&yaml(&pubsub_spec("  mode: streaming\n"))).unwrap_err();
        assert!(format!("{err}").contains("poll"));
    }

    #[test]
    fn parse_spec_rejects_disagreeing_mode_fields() {
        let err = parse_spec(&yaml(&pubsub_spec(
            "  mode: persistent\n  runtime: { mode: poll }\n",
        )))
        .unwrap_err();
        assert!(format!("{err}").contains("disagrees"));
    }

    #[test]
    fn parse_spec_rejects_non_string_mode() {
        for extra in [
            "  mode: true\n",
            "  mode: 1\n",
            "  mode: { kind: persistent }\n",
            "  mode: ~\n",
            "  runtime: { mode: 1 }\n",
            "  runtime: { mode: [persistent] }\n",
            "  mode: persistent\n  runtime: { mode: true }\n",
        ] {
            let err = parse_spec(&yaml(&pubsub_spec(extra))).unwrap_err();
            assert!(
                format!("{err}").contains("must be a string"),
                "{extra:?}: {err}"
            );
        }
    }

    #[test]
    fn parse_spec_reads_persistent_config_block() {
        let spec = parse_spec(&yaml(&pubsub_spec(
            "  mode: persistent\n  persistent: { max_outstanding_messages: 25 }\n",
        )))
        .unwrap();
        assert_eq!(spec.persistent.max_outstanding_messages, 25);
        let spec = parse_spec(&yaml(&pubsub_spec(
            "  runtime: { mode: persistent, persistent: { max_outstanding_messages: 30 } }\n",
        )))
        .unwrap();
        assert_eq!(spec.persistent.max_outstanding_messages, 30);
    }

    #[test]
    fn parse_spec_rejects_unknown_persistent_keys() {
        let err = parse_spec(&yaml(&pubsub_spec(
            "  mode: persistent\n  persistent: { max_outstanding_message: 25 }\n",
        )))
        .unwrap_err();
        let msg = format!("{err}");
        assert!(
            msg.contains("unknown key 'max_outstanding_message'"),
            "{msg}"
        );
        assert!(msg.contains("max_outstanding_messages"), "{msg}");
    }

    #[test]
    fn parse_spec_rejects_non_mapping_persistent_block() {
        let err = parse_spec(&yaml(&pubsub_spec(
            "  mode: persistent\n  persistent: [1, 2]\n",
        )))
        .unwrap_err();
        assert!(format!("{err}").contains("must be a mapping"));
    }

    #[test]
    fn parse_spec_rejects_duplicate_persistent_blocks() {
        let err = parse_spec(&yaml(&pubsub_spec(
            "  mode: persistent\n  persistent: { max_outstanding_messages: 25 }\n  runtime: { persistent: { max_outstanding_messages: 30 } }\n",
        )))
        .unwrap_err();
        assert!(format!("{err}").contains("both"));
    }

    #[test]
    fn parse_spec_skips_persistent_block_in_poll_mode() {
        // Invalid in persistent mode, but ignored (warned) in poll mode.
        let spec = parse_spec(&yaml(&pubsub_spec(
            "  persistent: { not_a_key: 1, max_outstanding_messages: banana }\n",
        )))
        .unwrap();
        assert_eq!(spec.mode, SourceMode::Poll);
        assert_eq!(spec.persistent, PersistentConfig::default());
    }

    #[test]
    fn parse_spec_clamps_persistent_prefetch_to_max_in_flight() {
        // Default 100 clamped to the in-flight cap (info).
        let spec = parse_spec(&yaml(&pubsub_spec(
            "  mode: persistent\n  limits: { max_in_flight: 10 }\n",
        )))
        .unwrap();
        assert_eq!(spec.persistent.max_outstanding_messages, 10);
        assert_eq!(spec.persistent.max_messages_per_pull, 10);

        // Explicitly configured equal to the cap → accepted; the per-pull
        // batch is still clamped to the prefetch ceiling.
        let spec = parse_spec(&yaml(&pubsub_spec(
            "  mode: persistent\n  limits: { max_in_flight: 20 }\n  persistent: { max_outstanding_messages: 20, max_messages_per_pull: 50 }\n",
        )))
        .unwrap();
        assert_eq!(spec.persistent.max_outstanding_messages, 20);
        assert_eq!(spec.persistent.max_messages_per_pull, 20);

        // No max_in_flight → untouched.
        let spec = parse_spec(&yaml(&pubsub_spec(
            "  mode: persistent\n  persistent: { max_outstanding_messages: 500, max_messages_per_pull: 50 }\n",
        )))
        .unwrap();
        assert_eq!(spec.persistent.max_outstanding_messages, 500);
        assert_eq!(spec.persistent.max_messages_per_pull, 50);

        // Below the cap → untouched.
        let spec = parse_spec(&yaml(&pubsub_spec(
            "  mode: persistent\n  limits: { max_in_flight: 200 }\n  persistent: { max_outstanding_messages: 50, max_messages_per_pull: 25 }\n",
        )))
        .unwrap();
        assert_eq!(spec.persistent.max_outstanding_messages, 50);
        assert_eq!(spec.persistent.max_messages_per_pull, 25);
    }

    #[test]
    fn parse_spec_rejects_explicit_persistent_prefetch_above_max_in_flight() {
        for extra in [
            "  mode: persistent\n  limits: { max_in_flight: 20 }\n  persistent: { max_outstanding_messages: 500 }\n",
            "  runtime: { mode: persistent, persistent: { max_outstanding_messages: 21 } }\n  limits: { max_in_flight: 20 }\n",
        ] {
            let err = parse_spec(&yaml(&pubsub_spec(extra))).unwrap_err();
            let msg = format!("{err}");
            assert!(msg.contains("max_outstanding_messages"), "{msg}");
            assert!(msg.contains("limits.max_in_flight (20)"), "{msg}");
        }
        let err = parse_spec(&yaml(&pubsub_spec(
            "  mode: persistent\n  limits: { max_in_flight: 20 }\n  persistent: { max_outstanding_messages: 500 }\n",
        )))
        .unwrap_err();
        assert!(format!("{err}").contains("(500)"), "{err}");

        // The explicit value as written is compared, not its clamped form
        // (20000 clamps to 10000, which would fit under 15000).
        let err = parse_spec(&yaml(&pubsub_spec(
            "  mode: persistent\n  limits: { max_in_flight: 15000 }\n  persistent: { max_outstanding_messages: 20000 }\n",
        )))
        .unwrap_err();
        let msg = format!("{err}");
        assert!(msg.contains("(20000)"), "{msg}");
        assert!(msg.contains("limits.max_in_flight (15000)"), "{msg}");

        // Poll mode ignores the persistent block entirely.
        let spec = parse_spec(&yaml(&pubsub_spec(
            "  limits: { max_in_flight: 20 }\n  persistent: { max_outstanding_messages: 500 }\n",
        )))
        .unwrap();
        assert_eq!(spec.mode, SourceMode::Poll);
        assert_eq!(spec.persistent, PersistentConfig::default());
    }

    #[test]
    fn source_failure_backoff_detection_for_bounded_warning() {
        let with = yaml("on_source_failure: { backoff: { initial_ms: 100, max_ms: 200 } }\n");
        assert!(source_failure_sets_backoff(&with));
        let without = yaml("on_source_failure: { action: fail }\n");
        assert!(!source_failure_sets_backoff(&without));
        assert!(!source_failure_sets_backoff(&yaml("{}\n")));
        // Bounded spec with a backoff block still parses (warning only).
        let spec = parse_spec(&yaml(&format!(
            "{}  on_source_failure: {{ backoff: {{ initial_ms: 100, max_ms: 200 }} }}\n",
            nats_spec()
        )))
        .unwrap();
        assert_eq!(spec.mode, SourceMode::Poll);
        assert_eq!(spec.on_source_failure.backoff.initial_ms, 100);
    }

    #[test]
    fn parse_spec_applies_persistent_validated_ranges() {
        let spec = parse_spec(&yaml(&pubsub_spec(
            "  mode: persistent\n  persistent: { max_outstanding_messages: 0, pull_timeout: 1 }\n",
        )))
        .unwrap();
        assert_eq!(spec.persistent.max_outstanding_messages, 1);
        assert_eq!(spec.persistent.pull_timeout, Duration::from_secs(10));
    }

    #[test]
    fn parse_spec_project_passthrough_resolves_short_pubsub_name_in_poll_mode() {
        let spec = parse_spec(&yaml(&pubsub_spec("  endpoint: \"http://127.0.0.1:9\"\n"))).unwrap();
        assert_eq!(spec.mode, SourceMode::Poll);
        assert_eq!(spec.source_cfg.project.as_deref(), Some("demo"));
        // build_source does no I/O; the short name resolves with `project`.
        let source = build_source(&spec.source_cfg, &ExecutionContext::default())
            .expect("short subscription name + project resolves in poll mode");
        assert_eq!(source.source_name(), "pubsub");
        assert_eq!(
            noetl_tools::tools::source::pubsub::resolve_resource(
                "subscriptions",
                "subscription",
                "orders",
                spec.source_cfg.project.as_deref(),
            )
            .unwrap(),
            "projects/demo/subscriptions/orders"
        );
        // Without `project` the short name is rejected.
        let mut cfg = spec.source_cfg.clone();
        cfg.project = None;
        assert!(build_source(&cfg, &ExecutionContext::default()).is_err());
    }

    #[test]
    fn parse_spec_rejects_non_string_project() {
        let err = parse_spec(&yaml(
            "kind: Subscription\nspec:\n  source: pubsub\n  project: 12345\n  subscription: orders\n  dispatch: { playbook: p }\n",
        ))
        .unwrap_err();
        assert!(format!("{err}").contains("'project' must be a string"));
    }

    #[test]
    fn poll_timeout_caps_at_five_seconds() {
        let spec = parse_spec(&yaml(&pubsub_spec("  runtime: { timeout_ms: 10000 }\n"))).unwrap();
        assert_eq!(spec.timeout_ms, Some(10_000));
        assert_eq!(POLL_TIMEOUT_MAX_MS, 5_000);
        assert_eq!(effective_poll_timeout_ms(&spec), POLL_TIMEOUT_MAX_MS);
        let spec = parse_spec(&yaml(
            "kind: Subscription\nspec:\n  source: nats\n  stream: S\n  consumer: C\n  runtime: { timeout_ms: 3000 }\n  dispatch: { playbook: p }\n",
        ))
        .unwrap();
        assert_eq!(effective_poll_timeout_ms(&spec), 3_000);
    }

    #[test]
    fn default_poll_timeout_stays_one_second() {
        let spec = parse_spec(&yaml(nats_spec())).unwrap();
        assert!(spec.timeout_ms.is_none());
        assert_eq!(
            effective_poll_timeout_ms(&spec),
            noetl_tools::tools::source::POLL_TIMEOUT_DEFAULT_MS
        );
    }

    // -----------------------------------------------------------------------
    // on_source_failure parsing
    // -----------------------------------------------------------------------

    #[test]
    fn on_source_failure_defaults() {
        let cfg = SourceFailureCfg::default();
        assert_eq!(cfg.action, FailureAction::KeepRunning);
        assert_eq!(cfg.after_consecutive_errors, 0);
        assert_eq!(cfg.backoff.initial_ms, 500);
        assert_eq!(cfg.backoff.max_ms, 30_000);
        assert!(!cfg.alert.enabled);
        assert_eq!(cfg.alert.after, 3);
        assert_eq!(cfg.alert.cooldown_secs, 300);
        assert!(cfg.alert.playbook.is_none());
        assert!(cfg.alert.execution_pool.is_none());
    }

    #[test]
    fn on_source_failure_absent_block_keeps_running_silently() {
        for raw in [nats_spec().to_string(), pubsub_spec("  mode: persistent\n")] {
            let spec = parse_spec(&yaml(&raw)).unwrap();
            assert_eq!(spec.on_source_failure.action, FailureAction::KeepRunning);
            assert!(!spec.on_source_failure.alert.enabled);
        }
        // Setting only a threshold keeps the default action.
        let spec = parse_spec(&yaml(&pubsub_spec(
            "  on_source_failure: { after_consecutive_errors: 3 }\n",
        )))
        .unwrap();
        assert_eq!(spec.on_source_failure.action, FailureAction::KeepRunning);
    }

    #[test]
    fn on_source_failure_parses_full_block() {
        let spec = parse_spec(&yaml(&pubsub_spec(
            r#"  on_source_failure:
    action: keep_running
    after_consecutive_errors: 5
    backoff: { initial_ms: 100, max_ms: 1000 }
    alert:
      enabled: true
      after: 2
      cooldown_secs: 0
      playbook: ops/alerts/source
      execution_pool: alerts
"#,
        )))
        .unwrap();
        let cfg = &spec.on_source_failure;
        assert_eq!(cfg.action, FailureAction::KeepRunning);
        assert_eq!(cfg.after_consecutive_errors, 5);
        assert_eq!(cfg.backoff.initial_ms, 100);
        assert_eq!(cfg.backoff.max_ms, 1000);
        assert_eq!(cfg.alert.after, 2);
        assert_eq!(cfg.alert.cooldown_secs, 0);
        assert_eq!(cfg.alert.playbook.as_deref(), Some("ops/alerts/source"));
        assert_eq!(cfg.alert.execution_pool.as_deref(), Some("alerts"));
    }

    #[test]
    fn on_source_failure_rejects_invalid() {
        for (extra, needle) in [
            (
                "  on_source_failure: { action: explode }\n",
                "on_source_failure",
            ),
            ("  on_source_failure: { bogus: 1 }\n", "bogus"),
            ("  on_source_failure: { alert: { bogus: 1 } }\n", "bogus"),
            ("  on_source_failure: { backoff: { bogus: 1 } }\n", "bogus"),
            (
                "  on_source_failure: { backoff: { initial_ms: 0 } }\n",
                "initial_ms must be > 0",
            ),
            (
                "  on_source_failure: { backoff: { initial_ms: 1000, max_ms: 10 } }\n",
                "max_ms must be >=",
            ),
            (
                "  on_source_failure: { alert: { playbook: \" \" } }\n",
                "alert.playbook",
            ),
        ] {
            let err = parse_spec(&yaml(&pubsub_spec(extra))).unwrap_err();
            assert!(format!("{err}").contains(needle), "{extra:?}: {err}");
        }
    }

    #[test]
    fn failure_backoff_doubles_up_to_max() {
        let b = FailureBackoffCfg {
            initial_ms: 500,
            max_ms: 3_000,
        };
        assert_eq!(b.delay(0), Duration::from_millis(500));
        assert_eq!(b.delay(1), Duration::from_millis(1_000));
        assert_eq!(b.delay(2), Duration::from_millis(2_000));
        assert_eq!(b.delay(3), Duration::from_millis(3_000));
        assert_eq!(b.delay(200), Duration::from_millis(3_000));
    }

    #[test]
    fn shutdown_report_severity() {
        let clean = ShutdownReport::default();
        assert!(!shutdown_report_needs_warn(&clean));
        let mut ok = ShutdownReport::default();
        ok.acks_flushed = 3;
        ok.nacked_buffered = 7;
        assert!(!shutdown_report_needs_warn(&ok));
        type Setter = fn(&mut ShutdownReport);
        let setters: [Setter; 6] = [
            |r| r.timed_out = true,
            |r| r.nack_errors = 1,
            |r| r.settle_errors = 1,
            |r| r.releases_unconfirmed = 1,
            |r| r.unsettled_released = 1,
            |r| r.left_to_direct_settles = 1,
        ];
        for set in setters {
            let mut r = ShutdownReport::default();
            set(&mut r);
            assert!(shutdown_report_needs_warn(&r), "{r:?}");
            log_shutdown_report(1, &r);
        }
        log_shutdown_report(1, &ok);
    }

    // -----------------------------------------------------------------------
    // Hermetic runtime tests (fakes + paused tokio time)
    // -----------------------------------------------------------------------

    use noetl_tools::tools::source::{PersistentStats, PollOutcome, POLL_TIMEOUT_MAX_MS};
    use noetl_tools::ToolError;
    use std::collections::VecDeque;
    use std::sync::Mutex;

    type Log = Arc<Mutex<Vec<String>>>;

    fn log_push(log: &Log, s: impl Into<String>) {
        log.lock().unwrap().push(s.into());
    }

    fn entries(log: &Log) -> Vec<String> {
        log.lock().unwrap().clone()
    }

    fn index_of(log: &[String], needle: &str) -> usize {
        log.iter()
            .position(|s| s == needle)
            .unwrap_or_else(|| panic!("'{needle}' not in {log:?}"))
    }

    fn status(state: &str) -> SubscriptionStatus {
        SubscriptionStatus {
            subscription_id: "42".to_string(),
            path: "subscriptions/test".to_string(),
            catalog_id: String::new(),
            state: state.to_string(),
            last_event_type: String::new(),
        }
    }

    #[derive(Debug, Clone)]
    struct RecordedEvent {
        event_type: String,
        status: String,
        context: serde_json::Value,
    }

    #[derive(Debug, Clone)]
    struct RecordedExecute {
        path: String,
        payload: serde_json::Value,
        pool: Option<String>,
        dedup: Option<serde_json::Value>,
    }

    struct FakeControl {
        yaml: String,
        log: Log,
        /// Lifecycle states returned by `subscription_get`; the last repeats.
        states: Mutex<VecDeque<String>>,
        fail_activate: bool,
        events: Mutex<Vec<RecordedEvent>>,
        executes: Mutex<Vec<RecordedExecute>>,
        /// `get_credential` answers in order (the last repeats); `Err(())`
        /// is a lookup failure, empty means "not found".
        credentials: Mutex<VecDeque<Result<&'static str, ()>>>,
        /// Simulated control-plane latency for `emit_event` / `execute`
        /// (recorded first, then the call hangs this long).
        notify_delay: Option<Duration>,
    }

    impl FakeControl {
        fn new(yaml: String, log: Log, states: &[&str]) -> Self {
            Self {
                yaml,
                log,
                states: Mutex::new(states.iter().map(|s| s.to_string()).collect()),
                fail_activate: false,
                events: Mutex::new(Vec::new()),
                executes: Mutex::new(Vec::new()),
                credentials: Mutex::new(VecDeque::new()),
                notify_delay: None,
            }
        }

        fn with_credentials(self, answers: Vec<Result<&'static str, ()>>) -> Self {
            *self.credentials.lock().unwrap() = answers.into();
            self
        }

        fn events_of(&self, event_type: &str) -> Vec<RecordedEvent> {
            self.events
                .lock()
                .unwrap()
                .iter()
                .filter(|e| e.event_type == event_type)
                .cloned()
                .collect()
        }

        fn executes_of(&self, path: &str) -> Vec<RecordedExecute> {
            self.executes
                .lock()
                .unwrap()
                .iter()
                .filter(|e| e.path == path)
                .cloned()
                .collect()
        }
    }

    #[async_trait]
    impl SubscriptionControl for FakeControl {
        async fn get_catalog_content(&self, _path: &str) -> Result<String> {
            Ok(self.yaml.clone())
        }
        async fn get_credential(&self, alias: &str, _eid: i64) -> Result<Option<Credential>> {
            log_push(&self.log, format!("get_credential:{alias}"));
            let answer = {
                let mut q = self.credentials.lock().unwrap();
                if q.len() > 1 {
                    q.pop_front()
                } else {
                    q.front().cloned()
                }
            };
            match answer {
                None => Ok(None),
                Some(Err(())) => anyhow::bail!("credential service unavailable"),
                Some(Ok(token)) => Ok(Some(
                    serde_json::from_value(json!({
                        "id": "1",
                        "name": alias,
                        "type": "bearer",
                        "data": { "token": token },
                    }))
                    .unwrap(),
                )),
            }
        }
        async fn subscription_register(&self, _path: &str) -> Result<SubscriptionStatus> {
            log_push(&self.log, "register");
            Ok(status("REGISTERED"))
        }
        async fn subscription_lifecycle(
            &self,
            _id: i64,
            action: &str,
        ) -> Result<SubscriptionStatus> {
            log_push(&self.log, action);
            if action == "activate" && self.fail_activate {
                anyhow::bail!("activate refused");
            }
            Ok(status("ACTIVE"))
        }
        async fn subscription_get(&self, _id: i64) -> Result<SubscriptionStatus> {
            let mut states = self.states.lock().unwrap();
            let state = if states.len() > 1 {
                states.pop_front().unwrap()
            } else {
                states
                    .front()
                    .cloned()
                    .unwrap_or_else(|| "ACTIVE".to_string())
            };
            Ok(status(&state))
        }
        async fn execute(
            &self,
            path: &str,
            payload: serde_json::Value,
            execution_pool: Option<&str>,
            _trace: Option<&serde_json::Value>,
            _parent: Option<i64>,
            dedup: Option<&serde_json::Value>,
        ) -> Result<i64> {
            log_push(&self.log, format!("execute:{path}"));
            self.executes.lock().unwrap().push(RecordedExecute {
                path: path.to_string(),
                payload,
                pool: execution_pool.map(str::to_string),
                dedup: dedup.cloned(),
            });
            if let Some(d) = self.notify_delay {
                tokio::time::sleep(d).await;
            }
            Ok(1000)
        }
        async fn execute_batch(&self, _items: &[DispatchItem]) -> Result<Vec<BatchItemOutcome>> {
            Ok(Vec::new())
        }
        async fn emit_event(&self, event: ExecutorEvent) -> Result<()> {
            log_push(&self.log, format!("event:{}", event.event_type));
            self.events.lock().unwrap().push(RecordedEvent {
                event_type: event.event_type,
                status: event.status,
                context: event.context,
            });
            if let Some(d) = self.notify_delay {
                tokio::time::sleep(d).await;
            }
            Ok(())
        }
        fn spool_client(&self) -> Option<ControlPlaneClient> {
            None
        }
    }

    /// One scripted poll result.
    #[derive(Debug, Clone)]
    enum Step {
        /// Return this many messages.
        Msgs(usize),
        /// Transient error.
        Err(&'static str),
        /// Permanent failure: health becomes `Failed`, poll errors forever.
        Fail(&'static str),
        /// Set health + `stats().transient_errors`, then wait out the poll
        /// timeout and return empty (a persistent handle that is starting
        /// up, backing off or idle).
        Empty(SourceHealth, u64),
        /// Set health + `stats().transient_errors`, then return this many
        /// messages (a failed / backing-off handle draining its buffer).
        MsgsWith(usize, SourceHealth, u64),
        /// The driver stopped: health becomes `ShutDown` and this and every
        /// later poll returns empty.  The fake returns at once, which is the
        /// tools 6.6.0 path for a handle with `shut_down` set; a driver that
        /// merely finished waits out the poll timeout instead.  Returning at
        /// once is the stricter case for the no-spin checks.
        ShutDown,
        /// Like [`Step::ShutDown`], but this poll still hands out this many
        /// buffered messages first.
        ShutDownWith(usize),
    }

    fn outcome(n: usize) -> PollOutcome {
        PollOutcome {
            messages: (0..n)
                .map(|i| PolledMessage {
                    id: format!("m{i}"),
                    data: json!({ "i": i }),
                    headers: Default::default(),
                    attributes: json!({}),
                    metadata: json!({}),
                    ack_id: None,
                })
                .collect(),
            acked: true,
            ack_ids: Vec::new(),
            ack_error: None,
        }
    }

    /// Shared scripted-poll behavior; an exhausted script waits out the poll
    /// timeout and returns empty (like an idle source).
    struct Script {
        name: &'static str,
        log: Log,
        steps: Mutex<VecDeque<Step>>,
        failed: Mutex<Option<String>>,
        /// Persistent health when not failed (default `Connected`).
        health: Mutex<SourceHealth>,
        transient_errors: Mutex<u64>,
        poll_times: Mutex<Vec<tokio::time::Instant>>,
        /// Set by [`Step::ShutDown`] / [`Step::ShutDownWith`]: polls return
        /// empty at once (see [`Step::ShutDown`]).
        driver_stopped: Mutex<bool>,
    }

    impl Script {
        fn new(name: &'static str, log: Log, steps: Vec<Step>) -> Self {
            Self {
                name,
                log,
                steps: Mutex::new(steps.into()),
                failed: Mutex::new(None),
                health: Mutex::new(SourceHealth::Connected),
                transient_errors: Mutex::new(0),
                poll_times: Mutex::new(Vec::new()),
                driver_stopped: Mutex::new(false),
            }
        }

        async fn poll(&self, opts: &PollOptions) -> Result<PollOutcome, ToolError> {
            log_push(&self.log, format!("{}:poll", self.name));
            self.poll_times
                .lock()
                .unwrap()
                .push(tokio::time::Instant::now());
            if let Some(reason) = self.failed.lock().unwrap().clone() {
                return Err(ToolError::Configuration(reason));
            }
            if *self.driver_stopped.lock().unwrap() {
                return Ok(outcome(0));
            }
            let step = self.steps.lock().unwrap().pop_front();
            match step {
                Some(Step::Msgs(n)) => Ok(outcome(n)),
                Some(Step::Err(e)) => Err(ToolError::ExecutionFailed(e.to_string())),
                Some(Step::Fail(reason)) => {
                    *self.failed.lock().unwrap() = Some(reason.to_string());
                    Err(ToolError::Configuration(reason.to_string()))
                }
                Some(Step::MsgsWith(n, health, transient)) => {
                    *self.health.lock().unwrap() = health;
                    *self.transient_errors.lock().unwrap() = transient;
                    Ok(outcome(n))
                }
                Some(Step::ShutDown) => {
                    *self.health.lock().unwrap() = SourceHealth::ShutDown;
                    *self.driver_stopped.lock().unwrap() = true;
                    Ok(outcome(0))
                }
                Some(Step::ShutDownWith(n)) => {
                    *self.health.lock().unwrap() = SourceHealth::ShutDown;
                    *self.driver_stopped.lock().unwrap() = true;
                    Ok(outcome(n))
                }
                Some(Step::Empty(health, transient)) => {
                    *self.health.lock().unwrap() = health;
                    *self.transient_errors.lock().unwrap() = transient;
                    tokio::time::sleep(Duration::from_millis(opts.timeout_ms)).await;
                    Ok(outcome(0))
                }
                None => {
                    tokio::time::sleep(Duration::from_millis(opts.timeout_ms)).await;
                    Ok(outcome(0))
                }
            }
        }
    }

    struct FakePollSource(Arc<Script>);

    #[async_trait]
    impl SourceClient for FakePollSource {
        fn source_name(&self) -> &'static str {
            "nats"
        }
        async fn poll(&self, opts: &PollOptions) -> Result<PollOutcome, ToolError> {
            self.0.poll(opts).await
        }
    }

    struct FakePersistentSource {
        script: Arc<Script>,
        report: ShutdownReport,
    }

    #[async_trait]
    impl SourceClient for FakePersistentSource {
        fn source_name(&self) -> &'static str {
            "pubsub"
        }
        async fn poll(&self, opts: &PollOptions) -> Result<PollOutcome, ToolError> {
            self.script.poll(opts).await
        }
    }

    #[async_trait]
    impl PersistentSource for FakePersistentSource {
        fn stats(&self) -> PersistentStats {
            let mut stats = PersistentStats::default();
            stats.transient_errors = *self.script.transient_errors.lock().unwrap();
            stats
        }
        fn health(&self) -> SourceHealth {
            match self.script.failed.lock().unwrap().clone() {
                Some(reason) => SourceHealth::Failed { reason },
                None => self.script.health.lock().unwrap().clone(),
            }
        }
        async fn pause(&self) {
            log_push(&self.script.log, format!("{}:pause", self.script.name));
        }
        async fn resume(&self) {
            log_push(&self.script.log, format!("{}:resume", self.script.name));
        }
        async fn shutdown(&self, _mode: ShutdownMode, _within: Duration) -> ShutdownReport {
            log_push(&self.script.log, format!("{}:shutdown", self.script.name));
            self.report.clone()
        }
        fn as_source_client(&self) -> &dyn SourceClient {
            self
        }
    }

    /// Hands out prepared sources in order; an empty queue (or `fail_*`)
    /// makes the build fail.
    struct FakeFactory {
        log: Log,
        poll: Mutex<Option<Arc<Script>>>,
        persistent: Mutex<VecDeque<Arc<Script>>>,
        built_configs: Mutex<Vec<PersistentConfig>>,
        /// `ctx.secrets` of every persistent build.
        built_secrets: Mutex<Vec<std::collections::HashMap<String, String>>>,
    }

    impl FakeFactory {
        fn new(log: Log) -> Self {
            Self {
                log,
                poll: Mutex::new(None),
                persistent: Mutex::new(VecDeque::new()),
                built_configs: Mutex::new(Vec::new()),
                built_secrets: Mutex::new(Vec::new()),
            }
        }
        fn with_poll(self, script: Arc<Script>) -> Self {
            *self.poll.lock().unwrap() = Some(script);
            self
        }
        fn with_persistent(self, script: Arc<Script>) -> Self {
            self.persistent.lock().unwrap().push_back(script);
            self
        }
    }

    impl SourceFactory for FakeFactory {
        fn build_poll(
            &self,
            _cfg: &SubscriptionConfig,
            _ctx: &ExecutionContext,
        ) -> Result<Box<dyn SourceClient>> {
            log_push(&self.log, "build_poll");
            let script = self
                .poll
                .lock()
                .unwrap()
                .clone()
                .context("no fake poll source")?;
            Ok(Box::new(FakePollSource(script)))
        }
        fn build_persistent(
            &self,
            _cfg: &SubscriptionConfig,
            ctx: &ExecutionContext,
            persistent: PersistentConfig,
        ) -> Result<Arc<dyn PersistentSource>> {
            log_push(&self.log, "build_persistent");
            self.built_configs.lock().unwrap().push(persistent);
            self.built_secrets.lock().unwrap().push(ctx.secrets.clone());
            let script = self
                .persistent
                .lock()
                .unwrap()
                .pop_front()
                .context("fake persistent build refused")?;
            Ok(Arc::new(FakePersistentSource {
                script,
                report: ShutdownReport::default(),
            }))
        }
    }

    fn runtime(control: Arc<FakeControl>, factory: Arc<FakeFactory>) -> SubscriptionRuntime {
        SubscriptionRuntime {
            client: control,
            sources: factory,
            worker_id: "worker-test".to_string(),
            subscription_path: "subscriptions/test".to_string(),
            metrics_bind: String::new(),
            nats_url: String::new(),
        }
    }

    fn script(name: &'static str, log: &Log, steps: Vec<Step>) -> Arc<Script> {
        Arc::new(Script::new(name, log.clone(), steps))
    }

    fn after(secs: u64) -> impl std::future::Future<Output = ()> {
        tokio::time::sleep(Duration::from_secs(secs))
    }

    #[tokio::test(start_paused = true)]
    async fn persistent_lifecycle_order_builds_after_activate_and_cleans_up() {
        let log = Log::default();
        let control = Arc::new(FakeControl::new(
            pubsub_spec("  mode: persistent\n  limits: { max_in_flight: 7 }\n"),
            log.clone(),
            &["ACTIVE", "ACTIVE", "DEACTIVATED"],
        ));
        let p1 = script("p1", &log, vec![Step::Msgs(2)]);
        let factory = Arc::new(FakeFactory::new(log.clone()).with_persistent(p1));
        let rt = runtime(control.clone(), factory.clone());
        rt.run_inner(std::future::pending()).await.unwrap();

        let log = entries(&log);
        let register = index_of(&log, "register");
        let activate = index_of(&log, "activate");
        let build = index_of(&log, "build_persistent");
        let first_poll = index_of(&log, "p1:poll");
        let shutdown = index_of(&log, "p1:shutdown");
        let drain = index_of(&log, "drain");
        let deactivate = index_of(&log, "deactivate");
        assert!(register < activate && activate < build && build < first_poll);
        assert!(first_poll < shutdown && shutdown < drain && drain < deactivate);
        assert_eq!(
            control.executes_of("p").len(),
            2,
            "both messages dispatched"
        );
        // The prefetch clamp reached the factory.
        let cfgs = factory.built_configs.lock().unwrap();
        assert_eq!(cfgs[0].max_outstanding_messages, 7);
    }

    #[tokio::test(start_paused = true)]
    async fn activate_failure_still_drains_and_deactivates() {
        let log = Log::default();
        let mut control = FakeControl::new(
            pubsub_spec("  mode: persistent\n"),
            log.clone(),
            &["ACTIVE"],
        );
        control.fail_activate = true;
        let control = Arc::new(control);
        let factory =
            Arc::new(FakeFactory::new(log.clone()).with_persistent(script("p1", &log, vec![])));
        let err = runtime(control, factory)
            .run_inner(std::future::pending())
            .await
            .unwrap_err();
        assert!(format!("{err:#}").contains("activate"));
        let log = entries(&log);
        assert!(!log.contains(&"build_persistent".to_string()), "{log:?}");
        assert!(index_of(&log, "drain") < index_of(&log, "deactivate"));
    }

    #[tokio::test(start_paused = true)]
    async fn spool_build_failure_still_drains_and_deactivates() {
        let log = Log::default();
        let control = Arc::new(FakeControl::new(
            pubsub_spec(
                "  mode: persistent\n  spool: { mode: buffer_and_ack, backend: local_disk, path: /nonexistent/spool }\n",
            ),
            log.clone(),
            &["ACTIVE"],
        ));
        let factory =
            Arc::new(FakeFactory::new(log.clone()).with_persistent(script("p1", &log, vec![])));
        let err = runtime(control, factory)
            .run_inner(std::future::pending())
            .await
            .unwrap_err();
        assert!(format!("{err:#}").contains("spool"));
        let log = entries(&log);
        assert!(!log.contains(&"build_persistent".to_string()), "{log:?}");
        assert!(index_of(&log, "activate") < index_of(&log, "drain"));
        assert!(index_of(&log, "drain") < index_of(&log, "deactivate"));
    }

    #[tokio::test(start_paused = true)]
    async fn source_build_failure_still_drains_and_deactivates() {
        let log = Log::default();
        let control = Arc::new(FakeControl::new(
            pubsub_spec("  mode: persistent\n"),
            log.clone(),
            &["ACTIVE"],
        ));
        // No prepared persistent source → build fails.
        let factory = Arc::new(FakeFactory::new(log.clone()));
        let err = runtime(control, factory)
            .run_inner(std::future::pending())
            .await
            .unwrap_err();
        assert!(format!("{err:#}").contains("refused"));
        let log = entries(&log);
        assert!(index_of(&log, "build_persistent") < index_of(&log, "drain"));
        assert!(index_of(&log, "drain") < index_of(&log, "deactivate"));
    }

    #[tokio::test(start_paused = true)]
    async fn lifecycle_pause_and_resume_reach_the_persistent_handle() {
        let log = Log::default();
        let control = Arc::new(FakeControl::new(
            pubsub_spec("  mode: persistent\n"),
            log.clone(),
            &["PAUSED", "ACTIVE", "DEACTIVATED"],
        ));
        let factory =
            Arc::new(FakeFactory::new(log.clone()).with_persistent(script("p1", &log, vec![])));
        runtime(control, factory)
            .run_inner(std::future::pending())
            .await
            .unwrap();
        let log = entries(&log);
        let pause = index_of(&log, "p1:pause");
        let resume = index_of(&log, "p1:resume");
        let poll = index_of(&log, "p1:poll");
        assert!(pause < resume && resume < poll, "{log:?}");
        assert_eq!(log.iter().filter(|s| *s == "p1:pause").count(), 1);
        assert!(index_of(&log, "p1:shutdown") < index_of(&log, "drain"));
    }

    #[tokio::test(start_paused = true)]
    async fn throttle_pauses_and_resumes_the_persistent_handle() {
        let log = Log::default();
        let control = Arc::new(FakeControl::new(
            pubsub_spec("  mode: persistent\n  limits: { max_dispatch_per_sec: 1 }\n"),
            log.clone(),
            &["ACTIVE"],
        ));
        let factory = Arc::new(FakeFactory::new(log.clone()).with_persistent(script(
            "p1",
            &log,
            vec![Step::Msgs(1), Step::Msgs(1)],
        )));
        runtime(control.clone(), factory)
            .run_inner(after(4))
            .await
            .unwrap();
        let log = entries(&log);
        let pause = index_of(&log, "p1:pause");
        let resume = index_of(&log, "p1:resume");
        assert!(
            index_of(&log, "p1:poll") < pause && pause < resume,
            "{log:?}"
        );
        assert_eq!(control.events_of("subscription.rate_limited").len(), 1);
        assert_eq!(control.executes_of("p").len(), 2);
    }

    #[tokio::test(start_paused = true)]
    async fn persistent_empty_poll_skips_idle_sleep() {
        let log = Log::default();
        let control = Arc::new(FakeControl::new(
            pubsub_spec("  mode: persistent\n  runtime: { timeout_ms: 1000 }\n"),
            log.clone(),
            &["ACTIVE"],
        ));
        let p1 = script("p1", &log, vec![]);
        let factory = Arc::new(FakeFactory::new(log.clone()).with_persistent(p1.clone()));
        runtime(control, factory).run_inner(after(4)).await.unwrap();
        let times = p1.poll_times.lock().unwrap().clone();
        assert!(times.len() >= 3, "{times:?}");
        for w in times.windows(2) {
            assert_eq!(w[1] - w[0], Duration::from_millis(1000), "no extra 500ms");
        }
    }

    #[tokio::test(start_paused = true)]
    async fn poll_mode_empty_poll_keeps_idle_sleep() {
        let log = Log::default();
        let control = Arc::new(FakeControl::new(
            "kind: Subscription\nspec:\n  source: nats\n  stream: S\n  consumer: C\n  runtime: { timeout_ms: 1000 }\n  dispatch: { playbook: p }\n".to_string(),
            log.clone(),
            &["ACTIVE"],
        ));
        let s = script("s", &log, vec![]);
        let factory = Arc::new(FakeFactory::new(log.clone()).with_poll(s.clone()));
        runtime(control, factory).run_inner(after(4)).await.unwrap();
        let times = s.poll_times.lock().unwrap().clone();
        assert!(times.len() >= 2, "{times:?}");
        for w in times.windows(2) {
            assert_eq!(w[1] - w[0], Duration::from_millis(1500));
        }
    }

    #[tokio::test(start_paused = true)]
    async fn permanent_failure_under_fail_emits_and_cleans_up() {
        let log = Log::default();
        let control = Arc::new(FakeControl::new(
            pubsub_spec(
                "  mode: persistent\n  on_source_failure: { action: fail, alert: { enabled: true } }\n",
            ),
            log.clone(),
            &["ACTIVE"],
        ));
        let factory = Arc::new(FakeFactory::new(log.clone()).with_persistent(script(
            "p1",
            &log,
            vec![Step::Fail("PERMISSION_DENIED")],
        )));
        let err = runtime(control.clone(), factory)
            .run_inner(std::future::pending())
            .await
            .unwrap_err();
        assert!(format!("{err}").contains("permanent"), "{err}");

        let alerts = control.events_of("subscription.source.alert");
        assert_eq!(alerts.len(), 1, "permanent alerts immediately");
        assert_eq!(alerts[0].status, "ALERT");
        assert_eq!(alerts[0].context["failure_kind"], "permanent");
        assert_eq!(alerts[0].context["action"], "fail");
        let failed = control.events_of("subscription.source.failed");
        assert_eq!(failed.len(), 1);
        assert_eq!(failed[0].status, "FAILED");

        let log = entries(&log);
        let alert = index_of(&log, "event:subscription.source.alert");
        let failed = index_of(&log, "event:subscription.source.failed");
        let shutdown = index_of(&log, "p1:shutdown");
        assert!(alert < failed && failed < shutdown, "{log:?}");
        assert!(shutdown < index_of(&log, "drain"));
        assert!(index_of(&log, "drain") < index_of(&log, "deactivate"));
        assert_eq!(log.iter().filter(|s| *s == "build_persistent").count(), 1);
    }

    #[tokio::test(start_paused = true)]
    async fn permanent_failure_under_fail_emits_failed_with_alerts_omitted() {
        // `alert.enabled` omitted (default false): `.failed` is still written
        // exactly once; `.alert`, `.recovered` and the alert playbook are not.
        let log = Log::default();
        let control = Arc::new(FakeControl::new(
            pubsub_spec(
                "  mode: persistent\n  on_source_failure: { action: fail, alert: { playbook: ops/alert } }\n",
            ),
            log.clone(),
            &["ACTIVE"],
        ));
        let factory = Arc::new(FakeFactory::new(log.clone()).with_persistent(script(
            "p1",
            &log,
            vec![Step::Fail("PERMISSION_DENIED")],
        )));
        let err = runtime(control.clone(), factory)
            .run_inner(std::future::pending())
            .await
            .unwrap_err();
        assert!(format!("{err}").contains("permanent"), "{err}");

        let failed = control.events_of("subscription.source.failed");
        assert_eq!(failed.len(), 1);
        assert_eq!(failed[0].status, "FAILED");
        assert_eq!(failed[0].context["failure_kind"], "permanent");
        assert_eq!(failed[0].context["action"], "fail");
        assert!(control.events_of("subscription.source.alert").is_empty());
        assert!(control
            .events_of("subscription.source.recovered")
            .is_empty());
        assert!(control.executes_of("ops/alert").is_empty());

        let log = entries(&log);
        let failed = index_of(&log, "event:subscription.source.failed");
        let shutdown = index_of(&log, "p1:shutdown");
        assert!(failed < shutdown, "{log:?}");
        assert!(shutdown < index_of(&log, "drain"));
        assert!(index_of(&log, "drain") < index_of(&log, "deactivate"));
    }

    #[tokio::test(start_paused = true)]
    async fn permanent_failure_under_keep_running_rebuilds_and_recovers() {
        let log = Log::default();
        let control = Arc::new(FakeControl::new(
            pubsub_spec(
                "  mode: persistent\n  on_source_failure: { action: keep_running, alert: { enabled: true, playbook: ops/alert } }\n",
            ),
            log.clone(),
            &["ACTIVE"],
        ));
        let factory = Arc::new(
            FakeFactory::new(log.clone())
                .with_persistent(script("p1", &log, vec![Step::Fail("NOT_FOUND")]))
                .with_persistent(script("p2", &log, vec![Step::Msgs(1)])),
        );
        runtime(control.clone(), factory)
            .run_inner(after(3))
            .await
            .unwrap();

        let log = entries(&log);
        let alert = index_of(&log, "event:subscription.source.alert");
        let p1_shutdown = index_of(&log, "p1:shutdown");
        let p2_poll = index_of(&log, "p2:poll");
        let recovered = index_of(&log, "event:subscription.source.recovered");
        assert!(alert < p1_shutdown && p1_shutdown < p2_poll && p2_poll < recovered);
        assert_eq!(log.iter().filter(|s| *s == "build_persistent").count(), 2);
        assert!(control.events_of("subscription.source.failed").is_empty());
        assert_eq!(
            control.events_of("subscription.source.recovered")[0].status,
            "RECOVERED"
        );
        // Alert playbook got the context; the message was dispatched after.
        let alerts = control.executes_of("ops/alert");
        assert_eq!(alerts.len(), 1);
        assert_eq!(alerts[0].payload["alert"]["failure_kind"], "permanent");
        assert_eq!(alerts[0].payload["alert"]["action"], "keep_running");
        assert_eq!(control.executes_of("p").len(), 1);
        // Shutdown at exit hits the rebuilt handle.
        assert!(index_of(&log, "p2:shutdown") < index_of(&log, "drain"));
    }

    #[tokio::test(start_paused = true)]
    async fn driver_shutdown_under_keep_running_rebuilds_without_spinning() {
        let log = Log::default();
        let control = Arc::new(FakeControl::new(
            pubsub_spec(
                "  mode: persistent\n  on_source_failure: { action: keep_running, backoff: { initial_ms: 1000, max_ms: 1000 } }\n",
            ),
            log.clone(),
            &["ACTIVE"],
        ));
        let p1 = script("p1", &log, vec![Step::ShutDown]);
        let factory = Arc::new(
            FakeFactory::new(log.clone())
                .with_persistent(p1.clone())
                .with_persistent(script("p2", &log, vec![Step::Msgs(1)])),
        );
        runtime(control.clone(), factory)
            .run_inner(after(5))
            .await
            .unwrap();
        // One poll saw ShutDown (the fake returns empty at once); no busy
        // loop on the dead handle.
        assert_eq!(p1.poll_times.lock().unwrap().len(), 1);
        let log = entries(&log);
        assert_eq!(log.iter().filter(|s| *s == "build_persistent").count(), 2);
        let p1_shutdown = index_of(&log, "p1:shutdown");
        assert!(p1_shutdown < index_of(&log, "p2:poll"), "{log:?}");
        assert_eq!(control.executes_of("p").len(), 1);
        assert!(control.events_of("subscription.source.failed").is_empty());
    }

    #[tokio::test(start_paused = true)]
    async fn driver_shutdown_under_fail_exits_with_error() {
        let log = Log::default();
        let control = Arc::new(FakeControl::new(
            pubsub_spec("  mode: persistent\n  on_source_failure: { action: fail }\n"),
            log.clone(),
            &["ACTIVE"],
        ));
        let p1 = script("p1", &log, vec![Step::ShutDown]);
        let factory = Arc::new(FakeFactory::new(log.clone()).with_persistent(p1.clone()));
        let err = tokio::time::timeout(
            Duration::from_secs(60),
            runtime(control.clone(), factory).run_inner(std::future::pending()),
        )
        .await
        .expect("must exit, not spin")
        .unwrap_err();
        assert!(format!("{err}").contains("permanent"), "{err}");
        assert_eq!(p1.poll_times.lock().unwrap().len(), 1);
        // Alerts default to disabled, but the triggered `action: fail` still
        // writes `.failed` once.
        assert_eq!(control.events_of("subscription.source.failed").len(), 1);
        assert!(control.events_of("subscription.source.alert").is_empty());
        let log = entries(&log);
        assert_eq!(log.iter().filter(|s| *s == "build_persistent").count(), 1);
        assert!(index_of(&log, "p1:shutdown") < index_of(&log, "drain"));
        assert!(index_of(&log, "drain") < index_of(&log, "deactivate"));
    }

    #[tokio::test(start_paused = true)]
    async fn driver_shutdown_during_worker_shutdown_is_not_a_failure() {
        let log = Log::default();
        let control = Arc::new(FakeControl::new(
            pubsub_spec("  mode: persistent\n  on_source_failure: { action: fail }\n"),
            log.clone(),
            &["ACTIVE"],
        ));
        let factory = Arc::new(FakeFactory::new(log.clone()).with_persistent(script(
            "p1",
            &log,
            vec![Step::ShutDown],
        )));
        // Shutdown is pending while the poll races it, then fires before
        // the ShutDown health is classified (worker stopping): the loop must
        // exit normally, not fail or rebuild.
        struct ReadyOnSecondPoll(u32);
        impl std::future::Future for ReadyOnSecondPoll {
            type Output = ();
            fn poll(
                mut self: std::pin::Pin<&mut Self>,
                _cx: &mut std::task::Context<'_>,
            ) -> std::task::Poll<()> {
                self.0 += 1;
                if self.0 >= 2 {
                    std::task::Poll::Ready(())
                } else {
                    std::task::Poll::Pending
                }
            }
        }
        runtime(control.clone(), factory)
            .run_inner(ReadyOnSecondPoll(0))
            .await
            .unwrap();
        let log = entries(&log);
        assert!(log.iter().any(|s| s == "p1:poll"), "{log:?}");
        assert_eq!(log.iter().filter(|s| *s == "build_persistent").count(), 1);
        assert!(control.events_of("subscription.source.failed").is_empty());
    }

    #[tokio::test(start_paused = true)]
    async fn driver_shutdown_with_buffered_messages_during_worker_shutdown_stops_after_batch() {
        let log = Log::default();
        let control = Arc::new(FakeControl::new(
            pubsub_spec("  mode: persistent\n  on_source_failure: { action: fail }\n"),
            log.clone(),
            &["ACTIVE"],
        ));
        let p1 = script("p1", &log, vec![Step::ShutDownWith(2)]);
        let factory = Arc::new(FakeFactory::new(log.clone()).with_persistent(p1.clone()));
        // Like the production `async {}` signal: pending while the poll races
        // it, ready once when the ShutDown health is classified, and a panic
        // if polled again after completing.
        struct ReadyOnceOnSecondPoll(u32);
        impl std::future::Future for ReadyOnceOnSecondPoll {
            type Output = ();
            fn poll(
                mut self: std::pin::Pin<&mut Self>,
                _cx: &mut std::task::Context<'_>,
            ) -> std::task::Poll<()> {
                self.0 += 1;
                match self.0 {
                    1 => std::task::Poll::Pending,
                    2 => std::task::Poll::Ready(()),
                    _ => panic!("shutdown signal polled after completion"),
                }
            }
        }
        tokio::time::timeout(
            Duration::from_secs(60),
            runtime(control.clone(), factory).run_inner(ReadyOnceOnSecondPoll(0)),
        )
        .await
        .expect("must stop after the batch")
        .unwrap();
        // The buffered messages were dispatched, then the loop stopped
        // without polling the dead handle again.
        assert_eq!(control.executes_of("p").len(), 2);
        assert_eq!(p1.poll_times.lock().unwrap().len(), 1);
        let log = entries(&log);
        assert_eq!(log.iter().filter(|s| *s == "build_persistent").count(), 1);
        assert!(control.events_of("subscription.source.failed").is_empty());
        assert!(index_of(&log, "p1:shutdown") < index_of(&log, "drain"));
        assert!(index_of(&log, "drain") < index_of(&log, "deactivate"));
    }

    #[tokio::test(start_paused = true)]
    async fn keep_running_retries_failed_rebuild_with_backoff() {
        let log = Log::default();
        let control = Arc::new(FakeControl::new(
            pubsub_spec(
                "  mode: persistent\n  on_source_failure: { action: keep_running, backoff: { initial_ms: 1000, max_ms: 4000 }, alert: { enabled: true } }\n",
            ),
            log.clone(),
            &["ACTIVE"],
        ));
        // Only one handle: every rebuild fails.
        let factory = Arc::new(FakeFactory::new(log.clone()).with_persistent(script(
            "p1",
            &log,
            vec![Step::Fail("UNAUTHENTICATED")],
        )));
        runtime(control.clone(), factory)
            .run_inner(after(10))
            .await
            .unwrap();
        let log = entries(&log);
        // Errors at t=0 (1s), 1 (2s), 3 (4s) → rebuilds at t=1, 3, 7; t=7's 4s
        // backoff is cut by shutdown at t=10.
        let builds = log.iter().filter(|s| *s == "build_persistent").count();
        assert_eq!(builds, 1 + 3, "{log:?}");
        // Default cooldown (300s): one alert per episode.
        assert_eq!(control.events_of("subscription.source.alert").len(), 1);
    }

    #[tokio::test(start_paused = true)]
    async fn transient_errors_alert_with_cooldown_and_dispatch_playbook() {
        let log = Log::default();
        let control = Arc::new(FakeControl::new(
            "kind: Subscription\nspec:\n  source: nats\n  stream: S\n  consumer: C\n  dispatch: { playbook: p, execution_pool: work }\n  on_source_failure: { alert: { enabled: true, after: 2, cooldown_secs: 10, playbook: ops/alert } }\n".to_string(),
            log.clone(),
            &["ACTIVE"],
        ));
        let steps = vec![Step::Err("connection refused"); 60];
        let factory = Arc::new(FakeFactory::new(log.clone()).with_poll(script("s", &log, steps)));
        runtime(control.clone(), factory)
            .run_inner(after(25))
            .await
            .unwrap();
        // Errors every 500ms: alert at error 2 (t=0.5s), then t=10.5s, 20.5s.
        let alerts = control.events_of("subscription.source.alert");
        assert_eq!(alerts.len(), 3, "{alerts:?}");
        assert_eq!(alerts[0].context["failure_kind"], "transient");
        assert_eq!(alerts[0].context["consecutive_failures"], 2);
        assert_eq!(alerts[0].context["suppressed_since_last"], 0);
        assert_eq!(alerts[1].context["suppressed_since_last"], 19);
        assert_eq!(alerts[0].context["episode"], 1);
        // Transient + after_consecutive_errors 0 → never fails.
        assert!(control.events_of("subscription.source.failed").is_empty());
        let plays = control.executes_of("ops/alert");
        assert_eq!(plays.len(), 3);
        assert_eq!(
            plays[0].pool.as_deref(),
            Some("work"),
            "falls back to dispatch pool"
        );
        let dedup = plays[0].dedup.as_ref().unwrap();
        assert_eq!(dedup["key"], "subscription-source-alert:42:nats:1:1");
        assert_eq!(dedup["window_secs"], 10);
        // Each repeat alert of the episode gets its own key.
        assert_eq!(
            plays[1].dedup.as_ref().unwrap()["key"],
            "subscription-source-alert:42:nats:1:2"
        );
        assert_eq!(plays[2].payload["alert"]["alert_seq"], 3);
        assert_eq!(plays[0].payload["alert"]["source"], "nats");
    }

    #[tokio::test(start_paused = true)]
    async fn zero_cooldown_alerts_once_per_episode_and_recovers() {
        let log = Log::default();
        let control = Arc::new(FakeControl::new(
            "kind: Subscription\nspec:\n  source: nats\n  stream: S\n  consumer: C\n  dispatch: { playbook: p }\n  on_source_failure: { alert: { enabled: true, after: 1, cooldown_secs: 0 } }\n".to_string(),
            log.clone(),
            &["ACTIVE"],
        ));
        let mut steps = vec![Step::Err("e"); 5];
        steps.push(Step::Msgs(0));
        steps.extend(vec![Step::Err("e"); 3]);
        let factory = Arc::new(FakeFactory::new(log.clone()).with_poll(script("s", &log, steps)));
        runtime(control.clone(), factory)
            .run_inner(after(10))
            .await
            .unwrap();
        let alerts = control.events_of("subscription.source.alert");
        assert_eq!(alerts.len(), 2, "one per episode");
        assert_eq!(alerts[0].context["episode"], 1);
        assert_eq!(alerts[1].context["episode"], 2);
        assert_eq!(control.events_of("subscription.source.recovered").len(), 2);
    }

    #[tokio::test(start_paused = true)]
    async fn repeated_transient_errors_fail_when_threshold_set() {
        let log = Log::default();
        let control = Arc::new(FakeControl::new(
            "kind: Subscription\nspec:\n  source: nats\n  stream: S\n  consumer: C\n  dispatch: { playbook: p }\n  on_source_failure: { action: fail, after_consecutive_errors: 3, alert: { enabled: false, playbook: ops/alert } }\n".to_string(),
            log.clone(),
            &["ACTIVE"],
        ));
        let factory = Arc::new(FakeFactory::new(log.clone()).with_poll(script(
            "s",
            &log,
            vec![Step::Err("e"); 10],
        )));
        let err = runtime(control.clone(), factory)
            .run_inner(std::future::pending())
            .await
            .unwrap_err();
        assert!(format!("{err}").contains("3 consecutive"), "{err}");
        // Alerts disabled: no `.alert` / `.recovered` and no alert playbook,
        // but `action: fail` still writes `.failed` exactly once, then the
        // runtime exits with the error after drain + deactivate.
        assert!(control.events_of("subscription.source.alert").is_empty());
        assert!(control
            .events_of("subscription.source.recovered")
            .is_empty());
        assert!(control.executes_of("ops/alert").is_empty());
        let failed = control.events_of("subscription.source.failed");
        assert_eq!(failed.len(), 1);
        assert_eq!(failed[0].status, "FAILED");
        assert_eq!(failed[0].context["action"], "fail");
        assert_eq!(failed[0].context["action_triggered"], true);
        assert_eq!(failed[0].context["consecutive_failures"], 3);
        let log = entries(&log);
        assert_eq!(log.iter().filter(|s| *s == "s:poll").count(), 3);
        assert!(index_of(&log, "event:subscription.source.failed") < index_of(&log, "drain"));
        assert!(index_of(&log, "drain") < index_of(&log, "deactivate"));
    }

    #[tokio::test(start_paused = true)]
    async fn poll_mode_default_config_emits_no_source_events() {
        let run = |extra: &'static str| async move {
            let log = Log::default();
            let control = Arc::new(FakeControl::new(
                format!("{}{extra}", nats_spec()),
                log.clone(),
                &["ACTIVE"],
            ));
            let s = script("s", &log, vec![Step::Err("e"); 8]);
            let factory = Arc::new(FakeFactory::new(log.clone()).with_poll(s.clone()));
            runtime(control.clone(), factory)
                .run_inner(after(6))
                .await
                .unwrap();
            let times = s.poll_times.lock().unwrap().clone();
            (control, times)
        };

        // Default: fixed 500ms retry, keeps running, completely silent.
        let (control, times) = run("").await;
        assert!(times.len() > 8, "recovered and kept polling: {times:?}");
        assert_eq!(times[1] - times[0], Duration::from_millis(500));
        let source_events: Vec<_> = control
            .events
            .lock()
            .unwrap()
            .iter()
            .filter(|e| e.event_type.starts_with("subscription.source."))
            .cloned()
            .collect();
        assert!(source_events.is_empty(), "{source_events:?}");

        // Opting in restores alert (after 3) + recovered.
        let (control, _) = run("  on_source_failure: { alert: { enabled: true } }\n").await;
        assert_eq!(control.events_of("subscription.source.alert").len(), 1);
        assert_eq!(control.events_of("subscription.source.recovered").len(), 1);
        assert!(control.events_of("subscription.source.failed").is_empty());
    }

    #[tokio::test(start_paused = true)]
    async fn bounded_threshold_with_default_action_keeps_retrying() {
        let log = Log::default();
        let control = Arc::new(FakeControl::new(
            format!(
                "{}  on_source_failure: {{ after_consecutive_errors: 2, alert: {{ enabled: true, cooldown_secs: 0 }} }}\n",
                nats_spec()
            ),
            log.clone(),
            &["ACTIVE"],
        ));
        let mut steps = vec![Step::Err("e"); 6];
        steps.push(Step::Msgs(1));
        let s = script("s", &log, steps);
        let factory = Arc::new(FakeFactory::new(log.clone()).with_poll(s.clone()));
        runtime(control.clone(), factory)
            .run_inner(after(5))
            .await
            .unwrap();
        // Triggered keep_running on a bounded source: fixed 500ms retry (no
        // exponential backoff), no exit, then the message is dispatched.
        let times = s.poll_times.lock().unwrap().clone();
        for w in times[..7].windows(2) {
            assert_eq!(w[1] - w[0], Duration::from_millis(500), "{times:?}");
        }
        assert_eq!(control.executes_of("p").len(), 1);
        let alerts = control.events_of("subscription.source.alert");
        assert_eq!(alerts.len(), 1);
        assert_eq!(alerts[0].context["action"], "keep_running");
        assert_eq!(alerts[0].context["action_triggered"], true);
        assert!(control.events_of("subscription.source.failed").is_empty());
        assert_eq!(control.events_of("subscription.source.recovered").len(), 1);
    }

    #[tokio::test(start_paused = true)]
    async fn persistent_permanent_failure_without_block_rebuilds_and_keeps_running() {
        let log = Log::default();
        let control = Arc::new(FakeControl::new(
            pubsub_spec("  mode: persistent\n"),
            log.clone(),
            &["ACTIVE"],
        ));
        let factory = Arc::new(
            FakeFactory::new(log.clone())
                .with_persistent(script("p1", &log, vec![Step::Fail("NOT_FOUND")]))
                .with_persistent(script("p2", &log, vec![Step::Msgs(1)])),
        );
        runtime(control.clone(), factory)
            .run_inner(after(3))
            .await
            .unwrap();
        let log = entries(&log);
        assert_eq!(log.iter().filter(|s| *s == "build_persistent").count(), 2);
        assert!(index_of(&log, "p1:shutdown") < index_of(&log, "p2:poll"));
        assert_eq!(control.executes_of("p").len(), 1);
        // Alerts are off by default: no event of any kind.
        assert!(!log
            .iter()
            .any(|s| s.starts_with("event:subscription.source.")));
        assert!(index_of(&log, "p2:shutdown") < index_of(&log, "drain"));
        assert!(index_of(&log, "drain") < index_of(&log, "deactivate"));
    }

    #[tokio::test(start_paused = true)]
    async fn buffered_messages_while_backing_off_are_dispatched_without_recovery() {
        let log = Log::default();
        let control = Arc::new(FakeControl::new(
            pubsub_spec(
                "  mode: persistent\n  on_source_failure: { alert: { enabled: true, after: 1 } }\n",
            ),
            log.clone(),
            &["ACTIVE"],
        ));
        let backoff = |attempt| SourceHealth::Backoff {
            attempt,
            retry_in_ms: 1000,
        };
        let factory = Arc::new(FakeFactory::new(log.clone()).with_persistent(script(
            "p1",
            &log,
            vec![
                Step::Empty(backoff(1), 1),
                Step::MsgsWith(2, backoff(1), 1),
                Step::MsgsWith(1, backoff(2), 2),
                Step::Empty(SourceHealth::Connected, 2),
            ],
        )));
        runtime(control.clone(), factory)
            .run_inner(after(6))
            .await
            .unwrap();
        assert_eq!(control.executes_of("p").len(), 3, "buffer dispatched");
        assert_eq!(control.events_of("subscription.source.alert").len(), 1);
        let recovered = control.events_of("subscription.source.recovered");
        assert_eq!(recovered.len(), 1, "only on Connected");
        assert_eq!(recovered[0].context["consecutive_failures"], 2);
        let log = entries(&log);
        let polls: Vec<usize> = log
            .iter()
            .enumerate()
            .filter(|(_, s)| *s == "p1:poll")
            .map(|(i, _)| i)
            .collect();
        let rec = index_of(&log, "event:subscription.source.recovered");
        assert!(polls[3] < rec && rec < polls[4], "{log:?}");
    }

    #[tokio::test(start_paused = true)]
    async fn buffered_messages_from_failed_handle_dispatch_before_fail() {
        let log = Log::default();
        let control = Arc::new(FakeControl::new(
            pubsub_spec(
                "  mode: persistent\n  on_source_failure: { action: fail, alert: { enabled: true } }\n",
            ),
            log.clone(),
            &["ACTIVE"],
        ));
        let failed = SourceHealth::Failed {
            reason: "PERMISSION_DENIED".into(),
        };
        let factory = Arc::new(FakeFactory::new(log.clone()).with_persistent(script(
            "p1",
            &log,
            vec![Step::MsgsWith(2, failed, 0)],
        )));
        let err = runtime(control.clone(), factory)
            .run_inner(std::future::pending())
            .await
            .unwrap_err();
        assert!(format!("{err}").contains("permanent"), "{err}");
        assert_eq!(control.executes_of("p").len(), 2);
        assert!(control
            .events_of("subscription.source.recovered")
            .is_empty());
        let log = entries(&log);
        let last_dispatch = log.iter().rposition(|s| s == "execute:p").unwrap();
        assert!(last_dispatch < index_of(&log, "event:subscription.source.failed"));
        assert!(index_of(&log, "p1:shutdown") < index_of(&log, "drain"));
    }

    #[tokio::test(start_paused = true)]
    async fn persistent_short_timeout_idles_the_remainder() {
        let log = Log::default();
        let control = Arc::new(FakeControl::new(
            pubsub_spec("  mode: persistent\n  runtime: { timeout_ms: 100 }\n"),
            log.clone(),
            &["ACTIVE"],
        ));
        let p1 = script("p1", &log, vec![]);
        let factory = Arc::new(FakeFactory::new(log.clone()).with_persistent(p1.clone()));
        runtime(control, factory).run_inner(after(3)).await.unwrap();
        let times = p1.poll_times.lock().unwrap().clone();
        assert!((5..=7).contains(&times.len()), "{} polls", times.len());
        for w in times.windows(2) {
            // 100ms poll wait + 400ms idle, not 100ms or 600ms.
            assert_eq!(w[1] - w[0], Duration::from_millis(POLL_IDLE_MS));
        }
    }

    #[test]
    fn classify_persistent_poll_follows_health() {
        let backoff = |attempt| SourceHealth::Backoff {
            attempt,
            retry_in_ms: 500,
        };
        let mut mark = TransientWatermark::default();
        use PersistentObservation as O;
        assert_eq!(
            classify_persistent_poll(0, &SourceHealth::Starting, 0, &mut mark),
            O::Unchanged
        );
        assert_eq!(
            classify_persistent_poll(0, &backoff(1), 1, &mut mark),
            O::Transient(1)
        );
        // Same attempt seen again: not double-counted.
        assert_eq!(
            classify_persistent_poll(0, &backoff(1), 1, &mut mark),
            O::Unchanged
        );
        assert_eq!(
            classify_persistent_poll(0, &backoff(4), 4, &mut mark),
            O::Transient(3)
        );
        // Buffered messages from a backing-off handle are not a recovery;
        // new attempts are still counted.
        assert_eq!(
            classify_persistent_poll(2, &backoff(4), 4, &mut mark),
            O::Unchanged
        );
        assert_eq!(
            classify_persistent_poll(2, &backoff(5), 5, &mut mark),
            O::Transient(1)
        );
        // ... nor from a failed one.
        assert_eq!(
            classify_persistent_poll(
                3,
                &SourceHealth::Failed {
                    reason: "denied".into()
                },
                5,
                &mut mark
            ),
            O::Failed
        );
        // Messages from Starting / Paused close the episode.
        assert_eq!(
            classify_persistent_poll(1, &SourceHealth::Starting, 5, &mut mark),
            O::Recovered
        );
        assert_eq!(
            classify_persistent_poll(0, &SourceHealth::Paused, 4, &mut mark),
            O::Unchanged
        );
        assert_eq!(
            classify_persistent_poll(0, &SourceHealth::Connected, 4, &mut mark),
            O::Recovered
        );
        // A recovery between polls the worker never saw: the counter still
        // reveals the new failures although `attempt` restarted lower.
        assert_eq!(
            classify_persistent_poll(0, &backoff(2), 7, &mut mark),
            O::Transient(2)
        );
        // A counter-less handle still counts by attempt.
        let mut mark = TransientWatermark::default();
        assert_eq!(
            classify_persistent_poll(0, &backoff(2), 0, &mut mark),
            O::Transient(2)
        );
        assert_eq!(
            classify_persistent_poll(
                0,
                &SourceHealth::Failed {
                    reason: "denied".into()
                },
                0,
                &mut mark
            ),
            O::Failed
        );
    }

    #[tokio::test(start_paused = true)]
    async fn rebuilt_handle_starting_then_failing_keeps_episode_backoff_and_cooldown() {
        let log = Log::default();
        let control = Arc::new(FakeControl::new(
            pubsub_spec(
                "  mode: persistent\n  on_source_failure: { action: keep_running, alert: { enabled: true, playbook: ops/alert } }\n",
            ),
            log.clone(),
            &["ACTIVE"],
        ));
        // Every rebuilt handle answers one empty poll while `Starting` (the
        // auth retry inside the driver), then fails permanently.
        let starting_then_fail = || {
            vec![
                Step::Empty(SourceHealth::Starting, 0),
                Step::Fail("UNAUTHENTICATED"),
            ]
        };
        let mut factory = FakeFactory::new(log.clone()).with_persistent(script(
            "p1",
            &log,
            vec![Step::Fail("UNAUTHENTICATED")],
        ));
        for name in ["p2", "p3", "p4"] {
            factory = factory.with_persistent(script(name, &log, starting_then_fail()));
        }
        let factory = Arc::new(factory.with_persistent(script(
            "p5",
            &log,
            vec![Step::Empty(SourceHealth::Starting, 0)],
        )));
        runtime(control.clone(), factory)
            .run_inner(after(12))
            .await
            .unwrap();

        // Failures at t=0, 1.5, 3.5, 6.5 back off 0.5, 1, 2, 4s (episode and
        // backoff kept across rebuilds) → builds at t=0, 0.5, 2.5, 5.5, 10.5.
        // A reset per rebuild would rebuild every ~1.5s and exhaust the fakes.
        let log = entries(&log);
        assert_eq!(
            log.iter().filter(|s| *s == "build_persistent").count(),
            5,
            "{log:?}"
        );
        assert!(
            control
                .events_of("subscription.source.recovered")
                .is_empty(),
            "no false recovery while Starting"
        );
        let alerts = control.events_of("subscription.source.alert");
        assert_eq!(alerts.len(), 1, "one alert within the cooldown");
        assert_eq!(control.executes_of("ops/alert").len(), 1);
        assert_eq!(alerts[0].context["episode"], 1);
        assert!(control.events_of("subscription.source.failed").is_empty());
    }

    #[tokio::test(start_paused = true)]
    async fn persistent_backoff_health_alerts_and_recovers_only_on_connected() {
        let log = Log::default();
        let control = Arc::new(FakeControl::new(
            pubsub_spec(
                "  mode: persistent\n  on_source_failure: { alert: { enabled: true, after: 2, playbook: ops/alert } }\n",
            ),
            log.clone(),
            &["ACTIVE"],
        ));
        let backoff = |attempt| SourceHealth::Backoff {
            attempt,
            retry_in_ms: 1000,
        };
        let p1 = script(
            "p1",
            &log,
            vec![
                Step::Empty(backoff(1), 1),
                Step::Empty(backoff(1), 1),
                Step::Empty(backoff(2), 2),
                Step::Empty(backoff(2), 2),
                Step::Empty(SourceHealth::Connected, 2),
            ],
        );
        let factory = Arc::new(FakeFactory::new(log.clone()).with_persistent(p1));
        runtime(control.clone(), factory)
            .run_inner(after(8))
            .await
            .unwrap();

        let alerts = control.events_of("subscription.source.alert");
        assert_eq!(alerts.len(), 1, "{alerts:?}");
        assert_eq!(alerts[0].context["failure_kind"], "transient");
        assert_eq!(alerts[0].context["consecutive_failures"], 2);
        assert_eq!(alerts[0].context["action_triggered"], false);
        assert_eq!(control.executes_of("ops/alert").len(), 1);
        let recovered = control.events_of("subscription.source.recovered");
        assert_eq!(recovered.len(), 1);
        // Repeated observations of one attempt were not double-counted.
        assert_eq!(recovered[0].context["consecutive_failures"], 2);
        assert!(control.events_of("subscription.source.failed").is_empty());

        // `.recovered` only after the poll that saw `Connected` (the 5th).
        let log = entries(&log);
        let polls: Vec<usize> = log
            .iter()
            .enumerate()
            .filter(|(_, s)| *s == "p1:poll")
            .map(|(i, _)| i)
            .collect();
        let alert = index_of(&log, "event:subscription.source.alert");
        let rec = index_of(&log, "event:subscription.source.recovered");
        assert!(polls[2] < alert && alert < polls[3], "{log:?}");
        assert!(polls[4] < rec && rec < polls[5], "{log:?}");
    }

    #[tokio::test(start_paused = true)]
    async fn persistent_backoff_triggers_after_consecutive_errors() {
        let log = Log::default();
        let control = Arc::new(FakeControl::new(
            pubsub_spec(
                "  mode: persistent\n  on_source_failure: { action: fail, after_consecutive_errors: 2, alert: { enabled: true } }\n",
            ),
            log.clone(),
            &["ACTIVE"],
        ));
        let backoff = |attempt| SourceHealth::Backoff {
            attempt,
            retry_in_ms: 1000,
        };
        let factory = Arc::new(FakeFactory::new(log.clone()).with_persistent(script(
            "p1",
            &log,
            vec![Step::Empty(backoff(1), 1), Step::Empty(backoff(3), 3)],
        )));
        let err = runtime(control.clone(), factory)
            .run_inner(std::future::pending())
            .await
            .unwrap_err();
        assert!(format!("{err}").contains("transient"), "{err}");
        let failed = control.events_of("subscription.source.failed");
        assert_eq!(failed.len(), 1);
        assert_eq!(failed[0].context["consecutive_failures"], 3);
        // The triggered action alerted although `alert.after` (3) was only
        // reached on the same observation.
        assert_eq!(control.events_of("subscription.source.alert").len(), 1);
        assert!(index_of(&entries(&log), "p1:shutdown") < index_of(&entries(&log), "drain"));
    }

    #[tokio::test(start_paused = true)]
    async fn keep_running_rebuild_re_resolves_rotated_credential() {
        let log = Log::default();
        let control = Arc::new(
            FakeControl::new(
                pubsub_spec(
                    "  mode: persistent\n  auth: pubsub_cred\n  on_source_failure: { action: keep_running, alert: { enabled: true } }\n",
                ),
                log.clone(),
                &["ACTIVE"],
            )
            // Startup, a failed lookup on the first rebuild, then the rotated key.
            .with_credentials(vec![Ok("old-key"), Err(()), Ok("rotated-key")]),
        );
        let factory = Arc::new(
            FakeFactory::new(log.clone())
                .with_persistent(script("p1", &log, vec![Step::Fail("UNAUTHENTICATED")]))
                .with_persistent(script("p2", &log, vec![Step::Msgs(1)])),
        );
        runtime(control.clone(), factory.clone())
            .run_inner(after(5))
            .await
            .unwrap();

        let log = entries(&log);
        assert_eq!(
            log.iter()
                .filter(|s| *s == "get_credential:pubsub_cred")
                .count(),
            3,
            "{log:?}"
        );
        let secrets = factory.built_secrets.lock().unwrap().clone();
        assert_eq!(secrets.len(), 2, "lookup failure skipped one build");
        assert!(secrets[0]["pubsub_cred"].contains("old-key"));
        assert!(secrets[1]["pubsub_cred"].contains("rotated-key"));
        assert_eq!(control.executes_of("p").len(), 1);
        assert_eq!(control.events_of("subscription.source.recovered").len(), 1);
    }

    #[tokio::test(start_paused = true)]
    async fn persistent_zero_timeout_idles_on_empty_polls() {
        let log = Log::default();
        let control = Arc::new(FakeControl::new(
            pubsub_spec("  mode: persistent\n  runtime: { timeout_ms: 0 }\n"),
            log.clone(),
            &["ACTIVE"],
        ));
        let p1 = script("p1", &log, vec![]);
        let factory = Arc::new(FakeFactory::new(log.clone()).with_persistent(p1.clone()));
        runtime(control, factory).run_inner(after(3)).await.unwrap();
        let times = p1.poll_times.lock().unwrap().clone();
        assert!(
            (5..=7).contains(&times.len()),
            "no spin: {} polls",
            times.len()
        );
        for w in times.windows(2) {
            assert_eq!(w[1] - w[0], Duration::from_millis(POLL_IDLE_MS));
        }
    }

    #[tokio::test(start_paused = true)]
    async fn terminal_failure_alerts_even_below_alert_after() {
        let log = Log::default();
        let control = Arc::new(FakeControl::new(
            "kind: Subscription\nspec:\n  source: nats\n  stream: S\n  consumer: C\n  dispatch: { playbook: p }\n  on_source_failure: { action: fail, after_consecutive_errors: 1, alert: { enabled: true, playbook: ops/alert } }\n".to_string(),
            log.clone(),
            &["ACTIVE"],
        ));
        let factory = Arc::new(FakeFactory::new(log.clone()).with_poll(script(
            "s",
            &log,
            vec![Step::Err("connection refused")],
        )));
        let err = runtime(control.clone(), factory)
            .run_inner(std::future::pending())
            .await
            .unwrap_err();
        assert!(format!("{err}").contains("1 consecutive"), "{err}");
        let alerts = control.events_of("subscription.source.alert");
        assert_eq!(alerts.len(), 1);
        assert_eq!(alerts[0].context["action_triggered"], true);
        assert_eq!(control.executes_of("ops/alert").len(), 1);
        assert_eq!(control.events_of("subscription.source.failed").len(), 1);
        let log = entries(&log);
        assert!(
            index_of(&log, "event:subscription.source.alert")
                < index_of(&log, "event:subscription.source.failed")
        );
    }

    #[tokio::test(start_paused = true)]
    async fn slow_alert_delivery_does_not_delay_shutdown() {
        // keep_running: a hung alert event/playbook is abandoned at shutdown.
        let log = Log::default();
        let mut control = FakeControl::new(
            "kind: Subscription\nspec:\n  source: nats\n  stream: S\n  consumer: C\n  dispatch: { playbook: p }\n  on_source_failure: { alert: { enabled: true, after: 1, playbook: ops/alert } }\n".to_string(),
            log.clone(),
            &["ACTIVE"],
        );
        control.notify_delay = Some(Duration::from_secs(30));
        let control = Arc::new(control);
        let factory = Arc::new(FakeFactory::new(log.clone()).with_poll(script(
            "s",
            &log,
            vec![Step::Err("e"); 10],
        )));
        let start = tokio::time::Instant::now();
        runtime(control.clone(), factory)
            .run_inner(after(2))
            .await
            .unwrap();
        // drain + deactivate are not delayed by the fake.
        assert_eq!(start.elapsed(), Duration::from_secs(2));
        assert_eq!(control.events_of("subscription.source.alert").len(), 1);

        // fail: the hung alert is abandoned; `.failed` is still attempted
        // (bounded by the grace) and the runtime exits with the source error.
        let log = Log::default();
        let mut control = FakeControl::new(
            pubsub_spec(
                "  mode: persistent\n  on_source_failure: { action: fail, alert: { enabled: true } }\n",
            ),
            log.clone(),
            &["ACTIVE"],
        );
        control.notify_delay = Some(Duration::from_secs(30));
        let control = Arc::new(control);
        let factory = Arc::new(FakeFactory::new(log.clone()).with_persistent(script(
            "p1",
            &log,
            vec![Step::Fail("PERMISSION_DENIED")],
        )));
        let start = tokio::time::Instant::now();
        let err = runtime(control.clone(), factory)
            .run_inner(after(2))
            .await
            .unwrap_err();
        assert!(format!("{err}").contains("permanent"), "{err}");
        // Only the grace is added, not the 30s hung call.
        assert_eq!(
            start.elapsed(),
            Duration::from_secs(2) + FAILED_EVENT_SHUTDOWN_GRACE
        );
        assert_eq!(control.events_of("subscription.source.alert").len(), 1);
        let failed = control.events_of("subscription.source.failed");
        assert_eq!(failed.len(), 1);
        assert_eq!(failed[0].status, "FAILED");
        let log = entries(&log);
        assert!(
            index_of(&log, "event:subscription.source.alert")
                < index_of(&log, "event:subscription.source.failed")
        );
        assert!(index_of(&log, "event:subscription.source.failed") < index_of(&log, "p1:shutdown"));
        assert!(index_of(&log, "p1:shutdown") < index_of(&log, "drain"));
    }

    #[tokio::test(start_paused = true)]
    async fn shutdown_during_alert_under_fail_emits_failed_without_repolling_signal() {
        // Shutdown completes while the `.alert` delivery hangs; the signal
        // panics if polled again, so `.failed` must not race it a second time.
        struct ReadyOnceThenPanic(std::pin::Pin<Box<tokio::time::Sleep>>, bool);
        impl std::future::Future for ReadyOnceThenPanic {
            type Output = ();
            fn poll(
                mut self: std::pin::Pin<&mut Self>,
                cx: &mut std::task::Context<'_>,
            ) -> std::task::Poll<()> {
                assert!(!self.1, "shutdown signal polled after completion");
                let ready = self.0.as_mut().poll(cx).is_ready();
                if ready {
                    self.1 = true;
                    std::task::Poll::Ready(())
                } else {
                    std::task::Poll::Pending
                }
            }
        }
        for delay in [Duration::from_secs(30), Duration::from_millis(100)] {
            let log = Log::default();
            let mut control = FakeControl::new(
                pubsub_spec(
                    "  mode: persistent\n  on_source_failure: { action: fail, alert: { enabled: true, playbook: ops/alert } }\n",
                ),
                log.clone(),
                &["ACTIVE"],
            );
            control.notify_delay = Some(delay);
            let control = Arc::new(control);
            let factory = Arc::new(FakeFactory::new(log.clone()).with_persistent(script(
                "p1",
                &log,
                vec![Step::Fail("PERMISSION_DENIED")],
            )));
            let start = tokio::time::Instant::now();
            // The signal fires during the alert (t=0.05s / 2s) in both cases.
            let fire = if delay > Duration::from_secs(1) {
                Duration::from_secs(2)
            } else {
                Duration::from_millis(50)
            };
            let signal = ReadyOnceThenPanic(Box::pin(tokio::time::sleep(fire)), false);
            let err = runtime(control.clone(), factory)
                .run_inner(signal)
                .await
                .unwrap_err();
            assert!(format!("{err}").contains("permanent"), "{err}");
            let failed = control.events_of("subscription.source.failed");
            assert_eq!(failed.len(), 1, "delay {delay:?}");
            // The alert is cut at the signal; `.failed` then runs to
            // completion or is cut at the grace, whichever comes first.
            assert_eq!(
                start.elapsed(),
                fire + delay.min(FAILED_EVENT_SHUTDOWN_GRACE),
                "delay {delay:?}"
            );
            assert!(control.executes_of("ops/alert").is_empty());
            let log = entries(&log);
            assert!(index_of(&log, "p1:shutdown") < index_of(&log, "drain"));
            assert!(index_of(&log, "drain") < index_of(&log, "deactivate"));
        }
    }
}
