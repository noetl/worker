//! Control plane HTTP client.
//!
//! R-1.2 PR-EE-3: the worker now emits the shared
//! `noetl_executor::events::ExecutorEvent` wire shape on
//! `/api/events`, replacing the worker-local `WorkerEvent` it shipped
//! through R-1.2 PR-2e.  See the [event-envelope wiki page][ee] on
//! the noetl/server wiki for the full envelope contract.
//!
//! [ee]: https://github.com/noetl/server/wiki/event-envelope

use anyhow::Result;
use base64::{engine::general_purpose::STANDARD as B64, Engine as _};
use reqwest::StatusCode;
use serde::{Deserialize, Serialize};
use std::sync::Arc;
use std::time::Duration;
use x25519_dalek::{PublicKey, StaticSecret};
use zeroize::Zeroize;

// Re-export the shared envelope so the rest of the worker keeps
// importing it from `crate::client` (callers don't need to know it
// comes from the executor crate).
pub use noetl_executor::events::ExecutorEvent;

/// Response shape from `PUT /api/result/{execution_id}`.
///
/// Mirrors the Rust `noetl-server`'s `ResultPutResponse` (see
/// `src/services/result_store.rs` in noetl/server).  The `ref` field is the
/// `noetl://execution/<eid>/result/<name>/<id>` URI that downstream
/// consumers resolve via `GET /api/result/resolve?ref=<uri>`.  The
/// other fields are metadata the producer stamps onto the
/// `result.reference` dict it emits with `call.done`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ResultPutResponse {
    /// `noetl://execution/<eid>/result/<name>/<id>` URI.
    pub r#ref: String,
    /// Storage tier the server chose (e.g. `"disk"`, `"s3"`, `"gcs"`).
    pub store: String,
    /// Lifecycle scope (`"execution"` by default for the worker's path).
    pub scope: String,
    /// Optional ISO-8601 expiry; `None` for permanent scope.
    #[serde(default)]
    pub expires_at: Option<String>,
    /// Size in bytes the server stored.
    #[serde(default)]
    pub bytes: u64,
    /// Optional SHA-256 of the stored bytes.
    #[serde(default)]
    pub sha256: Option<String>,
}

/// Credential record returned by `GET /api/credentials/{alias}`.
///
/// Wire shape mirrors the server's `CredentialResponse` model: a
/// `type` field carrying the credential family (`postgres`, `bearer`,
/// `api_key`, `basic`, `gcp_adc`, ...) and a free-form `data` dict
/// whose keys depend on the type.  The worker's
/// `resolve_auth_alias` helper maps the type-specific fields into
/// either the tool's flat connection fields (postgres) or a
/// noetl-tools `AuthConfig` JSON (bearer / api_key / basic).
///
/// See noetl/ai-meta#48 for the regression brief.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Credential {
    /// Server-assigned numeric id (snowflake), serialized as string.
    pub id: String,
    /// Alias as referenced by playbook `auth: "<alias>"`.
    pub name: String,
    /// Credential family.  Values seen today: `postgres`, `bearer`,
    /// `api_key`, `basic`, `gcp_adc`, `gcp_oauth`, `hmac`.
    #[serde(rename = "type")]
    pub cred_type: String,
    /// Decrypted credential payload.  Keys depend on `cred_type`.
    /// Always present because `get_credential` always requests
    /// `include_data=true`.
    #[serde(default)]
    pub data: std::collections::HashMap<String, serde_json::Value>,
    /// Optional metadata (environment tags, etc.).  Not consumed by
    /// the resolver today but preserved on the type for forward
    /// compatibility.
    #[serde(default)]
    pub tags: Vec<String>,
    /// Free-form description.
    #[serde(default)]
    pub description: Option<String>,
}

/// A non-success, non-404 HTTP response from a credential fetch.
///
/// Carries the numeric status so callers can classify retryability by
/// code (a 503 is transient; a 500 "Decryption failed" or a 400 is
/// terminal) WITHOUT string-matching the formatted error message.
/// `get_credential` / `get_sealed_credential` return this (wrapped in
/// `anyhow::Error`) instead of an opaque `bail!`, and
/// `auth_alias::classify_fetch_error` downcasts to it.  A 404 never
/// reaches here — it maps to `Ok(None)` upstream.  See
/// [noetl/ai-meta#78](https://github.com/noetl/ai-meta/issues/78).
#[derive(Debug, thiserror::Error)]
#[error("credential fetch for '{alias}' failed: HTTP {status} {body}")]
pub struct CredentialHttpError {
    pub alias: String,
    pub status: u16,
    pub body: String,
}

/// A non-success HTTP response from `POST /api/events`.
///
/// Carries the status so [`is_server_outage`] can tell "the server is
/// restarting" from "the server refused this event" without matching on the
/// formatted message (noetl/ai-meta#504).
#[derive(Debug, thiserror::Error)]
#[error("Failed to emit event: HTTP {status} {body}")]
pub struct EventEmitHttpError {
    pub status: u16,
    pub body: String,
}

/// Outcome of [`ControlPlaneClient::emit_event_seq_with_retry`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SeqEmit {
    /// The server accepted every event.
    Done,
    /// The server refused the fused form before writing anything: resend per event.
    Refused,
}

/// Set once a server answers `/api/events/seq` with 404/405 (an older server):
/// the worker stops trying to fuse for the life of the process.
static SEQ_UNSUPPORTED: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);

/// False once a server has shown it has no `/api/events/seq`.
pub fn seq_supported() -> bool {
    !SEQ_UNSUPPORTED.load(std::sync::atomic::Ordering::Relaxed)
}

/// Statuses `/api/events/seq` returns before writing anything, so a per-event
/// resend cannot duplicate a row: no route (404/405), affinity (409), bad body
/// (415), or a shape it does not fuse (422).
pub(crate) fn seq_refused_before_write(status: u16) -> bool {
    matches!(status, 404 | 405 | 409 | 415 | 422)
}

/// Default for `NOETL_EVENT_EMIT_OUTAGE_BUDGET_SECS`: how long a step's result
/// keeps retrying while the server is unreachable.
///
/// A prod server roll takes about 29 s and the old retry gave up after about
/// 3.5 s, so a step that finished during a roll lost its result and the
/// execution stayed RUNNING until the 24 h non-convergence sweep failed it
/// (noetl/ai-meta#504). 120 s is about four rolls.
const DEFAULT_EVENT_EMIT_OUTAGE_BUDGET_SECS: u64 = 120;

/// Longest wait between outage retries, so a result lands within this long of
/// the server returning. The dispatch slot stays held meanwhile: nothing can
/// complete while the server is away, so holding it is back-pressure.
const OUTAGE_RETRY_MAX_DELAY: Duration = Duration::from_secs(5);

/// The patience a control-plane call gets while the server is restarting.
/// `0` restores the old behaviour.
pub(crate) fn server_outage_budget() -> Duration {
    Duration::from_secs(
        std::env::var("NOETL_EVENT_EMIT_OUTAGE_BUDGET_SECS")
            .ok()
            .and_then(|v| v.trim().parse().ok())
            .unwrap_or(DEFAULT_EVENT_EMIT_OUTAGE_BUDGET_SECS),
    )
}

/// True when an emit failed in a way a restarting server produces: the request
/// never got an answer, or a gateway-class status. A 400 or a deterministic 500
/// is the server refusing this event, and waiting will not change that.
fn is_server_outage(err: &anyhow::Error) -> bool {
    if let Some(http) = err.downcast_ref::<EventEmitHttpError>() {
        return matches!(http.status, 408 | 429 | 502 | 503 | 504);
    }
    err.downcast_ref::<reqwest::Error>()
        .is_some_and(|re| !re.is_decode() && !re.is_body())
}

/// Whether an event may wait out a server outage.
///
/// ⚠ The drive step must not. Its `call.done` is applied on arrival, and it
/// issues the commands the drive decided on. By the time a late one arrives the
/// restarted server's reconcile may have run a newer drive, so applying it could
/// issue those commands a second time. A lost drive result costs nothing: the
/// reconcile re-drives from the event log. A step's result is the opposite: no
/// other copy exists, and a repeat is harmless because it keeps its `event_id`.
fn may_wait_out_outage(event: &ExecutorEvent) -> bool {
    event.step != crate::executor::command::ORCHESTRATE_STEP_NAME
}

/// Marker prefix on a [`ClaimResult::Failed`] that can never succeed
/// (noetl/ai-meta#249).
///
/// A 404 from the claim endpoint means the command has no row in
/// `noetl.command`: retrying is futile and, because the worker nacks for
/// redelivery, it blocks every message behind it.  A typed
/// `ClaimOutcome::Unresolvable` would be cleaner, but `ClaimOutcome` lives in
/// the `noetl-executor` crate and adding a variant there costs a crates.io
/// release; this marker is produced and consumed inside this repo, so it is an
/// internal contract rather than a cross-repo one.  Typed variant tracked as
/// follow-up cleanup on noetl/ai-meta#249.
pub const CLAIM_UNRESOLVABLE: &str = "UNRESOLVABLE:";

/// Result of claiming a command.
#[derive(Debug, Clone)]
pub enum ClaimResult {
    /// Successfully claimed the command and received details.
    Claimed(Command),
    /// Command already claimed by another worker.
    AlreadyClaimed,
    /// Transient failure (retry later / redelivery).
    RetryLater(String),
    /// Failed to claim (error).
    Failed(String),
}

/// Command payload returned by control-plane endpoints.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Command {
    /// Execution ID.
    pub execution_id: i64,

    /// Step/node identifier.
    pub node_id: String,

    /// Step/node name.
    pub node_name: String,

    /// Tool kind/action.
    pub action: String,

    /// Command execution context (tool_config, args, render_context, ...).
    #[serde(default)]
    pub context: serde_json::Value,

    /// Metadata (contains command_id, attempts, etc.).
    #[serde(default)]
    pub meta: serde_json::Value,
}

impl Command {
    /// Extract command_id from metadata (or fallback).
    ///
    /// Accepts the JSON value as either a string OR a number.  The
    /// Rust `noetl-server` writes `meta.command_id` as a string on
    /// `CommandResponse` (`GET /api/commands/{event_id}` and the
    /// claim response); a numeric JSON literal is still accepted.
    /// When the value is missing entirely, falls back to a synthetic
    /// id constructed from `execution_id` + `node_name` for
    /// diagnostic purposes.
    pub fn command_id(&self) -> String {
        self.meta
            .get("command_id")
            .and_then(|v| {
                v.as_str()
                    .map(|s| s.to_string())
                    .or_else(|| v.as_i64().map(|n| n.to_string()))
                    .or_else(|| v.as_u64().map(|n| n.to_string()))
            })
            .unwrap_or_else(|| format!("{}:{}:unknown", self.execution_id, self.node_name))
    }

    /// Get step name.
    pub fn step(&self) -> &str {
        &self.node_name
    }

    /// Build full tool config payload from action + context.tool_config.
    pub fn tool_config_value(&self) -> serde_json::Value {
        let mut cfg = self
            .context
            .get("tool_config")
            .cloned()
            .unwrap_or_else(|| serde_json::json!({}));

        if !cfg.is_object() {
            cfg = serde_json::json!({});
        }
        if let Some(map) = cfg.as_object_mut() {
            map.entry("kind".to_string())
                .or_insert_with(|| serde_json::json!(self.action));
            if !map.contains_key("args") {
                if let Some(args) = self.context.get("args") {
                    map.insert("args".to_string(), args.clone());
                }
            }
        }
        cfg
    }

    /// Extract render_context map from command context.
    pub fn render_context(&self) -> std::collections::HashMap<String, serde_json::Value> {
        self.context
            .get("render_context")
            .and_then(|v| serde_json::from_value(v.clone()).ok())
            .unwrap_or_default()
    }
}

/// Which half of the sink-state contract a post carries
/// (noetl/ai-meta#199 Slice A).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SinkStateAction {
    /// Un-sunk business context entered the transient cache for this execution —
    /// the server GC must retain its objects.
    Mark,
    /// A connector step confirmed the write to the customer's system of record —
    /// the server GC may reclaim.
    Confirm,
}

impl SinkStateAction {
    /// The URL segment and the metric label, kept as one function so they can
    /// never drift apart.
    pub fn path_segment(self) -> &'static str {
        match self {
            Self::Mark => "mark",
            Self::Confirm => "confirm",
        }
    }
}

#[derive(Clone)]
pub struct ControlPlaneClient {
    client: reqwest::Client,
    server_url: String,
    /// Bearer captured at construction. `None` sends no `Authorization` header
    /// (in-cluster). Never read from the environment again, and this struct
    /// does not implement `Debug` — the token type's own `Debug` redacts it
    /// if a future derive is added. Do not derive `Debug` here: the sealing
    /// secret sits beside the token.
    internal_token: Option<crate::secrets::internal_token::InternalApiToken>,
    /// Long-lived X25519 [`StaticSecret`] generated once at startup
    /// (Secrets Wallet Phase 5c, noetl/ai-meta#61).  Wrapped in `Arc` so the
    /// inner key bytes are shared across [`with_server_url`] dispatch clones
    /// — the recipient identity stays constant for the worker's lifetime, so
    /// every sealed credential the server addresses to this pool unseals
    /// with the same secret.
    sealing_sk: Arc<StaticSecret>,
    /// Once-resolved arming state for the EHDB event-log **live-append hook**
    /// (noetl/ehdb#234 runtime integration).  `Some(env)` when the process is a
    /// data-plane role running `NOETL_EHDB_EVENTLOG=shadow` with EHDB enabled —
    /// then every successfully-emitted event is mirrored into the EHDB shadow
    /// fabric by [`emit_event`].  `None` (the default: disabled, tier off/primary,
    /// or a control-plane role) makes the hook a strict per-event no-op, so a
    /// worker without EHDB is byte-identical.  Resolved once in [`new`] and
    /// shared (Arc) across [`with_server_url`] dispatch clones — the env is
    /// immutable for the worker's lifetime.
    ehdb_eventlog_hook: Arc<Option<crate::ehdb::EnvMap>>,
    /// Once-resolved arming state for the EHDB object-tier **live-put hook**
    /// (noetl/ehdb#234 runtime integration).  `Some(env)` when the process is a
    /// data-plane role running `NOETL_EHDB_OBJECT=shadow` with EHDB enabled —
    /// then every object durably accepted by `object_put` is mirrored (with
    /// digest parity) into the EHDB object shadow fabric.  `None` (disabled, tier
    /// off/primary, or a control-plane role) makes the hook a strict per-put
    /// no-op.  Resolved once in [`new`] and shared (Arc) across [`with_server_url`]
    /// dispatch clones — the env is immutable for the worker's lifetime.
    ehdb_object_hook: Arc<Option<crate::ehdb::EnvMap>>,
}

/// What one heartbeat learned from the server (noetl/ai-meta#495).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HeartbeatOutcome {
    /// 2xx: the server knows this worker and refreshed it.
    Accepted,
    /// 404: the server has no runtime row for this worker — it is
    /// unregistered (e.g. its startup registration failed) and a heartbeat
    /// alone can never fix that.
    UnknownRuntime,
    /// Any other non-2xx, with its status.
    Rejected(u16),
}

impl ControlPlaneClient {
    /// Return a clone of this client with a different server URL.
    ///
    /// Used by the dispatch path (noetl/ai-meta#53 Gap 1) so each
    /// command's HTTP callbacks go to the server that published
    /// the command (carried as `server_url` on the NATS
    /// notification) rather than the global env-var server URL.
    /// Cheap: `reqwest::Client` is internally reference-counted, so
    /// the inner HTTP client + connection pool are shared.
    pub fn with_server_url(&self, server_url: &str) -> Self {
        Self {
            client: self.client.clone(),
            server_url: server_url.trim_end_matches('/').to_string(),
            internal_token: self.internal_token.clone(),
            sealing_sk: Arc::clone(&self.sealing_sk),
            ehdb_eventlog_hook: Arc::clone(&self.ehdb_eventlog_hook),
            ehdb_object_hook: Arc::clone(&self.ehdb_object_hook),
        }
    }

    /// The bearer this client was constructed with, if any.
    pub fn internal_token(&self) -> Option<&crate::secrets::internal_token::InternalApiToken> {
        self.internal_token.as_ref()
    }

    /// Borrow the server URL this client is currently configured
    /// with.  Useful for log lines that want to surface which
    /// server a particular dispatch is targeting.
    pub fn server_url(&self) -> &str {
        &self.server_url
    }

    /// Create a control plane client with no internal-API bearer.
    ///
    /// Does not consult `NOETL_INTERNAL_API_TOKEN`. Production startup passes
    /// the scrubbed token via [`Self::with_internal_token`]. Tests and any
    /// path that has no token use this constructor, which sends no
    /// `Authorization` header.
    ///
    /// Plain HTTP by default.  When `NOETL_TLS_CLIENT_CERT` +
    /// `NOETL_TLS_CLIENT_KEY` (and optionally `NOETL_TLS_CA`) are set the
    /// client presents a certificate for **mTLS** to the server's TLS
    /// listener (Secrets Wallet Phase 4b, noetl/ai-meta#61).  A TLS
    /// misconfiguration is fatal — a worker that must reach an mTLS server
    /// fails fast rather than silently downgrading to a plain client.
    pub fn new(server_url: &str) -> Self {
        Self::with_internal_token(server_url, None)
    }

    /// [`Self::new`] with an explicit internal-API bearer.
    ///
    /// The token is the value [`crate::secrets::internal_token::load_and_scrub`]
    /// returned. It is stored on the client and also installed as the default
    /// `Authorization` header so every `/api/*` call carries it. `None` installs
    /// neither.
    pub fn with_internal_token(
        server_url: &str,
        internal_token: Option<crate::secrets::internal_token::InternalApiToken>,
    ) -> Self {
        let client = crate::client::tls::build_http_client(
            Duration::from_secs(30),
            internal_token.as_deref(),
        )
        .unwrap_or_else(|e| panic!("control-plane HTTP client init failed: {e:#}"));
        let sealing_sk = StaticSecret::random_from_rng(rand_core::OsRng);

        // Resolve the EHDB event-log live-append hook once from the process env.
        // `None` for a disabled / non-shadow / control-plane process, so the
        // per-event path in `emit_event` does zero work unless the shadow tier
        // is explicitly armed for a data-plane role.
        let process_env = crate::ehdb::process_env();
        // noetl/ai-meta#258 — who mirrors into the event-log tier.
        //
        // In `server` mode the server's write chokepoint mirrors the COMPLETE
        // authoritative set, this worker's own events included (they reach
        // `noetl.event` through `POST /api/events`, so the server writes them).
        // The worker's hook must therefore disarm, and this is the only place it
        // can: leaving it armed appends every worker-emitted event twice — once
        // from here and once from the server — and the cross-store comparator
        // reports a count divergence on every healthy execution.
        //
        // Disarming here also disarms the tier-service append below it, which is
        // correct for the same reason and is why the two share this one gate.
        let mirror_source = crate::ehdb::mirror_source::MirrorSource::from_env(&process_env);
        let ehdb_eventlog_hook = Arc::new(match mirror_source {
            crate::ehdb::mirror_source::MirrorSource::Server => {
                tracing::info!(
                    "{}=server — the worker's event-log mirror is disarmed; the server's \
                         write chokepoint mirrors the full authoritative set (noetl/ai-meta#258)",
                    crate::ehdb::mirror_source::MIRROR_SOURCE_ENV
                );
                None
            }
            crate::ehdb::mirror_source::MirrorSource::Worker => {
                crate::ehdb::eventlog::runtime_hook_env(&process_env)
            }
        });
        // Object-tier live-put hook (noetl/ehdb#234): `Some` only for a
        // data-plane role running `NOETL_EHDB_OBJECT=shadow` with EHDB enabled,
        // so `object_put` does zero work unless the shadow tier is armed.
        let ehdb_object_hook = Arc::new(crate::ehdb::object::runtime_hook_env(&process_env));

        Self {
            client,
            server_url: server_url.trim_end_matches('/').to_string(),
            internal_token,
            sealing_sk: Arc::new(sealing_sk),
            ehdb_eventlog_hook,
            ehdb_object_hook,
        }
    }

    /// Base64-encoded X25519 public key the worker registers as the recipient
    /// for sealed credential responses (Secrets Wallet Phase 5c).  The matching
    /// [`StaticSecret`] stays in-process — only the public half ever leaves.
    pub fn worker_public_key_b64(&self) -> String {
        let pk = PublicKey::from(self.sealing_sk.as_ref());
        B64.encode(pk.as_bytes())
    }

    /// Fetch a credential addressed to this worker as a sealed payload
    /// (Secrets Wallet Phase 5c, server endpoint Phase 5b).
    ///
    /// Calls `GET /api/credentials/{alias}/sealed?worker_id=<worker_id>`,
    /// receives a `SealedEnvelope` addressed to this worker's
    /// `worker_public_key_b64`, unseals it with the long-lived
    /// [`StaticSecret`], and returns the same [`Credential`] shape
    /// `get_credential` returns — so the auth-alias resolver can stay
    /// shape-stable across the plaintext / sealed paths.
    ///
    /// **Zeroization.** The intermediate plaintext `Vec<u8>` is wiped with
    /// [`zeroize::Zeroize`] after `serde_json::from_slice` consumes it.  The
    /// returned [`Credential`]'s `data` map still carries the raw secret
    /// (the caller — `auth_alias.rs` — owns that and should zeroize on its
    /// side after the tool dispatch returns).
    pub async fn get_sealed_credential(
        &self,
        alias: &str,
        worker_id: &str,
        execution_id: i64,
    ) -> Result<Option<Credential>> {
        let response = self
            .client
            .get(format!(
                "{}/api/credentials/{}/sealed",
                self.server_url, alias
            ))
            .query(&[
                ("worker_id", worker_id),
                ("execution_id", &execution_id.to_string()),
            ])
            .send()
            .await
            .map_err(reqwest::Error::without_url)?;

        if response.status() == StatusCode::NOT_FOUND {
            return Ok(None);
        }
        if !response.status().is_success() {
            let status = response.status();
            let body = response.text().await.unwrap_or_default();
            // Typed error so the alias-resolution path can classify
            // retryability by status code (noetl/ai-meta#78).
            return Err(anyhow::Error::new(CredentialHttpError {
                alias: alias.to_string(),
                status: status.as_u16(),
                body: format!("(worker_id='{worker_id}') {body}"),
            }));
        }
        let envelope: crate::client::SealedEnvelope =
            response.json().await.map_err(reqwest::Error::without_url)?;
        let mut plaintext = crate::client::sealed_open(&self.sealing_sk, &envelope)?;
        let credential: Credential = serde_json::from_slice(&plaintext).map_err(|e| {
            plaintext.zeroize();
            anyhow::anyhow!("get_sealed_credential('{alias}'): decode plaintext: {e}")
        })?;
        // Plaintext bytes wiped — the value is now in `credential.data`,
        // which the caller is responsible for clearing after the tool
        // dispatch consumes it.
        plaintext.zeroize();
        Ok(Some(credential))
    }

    /// Atomically claim a command and fetch its details.
    ///
    /// Returns full command on success, semantic statuses for claim contention.
    pub async fn claim_command(&self, event_id: i64, worker_id: &str) -> Result<ClaimResult> {
        let response = self
            .client
            .post(format!(
                "{}/api/commands/{}/claim",
                self.server_url, event_id
            ))
            .json(&serde_json::json!({ "worker_id": worker_id }))
            .send()
            .await
            .map_err(reqwest::Error::without_url)?;

        match response.status() {
            StatusCode::OK | StatusCode::CREATED => {
                let command: Command =
                    response.json().await.map_err(reqwest::Error::without_url)?;
                Ok(ClaimResult::Claimed(command))
            }
            StatusCode::CONFLICT => Ok(ClaimResult::AlreadyClaimed),
            StatusCode::TOO_MANY_REQUESTS
            | StatusCode::REQUEST_TIMEOUT
            | StatusCode::SERVICE_UNAVAILABLE
            | StatusCode::BAD_GATEWAY
            | StatusCode::GATEWAY_TIMEOUT => {
                let body = response.text().await.unwrap_or_default();
                Ok(ClaimResult::RetryLater(body))
            }
            // noetl/ai-meta#249 — no row in `noetl.command`; this claim can never
            // succeed, so mark it so the worker can park it instead of nacking
            // it back onto the head of the queue for ever.
            s @ StatusCode::NOT_FOUND => {
                let body = response.text().await.unwrap_or_default();
                Ok(ClaimResult::Failed(format!(
                    "{}Status {}: {}",
                    CLAIM_UNRESOLVABLE, s, body
                )))
            }
            status => {
                let body = response.text().await.unwrap_or_default();
                Ok(ClaimResult::Failed(format!("Status {}: {}", status, body)))
            }
        }
    }

    /// Fetch full command details from the control plane.
    ///
    /// Compatibility fallback when claim endpoint is unavailable.
    /// `POST /api/executions/{id}/advance` (noetl/ai-meta#558). Returns the HTTP
    /// status and the JSON body (`Null` when the body is not JSON).
    pub async fn advance(
        &self,
        execution_id: i64,
        body: &serde_json::Value,
    ) -> Result<(u16, serde_json::Value)> {
        let response = self
            .client
            .post(format!(
                "{}/api/executions/{}/advance",
                self.server_url, execution_id
            ))
            .json(body)
            .send()
            .await
            .map_err(reqwest::Error::without_url)?;
        let status = response.status().as_u16();
        let value = response
            .json::<serde_json::Value>()
            .await
            .unwrap_or(serde_json::Value::Null);
        Ok((status, value))
    }

    pub async fn fetch_command(&self, event_id: i64) -> Result<Command> {
        let response = self
            .client
            .get(format!("{}/api/commands/{}", self.server_url, event_id))
            .send()
            .await
            .map_err(reqwest::Error::without_url)?;

        if !response.status().is_success() {
            let body = response.text().await.unwrap_or_default();
            anyhow::bail!("Failed to fetch command: {}", body);
        }

        let command: Command = response.json().await.map_err(reqwest::Error::without_url)?;
        Ok(command)
    }

    /// Emit an event to the control plane.
    ///
    /// R-1.2 PR-EE-3: takes `ExecutorEvent` (the shared envelope) so
    /// the wire shape matches what the Rust `noetl-server`
    /// (`POST /api/events`, `EventRequest`) and
    /// `noetl-executor` already produce / consume.  See the
    /// [event-envelope wiki page][ee] for the field-by-field
    /// contract.
    ///
    /// [ee]: https://github.com/noetl/server/wiki/event-envelope
    pub async fn emit_event(&self, event: ExecutorEvent) -> Result<()> {
        let mut request = self
            .client
            .post(format!("{}/api/events", self.server_url))
            .json(&event);
        // noetl/ai-meta#558: the completion this worker will drive itself.
        if crate::local_drive::header_for(event.event_id) {
            request = request.header(crate::local_drive::HEADER, "1");
        }
        let response = request.send().await.map_err(reqwest::Error::without_url)?;

        if !response.status().is_success() {
            let status = response.status().as_u16();
            let body = response.text().await.unwrap_or_default();
            return Err(EventEmitHttpError { status, body }.into());
        }

        // noetl/ai-meta#258 — read the AUTHORITATIVE identity back.
        //
        // `EventResponse` carries the `event_id` the server actually wrote to
        // `noetl.event`, which may not be the one the producer sent: five live
        // emit paths (`spool_runtime` ×2, `subscription` ×2, and the retry path
        // below) send `event_id: None` and let the server assign a snowflake.
        // The mirrored copy of those events therefore had no identity at all,
        // and no cross-store comparison could ever match them.
        //
        // The body is read only when the EHDB hook is armed, so a build with
        // EHDB off does not start parsing a response it previously discarded.
        // A body that will not parse yields `None` — never an error: this is an
        // auxiliary verification path and it must not be able to fail an event
        // emit that the control plane has already accepted.
        let authoritative_event_id = if self.ehdb_eventlog_hook.is_some() {
            response
                .json::<serde_json::Value>()
                .await
                .ok()
                .and_then(|v| {
                    v.get("event_id").and_then(|id| match id {
                        serde_json::Value::Number(n) => n.as_i64(),
                        serde_json::Value::String(s) => s.trim().parse::<i64>().ok(),
                        _ => None,
                    })
                })
        } else {
            None
        };

        self.mirror_accepted_event(&event, authoritative_event_id)
            .await;

        Ok(())
    }

    /// The EHDB live-append hook for an event the control plane accepted.
    /// Shared by [`Self::emit_event`] and [`Self::emit_event_seq`] so a fused
    /// emit mirrors each event exactly as a per-event emit would, in order.
    async fn mirror_accepted_event(
        &self,
        event: &ExecutorEvent,
        authoritative_event_id: Option<i64>,
    ) {
        // EHDB event-log live-append hook (noetl/ehdb#234 runtime integration).
        // This is the authoritative event-emit chokepoint every worker path
        // funnels through, so hooking here mirrors ALL live events (emitter,
        // retry loop, spool, subscription, plugin) into the EHDB shadow fabric
        // once the event is durably accepted by the control plane.  The hook is
        // armed only when `ehdb_eventlog_hook` is `Some` (EHDB enabled + tier
        // `shadow` + data-plane role, resolved once in `new`); otherwise this is
        // a no-op.  Best-effort + isolated: `mirror_live_event` swallows and
        // meters any failure so the authoritative event path is never affected.
        if let Some(env) = self.ehdb_eventlog_hook.as_ref() {
            if let Ok(payload) = serde_json::to_string(event) {
                let mirrored = crate::ehdb::eventlog::mirror_live_event(
                    env,
                    &event.execution_id.to_string(),
                    &payload,
                    authoritative_event_id,
                );
                // The tier service must receive the SAME bytes the pod-local log
                // received — the reconciled payload, not the original — or the
                // two stores the server's comparator may read would disagree
                // about the record's identity (noetl/ai-meta#258).
                let payload = mirrored.payload;
                // ai-meta#257 — GAP 2.  Option 2 says "the append IS the probe", but
                // nothing on the append path ever called the client: the only writers
                // of the verdict were the startup probe and the HTTP query handler.
                // A service that died AFTER startup would therefore never demote, and
                // the tier would keep claiming to serve from a dead store — arm D, one
                // restart later.
                //
                // Best-effort and isolated, exactly like the mirror above: the durable
                // append records a reachability verdict and its result is discarded.
                // The authoritative event path is never affected, and a failure
                // demotes rather than erroring the caller.  The cached negative keeps
                // an outage to one slow request instead of one per event.
                if let Some(client) = crate::ehdb::tier_client::TierClient::from_env() {
                    if !crate::ehdb::reachability::is_cached_down() {
                        let _ = client
                            .append(&event.execution_id.to_string(), &payload)
                            .await;
                    }
                }
            }
        }
    }

    /// One attempt at `POST /api/events/seq` (noetl/ai-meta#561): one tool's
    /// `call.done` + `command.completed` in a single request. The local-drive
    /// header follows the LAST event (the completion), as on `/api/events`.
    pub async fn emit_event_seq(&self, events: &[ExecutorEvent]) -> Result<()> {
        let Some(last) = events.last() else {
            return Ok(());
        };
        let mut request = self
            .client
            .post(format!("{}/api/events/seq", self.server_url))
            .json(&serde_json::json!({ "events": events }));
        if crate::local_drive::header_for(last.event_id) {
            request = request.header(crate::local_drive::HEADER, "1");
        }
        let response = request.send().await.map_err(reqwest::Error::without_url)?;
        if !response.status().is_success() {
            let status = response.status().as_u16();
            let body = response.text().await.unwrap_or_default();
            return Err(EventEmitHttpError { status, body }.into());
        }
        let ids: Vec<Option<i64>> = if self.ehdb_eventlog_hook.is_some() {
            response
                .json::<serde_json::Value>()
                .await
                .ok()
                .and_then(|v| v.get("event_ids").and_then(|a| a.as_array()).cloned())
                .map(|a| a.iter().map(|id| id.as_i64()).collect())
                .unwrap_or_default()
        } else {
            Vec::new()
        };
        for (i, event) in events.iter().enumerate() {
            self.mirror_accepted_event(event, ids.get(i).copied().flatten())
                .await;
        }
        Ok(())
    }

    /// [`Self::emit_event_seq`] with the same retry + outage policy as
    /// [`Self::emit_event_with_retry`] (keyed on the completion). Every attempt
    /// sends the same event ids. A status the server returns BEFORE writing
    /// anything (404/405 endpoint absent, 409/415/422 shape refused) yields
    /// [`SeqEmit::Refused`] at once so the caller resends per event; 404/405
    /// also turn fusion off for this process.
    pub async fn emit_event_seq_with_retry(
        &self,
        events: &[ExecutorEvent],
        max_retries: u32,
    ) -> Result<SeqEmit> {
        let Some(last) = events.last() else {
            return Ok(SeqEmit::Done);
        };
        let budget = if may_wait_out_outage(last) {
            server_outage_budget()
        } else {
            Duration::ZERO
        };
        let started = std::time::Instant::now();
        let mut delay = Duration::from_millis(500);
        let mut attempt = 0;
        loop {
            let e = match self.emit_event_seq(events).await {
                Ok(()) => return Ok(SeqEmit::Done),
                Err(e) => e,
            };
            if let Some(http) = e.downcast_ref::<EventEmitHttpError>() {
                if seq_refused_before_write(http.status) {
                    if matches!(http.status, 404 | 405) {
                        SEQ_UNSUPPORTED.store(true, std::sync::atomic::Ordering::Relaxed);
                    }
                    tracing::info!(
                        execution_id = last.execution_id,
                        step = %last.step,
                        status = http.status,
                        "events/seq refused before write; resending per event"
                    );
                    return Ok(SeqEmit::Refused);
                }
            }
            let in_budget = started.elapsed() < budget && is_server_outage(&e);
            if attempt < max_retries || in_budget {
                attempt += 1;
                tracing::warn!(
                    execution_id = last.execution_id,
                    step = %last.step,
                    attempt,
                    max_retries,
                    error = %crate::scrub::error_for_log(e.as_ref()),
                    "fused event emission failed, retrying"
                );
                tokio::time::sleep(delay).await;
                delay = std::cmp::min(delay * 2, OUTAGE_RETRY_MAX_DELAY);
            } else {
                for ev in events {
                    crate::metrics::record_event_emit_failed(&ev.event_type.to_string());
                }
                return Err(e);
            }
        }
    }

    /// Tell the **server** that an execution holds un-sunk business context, or
    /// that it no longer does (noetl/ai-meta#199 Slice A).
    ///
    /// The worker already records both signals in its in-process
    /// [`SharedWalIndex`](crate::state_builder::SharedWalIndex) sink gate, which
    /// is what gates the worker's own durable-segment GC. But the **server's**
    /// Feather result-tier GC (noetl/server#286, Slice B) reads a different
    /// store — the server-owned `noetl.sink_pending` feed — and nothing was
    /// writing to it. Slice B therefore shipped a real, correctly-plumbed gate
    /// over a table that could never be non-empty: the inertness moved from a
    /// hardcoded empty set to an empty table.
    ///
    /// This is the producer. Both stores must be written or the two GCs disagree
    /// about which executions hold un-sunk context, which is worse than neither
    /// gate existing — one would retain and the other reclaim.
    ///
    /// **Never fails the caller.** A sink-state post is bookkeeping for a GC
    /// gate that is itself default-off; a control-plane hiccup must not fail a
    /// customer's connector step that has already written to their store. The
    /// outcome is logged and counted, and the worst case of a lost `mark` is that
    /// the server GC reclaims an object early — the same behaviour as today,
    /// before this existed.
    pub async fn post_sink_state(&self, action: SinkStateAction, execution_id: i64) {
        let url = format!(
            "{}/api/internal/sink-state/{}",
            self.server_url,
            action.path_segment()
        );
        let body = serde_json::json!({ "execution_id": execution_id });
        // `/api/internal/*` is token-gated. Without the bearer the server
        // answers **403 Forbidden**, which `post_sink_state` swallows by design
        // (it must never fail a connector step) — so the omission was silent
        // apart from the counter and the warning below, and the gate simply
        // never saw an execution.
        //
        // The bearer is the token this client was constructed with — the same
        // value the materializer and the projector received, and the same one
        // `build_http_client` installed as the default `Authorization` header.
        // It is not re-read from the environment: startup already removed
        // `NOETL_INTERNAL_API_TOKEN`. Absent in-cluster, where the server
        // trusts the pod network — hence `Option`, and no auth header rather
        // than an empty one, which would be rejected differently.
        let mut req = self.client.post(&url).json(&body);
        if let Some(token) = self.internal_token.as_deref() {
            req = req.bearer_auth(token);
        }
        match req.send().await {
            Ok(resp) if resp.status().is_success() => {
                crate::metrics::record_sink_state_post(action.path_segment(), "ok");
            }
            Ok(resp) => {
                crate::metrics::record_sink_state_post(action.path_segment(), "http_error");
                tracing::warn!(
                    execution_id,
                    action = action.path_segment(),
                    status = %resp.status(),
                    "sink-state post rejected; the server GC gate will not see this execution"
                );
            }
            Err(e) => {
                crate::metrics::record_sink_state_post(action.path_segment(), "error");
                tracing::warn!(
                    execution_id,
                    action = action.path_segment(),
                    error = %crate::scrub::error_for_log(&e),
                    "sink-state post failed; the server GC gate will not see this execution"
                );
            }
        }
    }

    /// Emit an event with retry: `max_retries` for any failure, and on top of
    /// that up to `server_outage_budget` while the server looks like it is
    /// restarting. Every attempt sends the same `event_id`.
    pub async fn emit_event_with_retry(
        &self,
        event: ExecutorEvent,
        max_retries: u32,
    ) -> Result<()> {
        let budget = if may_wait_out_outage(&event) {
            server_outage_budget()
        } else {
            Duration::ZERO
        };
        self.emit_event_with_budget(event, max_retries, budget)
            .await
    }

    async fn emit_event_with_budget(
        &self,
        event: ExecutorEvent,
        max_retries: u32,
        outage_budget: Duration,
    ) -> Result<()> {
        let started = std::time::Instant::now();
        let mut delay = Duration::from_millis(500);
        let mut attempt = 0;

        loop {
            let e = match self.emit_event(event.clone()).await {
                Ok(()) => {
                    if attempt > max_retries {
                        tracing::info!(
                            execution_id = event.execution_id,
                            step = %event.step,
                            event_type = %event.event_type,
                            attempts = attempt + 1,
                            waited_ms = started.elapsed().as_millis() as u64,
                            "Event emitted after waiting out a server outage"
                        );
                    }
                    return Ok(());
                }
                Err(e) => e,
            };
            let in_budget = started.elapsed() < outage_budget && is_server_outage(&e);
            if attempt < max_retries || in_budget {
                attempt += 1;
                tracing::warn!(
                    execution_id = event.execution_id,
                    step = %event.step,
                    event_type = %event.event_type,
                    attempt,
                    max_retries,
                    waited_ms = started.elapsed().as_millis() as u64,
                    error = %crate::scrub::error_for_log(e.as_ref()),
                    "Event emission failed, retrying"
                );
                tokio::time::sleep(delay).await;
                delay = std::cmp::min(delay * 2, OUTAGE_RETRY_MAX_DELAY);
            } else {
                // Abandoned after the retry window.  A lost `call.done` or
                // `command.completed` means the execution never continues — it
                // simply stops, with no terminal event to notice
                // (noetl/ai-meta#227).
                //
                // Recorded here rather than at the call sites so every caller
                // is covered, and on the SAME counter as the emitter's abandon
                // path, so "an event was given up on" is one number regardless
                // of which emit path took it.
                crate::metrics::record_event_emit_failed(&event.event_type.to_string());
                return Err(e);
            }
        }
    }

    /// Get a variable value for an execution.
    pub async fn get_variable(
        &self,
        execution_id: i64,
        name: &str,
    ) -> Result<Option<serde_json::Value>> {
        let response = self
            .client
            .get(format!(
                "{}/api/vars/{}/{}",
                self.server_url, execution_id, name
            ))
            .send()
            .await
            .map_err(reqwest::Error::without_url)?;

        if response.status() == StatusCode::NOT_FOUND {
            return Ok(None);
        }

        if !response.status().is_success() {
            let body = response.text().await.unwrap_or_default();
            anyhow::bail!("Failed to get variable: {}", body);
        }

        let value: serde_json::Value =
            response.json().await.map_err(reqwest::Error::without_url)?;
        Ok(Some(value))
    }

    /// Resolve a `noetl://` result reference to its stored payload via
    /// `GET /api/result/resolve?ref=<uri>` (references-in-state,
    /// noetl/ai-meta#101 phase 2).  The response body IS the data JSON; `None`
    /// on 404.  Used by the worker's render-time reference resolution so
    /// `{{ step.<bulk_field> }}` templates get the full payload the orchestrator
    /// kept in the store instead of carrying inline.
    pub async fn resolve_ref(&self, uri: &str) -> Result<Option<serde_json::Value>> {
        let response = self
            .client
            .get(format!("{}/api/result/resolve", self.server_url))
            .query(&[("ref", uri)])
            .send()
            .await
            .map_err(reqwest::Error::without_url)?;

        if response.status() == StatusCode::NOT_FOUND {
            return Ok(None);
        }
        if !response.status().is_success() {
            let body = response.text().await.unwrap_or_default();
            anyhow::bail!("Failed to resolve result reference {uri}: {body}");
        }
        let value: serde_json::Value =
            response.json().await.map_err(reqwest::Error::without_url)?;
        Ok(Some(value))
    }

    /// Read an object back from the server-mediated object store
    /// (`GET /api/internal/objects/{key}`) — the read half of the Phase B
    /// `object_put`, used by the resolve-by-URN read path (#104 Phase C). Returns
    /// `(bytes, content_type)` or `None` on 404 (so the resolver falls back
    /// fail-safe). The slash/`=`-bearing §7 key rides as the catch-all path,
    /// mirroring `object_put`.
    pub async fn object_get(&self, key: &str) -> Result<Option<(Vec<u8>, String)>> {
        let response = self
            .client
            .get(format!("{}/api/internal/objects/{}", self.server_url, key))
            .send()
            .await
            .map_err(reqwest::Error::without_url)?;
        if response.status() == StatusCode::NOT_FOUND {
            return Ok(None);
        }
        if !response.status().is_success() {
            let status = response.status();
            let body = response.text().await.unwrap_or_default();
            anyhow::bail!("object_get {key} failed: HTTP {} {}", status.as_u16(), body);
        }
        let content_type = response
            .headers()
            .get(reqwest::header::CONTENT_TYPE)
            .and_then(|v| v.to_str().ok())
            .unwrap_or("application/octet-stream")
            .to_string();
        let bytes = response
            .bytes()
            .await
            .map_err(reqwest::Error::without_url)?
            .to_vec();
        Ok(Some((bytes, content_type)))
    }

    /// Fetch the server-served cell endpoint registry
    /// (`GET /api/internal/cells`, #104 Phase C). Returns the raw JSON; the
    /// resolve-by-URN path deserializes it into its own registry shape.
    pub async fn cell_registry(&self) -> Result<serde_json::Value> {
        let response = self
            .client
            .get(format!("{}/api/internal/cells", self.server_url))
            .send()
            .await
            .map_err(reqwest::Error::without_url)?;
        if !response.status().is_success() {
            let status = response.status();
            let body = response.text().await.unwrap_or_default();
            anyhow::bail!(
                "cell_registry fetch failed: HTTP {} {}",
                status.as_u16(),
                body
            );
        }
        Ok(response.json().await.map_err(reqwest::Error::without_url)?)
    }

    /// Resolve a keychain credential alias to its full record.
    ///
    /// Calls `GET /api/credentials/{alias}?include_data=true` on the
    /// server and returns the decrypted payload.  Used by the worker
    /// dispatch path (`executor::command::resolve_auth_alias`) when a
    /// playbook step's `auth:` field is a bare string — see
    /// noetl/ai-meta#48 for the regression brief.
    ///
    /// Per `agents/rules/execution-model.md`'s "Secrets and credentials"
    /// rule the credential body never lives in worker pod env; the
    /// keychain is the source of truth and the worker resolves at
    /// dispatch time.  `execution_id` is forwarded so the server's
    /// keychain cache scopes lookups correctly (and so audit logging
    /// attributes the read to the playbook run).
    ///
    /// Returns `Ok(None)` when the server responds 404 — the caller
    /// converts that into a clear `Credential alias '<name>' not
    /// found in keychain` error so operators see the alias name in
    /// the failure message rather than a serde mismatch.
    pub async fn get_credential(
        &self,
        alias: &str,
        execution_id: i64,
    ) -> Result<Option<Credential>> {
        let response = self
            .client
            .get(format!("{}/api/credentials/{}", self.server_url, alias))
            .query(&[
                ("include_data", "true"),
                ("execution_id", &execution_id.to_string()),
            ])
            .send()
            .await
            .map_err(reqwest::Error::without_url)?;

        if response.status() == StatusCode::NOT_FOUND {
            return Ok(None);
        }

        if !response.status().is_success() {
            let status = response.status();
            let body = response.text().await.unwrap_or_default();
            // Typed error so the alias-resolution path can classify
            // retryability by status code (noetl/ai-meta#78).
            return Err(anyhow::Error::new(CredentialHttpError {
                alias: alias.to_string(),
                status: status.as_u16(),
                body,
            }));
        }

        let parsed: Credential = response.json().await.map_err(reqwest::Error::without_url)?;
        Ok(Some(parsed))
    }

    /// Set a variable value for an execution.
    pub async fn set_variable(
        &self,
        execution_id: i64,
        name: &str,
        value: serde_json::Value,
    ) -> Result<()> {
        let response = self
            .client
            .post(format!("{}/api/vars/{}", self.server_url, execution_id))
            .json(&serde_json::json!({
                name: value
            }))
            .send()
            .await
            .map_err(reqwest::Error::without_url)?;

        if !response.status().is_success() {
            let body = response.text().await.unwrap_or_default();
            anyhow::bail!("Failed to set variable: {}", body);
        }

        Ok(())
    }

    /// Store a result payload in the durable result store.
    ///
    /// Calls `PUT /api/result/{execution_id}` on the Rust
    /// `noetl-server` with a `PutResultBody`-shaped body and returns
    /// the server's `ResultPutResponse`.  Used by
    /// `CommandExecutor::build_call_done_result` for the cross-node
    /// reference path of `noetl/worker#24` — when a tool's
    /// serialised `result.context` exceeds the worker's inline
    /// budget, the worker stages the bytes here and emits a
    /// `result.reference` carrying the returned URI.
    ///
    /// Per `agents/rules/execution-model.md`: this is platform-
    /// runtime traffic (worker → server, internal control plane),
    /// not a business-logic call into a third-party API — the
    /// server's `default_store` handles tier selection (`disk` /
    /// `s3` / `gcs`) and durable lifecycle.
    ///
    /// Per `observability.md` Principle 4: the caller is expected
    /// to wrap the call in a `result_store.put` span carrying
    /// `execution_id` + `step` so the durable-write latency is
    /// attributable to the playbook run.
    ///
    /// Arguments:
    /// - `execution_id`: the execution this result belongs to;
    ///   propagated to `default_tracker.register_ref` for scope
    ///   cleanup at execution completion.
    /// - `name`: logical name for the result, usually the step name.
    ///   Forms part of the returned `noetl://` URI.
    /// - `data`: arbitrary JSON value to stage.  The server
    ///   measures, hashes, and routes to the right tier.
    /// - `scope`: `"execution"` (default) for normal results;
    ///   `"workflow"` for results that outlive the current
    ///   playbook (nested playbook calls); `"permanent"` for
    ///   results that should never auto-cleanup.
    /// - `source_step`: step that produced the result; informs the
    ///   scope tracker so step-scoped results clean up when that
    ///   step's last consumer reports done.
    pub async fn put_result(
        &self,
        execution_id: i64,
        name: &str,
        data: &serde_json::Value,
        scope: &str,
        source_step: Option<&str>,
    ) -> Result<ResultPutResponse> {
        let mut body = serde_json::json!({
            "name": name,
            "data": data,
            "scope": scope,
        });
        if let Some(step) = source_step {
            if let Some(map) = body.as_object_mut() {
                map.insert(
                    "source_step".to_string(),
                    serde_json::Value::String(step.to_string()),
                );
            }
        }

        let response = self
            .client
            .put(format!("{}/api/result/{}", self.server_url, execution_id))
            .json(&body)
            .send()
            .await
            .map_err(reqwest::Error::without_url)?;

        if !response.status().is_success() {
            let status = response.status();
            let body = response.text().await.unwrap_or_default();
            anyhow::bail!("put_result failed: HTTP {} {}", status.as_u16(), body);
        }

        let parsed: ResultPutResponse =
            response.json().await.map_err(reqwest::Error::without_url)?;
        Ok(parsed)
    }

    /// Write a raw object (Arrow Feather, etc.) to the server's object store at
    /// the §7 physical key — `PUT /api/internal/objects/{key}` (noetl/ai-meta#105).
    /// The server is the digest authority; workers never touch the object store
    /// directly (data-access boundary). `key` may contain slashes (the §7 key);
    /// they pass through to the server's `{*key}` catch-all.
    pub async fn object_put(&self, key: &str, bytes: Vec<u8>, media_type: &str) -> Result<()> {
        // EHDB object-tier live-put hook (noetl/ehdb#234).  Snapshot the bytes
        // for the shadow mirror ONLY when the hook is armed — the common
        // disabled path never clones.  `object_put` is the single chokepoint
        // every platform object tier (result-tier, state-shard, plugin intent)
        // funnels through, so hooking here mirrors ALL live object puts.
        let mirror_bytes = if self.ehdb_object_hook.is_some() {
            Some(bytes.clone())
        } else {
            None
        };

        let response = self
            .client
            .put(format!("{}/api/internal/objects/{}", self.server_url, key))
            .query(&[("media_type", media_type)])
            .header(reqwest::header::CONTENT_TYPE, media_type)
            .body(bytes)
            .send()
            .await
            .map_err(reqwest::Error::without_url)?;
        if !response.status().is_success() {
            let status = response.status();
            let body = response.text().await.unwrap_or_default();
            anyhow::bail!("object_put failed: HTTP {} {}", status.as_u16(), body);
        }

        // Mirror only after the object is durably accepted by the server (the
        // authoritative digest authority).  Best-effort + isolated:
        // `mirror_live_put` swallows and meters any failure so the authoritative
        // object path is never affected.
        if let (Some(env), Some(mb)) = (self.ehdb_object_hook.as_ref(), mirror_bytes) {
            let _ = crate::ehdb::object::mirror_live_put(env, key, &mb);
            // noetl/ai-meta#348 — and to the DURABLE shadow store as well.
            //
            // The line above writes to the pod-local reference driver, which on
            // prod resolves under `/tmp/ehdb` — the container's writable layer,
            // destroyed on every pod roll. This one puts an identity+digest
            // record on the writer's PVC, where it outlives the pod.
            //
            // Both, not one: the local driver is what `shadow_suite` and the
            // read-back parity checks already use, and silently moving them
            // would change what those measure. This is additive.
            //
            // Best-effort, after the authoritative write is durable, result
            // discarded — the external object store stays authoritative and a
            // shadow append that cannot reach the writer must never affect it.
            let _ = crate::ehdb::tier_shadow::mirror_object(key, &mb).await;
        }
        Ok(())
    }

    /// Register the worker pool with the control plane.
    ///
    /// Wire shape matches the Rust `noetl-server`'s
    /// `RegisterRuntimeRequest` (`POST /api/worker/pool/register`):
    /// `name` (the unique component name; we pass `worker_id`),
    /// `component_type` (`worker_pool`; the server aliases this onto
    /// `kind`), `runtime` (JSON object with `kind` and the sealing
    /// public key), `status` (`ready`), `hostname`, plus a `labels`
    /// map carrying the pool name so multi-pool deployments can
    /// filter on it.
    ///
    /// Pre-fix sent `{worker_id, pool_name, hostname}` which the
    /// broker rejected with `Field required: body.name` — kind
    /// validation surfaced this 2026-05-31.
    pub async fn register_worker(
        &self,
        worker_id: &str,
        pool_name: &str,
        hostname: &str,
    ) -> Result<()> {
        // Phase 5c (noetl/ai-meta#61): include the worker's X25519 sealing
        // public key in the `runtime` JSON blob.  Server's
        // `RuntimeService::get_worker_public_key` reads it from this exact
        // path on a sealed-credential fetch; the field is harmless metadata
        // when the server isn't on the Phase-5b code path.
        let response = self
            .client
            .post(format!("{}/api/worker/pool/register", self.server_url))
            .json(&serde_json::json!({
                "name": worker_id,
                "component_type": "worker_pool",
                "runtime": {
                    "kind": "rust",
                    "worker_public_key": self.worker_public_key_b64(),
                },
                "status": "ready",
                "hostname": hostname,
                "labels": {
                    "pool_name": pool_name,
                },
            }))
            .send()
            .await
            .map_err(reqwest::Error::without_url)?;

        if !response.status().is_success() {
            let body = response.text().await.unwrap_or_default();
            anyhow::bail!("Failed to register worker: {}", body);
        }

        Ok(())
    }

    /// Send a heartbeat to the control plane.
    ///
    /// Wire shape matches the Rust `noetl-server`'s
    /// `HeartbeatRequest` (`POST /api/worker/pool/heartbeat`):
    /// `name` only.  The server updates the heartbeat timestamp
    /// keyed by `kind` + `name` (`kind` defaults to `worker_pool`).
    ///
    /// ⚠ noetl/ai-meta#495: returns what the server SAID, not just `Ok`. It used
    /// to log a non-2xx and return `Ok(())`, so a `404 Runtime not found` — the
    /// server telling this worker it is unregistered — was indistinguishable
    /// from a healthy beat, and nothing ever re-registered.
    pub async fn heartbeat(&self, worker_id: &str, _pool_name: &str) -> Result<HeartbeatOutcome> {
        let response = self
            .client
            .post(format!("{}/api/worker/pool/heartbeat", self.server_url))
            .json(&serde_json::json!({
                "name": worker_id,
            }))
            .send()
            .await
            .map_err(reqwest::Error::without_url)?;

        let status = response.status();
        if status.is_success() {
            return Ok(HeartbeatOutcome::Accepted);
        }
        let body = response.text().await.unwrap_or_default();
        tracing::warn!("Heartbeat failed: {}", body);
        Ok(if status == reqwest::StatusCode::NOT_FOUND {
            HeartbeatOutcome::UnknownRuntime
        } else {
            HeartbeatOutcome::Rejected(status.as_u16())
        })
    }

    /// Deregister the worker pool.
    ///
    /// Wire shape matches the Rust `noetl-server`'s
    /// `DeregisterRequest` (`DELETE /api/worker/pool/deregister`):
    /// `name` + `component_type`.  DELETE with a JSON body — the
    /// server expects the component name and type.
    pub async fn deregister_worker(&self, worker_id: &str, _pool_name: &str) -> Result<()> {
        // ⚠ DELETE, not POST (noetl/ai-meta#514). The server routes this path as DELETE;
        // a POST got 405 and deregistration never worked. Nothing noticed until the #511
        // drain made shutdown reach this call at all.
        let response = self
            .client
            .delete(format!("{}/api/worker/pool/deregister", self.server_url))
            .json(&serde_json::json!({
                "name": worker_id,
                "component_type": "worker_pool",
            }))
            .send()
            .await
            .map_err(reqwest::Error::without_url)?;

        // A refusal is an error, and it names the status: the body alone was empty, so
        // the old warning said nothing, and returning Ok let the caller log
        // "Worker deregistered" for a refusal.
        let status = response.status();
        if !status.is_success() {
            let body = response.text().await.unwrap_or_default();
            anyhow::bail!("deregister refused: HTTP {status}: {body}");
        }

        Ok(())
    }

    // -----------------------------------------------------------------------
    // Subscription continuous runtime (noetl/ai-meta#90 Phase 2)
    // -----------------------------------------------------------------------

    /// Fetch a catalog entry's raw YAML content by path
    /// (`POST /api/catalog/resource`).  The continuous runtime uses this to
    /// load the `kind: Subscription` spec it activates.
    pub async fn get_catalog_content(&self, path: &str) -> Result<String> {
        let response = self
            .client
            .post(format!("{}/api/catalog/resource", self.server_url))
            .json(&serde_json::json!({ "path": path, "version": "latest" }))
            .send()
            .await
            .map_err(reqwest::Error::without_url)?;
        if !response.status().is_success() {
            let status = response.status();
            let body = response.text().await.unwrap_or_default();
            anyhow::bail!("catalog resource '{path}' fetch failed ({status}): {body}");
        }
        let v: serde_json::Value = response.json().await.map_err(reqwest::Error::without_url)?;
        v.get("content")
            .and_then(|c| c.as_str())
            .map(str::to_string)
            .ok_or_else(|| anyhow::anyhow!("catalog resource '{path}' has no 'content'"))
    }

    /// Fetch a catalog entry's raw content by path, `Ok(None)` on a clean 404.
    ///
    /// The `kind: mcp` dispatch path uses this to resolve `server: mcp/<path>` into
    /// the `kind: Mcp` resource's `spec.url`; the `None` arm lets it fail a step
    /// naming an unregistered server terminally while still retrying an outage.
    pub async fn find_catalog_content(&self, path: &str) -> Result<Option<String>> {
        let response = self
            .client
            .post(format!("{}/api/catalog/resource", self.server_url))
            .json(&serde_json::json!({ "path": path, "version": "latest" }))
            .send()
            .await
            .map_err(reqwest::Error::without_url)?;
        if response.status() == StatusCode::NOT_FOUND {
            return Ok(None);
        }
        if !response.status().is_success() {
            let status = response.status();
            let body = response.text().await.unwrap_or_default();
            anyhow::bail!("catalog resource '{path}' fetch failed ({status}): {body}");
        }
        let v: serde_json::Value = response.json().await.map_err(reqwest::Error::without_url)?;
        v.get("content")
            .and_then(|c| c.as_str())
            .map(|c| Some(c.to_string()))
            .ok_or_else(|| anyhow::anyhow!("catalog resource '{path}' has no 'content'"))
    }

    /// Start a per-message execution (`POST /api/execute`), routing the whole
    /// run to `execution_pool` and stamping the W3C `trace` context.  Returns
    /// the new `execution_id`.  This is the continuous runtime's "one
    /// execution per message" call.
    #[allow(clippy::too_many_arguments)]
    pub async fn execute(
        &self,
        path: &str,
        payload: serde_json::Value,
        execution_pool: Option<&str>,
        trace: Option<&serde_json::Value>,
        parent_execution_id: Option<i64>,
        dedup: Option<&serde_json::Value>,
    ) -> Result<i64> {
        let item = DispatchItem::new(
            path,
            payload,
            execution_pool,
            trace,
            parent_execution_id,
            dedup,
        );
        let body = item.to_request_body();
        let response = self
            .client
            .post(format!("{}/api/execute", self.server_url))
            .json(&body)
            .send()
            .await
            .map_err(reqwest::Error::without_url)?;
        if !response.status().is_success() {
            let status = response.status();
            let text = response.text().await.unwrap_or_default();
            anyhow::bail!("execute '{path}' failed ({status}): {text}");
        }
        let v: serde_json::Value = response.json().await.map_err(reqwest::Error::without_url)?;
        let eid = v
            .get("execution_id")
            .and_then(|e| {
                e.as_str()
                    .and_then(|s| s.parse::<i64>().ok())
                    .or_else(|| e.as_i64())
            })
            .ok_or_else(|| anyhow::anyhow!("execute response missing execution_id: {v}"))?;
        Ok(eid)
    }

    /// Batch-dispatch N executions in one HTTP round-trip
    /// (`POST /api/execute/batch`, noetl/ai-meta#90 Phase 7).
    ///
    /// Each item is a full per-message request (its own path / pool / trace /
    /// dedup), so the directive-resolved routing + trace propagation + opt-in
    /// dedup are preserved exactly as in the per-message path — a batch is N
    /// independent executions in one call, not one shared run.  Returns the
    /// per-item outcomes **in request order**; partial failure is contained
    /// (a bad item is an `error` outcome, the rest still run).
    pub async fn execute_batch(&self, items: &[DispatchItem]) -> Result<Vec<BatchItemOutcome>> {
        let executions: Vec<serde_json::Value> =
            items.iter().map(|i| i.to_request_body()).collect();
        let body = serde_json::json!({ "executions": executions });
        let response = self
            .client
            .post(format!("{}/api/execute/batch", self.server_url))
            .json(&body)
            .send()
            .await
            .map_err(reqwest::Error::without_url)?;
        if !response.status().is_success() {
            let status = response.status();
            let text = response.text().await.unwrap_or_default();
            anyhow::bail!(
                "execute batch ({} items) failed ({status}): {text}",
                items.len()
            );
        }
        let resp: BatchExecuteResponse =
            response.json().await.map_err(reqwest::Error::without_url)?;
        Ok(resp.results)
    }

    /// Register a `kind: Subscription` and return its lifecycle id + state
    /// (`POST /api/subscriptions/register`).
    pub async fn subscription_register(&self, path: &str) -> Result<SubscriptionStatus> {
        let response = self
            .client
            .post(format!("{}/api/subscriptions/register", self.server_url))
            .json(&serde_json::json!({ "path": path }))
            .send()
            .await
            .map_err(reqwest::Error::without_url)?;
        if !response.status().is_success() {
            let status = response.status();
            let body = response.text().await.unwrap_or_default();
            anyhow::bail!("subscription register '{path}' failed ({status}): {body}");
        }
        Ok(response.json().await.map_err(reqwest::Error::without_url)?)
    }

    /// Apply a lifecycle transition (`activate` / `pause` / `resume` /
    /// `drain` / `deactivate`) — `POST /api/subscriptions/{id}/{action}`.
    pub async fn subscription_lifecycle(
        &self,
        subscription_id: i64,
        action: &str,
    ) -> Result<SubscriptionStatus> {
        let response = self
            .client
            .post(format!(
                "{}/api/subscriptions/{}/{}",
                self.server_url, subscription_id, action
            ))
            .send()
            .await
            .map_err(reqwest::Error::without_url)?;
        if !response.status().is_success() {
            let status = response.status();
            let body = response.text().await.unwrap_or_default();
            anyhow::bail!("subscription {subscription_id} {action} failed ({status}): {body}");
        }
        Ok(response.json().await.map_err(reqwest::Error::without_url)?)
    }

    /// Read a subscription's current lifecycle state
    /// (`GET /api/subscriptions/{id}`).
    pub async fn subscription_get(&self, subscription_id: i64) -> Result<SubscriptionStatus> {
        let response = self
            .client
            .get(format!(
                "{}/api/subscriptions/{}",
                self.server_url, subscription_id
            ))
            .send()
            .await
            .map_err(reqwest::Error::without_url)?;
        if !response.status().is_success() {
            let status = response.status();
            let body = response.text().await.unwrap_or_default();
            anyhow::bail!("subscription {subscription_id} get failed ({status}): {body}");
        }
        Ok(response.json().await.map_err(reqwest::Error::without_url)?)
    }
}

/// One execute request for the single or batch dispatch path
/// (noetl/ai-meta#90 Phase 7).  Owns its fields so a batch can be assembled
/// before the HTTP call.
#[derive(Debug, Clone)]
pub struct DispatchItem {
    pub path: String,
    pub payload: serde_json::Value,
    pub execution_pool: Option<String>,
    pub trace: Option<serde_json::Value>,
    pub parent_execution_id: Option<i64>,
    /// Opt-in server-side dedup block (`{ "key", "window_secs" }`); only set
    /// when the subscription declares `dedup.enabled: true`.
    pub dedup: Option<serde_json::Value>,
}

impl DispatchItem {
    pub fn new(
        path: &str,
        payload: serde_json::Value,
        execution_pool: Option<&str>,
        trace: Option<&serde_json::Value>,
        parent_execution_id: Option<i64>,
        dedup: Option<&serde_json::Value>,
    ) -> Self {
        DispatchItem {
            path: path.to_string(),
            payload,
            execution_pool: execution_pool.map(str::to_string),
            trace: trace.cloned(),
            parent_execution_id,
            dedup: dedup.cloned(),
        }
    }

    /// Render to the `/api/execute` JSON request body (also one element of a
    /// batch `executions` array).
    pub fn to_request_body(&self) -> serde_json::Value {
        let mut body = serde_json::json!({ "path": self.path, "payload": self.payload });
        if let serde_json::Value::Object(ref mut m) = body {
            if let Some(pool) = self.execution_pool.as_ref() {
                m.insert("execution_pool".to_string(), serde_json::json!(pool));
            }
            if let Some(t) = self.trace.as_ref() {
                m.insert("trace".to_string(), t.clone());
            }
            if let Some(parent) = self.parent_execution_id {
                m.insert("parent_execution_id".to_string(), serde_json::json!(parent));
            }
            if let Some(d) = self.dedup.as_ref() {
                m.insert("dedup".to_string(), d.clone());
            }
        }
        body
    }
}

/// One per-item result from `POST /api/execute/batch`.
#[derive(Debug, Clone, serde::Deserialize)]
pub struct BatchItemOutcome {
    pub index: usize,
    pub status: String,
    #[serde(default)]
    pub execution_id: Option<String>,
    #[serde(default)]
    pub commands_generated: i32,
    #[serde(default)]
    pub error: Option<String>,
}

impl BatchItemOutcome {
    /// The created (or deduplicated) execution id, parsed.  `None` for an
    /// `error` item.
    pub fn execution_id_i64(&self) -> Option<i64> {
        self.execution_id.as_ref().and_then(|s| s.parse().ok())
    }

    /// Whether the item created or deduplicated an execution (not an error).
    pub fn is_ok(&self) -> bool {
        self.status != "error"
    }
}

/// The `POST /api/execute/batch` response envelope.
#[derive(Debug, Clone, serde::Deserialize)]
pub struct BatchExecuteResponse {
    #[serde(default)]
    pub count: usize,
    #[serde(default)]
    pub started: usize,
    #[serde(default)]
    pub duplicates: usize,
    #[serde(default)]
    pub failed: usize,
    pub results: Vec<BatchItemOutcome>,
}

/// Subscription lifecycle status returned by the `/api/subscriptions` routes.
#[derive(Debug, Clone, serde::Deserialize)]
pub struct SubscriptionStatus {
    pub subscription_id: String,
    pub path: String,
    #[serde(default)]
    pub catalog_id: String,
    pub state: String,
    #[serde(default)]
    pub last_event_type: String,
}

#[cfg(test)]
mod tests_outage_retry {
    use super::*;
    use std::net::SocketAddr;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;

    fn event(step: &str) -> ExecutorEvent {
        ExecutorEvent {
            execution_id: 1,
            event_type: "command.completed".to_string(),
            step: step.to_string(),
            status: "COMPLETED".to_string(),
            created_at: chrono::Utc::now(),
            context: serde_json::json!({}),
            event_id: Some(42),
            worker_id: None,
            meta: None,
        }
    }

    /// Serve `/api/events` with `status` on `listener`; returns the hit counter
    /// and every `event_id` received.
    fn serve(
        listener: tokio::net::TcpListener,
        status: u16,
    ) -> (Arc<AtomicUsize>, Arc<std::sync::Mutex<Vec<i64>>>) {
        let hits = Arc::new(AtomicUsize::new(0));
        let ids = Arc::new(std::sync::Mutex::new(Vec::new()));
        let (h, i) = (hits.clone(), ids.clone());
        let app = axum::Router::new().route(
            "/api/events",
            axum::routing::post(move |axum::Json(v): axum::Json<serde_json::Value>| {
                let (h, i) = (h.clone(), i.clone());
                async move {
                    h.fetch_add(1, Ordering::SeqCst);
                    if let Some(id) = v["event_id"].as_str().and_then(|s| s.parse().ok()) {
                        i.lock().unwrap().push(id);
                    } else if let Some(id) = v["event_id"].as_i64() {
                        i.lock().unwrap().push(id);
                    }
                    (
                        axum::http::StatusCode::from_u16(status).unwrap(),
                        axum::Json(serde_json::json!({"event_id": 42})),
                    )
                }
            }),
        );
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        (hits, ids)
    }

    async fn free_addr() -> SocketAddr {
        let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        l.local_addr().unwrap()
    }

    /// The bug: the server is away for longer than the old ~3.5 s window. With
    /// `max_retries` 1 the old loop gave up after one 500 ms sleep, so reaching
    /// the server that appears 2 s in proves the budget carried it.
    #[tokio::test]
    async fn a_step_result_outlasts_a_server_restart_with_one_event_id() {
        let addr = free_addr().await;
        let client = ControlPlaneClient::new(&format!("http://{addr}"));
        let server = tokio::spawn(async move {
            tokio::time::sleep(Duration::from_secs(2)).await;
            serve(tokio::net::TcpListener::bind(addr).await.unwrap(), 200)
        });

        client
            .emit_event_with_budget(event("work"), 1, Duration::from_secs(30))
            .await
            .expect("the result must land once the server returns");

        let (hits, ids) = server.await.unwrap();
        assert_eq!(hits.load(Ordering::SeqCst), 1);
        assert_eq!(*ids.lock().unwrap(), vec![42]);
    }

    /// Control for the test above: the same outage with no budget is lost.
    #[tokio::test]
    async fn no_budget_gives_up_during_the_same_outage() {
        let addr = free_addr().await;
        let client = ControlPlaneClient::new(&format!("http://{addr}"));
        client
            .emit_event_with_budget(event("work"), 1, Duration::ZERO)
            .await
            .expect_err("nothing is listening");
    }

    #[tokio::test]
    async fn a_bounded_outage_still_gives_up() {
        let addr = free_addr().await;
        let client = ControlPlaneClient::new(&format!("http://{addr}"));
        let started = std::time::Instant::now();
        client
            .emit_event_with_budget(event("work"), 0, Duration::from_secs(1))
            .await
            .expect_err("the budget is a bound, not a promise");
        assert!(started.elapsed() < Duration::from_secs(10));
    }

    /// A refusal is not an outage: a poison event must not hold a dispatch slot
    /// for the whole budget.
    #[tokio::test]
    async fn a_refused_event_does_not_spend_the_budget() {
        for status in [400u16, 500] {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap();
            let (hits, _) = serve(listener, status);
            let client = ControlPlaneClient::new(&format!("http://{addr}"));
            let started = std::time::Instant::now();
            client
                .emit_event_with_budget(event("work"), 1, Duration::from_secs(60))
                .await
                .expect_err("refused");
            assert_eq!(hits.load(Ordering::SeqCst), 2, "HTTP {status}");
            assert!(started.elapsed() < Duration::from_secs(5), "HTTP {status}");
        }
    }

    #[tokio::test]
    async fn a_503_counts_as_an_outage() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let (hits, _) = serve(listener, 503);
        let client = ControlPlaneClient::new(&format!("http://{addr}"));
        client
            .emit_event_with_budget(event("work"), 0, Duration::from_secs(1))
            .await
            .expect_err("still 503");
        assert!(hits.load(Ordering::SeqCst) >= 2);
    }

    /// The drive keeps the short window: a late drive result could re-issue
    /// commands a newer drive already issued.
    #[test]
    fn only_the_drive_step_is_excluded_from_waiting() {
        assert!(may_wait_out_outage(&event("work")));
        assert!(!may_wait_out_outage(&event(
            crate::executor::command::ORCHESTRATE_STEP_NAME
        )));
    }
}

#[cfg(test)]
mod tests_sink_state {
    use super::SinkStateAction;

    /// noetl/ai-meta#199 Slice A — `/api/internal/*` is token-gated, and
    /// omitting the bearer is **silent**: the server answers 403, and
    /// `post_sink_state` swallows failures by design so a connector step is
    /// never failed by bookkeeping. The only evidence was a WARN and a counter,
    /// and the gate saw nothing for it.
    ///
    /// This pins the env var name against `materializer.rs` and
    /// `client/tls.rs`, so renaming one without the others breaks a test rather
    /// than silently re-muting the feed.
    #[test]
    fn sink_state_uses_the_same_internal_token_var_as_the_other_internal_calls() {
        // The name is load-bearing; assert it literally. Startup, file
        // hydration, and this client share one constant.
        assert_eq!(
            crate::secrets::internal_token::ENV_NAME,
            "NOETL_INTERNAL_API_TOKEN"
        );
        assert_eq!(
            crate::secrets::file_env::HYDRATED,
            [crate::secrets::internal_token::ENV_NAME]
        );
    }

    /// An empty or whitespace-only token is absent. The decision is
    /// [`crate::secrets::internal_token::normalize`], the same one startup uses,
    /// so this path cannot grow a second trim rule.
    #[test]
    fn an_empty_token_is_treated_as_absent() {
        use crate::secrets::internal_token::normalize;
        assert!(normalize(None).unwrap().is_none());
        assert!(normalize(Some("")).unwrap().is_none());
        assert!(normalize(Some(" \n\t")).unwrap().is_none());
        assert_eq!(normalize(Some(" tok \n")).unwrap().unwrap().as_str(), "tok");
    }

    /// The client must send the token it was given and must not read
    /// `NOETL_INTERNAL_API_TOKEN`, which startup has already removed. The env
    /// value is set for the duration of the calls so a regression that reads
    /// it shows up as the wrong bearer.
    #[test]
    fn sink_state_uses_the_explicit_token_and_ignores_the_environment() {
        let _g = crate::secrets::internal_token::PROCESS_ENV_LOCK
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let _restore = crate::secrets::internal_token::EnvRestore::capture(&[
            crate::secrets::internal_token::ENV_NAME,
        ]);
        let env_secret = "env-sink-token-must-not-be-sent";
        let explicit = "explicit-sink-token";
        unsafe { std::env::set_var(crate::secrets::internal_token::ENV_NAME, env_secret) };

        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            let seen = std::sync::Arc::new(std::sync::Mutex::new(None));
            let record = seen.clone();
            let app = axum::Router::new().route(
                "/api/internal/sink-state/mark",
                axum::routing::post(move |headers: axum::http::HeaderMap| {
                    let record = record.clone();
                    async move {
                        let auth = headers
                            .get(axum::http::header::AUTHORIZATION)
                            .and_then(|v| v.to_str().ok())
                            .map(str::to_owned);
                        *record.lock().unwrap() = Some(auth);
                        axum::http::StatusCode::NO_CONTENT
                    }
                }),
            );
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap();
            tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
            let url = format!("http://{addr}");

            let bare = super::ControlPlaneClient::new(&url);
            bare.post_sink_state(SinkStateAction::Mark, 7).await;
            let header = seen
                .lock()
                .unwrap()
                .clone()
                .expect("sink-state request did not reach the stub");
            assert!(
                header.is_none(),
                "new() must not attach the environment token, got {header:?}"
            );

            *seen.lock().unwrap() = None;
            let token = crate::secrets::internal_token::normalize(Some(explicit))
                .unwrap()
                .unwrap();
            let authed = super::ControlPlaneClient::with_internal_token(&url, Some(token));
            let debug = format!("{:?}", authed.internal_token());
            assert!(debug.contains("[REDACTED]"), "{debug}");
            assert!(!debug.contains(explicit), "{debug}");
            authed.post_sink_state(SinkStateAction::Mark, 7).await;
            let header = seen
                .lock()
                .unwrap()
                .clone()
                .expect("authed sink-state request did not reach the stub");
            assert_eq!(header.as_deref(), Some("Bearer explicit-sink-token"));
            assert!(
                !header.as_deref().unwrap_or("").contains(env_secret),
                "{header:?}"
            );
        });
    }

    /// noetl/ai-meta#199 Slice A — the URL segment and the metric label come
    /// from one function so they can never drift. A `mark` counted as a
    /// `confirm` would read as the gate releasing context it is actually
    /// retaining.
    #[test]
    fn sink_state_action_segments_are_distinct_and_stable() {
        assert_eq!(SinkStateAction::Mark.path_segment(), "mark");
        assert_eq!(SinkStateAction::Confirm.path_segment(), "confirm");
        assert_ne!(
            SinkStateAction::Mark.path_segment(),
            SinkStateAction::Confirm.path_segment()
        );
    }

    /// The segments are what build `/api/internal/sink-state/{segment}` on the
    /// server (noetl/server#286). Pinning them here means renaming one side
    /// breaks a test rather than silently starving the GC gate.
    #[test]
    fn sink_state_segments_match_the_server_routes() {
        for (action, want) in [
            (SinkStateAction::Mark, "/api/internal/sink-state/mark"),
            (SinkStateAction::Confirm, "/api/internal/sink-state/confirm"),
        ] {
            assert_eq!(
                format!("/api/internal/sink-state/{}", action.path_segment()),
                want
            );
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::Utc;

    /// The R-1.2 PR-EE-3 wire shape: `ExecutorEvent` with `step` +
    /// `status` + `created_at` at the top level and `context` (was
    /// the worker-local `payload` field).  The optional `event_id`
    /// / `worker_id` / `meta` fields all serialize when present and
    /// drop out via `skip_serializing_if = "Option::is_none"`.
    #[test]
    fn test_executor_event_serialization_matches_ee_wire_format() {
        let event = ExecutorEvent {
            execution_id: 12345,
            event_type: "command.started".to_string(),
            step: "fetch_calendar".to_string(),
            status: "STARTED".to_string(),
            created_at: Utc::now(),
            context: serde_json::json!({ "command_id": "cmd-123" }),
            event_id: None,
            worker_id: Some("worker-prod-7".to_string()),
            meta: None,
        };

        let json = serde_json::to_string(&event).unwrap();
        let parsed: serde_json::Value = serde_json::from_str(&json).unwrap();

        // Top-level shape matches the Rust `noetl-server`'s
        // `EventRequest` (`POST /api/events`) after EE-2 + EE-4.
        assert_eq!(parsed["event_type"], "command.started");
        assert_eq!(parsed["execution_id"], 12345);
        assert_eq!(parsed["step"], "fetch_calendar");
        assert_eq!(parsed["status"], "STARTED");
        assert_eq!(parsed["worker_id"], "worker-prod-7");
        assert_eq!(parsed["context"]["command_id"], "cmd-123");

        // Optional fields with `None` value must not appear in the
        // serialised JSON (per `skip_serializing_if = "Option::is_none"`).
        assert!(parsed.get("event_id").is_none());
        assert!(parsed.get("meta").is_none());

        // `created_at` is always populated at emit time.
        assert!(parsed.get("created_at").is_some());
    }

    /// The `payload` alias on `ExecutorEvent.context` (added in
    /// PR-EE-1) means pre-EE producers that still send `payload`
    /// continue to deserialize cleanly.  Locked in here so a
    /// future executor crate change doesn't silently drop the
    /// alias.
    #[test]
    fn test_executor_event_payload_alias_back_compat() {
        let wire = serde_json::json!({
            "execution_id": 1,
            "event_type": "call.done",
            "step": "fetch",
            "status": "COMPLETED",
            "created_at": "2026-05-31T03:14:15Z",
            "payload": { "result": "ok" },
        });
        let event: ExecutorEvent = serde_json::from_value(wire).unwrap();
        assert_eq!(event.context, serde_json::json!({ "result": "ok" }));
    }

    #[test]
    fn test_command_deserialization() {
        let json = serde_json::json!({
            "execution_id": 12345,
            "node_id": "process",
            "node_name": "process",
            "action": "shell",
            "context": {"tool_config": {"command": "echo hello"}},
            "meta": {"command_id": "cmd-abc"}
        });

        let command: Command = serde_json::from_value(json).unwrap();
        assert_eq!(command.execution_id, 12345);
        assert_eq!(command.step(), "process");
        assert_eq!(command.command_id(), "cmd-abc");
    }

    /// `ResultPutResponse` matches the Rust `noetl-server`'s
    /// `ResultPutResponse` wire shape (`src/services/result_store.rs`).
    /// Lock the field names in so a future server-side rename
    /// surfaces here at build time.
    #[test]
    fn test_result_put_response_deserialization() {
        let wire = serde_json::json!({
            "ref": "noetl://execution/12345/result/big_step/abcd1234",
            "store": "disk",
            "scope": "execution",
            "expires_at": "2026-06-01T00:00:00Z",
            "bytes": 204_800,
            "sha256": "deadbeef",
        });
        let parsed: ResultPutResponse = serde_json::from_value(wire).unwrap();
        assert_eq!(
            parsed.r#ref,
            "noetl://execution/12345/result/big_step/abcd1234"
        );
        assert_eq!(parsed.store, "disk");
        assert_eq!(parsed.scope, "execution");
        assert_eq!(parsed.bytes, 204_800);
        assert_eq!(parsed.sha256.as_deref(), Some("deadbeef"));

        // `expires_at` is allowed to be missing for permanent scope.
        let wire_no_expiry = serde_json::json!({
            "ref": "noetl://execution/1/result/n/x",
            "store": "memory",
            "scope": "permanent",
            "bytes": 12,
        });
        let parsed: ResultPutResponse = serde_json::from_value(wire_no_expiry).unwrap();
        assert!(parsed.expires_at.is_none());
        assert!(parsed.sha256.is_none());
    }

    #[test]
    fn test_client_creation() {
        let client = ControlPlaneClient::new("http://localhost:8082");
        assert_eq!(client.server_url, "http://localhost:8082");

        let client = ControlPlaneClient::new("http://localhost:8082/");
        assert_eq!(client.server_url, "http://localhost:8082");
    }

    // -----------------------------------------------------------------
    // `get_credential` integration tests (noetl/ai-meta#48)
    //
    // Use the same axum-based mock-server pattern as the put_result
    // tests above.  Each test spawns a tiny HTTP server on
    // 127.0.0.1:0, exercises the client against it, then asserts.
    // -----------------------------------------------------------------

    use axum::{
        extract::{Path, Query},
        routing::get,
        Json, Router,
    };
    use std::collections::HashMap;
    use tokio::net::TcpListener;

    async fn spawn_credential_server(
        response: Option<serde_json::Value>,
    ) -> (String, tokio::task::JoinHandle<()>) {
        let canned = response.clone();
        let app = Router::new().route(
            "/api/credentials/{alias}",
            get(
                move |Path(alias): Path<String>, Query(qs): Query<HashMap<String, String>>| {
                    let canned = canned.clone();
                    async move {
                        // include_data + execution_id are the contract
                        // — assert them so the test fails fast if the
                        // client forgets a query param.
                        assert_eq!(
                            qs.get("include_data").map(String::as_str),
                            Some("true"),
                            "get_credential must request include_data=true"
                        );
                        assert!(
                            qs.contains_key("execution_id"),
                            "get_credential must forward execution_id"
                        );
                        match canned {
                            Some(body) => Ok(Json(body)),
                            None => Err(axum::http::StatusCode::NOT_FOUND),
                        }
                        .map(|json| (axum::http::StatusCode::OK, json))
                        .map(|(_status, body)| {
                            // Echo the alias so the test can assert
                            // the URL was routed correctly.
                            let mut body = body;
                            if let Some(map) = body.0.as_object_mut() {
                                map.insert(
                                    "_test_routed_alias".to_string(),
                                    serde_json::Value::String(alias.clone()),
                                );
                            }
                            body
                        })
                    }
                },
            ),
        );

        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let addr = listener.local_addr().expect("local_addr");
        let base = format!("http://{}", addr);
        let handle = tokio::spawn(async move {
            axum::serve(listener, app).await.expect("axum serve");
        });
        (base, handle)
    }

    #[tokio::test]
    async fn get_credential_decodes_postgres_credential_response() {
        let (base, _handle) = spawn_credential_server(Some(serde_json::json!({
            "id": "611677533586588198",
            "name": "pg_local",
            "type": "postgres",
            "data": {
                "db_host": "postgres.local",
                "db_port": "5432",
                "db_user": "demo",
                "db_password": "demo_pw",
                "db_name": "demo_noetl"
            },
            "tags": ["dev", "postgres"],
            "description": "Local Postgres for tests"
        })))
        .await;
        let client = ControlPlaneClient::new(&base);

        let cred = client
            .get_credential("pg_local", 42)
            .await
            .expect("get_credential ok")
            .expect("credential present");

        assert_eq!(cred.name, "pg_local");
        assert_eq!(cred.cred_type, "postgres");
        assert_eq!(
            cred.data.get("db_host").and_then(|v| v.as_str()),
            Some("postgres.local")
        );
        assert_eq!(cred.tags, vec!["dev", "postgres"]);
    }

    #[tokio::test]
    async fn get_credential_returns_none_on_404() {
        let (base, _handle) = spawn_credential_server(None).await;
        let client = ControlPlaneClient::new(&base);

        let result = client
            .get_credential("does_not_exist", 1)
            .await
            .expect("get_credential ok");
        assert!(result.is_none(), "404 must map to Ok(None)");
    }

    #[tokio::test]
    async fn get_credential_propagates_unexpected_http_error() {
        // The default route on this router returns 404 for any URL
        // not matching `/api/credentials/{alias}`.  Point the client
        // at an unbound port to force a connection error.
        let client = ControlPlaneClient::new("http://127.0.0.1:1");
        let err = client.get_credential("anything", 1).await.unwrap_err();
        let msg = format!("{:#}", err);
        assert!(
            msg.contains("error sending request")
                || msg.contains("Connection refused")
                || msg.contains("os error"),
            "expected a transport-level error, got: {msg}"
        );
    }

    /// noetl/ai-meta#53 Gap 1: `with_server_url` returns a fresh
    /// client pointed at a different server.  The original client's
    /// URL stays untouched (clients are immutable from the outside)
    /// so the global startup client isn't accidentally mutated by
    /// a per-dispatch override.
    #[test]
    fn test_with_server_url_returns_independent_client() {
        let original = ControlPlaneClient::new("http://noetl.noetl.svc:8082");
        assert_eq!(original.server_url(), "http://noetl.noetl.svc:8082");

        let overridden = original.with_server_url("http://noetl-server-rust.noetl.svc:8082");
        assert_eq!(
            overridden.server_url(),
            "http://noetl-server-rust.noetl.svc:8082"
        );

        // Original keeps its URL.
        assert_eq!(original.server_url(), "http://noetl.noetl.svc:8082");
    }

    /// `with_server_url` strips a trailing slash so callers can
    /// pass either form without `format!` doubling up the path
    /// separator at downstream call sites.
    #[test]
    fn test_with_server_url_trims_trailing_slash() {
        let c = ControlPlaneClient::new("http://x/").with_server_url("http://y:8082/");
        assert_eq!(c.server_url(), "http://y:8082");
    }
}

#[cfg(test)]
mod tests_deregister {
    //! noetl/ai-meta#514 — the worker must deregister with the verb the server routes.
    use super::*;

    async fn serve(router: axum::Router) -> String {
        let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = l.local_addr().unwrap();
        tokio::spawn(async move { axum::serve(l, router).await.unwrap() });
        format!("http://{addr}")
    }

    /// The server's shape: DELETE only. A POST would get 405, which is the bug.
    #[tokio::test]
    async fn deregistration_uses_delete() {
        let hit = std::sync::Arc::new(std::sync::Mutex::new(None::<serde_json::Value>));
        let h = hit.clone();
        let url = serve(axum::Router::new().route(
            "/api/worker/pool/deregister",
            axum::routing::delete(move |axum::Json(v): axum::Json<serde_json::Value>| {
                let h = h.clone();
                async move {
                    *h.lock().unwrap() = Some(v);
                    axum::Json(serde_json::json!({"status": "ok"}))
                }
            }),
        ))
        .await;
        let client = ControlPlaneClient::new(&url);
        client
            .deregister_worker("w-1", "pool")
            .await
            .expect("a DELETE-routed server must accept the deregistration");
        let body = hit
            .lock()
            .unwrap()
            .clone()
            .expect("the server was never reached");
        assert_eq!(body["name"], "w-1");
        assert_eq!(body["component_type"], "worker_pool");
    }

    /// A refusal is an error carrying the status, never a silent Ok.
    #[tokio::test]
    async fn a_refusal_is_an_error_that_names_the_status() {
        let url = serve(axum::Router::new().route(
            "/api/worker/pool/deregister",
            axum::routing::delete(|| async { axum::http::StatusCode::NOT_FOUND }),
        ))
        .await;
        let err = ControlPlaneClient::new(&url)
            .deregister_worker("w-1", "pool")
            .await
            .expect_err("a 404 must not read as deregistered");
        assert!(err.to_string().contains("404"), "{err}");
    }
}
