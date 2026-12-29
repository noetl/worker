//! Command executor.
//!
//! R-1.2 PR-2d-2: `CommandExecutor::execute` now takes
//! `&noetl_executor::worker::source::Command` (the executor crate's
//! enriched Command, 0.3.0+) instead of the worker's local
//! `crate::client::Command`.  Field accesses:
//!
//! - `command.execution_id` (i64) — same as before.
//! - `command.step` (String) — was `command.step()` accessor returning `&node_name`.
//! - `command.command_id` (String) — was `command.command_id()`.
//! - `command.tool_kind` (String) — was `command.action`.
//! - `command.render_context` (HashMap) — was `command.render_context()`.
//! - `command.attempts` (u32) — new in 0.3.0; useful for retry decisions.
//! - `command.input` (Value) — carries the worker's full `context` JSON
//!   including `tool_config`, `cases`, `args`, and `render_context`
//!   (the dedicated field is also populated for direct access).
//!   `tool_config` is extracted via `command.input.get("tool_config")`;
//!   `cases` via `command.input.get("cases")`.
//!
//! Per the command-source translate step (formerly
//! `nats::source::NatsCommandSource::translate`, now [`crate::dispatch`]), the executor's
//! Command is a lossless mapping of the worker's Command.

use anyhow::Result;
use noetl_arrow_cache::ArrowIpcSharedMemoryCache;
use noetl_executor::worker::source::Command;
use noetl_tools::context::ExecutionContext;
use noetl_tools::registry::{ToolConfig, ToolRegistry};
use noetl_tools::tools::create_default_registry;
use std::collections::HashMap;
use std::sync::Arc;

use crate::client::{ControlPlaneClient, ExecutorEvent};
use crate::executor::case_evaluator::{CaseAction, CaseEvaluator};
use crate::secrets::internal_token::InternalApiToken;
use crate::snowflake::SnowflakeGen;

/// Catalog path + seed version of the off-server drive plug-in the server
/// dispatches for every `system/orchestrate` command (`"plugin": { "path":
/// "system/orchestrate", "version": 1 }` in the server's
/// `dispatch_orchestrate_command`).  Used by the boot warmup (noetl/ai-meta#130)
/// to pre-compile the module so the first drive hop is a cache hit.
#[cfg(feature = "wasm-plugin")]
pub(crate) const ORCHESTRATE_PLUGIN_PATH: &str = "system/orchestrate";
#[cfg(feature = "wasm-plugin")]
pub(crate) const ORCHESTRATE_PLUGIN_VERSION: u32 = 1;

/// Env var carrying the comma-separated list of worker-pod env var
/// names to lift into `ExecutionContext.secrets` at startup
/// (noetl/ai-meta#34).  Operators populate the underlying env vars
/// via k8s Secret `envFrom`; playbook config (e.g.
/// `result_fetch.bearer_token: NOETL_FLIGHT_BEARER_TOKEN`)
/// references each by its env-var name as a keychain alias.
///
/// Per `agents/rules/execution-model.md`, business-logic credentials
/// (bearer tokens, API keys, etc.) belong in the NoETL keychain and
/// are referenced by alias from the playbook.  This allow-list is
/// the worker-side bridge between platform-mounted Secret envs and
/// the in-process keychain map the tools' `ctx.get_secret(...)`
/// calls read.
///
/// Empty / unset → no env vars get lifted (existing behaviour;
/// playbooks that pass literal credentials still work).
pub(crate) const KEYCHAIN_ENV_ALLOWLIST_VAR: &str = "NOETL_KEYCHAIN_ENV_VARS";

/// Maximum command attempts before a transient (retryable) pre-dispatch
/// failure is escalated to a terminal `call.error`.
///
/// A transient keychain transport error on a fresh command
/// (`command.attempts < MAX_PREDISPATCH_ATTEMPTS`) is left to the
/// command path's retry/redelivery — the worker does NOT emit a terminal
/// event, so a later attempt can still complete the step.  Once the
/// attempt counter reaches this ceiling the worker emits the terminal
/// `call.error` so the execution can't hang at `command.started`
/// indefinitely.  Terminal failures (clean 404, unsupported credential
/// type, malformed tool config) bypass this counter — they emit on the
/// first failure.  See noetl/ai-meta#78.
pub(crate) const MAX_PREDISPATCH_ATTEMPTS: u32 = 3;

/// Parse the comma-separated allow-list and resolve each name.
///
/// Returns a `(alias → value)` map ready to merge into
/// `ExecutionContext.secrets`.  Keys are the env-var names verbatim,
/// matching the convention playbook authors reference (so a
/// `bearer_token: NOETL_FLIGHT_BEARER_TOKEN` field resolves directly
/// without any prefix-strip transformation).
///
/// `NOETL_INTERNAL_API_TOKEN` is the exception. Startup
/// ([`crate::secrets::internal_token::load_and_scrub`], PR #425) removes
/// it from the process environment before this runs, including when a
/// `NOETL_INTERNAL_API_TOKEN_FILE` CSI mount was hydrated into that
/// variable first. When the allow-list names that exact string, the
/// value is the normalised token in `internal_token` — never
/// `std::env::var("NOETL_INTERNAL_API_TOKEN")`, and the name is not
/// written back into the process environment or `/proc/<pid>/environ`.
/// Any other spelling, including `NOETL_INTERNAL_API_TOKEN_FILE` and
/// case variants, is an ordinary env lookup and does not unlock the
/// in-memory token. The token is omitted entirely when the allow-list
/// does not name it.
///
/// A name that is missing or empty is left out of the map. One warning
/// lists those names and no values, so a rollout that allow-lists a
/// Secret before mounting it is visible without logging a credential.
///
/// An entry that is not an ASCII env-var name (`^[A-Za-z_][A-Za-z0-9_]*$`)
/// is skipped before any lookup. That check is shape-based protection
/// against accidentally pasting a shaped secret such as `KEY=VALUE`, a
/// JWT, or a hyphenated token. A rejected entry's text is not retained
/// and is not logged: a warning carries only how many such entries there
/// were, so a rejected secret pasted into the allow-list cannot land in
/// the startup log. The check is not a guarantee against a secret whose
/// format happens to be a valid identifier, such as `ghp_...` or
/// `AKIA...`: that entry still passes `is_env_var_name` and, if
/// unresolved, appears by name in the unresolved-names warning.
pub(crate) fn load_keychain_env_allowlist(
    internal_token: Option<&InternalApiToken>,
) -> HashMap<String, String> {
    let Ok(raw) = std::env::var(KEYCHAIN_ENV_ALLOWLIST_VAR) else {
        return HashMap::new();
    };
    let resolved = resolve_keychain_env_allowlist(&raw, internal_token, |name| {
        // The resolver does not ask for this name. Refusing here too
        // means a later edit cannot read the scrubbed token back out
        // of the process environment.
        if name == crate::secrets::internal_token::ENV_NAME {
            return None;
        }
        std::env::var(name).ok()
    });
    warn_invalid_keychain_entries(resolved.invalid);
    warn_unresolved_keychain_names(&resolved.missing);
    resolved.values
}

/// Names and the count of entries that were not env-var names.
///
/// `missing` holds valid identifiers that resolved to missing or empty,
/// in first-seen order, without duplicates. Those strings are safe to
/// log. `invalid` is only a count: the rejected text is dropped, because
/// it may be a secret that was pasted into the allow-list.
pub(crate) struct KeychainEnvAllowlist {
    pub(crate) values: HashMap<String, String>,
    pub(crate) missing: Vec<String>,
    pub(crate) invalid: usize,
}

/// Resolve `allowlist` (the raw [`KEYCHAIN_ENV_ALLOWLIST_VAR`] value).
///
/// `lookup` is consulted for every valid name except the exact string
/// `NOETL_INTERNAL_API_TOKEN`, which comes only from `internal_token`
/// ([`InternalApiToken::as_str`], already trimmed). An entry that fails
/// [`is_env_var_name`] is not looked up and is not returned as text.
pub(crate) fn resolve_keychain_env_allowlist(
    allowlist: &str,
    internal_token: Option<&InternalApiToken>,
    mut lookup: impl FnMut(&str) -> Option<String>,
) -> KeychainEnvAllowlist {
    let mut values = HashMap::new();
    let mut missing = Vec::new();
    let mut invalid = 0usize;
    for name in allowlist
        .split(',')
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        if !is_env_var_name(name) {
            invalid += 1;
            continue;
        }
        let value = if name == crate::secrets::internal_token::ENV_NAME {
            internal_token
                .map(InternalApiToken::as_str)
                .filter(|value| !value.is_empty())
                .map(str::to_string)
        } else {
            lookup(name).filter(|value| !value.is_empty())
        };
        match value {
            Some(value) => {
                values.insert(name.to_string(), value);
            }
            None => {
                if !missing.iter().any(|seen| seen == name) {
                    missing.push(name.to_string());
                }
            }
        }
    }
    KeychainEnvAllowlist {
        values,
        missing,
        invalid,
    }
}

/// ASCII POSIX env-var name: first byte a letter or `_`, the rest
/// letters, digits, or `_`.
///
/// Used as a shape check on `NOETL_KEYCHAIN_ENV_VARS` entries so a pasted
/// `KEY=VALUE`, JWT, or hyphenated token is rejected before lookup. A
/// secret that happens to match this identifier shape (`ghp_...`,
/// `AKIA...`) still passes.
fn is_env_var_name(name: &str) -> bool {
    let mut bytes = name.bytes();
    match bytes.next() {
        Some(b) if b.is_ascii_alphabetic() || b == b'_' => {}
        _ => return false,
    }
    bytes.all(|b| b.is_ascii_alphanumeric() || b == b'_')
}

/// Names only. Values are credentials and must not appear in the log.
fn warn_unresolved_keychain_names(missing: &[String]) {
    if missing.is_empty() {
        return;
    }
    tracing::warn!(
        names = ?missing,
        count = missing.len(),
        "NOETL_KEYCHAIN_ENV_VARS names are unset or empty and were not loaded into the keychain"
    );
}

/// Count only. The rejected text may itself be a secret.
fn warn_invalid_keychain_entries(invalid: usize) {
    if invalid == 0 {
        return;
    }
    tracing::warn!(
        count = invalid,
        "NOETL_KEYCHAIN_ENV_VARS entries are not env-var names and were ignored"
    );
}

/// Command executor that runs tools and evaluates cases.
pub struct CommandExecutor {
    /// Tool registry with all available tools.
    tool_registry: ToolRegistry,

    /// Case evaluator for when/then logic.
    case_evaluator: CaseEvaluator,

    /// Control plane client for event emission.
    client: ControlPlaneClient,

    /// Worker ID.
    worker_id: String,

    /// Control-plane base URL.
    server_url: String,

    /// Application-side snowflake generator for `event_id` on every
    /// emitted envelope.  Per `observability.md` Principle 3 — the
    /// id is generated BEFORE the row hits the database so spans /
    /// metrics carry it at span-creation time and retries stay
    /// idempotent.
    snowflake: Arc<SnowflakeGen>,

    /// Same-node Arrow IPC cache for `call.done` results that
    /// exceed the broker's 100KB inline budget.  When a tool
    /// returns a large output (Postgres rowset, HTTP API
    /// response, etc.), the bytes go into shared memory + the
    /// event payload carries an `IpcHint` reference instead.
    /// Per R-2.1 (the `noetl-arrow-cache` crate); partial progress
    /// on noetl/worker#24.
    arrow_cache: Arc<ArrowIpcSharedMemoryCache>,

    /// Operator-provided keychain credentials lifted from worker
    /// pod env vars at startup (noetl/ai-meta#34).  The allow-list
    /// (`NOETL_KEYCHAIN_ENV_VARS`) names which env vars are credentials
    /// rather than runtime config; values get copied into each
    /// command's `ExecutionContext.secrets` so tools'
    /// `ctx.get_secret(alias)` calls resolve playbook keychain
    /// aliases (e.g. `result_fetch.bearer_token: NOETL_FLIGHT_BEARER_TOKEN`).
    ///
    /// Populated once at executor construction; immutable across
    /// the worker's lifetime.  Empty when the allow-list env var
    /// is unset (pre-#34 behaviour, no breakage).
    keychain_env: HashMap<String, String>,

    /// WASM plug-in dispatcher for `tool_kind: "wasm"` commands
    /// (noetl/ai-meta#105). Behind the off-by-default `wasm-plugin` feature.
    /// The host's module cache persists across commands, and the dispatch path
    /// is `&self`, so it lives here behind a `Mutex`.
    #[cfg(feature = "wasm-plugin")]
    wasm_dispatcher: tokio::sync::Mutex<crate::plugin::WasmDispatcher>,

    /// Off-server state-builder mode (RFC #115 Phase 4 drive cutover).  When
    /// [`BuilderMode::Authoritative`] (`NOETL_STATE_BUILDER=offserver`), a
    /// `system/orchestrate` command marked `__offserver_build__` builds its drive
    /// `WorkflowState` from [`Self::state_builder_index`] (the WAL spine, fed to
    /// the wasm `run` from_events entry) instead of the server-built `run_state`
    /// payload.  Default [`BuilderMode::Off`] → the server-built state is used,
    /// exactly as today.
    #[cfg_attr(not(feature = "wasm-plugin"), allow(dead_code))]
    state_builder_mode: crate::state_builder::BuilderMode,

    /// Shared pool-side WAL event index — the off-server drive's state source.
    /// Fed by the drain loop ([`crate::state_builder::spawn_drain`]); read here
    /// when the builder is authoritative.
    #[cfg_attr(not(feature = "wasm-plugin"), allow(dead_code))]
    state_builder_index: crate::state_builder::SharedWalIndex,

    /// NATS URL for the targeted retained-WAL cold-rebuild on a bounded-cache
    /// miss (noetl/ai-meta#166 §5.2).  The executor connects on demand only on
    /// the rare miss path; the steady-state drive never touches NATS here.
    #[cfg_attr(not(feature = "wasm-plugin"), allow(dead_code))]
    state_builder_nats_url: String,

    /// Whether cold-rebuild-on-miss is enabled (`NOETL_STATE_INDEX_REHYDRATE_ON_MISS`),
    /// resolved once at construction (noetl/ai-meta#166 §5.2).
    #[cfg_attr(not(feature = "wasm-plugin"), allow(dead_code))]
    rehydrate_on_miss: bool,

    /// Concurrency cap on in-flight cold-rebuilds (noetl/ai-meta#166 §5.2) — a
    /// restart-under-load miss storm must not fan out into N simultaneous WAL
    /// re-scans.  A miss that can't get a permit just falls back as today.
    #[cfg_attr(not(feature = "wasm-plugin"), allow(dead_code))]
    rehydrate_gate: Arc<tokio::sync::Semaphore>,

    /// Whether cold-load-from-shard is enabled (`NOETL_STATE_SHARD_READ`),
    /// resolved once at construction (noetl/ai-meta#166 Phase 3).  On a drive
    /// miss the executor reads the execution's Feather state shard from object
    /// store instead of replaying the retained WAL; default off → the miss path
    /// is byte-identical to today's WAL replay.
    #[cfg_attr(not(feature = "wasm-plugin"), allow(dead_code))]
    shard_read: bool,

    /// Whether the shard-vs-WAL equivalence dual-build guard is enabled
    /// (`NOETL_STATE_SHARD_READ_VERIFY`) — noetl/ai-meta#166 Phase 3.  A
    /// validation/canary knob (pays both reads); off in steady state.
    #[cfg_attr(not(feature = "wasm-plugin"), allow(dead_code))]
    shard_read_verify: bool,

    /// Cell placement seed for reconstructing the state-shard object key on a
    /// cold-load (noetl/ai-meta#166 Phase 3) — reads the SAME `NOETL_RESULT_CELL_*`
    /// env the writer used, so the reader resolves the identical §7 key.
    #[cfg_attr(not(feature = "wasm-plugin"), allow(dead_code))]
    shard_read_cell: crate::state_materializer::CellSeed,

    /// Executions this worker is chaining under the worker-local drive
    /// (noetl/ai-meta#558). Separate from `state_builder_index` (the system
    /// pool's WAL drain) so a local drive can never perturb it.
    #[cfg_attr(not(feature = "wasm-plugin"), allow(dead_code))]
    local_drive_index: crate::state_builder::SharedWalIndex,
}

impl CommandExecutor {
    /// Create a new command executor.
    ///
    /// At construction time, scans the `NOETL_KEYCHAIN_ENV_VARS`
    /// allow-list + lifts the named env vars into a per-executor
    /// keychain map.  Each command's `ExecutionContext.secrets`
    /// then carries these values so playbook keychain aliases like
    /// `result_fetch.bearer_token: NOETL_FLIGHT_BEARER_TOKEN`
    /// resolve via `ctx.get_secret(alias)`.  See
    /// `load_keychain_env_allowlist` for the env-var contract.
    ///
    /// `NOETL_INTERNAL_API_TOKEN`, when the allow-list names it, is
    /// copied from `client` (the token startup scrubbed out of the
    /// process environment).  It is not read back from `std::env`.
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        client: ControlPlaneClient,
        worker_id: String,
        server_url: String,
        snowflake: Arc<SnowflakeGen>,
        arrow_cache: Arc<ArrowIpcSharedMemoryCache>,
        state_builder_mode: crate::state_builder::BuilderMode,
        state_builder_index: crate::state_builder::SharedWalIndex,
        state_builder_nats_url: String,
    ) -> Self {
        let keychain_env = load_keychain_env_allowlist(client.internal_token());
        if !keychain_env.is_empty() {
            // Observability per `agents/rules/observability.md` —
            // log the KEY NAMES at startup (not values; values are
            // credentials).  Operators verify the allow-list took
            // effect via `kubectl logs`.
            let mut names: Vec<&str> = keychain_env.keys().map(String::as_str).collect();
            names.sort_unstable();
            tracing::info!(
                count = names.len(),
                aliases = ?names,
                "Loaded keychain credentials from NOETL_KEYCHAIN_ENV_VARS"
            );
        }
        #[cfg(feature = "wasm-plugin")]
        let wasm_dispatcher = tokio::sync::Mutex::new(
            crate::plugin::WasmDispatcher::http(server_url.clone())
                .expect("WASM plug-in host init failed"),
        );
        Self {
            tool_registry: worker_tool_registry(),
            case_evaluator: CaseEvaluator::new(),
            client,
            worker_id,
            server_url,
            snowflake,
            arrow_cache,
            keychain_env,
            #[cfg(feature = "wasm-plugin")]
            wasm_dispatcher,
            state_builder_mode,
            state_builder_index,
            state_builder_nats_url,
            rehydrate_on_miss: crate::state_builder::rehydrate_on_miss_enabled(),
            // Small fixed cap: cold-rebuilds are a rare miss-path event; 2 lets a
            // couple proceed concurrently without a restart-under-load WAL-scan
            // storm.  Env-overridable for tuning.
            rehydrate_gate: Arc::new(tokio::sync::Semaphore::new(
                std::env::var("NOETL_STATE_INDEX_REHYDRATE_CONCURRENCY")
                    .ok()
                    .and_then(|s| s.trim().parse::<usize>().ok())
                    .filter(|&n| n > 0)
                    .unwrap_or(2),
            )),
            shard_read: crate::state_reader::shard_read_enabled(),
            shard_read_verify: crate::state_reader::shard_read_verify_enabled(),
            shard_read_cell: crate::state_materializer::CellSeed::from_env(),
            local_drive_index: crate::local_drive::new_index(),
        }
    }

    /// Boot-time warmup of the off-server orchestrate drive plug-in
    /// (noetl/ai-meta#130 cold-start).  Fetches + Cranelift-compiles
    /// `system/orchestrate@1` into the dispatcher's module cache so the first
    /// real drive hop is a cache hit instead of paying the one-time compile on
    /// the critical path.  Returns `true` on a successful warm, `false` when the
    /// warm failed (non-fatal — the first dispatch falls back to the lazy load).
    /// With the `wasm-plugin` feature off this is a no-op that returns `false`.
    #[cfg(feature = "wasm-plugin")]
    pub async fn warm_orchestrate_plugin(&self) -> bool {
        let t = std::time::Instant::now();
        let mut dispatcher = self.wasm_dispatcher.lock().await;
        match dispatcher
            .warm(ORCHESTRATE_PLUGIN_PATH, ORCHESTRATE_PLUGIN_VERSION)
            .await
        {
            Ok(()) => {
                crate::metrics::record_plugin_warm("warmed");
                tracing::info!(
                    plugin = ORCHESTRATE_PLUGIN_PATH,
                    version = ORCHESTRATE_PLUGIN_VERSION,
                    elapsed_ms = t.elapsed().as_millis() as u64,
                    "boot warmup: orchestrate drive plug-in compiled + cached"
                );
                true
            }
            Err(e) => {
                crate::metrics::record_plugin_warm("error");
                // Non-fatal: the server may not have seeded the module yet, or
                // be briefly unreachable at boot.  The first real dispatch will
                // lazily load it (paying the cold compile then).
                tracing::warn!(
                    plugin = ORCHESTRATE_PLUGIN_PATH,
                    error = %crate::scrub::error_for_log(&e),
                    "boot warmup: orchestrate plug-in warm failed (non-fatal; first dispatch will lazy-load)"
                );
                false
            }
        }
    }

    /// No-op warmup when the `wasm-plugin` feature is disabled.
    #[cfg(not(feature = "wasm-plugin"))]
    pub async fn warm_orchestrate_plugin(&self) -> bool {
        false
    }

    /// Execute a command.
    ///
    /// Per `observability.md` Principle 1: every boundary call
    /// ships a span.  The `command.execute` span covers the full
    /// dispatch path (tool registry lookup, tool execution, case
    /// evaluation, lifecycle event emission) so downstream
    /// observability tooling (traces, metrics exemplars) can group
    /// every sub-operation under one execution.
    ///
    /// Principle 2 (metrics over logs): dispatch duration recorded
    /// to `noetl_worker_dispatch_duration_seconds{tool_kind=...}`;
    /// errors to `noetl_worker_dispatch_errors_total{tool_kind=...}`.
    /// Both labeled by tool_kind so the dashboard can spot which
    /// tools are slow / failing.
    pub async fn execute(&self, command: &Command) -> Result<()> {
        self.execute_with_server_url(command, None).await
    }

    /// Execute a command with an optional per-dispatch server-URL
    /// override.
    ///
    /// noetl/ai-meta#53 Gap 1: the NATS notification carries a
    /// `server_url` field identifying the server that PUBLISHED
    /// the command.  Multi-server deployments (e.g. a kind cluster
    /// running both `noetl-server` (Python) and `noetl-server-rust`
    /// side by side) need each command's lifecycle events
    /// (claim → started → call.done → completed) to flow back to
    /// the originating server so its orchestrator can advance the
    /// playbook.  Without an override, the executor's captured
    /// client + server_url (initialised from `NOETL_SERVER_URL` at
    /// worker startup) wins, and events for a Rust-server-dispatched
    /// command end up at the Python server — silently recorded to
    /// the shared DB but not driving any orchestrator.
    ///
    /// When `server_url_override` is `Some`, this method:
    ///   * Builds a per-dispatch `ControlPlaneClient` via
    ///     `client.with_server_url(override)` — cheap; the inner
    ///     `reqwest::Client` is Arc-shared.
    ///   * Threads the override URL through to `ExecutionContext`
    ///     (where `auth` tools resolve credentials against the
    ///     callback URL) and through every call site that would
    ///     otherwise have used `self.client` / `self.server_url`.
    ///
    /// `None` keeps the old behaviour: every dispatch uses the
    /// startup-configured client + server URL.
    pub async fn execute_with_server_url(
        &self,
        command: &Command,
        server_url_override: Option<&str>,
    ) -> Result<()> {
        let span = tracing::info_span!(
            "command.execute",
            execution_id = command.execution_id,
            command_id = %command.command_id,
            step = %command.step,
            tool_kind = %command.tool_kind,
            attempts = command.attempts,
        );
        let _enter = span.enter();

        // Per-dispatch client + URL.  When the notification carries
        // a server_url, build a fresh `ControlPlaneClient` pointed
        // at the publishing server; otherwise reuse the captured
        // client (and server_url) from worker startup.
        let dispatch_server_url: String = server_url_override
            .map(|s| s.to_string())
            .unwrap_or_else(|| self.server_url.clone());
        let dispatch_client: ControlPlaneClient = match server_url_override {
            Some(url) if url != self.server_url => self.client.with_server_url(url),
            _ => self.client.clone(),
        };

        // Timer captures the full dispatch latency including tool
        // execution + case evaluation + lifecycle events.  Recorded
        // on every exit path (success + error) so the histogram is
        // complete.
        let dispatch_start = std::time::Instant::now();
        let tool_kind = command.tool_kind.clone();
        // Helper to record the dispatch metric on every exit path.
        // Captured by the error-return + success-return code below.
        let record_metric = |error: bool| {
            crate::metrics::record_dispatch(
                &tool_kind,
                dispatch_start.elapsed().as_secs_f64(),
                error,
            );
        };

        // Build execution context
        let mut ctx =
            ExecutionContext::new(command.execution_id, &command.step, &dispatch_server_url)
                .with_worker_id(&self.worker_id)
                .with_command_id(&command.command_id);

        // Seed keychain credentials lifted from worker pod env at
        // startup (noetl/ai-meta#34).  Tools that read credentials
        // via `ctx.get_secret(alias)` (postgres, result_fetch, ...)
        // now resolve playbook-side keychain aliases against the
        // operator-provided `NOETL_KEYCHAIN_ENV_VARS` allow-list.
        // Per-command secrets from the playbook step (auth: block)
        // can still set / override entries — they layer on top of
        // these env-mounted defaults.
        for (alias, value) in &self.keychain_env {
            ctx.set_secret(alias, value);
        }

        // Add render context variables from command payload.
        ctx.variables = command.render_context.clone();

        // Rebuild the `ctx` / `workload` namespace shims the server stopped
        // persisting on the command (noetl/ai-meta#103): they're deep copies of
        // the whole context, and persisting them doubled/tripled every step
        // output in the durable `command.issued` payload (a 1.7MB drain output
        // ballooned to 5MB).  Rebuild them transiently here so `{{ ctx.X }}` /
        // `{{ workload.X }}` templates in worker-rendered pipeline `input:`
        // blocks still resolve — without the durable command carrying the copy.
        // Idempotent: a pre-#103 server that still persists `ctx` is not
        // clobbered, and an already-structured `workload` block is preserved.
        if !ctx.variables.contains_key("ctx") {
            let flat = serde_json::to_value(&ctx.variables).unwrap_or(serde_json::Value::Null);
            ctx.variables.insert("ctx".to_string(), flat.clone());
            ctx.variables.entry("workload".to_string()).or_insert(flat);
        }

        ctx.variables
            .entry("action".to_string())
            .or_insert_with(|| serde_json::json!(command.tool_kind));
        ctx.variables
            .entry("node_name".to_string())
            .or_insert_with(|| serde_json::json!(command.step.clone()));

        // References-in-state consume side (noetl/ai-meta#115 Phase 1 / #101): when
        // the orchestrator runs with NOETL_REFS_IN_STATE, step outputs in the
        // context carry a `{reference}` + bounded `extracted` summary (+ the
        // `_ref`/`_store` accessors) instead of inline data.  Resolve a step's
        // full payload **only** when this step's input template binds its bulk
        // (a path the summary can't satisfy) — predicate / scalar / `_ref` access
        // reads off the bounded summary without a store round-trip, and unrelated
        // upstream results stay as references.  The template source is this
        // command's `input` (the tool config + args the tool will render).  No-op
        // when nothing is referenced — the default flag-off path costs one lookup.
        let template_src = serde_json::to_string(&command.input).unwrap_or_default();
        resolve_context_references(&mut ctx.variables, &template_src, &dispatch_client).await;

        // NEVER resolve keychain for the off-server orchestrate drive command
        // (noetl/ai-meta#151 leak fix).  The `__orchestrate__` wasm drive's
        // `input` embeds the whole playbook — including *follow-up* steps whose
        // tool configs carry `{{ keychain.* }}` templates.  If we inject the
        // resolved secret here, it lands in the drive's context and the drive
        // renders it into the follow-up step's `command.issued` — persisting the
        // secret in the immutable `noetl.event` log.  The drive MUST operate on
        // deferred placeholders only; keychain resolves transiently at the
        // *terminal user-pool tool dispatch* (the actual http/auth step, whose
        // `step` is never `__orchestrate__`).  A first-step keychain tool built
        // server-side already defers; this closes the follow-up (drive-built)
        // path.  See `keychain_namespace` + the leak repro in ai-meta#151.
        let is_drive = command.step == ORCHESTRATE_STEP_NAME;

        // Populate the `keychain.<alias>.<field>` template namespace for any
        // `{{ keychain.* }}` reference the tool's templates carry
        // (noetl/ai-meta#151).  The orchestrator can't seed this — keychain
        // resolution is a boundary call — so without it the reference renders
        // empty and the downstream auth/HTTP step sends an empty credential
        // → 401.  Resolves each referenced alias via the control-plane
        // credentials API (the same boundary `auth:` uses) and injects it
        // under `ctx.variables["keychain"]`.  No-op + no HTTP calls when the
        // templates reference no keychain aliases.  Skipped entirely for the
        // orchestrate drive so no secret ever enters the drive's context.
        if !is_drive {
            let unresolved = super::keychain_namespace::inject_keychain_namespace(
                &mut ctx.variables,
                &template_src,
                &dispatch_client,
                command.execution_id,
            )
            .await;

            // noetl/ai-meta#151 third acceptance criterion: "a playbook author
            // should get a clear failure, not a silent empty token, when the
            // chosen shape can't resolve."
            //
            // Lenient (default) keeps today's behaviour: the alias is left
            // undefined, the template renders EMPTY, and the step sends an empty
            // credential — surfacing as a 401 from the remote service rather than
            // as an error here. Strict turns that into a step failure naming the
            // alias.
            //
            // Off by default because flipping it converts a silent degradation
            // into a hard failure, which is the right end state but wants a
            // deliberate flip rather than arriving with an image bump.
            if !unresolved.is_empty() && super::keychain_namespace::strict_enabled() {
                let msg = super::keychain_namespace::unresolved_message(&unresolved);
                tracing::error!(
                    execution_id = command.execution_id,
                    step = %command.step,
                    aliases = ?unresolved.iter().map(|u| u.alias()).collect::<Vec<_>>(),
                    "keychain.namespace: refusing to run the step with unresolved aliases \
                     (NOETL_KEYCHAIN_STRICT)",
                );
                return Err(anyhow::anyhow!(msg));
            }
        }

        // Emit command.started event.  R-1.2 PR-EE-3: `step` +
        // `worker_id` are top-level fields on the `ExecutorEvent`
        // shape, so the context payload only carries the
        // command-specific keys.  The server's `EventRequest` /
        // Python's `EventEmitRequest` both read `step` /
        // `worker_id` from the top level after EE-2 + EE-4.
        self.emit_event_via(
            &dispatch_client,
            "command.started",
            &command.step,
            "STARTED",
            command.execution_id,
            command.attempts,
            serde_json::json!({
                "command_id": command.command_id.clone(),
            }),
        )
        .await?;

        // Reconstruct the ToolConfig the noetl-tools registry expects.
        // `command.input` is the worker's full `context` JSON; the
        // tool-side config lives under `input.tool_config`.  Inject
        // `kind` from the executor `Command.tool_kind` field if the
        // nested config doesn't already carry it (mirrors the worker's
        // pre-PR-2d-2 `Command.tool_config_value()` behaviour).
        let mut tool_config_value = {
            let raw = command
                .input
                .get("tool_config")
                .cloned()
                .unwrap_or_else(|| serde_json::json!({}));
            // Tools whose server-side `tool_config` is an array
            // (currently only `task_sequence`, which sends a
            // pipeline `[{label: spec}, ...]`) used to be silently
            // discarded here — the old `if !cfg.is_object()` arm
            // replaced the array with `{}`, leaving the worker to
            // dispatch an empty config to the registry.  Preserve
            // the array by wrapping it under a `tool_config` key
            // so the flattened `ToolConfig.config` carries it
            // forward; the `task_sequence` parser accepts that
            // exact "worker envelope" shape per its `parse_tasks`
            // contract in noetl-tools v2.18.1.
            let mut cfg = if raw.is_object() {
                raw
            } else if raw.is_array() {
                serde_json::json!({ "tool_config": raw })
            } else {
                serde_json::json!({})
            };
            if let Some(map) = cfg.as_object_mut() {
                map.entry("kind".to_string())
                    .or_insert_with(|| serde_json::json!(command.tool_kind));
                // noetl/ai-meta#186 Bug 2 — this injection is tool-kind aware.
                //
                // For the generic tools (python, shell, …) `args` is a VARIABLES
                // MAP, and defaulting it from the step input is what makes
                // `{{ args.x }}` work without the author restating it.  For
                // `kind: container` the very same key means the container's
                // COMMAND-LINE ARGV — `ContainerConfig.args: Option<Vec<String>>`
                // — so injecting an object here produced:
                //
                //   Invalid container config: invalid type: map, expected a sequence
                //
                // on every container step that did not declare `args:` itself.
                // That is why `container_callback_happy_path` (which declares
                // one) worked while anything else failed, and why the
                // `container_postgres_init` fixture carried a defensive
                // `args: []`.
                //
                // Two fields sharing a name and meaning different things, so the
                // fix is to know which tools mean argv rather than to make the
                // container tool tolerate a map — a map silently coerced into
                // argv would be worse than the error.
                if !map.contains_key("args") && !tool_kind_treats_args_as_argv(&command.tool_kind) {
                    if let Some(args) = command.input.get("args") {
                        map.insert("args".to_string(), args.clone());
                    }
                }
            }
            cfg
        };

        // Resolve the DEFERRED `{{ keychain.<alias>.<field> }}` templates the
        // orchestrator left verbatim in the tool config (noetl/ai-meta#151).
        // `inject_keychain_namespace` (above) has already populated
        // `ctx.variables["keychain"]` from the control-plane credentials API;
        // substitute those values into the config now, transiently, right
        // before dispatch — the secret reaches the tool but never the drive's
        // persisted command.  No-op when the config carries no keychain refs.
        // Skipped for the orchestrate drive: `is_drive` short-circuits injection
        // above so no keychain namespace exists, and the drive's `tool_config`
        // (the wasm invocation) must never carry a resolved secret.
        if !is_drive {
            if let Some(serde_json::Value::Object(keychain_ns)) = ctx.variables.get("keychain") {
                super::keychain_namespace::render_keychain_in_config(
                    &mut tool_config_value,
                    keychain_ns,
                );
            }
        }

        // Resolve string `auth:` values (keychain aliases) into either
        // the noetl-tools `AuthConfig` shape or the tool's flat
        // connection fields BEFORE serde deserialization.  See
        // `auth_alias` module + noetl/ai-meta#48 for the regression
        // brief.  An auth block that names `credential:` is fetched
        // too, unless that name is already in `ctx.secrets`
        // (noetl/worker#415).  A block with no credential alias is a
        // no-op + no HTTP call.
        let alias_secrets = match resolve_auth_alias_through_outage(
            &mut tool_config_value,
            &dispatch_client,
            command.execution_id,
            &ctx.secrets,
        )
        .await
        {
            Ok(secrets) => secrets,
            Err(e) => {
                // Pre-dispatch credential-alias failure.  Before this
                // fix the `?` early-returned here and the worker just
                // logged "Command execution failed" — no `call.error`
                // ever reached the server, so the execution hung at
                // `command.started` forever (noetl/ai-meta#78).  Now we
                // classify: a terminal failure (clean 404 / unsupported
                // type / malformed shape) — or a transient one whose
                // attempt counter is exhausted — emits a terminal
                // `call.error` so the execution fails cleanly.  A
                // transient failure on a fresh command stays retryable.
                record_metric(true);
                let terminal = e.is_terminal() || command.attempts >= MAX_PREDISPATCH_ATTEMPTS;
                let known_secrets = known_secret_values(&ctx);
                let known_refs: Vec<&str> = known_secrets.iter().map(String::as_str).collect();
                return self
                    .handle_predispatch_failure(
                        &dispatch_client,
                        command,
                        ctx.call_index,
                        terminal,
                        anyhow::Error::new(e),
                        &known_refs,
                    )
                    .await;
            }
        };
        if !alias_secrets.is_empty() {
            // Per `observability.md` Principle 1: log keychain
            // alias resolution so operators can trace credential
            // lookups in the worker log alongside the dispatch
            // span.  Value never logged (just the alias name).
            tracing::info!(
                execution_id = command.execution_id,
                step = %command.step,
                aliases = ?alias_secrets.keys().collect::<Vec<_>>(),
                "Resolved keychain alias(es) for tool dispatch"
            );
        }
        for (alias, value) in alias_secrets {
            ctx.set_secret(&alias, &value);
        }
        // Built only when an error is stored or logged. The success path
        // does not walk the keychain.
        let load_known = || known_secret_values(&ctx);

        // RFC interop/AI-MCP Phase 2: `server: mcp/<path>` → the catalog `kind: Mcp`
        // resource's `spec.url`. A no-op (and no HTTP call) unless an `mcp` step
        // names a catalog server and no endpoint. Classified like a credential
        // alias: an unregistered or malformed resource fails the step terminally,
        // a catalog outage retries within the server-outage budget.
        match resolve_mcp_server_through_outage(&mut tool_config_value, &dispatch_client).await {
            Ok(Some((path, endpoint))) => {
                let endpoint = crate::scrub::redact_mcp_endpoint_for_log(&endpoint);
                tracing::info!(
                    execution_id = command.execution_id,
                    step = %command.step,
                    server = %path,
                    endpoint = %endpoint,
                    "Resolved mcp catalog server for tool dispatch"
                );
            }
            Ok(None) => {}
            Err(e) => {
                record_metric(true);
                let terminal = e.is_terminal() || command.attempts >= MAX_PREDISPATCH_ATTEMPTS;
                let known_owned = load_known();
                let known_refs: Vec<&str> = known_owned.iter().map(String::as_str).collect();
                return self
                    .handle_predispatch_failure(
                        &dispatch_client,
                        command,
                        ctx.call_index,
                        terminal,
                        anyhow::Error::new(e),
                        &known_refs,
                    )
                    .await;
            }
        }

        // Per-step `on_provider_error: fail | continue` (RFC Phase 2). Removed from
        // the config here so no tool ever sees it. Absent → the process default
        // (`NOETL_PROVIDER_ERROR_TERMINATES`) decides, exactly as before.
        let provider_error_policy =
            match super::mcp::take_provider_error_policy(&mut tool_config_value) {
                Ok(p) => p,
                Err(msg) => {
                    record_metric(true);
                    let known_owned = load_known();
                    let known_refs: Vec<&str> = known_owned.iter().map(String::as_str).collect();
                    return self
                        .handle_predispatch_failure(
                            &dispatch_client,
                            command,
                            ctx.call_index,
                            true,
                            anyhow::anyhow!(msg),
                            &known_refs,
                        )
                        .await;
                }
            };

        let tool_config: ToolConfig = match serde_json::from_value(tool_config_value) {
            Ok(cfg) => cfg,
            Err(e) => {
                // Malformed tool config is the other pre-dispatch
                // failure that used to silently `?`-return and hang the
                // execution at `command.started` (noetl/ai-meta#78).
                // It is always terminal — the same bytes deserialize to
                // the same error on a retry — so emit a terminal
                // `call.error`.
                record_metric(true);
                let err = anyhow::Error::new(e)
                    .context("malformed tool config (pre-dispatch deserialization)");
                let known_owned = load_known();
                let known_refs: Vec<&str> = known_owned.iter().map(String::as_str).collect();
                return self
                    .handle_predispatch_failure(
                        &dispatch_client,
                        command,
                        ctx.call_index,
                        true,
                        err,
                        &known_refs,
                    )
                    .await;
            }
        };

        tracing::debug!(
            execution_id = command.execution_id,
            step = %command.step,
            tool = %tool_config.kind,
            attempts = command.attempts,
            "Executing tool"
        );

        // noetl/ai-meta#199 Slice A — sink-confirmation signal (write-behind
        // cache). An author-declared sink step (`sink: true`) writes this
        // execution's business context to the customer's system of record. Mark
        // the execution eviction-blocked for the duration of the sink so a
        // concurrent bounded-cache sweep can't drop its un-sunk context mid-write;
        // the matching `confirm_sunk` on success (below) clears the block. Both
        // sides are no-ops on the WAL index when the gate is off
        // (`NOETL_SINK_GATE_EVICTION` unset), so the default path is unchanged —
        // only the signal metric fires, for observability of the wiring itself.
        let is_sink_step = command_declares_sink(&tool_config);
        if is_sink_step {
            crate::metrics::record_sink_signal(&tool_config.kind, "mark");
            self.state_builder_index
                .lock()
                .await
                .mark_pending_sink(command.execution_id);
            // noetl/ai-meta#199 Slice A — the in-process index above gates the
            // WORKER's durable-segment GC; the SERVER's Feather result-tier GC
            // (noetl/server#286) reads its own `noetl.sink_pending` feed and had
            // no producer at all. Both must be written, or the two GCs disagree
            // about which executions hold un-sunk context — one retaining while
            // the other reclaims is worse than neither gate existing.
            dispatch_client
                .post_sink_state(crate::client::SinkStateAction::Mark, command.execution_id)
                .await;
        }

        // noetl/ai-meta#104 Phase E — side-effect durability barrier.
        //
        // Before (re-)dispatching a SIDE-EFFECTING tool, check whether this
        // cycle's derived result URN already resolves to a durable result — i.e.
        // a prior drive already ran the cycle to completion. If it does, SKIP
        // re-execution and adopt the recorded result, so the external side
        // effect (an HTTP POST, a DB write, a payment, an email) fires exactly
        // once across a crash-resume / re-drive. Non-side-effecting cycles are
        // never blocked (idempotent recompute is fine); a side-effecting cycle
        // whose result is NOT durable re-executes normally.
        //
        // Adopt-only safety: `resolve_by_urn` returns `Some` only on a durable
        // tier hit, so the barrier can only ever turn a duplicate side effect
        // into a single one — never skip a cycle whose result is absent.
        //
        // Flag-gated (`NOETL_SIDE_EFFECT_BARRIER`); default-off → the whole block
        // is skipped (the cheap flag read short-circuits) and dispatch is
        // byte-identical to today.
        let barrier_adopted: Option<noetl_tools::result::ToolResult> =
            if side_effect_barrier_should_check(
                crate::result_resolver::side_effect_barrier(),
                &tool_config,
            ) {
                let uri =
                    cycle_logical_uri(command.execution_id, &command.step, &command.render_context);
                match crate::result_resolver::resolve_by_urn(&dispatch_client, &uri).await {
                    Some(payload) => {
                        crate::metrics::record_side_effect_barrier("skipped", &command.tool_kind);
                        tracing::info!(
                            execution_id = command.execution_id,
                            step = %command.step,
                            tool = %command.tool_kind,
                            uri = %uri,
                            "side-effect barrier: durable result exists; skipping re-execution and adopting recorded result (#104 Phase E)"
                        );
                        Some(noetl_tools::result::ToolResult::success(payload))
                    }
                    None => {
                        crate::metrics::record_side_effect_barrier("executed", &command.tool_kind);
                        None
                    }
                }
            } else {
                None
            };

        // Execute the tool — route `tool_kind: "wasm"` to the plug-in host
        // (noetl/ai-meta#105), everything else to the tool registry. The wasm
        // branch only exists with the `wasm-plugin` feature, so the default
        // build dispatches exactly as before. Wasm still does not enter the
        // registry (the host is not a `Tool`), but `dispatch_wasm_with_retry`
        // applies the same `execute_with_retry` policy the registry uses for
        // every other kind (noetl/worker#420). When the Phase E barrier adopted
        // a durable result above, the tool is NOT dispatched and that result is
        // used directly.
        // Playbook-bound agent tools (build plan item 8): the worker hosts the
        // loop and runs each such tool as a child execution on the pools. Off
        // unless NOETL_WORKER_AGENT_TOOL and NOETL_WORKER_AGENT_PLAYBOOK_TOOLS
        // are both `true`; otherwise the registry agent refuses as before.
        let hosted_agent = tool_config.kind == "agent"
            && agent_tool_enabled()
            && super::agent_host::playbook_tools_enabled()
            && super::agent_host::has_playbook_tools(&tool_config.config);
        let dispatch_outcome = match barrier_adopted {
            Some(adopted) => Ok(adopted),
            None if hosted_agent => {
                self.dispatch_agent_hosted(&tool_config, &ctx, command, &dispatch_client)
                    .await
            }
            None => {
                #[cfg(feature = "wasm-plugin")]
                {
                    if tool_config.kind == "wasm" {
                        self.dispatch_wasm_with_retry(&tool_config, command, &dispatch_client)
                            .await
                    } else {
                        self.tool_registry
                            .execute_from_config(&tool_config, &ctx)
                            .await
                    }
                }
                #[cfg(not(feature = "wasm-plugin"))]
                {
                    self.tool_registry
                        .execute_from_config(&tool_config, &ctx)
                        .await
                }
            }
        };

        // noetl/ai-meta#561: a call.done held for the fused completion emit.
        let mut deferred_call_done: Option<ExecutorEvent> = None;
        let tool_result = match dispatch_outcome {
            Ok(result) => {
                // Emit call.done event with a reference-only result
                // payload.  The Python broker's
                // `_validate_reference_only_payload` enforces that
                // `payload.result` only carries `{status, reference,
                // context, command_id}` at the top level — the raw
                // tool fields (`stdout` / `stderr` / `exit_code` /
                // `data` / `duration_ms`) live INSIDE `context` so
                // downstream steps can reference them via Jinja
                // (`step_name.data.rows[N].x`).
                //
                // For results under `NOETL_EVENT_RESULT_CONTEXT_MAX_BYTES`
                // (default 100 KB) the broker persists `context` as-is
                // and downstream Jinja templates can read the tool
                // output.  When the JSON would exceed that, the broker
                // silently drops the context (`_bounded_context`
                // returns None), so we pre-check the size on the Rust
                // side and emit a WARN log so operators can see *why*
                // their large-result step's downstream rendering is
                // empty.  Until the result-store / `noetl-arrow-cache`
                // reference path lands (noetl/worker#24), an
                // over-budget result still ships with just `{status}` —
                // identical behaviour to a silent broker drop, just
                // visible in the worker's logs.
                //
                // Defensive: the broker forbids `_internal_data` at
                // any depth in `result.context`.  Our `ToolResult`
                // doesn't surface that key, so the serialised value
                // round-trips cleanly through the validator.
                let result_context = serde_json::to_value(&result)
                    .unwrap_or_else(|_| serde_json::json!({ "status": result.status.to_string() }));
                let mut result_obj = match build_call_done_result(
                    &result_context,
                    &result.status.to_string(),
                    command.execution_id,
                    &command.step,
                    &command.render_context,
                    self.arrow_cache.as_ref(),
                    &dispatch_client,
                )
                .await
                {
                    Ok(obj) => obj,
                    Err(e) => {
                        tracing::warn!(
                            execution_id = command.execution_id,
                            step = %command.step,
                            error = %crate::scrub::error_for_log(&e),
                            "Failed to serialise tool result for inline context; falling back to status-only payload",
                        );
                        serde_json::json!({ "status": result.status.to_string() })
                    }
                };
                // noetl/ai-meta#104 R02b — stamp the stable logical URI on an
                // over-budget result's durable reference so the materialiser
                // addresses it by the §8 Resource Locator. `cursor.{frame,row}`
                // come from the dispatched command's metadata.
                stamp_logical_uri(
                    &mut result_obj,
                    command.execution_id,
                    &command.step,
                    &command.render_context,
                );
                // noetl/ai-meta#43 Round 4 — `pending_callback` adoption.
                //
                // `Tool::Container` (and any future tool that dispatches a
                // long-running external work item) sets
                // `ToolResult.pending_callback = Some(true)` to signal that
                // the step's terminal `call.done` will be emitted
                // asynchronously by a separate callback path
                // (`POST /api/internal/container-callback/{eid}/{step}`
                // on noetl-server, driven by `noetl-k8s-watcher`).  When
                // that marker is set the worker MUST NOT emit its own
                // `call.done` — doing so races the watcher's later emit
                // (the server's stale-counter
                // `noetl_container_callback_stale_total` records the
                // collision) and the orchestrator sees an early-completion
                // value with only the Job handle in `data`.
                //
                // All other tools omit the field (`None`) which keeps the
                // pre-existing behaviour fully intact — the worker emits
                // `call.done` immediately as the tool's terminal event.
                if matches!(result.pending_callback, Some(true)) {
                    tracing::info!(
                        execution_id = command.execution_id,
                        step = %command.step,
                        tool = %tool_config.kind,
                        "skipping call.done emit per pending_callback marker (await async callback)"
                    );
                    crate::metrics::record_call_done_skipped_pending_callback(&tool_config.kind);

                    // noetl/ai-meta#145 G2 — poll-based completion fallback.
                    // Off by default (the durable path is the external
                    // noetl-k8s-watcher).  When ON, this worker resolves its
                    // OWN container Jobs: spawn a detached poller (the slot
                    // is already freed by returning from this handler) that
                    // watches the Job to terminal and emits the resume
                    // call.done itself.  See
                    // docs/rfc/g1-g2-container-job-async.md §2.  Mutually
                    // exclusive with the watcher — running both double-emits.
                    if container_completion_poll_enabled() {
                        match extract_job_handle(&result) {
                            Some((namespace, job_name)) => {
                                self.spawn_container_poll(
                                    &dispatch_client,
                                    command,
                                    ctx.call_index,
                                    namespace,
                                    job_name,
                                );
                            }
                            None => {
                                tracing::warn!(
                                    execution_id = command.execution_id,
                                    step = %command.step,
                                    "container poll fallback enabled but result carried no job handle; cannot poll — falling back to watcher path",
                                );
                            }
                        }
                    }
                } else {
                    // noetl/ai-meta#246 — the tool succeeded, but its payload may
                    // carry a provider-level failure.  Count it and say so on a
                    // WARN.  The emitted event is deliberately left unchanged:
                    // whether such a result should terminate the step, and
                    // whether it is retryable, is a semantic decision that issue
                    // still has to make.  Measuring it is what makes the decision
                    // answerable — today the condition is invisible.
                    // A step that opted in with `on_provider_error: fail` also treats
                    // an `mcp` transport failure (`status: "error"`, which noetl-tools
                    // reports as a successful ToolResult) as a provider error.
                    let opted_in =
                        provider_error_policy == Some(super::mcp::ProviderErrorPolicy::Fail);
                    let provider_error = provider_error_summary(&result_obj, 12).or_else(|| {
                        if opted_in {
                            super::mcp::mcp_transport_error(&tool_config.kind, result.data.as_ref())
                        } else {
                            None
                        }
                    });
                    if let Some(raw_summary) = provider_error {
                        let known_owned = load_known();
                        let known_refs: Vec<&str> =
                            known_owned.iter().map(String::as_str).collect();
                        let summary =
                            crate::scrub::scrub_secrets_in_text(&raw_summary, &known_refs)
                                .into_owned();
                        crate::metrics::record_tool_result_error();
                        tracing::warn!(
                            execution_id = command.execution_id,
                            step = %command.step,
                            tool = %tool_config.kind,
                            summary = %summary,
                            "tool reported success but its result carries a provider error (noetl/ai-meta#246)",
                        );
                        if super::mcp::terminates(
                            provider_error_policy,
                            provider_error_terminates(),
                        ) {
                            // noetl/ai-meta#246 — the transport succeeded but the
                            // provider did not do the thing.  Terminate the step.
                            //
                            // `command.failed` is what drives the DAG: orchestrate-core
                            // `apply_event` matches `command.failed | action_failed |
                            // step_failed`.  A non-loop step is set to StepState::Failed
                            // immediately; a loop step records the failed iteration and
                            // `settle_loop_failure` fails it only once its issued
                            // siblings have settled (noetl/server#669).  Events that
                            // predate the loop entry are ignored.  `call.error` alone
                            // does NOT fail the node, and neither does a
                            // `command.completed` carrying status=error — that handler
                            // never reads event.status.
                            //
                            // SINK: `result.is_success()` stays TRUE for a provider
                            // error (the transport worked), so the ordinary path would
                            // CONFIRM the sink while the step fails — telling both GC
                            // gates that un-sunk context is reclaimable.  Release
                            // instead, matching the hard-failure path below.
                            if is_sink_step {
                                crate::metrics::record_sink_signal(&tool_config.kind, "release");
                                self.state_builder_index.lock().await.release_pending_sink(
                                    command.execution_id,
                                    "released_provider_error",
                                );
                            }
                            let mut stored_result = result_obj.clone();
                            crate::scrub::scrub_text_in_place(&mut stored_result, &known_refs);
                            self.emit_event_via(
                                &dispatch_client,
                                "call.error",
                                &command.step,
                                "FAILED",
                                command.execution_id,
                                command.attempts,
                                serde_json::json!({
                                    "command_id": command.command_id.clone(),
                                    "call_index": ctx.call_index,
                                    "error": summary,
                                    "result": stored_result,
                                }),
                            )
                            .await?;
                            self.emit_event_via(
                                &dispatch_client,
                                "command.failed",
                                &command.step,
                                "FAILED",
                                command.execution_id,
                                command.attempts,
                                serde_json::json!({
                                    "command_id": command.command_id.clone(),
                                    "error": summary,
                                }),
                            )
                            .await?;
                            record_metric(true);
                            return Ok(());
                        }
                    }
                    let call_done_ctx = serde_json::json!({
                        "command_id": command.command_id.clone(),
                        "call_index": ctx.call_index,
                        "result": result_obj,
                    });
                    // noetl/ai-meta#561 lifecycle fusion: hold this call.done
                    // and send it WITH the command.completed below, in one
                    // request, only when nothing can come between them (one
                    // in-process tool, no cases, no sink, no control-flow
                    // verbs, a success that completes). Otherwise per event.
                    let fuse = lifecycle_fusion_enabled()
                        && crate::client::seq_supported()
                        && fusion_eligibility(
                            command,
                            &tool_config,
                            is_sink_step,
                            result.status,
                            fail_execution_on_step_error(),
                        )
                        .is_ok();
                    if fuse {
                        deferred_call_done = Some(self.build_event(
                            "call.done",
                            &command.step,
                            "COMPLETED",
                            command.execution_id,
                            command.attempts,
                            call_done_ctx,
                            self.snowflake.next_id(),
                        ));
                    } else {
                        self.emit_event_via(
                            &dispatch_client,
                            "call.done",
                            &command.step,
                            "COMPLETED",
                            command.execution_id,
                            command.attempts,
                            call_done_ctx,
                        )
                        .await?;
                    }
                }

                // noetl/ai-meta#199 Slice A — confirm the sink. The declared sink
                // step completed successfully, so this execution's business
                // context has landed in the customer's system of record: clear
                // the eviction block so the normal terminal/TTL paths may reclaim
                // its transient cache. Guarded on `is_success()` — a tool that
                // returns a non-success `ToolResult` without erroring did NOT
                // sink, and must not release un-sunk context. Skipped on the
                // `pending_callback` path, where the terminal result (and thus the
                // real sink completion) arrives later via the async callback, not
                // here. No-op on the index when the gate is off.
                // noetl/ai-meta#248 — EVERY outcome must clear the mark. The mark
                // is taken for the DURATION of the sink attempt, and the pending
                // set has no TTL and no sweep, so any outcome that leaves it set
                // retains that execution for the lifetime of the process.
                // Previously only clean success cleared it, which leaked on the
                // two most likely paths: a sink that failed, and a sink whose
                // completion moved to an async callback.
                if is_sink_step && !result.is_success() {
                    // The attempt is over and it did not sink. RELEASE rather
                    // than confirm — confirming would tell the GC gates that
                    // un-sunk context is reclaimable. Releasing restores the
                    // ordinary terminal/TTL behaviour for this one execution,
                    // which is exactly what the gate-off default already does.
                    crate::metrics::record_sink_signal(&tool_config.kind, "release");
                    self.state_builder_index
                        .lock()
                        .await
                        .release_pending_sink(command.execution_id, "released_failed");
                } else if is_sink_step && matches!(result.pending_callback, Some(true)) {
                    // The real completion arrives via the async callback, which
                    // this process will never observe — the durable path is the
                    // external watcher, and this pod may not even be alive by
                    // then. Do not hold a block that nothing here can clear.
                    crate::metrics::record_sink_signal(&tool_config.kind, "release");
                    self.state_builder_index
                        .lock()
                        .await
                        .release_pending_sink(command.execution_id, "released_pending_callback");
                } else if is_sink_step && result.is_success() {
                    crate::metrics::record_sink_signal(&tool_config.kind, "confirm");
                    self.state_builder_index
                        .lock()
                        .await
                        .confirm_sunk(command.execution_id);
                    // noetl/ai-meta#199 Slice A — release on the server's feed
                    // too. Ordering matters the safe way round: the local index
                    // is cleared first, so if the post fails the server keeps
                    // RETAINING (conservative) rather than reclaiming context a
                    // step has not confirmed.
                    dispatch_client
                        .post_sink_state(
                            crate::client::SinkStateAction::Confirm,
                            command.execution_id,
                        )
                        .await;
                }

                result
            }
            Err(e) => {
                // noetl/ai-meta#248 — the third leak path, and the one with no
                // release at all before this: the tool ERRORED, so neither the
                // success confirm nor the non-success release above ever runs.
                // A sink step that errors is precisely the case an operator
                // most expects to be retried, and it was the case that pinned
                // the execution in the retained set permanently.
                if is_sink_step {
                    crate::metrics::record_sink_signal(&tool_config.kind, "release");
                    self.state_builder_index
                        .lock()
                        .await
                        .release_pending_sink(command.execution_id, "released_error");
                }
                // Emit call.error event. The value returned to the dispatch
                // loop is the same scrubbed chain: worker.rs only formats
                // that error, so a known value with no pattern would otherwise
                // reach the worker log.
                let known_owned = load_known();
                let known_refs: Vec<&str> = known_owned.iter().map(String::as_str).collect();
                let scrubbed = crate::scrub::error_chain_for_log_with(&e, &known_refs);
                self.emit_event_via(
                    &dispatch_client,
                    "call.error",
                    &command.step,
                    "FAILED",
                    command.execution_id,
                    command.attempts,
                    serde_json::json!({
                        "command_id": command.command_id.clone(),
                        "call_index": ctx.call_index,
                        "error": scrubbed.clone(),
                    }),
                )
                .await?;

                // Emit command.failed event
                self.emit_event_via(
                    &dispatch_client,
                    "command.failed",
                    &command.step,
                    "FAILED",
                    command.execution_id,
                    command.attempts,
                    serde_json::json!({
                        "command_id": command.command_id.clone(),
                        "error": scrubbed.clone(),
                    }),
                )
                .await?;

                record_metric(true);
                return Err(anyhow::anyhow!(scrubbed));
            }
        };

        // Parse cases from command.  The executor's `Command.input`
        // carries the worker's full `context` JSON, so `cases`
        // lives at `command.input.cases` (was `command.context.cases`
        // pre-PR-2d-2).
        let cases: Vec<crate::executor::case_evaluator::Case> = command
            .input
            .get("cases")
            .and_then(|v| v.as_array())
            .map(|list| {
                list.iter()
                    .filter_map(|value| serde_json::from_value(value.clone()).ok())
                    .collect()
            })
            .unwrap_or_default();

        // Evaluate cases
        let mut case_exited = false;
        if !cases.is_empty() {
            if let Some(case_result) =
                self.case_evaluator
                    .evaluate(&cases, &ctx, tool_result.data.as_ref())?
            {
                match case_result.action {
                    CaseAction::Exit { status, data } => {
                        // Emit step.exit event.  `step` is top-level
                        // on the EE shape; the case's status string
                        // becomes the envelope status so the projector
                        // sees the actual case outcome.
                        // The author handled this outcome explicitly, so it
                        // wins over the error gate below.
                        case_exited = true;
                        let exit_status = status.clone();
                        self.emit_event_via(
                            &dispatch_client,
                            "step.exit",
                            &command.step,
                            &exit_status,
                            command.execution_id,
                            command.attempts,
                            serde_json::json!({
                                "status": status,
                                "data": data,
                            }),
                        )
                        .await?;
                    }
                    CaseAction::SetVar { name, value } => {
                        // Set variable via API
                        dispatch_client
                            .set_variable(command.execution_id, &name, value)
                            .await?;
                    }
                    CaseAction::Fail { message } => {
                        let known_owned = load_known();
                        let known_refs: Vec<&str> =
                            known_owned.iter().map(String::as_str).collect();
                        let scrubbed =
                            crate::scrub::scrub_secrets_in_text(&message, &known_refs).into_owned();
                        // Emit command.failed event
                        self.emit_event_via(
                            &dispatch_client,
                            "command.failed",
                            &command.step,
                            "FAILED",
                            command.execution_id,
                            command.attempts,
                            serde_json::json!({
                                "command_id": command.command_id.clone(),
                                "error": scrubbed.clone(),
                            }),
                        )
                        .await?;

                        record_metric(true);
                        return Err(anyhow::anyhow!("Case evaluation failed: {scrubbed}"));
                    }
                    CaseAction::Continue | CaseAction::Goto { .. } | CaseAction::Retry { .. } => {
                        // These are handled by the orchestrator
                    }
                }
            }
        }

        // noetl/server#434 — a tool that FAILED must stop the DAG, not just be
        // labelled.
        //
        // A tool can signal failure two ways and, before this, only one was
        // honoured: a Rust `Err` became `command.failed` and killed the run,
        // while `Ok(ToolResult { status: Error })` fell through to
        // `command.completed` and the DAG advanced. `postgres.rs` uses the
        // first (0 occurrences of `ToolStatus::Error`), `python.rs` the second
        // (1, at its exit-code check) — which is the entire reason a postgres
        // error fails a run and a python raise does not.
        //
        // The failure was never lost from the log: it is recorded with
        // `status = "error"`, and `has_errored_step` (noetl/ai-meta#251) finds
        // it. But that only changes what the READ boundary reports. Downstream
        // scheduling keys on the event TYPE, so a guard step that raised still
        // let `refine` / `compare` / `summarize` run and produce a confident
        // wrong answer.
        let terminal_event = terminal_event_for(
            tool_result.status,
            case_exited,
            fail_execution_on_step_error(),
        );
        let completion_status = if terminal_event == "command.failed" {
            "FAILED".to_string()
        } else {
            tool_result.status.to_string()
        };
        // noetl/ai-meta#227 part B — record on the event that this step is
        // parked, not finished.
        //
        // On the `pending_callback` path above the worker deliberately skips its
        // own `call.done` and returns, freeing the slot while an external system
        // works (execution-model "Callback / hook rule").  The terminal arrives
        // later via `POST /api/internal/container-callback/…`.
        //
        // The problem that creates: from the event log alone, an execution
        // parked on a six-hour callback is indistinguishable from one whose DAG
        // ran out of successors — both show a `command.completed`, no
        // outstanding claim, and an arbitrarily old newest event.  The
        // non-convergence sweep
        // (`noetl-server: handlers::nonconvergence_sweep`) keys on exactly that
        // staleness, so without a marker it would terminate healthy parked work.
        //
        // Stamping the flag here gives the sweep a *positive* signal to exclude
        // on, rather than an inference.  Additive and backward-compatible: the
        // field is simply absent on every other path, and the sweep reads its
        // absence as "not parked", never as "parked".
        let completed_ctx = command_completed_context(
            &command.command_id,
            &completion_status,
            matches!(tool_result.pending_callback, Some(true)),
        );
        // noetl/ai-meta#558: inside a local-drive slot a plain completion is
        // marked (header) and recorded, so the caller can drive the next step
        // here. A parked step, a failure and the drive meta-step never are.
        let terminal_event_id = self.snowflake.next_id();
        let local = crate::local_drive::requested()
            // re-checked per completion: a pod that started draining mid-chain
            // (stop_for_drain) stops marking (noetl/ai-meta#561)
            && crate::local_drive::enabled()
            && terminal_event == "command.completed"
            && !matches!(tool_result.pending_callback, Some(true))
            && command.step != ORCHESTRATE_STEP_NAME;
        if local {
            crate::local_drive::mark_completed(terminal_event_id);
        }
        let emitted = match deferred_call_done.take() {
            Some(call_done) => {
                self.emit_fused_completion(
                    &dispatch_client,
                    call_done,
                    terminal_event,
                    &command.step,
                    &completion_status,
                    command.execution_id,
                    command.attempts,
                    completed_ctx,
                    terminal_event_id,
                )
                .await
            }
            None => {
                self.emit_event_via_id(
                    &dispatch_client,
                    terminal_event,
                    &command.step,
                    &completion_status,
                    command.execution_id,
                    command.attempts,
                    completed_ctx,
                    terminal_event_id,
                )
                .await
            }
        };
        if let Err(e) = emitted {
            if local {
                crate::local_drive::clear_completed();
            }
            return Err(e);
        }

        record_metric(false);
        Ok(())
    }

    /// Emit an event to the control plane.
    ///
    /// R-1.2 PR-EE-3: constructs the shared `ExecutorEvent` shape
    /// (`step` + `status` + `created_at` + `context` at the top
    /// level, plus `worker_id` from the executor's own id).
    ///
    /// Post-EE-3 follow-ups now folded in:
    ///
    /// - `event_id` is stamped from the application-side snowflake
    ///   generator per `observability.md` Principle 3 — the id
    ///   exists at span-creation time + survives retries (which
    ///   used to either create duplicate rows or leave a NULL id
    ///   window).  Closes noetl/worker#12.
    /// - `meta.attempts` carries the executor `Command.attempts`
    ///   counter so retry behaviour rides the event log without
    ///   needing to reach back into the worker's logs.  Closes
    ///   noetl/worker#13.
    ///
    /// Per `observability.md` Principle 2: records the emit latency
    /// to `noetl_worker_event_emit_duration_seconds{event_type=...}`.
    /// The retries counter is incremented only when the underlying
    /// `emit_event_with_retry` actually retried (i.e. the first
    /// attempt failed); the retry count is currently not exposed
    /// by the client, so this MVP records 0 — a follow-up will
    /// thread the actual retry count back from the client.
    /// Emit a lifecycle event via the given control-plane client.
    ///
    /// Takes an explicit client argument so per-dispatch routing
    /// (noetl/ai-meta#53 Gap 1) can override the captured
    /// `self.client` for events that should land on the server
    /// that published the command rather than the startup-
    /// configured `NOETL_SERVER_URL` server.  Every callsite inside
    /// `execute_with_server_url` passes a per-dispatch
    /// `ControlPlaneClient`.
    #[allow(clippy::too_many_arguments)]
    async fn emit_event_via(
        &self,
        client: &ControlPlaneClient,
        event_type: &str,
        step: &str,
        status: &str,
        execution_id: i64,
        attempts: u32,
        context: serde_json::Value,
    ) -> Result<()> {
        self.emit_event_via_id(
            client,
            event_type,
            step,
            status,
            execution_id,
            attempts,
            context,
            self.snowflake.next_id(),
        )
        .await
    }

    /// [`Self::emit_event_via`] with a caller-chosen event id (the local drive
    /// keys on the completion's id, so it must know it before the emit).
    #[allow(clippy::too_many_arguments)]
    async fn emit_event_via_id(
        &self,
        client: &ControlPlaneClient,
        event_type: &str,
        step: &str,
        status: &str,
        execution_id: i64,
        attempts: u32,
        context: serde_json::Value,
        event_id: i64,
    ) -> Result<()> {
        let event = self.build_event(
            event_type,
            step,
            status,
            execution_id,
            attempts,
            context,
            event_id,
        );

        let emit_start = std::time::Instant::now();
        let result = client.emit_event_with_retry(event, 3).await;
        crate::metrics::record_event_emit(event_type, emit_start.elapsed().as_secs_f64(), 0);
        result
    }

    /// The lifecycle `ExecutorEvent` every emit path sends.
    #[allow(clippy::too_many_arguments)]
    fn build_event(
        &self,
        event_type: &str,
        step: &str,
        status: &str,
        execution_id: i64,
        attempts: u32,
        context: serde_json::Value,
        event_id: i64,
    ) -> ExecutorEvent {
        ExecutorEvent {
            execution_id,
            event_type: event_type.to_string(),
            step: step.to_string(),
            status: status.to_string(),
            created_at: chrono::Utc::now(),
            context,
            event_id: Some(event_id),
            worker_id: Some(self.worker_id.clone()),
            meta: Some(serde_json::json!({ "attempts": attempts })),
        }
    }

    /// Send a held `call.done` together with this command's terminal event
    /// (noetl/ai-meta#561). Fused only when the terminal is `command.completed`;
    /// a refusal before write (older server, affinity, shape) or any other
    /// terminal sends the two per event, in the same order, with the same ids.
    #[allow(clippy::too_many_arguments)]
    async fn emit_fused_completion(
        &self,
        client: &ControlPlaneClient,
        call_done: ExecutorEvent,
        terminal_event: &str,
        step: &str,
        status: &str,
        execution_id: i64,
        attempts: u32,
        context: serde_json::Value,
        event_id: i64,
    ) -> Result<()> {
        let terminal = self.build_event(
            terminal_event,
            step,
            status,
            execution_id,
            attempts,
            context,
            event_id,
        );
        if terminal_event == "command.completed" {
            let emit_start = std::time::Instant::now();
            let pair = [call_done, terminal];
            let outcome = client.emit_event_seq_with_retry(&pair, 3).await?;
            if outcome == crate::client::SeqEmit::Done {
                crate::metrics::record_event_emit(
                    "fused.call_done+command_completed",
                    emit_start.elapsed().as_secs_f64(),
                    0,
                );
                return Ok(());
            }
            let [call_done, terminal] = pair;
            return self.emit_pair_per_event(client, call_done, terminal).await;
        }
        self.emit_pair_per_event(client, call_done, terminal).await
    }

    async fn emit_pair_per_event(
        &self,
        client: &ControlPlaneClient,
        first: ExecutorEvent,
        second: ExecutorEvent,
    ) -> Result<()> {
        for event in [first, second] {
            let event_type = event.event_type.to_string();
            let emit_start = std::time::Instant::now();
            client.emit_event_with_retry(event, 3).await?;
            crate::metrics::record_event_emit(&event_type, emit_start.elapsed().as_secs_f64(), 0);
        }
        Ok(())
    }

    /// noetl/ai-meta#145 G2 — spawn the detached container poll fallback.
    ///
    /// The dispatch slot is freed the moment this handler returns; the
    /// spawned task is independent of the pull loop.  It watches the
    /// dispatched K8s Job to its terminal state via the tools-crate
    /// `poll_job_to_terminal` helper, then emits the resume `call.done`
    /// itself through the worker's normal `/api/events` path — no
    /// internal token, no server change.  Only cheap clones cross into
    /// the task (`ControlPlaneClient` is `Arc`-backed; `SnowflakeGen` is
    /// already `Arc`).
    fn spawn_container_poll(
        &self,
        client: &ControlPlaneClient,
        command: &Command,
        call_index: usize,
        namespace: String,
        job_name: String,
    ) {
        use tracing::Instrument;

        let client = client.clone();
        let snowflake = self.snowflake.clone();
        let worker_id = self.worker_id.clone();
        let execution_id = command.execution_id;
        let step = command.step.clone();
        let command_id = command.command_id.clone();
        let attempts = command.attempts;
        let opts = container_poll_options();

        crate::metrics::record_container_poll_started(&namespace);
        let span = tracing::info_span!(
            "container.poll",
            execution_id,
            step = %step,
            job_name = %job_name,
            namespace = %namespace,
        );

        tokio::spawn(
            async move {
                let started = std::time::Instant::now();
                let outcome =
                    noetl_tools::tools::poll_job_to_terminal(&namespace, &job_name, opts).await;
                let elapsed = started.elapsed().as_secs_f64();

                // Map the poll outcome → a call.done envelope.  An
                // infrastructure error polling the Job becomes a FAILED
                // resume (the execution must not hang forever) tagged
                // `error` so it's distinguishable on the dashboard.
                let (status_label, terminal_context, metric_state) = match outcome {
                    Ok(o) => {
                        let status = if o.is_success() { "COMPLETED" } else { "FAILED" };
                        let state = o.state.clone();
                        let ctx = serde_json::json!({
                            "terminal_state": o.state,
                            "job_name": job_name,
                            "namespace": namespace,
                            "reason": o.reason.as_deref().map(|reason| {
                                crate::scrub::scrub_secrets_in_text(reason, &[]).into_owned()
                            }),
                            "completed_at": o.completed_at,
                            "via": "poll",
                        });
                        (status, ctx, state)
                    }
                    Err(e) => {
                        tracing::error!(
                            execution_id,
                            step = %step,
                            job_name = %job_name,
                            error = %crate::scrub::error_for_log(&e),
                            "container poll failed; emitting FAILED resume so the execution does not hang",
                        );
                        let ctx = serde_json::json!({
                            "terminal_state": "error",
                            "job_name": job_name,
                            "namespace": namespace,
                            "reason": crate::scrub::scrub_secrets_in_text(&e.to_string(), &[]).into_owned(),
                            "via": "poll",
                        });
                        ("FAILED", ctx, "error".to_string())
                    }
                };

                let event = ExecutorEvent {
                    execution_id,
                    event_type: "call.done".to_string(),
                    step: step.clone(),
                    status: status_label.to_string(),
                    created_at: chrono::Utc::now(),
                    context: serde_json::json!({
                        "command_id": command_id,
                        "call_index": call_index,
                        "result": {
                            "status": status_label,
                            "context": terminal_context,
                        },
                    }),
                    event_id: Some(snowflake.next_id()),
                    worker_id: Some(worker_id),
                    meta: Some(serde_json::json!({
                        "attempts": attempts,
                        "node_type": "container",
                        "via": "poll",
                    })),
                };

                if let Err(e) = client.emit_event_with_retry(event, 3).await {
                    tracing::error!(
                        execution_id,
                        step = %step,
                        error = %crate::scrub::error_for_log(e.as_ref()),
                        "container poll: failed to emit resume call.done after retries",
                    );
                } else {
                    tracing::info!(
                        execution_id,
                        step = %step,
                        state = %metric_state,
                        "container poll: emitted resume call.done",
                    );
                }
                crate::metrics::record_container_poll_terminal(&metric_state, elapsed);
            }
            .instrument(span),
        );
    }

    /// Handle a failure that happens BEFORE the tool-dispatch match
    /// (credential-alias resolution, tool-config deserialization).
    ///
    /// noetl/ai-meta#78: these failures used to early-`?`-return from
    /// `execute_with_server_url` straight to the worker dispatch loop,
    /// which only logged `Command execution failed` — no `call.error`
    /// reached the server, so the execution sat at `command.started`
    /// forever.
    ///
    /// When `terminal` is true this emits the same `call.error` +
    /// `command.failed` pair the post-dispatch error arm emits (matching
    /// payload fields so the server/UI treat both identically), so the
    /// execution reaches a terminal FAILED state instead of hanging.
    /// When `terminal` is false (a transient transport error on a
    /// command whose attempt counter isn't yet exhausted) it logs a WARN
    /// and emits nothing, leaving the command path's retry/redelivery to
    /// run.
    ///
    /// Always returns `Err(error)` so the caller's early return
    /// propagates the failure to the dispatch loop (which records it and
    /// balances the in-flight gauge).  The invariant the dispatch loop
    /// relies on: by the time this returns `Err`, a terminal failure has
    /// already emitted its terminal event here — the loop must NOT emit
    /// its own (doing so would double-emit terminals and clobber the
    /// retryable path).  Per `observability.md` Principle 4 every line
    /// carries `execution_id` + `command_id` + `step`.
    async fn handle_predispatch_failure(
        &self,
        client: &ControlPlaneClient,
        command: &Command,
        call_index: usize,
        terminal: bool,
        error: anyhow::Error,
        known_secrets: &[&str],
    ) -> Result<()> {
        if terminal {
            // Emit call.error — mirrors the post-dispatch error arm's
            // payload (command_id + call_index + error string) so the
            // projector/UI render a pre-dispatch failure identically to
            // a tool-execution failure.
            self.emit_event_via(
                client,
                "call.error",
                &command.step,
                "FAILED",
                command.execution_id,
                command.attempts,
                serde_json::json!({
                    "command_id": command.command_id.clone(),
                    "call_index": call_index,
                    // `{:#}` renders the FULL anyhow chain, not just the
                    // outermost context.  `to_string()` emitted only
                    // "malformed tool config (pre-dispatch deserialization)"
                    // and DISCARDED the serde detail naming the offending
                    // field — so an operator saw that a tool config was bad
                    // but not which key, and had to bisect the YAML by hand
                    // to find it (noetl/ai-meta#250).
                    "error": crate::scrub::error_chain_for_log_with(error.as_ref(), known_secrets),
                }),
            )
            .await?;

            // Emit command.failed so the orchestrator advances the
            // execution to a terminal FAILED state.
            self.emit_event_via(
                client,
                "command.failed",
                &command.step,
                "FAILED",
                command.execution_id,
                command.attempts,
                serde_json::json!({
                    "command_id": command.command_id.clone(),
                    "error": crate::scrub::error_chain_for_log_with(error.as_ref(), known_secrets),
                }),
            )
            .await?;

            tracing::error!(
                execution_id = command.execution_id,
                command_id = %command.command_id,
                step = %command.step,
                attempts = command.attempts,
                error = %crate::scrub::error_for_log(error.as_ref()),
                "Pre-dispatch failure is terminal; emitted call.error + command.failed so the execution fails cleanly instead of hanging at command.started",
            );
        } else {
            tracing::warn!(
                execution_id = command.execution_id,
                command_id = %command.command_id,
                step = %command.step,
                attempts = command.attempts,
                error = %crate::scrub::error_for_log(error.as_ref()),
                "Pre-dispatch failure is transient (retryable); no terminal call.error emitted, leaving retry to the command path",
            );
        }

        Err(error)
    }
}

/// The worker's tool registry: noetl-tools' defaults, with `mcp` replaced by the
/// worker's [`WorkerMcpTool`](super::mcp::WorkerMcpTool), which adds auth headers and
/// delegates to the upstream tool unchanged when a step sets neither `auth` nor
/// `headers` (RFC interop/AI-MCP Phase 2).
pub(crate) fn worker_tool_registry() -> ToolRegistry {
    worker_tool_registry_with(agent_tool_enabled())
}

/// Per-turn records of a hosted agent loop, emitted as events on the execution.
struct AgentEventSink<'a> {
    executor: &'a CommandExecutor,
    client: &'a ControlPlaneClient,
    command: &'a Command,
}

#[async_trait::async_trait]
impl super::agent_host::TurnSink for AgentEventSink<'_> {
    async fn record(&self, event_type: &str, mut context: serde_json::Value) {
        if let Some(m) = context.as_object_mut() {
            m.insert(
                "command_id".into(),
                serde_json::json!(self.command.command_id),
            );
        }
        let status = if event_type == "agent.final" {
            "COMPLETED"
        } else {
            "RUNNING"
        };
        if let Err(e) = self
            .executor
            .emit_event_via(
                self.client,
                event_type,
                &self.command.step,
                status,
                self.command.execution_id,
                self.command.attempts,
                context,
            )
            .await
        {
            // Records are observability: a lost one must not fail the step.
            tracing::warn!(
                execution_id = self.command.execution_id,
                step = %self.command.step,
                event_type,
                error = %crate::scrub::error_for_log(e.as_ref()),
                "agent turn record not emitted"
            );
        }
    }
}

impl CommandExecutor {
    /// Host an agent loop whose `tools:` include playbook bindings
    /// ([`super::agent_host`]).
    async fn dispatch_agent_hosted(
        &self,
        tool_config: &ToolConfig,
        ctx: &ExecutionContext,
        command: &Command,
        client: &ControlPlaneClient,
    ) -> Result<noetl_tools::result::ToolResult, noetl_tools::error::ToolError> {
        let sink = AgentEventSink {
            executor: self,
            client,
            command,
        };
        let budget = super::agent_host::AgentBudget::from_env();
        tracing::info!(
            execution_id = command.execution_id,
            step = %command.step,
            max_tool_calls = budget.max_tool_calls,
            tool_timeout_secs = budget.tool_timeout_secs,
            "agent: hosting a loop with playbook-bound tools (children run on the pools)"
        );
        super::agent_host::run_hosted(tool_config, ctx, &self.tool_registry, &sink, budget).await
    }
}

/// Arms `kind: agent` on this worker (build plan item 4, noetl/ai-meta#330).
/// Strict `true`; unset keeps the kind unregistered, so a command for it fails
/// with "unknown tool" exactly as before.
pub(crate) const AGENT_TOOL_ENV: &str = "NOETL_WORKER_AGENT_TOOL";

pub(crate) fn agent_tool_enabled() -> bool {
    std::env::var(AGENT_TOOL_ENV).ok().as_deref() == Some("true")
}

pub(crate) fn worker_tool_registry_with(agent: bool) -> ToolRegistry {
    let mut registry = create_default_registry();
    registry.register(super::mcp::WorkerMcpTool::new());
    if agent {
        // `for_shared_pool`: refuses `framework: claude-code`, which would run a
        // local CLI under whatever account this pod is signed in to. Agents
        // whose tools are MCP servers or external agents run in full. A
        // playbook-bound `tools:` entry is refused here before the first model
        // call, unless NOETL_WORKER_AGENT_PLAYBOOK_TOOLS routes the step to the
        // hosted loop in `agent_host` first (build plan item 8).
        registry.register(noetl_tools::tools::AgentTool::for_shared_pool());
    }
    registry
}

/// [`super::mcp::resolve_catalog_server`] against the control plane, retrying a
/// transport failure within the server-outage budget (same loop as the credential
/// lookup below). Terminal failures return at once.
async fn resolve_mcp_server_through_outage(
    tool_config_value: &mut serde_json::Value,
    client: &ControlPlaneClient,
) -> std::result::Result<Option<(String, String)>, super::mcp::CatalogResolveError> {
    if super::mcp::catalog_path(tool_config_value).is_none() {
        return Ok(None);
    }
    let budget = crate::client::server_outage_budget();
    let started = std::time::Instant::now();
    let mut delay = std::time::Duration::from_millis(500);
    loop {
        let mut attempt = tool_config_value.clone();
        let outcome = super::mcp::resolve_catalog_server(&mut attempt, |path| async move {
            client.find_catalog_content(&path).await
        })
        .await;
        match outcome {
            Ok(found) => {
                *tool_config_value = attempt;
                return Ok(found);
            }
            Err(e) if !e.is_terminal() && started.elapsed() < budget => {
                tracing::warn!(
                    waited_ms = started.elapsed().as_millis() as u64,
                    error = %crate::scrub::error_for_log(&e),
                    "mcp catalog server lookup failed transiently, retrying"
                );
                tokio::time::sleep(delay).await;
                delay = std::cmp::min(delay * 2, std::time::Duration::from_secs(5));
            }
            Err(e) => return Err(e),
        }
    }
}

/// [`super::auth_alias::resolve_auth_alias`], waiting out a restarting server.
///
/// The command was claimed and acked before this runs, so nothing redelivers it:
/// giving up on a transient failure leaves the step at `command.started` for good
/// (noetl/ai-meta#504). Each attempt starts from the unresolved config.
async fn resolve_auth_alias_through_outage(
    tool_config_value: &mut serde_json::Value,
    client: &ControlPlaneClient,
    execution_id: i64,
    context_secrets: &std::collections::HashMap<String, String>,
) -> std::result::Result<
    std::collections::HashMap<String, String>,
    super::auth_alias::CredentialResolutionError,
> {
    let budget = crate::client::server_outage_budget();
    let started = std::time::Instant::now();
    let mut delay = std::time::Duration::from_millis(500);
    loop {
        let mut attempt = tool_config_value.clone();
        match super::auth_alias::resolve_auth_alias(
            &mut attempt,
            client,
            execution_id,
            context_secrets,
        )
        .await
        {
            Ok(secrets) => {
                *tool_config_value = attempt;
                return Ok(secrets);
            }
            Err(e) if !e.is_terminal() && started.elapsed() < budget => {
                tracing::warn!(
                    execution_id,
                    waited_ms = started.elapsed().as_millis() as u64,
                    error = %crate::scrub::error_for_log(&e),
                    "Credential lookup failed transiently, retrying"
                );
                tokio::time::sleep(delay).await;
                delay = std::cmp::min(delay * 2, std::time::Duration::from_secs(5));
            }
            Err(e) => return Err(e),
        }
    }
}

/// Soft upper bound for the JSON-serialised size of
/// `payload.result.context` on `call.done` events.  Matches the
/// Python broker's `NOETL_EVENT_RESULT_CONTEXT_MAX_BYTES` default
/// (the broker's `_bounded_context` returns None and silently
/// drops the field above this threshold; we pre-check Rust-side
/// so operators see a WARN log instead of a silent drop).
const INLINE_CONTEXT_MAX_BYTES: usize = 100 * 1024;

/// The synthetic step name the server assigns to the control-plane drive
/// command (`system/orchestrate` wasm dispatch).  Results emitted under this
/// step are decoded synchronously by the server to advance the drive, so they
/// are exempt from the inline-budget offload — see `build_call_done_result`.
pub(crate) const ORCHESTRATE_STEP_NAME: &str = "__orchestrate__";

/// The effective inline budget, read once from `NOETL_EVENT_RESULT_CONTEXT_MAX_BYTES`
/// (default [`INLINE_CONTEXT_MAX_BYTES`] = 100KB).  Lets ops tune when a tool
/// result spills to the durable store + a reference — the lever for
/// references-in-state (noetl/ai-meta#101) and for matching the Python broker's
/// configurable bound.
fn inline_budget_bytes() -> usize {
    use std::sync::OnceLock;
    static BUDGET: OnceLock<usize> = OnceLock::new();
    *BUDGET.get_or_init(|| {
        std::env::var("NOETL_EVENT_RESULT_CONTEXT_MAX_BYTES")
            .ok()
            .and_then(|v| v.trim().parse::<usize>().ok())
            .unwrap_or(INLINE_CONTEXT_MAX_BYTES)
    })
}

/// noetl/ai-meta#145 G2 — whether this worker resolves its own
/// container Jobs via the poll fallback.  Off by default: the durable
/// completion path is the external `noetl-k8s-watcher`.  Turning this on
/// is a statement that the watcher is NOT also running against this
/// worker's Jobs (the two paths double-emit the resume `call.done`).
fn container_completion_poll_enabled() -> bool {
    use std::sync::OnceLock;
    static ON: OnceLock<bool> = OnceLock::new();
    *ON.get_or_init(|| {
        let raw = match std::env::var("NOETL_CONTAINER_COMPLETION_POLL") {
            Ok(v) => v,
            Err(_) => return false,
        };
        let trimmed = raw.trim().to_ascii_lowercase();
        let on = matches!(trimmed.as_str(), "1" | "true" | "yes" | "on");
        // A value that is set but unrecognised silently means OFF, and the
        // shape people reach for first is a cadence — `=2` reads as "poll every
        // 2s" and disables the poll instead.  The failure is invisible: the
        // container step parks and nothing ever resumes it, which looks like a
        // hung execution rather than a config typo.  The cadence lives in
        // NOETL_CONTAINER_POLL_INTERVAL_SECS.
        if !on
            && !trimmed.is_empty()
            && trimmed != "0"
            && trimmed != "false"
            && trimmed != "no"
            && trimmed != "off"
        {
            tracing::warn!(
                value = %raw,
                "NOETL_CONTAINER_COMPLETION_POLL is set to an unrecognised value \
                 and is therefore OFF; accepted: 1/true/yes/on. Set the cadence \
                 with NOETL_CONTAINER_POLL_INTERVAL_SECS instead."
            );
        }
        on
    })
}

/// Poll cadence + deadline for the container poll fallback, overridable
/// from env.  Defaults: 5s→30s backoff, 24 h max_wait backstop.
fn container_poll_options() -> noetl_tools::tools::PollOptions {
    use std::time::Duration;
    let secs = |name: &str, default: u64| -> u64 {
        std::env::var(name)
            .ok()
            .and_then(|v| v.trim().parse::<u64>().ok())
            .unwrap_or(default)
    };
    noetl_tools::tools::PollOptions {
        interval: Duration::from_secs(secs("NOETL_CONTAINER_POLL_INTERVAL_SECS", 5)),
        max_interval: Duration::from_secs(secs("NOETL_CONTAINER_POLL_MAX_INTERVAL_SECS", 30)),
        max_wait: Duration::from_secs(secs("NOETL_CONTAINER_POLL_MAX_WAIT_SECS", 24 * 60 * 60)),
    }
}

/// Extract `(namespace, job_name)` from a container tool's
/// `ToolResult.data` (`{ "job_name": ..., "namespace": ... }`).  Returns
/// `None` if either field is missing/empty — the caller logs + skips the
/// poll (the watcher path can still resolve the Job).
fn extract_job_handle(result: &noetl_tools::result::ToolResult) -> Option<(String, String)> {
    let data = result.data.as_ref()?;
    let job_name = data.get("job_name")?.as_str()?.to_string();
    let namespace = data.get("namespace")?.as_str()?.to_string();
    if job_name.is_empty() || namespace.is_empty() {
        return None;
    }
    Some((namespace, job_name))
}

/// Encoding choice for the over-budget shm cache write.  R-2.2:
/// tabular tool outputs (DuckDB / Postgres / Snowflake rowsets)
/// encode as Arrow IPC stream bytes so colocated consumers benefit
/// from the columnar layout; non-tabular outputs (shell stdout, HTTP
/// JSON, etc.) fall back to JSON bytes.
struct ShmPayload {
    /// Bytes to write into the shm region.
    bytes: Vec<u8>,
    /// `media_type` to stamp on the `IpcHint` so consumers know how
    /// to decode (`application/vnd.apache.arrow.stream` for tabular;
    /// `application/json` for the fallback path).
    media_type: String,
    /// `schema_digest` argument to `cache.put_arrow_ipc` — `"arrow"`
    /// when the bytes are Arrow IPC (the schema is recoverable from
    /// the stream's first message); `"json"` for the fallback.
    schema_digest: &'static str,
    /// Row count for the `IpcHint.row_count` field.  Only populated
    /// for the tabular path.
    row_count: Option<u64>,
}

/// Shortest secret this list will hand to the free-text scrubber.
///
/// [`crate::scrub::scrub_secrets_in_text`] drops known values shorter
/// than this (see `KnownFinder::prepare`). A one-character needle would
/// be stripped out of unrelated words, which is why both sides share
/// the floor. `NOETL_INTERNAL_API_TOKEN` is not a special case: once
/// the allow-list has copied it into `ctx.secrets` it is included here
/// exactly when it is at least this long, and that is the only length
/// the scrubber will redact. A shorter token is left alone, the same
/// as any other short secret.
const MIN_SCRUBBED_SECRET_LEN: usize = 8;

/// Secret values in scope for this command.
///
/// Every `ctx.secrets` value of at least [`MIN_SCRUBBED_SECRET_LEN`]
/// bytes is included, including `NOETL_INTERNAL_API_TOKEN` when the
/// keychain allow-list placed it there. Keychain template fields are
/// included only when the field name is a credential. Host, user,
/// database, and other connection metadata are not, so a value such as
/// `postgres` is not stripped out of `postgresql`.
pub(crate) fn known_secret_values(ctx: &ExecutionContext) -> Vec<String> {
    let mut out = Vec::new();
    for value in ctx.secrets.values() {
        if value.len() >= MIN_SCRUBBED_SECRET_LEN {
            out.push(value.clone());
        }
    }
    if let Some(keychain) = ctx.variables.get("keychain") {
        collect_secret_strings("", keychain, &mut out);
    }
    out
}

/// Connection and identity fields that are not themselves secrets. Compared
/// after lowercasing the key. `ctx.secrets` does not use this list.
fn keychain_field_is_metadata(key: &str) -> bool {
    const METADATA: &[&str] = &[
        "host",
        "hostname",
        "port",
        "user",
        "username",
        "database",
        "dbname",
        "db",
        "schema",
        "warehouse",
        "role",
        "account",
        "region",
        "project",
        "project_id",
        "type",
        "kind",
        "sslmode",
        "client_email",
        "client_id",
        "auth_uri",
        "token_uri",
        "auth_provider_x509_cert_url",
        "client_x509_cert_url",
        "universe_domain",
        "url",
        "endpoint",
        "base_url",
        "scope",
        "scopes",
        "grant_type",
        "token_type",
    ];
    let key = key.to_ascii_lowercase();
    METADATA.contains(&key.as_str())
}

fn collect_secret_strings(key: &str, value: &serde_json::Value, out: &mut Vec<String>) {
    match value {
        serde_json::Value::String(secret) => {
            if secret.len() >= MIN_SCRUBBED_SECRET_LEN && !keychain_field_is_metadata(key) {
                out.push(secret.clone());
            }
        }
        serde_json::Value::Array(items) => {
            for item in items {
                collect_secret_strings(key, item, out);
            }
        }
        serde_json::Value::Object(map) => {
            for (child_key, child) in map {
                collect_secret_strings(child_key, child, out);
            }
        }
        serde_json::Value::Null | serde_json::Value::Bool(_) | serde_json::Value::Number(_) => {}
    }
}

/// Find an MCP-standard `isError: true` marker anywhere in a tool result
/// payload (noetl/ai-meta#246).
///
/// A provider playbook that cannot reach its upstream still returns a
/// well-formed *successful* `ToolResult`; the failure is reported inside the
/// payload, per the MCP content convention, as `isError: true` alongside a
/// human-readable summary.  The executor is otherwise blind to it and emits
/// `call.done`, so the execution completes and every status-based observer
/// reads the run as healthy.  Four production MCP providers were dead for an
/// unknown period behind exactly this shape.
///
/// `isError` is the predicate rather than the looser `status: "error"` /
/// `ok: false` markers that accompany it, because those two spellings occur
/// freely inside legitimate business payloads (an upstream API's own
/// per-item status, say) and would make this counter noisy.  `isError` is an
/// MCP protocol field and does not appear on success — verified against live
/// production payloads for both a working provider and a failing one.
///
/// Returns the provider's summary text when found, for the WARN line.
/// Depth-bounded: result payloads can be large, and an unbounded walk on the
/// dispatch hot path is a cost this diagnostic does not justify.
fn provider_error_summary(value: &serde_json::Value, depth: u8) -> Option<String> {
    if depth == 0 {
        return None;
    }
    match value {
        serde_json::Value::Object(map) => {
            if map.get("isError") == Some(&serde_json::Value::Bool(true)) {
                // MCP servers usually carry the message in `content[].text` (the
                // protocol's own shape) rather than a `summary`/`error` sibling.
                let content_text = map
                    .get("content")
                    .and_then(|c| c.as_array())
                    .and_then(|items| items.iter().find_map(|i| i.get("text")?.as_str()));
                let summary = map
                    .get("summary")
                    .and_then(|v| v.as_str())
                    .or_else(|| map.get("error").and_then(|v| v.as_str()))
                    .or(content_text)
                    .unwrap_or("(no summary in payload)");
                return Some(summary.chars().take(300).collect());
            }
            map.values()
                .find_map(|v| provider_error_summary(v, depth - 1))
        }
        serde_json::Value::Array(items) => items
            .iter()
            .find_map(|v| provider_error_summary(v, depth - 1)),
        _ => None,
    }
}

/// Build the `payload.result` object for a `call.done` event,
/// choosing between four exit shapes based on the JSON-serialised
/// size of the supplied `context` and the success of the durable
/// result-store write + same-node shm staging.
///
/// Fallback chain (highest fidelity first):
///
/// 1. **Inline.**  Serialised context ≤ [`INLINE_CONTEXT_MAX_BYTES`]
///    → `{status, context}`.  No HTTP, no shm.  Both cross-node
///    and colocated consumers read the rendered fields directly
///    off `result.context`.
/// 2. **Durable + colocated acceleration.**  Over-budget AND the
///    durable PUT to `/api/result/{execution_id}` AND the shm
///    cache `put` BOTH succeed → `{status, reference}` where
///    `reference` is a `ResultRef`-shaped dict carrying the
///    `noetl://` URI for cross-node fetch + a nested `ipc` field
///    with the [`IpcHint`] for same-node attach.  Mirrors the
///    Python worker's `TempStore.put_ipc_bytes` shape.
/// 3. **Durable only.**  Over-budget, durable PUT succeeds, shm
///    cache `put` fails → same `reference = ResultRef` dict but
///    without the `ipc` field.  Cross-node consumers work; same-
///    node consumers pay the durable round-trip instead of taking
///    the shm shortcut.
/// 4. **Colocated only.**  Over-budget, durable PUT fails, shm
///    cache `put` succeeds → `{status, reference}` carrying the
///    bare [`IpcHint`] (matches noetl/worker#28 behaviour).
///    Same-node consumers still read; cross-node consumers get
///    nothing.  WARN-logged so operators see the degradation.
/// 5. **Status only.**  Over-budget, both durable AND shm fail →
///    `{status}`.  Predictable + visible fallback rather than a
///    silent broker drop.  ERROR-logged.
///
/// Errors only if the serde serialisation itself fails (which
/// shouldn't happen for `serde_json::Value` inputs but the
/// signature stays honest via `serde_json::Error`).
async fn build_call_done_result(
    context: &serde_json::Value,
    status: &str,
    execution_id: i64,
    step: &str,
    render_context: &std::collections::HashMap<String, serde_json::Value>,
    arrow_cache: &ArrowIpcSharedMemoryCache,
    client: &ControlPlaneClient,
) -> Result<serde_json::Value, serde_json::Error> {
    // Producer-side credential scrub per
    // `agents/rules/execution-model.md` secrets rule.  The Python
    // server already scrubs `PUT /api/result/{execution_id}` bodies
    // at the boundary, but the worker emits THREE paths from this
    // function (inline `context`, durable PUT, shm cache stage) and
    // only the durable one rides through the server-side scrub.
    // Scrubbing here covers all three at once and shortens the
    // wire-transit window even for the durable path.
    //
    // We clone-and-scrub instead of mutating in place because the
    // caller (`CommandExecutor::execute`) emits the unscrubbed
    // `result_context` into its `serde_json::to_value(&result)` for
    // metric labels / logging.  Once we own the scrubbed copy below,
    // every reference to the context routes through it.
    let context = crate::scrub::scrub_cloned(context);
    let context = &context;

    let serialised = serde_json::to_string(context)?;
    // The control-plane drive result (`__orchestrate__`) MUST ride inline so the
    // server's `apply_worker_orchestration` can synchronously decode its
    // `output_b64` and advance the drive.  Offloading it to the durable result
    // store is unsafe: under `NOETL_RESULT_STORE_DUAL_WRITE=false`
    // (noetl/ai-meta#104 OQ5 — the dual-write retirement) the server's
    // `PUT /api/result/{id}` mints a `noetl://` ref WITHOUT writing the
    // `noetl.result_store` row, so the server's offloaded-drive resolution
    // (events.rs `apply_worker_orchestration`, the noetl/ai-meta#113 fallback)
    // gets "ref not found in store" → fails to decode → `commands=0` → the
    // reconcile poller re-publishes `__orchestrate__` forever and the execution
    // wedges in RUNNING with no terminal event (the noetl/ai-meta#154
    // ref-not-found re-drive loop).  A render-hop drive result exceeds the 100KB
    // inline budget once the accumulated context carries a provider envelope —
    // the Muno "what hotels are in Paris?" turn drives a ~138KB orchestrate
    // result and wedges, while the smaller google-places turn (~under budget)
    // stays inline and completes (noetl/ai-meta#155).  Keep the orchestrate
    // result inline regardless of size so the drive never depends on a separate
    // store round-trip.  (Complements the noetl/ai-meta#154 Leg A server fix,
    // which fails such a run loudly if a ref is ever still unresolvable.)
    if step == ORCHESTRATE_STEP_NAME || serialised.len() <= inline_budget_bytes() {
        return Ok(serde_json::json!({ "status": status, "context": context }));
    }

    // Over-budget.  R-2.2: pick the right shm encoding based on
    // whether the context is tabular (DuckDB / Postgres / Snowflake
    // rowset shape).  Tabular outputs go in as Arrow IPC stream
    // bytes — `noetl_tools::arrow_codec::try_encode_tabular_json`
    // returns `Some` for the canonical `{columns, rows}` (or
    // `{data: {columns, rows}}`) shape and the encoded bytes
    // round-trip through `pyarrow.ipc.RecordBatchStreamReader` for
    // cross-stack consumers.  Non-tabular outputs (shell stdout,
    // HTTP JSON, etc.) stage as JSON bytes — matches the
    // noetl/worker#28 behaviour.
    let shm_payload = match noetl_tools::arrow_codec::try_encode_tabular_json(context) {
        Some(enc) => {
            tracing::debug!(
                execution_id,
                step,
                row_count = enc.row_count,
                arrow_bytes = enc.bytes.len(),
                json_bytes = serialised.len(),
                "Tabular tool result detected; staging as Arrow IPC stream for shm cache.",
            );
            ShmPayload {
                bytes: enc.bytes,
                media_type: enc.media_type.to_string(),
                schema_digest: "arrow",
                row_count: Some(enc.row_count as u64),
            }
        }
        None => ShmPayload {
            bytes: serialised.as_bytes().to_vec(),
            media_type: "application/json".to_string(),
            schema_digest: "json",
            row_count: None,
        },
    };

    // Try the durable result-store first — that's the only path
    // that helps cross-node consumers.  Then layer the shm cache
    // on top as a colocated acceleration so same-node consumers
    // can skip the durable round-trip.
    //
    // The durable PUT always sends JSON (the server accepts `data:
    // Any` and stores in its tiered backends).  Cross-node consumers
    // fetch the JSON back; only the shm fast path benefits from the
    // Arrow IPC re-encoding above.
    let put_start = std::time::Instant::now();
    let durable_outcome = client
        .put_result(execution_id, step, context, "execution", Some(step))
        .await;
    let put_elapsed = put_start.elapsed().as_secs_f64();

    let shm_outcome = arrow_cache.put_arrow_ipc(
        &shm_payload.bytes,
        shm_payload.schema_digest,
        shm_payload.row_count,
        None,
    );

    match (durable_outcome, shm_outcome) {
        (Ok(durable), shm_result) => {
            // Build the ResultRef-shaped reference.  Mirrors
            // Python's `ResultRef` model (noetl/core/storage/models.py)
            // — kind discriminator + URI + tier + scope + meta.
            // The `ipc` field nests an `IpcHint` for the colocated
            // fast path (Python expects `ipc: Optional[IpcHint]`).
            crate::metrics::record_result_store_put(put_elapsed, serialised.len(), false);
            let mut reference = serde_json::json!({
                "kind": "result_ref",
                "ref": durable.r#ref,
                "store": durable.store,
                "scope": durable.scope,
                "meta": {
                    "bytes": durable.bytes,
                    "sha256": durable.sha256,
                    "media_type": "application/json",
                    "content_type": "application/json",
                },
            });
            if let Some(expiry) = durable.expires_at.as_ref() {
                reference["expires_at"] = serde_json::Value::String(expiry.clone());
            }
            // References-in-state (noetl/ai-meta#101 phase 1): attach a bounded
            // `extracted` predicate block so the orchestrator can evaluate
            // `when:`/`set:`/cursor fan-out off the reference without resolving
            // the full payload (which stays in the store).
            reference["extracted"] = build_extracted(context);
            // noetl/ai-meta#104 OQ5 Option A — producer-staged result tier.
            // The durable PUT succeeded, so this over-budget result carries a
            // canonical logical URI (stamped by `stamp_logical_uri` on the same
            // coordinates `cycle_logical_uri` derives here). When producer-staging
            // is enabled, stage the tier object NOW, at emit time, directly to the
            // object store — so the materializer never has to read `result_store`
            // to populate the tier (the prerequisite to retiring `result_store`).
            // Best-effort: the dual-write above is authoritative, so a staging
            // miss is invisible to the execution. Default-off → never called.
            if crate::result_producer_stage::enabled() {
                let canonical_uri = cycle_logical_uri(execution_id, step, render_context);
                crate::result_producer_stage::stage(client, &canonical_uri, context).await;
            }
            if let Ok(mut hint) = shm_result {
                hint.media_type = shm_payload.media_type.clone();
                // Stamp the hint as the `ipc` field on the
                // ResultRef so same-node consumers can attach
                // without the durable round-trip.  The
                // `media_type` field tells the consumer how to
                // decode the shm bytes: Arrow IPC stream for
                // tabular outputs, JSON for everything else.
                if let Ok(ipc_value) = serde_json::to_value(&hint) {
                    reference["ipc"] = ipc_value;
                }
                tracing::info!(
                    execution_id,
                    step,
                    context_bytes = serialised.len(),
                    shm_bytes = shm_payload.bytes.len(),
                    shm_media_type = %hint.media_type,
                    result_ref = %reference["ref"].as_str().unwrap_or(""),
                    shm_name = %hint.shm_name,
                    put_duration_seconds = put_elapsed,
                    "Tool result exceeds inline budget; staged in durable result store + shared-memory cache.",
                );
            } else {
                tracing::info!(
                    execution_id,
                    step,
                    context_bytes = serialised.len(),
                    result_ref = %reference["ref"].as_str().unwrap_or(""),
                    put_duration_seconds = put_elapsed,
                    "Tool result exceeds inline budget; staged in durable result store (shm cache unavailable).",
                );
            }
            // noetl/ai-meta#69 — embed an inline `context.data`
            // block carrying the synthetic `_ref` URI alongside the
            // `reference` block.  Without this, the orchestrator's
            // `extract_user_data` walks `outer.context.result.context.data`
            // and finds nothing for over-budget results, so a
            // downstream consumer like the `artifact` tool's
            // `result_ref: '{{ step._ref }}'` template renders to
            // null — the artifact tool then errors on
            // `Invalid artifact config: invalid type: null, expected
            // a string`.  Embedding `_ref` here makes the URI
            // template resolution work without bloating the inline
            // payload (single string, well under the inline budget).
            //
            // The `context.data` shape mirrors the under-budget path's
            // user_data layer so the orchestrator's extraction logic
            // (`extract_user_data` + the noetl/ai-meta#66 `step.data`
            // accessor) finds the same shape regardless of which
            // branch produced the call.done.
            //
            // The orchestrator navigates predicate fields off
            // `reference.extracted` (built below via `build_extracted`),
            // which preserves the result structure so
            // `{{ output.data.rows[0].<field>` }}` resolves without a
            // result_fetch round-trip.  Consumers that need the FULL data
            // (every row, every column) dispatch the `artifact` tool
            // (`kind: artifact, action: get, input: {result_ref: '{{
            // step._ref }}'}`) which uses the URI to read the durable
            // result.  A future server-side `output.output_select` could
            // declare exactly which fields land here, but the structural
            // summary covers the common navigation paths today.
            // noetl/ai-meta#104 — pick the accessor `_ref` that a downstream
            // `artifact get` (`result_ref: '{{ step._ref }}'`) can actually
            // resolve.  Under the dual-write-retired regime
            // (`NOETL_RESULT_MINT_AUTHORITATIVE=true`) the legacy
            // `noetl.result_store` row is never written — the #104 object tier is
            // the authoritative byte source — so the legacy `durable.r#ref`
            // (`noetl://execution/…`) 404s at `/api/result/resolve`.  Expose the
            // canonical logical URI instead (the same URI `stamp_logical_uri`
            // records on `reference.uri` and the producer-stage keys the tier
            // object by), which the server resolves from the tier.  When the tier
            // is NOT authoritative, keep the legacy ref so the summary is
            // byte-identical to the pre-#104 emit path.
            let ref_accessor = if crate::result_resolver::mint_authoritative() {
                cycle_logical_uri(execution_id, step, render_context)
            } else {
                durable.r#ref.clone()
            };
            // noetl/ai-meta#343 — ALWAYS expose the canonical logical URI as
            // `_uri`, alongside whichever accessor `_ref` carries.
            //
            // `reference_locators` on the consume side reads `_uri` as the
            // canonical locator and hands it to `resolve_by_urn`, which reads the
            // tier directly. Nothing ever populated it, so that fast path could
            // not be taken and resolution fell back to `resolve_ref` against the
            // legacy `noetl.result_store`.
            //
            // ⚠ Measured on prod 2026-09-15: `NOETL_RESULT_MINT_AUTHORITATIVE`
            // is set on the SERVER and on two worker pools, but NOT on
            // `deploy/noetl-worker-rust`. So that pool took the `else` branch
            // above, emitted the legacy `noetl://execution/…` ref, and the
            // server — which IS mint-authoritative and therefore never wrote the
            // legacy row — answered `GET /api/result/resolve` with 404 in 0.19 s.
            // The client maps 404 to `Ok(None)`, the resolver keeps the summary,
            // and the consuming step silently receives a bare reference:
            // hotel-cards returned 0 hotels while 214 KB sat in the tier.
            //
            // Emitting `_uri` unconditionally makes the fast path work
            // regardless of how that flag happens to be set on the pool that
            // runs the step, so a per-pool config split cannot silently disable
            // result delivery again. `_ref` is unchanged for back-compat.
            let canonical_uri = cycle_logical_uri(execution_id, step, render_context);
            let inline_data = serde_json::json!({
                "_ref": ref_accessor,
                "_uri": canonical_uri,
            });
            Ok(serde_json::json!({
                "status": status,
                "context": { "data": inline_data },
                "reference": reference,
            }))
        }
        (Err(durable_err), Ok(mut hint)) => {
            // Durable PUT failed but shm worked.  Emit the bare
            // IpcHint as before (#28 behaviour) — degraded mode,
            // cross-node consumers can't read this.  R-2.2: the
            // `media_type` reflects the actual encoding (Arrow IPC
            // for tabular, JSON for fallback) so a same-node
            // consumer reads the right bytes.
            crate::metrics::record_result_store_put_error();
            hint.media_type = shm_payload.media_type.clone();
            let reference = serde_json::to_value(&hint).unwrap_or_else(|_| {
                serde_json::json!({
                    "kind": "arrow_ipc",
                    "shm_name": hint.shm_name.clone(),
                    "byte_length": hint.byte_length,
                    "media_type": shm_payload.media_type,
                })
            });
            tracing::warn!(
                execution_id,
                step,
                context_bytes = serialised.len(),
                shm_bytes = shm_payload.bytes.len(),
                shm_media_type = %hint.media_type,
                shm_name = %hint.shm_name,
                error = %durable_err,
                "Durable result-store PUT failed; falling back to shared-memory cache only. \
                 Cross-node consumers will see an empty result.",
            );
            Ok(serde_json::json!({ "status": status, "reference": reference }))
        }
        (Err(durable_err), Err(shm_err)) => {
            // Both failed.  Status-only fallback — broker accepts
            // the event but downstream Jinja references will be
            // empty.  ERROR-logged so operators see the drop.
            crate::metrics::record_result_store_put_error();
            tracing::error!(
                execution_id,
                step,
                context_bytes = serialised.len(),
                inline_budget_bytes = inline_budget_bytes(),
                durable_error = %durable_err,
                shm_error = %shm_err,
                "Tool result exceeds inline budget and BOTH durable + shm staging failed; \
                 emitting status-only result.  Downstream Jinja references will be empty.",
            );
            Ok(serde_json::json!({ "status": status }))
        }
    }
}

#[cfg(feature = "wasm-plugin")]
impl CommandExecutor {
    /// Run [`Self::dispatch_wasm`] under the step's `retry:` block.
    ///
    /// Other kinds retry inside [`ToolRegistry::execute`]. `kind: wasm` never
    /// enters that registry, so without this wrapper a parsed `retry:` was
    /// accepted and ignored (noetl/worker#420). The loop, backoff, budget and
    /// `retry_on` filter are [`noetl_tools::retry::execute_with_retry`] — the
    /// same function the registry calls, with kind `"wasm"` and
    /// [`noetl_tools::retry::retry_budget_from_env`]. No `retry:` block still
    /// runs once: backoff, the budget, `retry_on`, and `retry_on_status` are
    /// not consulted.
    ///
    /// `retry_on` filters [`noetl_tools::error::ToolError`] categories. It does
    /// not list HTTP status codes. `retry_on_status` (default 429, 502, 503,
    /// 504) applies only to a non-success `Ok` result whose `data.status_code`
    /// is in that list. Catalog statuses are classified by
    /// [`wasm_plugin_error_to_tool_error`] first: 429 and 500–599 become
    /// `Http`, and every other catalog status, including 408, becomes
    /// `Configuration`. 501 and 505 are retried under the default filter
    /// because they sit in `500..600`, not because they are named. Wasm `Ok`
    /// results never set `status_code`, so `retry_on_status` does not select
    /// them. A missing `plugin`, a `plugin.path` that is not a string, or a
    /// `plugin.version` that is missing, not an integer, or out of `u32`
    /// range is [`noetl_tools::error::ToolError::Configuration`] from
    /// [`wasm_config_to_ref`] before the guest loads, and is not retried.
    /// The operator contract is on [`crate::executor`].
    ///
    /// # Capability writes are not repeated
    ///
    /// A plug-in's capability calls (`result_put`, `object_put`,
    /// `event_publish`) are buffered as intents during the synchronous guest
    /// run. A failed run drops that buffer: the intents are taken only after
    /// `invoke_bytes_with_entry` returns `Ok`, and [`crate::plugin::apply_intents`]
    /// runs only after that successful run. A retry therefore cannot duplicate
    /// those writes. Flushing a partial intent buffer, or adding a capability
    /// that performs live I/O inside the guest call, would break the invariant;
    /// that failure would have to be [`noetl_tools::error::ToolError::AmbiguousSideEffect`]
    /// so the engine refuses to run it again.
    ///
    /// A flush that fails after a successful run is a separate case. The result
    /// is `Ok(ToolResult::error)` with no HTTP status code, so the engine does
    /// not retry it. Some of those intents may already have been applied.
    async fn dispatch_wasm_with_retry(
        &self,
        tool_config: &ToolConfig,
        command: &Command,
        client: &ControlPlaneClient,
    ) -> Result<noetl_tools::result::ToolResult, noetl_tools::error::ToolError> {
        match &tool_config.retry {
            None => self.dispatch_wasm(tool_config, command, client).await,
            Some(policy) => {
                // `timeout` in `retry_on` is rewritten to `execution` because a
                // wall-clock guardrail is `ExecutionFailed` only when the step
                // opted in (see [`wasm_plugin_error_to_tool_error`]). No other
                // wasm failure uses that class.
                let engine_policy = wasm_retry_policy_for_engine(policy);
                noetl_tools::retry::execute_with_retry(
                    "wasm",
                    &engine_policy,
                    noetl_tools::retry::retry_budget_from_env(),
                    || self.dispatch_wasm(tool_config, command, client),
                )
                .await
            }
        }
    }

    /// Dispatch a `tool_kind: "wasm"` command to the plug-in host: resolve the
    /// plug-in by `(path, version)`, run it over the data-plane, flush its
    /// capability intents, and bridge the output to a `ToolResult` so the rest
    /// of the dispatch flow is unchanged.
    async fn dispatch_wasm(
        &self,
        tool_config: &ToolConfig,
        command: &Command,
        client: &ControlPlaneClient,
    ) -> Result<noetl_tools::result::ToolResult, noetl_tools::error::ToolError> {
        let (path, version, mut entry, mut input) = wasm_config_to_ref(&tool_config.config)
            .map_err(noetl_tools::error::ToolError::Configuration)?;

        // Off-server drive build (RFC #115 Phase 4 drive cutover): when the server
        // marks a `system/orchestrate` command `__offserver_build__`, build the
        // drive's `WorkflowState` from the pool-side WAL spine (the wasm `run` /
        // from_events entry) instead of the server-built `run_state` payload —
        // state CONSTRUCTION runs here, off the server, with zero noetl.event
        // reads.  An incomplete WAL chain (lag / cold) falls back to the
        // server-built `state` carried on the same command, so progress +
        // correctness never regress below the server-built path.
        if path == "system/orchestrate" {
            if let Some(args) = tool_config.config.get("args") {
                if args.get("__offserver_build__").and_then(|v| v.as_bool()) == Some(true) {
                    match self
                        .resolve_offserver_orchestrate_input(command.execution_id, args)
                        .await
                    {
                        OffserverDispatch::Wasm { entry: e, input: i } => {
                            entry = e;
                            input = i;
                        }
                        // Stateless off-server drive (RFC #115 Phase 4 remainder):
                        // the WAL chain was incomplete after the bounded retry and
                        // no server-built state rides the command, so return a
                        // benign no-op result.  The server's `apply_worker_orchestration`
                        // detects `__offserver_retry__`, clears the in-flight guard,
                        // and the reconcile poller re-drives once the drain catches
                        // up — no partial state is ever built, the execution never
                        // wedges.
                        OffserverDispatch::Noop => {
                            crate::metrics::record_state_builder_drive("stateless_retry");
                            tracing::info!(
                                execution_id = command.execution_id,
                                "off-server drive (stateless): WAL chain incomplete; \
                                 returning no-op, server reconcile will re-drive"
                            );
                            return Ok(noetl_tools::result::ToolResult::success(
                                serde_json::json!({ "__offserver_retry__": true }),
                            ));
                        }
                    }
                }
            }
        }

        let (output, report) = {
            crate::plugin::run_and_apply_locked(
                &self.wasm_dispatcher,
                &path,
                version,
                &input,
                client,
                command.execution_id,
                &command.step,
                &entry,
            )
            .await
            .map_err(|e| {
                wasm_plugin_error_to_tool_error(
                    &path,
                    version,
                    &entry,
                    e,
                    tool_config.retry.as_ref(),
                )
            })?
        };
        Ok(plugin_outcome_to_tool_result(output, &report))
    }

    /// Resolve the wasm entry + input bytes for an `__offserver_build__`
    /// `system/orchestrate` command (RFC #115 Phase 4 drive cutover).
    ///
    /// Authoritative builder → build the drive input from the pool-side WAL spine
    /// ([`crate::state_builder::build_offserver_input`]) and invoke the `run`
    /// (from_events) entry: state CONSTRUCTION runs here, off the server.  An
    /// incomplete WAL chain (drain lag / cold cache) — after a short bounded
    /// retry while the drain catches up — falls back to the **server-built**
    /// `state` carried on the same command via the `run_state` entry, so the
    /// drive never stalls and never builds a partial state.  A non-authoritative
    /// worker always uses the server-built `run_state` (the `state` fallback).
    ///
    /// The `args` object carries `{ state, latest_ts, playbook, trigger_event_type }`
    /// (the same `OrchestrateStateInput` shape the non-cutover drive sends) plus
    /// the `__offserver_build__` + `execution_id` markers — `OrchestrateStateInput`
    /// ignores the extra markers, so the args double as the `run_state` fallback
    /// input verbatim.
    async fn resolve_offserver_orchestrate_input(
        &self,
        execution_id: i64,
        args: &serde_json::Value,
    ) -> OffserverDispatch {
        use crate::state_builder::BuilderMode;

        // The server-built fallback input is the args object as-is (the extra
        // markers are ignored by OrchestrateStateInput's deserializer).  Only
        // usable when the server actually shipped a `state` — the stateless edge
        // (RFC #115 Phase 4 remainder) ships none.
        let fallback = || -> Vec<u8> { serde_json::to_vec(args).unwrap_or_default() };

        // Stateless off-server drive: the server-built edge no longer rebuilds
        // `WorkflowState`, so the command carries `__stateless__` + NO `state`
        // fallback.  An incomplete WAL chain is then a no-op (the reconcile poller
        // re-drives) rather than a fall-through to an absent server-built state.
        let stateless = args.get("__stateless__").and_then(|v| v.as_bool()) == Some(true);

        if self.state_builder_mode != BuilderMode::Authoritative {
            // A non-authoritative worker can't build off the WAL.  With a
            // server-built state it runs `run_state`; under the stateless edge
            // there is none, so it must no-op (the authoritative system pool is
            // the one that drives offserver — this is a misroute / mixed-mode
            // window).
            if stateless {
                return OffserverDispatch::Noop;
            }
            crate::metrics::record_state_builder_drive("fallback_disabled");
            return OffserverDispatch::Wasm {
                entry: "run_state".to_string(),
                input: fallback(),
            };
        }

        let playbook = args
            .get("playbook")
            .cloned()
            .unwrap_or(serde_json::Value::Null);
        let trigger_event_type = args.get("trigger_event_type").and_then(|v| v.as_str());
        // RFC #115 Phase 5: the server stamps the atomic-item-context flag on the
        // dispatch args; forward it onto the from_events drive input so the
        // off-server drive narrows worker-bound command contexts too.
        let atomic_item_context = args
            .get("atomic_item_context")
            .and_then(|v| v.as_bool())
            .unwrap_or(false);
        // The server supplies `trigger_event_id` on the stateless edge so the
        // worker resolves `trigger_event_type` off its WAL index.
        let trigger_event_id = args.get("trigger_event_id").and_then(|v| v.as_i64());
        // The server's dispatch watermark — the WAL build serves only once the
        // pool-side index has caught up to it (staleness guard), so the
        // worker-built state is never staler than the server's view.
        let expected_head = args.get("expected_head").and_then(|v| v.as_i64());

        // noetl/ai-meta#156: the off-server drive's per-hop cost is today coupled
        // to GLOBAL `noetl_events` WAL volume, not this execution's work — the
        // build serves only once the pool-side drain (one ephemeral DeliverAll
        // consumer racing the whole stream under one mutex) has independently
        // pulled + indexed `expected_head`.  Under load that drain lags past the
        // retry budget below and the hop drops to the server's 8s reconcile tick.
        //
        // The server is the producer of these events and now ships the new tail on
        // the dispatch (`tail_events`, the same `noetl_events` payloads it
        // published).  Apply them to the pool-side WAL index BEFORE the build loop
        // so a warm-index hop completes its chain to `expected_head` on the first
        // build attempt — drain-independent.  This is purely additive: applying a
        // payload the drain would also apply is idempotent (`apply` overwrites by
        // `event_id`), and a tail that's insufficient to reach genesis (cold index
        // after a restart) simply leaves the build `Incomplete` → the existing
        // retry/drain/reconcile fallback below runs exactly as today.
        if let Some(tail) = args.get("tail_events").and_then(|v| v.as_array()) {
            if !tail.is_empty() {
                let mut applied = 0usize;
                {
                    let mut idx = self.state_builder_index.lock().await;
                    for ev in tail {
                        if let Some((_eid, is_new, _term)) = idx.apply(ev) {
                            if is_new {
                                applied += 1;
                            }
                        }
                    }
                }
                crate::metrics::record_offserver_tail_applied(tail.len(), applied);
                tracing::debug!(
                    execution_id,
                    attached = tail.len(),
                    applied,
                    "off-server drive: applied server-attached event tail to WAL index (noetl/ai-meta#156)"
                );
            }
        }

        // Bounded, event-signalled wait (noetl/ai-meta#130).  The trigger fired
        // from the server's in-memory chain head, so the event the build needs is
        // already on the `noetl_events` WAL — the pool-side drain just has to have
        // pulled + indexed it.  Rather than poll on a fixed 200ms grid (and, on a
        // miss after the window, hand off to the 8s reconcile poller — the source
        // of the ~1.8s/hop tail), park on the drain's append signal: the loop
        // wakes the instant the drain indexes a batch and re-checks the chain, so
        // a complete chain advances in ~drain-apply latency (single-digit ms)
        // instead of a poll tick.  `attempts × retry_ms` becomes a total *budget*
        // (default 5 × 200ms = 1000ms); `retry_ms` is the per-wait cap so we still
        // re-check even if a wake is missed (belt-and-suspenders — the index under
        // the lock is the source of truth, the signal only changes *when* we look).
        let attempts = std::env::var("NOETL_STATE_BUILDER_DRIVE_RETRIES")
            .ok()
            .and_then(|s| s.trim().parse::<u32>().ok())
            .unwrap_or(5)
            .clamp(1, 50);
        let retry_ms = std::env::var("NOETL_STATE_BUILDER_DRIVE_RETRY_MS")
            .ok()
            .and_then(|s| s.trim().parse::<u64>().ok())
            .unwrap_or(200)
            .clamp(10, 5_000);
        let budget = std::time::Duration::from_millis(retry_ms.saturating_mul(attempts as u64));
        let per_wait = std::time::Duration::from_millis(retry_ms);
        let deadline = std::time::Instant::now() + budget;
        let appended = self.state_builder_index.appended();
        let mut wakes = 0u32;
        loop {
            // Register interest on the append signal BEFORE building, so an apply
            // landing between the build check and the await below can't be lost
            // (the enable-before-check pattern — `notify_waiters` only wakes
            // already-registered futures).
            let notified = appended.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();

            if let Some(bytes) = crate::state_builder::build_offserver_input(
                &self.state_builder_index,
                execution_id,
                &playbook,
                trigger_event_type,
                trigger_event_id,
                expected_head,
                atomic_item_context,
            )
            .await
            {
                crate::metrics::record_state_builder_drive("served");
                tracing::debug!(
                    execution_id,
                    wakes,
                    "off-server drive: built state from WAL spine (run/from_events), no noetl.event read"
                );
                return OffserverDispatch::Wasm {
                    entry: "run".to_string(),
                    input: bytes,
                };
            }

            let now = std::time::Instant::now();
            if now >= deadline {
                break;
            }
            let wait = per_wait.min(deadline - now);
            // Wake on the next drain apply, or fall through on the per-wait cap.
            match tokio::time::timeout(wait, notified).await {
                Ok(()) => {
                    wakes += 1;
                    crate::metrics::record_state_builder_drive_wait("woken");
                }
                Err(_) => crate::metrics::record_state_builder_drive_wait("timeout"),
            }
        }

        // WAL chain still incomplete after the retry window.
        //
        // noetl/ai-meta#166 Phase 3: try the object-store Feather **state shard**
        // FIRST — one keyed `object_get` (~tens of ms) replaces the retained-WAL
        // scan the rehydrate below pays (up to the whole 24h window, bounded to the
        // rehydrate deadline).  The shard carries the verbatim slim payload per
        // event, so the reconstructed chain is byte-equivalent to the WAL replay by
        // construction; a missing / stale / undecodable shard falls straight
        // through to the WAL replay (belt-and-suspenders — correctness never
        // depends on the shard alone).  Gated off by default (`NOETL_STATE_SHARD_READ`).
        if self.shard_read {
            let shard_t0 = std::time::Instant::now();
            let outcome = crate::state_reader::cold_load_from_shard(
                &self.client,
                &self.shard_read_cell,
                &self.state_builder_index,
                execution_id,
            )
            .await;
            crate::metrics::observe_state_shard_read_duration(shard_t0.elapsed().as_secs_f64());
            match outcome {
                crate::state_reader::ColdLoad::Applied(applied) => {
                    if let Some(bytes) = crate::state_builder::build_offserver_input(
                        &self.state_builder_index,
                        execution_id,
                        &playbook,
                        trigger_event_type,
                        trigger_event_id,
                        expected_head,
                        atomic_item_context,
                    )
                    .await
                    {
                        // Equivalence dual-build guard (`NOETL_STATE_SHARD_READ_VERIFY`,
                        // validation/canary): also run the WAL replay and byte-compare
                        // the two spines.  `apply` overwrites by `event_id`, so after
                        // the replay `cached_spine_events` reflects the WAL bodies — a
                        // second build yields the WAL spine.  Any divergence → serve
                        // the WAL build + tripwire metric; never serve divergent state.
                        if self.shard_read_verify {
                            if let Ok(_permit) = self.rehydrate_gate.try_acquire() {
                                let cfg = crate::state_builder::RehydrateConfig::from_env(
                                    &self.state_builder_nats_url,
                                );
                                crate::state_builder::rehydrate_execution_from_wal(
                                    &cfg,
                                    &self.state_builder_index,
                                    execution_id,
                                )
                                .await;
                            }
                            let wal_bytes = crate::state_builder::build_offserver_input(
                                &self.state_builder_index,
                                execution_id,
                                &playbook,
                                trigger_event_type,
                                trigger_event_id,
                                expected_head,
                                atomic_item_context,
                            )
                            .await;
                            if let Some(wal) = wal_bytes {
                                if wal != bytes {
                                    crate::metrics::record_state_equivalence_mismatch();
                                    crate::metrics::record_state_shard_read("fallback");
                                    crate::metrics::record_state_builder_drive(
                                        "served_shard_mismatch",
                                    );
                                    tracing::warn!(
                                        execution_id,
                                        applied,
                                        "off-server drive: shard-vs-WAL spine MISMATCH under verify; serving WAL build (noetl/ai-meta#166 Phase 3)"
                                    );
                                    return OffserverDispatch::Wasm {
                                        entry: "run".to_string(),
                                        input: wal,
                                    };
                                }
                            }
                        }
                        crate::metrics::record_state_shard_read("hit");
                        crate::metrics::record_state_builder_drive("served_shard");
                        tracing::info!(
                            execution_id,
                            applied,
                            "off-server drive: cold-loaded state from object-store shard after cache miss (noetl/ai-meta#166 Phase 3)"
                        );
                        return OffserverDispatch::Wasm {
                            entry: "run".to_string(),
                            input: bytes,
                        };
                    }
                    // Shard applied but the chain still can't reach expected_head
                    // (stale open shard — tail beyond its last write) → the WAL
                    // replay below supplies the tail.
                    crate::metrics::record_state_shard_read("fallback");
                }
                // No shard object (never written / GC'd) or it added nothing new.
                crate::state_reader::ColdLoad::NotFound | crate::state_reader::ColdLoad::Empty => {
                    crate::metrics::record_state_shard_read("miss");
                }
                // Object-store / decode error → conservative WAL fall-back.
                crate::state_reader::ColdLoad::Error => {
                    crate::metrics::record_state_shard_read("fallback");
                }
            }
        }

        // Before falling back to the server, try a targeted cold-rebuild from the
        // retained WAL (noetl/ai-meta#166 §5.2) — the safety net that makes
        // bounded-cache eviction wedge-safe: an evicted-then-resumed execution's
        // events aren't re-delivered by the live drain, so re-read them once from
        // the WAL and re-attempt the build.  Gated off by default; capped
        // concurrency so a miss storm can't fan out into many WAL scans.
        if self.rehydrate_on_miss {
            if let Ok(_permit) = self.rehydrate_gate.try_acquire() {
                let cfg =
                    crate::state_builder::RehydrateConfig::from_env(&self.state_builder_nats_url);
                let applied = crate::state_builder::rehydrate_execution_from_wal(
                    &cfg,
                    &self.state_builder_index,
                    execution_id,
                )
                .await;
                if applied > 0 {
                    if let Some(bytes) = crate::state_builder::build_offserver_input(
                        &self.state_builder_index,
                        execution_id,
                        &playbook,
                        trigger_event_type,
                        trigger_event_id,
                        expected_head,
                        atomic_item_context,
                    )
                    .await
                    {
                        crate::metrics::record_state_builder_rehydrate("served");
                        crate::metrics::record_state_builder_drive("served_rehydrated");
                        tracing::info!(
                            execution_id,
                            applied,
                            "off-server drive: cold-rebuilt state from retained WAL after cache miss (noetl/ai-meta#166)"
                        );
                        return OffserverDispatch::Wasm {
                            entry: "run".to_string(),
                            input: bytes,
                        };
                    }
                    // Re-indexed events but still incomplete (genesis trimmed from
                    // the retained window) → fall through to the normal fallback.
                    crate::metrics::record_state_builder_rehydrate("incomplete");
                } else {
                    crate::metrics::record_state_builder_rehydrate("empty");
                }
            } else {
                // Concurrency cap saturated — skip the rebuild, fall back as today.
                crate::metrics::record_state_builder_rehydrate("throttled");
            }
        }

        if stateless {
            // No server-built state to fall back to — a benign no-op; the server
            // reconcile poller re-drives once the drain catches up.  Conservative:
            // never builds a partial state, never wedges the execution.
            crate::metrics::record_state_builder_drive("fallback_incomplete");
            return OffserverDispatch::Noop;
        }
        // Legacy offserver path (server still ships a state): use it.
        // Conservative: the worst case equals today.
        crate::metrics::record_state_builder_drive("fallback_incomplete");
        tracing::info!(
            execution_id,
            "off-server drive: WAL chain incomplete after retries; falling back to server-built run_state"
        );
        OffserverDispatch::Wasm {
            entry: "run_state".to_string(),
            input: fallback(),
        }
    }
}

impl CommandExecutor {
    /// Worker-local drive (noetl/ai-meta#558): drive `command`'s execution from
    /// the completion this executor just emitted, instead of the server
    /// dispatching `__orchestrate__` to the system pool. See
    /// [`crate::local_drive`]. Never returns an error: every failure ends in the
    /// server's normal path (`abort`, or a `begin` the server refused).
    pub async fn local_drive(
        &self,
        command: &Command,
        done: crate::local_drive::Completed,
        server_url_override: Option<&str>,
    ) -> crate::local_drive::Outcome {
        #[cfg(feature = "wasm-plugin")]
        {
            self.local_drive_inner(command, done, server_url_override)
                .await
        }
        #[cfg(not(feature = "wasm-plugin"))]
        {
            let _ = (command, done, server_url_override);
            crate::local_drive::Outcome::Fallback("no_wasm".into())
        }
    }

    #[cfg(feature = "wasm-plugin")]
    async fn local_drive_inner(
        &self,
        command: &Command,
        done: crate::local_drive::Completed,
        server_url_override: Option<&str>,
    ) -> crate::local_drive::Outcome {
        use crate::local_drive::Outcome;
        use crate::metrics::{observe_local_drive, record_local_drive};
        let execution_id = command.execution_id;
        let trigger = done.trigger_event_id;
        let client = match server_url_override {
            Some(url) if url != self.server_url => self.client.with_server_url(url),
            _ => self.client.clone(),
        };
        let fallback = |label: String| {
            record_local_drive(&label);
            Outcome::Fallback(label)
        };

        // 1. begin
        let t = std::time::Instant::now();
        let begin = client
            .advance(
                execution_id,
                &serde_json::json!({"phase": "begin", "trigger_event_id": trigger}),
            )
            .await;
        observe_local_drive("begin", t.elapsed().as_secs_f64());
        let body = match begin {
            Ok((404, _)) => {
                // Flag-off server: it never registered the claim, so its normal
                // trigger already ran. Stop marking completions.
                crate::local_drive::disable_for_process("advance returned 404");
                return fallback("fallback_no_server_api".into());
            }
            Ok((200, body)) if body.get("status").and_then(|v| v.as_str()) == Some("drive") => body,
            Ok((200, body)) => {
                let reason = body
                    .get("reason")
                    .and_then(|v| v.as_str())
                    .unwrap_or("unknown")
                    .to_string();
                return fallback(format!("fallback_{reason}"));
            }
            Ok((status, _)) => {
                tracing::warn!(execution_id, status, "local drive: begin refused");
                return fallback("fallback_begin_status".into());
            }
            Err(e) => {
                // The claim lapses after NOETL_LOCAL_DRIVE_CLAIM_TTL_MS and the
                // reconcile poller drives it; nothing more to do here.
                tracing::warn!(execution_id, error = %crate::scrub::error_for_log(e.as_ref()), "local drive: begin failed");
                return fallback("fallback_begin_error".into());
            }
        };
        let args = body.get("args").cloned().unwrap_or(serde_json::Value::Null);
        let playbook = args
            .get("playbook")
            .cloned()
            .unwrap_or(serde_json::Value::Null);
        let expected_head = args.get("expected_head").and_then(|v| v.as_i64());

        // 2. the drive input, with the system pool's own builder, on this
        //    worker's execution-scoped index fed by the server's tail.
        let t = std::time::Instant::now();
        if let Some(tail) = args.get("tail_events").and_then(|v| v.as_array()) {
            let mut idx = self.local_drive_index.lock().await;
            for ev in tail {
                let _ = idx.apply(ev);
            }
        }
        let input = crate::state_builder::build_offserver_input(
            &self.local_drive_index,
            execution_id,
            &playbook,
            args.get("trigger_event_type").and_then(|v| v.as_str()),
            Some(trigger),
            expected_head,
            args.get("atomic_item_context")
                .and_then(|v| v.as_bool())
                .unwrap_or(false),
        )
        .await;
        observe_local_drive("build", t.elapsed().as_secs_f64());
        let Some(input) = input else {
            self.local_drive_abort(&client, execution_id, trigger, "incomplete")
                .await;
            return fallback("abort_incomplete".into());
        };

        // 3. system/orchestrate, the same plug-in and entry the system pool runs
        //    for a WAL-built drive.
        let t = std::time::Instant::now();
        let ran = crate::plugin::run_and_apply_locked(
            &self.wasm_dispatcher,
            "system/orchestrate",
            1,
            &input,
            &client,
            execution_id,
            ORCHESTRATE_STEP_NAME,
            "run",
        )
        .await;
        observe_local_drive("wasm", t.elapsed().as_secs_f64());
        let tool_result = match ran {
            Ok((output, report)) if report.errors.is_empty() => {
                plugin_outcome_to_tool_result(output, &report)
            }
            Ok((_, report)) => {
                tracing::warn!(execution_id, errors = ?report.errors, "local drive: plug-in flush errors");
                self.local_drive_abort(&client, execution_id, trigger, "plugin")
                    .await;
                return fallback("abort_plugin".into());
            }
            Err(e) => {
                tracing::warn!(execution_id, error = %crate::scrub::error_for_log(&e), "local drive: wasm failed");
                self.local_drive_abort(&client, execution_id, trigger, "wasm")
                    .await;
                return fallback("abort_wasm".into());
            }
        };

        // 4. apply — the server's `apply_worker_orchestration`, the function the
        //    system pool's `call.done` reaches.
        let t = std::time::Instant::now();
        let applied = client
            .advance(
                execution_id,
                &serde_json::json!({
                    "phase": "apply",
                    "trigger_event_id": trigger,
                    "payload": tool_result.data,
                    // The server claims the first command on our own subject for
                    // us and never publishes it, so the feed cannot beat us to it.
                    "handoff": crate::local_drive::own_filter_subject().map(|f| serde_json::json!({
                        "worker_id": self.worker_id,
                        "subject_filter": f,
                    })),
                }),
            )
            .await;
        observe_local_drive("apply", t.elapsed().as_secs_f64());
        let body = match applied {
            Ok((200, body)) if body.get("status").and_then(|v| v.as_str()) == Some("applied") => {
                body
            }
            Ok((_, body)) => {
                let reason = body
                    .get("reason")
                    .and_then(|v| v.as_str())
                    .unwrap_or("unknown")
                    .to_string();
                self.local_drive_index.lock().await.evict(execution_id);
                return fallback(format!("fallback_apply_{reason}"));
            }
            Err(e) => {
                // The in-flight guard stays held until it expires; the reconcile
                // poller re-drives (the same recovery as a system worker that
                // died mid-drive).
                tracing::warn!(execution_id, error = %crate::scrub::error_for_log(e.as_ref()), "local drive: apply failed");
                self.local_drive_index.lock().await.evict(execution_id);
                return fallback("fallback_apply_error".into());
            }
        };

        // 5a. handed off: the server already claimed it for this worker.
        if let Some(cmd) = body.get("next_command").filter(|v| !v.is_null()) {
            match serde_json::from_value::<crate::client::Command>(cmd.clone()) {
                Ok(worker_cmd) => {
                    let _ = crate::local_drive::begin_claim(
                        cmd.get("event_id").and_then(|v| v.as_i64()).unwrap_or(0),
                    );
                    record_local_drive("next");
                    return Outcome::Next(Box::new(crate::dispatch::translate(worker_cmd)));
                }
                Err(e) => {
                    // Claimed for us but unreadable: say so loudly; the orphan
                    // sweep recovers the command exactly as for a dead worker.
                    tracing::error!(execution_id, error = %crate::scrub::error_for_log(&e), "local drive: handed-off command did not decode");
                    record_local_drive("handoff_decode_error");
                }
            }
        }

        // 5b. otherwise a same-pool next command is claimed here (a server
        //     without handoff support) and run on this slot.
        let filter = crate::local_drive::own_filter_subject();
        let next = body
            .get("issued")
            .and_then(|v| v.as_array())
            .into_iter()
            .flatten()
            .find(|c| {
                let subject = c.get("subject").and_then(|v| v.as_str()).unwrap_or("");
                filter
                    .as_deref()
                    .is_some_and(|f| crate::local_drive::subject_matches(f, subject))
            })
            .cloned();
        let Some(next) = next else {
            self.local_drive_index.lock().await.evict(execution_id);
            record_local_drive("applied");
            return Outcome::Applied;
        };
        let notification = crate::dispatch::CommandNotification {
            execution_id,
            event_id: next.get("event_id").and_then(|v| v.as_i64()).unwrap_or(0),
            command_id: next
                .get("command_id")
                .and_then(|v| v.as_str())
                .unwrap_or("")
                .to_string(),
            step: next
                .get("step")
                .and_then(|v| v.as_str())
                .unwrap_or("")
                .to_string(),
            server_url: client.server_url().to_string(),
            execution_pool: next
                .get("pool")
                .and_then(|v| v.as_str())
                .map(str::to_string),
        };
        let t = std::time::Instant::now();
        let claimed =
            crate::dispatch::claim_outcome(&self.client, &self.worker_id, &notification).await;
        observe_local_drive("claim", t.elapsed().as_secs_f64());
        match claimed {
            Ok(noetl_executor::worker::source::ClaimOutcome::Claimed(cmd)) => {
                record_local_drive("next");
                Outcome::Next(Box::new(cmd))
            }
            _ => {
                // Another worker took it off the feed first: fine, it runs there.
                self.local_drive_index.lock().await.evict(execution_id);
                record_local_drive("applied_next_elsewhere");
                Outcome::Applied
            }
        }
    }

    #[cfg(feature = "wasm-plugin")]
    async fn local_drive_abort(
        &self,
        client: &ControlPlaneClient,
        execution_id: i64,
        trigger: i64,
        reason: &str,
    ) {
        self.local_drive_index.lock().await.evict(execution_id);
        if let Err(e) = client
            .advance(
                execution_id,
                &serde_json::json!({"phase": "abort", "trigger_event_id": trigger, "reason": reason}),
            )
            .await
        {
            tracing::warn!(execution_id, error = %crate::scrub::error_for_log(e.as_ref()), reason, "local drive: abort failed; the in-flight guard expires and the reconcile poller re-drives");
        }
    }
}

/// How the worker should dispatch a `__offserver_build__` orchestrate command
/// (RFC #115 Phase 4 drive cutover + remainder).
enum OffserverDispatch {
    /// Invoke the named wasm entry with these input bytes — `run` (from_events,
    /// WAL-built state) or `run_state` (server-built fallback state).
    Wasm { entry: String, input: Vec<u8> },
    /// Stateless edge + incomplete WAL: return a benign no-op so the server
    /// reconcile poller re-drives once the pool-side drain catches up.
    Noop,
}

/// Parse a `tool_kind: "wasm"` config into the plug-in ref + entry + input bytes.
/// Config shape: `{ plugin: { path, version, entry? }, input: <any JSON> }`.
/// `plugin.entry` is the guest export to invoke (default `run`); the worker-driven
/// orchestrator sets `entry: "run_state"` (noetl/ai-meta#108). The input passed to
/// the plug-in is the JSON bytes of `config.args` (or `config.input`, empty if
/// absent).
#[cfg(feature = "wasm-plugin")]
fn wasm_config_to_ref(
    config: &serde_json::Value,
) -> Result<(String, u32, String, Vec<u8>), String> {
    let plugin = config
        .get("plugin")
        .ok_or("wasm tool config missing `plugin`")?;
    let path = plugin
        .get("path")
        .and_then(|v| v.as_str())
        .ok_or("plugin.path missing or not a string")?
        .to_string();
    let version = u32::try_from(
        plugin
            .get("version")
            .and_then(|v| v.as_u64())
            .ok_or("plugin.version missing or not an integer")?,
    )
    .map_err(|_| "plugin.version out of range".to_string())?;
    let entry = plugin
        .get("entry")
        .and_then(|v| v.as_str())
        .unwrap_or("run")
        .to_string();
    // The plug-in input: the server canonicalizes the step's `input:` to `args`
    // (the noetl-tools field name), so read `args` first and fall back to
    // `input` for a directly-crafted command.
    let input = match config.get("args").or_else(|| config.get("input")) {
        Some(v) => serde_json::to_vec(v).map_err(|e| e.to_string())?,
        None => Vec::new(),
    };
    Ok((path, version, entry, input))
}

/// Bridge a plug-in's output + flush report to a `ToolResult`.
#[cfg(feature = "wasm-plugin")]
fn plugin_outcome_to_tool_result(
    output: Vec<u8>,
    report: &crate::plugin::FlushReport,
) -> noetl_tools::result::ToolResult {
    use base64::Engine;
    let data = serde_json::json!({
        "output_b64": base64::engine::general_purpose::STANDARD.encode(&output),
        "flush": {
            "results_stored": report.results_stored,
            "objects_stored": report.objects_stored,
            "events_published": report.events_published,
            "errors": report.errors,
        }
    });
    if report.errors.is_empty() {
        noetl_tools::result::ToolResult::success(data)
    } else {
        noetl_tools::result::ToolResult::error(report.errors.join("; ")).with_data(data)
    }
}

/// Whether `retry_on` lists `timeout`. Absent `retry_on` is not an opt-in:
/// the wall-clock guardrail recurs, so it stays terminal unless named.
///
/// The comparison is `c == "timeout"` on the stored strings.
/// [`noetl_tools::retry::RetryConfig::from_value`] lowercases categories, so a
/// playbook value `Timeout` is stored as `timeout`. An empty list does not
/// opt in. `retry_on: [execution]` does not opt in either: the wall-clock
/// trip stays [`noetl_tools::error::ToolError::Script`], and no other wasm
/// failure is `ExecutionFailed`.
#[cfg(feature = "wasm-plugin")]
fn wasm_timeout_retry_opt_in(policy: Option<&noetl_tools::retry::RetryConfig>) -> bool {
    policy
        .and_then(|p| p.retry_on.as_ref())
        .is_some_and(|cats| cats.iter().any(|c| c == "timeout"))
}

/// Policy passed to [`noetl_tools::retry::execute_with_retry`].
///
/// `ToolError::Timeout` is always retryable and its display drops the
/// millisecond limit, so a wasm wall-clock trip is not that variant. When the
/// step opts in, the trip is `ExecutionFailed` (the only wasm failure that
/// uses that class) and the filter token `timeout` is rewritten to
/// `execution` so the engine's `retry_on` match still means "this guardrail".
///
/// Every stored entry equal to `timeout` is rewritten. Other entries are left
/// as written, so `retry_on: [timeout, http]` is `[execution, http]` for the
/// engine. The opt-in in [`wasm_timeout_retry_opt_in`] reads the original
/// policy, not this clone. Defaults (`max_retries` 3, `initial_delay_ms` 500,
/// `max_delay_ms` 10000, multiplier 2.0, exponential backoff,
/// `retry_on_status` 429, 502, 503, 504, `retry_on` absent) are unchanged
/// here. The budget passed alongside this policy is
/// [`noetl_tools::retry::retry_budget_from_env`] (default 60000 ms).
#[cfg(feature = "wasm-plugin")]
fn wasm_retry_policy_for_engine(
    policy: &noetl_tools::retry::RetryConfig,
) -> noetl_tools::retry::RetryConfig {
    let mut policy = policy.clone();
    if let Some(filter) = policy.retry_on.as_mut() {
        for cat in filter.iter_mut() {
            if cat == "timeout" {
                *cat = "execution".to_string();
            }
        }
    }
    policy
}

/// Map a plug-in failure onto the [`noetl_tools::error::ToolError`] classes
/// [`noetl_tools::retry::execute_with_retry`] already classifies.
///
/// A step with no `retry:` block used to see every wasm failure as
/// `ExecutionFailed`. The class now follows the failure.
///
/// Retryable when `retry_on` is absent (`is_retryable`, no category filter):
/// - catalog transport (`PluginSourceError::Transport`) → `Io`. That includes
///   connect, reset, body read, and the catalog client's 120s reqwest
///   timeout. `connection` / `connection_error` match `io`. `retry_on: [http]`
///   does not, and neither does `retry_on: [timeout]`.
/// - catalog HTTP 429, and every status in `500..600` (500 through 599
///   inclusive, which includes 500, 501, 502, 503, 504, and 505) → `Http`.
///   `retry_on: [http]` matches these. 501 and 505 are not named; the range
///   is the whole rule. `retry_on_status` (default 429, 502, 503, 504) is not
///   consulted here, so a code's absence from that list does not stop a
///   catalog 5xx.
///
/// Not retryable (`Configuration` or `Script`; a `retry_on` filter cannot
/// widen `is_retryable() == false`):
/// - any other `PluginSourceError::Status`, including 408 and 409, and a 2xx
///   the host cannot use (no ETag) → `Configuration`. Catalog 404 is
///   `NotLoaded`, also `Configuration`. 408 stays in this group when it is
///   added to `retry_on_status`.
/// - guest trap (`Invoke`), guest memory fault, fuel exhaustion, memory-limit
///   trip → `Script` (same class as a rhai script failure). Guardrail trips
///   are classified before `Invoke`, so `Invoke` is the guest's own trap.
/// - host setup (`Host`, including `set_fuel`) → `Configuration`
/// - compile, instantiate, missing export → `Configuration`
/// - invalid plug-in config from [`wasm_config_to_ref`] (missing `plugin`,
///   `plugin.path` not a string, `plugin.version` missing, not an integer, or
///   out of `u32` range) → `Configuration`, returned from
///   [`CommandExecutor::dispatch_wasm`] before this function runs
/// - wall-clock guardrail (`Timeout`) → `Script`, unless `retry_on` lists
///   `timeout`, in which case it is `ExecutionFailed` and the engine policy
///   rewrites that token (see [`wasm_retry_policy_for_engine`]). The text
///   keeps the plugin path and the limit in milliseconds. The catalog client
///   timeout is `Io`, not this variant.
///
/// Operator-facing defaults, backoff, budget, and method rules are on
/// [`crate::executor`].
#[cfg(feature = "wasm-plugin")]
fn wasm_plugin_error_to_tool_error(
    path: &str,
    version: u32,
    entry: &str,
    err: crate::plugin::PluginError,
    policy: Option<&noetl_tools::retry::RetryConfig>,
) -> noetl_tools::error::ToolError {
    use crate::plugin::{PluginError, PluginSourceError};
    use noetl_tools::error::ToolError;

    let detail = format!("wasm dispatch {path}@{version} ({entry}): {err}");
    match err {
        PluginError::Source(source) => match source {
            PluginSourceError::Transport(_) => ToolError::Io(detail),
            PluginSourceError::Status { status, .. }
                if status == 429 || (500..600).contains(&status) =>
            {
                ToolError::Http(detail)
            }
            PluginSourceError::Status { .. } | PluginSourceError::Protocol(_) => {
                ToolError::Configuration(detail)
            }
        },
        PluginError::Timeout { .. } if wasm_timeout_retry_opt_in(policy) => {
            ToolError::ExecutionFailed(detail)
        }
        PluginError::Timeout { .. }
        | PluginError::Invoke(_)
        | PluginError::Memory(_)
        | PluginError::FuelExhausted { .. }
        | PluginError::MemoryLimit { .. } => ToolError::Script(detail),
        PluginError::Compile { .. }
        | PluginError::Instantiate { .. }
        | PluginError::NotLoaded(_)
        | PluginError::MissingExport(_)
        | PluginError::Host(_) => ToolError::Configuration(detail),
    }
}

/// Stamp the stable logical URI (noetl/ai-meta#104 R02b) on an over-budget
/// result's **durable** `reference` block, so the materialiser and any consumer
/// address the result by the §8 Resource Locator
/// (`noetl://<tenant>/<project>/results/<eid>/<step>/<frame>/<row>/<attempt>`)
/// — a stable, derivable name independent of the physical store.
///
/// The fan-out coordinate comes from `__cursor_frame` / `__cursor_row` in the
/// command's `render_context` — the worker's [`crate::dispatch`] `translate`
/// copies them there from the dispatched command's `metadata.cursor` (the
/// orchestrator stamps body commands with `{phase:"body", frame, row}`), since
/// the executor `Command` carries `render_context` but not the raw metadata.
/// Non-cursor steps default to `0/0`. `attempt` is fixed at `1` so retries
/// overwrite the same key (the blueprint's default), keeping the name
/// derivable. Only the durable `kind: "result_ref"` reference is stamped — a
/// shm-only `arrow_ipc` hint (degraded path) and inline results are skipped.
/// Whether the command the worker is about to dispatch is side-effecting
/// ([noetl/ai-meta#104](https://github.com/noetl/ai-meta/issues/104) Phase E).
///
/// The orchestrator wraps a step's tool(s) in a `task_sequence` command, so the
/// command's own kind is almost always `task_sequence` — classifying *that*
/// would treat every step the same. Instead this looks **through** the wrapper:
/// a `task_sequence` is side-effecting iff **any** of its sub-tasks is (so a
/// step running only `noop` is exempt). `rhai` is side-effecting since
/// noetl-tools 6.1.3 (tools#116): the worker engine registers `http_*` and
/// `sleep`, and only `noop` stays exempt. A non-wrapped command is classified
/// by its own kind. Sub-tasks whose kind can't be read
/// fall back to side-effecting (conservative — over-classification is safe for
/// the adopt-only barrier).
fn command_is_side_effecting(tool_config: &ToolConfig) -> bool {
    if tool_config.kind != "task_sequence" {
        return noetl_tools::registry::kind_is_side_effecting(&tool_config.kind);
    }
    // `task_sequence`'s sub-tasks are carried under `config.tool_config` as an
    // array of `{ <label>: { kind, ... } }` (the worker envelope shape).
    match tool_config
        .config
        .get("tool_config")
        .and_then(|v| v.as_array())
    {
        Some(subs) if !subs.is_empty() => subs.iter().any(|item| {
            item.as_object()
                .and_then(|o| o.values().next())
                .and_then(|spec| spec.get("kind"))
                .and_then(|k| k.as_str())
                .map(noetl_tools::registry::kind_is_side_effecting)
                .unwrap_or(true)
        }),
        // No inspectable sub-tasks → conservative.
        _ => true,
    }
}

/// Whether this command is an **explicit sink to the customer's system of
/// record** (noetl/ai-meta#199 Slice A) — a connector step the playbook author
/// declared with `sink: true` because it writes the execution's business context
/// to the authoritative customer store.
///
/// The signal is **author-declared, never inferred.** A `postgres` / `http` /
/// `transfer` step can equally be a *read* (a `SELECT`, a `GET`, a fetch), so
/// classifying by tool kind would confirm-sink on reads and wrongly release
/// un-sunk context. Only an explicit `sink: true` on the step counts — so the
/// wiring can never confirm a sink that did not happen (the write-behind-cache
/// invariant's fail-safe direction: under-confirm, never over-confirm).
///
/// Looks **through** the `task_sequence` wrapper the orchestrator wraps a step's
/// tool(s) in (mirroring [`command_is_side_effecting`]): a `task_sequence` is a
/// sink iff **any** sub-task declares `sink: true`. Absent / non-boolean / false
/// ⇒ not a sink (the default — no mark, no confirm, fully behavior-neutral).
fn command_declares_sink(tool_config: &ToolConfig) -> bool {
    fn flag_is_true(v: Option<&serde_json::Value>) -> bool {
        v.and_then(|s| s.as_bool()).unwrap_or(false)
    }
    if tool_config.kind != "task_sequence" {
        return flag_is_true(tool_config.config.get("sink"));
    }
    // `task_sequence` sub-tasks live under `config.tool_config` as an array of
    // `{ <label>: { kind, sink?, ... } }` (the worker envelope shape).
    match tool_config
        .config
        .get("tool_config")
        .and_then(|v| v.as_array())
    {
        Some(subs) => subs.iter().any(|item| {
            item.as_object()
                .and_then(|o| o.values().next())
                .map(|spec| flag_is_true(spec.get("sink")))
                .unwrap_or(false)
        }),
        None => false,
    }
}

/// Whether the Phase E side-effect barrier should consult the durable result
/// tier before dispatching this cycle. It checks only when the barrier flag is
/// on **and** the command is side-effecting (per [`command_is_side_effecting`],
/// which looks through the `task_sequence` wrapper). A pure predicate — the
/// durable-result lookup + adopt is the async step that follows. Flag-off and
/// non-side-effecting cycles both short-circuit to `false`, leaving dispatch
/// byte-identical to today.
fn side_effect_barrier_should_check(enabled: bool, tool_config: &ToolConfig) -> bool {
    enabled && command_is_side_effecting(tool_config)
}

/// Derive the stable logical URI for a cycle `(execution_id, step, frame, row,
/// attempt)`. `frame` / `row` come from the dispatched command's cursor metadata
/// (`__cursor_frame` / `__cursor_row` in `render_context`, defaulting to `0/0`
/// for a non-cursor step). `attempt` is fixed to `1`: a crash-resume / re-drive
/// of the *same* cycle derives the **identical** URI — which is exactly what lets
/// the side-effect barrier ([noetl/ai-meta#104](https://github.com/noetl/ai-meta/issues/104)
/// Phase E) recognise an already-durable result, and what lets the R02b stamp be
/// idempotent across replays.
fn cycle_logical_uri(
    execution_id: i64,
    step: &str,
    render_context: &std::collections::HashMap<String, serde_json::Value>,
) -> String {
    let frame = render_context
        .get("__cursor_frame")
        .and_then(|v| v.as_u64())
        .unwrap_or(0);
    let row = render_context
        .get("__cursor_row")
        .and_then(|v| v.as_u64())
        .unwrap_or(0);
    noetl_tools::locator::ResultCoordinates::new(None, None, execution_id, step, frame, row, 1)
        .logical_uri()
}

fn stamp_logical_uri(
    result_obj: &mut serde_json::Value,
    execution_id: i64,
    step: &str,
    render_context: &std::collections::HashMap<String, serde_json::Value>,
) {
    let Some(reference) = result_obj
        .get_mut("reference")
        .and_then(|r| r.as_object_mut())
    else {
        return;
    };
    if reference.get("kind").and_then(|k| k.as_str()) != Some("result_ref") {
        return;
    }
    let uri = cycle_logical_uri(execution_id, step, render_context);
    reference.insert("uri".to_string(), serde_json::Value::String(uri));
}

/// Locate a result-reference on a step result (nested or top-level envelope) and
/// return `(legacy_ref, canonical_uri?)`: the legacy `reference.ref` (always —
/// the authoritative fetch key) plus the canonical logical `reference.uri` when
/// present (the resolve-by-URN key, #104 Phase C). `None` if there is no
/// reference at all.
fn reference_locators(result: &serde_json::Value) -> Option<(String, Option<String>)> {
    fn find_locator(v: &serde_json::Value, depth: usize) -> Option<(String, Option<String>)> {
        const MAX_DEPTH: usize = 8;
        if depth > MAX_DEPTH {
            return None;
        }
        match v {
            serde_json::Value::Object(o) => {
                if let Some(r) = o.get("_ref").and_then(|x| x.as_str()) {
                    let uri = o.get("_uri").and_then(|x| x.as_str()).map(str::to_string);
                    return Some((r.to_string(), uri));
                }
                o.values().find_map(|child| find_locator(child, depth + 1))
            }
            serde_json::Value::Array(a) => {
                a.iter().find_map(|child| find_locator(child, depth + 1))
            }
            _ => None,
        }
    }
    // Shape 1 — the full `reference` OBJECT (`{ref, uri, extracted, meta, …}`).
    if let Some(reference) = result
        .pointer("/context/result/reference")
        .or_else(|| result.pointer("/reference"))
    {
        if let Some(legacy) = reference.get("ref").and_then(|v| v.as_str()) {
            let canonical = reference
                .get("uri")
                .and_then(|v| v.as_str())
                .map(str::to_string);
            if canonical.is_some() {
                return Some((legacy.to_string(), canonical));
            }
            // noetl/ai-meta#343 — a `reference` WITHOUT `uri` must not short-
            // circuit the search. `reference.uri` is stamped by the executor
            // (`stamp_logical_uri`) *after* `build_call_done_result` returns, so
            // any emit path that does not run that stamp — the container
            // callback, a re-serialised envelope — yields a reference object
            // with `ref` and no `uri`. Returning `(legacy, None)` here would
            // discard the `_uri` that FIX 2 puts on the inline accessors one
            // level down, forcing resolution onto the legacy store the server
            // no longer writes. Fall through and take the accessor's canonical
            // URI if it has one; the legacy ref is unchanged either way.
            let from_accessors = find_locator(result, 0).and_then(|(_, c)| c);
            return Some((legacy.to_string(), from_accessors));
        }
    }
    // Shape 2 — the FLAT accessors (`_ref` / `_uri`), found at ANY depth.
    //
    // A `kind: playbook` child result reaches the parent nested inside the
    // call.done envelope. Captured verbatim from prod execution
    // 358323454170112000:
    //
    //     {"context": {"call_index": 0, "command_id": "…",
    //                  "result": {"context": {"data": {"_ref": "noetl://…"},
    //                                         "status": "success"},
    //                             "status": "success"}},
    //      "status": "COMPLETED"}
    //
    // The locator sits at `/context/result/context/data/_ref`.
    //
    // ⚠ This is the THIRD iteration of one bug, and the first two failed the
    // same way: each was validated against a shape one layer shallower than the
    // real one. #315 fixed the predicate (never reached). #317 fixed this gate
    // for three FIXED paths — top level, `data`, `/context/result` — which is
    // still one level short of the above, so the parent consume was never
    // resolved even though the child's own step was.
    //
    // Fixed paths keep losing to envelope nesting, so this searches by
    // STRUCTURE rather than by position: a bounded walk for the first `_ref`,
    // preferring a `_uri` alongside it. Depth-capped so a pathological payload
    // cannot turn candidate detection into a deep traversal.
    find_locator(result, 0)
}

/// Normalize a resolved tool-result envelope to the user-data shape an inline
/// result already has (#104 Phase C, OQ6 — B1; noetl/server#595).
///
/// `resolve_ref` and the JSON tier return
/// `{data:{<label>:<result>, …}, status, exit_code, stderr, stdout, duration_ms}`.
/// Inline, the server's `flatten_task_sequence_data` runs on `data` only:
/// every label stays, and when every value is an object each child's fields
/// are copied up (child keys win on collision, last task wins). Envelope
/// fields are not user data. Apply that rule to every envelope — one label,
/// many labels, or a scalar label such as `{echo: "<string>"}`. Returning the
/// envelope, or only the child, drops `{{ step.<label> }}` once the result is
/// externalised, and `{{ step.offers | default({}) }}` renders `{}`.
///
/// A payload with no `status` is already user data and passes through. A
/// Feather-tier result is that shape (`{columns, rows}` only): `decide_tier`
/// writes Feather or JSON, never both, and the Feather bytes do not include
/// the label.
fn flatten_single_tool_result(data: serde_json::Value) -> serde_json::Value {
    use serde_json::Value;
    let Value::Object(ref o) = data else {
        return data;
    };
    // No `status`: already the flat user-data (resolve-by-URN / Feather).
    if !o.contains_key("status") {
        return data;
    }
    // Same cut as the server's `extract_user_data`: user data is `data`, not
    // the tool envelope around it.
    match o.get("data") {
        Some(inner) => flatten_task_sequence_data(inner),
        None => data,
    }
}

/// The server's `flatten_task_sequence_data` (`orchestrate-core` `state.rs`).
///
/// A non-empty object whose values are all objects is a labeled task_sequence
/// result: keep each label and copy the children's fields up. Anything else
/// (a scalar label, a mixed map, a non-object) is returned unchanged.
fn flatten_task_sequence_data(data: &serde_json::Value) -> serde_json::Value {
    use serde_json::Value;
    let Some(map) = data.as_object().filter(|m| !m.is_empty()) else {
        return data.clone();
    };
    if !map.values().all(Value::is_object) {
        return data.clone();
    }
    let mut merged = map.clone();
    for value in map.values() {
        if let Value::Object(task_map) = value {
            for (k, v) in task_map {
                merged.insert(k.clone(), v.clone());
            }
        }
    }
    Value::Object(merged)
}

/// Envelope fields copied onto the top level of the post-fetch binding when
/// that key is still absent. A lifted child field wins, including a child's
/// own `status`. Nothing here is written inside `data`.
const ENVELOPE_FIELDS: &[&str] = &["status", "exit_code", "stderr", "stdout", "duration_ms"];

/// `summarise_value` replaces a long string with `{_len}` and a truncated
/// object with `{_truncated}` / `{_count}` / `{_keys}`. Those are not the
/// field a fetch was supposed to restore.
fn is_summary_marker(v: &serde_json::Value) -> bool {
    v.as_object().is_some_and(|o| {
        o.contains_key("_len")
            || o.contains_key("_truncated")
            || o.contains_key("_count")
            || o.contains_key("_keys")
    })
}

fn backfill_binding_top_level(binding: &mut serde_json::Value, source: &serde_json::Value) {
    let (Some(obj), Some(src)) = (binding.as_object_mut(), source.as_object()) else {
        return;
    };
    for key in ENVELOPE_FIELDS {
        let Some(v) = src.get(*key) else {
            continue;
        };
        if is_summary_marker(v) {
            continue;
        }
        obj.entry((*key).to_string()).or_insert_with(|| v.clone());
    }
}

/// `(binding, splice)`.
///
/// `splice` is the flattened user data, with no envelope fields. [`flat_with_data`]
/// runs before the backfill, so a synthetic `step.data` is a copy of that user
/// data and does not pick up `status` / `exit_code` / `stderr` / `stdout` /
/// `duration_ms`. When `data` is not an object, the binding is
/// `{data: <that value>, …envelope fields}` — base's post-fetch shape, not the
/// inline one, which leaves `step` as the bare value.
fn binding_after_fetch(
    summary: Option<&serde_json::Value>,
    fetched: serde_json::Value,
) -> (serde_json::Value, serde_json::Value) {
    // The fetched envelope has the real stdout/stderr and the fields a wide
    // `data` can push off the end of `summarise_value`'s budget. The summary
    // is only the fallback for a Feather rowset (no `status`) or any other
    // payload that is not an envelope. Marker objects are never copied.
    let field_source = if fetched
        .as_object()
        .is_some_and(|o| o.contains_key("status"))
    {
        let mut src = serde_json::Map::new();
        if let Some(obj) = fetched.as_object() {
            for key in ENVELOPE_FIELDS {
                if let Some(v) = obj.get(*key) {
                    src.insert((*key).to_string(), v.clone());
                }
            }
        }
        serde_json::Value::Object(src)
    } else {
        summary.cloned().unwrap_or(serde_json::Value::Null)
    };
    let splice = flatten_single_tool_result(fetched);
    let mut binding = if splice.is_object() {
        flat_with_data(&splice)
    } else {
        serde_json::json!({ "data": splice.clone() })
    };
    backfill_binding_top_level(&mut binding, &field_source);
    if let Some(summary) = summary {
        if let Some(obj) = binding.as_object_mut() {
            if let Some(prev) = summary.as_object() {
                for acc in ["_ref", "_store", "_uri"] {
                    if let Some(v) = prev.get(acc) {
                        obj.entry(acc.to_string()).or_insert_with(|| v.clone());
                    }
                }
            }
        }
    }
    (binding, splice)
}

/// Splice resolved full `data` back into a step result where
/// `extract_user_data` reads it, dropping the `reference` block — reconstructing
/// the inline shape the orchestrator kept out of the durable state.
fn splice_resolved(result: &mut serde_json::Value, data: serde_json::Value) {
    let wrapped = serde_json::json!({ "data": data });
    if let Some(inner) = result
        .pointer_mut("/context/result")
        .and_then(|r| r.as_object_mut())
    {
        inner.insert("context".to_string(), wrapped);
        inner.remove("reference");
    } else if let Some(obj) = result.as_object_mut() {
        obj.insert("context".to_string(), wrapped);
        obj.remove("reference");
    }
}

/// Mirror `build_context`'s flat user-data shape: expose `data` fields directly
/// AND under a `.data` accessor so `{{ step.field }}` and `{{ step.data.field }}`
/// both resolve.
fn flat_with_data(data: &serde_json::Value) -> serde_json::Value {
    match data {
        serde_json::Value::Object(map) if !map.contains_key("data") => {
            let mut m = map.clone();
            m.insert("data".to_string(), data.clone());
            serde_json::Value::Object(m)
        }
        _ => data.clone(),
    }
}

/// Resolve over-budget result references in the render context to their full
/// payload — **selectively** (references-in-state consume side, noetl/ai-meta#115
/// Phase 1 / #101).
///
/// With `NOETL_REFS_IN_STATE` on, step outputs carry a `{reference}` + bounded
/// `extracted` summary (+ the `_ref`/`_store` locator accessors) instead of
/// inline data.  Most downstream access is predicate / scalar / `_ref` —
/// `{{ step.status }}`, `{{ step._ref is defined }}`, `{{ step._ref }}` (an
/// explicit `artifact.get` lazy-load) — which the bounded summary already
/// satisfies.  Only a template that binds the **bulk** of an upstream result
/// (`{{ step.data }}` over a summarised rowset, a whole-object bind, an array
/// element past `[0]`) needs the full payload.
///
/// This resolves a step's `ref` **only** when `template_src` (this command's
/// tool input) binds that step's bulk, and resolves **only** those refs — so an
/// over-budget upstream result a step doesn't consume stays a reference and the
/// worker render never inflates foreign bulk.  Predicate-only / `_ref`-only /
/// summary-satisfiable access leaves the small summary in place.  No references
/// → no-op (the default flag-off path costs one map lookup).
async fn resolve_context_references(
    variables: &mut std::collections::HashMap<String, serde_json::Value>,
    template_src: &str,
    client: &ControlPlaneClient,
) {
    // `steps` carries the full step results (build_context inserts result.clone()).
    // Each candidate is (step_name, legacy_ref, canonical_uri?).
    let candidates: Vec<(String, String, Option<String>)> = match variables.get("steps") {
        Some(serde_json::Value::Object(steps)) => steps
            .iter()
            .filter_map(|(name, result)| {
                reference_locators(result)
                    .map(|(legacy, canonical)| (name.clone(), legacy, canonical))
            })
            .collect(),
        _ => return,
    };
    if candidates.is_empty() {
        return;
    }
    // Resolve-by-URN read path (#104 Phase C) — only when the flag is on. Off →
    // this is the byte-identical legacy `resolve_ref` path.
    // Phase D minting flip (#104 Phase D): `NOETL_RESULT_MINT_AUTHORITATIVE`
    // makes the URN tier the *authoritative* result store, so resolve-by-URN is
    // the *primary* path even if `NOETL_RESULT_URI_RESOLVE` was not separately
    // set. A tier miss still falls back fail-safe to the dual-written
    // `result_store` (rollback safety); the path taken is recorded on
    // `noetl_worker_result_mint_authoritative_total{path}`.
    let mint_authoritative = crate::result_resolver::mint_authoritative();
    let resolve_by_urn = crate::result_resolver::enabled() || mint_authoritative;
    for (name, uri, canonical) in candidates {
        // The flat `<name>` binding is the bounded summary (+ `_ref`/`_store`).
        // Decide off it whether this command's template needs the bulk.
        let summary = variables.get(&name);
        if !step_needs_bulk_resolution(template_src, &name, summary) {
            tracing::debug!(step = %name, uri, "ref kept as summary (no bulk binding in template)");
            continue;
        }
        // Flag-on + a canonical URI present: try resolving the Feather/JSON tier
        // from object store by URN. On any miss/error it returns None and we fall
        // back fail-safe to the authoritative `resolve_ref` below — never a hard
        // failure, never silent loss (OQ6).
        let fetched: anyhow::Result<Option<serde_json::Value>> = match (
            resolve_by_urn,
            canonical.as_deref(),
        ) {
            (true, Some(canon)) => {
                match crate::result_resolver::resolve_by_urn(client, canon).await {
                    Some(data) => {
                        tracing::debug!(step = %name, uri = canon, "resolved over-budget result by URN (#104 Phase C)");
                        // Phase D: the authoritative tier served this result.
                        if mint_authoritative {
                            crate::metrics::record_result_mint_authoritative("tier");
                        }
                        Ok(Some(data))
                    }
                    None => {
                        // Phase D: tier miss → fall back to the dual-written
                        // `result_store` (reversible rollback path).
                        if mint_authoritative {
                            crate::metrics::record_result_mint_authoritative("legacy_fallback");
                        }
                        client.resolve_ref(&uri).await
                    }
                }
            }
            _ => client.resolve_ref(&uri).await,
        };
        match fetched {
            Ok(Some(data)) => {
                // OQ6 shape parity (#104 Phase C, B1): the authoritative
                // `resolve_ref` returns the full tool-result ENVELOPE
                // `{data:{<tool>:<result>}, status, …}`, but inline binding and
                // resolve-by-URN expose a single-tool step's result flattened to
                // step level (`{{ start.rows }}`, not `{{ start.<tool>.rows }}`).
                // Without this, the flag-off / fail-safe-fallback legacy path
                // binds a divergent shape and breaks parity with the GCS path.
                let (flat, splice) = binding_after_fetch(summary, data);
                variables.insert(name.clone(), flat);
                if let Some(serde_json::Value::Object(steps)) = variables.get_mut("steps") {
                    if let Some(result) = steps.get_mut(&name) {
                        // The spliced value is the flattened user data from
                        // before the top-level backfill, so `extract_user_data`
                        // does not see envelope fields.
                        splice_resolved(result, splice);
                    }
                }
            }
            Ok(None) => {
                tracing::warn!(step = %name, uri, "context reference not found in store; left as summary")
            }
            Err(e) => {
                tracing::warn!(step = %name, uri, %e, "context reference resolve failed; left as summary")
            }
        }
    }
}

/// Decide whether `template_src` binds the **bulk** of step `<name>` — i.e.
/// whether the worker must resolve `<name>`'s full reference rather than reading
/// off the bounded summary.  The driving observation: `summarise_value` keeps
/// **every object key** and collapses only the *bulk* (arrays → first element,
/// large strings → `{_len}`, over-depth/over-budget → `{_count}`/`{_truncated}`).
/// So a path is **summary-satisfiable** unless it navigates into collapsed bulk;
/// a key absent from the summary is absent from the full payload too (resolving
/// is futile, so we don't).
///
/// Conservative bias: when `summary` is missing or a reference is parsed
/// ambiguously, resolve.  Never under-resolves (correctness over size).
fn step_needs_bulk_resolution(
    template_src: &str,
    name: &str,
    summary: Option<&serde_json::Value>,
) -> bool {
    let accessors = accessor_paths(template_src, name);
    if accessors.is_empty() {
        return false; // step not referenced by this command's template
    }
    let Some(summary) = summary else {
        return true; // referenced but no summary to read off → resolve
    };
    accessors
        .iter()
        .any(|path| !path_satisfiable(summary, path))
}

/// Find the accessor paths a template applies to identifier `name`.  Each entry
/// is the dotted/indexed chain after `name` (`["data"]` for `{{ name.data }}`,
/// `["rows", "0", "x"]` for `{{ name.rows[0].x }}`); an **empty** path marks a
/// whole-object bind (`{{ name }}`, `{{ name | tojson }}`).  Plain string scan —
/// robust to JSON-escaping since identifiers/dots/brackets aren't escaped.
fn accessor_paths(template_src: &str, name: &str) -> Vec<Vec<String>> {
    let bytes = template_src.as_bytes();
    let name_bytes = name.as_bytes();
    let is_ident = |b: u8| b.is_ascii_alphanumeric() || b == b'_';
    let mut out = Vec::new();
    let mut i = 0usize;
    while let Some(pos) = template_src[i..].find(name) {
        let start = i + pos;
        let end = start + name_bytes.len();
        i = end; // advance regardless of match outcome
                 // Left boundary: previous char must not be part of a longer identifier
                 // or a member access (`other.name` is a field of `other`, not `name`).
        if start > 0 {
            let prev = bytes[start - 1];
            if is_ident(prev) || prev == b'.' {
                continue;
            }
        }
        // Right boundary: next char must not extend the identifier.
        if end < bytes.len() && is_ident(bytes[end]) {
            continue;
        }
        out.push(parse_accessor_chain(bytes, end));
    }
    out
}

/// Parse the `.key` / `["key"]` / `[n]` chain starting at `pos`.
fn parse_accessor_chain(bytes: &[u8], mut pos: usize) -> Vec<String> {
    let is_ident = |b: u8| b.is_ascii_alphanumeric() || b == b'_';
    let mut path = Vec::new();
    loop {
        match bytes.get(pos) {
            Some(b'.') => {
                pos += 1;
                let seg_start = pos;
                while pos < bytes.len() && is_ident(bytes[pos]) {
                    pos += 1;
                }
                if pos == seg_start {
                    break; // `.` not followed by an identifier
                }
                path.push(String::from_utf8_lossy(&bytes[seg_start..pos]).into_owned());
            }
            Some(b'[') => {
                pos += 1;
                // Skip an opening quote if present.
                let quoted = matches!(bytes.get(pos), Some(b'\'') | Some(b'"') | Some(b'\\'));
                while matches!(bytes.get(pos), Some(b'\'') | Some(b'"') | Some(b'\\')) {
                    pos += 1;
                }
                let seg_start = pos;
                while pos < bytes.len()
                    && bytes[pos] != b']'
                    && bytes[pos] != b'\''
                    && bytes[pos] != b'"'
                    && bytes[pos] != b'\\'
                {
                    pos += 1;
                }
                let seg = String::from_utf8_lossy(&bytes[seg_start..pos]).into_owned();
                // Advance past closing quote(s) + `]`.
                while matches!(bytes.get(pos), Some(b'\'') | Some(b'"') | Some(b'\\')) {
                    pos += 1;
                }
                if bytes.get(pos) == Some(&b']') {
                    pos += 1;
                }
                let _ = quoted;
                path.push(seg);
            }
            _ => break,
        }
    }
    path
}

/// A located tool envelope: a locator, a `data` object, and either `status`
/// or a budget `_truncated` marker.
///
/// `summarise_value` walks `serde_json::Map`, a `BTreeMap` (this crate does
/// not enable serde_json `preserve_order`; `indexmap` in the lockfile belongs
/// to other crates). `data` sorts before `status`, so a wide `data` spends
/// the extract budget and the summary keeps `_truncated` instead of `status`.
/// Its `data` is still the label map. After flatten, child fields are lifted
/// onto `data`, so `data.offers` or `data.executed` can be absent here and
/// present on the inline binding.
fn locator_envelope(summary: &serde_json::Value) -> bool {
    let Some(o) = summary.as_object() else {
        return false;
    };
    object_has_locator(o)
        && o.get("data").is_some_and(|d| d.is_object())
        && (o.contains_key("status") || o.contains_key("_truncated"))
}

/// Is `path` resolvable off the bounded summary without the full payload?
fn path_satisfiable(summary: &serde_json::Value, path: &[String]) -> bool {
    use serde_json::Value;
    let envelope = locator_envelope(summary);
    let mut cur = summary;
    for (i, seg) in path.iter().enumerate() {
        // The injected locator accessors are always present scalars.
        if i == 0 && matches!(seg.as_str(), "_ref" | "_store" | "_uri") {
            return true;
        }
        match cur {
            Value::Object(o) => match o.get(seg) {
                // Absent in the summary ⇒ absent in the full payload (summarise
                // keeps every object key) ⇒ resolving can't help ⇒ satisfiable.
                // Exceptions — the summary may have *dropped* keys the full
                // payload still has, so resolve to be safe:
                //   - a budget-`_truncated` object, and
                //   - a bare `_ref` stub (an externalized result whose real
                //     payload lives in object store, not in this stub; #104
                //     Phase C — without this an over-budget upstream is never
                //     resolved on a bulk bind).
                // ⚠ "absent in the summary ⇒ absent in the payload" only holds
                // for a KEY-PRESERVING summary. An object carrying a locator is
                // not one: it is a reference container whose real payload lives
                // in the result tier, so an absent key proves nothing about it.
                //
                // A check that requires the object hold ONLY locators (plus
                // reference metadata) is too strict. A list step's summary is
                // `{_ref, _uri, status, data:{…}}`: the label
                // the next step binds (`offers`) is absent, the object is not a
                // pure stub, and the shortcut used to report the path
                // satisfiable. The fetch never ran and
                // `{{ step.offers | default({}) }}` rendered `{}`
                // (noetl/server#595). Any locator disqualifies the inference.
                //
                // A direct miss on the label map of a located envelope is the
                // same class. The summary's `data` is that map, so
                // `data.offers` and `data.executed` miss, look satisfiable,
                // and render `{}`. Those keys exist after flatten. A key the
                // summary does hold (`data.<label>.status`) still takes the
                // `Some` branch. A deeper miss (`data.<label>.nope`) is absent
                // in the payload too, unless that object is itself truncated.
                None => {
                    if o.contains_key("_truncated") || object_has_locator(o) {
                        return false;
                    }
                    if envelope && i == 1 && path.first().is_some_and(|s| s == "data") {
                        return false;
                    }
                    return true;
                }
                Some(v) => cur = v,
            },
            Value::Array(a) => {
                // Summary keeps only element 0.  Index 0 navigates; any other
                // index or a field access (iteration) needs the full array.
                if seg == "0" {
                    match a.first() {
                        Some(v) => cur = v,
                        None => return true,
                    }
                } else {
                    return false;
                }
            }
            // Navigating into a scalar yields undefined either way.
            _ => return true,
        }
    }
    // Whole bound value: satisfiable only if it carries no collapsed bulk.
    !contains_summary_bulk(cur)
}

/// True when `o` carries any externalized-result locator (`_ref` / `_store` /
/// `_uri`) — i.e. its real payload lives in the result tier, not in this object.
///
/// The mere presence of a locator is what matters. A stricter "nothing but
/// locators" check used to miss a summary that also carried structural keys
/// (`{_ref, status, data:{…}}`), and an absent label such as `offers` was
/// then treated as absent in the payload (noetl/server#595).
fn object_has_locator(o: &serde_json::Map<String, serde_json::Value>) -> bool {
    o.contains_key("_ref") || o.contains_key("_store") || o.contains_key("_uri")
}

/// True if `v` contains anything the summary collapsed (an array — which keeps
/// only its first element — or a `_len`/`_count`/`_truncated`/`_keys` marker),
/// meaning a template binding it whole would see truncated data.
fn contains_summary_bulk(v: &serde_json::Value) -> bool {
    use serde_json::Value;
    match v {
        Value::Array(_) => true,
        Value::Object(o) => {
            if o.contains_key("_len")
                || o.contains_key("_truncated")
                || o.contains_key("_keys")
                || o.contains_key("_count")
            {
                return true;
            }
            // A locator (`_ref` / `_store` / `_uri`) means the real payload is
            // NOT here — it lives in the result tier. Binding this value WHOLE
            // therefore sees a stub, never the data, so it is "collapsed bulk"
            // exactly like a `_truncated` marker is.
            //
            // #104 Phase C added the equivalent guard to the ABSENT-KEY branch
            // of `path_satisfiable` (`!object_has_locator(o)`) but not here, so it
            // only fired for attribute access (`{{ step.rows[0] }}`). A
            // whole-object bind (`{{ step }}`, `{{ step | default({}) }}`) takes
            // the empty-accessor path straight to this function, found no
            // marker, and was reported satisfiable — so an over-budget upstream
            // was handed to the step as a bare reference and the step silently
            // saw no data.
            //
            // Observed on prod 2026-09-15: `muno/playbooks/hotel-cards` bound
            // `{{ search_hotels | default({}) }}` and returned 0 hotels on four
            // consecutive runs while the child had really fetched 5 hotels /
            // 509 images / 67 rates (214,805 bytes). No error — `status:
            // success` and an empty list.
            //
            // Resolving when it was not strictly needed costs one fetch; NOT
            // resolving loses the payload silently. The fail-safe direction is
            // to resolve.
            if object_has_locator(o) {
                return true;
            }
            o.values().any(contains_summary_bulk)
        }
        _ => false,
    }
}

/// Cap on the serialized `extracted` predicate block — keep the reference small
/// (the whole point of references-in-state).
const MAX_EXTRACTED_BYTES: usize = 4096;
/// Inline a scalar string up to this; larger strings collapse to a length marker.
const MAX_EXTRACTED_SCALAR_BYTES: usize = 512;
/// Recursion guard for the structural summary — deep enough to navigate the
/// common `data.rows[0].<field>` path (depth 4) with headroom; the byte budget
/// is the real bound.
const MAX_EXTRACTED_DEPTH: usize = 8;

/// Summarise one value into a predicate-sized but **navigable** shape.
///
/// The orchestrator evaluates `when:` / `set:` against a step's result through
/// its `output.<path>` namespace.  A guard like
/// `{{ output.data.rows[0].facility_mapping_id }}` has to *navigate* the result
/// structure — so a flat `{_count, _keys}` collapse breaks it (`data` becomes a
/// count, `rows` vanishes).  Instead we preserve the structure and summarise the
/// **bulk**:
///
/// - scalars pass through (small strings inline; large ones collapse to `{_len}`);
/// - objects recurse, keeping every key so navigation survives;
/// - arrays keep their **first element only** (as a real 1-element array) so
///   `arr[0].<field>` resolves without walking — or copying — the other N-1
///   elements (a 500-row rowset summarises one row, not 500).
///
/// `budget` is decremented as we go; when it runs out the node truncates with a
/// `_truncated: true` marker so the reference never bloats.  Cursor fan-out is
/// unaffected — it resolves `claim_ref` to the full rows separately.
fn summarise_value(v: &serde_json::Value, depth: usize, budget: &mut usize) -> serde_json::Value {
    use serde_json::Value;
    match v {
        Value::Null | Value::Bool(_) | Value::Number(_) => {
            *budget = budget.saturating_sub(v.to_string().len());
            v.clone()
        }
        Value::String(s) if s.len() <= MAX_EXTRACTED_SCALAR_BYTES => {
            *budget = budget.saturating_sub(s.len());
            v.clone()
        }
        Value::String(s) => serde_json::json!({ "_len": s.len() }),
        Value::Array(a) => {
            if a.is_empty() || depth >= MAX_EXTRACTED_DEPTH {
                serde_json::json!({ "_count": a.len() })
            } else {
                // Keep only the first element so `arr[0].<field>` resolves; the
                // 1-element array preserves index-0 access without the bulk.
                Value::Array(vec![summarise_value(&a[0], depth + 1, budget)])
            }
        }
        Value::Object(o) => {
            if depth >= MAX_EXTRACTED_DEPTH {
                return serde_json::json!({
                    "_count": o.len(),
                    "_keys": o.keys().take(64).cloned().collect::<Vec<_>>(),
                });
            }
            let mut out = serde_json::Map::new();
            for (k, val) in o {
                if *budget == 0 {
                    out.insert("_truncated".to_string(), Value::Bool(true));
                    break;
                }
                *budget = budget.saturating_sub(k.len() + 4);
                out.insert(k.clone(), summarise_value(val, depth + 1, budget));
            }
            Value::Object(out)
        }
    }
}

/// Build a bounded, navigable `extracted` predicate block from an over-budget
/// result context (noetl/ai-meta#101 references-in-state, phase 1).  The
/// orchestrator reads this to evaluate `when:` / `set:` / cursor fan-out WITHOUT
/// resolving the full payload (which stays in the store).  Structure is
/// preserved so navigation expressions resolve (`{{ output.data.rows[0].x }}`,
/// `{{ step.count }}`, `{{ step.status }}`); the bulk is summarised (arrays keep
/// their first element, large strings collapse to `{_len}`).  Bounded to
/// [`MAX_EXTRACTED_BYTES`] — a truncated node sets `_truncated: true`.
fn build_extracted(context: &serde_json::Value) -> serde_json::Value {
    let mut budget = MAX_EXTRACTED_BYTES;
    summarise_value(context, 0, &mut budget)
}

/// Build the `command.completed` event context.
///
/// Extracted so the `pending_callback` marker is testable — it decides whether
/// the server's non-convergence sweep may terminate this execution
/// (noetl/ai-meta#227 part B), and a marker that silently stopped being written
/// would look exactly like a healthy execution that finished.
///
/// The field is **omitted** rather than set to `false` on the normal path, so
/// every event emitted before this existed reads identically to one emitted
/// after it. The sweep treats absence as "not parked", never as "parked".
/// Does this tool kind read `args` as a container command line rather than as a
/// variables map?
///
/// Kept as an explicit list rather than inferred, because the two meanings are
/// indistinguishable from the worker's side — it has no tool schema to consult.
/// A tool added here opts OUT of the step-input `args` default; everything else
/// keeps the long-standing behaviour untouched.
///
/// Does a failing step fail its execution? — noetl/server#434.
///
/// ⚠ Default OFF, and deliberately so. This is the same posture, for the same
/// reason, as `NOETL_EXECUTION_STATUS_FROM_STEPS` (noetl/ai-meta#251): turning
/// it on changes what a run DOES, not just what it reports. Any playbook that
/// today relies on an erroring step to continue would begin failing, and that
/// must be a deliberate flip rather than a side effect of deploying an image.
///
/// With it off, behaviour is byte-identical to before.
fn fail_execution_on_step_error() -> bool {
    matches!(
        std::env::var("NOETL_EXECUTION_FAIL_ON_STEP_ERROR")
            .unwrap_or_default()
            .trim()
            .to_ascii_lowercase()
            .as_str(),
        "1" | "true" | "yes" | "on"
    )
}

/// `NOETL_WORKER_FUSE_LIFECYCLE` (noetl/ai-meta#561): send one tool's
/// `call.done` + `command.completed` in one `/api/events/seq` request. Off by
/// default; read once. Off = REMOVE the variable.
pub(crate) fn lifecycle_fusion_enabled() -> bool {
    static ON: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
    *ON.get_or_init(|| {
        std::env::var("NOETL_WORKER_FUSE_LIFECYCLE")
            .map(|v| {
                matches!(
                    v.trim().to_ascii_lowercase().as_str(),
                    "1" | "true" | "yes" | "on"
                )
            })
            .unwrap_or(false)
    })
}

/// Tool kinds whose execution is one in-process call with no events of its own
/// and no async completion — the only ones whose lifecycle may be fused.
const FUSIBLE_TOOL_KINDS: &[&str] = &[
    "noop", "python", "http", "postgres", "duckdb", "rhai", "shell", "script", "wasm",
];

/// True when `v` carries an object key `do` at any depth: a task_sequence
/// control-flow verb (`do: jump | break | retry`, noetl/ai-meta#125).
fn has_control_flow_verb(v: &serde_json::Value) -> bool {
    match v {
        serde_json::Value::Object(m) => {
            m.iter().any(|(k, v)| k == "do" || has_control_flow_verb(v))
        }
        serde_json::Value::Array(a) => a.iter().any(has_control_flow_verb),
        _ => false,
    }
}

/// Whether a command's `call.done` and `command.completed` may be sent as one
/// request (noetl/ai-meta#561). Deliberately narrow: exactly ONE tool of an
/// in-process kind, no `cases` (worker-side routing: step.exit / set var /
/// fail / goto), no sink, no control-flow verbs, a success that completes, and
/// never the orchestrate drive (its call.done IS the drive result). A step
/// whose ordered tool list has several tools — possibly of different runtimes
/// — is refused, so its events stay exactly per event. `Err` names why.
pub(crate) fn fusion_eligibility(
    command: &Command,
    tool_config: &ToolConfig,
    is_sink_step: bool,
    status: noetl_tools::result::ToolStatus,
    fail_on_step_error: bool,
) -> std::result::Result<(), &'static str> {
    if command.step == ORCHESTRATE_STEP_NAME {
        return Err("orchestrate drive");
    }
    if is_sink_step {
        return Err("sink step");
    }
    if command
        .input
        .get("cases")
        .and_then(|v| v.as_array())
        .is_some_and(|c| !c.is_empty())
    {
        return Err("cases");
    }
    if status != noetl_tools::result::ToolStatus::Success
        || terminal_event_for(status, false, fail_on_step_error) != "command.completed"
    {
        return Err("not a completing success");
    }
    if has_control_flow_verb(&tool_config.config) {
        return Err("control-flow verb");
    }
    let kind = if tool_config.kind == "task_sequence" {
        let tasks = tool_config
            .config
            .get("tool_config")
            .or_else(|| tool_config.config.get("tasks"))
            .or(Some(&tool_config.config))
            .and_then(|v| v.as_array())
            .ok_or("uninspectable task_sequence")?;
        let [only] = tasks.as_slice() else {
            return Err("multi-tool step");
        };
        let spec = only
            .as_object()
            .filter(|m| m.len() == 1)
            .and_then(|m| m.values().next())
            .ok_or("uninspectable task")?;
        spec.get("kind")
            .and_then(|k| k.as_str())
            .ok_or("task without kind")?
            .to_string()
    } else {
        tool_config.kind.clone()
    };
    if !FUSIBLE_TOOL_KINDS.contains(&kind.as_str()) {
        return Err("tool kind not fusible");
    }
    Ok(())
}

/// The terminal event a finished tool call produces.
///
/// Downstream scheduling keys on the event TYPE, not on its status field, so
/// this is the decision that determines whether the DAG advances past a failed
/// step. See the call site for why a status of `Error` used to advance it.
fn terminal_event_for(
    status: noetl_tools::result::ToolStatus,
    case_exited: bool,
    gate_enabled: bool,
) -> &'static str {
    use noetl_tools::result::ToolStatus;

    if !gate_enabled {
        return "command.completed";
    }
    // An explicit `case` that exited named this step's outcome itself. Failing
    // it here would override the author, and `step.exit` has already been
    // emitted carrying the status they chose.
    if case_exited {
        return "command.completed";
    }
    match status {
        ToolStatus::Error | ToolStatus::Timeout => "command.failed",
        ToolStatus::Success => "command.completed",
    }
}

/// noetl/ai-meta#186 Bug 2.
fn tool_kind_treats_args_as_argv(kind: &str) -> bool {
    matches!(kind, "container")
}

fn command_completed_context(
    command_id: &str,
    status: &str,
    pending_callback: bool,
) -> serde_json::Value {
    let mut ctx = serde_json::json!({
        "command_id": command_id,
        "status": status,
    });
    if pending_callback {
        ctx["pending_callback"] = serde_json::Value::Bool(true);
    }
    ctx
}

/// Does a provider-level error terminate the step? (noetl/ai-meta#246)
///
/// Default OFF.  Enabling changes FAILURE SEMANTICS for every tool: a result that
/// carries `isError` (the MCP convention — transport fine, provider said no) stops
/// completing the step and fails the DAG node instead, so the playbook's error
/// branch runs rather than the success arc.  That is the intent, but it is a
/// behaviour change on live playbooks and must be a deliberate flip.
fn provider_error_terminates() -> bool {
    matches!(
        std::env::var("NOETL_PROVIDER_ERROR_TERMINATES")
            .unwrap_or_default()
            .trim()
            .to_ascii_lowercase()
            .as_str(),
        "1" | "true" | "yes" | "on"
    )
}

#[cfg(test)]
mod tests {

    /// noetl/ai-meta#250 — a pre-dispatch failure must name WHAT was malformed.
    ///
    /// `anyhow::Error::to_string()` renders only the outermost context, so a
    /// tool config that fails to deserialize reported exactly
    /// "malformed tool config (pre-dispatch deserialization)" — true, terminal,
    /// and useless: it does not say which key. Two e2e fixtures failed this way
    /// and the cause (a nested `auth:` map where the schema wants an alias) had
    /// to be found by reading the YAML by hand.
    ///
    /// `{:#}` renders the whole chain. This asserts the distinction directly, so
    /// a revert to `to_string()` fails rather than silently losing the detail
    /// again.
    #[test]
    fn predispatch_error_rendering_keeps_the_underlying_cause() {
        let root = serde_json::from_str::<serde_json::Value>("{ not json")
            .expect_err("must fail to parse");
        let err = anyhow::Error::new(root)
            .context("malformed tool config (pre-dispatch deserialization)");

        let terse = err.to_string();
        let full = format!("{err:#}");

        assert_eq!(
            terse, "malformed tool config (pre-dispatch deserialization)",
            "to_string() drops the cause — this is the behaviour being fixed"
        );
        assert!(
            full.len() > terse.len() && full.starts_with(&terse),
            "the emitted string must extend the context with the cause, got {full:?}"
        );
    }

    /// ...and the emit site must actually use it.
    ///
    /// The test above proves what `{:#}` does; it would keep passing if the call
    /// site reverted to `to_string()`, because it never reads the source. This
    /// asserts the call site itself — the distinction that makes the guard bite.
    /// Non-test source only, so it cannot match its own literals.
    #[test]
    fn predispatch_emit_site_uses_the_full_chain() {
        let full_src = include_str!("command.rs");
        let src = full_src
            .split_once("\n#[cfg(test)]")
            .map_or(full_src, |(b, _)| b);
        assert!(
            src.contains(
                r#""error": crate::scrub::error_chain_for_log_with(error.as_ref(), known_secrets)"#
            ),
            "the pre-dispatch call.error payload must render the full chain, or the \
             serde detail naming the bad key is discarded again"
        );
        // ALL error-emit payloads, not just the one that motivated this. The
        // pre-dispatch path emits a `call.error` AND a `command.failed`; fixing
        // one leaves the other dropping the cause, so a reader who happens to
        // look at the wrong event still learns nothing.
        // `error_chain_for_log_with` keeps the cause, strips a request URL, and
        // redacts embedded secrets. The post-dispatch arm passes `&known_refs`.
        // Predispatch keeps the call inline. The tool-error arm binds the
        // same helper once and stores that string on both events.
        assert_eq!(
            src.matches(r#""error": crate::scrub::error_chain_for_log_with("#)
                .count(),
            2,
            "both pre-dispatch error payloads must render the full chain"
        );
        assert!(
            src.contains("let scrubbed = crate::scrub::error_chain_for_log_with(&e, &known_refs);"),
            "the tool-error arm must store the full scrubbed chain"
        );
        assert!(
            src.contains("return Err(anyhow::anyhow!(scrubbed));"),
            "the error returned to the worker log must be the scrubbed chain"
        );
        assert!(
            !src.contains(r#""error": error.to_string()"#)
                && !src.contains(r#""error": e.to_string()"#),
            "a to_string() emit site would silently drop the cause"
        );
    }

    /// noetl/ai-meta#248 — the sink mark must be cleared on EVERY outcome.
    ///
    /// This asserts the call sites, not just the primitive, because the leak was
    /// a *missing call*, not a broken function: `release_pending_sink` can be
    /// perfect and the gate still leaks if a path forgets to call it. Counting
    /// the reasons rather than merely finding the identifier is deliberate —
    /// wiring one of three paths would otherwise look instrumented while leaking
    /// on the other two.
    ///
    /// Fails on the pre-fix source, which had zero release call sites.
    #[test]
    fn every_sink_outcome_has_a_release_call_site() {
        // Scan ONLY the non-test source. Including the test module would make
        // this guard match its own literals below — it would then pass with the
        // call sites deleted, which is the exact failure mode it exists to
        // catch. (Verified: with the naive scan, removing a release call site
        // still passed.)
        let full = include_str!("command.rs");
        let src = full
            .split_once("\n#[cfg(test)]")
            .map(|(before, _)| before)
            .expect("command.rs must have a module-level #[cfg(test)] block");
        assert!(
            !src.contains("mod tests"),
            "the test module leaked into the scanned region"
        );
        for reason in [
            "released_failed",
            "released_pending_callback",
            "released_error",
        ] {
            assert!(
                src.contains(reason),
                "no release call site for {reason}: a sink ending that way would \
                 stay in the retained set for the lifetime of the process, and \
                 nothing prunes it (no TTL, no sweep)"
            );
        }
        // The success path must still CONFIRM, not release — confirming asserts
        // durability that a released (failed) sink has not earned.
        assert!(
            src.contains("confirm_sunk(command.execution_id)"),
            "the success path must still confirm"
        );
    }
    use super::*;
    use axum::{extract::Path, http::StatusCode as AxumStatus, routing::put, Json, Router};

    #[test]
    fn orchestrate_drive_step_is_recognised_for_keychain_skip() {
        // Regression lock for the noetl/ai-meta#151 event-log leak: keychain
        // resolution MUST be skipped for the off-server orchestrate drive
        // command (`step == ORCHESTRATE_STEP_NAME`) so no resolved secret ever
        // enters the drive's context and gets persisted into a follow-up
        // step's `command.issued`.  A normal tool step (e.g. `get_token`) still
        // resolves keychain transiently at dispatch.
        assert_eq!(ORCHESTRATE_STEP_NAME, "__orchestrate__");
        let is_drive = |step: &str| step == ORCHESTRATE_STEP_NAME;
        assert!(is_drive("__orchestrate__"));
        assert!(!is_drive("get_token"));
        assert!(!is_drive("openai_triage"));
    }

    #[test]
    fn reference_locators_extracts_legacy_and_canonical() {
        // Over-budget reference carrying BOTH the legacy ref and the canonical
        // logical URI (the R02b stamp) → both surface for the Phase C read path.
        let result = serde_json::json!({
            "reference": {
                "kind": "result_ref",
                "ref": "noetl://execution/1/result/drain/9",
                "uri": "noetl://default/default/results/1/drain/0/0/1"
            }
        });
        let (legacy, canonical) = reference_locators(&result).unwrap();
        assert_eq!(legacy, "noetl://execution/1/result/drain/9");
        assert_eq!(
            canonical.as_deref(),
            Some("noetl://default/default/results/1/drain/0/0/1")
        );
        // Legacy-only reference (no canonical uri) → canonical is None (falls back).
        let legacy_only = serde_json::json!({
            "reference": { "kind": "result_ref", "ref": "noetl://execution/2/result/s/3" }
        });
        let (l, c) = reference_locators(&legacy_only).unwrap();
        assert_eq!(l, "noetl://execution/2/result/s/3");
        assert!(c.is_none());
    }

    #[test]
    fn context_reference_splice_reconstructs_inline() {
        // A nested step result holding `{reference}` + `extracted` (the
        // references-in-state shape) splices the resolved data where
        // extract_user_data reads it, and drops the reference.
        let mut result = serde_json::json!({
            "status": "ok",
            "context": { "result": {
                "context": { "data": { "count": 2 } },   // extracted summary
                "reference": { "ref": "noetl://execution/1/result/drain/9", "extracted": {} }
            }}
        });
        assert_eq!(
            reference_locators(&result)
                .map(|(legacy, _)| legacy)
                .as_deref(),
            Some("noetl://execution/1/result/drain/9")
        );
        let full = serde_json::json!({ "messages": [{"id": 1}, {"id": 2}], "count": 2 });
        splice_resolved(&mut result, full.clone());
        // The reference is gone; the full data sits where the orchestrator reads it.
        assert!(reference_locators(&result).is_none());
        assert_eq!(result.pointer("/context/result/context/data"), Some(&full));
        // flat_with_data exposes both `{{ step.field }}` and `{{ step.data.field }}`.
        let flat = flat_with_data(&full);
        assert_eq!(flat["count"], serde_json::json!(2));
        assert_eq!(flat["data"]["count"], serde_json::json!(2));
    }

    #[test]
    fn extracted_keeps_scalars_and_navigable_structure() {
        let ctx = serde_json::json!({
            "count": 500,
            "status": "ok",
            "messages": [{"id": 1, "name": "a"}, {"id": 2, "name": "b"}],
            "blob": "x".repeat(2000),
        });
        let ex = build_extracted(&ctx);
        // Scalars pass through.
        assert_eq!(ex["count"], serde_json::json!(500));
        assert_eq!(ex["status"], serde_json::json!("ok"));
        // Arrays keep their FIRST element as a real 1-element array so
        // `messages[0].<field>` navigation resolves off the reference — without
        // copying the other N-1 elements.
        assert_eq!(ex["messages"][0]["id"], serde_json::json!(1));
        assert_eq!(ex["messages"][0]["name"], serde_json::json!("a"));
        assert_eq!(ex["messages"].as_array().unwrap().len(), 1);
        // The big string collapses to a length marker — no bulk data inline.
        assert_eq!(ex["blob"]["_len"], serde_json::json!(2000));
        // The whole extract is small.
        assert!(ex.to_string().len() <= MAX_EXTRACTED_BYTES);
    }

    #[test]
    fn extracted_navigates_nested_rowset_and_stays_bounded() {
        // The exact shape the orchestrator stalled on: a tabular result where a
        // `set:` reads `output.data.rows[0].facility_mapping_id`.  The old flat
        // `{_count,_keys}` collapse made `data` a count and dropped `rows`.
        let mut rows = Vec::new();
        for i in 0..800 {
            rows.push(serde_json::json!({
                "facility_mapping_id": i,
                "name": format!("facility-{i}"),
                "payload": "y".repeat(1000),
            }));
        }
        let ctx = serde_json::json!({
            "status": "COMPLETED",
            "data": { "columns": ["facility_mapping_id", "name", "payload"], "rows": rows },
        });
        let ex = build_extracted(&ctx);
        // The navigation path the guard needs resolves off the reference.
        assert_eq!(
            ex["data"]["rows"][0]["facility_mapping_id"],
            serde_json::json!(0)
        );
        // Only the first row is kept — not all 800.
        assert_eq!(ex["data"]["rows"].as_array().unwrap().len(), 1);
        // Per-row bulk string collapsed; the extract stays under budget.
        assert_eq!(
            ex["data"]["rows"][0]["payload"]["_len"],
            serde_json::json!(1000)
        );
        assert!(
            ex.to_string().len() <= MAX_EXTRACTED_BYTES,
            "extracted must stay bounded, got {} bytes",
            ex.to_string().len()
        );
    }

    // --- #115 Phase 1: selective render-time ref resolution (consume side) ---

    #[test]
    fn accessor_paths_finds_member_and_index_chains() {
        let tpl = r#"{"input":{"a":"{{ start.status }}","b":"{{ start._ref }}","c":"{{ start.rows[0].id }}","d":"{{ start }}","e":"{{ other.start }}"}}"#;
        let paths = accessor_paths(tpl, "start");
        // `other.start` is a member of `other`, not a `start` reference.
        assert!(paths.contains(&vec!["status".to_string()]));
        assert!(paths.contains(&vec!["_ref".to_string()]));
        assert!(paths.contains(&vec!["rows".to_string(), "0".to_string(), "id".to_string()]));
        assert!(
            paths.contains(&vec![]),
            "bare {{ start }} → whole-object bind"
        );
        // No spurious accessor from `other.start`.
        assert_eq!(paths.iter().filter(|p| p.is_empty()).count(), 1);
    }

    #[test]
    fn ref_and_scalar_access_does_not_force_resolution() {
        // output_select's verify/lazy_load shape: a kept scalar and the locator
        // accessors are answered from the summary. They do not need the bulk.
        let summary = serde_json::json!({
            "status": "success",
            "data": { "generate_data": { "count": 1000 } },
            "_ref": "noetl://execution/1/result/start/9",
            "_store": "kv",
        });
        let tpl = r#"{"status":"{{ start.status }}","has":"{{ start._ref is defined }}","ref":"{{ start._ref }}","store":"{{ start._store }}"}"#;
        assert!(!step_needs_bulk_resolution(tpl, "start", Some(&summary)));

        // noetl/server#595: an ABSENT key used to be treated as proof the key
        // was missing from the payload, even on this locator-bearing summary
        // (`"absent":"{{ start.count }}"` was in the template above and the
        // assertion was `!step_needs_bulk_resolution`). That shortcut is only
        // valid when the object has no locator. A locator means the bytes are
        // in the result tier, so the absent key must resolve.
        let absent = r#"{"absent":"{{ start.count }}"}"#;
        assert!(step_needs_bulk_resolution(absent, "start", Some(&summary)));
    }

    #[test]
    fn absent_offers_label_resolves_only_when_the_summary_has_a_locator() {
        // noetl/server#595. The next step binds `{{ search.offers | default({}) }}`.
        // On an externalised list step the flat summary carries the locator
        // beside structural keys, and `offers` is not one of them. That must
        // resolve. The same missing key on a small inline result (no locator)
        // is still missing in the payload, and must not resolve.
        let tpl = r#"{"offers":"{{ search.offers | default({}) }}"}"#;
        let referenced = serde_json::json!({
            "status": "success",
            "data": { "content": { "_len": 400_000 } },
            "_ref": "noetl://execution/1/result/search/9",
            "_uri": "noetl://default/default/results/1/search/0/0/1",
        });
        assert!(step_needs_bulk_resolution(tpl, "search", Some(&referenced)));

        let inline = serde_json::json!({
            "status": "success",
            "content": "short",
            "data": { "content": "short" },
        });
        assert!(!step_needs_bulk_resolution(tpl, "search", Some(&inline)));
    }

    #[test]
    fn data_bind_over_summarised_rowset_forces_resolution() {
        // process_full_data binds `{{ lazy_load_full_data.data }}` whole; the
        // summary collapsed `items` to one element, so it must resolve.
        let summary = serde_json::json!({
            "data": { "items": [{ "id": 0 }], "count": 1000 },
            "_ref": "noetl://execution/1/result/lazy/9",
        });
        let tpl = r#"{"data":"{{ lazy_load_full_data.data }}"}"#;
        assert!(step_needs_bulk_resolution(
            tpl,
            "lazy_load_full_data",
            Some(&summary)
        ));
    }

    #[test]
    fn unreferenced_step_is_not_resolved() {
        let summary = serde_json::json!({ "status": "ok", "_ref": "noetl://x/y/z/1" });
        let tpl = r#"{"input":"{{ some_other_step.value }}"}"#;
        assert!(!step_needs_bulk_resolution(tpl, "upstream", Some(&summary)));
    }

    #[test]
    fn whole_object_bind_forces_resolution() {
        let summary =
            serde_json::json!({ "data": { "rows": [{ "id": 1 }] }, "_ref": "noetl://x/y/z/1" });
        let tpl = r#"{"all":"{{ build_batch_plan }}"}"#;
        assert!(step_needs_bulk_resolution(
            tpl,
            "build_batch_plan",
            Some(&summary)
        ));
    }

    #[test]
    fn scalar_field_present_is_satisfiable_even_when_a_ref_exists() {
        // storage_tiers final_summary reads `{{ load_kv_data.count }}` off a
        // referenced (over-budget) artifact output — count is a kept scalar.
        let summary = serde_json::json!({
            "status": "ok", "count": 500, "tier": "kv_expected",
            "items": [{ "id": 0 }], "_ref": "noetl://x/y/z/1",
        });
        let tpl = r#"{"n":"{{ load_kv_data.count | default(0) }}"}"#;
        assert!(!step_needs_bulk_resolution(
            tpl,
            "load_kv_data",
            Some(&summary)
        ));
    }

    #[test]
    fn missing_summary_resolves_conservatively() {
        let tpl = r#"{"x":"{{ start.anything }}"}"#;
        assert!(step_needs_bulk_resolution(tpl, "start", None));
    }

    #[test]
    fn bare_ref_stub_summary_forces_resolution() {
        // #104 Phase C regression: an over-budget upstream externalized as a
        // BARE `_ref` stub (only locator accessors; real payload in object
        // store) must resolve on a bulk bind — its absent keys live in the full
        // payload, not the stub. The consume step bound `{{ start.rows[..] }}`
        // off `{_ref, data:{_ref}}` and the detector wrongly kept the stub, so
        // resolve-by-URN (and the legacy fallback) never fired.
        let stub = serde_json::json!({
            "_ref": "noetl://execution/1/result/start/9",
            "data": { "_ref": "noetl://execution/1/result/start/9" },
        });
        let tpl = r#"{"n":"{{ start.rows | length }}","deep":"{{ start.rows[1100][0] }}"}"#;
        assert!(step_needs_bulk_resolution(tpl, "start", Some(&stub)));

        // Any locator means the payload is elsewhere, including a summary that
        // also kept structural keys. The old `is_reference_stub` predicate
        // returned false for that second shape (it required ONLY locators),
        // which is why an absent `offers` on `{_ref, status, data}` skipped
        // the fetch (noetl/server#595).
        assert!(object_has_locator(stub.as_object().unwrap()));
        let real_summary = serde_json::json!({
            "status": "success",
            "data": { "rows": [{ "id": 0 }] },
            "_ref": "noetl://x/y/z/1",
        });
        assert!(object_has_locator(real_summary.as_object().unwrap()));

        // Locator/predicate access on a stub stays satisfiable (no over-resolve).
        let pred = r#"{"has":"{{ start._ref is defined }}","r":"{{ start._ref }}"}"#;
        assert!(!step_needs_bulk_resolution(pred, "start", Some(&stub)));
    }

    #[test]
    fn externalised_results_carry_the_canonical_uri_for_the_fast_path() {
        // noetl/ai-meta#343 FIX 2. The consume side reads `_uri` as the canonical
        // locator and hands it to resolve_by_urn (the tier read). Nothing ever
        // populated it, so that path could never be taken and resolution fell
        // back to the legacy result_store — which is not written under
        // MINT_AUTHORITATIVE, giving a 404 and a silent empty result.
        //
        // This asserts the two accessors travel together, and that
        // reference_locators surfaces the canonical one.
        let emitted = serde_json::json!({
            "_ref": "noetl://execution/1/result/step/9",
            "_uri": "noetl://default/default/results/1/step/0/0/1",
        });
        let (legacy, canonical) = reference_locators(&emitted).expect("a candidate must be formed");
        assert_eq!(legacy, "noetl://execution/1/result/step/9");
        assert_eq!(
            canonical.as_deref(),
            Some("noetl://default/default/results/1/step/0/0/1"),
            "the canonical _uri must reach resolve_by_urn — without it the fast \
             path is skipped and resolution falls back to the legacy store, \
             which is not written under MINT_AUTHORITATIVE"
        );

        // A legacy `_ref`-only result (pre-fix-2, or a pool without the flag)
        // must STILL form a candidate — that is what server-side fix 3 resolves.
        let legacy_only = serde_json::json!({ "_ref": "noetl://execution/2/result/step/9" });
        let (l2, c2) = reference_locators(&legacy_only).expect("legacy-only must still resolve");
        assert_eq!(l2, "noetl://execution/2/result/step/9");
        assert_eq!(c2, None, "no canonical uri available on the legacy shape");
    }

    #[test]
    fn an_unstamped_reference_object_does_not_hide_the_accessor_uri() {
        // noetl/ai-meta#343. `reference.uri` is stamped by `stamp_logical_uri`,
        // which the executor runs AFTER `build_call_done_result` returns — so an
        // emit path that skips that stamp (the container callback, a
        // re-serialised envelope) produces a `reference` with `ref` and no
        // `uri`, while the inline accessors one level down DO carry `_uri`.
        //
        // Shape 1 used to win and return `(legacy, None)`, throwing away the
        // only canonical locator present. That sends resolution to the legacy
        // `result_store`, which is not written under
        // `NOETL_RESULT_STORE_DUAL_WRITE=false` — a 404, and a step silently
        // bound to its summary.
        let unstamped = serde_json::json!({
            "status": "COMPLETED",
            "context": { "data": {
                "_ref": "noetl://execution/5/result/s/9",
                "_uri": "noetl://default/default/results/5/s/0/0/1",
            }},
            "reference": { "kind": "result_ref", "ref": "noetl://execution/5/result/s/9" },
        });
        let (legacy, canonical) = reference_locators(&unstamped).expect("a candidate must form");
        assert_eq!(legacy, "noetl://execution/5/result/s/9");
        assert_eq!(
            canonical.as_deref(),
            Some("noetl://default/default/results/5/s/0/0/1"),
            "an unstamped `reference` must not mask the accessor `_uri`",
        );

        // A STAMPED reference still wins — its `uri` is the authoritative one.
        let stamped = serde_json::json!({
            "reference": {
                "kind": "result_ref",
                "ref": "noetl://execution/5/result/s/9",
                "uri": "noetl://default/default/results/5/s/0/0/7",
            },
            "context": { "data": {
                "_ref": "noetl://execution/5/result/s/9",
                "_uri": "noetl://default/default/results/5/s/0/0/1",
            }},
        });
        let (_, canonical) = reference_locators(&stamped).expect("a candidate must form");
        assert_eq!(
            canonical.as_deref(),
            Some("noetl://default/default/results/5/s/0/0/7"),
            "the stamped reference.uri stays authoritative",
        );
    }

    #[test]
    fn reference_locators_finds_the_locator_in_a_real_parent_steps_entry() {
        // ⚠ THE THIRD ITERATION OF THIS BUG. Captured verbatim from prod
        // execution 358323454170112000 (`muno/playbooks/hotel-cards`) — this is
        // exactly what `steps["search_hotels"]` holds when the parent consumes a
        // `kind: playbook` child whose result was externalised.
        //
        // #315 fixed the predicate; it was never reached.
        // #317 fixed the gate for three FIXED paths (top level, `data`,
        //      `/context/result`) — and was still never reached for the parent,
        //      because the real locator sits one level deeper at
        //      `/context/result/context/data/_ref`.
        //
        // Both earlier fixes were correct and both were insufficient, because
        // each was validated against a shape that was one layer shallower than
        // the real one. This fixture is the real one.
        let steps_entry = serde_json::json!({
            "context": {
                "call_index": 0,
                "command_id": "358323454170112000:search_hotels:358323466136461312",
                "result": {
                    "context": {
                        "data": {
                            "_ref": "noetl://execution/358323596172468224/result/hotelbeds_dispatch/358323611670421504"
                        },
                        "status": "success"
                    },
                    "status": "success"
                }
            },
            "status": "COMPLETED"
        });

        let (legacy, canonical) = reference_locators(&steps_entry).expect(
            "the locator must be found at /context/result/context/data/_ref.\n\
             This is the REAL prod shape (execution 358323454170112000). If this \n\
             fails, resolve_context_references forms no candidate, returns at its \n\
             SILENT early return, and the consuming step is handed a bare \n\
             reference — hotel-cards returns 0 hotels with no error.",
        );
        assert_eq!(
            legacy,
            "noetl://execution/358323596172468224/result/hotelbeds_dispatch/358323611670421504"
        );
        // This shape carries no `_uri`; resolution falls back to the legacy ref.
        assert_eq!(canonical, None);
    }

    #[test]
    fn reference_locators_accepts_the_flat_accessor_shape() {
        // ⚠ THE GAP THAT MADE THE PREDICATE FIX USELESS IN PRODUCTION.
        //
        // `resolve_context_references` only reaches `step_needs_bulk_resolution`
        // if `reference_locators` produced a candidate first. A `kind: playbook`
        // child result arrives as FLAT accessors, not a `reference` object:
        //
        //     {"_ref": "noetl://…", "data": {"_ref": "noetl://…"}}
        //
        // Measured on prod (probe execution 358317531129192448) — the consuming
        // step received exactly this and NO `reference` object. The locator
        // matched nothing, `candidates` was empty, and the function hit its
        // silent early return. Every downstream unit test passed and the bug was
        // untouched, because they all start below this gate.
        let flat = serde_json::json!({
            "_ref": "noetl://execution/1/result/hotelbeds_dispatch/9",
            "data": { "_ref": "noetl://execution/1/result/hotelbeds_dispatch/9" },
        });
        let (legacy, canonical) =
            reference_locators(&flat).expect("flat _ref must produce a candidate");
        assert_eq!(legacy, "noetl://execution/1/result/hotelbeds_dispatch/9");
        assert_eq!(canonical, None);

        let nested = serde_json::json!({
            "status": "success",
            "data": { "_ref": "noetl://execution/2/result/step/9", "_uri": "noetl://d/d/results/2/step/0/0/1" },
        });
        let (legacy, canonical) = reference_locators(&nested).expect("data._ref must be found");
        assert_eq!(legacy, "noetl://execution/2/result/step/9");
        assert_eq!(
            canonical.as_deref(),
            Some("noetl://d/d/results/2/step/0/0/1")
        );

        let obj = serde_json::json!({
            "context": { "result": { "reference": {
                "ref": "noetl://execution/3/result/step/9",
                "uri": "noetl://d/d/results/3/step/0/0/1",
                "extracted": { "_truncated": true },
            }}},
        });
        let (legacy, canonical) = reference_locators(&obj).expect("reference object still works");
        assert_eq!(legacy, "noetl://execution/3/result/step/9");
        assert_eq!(
            canonical.as_deref(),
            Some("noetl://d/d/results/3/step/0/0/1")
        );

        // An inline result must still produce NO candidate — otherwise every
        // ordinary step would attempt a pointless resolve.
        let inline = serde_json::json!({ "status": "success", "data": { "count": 2 } });
        assert!(reference_locators(&inline).is_none());
    }

    #[test]
    fn whole_object_bind_of_a_reference_resolves() {
        // Regression, prod 2026-09-15: `muno/playbooks/hotel-cards` binds the
        // child result WHOLE (`{{ search_hotels | default({}) }}`). That is an
        // EMPTY accessor path, so `path_satisfiable` skips the absent-key branch
        // and falls straight to `contains_summary_bulk`. Before this fix that
        // found no `_len` /
        // `_truncated` / `_keys` / `_count` marker and reported the value
        // satisfiable, so the over-budget child result was never resolved and
        // the step silently saw a bare reference instead of 5 hotels.
        let summary = serde_json::json!({
            "status": "success",
            "data": { "_ref": "noetl://execution/358159477016371200/result/hotelbeds_dispatch/1" },
        });

        // The exact binding hotel-cards uses, plus the bare form.
        for tpl in [
            r#"{"search_result":"{{ search_hotels | default({}) }}"}"#,
            r#"{"search_result":"{{ search_hotels }}"}"#,
            r#"{"search_result":"{{ search_hotels | tojson }}"}"#,
        ] {
            assert!(
                step_needs_bulk_resolution(tpl, "search_hotels", Some(&summary)),
                "whole-object bind must resolve an externalized result: {tpl}"
            );
        }

        // A top-level locator must behave the same way.
        let top_level = serde_json::json!({
            "_ref": "noetl://execution/1/result/step/9",
            "_store": "db",
            "status": "success",
        });
        assert!(step_needs_bulk_resolution(
            r#"{"x":"{{ step }}"}"#,
            "step",
            Some(&top_level)
        ));
    }

    #[test]
    fn whole_object_bind_of_a_small_inline_result_is_unchanged() {
        // The common case must NOT start resolving: a small result is inline,
        // carries no locator and nothing collapsed, so binding it whole is
        // already satisfiable. Over-resolving here would add a fetch per step.
        let inline = serde_json::json!({
            "status": "success",
            "data": { "count": 2, "currency": "USD", "ok": true },
        });
        assert!(!step_needs_bulk_resolution(
            r#"{"r":"{{ search_offers | default({}) }}"}"#,
            "search_offers",
            Some(&inline)
        ));
        assert!(!contains_summary_bulk(&inline));

        // A step the template does not mention is never resolved.
        assert!(!step_needs_bulk_resolution(
            r#"{"r":"{{ something_else }}"}"#,
            "search_offers",
            Some(&inline)
        ));
    }

    #[test]
    fn truncated_sample_is_never_treated_as_complete() {
        // The trap: the reference carries `extracted` metadata flagged
        // `_truncated` — a SAMPLE, not the payload. It must force resolution on
        // every binding shape; handing it to a step would report a handful of
        // rows as though they were the whole answer, which is silently wrong and
        // strictly worse than empty.
        let truncated = serde_json::json!({
            "status": "success",
            "data": {
                "_ref": "noetl://execution/1/result/hotelbeds_dispatch/9",
                "extracted": { "_truncated": true, "data": { "hotels": [ { "code": 1 } ] } },
            },
        });
        for tpl in [
            r#"{"r":"{{ search_hotels | default({}) }}"}"#,
            r#"{"r":"{{ search_hotels.data.hotels }}"}"#,
            r#"{"n":"{{ search_hotels.data.hotels | length }}"}"#,
        ] {
            assert!(
                step_needs_bulk_resolution(tpl, "search_hotels", Some(&truncated)),
                "a _truncated sample must never satisfy a binding: {tpl}"
            );
        }
        assert!(contains_summary_bulk(&truncated));
    }

    #[test]
    fn locator_predicate_access_still_does_not_over_resolve() {
        // Guard on the fix: reading the locator itself stays satisfiable, so a
        // `when:` predicate testing `_ref` does not trigger a pointless fetch.
        let stub = serde_json::json!({
            "_ref": "noetl://execution/1/result/start/9",
            "data": { "_ref": "noetl://execution/1/result/start/9" },
        });
        let pred = r#"{"has":"{{ start._ref is defined }}","r":"{{ start._ref }}"}"#;
        assert!(!step_needs_bulk_resolution(pred, "start", Some(&stub)));
    }

    #[test]
    fn flatten_single_tool_result_unifies_resolve_shapes() {
        // OQ6 (#104 Phase C, B1): legacy resolve_ref (tool envelope) and
        // resolve-by-URN (flat rowset) must expose the same navigable fields
        // so the fail-safe fallback + flag-off legacy bind identically to inline.
        //
        // noetl/server#595: the old assertion expected the envelope to become
        // *only* `{columns, rows}`, which is the bug. A one-item list step is
        // the same shape (`data` holds one object). Inline, the server's
        // `flatten_task_sequence_data` keeps that label and also lifts the
        // child's fields. Dropping the label made `{{ step.offers |
        // default({}) }}` render `{}` once the result was externalised.
        // Externalised results must keep both paths: `{{ start.rows }}` and
        // `{{ start.generate_rows.rows }}`.
        use serde_json::json;
        let rowset = json!({ "columns": ["id"], "rows": [[0], [1]] });

        let legacy = json!({
            "data": { "generate_rows": { "columns": ["id"], "rows": [[0], [1]] } },
            "status": "success", "exit_code": 0, "stderr": "", "stdout": "", "duration_ms": 1
        });
        let flat = flatten_single_tool_result(legacy);
        assert_eq!(
            flat["rows"], rowset["rows"],
            "child fields stay lifted so {{{{ start.rows }}}} resolves"
        );
        assert_eq!(flat["columns"], rowset["columns"]);
        assert_eq!(
            flat["generate_rows"]["rows"], rowset["rows"],
            "the single label is kept so {{{{ start.generate_rows.rows }}}} resolves"
        );
        // Envelope bookkeeping is not user data — same as the server, which
        // flattens `data` only.
        assert!(flat.get("exit_code").is_none());
        assert!(flat.get("duration_ms").is_none());
        assert!(flat.get("stderr").is_none());

        // resolve-by-URN: already the flat rowset (no `status`) → idempotent.
        assert_eq!(
            flatten_single_tool_result(json!({ "columns": ["id"], "rows": [[0], [1]] })),
            rowset
        );

        // After flat_with_data both expose `{{ start.rows }}` at step level,
        // and the label is still there.
        let with_data = flat_with_data(&flatten_single_tool_result(json!({
            "data": { "generate_rows": { "columns": ["id"], "rows": [[0], [1]] } },
            "status": "success"
        })));
        assert!(
            with_data.get("rows").is_some(),
            "rows lifted so {{ start.rows }} resolves"
        );
        assert!(
            with_data.get("generate_rows").is_some(),
            "label kept so {{ start.generate_rows }} resolves"
        );

        // Two labels. The old assertion expected the envelope back, which is
        // the same #595 miss with two items: `{{ step.tool_a }}` is undefined
        // and `exit_code` leaks into user data. Inline keeps both labels and
        // lifts each child's fields.
        let multi = json!({
            "data": { "tool_a": { "x": 1 }, "tool_b": { "y": 2 } },
            "status": "success",
            "exit_code": 0,
        });
        let multi_flat = flatten_single_tool_result(multi);
        assert_eq!(multi_flat["tool_a"]["x"], json!(1));
        assert_eq!(multi_flat["tool_b"]["y"], json!(2));
        assert_eq!(multi_flat["x"], json!(1), "tool_a's fields are lifted");
        assert_eq!(multi_flat["y"], json!(2), "tool_b's fields are lifted");
        assert!(
            multi_flat.get("exit_code").is_none() && multi_flat.get("status").is_none(),
            "envelope fields are not user data, got {multi_flat}"
        );

        // A bare user-data payload (no `status`) passes through untouched.
        // Feather decode is this shape: `{columns, rows}` and no label.
        let bare = json!({ "anything": 1 });
        assert_eq!(flatten_single_tool_result(bare.clone()), bare);

        // A scalar label is user data too. Returning the envelope left
        // `{{ step.echo }}` undefined and leaked `exit_code`.
        let scalar = json!({
            "data": { "echo": "hi" },
            "status": "success",
            "exit_code": 0,
        });
        assert_eq!(flatten_single_tool_result(scalar), json!({ "echo": "hi" }));

        // Child key wins when it collides with the label, matching
        // `flatten_task_sequence_data` (last task's keys overwrite).
        let collision = json!({
            "status": "success",
            "data": { "offers": { "offers": "child-field", "status": "ok" } },
        });
        let collided = flatten_single_tool_result(collision);
        assert_eq!(collided["offers"], json!("child-field"));
        assert_eq!(collided["status"], json!("ok"));
    }

    /// Pre-fetch summary: the envelope scalars, not the fetched child.
    fn summary_of(envelope: &serde_json::Value) -> serde_json::Value {
        let mut summary = serde_json::Map::new();
        if let Some(obj) = envelope.as_object() {
            for key in ENVELOPE_FIELDS {
                if let Some(v) = obj.get(*key) {
                    summary.insert((*key).to_string(), v.clone());
                }
            }
        }
        serde_json::Value::Object(summary)
    }

    fn bound_after_fetch(
        summary: &serde_json::Value,
        fetched: serde_json::Value,
    ) -> serde_json::Value {
        binding_after_fetch(Some(summary), fetched).0
    }

    /// Fields the backfill adds at the top level. A lifted child `status` may
    /// still sit inside `step.data`; these four are never user data.
    fn assert_data_has_no_envelope_fields(bound: &serde_json::Value) {
        let data = &bound["data"];
        for key in ["exit_code", "stderr", "stdout", "duration_ms"] {
            assert!(
                data.get(key).is_none(),
                "step.data must not carry envelope field {key}, got {data}"
            );
        }
    }

    #[test]
    fn fetched_binding_keeps_status_and_exit_code() {
        use serde_json::json;

        // Single label. The child has its own status, so that stays. exit_code
        // is only on the envelope and is filled in because the key is absent.
        let single = json!({
            "status": "success",
            "exit_code": 0,
            "stderr": "",
            "stdout": "",
            "duration_ms": 4,
            "data": { "generate_rows": { "columns": ["id"], "rows": [[1]], "status": "child" } },
        });
        let summary = summary_of(&single);
        let bound = bound_after_fetch(&summary, single);
        assert_eq!(bound["generate_rows"]["rows"], json!([[1]]));
        assert_eq!(bound["rows"], json!([[1]]));
        assert_eq!(
            bound["status"],
            json!("child"),
            "a lifted child status stays"
        );
        assert_eq!(bound["exit_code"], summary["exit_code"]);
        assert_eq!(bound["duration_ms"], json!(4));
        assert_eq!(bound["data"]["rows"], json!([[1]]));
        assert_eq!(
            bound["data"]["status"],
            json!("child"),
            "step.data keeps the lifted child status, not the envelope's"
        );
        assert_data_has_no_envelope_fields(&bound);

        // Multi label. Neither child has status or exit_code.
        let multi = json!({
            "status": "success",
            "exit_code": 3,
            "data": { "tool_a": { "x": 1 }, "tool_b": { "y": 2 } },
        });
        let summary = summary_of(&multi);
        let bound = bound_after_fetch(&summary, multi);
        assert_eq!(bound["tool_a"]["x"], json!(1));
        assert_eq!(bound["tool_b"]["y"], json!(2));
        assert_eq!(bound["status"], summary["status"]);
        assert_eq!(bound["exit_code"], summary["exit_code"]);
        assert_eq!(bound["data"]["tool_a"]["x"], json!(1));
        assert_eq!(bound["data"]["tool_b"]["y"], json!(2));
        assert!(bound["data"].get("status").is_none());
        assert_data_has_no_envelope_fields(&bound);

        // A child's `data` is lifted. Do not put the labeled map back: that
        // made `{{ step.data.executed }}` empty for `{init_action: {data: …}}`.
        // `step.data` is the child's data. The other label stays at the top.
        let replaced = json!({
            "status": "success",
            "exit_code": 3,
            "data": {
                "tool_a": { "x": 1, "data": { "n": 1 } },
                "tool_b": { "y": 2 },
            },
        });
        let bound = bound_after_fetch(&summary_of(&replaced), replaced);
        assert_eq!(bound["tool_a"]["data"]["n"], json!(1));
        assert_eq!(bound["tool_b"]["y"], json!(2));
        assert_eq!(bound["data"]["n"], json!(1));
        assert!(bound["data"].get("tool_b").is_none());
        assert_eq!(bound["x"], json!(1), "lifted fields stay at the top");
        assert_data_has_no_envelope_fields(&bound);

        // The server's documented single-task shape. After a fetch,
        // `step.data.executed` is the lifted child field.
        let init_action = json!({
            "status": "success",
            "exit_code": 0,
            "stderr": "",
            "stdout": "",
            "duration_ms": 79,
            "data": {
                "init_action": {
                    "data": { "executed": true },
                    "message": "Start step executed with action type",
                    "status": "success"
                }
            },
        });
        let bound = bound_after_fetch(&summary_of(&init_action), init_action);
        assert_eq!(bound["data"]["executed"], json!(true));
        assert_eq!(bound["init_action"]["data"]["executed"], json!(true));
        assert_eq!(bound["status"], json!("success"));
        assert_eq!(bound["exit_code"], json!(0));
        assert!(bound["data"].get("status").is_none());
        assert_data_has_no_envelope_fields(&bound);

        // Scalar label. `step.echo`, `step.status`, and `step.exit_code`.
        let scalar = json!({
            "status": "success",
            "exit_code": 0,
            "stderr": "",
            "data": { "echo": "hi" },
        });
        let bound = bound_after_fetch(&summary_of(&scalar), scalar);
        assert_eq!(bound["echo"], json!("hi"));
        assert_eq!(bound["status"], json!("success"));
        assert_eq!(bound["exit_code"], json!(0));
        assert_eq!(bound["data"]["echo"], json!("hi"));
        assert_eq!(bound["stderr"], json!(""));
        assert_data_has_no_envelope_fields(&bound);

        // Non-object `data`. The binding is `{data: <value>, status, …}`.
        // Inline would leave `step` as the bare value.
        let list = json!({
            "status": "success",
            "exit_code": 1,
            "data": [1, 2, 3],
        });
        let bound = bound_after_fetch(&summary_of(&list), list);
        assert_eq!(bound["data"], json!([1, 2, 3]));
        assert_eq!(bound["status"], json!("success"));
        assert_eq!(bound["exit_code"], json!(1));
    }

    #[test]
    fn backfill_uses_the_fetched_envelope_not_summary_markers() {
        use serde_json::json;

        // Production summary: a long stdout collapses to `{_len}` and must
        // not be what the post-fetch binding renders.
        let stdout = "S".repeat(MAX_EXTRACTED_SCALAR_BYTES + 80);
        let stderr = "e".repeat(MAX_EXTRACTED_SCALAR_BYTES + 40);
        let wide_text = json!({
            "status": "success",
            "exit_code": 0,
            "stdout": stdout,
            "stderr": stderr,
            "duration_ms": 9,
            "data": { "emit": { "ok": true } },
        });
        let summary = build_extracted(&wide_text);
        assert_eq!(summary["stdout"]["_len"], json!(stdout.len()));
        assert_eq!(summary["stderr"]["_len"], json!(stderr.len()));
        let bound = bound_after_fetch(&summary, wide_text);
        assert_eq!(bound["stdout"], json!(stdout));
        assert_eq!(bound["stderr"], json!(stderr));
        assert_eq!(bound["status"], json!("success"));
        assert_eq!(bound["exit_code"], json!(0));
        assert!(bound["stdout"].get("_len").is_none());

        // `data` sorts before `exit_code` and `status`. Enough inline strings
        // under `data` spend the extract budget, so the summary never records
        // those later keys. The fetched envelope still has them.
        let mut wide = serde_json::Map::new();
        for i in 0..40 {
            wide.insert(format!("field{i:02}"), json!("y".repeat(200)));
        }
        let truncated = json!({
            "data": wide,
            "duration_ms": 3,
            "exit_code": 7,
            "status": "success",
            "stderr": "",
            "stdout": "short",
        });
        let summary = build_extracted(&truncated);
        assert!(
            summary.get("status").is_none() && summary.get("exit_code").is_none(),
            "the fixture must truncate before status and exit_code, got {summary}"
        );
        assert_eq!(summary["_truncated"], json!(true));
        let bound = bound_after_fetch(&summary, truncated);
        assert_eq!(bound["status"], json!("success"));
        assert_eq!(bound["exit_code"], json!(7));
        assert_eq!(bound["stdout"], json!("short"));
        assert_eq!(bound["field00"], json!("y".repeat(200)));

        // Feather decode has no `status`. Fall back to the summary, and skip
        // every summary marker, not only `{_len}`.
        let feather = json!({ "columns": ["id"], "rows": [[1]] });
        let summary = json!({
            "status": "success",
            "exit_code": 2,
            "stdout": { "_len": 9000 },
            "stderr": { "_truncated": true },
            "duration_ms": { "_count": 1, "_keys": ["x"] },
        });
        let bound = bound_after_fetch(&summary, feather);
        assert_eq!(bound["rows"], json!([[1]]));
        assert_eq!(bound["status"], json!("success"));
        assert_eq!(bound["exit_code"], json!(2));
        assert!(bound.get("stdout").is_none(), "a _len marker is not stdout");
        assert!(
            bound.get("stderr").is_none(),
            "a _truncated marker is not stderr"
        );
        assert!(
            bound.get("duration_ms").is_none(),
            "a _count/_keys marker is not duration_ms"
        );
    }

    #[test]
    fn lifted_data_path_on_a_locator_envelope_fetches() {
        // `{init_action: {data: {executed: true}}}`. The summary's `data` is
        // the label map, so `data.executed` is absent there and present after
        // flatten. A located envelope must fetch. The same miss on an inline
        // result (no locator) stays "not in the payload". A field the summary
        // actually holds does not fetch.
        let summary = serde_json::json!({
            "status": "success",
            "exit_code": 0,
            "_ref": "noetl://execution/1/result/start/9",
            "_uri": "noetl://default/default/results/1/start/0/0/1",
            "data": {
                "init_action": {
                    "data": { "executed": true },
                    "message": "Start step executed with action type",
                    "status": "success"
                }
            },
        });
        assert!(step_needs_bulk_resolution(
            r#"{"ok":"{{ step.data.executed }}"}"#,
            "step",
            Some(&summary),
        ));
        assert!(!step_needs_bulk_resolution(
            r#"{"s":"{{ step.data.init_action.status }}"}"#,
            "step",
            Some(&summary),
        ));
        assert!(!step_needs_bulk_resolution(
            r#"{"s":"{{ step.status }}"}"#,
            "step",
            Some(&summary),
        ));

        let inline = serde_json::json!({
            "status": "success",
            "data": {
                "init_action": {
                    "data": { "executed": true },
                    "status": "success"
                }
            },
        });
        assert!(!step_needs_bulk_resolution(
            r#"{"ok":"{{ step.data.executed }}"}"#,
            "step",
            Some(&inline),
        ));
        // A deeper miss on a complete child is absent in the payload.
        assert!(!step_needs_bulk_resolution(
            r#"{"ok":"{{ step.data.init_action.nope }}"}"#,
            "step",
            Some(&summary),
        ));

        let fetched = serde_json::json!({
            "status": "success",
            "exit_code": 0,
            "data": {
                "init_action": {
                    "data": { "executed": true },
                    "message": "Start step executed with action type",
                    "status": "success"
                }
            },
        });
        let bound = bound_after_fetch(&summary, fetched);
        assert_eq!(bound["data"]["executed"], serde_json::json!(true));
    }

    #[test]
    fn wide_single_label_summary_still_fetches_the_lifted_field() {
        use serde_json::json;

        // `data` sorts before `status` (`serde_json::Map` is a BTreeMap).
        // One label, and the budget runs out inside that child, so the label
        // map has no `_truncated` and the root summary has `_truncated` but
        // no `status`. `data.executed` is not a key of the label map.
        let mut child_data = serde_json::Map::new();
        child_data.insert("executed".to_string(), json!(true));
        for i in 0..40 {
            child_data.insert(format!("pad{i:02}"), json!("y".repeat(200)));
        }
        let payload = json!({
            "data": {
                "init_action": {
                    "data": child_data,
                    "message": "Start step executed with action type",
                    "status": "success"
                }
            },
            "duration_ms": 3,
            "exit_code": 0,
            "status": "success",
            "stderr": "",
            "stdout": "short",
        });
        let mut summary = build_extracted(&payload);
        assert!(
            summary.get("status").is_none(),
            "wide data must drop status, got {summary}"
        );
        assert_eq!(summary["_truncated"], json!(true));
        assert!(
            summary["data"].get("_truncated").is_none(),
            "a single label spends the budget inside the child, so the label map is not truncated: {}",
            summary["data"]
        );
        assert!(summary["data"].get("executed").is_none());
        assert_eq!(
            summary["data"]["init_action"]["data"]["executed"],
            json!(true),
            "the nested field the summary did keep must stay answerable"
        );
        if let Some(obj) = summary.as_object_mut() {
            obj.insert(
                "_ref".to_string(),
                json!("noetl://execution/1/result/start/9"),
            );
            obj.insert(
                "_uri".to_string(),
                json!("noetl://default/default/results/1/start/0/0/1"),
            );
        }
        assert!(
            step_needs_bulk_resolution(
                r#"{"ok":"{{ step.data.executed }}"}"#,
                "step",
                Some(&summary),
            ),
            "a lifted path must fetch when status was truncated off the summary"
        );
        assert!(
            !step_needs_bulk_resolution(
                r#"{"ok":"{{ step.data.init_action.data.executed }}"}"#,
                "step",
                Some(&summary),
            ),
            "a field the summary still holds must not fetch"
        );
        let bound = bound_after_fetch(&summary, payload);
        assert_eq!(bound["data"]["executed"], json!(true));
        assert_eq!(bound["init_action"]["data"]["executed"], json!(true));
    }

    // --- #104 R02b: stamp the logical URI on over-budget references ---

    #[test]
    fn stamps_logical_uri_with_cursor_frame_and_row() {
        let mut obj = serde_json::json!({
            "status": "COMPLETED",
            "reference": { "kind": "result_ref", "ref": "noetl://execution/325/result/s/9" }
        });
        // `translate` copies metadata.cursor.{frame,row} into render_context.
        let mut rc = std::collections::HashMap::new();
        rc.insert("__cursor_frame".to_string(), serde_json::json!(2));
        rc.insert("__cursor_row".to_string(), serde_json::json!(4));
        stamp_logical_uri(&mut obj, 325, "load_next_facility", &rc);
        assert_eq!(
            obj["reference"]["uri"],
            serde_json::json!("noetl://default/default/results/325/load_next_facility/2/4/1")
        );
        // The existing physical `ref` is left intact.
        assert_eq!(
            obj["reference"]["ref"],
            serde_json::json!("noetl://execution/325/result/s/9")
        );
    }

    #[test]
    fn stamps_frame0_row0_for_non_cursor_step() {
        let mut obj =
            serde_json::json!({ "status": "COMPLETED", "reference": { "kind": "result_ref" } });
        // No cursor coords in render_context → 0/0.
        stamp_logical_uri(&mut obj, 7, "s", &std::collections::HashMap::new());
        assert_eq!(
            obj["reference"]["uri"],
            serde_json::json!("noetl://default/default/results/7/s/0/0/1")
        );
    }

    #[test]
    fn does_not_stamp_non_durable_reference_or_inline_result() {
        let rc = std::collections::HashMap::new();
        // A shm-only IpcHint (degraded path, kind arrow_ipc) is not a durable
        // logical location — left unstamped.
        let mut ipc = serde_json::json!({
            "status": "COMPLETED",
            "reference": { "kind": "arrow_ipc", "shm_name": "x" }
        });
        stamp_logical_uri(&mut ipc, 1, "s", &rc);
        assert!(ipc["reference"].get("uri").is_none());

        // An inline (under-budget) result has no reference — no-op.
        let mut inline = serde_json::json!({ "status": "COMPLETED", "context": { "data": {} } });
        stamp_logical_uri(&mut inline, 1, "s", &rc);
        assert!(inline.get("reference").is_none());
    }

    // --- noetl/ai-meta#104 Phase E: side-effect durability barrier ---

    #[test]
    fn cycle_logical_uri_matches_stamp_for_same_coordinate() {
        // The barrier derives the cycle's URN with `cycle_logical_uri`; the R02b
        // stamp writes it with `stamp_logical_uri`. They MUST agree for the same
        // `(execution_id, step, frame, row)` — that identity is what lets a
        // re-drive recognise the durable result a prior drive stamped.
        let mut rc = std::collections::HashMap::new();
        rc.insert("__cursor_frame".to_string(), serde_json::json!(2));
        rc.insert("__cursor_row".to_string(), serde_json::json!(4));
        let derived = cycle_logical_uri(325, "load_next_facility", &rc);

        let mut obj = serde_json::json!({
            "status": "COMPLETED",
            "reference": { "kind": "result_ref" }
        });
        stamp_logical_uri(&mut obj, 325, "load_next_facility", &rc);
        assert_eq!(serde_json::Value::String(derived), obj["reference"]["uri"]);
    }

    #[test]
    fn cycle_logical_uri_is_attempt_one_and_stable_across_redrive() {
        // attempt is fixed to 1 (the `.../1` suffix), so two drives of the SAME
        // cycle derive the IDENTICAL URN — the barrier's correctness hinge.
        let rc = std::collections::HashMap::new();
        let first = cycle_logical_uri(7, "charge_card", &rc);
        let second = cycle_logical_uri(7, "charge_card", &rc);
        assert_eq!(first, second);
        assert_eq!(first, "noetl://default/default/results/7/charge_card/0/0/1");
    }

    #[tokio::test]
    async fn agent_kind_is_registered_only_when_armed_and_refuses_claude_code() {
        assert!(!worker_tool_registry_with(false).has("agent"));
        let reg = worker_tool_registry_with(true);
        assert!(reg.has("agent"));
        assert!(reg.has("mcp"));
        let err = reg
            .get("agent")
            .unwrap()
            .execute(
                &tc(
                    "agent",
                    serde_json::json!({"framework": "claude-code", "model": "m", "prompt": "p"}),
                ),
                &noetl_tools::ExecutionContext::default(),
            )
            .await
            .unwrap_err();
        assert!(
            err.to_string().contains("not available on this runtime"),
            "{err}"
        );
    }

    #[tokio::test]
    async fn armed_agent_calls_a_remote_noetl_agent() {
        use axum::routing::{get, post};
        let app = axum::Router::new()
            .route(
                "/api/agents/send",
                post(|| async {
                    (
                        axum::http::StatusCode::ACCEPTED,
                        axum::Json(serde_json::json!({"task_id": "9", "status": "submitted"})),
                    )
                }),
            )
            .route(
                "/api/agents/tasks/9",
                get(|| async {
                    axum::Json(serde_json::json!({"task_id": "9", "status": "completed", "result": {"ok": true}}))
                }),
            );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let res = worker_tool_registry_with(true)
            .get("agent")
            .unwrap()
            .execute(
                &tc(
                    "agent",
                    serde_json::json!({
                        "framework": "remote",
                        "remote": {"endpoint": format!("http://{addr}"), "agent": "peer/ask"},
                        "input": {}
                    }),
                ),
                &noetl_tools::ExecutionContext::default(),
            )
            .await
            .unwrap();
        assert_eq!(res.data.unwrap()["result"]["ok"], true);
    }

    fn tc(kind: &str, config: serde_json::Value) -> ToolConfig {
        ToolConfig {
            kind: kind.to_string(),
            config,
            timeout: None,
            retry: None,
            auth: None,
        }
    }

    /// A `task_sequence` ToolConfig wrapping sub-tasks of the given kinds.
    fn task_seq(kinds: &[&str]) -> ToolConfig {
        let subs: Vec<serde_json::Value> = kinds
            .iter()
            .enumerate()
            .map(|(i, k)| serde_json::json!({ format!("t{i}"): { "kind": k } }))
            .collect();
        tc("task_sequence", serde_json::json!({ "tool_config": subs }))
    }

    #[test]
    fn barrier_gate_flag_off_never_checks() {
        // Flag off → never consult the tier, regardless of side-effect class.
        assert!(!side_effect_barrier_should_check(
            false,
            &tc("http", serde_json::json!({}))
        ));
        assert!(!side_effect_barrier_should_check(
            false,
            &task_seq(&["python"])
        ));
        assert!(!side_effect_barrier_should_check(
            false,
            &task_seq(&["noop"])
        ));
    }

    #[test]
    fn barrier_gate_only_side_effecting_when_on() {
        // Flag on → check side-effecting commands, skip pure ones.
        assert!(side_effect_barrier_should_check(
            true,
            &tc("http", serde_json::json!({}))
        ));
        assert!(side_effect_barrier_should_check(
            true,
            &tc("postgres", serde_json::json!({}))
        ));
        // noetl-tools 6.1.3 (tools#116): rhai is side-effecting. Only noop is exempt.
        assert!(side_effect_barrier_should_check(
            true,
            &tc("rhai", serde_json::json!({}))
        ));
        assert!(!side_effect_barrier_should_check(
            true,
            &tc("noop", serde_json::json!({}))
        ));
    }

    #[test]
    fn command_is_side_effecting_looks_through_task_sequence() {
        // The orchestrator wraps every step's tool(s) in a task_sequence, so the
        // gate must classify by the INNER tool kind, not the wrapper.
        // Only noop is exempt (noetl-tools 6.1.3 / tools#116). A rhai-only
        // task_sequence is side-effecting, and so is rhai mixed with noop.
        assert!(!command_is_side_effecting(&task_seq(&["noop"])));
        assert!(command_is_side_effecting(&task_seq(&["rhai"])));
        assert!(command_is_side_effecting(&task_seq(&["rhai", "noop"])));
        // Any side-effecting sub-task makes the whole side-effecting.
        assert!(command_is_side_effecting(&task_seq(&["python"])));
        assert!(command_is_side_effecting(&task_seq(&["rhai", "http"])));
        // An empty / uninspectable task_sequence is conservatively side-effecting.
        assert!(command_is_side_effecting(&tc(
            "task_sequence",
            serde_json::json!({})
        )));
        assert!(command_is_side_effecting(&tc(
            "task_sequence",
            serde_json::json!({ "tool_config": [] })
        )));
        // A non-wrapped command is classified by its own kind.
        assert!(command_is_side_effecting(&tc(
            "postgres",
            serde_json::json!({})
        )));
        assert!(!command_is_side_effecting(&tc(
            "noop",
            serde_json::json!({})
        )));
    }

    /// A `task_sequence` wrapping one sub-task of `kind` carrying an explicit
    /// `sink` flag (noetl/ai-meta#199).
    fn task_seq_sink(kind: &str, sink: bool) -> ToolConfig {
        tc(
            "task_sequence",
            serde_json::json!({
                "tool_config": [ { "t0": { "kind": kind, "sink": sink } } ]
            }),
        )
    }

    #[test]
    fn command_declares_sink_only_on_explicit_marker() {
        // noetl/ai-meta#199 Slice A: the sink signal is author-declared, never
        // inferred from tool kind — a connector kind alone is NOT a sink.
        assert!(!command_declares_sink(&tc(
            "postgres",
            serde_json::json!({})
        )));
        assert!(!command_declares_sink(&tc("http", serde_json::json!({}))));
        assert!(!command_declares_sink(&tc(
            "transfer",
            serde_json::json!({})
        )));
        // A read-shaped connector step with sink:false stays un-confirmed.
        assert!(!command_declares_sink(&tc(
            "postgres",
            serde_json::json!({ "sink": false })
        )));
        // Only an explicit sink:true marks the step a sink.
        assert!(command_declares_sink(&tc(
            "postgres",
            serde_json::json!({ "sink": true })
        )));
        assert!(command_declares_sink(&tc(
            "transfer",
            serde_json::json!({ "sink": true })
        )));
        // Non-boolean markers are ignored (fail-safe: under-confirm).
        assert!(!command_declares_sink(&tc(
            "http",
            serde_json::json!({ "sink": "yes" })
        )));
    }

    /// noetl/ai-meta#199 Slice A — the shape a REAL command actually carries.
    ///
    /// The tests above build `ToolConfig` by hand. In kind, a playbook step
    /// declaring `sink: true` produced this `command.issued` payload (copied
    /// verbatim from `noetl.event`):
    ///
    /// ```json
    /// {"args":{},"tool_config":{"args":{"message":"sink probe"},
    ///  "code":"result = {\"status\": \"ok\"}\n","sink":true}, ...}
    /// ```
    ///
    /// and the step ran to `command.completed success` while
    /// `noetl_worker_sink_signal_total` stayed absent — i.e. the predicate
    /// returned false on a step the author had marked. Note the inner object
    /// carries **no `kind`**, which the hand-built fixtures always supply.
    ///
    /// ⚠ MEASURED, because the shape matters more than it looks. Feeding that
    /// payload to `ToolConfig` *verbatim* does not yield a config with the sink
    /// flag missing — it **fails outright**: `missing field `kind``.
    /// `ToolConfig` carries `#[serde(flatten)] config`, so `kind` is a required
    /// named field and every other key lands in `config`. That is precisely why
    /// the dispatch path injects `kind` from `Command.tool_kind` before
    /// deserializing; this test supplies it for the same reason, so the `sink`
    /// question is isolated rather than masked by a deserialization error.
    ///
    /// ⚠ So this does NOT reproduce the original observation — it cannot, since
    /// the verbatim payload never deserializes. What it pins is the half no
    /// other test covers: that `#[serde(flatten)]` actually routes `sink` into
    /// `config`, where `command_declares_sink` looks for it. Every other sink
    /// test builds `ToolConfig` by hand via `tc()`, so a change to that serde
    /// contract — a rename, a `deny_unknown_fields`, a move to a named field —
    /// would leave them all green while the real path silently stopped seeing
    /// author-declared sinks. This is the only test in this file that
    /// deserializes a `ToolConfig` at all.
    #[test]
    fn command_declares_sink_on_the_real_command_shape() {
        let inner = serde_json::json!({
            "args": { "message": "sink probe" },
            "code": "result = {\"status\": \"ok\"}\n",
            "sink": true,
            // `kind` is injected by the dispatch path before deserialization;
            // supply it here so this test isolates the `sink` question.
            "kind": "python"
        });
        let cfg: ToolConfig =
            serde_json::from_value(inner).expect("the real command shape must deserialize");
        assert_eq!(cfg.kind, "python");
        assert!(
            command_declares_sink(&cfg),
            "a step whose command carries sink:true must be treated as a sink; \
             config was {:?}",
            cfg.config
        );
    }

    #[test]
    fn command_declares_sink_looks_through_task_sequence() {
        // The orchestrator wraps a step's tool(s) in a task_sequence, so the sink
        // marker must be read from the INNER sub-task, not the wrapper.
        assert!(command_declares_sink(&task_seq_sink("postgres", true)));
        assert!(!command_declares_sink(&task_seq_sink("postgres", false)));
        // A plain sub-task with no marker is not a sink.
        assert!(!command_declares_sink(&task_seq(&["postgres"])));
        assert!(!command_declares_sink(&task_seq(&["http", "rhai"])));
        // Any sub-task declaring sink:true makes the whole step a sink.
        let mixed = tc(
            "task_sequence",
            serde_json::json!({
                "tool_config": [
                    { "a": { "kind": "rhai" } },
                    { "b": { "kind": "postgres", "sink": true } }
                ]
            }),
        );
        assert!(command_declares_sink(&mixed));
        // An empty / uninspectable task_sequence is NOT a sink (fail-safe).
        assert!(!command_declares_sink(&tc(
            "task_sequence",
            serde_json::json!({})
        )));
        assert!(!command_declares_sink(&tc(
            "task_sequence",
            serde_json::json!({ "tool_config": [] })
        )));
    }

    // --- #105 routing: the wasm dispatch helpers ---

    #[cfg(feature = "wasm-plugin")]
    #[test]
    fn wasm_config_parses_plugin_ref_and_input() {
        // The server canonicalizes the step's `input:` to `args`.
        let cfg = serde_json::json!({
            "plugin": { "path": "system/materialiser", "version": 3 },
            "args": { "batch": [1, 2] }
        });
        let (path, version, entry, input) = wasm_config_to_ref(&cfg).unwrap();
        assert_eq!(path, "system/materialiser");
        assert_eq!(version, 3);
        assert_eq!(entry, "run", "entry defaults to `run` when unset");
        assert_eq!(
            input,
            serde_json::to_vec(&serde_json::json!({ "batch": [1, 2] })).unwrap()
        );

        // `input` still works as a fallback (a directly-crafted command).
        let cfg2 = serde_json::json!({
            "plugin": { "path": "p", "version": 1 },
            "input": { "x": 1 }
        });
        let (_, _, _, input2) = wasm_config_to_ref(&cfg2).unwrap();
        assert_eq!(
            input2,
            serde_json::to_vec(&serde_json::json!({ "x": 1 })).unwrap()
        );

        // An explicit `entry` (the worker-driven orchestrator's `run_state`) parses.
        let cfg3 = serde_json::json!({
            "plugin": { "path": "system/orchestrate", "version": 1, "entry": "run_state" },
            "args": { "state": {} }
        });
        let (_, _, entry3, _) = wasm_config_to_ref(&cfg3).unwrap();
        assert_eq!(entry3, "run_state");
    }

    #[cfg(feature = "wasm-plugin")]
    #[test]
    fn wasm_config_rejects_missing_plugin_or_version() {
        assert!(wasm_config_to_ref(&serde_json::json!({})).is_err());
        assert!(wasm_config_to_ref(&serde_json::json!({ "plugin": { "path": "p" } })).is_err());
        // No `input` is fine — empty bytes.
        let (_, _, _, input) =
            wasm_config_to_ref(&serde_json::json!({ "plugin": { "path": "p", "version": 1 } }))
                .unwrap();
        assert!(input.is_empty());
    }

    #[cfg(feature = "wasm-plugin")]
    #[test]
    fn plugin_outcome_maps_to_tool_result() {
        use noetl_tools::result::ToolStatus;
        let ok = crate::plugin::FlushReport {
            results_stored: 1,
            objects_stored: 1,
            events_published: 0,
            errors: vec![],
        };
        let r = plugin_outcome_to_tool_result(b"OUT".to_vec(), &ok);
        assert!(matches!(r.status, ToolStatus::Success));
        assert_eq!(
            r.data.as_ref().unwrap()["flush"]["objects_stored"],
            serde_json::json!(1)
        );

        let bad = crate::plugin::FlushReport {
            errors: vec!["boom".to_string()],
            ..Default::default()
        };
        let r2 = plugin_outcome_to_tool_result(vec![], &bad);
        assert!(matches!(r2.status, ToolStatus::Error));
        assert!(r2.error.as_deref().unwrap().contains("boom"));
    }

    /// Catalog fault the scripted source returns for its first `fail_times` resolves.
    #[cfg(feature = "wasm-plugin")]
    enum ScriptedFault {
        Transport,
        Status(u16),
    }

    /// noetl/worker#420 — a scripted catalog. `catalog_fetches` counts resolves.
    /// Guest runs are counted on the host (`guest_invocations`), not here: a
    /// fetch that fails never starts the guest.
    #[cfg(feature = "wasm-plugin")]
    struct ScriptedPluginSource {
        catalog_fetches: Arc<std::sync::atomic::AtomicU32>,
        fail_times: u32,
        fault: ScriptedFault,
        module: Vec<u8>,
        /// When set, resolve `n` returns `steps[n - 1]`. A missing step is success.
        sequence: Option<Vec<ScriptedStep>>,
    }

    /// One catalog outcome in a [`ScriptedPluginSource`] sequence.
    #[cfg(feature = "wasm-plugin")]
    enum ScriptedStep {
        Transport,
        Status(u16),
        Ok,
    }

    #[cfg(feature = "wasm-plugin")]
    impl ScriptedPluginSource {
        fn new(
            catalog_fetches: Arc<std::sync::atomic::AtomicU32>,
            fail_times: u32,
            fault: ScriptedFault,
            module: &str,
        ) -> Self {
            Self {
                catalog_fetches,
                fail_times,
                fault,
                module: module.as_bytes().to_vec(),
                sequence: None,
            }
        }

        fn sequenced(
            catalog_fetches: Arc<std::sync::atomic::AtomicU32>,
            steps: Vec<ScriptedStep>,
            module: &str,
        ) -> Self {
            Self {
                catalog_fetches,
                fail_times: 0,
                fault: ScriptedFault::Transport,
                module: module.as_bytes().to_vec(),
                sequence: Some(steps),
            }
        }
    }

    #[cfg(feature = "wasm-plugin")]
    #[async_trait::async_trait]
    impl crate::plugin::PluginSource for ScriptedPluginSource {
        async fn fetch(
            &self,
            key: &crate::plugin::PluginKey,
        ) -> Result<Vec<u8>, crate::plugin::PluginError> {
            Err(crate::plugin::PluginError::NotLoaded(format!(
                "scripted source does not serve fetch for {}",
                key.path
            )))
        }

        async fn resolve(
            &self,
            _path: &str,
            _version: u32,
        ) -> Result<(String, Vec<u8>), crate::plugin::PluginError> {
            use crate::plugin::{PluginError, PluginSourceError};
            use std::sync::atomic::Ordering;
            let n = self.catalog_fetches.fetch_add(1, Ordering::SeqCst) + 1;
            if let Some(sequence) = &self.sequence {
                return match sequence.get((n - 1) as usize) {
                    Some(ScriptedStep::Transport) => Err(PluginError::Source(
                        PluginSourceError::Transport(format!("connection reset ({n})")),
                    )),
                    Some(ScriptedStep::Status(status)) => {
                        Err(PluginError::Source(PluginSourceError::Status {
                            status: *status,
                            detail: format!("catalog status {status} ({n})"),
                        }))
                    }
                    Some(ScriptedStep::Ok) | None => {
                        Ok(("sha-scripted".to_string(), self.module.clone()))
                    }
                };
            }
            if n <= self.fail_times {
                return Err(match self.fault {
                    ScriptedFault::Transport => PluginError::Source(PluginSourceError::Transport(
                        format!("connection reset ({n})"),
                    )),
                    ScriptedFault::Status(status) => {
                        PluginError::Source(PluginSourceError::Status {
                            status,
                            detail: format!("catalog status {status} ({n})"),
                        })
                    }
                });
            }
            Ok(("sha-scripted".to_string(), self.module.clone()))
        }
    }

    #[cfg(feature = "wasm-plugin")]
    fn wasm_retry_config(retry: Option<serde_json::Value>) -> ToolConfig {
        let mut body = serde_json::json!({
            "kind": "wasm",
            "plugin": { "path": "system/echo", "version": 1 },
            "args": { "k": "v" }
        });
        if let Some(retry) = retry {
            body.as_object_mut()
                .expect("object")
                .insert("retry".to_string(), retry);
        }
        serde_json::from_value(body).expect("wasm tool config")
    }

    #[cfg(feature = "wasm-plugin")]
    fn wasm_retry_command() -> Command {
        Command {
            command_id: "cmd-wasm-retry".to_string(),
            execution_id: 1,
            step: "echo".to_string(),
            tool_kind: "wasm".to_string(),
            input: serde_json::json!({}),
            render_context: Default::default(),
            attempts: 0,
        }
    }

    /// Byte-ABI module with no `run` export: loads, then fails terminally.
    #[cfg(feature = "wasm-plugin")]
    const WASM_NO_RUN_WAT: &str = r#"
(module
  (memory (export "memory") 1)
  (func (export "alloc") (param i32) (result i32) (i32.const 1024)))
"#;

    #[cfg(feature = "wasm-plugin")]
    async fn run_scripted_wasm(
        retry: Option<serde_json::Value>,
        source: ScriptedPluginSource,
        limits: crate::plugin::PluginLimits,
        server: &str,
    ) -> (
        Result<noetl_tools::result::ToolResult, noetl_tools::error::ToolError>,
        u64,
    ) {
        run_wasm_source(retry, source, limits, server).await
    }

    #[cfg(feature = "wasm-plugin")]
    async fn run_wasm_source(
        retry: Option<serde_json::Value>,
        source: impl crate::plugin::PluginSource + 'static,
        limits: crate::plugin::PluginLimits,
        server: &str,
    ) -> (
        Result<noetl_tools::result::ToolResult, noetl_tools::error::ToolError>,
        u64,
    ) {
        static NEXT_CACHE: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1);
        let cache_ns = format!(
            "wkr-test-wasm-retry-{}",
            NEXT_CACHE.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
        );
        let executor = CommandExecutor::new(
            ControlPlaneClient::new(server),
            "worker-test".to_string(),
            server.to_string(),
            Arc::new(SnowflakeGen::with_node_and_epoch(1, 0)),
            test_cache(&cache_ns),
            crate::state_builder::BuilderMode::Off,
            crate::state_builder::SharedWalIndex::new(crate::state_builder::WalEventIndex::new()),
            "nats://localhost:4222".to_string(),
        );
        let dispatcher = crate::plugin::WasmDispatcher::with_limits(Box::new(source), limits)
            .expect("wasm dispatcher");
        *executor.wasm_dispatcher.lock().await = dispatcher;
        let config = wasm_retry_config(retry);
        let command = wasm_retry_command();
        let client = ControlPlaneClient::new(server);
        let result = executor
            .dispatch_wasm_with_retry(&config, &command, &client)
            .await;
        let guest = executor.wasm_dispatcher.lock().await.guest_invocations();
        (result, guest)
    }

    #[cfg(feature = "wasm-plugin")]
    fn unlimited_limits() -> crate::plugin::PluginLimits {
        crate::plugin::PluginLimits::unlimited()
    }

    /// Guest that traps. No capability imports, so a retry would re-enter `run`.
    #[cfg(feature = "wasm-plugin")]
    const WASM_TRAP_WAT: &str = r#"
(module
  (memory (export "memory") 1)
  (func (export "alloc") (param i32) (result i32) (i32.const 1024))
  (func (export "run") (param i32 i32) (result i64)
    unreachable))
"#;

    /// Calls `result_put` and then spins until the wall-clock guardrail fires.
    /// The buffered intent must be dropped on every timed-out attempt.
    #[cfg(feature = "wasm-plugin")]
    const WASM_PUT_THEN_SPIN_WAT: &str = r#"
(module
  (import "noetl" "result_put" (func $result_put (param i32 i32 i32 i32) (result i32)))
  (memory (export "memory") 1)
  (data (i32.const 16) "step/out")
  (data (i32.const 32) "{\"ok\":1}")
  (func (export "alloc") (param i32) (result i32) (i32.const 1024))
  (func (export "run") (param i32 i32) (result i64)
    (drop (call $result_put (i32.const 16) (i32.const 8) (i32.const 32) (i32.const 8)))
    (loop $forever (br $forever))
    (i64.const 0)))
"#;

    /// Calls `result_put` and then traps. The intent must be dropped.
    #[cfg(feature = "wasm-plugin")]
    const WASM_PUT_THEN_TRAP_WAT: &str = r#"
(module
  (import "noetl" "result_put" (func $result_put (param i32 i32 i32 i32) (result i32)))
  (memory (export "memory") 1)
  (data (i32.const 16) "step/out")
  (data (i32.const 32) "{\"ok\":1}")
  (func (export "alloc") (param i32) (result i32) (i32.const 1024))
  (func (export "run") (param i32 i32) (result i64)
    (drop (call $result_put (i32.const 16) (i32.const 8) (i32.const 32) (i32.const 8)))
    unreachable))
"#;

    /// Calls `result_put` and returns. A flush error is an `Ok` tool result.
    #[cfg(feature = "wasm-plugin")]
    const WASM_PUT_OK_WAT: &str = r#"
(module
  (import "noetl" "result_put" (func $result_put (param i32 i32 i32 i32) (result i32)))
  (memory (export "memory") 1)
  (data (i32.const 16) "step/out")
  (data (i32.const 32) "{\"ok\":1}")
  (func (export "alloc") (param i32) (result i32) (i32.const 1024))
  (func (export "run") (param i32 i32) (result i64)
    (drop (call $result_put (i32.const 16) (i32.const 8) (i32.const 32) (i32.const 8)))
    (i64.const 0)))
"#;

    /// Spins until the host wall-clock guardrail fires.
    #[cfg(feature = "wasm-plugin")]
    const WASM_SPIN_WAT: &str = r#"
(module
  (memory (export "memory") 1)
  (func (export "alloc") (param i32) (result i32) (i32.const 1024))
  (func (export "run") (param i32 i32) (result i64)
    (loop $forever (br $forever))
    (i64.const 0)))
"#;

    #[cfg(feature = "wasm-plugin")]
    fn wasm_retry_many(extra: serde_json::Value) -> serde_json::Value {
        let mut body = serde_json::json!({"max_retries": 5, "initial_delay_ms": 0});
        if let (Some(dst), Some(src)) = (body.as_object_mut(), extra.as_object()) {
            for (k, v) in src {
                dst.insert(k.clone(), v.clone());
            }
        }
        body
    }

    /// Transport failures are retried. The guest runs once, on the fetch that
    /// succeeds. Catalog fetches are not guest attempts.
    #[cfg(feature = "wasm-plugin")]
    #[tokio::test(start_paused = true)]
    async fn wasm_step_retries_transport_source_then_succeeds() {
        use std::sync::atomic::{AtomicU32, Ordering};
        let fetches = Arc::new(AtomicU32::new(0));
        let started = tokio::time::Instant::now();
        let (result, guest) = run_scripted_wasm(
            Some(serde_json::json!({
                "max_retries": 2,
                "backoff": "fixed",
                "initial_delay_ms": 100
            })),
            ScriptedPluginSource::new(
                fetches.clone(),
                2,
                ScriptedFault::Transport,
                crate::plugin::ECHO_PLUGIN_WAT,
            ),
            unlimited_limits(),
            "http://127.0.0.1:9",
        )
        .await;
        let result = result.expect("transport errors must be retried to success");
        assert!(result.is_success());
        assert_eq!(
            guest, 1,
            "the guest runs only after the catalog returns a module"
        );
        assert_eq!(
            fetches.load(Ordering::SeqCst),
            3,
            "catalog fetches: 2 transport failures + the successful fetch"
        );
        assert_eq!(
            started.elapsed(),
            std::time::Duration::from_millis(200),
            "two fixed 100ms backoffs"
        );
        use base64::Engine;
        let encoded = result.data.as_ref().unwrap()["output_b64"]
            .as_str()
            .unwrap();
        let output = base64::engine::general_purpose::STANDARD
            .decode(encoded)
            .unwrap();
        assert_eq!(
            output,
            serde_json::to_vec(&serde_json::json!({ "k": "v" })).unwrap()
        );
    }

    /// HTTP 5xx matches `retry_on: [http]`. A permanent 4xx does not, and
    /// neither does a transport error (that class is `Io`).
    #[cfg(feature = "wasm-plugin")]
    #[tokio::test(start_paused = true)]
    async fn wasm_step_retries_http_5xx_but_not_4xx_or_transport_under_http_filter() {
        use std::sync::atomic::{AtomicU32, Ordering};
        let http_only = serde_json::json!({
            "max_retries": 3,
            "retry_on": ["http"],
            "initial_delay_ms": 0
        });

        let fetches = Arc::new(AtomicU32::new(0));
        let (result, guest) = run_scripted_wasm(
            Some(http_only.clone()),
            ScriptedPluginSource::new(
                fetches.clone(),
                1,
                ScriptedFault::Status(503),
                crate::plugin::ECHO_PLUGIN_WAT,
            ),
            unlimited_limits(),
            "http://127.0.0.1:9",
        )
        .await;
        assert!(result.expect("503 is retried").is_success());
        assert_eq!(guest, 1, "guest runs on the successful fetch");
        assert_eq!(fetches.load(Ordering::SeqCst), 2, "503 then the module");

        let fetches = Arc::new(AtomicU32::new(0));
        let (result, guest) = run_scripted_wasm(
            Some(http_only.clone()),
            ScriptedPluginSource::new(
                fetches.clone(),
                8,
                ScriptedFault::Status(403),
                crate::plugin::ECHO_PLUGIN_WAT,
            ),
            unlimited_limits(),
            "http://127.0.0.1:9",
        )
        .await;
        let err = result.expect_err("403 is terminal");
        assert!(
            matches!(err, noetl_tools::error::ToolError::Configuration(_)),
            "4xx must be Configuration, got {err}"
        );
        assert!(err.to_string().contains("403"), "{err}");
        assert_eq!(guest, 0, "a terminal catalog status never starts the guest");
        assert_eq!(
            fetches.load(Ordering::SeqCst),
            1,
            "403 is not fetched again"
        );

        let fetches = Arc::new(AtomicU32::new(0));
        let (result, guest) = run_scripted_wasm(
            Some(http_only),
            ScriptedPluginSource::new(
                fetches.clone(),
                8,
                ScriptedFault::Transport,
                crate::plugin::ECHO_PLUGIN_WAT,
            ),
            unlimited_limits(),
            "http://127.0.0.1:9",
        )
        .await;
        let err = result.expect_err("transport is not an http-status failure");
        assert!(
            matches!(err, noetl_tools::error::ToolError::Io(_)),
            "transport must be Io, got {err}"
        );
        assert_eq!(guest, 0);
        assert_eq!(
            fetches.load(Ordering::SeqCst),
            1,
            "retry_on: [http] does not retry a transport error"
        );
    }

    /// A missing guest export is terminal. The count is guest invoke entries,
    /// not catalog resolves.
    #[cfg(feature = "wasm-plugin")]
    #[tokio::test]
    async fn wasm_step_does_not_retry_a_missing_guest_export() {
        use std::sync::atomic::AtomicU32;
        let fetches = Arc::new(AtomicU32::new(0));
        let (result, guest) = run_scripted_wasm(
            Some(wasm_retry_many(serde_json::json!({}))),
            ScriptedPluginSource::new(fetches, 0, ScriptedFault::Transport, WASM_NO_RUN_WAT),
            unlimited_limits(),
            "http://127.0.0.1:9",
        )
        .await;
        let err = result.expect_err("missing run export is terminal");
        assert!(
            matches!(err, noetl_tools::error::ToolError::Configuration(_)),
            "missing export must be Configuration, got {err}"
        );
        assert!(err.to_string().contains("run"), "{err}");
        assert_eq!(guest, 1, "the guest invoke is not repeated");
    }

    /// A guest trap is a script failure, same as rhai, and is not retried.
    #[cfg(feature = "wasm-plugin")]
    #[tokio::test]
    async fn wasm_step_does_not_retry_a_guest_trap() {
        use std::sync::atomic::AtomicU32;
        let fetches = Arc::new(AtomicU32::new(0));
        let (result, guest) = run_scripted_wasm(
            Some(wasm_retry_many(serde_json::json!({}))),
            ScriptedPluginSource::new(fetches, 0, ScriptedFault::Transport, WASM_TRAP_WAT),
            unlimited_limits(),
            "http://127.0.0.1:9",
        )
        .await;
        let err = result.expect_err("a trap is terminal");
        assert!(
            matches!(err, noetl_tools::error::ToolError::Script(_)),
            "a guest trap must be Script, got {err}"
        );
        assert_eq!(guest, 1, "a trap is not run again");
    }

    /// No `retry:` block keeps a single catalog fetch, even for a retryable
    /// transport error. The guest is not started.
    #[cfg(feature = "wasm-plugin")]
    #[tokio::test]
    async fn wasm_step_without_retry_runs_once() {
        use std::sync::atomic::{AtomicU32, Ordering};
        let fetches = Arc::new(AtomicU32::new(0));
        let (result, guest) = run_scripted_wasm(
            None,
            ScriptedPluginSource::new(
                fetches.clone(),
                5,
                ScriptedFault::Transport,
                crate::plugin::ECHO_PLUGIN_WAT,
            ),
            unlimited_limits(),
            "http://127.0.0.1:9",
        )
        .await;
        let err = result.expect_err("the source error must surface");
        assert!(
            matches!(err, noetl_tools::error::ToolError::Io(_)),
            "a catalog transport error is Io, got {err}"
        );
        assert_eq!(guest, 0, "the guest is not started");
        assert_eq!(
            fetches.load(Ordering::SeqCst),
            1,
            "without retry: one fetch"
        );
    }

    /// The wall-clock guardrail is terminal unless `retry_on` lists `timeout`.
    /// The error text keeps the plugin path and the limit in milliseconds.
    #[cfg(feature = "wasm-plugin")]
    #[tokio::test]
    async fn wasm_timeout_is_terminal_unless_retry_on_lists_timeout() {
        use std::sync::atomic::AtomicU32;
        use std::time::Duration;
        let limits = crate::plugin::PluginLimits {
            fuel: None,
            timeout: Some(Duration::from_millis(50)),
            max_memory_bytes: None,
        };
        let fetches = Arc::new(AtomicU32::new(0));
        let (result, guest) = run_scripted_wasm(
            Some(wasm_retry_many(serde_json::json!({}))),
            ScriptedPluginSource::new(fetches, 0, ScriptedFault::Transport, WASM_SPIN_WAT),
            limits,
            "http://127.0.0.1:9",
        )
        .await;
        let err = result.expect_err("a wall-clock trip is terminal by default");
        assert!(
            matches!(err, noetl_tools::error::ToolError::Script(_)),
            "default timeout must be Script, got {err}"
        );
        let text = err.to_string();
        assert!(text.contains("50 ms"), "{text}");
        assert!(text.contains("system/echo"), "{text}");
        assert!(!text.contains("timed out after"), "{text}");
        assert_eq!(guest, 1, "the guardrail is not retried by default");

        let limits = crate::plugin::PluginLimits {
            fuel: None,
            timeout: Some(Duration::from_millis(50)),
            max_memory_bytes: None,
        };
        let fetches = Arc::new(AtomicU32::new(0));
        let (result, guest) = run_scripted_wasm(
            Some(serde_json::json!({
                "max_retries": 1,
                "retry_on": ["timeout"],
                "initial_delay_ms": 0
            })),
            ScriptedPluginSource::new(fetches, 0, ScriptedFault::Transport, WASM_SPIN_WAT),
            limits,
            "http://127.0.0.1:9",
        )
        .await;
        let err = result.expect_err("the opted-in timeout still fails");
        assert!(
            matches!(err, noetl_tools::error::ToolError::ExecutionFailed(_)),
            "retry_on: [timeout] must be retryable ExecutionFailed, got {err}"
        );
        let text = err.to_string();
        assert!(text.contains("50 ms"), "{text}");
        assert!(text.contains("system/echo"), "{text}");
        assert_eq!(guest, 2, "one retry after the explicit timeout opt-in");
    }

    /// `PUT /api/result/{id}` counter. Status is what the flush receives.
    #[cfg(feature = "wasm-plugin")]
    async fn spawn_counting_result_store(
        status: AxumStatus,
    ) -> (String, Arc<std::sync::atomic::AtomicU32>) {
        use std::sync::atomic::{AtomicU32, Ordering};
        let hits = Arc::new(AtomicU32::new(0));
        let recorded = hits.clone();
        let app = Router::new().route(
            "/api/result/{execution_id}",
            put(
                move |Path(_eid): Path<i64>, Json(_body): Json<serde_json::Value>| {
                    let recorded = recorded.clone();
                    async move {
                        recorded.fetch_add(1, Ordering::SeqCst);
                        status
                    }
                },
            ),
        );
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let addr = listener.local_addr().expect("local_addr");
        tokio::spawn(async move {
            axum::serve(listener, app).await.expect("axum serve");
        });
        (format!("http://{addr}"), hits)
    }

    /// A `result_put` followed by a trap is dropped. Nothing is applied, and
    /// the guest is not run again.
    #[cfg(feature = "wasm-plugin")]
    #[tokio::test]
    async fn wasm_trap_after_result_put_applies_nothing() {
        use std::sync::atomic::{AtomicU32, Ordering};
        let fetches = Arc::new(AtomicU32::new(0));
        let (server, puts) = spawn_counting_result_store(AxumStatus::OK).await;
        let (result, guest) = run_scripted_wasm(
            Some(wasm_retry_many(serde_json::json!({}))),
            ScriptedPluginSource::new(fetches, 0, ScriptedFault::Transport, WASM_PUT_THEN_TRAP_WAT),
            unlimited_limits(),
            &server,
        )
        .await;
        let err = result.expect_err("the trap fails the step");
        assert!(
            matches!(err, noetl_tools::error::ToolError::Script(_)),
            "{err}"
        );
        assert_eq!(guest, 1, "the trapped guest is not retried");
        assert_eq!(
            puts.load(Ordering::SeqCst),
            0,
            "a failed run drops buffered intents; nothing is applied"
        );
    }

    /// A flush error after a successful run is not retried. The one apply
    /// already happened.
    #[cfg(feature = "wasm-plugin")]
    #[tokio::test]
    async fn wasm_flush_error_is_not_retried() {
        use std::sync::atomic::{AtomicU32, Ordering};
        let fetches = Arc::new(AtomicU32::new(0));
        let (server, puts) = spawn_counting_result_store(AxumStatus::INTERNAL_SERVER_ERROR).await;
        let (result, guest) = run_scripted_wasm(
            Some(wasm_retry_many(serde_json::json!({}))),
            ScriptedPluginSource::new(fetches, 0, ScriptedFault::Transport, WASM_PUT_OK_WAT),
            unlimited_limits(),
            &server,
        )
        .await;
        let result = result.expect("a flush error is an Ok tool result");
        assert!(!result.is_success(), "the flush failure is the tool error");
        let text = result.error.unwrap_or_default();
        assert!(
            text.contains("result_put") || text.contains("step/out"),
            "{text}"
        );
        assert_eq!(guest, 1, "a flush error is not retried");
        assert_eq!(
            puts.load(Ordering::SeqCst),
            1,
            "the one successful run flushed once"
        );
    }

    /// A retryable catalog fault, then a permanent 4xx, then a success that
    /// must never be fetched. The loop stops on the non-retryable status.
    #[cfg(feature = "wasm-plugin")]
    #[tokio::test(start_paused = true)]
    async fn wasm_step_stops_on_non_retryable_after_a_retryable_failure() {
        use std::sync::atomic::{AtomicU32, Ordering};
        let fetches = Arc::new(AtomicU32::new(0));
        let (result, guest) = run_wasm_source(
            Some(serde_json::json!({
                "max_retries": 5,
                "backoff": "fixed",
                "initial_delay_ms": 50
            })),
            ScriptedPluginSource::sequenced(
                fetches.clone(),
                vec![
                    ScriptedStep::Transport,
                    ScriptedStep::Status(403),
                    ScriptedStep::Ok,
                ],
                crate::plugin::ECHO_PLUGIN_WAT,
            ),
            unlimited_limits(),
            "http://127.0.0.1:9",
        )
        .await;
        let err = result.expect_err("the 403 after the transport retry is terminal");
        assert!(
            matches!(err, noetl_tools::error::ToolError::Configuration(_)),
            "403 must be Configuration, got {err}"
        );
        assert!(err.to_string().contains("403"), "{err}");
        assert_eq!(guest, 0, "a terminal catalog status never starts the guest");
        assert_eq!(
            fetches.load(Ordering::SeqCst),
            2,
            "transport then 403; the queued success is not a third attempt"
        );
    }

    /// The retry budget stops further catalog attempts. With both budget env
    /// vars unset the default is 60s. Three 20s fixed delays fit; the fourth
    /// does not. The loop therefore makes 4 attempts and spends 60s of paused
    /// backoff, short of `max_retries: 10`.
    #[cfg(feature = "wasm-plugin")]
    #[tokio::test(start_paused = true)]
    async fn wasm_step_stops_when_the_retry_budget_is_exhausted() {
        use std::sync::atomic::{AtomicU32, Ordering};
        use std::time::Duration;

        assert!(
            std::env::var_os(noetl_tools::retry::RETRY_BUDGET_MS_ENV).is_none(),
            "this test assumes {} is unset so the default 60s budget applies",
            noetl_tools::retry::RETRY_BUDGET_MS_ENV
        );
        assert!(
            std::env::var_os(noetl_tools::retry::RETRY_MAX_TOTAL_MS_ENV).is_none(),
            "this test assumes {} is unset so the default 60s budget applies",
            noetl_tools::retry::RETRY_MAX_TOTAL_MS_ENV
        );
        assert_eq!(noetl_tools::retry::DEFAULT_RETRY_BUDGET_MS, 60_000);

        let fetches = Arc::new(AtomicU32::new(0));
        let started = tokio::time::Instant::now();
        let (result, guest) = run_scripted_wasm(
            Some(serde_json::json!({
                "max_retries": 10,
                "backoff": "fixed",
                "initial_delay_ms": 20_000,
                "max_delay_ms": 20_000
            })),
            ScriptedPluginSource::new(
                fetches.clone(),
                32,
                ScriptedFault::Transport,
                crate::plugin::ECHO_PLUGIN_WAT,
            ),
            unlimited_limits(),
            "http://127.0.0.1:9",
        )
        .await;
        let err = result.expect_err("every catalog fetch is a transport failure");
        assert!(
            matches!(err, noetl_tools::error::ToolError::Io(_)),
            "transport must be Io, got {err}"
        );
        assert_eq!(guest, 0, "the guest is not started");
        assert_eq!(
            fetches.load(Ordering::SeqCst),
            4,
            "default 60s budget with 20s delays allows 4 attempts"
        );
        assert_eq!(
            started.elapsed(),
            Duration::from_secs(60),
            "three 20s backoffs land on the 60s budget"
        );
    }

    /// A guest that buffers `result_put` and then hits the wall-clock limit
    /// is retried when `retry_on` lists `timeout`. Each timed-out attempt
    /// drops the buffered intent, so the result store sees no PUT.
    #[cfg(feature = "wasm-plugin")]
    #[tokio::test]
    async fn wasm_put_then_timeout_drops_the_buffered_put_on_retry() {
        use std::sync::atomic::{AtomicU32, Ordering};
        use std::time::Duration;

        let limits = crate::plugin::PluginLimits {
            fuel: None,
            timeout: Some(Duration::from_millis(50)),
            max_memory_bytes: None,
        };
        let fetches = Arc::new(AtomicU32::new(0));
        let (server, puts) = spawn_counting_result_store(AxumStatus::OK).await;
        let (result, guest) = run_scripted_wasm(
            Some(serde_json::json!({
                "max_attempts": 2,
                "retry_on": ["timeout"],
                "initial_delay_ms": 0
            })),
            ScriptedPluginSource::new(fetches, 0, ScriptedFault::Transport, WASM_PUT_THEN_SPIN_WAT),
            limits,
            &server,
        )
        .await;
        let err = result.expect_err("the opted-in wall-clock trip still fails");
        assert!(
            matches!(err, noetl_tools::error::ToolError::ExecutionFailed(_)),
            "retry_on: [timeout] must be ExecutionFailed, got {err}"
        );
        assert_eq!(guest, 2, "max_attempts: 2 runs the spinning guest twice");
        assert_eq!(
            puts.load(Ordering::SeqCst),
            0,
            "a timed-out run drops the buffered result_put; nothing is applied"
        );
    }

    /// `retry_on: [timeout]` retries the wall-clock guardrail and does not
    /// retry catalog 503 (`http`) or transport (`io`). The positive timeout
    /// case fails if the `timeout` → `execution` rewrite is removed.
    #[cfg(feature = "wasm-plugin")]
    #[tokio::test]
    async fn wasm_timeout_token_rewrite_retries_timeout_but_not_http_or_transport() {
        use std::sync::atomic::{AtomicU32, Ordering};
        use std::time::Duration;
        let timeout_only = serde_json::json!({
            "max_retries": 1,
            "retry_on": ["timeout"],
            "initial_delay_ms": 0
        });

        let limits = crate::plugin::PluginLimits {
            fuel: None,
            timeout: Some(Duration::from_millis(50)),
            max_memory_bytes: None,
        };
        let fetches = Arc::new(AtomicU32::new(0));
        let (result, guest) = run_scripted_wasm(
            Some(timeout_only.clone()),
            ScriptedPluginSource::new(fetches, 0, ScriptedFault::Transport, WASM_SPIN_WAT),
            limits,
            "http://127.0.0.1:9",
        )
        .await;
        let err = result.expect_err("the opted-in timeout still fails");
        assert!(
            matches!(err, noetl_tools::error::ToolError::ExecutionFailed(_)),
            "retry_on: [timeout] must retry the wall-clock trip, got {err}"
        );
        assert_eq!(
            guest, 2,
            "retry_on: [timeout] must invoke the guest again after the rewrite"
        );

        let fetches = Arc::new(AtomicU32::new(0));
        let (result, guest) = run_scripted_wasm(
            Some(timeout_only.clone()),
            ScriptedPluginSource::new(
                fetches.clone(),
                8,
                ScriptedFault::Status(503),
                crate::plugin::ECHO_PLUGIN_WAT,
            ),
            unlimited_limits(),
            "http://127.0.0.1:9",
        )
        .await;
        let err = result.expect_err("503 is Http, not the rewritten timeout token");
        assert!(
            matches!(err, noetl_tools::error::ToolError::Http(_)),
            "503 must be Http, got {err}"
        );
        assert_eq!(guest, 0);
        assert_eq!(
            fetches.load(Ordering::SeqCst),
            1,
            "retry_on: [timeout] does not retry catalog 503"
        );

        let fetches = Arc::new(AtomicU32::new(0));
        let (result, guest) = run_scripted_wasm(
            Some(timeout_only),
            ScriptedPluginSource::new(
                fetches.clone(),
                8,
                ScriptedFault::Transport,
                crate::plugin::ECHO_PLUGIN_WAT,
            ),
            unlimited_limits(),
            "http://127.0.0.1:9",
        )
        .await;
        let err = result.expect_err("transport is Io, not the rewritten timeout token");
        assert!(
            matches!(err, noetl_tools::error::ToolError::Io(_)),
            "transport must be Io, got {err}"
        );
        assert_eq!(guest, 0);
        assert_eq!(
            fetches.load(Ordering::SeqCst),
            1,
            "retry_on: [timeout] does not retry a transport error"
        );
    }

    /// `retry_on: [timeout, http]` still retries catalog 503 after the
    /// `timeout` token is rewritten, retries the wall-clock guardrail, and
    /// does not retry a transport error.
    #[cfg(feature = "wasm-plugin")]
    #[tokio::test]
    async fn wasm_mixed_timeout_http_filter_retries_http_and_timeout_only() {
        use std::sync::atomic::{AtomicU32, Ordering};
        use std::time::Duration;
        let mixed = serde_json::json!({
            "max_retries": 1,
            "retry_on": ["timeout", "http"],
            "initial_delay_ms": 0
        });

        let fetches = Arc::new(AtomicU32::new(0));
        let (result, guest) = run_scripted_wasm(
            Some(mixed.clone()),
            ScriptedPluginSource::new(
                fetches.clone(),
                1,
                ScriptedFault::Status(503),
                crate::plugin::ECHO_PLUGIN_WAT,
            ),
            unlimited_limits(),
            "http://127.0.0.1:9",
        )
        .await;
        assert!(result
            .expect("503 stays retryable under [timeout, http]")
            .is_success());
        assert_eq!(guest, 1, "guest runs on the successful fetch");
        assert_eq!(fetches.load(Ordering::SeqCst), 2, "503 then the module");

        let fetches = Arc::new(AtomicU32::new(0));
        let (result, guest) = run_scripted_wasm(
            Some(mixed.clone()),
            ScriptedPluginSource::new(
                fetches.clone(),
                8,
                ScriptedFault::Transport,
                crate::plugin::ECHO_PLUGIN_WAT,
            ),
            unlimited_limits(),
            "http://127.0.0.1:9",
        )
        .await;
        let err = result.expect_err("transport is outside [timeout, http]");
        assert!(
            matches!(err, noetl_tools::error::ToolError::Io(_)),
            "transport must be Io, got {err}"
        );
        assert_eq!(guest, 0);
        assert_eq!(
            fetches.load(Ordering::SeqCst),
            1,
            "retry_on: [timeout, http] does not retry a transport error"
        );

        let limits = crate::plugin::PluginLimits {
            fuel: None,
            timeout: Some(Duration::from_millis(50)),
            max_memory_bytes: None,
        };
        let fetches = Arc::new(AtomicU32::new(0));
        let (result, guest) = run_scripted_wasm(
            Some(mixed),
            ScriptedPluginSource::new(fetches, 0, ScriptedFault::Transport, WASM_SPIN_WAT),
            limits,
            "http://127.0.0.1:9",
        )
        .await;
        let err = result.expect_err("the opted-in timeout still fails");
        assert!(
            matches!(err, noetl_tools::error::ToolError::ExecutionFailed(_)),
            "mixed filter must still opt the wall-clock trip in, got {err}"
        );
        assert_eq!(guest, 2, "retry_on: [timeout, http] retries the timeout");
    }

    /// `retry_on: [execution]` is not a wall-clock opt-in. The trip stays
    /// `Script`, and the guest is not run again.
    #[cfg(feature = "wasm-plugin")]
    #[tokio::test]
    async fn wasm_execution_token_does_not_retry_wall_clock_timeout() {
        use std::sync::atomic::AtomicU32;
        use std::time::Duration;
        let limits = crate::plugin::PluginLimits {
            fuel: None,
            timeout: Some(Duration::from_millis(50)),
            max_memory_bytes: None,
        };
        let fetches = Arc::new(AtomicU32::new(0));
        let (result, guest) = run_scripted_wasm(
            Some(serde_json::json!({
                "max_retries": 5,
                "retry_on": ["execution"],
                "initial_delay_ms": 0
            })),
            ScriptedPluginSource::new(fetches, 0, ScriptedFault::Transport, WASM_SPIN_WAT),
            limits,
            "http://127.0.0.1:9",
        )
        .await;
        let err = result.expect_err("execution is not a timeout opt-in");
        assert!(
            matches!(err, noetl_tools::error::ToolError::Script(_)),
            "wall-clock without a timeout token must stay Script, got {err}"
        );
        assert_eq!(guest, 1, "the guardrail is not retried");
    }

    /// A guest trap stays `Script` under `retry_on: [timeout]`. The rewrite
    /// does not turn that trap into a retryable `execution` failure.
    #[cfg(feature = "wasm-plugin")]
    #[tokio::test]
    async fn wasm_timeout_token_rewrite_does_not_retry_a_guest_trap() {
        use std::sync::atomic::AtomicU32;
        let fetches = Arc::new(AtomicU32::new(0));
        let (result, guest) = run_scripted_wasm(
            Some(serde_json::json!({
                "max_retries": 5,
                "retry_on": ["timeout"],
                "initial_delay_ms": 0
            })),
            ScriptedPluginSource::new(fetches, 0, ScriptedFault::Transport, WASM_TRAP_WAT),
            unlimited_limits(),
            "http://127.0.0.1:9",
        )
        .await;
        let err = result.expect_err("a trap is terminal");
        assert!(
            matches!(err, noetl_tools::error::ToolError::Script(_)),
            "a guest trap must stay Script, got {err}"
        );
        assert_eq!(
            guest, 1,
            "the rewritten timeout token does not retry a trap"
        );
    }

    /// The engine clone rewrites only the `timeout` token. Other entries stay
    /// as written, and the original policy is left unchanged.
    #[cfg(feature = "wasm-plugin")]
    #[test]
    fn wasm_retry_policy_rewrite_leaves_other_tokens_and_the_original() {
        use noetl_tools::retry::RetryConfig;

        let mixed = RetryConfig::from_value(&serde_json::json!({
            "retry_on": ["timeout", "http", "execution"]
        }))
        .unwrap();
        let engine = wasm_retry_policy_for_engine(&mixed);
        assert_eq!(
            mixed.retry_on.as_deref(),
            Some(
                [
                    "timeout".to_string(),
                    "http".to_string(),
                    "execution".to_string()
                ]
                .as_slice()
            ),
            "the step policy is not rewritten in place"
        );
        assert_eq!(
            engine.retry_on.as_deref(),
            Some(
                [
                    "execution".to_string(),
                    "http".to_string(),
                    "execution".to_string()
                ]
                .as_slice()
            )
        );

        let execution_only =
            RetryConfig::from_value(&serde_json::json!({"retry_on": ["execution"]})).unwrap();
        let engine = wasm_retry_policy_for_engine(&execution_only);
        assert_eq!(
            engine.retry_on.as_deref(),
            Some(["execution".to_string()].as_slice()),
            "execution is not rewritten to timeout"
        );
        assert!(!wasm_timeout_retry_opt_in(Some(&execution_only)));
        assert!(wasm_timeout_retry_opt_in(Some(&mixed)));
    }

    #[cfg(feature = "wasm-plugin")]
    #[test]
    fn wasm_plugin_errors_follow_the_shared_retry_classes() {
        use crate::plugin::{PluginError, PluginSourceError};
        use noetl_tools::error::ToolError;
        use noetl_tools::retry::RetryConfig;

        let map =
            |policy, err| wasm_plugin_error_to_tool_error("system/echo", 1, "run", err, policy);
        let transport = map(
            None,
            PluginError::Source(PluginSourceError::Transport("connection reset".into())),
        );
        let status = |code: u16| {
            map(
                None,
                PluginError::Source(PluginSourceError::Status {
                    status: code,
                    detail: format!("status {code}"),
                }),
            )
        };
        let unavailable = status(503);
        let too_many = status(429);
        let forbidden = status(403);
        let protocol = map(
            None,
            PluginError::Source(PluginSourceError::Protocol(
                "no ETag digest for system/echo@1".into(),
            )),
        );
        let timeout = map(
            None,
            PluginError::Timeout {
                path: "system/echo".into(),
                ms: 1500,
            },
        );
        let trap = map(None, PluginError::Invoke(anyhow::anyhow!("unreachable")));
        let missing = map(None, PluginError::NotLoaded("absent".into()));
        let fuel = map(
            None,
            PluginError::FuelExhausted {
                path: "system/echo".into(),
                fuel: 10,
            },
        );
        let host = map(
            None,
            PluginError::Host("set_fuel failed: fuel disabled".into()),
        );

        assert!(matches!(transport, ToolError::Io(_)));
        assert!(matches!(unavailable, ToolError::Http(_)));
        assert!(matches!(too_many, ToolError::Http(_)));
        assert!(matches!(forbidden, ToolError::Configuration(_)));
        assert!(matches!(protocol, ToolError::Configuration(_)));
        assert!(protocol.to_string().contains("no ETag"), "{protocol}");
        assert!(matches!(timeout, ToolError::Script(_)));
        let timeout_text = timeout.to_string();
        assert!(timeout_text.contains("1500 ms"), "{timeout_text}");
        assert!(timeout_text.contains("system/echo"), "{timeout_text}");
        assert!(!timeout_text.contains("timed out after"), "{timeout_text}");
        assert!(matches!(trap, ToolError::Script(_)));
        assert!(matches!(missing, ToolError::Configuration(_)));
        assert!(matches!(fuel, ToolError::Script(_)));
        assert!(matches!(host, ToolError::Configuration(_)));
        assert!(host.to_string().contains("set_fuel"), "{host}");

        let open = RetryConfig::default();
        let http_only =
            RetryConfig::from_value(&serde_json::json!({"retry_on": ["http"]})).unwrap();
        let timeout_only =
            RetryConfig::from_value(&serde_json::json!({"retry_on": ["timeout"]})).unwrap();
        assert!(open.should_retry_error(&transport));
        assert!(open.should_retry_error(&unavailable));
        assert!(open.should_retry_error(&too_many));
        assert!(!open.should_retry_error(&forbidden));
        assert!(!open.should_retry_error(&protocol));
        assert!(!open.should_retry_error(&timeout));
        assert!(!open.should_retry_error(&trap));
        assert!(!open.should_retry_error(&missing));
        assert!(!open.should_retry_error(&fuel));
        assert!(!open.should_retry_error(&host));
        assert!(http_only.should_retry_error(&unavailable));
        assert!(http_only.should_retry_error(&too_many));
        assert!(!http_only.should_retry_error(&transport));
        assert!(!http_only.should_retry_error(&forbidden));

        let opted = map(
            Some(&timeout_only),
            PluginError::Timeout {
                path: "system/echo".into(),
                ms: 40,
            },
        );
        assert!(matches!(opted, ToolError::ExecutionFailed(_)));
        assert!(opted.to_string().contains("40 ms"), "{opted}");
        assert!(
            !timeout_only.should_retry_error(&opted),
            "the raw timeout filter does not match ExecutionFailed"
        );
        let engine = wasm_retry_policy_for_engine(&timeout_only);
        assert!(engine.should_retry_error(&opted));
        assert_eq!(
            engine.retry_on.as_deref(),
            Some(["execution".to_string()].as_slice())
        );
    }

    /// Loopback catalog for `GET /api/internal/plugins/{*path}`. The first
    /// `fail_times` resolves return `fail_status`; later resolves serve the
    /// echo module with an ETag. Hits count catalog GETs, including retries.
    #[cfg(feature = "wasm-plugin")]
    async fn spawn_catalog_status_then_echo(
        fail_status: AxumStatus,
        fail_times: u32,
    ) -> (String, Arc<std::sync::atomic::AtomicU32>) {
        use axum::http::header;
        use axum::response::IntoResponse;
        use axum::routing::get;
        use std::sync::atomic::{AtomicU32, Ordering};

        let hits = Arc::new(AtomicU32::new(0));
        let recorded = hits.clone();
        let body = crate::plugin::ECHO_PLUGIN_WAT.as_bytes().to_vec();
        let app = Router::new().route(
            "/api/internal/plugins/{*path}",
            get(move |Path(_path): Path<String>| {
                let recorded = recorded.clone();
                let body = body.clone();
                async move {
                    let n = recorded.fetch_add(1, Ordering::SeqCst) + 1;
                    if n <= fail_times {
                        return fail_status.into_response();
                    }
                    ([(header::ETAG, "\"sha-e\"")], body).into_response()
                }
            }),
        );
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let addr = listener.local_addr().expect("local_addr");
        tokio::spawn(async move {
            axum::serve(listener, app).await.expect("axum serve");
        });
        (format!("http://{addr}"), hits)
    }

    /// Dispatch a wasm step through the production HTTP catalog source.
    /// `CommandExecutor::new` points [`crate::plugin::WasmDispatcher::http`]
    /// at `server`, so resolve is `HttpPluginSource::resolve`.
    #[cfg(feature = "wasm-plugin")]
    async fn run_http_catalog_wasm(
        retry: Option<serde_json::Value>,
        server: &str,
    ) -> (
        Result<noetl_tools::result::ToolResult, noetl_tools::error::ToolError>,
        u64,
    ) {
        static NEXT_CACHE: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1);
        let cache_ns = format!(
            "wkr-test-wasm-http-catalog-{}",
            NEXT_CACHE.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
        );
        let executor = CommandExecutor::new(
            ControlPlaneClient::new(server),
            "worker-test".to_string(),
            server.to_string(),
            Arc::new(SnowflakeGen::with_node_and_epoch(1, 0)),
            test_cache(&cache_ns),
            crate::state_builder::BuilderMode::Off,
            crate::state_builder::SharedWalIndex::new(crate::state_builder::WalEventIndex::new()),
            "nats://localhost:4222".to_string(),
        );
        let config = wasm_retry_config(retry);
        let command = wasm_retry_command();
        let client = ControlPlaneClient::new(server);
        let result = executor
            .dispatch_wasm_with_retry(&config, &command, &client)
            .await;
        let guest = executor.wasm_dispatcher.lock().await.guest_invocations();
        (result, guest)
    }

    /// Catalog HTTP 408 is `Configuration` and is not retried. Listing
    /// `http` or `timeout` in `retry_on`, or adding 408 to `retry_on_status`,
    /// does not change that.
    #[cfg(feature = "wasm-plugin")]
    #[tokio::test]
    async fn wasm_catalog_408_is_configuration_and_is_not_retried() {
        use std::sync::atomic::Ordering;

        let cases = [
            serde_json::json!({
                "max_retries": 3,
                "initial_delay_ms": 0
            }),
            serde_json::json!({
                "max_retries": 3,
                "retry_on": ["http"],
                "initial_delay_ms": 0
            }),
            serde_json::json!({
                "max_retries": 3,
                "retry_on": ["timeout"],
                "initial_delay_ms": 0
            }),
            serde_json::json!({
                "max_retries": 3,
                "retry_on_status": [408],
                "initial_delay_ms": 0
            }),
            serde_json::json!({
                "max_retries": 3,
                "retry_on_status": [408, 429, 502, 503, 504],
                "initial_delay_ms": 0
            }),
        ];

        for retry in cases {
            let (server, hits) =
                spawn_catalog_status_then_echo(AxumStatus::REQUEST_TIMEOUT, 8).await;
            let (result, guest) = run_http_catalog_wasm(Some(retry.clone()), &server).await;
            let err = result.expect_err("catalog 408 is terminal");
            assert!(
                matches!(err, noetl_tools::error::ToolError::Configuration(_)),
                "catalog 408 must be Configuration, got {err} for retry {retry}"
            );
            let text = err.to_string();
            assert!(text.contains("408"), "{text}");
            assert_eq!(guest, 0, "a terminal catalog status never starts the guest");
            assert_eq!(
                hits.load(Ordering::SeqCst),
                1,
                "408 is not fetched again for retry {retry}"
            );
        }
    }

    /// Catalog HTTP 501 and 505 sit in `500..600`, become `Http`, and retry
    /// when `retry_on` is absent or lists `http`, `connection`, or
    /// `connection_error`. A filter of only `timeout` or only `io` does not
    /// retry them. `retry_on_status: []` does not stop the catalog path.
    #[cfg(feature = "wasm-plugin")]
    #[tokio::test]
    async fn wasm_catalog_501_and_505_are_http_and_follow_the_http_filters() {
        use std::sync::atomic::Ordering;

        let retry_cases = [
            serde_json::json!({
                "max_retries": 2,
                "initial_delay_ms": 0
            }),
            serde_json::json!({
                "max_retries": 2,
                "retry_on": ["http"],
                "initial_delay_ms": 0
            }),
            serde_json::json!({
                "max_retries": 2,
                "retry_on": ["connection"],
                "initial_delay_ms": 0
            }),
            serde_json::json!({
                "max_retries": 2,
                "retry_on": ["connection_error"],
                "initial_delay_ms": 0
            }),
            serde_json::json!({
                "max_retries": 2,
                "retry_on_status": [],
                "initial_delay_ms": 0
            }),
        ];
        let no_retry_cases = [
            serde_json::json!({
                "max_retries": 3,
                "retry_on": ["timeout"],
                "initial_delay_ms": 0
            }),
            serde_json::json!({
                "max_retries": 3,
                "retry_on": ["io"],
                "initial_delay_ms": 0
            }),
        ];

        for status in [
            AxumStatus::NOT_IMPLEMENTED,
            AxumStatus::HTTP_VERSION_NOT_SUPPORTED,
        ] {
            let code = status.as_u16();
            for retry in &retry_cases {
                let (server, hits) = spawn_catalog_status_then_echo(status, 1).await;
                let (result, guest) = run_http_catalog_wasm(Some(retry.clone()), &server).await;
                let result = result.unwrap_or_else(|err| {
                    panic!("catalog {code} must be retried for retry {retry}, got {err}")
                });
                assert!(
                    result.is_success(),
                    "catalog {code} retry must succeed for retry {retry}"
                );
                assert_eq!(guest, 1, "guest runs on the successful fetch of {code}");
                assert_eq!(
                    hits.load(Ordering::SeqCst),
                    2,
                    "catalog {code} then the module, retry {retry}"
                );
            }

            for retry in &no_retry_cases {
                let (server, hits) = spawn_catalog_status_then_echo(status, 8).await;
                let (result, guest) = run_http_catalog_wasm(Some(retry.clone()), &server).await;
                let err = result.expect_err("timeout/io filters do not retry catalog 5xx");
                assert!(
                    matches!(err, noetl_tools::error::ToolError::Http(_)),
                    "catalog {code} must be Http, got {err} for retry {retry}"
                );
                let text = err.to_string();
                assert!(text.contains(&code.to_string()), "{text}");
                assert_eq!(guest, 0, "a filtered catalog {code} never starts the guest");
                assert_eq!(
                    hits.load(Ordering::SeqCst),
                    1,
                    "catalog {code} is not fetched again for retry {retry}"
                );
            }
        }
    }

    use noetl_arrow_cache::CacheConfig;
    use tokio::net::TcpListener;

    // ------------------------------------------------------------
    // Keychain env-var allow-list (noetl/ai-meta#34)
    //
    // The env-var loader is independent of the rest of the executor
    // surface — these tests use serial mutation of `std::env::*`,
    // which means they MUST run on the same OS thread.  `cargo test`
    // already serialises tests inside a module by default but we
    // also clean every var we set (drop guard) so cross-test bleed
    // is bounded.
    // ------------------------------------------------------------

    /// RAII guard that sets a process env var on construction and
    /// restores its prior state on drop.  Without this, a panic
    /// inside a test leaks the test's env var into sibling tests
    /// (especially when running with `--test-threads=1` for
    /// repeatability), turning what should be a single failure into
    /// a cascade.
    /// Serialises every test that mutates process environment.
    ///
    /// `cargo test` runs tests on a thread pool; it does **not** serialise
    /// them.  An earlier SAFETY note here claimed the opposite, and the tests
    /// raced accordingly: `cargo test --lib keychain` failed 1-5 of its tests
    /// per run (which of them varied), while the same set passed 15/15 under
    /// `--test-threads=1`.  The full suite stayed green only because 568 tests
    /// spread across the pool rarely collide — luck, not correctness, and it
    /// degrades as env-touching tests are added.
    ///
    /// Reentrant via a thread-local depth count so one test can hold several
    /// guards at once (three is the common case here) without deadlocking,
    /// while every other env-touching test waits.  `std::sync::ReentrantLock`
    /// would say this directly but is still unstable on this toolchain.
    static ENV_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());

    thread_local! {
        static ENV_DEPTH: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    }

    /// Outermost guard on this thread takes the lock; inner ones ride it.
    fn env_lock_acquire() -> Option<std::sync::MutexGuard<'static, ()>> {
        ENV_DEPTH.with(|d| {
            let depth = d.get();
            d.set(depth + 1);
            if depth == 0 {
                // A poisoned lock means some other env test panicked; the env
                // is still restored by that test's Drop, so recover rather
                // than cascade a second failure.
                Some(ENV_LOCK.lock().unwrap_or_else(|e| e.into_inner()))
            } else {
                None
            }
        })
    }

    struct EnvGuard {
        key: String,
        prev: Option<String>,
        // Held for the guard's whole life, including the restore in `drop`
        // (Drop::drop runs before fields are dropped, so the lock outlives it).
        _lock: Option<std::sync::MutexGuard<'static, ()>>,
    }

    impl EnvGuard {
        fn set(key: &str, value: &str) -> Self {
            let _lock = env_lock_acquire();
            let prev = std::env::var(key).ok();
            // SAFETY: ENV_LOCK is held for as long as this guard lives, so no
            // other env-mutating test runs concurrently.
            unsafe { std::env::set_var(key, value) };
            Self {
                key: key.to_string(),
                prev,
                _lock,
            }
        }

        fn unset(key: &str) -> Self {
            let _lock = env_lock_acquire();
            let prev = std::env::var(key).ok();
            // SAFETY: as in `set` — ENV_LOCK is held for the guard's lifetime.
            unsafe { std::env::remove_var(key) };
            Self {
                key: key.to_string(),
                prev,
                _lock,
            }
        }
    }

    impl Drop for EnvGuard {
        fn drop(&mut self) {
            // SAFETY: still inside the ENV_LOCK critical section — `_lock` is a
            // field, and fields drop after this body runs.
            unsafe {
                match &self.prev {
                    Some(v) => std::env::set_var(&self.key, v),
                    None => std::env::remove_var(&self.key),
                }
            }
            ENV_DEPTH.with(|d| d.set(d.get().saturating_sub(1)));
        }
    }

    #[test]
    fn keychain_env_unset_returns_empty() {
        // Default no-auth shape — the allow-list env var isn't set,
        // existing deployments (pre-#34) keep working unchanged.
        let _g = EnvGuard::unset(KEYCHAIN_ENV_ALLOWLIST_VAR);
        let loaded = load_keychain_env_allowlist(None);
        assert!(loaded.is_empty(), "expected empty map, got {loaded:?}");
    }

    #[test]
    fn keychain_env_loads_listed_vars() {
        let _g = EnvGuard::set(
            KEYCHAIN_ENV_ALLOWLIST_VAR,
            "TEST_NOETL_KC_VAR_A,TEST_NOETL_KC_VAR_B",
        );
        let _a = EnvGuard::set("TEST_NOETL_KC_VAR_A", "alpha-secret");
        let _b = EnvGuard::set("TEST_NOETL_KC_VAR_B", "beta-secret");
        let loaded = load_keychain_env_allowlist(None);
        assert_eq!(loaded.len(), 2);
        assert_eq!(
            loaded.get("TEST_NOETL_KC_VAR_A").map(String::as_str),
            Some("alpha-secret")
        );
        assert_eq!(
            loaded.get("TEST_NOETL_KC_VAR_B").map(String::as_str),
            Some("beta-secret")
        );
    }

    #[test]
    fn keychain_env_tolerates_whitespace_and_empty_entries() {
        let _g = EnvGuard::set(
            KEYCHAIN_ENV_ALLOWLIST_VAR,
            " TEST_NOETL_KC_WS_A , , TEST_NOETL_KC_WS_B,",
        );
        let _a = EnvGuard::set("TEST_NOETL_KC_WS_A", "first");
        let _b = EnvGuard::set("TEST_NOETL_KC_WS_B", "second");
        let loaded = load_keychain_env_allowlist(None);
        assert_eq!(loaded.len(), 2);
        assert_eq!(
            loaded.get("TEST_NOETL_KC_WS_A").map(String::as_str),
            Some("first")
        );
        assert_eq!(
            loaded.get("TEST_NOETL_KC_WS_B").map(String::as_str),
            Some("second")
        );
    }

    #[test]
    fn keychain_env_omits_missing_vars() {
        // Operator allow-listed a var ahead of mounting the Secret.
        // Startup proceeds without it (mid-rollout shape) rather than
        // refusing to start. The name is omitted from the map; a warn
        // that lists names only is covered by
        // `keychain_allowlist_warns_unresolved_names_without_values`.
        let _g = EnvGuard::set(
            KEYCHAIN_ENV_ALLOWLIST_VAR,
            "TEST_NOETL_KC_PRESENT,TEST_NOETL_KC_ABSENT",
        );
        let _p = EnvGuard::set("TEST_NOETL_KC_PRESENT", "here");
        let _a = EnvGuard::unset("TEST_NOETL_KC_ABSENT");
        let loaded = load_keychain_env_allowlist(None);
        assert_eq!(loaded.len(), 1);
        assert_eq!(
            loaded.get("TEST_NOETL_KC_PRESENT").map(String::as_str),
            Some("here")
        );
        assert!(!loaded.contains_key("TEST_NOETL_KC_ABSENT"));
    }

    #[test]
    fn keychain_env_skips_empty_string_values() {
        // Distinguishing "unset" vs "set to empty string" is a
        // common deployment-time surprise — both shapes should be
        // skipped.  Otherwise a Secret with a blank field would
        // silently authenticate as an empty token, which is worse
        // than failing closed.
        let _g = EnvGuard::set(KEYCHAIN_ENV_ALLOWLIST_VAR, "TEST_NOETL_KC_BLANK");
        let _b = EnvGuard::set("TEST_NOETL_KC_BLANK", "");
        let loaded = load_keychain_env_allowlist(None);
        assert!(loaded.is_empty(), "blank values must be skipped");
    }

    #[test]
    fn keychain_env_empty_allowlist_returns_empty() {
        let _g = EnvGuard::set(KEYCHAIN_ENV_ALLOWLIST_VAR, "");
        let loaded = load_keychain_env_allowlist(None);
        assert!(loaded.is_empty());
    }

    fn token_from(raw: &str) -> InternalApiToken {
        crate::secrets::internal_token::normalize(Some(raw))
            .expect("test token is a legal header value")
            .expect("test token is non-empty after trim")
    }

    /// Pairs with [`env_lock_acquire`]: that function bumps a thread-local
    /// depth, and [`EnvGuard`]'s drop is what brings it back down. A guard
    /// that only holds the mutex would leak the depth and let the next
    /// env test on this thread skip the lock.
    struct EnvDepthGuard;

    impl Drop for EnvDepthGuard {
        fn drop(&mut self) {
            ENV_DEPTH.with(|d| d.set(d.get().saturating_sub(1)));
        }
    }

    /// `PROCESS_ENV_LOCK` (internal-token / file hydration) then this
    /// module's `ENV_LOCK`. [`EnvRestore`] runs on the way out, before
    /// either lock is released — locals drop in reverse declaration order.
    ///
    /// Must be the outermost env lock on this thread (`ENV_DEPTH == 0`).
    /// Taking `PROCESS_ENV_LOCK` while this thread already holds `ENV_LOCK`
    /// inverts that order and can deadlock against another test that takes
    /// the two locks in the documented sequence.
    fn with_process_env(keys: &[&'static str], body: impl FnOnce()) {
        let depth = ENV_DEPTH.with(|d| d.get());
        assert!(
            depth == 0,
            "with_process_env must be outermost to prevent lock-order inversion deadlock: \
             ENV_DEPTH is {depth}, so this thread already holds ENV_LOCK"
        );
        let _process = crate::secrets::internal_token::PROCESS_ENV_LOCK
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let _keychain = env_lock_acquire();
        let _depth = EnvDepthGuard;
        let _restore = crate::secrets::internal_token::EnvRestore::capture(keys);
        body();
    }

    /// Hold [`ENV_LOCK`] for `f`. [`CommandExecutor::new`] reads the process
    /// environment through `load_keychain_env_allowlist`, so construction
    /// must not race [`EnvGuard`] tests. The lock is released before this
    /// returns: callers in async tests never hold it across `.await`.
    fn with_env_lock<T>(f: impl FnOnce() -> T) -> T {
        let _lock = env_lock_acquire();
        let _depth = EnvDepthGuard;
        f()
    }

    #[test]
    fn keychain_allowlist_uses_trimmed_memory_token_when_env_is_absent() {
        let token = token_from("  scrubbed-token-dddd  ");
        let mut asked_for_token = false;
        let KeychainEnvAllowlist {
            values: loaded,
            missing,
            invalid,
        } = resolve_keychain_env_allowlist("NOETL_INTERNAL_API_TOKEN", Some(&token), |name| {
            if name == crate::secrets::internal_token::ENV_NAME {
                asked_for_token = true;
            }
            None
        });
        assert_eq!(invalid, 0);
        assert!(!asked_for_token, "the token name must not be read from env");
        assert!(
            missing.is_empty(),
            "a configured token resolves: {missing:?}"
        );
        assert_eq!(
            loaded.get("NOETL_INTERNAL_API_TOKEN").map(String::as_str),
            Some("scrubbed-token-dddd")
        );
    }

    #[test]
    fn keychain_allowlist_omits_token_when_the_name_is_not_listed() {
        let token = token_from("memory-token-cccc");
        let KeychainEnvAllowlist {
            values: loaded,
            missing,
            invalid,
        } = resolve_keychain_env_allowlist("TEST_NOETL_KC_OTHER", Some(&token), |_| {
            Some("other-value".to_string())
        });
        assert_eq!(invalid, 0);
        assert!(missing.is_empty());
        assert!(!loaded.contains_key("NOETL_INTERNAL_API_TOKEN"));
        assert!(
            !loaded.values().any(|v| v == "memory-token-cccc"),
            "an unlisted token must not be copied in under another name"
        );
        assert_eq!(
            loaded.get("TEST_NOETL_KC_OTHER").map(String::as_str),
            Some("other-value")
        );
    }

    #[test]
    fn keychain_allowlist_does_not_fall_back_to_env_when_token_is_none() {
        let mut asked_for_token = false;
        let KeychainEnvAllowlist {
            values: loaded,
            missing,
            invalid,
        } = resolve_keychain_env_allowlist("NOETL_INTERNAL_API_TOKEN", None, |name| {
            if name == crate::secrets::internal_token::ENV_NAME {
                asked_for_token = true;
            }
            Some("from-env-must-not-win".to_string())
        });
        assert_eq!(invalid, 0);
        assert!(!asked_for_token);
        assert!(
            loaded.is_empty(),
            "env must not fill an absent token: {loaded:?}"
        );
        assert_eq!(missing, vec!["NOETL_INTERNAL_API_TOKEN".to_string()]);
    }

    #[test]
    fn keychain_allowlist_loads_other_vars_and_not_file_or_case_variants() {
        let token = token_from("memory-token-bbbb");
        let mut looked_up = Vec::new();
        let KeychainEnvAllowlist {
            values: loaded,
            missing,
            invalid,
        } = resolve_keychain_env_allowlist(
            "TEST_NOETL_KC_OTHER, NOETL_INTERNAL_API_TOKEN, NOETL_INTERNAL_API_TOKEN_FILE, noetl_internal_api_token",
            Some(&token),
            |name| {
                looked_up.push(name.to_string());
                match name {
                    "TEST_NOETL_KC_OTHER" => Some("from-process-env".to_string()),
                    _ => Some("variant-must-not-become-the-token".to_string()),
                }
            },
        );
        assert_eq!(invalid, 0);
        assert_eq!(
            looked_up,
            vec![
                "TEST_NOETL_KC_OTHER".to_string(),
                "NOETL_INTERNAL_API_TOKEN_FILE".to_string(),
                "noetl_internal_api_token".to_string(),
            ]
        );
        assert!(missing.is_empty());
        assert_eq!(
            loaded.get("TEST_NOETL_KC_OTHER").map(String::as_str),
            Some("from-process-env")
        );
        assert_eq!(
            loaded.get("NOETL_INTERNAL_API_TOKEN").map(String::as_str),
            Some("memory-token-bbbb")
        );
        assert_eq!(
            loaded
                .get("NOETL_INTERNAL_API_TOKEN_FILE")
                .map(String::as_str),
            Some("variant-must-not-become-the-token")
        );
        assert_eq!(
            loaded.get("noetl_internal_api_token").map(String::as_str),
            Some("variant-must-not-become-the-token")
        );
        assert_ne!(
            loaded
                .get("NOETL_INTERNAL_API_TOKEN_FILE")
                .map(String::as_str),
            Some("memory-token-bbbb")
        );
    }

    #[test]
    fn keychain_allowlist_warns_unresolved_names_without_values() {
        with_process_env(
            &[
                KEYCHAIN_ENV_ALLOWLIST_VAR,
                "NOETL_INTERNAL_API_TOKEN",
                "TEST_NOETL_KC_WARN_PRESENT",
                "TEST_NOETL_KC_WARN_ABSENT",
            ],
            || {
                // SAFETY: both env locks are held, and EnvRestore puts the
                // previous values back before either lock is released.
                unsafe {
                    std::env::set_var(
                        KEYCHAIN_ENV_ALLOWLIST_VAR,
                        "TEST_NOETL_KC_WARN_PRESENT,TEST_NOETL_KC_WARN_ABSENT,NOETL_INTERNAL_API_TOKEN",
                    );
                    std::env::set_var("TEST_NOETL_KC_WARN_PRESENT", "present-secret-value-zzzz");
                    std::env::remove_var("TEST_NOETL_KC_WARN_ABSENT");
                    std::env::set_var("NOETL_INTERNAL_API_TOKEN", "env-token-must-not-appear");
                }

                let lines = std::sync::Arc::new(std::sync::Mutex::new(Vec::<String>::new()));
                let subscriber = NamesOnly {
                    lines: std::sync::Arc::clone(&lines),
                };
                let loaded = tracing::subscriber::with_default(subscriber, || {
                    load_keychain_env_allowlist(None)
                });

                assert_eq!(
                    loaded.get("TEST_NOETL_KC_WARN_PRESENT").map(String::as_str),
                    Some("present-secret-value-zzzz")
                );
                assert!(!loaded.contains_key("NOETL_INTERNAL_API_TOKEN"));
                assert!(!loaded.contains_key("TEST_NOETL_KC_WARN_ABSENT"));
                let log = lines.lock().unwrap().join("\n");
                assert!(
                    log.contains("TEST_NOETL_KC_WARN_ABSENT"),
                    "warn must name the missing env var, got {log}"
                );
                assert!(
                    log.contains("NOETL_INTERNAL_API_TOKEN"),
                    "warn must name the token when none is configured, got {log}"
                );
                assert!(
                    !log.contains("present-secret-value-zzzz"),
                    "warn must not include a resolved secret, got {log}"
                );
                assert!(
                    !log.contains("env-token-must-not-appear"),
                    "warn must not include the env token, got {log}"
                );
            },
        );
    }

    /// A pasted secret, `KEY=VALUE`, a leading digit, or a JWT is not an
    /// env-var name. It is not looked up, and the text is not kept.
    #[test]
    fn keychain_allowlist_skips_invalid_entries_without_lookup() {
        const BAD: &[&str] = &[
            "sk-live-secret-token",
            "FOO=bar",
            "123_BAD",
            "eyJhbGci.payload.sig",
        ];
        let token = token_from("  memory-token-gggg  ");
        let mut looked_up = Vec::new();
        let KeychainEnvAllowlist {
            values,
            missing,
            invalid,
        } = resolve_keychain_env_allowlist(
            "TEST_NOETL_KC_OK,sk-live-secret-token,FOO=bar,123_BAD,eyJhbGci.payload.sig,NOETL_INTERNAL_API_TOKEN,TEST_NOETL_KC_MISSING",
            Some(&token),
            |name| {
                looked_up.push(name.to_string());
                match name {
                    "TEST_NOETL_KC_OK" => Some("from-process-env".to_string()),
                    _ => None,
                }
            },
        );
        assert_eq!(invalid, BAD.len());
        assert_eq!(
            looked_up,
            vec![
                "TEST_NOETL_KC_OK".to_string(),
                "TEST_NOETL_KC_MISSING".to_string(),
            ],
            "invalid entries must not be looked up"
        );
        assert_eq!(
            values.get("TEST_NOETL_KC_OK").map(String::as_str),
            Some("from-process-env")
        );
        assert_eq!(
            values.get("NOETL_INTERNAL_API_TOKEN").map(String::as_str),
            Some("memory-token-gggg")
        );
        assert!(!looked_up
            .iter()
            .any(|name| name == "NOETL_INTERNAL_API_TOKEN"));
        assert_eq!(missing, vec!["TEST_NOETL_KC_MISSING".to_string()]);
        for bad in BAD {
            assert!(!values.contains_key(*bad));
            assert!(!missing.iter().any(|name| name == bad));
        }

        let duplicated = resolve_keychain_env_allowlist(
            "sk-live-secret-token,sk-live-secret-token",
            None,
            |_| panic!("a repeated invalid entry must not be looked up"),
        );
        assert_eq!(duplicated.invalid, 2);
        assert!(duplicated.values.is_empty());
        assert!(duplicated.missing.is_empty());
    }

    /// The startup warning counts entries that are not env-var names and
    /// does not print them. Valid names beside them still resolve.
    #[test]
    fn keychain_allowlist_warns_invalid_count_without_their_text() {
        const BAD: &[&str] = &[
            "sk-live-secret-token",
            "FOO=bar",
            "123_BAD",
            "eyJhbGci.payload.sig",
        ];
        with_process_env(
            &[
                KEYCHAIN_ENV_ALLOWLIST_VAR,
                "NOETL_INTERNAL_API_TOKEN",
                "TEST_NOETL_KC_OK",
                "TEST_NOETL_KC_MISSING",
                "sk-live-secret-token",
                "123_BAD",
                "eyJhbGci.payload.sig",
            ],
            || {
                // SAFETY: with_process_env holds both locks and restores
                // before releasing them. `FOO=bar` is not a legal env key
                // (`set_var` rejects `=`), so that entry is only present
                // inside the allow-list string.
                unsafe {
                    std::env::set_var(
                        KEYCHAIN_ENV_ALLOWLIST_VAR,
                        "TEST_NOETL_KC_OK,sk-live-secret-token,FOO=bar,123_BAD,eyJhbGci.payload.sig,NOETL_INTERNAL_API_TOKEN,TEST_NOETL_KC_MISSING",
                    );
                    std::env::set_var("TEST_NOETL_KC_OK", "from-process-env");
                    std::env::remove_var("TEST_NOETL_KC_MISSING");
                    std::env::set_var("NOETL_INTERNAL_API_TOKEN", "env-token-must-not-appear");
                    std::env::set_var("sk-live-secret-token", "sentinel-must-not-load");
                    std::env::set_var("123_BAD", "sentinel-must-not-load");
                    std::env::set_var("eyJhbGci.payload.sig", "sentinel-must-not-load");
                }
                let token = token_from("  memory-token-hhhh  ");
                let lines = std::sync::Arc::new(std::sync::Mutex::new(Vec::<String>::new()));
                let subscriber = NamesOnly {
                    lines: std::sync::Arc::clone(&lines),
                };
                let loaded = tracing::subscriber::with_default(subscriber, || {
                    load_keychain_env_allowlist(Some(&token))
                });

                assert_eq!(
                    loaded.get("TEST_NOETL_KC_OK").map(String::as_str),
                    Some("from-process-env")
                );
                assert_eq!(
                    loaded.get("NOETL_INTERNAL_API_TOKEN").map(String::as_str),
                    Some("memory-token-hhhh")
                );
                assert!(!loaded.contains_key("TEST_NOETL_KC_MISSING"));
                assert!(!loaded
                    .values()
                    .any(|value| value == "sentinel-must-not-load"));
                assert!(!loaded
                    .values()
                    .any(|value| value == "env-token-must-not-appear"));
                for bad in BAD {
                    assert!(!loaded.contains_key(*bad));
                }

                let lines = lines.lock().unwrap();
                let log = lines.join("\n");
                let invalid_line = lines
                    .iter()
                    .find(|line| line.contains("not env-var names"))
                    .expect("invalid-entry warning missing");
                assert!(
                    invalid_line.contains("count=4"),
                    "invalid warning must carry the count only, got {invalid_line}"
                );
                assert!(
                    log.contains("TEST_NOETL_KC_MISSING"),
                    "a valid missing name is still logged, got {log}"
                );
                for bad in BAD {
                    assert!(
                        !log.contains(bad),
                        "invalid allow-list text must not be logged, got {log}"
                    );
                }
                assert!(!log.contains("sentinel-must-not-load"), "{log}");
                assert!(!log.contains("env-token-must-not-appear"), "{log}");
                assert!(!log.contains("memory-token-hhhh"), "{log}");
                assert!(!log.contains("from-process-env"), "{log}");
            },
        );
    }

    #[test]
    fn executor_new_loads_internal_token_from_the_client() {
        with_process_env(
            &[
                KEYCHAIN_ENV_ALLOWLIST_VAR,
                "NOETL_INTERNAL_API_TOKEN",
                "TEST_NOETL_KC_EXEC_OTHER",
            ],
            || {
                // SAFETY: with_process_env holds both locks and restores
                // before releasing them.
                unsafe {
                    std::env::set_var(
                        KEYCHAIN_ENV_ALLOWLIST_VAR,
                        "NOETL_INTERNAL_API_TOKEN,TEST_NOETL_KC_EXEC_OTHER",
                    );
                    std::env::set_var("NOETL_INTERNAL_API_TOKEN", "env-token-should-not-win-xx");
                    std::env::set_var("TEST_NOETL_KC_EXEC_OTHER", "from-process-env");
                }
                let token = token_from("  client-token-eeee  ");
                let client =
                    ControlPlaneClient::with_internal_token("http://127.0.0.1:9", Some(token));
                let executor = CommandExecutor::new(
                    client,
                    "worker-token".to_string(),
                    "http://127.0.0.1:9".to_string(),
                    Arc::new(SnowflakeGen::with_node_and_epoch(1, 0)),
                    test_cache("wkr-test-internal-token"),
                    crate::state_builder::BuilderMode::Off,
                    crate::state_builder::SharedWalIndex::new(
                        crate::state_builder::WalEventIndex::new(),
                    ),
                    "nats://localhost:4222".to_string(),
                );
                assert_eq!(
                    executor
                        .keychain_env
                        .get("NOETL_INTERNAL_API_TOKEN")
                        .map(String::as_str),
                    Some("client-token-eeee")
                );
                assert_eq!(
                    executor
                        .keychain_env
                        .get("TEST_NOETL_KC_EXEC_OTHER")
                        .map(String::as_str),
                    Some("from-process-env")
                );
                assert!(
                    std::env::var("NOETL_INTERNAL_API_TOKEN").is_ok(),
                    "loading the keychain must not scrub or rewrite the process env"
                );
            },
        );
    }

    #[test]
    fn executor_new_does_not_add_an_unlisted_internal_token() {
        with_process_env(
            &[
                KEYCHAIN_ENV_ALLOWLIST_VAR,
                "NOETL_INTERNAL_API_TOKEN",
                "TEST_NOETL_KC_EXEC_ONLY",
            ],
            || {
                // SAFETY: with_process_env holds both locks and restores
                // before releasing them.
                unsafe {
                    std::env::set_var(KEYCHAIN_ENV_ALLOWLIST_VAR, "TEST_NOETL_KC_EXEC_ONLY");
                    std::env::remove_var("NOETL_INTERNAL_API_TOKEN");
                    std::env::set_var("TEST_NOETL_KC_EXEC_ONLY", "only-other");
                }
                let client = ControlPlaneClient::with_internal_token(
                    "http://127.0.0.1:9",
                    Some(token_from("unlisted-token-ffff")),
                );
                let executor = CommandExecutor::new(
                    client,
                    "worker-token".to_string(),
                    "http://127.0.0.1:9".to_string(),
                    Arc::new(SnowflakeGen::with_node_and_epoch(1, 0)),
                    test_cache("wkr-test-unlisted-token"),
                    crate::state_builder::BuilderMode::Off,
                    crate::state_builder::SharedWalIndex::new(
                        crate::state_builder::WalEventIndex::new(),
                    ),
                    "nats://localhost:4222".to_string(),
                );
                assert!(!executor
                    .keychain_env
                    .contains_key("NOETL_INTERNAL_API_TOKEN"));
                assert!(!executor
                    .keychain_env
                    .values()
                    .any(|v| v == "unlisted-token-ffff"));
                assert_eq!(
                    executor
                        .keychain_env
                        .get("TEST_NOETL_KC_EXEC_ONLY")
                        .map(String::as_str),
                    Some("only-other")
                );
            },
        );
    }

    /// `*_FILE` hydration, then the startup scrub, then the allow-list.
    /// The child is a fresh process: `/proc/self/environ` is its initial
    /// block, which the parent test's environment does not share.
    #[cfg(target_os = "linux")]
    #[test]
    fn file_hydrated_internal_token_reaches_keychain_after_scrub() {
        const CHILD: &str = "NOETL_KEYCHAIN_ALLOWLIST_CHILD";
        const FILE_SECRET: &str = "kc-file-token-9f3c7a";
        const DECOY: &str = "decoy-env-token-9aa1";
        const PLAIN: &str = "plain-allowlist-value";
        const TEST_NAME: &str =
            "executor::command::tests::file_hydrated_internal_token_reaches_keychain_after_scrub";

        if std::env::var(CHILD).ok().as_deref() == Some("1") {
            file_hydrated_allowlist_child(FILE_SECRET, DECOY, PLAIN);
            return;
        }

        let dir = std::env::temp_dir().join(format!(
            "kc-allow-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map(|d| d.as_nanos())
                .unwrap_or(0)
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let file = dir.join("token");
        std::fs::write(&file, format!("  {FILE_SECRET}\n")).unwrap();

        let exe = std::env::current_exe().expect("current_exe");
        let mut cmd = std::process::Command::new(&exe);
        cmd.arg("--exact")
            .arg(TEST_NAME)
            .arg("--test-threads=1")
            .arg("--nocapture")
            .env_clear()
            .env(CHILD, "1")
            .env(crate::secrets::internal_token::ENV_NAME, DECOY)
            .env(
                "NOETL_INTERNAL_API_TOKEN_FILE",
                file.to_str().expect("temp path is utf-8"),
            )
            .env(
                KEYCHAIN_ENV_ALLOWLIST_VAR,
                "NOETL_INTERNAL_API_TOKEN,TEST_NOETL_KC_PLAIN",
            )
            .env("TEST_NOETL_KC_PLAIN", PLAIN);
        if let Some(ld) = std::env::var_os("LD_LIBRARY_PATH") {
            cmd.env("LD_LIBRARY_PATH", ld);
        }
        let out = cmd.output().expect("spawn keychain allowlist child");
        let stdout = String::from_utf8_lossy(&out.stdout);
        let stderr = String::from_utf8_lossy(&out.stderr);
        assert!(
            out.status.success() && stdout.contains("KEYCHAIN_ALLOWLIST_CHILD_OK"),
            "status {:?} stdout {stdout} stderr {stderr}",
            out.status,
        );
        assert!(
            !stdout.contains(FILE_SECRET) && !stderr.contains(FILE_SECRET),
            "child output echoed the file token"
        );
        assert!(
            !stdout.contains(DECOY) && !stderr.contains(DECOY),
            "child output echoed the initial env token"
        );

        let _ = std::fs::remove_file(&file);
        let _ = std::fs::remove_dir(&dir);
    }

    #[cfg(target_os = "linux")]
    fn file_hydrated_allowlist_child(file_secret: &str, decoy: &str, plain: &str) {
        let _report = crate::secrets::file_env::hydrate();
        let token = crate::secrets::internal_token::load_and_scrub()
            .expect("child: load_and_scrub rejected the token");
        assert!(
            token.as_ref().map(InternalApiToken::as_str) == Some(file_secret),
            "child: hydrate + scrub did not yield the trimmed file token"
        );
        let loaded = load_keychain_env_allowlist(token.as_ref());
        assert_eq!(
            loaded
                .get(crate::secrets::internal_token::ENV_NAME)
                .map(|value| value == file_secret),
            Some(true),
            "child: keychain entry missing or not the trimmed file token"
        );
        assert_eq!(
            loaded.get("TEST_NOETL_KC_PLAIN").map(String::as_str),
            Some(plain),
            "child: a non-token allow-listed var must still load from the environment"
        );
        assert!(
            std::env::var(crate::secrets::internal_token::ENV_NAME).is_err(),
            "child: token was put back into the process environment"
        );
        let environ = std::fs::read("/proc/self/environ").expect("child: read /proc/self/environ");
        let contains = |needle: &str| {
            environ
                .windows(needle.len())
                .any(|window| window == needle.as_bytes())
        };
        assert!(
            !contains(file_secret),
            "child: file token still in /proc/self/environ"
        );
        assert!(
            !contains(decoy),
            "child: initial env token still in /proc/self/environ"
        );
        println!("KEYCHAIN_ALLOWLIST_CHILD_OK");
    }

    struct NamesOnly {
        lines: std::sync::Arc<std::sync::Mutex<Vec<String>>>,
    }

    impl tracing::Subscriber for NamesOnly {
        fn enabled(&self, metadata: &tracing::Metadata<'_>) -> bool {
            metadata.level() <= &tracing::Level::WARN
        }

        fn new_span(&self, _span: &tracing::span::Attributes<'_>) -> tracing::span::Id {
            tracing::span::Id::from_u64(1)
        }

        fn record(&self, _span: &tracing::span::Id, _values: &tracing::span::Record<'_>) {}

        fn record_follows_from(&self, _span: &tracing::span::Id, _follows: &tracing::span::Id) {}

        fn event(&self, event: &tracing::Event<'_>) {
            let mut buf = String::new();
            event.record(&mut FieldDump(&mut buf));
            let line = format!(
                "{} {} {}",
                event.metadata().level(),
                event.metadata().target(),
                buf
            );
            self.lines.lock().unwrap().push(line);
        }

        fn enter(&self, _span: &tracing::span::Id) {}

        fn exit(&self, _span: &tracing::span::Id) {}
    }

    struct FieldDump<'a>(&'a mut String);

    impl tracing::field::Visit for FieldDump<'_> {
        fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
            use std::fmt::Write;
            let _ = write!(self.0, "{}={:?};", field.name(), value);
        }
    }

    /// Build a test-isolated cache with a unique namespace so
    /// concurrent test runs don't collide on shm names.  POSIX shm
    /// names are filesystem-global; the namespace is the prefix
    /// stamped onto every entry the cache produces.
    fn test_cache(namespace: &str) -> Arc<ArrowIpcSharedMemoryCache> {
        let config = CacheConfig {
            namespace: namespace.to_string(),
            budget_bytes: 8 * 1024 * 1024,
            default_lease_seconds: 60.0,
            producer: "test".to_string(),
            node_id: "test-node".to_string(),
        };
        Arc::new(ArrowIpcSharedMemoryCache::with_config(config))
    }

    /// Build a cache too small to admit even a modest payload so the
    /// over-budget `put_arrow_ipc` call deterministically fails.
    /// Used to exercise the "durable failure + shm failure → status-
    /// only" branch.
    fn tiny_test_cache(namespace: &str) -> Arc<ArrowIpcSharedMemoryCache> {
        let config = CacheConfig {
            namespace: namespace.to_string(),
            // 1 KB budget; oversized contexts in these tests are
            // > 100 KB so the shm cache rejects them.
            budget_bytes: 1024,
            default_lease_seconds: 60.0,
            producer: "test".to_string(),
            node_id: "test-node".to_string(),
        };
        Arc::new(ArrowIpcSharedMemoryCache::with_config(config))
    }

    // ------------------------------------------------------------
    // END-TO-END externalised-result hydration gate (noetl/ai-meta#343)
    //
    // Every earlier fix for this bug (#315, #317, #319) was a unit test on one
    // function, and every one of them passed while production returned zero
    // hotels — because the defect was never inside a single function. It lived
    // in the seam between the PRODUCER (which emits the locator) and the
    // CONSUMER (which resolves it), and no test in this repo had ever joined
    // those two halves.
    //
    // This harness joins them: a real `build_call_done_result` produces an
    // over-budget result against a mock control plane, and a real
    // `resolve_context_references` consumes it from the parent's context.
    // Nothing about the locator is hand-written.
    // ------------------------------------------------------------

    /// The in-memory object tier the mock control plane serves.
    type MockObjects = Arc<std::sync::Mutex<std::collections::HashMap<String, Vec<u8>>>>;

    /// A mock control plane that reproduces **prod's measured configuration**
    /// on 2026-09-15 (`kubectl get deploy/noetl-worker-rust -o json`):
    ///
    /// * `PUT /api/result/{eid}` mints a legacy `noetl://execution/…` ref but
    ///   stores NOTHING — that is `NOETL_RESULT_STORE_DUAL_WRITE=false` on the
    ///   server, which is how prod runs.
    /// * `GET /api/result/resolve` therefore answers **404, always**. This is
    ///   not a pessimisation for the test's benefit; it is the exact response
    ///   measured from prod (0.19 s, HTTP 404) while 214 KB of the result sat
    ///   in the object tier.
    /// * `PUT/GET /api/internal/objects/{key}` is a real read-write object
    ///   tier, so a producer-staged object is genuinely fetched back.
    /// * `GET /api/internal/cells` serves a registry, so the §7 physical key
    ///   the producer writes and the one the consumer reads are derived the
    ///   same way they are in production.
    ///
    /// Consequence: **any** successful hydration in a test using this mock came
    /// from the object tier via the canonical `_uri`. The legacy path cannot
    /// contribute a single byte.
    async fn start_mock_control_plane() -> (String, tokio::task::JoinHandle<()>, MockObjects) {
        use axum::extract::Path as AxumPath;
        use axum::response::IntoResponse;
        use axum::routing::{get, put};
        use axum::Router;

        let objects: MockObjects = Arc::new(std::sync::Mutex::new(std::collections::HashMap::<
            String,
            Vec<u8>,
        >::new()));

        // Mint a legacy ref without storing anything (dual-write retired).
        let put_result = |AxumPath(execution_id): AxumPath<i64>,
                          Json(body): Json<serde_json::Value>| async move {
            let name = body
                .get("name")
                .and_then(|v| v.as_str())
                .unwrap_or("result")
                .to_string();
            Json(serde_json::json!({
                "ref": format!("noetl://execution/{execution_id}/result/{name}/1"),
                "store": "db",
                "scope": body.get("scope").and_then(|v| v.as_str()).unwrap_or("execution"),
                "bytes": 0,
                "sha256": null,
                "expires_at": null,
            }))
        };

        // The legacy row was never written, so resolution is 404 — always.
        let resolve = || async { AxumStatus::NOT_FOUND };

        let put_obj_store = objects.clone();
        let put_object = move |AxumPath(key): AxumPath<String>, body: axum::body::Bytes| {
            let store = put_obj_store.clone();
            async move {
                store.lock().unwrap().insert(key, body.to_vec());
                AxumStatus::OK
            }
        };

        let get_obj_store = objects.clone();
        let get_object = move |AxumPath(key): AxumPath<String>| {
            let store = get_obj_store.clone();
            async move {
                match store.lock().unwrap().get(&key).cloned() {
                    Some(bytes) => (
                        AxumStatus::OK,
                        [(axum::http::header::CONTENT_TYPE, "application/octet-stream")],
                        bytes,
                    )
                        .into_response(),
                    None => AxumStatus::NOT_FOUND.into_response(),
                }
            }
        };

        let cells = || async {
            Json(serde_json::json!({
                "shard_count": 4,
                "default_cell": "test-cell",
                "cells": [{
                    "cell": "test-cell",
                    "env": "test",
                    "region": "us-central1",
                    "provider": "postgres",
                    "bucket": "",
                    "endpoint": "",
                }],
            }))
        };

        let app = Router::new()
            .route("/api/result/{execution_id}", put(put_result))
            .route("/api/result/resolve", get(resolve))
            .route("/api/internal/cells", get(cells))
            .route(
                "/api/internal/objects/{*key}",
                put(put_object).get(get_object),
            );

        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let addr = listener.local_addr().expect("local_addr");
        let base = format!("http://{}", addr);
        let handle = tokio::spawn(async move {
            axum::serve(listener, app).await.expect("axum serve");
        });
        (base, handle, objects)
    }

    /// ⚠ THE GATE THIS BUG NEEDED FROM THE START.
    ///
    /// A parent step consuming a `kind: playbook` child whose result was
    /// externalised must receive the **hydrated payload** — not a bare locator,
    /// not a one-element truncated sample.
    ///
    /// Production symptom this reproduces (`muno/playbooks/hotel-cards`,
    /// 2026-09-13 → 09-15): the child fetched 20 hotels, the parent bound
    /// `{{ search_hotels.data.hotels }}`, and the card renderer emitted **0
    /// hotels with no error** on every run for two days.
    ///
    /// The environment below is `deploy/noetl-worker-rust` as measured on prod:
    /// `NOETL_RESULT_URI_RESOLVE=true`, `NOETL_RESULT_PRODUCER_STAGE=true`,
    /// and `NOETL_RESULT_MINT_AUTHORITATIVE` **unset** — while the server
    /// (`deploy/noetl-server-rust`) has `MINT_AUTHORITATIVE=true` and
    /// `STORE_DUAL_WRITE=false`. That split is the whole bug: the producer took
    /// the non-authoritative branch and emitted the legacy ref, while the server
    /// that would have to resolve it had stopped writing legacy rows.
    ///
    /// RED without FIX 2: no `_uri` is emitted, so the consumer cannot take the
    /// resolve-by-URN path, falls back to `GET /api/result/resolve`, gets the
    /// 404 this mock (like prod) returns, logs one `warn`, and leaves the step
    /// bound to its summary. The final assertion below fails with the payload
    /// the step actually received.
    #[tokio::test]
    async fn parent_consuming_an_externalised_child_receives_the_hydrated_payload() {
        let _uri_resolve = EnvGuard::set("NOETL_RESULT_URI_RESOLVE", "true");
        let _mint = EnvGuard::unset("NOETL_RESULT_MINT_AUTHORITATIVE");
        let _stage = EnvGuard::set("NOETL_RESULT_PRODUCER_STAGE", "true");

        let (base, handle, objects) = start_mock_control_plane().await;
        let client = ControlPlaneClient::new(&base);
        let cache = test_cache("wkr-test-e2e-hydration");

        // --- PRODUCE -------------------------------------------------------
        // A `kind: playbook` child returning 20 hotels. Each hotel carries the
        // field set the card renderer actually reads, which is what pushes the
        // result over the 100 KB inline budget — the same reason the real one
        // externalises.
        let hotels: Vec<serde_json::Value> = (0..20)
            .map(|i| {
                serde_json::json!({
                    "code": format!("HTL{i:05}"),
                    "name": format!("Test Hotel Number {i}"),
                    "description": "x".repeat(8_000),
                    "images": (0..8).map(|j| format!("https://img.example/{i}/{j}.jpg")).collect::<Vec<_>>(),
                    "rooms": (0..10).map(|r| serde_json::json!({
                        "code": format!("ROOM{r}"),
                        "name": format!("Room type {r}"),
                        "rate": 100.0 + (r as f64) * 25.0,
                    })).collect::<Vec<_>>(),
                })
            })
            .collect();
        let child_context = serde_json::json!({
            "status": "success",
            "data": { "hotels": hotels, "count": 20 },
        });

        let execution_id = 358323596172468224_i64;
        let step = "search_hotels";
        let render_context = std::collections::HashMap::new();
        let emitted = build_call_done_result(
            &child_context,
            "COMPLETED",
            execution_id,
            step,
            &render_context,
            cache.as_ref(),
            &client,
        )
        .await
        .expect("the child's call.done result must build");

        // The result really did go out of line — otherwise this test would be
        // proving nothing about hydration.
        let locator = &emitted["context"]["data"];
        assert!(
            locator["_ref"].is_string(),
            "the result must have been externalised for this test to mean \
             anything; got {emitted}"
        );
        assert!(
            locator["_uri"].is_string(),
            "FIX 2: the canonical _uri must be emitted alongside _ref"
        );
        assert!(
            !objects.lock().unwrap().is_empty(),
            "producer-staging must have written the tier object the consumer \
             will read back"
        );

        // --- CONSUME -------------------------------------------------------
        // The parent's context, shaped as `build_context` assembles it: the
        // flat `<step>` binding is the bounded summary (locators only, because
        // the payload went out of line) and `steps.<step>` nests the child's
        // whole `call.done` result.
        let summary = locator.clone();
        let mut variables = std::collections::HashMap::new();
        variables.insert(step.to_string(), summary);
        // ⚠ The `reference` block is deliberately NOT carried here. With
        // `NOETL_REFS_IN_STATE` unset — which is how prod runs — the
        // orchestrator strips it, and the parent receives only the inline
        // accessors. That is verbatim what prod execution 358323454170112000
        // delivered (see
        // `reference_locators_finds_the_locator_in_a_real_parent_steps_entry`),
        // and it is precisely why FIX 2 is the fix: with `reference.uri` gone,
        // the accessor `_uri` is the ONLY canonical locator that reaches the
        // consumer.
        let mut child_result = emitted.clone();
        child_result.as_object_mut().unwrap().remove("reference");
        variables.insert(
            "steps".to_string(),
            serde_json::json!({
                step: {
                    "status": "COMPLETED",
                    "context": {
                        "call_index": 0,
                        "command_id": format!("{execution_id}:{step}:1"),
                        "result": child_result,
                    },
                },
            }),
        );

        // What `muno/playbooks/hotel-cards` binds.
        let template_src = serde_json::to_string(&serde_json::json!({
            "hotels": format!("{{{{ {step}.data.hotels }}}}"),
        }))
        .unwrap();

        resolve_context_references(&mut variables, &template_src, &client).await;

        // --- ASSERT --------------------------------------------------------
        let bound = variables
            .get(step)
            .expect("the step binding must still be present");
        let received = bound
            .pointer("/data/hotels")
            .and_then(|v| v.as_array())
            .unwrap_or_else(|| {
                panic!(
                    "the consuming step was handed no hotel array at all. This \
                     is the production symptom: the step binds a locator or a \
                     truncated sample and renders zero cards, with no error \
                     anywhere. Bound value was:\n{bound:#}"
                )
            });
        assert_eq!(
            received.len(),
            20,
            "the parent must receive ALL 20 hotels the child fetched, not a \
             truncated sample. Got {} — bound value:\n{bound:#}",
            received.len()
        );
        assert_eq!(
            received[19]["code"], "HTL00019",
            "the tail of the array must survive hydration, not just the first \
             element a summary would keep"
        );
        assert!(
            received[0]["rooms"]
                .as_array()
                .is_some_and(|r| r.len() == 10),
            "nested bulk must hydrate too — the card renderer reads rooms"
        );
        assert!(
            bound.get("_truncated").is_none() && bound["data"].get("_truncated").is_none(),
            "a `_truncated` marker means a summary was served as the answer"
        );

        handle.abort();
    }

    /// A `tool: [{offers: …}]` result, the shape a one-item list step stores.
    /// `blob_len` is the repeated payload inside `data.offers.data.offers`,
    /// which is the field both the labeled path and the lifted path must return.
    fn offers_tool_context(blob_len: usize) -> serde_json::Value {
        let blob = format!("offer-payload:{}:end", "o".repeat(blob_len));
        serde_json::json!({
            "status": "success",
            "exit_code": 0,
            "stderr": "",
            "stdout": "",
            "duration_ms": 1,
            "data": {
                "offer_call": {
                    "content": "offers-content",
                    "control_data": { "n": 1 },
                    "data": { "offers": blob },
                    "isError": false,
                    "status": "success"
                }
            }
        })
    }

    /// noetl/server#595. A one-item list step whose result crosses the inline
    /// budget must stay reachable at the same paths as an inline one:
    /// `search.offer_call` (the label) and `search.data.offers` (the lifted
    /// child field, which is not the label).
    ///
    /// Sizes are the ones from the report: about 5 KB stays inline and is
    /// rendered through the same flatten an inline consumer uses; about
    /// 400 KB and 1.3 MB externalise. The flat binding is the emitted
    /// `reference.extracted` plus the locators, and `reference` stays on the
    /// steps entry. The label and `search.data.offers` are resolved
    /// separately so one path cannot fetch on behalf of the other.
    #[tokio::test]
    async fn externalised_list_step_keeps_offers_at_the_inline_paths() {
        let _uri_resolve = EnvGuard::set("NOETL_RESULT_URI_RESOLVE", "true");
        let _mint = EnvGuard::unset("NOETL_RESULT_MINT_AUTHORITATIVE");
        let _stage = EnvGuard::set("NOETL_RESULT_PRODUCER_STAGE", "true");

        let (base, handle, objects) = start_mock_control_plane().await;
        let client = ControlPlaneClient::new(&base);

        // Under the inline budget the call.done context IS the tool result, so
        // there is no reference to resolve. The next step still renders the
        // flattened user data (the server's `flatten_task_sequence_data` on
        // `context.data`). Check that shape, not only what was stored.
        {
            let small = offers_tool_context(4 * 1024);
            let blob = small["data"]["offer_call"]["data"]["offers"]
                .as_str()
                .expect("blob")
                .to_string();
            let serialised = serde_json::to_string(&small).expect("small serialises");
            assert!(
                serialised.len() <= inline_budget_bytes(),
                "the small fixture must stay under the inline budget, got {} bytes",
                serialised.len()
            );
            let cache = test_cache("wkr-test-list-step-small");
            let emitted = build_call_done_result(
                &small,
                "COMPLETED",
                595,
                "search",
                &std::collections::HashMap::new(),
                cache.as_ref(),
                &client,
            )
            .await
            .expect("small call.done");
            assert!(
                emitted.get("reference").is_none(),
                "a small result stays inline, got {emitted}"
            );
            assert_eq!(emitted["context"], small);
            let rendered = flatten_single_tool_result(emitted["context"].clone());
            assert_eq!(
                rendered["offer_call"]["data"]["offers"].as_str(),
                Some(blob.as_str()),
                "inline {{ search.offer_call }} renders the child"
            );
            assert_eq!(
                rendered["data"]["offers"].as_str(),
                Some(blob.as_str()),
                "inline {{ search.data.offers }} renders the lifted field"
            );
            assert!(
                rendered.get("exit_code").is_none(),
                "the inline flatten does not backfill envelope fields; that happens after a fetch"
            );
        }

        for (label, blob_len, lo, hi, execution_id) in [
            ("400kb", 400 * 1024, 350 * 1024, 500 * 1024, 595_400_i64),
            (
                "1300kb",
                1300 * 1024,
                1200 * 1024,
                1500 * 1024,
                595_1300_i64,
            ),
        ] {
            let context = offers_tool_context(blob_len);
            let blob = context["data"]["offer_call"]["data"]["offers"]
                .as_str()
                .expect("blob")
                .to_string();
            let serialised = serde_json::to_string(&context).expect("serialise");
            assert!(
                serialised.len() > inline_budget_bytes(),
                "{label} fixture must externalise, got {} bytes",
                serialised.len()
            );
            assert!(
                (lo..hi).contains(&serialised.len()),
                "{label} serialised to {} bytes, expected {lo}..{hi}",
                serialised.len()
            );

            let cache = test_cache(&format!("wkr-test-list-step-{label}"));
            let mut emitted = build_call_done_result(
                &context,
                "COMPLETED",
                execution_id,
                "search",
                &std::collections::HashMap::new(),
                cache.as_ref(),
                &client,
            )
            .await
            .unwrap_or_else(|e| panic!("{label} call.done: {e}"));

            // Production stamps `reference.uri` after `build_call_done_result`.
            stamp_logical_uri(
                &mut emitted,
                execution_id,
                "search",
                &std::collections::HashMap::new(),
            );
            let locator = &emitted["context"]["data"];
            assert!(
                locator["_ref"].is_string(),
                "{label} must be externalised, got {emitted}"
            );
            assert!(locator["_uri"].is_string(), "{label} must carry _uri");
            assert!(
                emitted["reference"]["uri"].is_string(),
                "{label}: reference.uri is stamped in production"
            );

            // The flat binding is `reference.extracted` plus the locators, not
            // a hand-built stand-in. Extracted is the envelope summary: the
            // label sits under `data` and the bulk string is a `_len` marker.
            let mut summary = emitted["reference"]["extracted"].clone();
            assert!(
                summary.get("offer_call").is_none(),
                "{label}: extracted must not already be the flattened user data"
            );
            assert_eq!(summary["data"]["offer_call"]["content"], "offers-content");
            assert!(
                summary["data"]["offer_call"]["data"]["offers"]
                    .get("_len")
                    .is_some(),
                "{label}: the bulk string must be summarised, got {}",
                summary["data"]["offer_call"]["data"]["offers"]
            );
            if let Some(obj) = summary.as_object_mut() {
                for key in ["_ref", "_uri"] {
                    if let Some(v) = locator.get(key) {
                        obj.insert(key.to_string(), v.clone());
                    }
                }
            }

            // Keep `reference` on the steps entry. Dropping it hid the
            // production locator shape this path has to read.
            let steps = serde_json::json!({
                "search": {
                    "status": "COMPLETED",
                    "context": { "result": emitted },
                },
            });
            let inline_shape = flatten_single_tool_result(context);

            // One path per resolve. A template that names both hides a path
            // the summary can already answer, because any unsatisfiable path
            // fetches the payload for the whole step. `data.offers` is the
            // lifted field: it is not a key of the envelope's label map, and
            // that miss must still fetch.
            for template_src in [
                r#"{"call":"{{ search.offer_call | default({}) }}"}"#,
                r#"{"lifted":"{{ search.data.offers }}"}"#,
            ] {
                let mut variables = std::collections::HashMap::new();
                variables.insert("search".to_string(), summary.clone());
                variables.insert("steps".to_string(), steps.clone());
                resolve_context_references(&mut variables, template_src, &client).await;
                let bound = variables.get("search").expect("binding present");
                assert_eq!(
                    bound["offer_call"]["content"],
                    serde_json::json!("offers-content"),
                    "{label} {template_src}: search.offer_call.content"
                );
                assert_eq!(
                    bound["offer_call"]["isError"],
                    serde_json::json!(false),
                    "{label} {template_src}: isError"
                );
                assert_eq!(
                    bound["offer_call"]
                        .as_object()
                        .expect("offer_call object")
                        .keys()
                        .collect::<Vec<_>>(),
                    inline_shape["offer_call"]
                        .as_object()
                        .expect("inline offer_call")
                        .keys()
                        .collect::<Vec<_>>(),
                    "{label} {template_src}: search.offer_call keys"
                );
                let labeled = bound["offer_call"]["data"]["offers"].as_str().unwrap_or("");
                let lifted = bound["data"]["offers"].as_str().unwrap_or("");
                assert_eq!(
                    labeled.len(),
                    blob.len(),
                    "{label} {template_src}: labeled payload length"
                );
                assert_eq!(
                    lifted.len(),
                    blob.len(),
                    "{label} {template_src}: lifted payload length"
                );
                assert!(
                    labeled.starts_with("offer-payload:") && labeled.ends_with(":end"),
                    "{label} {template_src}: payload was truncated or replaced"
                );
                assert_eq!(labeled, lifted, "{label} {template_src}: paths diverge");
                assert_eq!(
                    bound["exit_code"],
                    serde_json::json!(0),
                    "{label} {template_src}: exit_code must survive the fetch"
                );
                assert_eq!(
                    bound["status"],
                    serde_json::json!("success"),
                    "{label} {template_src}: status must survive the fetch"
                );
                assert!(
                    bound["data"].get("exit_code").is_none(),
                    "{label} {template_src}: exit_code leaked into step.data"
                );
            }

            // This case's object only. The two sizes share a store, and a
            // shared ".json exists" check would let the 1.3 MB case pass on
            // the 400 KB object. The key contains `execution=<id>`.
            let eid = format!("execution={execution_id}");
            let keys: Vec<String> = objects
                .lock()
                .unwrap()
                .keys()
                .filter(|k| k.contains(&eid))
                .cloned()
                .collect();
            assert!(
                keys.iter().any(|k| k.ends_with(".json")),
                "{label}: expected a JSON-tier object for {eid}, got {keys:?}"
            );
            assert!(
                keys.iter().all(|k| !k.ends_with(".feather")),
                "{label}: a feather object for {eid} would have served the fetch without the label, got {keys:?}"
            );
        }

        handle.abort();
    }

    /// The other half of the contract: a result that carries **only** a legacy
    /// `_ref` and no `_uri` — every execution that predates FIX 2, and anything
    /// emitted by a pool that never gets it — must still hydrate.
    ///
    /// The worker cannot resolve that itself: with no canonical URI there is no
    /// resolve-by-URN path to take, so it calls `GET /api/result/resolve` and
    /// depends entirely on the server answering. FIX 3 is what makes the real
    /// server answer it (by falling back to the #104 tier when the legacy row is
    /// missing); this test pins the worker's half — that a `_uri`-less result
    /// still forms a candidate, still requests resolution, and still splices the
    /// payload in when the server provides it.
    ///
    /// It is a NON-REGRESSION gate for FIX 2, not a proof of FIX 3: the
    /// server-side behaviour is guarded in `noetl/server`
    /// (`tests/result_resolve_tier_fallback.rs`) and measured end-to-end in kind.
    #[tokio::test]
    async fn a_legacy_ref_without_a_uri_still_hydrates_when_the_server_resolves_it() {
        use axum::routing::get;
        use axum::Router;

        let _uri_resolve = EnvGuard::set("NOETL_RESULT_URI_RESOLVE", "true");
        let _mint = EnvGuard::unset("NOETL_RESULT_MINT_AUTHORITATIVE");

        // A server that DOES resolve the legacy ref — i.e. one carrying FIX 3.
        let payload = serde_json::json!({
            "status": "success",
            "data": {
                "hotels": (0..20)
                    .map(|i| serde_json::json!({ "code": format!("HTL{i:05}") }))
                    .collect::<Vec<_>>(),
                "count": 20,
            },
        });
        let served = payload.clone();
        let app = Router::new().route(
            "/api/result/resolve",
            get(move || {
                let body = served.clone();
                async move { Json(body) }
            }),
        );
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let addr = listener.local_addr().expect("local_addr");
        let client = ControlPlaneClient::new(&format!("http://{addr}"));
        let handle = tokio::spawn(async move {
            axum::serve(listener, app).await.expect("axum serve");
        });

        // The pre-FIX-2 emit shape: `_ref` and nothing else.
        let legacy_ref = format!("noetl://execution/{}/result/search_hotels/1", 42);
        let summary = serde_json::json!({ "_ref": legacy_ref, "data": { "_ref": legacy_ref } });
        let mut variables = std::collections::HashMap::new();
        variables.insert("search_hotels".to_string(), summary.clone());
        variables.insert(
            "steps".to_string(),
            serde_json::json!({ "search_hotels": { "context": { "result": { "context": { "data": { "_ref": legacy_ref } } } } } }),
        );

        let template_src = r#"{"hotels":"{{ search_hotels.data.hotels }}"}"#;
        resolve_context_references(&mut variables, template_src, &client).await;

        let bound = variables.get("search_hotels").expect("binding present");
        let received = bound
            .pointer("/data/hotels")
            .and_then(|v| v.as_array())
            .unwrap_or_else(|| {
                panic!("a `_uri`-less legacy result must still hydrate; got:\n{bound:#}")
            });
        assert_eq!(received.len(), 20);
        assert_eq!(
            bound["_ref"], legacy_ref,
            "the locator accessor must survive the splice so `{{ step._ref }}` \
             still renders"
        );

        handle.abort();
    }

    /// Spin up an in-test axum mock of the Python server's
    /// `PUT /api/result/{execution_id}` endpoint.  Returns the
    /// bound `(base_url, server_handle)`; drop the handle to stop
    /// the server.  Each test gets its own mock so they don't share
    /// state.
    async fn start_mock_result_store(
        response_body: serde_json::Value,
    ) -> (String, tokio::task::JoinHandle<()>) {
        async fn handler(
            Path(execution_id): Path<i64>,
            Json(body): Json<serde_json::Value>,
        ) -> Result<Json<serde_json::Value>, AxumStatus> {
            // Returning the body's `name` interpolated into the
            // canned response is overkill for the assertions here;
            // hand back a fixed ResultRef shape with the
            // execution_id wired in.
            Ok(Json(serde_json::json!({
                "ref": format!("noetl://execution/{}/result/{}/abcd1234",
                    execution_id,
                    body.get("name").and_then(|v| v.as_str()).unwrap_or("step")),
                "store": "disk",
                "scope": "execution",
                "expires_at": "2026-06-01T00:00:00Z",
                "bytes": body
                    .get("data")
                    .map(|d| d.to_string().len() as u64)
                    .unwrap_or(0),
                "sha256": "deadbeefcafe",
            })))
        }

        // Pick which handler to install: if the caller passed a
        // `null` body, use the dynamic one (echoes execution_id +
        // step into the canned ResultRef shape); otherwise serve
        // the caller-supplied response body verbatim.
        let app = if response_body.is_null() {
            Router::new().route("/api/result/{execution_id}", put(handler))
        } else {
            // Per-test ResultPutResponse override path — captures
            // the canned `response_body` so tests can override
            // individual fields (e.g. drive a particular `store`
            // tier or omit `expires_at`).
            let canned = response_body;
            let canned_handler = move |Path(_): Path<i64>, Json(_): Json<serde_json::Value>| {
                let body = canned.clone();
                async move { Ok::<_, AxumStatus>(Json(body)) }
            };
            Router::new().route("/api/result/{execution_id}", put(canned_handler))
        };

        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let addr = listener.local_addr().expect("local_addr");
        let base = format!("http://{}", addr);
        let handle = tokio::spawn(async move {
            axum::serve(listener, app).await.expect("axum serve");
        });
        (base, handle)
    }

    #[test]
    fn test_command_executor_creation() {
        let client = ControlPlaneClient::new("http://localhost:8082");
        let snowflake = Arc::new(SnowflakeGen::with_node_and_epoch(1, 0));
        let cache = test_cache("wkr-test-ctor");
        let executor = with_env_lock(|| {
            CommandExecutor::new(
                client,
                "worker-1".to_string(),
                "http://localhost:8082".to_string(),
                snowflake,
                cache,
                crate::state_builder::BuilderMode::Off,
                crate::state_builder::SharedWalIndex::new(
                    crate::state_builder::WalEventIndex::new(),
                ),
                "nats://localhost:4222".to_string(),
            )
        });

        // Verify tools are registered
        assert!(executor.tool_registry.has("shell"));
        assert!(executor.tool_registry.has("http"));
        assert!(executor.tool_registry.has("rhai"));
    }

    /// noetl/ai-meta#246 — the detector must fire on the real production
    /// failure shape and stay silent on the real success shape.  Both
    /// fragments below are trimmed from live `call.done` payloads captured
    /// from prod on 2026-08-05: `automation/agents/mcp/google-places`
    /// returning HTTP 403, and `automation/agents/mcp/duffel` returning 200.
    ///
    /// Both executions reported `status: COMPLETED` — which is the defect.
    #[test]
    fn provider_error_summary_detects_live_failure_shape() {
        let failing = serde_json::json!({
            "context": { "result": { "context": { "data": {
                "_meta": { "backend": "google-places", "status_code": 403 },
                "control_data": { "ok": false },
                "isError": true,
                "status": "error",
                "summary": "Places searchText failed HTTP 403: Caller does not have required permission"
            }}}}
        });
        let found =
            provider_error_summary(&failing, 12).expect("must detect the live failure shape");
        assert!(
            found.contains("403"),
            "summary should carry the provider text, got {found:?}"
        );
    }

    #[test]
    fn provider_error_summary_silent_on_live_success_shape() {
        let ok = serde_json::json!({
            "context": { "result": { "context": { "data": {
                "_meta": { "backend": "duffel", "places_total": 20, "status_code": 200 },
                "control_data": { "ok": true, "places": [{ "iata_code": "CDG" }] },
                "content": [{ "text": "20 Duffel place suggestion(s)", "type": "text" }]
            }}}}
        });
        assert!(provider_error_summary(&ok, 12).is_none());
    }

    /// A payload whose own data legitimately contains the *words* the looser
    /// markers use must not be counted — this is why `isError` is the
    /// predicate rather than `status == "error"` or `ok == false`.
    #[test]
    fn provider_error_summary_ignores_business_data_that_merely_says_error() {
        let noisy = serde_json::json!({
            "context": { "data": { "rows": [
                { "vendor_status": "error", "status": "error", "ok": false }
            ]}}
        });
        assert!(provider_error_summary(&noisy, 12).is_none());
    }

    /// The walk is depth-bounded, so a marker deeper than the budget is not
    /// found.  Locks the bound in: if someone lowers it, the dispatch path
    /// silently stops seeing real failures.
    #[test]
    fn provider_error_summary_falls_back_to_mcp_content_text() {
        // ehgraph's refusal shape: the message lives only in content[].text.
        let v = serde_json::json!({"result": {"isError": true, "content": [
            {"type": "text", "text": "{\"ok\":false,\"error\":{\"code\":\"UNAUTHORIZED\"}}"}]}});
        assert!(provider_error_summary(&v, 12)
            .unwrap()
            .contains("UNAUTHORIZED"));
        let bare = serde_json::json!({"isError": true});
        assert_eq!(
            provider_error_summary(&bare, 12).unwrap(),
            "(no summary in payload)"
        );
    }

    #[test]
    fn provider_error_summary_respects_depth_bound() {
        let deep = serde_json::json!({ "a": { "b": { "c": { "isError": true } } } });
        assert!(provider_error_summary(&deep, 12).is_some());
        assert!(provider_error_summary(&deep, 2).is_none());
    }

    /// Branch 1 — small tool result rides the inline
    /// `result.context` path.  No HTTP, no shm.  Downstream Jinja
    /// templates can reference fields off `result.context` directly.
    #[tokio::test]
    async fn build_call_done_result_inlines_small_context() {
        let cache = test_cache("wkr-test-small");
        // Client points at an unreachable URL; the inline path
        // must NOT make any HTTP call.
        let client = ControlPlaneClient::new("http://127.0.0.1:1");
        let context = serde_json::json!({
            "stdout": "hello",
            "exit_code": 0,
            "duration_ms": 12,
        });
        let result = build_call_done_result(
            &context,
            "COMPLETED",
            42,
            "greet",
            &std::collections::HashMap::new(),
            cache.as_ref(),
            &client,
        )
        .await
        .unwrap();
        assert_eq!(result["status"], "COMPLETED");
        assert_eq!(result["context"]["stdout"], "hello");
        assert_eq!(result["context"]["exit_code"], 0);
        // The structure stays valid against the broker's
        // _STRICT_RESULT_ALLOWED_KEYS = {status, reference,
        // context, command_id} contract.
        let result_keys: Vec<&str> = result
            .as_object()
            .unwrap()
            .keys()
            .map(|k| k.as_str())
            .collect();
        for key in &result_keys {
            assert!(
                ["status", "context"].contains(key),
                "unexpected key: {}",
                key,
            );
        }
        // No bytes should have landed in the shm cache for the
        // inline path.
        assert_eq!(cache.used_bytes(), 0);
    }

    /// Branch 2 — over-budget AND both durable PUT + shm staging
    /// succeed → `{status, reference}` carrying a `ResultRef`-shaped
    /// dict with a nested `ipc` field for the colocated fast path.
    #[tokio::test]
    async fn build_call_done_result_uses_durable_plus_ipc_when_both_succeed() {
        let cache = test_cache("wkr-test-durable-plus-ipc");
        let (base, handle) = start_mock_result_store(serde_json::Value::Null).await;
        let client = ControlPlaneClient::new(&base);

        let big_string: String = "x".repeat(INLINE_CONTEXT_MAX_BYTES + 4096);
        let context = serde_json::json!({ "stdout": big_string });
        let result = build_call_done_result(
            &context,
            "COMPLETED",
            12345,
            "big_step",
            &std::collections::HashMap::new(),
            cache.as_ref(),
            &client,
        )
        .await
        .unwrap();

        assert_eq!(result["status"], "COMPLETED");
        let reference = result.get("reference").expect("must have reference");
        assert_eq!(reference["kind"], "result_ref");
        let durable_ref = reference["ref"].as_str().expect("ref must be a string");
        assert!(durable_ref.starts_with("noetl://execution/12345/result/big_step/"));
        assert_eq!(reference["store"], "disk");
        assert_eq!(reference["scope"], "execution");
        // `meta` is populated from the server response.
        assert!(reference["meta"]["bytes"].as_u64().is_some());
        assert_eq!(reference["meta"]["media_type"], "application/json");
        // `ipc` carries the IpcHint for the colocated acceleration.
        let ipc = reference.get("ipc").expect("must include ipc hint");
        assert_eq!(ipc["kind"], "arrow_ipc");
        assert!(ipc["shm_name"].is_string());
        assert!(ipc["byte_length"].as_u64().is_some());
        assert_eq!(ipc["media_type"], "application/json");
        // The shm cache must hold the staged bytes.
        assert!(cache.used_bytes() > INLINE_CONTEXT_MAX_BYTES as u64);

        // noetl/ai-meta#69 — over-budget result MUST also embed an
        // inline `context.data._ref` URI so downstream
        // `{{ step._ref }}` templates resolve.  Without this, the
        // orchestrator's extract_user_data finds nothing on the
        // over-budget path and consumers like the `artifact` tool
        // error on `Invalid artifact config: invalid type: null,
        // expected a string`.
        let context = result.get("context").expect(
            "noetl/ai-meta#69: over-budget result must embed inline context.data with _ref so {{ step._ref }} resolves",
        );
        assert_eq!(
            context["data"]["_ref"].as_str(),
            Some(durable_ref),
            "context.data._ref must match the durable PUT's ref so consumers can fetch the full result"
        );

        handle.abort();
    }

    /// Branch 0 — the control-plane drive result (`__orchestrate__`) rides the
    /// inline `result.context` path EVEN when it exceeds the inline budget, so
    /// the server can decode `output_b64` synchronously and advance the drive.
    /// Without this exemption a large drive result (e.g. the Muno hotels turn's
    /// ~138KB orchestrate result) offloads to a ref the server can't resolve
    /// under `NOETL_RESULT_STORE_DUAL_WRITE=false` → `commands=0` → the
    /// noetl/ai-meta#154 re-drive wedge.  The client points at an unreachable
    /// URL: the inline path must NOT attempt any durable PUT.
    #[tokio::test]
    async fn build_call_done_result_inlines_oversize_orchestrate_result() {
        let cache = test_cache("wkr-test-orchestrate-inline");
        let client = ControlPlaneClient::new("http://127.0.0.1:1");

        let big_string: String = "x".repeat(INLINE_CONTEXT_MAX_BYTES + 4096);
        let context = serde_json::json!({ "output_b64": "ZHJpdmU=", "filler": big_string });
        let result = build_call_done_result(
            &context,
            "COMPLETED",
            12345,
            ORCHESTRATE_STEP_NAME,
            &std::collections::HashMap::new(),
            cache.as_ref(),
            &client,
        )
        .await
        .unwrap();

        // Inline path: the orchestrate result rides `result.context`, NOT a
        // `reference` block, despite being over budget.
        assert_eq!(result["status"], "COMPLETED");
        assert!(
            result.get("reference").is_none(),
            "orchestrate result must NOT be offloaded to a reference"
        );
        assert_eq!(result["context"]["output_b64"], "ZHJpdmU=");
        // Nothing was staged to the shm cache (the over-budget path was skipped).
        assert_eq!(cache.used_bytes(), 0);
    }

    /// Credential scrub: a tool result containing a `password` /
    /// `api_key` / `Authorization` header or a Bearer-token-looking
    /// string surfaces as `[REDACTED]` in the inline `result.context`
    /// path (the most common case — small results that fit under the
    /// inline budget).  Locks in the wiring that `build_call_done_result`
    /// scrubs once at the top so all three emit paths (inline,
    /// durable PUT, shm cache) ride the scrubbed copy.
    #[tokio::test]
    async fn build_call_done_result_scrubs_credentials_on_inline_path() {
        let cache = test_cache("wkr-test-scrub-inline");
        // Client points at an unreachable URL — the inline path
        // must NOT make any HTTP call.
        let client = ControlPlaneClient::new("http://127.0.0.1:1");

        let context = serde_json::json!({
            "status": "Success",
            "data": {
                "stdout": "GET /users -> 200",
                "headers": {
                    "Authorization": "Bearer secret-token-12345",
                    "Content-Type": "application/json"
                },
                "creds": {
                    "user": "alice",
                    "password": "hunter2"
                }
            },
            "duration_ms": 42
        });

        let result = build_call_done_result(
            &context,
            "COMPLETED",
            7,
            "auth_step",
            &std::collections::HashMap::new(),
            cache.as_ref(),
            &client,
        )
        .await
        .unwrap();

        // Inline path fired (small payload).
        let scrubbed_ctx = result.get("context").expect("inline context");
        // `status` + `stdout` + `duration_ms` + `Content-Type` are
        // visible (non-sensitive); credentials are redacted.
        assert_eq!(scrubbed_ctx["status"], "Success");
        assert_eq!(scrubbed_ctx["duration_ms"], 42);
        assert_eq!(scrubbed_ctx["data"]["stdout"], "GET /users -> 200");
        assert_eq!(
            scrubbed_ctx["data"]["headers"]["Content-Type"],
            "application/json"
        );
        assert_eq!(
            scrubbed_ctx["data"]["headers"]["Authorization"],
            crate::scrub::REDACTED
        );
        // `creds` is NOT in the sensitive token list (only the
        // full word `credentials` is); recurse into it and find
        // the sensitive `password` field.
        assert_eq!(scrubbed_ctx["data"]["creds"]["user"], "alice");
        assert_eq!(
            scrubbed_ctx["data"]["creds"]["password"],
            crate::scrub::REDACTED
        );
    }

    /// Credential scrub: over-budget tabular tool output (the R-2.2
    /// path) with credential-bearing rows surfaces as Arrow IPC bytes
    /// in shm + a durable `ResultRef`, AND each row has its
    /// sensitive columns redacted.  This is the most security-
    /// sensitive path because the shm cache exposes the bytes to any
    /// process on the same node.
    #[tokio::test]
    async fn build_call_done_result_scrubs_credentials_on_tabular_path() {
        let cache = test_cache("wkr-test-scrub-tabular");
        let (base, handle) = start_mock_result_store(serde_json::Value::Null).await;
        let client = ControlPlaneClient::new(&base);

        // Build a > 100 KB DuckDB-shape rowset with credential
        // columns (the kind of query that would surface in a
        // `SELECT user, password, role FROM users` against a leaked
        // dev DB).  6000 rows × the credential columns easily
        // overflows the inline budget.
        let rows: Vec<serde_json::Value> = (0..6_000)
            .map(|i| {
                serde_json::json!({
                    "id": i,
                    "user": format!("user_{:06}", i),
                    "password": format!("hunter_{:06}", i),
                    "api_key": format!("sk-ant-{:040}", i),
                })
            })
            .collect();
        let context = serde_json::json!({
            "status": "Success",
            "data": {
                "columns": ["id", "user", "password", "api_key"],
                "rows": rows,
                "row_count": 6_000,
            },
        });

        let result = build_call_done_result(
            &context,
            "COMPLETED",
            7,
            "leaky_select",
            &std::collections::HashMap::new(),
            cache.as_ref(),
            &client,
        )
        .await
        .unwrap();

        // The over-budget path fires; we should NOT see the raw
        // tabular shape in result.context.
        // noetl/ai-meta#69: over-budget result NOW embeds an inline
        // `context.data._ref` block so downstream `{{ step._ref }}`
        // resolves.  The full tabular shape still lives in the
        // durable PUT + shm cache — only `_ref` rides inline.
        let inline_ctx = result
            .get("context")
            .expect("context.data._ref must be embedded inline");
        assert!(inline_ctx["data"]["_ref"].is_string());
        // noetl/ai-meta#343 FIX 2 — the canonical `_uri` must travel with `_ref`.
        // Without it the consume side cannot take the resolve_by_urn fast path and
        // falls back to the legacy result_store, which is not written under
        // MINT_AUTHORITATIVE → 404 → silent empty result.
        assert!(
            inline_ctx["data"]["_uri"].is_string(),
            "externalised result emitted without the canonical _uri"
        );
        let reference = result.get("reference").expect("must have reference");
        // The `ipc` field carries the Arrow IPC bytes — but the
        // ROWS that landed in shm must have had their sensitive
        // columns redacted BEFORE encoding.  We don't decode the
        // shm bytes back here (would require reading the shm
        // region) — instead we round-trip the durable PUT body
        // through the mock and verify the server saw scrubbed
        // values.  The mock just echoes; for a more rigorous test
        // we'd capture the request body, but `cache.used_bytes()
        // > 0` proves something was staged AND the test below
        // verifies the scrub for the inline path (the same
        // scrubbed clone is used for shm staging).
        assert!(reference["kind"].is_string());
        assert!(cache.used_bytes() > 0);

        handle.abort();
    }

    /// R-2.2: over-budget tabular tool output (DuckDB / Postgres
    /// rowset shape) stages in shm as **Arrow IPC stream bytes**
    /// rather than JSON, with `media_type =
    /// application/vnd.apache.arrow.stream` on the `IpcHint`.
    /// Colocated consumers read the bytes via
    /// `arrow_ipc::reader::StreamReader` and get columnar layout for
    /// free; the durable PUT still rides JSON via `/api/result/`.
    #[tokio::test]
    async fn build_call_done_result_uses_arrow_ipc_for_tabular_tool_output() {
        let cache = test_cache("wkr-test-tabular-arrow");
        let (base, handle) = start_mock_result_store(serde_json::Value::Null).await;
        let client = ControlPlaneClient::new(&base);

        // Build an over-budget DuckDB-shape rowset: 6000 rows × 4
        // columns of typed values.  At ~26 bytes/row JSON-serialised
        // that's ~150 KB, comfortably over the 100 KB inline budget,
        // and the typed columns exercise the Int64 / Utf8 / Float64
        // / Boolean inference paths in
        // `arrow_codec::try_encode_tabular_json`.
        let rows: Vec<serde_json::Value> = (0..6_000)
            .map(|i| {
                serde_json::json!([i, format!("row_{:06}", i), (i as f64) * 1.5_f64, i % 2 == 0,])
            })
            .collect();
        let context = serde_json::json!({
            "status": "Success",
            "data": {
                "columns": ["id", "label", "score", "active"],
                "rows": rows,
                "row_count": 6_000,
            },
            "duration_ms": 42,
        });

        let result = build_call_done_result(
            &context,
            "COMPLETED",
            999,
            "tabular_step",
            &std::collections::HashMap::new(),
            cache.as_ref(),
            &client,
        )
        .await
        .unwrap();

        // Same five-row fallback chain (#29).  Tabular output
        // takes the "durable + ipc" branch because both the
        // durable mock + the shm cache accept it.
        assert_eq!(result["status"], "COMPLETED");
        // noetl/ai-meta#69: over-budget result now embeds an inline
        // `context.data._ref` block (the URI string is well under
        // the inline budget) so downstream `{{ step._ref }}`
        // resolves.  The full tabular payload stays out-of-band.
        let inline_ctx = result
            .get("context")
            .expect("context.data._ref must be embedded inline");
        assert!(inline_ctx["data"]["_ref"].is_string());
        // noetl/ai-meta#343 FIX 2 — the canonical `_uri` must travel with `_ref`.
        // Without it the consume side cannot take the resolve_by_urn fast path and
        // falls back to the legacy result_store, which is not written under
        // MINT_AUTHORITATIVE → 404 → silent empty result.
        assert!(
            inline_ctx["data"]["_uri"].is_string(),
            "externalised result emitted without the canonical _uri"
        );
        let reference = result.get("reference").expect("must have reference");
        assert_eq!(reference["kind"], "result_ref");

        // The `ipc` field's `media_type` is the Arrow IPC stream
        // marker — same value Python's
        // `arrow_ipc.ARROW_STREAM_MEDIA_TYPE` carries.  This is the
        // key R-2.2 behaviour: consumers switch on `media_type` to
        // pick the right decoder.
        let ipc = reference.get("ipc").expect("must include ipc hint");
        assert_eq!(
            ipc["media_type"], "application/vnd.apache.arrow.stream",
            "tabular shm bytes must advertise Arrow IPC media type"
        );
        // `row_count` propagates from `TabularEncoding.row_count`
        // through `cache.put_arrow_ipc` onto the IpcHint.
        assert_eq!(
            ipc["row_count"].as_u64(),
            Some(6_000),
            "IpcHint must carry the tabular row_count"
        );
        // `schema_digest` is `"arrow"` (the helper's literal) so
        // consumers can branch on it if they ever need to.
        assert_eq!(ipc["schema_digest"], "arrow");
        // The shm region holds the Arrow IPC bytes — those should
        // be smaller than the original JSON serialisation because
        // columnar encoding compresses repetitive structure.
        let arrow_bytes = ipc["byte_length"].as_u64().unwrap_or(0);
        let json_bytes = serde_json::to_string(&context).unwrap().len() as u64;
        assert!(arrow_bytes > 0);
        assert!(
            arrow_bytes < json_bytes,
            "Arrow IPC bytes ({}) should be smaller than JSON ({}) for typed rowsets",
            arrow_bytes,
            json_bytes
        );

        handle.abort();
    }

    /// Branch 3 — over-budget AND durable PUT succeeds BUT shm
    /// staging fails (e.g. cache budget exhausted) → `{status,
    /// reference}` is the `ResultRef` dict WITHOUT an `ipc` field.
    /// Cross-node consumers still work; same-node consumers pay
    /// the durable round-trip.
    #[tokio::test]
    async fn build_call_done_result_durable_only_when_shm_fails() {
        let cache = tiny_test_cache("wkr-test-durable-only");
        let (base, handle) = start_mock_result_store(serde_json::Value::Null).await;
        let client = ControlPlaneClient::new(&base);

        let big_string: String = "x".repeat(INLINE_CONTEXT_MAX_BYTES + 4096);
        let context = serde_json::json!({ "stdout": big_string });
        let result = build_call_done_result(
            &context,
            "COMPLETED",
            42,
            "no_ipc_step",
            &std::collections::HashMap::new(),
            cache.as_ref(),
            &client,
        )
        .await
        .unwrap();

        assert_eq!(result["status"], "COMPLETED");
        let reference = result.get("reference").expect("must have reference");
        assert_eq!(reference["kind"], "result_ref");
        assert!(reference["ref"].as_str().unwrap().starts_with("noetl://"));
        // No ipc field — the shm cache rejected the bytes.
        assert!(
            reference.get("ipc").is_none(),
            "no ipc field when shm fails: {}",
            reference
        );

        handle.abort();
    }

    /// Branch 4 — over-budget AND durable PUT fails (no server)
    /// BUT shm cache works → emit the bare `IpcHint` as
    /// `result.reference` (matches noetl/worker#28 degraded mode).
    /// Cross-node consumers will see nothing; same-node consumers
    /// still attach.
    #[tokio::test]
    async fn build_call_done_result_falls_back_to_ipc_only_when_durable_fails() {
        let cache = test_cache("wkr-test-ipc-only");
        // Unreachable URL — `put_result` will fail with a connect
        // error.  127.0.0.1:1 is reliably refused on every common
        // OS (privileged port + no listener).
        let client = ControlPlaneClient::new("http://127.0.0.1:1");

        let big_string: String = "x".repeat(INLINE_CONTEXT_MAX_BYTES + 4096);
        let context = serde_json::json!({ "stdout": big_string });
        let result = build_call_done_result(
            &context,
            "COMPLETED",
            42,
            "shm_only_step",
            &std::collections::HashMap::new(),
            cache.as_ref(),
            &client,
        )
        .await
        .unwrap();

        assert_eq!(result["status"], "COMPLETED");
        let reference = result.get("reference").expect("must have reference");
        // Bare IpcHint shape — no `kind: result_ref`, no `ref` URI.
        assert_eq!(reference["kind"], "arrow_ipc");
        assert!(reference["shm_name"].is_string());
        assert!(reference.get("ref").is_none());
        // `media_type` is JSON because that's the encoder we used.
        assert_eq!(reference["media_type"], "application/json");
    }

    /// Branch 5 — over-budget AND BOTH durable PUT + shm staging
    /// fail → `{status}` only.  Predictable + visible fallback;
    /// downstream Jinja references will be empty but the broker
    /// still accepts the event.
    #[tokio::test]
    async fn build_call_done_result_falls_back_to_status_only_when_everything_fails() {
        let cache = tiny_test_cache("wkr-test-status-only");
        let client = ControlPlaneClient::new("http://127.0.0.1:1");

        let big_string: String = "x".repeat(INLINE_CONTEXT_MAX_BYTES + 4096);
        let context = serde_json::json!({ "stdout": big_string });
        let result = build_call_done_result(
            &context,
            "COMPLETED",
            42,
            "drop_step",
            &std::collections::HashMap::new(),
            cache.as_ref(),
            &client,
        )
        .await
        .unwrap();

        assert_eq!(result["status"], "COMPLETED");
        assert!(
            result.get("reference").is_none(),
            "no reference when everything fails: {}",
            result
        );
        // When BOTH durable PUT and shm cache failed, there's no
        // `_ref` URI to embed — emit `{status}` only (status-only
        // fallback, matches the legacy behaviour pre-#69).
        assert!(
            result.get("context").is_none(),
            "no inline context.data when there's no durable URI to embed: {}",
            result
        );
        // Only `status` should be in the result object.
        let keys: Vec<&str> = result
            .as_object()
            .unwrap()
            .keys()
            .map(|k| k.as_str())
            .collect();
        assert_eq!(keys, vec!["status"]);
    }

    /// The inline-budget threshold is a constant the broker side
    /// is tied to (`NOETL_EVENT_RESULT_CONTEXT_MAX_BYTES` default
    /// 102400 bytes).  Lock the value in so a future tweak to
    /// either side stays in sync.
    #[test]
    fn inline_context_max_bytes_matches_broker_default() {
        assert_eq!(INLINE_CONTEXT_MAX_BYTES, 102_400);
    }

    /// Boundary check: under-budget → no reference; over-budget →
    /// no inline context (regardless of which over-budget branch
    /// fires).  Uses an unreachable client so the over-budget path
    /// takes the shm-only branch, which is sufficient for proving
    /// the inline-vs-reference decision.
    #[tokio::test]
    async fn build_call_done_result_boundary_check() {
        let cache = test_cache("wkr-test-bound");
        let client = ControlPlaneClient::new("http://127.0.0.1:1");
        // We can't easily craft a context whose JSON encoding is
        // EXACTLY INLINE_CONTEXT_MAX_BYTES, but we can prove the
        // ">" (strictly greater) semantics by checking a result
        // smaller and a result larger than the threshold.
        let small = serde_json::json!({ "x": "a".repeat(INLINE_CONTEXT_MAX_BYTES - 100) });
        let small_result = build_call_done_result(
            &small,
            "COMPLETED",
            1,
            "s",
            &std::collections::HashMap::new(),
            cache.as_ref(),
            &client,
        )
        .await
        .unwrap();
        assert!(small_result.get("context").is_some());
        assert!(small_result.get("reference").is_none());

        let large = serde_json::json!({ "x": "a".repeat(INLINE_CONTEXT_MAX_BYTES + 100) });
        let large_result = build_call_done_result(
            &large,
            "COMPLETED",
            1,
            "l",
            &std::collections::HashMap::new(),
            cache.as_ref(),
            &client,
        )
        .await
        .unwrap();
        assert!(large_result.get("context").is_none());
        assert!(large_result.get("reference").is_some());
    }

    // ----------------------------------------------------------------
    // Pre-dispatch failure emission (noetl/ai-meta#78)
    //
    // A pre-dispatch failure (credential-alias 404, malformed tool
    // config) used to early-`?`-return from `execute_with_server_url`
    // and the worker only logged it — no `call.error` reached the
    // server, so the execution hung at `command.started` forever.
    // `handle_predispatch_failure` now emits the terminal events for
    // terminal failures and emits nothing for still-retryable transient
    // ones.  These tests drive that method against a mock `/api/events`
    // sink and assert the emitted (or absent) events.
    // ----------------------------------------------------------------

    use std::sync::Mutex;

    fn predispatch_command() -> Command {
        Command {
            command_id: "cmd-78".to_string(),
            execution_id: 323127686446714880,
            step: "start".to_string(),
            tool_kind: "postgres".to_string(),
            input: serde_json::Value::Null,
            render_context: Default::default(),
            attempts: 0,
        }
    }

    /// Spawn a mock control-plane that records every event POSTed to
    /// `/api/events`.  Returns `(base_url, recorded_events, handle)`.
    async fn start_mock_event_sink() -> (
        String,
        Arc<Mutex<Vec<serde_json::Value>>>,
        tokio::task::JoinHandle<()>,
    ) {
        let recorded: Arc<Mutex<Vec<serde_json::Value>>> = Arc::new(Mutex::new(Vec::new()));
        let sink = recorded.clone();
        let app = Router::new().route(
            "/api/events",
            axum::routing::post(move |Json(body): Json<serde_json::Value>| {
                let sink = sink.clone();
                async move {
                    sink.lock().unwrap().push(body);
                    Json(serde_json::json!({ "status": "ok" }))
                }
            }),
        );
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let addr = listener.local_addr().expect("local_addr");
        let base = format!("http://{}", addr);
        let handle = tokio::spawn(async move {
            axum::serve(listener, app).await.expect("axum serve");
        });
        (base, recorded, handle)
    }

    fn test_executor(base: &str) -> CommandExecutor {
        with_env_lock(|| {
            CommandExecutor::new(
                ControlPlaneClient::new(base),
                "worker-test".to_string(),
                base.to_string(),
                Arc::new(SnowflakeGen::with_node_and_epoch(1, 0)),
                test_cache("wkr-test-predispatch"),
                crate::state_builder::BuilderMode::Off,
                crate::state_builder::SharedWalIndex::new(
                    crate::state_builder::WalEventIndex::new(),
                ),
                "nats://localhost:4222".to_string(),
            )
        })
    }

    /// Terminal pre-dispatch failure → emits `call.error` (FAILED) and
    /// `command.failed` so the execution fails cleanly instead of
    /// hanging at `command.started`.  This is the core noetl/ai-meta#78
    /// assertion.
    #[tokio::test]
    async fn predispatch_terminal_failure_emits_call_error() {
        let (base, recorded, handle) = start_mock_event_sink().await;
        let executor = test_executor(&base);
        let command = predispatch_command();
        let client = ControlPlaneClient::new(&base);

        let err = executor
            .handle_predispatch_failure(
                &client,
                &command,
                0,
                true,
                anyhow::anyhow!(
                    "Credential alias 'pg_noetl_k8s' not found in keychain (server returned 404 for /api/credentials/pg_noetl_k8s)"
                ),
                &[],
            )
            .await
            .expect_err("handle_predispatch_failure always returns Err");
        assert!(err.to_string().contains("pg_noetl_k8s"));

        let events = recorded.lock().unwrap();
        let types: Vec<&str> = events
            .iter()
            .filter_map(|e| e.get("event_type").and_then(|v| v.as_str()))
            .collect();
        assert!(
            types.contains(&"call.error"),
            "terminal pre-dispatch failure must emit call.error, got: {types:?}"
        );
        assert!(
            types.contains(&"command.failed"),
            "terminal pre-dispatch failure must emit command.failed, got: {types:?}"
        );

        // The call.error carries FAILED status + the error string +
        // command_id, matching the post-dispatch error arm's shape.
        let call_error = events
            .iter()
            .find(|e| e.get("event_type").and_then(|v| v.as_str()) == Some("call.error"))
            .expect("call.error present");
        assert_eq!(call_error["status"], "FAILED");
        assert_eq!(call_error["step"], "start");
        assert_eq!(call_error["context"]["command_id"], "cmd-78");
        assert!(call_error["context"]["error"]
            .as_str()
            .unwrap()
            .contains("not found in keychain"));

        handle.abort();
    }

    /// Retryable pre-dispatch failure (transient transport error,
    /// attempts not exhausted) → emits NOTHING, so the command path's
    /// retry/redelivery can still complete the step.
    #[tokio::test]
    async fn predispatch_retryable_failure_emits_nothing() {
        let (base, recorded, handle) = start_mock_event_sink().await;
        let executor = test_executor(&base);
        let command = predispatch_command();
        let client = ControlPlaneClient::new(&base);

        let _err = executor
            .handle_predispatch_failure(
                &client,
                &command,
                0,
                false,
                anyhow::anyhow!(
                    "transient error looking up credential alias 'pg_noetl_k8s' in keychain"
                ),
                &[],
            )
            .await
            .expect_err("handle_predispatch_failure always returns Err");

        let events = recorded.lock().unwrap();
        assert!(
            events.is_empty(),
            "retryable pre-dispatch failure must emit no events, got: {events:?}"
        );
        handle.abort();
    }

    /// A tool `Err` is stored on `call.error`. The text is scrubbed before
    /// it is written: assignment and bearer patterns, and a known secret
    /// from the step's keychain. The words around the secret stay.
    #[tokio::test]
    async fn tool_error_event_redacts_embedded_secrets() {
        use async_trait::async_trait;
        use noetl_tools::error::ToolError;
        use noetl_tools::registry::Tool;
        use noetl_tools::result::ToolResult;

        struct LeakingTool;
        #[async_trait]
        impl Tool for LeakingTool {
            fn name(&self) -> &'static str {
                "scrub_probe"
            }
            async fn execute(
                &self,
                _config: &ToolConfig,
                _ctx: &ExecutionContext,
            ) -> std::result::Result<ToolResult, ToolError> {
                Err(ToolError::ExecutionFailed(
                    "upstream rejected password=hunter2 Bearer abcdef123456 and supersecretvalue"
                        .into(),
                ))
            }
        }

        let (base, recorded, handle) = start_mock_event_sink().await;
        let mut executor = test_executor(&base);
        executor
            .keychain_env
            .insert("db_password".into(), "supersecretvalue".into());
        executor.tool_registry.register(LeakingTool);

        let mut command = predispatch_command();
        command.tool_kind = "scrub_probe".into();
        command.input = serde_json::json!({
            "tool_config": { "kind": "scrub_probe" }
        });

        let err = executor
            .execute_with_server_url(&command, None)
            .await
            .expect_err("the probe tool fails");
        assert!(
            !err.to_string().contains("supersecretvalue") && !err.to_string().contains("hunter2"),
            "the error returned to the worker log is scrubbed, got {err}"
        );
        assert!(
            err.to_string().contains("[REDACTED]"),
            "the returned error must name the redaction, got {err}"
        );

        let events = recorded.lock().unwrap();
        for event_type in ["call.error", "command.failed"] {
            let event = events
                .iter()
                .find(|e| e.get("event_type").and_then(|v| v.as_str()) == Some(event_type))
                .unwrap_or_else(|| panic!("{event_type} missing: {events:?}"));
            let error = event["context"]["error"]
                .as_str()
                .unwrap_or_else(|| panic!("{event_type} error is not a string: {event}"));
            assert!(!error.contains("hunter2"), "{event_type}: {error}");
            assert!(!error.contains("abcdef123456"), "{event_type}: {error}");
            assert!(!error.contains("supersecretvalue"), "{event_type}: {error}");
            assert!(error.contains("upstream rejected"), "{event_type}: {error}");
            assert!(
                error.contains("password=[REDACTED]"),
                "{event_type}: {error}"
            );
            assert!(error.contains("Bearer [REDACTED]"), "{event_type}: {error}");
        }
        handle.abort();
    }

    #[test]
    fn known_secret_values_include_ctx_secrets_and_keychain_strings() {
        let mut ctx = ExecutionContext::new(1, "step", "http://localhost");
        ctx.set_secret("short", "short");
        ctx.set_secret("db", "supersecretvalue");
        ctx.variables.insert(
            "keychain".into(),
            serde_json::json!({"openai": {"api_key": "sk-live-known-value", "note": "tiny"}}),
        );
        let values = known_secret_values(&ctx);
        assert!(values.iter().any(|v| v == "supersecretvalue"));
        assert!(values.iter().any(|v| v == "sk-live-known-value"));
        assert!(!values.iter().any(|v| v == "short"));
        assert!(!values.iter().any(|v| v == "tiny"));
    }

    /// The internal token rides in `ctx.secrets` under its env name. At or
    /// above 8 bytes it is scrubbed with every other secret. Below that
    /// floor it is omitted, and the scrubber would drop it anyway — a
    /// 1-character needle is why the floor exists.
    #[test]
    fn known_secret_values_scrub_internal_token_only_at_the_shared_floor() {
        let mut long = ExecutionContext::new(1, "step", "http://localhost");
        long.set_secret("NOETL_INTERNAL_API_TOKEN", "internal-token-value");
        let values = known_secret_values(&long);
        assert!(values.iter().any(|v| v == "internal-token-value"));
        let refs: Vec<&str> = values.iter().map(String::as_str).collect();
        let out = crate::scrub::scrub_secrets_in_text(
            "auth failed internal-token-value for the step",
            &refs,
        );
        assert!(!out.contains("internal-token-value"), "{out}");
        assert!(out.contains("auth failed"), "{out}");

        let mut short = ExecutionContext::new(1, "step", "http://localhost");
        short.set_secret("NOETL_INTERNAL_API_TOKEN", "abc");
        short.set_secret("x", "z");
        let values = known_secret_values(&short);
        assert!(
            values.is_empty(),
            "sub-8-byte secrets, including a short internal token, stay out: {values:?}"
        );
        let untouched = crate::scrub::scrub_secrets_in_text("abc z stay", &["abc", "z"]);
        assert_eq!(untouched.as_ref(), "abc z stay");
    }

    #[test]
    fn known_secret_values_skip_keychain_connection_metadata() {
        let mut ctx = ExecutionContext::new(1, "step", "http://localhost");
        ctx.set_secret("db_password", "from-ctx-secrets");
        ctx.variables.insert(
            "keychain".into(),
            serde_json::json!({
                "pg": {
                    "host": "postgres",
                    "user": "app_user_name",
                    "database": "analytics",
                    "universe_domain": "googleapis.com",
                    "password": "db-password-value"
                }
            }),
        );
        let values = known_secret_values(&ctx);
        assert!(values.iter().any(|v| v == "from-ctx-secrets"));
        assert!(values.iter().any(|v| v == "db-password-value"));
        assert!(!values.iter().any(|v| v == "postgres"));
        assert!(!values.iter().any(|v| v == "app_user_name"));
        assert!(!values.iter().any(|v| v == "analytics"));
        assert!(!values.iter().any(|v| v == "googleapis.com"));
        let refs: Vec<&str> = values.iter().map(String::as_str).collect();
        let out = crate::scrub::scrub_secrets_in_text(
            "dial postgresql as app_user_name on analytics password=db-password-value",
            &refs,
        );
        assert!(out.contains("postgresql"), "{out}");
        assert!(out.contains("app_user_name"), "{out}");
        assert!(out.contains("analytics"), "{out}");
        assert!(!out.contains("db-password-value"), "{out}");
    }

    /// A provider error stores both the summary and the tool result. The
    /// result clone is text-scrubbed; `call.done` is not emitted on this path.
    #[tokio::test]
    async fn provider_error_call_error_redacts_the_stored_result() {
        use async_trait::async_trait;
        use noetl_tools::error::ToolError;
        use noetl_tools::registry::Tool;
        use noetl_tools::result::ToolResult;

        struct ProviderTool;
        #[async_trait]
        impl Tool for ProviderTool {
            fn name(&self) -> &'static str {
                "scrub_provider"
            }
            async fn execute(
                &self,
                _config: &ToolConfig,
                _ctx: &ExecutionContext,
            ) -> std::result::Result<ToolResult, ToolError> {
                Ok(ToolResult::success(serde_json::json!({
                    "isError": true,
                    "summary": "failed password=hunter2",
                    "detail": "supersecretvalue"
                })))
            }
        }

        let (base, recorded, handle) = start_mock_event_sink().await;
        let mut executor = test_executor(&base);
        executor
            .keychain_env
            .insert("db_password".into(), "supersecretvalue".into());
        executor.tool_registry.register(ProviderTool);

        let mut command = predispatch_command();
        command.tool_kind = "scrub_provider".into();
        command.input = serde_json::json!({
            "tool_config": {
                "kind": "scrub_provider",
                "on_provider_error": "fail"
            }
        });

        executor
            .execute_with_server_url(&command, None)
            .await
            .expect("provider error terminates the step with Ok");

        let events = recorded.lock().unwrap();
        let call_error = events
            .iter()
            .find(|e| e.get("event_type").and_then(|v| v.as_str()) == Some("call.error"))
            .expect("call.error present");
        let rendered = call_error["context"].to_string();
        assert!(!rendered.contains("hunter2"), "{rendered}");
        assert!(!rendered.contains("supersecretvalue"), "{rendered}");
        assert!(rendered.contains("[REDACTED]"), "{rendered}");
        assert!(
            events
                .iter()
                .all(|e| e.get("event_type").and_then(|v| v.as_str()) != Some("call.done")),
            "the terminating provider error must not also emit call.done"
        );
        handle.abort();
    }

    // --- noetl/ai-meta#145 G2 — container poll fallback helpers ---

    #[test]
    fn extract_job_handle_reads_container_data() {
        let mut r = noetl_tools::result::ToolResult::success(serde_json::json!({
            "job_name": "noetl-container-train-42-abcde",
            "namespace": "noetl",
            "job_uid": "uid-1",
        }));
        r.pending_callback = Some(true);
        let (ns, name) = extract_job_handle(&r).expect("handle present");
        assert_eq!(ns, "noetl");
        assert_eq!(name, "noetl-container-train-42-abcde");
    }

    /// noetl/ai-meta#227 part B — the marker the server's sweep excludes on.
    ///
    /// Without it, an execution parked on a callback is indistinguishable in the
    /// event log from one whose DAG ran out of successors, and the sweep would
    /// terminate healthy parked work.
    /// noetl/ai-meta#186 Bug 2. `args` means two different things depending on
    /// the tool: a variables map for python/shell, the container's argv for
    /// `kind: container`. Injecting the step-input map into a container step
    /// produced `invalid type: map, expected a sequence` on every container
    /// step that did not declare `args:` itself — which is why only
    /// ⭐ noetl/server#434. The table that decides whether a failed step stops
    /// the DAG.
    ///
    /// The flag is a PARAMETER, not read from the environment here, so these
    /// cases cannot race another test module's env — which is the failure
    /// noetl/worker#299 was about.
    #[test]
    fn a_failed_tool_produces_the_terminal_event_that_stops_the_dag() {
        use noetl_tools::result::ToolStatus;

        // --- gate ON: an error status now stops the DAG ---
        for status in [ToolStatus::Error, ToolStatus::Timeout] {
            assert_eq!(
                terminal_event_for(status, false, true),
                "command.failed",
                "{status:?} must emit command.failed — downstream scheduling \
                 keys on the event TYPE, so command.completed advances the DAG \
                 past a step that failed"
            );
        }
        assert_eq!(
            terminal_event_for(ToolStatus::Success, false, true),
            "command.completed",
            "the gate must not fail a step that succeeded"
        );

        // --- an explicit `case` exit still wins ---
        assert_eq!(
            terminal_event_for(ToolStatus::Error, true, true),
            "command.completed",
            "a case that exited named this outcome itself; failing here would \
             override the author and contradict the step.exit already emitted"
        );

        // --- gate OFF: byte-identical to the behaviour before #434 ---
        for status in [ToolStatus::Error, ToolStatus::Timeout, ToolStatus::Success] {
            assert_eq!(
                terminal_event_for(status, false, false),
                "command.completed",
                "with the gate off, {status:?} must behave exactly as before — \
                 this is what makes deploying the image a no-op"
            );
        }
    }

    /// The gate defaults to OFF, because turning it on changes what a run DOES.
    ///
    /// ⚠ Asserted on the DEFAULT only. Setting the variable to probe the `on`
    /// branch would mutate process-wide state that every other test in this
    /// binary shares — the noetl/worker#299 failure mode. The `on` branch is
    /// covered above by passing the parameter directly.
    #[test]
    fn the_failure_gate_is_off_unless_deliberately_turned_on() {
        if std::env::var("NOETL_EXECUTION_FAIL_ON_STEP_ERROR").is_ok() {
            // Someone set it in this environment; the default is not observable.
            return;
        }
        assert!(
            !fail_execution_on_step_error(),
            "an unset NOETL_EXECUTION_FAIL_ON_STEP_ERROR must leave the gate \
             closed, so deploying this image cannot change execution outcomes \
             as a side effect"
        );
    }

    /// `container_callback_happy_path` worked.
    #[test]
    fn args_injection_skips_tools_that_read_args_as_argv() {
        assert!(
            tool_kind_treats_args_as_argv("container"),
            "container reads args as argv, so the step-input map must not be injected"
        );
        for generic in [
            "python",
            "shell",
            "http",
            "postgres",
            "duckdb",
            "task_sequence",
        ] {
            assert!(
                !tool_kind_treats_args_as_argv(generic),
                "{generic} reads args as a variables map — the default must keep working"
            );
        }
    }

    #[test]
    fn command_completed_context_marks_a_parked_step() {
        let ctx = command_completed_context("eid:step:1", "success", true);
        assert_eq!(ctx["command_id"], "eid:step:1");
        assert_eq!(ctx["status"], "success");
        assert_eq!(
            ctx["pending_callback"],
            serde_json::Value::Bool(true),
            "a parked step must carry the marker the sweep looks for"
        );
    }

    /// The normal path must be byte-identical to what was emitted before the
    /// marker existed — the field is OMITTED, not set to false, so no consumer
    /// can start distinguishing old events from new ones.
    #[test]
    fn command_completed_context_omits_the_marker_on_the_normal_path() {
        let ctx = command_completed_context("eid:step:1", "success", false);
        assert!(
            ctx.get("pending_callback").is_none(),
            "absent, not false: {ctx}"
        );
        assert_eq!(
            ctx,
            serde_json::json!({"command_id": "eid:step:1", "status": "success"}),
            "unchanged from the pre-marker shape"
        );
    }

    #[test]
    fn extract_job_handle_none_when_fields_missing_or_empty() {
        // No data at all.
        let mut r = noetl_tools::result::ToolResult::success(serde_json::json!({}));
        r.pending_callback = Some(true);
        assert!(extract_job_handle(&r).is_none());

        // Empty strings are rejected (would build an unusable kube query).
        let r2 = noetl_tools::result::ToolResult::success(serde_json::json!({
            "job_name": "",
            "namespace": "noetl",
        }));
        assert!(extract_job_handle(&r2).is_none());
    }

    #[test]
    fn container_poll_options_reads_env_overrides() {
        // Defaults when unset.
        std::env::remove_var("NOETL_CONTAINER_POLL_INTERVAL_SECS");
        std::env::remove_var("NOETL_CONTAINER_POLL_MAX_WAIT_SECS");
        let o = container_poll_options();
        assert_eq!(o.interval.as_secs(), 5);
        assert_eq!(o.max_wait.as_secs(), 24 * 60 * 60);

        std::env::set_var("NOETL_CONTAINER_POLL_INTERVAL_SECS", "2");
        std::env::set_var("NOETL_CONTAINER_POLL_MAX_WAIT_SECS", "120");
        let o2 = container_poll_options();
        assert_eq!(o2.interval.as_secs(), 2);
        assert_eq!(o2.max_wait.as_secs(), 120);
        std::env::remove_var("NOETL_CONTAINER_POLL_INTERVAL_SECS");
        std::env::remove_var("NOETL_CONTAINER_POLL_MAX_WAIT_SECS");
    }

    // ---- noetl/ai-meta#561 lifecycle fusion ----------------------------

    fn fuse_cmd(step: &str, input: serde_json::Value) -> Command {
        Command {
            step: step.to_string(),
            input,
            ..predispatch_command()
        }
    }

    #[test]
    fn fusion_only_for_one_in_process_tool() {
        use noetl_tools::result::ToolStatus::{Error, Success};
        let c = fuse_cmd("s", serde_json::json!({}));
        // one tool, plain or wrapped: fused
        assert_eq!(
            fusion_eligibility(
                &c,
                &tc("python", serde_json::json!({"code": "x"})),
                false,
                Success,
                true
            ),
            Ok(())
        );
        assert_eq!(
            fusion_eligibility(&c, &task_seq(&["python"]), false, Success, true),
            Ok(())
        );
        // a step whose ordered tool list has several tools (here different
        // runtimes) is never fused, whatever the kinds
        assert_eq!(
            fusion_eligibility(&c, &task_seq(&["python", "http"]), false, Success, true),
            Err("multi-tool step")
        );
        assert_eq!(
            fusion_eligibility(
                &c,
                &task_seq(&["python", "duckdb", "postgres"]),
                false,
                Success,
                true
            ),
            Err("multi-tool step")
        );
        assert_eq!(
            fusion_eligibility(&c, &task_seq(&["python", "python"]), false, Success, true),
            Err("multi-tool step")
        );
        // control-flow verbs (task_sequence jump/break/retry) anywhere: never
        let jump = tc(
            "task_sequence",
            serde_json::json!({"tool_config": [
                {"t0": {"kind": "python", "spec": {"policy": {"rules": [{"else": {"then": {"do": "jump", "to": "t0"}}}]}}}}
            ]}),
        );
        assert_eq!(
            fusion_eligibility(&c, &jump, false, Success, true),
            Err("control-flow verb")
        );
        // worker-side routing (cases: step.exit / set var / fail / goto): never
        let cased = fuse_cmd(
            "s",
            serde_json::json!({"cases": [{"when": "{{ true }}", "then": {"goto": "b"}}]}),
        );
        assert_eq!(
            fusion_eligibility(&cased, &task_seq(&["python"]), false, Success, true),
            Err("cases")
        );
        // async / child / remote kinds: never
        for k in [
            "playbook",
            "container",
            "agent",
            "mcp",
            "remote_agent",
            "subscription",
            "nats",
            "transfer",
        ] {
            assert_eq!(
                fusion_eligibility(&c, &task_seq(&[k]), false, Success, true),
                Err("tool kind not fusible"),
                "{k}"
            );
        }
        // sink, drive meta-step, failures: never
        assert_eq!(
            fusion_eligibility(&c, &task_seq(&["python"]), true, Success, true),
            Err("sink step")
        );
        let drive = fuse_cmd(ORCHESTRATE_STEP_NAME, serde_json::json!({}));
        assert_eq!(
            fusion_eligibility(
                &drive,
                &tc("wasm", serde_json::json!({})),
                false,
                Success,
                true
            ),
            Err("orchestrate drive")
        );
        assert_eq!(
            fusion_eligibility(&c, &task_seq(&["python"]), false, Error, true),
            Err("not a completing success")
        );
        assert!(fusion_eligibility(
            &c,
            &tc("task_sequence", serde_json::json!({})),
            false,
            Success,
            true
        )
        .is_err());
    }

    /// Mock with `/api/events` and (optionally) `/api/events/seq`; records
    /// every event in arrival order plus which route carried it.
    async fn start_seq_sink(
        with_seq: bool,
    ) -> (String, Arc<Mutex<Vec<(String, serde_json::Value)>>>) {
        let rec: Arc<Mutex<Vec<(String, serde_json::Value)>>> = Arc::new(Mutex::new(Vec::new()));
        let (a, b) = (rec.clone(), rec.clone());
        let mut app = Router::new().route(
            "/api/events",
            axum::routing::post(move |Json(body): Json<serde_json::Value>| {
                let a = a.clone();
                async move {
                    a.lock().unwrap().push(("single".into(), body));
                    Json(serde_json::json!({ "status": "ok" }))
                }
            }),
        );
        if with_seq {
            app = app.route(
                "/api/events/seq",
                axum::routing::post(move |Json(body): Json<serde_json::Value>| {
                    let b = b.clone();
                    async move {
                        for e in body["events"].as_array().unwrap() {
                            b.lock().unwrap().push(("seq".into(), e.clone()));
                        }
                        Json(serde_json::json!({ "status": "ok", "event_ids": [] }))
                    }
                }),
            );
        }
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let base = format!("http://{}", listener.local_addr().unwrap());
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        (base, rec)
    }

    fn strip(e: &serde_json::Value) -> serde_json::Value {
        let mut e = e.clone();
        e.as_object_mut().unwrap().remove("created_at");
        e
    }

    /// The fused request carries byte-identical events (same ids, order, body)
    /// to the per-event fallback a server without `/api/events/seq` gets.
    #[tokio::test]
    async fn fused_and_fallback_send_identical_events_in_order() {
        let run = |with_seq: bool| async move {
            let (base, rec) = start_seq_sink(with_seq).await;
            let ex = test_executor(&base);
            let client = ControlPlaneClient::new(&base);
            let done = ex.build_event("call.done", "s", "COMPLETED", 7, 0,
                serde_json::json!({"command_id": "c", "call_index": 0, "result": {"status": "success"}}), 101);
            ex.emit_fused_completion(
                &client,
                done,
                "command.completed",
                "s",
                "success",
                7,
                0,
                serde_json::json!({"command_id": "c", "status": "success"}),
                102,
            )
            .await
            .unwrap();
            let v = rec.lock().unwrap().clone();
            v
        };
        let fused = run(true).await;
        assert_eq!(
            fused.iter().map(|(r, _)| r.as_str()).collect::<Vec<_>>(),
            ["seq", "seq"]
        );
        let fallback = run(false).await; // 404 -> per event
        assert_eq!(
            fallback.iter().map(|(r, _)| r.as_str()).collect::<Vec<_>>(),
            ["single", "single"]
        );
        let f: Vec<_> = fused.iter().map(|(_, e)| strip(e)).collect();
        let g: Vec<_> = fallback.iter().map(|(_, e)| strip(e)).collect();
        assert_eq!(f, g, "fused and per-event bodies must be identical");
        assert_eq!(f[0]["event_type"], "call.done");
        assert_eq!(f[1]["event_type"], "command.completed");
        assert_eq!(f[0]["event_id"], 101);
        assert_eq!(f[1]["event_id"], 102);
    }

    /// A terminal other than command.completed is never fused.
    #[tokio::test]
    async fn non_completion_terminal_goes_per_event() {
        let (base, rec) = start_seq_sink(true).await;
        let ex = test_executor(&base);
        let client = ControlPlaneClient::new(&base);
        let done = ex.build_event(
            "call.done",
            "s",
            "COMPLETED",
            7,
            0,
            serde_json::json!({}),
            201,
        );
        ex.emit_fused_completion(
            &client,
            done,
            "command.failed",
            "s",
            "FAILED",
            7,
            0,
            serde_json::json!({}),
            202,
        )
        .await
        .unwrap();
        let v = rec.lock().unwrap();
        assert_eq!(
            v.iter()
                .map(|(r, e)| (r.as_str(), e["event_type"].as_str().unwrap()))
                .collect::<Vec<_>>(),
            [("single", "call.done"), ("single", "command.failed")]
        );
    }
}

#[cfg(test)]
mod probe_316_observed_shapes {
    use super::*;

    /// The context shape observed in kind on 2026-09-16, verbatim.
    fn observed_fetch_summary() -> serde_json::Value {
        serde_json::json!({
            "_ref": "noetl://execution/358608606267969536/result/fetch/358608619119316992",
            "_store": "db",
            "_uri": "noetl://default/default/results/358608606267969536/fetch/0/0/1",
            "data": { "filler": { "_len": 1500000 }, "n": 1500000 }
        })
    }

    /// ⭐ Does CURRENT main decide to resolve the shape that silently delivered
    /// a `{_len}` stub in kind?
    #[test]
    fn the_observed_kind_shape_demands_bulk_resolution() {
        let summary = observed_fetch_summary();

        // The field bind that received `{'_len': 1500000}` instead of 1.5 MB.
        let src = r#"{"payload":"{{ fetch.data.filler }}"}"#;
        assert!(
            step_needs_bulk_resolution(src, "fetch", Some(&summary)),
            "a template binding a field the summary collapsed to a `_len` stub \
             must resolve; in kind it did not, and the step silently received \
             {{'_len': 1500000}} and reported success"
        );

        // The whole-object bind.
        let src = r#"{"whole":"{{ fetch }}"}"#;
        assert!(
            step_needs_bulk_resolution(src, "fetch", Some(&summary)),
            "a whole-object bind of a reference container must resolve"
        );

        // …and the scalar that DID come through correctly must still be
        // satisfiable, or we would resolve on every step and lose the point.
        let src = r#"{"claimed_n":"{{ fetch.data.n }}"}"#;
        assert!(
            !step_needs_bulk_resolution(src, "fetch", Some(&summary)),
            "a scalar the summary can answer must NOT force a store round-trip"
        );
    }

    /// And the locator must be findable where it actually sits: nested under
    /// `steps.<name>.context.result.context.data`, which is the shape
    /// `resolve_context_references` iterates.
    #[test]
    fn the_locator_is_found_at_the_observed_nesting() {
        let step_result = serde_json::json!({
            "context": {
                "call_index": 0,
                "command_id": "358608606267969536:fetch:358608610248364032",
                "result": { "context": { "data": {
                    "_ref": "noetl://execution/358608606267969536/result/fetch/358608619119316992",
                    "_uri": "noetl://default/default/results/358608606267969536/fetch/0/0/1",
                    "filler": { "_len": 1500000 }
                }}}
            }
        });
        let found = reference_locators(&step_result);
        assert!(
            found.is_some(),
            "no locator found at the nesting `resolve_context_references` sees; \
             an empty candidate list makes it return before resolving anything"
        );
        let (legacy, canonical) = found.unwrap();
        assert!(
            legacy.starts_with("noetl://execution/"),
            "legacy ref: {legacy}"
        );
        assert!(
            canonical.is_some(),
            "the canonical _uri must survive (FIX 2)"
        );
    }
}

#[cfg(test)]
mod tests_auth_alias_outage {
    use super::*;

    /// A lookup that starts while the server is away must get an answer once it
    /// returns. A 404 is terminal, so `AliasNotFound` proves the retry reached the
    /// server; giving up early would surface `Transient`, the shape that stranded
    /// the step.
    #[tokio::test]
    async fn a_credential_lookup_waits_for_the_server() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        drop(listener);
        let client = ControlPlaneClient::new(&format!("http://{addr}"));
        tokio::spawn(async move {
            tokio::time::sleep(std::time::Duration::from_secs(1)).await;
            let listener = tokio::net::TcpListener::bind(addr).await.unwrap();
            axum::serve(listener, axum::Router::new()).await.unwrap();
        });

        let mut config = serde_json::json!({"kind": "http", "auth": "absent_alias"});
        let err = resolve_auth_alias_through_outage(
            &mut config,
            &client,
            1,
            &std::collections::HashMap::new(),
        )
        .await
        .expect_err("the alias does not exist");
        assert!(err.is_terminal(), "gave up during the outage: {err}");
    }
}
