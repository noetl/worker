//! Projection / read-model SHADOW wiring + PRIMARY-serve cutover (EHDB Phase 7
//! shadow, Phase 9 tier-2 primary).
//!
//! EHDB's projection core engine (the `ehdb_reference::projection` driver,
//! ehdb#243) is the read-model builder that Phase 7 puts *on top of* the Phase-6
//! event-log tail, in place of the **PostgreSQL materializer** that today folds
//! `noetl.event` into projected state (the `noetl.event` projection, the
//! per-execution `projection_snapshot`, and the durable consumer offset).  This
//! module is the worker's **driver-selection seam** for that engine, gated by
//! `NOETL_EHDB_PROJECTION`:
//!
//! * `off` (default) — strict no-op.  No engine is opened, no metric recorded;
//!   the worker's `/metrics` and behaviour are byte-identical to a build without
//!   the projection wiring.
//! * `shadow` — **dual-materialize + compare, never serve.**  A batch of events
//!   (typically the Phase-6 event-log tail) is *also* materialized into the EHDB
//!   projection read-models alongside the authoritative Postgres materializer,
//!   and the EHDB read-models are compared against the materializer's observed
//!   output for key / value / ordering parity + checkpoint lag.  Reads are
//!   **never** served from EHDB and the authoritative materializer is untouched.
//! * `primary` — the projection tier's **write** path claims authority
//!   (ai-meta#265 A2): each service-resolved append consults
//!   `primary_serve::decide` and reports the verdict.  Wiring that write path
//!   does not itself make any reader read projections from EHDB.  Reads are a
//!   separate, server-side switch, `NOETL_EHDB_PROJECTION_READ_SOURCE`
//!   (`noetl/server`, ai-meta#265 phase B1, shipped in v3.85.0).
//!   [`PRIMARY_SERVE_ACTIVATED`] is `true`, so this build *can* take the
//!   primary write-path decision; whether it *does* also depends on the
//!   runtime `NOETL_EHDB_PROJECTION` flag (see reversibility).
//!
//! ## Reversibility (the cutover safety property)
//!
//! The cutover is reversible with **two independent levers**:
//!
//! 1. **Runtime flag (operational, on restart, no redeploy)** — flip
//!    `NOETL_EHDB_PROJECTION` from `primary` back to `shadow`/`off` and the
//!    worker's primary write-path decision stops once the worker restarts
//!    with the new value.  Server-side reads are controlled separately by
//!    `NOETL_EHDB_PROJECTION_READ_SOURCE` (`postgres` default).  Zero data
//!    loss: the primary path only ever materializes into
//!    the derived EHDB `KeepAll` projection store by consuming already-authored
//!    events and never mutates/deletes anything the incumbent owns, so the
//!    incumbent read-models are exactly as they were, and the EHDB store stays
//!    whole on disk for a later re-enable.
//! 2. **Compile-time kill switch (structural, belt-and-suspenders)** — set
//!    [`PRIMARY_SERVE_ACTIVATED`] back to `false` and it is structurally
//!    impossible for the build to serve primary regardless of config.
//!
//! ## Boundaries (mirror the rest of `src/ehdb`)
//!
//! * Disabled-by-default no-op (byte-identical `/metrics`).
//! * Control-plane roles (`gateway`/`api`/`server`) refused before any engine
//!   opens — the gateway never touches the data plane.
//! * Bounded (apply-batch cap) + stateless (engine opened + dropped per apply).
//! * **Event-log-authoritative / read-model-derived** — a projection is a
//!   *derived read-model* built by consuming already-authored events; this module
//!   never authors a NoETL event, never reaches `noetl.event` /
//!   `POST /api/events`, and never writes to the authoritative Postgres
//!   materializer (structurally asserted — it only touches the derived EHDB
//!   projection fabric via `ehdb_reference`).

use ehdb_reference::projection::{
    exercise_primary_serve, DEFAULT_RUNNING_STATUS, TERMINAL_EVENT_TYPES,
};
use ehdb_reference::{
    compare_projection_parity, AuthoritativeExecutionState, ExecutionStateView,
    LocalReferenceProjectionEngine, ProjectionApplyRequest, ProjectionDriver, ProjectionEventInput,
    ProjectionParityReport, ProjectionPrimaryInput, ProjectionPrimaryServeReport,
    DEFAULT_LOCAL_REFERENCE_NAMESPACE, DEFAULT_LOCAL_REFERENCE_TENANT,
};

use super::contract::{
    contract_from_env, EhdbClientRole, EhdbContract, EHDB_ENABLED_ENV, EHDB_LOCAL_REFERENCE_LOG_ENV,
};
use super::guard::assert_data_plane_access_allowed;
use super::{metrics, EnvMap};
use crate::snowflake::SnowflakeGen;
use std::sync::OnceLock;

/// The driver-selection flag for the projection tier.
pub const PROJECTION_MODE_ENV: &str = "NOETL_EHDB_PROJECTION";
/// Event-count cap for one shadow apply batch.
pub const MAX_BATCH_ENV: &str = "NOETL_EHDB_PROJECTION_MAX_BATCH";
const DEFAULT_MAX_BATCH: usize = 1_024;
/// Hard ceiling — the crate engine rejects a batch above `MAX_APPLY_BATCH`
/// (4096), so the worker-side clamp never exceeds it.
const MAX_BATCH_CEILING: usize = 4_096;
/// Default consumer identity for the projector checkpoint.
const DEFAULT_CONSUMER: &str = "noetl-projection-shadow";
/// Bound on how many execution-state rows the shadow reads back for the parity
/// comparison — the projection read is bounded like every other EHDB op.
const READBACK_LIMIT: usize = 4_096;

/// Compile-time kill switch for the primary write-path decision
/// (ai-meta#265 A2).  Phase 9 tier 2 activates it (`true`): this build *can*
/// take that write-path decision when `NOETL_EHDB_PROJECTION` is `primary`.
/// Server-side reads are controlled separately by
/// `NOETL_EHDB_PROJECTION_READ_SOURCE`.  Setting this back to `false` is the
/// belt-and-suspenders structural rollback — it makes the primary write-path
/// decision unreachable regardless of config (the `primary` flag then
/// degrades to [`ProjectionOutcome::PrimaryUnavailable`]).
pub const PRIMARY_SERVE_ACTIVATED: bool = true;

/// Which projection engine the tier is driven by.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ProjectionMode {
    /// No EHDB engine; the incumbent Postgres materializer is authoritative.
    Off,
    /// Dual-materialize into EHDB + compare; never serve reads from it.
    Shadow,
    /// Write-path primary (ai-meta#265 A2): activated in this build
    /// ([`PRIMARY_SERVE_ACTIVATED`] is `true`).  Does not by itself serve
    /// read-models to callers.
    Primary,
}

impl ProjectionMode {
    pub fn as_str(&self) -> &'static str {
        match self {
            ProjectionMode::Off => "off",
            ProjectionMode::Shadow => "shadow",
            ProjectionMode::Primary => "primary",
        }
    }

    /// Parse the mode from the env, defaulting to `Off`.  An unrecognised value
    /// is treated as `Off` (fail-safe: an unknown driver never materializes).
    pub fn from_env(env: &EnvMap) -> Self {
        match env
            .get(PROJECTION_MODE_ENV)
            .map(|v| v.trim().to_ascii_lowercase())
            .as_deref()
        {
            Some("shadow") => ProjectionMode::Shadow,
            Some("primary") => ProjectionMode::Primary,
            _ => ProjectionMode::Off,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ProjectionOutcome {
    /// Off mode / EHDB disabled — strict no-op.
    Disabled,
    /// Events materialized into the EHDB read-models and parity held.
    Materialized,
    /// Events materialized but the EHDB read-models diverged from the
    /// authoritative materializer.
    ParityMismatch,
    /// `primary` served the read-models authoritatively from EHDB + dual-run
    /// parity against the incumbent materializer held.
    ServedPrimary,
    /// `primary` served the read-models from EHDB but the dual-run parity against
    /// the incumbent diverged (degraded — surfaces on `last_degraded`).
    PrimaryDivergence,
    /// `primary` requested but primary-serve is not activated this build (the
    /// compile-time kill switch is off).
    PrimaryUnavailable,
    /// Empty batch or a batch over the count cap.
    Rejected,
    /// A control-plane role reached the data-plane engine — refused.
    GuardRefused,
    /// Caller mistake (bad execution id / config).
    Invalid,
    /// The engine errored at runtime.
    Unavailable,
}

impl ProjectionOutcome {
    pub fn as_str(&self) -> &'static str {
        match self {
            ProjectionOutcome::Disabled => "disabled",
            ProjectionOutcome::Materialized => "materialized",
            ProjectionOutcome::ParityMismatch => "parity_mismatch",
            ProjectionOutcome::ServedPrimary => "served_primary",
            ProjectionOutcome::PrimaryDivergence => "primary_divergence",
            ProjectionOutcome::PrimaryUnavailable => "primary_unavailable",
            ProjectionOutcome::Rejected => "rejected",
            ProjectionOutcome::GuardRefused => "guard_refused",
            ProjectionOutcome::Invalid => "invalid",
            ProjectionOutcome::Unavailable => "unavailable",
        }
    }

    pub fn ok(&self) -> bool {
        matches!(
            self,
            ProjectionOutcome::Disabled
                | ProjectionOutcome::Materialized
                | ProjectionOutcome::ServedPrimary
        )
    }

    /// A degraded (but non-fatal) outcome — surfaces on the `last_degraded`
    /// gauge so a divergence or engine hiccup is visible without failing the
    /// authoritative path.
    fn degraded(&self) -> bool {
        matches!(
            self,
            ProjectionOutcome::ParityMismatch
                | ProjectionOutcome::PrimaryDivergence
                | ProjectionOutcome::Unavailable
        )
    }
}

/// Secret-free result of one shadow projection apply.
#[derive(Debug, Clone)]
pub struct ProjectionResult {
    pub mode: ProjectionMode,
    pub outcome: ProjectionOutcome,
    pub role: Option<EhdbClientRole>,
    pub duration_seconds: f64,
    pub detail: Option<String>,
    /// New read-model rows materialized this apply (present on a successful
    /// materialize).
    pub applied: Option<usize>,
    /// The EHDB projector's applied-through global sequence after this apply.
    pub checkpoint: Option<u64>,
    /// The parity verdict against the authoritative materializer (present when a
    /// shadow apply ran).
    pub parity: Option<ProjectionParityReport>,
}

#[derive(Debug, Clone, Default)]
pub struct ProjectionOptions {
    pub tenant: Option<String>,
    pub namespace: Option<String>,
    pub consumer: Option<String>,
    pub transaction_id: Option<String>,
}

fn txn_gen() -> &'static SnowflakeGen {
    static GEN: OnceLock<SnowflakeGen> = OnceLock::new();
    GEN.get_or_init(|| SnowflakeGen::from_env_or_hint("ehdb-proj"))
}

fn new_transaction_id() -> String {
    format!("ehdbproj-{}", txn_gen().next_id())
}

fn truthy(env: &EnvMap, key: &str) -> bool {
    matches!(
        env.get(key)
            .map(|v| v.trim().to_ascii_lowercase())
            .as_deref(),
        Some("1" | "true" | "yes" | "y" | "on")
    )
}

fn bounded_max_batch(env: &EnvMap) -> usize {
    env.get(MAX_BATCH_ENV)
        .and_then(|v| v.trim().parse::<usize>().ok())
        .unwrap_or(DEFAULT_MAX_BATCH)
        .clamp(1, MAX_BATCH_CEILING)
}

/// Build a result (and record its metric).  `applied` / `checkpoint` / `parity`
/// are set by the success path afterward — the early-exit paths leave them
/// `None`.
fn make_result(
    mode: ProjectionMode,
    outcome: ProjectionOutcome,
    role: Option<EhdbClientRole>,
    started: std::time::Instant,
    detail: Option<String>,
    record_metrics: bool,
) -> ProjectionResult {
    let duration_seconds = started.elapsed().as_secs_f64();
    if record_metrics {
        metrics::record_projection(
            "materialize",
            outcome.as_str(),
            outcome.ok(),
            outcome.degraded(),
            duration_seconds,
        );
    }
    ProjectionResult {
        mode,
        outcome,
        role,
        duration_seconds,
        detail,
        applied: None,
        checkpoint: None,
        parity: None,
    }
}

/// Classified by the crate error's Display since the crate does not re-export its
/// error enum: an identifier validation failure is a caller mistake (`Invalid`),
/// an over-cap batch is a caller `Rejected`, any other runtime error is
/// `Unavailable`.
fn classify_helper_error<E: std::fmt::Display>(err: &E) -> ProjectionOutcome {
    let msg = err.to_string();
    if msg.starts_with("invalid identifier") {
        ProjectionOutcome::Invalid
    } else if msg.contains("exceeds bound") {
        ProjectionOutcome::Rejected
    } else {
        ProjectionOutcome::Unavailable
    }
}

fn resolve_contract(
    env: &EnvMap,
    mode: ProjectionMode,
    started: std::time::Instant,
    record_metrics: bool,
) -> Result<EhdbContract, Box<ProjectionResult>> {
    let finish =
        |outcome: ProjectionOutcome, role: Option<EhdbClientRole>, detail: Option<String>| {
            Box::new(make_result(
                mode,
                outcome,
                role,
                started,
                detail,
                record_metrics,
            ))
        };

    let contract = match contract_from_env(env) {
        Ok(c) => c,
        Err(err) => {
            let role = super::contract::safe_client_role(env);
            let outcome = if role.map(|r| r.is_control_plane()).unwrap_or(false) {
                ProjectionOutcome::GuardRefused
            } else {
                ProjectionOutcome::Invalid
            };
            return Err(finish(outcome, role, Some(err.0)));
        }
    };

    if let Err(err) = assert_data_plane_access_allowed(contract.role, "materialize") {
        return Err(finish(
            ProjectionOutcome::GuardRefused,
            Some(contract.role),
            Some(err.to_string()),
        ));
    }
    if !contract.uses_local_reference_runtime() || contract.local_reference_log.is_none() {
        return Err(finish(
            ProjectionOutcome::Disabled,
            Some(contract.role),
            None,
        ));
    }
    Ok(contract)
}

/// Dual-materialize a batch of already-authored events (typically the Phase-6
/// event-log tail) into the EHDB projection read-models (shadow) and compare the
/// result against the authoritative Postgres materializer's observed output.
///
/// `authoritative` are the execution-state rows the incumbent materializer
/// produced for the same events (the shadow's parity ground truth), and
/// `authoritative_offset` is the incumbent's committed offset (highest global
/// sequence materialized) when known; `None` skips the checkpoint-lag check.
///
/// This NEVER serves reads to the control plane and NEVER authors a NoETL event
/// or touches the authoritative materializer — it only materializes into the
/// derived EHDB projection fabric and reports parity.
pub fn shadow_project(
    env: &EnvMap,
    events: &[ProjectionEventInput],
    authoritative: &[AuthoritativeExecutionState],
    authoritative_offset: Option<u64>,
    opts: &ProjectionOptions,
    record_metrics: bool,
) -> ProjectionResult {
    let started = std::time::Instant::now();
    let mode = ProjectionMode::from_env(env);

    // Off mode OR the umbrella EHDB switch disabled ⇒ strict no-op.
    if mode == ProjectionMode::Off || !truthy(env, EHDB_ENABLED_ENV) {
        return make_result(
            mode,
            ProjectionOutcome::Disabled,
            None,
            started,
            None,
            record_metrics,
        );
    }

    // Primary with the compile-time kill switch off — refuse before any engine
    // opens (the belt-and-suspenders structural rollback).  Still resolve the
    // contract so a control-plane role is refused as a guard, not silently
    // treated as "primary unavailable".
    if mode == ProjectionMode::Primary && !PRIMARY_SERVE_ACTIVATED {
        let contract = match resolve_contract(env, mode, started, record_metrics) {
            Ok(c) => c,
            Err(result) => return *result,
        };
        return make_result(
            mode,
            ProjectionOutcome::PrimaryUnavailable,
            Some(contract.role),
            started,
            Some("projection primary read-serving is not activated in this build".to_string()),
            record_metrics,
        );
    }

    // Shadow (dual-materialize + compare) OR primary (EHDB serves the read-models
    // authoritatively).  The engine op is identical — an apply + read-back +
    // parity compare; the mode only changes which read path is authoritative and
    // how the outcome is labelled.
    let serving_primary = mode == ProjectionMode::Primary;
    let contract = match resolve_contract(env, mode, started, record_metrics) {
        Ok(c) => c,
        Err(result) => return *result,
    };

    let max_batch = bounded_max_batch(env);
    if events.is_empty() {
        return make_result(
            mode,
            ProjectionOutcome::Rejected,
            Some(contract.role),
            started,
            Some("empty projection batch".to_string()),
            record_metrics,
        );
    }
    if events.len() > max_batch {
        return make_result(
            mode,
            ProjectionOutcome::Rejected,
            Some(contract.role),
            started,
            Some(format!(
                "projection batch {} exceeds bound {max_batch}",
                events.len()
            )),
            record_metrics,
        );
    }

    let engine = LocalReferenceProjectionEngine::new(
        contract.local_reference_log.clone().expect("log present"),
        opts.tenant
            .clone()
            .unwrap_or_else(|| DEFAULT_LOCAL_REFERENCE_TENANT.to_string()),
        opts.namespace
            .clone()
            .unwrap_or_else(|| DEFAULT_LOCAL_REFERENCE_NAMESPACE.to_string()),
    );

    let consumer = opts
        .consumer
        .clone()
        .unwrap_or_else(|| DEFAULT_CONSUMER.to_string());
    let request = ProjectionApplyRequest {
        consumer: consumer.clone(),
        transaction_id: opts
            .transaction_id
            .clone()
            .unwrap_or_else(new_transaction_id),
        events: events.to_vec(),
    };

    let apply = match engine.apply(&request) {
        Ok(outcome) => outcome,
        Err(err) => {
            return make_result(
                mode,
                classify_helper_error(&err),
                Some(contract.role),
                started,
                Some(err.to_string()),
                record_metrics,
            );
        }
    };

    // Read the EHDB read-models back (bounded) and compare against the
    // authoritative materializer's rows.  The read-back stays inside this module
    // — it is the shadow's parity input, NOT a read served to the control plane.
    let ehdb_states: Vec<ExecutionStateView> = match engine.list_executions(READBACK_LIMIT) {
        Ok(list) => list.states,
        Err(err) => {
            return make_result(
                mode,
                classify_helper_error(&err),
                Some(contract.role),
                started,
                Some(err.to_string()),
                record_metrics,
            );
        }
    };

    let report = compare_projection_parity(
        &ehdb_states,
        authoritative,
        apply.checkpoint.applied_through_sequence,
        authoritative_offset,
    );

    let result_outcome = match (serving_primary, report.holds()) {
        // Primary: EHDB served the read-models authoritatively.
        (true, true) => ProjectionOutcome::ServedPrimary,
        (true, false) => ProjectionOutcome::PrimaryDivergence,
        // Shadow: EHDB materialized alongside the authoritative incumbent.
        (false, true) => ProjectionOutcome::Materialized,
        (false, false) => ProjectionOutcome::ParityMismatch,
    };
    let mut result = make_result(
        mode,
        result_outcome,
        Some(contract.role),
        started,
        report.divergence.clone(),
        record_metrics,
    );
    result.applied = Some(apply.applied);
    result.checkpoint = Some(apply.checkpoint.applied_through_sequence);
    result.parity = Some(report);
    result
}

/// How many events the built-in primary-serve cycle drives through the engine
/// (materializing 2 executions: "100" completed/2, "200" running/1).
pub const PRIMARY_SERVE_CYCLE_EVENTS: usize = 3;
/// Execution rows served after the reversibility flip-back (the 2 cycle
/// executions + the 1 fresh execution the shadow flip-back materializes).
const PRIMARY_SERVE_ROWS_AFTER_REVERT: usize = 3;

fn cycle_event(
    global_sequence: u64,
    event_id: i64,
    exec: &str,
    event_type: &str,
    node: &str,
    status: &str,
) -> ProjectionEventInput {
    ProjectionEventInput {
        global_sequence,
        event_id,
        execution_id: exec.to_string(),
        event_type: event_type.to_string(),
        node_name: Some(node.to_string()),
        status: Some(status.to_string()),
        prev_event_id: None,
    }
}

fn cycle_auth(
    exec: &str,
    status: &str,
    event_count: usize,
    terminal: bool,
) -> AuthoritativeExecutionState {
    AuthoritativeExecutionState {
        execution_id: exec.to_string(),
        status: status.to_string(),
        event_count,
        terminal,
    }
}

/// Secret-free result of the authoritative projection primary-serve cycle
/// (Phase 9 tier 2) plus the operational reversibility demonstration.
#[derive(Debug, Clone)]
pub struct ProjectionServeResult {
    pub mode: ProjectionMode,
    pub outcome: ProjectionOutcome,
    pub role: Option<EhdbClientRole>,
    pub duration_seconds: f64,
    /// The EHDB engine served the whole cycle with the incumbent materializer's
    /// query contracts preserved and dual-run parity intact.
    pub served_by_ehdb: bool,
    /// The full served-by-EHDB proof (present once the cycle ran).
    pub report: Option<ProjectionPrimaryServeReport>,
    /// After serving primary, flipping `NOETL_EHDB_PROJECTION` back to `shadow`
    /// over the same store materialized a further execution and the read-models
    /// replayed whole — the incumbent read path is restored with zero data loss
    /// (rollback lever 1 demonstrated operationally).
    pub reversible: bool,
    /// The execution-row count served after the flip-back (== cycle executions + 1).
    pub rows_after_revert: usize,
    pub detail: Option<String>,
}

/// Drive the authoritative projection primary-serve cycle through the EHDB engine
/// and demonstrate operational reversibility.
///
/// In `primary` mode (and with [`PRIMARY_SERVE_ACTIVATED`]) this:
///
/// 1. runs [`exercise_primary_serve`] — apply (materialize) + the three
///    read-model query contracts (`list_executions`, per-execution
///    `read_execution_state`, `read_event`) + durable checkpoint + idempotent
///    re-apply + fresh-engine replay, all served authoritatively by EHDB,
///    dual-run parity-checked against the incumbent materializer; then
/// 2. flips `NOETL_EHDB_PROJECTION` back to `shadow` in a cloned env and
///    materializes a further execution over the SAME store, proving the
///    incumbent/shadow read path is restored and the store stays whole (zero data
///    loss on rollback).
///
/// Off/disabled ⇒ strict no-op (byte-identical `/metrics`).  Control-plane roles
/// are guard-refused before any engine opens.  Never authors a NoETL event or
/// writes the incumbent materializer — it only exercises the derived EHDB
/// projection fabric.
pub fn serve_primary_cycle(
    env: &EnvMap,
    opts: &ProjectionOptions,
    record_metrics: bool,
) -> ProjectionServeResult {
    let started = std::time::Instant::now();
    let mode = ProjectionMode::from_env(env);

    // Early-exit builder (no cycle report) that records the `primary_serve`
    // metric — `disabled` outcomes are skipped by `record_projection`, preserving
    // the byte-identical no-op invariant.
    let early = |outcome: ProjectionOutcome,
                 role: Option<EhdbClientRole>,
                 detail: Option<String>|
     -> ProjectionServeResult {
        let duration_seconds = started.elapsed().as_secs_f64();
        if record_metrics {
            metrics::record_projection(
                "primary_serve",
                outcome.as_str(),
                outcome.ok(),
                outcome.degraded(),
                duration_seconds,
            );
        }
        ProjectionServeResult {
            mode,
            outcome,
            role,
            duration_seconds,
            served_by_ehdb: false,
            report: None,
            reversible: false,
            rows_after_revert: 0,
            detail,
        }
    };

    // Off mode OR the umbrella EHDB switch disabled ⇒ strict no-op.
    if mode == ProjectionMode::Off || !truthy(env, EHDB_ENABLED_ENV) {
        return early(ProjectionOutcome::Disabled, None, None);
    }

    // Resolve the contract (guards control-plane / disabled).  Pass
    // `record_metrics = false` so the only metric recorded here is the
    // `primary_serve`-labelled one from `early` / the final path.
    let contract = match resolve_contract(env, mode, started, false) {
        Ok(c) => c,
        Err(result) => {
            let r = *result;
            return early(r.outcome, r.role, r.detail);
        }
    };

    // Compile-time kill switch off ⇒ primary unavailable (structural rollback).
    if !PRIMARY_SERVE_ACTIVATED {
        return early(
            ProjectionOutcome::PrimaryUnavailable,
            Some(contract.role),
            Some("projection primary read-serving is not activated in this build".to_string()),
        );
    }
    // The cycle only serves under the `primary` flag; `shadow` stays materialize-only.
    if mode != ProjectionMode::Primary {
        return early(
            ProjectionOutcome::PrimaryUnavailable,
            Some(contract.role),
            Some("primary-serve cycle requires NOETL_EHDB_PROJECTION=primary".to_string()),
        );
    }

    let log = contract.local_reference_log.clone().expect("log present");
    let tenant = opts
        .tenant
        .clone()
        .unwrap_or_else(|| DEFAULT_LOCAL_REFERENCE_TENANT.to_string());
    let namespace = opts
        .namespace
        .clone()
        .unwrap_or_else(|| DEFAULT_LOCAL_REFERENCE_NAMESPACE.to_string());
    let engine = LocalReferenceProjectionEngine::new(log, tenant, namespace);
    let consumer = opts
        .consumer
        .clone()
        .unwrap_or_else(|| DEFAULT_CONSUMER.to_string());

    // Deterministic cycle: exec "100" runs to a terminal completed (2 events),
    // exec "200" one running event — a scope + fold + parity ground truth with a
    // matching authoritative snapshot so the dual-run parity check is exact.
    let input = ProjectionPrimaryInput {
        events: vec![
            cycle_event(1, 10, "100", "playbook_started", "start", "running"),
            cycle_event(2, 20, "200", "playbook_started", "start", "running"),
            cycle_event(3, 11, "100", "playbook.completed", "finish", "completed"),
        ],
        authoritative: vec![
            cycle_auth("100", "completed", 2, true),
            cycle_auth("200", "running", 1, false),
        ],
        authoritative_offset: Some(3),
    };

    let report = match exercise_primary_serve(&engine, &input, &consumer, &new_transaction_id()) {
        Ok(r) => r,
        Err(err) => {
            return early(
                classify_helper_error(&err),
                Some(contract.role),
                Some(err.to_string()),
            )
        }
    };
    let served = report.served_by_ehdb();

    // Reversibility (rollback lever 1): flip the flag back to `shadow` in a cloned
    // env and materialize one more execution over the SAME store.  A clean shadow
    // materialize plus a whole-store read-back proves the incumbent/shadow read
    // path is restored with zero data loss and the store grew.
    let mut shadow_env = env.clone();
    shadow_env.insert(PROJECTION_MODE_ENV.to_string(), "shadow".to_string());
    let revert_events = vec![cycle_event(
        4,
        30,
        "300",
        "playbook_started",
        "start",
        "running",
    )];
    let revert_auth = vec![
        cycle_auth("100", "completed", 2, true),
        cycle_auth("200", "running", 1, false),
        cycle_auth("300", "running", 1, false),
    ];
    let revert = shadow_project(
        &shadow_env,
        &revert_events,
        &revert_auth,
        Some(4),
        opts,
        false,
    );
    let rows_after_revert = engine
        .list_executions(PRIMARY_SERVE_CYCLE_EVENTS + 8)
        .map(|l| l.total)
        .unwrap_or(0);
    let reversible = revert.outcome == ProjectionOutcome::Materialized
        && rows_after_revert == PRIMARY_SERVE_ROWS_AFTER_REVERT;

    let outcome = if served && reversible {
        ProjectionOutcome::ServedPrimary
    } else {
        ProjectionOutcome::PrimaryDivergence
    };
    let detail = if served && reversible {
        None
    } else if !served {
        report.divergence.clone()
    } else {
        Some(format!(
            "reversibility flip-back failed: revert={} rows={}",
            revert.outcome.as_str(),
            rows_after_revert
        ))
    };

    let duration_seconds = started.elapsed().as_secs_f64();
    if record_metrics {
        metrics::record_projection(
            "primary_serve",
            outcome.as_str(),
            outcome.ok(),
            outcome.degraded(),
            duration_seconds,
        );
    }
    ProjectionServeResult {
        mode,
        outcome,
        role: Some(contract.role),
        duration_seconds,
        served_by_ehdb: served,
        report: Some(report),
        reversible,
        rows_after_revert,
        detail,
    }
}

// ===========================================================================
// Live runtime cadence hook (noetl/ehdb#234 runtime integration, projection
// tier).
//
// Unlike the event-log / kv / object tiers — whose authoritative write is a
// single per-item op a mirror can shadow one-for-one — the projection tier is a
// *batch fold*: [`shadow_project`] materializes a window of events and compares
// the WHOLE read-model (`list_executions`) against a full authoritative fold +
// committed offset.  Firing per-event against the long-lived projection store
// therefore reports persistent false key-divergence: the store accumulates every
// execution ever materialized (`KeepAll`) while a per-event authoritative names
// only the touched one, and the worker's own index evicts terminal chains the
// store keeps — the two key-sets can never match.  That is "a hook that fires but
// lies", not a shadow.
//
// The faithful seam is a bounded, *windowed* materialization at a natural drain
// checkpoint into a fresh per-window store, parity-checked against an independent
// worker-side fold of the SAME window.  A fresh throwaway store per window means
// the read-back sees exactly the window's executions (no cross-window
// accumulation ⇒ no false key-divergence), while the module's bounded + stateless
// invariant is preserved (the store is opened, used, and removed per call).
// Cross-window persistence / replay is proven separately by
// `ehdb-selfcheck`'s primary-serve cycle.  See [`mirror_live_window`].
// ===========================================================================

/// Resolve the once-per-process env snapshot that arms the **live projection
/// cadence hook** (noetl/ehdb#234).  Twin of [`eventlog::runtime_hook_env`][elh]
/// for the projection tier: the worker's off-server state-builder drain resolves
/// it once at startup, so the per-batch path does *zero* work when the hook is
/// inactive.
///
/// Returns `Some(env)` — "windowed-materialize every drained batch" — ONLY when
/// all of: `NOETL_EHDB_ENABLED` truthy, `NOETL_EHDB_PROJECTION` is `shadow` or
/// `primary` (both arm the live mirror; `off` returns `None`), and the resolved
/// contract is a data-plane role
/// (`worker`/`playbook`/`system`) on the bounded `local_reference` runtime with a
/// log configured.  Every other case (disabled, tier off, control-plane
/// role, malformed contract) returns `None` — a strict no-op hook, byte-identical
/// to a build without EHDB.
///
/// [elh]: super::eventlog::runtime_hook_env
pub fn runtime_hook_env(env: &EnvMap) -> Option<EnvMap> {
    if !truthy(env, EHDB_ENABLED_ENV) {
        return None;
    }
    // `off` ⇒ no hook.  `shadow` AND `primary` both arm the live mirror.
    //
    // `primary` used to return `None` here, so selecting it SILENTLY DISARMED
    // verification: the mirror stopped, and nothing served in its place because
    // no runtime path calls `serve_primary_cycle` — its only caller is
    // `bin/ehdb-selfcheck`, which by its own contract "never authors a NoETL
    // event".  Measured in kind on one binary under identical load: `shadow`
    // mirrored 30 events, `primary` mirrored 0.  A mode meant to promote the
    // tier instead turned it off, with no signal (noetl/ai-meta#247).
    //
    // This hook itself serves no reads: `primary` keeps the live mirror armed,
    // the same as `shadow`, and `note_primary_selected` reports the flip.  The
    // projection tier's runtime serve decision lives elsewhere, on the
    // service-resolved append (`serve_service_append`, ai-meta#265 A2), which
    // is why `projection` is listed in `primary_serve::SERVE_WIRED_TIERS`
    // alongside the event-log tier.  That write-path decision does not itself
    // make any reader read projections from EHDB.  The flip-time signal says
    // which case a given tier is in (ai-meta#259), and a test re-derives
    // `SERVE_WIRED_TIERS` from these sources so it cannot drift again.  Arming
    // here is monotonic — it can only add mirroring, never remove it — so this
    // cannot reduce verification for any configuration.
    match ProjectionMode::from_env(env) {
        ProjectionMode::Off => return None,
        ProjectionMode::Primary => super::note_primary_selected("projection"),
        ProjectionMode::Shadow => {}
    }
    let contract = contract_from_env(env).ok()?;
    if !contract.role.is_data_plane() {
        return None;
    }
    if !contract.uses_local_reference_runtime() || contract.local_reference_log.is_none() {
        return None;
    }
    Some(env.clone())
}

/// Build a [`ProjectionEventInput`] from one raw WAL event payload, assigning the
/// window-local `global_sequence`.  Mirrors the field extraction of
/// [`ProjectionEventInput::from_event_log_record`] but reads a JSON value already
/// in hand (the worker holds the payload, not an EHDB event-log record).  Returns
/// `None` for a non-chainable payload (no `event_id` / `execution_id`) — the same
/// filter the state-builder's `WalEventIndex::apply` applies.
fn projection_input_from_payload(
    payload: &serde_json::Value,
    global_sequence: u64,
) -> Option<ProjectionEventInput> {
    let obj = payload.as_object()?;
    let event_id = obj.get("event_id").and_then(|v| v.as_i64())?;
    let execution_id = obj.get("execution_id").and_then(|v| v.as_i64())?;
    let event_type = obj
        .get("event_type")
        .and_then(|v| v.as_str())
        .unwrap_or_default()
        .to_string();
    Some(ProjectionEventInput {
        global_sequence,
        event_id,
        execution_id: execution_id.to_string(),
        event_type,
        node_name: obj
            .get("node_name")
            .and_then(|v| v.as_str())
            .map(|s| s.to_string()),
        status: obj
            .get("status")
            .and_then(|v| v.as_str())
            .map(|s| s.to_string()),
        prev_event_id: obj.get("prev_event_id").and_then(|v| v.as_i64()),
    })
}

/// Terminal-event → derived-status map (the `projection_snapshot` twin's
/// terminal status).  Mirrors the `ehdb_reference` incumbent contract but is a
/// SEPARATE worker-side implementation so the shadow genuinely cross-checks the
/// engine rather than replaying its own fold.
fn terminal_status_of(event_type: &str) -> &'static str {
    match event_type {
        "playbook.failed" | "playbook_failed" => "failed",
        "playbook.cancelled" | "playbook_cancelled" => "cancelled",
        // Any other terminal type (only `completed` remains in
        // `TERMINAL_EVENT_TYPES`) folds to `completed`.
        _ => "completed",
    }
}

/// Independent worker-side fold of a window of events into per-execution
/// authoritative state — the shadow's parity ground truth.  This is a SEPARATE
/// implementation from the `ehdb_reference` projection engine's internal fold:
/// the two fold the same window independently, so a divergence in the engine's
/// apply → store → read-back round-trip (miscount, wrong terminal detection,
/// dropped / duplicated row, dedup or checkpoint bug) surfaces as a real parity
/// mismatch.  Terminal detection uses the shared public [`TERMINAL_EVENT_TYPES`]
/// contract; status derivation mirrors the incumbent materializer (terminal
/// status once terminal, else the latest event's status, else
/// [`DEFAULT_RUNNING_STATUS`]).
fn fold_window_authoritative(inputs: &[ProjectionEventInput]) -> Vec<AuthoritativeExecutionState> {
    use std::collections::BTreeMap;
    // (event_count, latest_status, terminal_status) per execution, ordered by id
    // (BTreeMap) so the fold is deterministic.
    let mut by_exec: BTreeMap<&str, (usize, Option<String>, Option<&'static str>)> =
        BTreeMap::new();
    for ev in inputs {
        let entry = by_exec
            .entry(ev.execution_id.as_str())
            .or_insert((0, None, None));
        entry.0 += 1;
        if let Some(status) = &ev.status {
            entry.1 = Some(status.clone());
        }
        if TERMINAL_EVENT_TYPES.contains(&ev.event_type.as_str()) {
            entry.2 = Some(terminal_status_of(ev.event_type.as_str()));
        }
    }
    by_exec
        .into_iter()
        .map(
            |(exec, (count, latest, terminal))| AuthoritativeExecutionState {
                execution_id: exec.to_string(),
                status: terminal
                    .map(|s| s.to_string())
                    .or(latest)
                    .unwrap_or_else(|| DEFAULT_RUNNING_STATUS.to_string()),
                event_count: count,
                terminal: terminal.is_some(),
            },
        )
        .collect()
}

/// Live projection cadence hook: at a natural state-builder drain checkpoint,
/// windowed-materialize the batch of real WAL events the worker just processed
/// into the EHDB projection read-model and parity-check it against an independent
/// worker-side fold of the same window.
///
/// **Windowed, not per-event.**  Each call folds ONE bounded window into a fresh,
/// throwaway per-window projection store (a unique temp log), so the read-back
/// `list_executions` sees exactly this window's executions and never the
/// unbounded accumulation of prior windows — the false-key-divergence a naive
/// per-event hook would report is structurally impossible.  The fresh store is
/// opened, used for the parity round-trip, and removed; nothing persists between
/// windows (the module's bounded + stateless invariant).
///
/// **Best-effort + isolated.**  Shadow is auxiliary and NEVER affects the
/// authoritative state builder.  Non-chainable payloads are filtered; an empty
/// window is a strict no-op (no metric).  Engine errors surface as metered
/// non-`ok` outcomes and any panic is caught here and returned as
/// [`ProjectionOutcome::Unavailable`] rather than unwinding into the drain loop.
/// The caller discards the return; the `noetl_ehdb_projection_*` metric carries
/// the signal.
pub fn mirror_live_window(env: &EnvMap, payloads: &[serde_json::Value]) -> ProjectionOutcome {
    let guarded = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        mirror_live_window_inner(env, payloads)
    }));
    guarded.unwrap_or(ProjectionOutcome::Unavailable)
}

fn mirror_live_window_inner(env: &EnvMap, payloads: &[serde_json::Value]) -> ProjectionOutcome {
    // Bound the window like every other EHDB batch op (the drain batch is already
    // `config.batch`-bounded, but never drive an unbounded fold).
    let max_batch = bounded_max_batch(env);
    let mut inputs: Vec<ProjectionEventInput> = Vec::new();
    for payload in payloads.iter().take(max_batch) {
        let seq = inputs.len() as u64 + 1; // window-local 1..N, strictly monotonic
        if let Some(input) = projection_input_from_payload(payload, seq) {
            inputs.push(input);
        }
    }
    if inputs.is_empty() {
        // No chainable events in this window ⇒ strict no-op (no metric), so a
        // drain of only non-event control messages stays byte-identical.
        return ProjectionOutcome::Disabled;
    }
    let offset = inputs.len() as u64;
    let authoritative = fold_window_authoritative(&inputs);

    // Fresh per-window store: scope the read-back to THIS window's executions so
    // the parity compare never sees prior windows' accumulation.  The temp name
    // is uniquified with the module's snowflake generator (no wall-clock / RNG).
    let window_dir = std::env::temp_dir().join(format!(
        "ehdb-proj-window-{}-{}",
        std::process::id(),
        txn_gen().next_id()
    ));
    if std::fs::create_dir_all(&window_dir).is_err() {
        return ProjectionOutcome::Unavailable;
    }
    let window_log = window_dir.join("projection-window.jsonl");
    let mut window_env = env.clone();
    window_env.insert(
        EHDB_LOCAL_REFERENCE_LOG_ENV.to_string(),
        window_log.to_string_lossy().to_string(),
    );

    let outcome = shadow_project(
        &window_env,
        &inputs,
        &authoritative,
        Some(offset),
        &ProjectionOptions::default(),
        true,
    )
    .outcome;

    // Best-effort cleanup — the window store is throwaway.
    let _ = std::fs::remove_dir_all(&window_dir);
    outcome
}

// ---------------------------------------------------------------------------
// #265 A2 — the projection tier's SERVE decision.
//
// This is the block that makes `primary_serve::SERVE_WIRED_TIERS` include
// `projection`. Before it, `NOETL_EHDB_PROJECTION=primary` selected a mode whose
// only reader was `serve_primary_cycle`, and `serve_primary_cycle`'s only caller
// is `bin/ehdb-selfcheck` — a conformance drive that never authors a NoETL
// event. Setting the flag therefore could not change what any caller received,
// which is exactly the state ai-meta#259 recorded for the four unwired tiers.
//
// The site is the same one the event log's serve decision sits on: the
// SERVICE-RESOLVED APPEND. That placement is not an accident of symmetry, it is
// the ai-meta#257 P0 finding — the decision has to run where the append actually
// resolves, because `MIRROR_SOURCE=server` + `TIER_QUERY_SOURCE=service` reaches
// no other call site, and that is precisely the configuration that makes the
// tier correct.
//
// What this block does NOT do, stated because the opposite claim is how #259
// happened: wiring this write-path decision does not itself make any reader
// read projections from EHDB. The incumbent `noetl.projection_snapshot`
// upsert runs unchanged in every mode. Server-side read-serve arrived in
// ai-meta#265 phase B1 (`noetl/server`, shipped in v3.85.0):
// `orch_snapshot::load_latest` may resolve from the EHDB projection tier when
// `NOETL_EHDB_PROJECTION_READ_SOURCE` is `verify` or `tier`, falling back to
// the incumbent when the tier cannot serve (`wal`, a separate WAL-sourced mode
// added in ai-meta#265 Phase 3, never falls back to
// `noetl.projection_snapshot`), and under the
// default `postgres` still answers from Postgres. `primary` here means "the
// write path claims authority and says so, verifiably".
// ---------------------------------------------------------------------------

/// One service-resolved projection append's serve verdict. Twin of
/// [`super::eventlog::ServiceAppendServe`].
#[derive(Debug, Clone)]
pub struct ProjectionServiceAppendServe {
    pub decision: super::primary_serve::ServeDecision,
    pub outcome: ProjectionOutcome,
    pub detail: Option<String>,
    /// The sequence the store assigned, when the record landed. The caller
    /// threads this into the next record's `previous_sequence`.
    pub sequence: Option<u64>,
}

/// Decide, record and log the serve outcome for ONE projection record appended
/// through the writer-fronted tier service.
///
/// The three conditions are the shared policy's, all measured:
///
/// * **primary mode** — `NOETL_EHDB_PROJECTION=primary` and the compile-time
///   [`PRIMARY_SERVE_ACTIVATED`] switch.
/// * **durable service reachable** — [`super::reachability::is_reachable`], set
///   by real operations. The append that produced `reply` is one of them, so
///   this is a post-append fact and not a cached poll.
/// * **parity held** — the remote store's own reply.
///
/// The ack is parsed by [`super::eventlog::ServiceAppendAck`] **deliberately
/// reused rather than reimplemented**: the tier service renders the same
/// `{appended, global_sequence, log_record_count}` body for every tier, because
/// one store engine produces it. A second parser here would be a second chance
/// to disagree about what "the record landed" means, on the two tiers whose
/// verdicts an operator compares during a cutover.
///
/// As on the event log, this is SELF-consistency: it proves the projection store
/// has not forgotten or rewound. Parity against `noetl.projection_snapshot` is
/// computed **server-side** by the cross-store comparator, because the worker
/// must not read `noetl.*` at all (`data-access-boundary.md`).
pub fn serve_service_append(
    env: &EnvMap,
    reply: Result<&str, &str>,
    previous_sequence: u64,
    duration_seconds: f64,
) -> ProjectionServiceAppendServe {
    let durable_service_reachable = super::tier_client::TierClientConfig::from_env().is_some()
        && super::reachability::is_reachable();
    serve_service_append_with(
        env,
        reply,
        previous_sequence,
        duration_seconds,
        durable_service_reachable,
    )
}

/// [`serve_service_append`] with the reachability verdict passed in.
///
/// Split out for the same reason the event log's is: `cargo test` does **not**
/// serialise tests, so a test that drove the process env or the global
/// reachability latch would race every other test in the binary.
pub(crate) fn serve_service_append_with(
    env: &EnvMap,
    reply: Result<&str, &str>,
    previous_sequence: u64,
    duration_seconds: f64,
    durable_service_reachable: bool,
) -> ProjectionServiceAppendServe {
    let mode = ProjectionMode::from_env(env);

    // Off / EHDB disabled ⇒ strict no-op, and no metric. Keeps the
    // byte-identical-`/metrics` invariant true for a build that carries this
    // code and is not asked to use it.
    if mode == ProjectionMode::Off || !truthy(env, EHDB_ENABLED_ENV) {
        return ProjectionServiceAppendServe {
            decision: super::primary_serve::decide(false, false, false),
            outcome: ProjectionOutcome::Disabled,
            detail: None,
            sequence: None,
        };
    }

    let is_primary = mode == ProjectionMode::Primary && PRIMARY_SERVE_ACTIVATED;

    let (ack, parity_held, mut detail, landed_outcome) = match reply {
        Err(e) => (
            None,
            false,
            Some(format!("tier-service projection append failed: {e}")),
            Some(ProjectionOutcome::Unavailable),
        ),
        Ok(body) => match super::eventlog::ServiceAppendAck::parse(body) {
            // A reply that acknowledges no append: one of the service's typed
            // refusals. `invalid` is a caller mistake and NOT degraded — a
            // service that rejects one record is reachable and healthy, and
            // demoting the whole tier for a poisoned payload would let one row
            // disable authoritative serving.
            None => {
                let trimmed = body.trim();
                let outcome = if trimmed.starts_with("invalid") {
                    ProjectionOutcome::Rejected
                } else {
                    ProjectionOutcome::Unavailable
                };
                (
                    None,
                    false,
                    Some(format!(
                        "tier-service refused the projection append: {}",
                        &trimmed[..trimmed.len().min(200)]
                    )),
                    Some(outcome),
                )
            }
            Some(ack) => match ack.parity(previous_sequence) {
                Ok(note) => (Some(ack), true, note.map(str::to_string), None),
                Err(divergence) => (Some(ack), false, Some(divergence), None),
            },
        },
    };

    let decision = super::primary_serve::decide(is_primary, durable_service_reachable, parity_held);

    let outcome = match landed_outcome {
        Some(o) => o,
        None => match (is_primary, parity_held, decision.served_by_ehdb()) {
            (true, true, true) => ProjectionOutcome::ServedPrimary,
            (true, false, _) => ProjectionOutcome::PrimaryDivergence,
            // Primary, parity held, policy refused — no reachable durable
            // service. Never `ServedPrimary`: claiming to have served
            // authoritatively from a pod-local fragment is the lie #257 exists
            // to prevent, and the projection tier inherits it unchanged.
            (true, true, false) => ProjectionOutcome::PrimaryUnavailable,
            (false, true, _) => ProjectionOutcome::Materialized,
            (false, false, _) => ProjectionOutcome::ParityMismatch,
        },
    };

    if detail.is_none() && outcome == ProjectionOutcome::PrimaryUnavailable {
        detail = Some(
            "no reachable durable tier service — the projection tier is primary but has \
             nothing authoritative to serve from; the incumbent answers"
                .to_string(),
        );
    }

    metrics::record_projection(
        "mirror",
        outcome.as_str(),
        outcome.ok(),
        outcome.degraded(),
        duration_seconds,
    );
    log_serve_transition(&decision, outcome, detail.as_deref());

    ProjectionServiceAppendServe {
        decision,
        outcome,
        detail,
        sequence: ack.map(|a| a.global_sequence),
    }
}

/// The last serve state this process logged, as a code. `0` is "nothing yet".
///
/// Separate atomic from the event log's: the two tiers flip independently, and
/// sharing one would make a projection demote silence an event-log promote.
// Same shape as `eventlog::OVERSIZE_REFUSAL_OUTSTANDING`: read only from the
// `#[cfg(not(test))]` arm of the accessor below, which `clippy --all-targets`
// compiles out -- dead under the test cfg, live in production.
#[cfg_attr(test, allow(dead_code))]
static LAST_SERVE_STATE: std::sync::atomic::AtomicU8 = std::sync::atomic::AtomicU8::new(0);

#[cfg(test)]
thread_local! {
    /// Per-test-thread serve state (noetl/worker#302).
    ///
    /// The same isolation `ehdb::metrics` uses, for the same reason and against
    /// the same failure. `the_flip_is_never_silent_in_either_direction` asserts
    /// on this atomic, takes no lock, and sibling tests drive the serve path
    /// concurrently — so a sibling's flip lands between this test's write and
    /// its read:
    ///
    /// ```text
    /// assertion `left == right` failed
    ///   left: "not_primary"
    ///  right: "served_primary"
    /// ```
    ///
    /// Observed once in 30 full-suite runs at 32 test threads. Unlike the metric
    /// race there is no guard to extend here, and adding one would serialise the
    /// serve path's tests for a test-only reason.
    ///
    /// ⚠ `#[cfg(test)]`, so this is the LIB's unit tests only. Integration tests
    /// in `tests/` compile the lib without `cfg(test)` and keep the single
    /// process-wide atomic, exactly as production does.
    static SCOPED_SERVE_STATE: &'static std::sync::atomic::AtomicU8 =
        Box::leak(Box::new(std::sync::atomic::AtomicU8::new(0)));
}

/// The serve-state cell this thread reads and writes.
fn serve_state_cell() -> &'static std::sync::atomic::AtomicU8 {
    #[cfg(test)]
    {
        SCOPED_SERVE_STATE.with(|c| *c)
    }
    #[cfg(not(test))]
    {
        &LAST_SERVE_STATE
    }
}

fn serve_state_code(decision: &super::primary_serve::ServeDecision) -> u8 {
    use super::primary_serve::{DemoteReason, ServeDecision};
    match decision {
        ServeDecision::ServedByEhdb => 1,
        ServeDecision::ServedByIncumbent {
            reason: DemoteReason::NotPrimary,
        } => 2,
        ServeDecision::ServedByIncumbent {
            reason: DemoteReason::NoDurableService,
        } => 3,
        ServeDecision::ServedByIncumbent {
            reason: DemoteReason::ParityDiverged,
        } => 4,
        ServeDecision::ServedByIncumbent {
            reason: DemoteReason::AppendRefused,
        } => 5,
    }
}

/// Log a serve-state change, once per TRANSITION.
///
/// A flip is a once-per-deployment event and an append is a once-per-trigger
/// one, so a per-append line is noise nobody reads — and a line nobody reads is
/// the same as no line. Transitions in BOTH directions are logged: a demote that
/// stayed silent because the promote was already logged would hide the outage.
fn log_serve_transition(
    decision: &super::primary_serve::ServeDecision,
    outcome: ProjectionOutcome,
    detail: Option<&str>,
) {
    let code = serve_state_code(decision);
    let prev = serve_state_cell().swap(code, std::sync::atomic::Ordering::Relaxed);
    if prev == code {
        return;
    }
    let label = decision.outcome_label();
    if decision.served_by_ehdb() {
        tracing::info!(
            serve_state = label,
            outcome = outcome.as_str(),
            "{}=primary IS SERVING: the projection tier answered authoritatively through the \
             writer-fronted tier service (mirror_source=server, tier_query_source=service). \
             NOTE: this is the WRITE path claiming authority — reads still resolve from \
             noetl.projection_snapshot until ai-meta#265 phase B1.",
            PROJECTION_MODE_ENV
        );
    } else if decision.degraded() {
        tracing::warn!(
            serve_state = label,
            outcome = outcome.as_str(),
            detail = detail.unwrap_or("-"),
            "{}=primary is NOT serving — the incumbent answers (demoted: {label})",
            PROJECTION_MODE_ENV
        );
    } else {
        tracing::info!(
            serve_state = label,
            outcome = outcome.as_str(),
            "projection tier serve state: {label} (the incumbent is authoritative)"
        );
    }
}

/// The serve state this process last decided, as the label the metric carries.
///
/// `"unknown"` until the first service-resolved append — the honest answer, and
/// different from every other value: a process that has not been asked to mirror
/// anything has not decided anything.
pub fn current_serve_state() -> &'static str {
    use super::primary_serve::{DemoteReason, ServeDecision};
    match serve_state_cell().load(std::sync::atomic::Ordering::Relaxed) {
        1 => ServeDecision::ServedByEhdb.outcome_label(),
        2 => ServeDecision::ServedByIncumbent {
            reason: DemoteReason::NotPrimary,
        }
        .outcome_label(),
        3 => ServeDecision::ServedByIncumbent {
            reason: DemoteReason::NoDurableService,
        }
        .outcome_label(),
        4 => ServeDecision::ServedByIncumbent {
            reason: DemoteReason::ParityDiverged,
        }
        .outcome_label(),
        5 => ServeDecision::ServedByIncumbent {
            reason: DemoteReason::AppendRefused,
        }
        .outcome_label(),
        _ => "unknown",
    }
}

/// Reset the logged serve state. Tests only.
#[cfg(test)]
pub(crate) fn reset_serve_state() {
    serve_state_cell().store(0, std::sync::atomic::Ordering::Relaxed);
}

#[cfg(test)]
mod tests {
    use super::*;

    fn worker_env(log: &str, mode: &str) -> EnvMap {
        [
            ("NOETL_EHDB_ENABLED", "true"),
            ("NOETL_EHDB_MODE", "local_reference"),
            ("NOETL_EHDB_CLIENT_ROLE", "worker"),
            ("NOETL_EHDB_LOCAL_REFERENCE_LOG", log),
            ("NOETL_EHDB_PROJECTION", mode),
        ]
        .iter()
        .map(|(k, v)| (k.to_string(), v.to_string()))
        .collect()
    }

    fn tmp_log(tag: &str) -> (std::path::PathBuf, std::path::PathBuf) {
        let dir = std::env::temp_dir().join(format!(
            "ehdb-proj-{tag}-{}-{:?}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        (dir.join("log.jsonl"), dir)
    }

    fn ev(
        global_sequence: u64,
        event_id: i64,
        exec: &str,
        event_type: &str,
        node: Option<&str>,
        status: Option<&str>,
    ) -> ProjectionEventInput {
        ProjectionEventInput {
            global_sequence,
            event_id,
            execution_id: exec.to_string(),
            event_type: event_type.to_string(),
            node_name: node.map(|s| s.to_string()),
            status: status.map(|s| s.to_string()),
            prev_event_id: None,
        }
    }

    /// The three-event drive used across the parity tests: exec "100" starts,
    /// runs a command, then completes.  Authoritative fold: one execution,
    /// terminal, completed, 3 events, offset 3.
    fn drive_events() -> Vec<ProjectionEventInput> {
        vec![
            ev(
                1,
                10,
                "100",
                "playbook_started",
                Some("start"),
                Some("running"),
            ),
            ev(
                2,
                11,
                "100",
                "command.completed",
                Some("load"),
                Some("completed"),
            ),
            ev(
                3,
                12,
                "100",
                "playbook.completed",
                Some("finish"),
                Some("completed"),
            ),
        ]
    }

    fn drive_authoritative() -> Vec<AuthoritativeExecutionState> {
        vec![AuthoritativeExecutionState {
            execution_id: "100".to_string(),
            status: "completed".to_string(),
            event_count: 3,
            terminal: true,
        }]
    }

    #[test]
    fn off_mode_is_noop() {
        let e = worker_env("/tmp/unused.jsonl", "off");
        let r = shadow_project(
            &e,
            &drive_events(),
            &drive_authoritative(),
            Some(3),
            &Default::default(),
            false,
        );
        assert_eq!(r.mode, ProjectionMode::Off);
        assert_eq!(r.outcome, ProjectionOutcome::Disabled);
        assert!(r.parity.is_none());
        assert!(r.applied.is_none());
    }

    #[test]
    fn ehdb_disabled_is_noop_even_in_shadow() {
        // Shadow requested but the umbrella EHDB switch is off ⇒ still no-op.
        let e: EnvMap = [("NOETL_EHDB_PROJECTION", "shadow")]
            .iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect();
        let r = shadow_project(
            &e,
            &drive_events(),
            &drive_authoritative(),
            Some(3),
            &Default::default(),
            false,
        );
        assert_eq!(r.outcome, ProjectionOutcome::Disabled);
    }

    #[test]
    fn shadow_materialize_holds_parity() {
        let (log, dir) = tmp_log("shadow");
        let e = worker_env(log.to_str().unwrap(), "shadow");
        let r = shadow_project(
            &e,
            &drive_events(),
            &drive_authoritative(),
            Some(3),
            &Default::default(),
            false,
        );
        assert_eq!(r.outcome, ProjectionOutcome::Materialized, "{:?}", r.detail);
        assert_eq!(r.applied, Some(3));
        assert_eq!(r.checkpoint, Some(3));
        assert!(r.parity.as_ref().unwrap().holds());
        assert_eq!(r.parity.as_ref().unwrap().checkpoint_lag, 0);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn shadow_without_authoritative_offset_still_materializes() {
        let (log, dir) = tmp_log("nooffset");
        let e = worker_env(log.to_str().unwrap(), "shadow");
        // No authoritative offset → checkpoint-lag check skipped, key+value parity
        // still enforced.
        let r = shadow_project(
            &e,
            &drive_events(),
            &drive_authoritative(),
            None,
            &Default::default(),
            false,
        );
        assert_eq!(r.outcome, ProjectionOutcome::Materialized);
        assert!(r.parity.as_ref().unwrap().checkpoint_ok);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn shadow_flags_parity_mismatch_on_divergent_authoritative() {
        let (log, dir) = tmp_log("mismatch");
        let e = worker_env(log.to_str().unwrap(), "shadow");
        // Authoritative claims the execution is still running with 2 events, but
        // EHDB folds it to completed/3 → value divergence, degraded.
        let auth = vec![AuthoritativeExecutionState {
            execution_id: "100".to_string(),
            status: "running".to_string(),
            event_count: 2,
            terminal: false,
        }];
        let r = shadow_project(
            &e,
            &drive_events(),
            &auth,
            Some(3),
            &Default::default(),
            false,
        );
        assert_eq!(r.outcome, ProjectionOutcome::ParityMismatch);
        assert!(!r.parity.as_ref().unwrap().holds());
        assert!(r.detail.is_some());
        // The read-models were still materialized — the mismatch is a parity
        // verdict, not a materialize failure.
        assert_eq!(r.applied, Some(3));
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn shadow_flags_checkpoint_lag() {
        let (log, dir) = tmp_log("lag");
        let e = worker_env(log.to_str().unwrap(), "shadow");
        // Authoritative offset claims 9 but EHDB only applied through 3 → lag.
        let r = shadow_project(
            &e,
            &drive_events(),
            &drive_authoritative(),
            Some(9),
            &Default::default(),
            false,
        );
        assert_eq!(r.outcome, ProjectionOutcome::ParityMismatch);
        let parity = r.parity.as_ref().unwrap();
        assert!(!parity.checkpoint_ok);
        assert_eq!(parity.checkpoint_lag, 6);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn rejects_empty_and_oversized_batch() {
        let (log, dir) = tmp_log("bounds");
        let mut e = worker_env(log.to_str().unwrap(), "shadow");
        let empty = shadow_project(&e, &[], &[], Some(0), &Default::default(), false);
        assert_eq!(empty.outcome, ProjectionOutcome::Rejected);
        e.insert(MAX_BATCH_ENV.to_string(), "2".to_string());
        let big = shadow_project(
            &e,
            &drive_events(),
            &drive_authoritative(),
            Some(3),
            &Default::default(),
            false,
        );
        assert_eq!(big.outcome, ProjectionOutcome::Rejected);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn invalid_execution_id_is_invalid() {
        let (log, dir) = tmp_log("badid");
        let e = worker_env(log.to_str().unwrap(), "shadow");
        let bad = vec![ev(1, 10, "bad id!", "playbook_started", None, None)];
        let auth = vec![AuthoritativeExecutionState {
            execution_id: "bad id!".to_string(),
            status: "running".to_string(),
            event_count: 1,
            terminal: false,
        }];
        let r = shadow_project(&e, &bad, &auth, Some(1), &Default::default(), false);
        assert_eq!(r.outcome, ProjectionOutcome::Invalid);
        assert!(r.applied.is_none());
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn control_plane_role_guard_refused() {
        let e: EnvMap = [
            ("NOETL_EHDB_ENABLED", "true"),
            ("NOETL_EHDB_MODE", "local_reference"),
            ("NOETL_EHDB_CLIENT_ROLE", "server"),
            ("NOETL_EHDB_LOCAL_REFERENCE_LOG", "/tmp/x.jsonl"),
            ("NOETL_EHDB_PROJECTION", "shadow"),
        ]
        .iter()
        .map(|(k, v)| (k.to_string(), v.to_string()))
        .collect();
        let r = shadow_project(
            &e,
            &drive_events(),
            &drive_authoritative(),
            Some(3),
            &Default::default(),
            false,
        );
        assert_eq!(r.outcome, ProjectionOutcome::GuardRefused);
        assert!(r.applied.is_none());
    }

    #[test]
    fn primary_serves_authoritatively() {
        let (log, dir) = tmp_log("primary");
        let e = worker_env(log.to_str().unwrap(), "primary");
        // Phase 9 tier 2: primary is activated, so a primary apply serves the
        // read-models authoritatively from EHDB (not refused).  Parity holds.
        let r = shadow_project(
            &e,
            &drive_events(),
            &drive_authoritative(),
            Some(3),
            &Default::default(),
            false,
        );
        assert_eq!(r.mode, ProjectionMode::Primary);
        assert_eq!(
            r.outcome,
            ProjectionOutcome::ServedPrimary,
            "{:?}",
            r.detail
        );
        assert_eq!(r.applied, Some(3));
        assert_eq!(r.checkpoint, Some(3));
        assert!(r.parity.as_ref().unwrap().holds());
        // ServedPrimary is only reachable with PRIMARY_SERVE_ACTIVATED == true.
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn primary_flags_divergence_on_divergent_authoritative() {
        let (log, dir) = tmp_log("primary-diverge");
        let e = worker_env(log.to_str().unwrap(), "primary");
        // Incumbent claims running/2 but EHDB folds completed/3 → served but the
        // dual-run parity diverged (degraded).
        let auth = vec![AuthoritativeExecutionState {
            execution_id: "100".to_string(),
            status: "running".to_string(),
            event_count: 2,
            terminal: false,
        }];
        let r = shadow_project(
            &e,
            &drive_events(),
            &auth,
            Some(3),
            &Default::default(),
            false,
        );
        assert_eq!(r.outcome, ProjectionOutcome::PrimaryDivergence);
        assert!(!r.parity.as_ref().unwrap().holds());
        // The read-models were still materialized — divergence is a parity verdict.
        assert_eq!(r.applied, Some(3));
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn primary_control_plane_still_guard_refused() {
        let e: EnvMap = [
            ("NOETL_EHDB_ENABLED", "true"),
            ("NOETL_EHDB_MODE", "local_reference"),
            ("NOETL_EHDB_CLIENT_ROLE", "gateway"),
            ("NOETL_EHDB_LOCAL_REFERENCE_LOG", "/tmp/x.jsonl"),
            ("NOETL_EHDB_PROJECTION", "primary"),
        ]
        .iter()
        .map(|(k, v)| (k.to_string(), v.to_string()))
        .collect();
        let r = shadow_project(
            &e,
            &drive_events(),
            &drive_authoritative(),
            Some(3),
            &Default::default(),
            false,
        );
        // Config error (control-plane role + data-plane env) → guard refused.
        assert_eq!(r.outcome, ProjectionOutcome::GuardRefused);
    }

    #[test]
    fn incremental_shadow_is_idempotent_on_replay() {
        // A second shadow apply of the same events materializes nothing new (the
        // engine's replay guard), and parity still holds against the same
        // authoritative fold.
        let (log, dir) = tmp_log("replay");
        let e = worker_env(log.to_str().unwrap(), "shadow");
        let first = shadow_project(
            &e,
            &drive_events(),
            &drive_authoritative(),
            Some(3),
            &Default::default(),
            false,
        );
        assert_eq!(first.applied, Some(3));
        let second = shadow_project(
            &e,
            &drive_events(),
            &drive_authoritative(),
            Some(3),
            &Default::default(),
            false,
        );
        assert_eq!(second.applied, Some(0));
        assert_eq!(second.outcome, ProjectionOutcome::Materialized);
        assert_eq!(second.checkpoint, Some(3));
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn primary_serve_cycle_served_by_ehdb_and_reversible() {
        let (log, dir) = tmp_log("cycle");
        let e = worker_env(log.to_str().unwrap(), "primary");
        let r = serve_primary_cycle(&e, &Default::default(), false);
        assert_eq!(r.mode, ProjectionMode::Primary);
        assert_eq!(
            r.outcome,
            ProjectionOutcome::ServedPrimary,
            "{:?}",
            r.detail
        );
        assert!(r.served_by_ehdb);
        let report = r.report.as_ref().unwrap();
        assert!(report.served_by_ehdb());
        assert_eq!(report.applied, PRIMARY_SERVE_CYCLE_EVENTS);
        assert!(
            report.list_ok && report.scope_ok && report.read_event_ok && report.replay_idempotent
        );
        assert!(report.replay_matches && report.dual_run_holds);
        // Reversibility: flip back to shadow materialized one more execution; the
        // store is whole and serves the 2 cycle execs + the 1 revert exec.
        assert!(r.reversible);
        assert_eq!(r.rows_after_revert, 3);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn primary_serve_cycle_off_is_noop() {
        let e = worker_env("/tmp/unused-proj-cycle.jsonl", "off");
        let r = serve_primary_cycle(&e, &Default::default(), false);
        assert_eq!(r.outcome, ProjectionOutcome::Disabled);
        assert!(r.report.is_none());
        assert!(!r.served_by_ehdb);
    }

    #[test]
    fn primary_serve_cycle_shadow_is_primary_unavailable() {
        let (log, dir) = tmp_log("cycle-shadow");
        let e = worker_env(log.to_str().unwrap(), "shadow");
        // The cycle only serves under the `primary` flag.
        let r = serve_primary_cycle(&e, &Default::default(), false);
        assert_eq!(r.outcome, ProjectionOutcome::PrimaryUnavailable);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn primary_serve_cycle_control_plane_guard_refused() {
        let e: EnvMap = [
            ("NOETL_EHDB_ENABLED", "true"),
            ("NOETL_EHDB_MODE", "local_reference"),
            ("NOETL_EHDB_CLIENT_ROLE", "server"),
            ("NOETL_EHDB_LOCAL_REFERENCE_LOG", "/tmp/x.jsonl"),
            ("NOETL_EHDB_PROJECTION", "primary"),
        ]
        .iter()
        .map(|(k, v)| (k.to_string(), v.to_string()))
        .collect();
        let r = serve_primary_cycle(&e, &Default::default(), false);
        assert_eq!(r.outcome, ProjectionOutcome::GuardRefused);
        assert!(r.report.is_none());
    }

    // --- live cadence hook (noetl/ehdb#234 runtime integration) -------------

    fn payload(
        event_id: i64,
        exec: i64,
        event_type: &str,
        status: Option<&str>,
    ) -> serde_json::Value {
        let mut obj = serde_json::json!({
            "event_id": event_id,
            "execution_id": exec,
            "event_type": event_type,
        });
        if let Some(s) = status {
            obj["status"] = serde_json::json!(s);
        }
        obj
    }

    /// A drained batch: exec 100 starts + completes, exec 200 starts (running).
    fn window_payloads() -> Vec<serde_json::Value> {
        vec![
            payload(10, 100, "playbook_started", Some("running")),
            payload(11, 200, "playbook_started", Some("running")),
            payload(12, 100, "playbook.completed", Some("completed")),
        ]
    }

    #[test]
    fn runtime_hook_env_arms_only_for_enabled_shadow_data_plane() {
        let armed = runtime_hook_env(&worker_env("/tmp/proj-hook.jsonl", "shadow"));
        assert!(armed.is_some(), "enabled + shadow + worker role should arm");
    }

    #[test]
    fn runtime_hook_env_noop_when_disabled() {
        let mut e = worker_env("/tmp/proj-hook.jsonl", "shadow");
        e.remove("NOETL_EHDB_ENABLED");
        assert!(runtime_hook_env(&e).is_none());
    }

    #[test]
    fn runtime_hook_env_off_disarms_but_primary_keeps_verifying() {
        // `off` is the only mode that disarms the live mirror.
        assert!(
            runtime_hook_env(&worker_env("/tmp/proj-hook.jsonl", "off")).is_none(),
            "`off` must be a strict no-op"
        );

        // `primary` MUST keep the mirror armed.  It previously returned `None`,
        // which silently disarmed verification while serving nothing in its
        // place — no runtime path calls `serve_primary_cycle` (noetl/ai-meta#247).
        // Selecting a stronger mode must never reduce verification.
        assert!(
            runtime_hook_env(&worker_env("/tmp/proj-hook.jsonl", "primary")).is_some(),
            "`primary` must keep mirroring — it must not silently disarm verification"
        );

        // Control: `shadow` is unchanged by this fix.
        assert!(
            runtime_hook_env(&worker_env("/tmp/proj-hook.jsonl", "shadow")).is_some(),
            "`shadow` behaviour must be unchanged"
        );
    }

    #[test]
    fn runtime_hook_env_skips_control_plane_role() {
        for role in ["gateway", "api", "server"] {
            let mut e = worker_env("/tmp/proj-hook.jsonl", "shadow");
            e.insert("NOETL_EHDB_CLIENT_ROLE".to_string(), role.to_string());
            assert!(
                runtime_hook_env(&e).is_none(),
                "control-plane role {role} must not arm the projection hook"
            );
        }
    }

    #[test]
    fn fold_window_authoritative_matches_engine_fold_no_false_divergence() {
        // The independent worker-side fold of the window and the EHDB engine's
        // fold agree (Materialized, parity holds) — the cadence hook produces no
        // false key/value divergence over a multi-execution window.
        let (log, dir) = tmp_log("hook-parity");
        let e = worker_env(log.to_str().unwrap(), "shadow");
        let outcome = mirror_live_window(&e, &window_payloads());
        assert_eq!(
            outcome,
            ProjectionOutcome::Materialized,
            "window must materialize with parity"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn mirror_live_window_repeated_windows_never_accumulate_false_divergence() {
        // Fire the hook twice with DIFFERENT executions.  A shared long-lived
        // store would report key divergence on the second call (extra rows from
        // the first window); the fresh-per-window store keeps each self-contained.
        let (log, dir) = tmp_log("hook-repeat");
        let e = worker_env(log.to_str().unwrap(), "shadow");
        let first = mirror_live_window(
            &e,
            &[payload(10, 100, "playbook.completed", Some("completed"))],
        );
        let second = mirror_live_window(
            &e,
            &[payload(20, 300, "playbook.completed", Some("completed"))],
        );
        assert_eq!(first, ProjectionOutcome::Materialized);
        assert_eq!(
            second,
            ProjectionOutcome::Materialized,
            "second window must not see the first's rows"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn mirror_live_window_is_noop_when_disabled() {
        let mut e = worker_env("/tmp/unused.jsonl", "shadow");
        e.remove("NOETL_EHDB_ENABLED");
        // shadow_project short-circuits to Disabled; no store is opened.
        let outcome = mirror_live_window(&e, &window_payloads());
        assert_eq!(outcome, ProjectionOutcome::Disabled);
    }

    #[test]
    fn mirror_live_window_is_noop_when_tier_off() {
        let outcome =
            mirror_live_window(&worker_env("/tmp/unused.jsonl", "off"), &window_payloads());
        assert_eq!(outcome, ProjectionOutcome::Disabled);
    }

    #[test]
    fn mirror_live_window_skipped_for_control_plane_role() {
        let (log, dir) = tmp_log("hook-cp");
        let mut e = worker_env(log.to_str().unwrap(), "shadow");
        e.insert("NOETL_EHDB_CLIENT_ROLE".to_string(), "gateway".to_string());
        // The guard refuses a control-plane role inside shadow_project before any
        // engine opens.
        let outcome = mirror_live_window(&e, &window_payloads());
        assert_eq!(outcome, ProjectionOutcome::GuardRefused);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn mirror_live_window_empty_or_non_chainable_is_noop() {
        let (log, dir) = tmp_log("hook-empty");
        let e = worker_env(log.to_str().unwrap(), "shadow");
        // No chainable events (missing event_id) ⇒ strict no-op, no metric.
        let junk = vec![serde_json::json!({"note": "heartbeat"})];
        assert_eq!(mirror_live_window(&e, &junk), ProjectionOutcome::Disabled);
        assert_eq!(mirror_live_window(&e, &[]), ProjectionOutcome::Disabled);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn mirror_live_window_isolates_engine_error_without_propagating() {
        // The guarded hook must always return an outcome (never panic) for a
        // well-formed window — the panic-catch + best-effort contract.
        let (log, dir) = tmp_log("hook-iso");
        let e = worker_env(log.to_str().unwrap(), "shadow");
        let outcome = mirror_live_window(&e, &window_payloads());
        assert!(
            matches!(
                outcome,
                ProjectionOutcome::Materialized
                    | ProjectionOutcome::ParityMismatch
                    | ProjectionOutcome::Unavailable
            ),
            "hook must always return an outcome, never panic: {outcome:?}"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// Read-model-derived invariant, asserted structurally: this module must
    /// never author a NoETL event and never write to the authoritative Postgres
    /// materializer — it only touches the derived EHDB projection fabric via
    /// `ehdb_reference`.
    #[test]
    fn no_noetl_event_writer_or_materializer_write() {
        let full = include_str!("projection.rs");
        let src = full.split("#[cfg(test)]").next().unwrap();
        for forbidden in [
            "crate::events",
            "crate::client",
            "/api/events",
            "ExecutorEvent",
            "emit_event",
            "state_materializer",
            "INSERT INTO",
        ] {
            assert!(
                !code_lines(src).contains(forbidden),
                "forbidden write reference `{forbidden}` in projection.rs"
            );
        }
    }

    fn code_lines(src: &str) -> String {
        src.lines()
            .filter(|l| {
                let t = l.trim_start();
                !t.starts_with("//") && !t.starts_with("//!") && !t.starts_with("///")
            })
            .collect::<Vec<_>>()
            .join("\n")
    }

    // -----------------------------------------------------------------------
    // #265 A2 — the projection tier's serve decision.
    //
    // These drive `serve_service_append_with` directly rather than the process
    // env, because `cargo test` does NOT serialise tests: a test that set
    // `NOETL_EHDB_TIER_SERVICE_ADDR` or drove the reachability latch would race
    // every other test in this binary.
    // -----------------------------------------------------------------------

    fn serve_env(mode: &str) -> EnvMap {
        worker_env("/tmp/proj-serve-unused.jsonl", mode)
    }

    /// The tier service's append ack, exactly as `tier_store::append_locked`
    /// renders it. Built here rather than hand-written per test so a change to
    /// the real body shape breaks one place.
    fn ack_body(sequence: u64, count: Option<u64>) -> String {
        let mut v = serde_json::json!({"appended": true, "global_sequence": sequence});
        if let Some(c) = count {
            v["log_record_count"] = serde_json::json!(c);
        }
        v.to_string()
    }

    #[test]
    fn projection_primary_serves_when_all_three_conditions_hold() {
        let s = serve_service_append_with(
            &serve_env("primary"),
            Ok(&ack_body(7, Some(7))),
            6,
            0.001,
            true,
        );
        assert_eq!(s.outcome, ProjectionOutcome::ServedPrimary);
        assert!(s.decision.served_by_ehdb());
        assert!(!s.decision.degraded());
        assert_eq!(s.sequence, Some(7));
        // POSITIVE control for the label the kind gate reads: the serve outcome
        // has to be the string the pinned metric series carries, or the gate
        // asserts on a series that never moves and passes vacuously.
        assert_eq!(s.outcome.as_str(), "served_primary");
    }

    #[test]
    fn projection_primary_without_a_reachable_service_does_not_claim_to_serve() {
        // The failure #257 exists to prevent, inherited unchanged: claiming
        // authority while answering from a pod-local fragment.
        let s = serve_service_append_with(
            &serve_env("primary"),
            Ok(&ack_body(7, Some(7))),
            6,
            0.001,
            false,
        );
        assert_eq!(s.outcome, ProjectionOutcome::PrimaryUnavailable);
        assert!(!s.decision.served_by_ehdb());
        assert!(s.decision.degraded());
        assert!(
            s.detail
                .is_some_and(|d| d.contains("nothing authoritative to serve from")),
            "a demote must say why"
        );
    }

    #[test]
    fn projection_divergence_demotes_rather_than_failing_the_caller() {
        // count != sequence ⇒ the store lost or duplicated a record.
        let s = serve_service_append_with(
            &serve_env("primary"),
            Ok(&ack_body(7, Some(3))),
            6,
            0.001,
            true,
        );
        assert_eq!(s.outcome, ProjectionOutcome::PrimaryDivergence);
        assert!(
            !s.decision.served_by_ehdb(),
            "a diverged tier must not serve"
        );
        assert!(s.decision.degraded());
        // The record DID land — the caller is not failed, the tier loses its
        // authority. That is the whole safety property.
        assert_eq!(s.sequence, Some(7));
    }

    #[test]
    fn projection_shadow_materializes_and_never_serves() {
        let s = serve_service_append_with(
            &serve_env("shadow"),
            Ok(&ack_body(7, Some(7))),
            6,
            0.001,
            true,
        );
        assert_eq!(s.outcome, ProjectionOutcome::Materialized);
        assert!(!s.decision.served_by_ehdb());
        assert!(
            !s.decision.degraded(),
            "shadow is the normal state, not a degradation"
        );
    }

    #[test]
    fn projection_off_and_disabled_are_strict_no_ops() {
        let body = ack_body(1, Some(1));
        assert_eq!(
            serve_service_append_with(&serve_env("off"), Ok(&body), 0, 0.0, true).outcome,
            ProjectionOutcome::Disabled
        );
        let mut disabled = serve_env("primary");
        disabled.insert(EHDB_ENABLED_ENV.to_string(), "false".to_string());
        assert_eq!(
            serve_service_append_with(&disabled, Ok(&body), 0, 0.0, true).outcome,
            ProjectionOutcome::Disabled,
            "the umbrella switch must win over the tier flag"
        );
    }

    #[test]
    fn a_dead_tier_service_demotes_instead_of_going_quiet() {
        // The direction to be wrong in: a transport failure must show up as a
        // degraded outcome, not as the serve signal simply ceasing — an absent
        // series and a demoted one are the same bytes to a dashboard.
        let s = serve_service_append_with(
            &serve_env("primary"),
            Err("connect refused"),
            0,
            0.05,
            false,
        );
        assert_eq!(s.outcome, ProjectionOutcome::Unavailable);
        assert!(s.outcome.degraded());
        assert_eq!(
            s.sequence, None,
            "nothing landed, so no sequence may be claimed"
        );
    }

    #[test]
    fn a_refused_record_is_not_a_degraded_tier() {
        // One poisoned payload must not be able to disable authoritative
        // serving for the whole tier.
        let s = serve_service_append_with(
            &serve_env("primary"),
            Ok("invalid payload is empty"),
            0,
            0.0,
            true,
        );
        assert_eq!(s.outcome, ProjectionOutcome::Rejected);
        assert!(
            !s.outcome.degraded(),
            "a caller mistake is not a store failure"
        );
    }

    #[test]
    fn the_projection_serve_site_shares_one_policy_with_the_event_log() {
        // The property that keeps the two tiers from drifting into two policies:
        // for all eight input combinations this site's verdict is exactly
        // `primary_serve::decide`'s — the same function the event log calls.
        for is_primary in [false, true] {
            for reachable in [false, true] {
                for parity in [false, true] {
                    let e = serve_env(if is_primary { "primary" } else { "shadow" });
                    let body = ack_body(5, Some(if parity { 5 } else { 2 }));
                    let s = serve_service_append_with(&e, Ok(&body), 4, 0.0, reachable);
                    let want = super::super::primary_serve::decide(is_primary, reachable, parity);
                    assert_eq!(
                        s.decision, want,
                        "({is_primary},{reachable},{parity}) diverged from the shared policy"
                    );
                    assert_eq!(
                        s.decision.served_by_ehdb(),
                        is_primary && reachable && parity,
                        "exactly one combination may serve"
                    );
                }
            }
        }
    }

    #[test]
    fn every_serve_outcome_this_site_records_is_pinned() {
        // The absent-series guard. A recorded outcome with no pinned series
        // renders nothing until it first fires, and "nothing" is what a build
        // without the metric also renders — so the one reading an operator most
        // needs during a flip would be unreadable.
        //
        // Driven through the real function, so this cannot pass by listing
        // outcomes the code no longer produces.
        let body_ok = ack_body(5, Some(5));
        let body_bad = ack_body(5, Some(2));
        let produced = [
            serve_service_append_with(&serve_env("primary"), Ok(&body_ok), 4, 0.0, true).outcome,
            serve_service_append_with(&serve_env("primary"), Ok(&body_ok), 4, 0.0, false).outcome,
            serve_service_append_with(&serve_env("primary"), Ok(&body_bad), 4, 0.0, true).outcome,
            serve_service_append_with(&serve_env("shadow"), Ok(&body_ok), 4, 0.0, true).outcome,
            serve_service_append_with(&serve_env("shadow"), Ok(&body_bad), 4, 0.0, true).outcome,
            serve_service_append_with(&serve_env("primary"), Ok("invalid nope"), 0, 0.0, true)
                .outcome,
            serve_service_append_with(&serve_env("primary"), Err("gone"), 0, 0.0, false).outcome,
        ];
        // Positive control: the drive must actually reach the serving outcome,
        // or "every outcome is pinned" is a statement about an empty set.
        assert!(
            produced.contains(&ProjectionOutcome::ServedPrimary),
            "the drive never reached served_primary — this check would be vacuous"
        );
        for o in produced {
            assert!(
                metrics::projection_serve_outcome_is_pinned(o.as_str()),
                "outcome {:?} is recorded but not pinned — it would be ABSENT from \
                 /metrics until it first fires",
                o.as_str()
            );
        }
    }

    /// ⭐ The serve-state isolation, driven deterministically.
    ///
    /// Companion to `a_sibling_recording_without_the_guard_cannot_enter_this_window`
    /// in `ehdb::metrics`, and written for the same reason: the symptom is a
    /// ~1-in-30 race, far too rare for a run-count comparison to distinguish a
    /// fix from luck. The sibling is therefore made explicit and punctual.
    ///
    /// Routing `serve_state_cell()` back to `LAST_SERVE_STATE` fails this on the
    /// first run.
    #[test]
    fn a_sibling_thread_cannot_move_this_threads_serve_state() {
        reset_serve_state();
        let body = ack_body(5, Some(5));
        serve_service_append_with(&serve_env("primary"), Ok(&body), 4, 0.0, true);
        assert_eq!(current_serve_state(), "served_primary");

        // A sibling drives the serve path to a DIFFERENT state mid-test, which
        // is what `the_flip_is_never_silent_in_either_direction` caught the hard
        // way when it read "not_primary" where it had just written
        // "served_primary".
        std::thread::spawn(|| {
            let body = ack_body(5, Some(5));
            serve_service_append_with(&serve_env("primary"), Ok(&body), 4, 0.0, false);
        })
        .join()
        .expect("the sibling thread must not panic");

        assert_eq!(
            current_serve_state(),
            "served_primary",
            "a sibling thread moved this test's serve state — the flip tests are \
             racy again (noetl/worker#302)"
        );
        reset_serve_state();
    }

    #[test]
    fn the_flip_is_never_silent_in_either_direction() {
        // A demote after a promote must still log. The transition state is
        // process-global, so the assertion is on the state it exposes.
        reset_serve_state();
        assert_eq!(
            current_serve_state(),
            "unknown",
            "no decision yet is its own answer"
        );
        let body = ack_body(5, Some(5));
        serve_service_append_with(&serve_env("primary"), Ok(&body), 4, 0.0, true);
        assert_eq!(current_serve_state(), "served_primary");
        // ... and back. A demote that stayed silent because the promote was
        // already logged would hide the outage.
        serve_service_append_with(&serve_env("primary"), Ok(&body), 4, 0.0, false);
        assert_eq!(current_serve_state(), "no_durable_service");
        reset_serve_state();
    }
}
