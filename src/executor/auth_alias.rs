//! Resolve playbook `auth: "<alias>"` strings into concrete tool config fields.
//!
//! See [noetl/ai-meta#48](https://github.com/noetl/ai-meta/issues/48)
//! for the regression brief.  The Python worker accepts a bare string
//! in `auth:` and treats it as a keychain alias — looks up the
//! credential at dispatch time and merges the type-specific fields
//! into the tool config.  The Rust worker's noetl-tools registry
//! expects either an `AuthConfig` struct (for `http`, `result_fetch`,
//! ...) or the tool's flat connection fields (for `postgres`,
//! `duckdb`, ...).  Until this helper landed, a string in `auth:`
//! caused serde to fail with `expected struct AuthConfig`.
//!
//! This module pre-processes the tool config JSON **before** it
//! reaches `serde_json::from_value(...)`.  When `auth` is a string:
//!
//! 1. Fetch the credential via [`ControlPlaneClient::get_credential`]
//!    (`GET /api/credentials/{alias}?include_data=true`).
//! 2. Branch on the credential's `type` field:
//!    - `postgres` → strip `auth`; merge `db_host`/`db_port`/`db_user`/
//!      `db_password`/`db_name` into the tool's flat connection fields
//!      (`host`/`port`/`user`/`password`/`database`).
//!    - `bearer` / `bearer_token` → replace `auth` with the noetl-tools
//!      `AuthConfig` shape `{type: bearer, credential: <alias>}` so
//!      the existing `AuthResolver.resolve_bearer` keychain lookup
//!      fires.  The bearer value lives in `data.token` and gets
//!      copied into `ExecutionContext.secrets` so the resolver finds
//!      it.
//!    - `api_key` → `{type: api_key, credential: <alias>}` + secret
//!      copy.
//!    - `basic` → `{type: basic, credential: <alias>, username:
//!      data.username}` + secret copy of the password.
//!    - Anything else → return a clear error that names the type.
//! 3. If the alias isn't in the keychain (server returns 404) → emit
//!    a clear `Credential alias '<name>' not found in keychain`
//!    error rather than the cryptic serde mismatch the worker used
//!    to surface.
//!
//! An `auth` **block** (`{type: bearer, credential: <alias>}`) is
//! already the shape noetl-tools' `AuthResolver` deserializes. The
//! resolver does not call the keychain; it reads
//! `ExecutionContext.secrets[credential]`. When that alias is not
//! already in `context_secrets`, this helper fetches it and returns
//! the secret under the alias, leaving the block as written
//! (noetl/worker#415). A block with no `credential` (an inline token,
//! `gcp_adc`, ...) is left alone, as is one whose effective auth is
//! inline (a bearer `token` next to `credential`, which `AuthResolver`
//! prefers). A block whose `credential` is already a key of
//! `context_secrets` is also left alone, for every tool kind including
//! `agent`, so an env-mounted secret keeps satisfying the step without
//! a keychain round-trip and without being overwritten.
//!
//! The helper is idempotent when `auth` is absent, is a block with no
//! credential alias, or names a secret the context already holds.

use std::collections::HashMap;

use anyhow::{Context as _, Result};
use serde_json::Value;

use crate::client::{ControlPlaneClient, Credential};

/// Classified failure from credential-alias resolution.
///
/// Distinguishes a **terminal** failure — a clean 404 from the keychain
/// (the alias isn't bound), an unsupported credential type, or a
/// malformed credential shape — from a **retryable** transport error
/// where the keychain HTTP call itself failed and a later attempt might
/// succeed.  None of the terminal cases get fixed by retrying; the
/// transport case might.
///
/// The command executor branches on
/// [`CredentialResolutionError::is_terminal`] to decide whether to emit
/// a terminal `call.error` (so the execution fails cleanly instead of
/// hanging at `command.started`) or to leave the command path's
/// retry/redelivery semantics in place.  Classifying with a typed error
/// keeps that decision off fragile `anyhow`-message string matching.
/// See [noetl/ai-meta#78](https://github.com/noetl/ai-meta/issues/78).
#[derive(Debug, thiserror::Error)]
pub enum CredentialResolutionError {
    /// The keychain returned a clean 404 for `/api/keychain/<alias>` —
    /// the alias is not bound.  **Terminal**: the binding won't appear
    /// on a retry, so the execution should fail cleanly rather than
    /// hang.  (The credential *record* may still exist in the separate
    /// `/api/credentials/<alias>` store; this error is specifically the
    /// keychain-binding lookup the worker performs at dispatch time.)
    #[error("Credential alias '{alias}' not found in keychain (server returned 404 for /api/credentials/{alias})")]
    AliasNotFound { alias: String },

    /// The keychain HTTP call failed at the transport layer (connection
    /// refused, timeout, 5xx, TLS error, ...).  **Retryable**: a later
    /// attempt may reach a healthy keychain.  The command executor does
    /// NOT emit a terminal `call.error` for this on a fresh command —
    /// only once the command's attempt counter is exhausted.
    #[error("transient error looking up credential alias '{alias}' in keychain")]
    Transient {
        alias: String,
        #[source]
        source: anyhow::Error,
    },

    /// The credential resolved but its type/shape can't be applied
    /// (unsupported credential type, malformed `db_port`, ...).
    /// **Terminal**: the same bytes deserialize to the same error on a
    /// retry.
    #[error(transparent)]
    Invalid(#[from] anyhow::Error),
}

impl CredentialResolutionError {
    /// True when the failure will never succeed on retry.  The command
    /// executor emits a terminal `call.error` for these immediately;
    /// retryable (transient) failures are escalated to terminal only
    /// after the command's attempt counter is exhausted.
    pub fn is_terminal(&self) -> bool {
        !matches!(self, Self::Transient { .. })
    }
}

/// HTTP statuses worth retrying — transient server / infrastructure
/// conditions where a later attempt may succeed.  Everything else
/// (400 / 401 / 403, a deterministic 500 like the keychain's
/// "Decryption failed: aead::Error", etc.) is treated as terminal so
/// the execution fails cleanly instead of hanging.  See
/// noetl/ai-meta#78.
fn is_retryable_status(status: u16) -> bool {
    matches!(
        status,
        408 /* Request Timeout */
        | 429 /* Too Many Requests */
        | 502 /* Bad Gateway */
        | 503 /* Service Unavailable */
        | 504 /* Gateway Timeout */
    )
}

/// Classify an error from the credential-fetch HTTP call into terminal
/// (`AliasNotFound` is handled by the caller; this returns `Invalid`)
/// vs retryable (`Transient`).
///
/// Inspects typed errors rather than string-matching messages
/// (noetl/ai-meta#78):
///
/// - A [`crate::client::CredentialHttpError`] carries the HTTP status —
///   retryable only for [`is_retryable_status`] codes; every other
///   status (incl. the keychain's 500 "Decryption failed") is terminal.
/// - A transport-layer [`reqwest::Error`] is retryable when it's a
///   connect/timeout/request failure, but terminal when it's a
///   decode/body failure (the response shape is wrong and won't change
///   on retry).
/// - Anything else (e.g. a sealed-envelope open/decrypt failure) is a
///   deterministic local error → terminal.
fn classify_fetch_error(alias: &str, err: anyhow::Error) -> CredentialResolutionError {
    if let Some(http) = err.downcast_ref::<crate::client::CredentialHttpError>() {
        if is_retryable_status(http.status) {
            return CredentialResolutionError::Transient {
                alias: alias.to_string(),
                source: err,
            };
        }
        return CredentialResolutionError::Invalid(err);
    }
    if let Some(re) = err.downcast_ref::<reqwest::Error>() {
        if re.is_decode() || re.is_body() {
            return CredentialResolutionError::Invalid(err);
        }
        return CredentialResolutionError::Transient {
            alias: alias.to_string(),
            source: err,
        };
    }
    CredentialResolutionError::Invalid(err)
}

/// Mapping from credential `data` keys to the postgres tool's flat
/// connection-config keys.  Mirrors the Python normalization in
/// `noetl/core/auth/postgres.py` so the Rust path produces an
/// identical connection string for the same keychain alias.
const POSTGRES_FIELD_MAP: &[(&str, &str)] = &[
    ("db_host", "host"),
    ("db_port", "port"),
    ("db_user", "user"),
    ("db_password", "password"),
    ("db_name", "database"),
    // Some operator-imported credentials use the unprefixed names —
    // accept both shapes so a hand-edited keychain row still works.
    ("host", "host"),
    ("port", "port"),
    ("user", "user"),
    ("password", "password"),
    ("database", "database"),
];

/// Field aliases for message-source credentials (`nats` / `pubsub` / `kafka`).
///
/// Mirrors [`POSTGRES_FIELD_MAP`]: keychain rows commonly store the connection
/// under a tool-prefixed name (`nats_url`), but the `nats` / `subscription`
/// tool config deserializes the flat name (`url`).  Without this mapping the
/// prefixed fields land in the config as serde-unknown keys and are silently
/// dropped, so `resolve_nats_conn` sees no `url` and fails with
/// "NATS connection requires 'url' …".  Map the known prefixed shapes to the
/// flat names so a shipped `nats`-type credential resolves without the
/// operator hand-editing field names.  Unprefixed fields pass through the
/// verbatim loop in `apply_source_credential`.
const SOURCE_FIELD_MAP: &[(&str, &str)] = &[
    ("nats_url", "url"),
    ("nats_user", "user"),
    ("nats_username", "user"),
    ("nats_password", "password"),
    ("nats_token", "token"),
];

/// Resolve a string `auth:` value into concrete tool config fields.
///
/// Mutates `tool_config_value` in place.  Returns the secret name
/// (alias) → value pairs the caller must inject into the
/// `ExecutionContext.secrets` map so the noetl-tools `AuthResolver`
/// can lift them at request time.  Returns an empty map when no
/// secret seeding is required (postgres path mutates fields directly).
///
/// No-op if `tool_config_value` is not an object, its `auth` field is
/// missing, or `auth` is a block that does not name a new keychain
/// alias (no `credential`, or that alias is already in
/// `context_secrets`). A block that names an alias not yet in the
/// context is fetched and the secret is returned under the alias; the
/// block is not rewritten.
///
/// `context_secrets` is the execution context's secret map as it
/// stands before this call (env-mounted keychain entries). Names
/// already present are not fetched and not replaced.
pub async fn resolve_auth_alias(
    tool_config_value: &mut Value,
    client: &ControlPlaneClient,
    execution_id: i64,
    context_secrets: &HashMap<String, String>,
) -> Result<HashMap<String, String>, CredentialResolutionError> {
    // task_sequence pipelines carry the keychain alias on each
    // SUB-TASK (`credential:` / `auth:` inside a pipeline entry), not
    // on the outer envelope.  The task_sequence tool dispatches its
    // sub-tasks through noetl-tools' registry, which has no
    // ControlPlaneClient and so can't resolve aliases — every nested
    // postgres/http step therefore got no connection fields and fell
    // back to a default (unreachable) connection.  Pre-resolve each
    // pipeline task's inner spec here, in the worker, before the
    // task_sequence runs.  See noetl/worker#47.
    //
    // Detect the task_sequence shape without holding a borrow across
    // the await points below.
    let is_task_sequence = tool_config_value
        .as_object()
        .and_then(|m| m.get("kind"))
        .and_then(|v| v.as_str())
        == Some("task_sequence");

    if is_task_sequence {
        let mut all_secrets = HashMap::new();
        if let Some(Value::Array(tasks)) = tool_config_value
            .as_object_mut()
            .and_then(|m| m.get_mut("tool_config"))
        {
            // Each pipeline entry is a single-key `{label: spec}` map;
            // resolve the alias (if any) on each task's inner spec.
            for task in tasks.iter_mut() {
                if let Some(task_obj) = task.as_object_mut() {
                    for (_label, spec) in task_obj.iter_mut() {
                        let secrets =
                            resolve_single_tool_alias(spec, client, execution_id, context_secrets)
                                .await?;
                        all_secrets.extend(secrets);
                    }
                }
            }
        }
        return Ok(all_secrets);
    }

    // The `transfer` tool carries a keychain alias on each ENDPOINT
    // (`source.auth` / `target.auth`), not on the outer envelope — one
    // credential per end (e.g. a Snowflake source + a Postgres target).  Like
    // task_sequence, the transfer tool dispatches through noetl-tools' registry
    // with no ControlPlaneClient, so it can't resolve those aliases itself.
    // Pre-resolve each endpoint here so the cred fields land in
    // `source`/`target` before the transfer runs.  See noetl/ai-meta#99.
    let is_transfer = tool_config_value
        .as_object()
        .and_then(|m| m.get("kind"))
        .and_then(|v| v.as_str())
        == Some("transfer");

    if is_transfer {
        let mut all_secrets = HashMap::new();
        if let Some(obj) = tool_config_value.as_object_mut() {
            for endpoint in ["source", "target"] {
                if let Some(sub) = obj.get_mut(endpoint) {
                    let secrets =
                        resolve_single_tool_alias(sub, client, execution_id, context_secrets)
                            .await?;
                    all_secrets.extend(secrets);
                }
            }
        }
        return Ok(all_secrets);
    }

    // `kind: agent` names credentials in several places: the step's `auth:`
    // (the model key) and each tool source's `auth:` (`mcp_servers[*]`,
    // `agents[*]`, `remote`). The agent tool resolves them through
    // noetl-tools' AuthResolver, which reads the context, so each alias is
    // fetched here and seeded under its own name. noetl/ai-meta#330.
    let is_agent = tool_config_value
        .as_object()
        .and_then(|m| m.get("kind"))
        .and_then(|v| v.as_str())
        == Some("agent");
    if is_agent {
        let mut all_secrets = HashMap::new();
        all_secrets.extend(
            resolve_auth_slot(tool_config_value, client, execution_id, context_secrets).await?,
        );
        if let Some(obj) = tool_config_value.as_object_mut() {
            for key in ["mcp_servers", "agents"] {
                if let Some(Value::Array(items)) = obj.get_mut(key) {
                    for item in items.iter_mut() {
                        all_secrets.extend(
                            resolve_auth_slot(item, client, execution_id, context_secrets).await?,
                        );
                    }
                }
            }
            if let Some(remote) = obj.get_mut("remote") {
                all_secrets.extend(
                    resolve_auth_slot(remote, client, execution_id, context_secrets).await?,
                );
            }
        }
        return Ok(all_secrets);
    }

    resolve_single_tool_alias(tool_config_value, client, execution_id, context_secrets).await
}

/// The keychain alias an `auth:` slot names: a bare alias string, or the
/// `credential:` of an auth block. `(alias, was_string)`.
///
/// A bare string is trimmed, and the block it is rewritten into carries
/// that trimmed alias. A block's `credential` is returned exactly as
/// written, because `AuthResolver` looks the secret up under that exact
/// key; the keychain fetch trims it (see [`seed_auth_block_credential`]).
pub(crate) fn auth_slot_alias(slot: &Value) -> Option<(String, bool)> {
    match slot.get("auth")? {
        Value::String(s) if !s.trim().is_empty() => Some((s.trim().to_string(), true)),
        Value::Object(m) => m
            .get("credential")
            .and_then(Value::as_str)
            .filter(|a| !a.trim().is_empty())
            .map(|a| (a.to_string(), false)),
        _ => None,
    }
}

/// True when noetl-tools' `AuthResolver` would read `credential` from the
/// execution context for this auth block, given its precedence rules:
///
/// - `bearer`: an inline `token` wins; `credential` is only read without one.
/// - `basic` / `api_key`: `credential` wins over inline values.
/// - `gcp_adc` / `none`: `credential` is never read.
///
/// A missing or unrecognized `type` counts as using the credential, which
/// keeps the seeding behavior for blocks this helper does not understand.
fn auth_block_reads_credential(block: &serde_json::Map<String, Value>) -> bool {
    let auth_type = block
        .get("type")
        .and_then(Value::as_str)
        .map(|t| t.trim().to_ascii_lowercase());
    match auth_type.as_deref() {
        Some("bearer") => !block.get("token").is_some_and(|t| !t.is_null()),
        Some("gcp_adc") | Some("none") => false,
        _ => true,
    }
}

/// Fetch the alias one `auth:` slot names and return its secret under the
/// alias. A bare alias string is rewritten into the auth block the credential's
/// type implies (bearer / api_key / basic), as for any other tool; an auth
/// block is left as written and, like any other tool's block, is not fetched
/// when `context_secrets` already holds its alias.
async fn resolve_auth_slot(
    slot: &mut Value,
    client: &ControlPlaneClient,
    execution_id: i64,
    context_secrets: &HashMap<String, String>,
) -> Result<HashMap<String, String>, CredentialResolutionError> {
    let Some((alias, was_string)) = auth_slot_alias(slot) else {
        return Ok(HashMap::new());
    };
    if !was_string {
        // Same precedence guard as other tools: a block whose credential
        // AuthResolver never reads (e.g. bearer with an inline token) is
        // not fetched.
        let reads = slot
            .get("auth")
            .and_then(Value::as_object)
            .is_some_and(auth_block_reads_credential);
        if !reads {
            return Ok(HashMap::new());
        }
        return seed_auth_block_credential(&alias, client, execution_id, context_secrets).await;
    }
    let mut credential = fetch_credential_maybe_sealed(client, &alias, execution_id)
        .await
        .map_err(|source| classify_fetch_error(&alias, source))?
        .ok_or_else(|| CredentialResolutionError::AliasNotFound {
            alias: alias.clone(),
        })?;
    let mut scratch = serde_json::Map::new();
    let secrets = apply_credential(&mut scratch, &alias, &credential)?;
    if let (Some(map), Some(block)) = (slot.as_object_mut(), scratch.remove("auth")) {
        map.insert("auth".to_string(), block);
    }
    use zeroize::Zeroize;
    for v in credential.data.values_mut() {
        if let Value::String(s) = v {
            s.zeroize();
        }
    }
    Ok(secrets)
}

/// Fetch the credential an auth block's `credential` names and return
/// its secret under that alias. The block is not modified.
///
/// The secret value is returned to the caller and is never logged.
/// Copies that `apply_credential` writes into a scratch config (postgres
/// passwords, and similar) are zeroized with the fetched payload; they
/// are not part of the tool config.
///
/// `alias` is the block's `credential` exactly as written. The secret is
/// checked and returned under that exact key, which is the key
/// `AuthResolver` reads. The keychain is queried with the trimmed form.
async fn seed_auth_block_credential(
    alias: &str,
    client: &ControlPlaneClient,
    execution_id: i64,
    context_secrets: &HashMap<String, String>,
) -> Result<HashMap<String, String>, CredentialResolutionError> {
    // Already in the execution context: AuthResolver will find it.
    // Skipping the fetch keeps that value (including during a keychain
    // blip) and does not overwrite it with a keychain copy.
    if context_secrets.contains_key(alias) {
        return Ok(HashMap::new());
    }

    let lookup = alias.trim();
    let mut credential = fetch_credential_maybe_sealed(client, lookup, execution_id)
        .await
        .map_err(|source| classify_fetch_error(lookup, source))?
        .ok_or_else(|| CredentialResolutionError::AliasNotFound {
            alias: lookup.to_string(),
        })?;
    let mut scratch = serde_json::Map::new();
    let secrets = apply_credential(&mut scratch, alias, &credential)?;
    use zeroize::Zeroize;
    for v in scratch.values_mut() {
        if let Value::String(s) = v {
            s.zeroize();
        }
    }
    for v in credential.data.values_mut() {
        if let Value::String(s) = v {
            s.zeroize();
        }
    }
    Ok(secrets)
}

/// Resolve a keychain alias on a single (non-pipeline) tool config.
///
/// Looks for the alias under `auth` or `credential`, fetches the
/// credential from the keychain via the control-plane API, and
/// applies it (injecting flat connection fields for postgres, an
/// `AuthConfig` struct for bearer/api_key/basic).  Returns the
/// secrets to seed into the execution context (empty for postgres).
///
/// An `auth` object is not rewritten. When it carries `credential:`,
/// the named secret is seeded (see [`seed_auth_block_credential`]).
async fn resolve_single_tool_alias(
    tool_config_value: &mut Value,
    client: &ControlPlaneClient,
    execution_id: i64,
    context_secrets: &HashMap<String, String>,
) -> Result<HashMap<String, String>, CredentialResolutionError> {
    // `auth: {type, credential}` is already the AuthConfig block
    // noetl-tools deserializes. Seed the secret and leave the block
    // as written (noetl/worker#415). A block with no credential alias
    // (inline token, gcp_adc, ...) stays a no-op, and so does a block
    // whose effective auth is inline (a bearer `token` beside
    // `credential`): AuthResolver never reads that credential, so a
    // keychain lookup would only add a way to fail.
    if let Some(Value::Object(block)) = tool_config_value.get("auth") {
        if !auth_block_reads_credential(block) {
            return Ok(HashMap::new());
        }
        let alias = auth_slot_alias(tool_config_value).map(|(alias, _)| alias);
        return match alias {
            Some(alias) => {
                seed_auth_block_credential(&alias, client, execution_id, context_secrets).await
            }
            None => Ok(HashMap::new()),
        };
    }

    let map = match tool_config_value.as_object_mut() {
        Some(m) => m,
        None => return Ok(HashMap::new()),
    };

    // Pop the alias slot only if it's a string — leave struct /
    // mapping values untouched so existing playbooks (and the
    // noetl-tools `AuthConfig` deserializer) keep working unchanged.
    //
    // The canonical v10 playbook YAML writes the keychain alias under
    // `credential:` (e.g. `credential: "{{ pg_auth }}"`); older
    // fixtures + the noetl/ai-meta#48 path use `auth:`.  Accept both
    // — check `auth` first, then `credential`.  Without the
    // `credential` fallback every v10 postgres/http step that
    // references a keychain alias got no connection fields injected
    // and the tool fell back to a default (unreachable) connection.
    let alias = match map.get("auth").or_else(|| map.get("credential")) {
        Some(Value::String(s)) => s.clone(),
        _ => return Ok(HashMap::new()),
    };

    // Classify the fetch outcome for the executor's terminal-vs-retryable
    // decision (noetl/ai-meta#78):
    //   * `Ok(None)` — the keychain returned a clean 404, the alias isn't
    //     bound → `AliasNotFound` (terminal).
    //   * `Err(_)` — a transport error or a non-success HTTP status;
    //     `classify_fetch_error` decides terminal vs retryable by
    //     inspecting the typed error (HTTP status code / reqwest
    //     predicates), NOT by string-matching the message.
    let credential = fetch_credential_maybe_sealed(client, &alias, execution_id)
        .await
        .map_err(|source| classify_fetch_error(&alias, source))?
        .ok_or_else(|| CredentialResolutionError::AliasNotFound {
            alias: alias.clone(),
        })?;

    let mut credential = credential;
    // `apply_credential` returns `anyhow::Error` for unsupported types /
    // malformed shapes; the `#[from]` arm classifies those as terminal
    // `Invalid`.
    let injected_secrets = apply_credential(map, &alias, &credential)?;
    // Phase 5c (noetl/ai-meta#61): zeroize the credential payload after the
    // dispatcher has copied what it needs into the tool config / context.
    // `apply_credential` reads `credential.data` by reference; once it
    // returns we're done with the resolved-secret bytes here.  The fields
    // landed in `tool_config_value` + `injected_secrets` are the caller's
    // to manage.
    use zeroize::Zeroize;
    for v in credential.data.values_mut() {
        if let Value::String(s) = v {
            s.zeroize();
        }
    }
    Ok(injected_secrets)
}

/// Route the credential fetch through the sealed endpoint when
/// `NOETL_SEALED_CREDENTIALS=true` (or `1`) is set and the pod identifies
/// itself via `WORKER_ID` (matching what the worker passes to
/// `register_worker`).
///
/// Defense-in-depth on top of Phase-4 mTLS: with sealing on, the resolved
/// secret travels as a [`ControlPlaneClient::get_sealed_credential`]
/// SealedEnvelope; the cleartext exists only briefly inside the worker
/// process after unseal, never inside the server's HTTP response body.
///
/// Defaults off — workers that don't opt in keep using the plaintext path
/// they always used, so this round can land before the deployment manifests
/// flip the flag.
async fn fetch_credential_maybe_sealed(
    client: &ControlPlaneClient,
    alias: &str,
    execution_id: i64,
) -> Result<Option<Credential>> {
    let sealed_enabled = std::env::var("NOETL_SEALED_CREDENTIALS")
        .map(|v| matches!(v.trim().to_ascii_lowercase().as_str(), "true" | "1" | "yes"))
        .unwrap_or(false);
    if sealed_enabled {
        if let Ok(worker_id) = std::env::var("WORKER_ID") {
            if !worker_id.is_empty() {
                return client
                    .get_sealed_credential(alias, &worker_id, execution_id)
                    .await;
            }
        }
        tracing::warn!(
            alias = %alias,
            "NOETL_SEALED_CREDENTIALS=true but WORKER_ID is unset; falling back to plaintext credential fetch",
        );
    }
    client.get_credential(alias, execution_id).await
}

/// Apply a resolved credential to a tool-config JSON object.
///
/// Separated from [`resolve_auth_alias`] so unit tests can drive the
/// resolution path with stub `Credential` values without standing up
/// a mock HTTP server.
fn apply_credential(
    map: &mut serde_json::Map<String, Value>,
    alias: &str,
    credential: &Credential,
) -> Result<HashMap<String, String>> {
    // Strip BOTH alias keys so neither leaks into the tool config as
    // a stray string (the alias was carried under `auth` or
    // `credential`; the type-specific appliers below inject the real
    // connection fields / auth struct).
    map.remove("auth");
    map.remove("credential");

    let cred_type = credential.cred_type.to_lowercase();
    match cred_type.as_str() {
        "postgres" => apply_postgres(map, &credential.data),
        "bearer" | "bearer_token" => Ok(apply_bearer(map, alias, &credential.data)),
        "api_key" => Ok(apply_api_key(map, alias, &credential.data)),
        "basic" => Ok(apply_basic(map, alias, &credential.data)),
        // Message-source credentials (the `nats` tool + the `subscription`
        // tool's nats/pubsub/kafka backends) carry their connection in the
        // credential data (`url` / `user` / `password` / `token` / etc.).
        // Inject those fields directly into the tool config — the same shape
        // `apply_postgres` uses — so the tool reads them as explicit config.
        // The `auth` alias was already stripped by `apply_credential`, which
        // also avoids colliding with the outer `ToolConfig.auth`
        // (`Option<AuthConfig>`, which can't hold a bare alias string).
        // noetl/ai-meta#90 Phase 1 surfaced this during the in-cluster
        // subscription-tool E2E.
        "nats" | "pubsub" | "kafka" => Ok(apply_source_credential(map, &credential.data)),
        // Snowflake credentials carry sf_*-prefixed connection fields; map them
        // to the flat names the `snowflake` tool reads (account / user / ...),
        // same shape as `apply_postgres`.
        "snowflake" => apply_snowflake(map, &credential.data),
        other => Err(anyhow::anyhow!(
            "Credential alias '{}' has unsupported type '{}'.  Supported types: postgres, snowflake, bearer, api_key, basic, nats, pubsub, kafka.  File an issue if your tool needs another type.",
            alias,
            other
        )),
    }
}

/// Field aliases for `snowflake`-type credentials → the flat names the
/// `snowflake` tool config deserializes.  Mirrors [`POSTGRES_FIELD_MAP`].
const SNOWFLAKE_FIELD_MAP: &[(&str, &str)] = &[
    ("sf_account", "account"),
    ("sf_user", "user"),
    ("sf_password", "password"),
    ("sf_private_key", "private_key"),
    ("sf_public_key", "public_key"),
    ("sf_private_key_passphrase", "private_key_passphrase"),
    ("sf_warehouse", "warehouse"),
    ("sf_database", "database"),
    ("sf_schema", "schema"),
    ("sf_role", "role"),
    // accept unprefixed shapes too (hand-edited keychain rows).
    ("account", "account"),
    ("user", "user"),
    ("password", "password"),
    ("private_key", "private_key"),
    ("warehouse", "warehouse"),
    ("database", "database"),
    ("schema", "schema"),
    ("role", "role"),
];

fn apply_snowflake(
    map: &mut serde_json::Map<String, Value>,
    data: &HashMap<String, Value>,
) -> Result<HashMap<String, String>> {
    for (src, dst) in SNOWFLAKE_FIELD_MAP {
        let Some(value) = data.get(*src) else {
            continue;
        };
        // Don't clobber an explicit playbook override.
        map.entry((*dst).to_string())
            .or_insert_with(|| value.clone());
    }
    Ok(HashMap::new())
}

fn apply_postgres(
    map: &mut serde_json::Map<String, Value>,
    data: &HashMap<String, Value>,
) -> Result<HashMap<String, String>> {
    // `auth` / `credential` already stripped by `apply_credential`.
    for (src, dst) in POSTGRES_FIELD_MAP {
        let Some(value) = data.get(*src) else {
            continue;
        };
        // Don't clobber explicit playbook overrides — operator wrote
        // `port: 6543` to override the keychain default, keep that.
        if map.contains_key(*dst) {
            continue;
        }

        // The postgres tool config has typed fields (port: u16,
        // database: string, etc.).  Coerce strings to the right
        // shape where it matters — keychain payloads typically store
        // everything as strings.
        let coerced = if *dst == "port" {
            coerce_port(value)?
        } else {
            value.clone()
        };
        map.insert((*dst).to_string(), coerced);
    }

    Ok(HashMap::new())
}

fn coerce_port(value: &Value) -> Result<Value> {
    match value {
        Value::Number(_) => Ok(value.clone()),
        Value::String(s) => {
            let parsed: u16 = s
                .parse()
                .with_context(|| format!("postgres credential 'db_port' is not a u16: {s:?}"))?;
            Ok(serde_json::json!(parsed))
        }
        _ => Err(anyhow::anyhow!(
            "postgres credential 'db_port' has unsupported JSON shape: {value:?}"
        )),
    }
}

fn apply_bearer(
    map: &mut serde_json::Map<String, Value>,
    alias: &str,
    data: &HashMap<String, Value>,
) -> HashMap<String, String> {
    let token = data
        .get("token")
        .or_else(|| data.get("access_token"))
        .or_else(|| data.get("bearer_token"))
        .and_then(|v| v.as_str())
        .unwrap_or("")
        .to_string();

    map.insert(
        "auth".to_string(),
        serde_json::json!({
            "type": "bearer",
            "credential": alias,
        }),
    );

    let mut secrets = HashMap::new();
    secrets.insert(alias.to_string(), token);
    secrets
}

fn apply_api_key(
    map: &mut serde_json::Map<String, Value>,
    alias: &str,
    data: &HashMap<String, Value>,
) -> HashMap<String, String> {
    let token = data
        .get("api_key")
        .or_else(|| data.get("key"))
        .or_else(|| data.get("token"))
        .and_then(|v| v.as_str())
        .unwrap_or("")
        .to_string();
    let header = data
        .get("header")
        .and_then(|v| v.as_str())
        .unwrap_or("X-API-Key")
        .to_string();

    map.insert(
        "auth".to_string(),
        serde_json::json!({
            "type": "api_key",
            "credential": alias,
            "header": header,
        }),
    );

    let mut secrets = HashMap::new();
    secrets.insert(alias.to_string(), token);
    secrets
}

fn apply_basic(
    map: &mut serde_json::Map<String, Value>,
    alias: &str,
    data: &HashMap<String, Value>,
) -> HashMap<String, String> {
    let username = data
        .get("username")
        .or_else(|| data.get("user"))
        .and_then(|v| v.as_str())
        .unwrap_or("")
        .to_string();
    let password = data
        .get("password")
        .or_else(|| data.get("db_password"))
        .and_then(|v| v.as_str())
        .unwrap_or("")
        .to_string();

    map.insert(
        "auth".to_string(),
        serde_json::json!({
            "type": "basic",
            "credential": alias,
            "username": username,
        }),
    );

    let mut secrets = HashMap::new();
    secrets.insert(alias.to_string(), password);
    secrets
}

/// Inject a message-source credential's data fields directly into the tool
/// config map, for the `nats` tool and the `subscription` tool's
/// nats/pubsub/kafka backends.
///
/// These tools resolve their connection from explicit config fields
/// (`url` / `user` / `password` / `token` / …) rather than a typed `auth:`
/// struct.  Like [`apply_postgres`], this merges the credential data into the
/// config (without clobbering explicit playbook overrides) and seeds no
/// secrets — and it deliberately does NOT re-attach `auth`, which the outer
/// `ToolConfig.auth` (`Option<AuthConfig>`) would reject as a bare string.
fn apply_source_credential(
    map: &mut serde_json::Map<String, Value>,
    data: &HashMap<String, Value>,
) -> HashMap<String, String> {
    // First, map known tool-prefixed connection fields (`nats_url` → `url`)
    // to the flat names the tool config deserializes.  Don't clobber an
    // explicit playbook override.
    for (src, dst) in SOURCE_FIELD_MAP {
        if let Some(value) = data.get(*src) {
            map.entry((*dst).to_string())
                .or_insert_with(|| value.clone());
        }
    }
    // Then inject any remaining fields verbatim — covers explicit flat names
    // (`url` / `user` / …) and pubsub/kafka-specific keys.  Leftover prefixed
    // keys (`nats_url`) are harmless: the tool config ignores serde-unknown
    // fields.  Still don't clobber an explicit playbook override.
    for (key, value) in data {
        map.entry(key.clone()).or_insert_with(|| value.clone());
    }
    HashMap::new()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn cred(name: &str, cred_type: &str, data: serde_json::Value) -> Credential {
        Credential {
            id: "1".to_string(),
            name: name.to_string(),
            cred_type: cred_type.to_string(),
            data: serde_json::from_value(data).unwrap(),
            tags: Vec::new(),
            description: None,
        }
    }

    #[test]
    fn postgres_alias_merges_db_fields_into_flat_config() {
        let mut cfg = serde_json::json!({
            "kind": "postgres",
            "auth": "pg_local",
            "command": "SELECT 1",
        });
        let c = cred(
            "pg_local",
            "postgres",
            serde_json::json!({
                "db_host": "postgres.local",
                "db_port": "5432",
                "db_user": "demo",
                "db_password": "demo_pw",
                "db_name": "demo_noetl",
            }),
        );

        let map = cfg.as_object_mut().unwrap();
        let secrets = apply_credential(map, "pg_local", &c).unwrap();

        assert!(secrets.is_empty(), "postgres path does not seed secrets");
        assert!(!map.contains_key("auth"), "auth field stripped");
        assert_eq!(map.get("host").unwrap(), "postgres.local");
        assert_eq!(map.get("port").unwrap(), 5432);
        assert_eq!(map.get("user").unwrap(), "demo");
        assert_eq!(map.get("password").unwrap(), "demo_pw");
        assert_eq!(map.get("database").unwrap(), "demo_noetl");
        // Tool-specific fields preserved.
        assert_eq!(map.get("kind").unwrap(), "postgres");
        assert_eq!(map.get("command").unwrap(), "SELECT 1");
    }

    #[test]
    fn nats_alias_injects_connection_fields_and_strips_auth() {
        // noetl/ai-meta#90 Phase 1: a type-`nats` credential must merge its
        // connection fields into the tool config (so the `subscription` /
        // `nats` tool reads explicit `url`/`user`/`password`) and strip the
        // `auth` alias (the outer ToolConfig.auth can't hold a bare string),
        // rather than erroring as an unsupported type.
        let mut cfg = serde_json::json!({
            "kind": "subscription",
            "auth": "nats_e2e",
            "source": "nats",
            "operation": "poll",
            "stream": "ORDERS",
            "consumer": "orders-drain",
        });
        let c = cred(
            "nats_e2e",
            "nats",
            serde_json::json!({
                "url": "nats://nats.nats.svc.cluster.local:4222",
                "user": "noetl",
                "password": "noetl",
            }),
        );

        let map = cfg.as_object_mut().unwrap();
        let secrets = apply_credential(map, "nats_e2e", &c).unwrap();

        assert!(secrets.is_empty(), "source path seeds no secrets");
        assert!(!map.contains_key("auth"), "auth alias stripped");
        // Connection fields injected directly.
        assert_eq!(
            map.get("url").unwrap(),
            "nats://nats.nats.svc.cluster.local:4222"
        );
        assert_eq!(map.get("user").unwrap(), "noetl");
        assert_eq!(map.get("password").unwrap(), "noetl");
        // Tool-specific fields untouched.
        assert_eq!(map.get("source").unwrap(), "nats");
        assert_eq!(map.get("consumer").unwrap(), "orders-drain");
    }

    #[test]
    fn nats_alias_maps_prefixed_connection_fields_to_flat_names() {
        // The shipped `nats_credential` (repos/e2e/fixtures/credentials/
        // nats_credential.json) stores its connection under tool-prefixed
        // names (`nats_url` / `nats_user` / `nats_password`).  Those must be
        // mapped to the flat `url` / `user` / `password` the NatsConfig
        // deserializes — otherwise they're dropped as serde-unknown keys and
        // resolve_nats_conn fails with "NATS connection requires 'url' …".
        // Regression for the auth0_login cache_and_callback prod failure
        // (noetl/ai-meta#49 Phase F R5 cutover).
        let mut cfg = serde_json::json!({
            "kind": "nats",
            "auth": "nats_credential",
            "operation": "kv_put",
            "bucket": "sessions",
        });
        let c = cred(
            "nats_credential",
            "nats",
            serde_json::json!({
                "nats_url": "nats://noetl:noetl@nats.nats.svc.cluster.local:4222",
                "nats_user": "noetl",
                "nats_password": "noetl",
            }),
        );

        let map = cfg.as_object_mut().unwrap();
        let secrets = apply_credential(map, "nats_credential", &c).unwrap();

        assert!(secrets.is_empty(), "source path seeds no secrets");
        assert!(!map.contains_key("auth"), "auth alias stripped");
        // Prefixed fields mapped to the flat names the tool reads.
        assert_eq!(
            map.get("url").unwrap(),
            "nats://noetl:noetl@nats.nats.svc.cluster.local:4222"
        );
        assert_eq!(map.get("user").unwrap(), "noetl");
        assert_eq!(map.get("password").unwrap(), "noetl");
        // Tool-specific fields untouched.
        assert_eq!(map.get("operation").unwrap(), "kv_put");
        assert_eq!(map.get("bucket").unwrap(), "sessions");
    }

    #[test]
    fn snowflake_alias_maps_sf_fields_to_flat_config() {
        // sf_test ships sf_*-prefixed fields; map them to the flat names the
        // snowflake tool deserializes (account/user/warehouse/...).  Regression
        // for "Credential alias 'sf_test' has unsupported type 'snowflake'".
        let mut cfg = serde_json::json!({
            "kind": "snowflake",
            "auth": "sf_test",
            "command": "SELECT 1",
        });
        let c = cred(
            "sf_test",
            "snowflake",
            serde_json::json!({
                "sf_account": "abc-xy123",
                "sf_user": "noetl",
                "sf_password": "pw",
                "sf_warehouse": "WH",
                "sf_database": "DB",
                "sf_schema": "PUBLIC",
                "sf_role": "SYSADMIN",
            }),
        );
        let map = cfg.as_object_mut().unwrap();
        let secrets = apply_credential(map, "sf_test", &c).unwrap();
        assert!(secrets.is_empty());
        assert!(!map.contains_key("auth"), "auth alias stripped");
        assert_eq!(map.get("account").unwrap(), "abc-xy123");
        assert_eq!(map.get("user").unwrap(), "noetl");
        assert_eq!(map.get("warehouse").unwrap(), "WH");
        assert_eq!(map.get("schema").unwrap(), "PUBLIC");
        assert_eq!(map.get("role").unwrap(), "SYSADMIN");
        assert_eq!(map.get("command").unwrap(), "SELECT 1");
    }

    #[test]
    fn source_credential_does_not_clobber_explicit_override() {
        // An explicit playbook `url:` wins over the credential's url.
        let mut cfg = serde_json::json!({
            "kind": "nats",
            "auth": "nats_e2e",
            "url": "nats://override:4222",
        });
        let c = cred(
            "nats_e2e",
            "nats",
            serde_json::json!({ "url": "nats://cred:4222", "user": "noetl" }),
        );
        let map = cfg.as_object_mut().unwrap();
        apply_credential(map, "nats_e2e", &c).unwrap();
        assert_eq!(map.get("url").unwrap(), "nats://override:4222");
        assert_eq!(map.get("user").unwrap(), "noetl");
    }

    #[test]
    fn postgres_alias_under_credential_key_resolves_and_strips() {
        // Canonical v10 playbook YAML carries the keychain alias under
        // `credential:` (not `auth:`).  apply_credential must strip
        // BOTH alias keys and inject the flat connection fields.
        // Regression for noetl/ai-meta#54 Phase F R5 — postgres
        // fixtures stalled with "error connecting to server" because
        // the alias under `credential:` was never resolved.
        let mut cfg = serde_json::json!({
            "kind": "postgres",
            "credential": "pg_k8s",
            "command": "CREATE TABLE t (id int)",
        });
        let c = cred(
            "pg_k8s",
            "postgres",
            serde_json::json!({
                "db_host": "postgres.postgres.svc.cluster.local",
                "db_port": "5432",
                "db_user": "demo",
                "db_password": "demo_pw",
                "db_name": "demo_noetl",
            }),
        );

        let map = cfg.as_object_mut().unwrap();
        let secrets = apply_credential(map, "pg_k8s", &c).unwrap();

        assert!(secrets.is_empty());
        assert!(!map.contains_key("auth"), "auth stripped");
        assert!(
            !map.contains_key("credential"),
            "credential key stripped so it doesn't leak into PostgresConfig"
        );
        assert_eq!(
            map.get("host").unwrap(),
            "postgres.postgres.svc.cluster.local"
        );
        assert_eq!(map.get("port").unwrap(), 5432);
        assert_eq!(map.get("user").unwrap(), "demo");
        assert_eq!(map.get("password").unwrap(), "demo_pw");
        assert_eq!(map.get("database").unwrap(), "demo_noetl");
        assert_eq!(map.get("command").unwrap(), "CREATE TABLE t (id int)");
    }

    #[test]
    fn postgres_alias_does_not_clobber_explicit_playbook_overrides() {
        let mut cfg = serde_json::json!({
            "kind": "postgres",
            "auth": "pg_local",
            // Playbook overrides the credential's port — keep it.
            "port": 6543,
        });
        let c = cred(
            "pg_local",
            "postgres",
            serde_json::json!({
                "db_host": "postgres.local",
                "db_port": "5432",
            }),
        );

        let map = cfg.as_object_mut().unwrap();
        apply_credential(map, "pg_local", &c).unwrap();

        assert_eq!(map.get("port").unwrap(), 6543);
        assert_eq!(map.get("host").unwrap(), "postgres.local");
    }

    #[test]
    fn postgres_alias_accepts_unprefixed_keys_too() {
        // Some operator-imported credentials store host/port/etc.
        // without the `db_` prefix.
        let mut cfg = serde_json::json!({
            "kind": "postgres",
            "auth": "pg_legacy",
        });
        let c = cred(
            "pg_legacy",
            "postgres",
            serde_json::json!({
                "host": "legacy.host",
                "port": 5432,
                "user": "legacy",
                "password": "legacy_pw",
                "database": "legacy_db",
            }),
        );

        let map = cfg.as_object_mut().unwrap();
        apply_credential(map, "pg_legacy", &c).unwrap();

        assert_eq!(map.get("host").unwrap(), "legacy.host");
        assert_eq!(map.get("port").unwrap(), 5432);
    }

    #[test]
    fn bearer_alias_produces_auth_config_and_seeds_secret() {
        let mut cfg = serde_json::json!({
            "kind": "http",
            "auth": "api_token",
            "url": "https://example.com/api",
        });
        let c = cred(
            "api_token",
            "bearer",
            serde_json::json!({"token": "abcd1234"}),
        );

        let map = cfg.as_object_mut().unwrap();
        let secrets = apply_credential(map, "api_token", &c).unwrap();

        let auth = map.get("auth").unwrap();
        assert_eq!(auth["type"], "bearer");
        assert_eq!(auth["credential"], "api_token");
        assert_eq!(secrets.get("api_token").unwrap(), "abcd1234");
    }

    #[test]
    fn api_key_alias_carries_custom_header_when_present() {
        let mut cfg = serde_json::json!({
            "kind": "http",
            "auth": "duffel",
            "url": "https://api.duffel.com",
        });
        let c = cred(
            "duffel",
            "api_key",
            serde_json::json!({
                "api_key": "secret",
                "header": "X-Duffel-Key",
            }),
        );

        let map = cfg.as_object_mut().unwrap();
        let secrets = apply_credential(map, "duffel", &c).unwrap();

        let auth = map.get("auth").unwrap();
        assert_eq!(auth["type"], "api_key");
        assert_eq!(auth["header"], "X-Duffel-Key");
        assert_eq!(secrets.get("duffel").unwrap(), "secret");
    }

    #[test]
    fn api_key_alias_defaults_header_when_missing() {
        let mut cfg = serde_json::json!({
            "kind": "http",
            "auth": "duffel",
        });
        let c = cred(
            "duffel",
            "api_key",
            serde_json::json!({"api_key": "secret"}),
        );

        let map = cfg.as_object_mut().unwrap();
        apply_credential(map, "duffel", &c).unwrap();

        let auth = map.get("auth").unwrap();
        assert_eq!(auth["header"], "X-API-Key");
    }

    #[test]
    fn basic_alias_produces_auth_config_and_seeds_password_secret() {
        let mut cfg = serde_json::json!({
            "kind": "http",
            "auth": "service_basic",
        });
        let c = cred(
            "service_basic",
            "basic",
            serde_json::json!({"username": "svc", "password": "svc_pw"}),
        );

        let map = cfg.as_object_mut().unwrap();
        let secrets = apply_credential(map, "service_basic", &c).unwrap();

        let auth = map.get("auth").unwrap();
        assert_eq!(auth["type"], "basic");
        assert_eq!(auth["username"], "svc");
        assert_eq!(secrets.get("service_basic").unwrap(), "svc_pw");
    }

    #[test]
    fn unsupported_type_returns_named_error() {
        let mut cfg = serde_json::json!({"kind": "http", "auth": "weird"});
        let c = cred("weird", "exotic", serde_json::json!({}));

        let map = cfg.as_object_mut().unwrap();
        let err = apply_credential(map, "weird", &c).unwrap_err().to_string();

        assert!(
            err.contains("unsupported type 'exotic'"),
            "error message must name the offending type, got: {err}"
        );
    }

    #[tokio::test]
    async fn no_op_when_auth_block_has_no_credential_alias() {
        // An inline token (or gcp_adc, or any block without `credential`)
        // is not a keychain alias. No HTTP call. A dead client proves it.
        let client = ControlPlaneClient::new("http://0.0.0.0:0");
        let mut cfg = serde_json::json!({
            "kind": "http",
            "auth": {"type": "bearer", "token": "already-in-the-block"},
        });

        let secrets = resolve_auth_alias(&mut cfg, &client, 1, &HashMap::new())
            .await
            .unwrap();
        assert!(secrets.is_empty());
        assert_eq!(cfg["auth"]["type"], "bearer");
        assert_eq!(cfg["auth"]["token"], "already-in-the-block");
    }

    #[tokio::test]
    async fn auth_block_whose_credential_is_already_in_context_is_not_fetched() {
        // The name already satisfies AuthResolver via the execution
        // context (env-mounted keychain, or anything seeded earlier).
        // Do not call the keychain and do not replace that secret.
        // A dead client proves no fetch. noetl/worker#415.
        let client = ControlPlaneClient::new("http://0.0.0.0:0");
        let mut cfg = serde_json::json!({
            "kind": "http",
            "auth": {"type": "bearer", "credential": "explicit"},
        });
        let mut context_secrets = HashMap::new();
        context_secrets.insert("explicit".to_string(), "from-context".to_string());

        let secrets = resolve_auth_alias(&mut cfg, &client, 1, &context_secrets)
            .await
            .unwrap();
        assert!(
            secrets.is_empty(),
            "an existing context secret must not be overwritten"
        );
        assert_eq!(cfg["auth"]["type"], "bearer");
        assert_eq!(cfg["auth"]["credential"], "explicit");
        assert!(
            !cfg.to_string().contains("from-context"),
            "the context secret must not be copied into the tool config"
        );
    }

    /// System-pool shape after the keychain allow-list copies the scrubbed
    /// internal token into `ctx.secrets`. The auth block must use that
    /// value and must not call `/api/credentials/NOETL_INTERNAL_API_TOKEN`.
    #[tokio::test]
    async fn internal_api_token_auth_block_resolves_from_context_secrets() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        use std::sync::Arc;

        let hits = Arc::new(AtomicUsize::new(0));
        let recorded = hits.clone();
        let app = axum::Router::new().route(
            "/api/credentials/{alias}",
            axum::routing::get(
                move |axum::extract::Path(_alias): axum::extract::Path<String>| {
                    let recorded = recorded.clone();
                    async move {
                        recorded.fetch_add(1, Ordering::SeqCst);
                        Err::<axum::Json<serde_json::Value>, axum::http::StatusCode>(
                            axum::http::StatusCode::NOT_FOUND,
                        )
                    }
                },
            ),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind");
        let addr = listener.local_addr().expect("local_addr");
        let base = format!("http://{addr}");
        let handle = tokio::spawn(async move {
            axum::serve(listener, app).await.expect("axum serve");
        });

        let client = ControlPlaneClient::new(&base);
        let mut cfg = serde_json::json!({
            "kind": "http",
            "auth": {"type": "bearer", "credential": "NOETL_INTERNAL_API_TOKEN"},
        });
        let mut context_secrets = HashMap::new();
        context_secrets.insert(
            "NOETL_INTERNAL_API_TOKEN".to_string(),
            "trimmed-internal-token".to_string(),
        );
        let secrets = resolve_auth_alias(&mut cfg, &client, 1, &context_secrets)
            .await
            .expect("a context secret must satisfy the auth block without a keychain fetch");
        assert!(
            secrets.is_empty(),
            "the context value must not be replaced by a fetched credential"
        );
        assert_eq!(cfg["auth"]["type"], "bearer");
        assert_eq!(cfg["auth"]["credential"], "NOETL_INTERNAL_API_TOKEN");
        assert!(
            !cfg.to_string().contains("trimmed-internal-token"),
            "the context secret must not be copied into the tool config"
        );
        assert_eq!(
            hits.load(Ordering::SeqCst),
            0,
            "must not call /api/credentials/NOETL_INTERNAL_API_TOKEN"
        );
        handle.abort();
    }

    #[tokio::test]
    async fn no_op_when_tool_config_has_no_auth_field() {
        let client = ControlPlaneClient::new("http://0.0.0.0:0");
        let mut cfg = serde_json::json!({
            "kind": "python",
            "code": "result = {'status': 'ok'}",
        });

        let secrets = resolve_auth_alias(&mut cfg, &client, 1, &HashMap::new())
            .await
            .unwrap();
        assert!(secrets.is_empty());
        assert!(cfg.get("auth").is_none());
    }

    #[tokio::test]
    async fn no_op_when_tool_config_is_not_an_object() {
        let client = ControlPlaneClient::new("http://0.0.0.0:0");
        let mut cfg = serde_json::json!("not an object");

        let secrets = resolve_auth_alias(&mut cfg, &client, 1, &HashMap::new())
            .await
            .unwrap();
        assert!(secrets.is_empty());
    }

    // ----------------------------------------------------------------
    // Terminal-vs-retryable classification (noetl/ai-meta#78)
    //
    // The command executor branches on `is_terminal()` to decide
    // whether a pre-dispatch credential-alias failure emits a terminal
    // `call.error` (so the execution fails cleanly instead of hanging
    // at `command.started`) or stays retryable.  These tests pin the
    // classification at the boundary the executor reads.
    // ----------------------------------------------------------------

    use axum::{extract::Path, http::StatusCode, routing::get, Json, Router};
    use tokio::net::TcpListener;

    /// Spawn a mock keychain that returns `response` (200) for every
    /// `/api/credentials/{alias}` GET, or 404 when `response` is `None`.
    /// Returns `(base_url, server_handle)`; drop the handle to stop it.
    async fn spawn_keychain(
        response: Option<serde_json::Value>,
    ) -> (String, tokio::task::JoinHandle<()>) {
        let canned = response;
        let app = Router::new().route(
            "/api/credentials/{alias}",
            get(move |Path(_alias): Path<String>| {
                let canned = canned.clone();
                async move {
                    match canned {
                        Some(body) => Ok(Json(body)),
                        None => Err(StatusCode::NOT_FOUND),
                    }
                }
            }),
        );
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let addr = listener.local_addr().expect("local_addr");
        let base = format!("http://{}", addr);
        let handle = tokio::spawn(async move {
            axum::serve(listener, app).await.expect("axum serve");
        });
        (base, handle)
    }

    fn bearer_credential(name: &str, token: &str) -> serde_json::Value {
        serde_json::json!({
            "id": "1",
            "name": name,
            "type": "bearer",
            "data": {"token": token},
            "tags": [],
            "description": null,
        })
    }

    /// Like [`spawn_keychain`], but the body depends on the alias.
    async fn spawn_keychain_by_alias(
        creds: HashMap<String, serde_json::Value>,
    ) -> (String, tokio::task::JoinHandle<()>) {
        let app = Router::new().route(
            "/api/credentials/{alias}",
            get(move |Path(alias): Path<String>| {
                let creds = creds.clone();
                async move {
                    match creds.get(&alias).cloned() {
                        Some(body) => Ok(Json(body)),
                        None => Err(StatusCode::NOT_FOUND),
                    }
                }
            }),
        );
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let addr = listener.local_addr().expect("local_addr");
        let base = format!("http://{}", addr);
        let handle = tokio::spawn(async move {
            axum::serve(listener, app).await.expect("axum serve");
        });
        (base, handle)
    }

    /// A clean 404 from the keychain (the alias isn't bound) is the
    /// live-repro fixture from noetl/ai-meta#78 (`pg_noetl_k8s`).  It
    /// must classify as terminal `AliasNotFound` so the executor emits
    /// `call.error` rather than hanging.
    #[tokio::test]
    async fn alias_404_classifies_as_terminal_alias_not_found() {
        let (base, handle) = spawn_keychain(None).await;
        let client = ControlPlaneClient::new(&base);
        let mut cfg = serde_json::json!({
            "kind": "postgres",
            "auth": "pg_noetl_k8s",
            "command": "SELECT 1",
        });

        let err = resolve_auth_alias(&mut cfg, &client, 1, &HashMap::new())
            .await
            .expect_err("missing alias must error");

        assert!(
            matches!(err, CredentialResolutionError::AliasNotFound { ref alias } if alias == "pg_noetl_k8s"),
            "clean 404 must classify as AliasNotFound, got: {err:?}"
        );
        assert!(err.is_terminal(), "alias-404 must be terminal");
        handle.abort();
    }

    /// A transport error talking to the keychain (connection refused)
    /// must classify as retryable `Transient` — the executor leaves the
    /// command path's retry/redelivery in place rather than emitting a
    /// terminal `call.error` on the first failure.
    #[tokio::test]
    async fn transport_error_classifies_as_retryable_transient() {
        // Port 1 is unbound — the keychain HTTP call fails at the
        // transport layer.
        let client = ControlPlaneClient::new("http://127.0.0.1:1");
        let mut cfg = serde_json::json!({
            "kind": "postgres",
            "auth": "pg_noetl_k8s",
            "command": "SELECT 1",
        });

        let err = resolve_auth_alias(&mut cfg, &client, 1, &HashMap::new())
            .await
            .expect_err("transport failure must error");

        assert!(
            matches!(err, CredentialResolutionError::Transient { ref alias, .. } if alias == "pg_noetl_k8s"),
            "transport error must classify as Transient, got: {err:?}"
        );
        assert!(
            !err.is_terminal(),
            "transient transport error must stay retryable"
        );
    }

    /// HTTP 500 "Decryption failed: aead::Error" is the ACTUAL live
    /// repro from noetl/ai-meta#78 (the credential record exists but its
    /// stored ciphertext can't be decrypted server-side — sealing is
    /// off, so the worker hits `/api/credentials/pg_noetl_k8s` and gets
    /// a deterministic 500, NOT a 404).  It must classify as terminal
    /// `Invalid` so the executor emits `call.error` rather than treating
    /// a permanent decryption failure as retryable and hanging.
    #[tokio::test]
    async fn http_500_decryption_classifies_as_terminal_invalid() {
        let app = Router::new().route(
            "/api/credentials/{alias}",
            get(|Path(_): Path<String>| async {
                (
                    StatusCode::INTERNAL_SERVER_ERROR,
                    Json(serde_json::json!({
                        "error": "Decryption failed: aead::Error",
                        "status": 500,
                    })),
                )
            }),
        );
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let addr = listener.local_addr().expect("local_addr");
        let base = format!("http://{}", addr);
        let handle = tokio::spawn(async move {
            axum::serve(listener, app).await.expect("axum serve");
        });
        let client = ControlPlaneClient::new(&base);
        let mut cfg = serde_json::json!({
            "kind": "postgres",
            "auth": "pg_noetl_k8s",
        });

        let err = resolve_auth_alias(&mut cfg, &client, 1, &HashMap::new())
            .await
            .expect_err("500 must error");
        assert!(
            matches!(err, CredentialResolutionError::Invalid(_)),
            "deterministic 500 must classify as terminal Invalid, got: {err:?}"
        );
        assert!(
            err.is_terminal(),
            "a 500 decryption failure must be terminal so the execution fails cleanly"
        );
        handle.abort();
    }

    /// A genuinely transient HTTP status (503 Service Unavailable)
    /// surfaces from `get_credential` as an `Err` and must classify as
    /// retryable `Transient` — a later attempt may reach a healthy
    /// keychain.  This is the half of the split that must NOT emit a
    /// terminal `call.error` on the first failure.
    #[tokio::test]
    async fn http_503_classifies_as_retryable_transient() {
        let app = Router::new().route(
            "/api/credentials/{alias}",
            get(|Path(_): Path<String>| async { StatusCode::SERVICE_UNAVAILABLE }),
        );
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let addr = listener.local_addr().expect("local_addr");
        let base = format!("http://{}", addr);
        let handle = tokio::spawn(async move {
            axum::serve(listener, app).await.expect("axum serve");
        });
        let client = ControlPlaneClient::new(&base);
        let mut cfg = serde_json::json!({
            "kind": "postgres",
            "auth": "pg_noetl_k8s",
        });

        let err = resolve_auth_alias(&mut cfg, &client, 1, &HashMap::new())
            .await
            .expect_err("5xx must error");
        assert!(
            matches!(err, CredentialResolutionError::Transient { .. }),
            "5xx must classify as Transient, got: {err:?}"
        );
        assert!(!err.is_terminal());
        handle.abort();
    }

    /// A credential that resolves but carries an unsupported type can
    /// never be applied — it must classify as terminal `Invalid`.
    #[tokio::test]
    async fn unsupported_credential_type_classifies_as_terminal_invalid() {
        let (base, handle) = spawn_keychain(Some(serde_json::json!({
            "id": "1",
            "name": "weird",
            "type": "exotic",
            "data": {},
            "tags": [],
            "description": null,
        })))
        .await;
        let client = ControlPlaneClient::new(&base);
        let mut cfg = serde_json::json!({
            "kind": "http",
            "auth": "weird",
        });

        let err = resolve_auth_alias(&mut cfg, &client, 1, &HashMap::new())
            .await
            .expect_err("unsupported type must error");
        assert!(
            matches!(err, CredentialResolutionError::Invalid(_)),
            "unsupported type must classify as Invalid, got: {err:?}"
        );
        assert!(
            err.is_terminal(),
            "unsupported credential type must be terminal"
        );
        assert!(
            err.to_string().contains("unsupported type 'exotic'"),
            "Invalid error must name the offending type, got: {err}"
        );
        handle.abort();
    }

    #[test]
    fn agent_auth_slots_name_their_aliases() {
        use serde_json::json;
        assert_eq!(
            auth_slot_alias(&json!({"auth": "anthropic"})),
            Some(("anthropic".to_string(), true))
        );
        assert_eq!(
            auth_slot_alias(&json!({"auth": {"type": "bearer", "credential": "ehg"}})),
            Some(("ehg".to_string(), false))
        );
        assert_eq!(
            auth_slot_alias(&json!({"auth": {"type": "bearer", "token": "x"}})),
            None
        );
        assert_eq!(auth_slot_alias(&json!({"endpoint": "http://x"})), None);
        assert_eq!(auth_slot_alias(&json!({"auth": "  "})), None);
        assert_eq!(
            auth_slot_alias(&json!({"auth": " anthropic "})),
            Some(("anthropic".to_string(), true))
        );
        assert_eq!(
            auth_slot_alias(&json!({"auth": {"type": "bearer", "credential": " ehg "}})),
            Some((" ehg ".to_string(), false))
        );
        assert_eq!(
            auth_slot_alias(&json!({"auth": {"type": "bearer", "credential": "  "}})),
            None
        );
    }

    /// noetl/worker#415: `auth: {type: bearer, credential: <alias>}` on an
    /// http or mcp step must fetch the keychain credential and seed it
    /// under the alias, leaving the block as written. The string form
    /// still rewrites `auth` into that same block and seeds the same secret.
    ///
    /// A `credential` value that started as `{{ workload.admin_credential }}`
    /// reaches this helper already rendered (the same upstream render the
    /// string form `auth: '{{ workload.admin_credential }}'` gets). The
    /// alias below is that rendered value.
    #[tokio::test]
    async fn http_and_mcp_auth_block_seeds_keychain_secret_like_the_string_form() {
        let token = "sekret-token-value";
        let alias = "from_workload";
        let (base, handle) = spawn_keychain(Some(bearer_credential(alias, token))).await;
        let client = ControlPlaneClient::new(&base);

        for kind in ["http", "mcp"] {
            let mut block = serde_json::json!({
                "kind": kind,
                "url": "http://ehgraph.example/v1/admin/backup",
                "auth": {"type": "bearer", "credential": alias},
            });
            let before = block["auth"].clone();
            let secrets = resolve_auth_alias(&mut block, &client, 7, &HashMap::new())
                .await
                .unwrap();
            assert_eq!(
                secrets.get(alias).map(String::as_str),
                Some(token),
                "{kind} block form must seed the keychain token"
            );
            assert_eq!(
                block["auth"], before,
                "{kind} block must be left as written"
            );
            assert!(
                !block.to_string().contains(token),
                "{kind} tool config must not contain the credential value"
            );

            let mut string_form = serde_json::json!({
                "kind": kind,
                "url": "http://ehgraph.example/v1/admin/backup",
                "auth": alias,
            });
            let secrets = resolve_auth_alias(&mut string_form, &client, 7, &HashMap::new())
                .await
                .unwrap();
            assert_eq!(secrets.get(alias).map(String::as_str), Some(token));
            assert_eq!(string_form["auth"]["type"], "bearer");
            assert_eq!(string_form["auth"]["credential"], alias);
            assert!(
                !string_form.to_string().contains(token),
                "{kind} string form must not copy the token into the config"
            );
        }
        handle.abort();
    }

    #[tokio::test]
    async fn auth_block_missing_from_keychain_is_terminal_when_not_in_context() {
        let (base, handle) = spawn_keychain(None).await;
        let client = ControlPlaneClient::new(&base);
        let mut cfg = serde_json::json!({
            "kind": "mcp",
            "auth": {"type": "bearer", "credential": "ehgraph_admin"},
        });
        let err = resolve_auth_alias(&mut cfg, &client, 1, &HashMap::new())
            .await
            .expect_err("missing alias must error");
        assert!(
            matches!(err, CredentialResolutionError::AliasNotFound { ref alias } if alias == "ehgraph_admin"),
            "block form 404 must classify as AliasNotFound, got: {err:?}"
        );
        assert!(err.is_terminal());
        assert_eq!(cfg["auth"]["credential"], "ehgraph_admin");
        handle.abort();
    }

    /// `kind: agent` already resolved both shapes. A string alias is
    /// rewritten; a nested auth block is left as written; both secrets
    /// are seeded. Neither value is written into the tool config.
    #[tokio::test]
    async fn agent_string_and_block_seed_secrets_and_leave_the_block() {
        let mut creds = HashMap::new();
        creds.insert(
            "anthropic".to_string(),
            bearer_credential("anthropic", "model-key"),
        );
        creds.insert(
            "ehgraph_admin".to_string(),
            bearer_credential("ehgraph_admin", "admin-token"),
        );
        let (base, handle) = spawn_keychain_by_alias(creds).await;
        let client = ControlPlaneClient::new(&base);
        let mut cfg = serde_json::json!({
            "kind": "agent",
            "auth": "anthropic",
            "mcp_servers": [{
                "endpoint": "http://mcp.example/mcp",
                "auth": {
                    "type": "bearer",
                    "credential": "ehgraph_admin",
                    "header": "keep-me"
                }
            }]
        });
        let secrets = resolve_auth_alias(&mut cfg, &client, 1, &HashMap::new())
            .await
            .unwrap();
        assert_eq!(
            secrets.get("anthropic").map(String::as_str),
            Some("model-key")
        );
        assert_eq!(
            secrets.get("ehgraph_admin").map(String::as_str),
            Some("admin-token")
        );
        assert_eq!(cfg["auth"]["type"], "bearer");
        assert_eq!(cfg["auth"]["credential"], "anthropic");
        assert_eq!(cfg["mcp_servers"][0]["auth"]["credential"], "ehgraph_admin");
        assert_eq!(cfg["mcp_servers"][0]["auth"]["header"], "keep-me");
        let dumped = cfg.to_string();
        assert!(!dumped.contains("model-key"));
        assert!(!dumped.contains("admin-token"));
        handle.abort();
    }

    #[tokio::test]
    async fn agent_auth_block_seeds_secret_and_leaves_the_block() {
        let (base, handle) =
            spawn_keychain(Some(bearer_credential("anthropic", "model-key"))).await;
        let client = ControlPlaneClient::new(&base);
        let mut cfg = serde_json::json!({
            "kind": "agent",
            "auth": {"type": "bearer", "credential": "anthropic"},
        });
        let before = cfg["auth"].clone();
        let secrets = resolve_auth_alias(&mut cfg, &client, 1, &HashMap::new())
            .await
            .unwrap();
        assert_eq!(
            secrets.get("anthropic").map(String::as_str),
            Some("model-key")
        );
        assert_eq!(cfg["auth"], before);
        assert!(!cfg.to_string().contains("model-key"));
        handle.abort();
    }

    /// `kind: agent` follows the same context rule as other tools: a block
    /// (top-level or nested under `mcp_servers` / `agents` / `remote`) whose
    /// alias the context already holds is neither fetched nor replaced.
    /// A dead client proves no fetch.
    #[tokio::test]
    async fn agent_auth_blocks_already_in_context_are_not_fetched() {
        let client = ControlPlaneClient::new("http://0.0.0.0:0");
        let mut context_secrets = HashMap::new();
        for name in ["anthropic", "mcp_admin", "sub_agent", "remote_key"] {
            context_secrets.insert(name.to_string(), "from-context".to_string());
        }
        let mut cfg = serde_json::json!({
            "kind": "agent",
            "auth": {"type": "bearer", "credential": "anthropic"},
            "mcp_servers": [{
                "endpoint": "http://mcp.example/mcp",
                "auth": {"type": "bearer", "credential": "mcp_admin"}
            }],
            "agents": [{
                "endpoint": "http://agent.example",
                "auth": {"type": "api_key", "credential": "sub_agent"}
            }],
            "remote": {
                "endpoint": "http://remote.example",
                "auth": {"type": "bearer", "credential": "remote_key"}
            }
        });
        let before = cfg.clone();
        let secrets = resolve_auth_alias(&mut cfg, &client, 1, &context_secrets)
            .await
            .unwrap();
        assert!(
            secrets.is_empty(),
            "context secrets must not be re-fetched or overwritten"
        );
        assert_eq!(cfg, before, "agent auth blocks must be left as written");
        assert!(!cfg.to_string().contains("from-context"));
    }

    /// `{type: bearer, token: ..., credential: ...}`: AuthResolver uses the
    /// inline token and never reads the credential, so no keychain lookup
    /// may happen (a missing alias or an outage must not break the step).
    /// A dead client proves no fetch.
    #[tokio::test]
    async fn bearer_block_with_inline_token_skips_credential_lookup() {
        let client = ControlPlaneClient::new("http://0.0.0.0:0");
        for kind in ["http", "mcp"] {
            let mut cfg = serde_json::json!({
                "kind": kind,
                "auth": {
                    "type": "bearer",
                    "token": "inline-token",
                    "credential": "not_in_keychain"
                },
            });
            let before = cfg.clone();
            let secrets = resolve_auth_alias(&mut cfg, &client, 1, &HashMap::new())
                .await
                .unwrap();
            assert!(secrets.is_empty(), "{kind}: inline token needs no seeding");
            assert_eq!(cfg, before, "{kind}: block must be left as written");
        }
    }

    /// `kind: agent` applies the same inline-token precedence, both to the
    /// top-level block and to blocks nested under `mcp_servers` / `agents`
    /// / `remote`. A dead client proves no fetch.
    #[tokio::test]
    async fn agent_bearer_blocks_with_inline_token_skip_credential_lookup() {
        let client = ControlPlaneClient::new("http://0.0.0.0:0");
        let inline = serde_json::json!({
            "type": "bearer",
            "token": "inline-token",
            "credential": "not_in_keychain"
        });
        let top_level = serde_json::json!({"kind": "agent", "auth": inline.clone()});
        let nested = serde_json::json!({
            "kind": "agent",
            "mcp_servers": [{"endpoint": "http://mcp.example/mcp", "auth": inline.clone()}],
            "agents": [{"endpoint": "http://agent.example", "auth": inline.clone()}],
            "remote": {"endpoint": "http://remote.example", "auth": inline.clone()}
        });
        for (label, mut cfg) in [("top-level", top_level), ("nested", nested)] {
            let before = cfg.clone();
            let secrets = resolve_auth_alias(&mut cfg, &client, 1, &HashMap::new())
                .await
                .unwrap();
            assert!(secrets.is_empty(), "{label}: inline token needs no seeding");
            assert_eq!(cfg, before, "{label}: block must be left as written");
        }
    }

    /// AuthResolver's `resolve_bearer` takes `config.token` whenever it is
    /// `Some`, including `Some("")`, so an empty-string token is inline and
    /// the credential is never read. A dead client proves no fetch.
    #[tokio::test]
    async fn bearer_block_with_empty_token_counts_as_inline() {
        let block = serde_json::json!({"type": "bearer", "token": "", "credential": "a"});
        assert!(!auth_block_reads_credential(block.as_object().unwrap()));
        let client = ControlPlaneClient::new("http://0.0.0.0:0");
        for kind in ["http", "agent"] {
            let mut cfg = serde_json::json!({"kind": kind, "auth": block.clone()});
            let before = cfg.clone();
            let secrets = resolve_auth_alias(&mut cfg, &client, 1, &HashMap::new())
                .await
                .unwrap();
            assert!(secrets.is_empty(), "{kind}: empty token is still inline");
            assert_eq!(cfg, before);
        }
    }

    #[test]
    fn auth_block_reads_credential_matches_resolver_precedence() {
        use serde_json::json;
        let reads = |v: serde_json::Value| auth_block_reads_credential(v.as_object().unwrap());
        assert!(reads(json!({"type": "bearer", "credential": "a"})));
        let null_token = json!({"type": "bearer", "token": null, "credential": "a"});
        assert!(reads(null_token));
        let inline_token = json!({"type": "bearer", "token": "t", "credential": "a"});
        assert!(!reads(inline_token));
        let api_key = json!({"type": "api_key", "token": "t", "credential": "a"});
        assert!(reads(api_key));
        let basic = json!({"type": "basic", "password": "p", "credential": "a"});
        assert!(reads(basic));
        assert!(!reads(json!({"type": "gcp_adc", "credential": "a"})));
        assert!(!reads(json!({"type": "none", "credential": "a"})));
    }

    /// A block whose `credential` carries stray whitespace is fetched by
    /// the trimmed name but seeded under the exact string the block holds,
    /// since that is the key AuthResolver looks up.
    #[tokio::test]
    async fn auth_block_secret_is_seeded_under_the_alias_as_written() {
        let mut creds = HashMap::new();
        creds.insert("padded".to_string(), bearer_credential("padded", "tok"));
        let (base, handle) = spawn_keychain_by_alias(creds).await;
        let client = ControlPlaneClient::new(&base);
        let mut cfg = serde_json::json!({
            "kind": "http",
            "auth": {"type": "bearer", "credential": " padded "},
        });
        let secrets = resolve_auth_alias(&mut cfg, &client, 1, &HashMap::new())
            .await
            .unwrap();
        assert_eq!(secrets.get(" padded ").map(String::as_str), Some("tok"));
        assert!(!secrets.contains_key("padded"));
        assert_eq!(cfg["auth"]["credential"], " padded ");
        handle.abort();
    }
}
