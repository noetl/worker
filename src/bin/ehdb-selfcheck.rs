//! `ehdb-selfcheck` — a worker/playbook-local driver for the in-process EHDB
//! integration (noetl/ehdb#234), shipped in the same image as `noetl-worker`.
//!
//! It exercises the exact `noetl_worker::ehdb` code the worker links — readiness,
//! data-plane append/read, event-stream project/consume/ack, the control-plane
//! guard, and the secret-free `/metrics` render — reading the same
//! `NOETL_EHDB_*` env the ops Helm chart renders.  This is the Rust-only
//! replacement for the retired Python `scripts/ehdb_*_step.py` / smoke scripts,
//! and the artifact the kind validation runs against the worker-rust image.
//!
//! It is NOT a server endpoint and NOT part of the worker's request path.
//!
//! Exit codes convey the terminal outcome so a shell harness can assert:
//!   0 = ok / disabled no-op / control_plane        3 = rejected (bound)
//!   4 = guard_refused / invalid (control-plane boundary or misconfig)
//!   5 = unavailable / truncated (degraded)         2 = usage error

use std::collections::HashMap;
use std::process::ExitCode;

use noetl_worker::ehdb::{
    self, backends, contract, dataplane, eventlog, eventlog_backend, eventstream, kv, object,
    projection, rag, readiness, systemstore, vector,
};

fn main() -> ExitCode {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let flags = match parse_flags(&args) {
        Ok(f) => f,
        Err(e) => {
            eprintln!("{e}\n{}", usage());
            return ExitCode::from(2);
        }
    };
    // Refuse a shard count that does not divide 4096 before opening or
    // modifying storage. `main` returns ExitCode, so a validation error is
    // printed and mapped to the misconfig exit (4) rather than `?`.
    if let Err(e) = noetl_worker::sharding::validate_shard_env_from_process() {
        eprintln!("{e:#}");
        return ExitCode::from(4);
    }
    let env = ehdb::process_env();

    match args.first().map(String::as_str) {
        Some("config") | Some("backends") => run_backends(&env),
        Some("readiness") => run_readiness(&env),
        Some("append") => run_append(&env, &flags),
        Some("read") => run_read(&env, &flags),
        Some("project") => run_project(&env, &flags),
        Some("consume") => run_consume(&env, &flags),
        Some("ack") => run_ack(&env, &flags),
        Some("suite") => run_suite(&env, &flags),
        Some("publish-system") => run_publish_system(&env, &flags),
        Some("bind-system") => run_bind_system(&env, &flags),
        Some("resolve-system") => run_resolve_system(&env, &flags),
        Some("system-suite") => run_system_suite(&env, &flags),
        Some("ingest-rag") => run_ingest_rag(&env, &flags),
        Some("retrieve-rag") => run_retrieve_rag(&env, &flags),
        Some("rag-suite") => run_rag_suite(&env, &flags),
        Some("mirror-eventlog") => run_mirror_eventlog(&env, &flags),
        Some("eventlog-suite") => run_eventlog_suite(&env, &flags),
        Some("durable-eventlog") => run_durable_eventlog(&env, &flags),
        Some("durable-eventlog-gc") => run_durable_eventlog_gc(&env, &flags),
        Some("tier-load") => {
            // `main` is sync; the load driver needs a runtime because the tier
            // client is async.
            match tokio::runtime::Runtime::new() {
                Ok(rt) => rt.block_on(run_tier_load(&env, &flags)),
                Err(e) => {
                    eprintln!("tier-load: could not start a runtime: {e}");
                    ExitCode::from(2)
                }
            }
        }
        Some("eventlog-primary-serve") => run_eventlog_primary_serve(&env, &flags),
        Some("mirror-projection") => run_mirror_projection(&env, &flags),
        Some("projection-suite") => run_projection_suite(&env, &flags),
        Some("projection-primary-serve") => run_projection_primary_serve(&env, &flags),
        Some("mirror-kv") => run_mirror_kv(&env, &flags),
        Some("kv-suite") => run_kv_suite(&env, &flags),
        Some("kv-primary-serve") => run_kv_primary_serve(&env, &flags),
        Some("mirror-object") => run_mirror_object(&env, &flags),
        Some("object-suite") => run_object_suite(&env, &flags),
        Some("object-primary-serve") => run_object_primary_serve(&env, &flags),
        Some("mirror-vector") => run_mirror_vector(&env, &flags),
        Some("vector-suite") => run_vector_suite(&env, &flags),
        Some("vector-primary-serve") => run_vector_primary_serve(&env, &flags),
        Some("tier-concurrency") => run_tier_concurrency(&flags),
        Some("metrics") => {
            print!("{}", render_metrics());
            ExitCode::SUCCESS
        }
        _ => {
            eprintln!("{}", usage());
            ExitCode::from(2)
        }
    }
}

/// Phase 10 — print the resolved per-tier backend+mode matrix (secret-free) so
/// an operator can verify which engine serves each of the five platform tiers.
/// Read-only: opens no engine, so no control-plane guard applies.  Exit 0 when
/// the config is coherent, 4 when it is incoherent (a `shadow`/`primary` tier
/// without `NOETL_EHDB_ENABLED`, or a data-plane tier on a control-plane role).
fn run_backends(env: &ehdb::EnvMap) -> ExitCode {
    let resolved = backends::resolve(env);
    let matrix = resolved.to_json();
    let rendered = serde_json::to_string(&matrix).unwrap_or_default();
    let secret_free = backends_is_secret_free(&rendered, env);
    println!(
        "{}",
        serde_json::json!({
            "op": "config",
            "coherent": resolved.is_coherent(),
            "errors": resolved.errors.iter().map(|e| e.to_string()).collect::<Vec<_>>(),
            "secret_free": secret_free,
            "matrix": matrix,
        })
    );
    if resolved.is_coherent() && secret_free {
        ExitCode::SUCCESS
    } else {
        ExitCode::from(4)
    }
}

/// Defensive secret-free assertion for the rendered matrix: no value of any
/// sensitive-keyed env var (SECRET/TOKEN/PASSWORD/KEY/CREDENTIAL) may appear in
/// the output.  The matrix is secret-free by construction (it reflects only tier
/// keys/modes/backends + the role token, never an env value), so this always
/// holds; the check is belt-and-suspenders.
fn backends_is_secret_free(rendered: &str, env: &ehdb::EnvMap) -> bool {
    env.iter().all(|(k, v)| {
        let ku = k.to_ascii_uppercase();
        let sensitive = ku.contains("SECRET")
            || ku.contains("TOKEN")
            || ku.contains("PASSWORD")
            || ku.contains("KEY")
            || ku.contains("CREDENTIAL");
        let val = v.trim();
        !(sensitive && !val.is_empty() && rendered.contains(val))
    })
}

fn run_readiness(env: &ehdb::EnvMap) -> ExitCode {
    let r = readiness::evaluate(env, true);
    println!(
        "{}",
        serde_json::json!({
            "op": "readiness",
            "outcome": r.outcome.as_str(),
            "role": r.role.map(|x| x.as_str()),
            "ready": r.outcome.ready(),
            "degraded": r.outcome.degraded(),
            "total_count": r.total_count,
            "duration_seconds": round6(r.duration_seconds),
            "detail": r.detail,
        })
    );
    print_metrics_footer();
    readiness_exit(r.outcome)
}

fn run_append(env: &ehdb::EnvMap, flags: &Flags) -> ExitCode {
    let stream = flags.req("stream");
    let subject = flags.req("subject");
    let payload = flags.req("payload");
    let (stream, subject, payload) = match (stream, subject, payload) {
        (Some(a), Some(b), Some(c)) => (a, b, c),
        _ => return usage_exit(),
    };
    let r =
        dataplane::append_domain_record(env, &stream, &subject, &payload, &dp_opts(flags), true);
    println!(
        "{}",
        serde_json::json!({
            "op": "append",
            "outcome": r.outcome.as_str(),
            "role": r.role.map(|x| x.as_str()),
            "detail": r.detail,
            "append": r.append,
        })
    );
    print_metrics_footer();
    dataplane_exit(r.outcome)
}

fn run_read(env: &ehdb::EnvMap, flags: &Flags) -> ExitCode {
    let Some(stream) = flags.req("stream") else {
        return usage_exit();
    };
    let limit = flags.parse_usize("limit");
    let after = flags.parse_u64("after");
    let r = dataplane::read_domain_records(env, &stream, after, limit, &dp_opts(flags), true);
    println!(
        "{}",
        serde_json::json!({
            "op": "read",
            "outcome": r.outcome.as_str(),
            "role": r.role.map(|x| x.as_str()),
            "detail": r.detail,
            "read": r.read,
        })
    );
    print_metrics_footer();
    dataplane_exit(r.outcome)
}

fn run_project(env: &ehdb::EnvMap, flags: &Flags) -> ExitCode {
    let (Some(stream), Some(subject), Some(payload)) = (
        flags.req("stream"),
        flags.req("subject"),
        flags.req("payload"),
    ) else {
        return usage_exit();
    };
    let r = eventstream::project_event(env, &stream, &subject, &payload, &es_opts(flags), true);
    println!(
        "{}",
        serde_json::json!({
            "op": "project",
            "outcome": r.outcome.as_str(),
            "role": r.role.map(|x| x.as_str()),
            "detail": r.detail,
            "project": r.project,
        })
    );
    print_metrics_footer();
    eventstream_exit(r.outcome)
}

fn run_consume(env: &ehdb::EnvMap, flags: &Flags) -> ExitCode {
    let (Some(stream), Some(consumer)) = (flags.req("stream"), flags.req("consumer")) else {
        return usage_exit();
    };
    let limit = flags.parse_usize("limit");
    let r = eventstream::consume_events(env, &stream, &consumer, limit, &es_opts(flags), true);
    println!(
        "{}",
        serde_json::json!({
            "op": "consume",
            "outcome": r.outcome.as_str(),
            "role": r.role.map(|x| x.as_str()),
            "detail": r.detail,
            "consume": r.consume,
        })
    );
    print_metrics_footer();
    eventstream_exit(r.outcome)
}

fn run_ack(env: &ehdb::EnvMap, flags: &Flags) -> ExitCode {
    let (Some(stream), Some(consumer), Some(sequence)) = (
        flags.req("stream"),
        flags.req("consumer"),
        flags.parse_u64("sequence"),
    ) else {
        return usage_exit();
    };
    let r = eventstream::ack_events(env, &stream, &consumer, sequence, &es_opts(flags), true);
    println!(
        "{}",
        serde_json::json!({
            "op": "ack",
            "outcome": r.outcome.as_str(),
            "role": r.role.map(|x| x.as_str()),
            "detail": r.detail,
            "ack": r.ack,
        })
    );
    print_metrics_footer();
    eventstream_exit(r.outcome)
}

/// Run a full deterministic drive in ONE process: readiness → append → read →
/// project → consume → ack → consume-again.  Prints a JSON report + the rendered
/// EHDB metrics.  Exit 0 only when the whole sequence hit its expected outcomes
/// (or EHDB is disabled, in which case it proves the byte-identical no-op:
/// readiness=disabled + empty metrics).
fn run_suite(env: &ehdb::EnvMap, flags: &Flags) -> ExitCode {
    let stream = flags
        .get("stream")
        .unwrap_or_else(|| "selfcheck_events".to_string());
    let consumer = flags
        .get("consumer")
        .unwrap_or_else(|| "selfcheck_drain".to_string());
    let subject = "noetl.events.selfcheck".to_string();

    let mut steps = Vec::new();
    let mut ok = true;

    let rd = readiness::evaluate(env, true);
    steps.push(serde_json::json!({"step":"readiness","outcome": rd.outcome.as_str()}));

    if rd.outcome == readiness::ReadinessOutcome::Disabled {
        // Disabled no-op: metrics must be empty (byte-identical proof).
        let metrics = render_metrics();
        println!(
            "{}",
            serde_json::json!({
                "suite":"ehdb-selfcheck",
                "ehdb":"disabled",
                "steps": steps,
                "metrics_empty": metrics.is_empty(),
            })
        );
        print!("{metrics}");
        return if metrics.is_empty() {
            ExitCode::SUCCESS
        } else {
            ExitCode::FAILURE
        };
    }

    let a = dataplane::append_domain_record(
        env,
        &stream,
        &subject,
        "{\"seq\":1}",
        &dp_opts(flags),
        true,
    );
    ok &= a.outcome == dataplane::DataPlaneOutcome::Appended;
    steps.push(serde_json::json!({"step":"append","outcome": a.outcome.as_str()}));

    let rr = dataplane::read_domain_records(env, &stream, None, Some(10), &dp_opts(flags), true);
    ok &= rr.outcome == dataplane::DataPlaneOutcome::Read
        && rr.read.as_ref().map(|x| x.returned).unwrap_or(0) >= 1;
    steps.push(
        serde_json::json!({"step":"read","outcome": rr.outcome.as_str(),
        "returned": rr.read.as_ref().map(|x| x.returned)}),
    );

    let p =
        eventstream::project_event(env, &stream, &subject, "{\"seq\":2}", &es_opts(flags), true);
    ok &= p.outcome == eventstream::EventStreamOutcome::Projected;
    steps.push(serde_json::json!({"step":"project","outcome": p.outcome.as_str()}));

    let c = eventstream::consume_events(env, &stream, &consumer, Some(10), &es_opts(flags), true);
    let pending_before = c.consume.as_ref().map(|x| x.pending_count).unwrap_or(0);
    ok &= c.outcome == eventstream::EventStreamOutcome::Consumed && pending_before >= 1;
    steps.push(
        serde_json::json!({"step":"consume","outcome": c.outcome.as_str(),
        "pending": pending_before}),
    );

    let ak = eventstream::ack_events(env, &stream, &consumer, 1, &es_opts(flags), true);
    ok &= ak.outcome == eventstream::EventStreamOutcome::Acked;
    steps.push(serde_json::json!({"step":"ack","outcome": ak.outcome.as_str()}));

    let c2 = eventstream::consume_events(env, &stream, &consumer, Some(10), &es_opts(flags), true);
    let pending_after = c2.consume.as_ref().map(|x| x.pending_count).unwrap_or(0);
    // The ack advanced the cursor, so the second consume sees one fewer pending.
    ok &= pending_after + 1 == pending_before;
    steps.push(
        serde_json::json!({"step":"consume_after_ack","outcome": c2.outcome.as_str(),
        "pending": pending_after}),
    );

    let metrics = render_metrics();
    println!(
        "{}",
        serde_json::json!({
            "suite":"ehdb-selfcheck",
            "ehdb":"enabled",
            "role": rd.role.map(|x| x.as_str()),
            "ok": ok,
            "steps": steps,
            "metrics_secret_free": metrics_is_secret_free(&metrics),
        })
    );
    print!("{metrics}");

    if ok && metrics_is_secret_free(&metrics) {
        ExitCode::SUCCESS
    } else {
        ExitCode::FAILURE
    }
}

// --- system WASM library store (EHDB Phase E) ------------------------------

fn ss_opts(flags: &Flags) -> systemstore::SystemStoreOptions {
    systemstore::SystemStoreOptions {
        tenant: flags.get("tenant"),
        namespace: flags.get("namespace"),
        transaction_id: flags.get("transaction-id"),
    }
}

fn manifest_from_flags(flags: &Flags) -> Option<systemstore::ModuleManifest> {
    Some(systemstore::ModuleManifest {
        path: flags.req("path")?,
        revision: flags.parse_u64("revision")? as u32,
        digest: flags.req("digest")?,
        entry: flags.req("entry")?,
        target: flags.req("target")?,
        object_path: flags.req("object-path")?,
        byte_len: flags.parse_u64("byte-len")?,
        capabilities: flags
            .req("capabilities")?
            .split(',')
            .map(|c| c.trim().to_string())
            .filter(|c| !c.is_empty())
            .collect(),
    })
}

fn run_publish_system(env: &ehdb::EnvMap, flags: &Flags) -> ExitCode {
    let Some(manifest) = manifest_from_flags(flags) else {
        return usage_exit();
    };
    let r = systemstore::publish_module(env, &manifest, &ss_opts(flags), true);
    println!(
        "{}",
        serde_json::json!({
            "op": "publish-system",
            "outcome": r.outcome.as_str(),
            "role": r.role.map(|x| x.as_str()),
            "detail": r.detail,
            "publish": r.publish,
        })
    );
    print_metrics_footer();
    systemstore_exit(r.outcome)
}

fn run_bind_system(env: &ehdb::EnvMap, flags: &Flags) -> ExitCode {
    let (Some(environment), Some(channel), Some(path), Some(revision), Some(digest)) = (
        flags.req("environment"),
        flags.req("channel"),
        flags.req("path"),
        flags.parse_u64("revision"),
        flags.req("digest"),
    ) else {
        return usage_exit();
    };
    let r = systemstore::bind_channel(
        env,
        &systemstore::ChannelBinding {
            environment,
            channel,
            path,
            revision: revision as u32,
            digest,
        },
        &ss_opts(flags),
        true,
    );
    println!(
        "{}",
        serde_json::json!({
            "op": "bind-system",
            "outcome": r.outcome.as_str(),
            "role": r.role.map(|x| x.as_str()),
            "detail": r.detail,
            "bind": r.bind,
        })
    );
    print_metrics_footer();
    systemstore_exit(r.outcome)
}

fn run_resolve_system(env: &ehdb::EnvMap, flags: &Flags) -> ExitCode {
    let (Some(environment), Some(channel), Some(path)) = (
        flags.req("environment"),
        flags.req("channel"),
        flags.req("path"),
    ) else {
        return usage_exit();
    };
    let r = systemstore::resolve_module(env, &environment, &channel, &path, &ss_opts(flags), true);
    println!(
        "{}",
        serde_json::json!({
            "op": "resolve-system",
            "outcome": r.outcome.as_str(),
            "role": r.role.map(|x| x.as_str()),
            "detail": r.detail,
            "resolve": r.resolve,
        })
    );
    print_metrics_footer();
    systemstore_exit(r.outcome)
}

/// Run a full deterministic Phase-E drive in ONE process:
/// resolve(absent) → publish rev1 → bind → resolve(rev1) → publish rev2 →
/// rebind rev2 → resolve(rev2).  Proves publish/bind/resolve, the absent probe,
/// and the hot-replace-on-rebind semantic.  Disabled ⇒ byte-identical no-op
/// proof (resolve=disabled + empty metrics), same shape as `suite`.
fn run_system_suite(env: &ehdb::EnvMap, flags: &Flags) -> ExitCode {
    let path = flags
        .get("path")
        .unwrap_or_else(|| "system/selfcheck_render".to_string());
    let environment = flags
        .get("environment")
        .unwrap_or_else(|| "prod".to_string());
    let channel = flags.get("channel").unwrap_or_else(|| "stable".to_string());
    let digest1 = format!("sha256:{:064x}", 1);
    let digest2 = format!("sha256:{:064x}", 2);
    let mk = |revision: u32, digest: &str| systemstore::ModuleManifest {
        path: path.clone(),
        revision,
        digest: digest.to_string(),
        entry: "render".to_string(),
        target: "wasm32-wasi-preview1".to_string(),
        object_path: format!("{path}/{revision}.wasm"),
        byte_len: 512,
        capabilities: vec!["event_publish".to_string()],
    };

    // Disabled short-circuit: prove the byte-identical no-op.
    let pre =
        systemstore::resolve_module(env, &environment, &channel, &path, &ss_opts(flags), true);
    if pre.outcome == systemstore::SystemStoreOutcome::Disabled {
        let metrics = render_metrics();
        println!(
            "{}",
            serde_json::json!({
                "suite":"ehdb-system-selfcheck",
                "ehdb":"disabled",
                "metrics_empty": metrics.is_empty(),
            })
        );
        print!("{metrics}");
        return if metrics.is_empty() {
            ExitCode::SUCCESS
        } else {
            ExitCode::FAILURE
        };
    }

    let mut steps = Vec::new();
    let mut ok = true;

    // Resolve before any bind is the absent probe.
    ok &= pre.outcome == systemstore::SystemStoreOutcome::Absent;
    steps.push(serde_json::json!({"step":"resolve_absent","outcome": pre.outcome.as_str()}));

    let p1 = systemstore::publish_module(env, &mk(1, &digest1), &ss_opts(flags), true);
    ok &= p1.outcome == systemstore::SystemStoreOutcome::Published;
    steps.push(serde_json::json!({"step":"publish_rev1","outcome": p1.outcome.as_str()}));

    let b1 = systemstore::bind_channel(
        env,
        &systemstore::ChannelBinding {
            environment: environment.clone(),
            channel: channel.clone(),
            path: path.clone(),
            revision: 1,
            digest: digest1.clone(),
        },
        &ss_opts(flags),
        true,
    );
    ok &= b1.outcome == systemstore::SystemStoreOutcome::Bound;
    steps.push(serde_json::json!({"step":"bind_rev1","outcome": b1.outcome.as_str()}));

    let r1 = systemstore::resolve_module(env, &environment, &channel, &path, &ss_opts(flags), true);
    let rev1 = r1.resolve.as_ref().and_then(|x| x.revision);
    ok &= r1.outcome == systemstore::SystemStoreOutcome::Resolved && rev1 == Some(1);
    steps.push(
        serde_json::json!({"step":"resolve_rev1","outcome": r1.outcome.as_str(),"revision": rev1}),
    );

    let p2 = systemstore::publish_module(env, &mk(2, &digest2), &ss_opts(flags), true);
    ok &= p2.outcome == systemstore::SystemStoreOutcome::Published;
    steps.push(serde_json::json!({"step":"publish_rev2","outcome": p2.outcome.as_str()}));

    let b2 = systemstore::bind_channel(
        env,
        &systemstore::ChannelBinding {
            environment: environment.clone(),
            channel: channel.clone(),
            path: path.clone(),
            revision: 2,
            digest: digest2.clone(),
        },
        &ss_opts(flags),
        true,
    );
    ok &= b2.outcome == systemstore::SystemStoreOutcome::Bound;
    steps.push(serde_json::json!({"step":"rebind_rev2","outcome": b2.outcome.as_str()}));

    // Rebind hot-replaces the active module: resolve now returns rev2.
    let r2 = systemstore::resolve_module(env, &environment, &channel, &path, &ss_opts(flags), true);
    let rev2 = r2.resolve.as_ref().and_then(|x| x.revision);
    ok &= r2.outcome == systemstore::SystemStoreOutcome::Resolved && rev2 == Some(2);
    steps.push(
        serde_json::json!({"step":"resolve_rev2","outcome": r2.outcome.as_str(),"revision": rev2}),
    );

    let metrics = render_metrics();
    println!(
        "{}",
        serde_json::json!({
            "suite":"ehdb-system-selfcheck",
            "ehdb":"enabled",
            "role": pre.role.map(|x| x.as_str()),
            "ok": ok,
            "steps": steps,
            "metrics_secret_free": metrics_is_secret_free(&metrics),
        })
    );
    print!("{metrics}");

    if ok && metrics_is_secret_free(&metrics) {
        ExitCode::SUCCESS
    } else {
        ExitCode::FAILURE
    }
}

// --- bounded RAG retrieval (EHDB Phase E) ----------------------------------

fn rag_opts(flags: &Flags) -> rag::RagOptions {
    rag::RagOptions {
        tenant: flags.get("tenant"),
        namespace: flags.get("namespace"),
        transaction_id: flags.get("transaction-id"),
    }
}

/// Build a document from `--document-id` + a `||`-joined `--chunks` string;
/// ordinals + chunk ids are assigned positionally.
fn document_from_flags(flags: &Flags) -> Option<rag::RagDocument> {
    let document_id = flags.req("document-id")?;
    let chunks_raw = flags.req("chunks")?;
    let chunks = chunks_raw
        .split("||")
        .map(str::trim)
        .filter(|text| !text.is_empty())
        .enumerate()
        .map(|(index, text)| rag::RagChunk {
            chunk_id: format!("{document_id}-{index}"),
            ordinal: index as u32,
            text: text.to_string(),
            checksum: format!("len-{}", text.len()),
        })
        .collect();
    Some(rag::RagDocument {
        document_id,
        source_uri: flags
            .get("source-uri")
            .unwrap_or_else(|| "artifact://selfcheck/source.md".to_string()),
        content_type: flags
            .get("content-type")
            .unwrap_or_else(|| "text/plain".to_string()),
        chunks,
    })
}

fn query_from_flags(flags: &Flags) -> Option<rag::RagQuery> {
    Some(rag::RagQuery {
        query: flags.req("query")?,
        top_k: flags.parse_usize("top-k").unwrap_or(0),
        max_chunk_bytes: flags.parse_usize("max-chunk-bytes").unwrap_or(0),
        time_budget_ms: flags.parse_u64("time-budget-ms").unwrap_or(0),
    })
}

fn run_ingest_rag(env: &ehdb::EnvMap, flags: &Flags) -> ExitCode {
    let Some(document) = document_from_flags(flags) else {
        return usage_exit();
    };
    let r = rag::ingest(env, &document, &rag_opts(flags), true);
    println!(
        "{}",
        serde_json::json!({
            "op": "ingest-rag",
            "outcome": r.outcome.as_str(),
            "role": r.role.map(|x| x.as_str()),
            "detail": r.detail,
            "ingest": r.ingest,
        })
    );
    print_metrics_footer();
    rag_exit(r.outcome)
}

fn run_retrieve_rag(env: &ehdb::EnvMap, flags: &Flags) -> ExitCode {
    let Some(query) = query_from_flags(flags) else {
        return usage_exit();
    };
    let r = rag::retrieve(env, &query, &rag_opts(flags), true);
    println!(
        "{}",
        serde_json::json!({
            "op": "retrieve-rag",
            "outcome": r.outcome.as_str(),
            "role": r.role.map(|x| x.as_str()),
            "detail": r.detail,
            "retrieve": r.retrieve,
        })
    );
    print_metrics_footer();
    rag_exit(r.outcome)
}

/// Run a full deterministic RAG drive in ONE process: ingest a 3-chunk document
/// → retrieve (top-k truncation) → retrieve (empty) → retrieve (over-limit
/// rejected).  Proves ingest + bounded retrieval + the top-k / reject bounds.
/// Disabled ⇒ byte-identical no-op proof (retrieve=disabled + empty metrics),
/// same shape as `suite` / `system-suite`.
fn run_rag_suite(env: &ehdb::EnvMap, flags: &Flags) -> ExitCode {
    let document_id = flags
        .get("document-id")
        .unwrap_or_else(|| "rag_selfcheck".to_string());

    // Disabled short-circuit: prove the byte-identical no-op.
    let pre = rag::retrieve(
        env,
        &rag::RagQuery {
            query: "retrieval".to_string(),
            top_k: 0,
            max_chunk_bytes: 0,
            time_budget_ms: 0,
        },
        &rag_opts(flags),
        true,
    );
    if pre.outcome == rag::RagOutcome::Disabled {
        let metrics = render_metrics();
        println!(
            "{}",
            serde_json::json!({
                "suite":"ehdb-rag-selfcheck",
                "ehdb":"disabled",
                "metrics_empty": metrics.is_empty(),
            })
        );
        print!("{metrics}");
        return if metrics.is_empty() {
            ExitCode::SUCCESS
        } else {
            ExitCode::FAILURE
        };
    }

    let mut steps = Vec::new();
    let mut ok = true;

    let document = rag::RagDocument {
        document_id: document_id.clone(),
        source_uri: format!("artifact://{document_id}/source.md"),
        content_type: "text/markdown".to_string(),
        chunks: vec![
            rag::RagChunk {
                chunk_id: format!("{document_id}-0"),
                ordinal: 0,
                text: "retrieval retrieval retrieval alpha lineage".to_string(),
                checksum: "c0".to_string(),
            },
            rag::RagChunk {
                chunk_id: format!("{document_id}-1"),
                ordinal: 1,
                text: "retrieval retrieval beta".to_string(),
                checksum: "c1".to_string(),
            },
            rag::RagChunk {
                chunk_id: format!("{document_id}-2"),
                ordinal: 2,
                text: "retrieval gamma".to_string(),
                checksum: "c2".to_string(),
            },
        ],
    };

    let ing = rag::ingest(env, &document, &rag_opts(flags), true);
    ok &= ing.outcome == rag::RagOutcome::Ingested;
    steps.push(
        serde_json::json!({"step":"ingest","outcome": ing.outcome.as_str(),
        "chunks": ing.ingest.as_ref().map(|x| x.chunk_count)}),
    );

    // Retrieve with a small top-k to exercise the top-k truncation bound.
    let hit = rag::retrieve(
        env,
        &rag::RagQuery {
            query: "retrieval".to_string(),
            top_k: 2,
            max_chunk_bytes: 0,
            time_budget_ms: 0,
        },
        &rag_opts(flags),
        true,
    );
    let hit_ro = hit.retrieve.as_ref();
    ok &= hit.outcome == rag::RagOutcome::Hit
        && hit_ro.map(|x| x.returned).unwrap_or(0) == 2
        && hit_ro.map(|x| x.truncated_by_top_k).unwrap_or(false);
    steps.push(
        serde_json::json!({"step":"retrieve_hit","outcome": hit.outcome.as_str(),
        "returned": hit_ro.map(|x| x.returned),
        "candidate_count": hit_ro.map(|x| x.candidate_count),
        "truncated_by_top_k": hit_ro.map(|x| x.truncated_by_top_k)}),
    );

    let empty = rag::retrieve(
        env,
        &rag::RagQuery {
            query: "nonexistentterm".to_string(),
            top_k: 0,
            max_chunk_bytes: 0,
            time_budget_ms: 0,
        },
        &rag_opts(flags),
        true,
    );
    ok &= empty.outcome == rag::RagOutcome::Empty;
    steps.push(serde_json::json!({"step":"retrieve_empty","outcome": empty.outcome.as_str()}));

    // Over-ceiling top-k ⇒ Rejected (no search).
    let rejected = rag::retrieve(
        env,
        &rag::RagQuery {
            query: "retrieval".to_string(),
            top_k: 65,
            max_chunk_bytes: 0,
            time_budget_ms: 0,
        },
        &rag_opts(flags),
        true,
    );
    ok &= rejected.outcome == rag::RagOutcome::Rejected;
    steps
        .push(serde_json::json!({"step":"retrieve_rejected","outcome": rejected.outcome.as_str()}));

    let metrics = render_metrics();
    println!(
        "{}",
        serde_json::json!({
            "suite":"ehdb-rag-selfcheck",
            "ehdb":"enabled",
            "role": pre.role.map(|x| x.as_str()),
            "ok": ok,
            "steps": steps,
            "metrics_secret_free": metrics_is_secret_free(&metrics),
        })
    );
    print!("{metrics}");

    if ok && metrics_is_secret_free(&metrics) {
        ExitCode::SUCCESS
    } else {
        ExitCode::FAILURE
    }
}

// --- event-log shadow (EHDB Phase 6) ---------------------------------------

fn el_opts(flags: &Flags) -> eventlog::EventLogOptions {
    eventlog::EventLogOptions {
        tenant: flags.get("tenant"),
        namespace: flags.get("namespace"),
        transaction_id: flags.get("transaction-id"),
    }
}

fn run_mirror_eventlog(env: &ehdb::EnvMap, flags: &Flags) -> ExitCode {
    let (Some(execution_id), Some(payload)) = (flags.req("execution-id"), flags.req("payload"))
    else {
        return usage_exit();
    };
    let authoritative = flags.parse_u64("authoritative-sequence");
    let r = eventlog::mirror_event(
        env,
        &execution_id,
        authoritative,
        &payload,
        &el_opts(flags),
        true,
    );
    println!(
        "{}",
        serde_json::json!({
            "op": "mirror-eventlog",
            "mode": r.mode.as_str(),
            "outcome": r.outcome.as_str(),
            "role": r.role.map(|x| x.as_str()),
            "detail": r.detail,
            "global_sequence": r.global_sequence,
            "parity": r.parity,
        })
    );
    print_metrics_footer();
    eventlog_exit(r.outcome)
}

/// Deterministic one-process event-log shadow drive: mirror three events into a
/// fresh log with a controlled 1-based authoritative sequence.  Off / disabled
/// ⇒ byte-identical no-op proof (mirror=disabled + empty metrics), same shape as
/// `suite` / `rag-suite`.  Enabled ⇒ every mirror holds parity
/// (`global_sequence == log_record_count`, and == the authoritative sequence).
fn run_eventlog_suite(env: &ehdb::EnvMap, flags: &Flags) -> ExitCode {
    let execution_id = flags
        .get("execution-id")
        .unwrap_or_else(|| "100".to_string());

    // First mirror doubles as the disabled probe: in off/disabled mode it does
    // not append; in shadow mode it is event seq 1.
    let first = eventlog::mirror_event(
        env,
        &execution_id,
        Some(1),
        "{\"seq\":1}",
        &el_opts(flags),
        true,
    );
    if first.outcome == eventlog::EventLogOutcome::Disabled {
        let metrics = render_metrics();
        println!(
            "{}",
            serde_json::json!({
                "suite": "ehdb-eventlog-selfcheck",
                "ehdb": "disabled",
                "mode": first.mode.as_str(),
                "metrics_empty": metrics.is_empty(),
            })
        );
        print!("{metrics}");
        return if metrics.is_empty() {
            ExitCode::SUCCESS
        } else {
            ExitCode::FAILURE
        };
    }

    let mut steps = Vec::new();
    let mut ok = first.outcome == eventlog::EventLogOutcome::Mirrored;
    steps.push(
        serde_json::json!({"step":"mirror_1","outcome": first.outcome.as_str(),
        "global_sequence": first.global_sequence}),
    );

    for seq in [2u64, 3] {
        let r = eventlog::mirror_event(
            env,
            &execution_id,
            Some(seq),
            &format!("{{\"seq\":{seq}}}"),
            &el_opts(flags),
            true,
        );
        ok &= r.outcome == eventlog::EventLogOutcome::Mirrored
            && r.parity.as_ref().map(|p| p.holds()).unwrap_or(false);
        steps.push(serde_json::json!({"step": format!("mirror_{seq}"),
            "outcome": r.outcome.as_str(), "global_sequence": r.global_sequence,
            "parity_holds": r.parity.as_ref().map(|p| p.holds())}));
    }

    let metrics = render_metrics();
    println!(
        "{}",
        serde_json::json!({
            "suite": "ehdb-eventlog-selfcheck",
            "ehdb": "enabled",
            "mode": first.mode.as_str(),
            "role": first.role.map(|x| x.as_str()),
            "ok": ok,
            "steps": steps,
            "metrics_secret_free": metrics_is_secret_free(&metrics),
        })
    );
    print!("{metrics}");

    if ok && metrics_is_secret_free(&metrics) {
        ExitCode::SUCCESS
    } else {
        ExitCode::FAILURE
    }
}

/// Durable event-log backend drive (durable-backend slice 4): mirror events
/// through whichever storage backend `NOETL_EHDB_EVENTLOG_BACKEND` selects and,
/// when `durable_segment` is selected, prove the appends landed in durable
/// segments by independently reopening the shard store read-only (crash-recovery
/// replay).  Off / disabled ⇒ byte-identical no-op proof (same shape as
/// `eventlog-suite`).  With `durable_segment` + enabled + shadow ⇒ every mirror
/// holds parity AND the reopened durable store replays exactly the appended
/// count.  With the default `local_reference` backend it behaves like the
/// eventlog suite and reports `storage_backend=local_reference` (no segment
/// read-back).
fn run_durable_eventlog(env: &ehdb::EnvMap, flags: &Flags) -> ExitCode {
    let execution_id = flags
        .get("execution-id")
        .unwrap_or_else(|| "100".to_string());
    let backend = eventlog_backend::selected_backend(env);

    // First mirror doubles as the disabled probe.
    let first = eventlog::mirror_event(
        env,
        &execution_id,
        Some(1),
        "{\"seq\":1}",
        &el_opts(flags),
        true,
    );
    if first.outcome == eventlog::EventLogOutcome::Disabled {
        let metrics = render_metrics();
        println!(
            "{}",
            serde_json::json!({
                "suite": "ehdb-durable-eventlog-selfcheck",
                "ehdb": "disabled",
                "mode": first.mode.as_str(),
                "storage_backend": backend.as_str(),
                "metrics_empty": metrics.is_empty(),
            })
        );
        print!("{metrics}");
        return if metrics.is_empty() {
            ExitCode::SUCCESS
        } else {
            ExitCode::FAILURE
        };
    }

    // Mirror two more events (seq 2, 3) so the durable store holds three.
    let mut ok = first.outcome == eventlog::EventLogOutcome::Mirrored;
    let mut steps = vec![serde_json::json!({"step":"mirror_1",
        "outcome": first.outcome.as_str(), "global_sequence": first.global_sequence})];
    for seq in [2u64, 3] {
        let r = eventlog::mirror_event(
            env,
            &execution_id,
            Some(seq),
            &format!("{{\"seq\":{seq}}}"),
            &el_opts(flags),
            true,
        );
        ok &= r.outcome == eventlog::EventLogOutcome::Mirrored
            && r.parity.as_ref().map(|p| p.holds()).unwrap_or(false);
        steps.push(serde_json::json!({"step": format!("mirror_{seq}"),
            "outcome": r.outcome.as_str(), "global_sequence": r.global_sequence,
            "parity_holds": r.parity.as_ref().map(|p| p.holds())}));
    }

    // When the durable backend is selected, independently reopen the shard store
    // read-only and prove the three events replayed from durable segments alone.
    let mut replay_records: Option<usize> = None;
    let mut replay_ok = true;
    if backend.as_str() == "durable_segment" {
        match contract::contract_from_env(env) {
            Ok(c) => match eventlog_backend::durable_shard_record_count(env, &c, &execution_id) {
                Ok(count) => {
                    replay_records = Some(count);
                    replay_ok = count == 3;
                }
                Err(e) => {
                    replay_ok = false;
                    steps.push(serde_json::json!({"step":"durable_replay","error": e}));
                }
            },
            Err(e) => {
                replay_ok = false;
                steps.push(serde_json::json!({"step":"durable_replay","error": e.0}));
            }
        }
    }

    let metrics = render_metrics();
    let pass = ok && replay_ok && metrics_is_secret_free(&metrics);
    println!(
        "{}",
        serde_json::json!({
            "suite": "ehdb-durable-eventlog-selfcheck",
            "ehdb": "enabled",
            "mode": first.mode.as_str(),
            "role": first.role.map(|x| x.as_str()),
            "storage_backend": backend.as_str(),
            "ok": ok,
            "durable_replay_records": replay_records,
            "durable_replay_ok": replay_ok,
            "steps": steps,
            "metrics_secret_free": metrics_is_secret_free(&metrics),
        })
    );
    print!("{metrics}");

    if pass {
        ExitCode::SUCCESS
    } else {
        ExitCode::FAILURE
    }
}

/// Drive the tier service over TCP: grow its store, then burst it.
///
/// ⚠ Over the WIRE, deliberately. The reconnect bound lives in `serve_tier`'s
/// accept loop, so a driver that called `tier_store::append` in-process would
/// exercise the store and never the bound — it would prove nothing about the
/// thing that OOM-killed the writer.
///
/// `--records N` grows the store; `--concurrency C` opens C simultaneous
/// connections, which is the shape a KEDA scale-out (1→20) produces.
///
/// Reports what the SERVICE did, not what the driver hoped: appended vs
/// refused, wall time, and the slowest single append.
async fn run_tier_load(env: &ehdb::EnvMap, flags: &Flags) -> ExitCode {
    let records = flags.parse_usize("records").unwrap_or(1_000);
    let concurrency = flags.parse_usize("concurrency").unwrap_or(1).max(1);
    let pad = flags.parse_usize("pad").unwrap_or(512);
    let addr = flags
        .get("addr")
        .unwrap_or_else(|| "127.0.0.1:9110".to_string());
    let exec = flags
        .get("execution-id")
        .unwrap_or_else(|| "tier-load".to_string());
    let tier = flags
        .get("tier")
        .and_then(|t| ehdb::store_tier::StoreTier::parse(&t))
        .unwrap_or(ehdb::store_tier::StoreTier::EventLog);

    let cfg = match tier_load_config(env, flags, &addr) {
        Some(c) => c,
        None => {
            println!(
                "{}",
                serde_json::json!({"suite":"tier-load","ok":false,
                     "error":format!("unusable addr {addr}")})
            );
            return ExitCode::from(2);
        }
    };

    // `--read-only` performs ONE read instead of appending. That is the probe
    // for the READ path's load cost: a cold store is replayed in full on first
    // access, and that replay — not the append path — is what a memory
    // attribution has to separate.
    let read_only = flags.get("read-only").is_some();
    if read_only {
        println!("{}", tier_read_once(cfg.clone(), tier, &exec).await);
        return ExitCode::SUCCESS;
    }

    let filler = "z".repeat(pad);
    let per = records.div_ceil(concurrency);
    let started = std::time::Instant::now();
    let mut tasks = Vec::new();
    for c in 0..concurrency {
        let cfg = cfg.clone();
        let exec = exec.clone();
        let filler = filler.clone();
        tasks.push(tokio::spawn(async move {
            tier_append_burst(cfg, tier, &exec, c, per, &filler).await
        }));
    }
    let (mut ok, mut err, mut slowest, mut last_err) = (0u64, 0u64, 0u64, String::new());
    for t in tasks {
        match t.await {
            Ok((o, e, s, le)) => {
                ok += o;
                err += e;
                slowest = slowest.max(s);
                if last_err.is_empty() {
                    last_err = le;
                }
            }
            Err(e) => {
                err += per as u64;
                if last_err.is_empty() {
                    last_err = format!("driver task panicked: {e}");
                }
            }
        }
    }
    let secs = started.elapsed().as_secs_f64();
    println!(
        "{}",
        serde_json::json!({
            "suite": "tier-load",
            "addr": addr,
            "requested": records,
            "concurrency": concurrency,
            "appended": ok,
            "refused": err,
            "seconds": (secs * 100.0).round() / 100.0,
            "appends_per_sec": ((ok as f64 / secs.max(0.001)) * 10.0).round() / 10.0,
            "slowest_append_ms": slowest,
            "first_error": last_err,
        })
    );
    if ok == 0 {
        ExitCode::from(5)
    } else {
        ExitCode::SUCCESS
    }
}

/// Did the tier service SERVE this request, or answer it with a refusal?
///
/// ⚠ noetl/ai-meta#353. A reply frame is not a success. The service answers a
/// shed with `TIER_BUSY_REPLY` (`err tier service busy: …`) and its typed
/// refusals with `invalid …` / `error …` / `unavailable …` — all delivered as
/// `Ok` by the client, because the transport worked. This tool read every one of
/// them as `ok:true`, so a load sweep reported a shed tier as serving at every
/// load level. Everything the service serves is a JSON object; anything else is
/// the service saying no, and its text is the error.
fn served(reply: Result<String, String>) -> Result<String, String> {
    let body = reply?;
    let served = body.trim_start().starts_with('{')
        && serde_json::from_str::<serde_json::Value>(&body).is_ok_and(|v| v.is_object());
    if served {
        Ok(body)
    } else {
        let t = body.trim();
        Err(t.chars().take(300).collect())
    }
}

/// One connection's share of a `tier-load` burst: `(appended, refused,
/// slowest_ms, first_error)`. A refusal the service answered counts as refused,
/// not appended — see [`served`].
async fn tier_append_burst(
    cfg: ehdb::tier_client::TierClientConfig,
    tier: ehdb::store_tier::StoreTier,
    exec: &str,
    c: usize,
    per: usize,
    filler: &str,
) -> (u64, u64, u64, String) {
    let client = ehdb::tier_client::TierClient::new(cfg);
    let (mut ok, mut err, mut slowest_ms) = (0u64, 0u64, 0u64);
    let mut last_err = String::new();
    for i in 0..per {
        let t = std::time::Instant::now();
        let r = client
            .append_tier(
                tier,
                exec,
                &format!("{{\"c\":{c},\"i\":{i},\"pad\":\"{filler}\"}}"),
            )
            .await;
        let ms = t.elapsed().as_millis() as u64;
        if ms > slowest_ms {
            slowest_ms = ms;
        }
        match served(r) {
            Ok(_) => ok += 1,
            Err(e) => {
                err += 1;
                if last_err.is_empty() {
                    last_err = e;
                }
            }
        }
    }
    (ok, err, slowest_ms, last_err)
}

/// One `--read-only` probe, as the JSON line `tier-load` prints.
async fn tier_read_once(
    cfg: ehdb::tier_client::TierClientConfig,
    tier: ehdb::store_tier::StoreTier,
    exec: &str,
) -> serde_json::Value {
    let client = ehdb::tier_client::TierClient::new(cfg);
    let t = std::time::Instant::now();
    let raw = client.read_execution_tier(tier, exec).await;
    let bytes = raw.as_ref().map(|b| b.len()).unwrap_or(0);
    let r = served(raw);
    serde_json::json!({
        "suite":"tier-load","mode":"read","tier":tier.as_str(),
        "seconds": (t.elapsed().as_secs_f64()*100.0).round()/100.0,
        "ok": r.is_ok(),
        "bytes": bytes,
        "error": r.err().unwrap_or_default(),
    })
}

/// The client config `tier-load` drives with: `addr` plus the resolved timeouts.
fn tier_load_config(
    env: &ehdb::EnvMap,
    flags: &Flags,
    addr: &str,
) -> Option<ehdb::tier_client::TierClientConfig> {
    let (timeout, append_timeout) = tier_load_timeouts(env, flags);
    ehdb::tier_client::TierClientConfig::build(
        Some(addr),
        timeout.as_deref(),
        append_timeout.as_deref(),
    )
}

/// `tier-load`'s client timeouts: `--timeout-ms` / `--append-timeout-ms`, else
/// the same env vars the worker reads, else the client defaults.
///
/// ⚠ noetl/ai-meta#353. Both were passed as `None`, so the driver used the
/// hardcoded 2 s whatever it was told — and a saturation harness could not hold a
/// reader open past 2 s, so it counted zero readers while the server was still
/// replaying.
fn tier_load_timeouts(env: &ehdb::EnvMap, flags: &Flags) -> (Option<String>, Option<String>) {
    use ehdb::tier_client::{TIER_SERVICE_APPEND_TIMEOUT_MS_ENV, TIER_SERVICE_TIMEOUT_MS_ENV};
    (
        flags
            .get("timeout-ms")
            .or_else(|| env.get(TIER_SERVICE_TIMEOUT_MS_ENV).cloned()),
        flags
            .get("append-timeout-ms")
            .or_else(|| env.get(TIER_SERVICE_APPEND_TIMEOUT_MS_ENV).cloned()),
    )
}

/// Drive one **segment-GC pass** over the live durable store's owned shards and
/// report the per-shard reclamation — the in-cluster GC exercise for
/// [noetl/ehdb#254]. Requires `NOETL_EHDB_EVENTLOG_BACKEND=durable_segment`;
/// forces an enabled reclaim policy (`--min-retained`, default 2) so a manual
/// drive can prove reclamation on demand regardless of the periodic
/// `NOETL_EHDB_EVENTLOG_GC_INTERVAL_SECS` knob. Reclamation only fires for
/// segments a durable consumer has acked past (the interest watermark), so a
/// real drive + a projector that acks must precede this for it to reclaim.
/// Exit 0 when no shard errored.
fn run_durable_eventlog_gc(env: &ehdb::EnvMap, flags: &Flags) -> ExitCode {
    use ehdb_reference::SegmentGcPolicy;

    // `--drive`: a self-contained shared-tier GC cycle on the REAL durable volume
    // (a `gc-soak/` subdir under the configured durable dir, on the PVC), proving
    // the deployed binary reclaims local + shared on real storage — append +
    // rotate + consumer-ack + reclaim + cold-load/hydrate coherence — without a
    // wired durable consumer on the live shadow store. This is the in-cluster GC
    // exercise for the shadow topology, where nothing else acks the event log.
    if flags.get("drive").is_some() {
        return run_durable_eventlog_gc_drive(env, flags);
    }

    let backend = eventlog_backend::selected_backend(env);
    if backend.as_str() != "durable_segment" {
        println!(
            "{}",
            serde_json::json!({
                "suite": "ehdb-durable-eventlog-gc-selfcheck",
                "storage_backend": backend.as_str(),
                "ran": false,
                "note": "segment GC applies only to the durable_segment backend",
            })
        );
        return ExitCode::SUCCESS;
    }
    let min_retained = flags
        .get("min-retained")
        .and_then(|s| s.trim().parse::<usize>().ok())
        .unwrap_or(2);
    let policy = SegmentGcPolicy::enabled(min_retained);
    let contract = match contract::contract_from_env(env) {
        Ok(c) => c,
        Err(e) => {
            println!(
                "{}",
                serde_json::json!({
                    "suite": "ehdb-durable-eventlog-gc-selfcheck",
                    "ran": false,
                    "error": e.0,
                })
            );
            return ExitCode::from(4);
        }
    };

    let results = eventlog_backend::reclaim_owned_shards(env, &contract, &policy);
    let mut shards = Vec::new();
    let mut errored = false;
    let mut total_segments = 0usize;
    let mut total_objects = 0usize;
    for r in &results {
        match r {
            Ok(o) => {
                total_segments += o.local_segments_reclaimed;
                total_objects += o.shared_objects_deleted;
                shards.push(serde_json::json!({
                    "shard": o.shard,
                    "reclaim_watermark_seq": o.reclaim_watermark_seq,
                    "reclaimed_through_segment": o.reclaimed_through_segment,
                    "local_segments_reclaimed": o.local_segments_reclaimed,
                    "shared_objects_deleted": o.shared_objects_deleted,
                    "note": o.note,
                }));
            }
            Err(e) => {
                errored = true;
                shards.push(serde_json::json!({"error": e}));
            }
        }
    }
    let metrics = render_metrics();
    println!(
        "{}",
        serde_json::json!({
            "suite": "ehdb-durable-eventlog-gc-selfcheck",
            "storage_backend": backend.as_str(),
            "ran": true,
            "min_retained_segments": min_retained,
            "owned_shards": results.len(),
            "total_local_segments_reclaimed": total_segments,
            "total_shared_objects_deleted": total_objects,
            "shards": shards,
            "metrics_secret_free": metrics_is_secret_free(&metrics),
        })
    );
    print!("{metrics}");
    if errored {
        ExitCode::FAILURE
    } else {
        ExitCode::SUCCESS
    }
}

/// `durable-eventlog-gc --drive`: a self-contained shared-tier GC cycle on the
/// real durable volume (a `gc-soak/` subdir under the configured durable dir),
/// proving the deployed binary reclaims local + shared on real storage with
/// cold-load / hydrate coherence. Exit 0 only when the cycle holds.
fn run_durable_eventlog_gc_drive(env: &ehdb::EnvMap, flags: &Flags) -> ExitCode {
    use ehdb_reference::exercise_shared_tier_gc;

    let shard_count = flags
        .get("shard-count")
        .and_then(|s| s.trim().parse::<u32>().ok())
        .unwrap_or(2)
        .max(2);
    // Root the drive on the real durable volume (the PVC) so this exercises real
    // storage, not a pod-ephemeral tmpfs. Falls back to a temp dir if unset.
    let base = env
        .get(eventlog_backend::DURABLE_DIR_ENV)
        .filter(|s| !s.trim().is_empty())
        .cloned()
        .unwrap_or_else(|| "/tmp/ehdb-durable".to_string());
    let root = std::path::PathBuf::from(base).join("gc-soak");
    // Fresh each run so repeated soaks start clean.
    let _ = std::fs::remove_dir_all(&root);

    match exercise_shared_tier_gc(&root, shard_count) {
        Ok(report) => {
            let holds = report.holds();
            let metrics = render_metrics();
            println!(
                "{}",
                serde_json::json!({
                    "suite": "ehdb-durable-eventlog-gc-drive",
                    "root": root.display().to_string(),
                    "shard_count": report.shard_count,
                    "gc_holds": holds,
                    "report": report,
                    "metrics_secret_free": metrics_is_secret_free(&metrics),
                })
            );
            print!("{metrics}");
            if holds {
                ExitCode::SUCCESS
            } else {
                ExitCode::FAILURE
            }
        }
        Err(e) => {
            println!(
                "{}",
                serde_json::json!({
                    "suite": "ehdb-durable-eventlog-gc-drive",
                    "root": root.display().to_string(),
                    "error": e.to_string(),
                })
            );
            ExitCode::from(5)
        }
    }
}

fn eventlog_exit(outcome: eventlog::EventLogOutcome) -> ExitCode {
    use eventlog::EventLogOutcome as O;
    match outcome {
        O::GuardRefused | O::Invalid | O::PrimaryUnavailable => ExitCode::from(4),
        O::Rejected => ExitCode::from(3),
        O::Unavailable | O::ParityMismatch | O::PrimaryDivergence => ExitCode::from(5),
        _ => ExitCode::SUCCESS,
    }
}

/// Phase 9 tier-1 primary cutover: serve the platform event log authoritatively
/// from EHDB and prove it in one process.  Off / disabled ⇒ byte-identical no-op
/// (served=false + empty metrics).  Enabled + `NOETL_EHDB_EVENTLOG=primary` ⇒ the
/// full authoritative cycle (append → scan → read → tail → ack → replay) is
/// served-by-EHDB with dual-run parity, AND flipping back to `shadow` restores
/// the incumbent path over the same log with zero data loss (reversibility).
/// Exit 0 only when served-by-EHDB AND reversible AND metrics stay secret-free.
fn run_eventlog_primary_serve(env: &ehdb::EnvMap, flags: &Flags) -> ExitCode {
    let r = eventlog::serve_primary_cycle(env, &el_opts(flags), true);

    // Off / disabled probe: byte-identical no-op, same shape as `eventlog-suite`.
    if r.outcome == eventlog::EventLogOutcome::Disabled {
        let metrics = render_metrics();
        println!(
            "{}",
            serde_json::json!({
                "suite": "ehdb-eventlog-primary-serve",
                "ehdb": "disabled",
                "mode": r.mode.as_str(),
                "metrics_empty": metrics.is_empty(),
            })
        );
        print!("{metrics}");
        return if metrics.is_empty() {
            ExitCode::SUCCESS
        } else {
            ExitCode::FAILURE
        };
    }

    let metrics = render_metrics();
    let secret_free = metrics_is_secret_free(&metrics);
    println!(
        "{}",
        serde_json::json!({
            "suite": "ehdb-eventlog-primary-serve",
            "ehdb": "enabled",
            "op": "eventlog-primary-serve",
            "mode": r.mode.as_str(),
            "outcome": r.outcome.as_str(),
            "role": r.role.map(|x| x.as_str()),
            "served_by_ehdb": r.served_by_ehdb,
            "reversible": r.reversible,
            "records_after_revert": r.records_after_revert,
            "duration_seconds": round6(r.duration_seconds),
            "detail": r.detail,
            "report": r.report,
            "metrics_secret_free": secret_free,
        })
    );
    print!("{metrics}");

    if r.outcome == eventlog::EventLogOutcome::ServedPrimary
        && r.served_by_ehdb
        && r.reversible
        && secret_free
    {
        ExitCode::SUCCESS
    } else {
        eventlog_exit(r.outcome)
    }
}

// --- projection read-model shadow (EHDB Phase 7) ---------------------------

fn pr_opts(flags: &Flags) -> projection::ProjectionOptions {
    projection::ProjectionOptions {
        tenant: flags.get("tenant"),
        namespace: flags.get("namespace"),
        consumer: flags.get("consumer"),
        transaction_id: flags.get("transaction-id"),
    }
}

/// Build a deterministic `count`-event drive for one execution: event 1 starts
/// (running), the middle events are `command.completed`, the last is
/// `playbook.completed` (terminal).  Returns the events plus the authoritative
/// materializer fold the shadow must match: one completed/terminal execution
/// with `event_count == count` and offset `count`.
fn projection_drive(
    execution_id: &str,
    count: u64,
) -> (
    Vec<ehdb_reference::ProjectionEventInput>,
    Vec<ehdb_reference::AuthoritativeExecutionState>,
    u64,
) {
    let count = count.max(1);
    let events = (1..=count)
        .map(|seq| {
            let (event_type, node, status) = if seq == count {
                ("playbook.completed", "finish", "completed")
            } else if seq == 1 {
                ("playbook_started", "start", "running")
            } else {
                ("command.completed", "load", "completed")
            };
            ehdb_reference::ProjectionEventInput {
                global_sequence: seq,
                event_id: 10 + seq as i64,
                execution_id: execution_id.to_string(),
                event_type: event_type.to_string(),
                node_name: Some(node.to_string()),
                status: Some(status.to_string()),
                prev_event_id: None,
            }
        })
        .collect();
    let authoritative = vec![ehdb_reference::AuthoritativeExecutionState {
        execution_id: execution_id.to_string(),
        status: "completed".to_string(),
        event_count: count as usize,
        terminal: true,
    }];
    (events, authoritative, count)
}

fn run_mirror_projection(env: &ehdb::EnvMap, flags: &Flags) -> ExitCode {
    let Some(execution_id) = flags.req("execution-id") else {
        return usage_exit();
    };
    let count = flags.parse_u64("events").unwrap_or(3);
    let (events, authoritative, offset) = projection_drive(&execution_id, count);
    let r = projection::shadow_project(
        env,
        &events,
        &authoritative,
        Some(offset),
        &pr_opts(flags),
        true,
    );
    println!(
        "{}",
        serde_json::json!({
            "op": "mirror-projection",
            "mode": r.mode.as_str(),
            "outcome": r.outcome.as_str(),
            "role": r.role.map(|x| x.as_str()),
            "detail": r.detail,
            "applied": r.applied,
            "checkpoint": r.checkpoint,
            "parity": r.parity,
        })
    );
    print_metrics_footer();
    projection_exit(r.outcome)
}

/// Deterministic one-process projection shadow drive: materialize a three-event
/// drive into a fresh projection store and compare against the authoritative
/// fold.  Off / disabled ⇒ byte-identical no-op proof (materialize=disabled +
/// empty metrics), same shape as `eventlog-suite`.  Enabled ⇒ the read-models
/// hold parity against the authoritative materializer and the checkpoint catches
/// up (lag 0); a second apply is an idempotent replay (applied 0, parity holds).
fn run_projection_suite(env: &ehdb::EnvMap, flags: &Flags) -> ExitCode {
    let execution_id = flags
        .get("execution-id")
        .unwrap_or_else(|| "100".to_string());
    let (events, authoritative, offset) = projection_drive(&execution_id, 3);

    // First apply doubles as the disabled probe: in off/disabled mode it does not
    // materialize; in shadow mode it materializes the whole drive.
    let first = projection::shadow_project(
        env,
        &events,
        &authoritative,
        Some(offset),
        &pr_opts(flags),
        true,
    );
    if first.outcome == projection::ProjectionOutcome::Disabled {
        let metrics = render_metrics();
        println!(
            "{}",
            serde_json::json!({
                "suite": "ehdb-projection-selfcheck",
                "ehdb": "disabled",
                "mode": first.mode.as_str(),
                "metrics_empty": metrics.is_empty(),
            })
        );
        print!("{metrics}");
        return if metrics.is_empty() {
            ExitCode::SUCCESS
        } else {
            ExitCode::FAILURE
        };
    }

    let first_ok = first.outcome == projection::ProjectionOutcome::Materialized
        && first.parity.as_ref().map(|p| p.holds()).unwrap_or(false)
        && first.applied == Some(3);

    // Second apply of the same drive → idempotent replay: nothing new applied,
    // parity still holds.
    let second = projection::shadow_project(
        env,
        &events,
        &authoritative,
        Some(offset),
        &pr_opts(flags),
        true,
    );
    let second_ok = second.outcome == projection::ProjectionOutcome::Materialized
        && second.applied == Some(0)
        && second.parity.as_ref().map(|p| p.holds()).unwrap_or(false);

    let ok = first_ok && second_ok;
    let metrics = render_metrics();
    println!(
        "{}",
        serde_json::json!({
            "suite": "ehdb-projection-selfcheck",
            "ehdb": "enabled",
            "mode": first.mode.as_str(),
            "role": first.role.map(|x| x.as_str()),
            "ok": ok,
            "steps": [
                {"step": "apply_1", "outcome": first.outcome.as_str(),
                 "applied": first.applied, "checkpoint": first.checkpoint,
                 "parity_holds": first.parity.as_ref().map(|p| p.holds())},
                {"step": "apply_2_replay", "outcome": second.outcome.as_str(),
                 "applied": second.applied, "checkpoint": second.checkpoint,
                 "parity_holds": second.parity.as_ref().map(|p| p.holds())},
            ],
            "metrics_secret_free": metrics_is_secret_free(&metrics),
        })
    );
    print!("{metrics}");

    if ok && metrics_is_secret_free(&metrics) {
        ExitCode::SUCCESS
    } else {
        ExitCode::FAILURE
    }
}

fn projection_exit(outcome: projection::ProjectionOutcome) -> ExitCode {
    use projection::ProjectionOutcome as O;
    match outcome {
        O::GuardRefused | O::Invalid | O::PrimaryUnavailable => ExitCode::from(4),
        O::Rejected => ExitCode::from(3),
        O::Unavailable | O::ParityMismatch | O::PrimaryDivergence => ExitCode::from(5),
        _ => ExitCode::SUCCESS,
    }
}

/// Phase 9 tier-2 primary cutover: serve the projection read-models
/// authoritatively from EHDB and prove it in one process.  Off / disabled ⇒
/// byte-identical no-op (served=false + empty metrics).  Enabled +
/// `NOETL_EHDB_PROJECTION=primary` ⇒ the full authoritative cycle (apply → list →
/// per-execution read → event lookup → checkpoint → idempotent re-apply → replay)
/// is served-by-EHDB with dual-run parity, AND flipping back to `shadow` restores
/// the incumbent materializer read path over the same store with zero data loss
/// (reversibility).  Exit 0 only when served-by-EHDB AND reversible AND metrics
/// stay secret-free.
fn run_projection_primary_serve(env: &ehdb::EnvMap, flags: &Flags) -> ExitCode {
    let r = projection::serve_primary_cycle(env, &pr_opts(flags), true);

    // Off / disabled probe: byte-identical no-op, same shape as `projection-suite`.
    if r.outcome == projection::ProjectionOutcome::Disabled {
        let metrics = render_metrics();
        println!(
            "{}",
            serde_json::json!({
                "suite": "ehdb-projection-primary-serve",
                "ehdb": "disabled",
                "mode": r.mode.as_str(),
                "metrics_empty": metrics.is_empty(),
            })
        );
        print!("{metrics}");
        return if metrics.is_empty() {
            ExitCode::SUCCESS
        } else {
            ExitCode::FAILURE
        };
    }

    let metrics = render_metrics();
    let secret_free = metrics_is_secret_free(&metrics);
    println!(
        "{}",
        serde_json::json!({
            "suite": "ehdb-projection-primary-serve",
            "ehdb": "enabled",
            "op": "projection-primary-serve",
            "mode": r.mode.as_str(),
            "outcome": r.outcome.as_str(),
            "role": r.role.map(|x| x.as_str()),
            "served_by_ehdb": r.served_by_ehdb,
            "reversible": r.reversible,
            "rows_after_revert": r.rows_after_revert,
            "duration_seconds": round6(r.duration_seconds),
            "detail": r.detail,
            "report": r.report,
            "metrics_secret_free": secret_free,
        })
    );
    print!("{metrics}");

    if r.outcome == projection::ProjectionOutcome::ServedPrimary
        && r.served_by_ehdb
        && r.reversible
        && secret_free
    {
        ExitCode::SUCCESS
    } else {
        projection_exit(r.outcome)
    }
}

// --- KV / platform-state shadow (EHDB Phase 8) -----------------------------

fn kv_opts(flags: &Flags) -> kv::KvOptions {
    kv::KvOptions {
        tenant: flags.get("tenant"),
        namespace: flags.get("namespace"),
        transaction_id: flags.get("transaction-id"),
    }
}

fn run_mirror_kv(env: &ehdb::EnvMap, flags: &Flags) -> ExitCode {
    let (Some(bucket), Some(key), Some(value)) =
        (flags.req("bucket"), flags.req("key"), flags.req("value"))
    else {
        return usage_exit();
    };
    let expires_at_ms = flags.parse_u64("expires-at-ms");
    let r = kv::mirror_put(
        env,
        &bucket,
        &key,
        &value,
        expires_at_ms,
        &kv_opts(flags),
        true,
    );
    println!(
        "{}",
        serde_json::json!({
            "op": "mirror-kv",
            "mode": r.mode.as_str(),
            "outcome": r.outcome.as_str(),
            "role": r.role.map(|x| x.as_str()),
            "detail": r.detail,
            "version": r.version,
            "parity": r.parity,
        })
    );
    print_metrics_footer();
    kv_exit(r.outcome)
}

/// Deterministic one-process KV shadow drive: put / get-parity / CAS-conflict /
/// CAS-swap / delete / TTL-expiry / scan against a fresh log.  Off / disabled ⇒
/// byte-identical no-op proof (disabled + empty metrics), same shape as
/// `eventlog-suite` / `projection-suite`.  Enabled ⇒ every engine capability
/// holds.
fn run_kv_suite(env: &ehdb::EnvMap, flags: &Flags) -> ExitCode {
    let report = kv::shadow_suite(env, &kv_opts(flags), true);
    if report.disabled {
        let metrics = render_metrics();
        println!(
            "{}",
            serde_json::json!({
                "suite": "ehdb-kv-selfcheck",
                "ehdb": "disabled",
                "mode": report.mode.as_str(),
                "metrics_empty": metrics.is_empty(),
            })
        );
        print!("{metrics}");
        return if metrics.is_empty() {
            ExitCode::SUCCESS
        } else {
            ExitCode::FAILURE
        };
    }

    let metrics = render_metrics();
    println!(
        "{}",
        serde_json::json!({
            "suite": "ehdb-kv-selfcheck",
            "ehdb": "enabled",
            "mode": report.mode.as_str(),
            "role": report.role.map(|x| x.as_str()),
            "ok": report.ok,
            "guard_refused": report.guard_refused,
            "primary_unavailable": report.primary_unavailable,
            "steps": report.steps.iter().map(|s| serde_json::json!({
                "step": s.step, "outcome": s.outcome, "detail": s.detail,
            })).collect::<Vec<_>>(),
            "metrics_secret_free": metrics_is_secret_free(&metrics),
        })
    );
    print!("{metrics}");

    if report.guard_refused || report.primary_unavailable {
        return ExitCode::from(4);
    }
    if report.ok && metrics_is_secret_free(&metrics) {
        ExitCode::SUCCESS
    } else {
        ExitCode::FAILURE
    }
}

fn kv_exit(outcome: kv::KvOutcome) -> ExitCode {
    use kv::KvOutcome as O;
    match outcome {
        O::GuardRefused | O::Invalid | O::PrimaryUnavailable => ExitCode::from(4),
        O::Rejected => ExitCode::from(3),
        O::Unavailable | O::ParityMismatch | O::PrimaryDivergence => ExitCode::from(5),
        _ => ExitCode::SUCCESS,
    }
}

/// Phase 9 tier-3 primary cutover: serve the platform KV tier authoritatively
/// from EHDB and prove it in one process.  Off / disabled ⇒ byte-identical no-op
/// (served=false + empty metrics).  Enabled + `NOETL_EHDB_KV=primary` ⇒ the full
/// authoritative cycle (put → get → scan → CAS → delete → TTL → replay) is
/// served-by-EHDB with dual-run parity, AND flipping back to `shadow` restores the
/// incumbent NATS-KV path over the same store with zero data loss (reversibility).
/// Exit 0 only when served-by-EHDB AND reversible AND metrics stay secret-free.
fn run_kv_primary_serve(env: &ehdb::EnvMap, flags: &Flags) -> ExitCode {
    let r = kv::serve_primary_cycle(env, &kv_opts(flags), true);

    // Off / disabled probe: byte-identical no-op, same shape as `kv-suite`.
    if r.outcome == kv::KvOutcome::Disabled {
        let metrics = render_metrics();
        println!(
            "{}",
            serde_json::json!({
                "suite": "ehdb-kv-primary-serve",
                "ehdb": "disabled",
                "mode": r.mode.as_str(),
                "metrics_empty": metrics.is_empty(),
            })
        );
        print!("{metrics}");
        return if metrics.is_empty() {
            ExitCode::SUCCESS
        } else {
            ExitCode::FAILURE
        };
    }

    let metrics = render_metrics();
    let secret_free = metrics_is_secret_free(&metrics);
    println!(
        "{}",
        serde_json::json!({
            "suite": "ehdb-kv-primary-serve",
            "ehdb": "enabled",
            "op": "kv-primary-serve",
            "mode": r.mode.as_str(),
            "outcome": r.outcome.as_str(),
            "role": r.role.map(|x| x.as_str()),
            "served_by_ehdb": r.served_by_ehdb,
            "reversible": r.reversible,
            "keys_after_revert": r.keys_after_revert,
            "duration_seconds": round6(r.duration_seconds),
            "detail": r.detail,
            "report": r.report,
            "metrics_secret_free": secret_free,
        })
    );
    print!("{metrics}");

    if r.outcome == kv::KvOutcome::ServedPrimary && r.served_by_ehdb && r.reversible && secret_free
    {
        ExitCode::SUCCESS
    } else {
        kv_exit(r.outcome)
    }
}

// --- object / blob shadow (EHDB Phase 8) -----------------------------------

fn object_opts(flags: &Flags) -> object::ObjectOptions {
    object::ObjectOptions {
        tenant: flags.get("tenant"),
        namespace: flags.get("namespace"),
        transaction_id: flags.get("transaction-id"),
    }
}

fn run_mirror_object(env: &ehdb::EnvMap, flags: &Flags) -> ExitCode {
    let (Some(key), Some(value)) = (flags.req("key"), flags.req("value")) else {
        return usage_exit();
    };
    let r = object::mirror_put(env, &key, value.as_bytes(), &object_opts(flags), true);
    println!(
        "{}",
        serde_json::json!({
            "op": "mirror-object",
            "mode": r.mode.as_str(),
            "outcome": r.outcome.as_str(),
            "role": r.role.map(|x| x.as_str()),
            "detail": r.detail,
            "version": r.version,
            "digest": r.digest,
            "content_deduplicated": r.content_deduplicated,
            "parity": r.parity,
        })
    );
    print_metrics_footer();
    object_exit(r.outcome)
}

/// Deterministic one-process object shadow drive: put / get-parity / content-dedup
/// / list / locate / delete against a fresh registry log + blob store.  Off /
/// disabled ⇒ byte-identical no-op proof (disabled + empty metrics), same shape as
/// `kv-suite`.  Enabled ⇒ every engine capability holds.
fn run_object_suite(env: &ehdb::EnvMap, flags: &Flags) -> ExitCode {
    let report = object::shadow_suite(env, &object_opts(flags), true);
    if report.disabled {
        let metrics = render_metrics();
        println!(
            "{}",
            serde_json::json!({
                "suite": "ehdb-object-selfcheck",
                "ehdb": "disabled",
                "mode": report.mode.as_str(),
                "metrics_empty": metrics.is_empty(),
            })
        );
        print!("{metrics}");
        return if metrics.is_empty() {
            ExitCode::SUCCESS
        } else {
            ExitCode::FAILURE
        };
    }

    let metrics = render_metrics();
    println!(
        "{}",
        serde_json::json!({
            "suite": "ehdb-object-selfcheck",
            "ehdb": "enabled",
            "mode": report.mode.as_str(),
            "role": report.role.map(|x| x.as_str()),
            "ok": report.ok,
            "guard_refused": report.guard_refused,
            "primary_unavailable": report.primary_unavailable,
            "steps": report.steps.iter().map(|s| serde_json::json!({
                "step": s.step, "outcome": s.outcome, "detail": s.detail,
            })).collect::<Vec<_>>(),
            "metrics_secret_free": metrics_is_secret_free(&metrics),
        })
    );
    print!("{metrics}");

    if report.guard_refused || report.primary_unavailable {
        return ExitCode::from(4);
    }
    if report.ok && metrics_is_secret_free(&metrics) {
        ExitCode::SUCCESS
    } else {
        ExitCode::FAILURE
    }
}

fn object_exit(outcome: object::ObjectOutcome) -> ExitCode {
    use object::ObjectOutcome as O;
    match outcome {
        O::GuardRefused | O::Invalid | O::PrimaryUnavailable => ExitCode::from(4),
        O::Rejected => ExitCode::from(3),
        O::Unavailable | O::ParityMismatch | O::PrimaryDivergence => ExitCode::from(5),
        _ => ExitCode::SUCCESS,
    }
}

/// Phase 9 tier-4 primary cutover: serve the platform object/blob tier
/// authoritatively from EHDB and prove it in one process.  Off / disabled ⇒
/// byte-identical no-op (served=false + empty metrics).  Enabled +
/// `NOETL_EHDB_OBJECT=primary` ⇒ the full authoritative cycle (put → get → list →
/// locate → delete → replay) is served-by-EHDB with dual-run digest-parity, AND
/// flipping back to `shadow` restores the incumbent external-store path over the
/// same store with zero data loss (reversibility).  Exit 0 only when
/// served-by-EHDB AND reversible AND metrics stay secret-free.
fn run_object_primary_serve(env: &ehdb::EnvMap, flags: &Flags) -> ExitCode {
    let r = object::serve_primary_cycle(env, &object_opts(flags), true);

    // Off / disabled probe: byte-identical no-op, same shape as `object-suite`.
    if r.outcome == object::ObjectOutcome::Disabled {
        let metrics = render_metrics();
        println!(
            "{}",
            serde_json::json!({
                "suite": "ehdb-object-primary-serve",
                "ehdb": "disabled",
                "mode": r.mode.as_str(),
                "metrics_empty": metrics.is_empty(),
            })
        );
        print!("{metrics}");
        return if metrics.is_empty() {
            ExitCode::SUCCESS
        } else {
            ExitCode::FAILURE
        };
    }

    let metrics = render_metrics();
    let secret_free = metrics_is_secret_free(&metrics);
    println!(
        "{}",
        serde_json::json!({
            "suite": "ehdb-object-primary-serve",
            "ehdb": "enabled",
            "op": "object-primary-serve",
            "mode": r.mode.as_str(),
            "outcome": r.outcome.as_str(),
            "role": r.role.map(|x| x.as_str()),
            "served_by_ehdb": r.served_by_ehdb,
            "reversible": r.reversible,
            "keys_after_revert": r.keys_after_revert,
            "duration_seconds": round6(r.duration_seconds),
            "detail": r.detail,
            "report": r.report,
            "metrics_secret_free": secret_free,
        })
    );
    print!("{metrics}");

    if r.outcome == object::ObjectOutcome::ServedPrimary
        && r.served_by_ehdb
        && r.reversible
        && secret_free
    {
        ExitCode::SUCCESS
    } else {
        object_exit(r.outcome)
    }
}

// --- vector shadow (EHDB Phase 8, slice 3) ---------------------------------

fn vector_opts(flags: &Flags) -> vector::VectorOptions {
    vector::VectorOptions {
        tenant: flags.get("tenant"),
        namespace: flags.get("namespace"),
        transaction_id: flags.get("transaction-id"),
    }
}

/// Parse a `--vector` flag of comma-separated floats (e.g. `1.0,0.0,0.5`).
fn parse_vector(flags: &Flags) -> Option<Vec<f32>> {
    let raw = flags.get("vector")?;
    raw.split(',')
        .map(|t| t.trim().parse::<f32>().ok())
        .collect()
}

fn run_mirror_vector(env: &ehdb::EnvMap, flags: &Flags) -> ExitCode {
    let (Some(collection), Some(point), Some(model), Some(vec)) = (
        flags.req("collection"),
        flags.req("point-id"),
        flags.req("model-id"),
        parse_vector(flags),
    ) else {
        return usage_exit();
    };
    let r = vector::mirror_upsert(
        env,
        &collection,
        &point,
        &model,
        &vec,
        flags.get("payload").as_deref(),
        &vector_opts(flags),
        true,
    );
    println!(
        "{}",
        serde_json::json!({
            "op": "mirror-vector",
            "mode": r.mode.as_str(),
            "outcome": r.outcome.as_str(),
            "role": r.role.map(|x| x.as_str()),
            "detail": r.detail,
            "version": r.version,
            "candidate_count": r.candidate_count,
            "returned": r.returned,
            "parity": r.parity,
        })
    );
    print_metrics_footer();
    vector_exit(r.outcome)
}

/// Deterministic one-process vector shadow drive: upsert / query-parity /
/// top-k-truncate / delete against a fresh index log.  Off / disabled ⇒
/// byte-identical no-op proof (disabled + empty metrics), same shape as
/// `object-suite`.  Enabled ⇒ every engine capability holds.
fn run_vector_suite(env: &ehdb::EnvMap, flags: &Flags) -> ExitCode {
    let report = vector::shadow_suite(env, &vector_opts(flags), true);
    if report.disabled {
        let metrics = render_metrics();
        println!(
            "{}",
            serde_json::json!({
                "suite": "ehdb-vector-selfcheck",
                "ehdb": "disabled",
                "mode": report.mode.as_str(),
                "metrics_empty": metrics.is_empty(),
            })
        );
        print!("{metrics}");
        return if metrics.is_empty() {
            ExitCode::SUCCESS
        } else {
            ExitCode::FAILURE
        };
    }

    let metrics = render_metrics();
    println!(
        "{}",
        serde_json::json!({
            "suite": "ehdb-vector-selfcheck",
            "ehdb": "enabled",
            "mode": report.mode.as_str(),
            "role": report.role.map(|x| x.as_str()),
            "ok": report.ok,
            "guard_refused": report.guard_refused,
            "primary_unavailable": report.primary_unavailable,
            "steps": report.steps.iter().map(|s| serde_json::json!({
                "step": s.step, "outcome": s.outcome, "detail": s.detail,
            })).collect::<Vec<_>>(),
            "metrics_secret_free": metrics_is_secret_free(&metrics),
        })
    );
    print!("{metrics}");

    if report.guard_refused || report.primary_unavailable {
        return ExitCode::from(4);
    }
    if report.ok && metrics_is_secret_free(&metrics) {
        ExitCode::SUCCESS
    } else {
        ExitCode::FAILURE
    }
}

fn vector_exit(outcome: vector::VectorOutcome) -> ExitCode {
    use vector::VectorOutcome as O;
    match outcome {
        O::GuardRefused | O::Invalid | O::PrimaryUnavailable => ExitCode::from(4),
        O::Rejected => ExitCode::from(3),
        O::Unavailable | O::ParityMismatch | O::PrimaryDivergence => ExitCode::from(5),
        _ => ExitCode::SUCCESS,
    }
}

/// Phase 9 tier-5 primary cutover (the final tier): serve the platform vector tier
/// authoritatively from EHDB and prove it in one process.  Off / disabled ⇒
/// byte-identical no-op (served=false + empty metrics).  Enabled +
/// `NOETL_EHDB_VECTOR=primary` ⇒ the full authoritative cycle (upsert → query-topk
/// → delete → replay) is served-by-EHDB with dual-run parity, AND flipping back to
/// `shadow` restores the incumbent Qdrant path over the same index with zero data
/// loss (reversibility).  Exit 0 only when served-by-EHDB AND reversible AND metrics
/// stay secret-free.
fn run_vector_primary_serve(env: &ehdb::EnvMap, flags: &Flags) -> ExitCode {
    let r = vector::serve_primary_cycle(env, &vector_opts(flags), true);

    // Off / disabled probe: byte-identical no-op, same shape as `vector-suite`.
    if r.outcome == vector::VectorOutcome::Disabled {
        let metrics = render_metrics();
        println!(
            "{}",
            serde_json::json!({
                "suite": "ehdb-vector-primary-serve",
                "ehdb": "disabled",
                "mode": r.mode.as_str(),
                "metrics_empty": metrics.is_empty(),
            })
        );
        print!("{metrics}");
        return if metrics.is_empty() {
            ExitCode::SUCCESS
        } else {
            ExitCode::FAILURE
        };
    }

    let metrics = render_metrics();
    let secret_free = metrics_is_secret_free(&metrics);
    println!(
        "{}",
        serde_json::json!({
            "suite": "ehdb-vector-primary-serve",
            "ehdb": "enabled",
            "op": "vector-primary-serve",
            "mode": r.mode.as_str(),
            "outcome": r.outcome.as_str(),
            "role": r.role.map(|x| x.as_str()),
            "served_by_ehdb": r.served_by_ehdb,
            "reversible": r.reversible,
            "candidates_after_revert": r.candidates_after_revert,
            "duration_seconds": round6(r.duration_seconds),
            "detail": r.detail,
            "report": r.report,
            "metrics_secret_free": secret_free,
        })
    );
    print!("{metrics}");

    if r.outcome == vector::VectorOutcome::ServedPrimary
        && r.served_by_ehdb
        && r.reversible
        && secret_free
    {
        ExitCode::SUCCESS
    } else {
        vector_exit(r.outcome)
    }
}

// --- helpers ---------------------------------------------------------------

fn dp_opts(flags: &Flags) -> dataplane::DataPlaneOptions {
    dataplane::DataPlaneOptions {
        tenant: flags.get("tenant"),
        namespace: flags.get("namespace"),
        transaction_id: flags.get("transaction-id"),
    }
}

fn es_opts(flags: &Flags) -> eventstream::EventStreamOptions {
    eventstream::EventStreamOptions {
        tenant: flags.get("tenant"),
        namespace: flags.get("namespace"),
        transaction_id: flags.get("transaction-id"),
    }
}

fn render_metrics() -> String {
    let lines = ehdb::metrics::render_lines();
    if lines.is_empty() {
        String::new()
    } else {
        format!("{}\n", lines.join("\n"))
    }
}

fn print_metrics_footer() {
    let m = render_metrics();
    if !m.is_empty() {
        eprintln!("--- ehdb /metrics ---\n{m}");
    }
}

/// A secret-free render carries only known metric names + the `operation` /
/// `outcome` label keys — never a log path, payload, stream, or subject.
fn metrics_is_secret_free(metrics: &str) -> bool {
    let forbidden = [
        "log_path",
        ".jsonl",
        "payload",
        "/opt/noetl",
        "subject=",
        "stream=",
    ];
    !forbidden.iter().any(|f| metrics.contains(f))
}

fn round6(v: f64) -> f64 {
    (v * 1_000_000.0).round() / 1_000_000.0
}

fn readiness_exit(outcome: readiness::ReadinessOutcome) -> ExitCode {
    use readiness::ReadinessOutcome as O;
    match outcome {
        O::GuardRefused | O::Invalid => ExitCode::from(4),
        O::Truncated | O::Unavailable => ExitCode::from(5),
        _ => ExitCode::SUCCESS,
    }
}

fn dataplane_exit(outcome: dataplane::DataPlaneOutcome) -> ExitCode {
    use dataplane::DataPlaneOutcome as O;
    match outcome {
        O::GuardRefused | O::Invalid => ExitCode::from(4),
        O::Rejected => ExitCode::from(3),
        O::Unavailable => ExitCode::from(5),
        _ => ExitCode::SUCCESS,
    }
}

fn eventstream_exit(outcome: eventstream::EventStreamOutcome) -> ExitCode {
    use eventstream::EventStreamOutcome as O;
    match outcome {
        O::GuardRefused | O::Invalid => ExitCode::from(4),
        O::Rejected => ExitCode::from(3),
        O::Unavailable => ExitCode::from(5),
        _ => ExitCode::SUCCESS,
    }
}

fn systemstore_exit(outcome: systemstore::SystemStoreOutcome) -> ExitCode {
    use systemstore::SystemStoreOutcome as O;
    match outcome {
        O::GuardRefused | O::Invalid => ExitCode::from(4),
        O::Rejected => ExitCode::from(3),
        O::Unavailable => ExitCode::from(5),
        _ => ExitCode::SUCCESS,
    }
}

fn rag_exit(outcome: rag::RagOutcome) -> ExitCode {
    use rag::RagOutcome as O;
    match outcome {
        O::GuardRefused | O::Invalid => ExitCode::from(4),
        O::Rejected => ExitCode::from(3),
        O::Unavailable => ExitCode::from(5),
        _ => ExitCode::SUCCESS,
    }
}

fn usage_exit() -> ExitCode {
    eprintln!("{}", usage());
    ExitCode::from(2)
}

fn usage() -> &'static str {
    "usage: ehdb-selfcheck <config|readiness|append|read|project|consume|ack|suite|\
     publish-system|bind-system|resolve-system|system-suite|metrics> [--flag value ...]\n  \
     config          (Phase 10: print resolved per-tier backend+mode matrix, secret-free)\n  \
     append          --stream <s> --subject <sub> --payload <text>\n  \
     read            --stream <s> [--limit <n>] [--after <seq>]\n  \
     project         --stream <s> --subject <sub> --payload <text>\n  \
     consume         --stream <s> --consumer <c> [--limit <n>]\n  \
     ack             --stream <s> --consumer <c> --sequence <seq>\n  \
     suite           [--stream <s>] [--consumer <c>]\n  \
     tier-concurrency [--addr host:port] [--clients N] [--appends M]\n  \
                     (ai-meta#257 P0: concurrent appends into ONE tier store\n  \
                      over the wire, then read the whole log back)\n  \
     publish-system  --path <lib> --revision <n> --digest <sha256:..> --entry <e> \
     --target <wasm32-unknown-unknown|wasm32-wasi-preview1> --object-path <p> \
     --byte-len <n> --capabilities <c1,c2,..>\n  \
     bind-system     --environment <env> --channel <chan> --path <lib> --revision <n> --digest <sha256:..>\n  \
     resolve-system  --environment <env> --channel <chan> --path <lib>\n  \
     system-suite    [--path <lib>] [--environment <env>] [--channel <chan>]\n  \
     ingest-rag      --document-id <id> --chunks <text1||text2||...> [--source-uri <uri>] [--content-type <ct>]\n  \
     retrieve-rag    --query <text> [--top-k <n>] [--max-chunk-bytes <n>] [--time-budget-ms <n>]\n  \
     rag-suite       [--document-id <id>]\n  \
     mirror-eventlog --execution-id <id> --payload <text> [--authoritative-sequence <n>]\n  \
     eventlog-suite  [--execution-id <id>]\n  \
     durable-eventlog  [--execution-id <id>]  (slice 4: mirror via NOETL_EHDB_EVENTLOG_BACKEND; durable_segment ⇒ reopen + replay proof)\n  \
     durable-eventlog-gc  [--min-retained <n>]  (drive one segment-GC pass over owned shards; reports per-shard reclamation)\n  \
     eventlog-primary-serve  (Phase 9 tier 1: serve log from EHDB + reversibility)\n  \
     mirror-projection --execution-id <id> [--events <n>] [--consumer <c>]\n  \
     projection-suite  [--execution-id <id>] [--consumer <c>]\n  \
     projection-primary-serve  (Phase 9 tier 2: serve read-models from EHDB + reversibility)\n  \
     mirror-kv       --bucket <b> --key <k> --value <text> [--expires-at-ms <n>]\n  \
     kv-suite\n  \
     kv-primary-serve  (Phase 9 tier 3: serve platform KV from EHDB + reversibility)\n  \
     mirror-object   --key <k> --value <text>\n  \
     object-suite\n  \
     object-primary-serve  (Phase 9 tier 4: serve platform objects from EHDB + reversibility)\n  \
     mirror-vector   --collection <c> --point-id <id> --model-id <m> --vector <f1,f2,..> [--payload <text>]\n  \
     vector-suite\n  \
     vector-primary-serve  (Phase 9 tier 5: serve platform vectors from EHDB + reversibility)\n  \
     common:  [--tenant <t>] [--namespace <n>] [--transaction-id <id>]"
}

struct Flags(HashMap<String, String>);

impl Flags {
    fn get(&self, key: &str) -> Option<String> {
        self.0.get(key).cloned()
    }
    fn req(&self, key: &str) -> Option<String> {
        self.0.get(key).cloned()
    }
    fn parse_usize(&self, key: &str) -> Option<usize> {
        self.0.get(key).and_then(|v| v.parse().ok())
    }
    fn parse_u64(&self, key: &str) -> Option<u64> {
        self.0.get(key).and_then(|v| v.parse().ok())
    }
}

fn parse_flags(args: &[String]) -> Result<Flags, String> {
    let mut map = HashMap::new();
    let mut iter = args.iter().skip(1); // skip subcommand
    while let Some(token) = iter.next() {
        let key = token
            .strip_prefix("--")
            .ok_or_else(|| format!("unexpected argument: {token}"))?;
        if key.is_empty() {
            return Err("empty flag name".to_string());
        }
        let value = iter
            .next()
            .ok_or_else(|| format!("flag --{key} is missing a value"))?;
        map.insert(key.to_string(), value.clone());
    }
    Ok(Flags(map))
}

/// `tier-concurrency` — the in-cluster half of the ai-meta#257 P0 gate.
///
/// Hammers ONE tier store with many CONCURRENT appends **over the wire**, from
/// inside the cluster, against the writer's real `:9110` face — simulating the
/// server-mirror single-store relay that the serve-ready config creates. Then
/// it reads the whole log back and checks it is well formed.
///
/// This is the endpoint-level twin of `tests/tier_store_concurrent_append.rs`.
/// The in-repo test proves the *code* is safe; this proves the **built image
/// running in the cluster** is, which is the claim a serve flip actually needs.
/// Neither substitutes for the other: the test cannot see the deployed binary,
/// and this cannot run in CI.
///
/// Exit: 0 = the log is well formed; 1 = torn / lost / duplicated.
///
/// The read-back pages the whole log with the exclusive `after` cursor
/// ([`read_back_pages`]): the store is durable, so this run's records sit after
/// any history, past the server's 1000-record page cap. A read that stops
/// early (page bound, stuck cursor) is `scan_complete: false` and `ok: false`.
///
/// Flags: `--clients N` (default 16), `--appends M` (default 12),
///        `--addr host:port` (default: `NOETL_EHDB_TIER_SERVICE_ADDR`).
fn run_tier_concurrency(flags: &Flags) -> ExitCode {
    use noetl_worker::ehdb::tier_client::{TierClient, TierClientConfig};

    let clients: usize = flags
        .get("clients")
        .and_then(|v| v.parse().ok())
        .unwrap_or(16);
    let appends: usize = flags
        .get("appends")
        .and_then(|v| v.parse().ok())
        .unwrap_or(12);
    let total = clients * appends;
    let addr = match flags
        .get("addr")
        .or_else(|| std::env::var("NOETL_EHDB_TIER_SERVICE_ADDR").ok())
    {
        Some(a) if !a.trim().is_empty() => a.trim().to_string(),
        _ => {
            eprintln!("tier-concurrency needs --addr or NOETL_EHDB_TIER_SERVICE_ADDR");
            return ExitCode::from(2);
        }
    };

    // A payload long enough that ONE record is many `write(2)` calls. The torn
    // window is proportional to that count, so a short payload can pass a
    // broken store by luck.
    let filler = "0123456789abcdef".repeat(64);
    // Unique per run: the store is durable and may already hold history, so a
    // fixed prefix would make "did MY records land" unanswerable.
    let run = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis())
        .unwrap_or(0);

    let rt = match tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
    {
        Ok(rt) => rt,
        Err(e) => {
            eprintln!("tier-concurrency: cannot build runtime: {e}");
            return ExitCode::FAILURE;
        }
    };

    let (failures, client) = rt.block_on(async move {
        let client = TierClient::new(TierClientConfig {
            addr: addr.clone(),
            timeout: std::time::Duration::from_secs(30),
            append_timeout: std::time::Duration::from_secs(30),
        });

        let mut tasks = Vec::with_capacity(clients);
        for c in 0..clients {
            let client = client.clone();
            let filler = filler.clone();
            tasks.push(tokio::spawn(async move {
                let mut failed = Vec::new();
                for n in 0..appends {
                    let exec = format!("conc-{run}-{c}-{n}");
                    let payload =
                        format!(r#"{{"run":{run},"client":{c},"n":{n},"filler":"{filler}"}}"#);
                    match client.append(&exec, &payload).await {
                        Ok(b) if b.contains("\"appended\":true") => {}
                        Ok(b) => failed.push(format!("{exec}: {b}")),
                        Err(e) => failed.push(format!("{exec}: transport: {e}")),
                    }
                }
                failed
            }));
        }
        let mut failures: Vec<String> = Vec::new();
        for t in tasks {
            match t.await {
                Ok(f) => failures.extend(f),
                Err(e) => failures.push(format!("task panicked: {e}")),
            }
        }
        (failures, client)
    });

    // Page the whole log: the store is durable, so this run's records sit
    // AFTER however much history earlier runs left behind.
    let rb = match read_back_pages(
        run as u64,
        TIER_READBACK_PAGE,
        TIER_READBACK_MAX_PAGES,
        |after, limit| rt.block_on(client.scan(after, limit)),
    ) {
        Ok(rb) => rb,
        Err(ReadBackError::Transport(e)) => {
            println!(
                "{}",
                serde_json::json!({
                    "suite": "ehdb-tier-concurrency",
                    "ok": false,
                    "reason": "scan transport failed",
                    "error": e,
                })
            );
            return ExitCode::FAILURE;
        }
        Err(ReadBackError::Refused(body)) => {
            println!(
                "{}",
                serde_json::json!({
                    "suite": "ehdb-tier-concurrency",
                    "ok": false,
                    "reason": "the log did not read back",
                    "appends_failed": failures.len(),
                    "body": body,
                })
            );
            return ExitCode::FAILURE;
        }
        Err(ReadBackError::NotJson(e)) => {
            println!(
                "{}",
                serde_json::json!({
                    "suite": "ehdb-tier-concurrency",
                    "ok": false,
                    "reason": "scan body is not JSON",
                    "error": e,
                })
            );
            return ExitCode::FAILURE;
        }
    };
    let distinct: std::collections::BTreeSet<(u64, u64)> = rb.mine.iter().copied().collect();
    let seqs = &rb.seqs;
    let (unparseable, unparseable_before_run) = rb.unparseable_split();

    // Positive control: assert the appends ACTUALLY happened and the log is
    // non-empty, so "0 torn records" cannot be satisfied by an empty store.
    // An incomplete read-back is a failure, never a pass on a truncated log.
    let ok = failures.is_empty()
        && rb.complete
        && unparseable == 0
        && rb.records_read > 0
        && distinct.len() == total
        && seqs.len() == total;

    println!(
        "{}",
        serde_json::json!({
            "suite": "ehdb-tier-concurrency",
            "ok": ok,
            "addr_env": "NOETL_EHDB_TIER_SERVICE_ADDR",
            "clients": clients,
            "appends_per_client": appends,
            "expected": total,
            "appends_failed": failures.len(),
            "records_in_store": rb.records_read,
            "mine_distinct": distinct.len(),
            "distinct_sequences": seqs.len(),
            "unparseable_payloads": unparseable,
            "unparseable_before_run": unparseable_before_run,
            "scan_pages": rb.pages,
            "scan_complete": rb.complete,
            "scan_incomplete_reason": rb.incomplete_reason,
            "first_failures": failures.iter().take(3).collect::<Vec<_>>(),
        })
    );
    if ok {
        ExitCode::SUCCESS
    } else {
        ExitCode::FAILURE
    }
}

/// Records requested per read-back page. The server clamps `limit` to
/// `MAX_SCAN_LIMIT` (1000), so this is the largest page it will serve.
const TIER_READBACK_PAGE: usize = 1_000;

/// Safety bound on read-back pages (500 pages = 500k records). Hitting it is a
/// reported failure (`scan_complete: false`), never a silently truncated read.
const TIER_READBACK_MAX_PAGES: usize = 500;

/// Why a read-back could not even start counting.
#[derive(Debug, PartialEq)]
enum ReadBackError {
    /// The scan request itself failed.
    Transport(String),
    /// The service answered `error…` / `unavailable…` instead of a page.
    Refused(String),
    /// A page body was not JSON.
    NotJson(String),
}

/// What the paged read-back saw of the log.
#[derive(Debug, Default)]
struct ReadBack {
    /// Pages fetched (including a final empty one).
    pages: usize,
    /// True only if the end of the log was reached; false if a bound or a
    /// stuck cursor stopped the read early.
    complete: bool,
    /// Why the read stopped short, when `complete` is false.
    incomplete_reason: Option<String>,
    /// Records read back across all pages (history included).
    records_read: usize,
    /// `(client, n)` of every record belonging to this run.
    mine: Vec<(u64, u64)>,
    /// `global_sequence` of every record belonging to this run.
    seqs: std::collections::BTreeSet<u64>,
    /// `global_sequence` (if present) of every payload that would not parse
    /// (torn records that read as data), across the whole paged log.
    unparseable_seqs: Vec<Option<u64>>,
}

impl ReadBack {
    /// `(in_span, before_run)` counts of unparseable payloads. Only those at or
    /// after this run's first record (or with no sequence) can belong to this
    /// run; older ones are history from other writers. With no run records at
    /// all the check already fails, so the raw total is reported as in-span.
    fn unparseable_split(&self) -> (usize, usize) {
        let total = self.unparseable_seqs.len();
        let Some(&first) = self.seqs.iter().next() else {
            return (total, 0);
        };
        let in_span = self
            .unparseable_seqs
            .iter()
            .filter(|s| !matches!(s, Some(v) if *v < first))
            .count();
        (in_span, total - in_span)
    }
}

/// Page through the event log with the exclusive `after` cursor (ascending
/// `global_sequence`), accounting only this run's records.
///
/// `fetch(after, limit)` returns one scan body. Stops at an empty or short page
/// (end of log). If the cursor fails to advance, or `max_pages` is exhausted,
/// the result is `complete: false` with a reason.
fn read_back_pages<F>(
    run: u64,
    page_size: usize,
    max_pages: usize,
    mut fetch: F,
) -> Result<ReadBack, ReadBackError>
where
    F: FnMut(Option<u64>, usize) -> Result<String, String>,
{
    let mut rb = ReadBack::default();
    let mut after: Option<u64> = None;
    loop {
        if rb.pages >= max_pages {
            let reason = format!("page bound {max_pages} reached before the end of the log");
            rb.incomplete_reason = Some(reason);
            return Ok(rb);
        }
        let body = fetch(after, page_size).map_err(ReadBackError::Transport)?;
        rb.pages += 1;
        if body.starts_with("error") || body.starts_with("unavailable") {
            return Err(ReadBackError::Refused(body));
        }
        // Parsed with a parser, fail-loud — never substring-matched.
        let v: serde_json::Value =
            serde_json::from_str(&body).map_err(|e| ReadBackError::NotJson(e.to_string()))?;
        let page = v["records"].as_array().cloned().unwrap_or_default();
        if page.is_empty() {
            rb.complete = true;
            return Ok(rb);
        }
        rb.records_read += page.len();
        for r in &page {
            let Some(p) = r["payload"].as_str() else {
                continue;
            };
            match serde_json::from_str::<serde_json::Value>(p) {
                Ok(parsed) => {
                    if parsed["run"].as_u64() == Some(run) {
                        rb.mine.push((
                            parsed["client"].as_u64().unwrap_or(u64::MAX),
                            parsed["n"].as_u64().unwrap_or(u64::MAX),
                        ));
                        if let Some(s) = r["global_sequence"].as_u64() {
                            rb.seqs.insert(s);
                        }
                    }
                }
                // A payload that will not parse is a torn record that
                // survived read-back — the worst case, because it reads as
                // data.
                Err(_) => rb.unparseable_seqs.push(r["global_sequence"].as_u64()),
            }
        }
        if page.len() < page_size {
            rb.complete = true;
            return Ok(rb);
        }
        let last = page
            .iter()
            .filter_map(|r| r["global_sequence"].as_u64())
            .max();
        let floor = after.unwrap_or(0);
        match last {
            Some(l) if l > floor => after = Some(l),
            _ => {
                let pages = rb.pages;
                let reason = format!("scan cursor did not advance past {floor} on page {pages}");
                rb.incomplete_reason = Some(reason);
                return Ok(rb);
            }
        }
    }
}

#[cfg(test)]
mod tier_load_tests {
    use super::*;
    use noetl_worker::ehdb::tier_service::TIER_BUSY_REPLY;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    fn flags(pairs: &[(&str, &str)]) -> Flags {
        Flags(
            pairs
                .iter()
                .map(|(k, v)| (k.to_string(), v.to_string()))
                .collect(),
        )
    }

    /// A one-shot fake tier service: reads one request frame, waits `delay`,
    /// answers `reply` in the service's framing (4-byte BE length prefix).
    async fn fake_tier(reply: &'static str, delay: std::time::Duration) -> String {
        let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = l.local_addr().unwrap().to_string();
        tokio::spawn(async move {
            let (mut s, _) = l.accept().await.unwrap();
            let mut len = [0u8; 4];
            s.read_exact(&mut len).await.unwrap();
            let mut req = vec![0u8; u32::from_be_bytes(len) as usize];
            s.read_exact(&mut req).await.unwrap();
            tokio::time::sleep(delay).await;
            let _ = s.write_all(&(reply.len() as u32).to_be_bytes()).await;
            let _ = s.write_all(reply.as_bytes()).await;
        });
        addr
    }

    /// A fake tier service that answers EVERY frame on every connection.
    async fn fake_tier_always(reply: &'static str) -> String {
        let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = l.local_addr().unwrap().to_string();
        tokio::spawn(async move {
            while let Ok((mut s, _)) = l.accept().await {
                tokio::spawn(async move {
                    let mut len = [0u8; 4];
                    while s.read_exact(&mut len).await.is_ok() {
                        let mut req = vec![0u8; u32::from_be_bytes(len) as usize];
                        if s.read_exact(&mut req).await.is_err() {
                            break;
                        }
                        let _ = s.write_all(&(reply.len() as u32).to_be_bytes()).await;
                        let _ = s.write_all(reply.as_bytes()).await;
                    }
                });
            }
        });
        addr
    }

    #[tokio::test]
    async fn a_shed_append_is_counted_as_refused_not_appended() {
        let addr = fake_tier_always(TIER_BUSY_REPLY).await;
        let cfg = tier_load_config(&Default::default(), &flags(&[]), &addr).unwrap();
        let (ok, err, _, first) =
            tier_append_burst(cfg, ehdb::store_tier::StoreTier::EventLog, "x", 0, 4, "p").await;
        assert_eq!((ok, err), (0, 4), "sheds counted as appends");
        assert!(first.starts_with("err tier service busy"), "{first}");

        let addr = fake_tier_always(r#"{"appended":true,"global_sequence":1}"#).await;
        let cfg = tier_load_config(&Default::default(), &flags(&[]), &addr).unwrap();
        let (ok, err, _, _) =
            tier_append_burst(cfg, ehdb::store_tier::StoreTier::EventLog, "x", 0, 4, "p").await;
        assert_eq!((ok, err), (4, 0), "control: a served append must count");
    }

    #[tokio::test]
    async fn a_shed_read_is_reported_as_a_refusal_not_ok() {
        let addr = fake_tier(TIER_BUSY_REPLY, std::time::Duration::ZERO).await;
        let cfg = tier_load_config(&Default::default(), &flags(&[]), &addr).unwrap();
        let out = tier_read_once(cfg, ehdb::store_tier::StoreTier::EventLog, "x").await;
        assert_eq!(out["ok"], false, "a shed read as success: {out}");
        assert!(
            out["error"]
                .as_str()
                .unwrap()
                .starts_with("err tier service busy"),
            "{out}"
        );
        assert_eq!(out["bytes"], TIER_BUSY_REPLY.len());
    }

    #[tokio::test]
    async fn a_served_read_is_ok() {
        let addr = fake_tier(
            r#"{"action":"eventlog-read-execution","exists":false,"records":[]}"#,
            std::time::Duration::ZERO,
        )
        .await;
        let cfg = tier_load_config(&Default::default(), &flags(&[]), &addr).unwrap();
        let out = tier_read_once(cfg, ehdb::store_tier::StoreTier::EventLog, "x").await;
        assert_eq!(out["ok"], true, "{out}");
        assert_eq!(out["error"], "");
    }

    /// `--timeout-ms` must reach the client: a reply at 2.5 s is past the 2 s
    /// default and inside an explicit 5 s.
    #[tokio::test]
    async fn the_timeout_flag_reaches_the_client() {
        let slow = std::time::Duration::from_millis(2_500);
        let addr = fake_tier(r#"{"records":[]}"#, slow).await;
        let cfg = tier_load_config(
            &Default::default(),
            &flags(&[("timeout-ms", "5000")]),
            &addr,
        )
        .unwrap();
        let out = tier_read_once(cfg, ehdb::store_tier::StoreTier::EventLog, "x").await;
        assert_eq!(out["ok"], true, "the flag was ignored: {out}");

        let addr = fake_tier(r#"{"records":[]}"#, slow).await;
        let cfg = tier_load_config(&Default::default(), &flags(&[]), &addr).unwrap();
        let out = tier_read_once(cfg, ehdb::store_tier::StoreTier::EventLog, "x").await;
        assert_eq!(
            out["ok"], false,
            "control: the 2 s default should have expired: {out}"
        );
    }

    #[test]
    fn timeouts_come_from_the_flag_then_the_env() {
        use ehdb::tier_client::{TIER_SERVICE_APPEND_TIMEOUT_MS_ENV, TIER_SERVICE_TIMEOUT_MS_ENV};
        let env: ehdb::EnvMap = [
            (TIER_SERVICE_TIMEOUT_MS_ENV.to_string(), "7000".to_string()),
            (
                TIER_SERVICE_APPEND_TIMEOUT_MS_ENV.to_string(),
                "8000".to_string(),
            ),
        ]
        .into_iter()
        .collect();
        let c = tier_load_config(&env, &flags(&[]), "h:1").unwrap();
        assert_eq!(c.timeout, std::time::Duration::from_millis(7000));
        assert_eq!(c.append_timeout, std::time::Duration::from_millis(8000));
        let c = tier_load_config(&env, &flags(&[("timeout-ms", "9000")]), "h:1").unwrap();
        assert_eq!(c.timeout, std::time::Duration::from_millis(9000));
    }

    #[test]
    fn every_typed_refusal_is_not_served() {
        for r in [
            TIER_BUSY_REPLY,
            "invalid execution_id is empty",
            "error disk full",
            "unavailable no tier store configured",
            "[1,2]",
            "",
        ] {
            assert!(served(Ok(r.to_string())).is_err(), "{r:?} read as served");
        }
        assert!(served(Ok(r#"{"appended":true,"global_sequence":3}"#.into())).is_ok());
        assert_eq!(
            served(Err("timed out after 2s".into())),
            Err("timed out after 2s".into())
        );
    }
}

#[cfg(test)]
mod tier_readback_tests {
    use super::*;

    const RUN: u64 = 777;

    /// A record as the scan returns it: `global_sequence` plus a JSON-string payload.
    fn rec(seq: u64, run: u64, client: u64, n: u64) -> serde_json::Value {
        serde_json::json!({
            "global_sequence": seq,
            "payload": format!(r#"{{"run":{run},"client":{client},"n":{n}}}"#),
        })
    }

    /// A fake store honouring the real scan semantics: ascending, `after`
    /// exclusive, `limit` clamped to 1000.
    fn fake_scan(
        store: &[serde_json::Value],
        after: Option<u64>,
        limit: usize,
    ) -> Result<String, String> {
        let page: Vec<&serde_json::Value> = store
            .iter()
            .filter(|r| r["global_sequence"].as_u64().unwrap() > after.unwrap_or(0))
            .take(limit.clamp(1, 1_000))
            .collect();
        Ok(serde_json::json!({ "records": page }).to_string())
    }

    #[test]
    fn empty_store_reads_complete_with_nothing() {
        let rb = read_back_pages(RUN, 3, 10, |a, l| fake_scan(&[], a, l)).unwrap();
        assert!(rb.complete);
        assert_eq!(rb.records_read, 0);
        assert!(rb.mine.is_empty() && rb.seqs.is_empty());
    }

    #[test]
    fn multi_page_read_accounts_every_record() {
        let store: Vec<_> = (1..=8).map(|s| rec(s, RUN, s, 0)).collect();
        let rb = read_back_pages(RUN, 3, 10, |a, l| fake_scan(&store, a, l)).unwrap();
        assert!(rb.complete, "{:?}", rb.incomplete_reason);
        assert_eq!(rb.records_read, 8);
        assert_eq!(rb.mine.len(), 8);
        assert_eq!(rb.seqs.len(), 8);
        // 3 + 3 + 2 (the short page ends the read).
        assert_eq!(rb.pages, 3);
    }

    #[test]
    fn run_records_only_in_a_later_page_are_found() {
        // The bug: old history fills the first pages; this run's sit after it.
        let mut store: Vec<_> = (1..=6).map(|s| rec(s, 1, 0, s)).collect();
        store.extend((7..=10).map(|s| rec(s, RUN, s, 0)));
        let rb = read_back_pages(RUN, 3, 10, |a, l| fake_scan(&store, a, l)).unwrap();
        assert!(rb.complete);
        assert_eq!(rb.records_read, 10);
        assert_eq!(rb.mine.len(), 4);
        assert_eq!(rb.seqs.len(), 4);
    }

    #[test]
    fn exhausted_page_bound_is_incomplete_not_a_pass() {
        let store: Vec<_> = (1..=20).map(|s| rec(s, RUN, s, 0)).collect();
        let rb = read_back_pages(RUN, 3, 2, |a, l| fake_scan(&store, a, l)).unwrap();
        assert!(!rb.complete);
        assert_eq!(rb.pages, 2);
        assert_eq!(rb.records_read, 6);
        assert!(rb.incomplete_reason.unwrap().contains("page bound"));
    }

    #[test]
    fn a_stuck_cursor_is_incomplete() {
        let store: Vec<_> = (1..=3).map(|s| rec(s, RUN, s, 0)).collect();
        // Ignores `after`: always the same full page.
        let rb = read_back_pages(RUN, 3, 10, |_, l| fake_scan(&store, None, l)).unwrap();
        assert!(!rb.complete);
        assert!(rb.incomplete_reason.unwrap().contains("did not advance"));
    }

    #[test]
    fn failures_are_loud() {
        let t = read_back_pages(RUN, 3, 10, |_, _| Err("boom".to_string()));
        assert_eq!(t.unwrap_err(), ReadBackError::Transport("boom".into()));
        let r = read_back_pages(RUN, 3, 10, |_, _| Ok("error disk full".to_string()));
        assert_eq!(
            r.unwrap_err(),
            ReadBackError::Refused("error disk full".into())
        );
        let u = read_back_pages(RUN, 3, 10, |_, _| Ok("unavailable x".to_string()));
        assert!(matches!(u.unwrap_err(), ReadBackError::Refused(_)));
        let j = read_back_pages(RUN, 3, 10, |_, _| Ok("not json".to_string()));
        assert!(matches!(j.unwrap_err(), ReadBackError::NotJson(_)));
    }

    #[test]
    fn unparseable_payloads_are_counted() {
        let store = vec![
            rec(1, RUN, 0, 0),
            serde_json::json!({"global_sequence": 2, "payload": "{torn"}),
        ];
        let rb = read_back_pages(RUN, 3, 10, |a, l| fake_scan(&store, a, l)).unwrap();
        assert_eq!(rb.unparseable_split(), (1, 0));
        assert_eq!(rb.mine.len(), 1);
    }

    #[test]
    fn unparseable_before_the_run_is_ignored_but_reported() {
        let store = vec![
            serde_json::json!({"global_sequence": 1, "payload": "{old torn"}),
            rec(2, RUN, 0, 0),
            rec(3, RUN, 1, 0),
        ];
        let rb = read_back_pages(RUN, 3, 10, |a, l| fake_scan(&store, a, l)).unwrap();
        assert_eq!(rb.unparseable_split(), (0, 1));
    }

    #[test]
    fn unparseable_after_the_run_start_is_counted() {
        let store = vec![
            serde_json::json!({"global_sequence": 1, "payload": "{old torn"}),
            rec(2, RUN, 0, 0),
            serde_json::json!({"global_sequence": 3, "payload": "{new torn"}),
            serde_json::json!({"payload": "{no seq"}),
        ];
        let rb = read_back_pages(RUN, 10, 10, |a, l| fake_scan_loose(&store, a, l)).unwrap();
        assert_eq!(rb.unparseable_split(), (2, 1));
    }

    #[test]
    fn unparseable_with_no_run_records_reports_raw_total() {
        let store = vec![serde_json::json!({"global_sequence": 1, "payload": "{torn"})];
        let rb = read_back_pages(RUN, 3, 10, |a, l| fake_scan(&store, a, l)).unwrap();
        assert_eq!(rb.unparseable_split(), (1, 0));
    }

    /// Like `fake_scan` but tolerates records without a `global_sequence`;
    /// those are served only on the first page (no cursor yet).
    fn fake_scan_loose(
        store: &[serde_json::Value],
        after: Option<u64>,
        limit: usize,
    ) -> Result<String, String> {
        let page: Vec<&serde_json::Value> = store
            .iter()
            .filter(|r| match r["global_sequence"].as_u64() {
                Some(s) => s > after.unwrap_or(0),
                None => after.is_none(),
            })
            .take(limit.clamp(1, 1_000))
            .collect();
        Ok(serde_json::json!({ "records": page }).to_string())
    }
}
