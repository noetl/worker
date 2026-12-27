//! NoETL Worker Pool binary.
//!
//! Runs a worker that receives commands over the EHDB command bus and
//! executes tools.

use anyhow::{Context, Result};
use tracing_subscriber::{layer::SubscriberExt, util::SubscriberInitExt};

use noetl_worker::scrub::redact_url_for_log;
use noetl_worker::secrets::internal_token::InternalApiToken;
use noetl_worker::{SubscriptionRuntime, Worker, WorkerConfig};

fn main() -> Result<()> {
    // Initialize tracing before hydration so a bad `*_FILE` is visible.
    // The subscriber does not spawn threads.
    tracing_subscriber::registry()
        .with(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| "info,worker_pool=debug".into()),
        )
        .with(tracing_subscriber::fmt::layer())
        .init();

    // Load environment variables. `dotenvy` may set the internal token from a
    // `.env` file; file hydration below overrides that when `*_FILE` is set.
    dotenvy::dotenv().ok();

    // noetl/ai-meta#267 Tier 2 — hydrate NOETL_INTERNAL_API_TOKEN from
    // NOETL_INTERNAL_API_TOKEN_FILE. Inert unless the *_FILE variable is set.
    // Placement is pinned by secrets::file_env::tests::hydrate_is_called_at_the_top_of_main.
    let secret_sources = noetl_worker::secrets::file_env::hydrate();

    // Single read of NOETL_INTERNAL_API_TOKEN. On Unix the value bytes are
    // overwritten in place before `remove_var`, which only drops libc's
    // pointer. During a dual-run, `hydrate` above does the same overwrite of
    // the original env value before `set_var`: `setenv` then points the slot
    // at a new heap copy of the file value, and without that overwrite the
    // original env value's stack bytes would remain visible in
    // `/proc/<pid>/environ`. `remove_var` is unsafe in Rust 2024: it races
    // any other thread calling `getenv`. This runs before the multi-thread
    // runtime exists, while the process is still single-threaded. The resolved
    // token is passed into the worker; nothing later reads it from `std::env`.
    let internal_token = noetl_worker::secrets::internal_token::load_and_scrub()?;

    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .context("worker: failed to build the tokio runtime")?;
    runtime.block_on(run(secret_sources, internal_token))
}

async fn run(
    secret_sources: Vec<(&'static str, noetl_worker::secrets::file_env::Source)>,
    internal_token: Option<InternalApiToken>,
) -> Result<()> {
    for (var, source) in &secret_sources {
        noetl_worker::metrics::record_secret_source(var, source.as_str());
        tracing::info!(
            target: "noetl_worker::secrets",
            var, source = source.as_str(),
            "bootstrap secret source resolved"
        );
    }

    // Load configuration. This does not read NOETL_INTERNAL_API_TOKEN; the
    // scrub above already removed it.
    let config = WorkerConfig::from_env()?;

    // Fail fast on a NOETL_SHARD_COUNT that would make this worker disagree
    // with noetl/server's (xxh64 % 4096) % n mapping. Covers both command
    // mode and WORKER_MODE=subscription, regardless of the EHDB backend.
    let shard = noetl_worker::sharding::validate_shard_env_from_process()?;
    tracing::info!(
        shard_index = shard.shard_index,
        shard_count = shard.shard_count,
        "shard configuration validated"
    );

    // Handle shutdown signals.  Kubernetes terminates pods with SIGTERM, so
    // the continuous subscription runtime must drain + deactivate on SIGTERM
    // (not only SIGINT/ctrl_c) — otherwise a rollout / scale-down SIGKILLs it
    // mid-flight and the drain/deactivate lifecycle events never land
    // (noetl/ai-meta#90 Phase 2).
    let shutdown = async {
        #[cfg(unix)]
        {
            use tokio::signal::unix::{signal, SignalKind};
            let mut sigterm =
                signal(SignalKind::terminate()).expect("Failed to install SIGTERM handler");
            let mut sigint =
                signal(SignalKind::interrupt()).expect("Failed to install SIGINT handler");
            tokio::select! {
                _ = sigterm.recv() => tracing::info!("SIGTERM received"),
                _ = sigint.recv()  => tracing::info!("SIGINT received"),
            }
        }
        #[cfg(not(unix))]
        {
            tokio::signal::ctrl_c()
                .await
                .expect("Failed to install CTRL+C handler");
        }
        tracing::info!("Shutdown signal received");
    };

    // Run-mode selection (noetl/ai-meta#90 Phase 2).  `WORKER_MODE=subscription`
    // turns the binary into the continuous subscription runtime (Mode B);
    // anything else (default) is the ordinary command-pull worker pool.  Both
    // are the same binary with distinct configuration — the system-pool
    // philosophy, no new compiled artifact.
    let mode = std::env::var("WORKER_MODE").unwrap_or_else(|_| "command".to_string());
    if mode == "subscription" {
        tracing::info!(
            worker_id = %config.worker_id,
            server_url = %redact_url_for_log(&config.server_url),
            subscription_path = %std::env::var("NOETL_SUBSCRIPTION_PATH").unwrap_or_default(),
            "Starting NoETL Subscription Runtime (Mode B)"
        );
        let runtime = SubscriptionRuntime::new(&config, internal_token)?;
        if let Err(e) = runtime.run(shutdown).await {
            tracing::error!(error = %noetl_worker::scrub::error_for_log(e.as_ref()), "Subscription runtime error");
            return Err(e);
        }
        tracing::info!("Subscription runtime stopped");
        return Ok(());
    }

    tracing::info!(
        worker_id = %config.worker_id,
        pool_name = %config.pool_name,
        server_url = %redact_url_for_log(&config.server_url),
        "Starting NoETL Worker Pool"
    );

    // Create and run worker
    let worker = Worker::new(config, internal_token).await?;

    let run = worker.run();
    tokio::pin!(run);
    tokio::select! {
        result = &mut run => {
            if let Err(e) = result {
                tracing::error!(error = %noetl_worker::scrub::error_for_log(e.as_ref()), "Worker error");
                return Err(e);
            }
        }
        _ = shutdown => {
            tracing::info!("Shutting down worker");
            // noetl/ai-meta#511: drain BEFORE anything else. This branch used to
            // drop `run` here, which took every in-flight command — mid LLM call —
            // and the heartbeat down with the runtime, so a KEDA scale-in or a
            // roll killed live turns. `run` now stops claiming, waits for its
            // in-flight commands (bounded by NOETL_WORKER_DRAIN_TIMEOUT_SECS),
            // deregisters, and returns; only then do the writers seal.
            worker.begin_drain();
            if let Err(e) = (&mut run).await {
                tracing::error!(error = %noetl_worker::scrub::error_for_log(e.as_ref()), "Worker error while draining");
            }
            // noetl/ai-meta#209: the seal has to happen HERE, awaited, before
            // `main` returns.  This branch used to log and fall straight through
            // — dropping the runtime while the writer hosts' own detached
            // SIGTERM handlers were still sealing, so the seal usually lost the
            // race and the unsealed tail (up to `seal_max_records`) was invisible
            // to the next incarnation despite having been fsynced and acked.
            //
            // Bounded so a wedged uploader cannot hold the pod past Kubernetes'
            // termination grace period and turn a graceful stop into a SIGKILL —
            // which is the very case that loses data.
            let budget = std::env::var("NOETL_EHDB_SHUTDOWN_TIMEOUT_MS")
                .ok()
                .and_then(|v| v.trim().parse::<u64>().ok())
                .map(std::time::Duration::from_millis)
                .unwrap_or_else(|| std::time::Duration::from_secs(15));
            if tokio::time::timeout(budget, worker.shutdown()).await.is_err() {
                tracing::error!(
                    timeout_ms = budget.as_millis() as u64,
                    "EHDB writer seal did not finish within the shutdown budget — \
                     the unsealed tail may be lost on restart"
                );
            }
        }
    }

    tracing::info!("Worker stopped");
    Ok(())
}
