//! Worker lifecycle management.
//!
//! R-1.2 PR-2d-2: command pulling is now driven through the
//! `noetl_executor::worker::source::CommandSource` trait via
//! the command source in [`crate::dispatch`] (the transport-neutral half of
//! the deleted `src/nats/` module).  `Worker::process_commands`
//! is generic over the trait's `next()` + `ack()` / `nack()`
//! lifecycle, so unit tests can swap in
//! `noetl_executor::worker::source::tests::MockSource` to drive
//! the dispatcher with synthetic outcomes.

use anyhow::Result;
use noetl_arrow_cache::ArrowIpcSharedMemoryCache;
use noetl_executor::worker::source::{ClaimOutcome, CommandSource, Pulled};
use std::sync::Arc;
use tokio::sync::{Mutex, Semaphore};

use crate::client::ControlPlaneClient;
use crate::config::WorkerConfig;
use crate::executor::CommandExecutor;
use crate::snowflake::SnowflakeGen;

/// Worker pool that processes commands.
pub struct Worker {
    /// Worker configuration.
    config: WorkerConfig,

    /// Shutdown handles for the EHDB writer hosts this process owns, in the
    /// order they must be sealed (noetl/ai-meta#209).  Empty on a pod that
    /// hosts neither writer.  `main` awaits [`Worker::shutdown`] on SIGTERM —
    /// these used to be detached signal handlers that raced process exit, so
    /// the seal usually lost.
    writer_shutdowns: Vec<crate::graceful::WriterShutdown>,

    /// Pull-model command source — the EHDB command bus, the only remaining
    /// command transport (noetl/ai-meta#212).  `NOETL_COMMAND_BUS` is required
    /// with no default (noetl/ai-meta#243).  Behind a `Mutex` so
    /// `process_commands` (which takes `&self`) can call `next()` (which takes
    /// `&mut self`).
    source: Arc<Mutex<crate::command_bus::WorkerCommandSource>>,

    /// Control plane HTTP client — used by Worker for register /
    /// deregister / heartbeat / set_variable paths that aren't part
    /// of the pull-loop.  `EhdbCommandSource` owns its own clone for
    /// the `claim_command` calls inside `next()`.
    client: ControlPlaneClient,

    /// Command executor.
    executor: Arc<CommandExecutor>,

    /// Semaphore for concurrency control.
    semaphore: Arc<Semaphore>,

    /// Graceful drain (noetl/ai-meta#511). Set by [`Worker::begin_drain`] on
    /// SIGTERM: the pull loop stops taking commands, waits for the ones it
    /// already runs, and only then lets `run()` return. A `watch` so a pull
    /// loop that first looks after the signal fired still sees it.
    drain: tokio::sync::watch::Sender<bool>,

    /// Shared pool-side WAL event index (RFC #115 Phase 4).  The drain loop
    /// ([`crate::state_builder::spawn_drain`]) feeds it from the `noetl_events`
    /// WAL; the executor reads it to build off-server drive state under
    /// `NOETL_STATE_BUILDER=offserver`.  Always constructed (cheap, empty); the
    /// drain loop spawns only when the builder is enabled.
    state_builder_index: crate::state_builder::SharedWalIndex,

    /// The `/metrics` + `/healthz` + `/readyz` server, spawned in
    /// [`Worker::new`] **before** the EHDB writer hosts.
    ///
    /// ⚠⚠ It used to be spawned in [`Worker::run`], which runs after `new()`
    /// has opened both L0 engines. On the prod cmdbus-writer that put the bind
    /// at **+313.7 s** after process start (noetl/ai-meta#469) — so the one
    /// workload that hosts both buses was unobservable for the first five
    /// minutes of every restart, which is exactly the window the interesting
    /// failures live in.
    metrics_handle: tokio::task::JoinHandle<()>,
}

impl Worker {
    /// Create a new worker.
    pub async fn new(
        config: WorkerConfig,
        internal_token: Option<crate::secrets::internal_token::InternalApiToken>,
    ) -> Result<Self> {
        // Create HTTP client. The token was scrubbed from the environment in
        // `main` and is passed in; `ControlPlaneClient` does not read it back.
        let client = ControlPlaneClient::with_internal_token(&config.server_url, internal_token);

        // ⚠⚠ noetl/ai-meta#469 — bind `/metrics` FIRST, before the EHDB writer
        // hosts below.
        //
        // Measured on the prod cmdbus-writer, this bind used to land at
        // **+313.7 s** after process start, because it was spawned in `run()`
        // and `new()` opens two L0 engines first (cmdbus ingest at +6.5 s, its
        // lag endpoint at +75.0 s, the events feed at +75.2 s, the tier service
        // at +79.4 s, the events `/metrics` at +310.9 s). For five minutes after
        // every restart the writer that hosts BOTH buses served nothing on
        // :9090 — so KEDA's `metrics-api` scaler got `connection refused` and
        // then `context deadline exceeded while awaiting headers`, and any human
        // probing it read an empty reply.
        //
        // ⚠ That window is not a cosmetic gap. It is precisely when a restart's
        // interesting behaviour happens — recovery replay, seal-on-open, lease
        // acquisition — and a scrape that cannot be taken then is the same
        // defect class as ehdb#345, where the writer reported Ready with every
        // listener bound while every POST returned 500.
        //
        // The index is constructed here rather than further down because the
        // server takes it; it is cheap and empty either way.
        let state_builder_index: crate::state_builder::SharedWalIndex =
            crate::state_builder::SharedWalIndex::new(
                crate::state_builder::WalEventIndex::with_order_policy(
                    crate::state_builder::spine_order(),
                    crate::state_builder::EvictionPolicy::from_env(),
                ),
            );
        // Bind failures still fail the boot, exactly as before — the only thing
        // that changed is when.
        let metrics_handle = crate::metrics_server::spawn_with_index(
            &config.metrics_bind,
            Some(state_builder_index.clone()),
        )
        .await?;

        // noetl/ai-meta#194 L1 T4 — the command-bus transport. `NOETL_COMMAND_BUS`
        // is REQUIRED with no default since noetl/ai-meta#243: resolving it can
        // fail, and failing here is the point. The old silent fall-through to
        // `nats` meant an unset flag produced a worker that hosted no writer and
        // claimed no commands while looking entirely healthy.
        //
        // When `ehdb`/`shadow` AND this worker hosts its shard (the system-pool
        // writer), open the shard's command-log writer and spawn its ingest
        // (server publishes) + claim (replicas compete) + `/metrics` (lag) faces.
        let cmdbus = crate::command_bus::CommandBusConfig::from_env()?;
        let eventbus = crate::event_bus::EventBusConfig::from_env();
        let mut writer_shutdowns = Vec::new();

        // noetl/ai-meta#460 C2 — the shard election's call site.
        //
        // ⚠⚠ Spawned HERE, before the writer hosts below, and the position is
        // load-bearing. Measured on the prod writer while it sat after them, the
        // election acquired its lease at **+332 s** after process start — the
        // same lateness #355 fixed for `/metrics`, for the same reason: both sat
        // behind two L0 engine opens.
        //
        // That is not merely a slow gauge. Under `NOETL_EHDB_FENCING=enforce`
        // the fence would hold epoch 0 against a marker already at the live
        // epoch for those 5.5 minutes, so EVERY durable mutation would be
        // refused — on the one workload hosting both buses, i.e. fleet-wide
        // dispatch. It turned a published ~21 s failover window
        // (`lease + renew + 1`) into ~5.5 min of refused writes per restart, and
        // it is why enforce was not armed.
        //
        // Both bus configs are pure env reads, so reading them up here costs
        // nothing and lets the election start while the engines are still
        // opening.
        //
        // Spawned only where this process HOSTS a writer, because the lease's
        // unit of mutual exclusion is the ordinal that owns the volumes, not a
        // worker that merely claims from it. A worker pod electing itself for a
        // shard it does not write would mint tokens nobody can act on and make
        // `ehdb_election_epoch` meaningless across the fleet.
        //
        // ⚠ One election per process, not per bus. A writer hosts two L0 engines
        // (command bus and event bus) and the entrypoint derives both shards
        // from the same StatefulSet ordinal; both are backed by the same pod's
        // PVCs, so one lease per ordinal is the exclusion that matters.
        //
        // ⚠ A strict no-op unless NOETL_EHDB_ELECTION is set: no thread, no
        // request, no ServiceAccount token read. And when the flag IS set but the
        // environment cannot support it, the driver logs and returns false rather
        // than failing the boot — the writer's restart behaviour is the riskiest
        // part of enabling this, so a misconfiguration must degrade.
        if cmdbus.host || eventbus.host {
            let shard = if cmdbus.host {
                cmdbus.shard
            } else {
                eventbus.shard
            };
            crate::ehdb::election::spawn(shard);
        }

        if cmdbus.host && cmdbus.mode.hosts_relevant() {
            let (_writer, shutdown) = crate::command_bus::spawn_writer_host(&cmdbus).await?;
            writer_shutdowns.push(shutdown);
        }

        // noetl/ai-meta#212 L1 T3 — the events feed, the `noetl.events.>`
        // fan-out's EHDB home. Independent of the command bus in every way that
        // matters: its own flag, its own L0 engine + directory, its own ports.
        // Events run roughly an order of magnitude hotter than commands, so
        // sharing the command bus's engine would put that volume in front of
        // command dispatch latency and re-open noetl/ai-meta#205.
        // ai-meta#257 — GAP 1.  The reachability probe used to be spawned ONLY
        // inside spawn_event_writer_host, which runs only where
        // NOETL_EVENT_BUS_HOST is set — the writer.  On worker pods nothing ever
        // contacted the tier service, so EVER_SUCCEEDED never flipped,
        // is_reachable() was permanently false, and `primary` could never
        // promote.  The PR-6 gate's arm B caught it.
        //
        // Spawned wherever a tier CLIENT is configured, which is where the
        // verdict is read.  A strict no-op when unconfigured.
        tokio::spawn(crate::ehdb::tier_client::probe_at_startup());

        if eventbus.host {
            let (_coordinator, shutdown) =
                crate::event_bus::spawn_event_writer_host(&eventbus).await?;
            writer_shutdowns.push(shutdown);
        }

        // The EHDB bus is the only command transport (noetl/ai-meta#212). `ehdb`
        // claims over the network from the shard coordinator (competing across
        // replicas). A mode that selects anything else is a hard error rather
        // than a silent fall-through, because a worker that starts without a
        // command source looks healthy and claims nothing.
        if !cmdbus.mode.consumes_ehdb() {
            anyhow::bail!(
                "NOETL_COMMAND_BUS={:?} selects a transport that no longer exists — set \
                 NOETL_COMMAND_BUS=ehdb",
                cmdbus.mode
            );
        }
        let claim_addr = cmdbus.claim_addr.ok_or_else(|| {
            anyhow::anyhow!("NOETL_COMMAND_BUS=ehdb requires NOETL_COMMAND_BUS_CLAIM_ADDR")
        })?;
        // This worker's subject subscription — its pool segment over any shard
        // the coordinator serves: `commands.<pool>.>`. The coordinator only ever
        // hands it a matching command, so a system command never reaches a
        // shared worker (noetl/ai-meta#194).
        //
        // noetl/ai-meta#218 — a worker that cannot resolve its pool must NOT
        // quietly default to `shared`. Doing so put system-pool workers on
        // `commands.shared.>`, where they never claim an orchestrate command and
        // every execution stalls with nothing in the logs.
        let pool =
            crate::dispatch::segment_from_filter(&config.nats_filter_subject).ok_or_else(|| {
                anyhow::anyhow!(
                    "cannot resolve the command pool from filter subject {:?} — set \
                     NOETL_FEED_FILTER_SUBJECT (e.g. `noetl.commands.system.>` or \
                     `noetl.commands.shared.>`). Refusing to default to `{}`, because a \
                     worker on the wrong pool stalls executions silently (noetl/ai-meta#218)",
                    config.nats_filter_subject,
                    ehdb_feed::DEFAULT_POOL,
                )
            })?;
        let filter = format!("commands.{pool}.>");
        tracing::info!(%claim_addr, %filter, pool = %pool, "worker consuming commands from the EHDB bus");
        let (drain, drain_rx) = tokio::sync::watch::channel(false);
        let source = crate::command_bus::WorkerCommandSource::Ehdb(Box::new(
            crate::command_bus::EhdbCommandSource::new(
                claim_addr,
                filter,
                config.worker_id.clone(),
                client.clone(),
            )
            .with_drain(drain_rx),
        ));
        let source = Arc::new(Mutex::new(source));

        // One snowflake generator per worker process — populates the
        // application-side `event_id` on every emitted envelope per
        // `observability.md` Principle 3.  Node id derives from the
        // `NOETL_SNOWFLAKE_NODE_ID` / `NOETL_SHARD_ID` env vars when
        // set (matches the Python broker convention), else from a
        // stable hash of the worker id.
        let snowflake = Arc::new(SnowflakeGen::from_env_or_hint(&config.worker_id));
        tracing::info!(
            worker_id = %config.worker_id,
            snowflake_node_id = snowflake.node_id(),
            "Snowflake generator initialised"
        );

        // One Arrow IPC shared-memory cache per worker process — same-
        // node zero-copy reference path for `call.done` results that
        // exceed the broker's 100KB inline budget.  Reads
        // `NOETL_IPC_CACHE_BUDGET_BYTES` (default 256 MB) and the
        // node-id env chain (`NOETL_NODE_ID` / `NODE_NAME` /
        // `K8S_NODE_NAME` / `HOSTNAME`) from the same conventions
        // Python's `ArrowIpcSharedMemoryCache` reads — so a hint
        // produced by either stack round-trips against the other.
        // Per Appendix H R-2.1; partial progress on noetl/worker#24.
        let arrow_cache = Arc::new(ArrowIpcSharedMemoryCache::new());
        tracing::info!(
            node_id = %arrow_cache.config().node_id,
            budget_bytes = arrow_cache.config().budget_bytes,
            "Arrow IPC shared-memory cache initialised"
        );

        // Shared pool-side WAL event index (RFC #115 Phase 4).  Built here so
        // the executor and the drain loop share one index; the drain loop
        // (spawned in `run` when the builder is enabled) feeds it from the WAL.
        // The spine ordering (noetl/ai-meta#117) is resolved from env once: causal
        // (`prev_event_id` chain) order by default, so fan-in survives an
        // `event_id`-vs-chain inversion under high-concurrency fan-out.
        // noetl/ai-meta#166 Phase 1: the index now carries a bounded-cache
        // eviction policy resolved from env (TTL / byte-ceiling / max-executions
        // + the slim-chain projection).  Every knob defaults to off (unbounded =
        // today's behaviour), so a worker carrying this code is behaviour-neutral
        // until an operator sets the env vars.
        // Create executor.  Under `NOETL_STATE_BUILDER=offserver` it builds the
        // orchestrate drive's state from `state_builder_index` (the WAL spine)
        // instead of the server-built `run_state` payload.
        let executor = Arc::new(CommandExecutor::new(
            client.clone(),
            config.worker_id.clone(),
            config.server_url.clone(),
            snowflake.clone(),
            arrow_cache.clone(),
            crate::state_builder::builder_mode(),
            state_builder_index.clone(),
            config.nats_url.clone(),
        ));

        // Create semaphore for concurrency control
        let semaphore = Arc::new(Semaphore::new(config.max_concurrent_tasks));

        Ok(Self {
            config,
            writer_shutdowns,
            source,
            client,
            executor,
            semaphore,
            drain,
            state_builder_index,
            metrics_handle,
        })
    }

    /// Stop taking commands and let the running ones finish (noetl/ai-meta#511).
    ///
    /// `main` calls this on SIGTERM and then keeps awaiting [`Worker::run`],
    /// which returns once the in-flight commands are done or
    /// `drain_budget` runs out. Before this, `main` dropped `run()` on the
    /// signal and returned: the runtime went down with every command task in
    /// it — mid LLM call — and the heartbeat with them, so a KEDA scale-in
    /// after a burst killed live turns and left them to the orphan guardrail.
    pub fn begin_drain(&self) {
        if self.drain.send_replace(true) {
            return;
        }
        // Not ready for new work. Nothing routes traffic to a worker, but the
        // probe should not claim a pod that is leaving is healthy.
        crate::metrics::set_worker_ready(false);
        // noetl/ai-meta#561: no new local-drive claims from a pod that is leaving.
        crate::local_drive::stop_for_drain();
        // No in-flight count here: at this instant the claim loop still holds the permit
        // it parks with, so the number would read one high. `wait_in_flight` counts once
        // the loop has let go of it.
        tracing::info!(
            budget_secs = drain_budget(!self.writer_shutdowns.is_empty()).as_secs(),
            "draining: no new commands"
        );
    }

    fn draining(&self) -> bool {
        *self.drain.borrow()
    }

    /// Commands currently executing: every one holds a semaphore permit.
    fn in_flight(&self) -> usize {
        self.config
            .max_concurrent_tasks
            .saturating_sub(self.semaphore.available_permits())
    }

    /// Wait for the commands this worker already runs, bounded by the drain
    /// budget. Taking every permit back is "all of them finished": each
    /// command task holds one until it has emitted its result.
    async fn wait_in_flight(&self) {
        let started = std::time::Instant::now();
        let in_flight = self.in_flight();
        let budget = drain_budget(!self.writer_shutdowns.is_empty());
        tracing::info!(
            in_flight,
            budget_secs = budget.as_secs(),
            "draining: waiting for in-flight commands to finish"
        );
        match drain_in_flight(&self.semaphore, self.config.max_concurrent_tasks, budget).await {
            Ok(()) => {
                crate::metrics::record_worker_drain("drained", in_flight);
                tracing::info!(
                    in_flight,
                    waited_ms = started.elapsed().as_millis() as u64,
                    "draining: every in-flight command finished"
                );
            }
            Err(abandoned) => {
                crate::metrics::record_worker_drain("budget_expired", abandoned);
                // Same fate as before #511 for these, but now it is said: the
                // orphan guardrail will fail their executions.
                tracing::error!(
                    abandoned,
                    budget_secs = budget.as_secs(),
                    "draining: budget expired with commands still running; they \
                     are abandoned and the orphan guardrail will fail their executions"
                );
            }
        }
    }

    /// Seal every EHDB writer this process hosts, in order, before exit
    /// (noetl/ai-meta#209).
    ///
    /// `main` awaits this on SIGTERM. It must be the last thing the process
    /// does: the seal deliberately holds each engine's lock through exit so no
    /// append can be acked after its log was sealed, which means the writer is
    /// unusable afterwards by design. See [`crate::graceful`].
    /// Under load this used to seal the first host and never reach the second
    /// (noetl/ai-meta#226). It was a `for host { host.run().await }` loop, which
    /// is wrong twice over: the old seal held an engine lock through exit and
    /// starved the runtime so the loop's own continuation was never polled
    /// again, and host-at-a-time leaves host 2 accepting and appending for the
    /// whole time host 1 takes while they share one 15 s budget.
    /// [`crate::graceful::seal_all`] interleaves the phases across every host
    /// instead — stop all ingest, quiesce once, persist all cursors, seal all
    /// engines on one blocking thread — and says so, loudly, if any host is left
    /// unsealed.
    pub async fn shutdown(&self) {
        crate::graceful::seal_all(&self.writer_shutdowns).await;
    }

    /// Run the worker.
    pub async fn run(&self) -> Result<()> {
        // ⚠ Registration is NOT fatal (noetl/ai-meta#332, 2026-09-22).
        //
        // It used to be `self.register().await?`, which exited the process on a
        // timeout. In production that turned a slow control-plane answer into a
        // crash loop on `noetl-cmdbus-writer-0` — the pod that hosts BOTH buses
        // — every ~2.5 minutes: the tier went deaf, the materializer replay
        // crawled (61s for 15 records), the 30s registration timeout in
        // `ControlPlaneClient::new` expired, the process exited 1, and the
        // restart made the next round worse. Registration failing is a
        // *degraded* condition, not a reason to stop hosting the buses that
        // every other pod depends on.
        //
        // The heartbeat below re-asserts this worker's presence on its own
        // cadence, so a failure here is recovered rather than fatal.
        if let Err(e) = self.register().await {
            crate::metrics::record_worker_registration(false);
            tracing::error!(
                error = %crate::scrub::error_for_log(e.as_ref()),
                worker_id = %self.config.worker_id,
                pool_name = %self.config.pool_name,
                "worker registration failed; CONTINUING in a degraded state — the \
                 heartbeat will re-assert presence. Exiting here would stop the \
                 buses this pod hosts for everyone else."
            );
        } else {
            crate::metrics::record_worker_registration(true);
        }

        // Start heartbeat task
        let heartbeat_handle = self.start_heartbeat();

        // The metrics HTTP server is already up — it is spawned at the top of
        // `Worker::new` so it binds before the EHDB opens rather than five
        // minutes after them (noetl/ai-meta#469). Per
        // `agents/rules/observability.md` Principle 2.
        // ai-meta#265 Phase 2: it carries the WAL chain index so
        // `/ehdb/state-spine` serves the same spine the drive builds.

        // The NATS consumer-lag poller is gone with NATS (noetl/ai-meta#212).
        // It had already become a no-op on the EHDB bus — `nats_subscriber()`
        // returned `None`, so it woke every 5s to do nothing. Lag now comes from
        // the writer's own `/metrics` (`ehdb_feed_shard_lag`,
        // `ehdb_events_group_lag`), which is where KEDA reads it.

        // Start the CQRS event materializer (noetl/ai-meta#103) when enabled
        // (system worker pool only).  It drains noetl_events with deferred ack
        // and is the sole noetl.event writer under PUBLISH_ONLY — acking each
        // batch only after events/project durably inserts it, so a transient
        // failure redelivers instead of losing events.  Default off.
        let materializer_handle = match crate::materializer::MaterializerConfig::from_env(
            &self.config,
            self.client.internal_token(),
        ) {
            Ok(Some(cfg)) => Some(crate::materializer::spawn(cfg)),
            Ok(None) => None,
            Err(e) => {
                // Enabled-but-misconfigured: fail loud rather than silently
                // not materializing under the sole-writer gate.
                return Err(e);
            }
        };

        // Start the CQRS projector (noetl/server#203 phase 2b-2) when enabled
        // (system worker pool only).  A SEPARATE events-feed consumer group from
        // the materializer's — sharing one would split the feed between them, so
        // each would see about half the events and neither would report an
        // error.  It folds the feed and advances noetl.projection_snapshot via
        // /api/internal/projection/advance, acking ONLY the events whose
        // execution actually advanced; the rest stay un-acked and redeliver.
        // Default off, and inert a second time behind the server-side
        // NOETL_PROJECTOR_OWNS_SNAPSHOT.
        //
        // ⚠ Enabled-but-misconfigured is a startup failure, not a background
        // task nobody reads: a projector that reports healthy and advances
        // nothing is exactly what would let the orchestrator stop self-writing
        // the snapshot with nothing writing in its place.
        let projector_handle = match crate::projector::ProjectorConfig::from_env(
            &self.config,
            self.client.internal_token(),
        ) {
            Ok(Some(cfg)) => Some(crate::projector::spawn(cfg)),
            Ok(None) => None,
            Err(e) => return Err(e),
        };

        // Start the result materializer (noetl/ai-meta#104 Phase B/D) when
        // enabled (system worker pool only).  A SEPARATE noetl_events consumer
        // (noetl_result_materializer) writes the over-budget Feather/JSON result
        // tier to object store at the derived §7 key — isolated from the event
        // materialize path so object-store latency never back-pressures the audit
        // fold.  Under NOETL_RESULT_MATERIALIZER_ENABLED it is the Phase B shadow
        // copy; under NOETL_RESULT_MINT_AUTHORITATIVE (Phase D) it is the
        // authoritative tier writer (the consume path resolves from it, with the
        // dual-written result_store as the reversible fallback).  Default off.
        // H5: `?` — an enabled materializer with an unresolvable source is a
        // startup failure, not a `tracing::error!` in a task nobody reads.
        let result_materializer_handle =
            crate::result_materializer::ResultMaterializerConfig::from_env(&self.config)?
                .map(|cfg| crate::result_materializer::spawn(cfg, self.client.clone()));

        // Start the state materializer (noetl/ai-meta#166 Phase 2) when enabled
        // (system worker pool only).  Yet ANOTHER separate noetl_events consumer
        // (noetl_state_materializer, self-ensured) that projects each execution's
        // slim event-chain into a per-execution Feather state shard on object
        // store — SHADOW: nothing reads the shards yet (Phase 3), and it is
        // READ-ONLY w.r.t. noetl.* (object PUT only), so it can neither perturb
        // the drive nor the #103 sole-writer.  Default off (NOETL_STATE_SHARD_WRITE).
        let state_materializer_handle =
            crate::state_materializer::StateMaterializerConfig::from_env(&self.config)?
                .map(|cfg| crate::state_materializer::spawn(cfg, self.client.clone()));

        // Off-server state-builder drain (noetl/ai-meta#115 Phase 4): drain the
        // noetl_events WAL into the shared pool-side chain index (system worker
        // pool).  Under NOETL_STATE_BUILDER_SHADOW it's observation-only (exercises
        // the chain-walk + cache, no drive impact); under NOETL_STATE_BUILDER=offserver
        // it's authoritative — a durable consumer feeds the index the orchestrate
        // command dispatch reads to build drive state off the WAL spine. Zero
        // noetl.event scans either way. Default off.
        let state_builder_handle =
            crate::state_builder::DrainConfig::from_env(&self.config.nats_url)?.map(|cfg| {
                crate::state_builder::spawn_drain(cfg, self.state_builder_index.clone())
            });

        // Boot warmup of the off-server orchestrate drive plug-in
        // (noetl/ai-meta#130 cold-start).  The first orchestrate hop otherwise
        // pays a one-time Cranelift compile of the ~1.6MB `system/orchestrate`
        // module on the critical path (~2.7s observed on a constrained kind
        // node).  Compile it once here — overlapping the state-builder drain
        // rehydrate above — so the first real drive is a cache hit.  Gated to
        // the drive pool (system pool) by default; NOETL_WARM_ORCHESTRATE_PLUGIN
        // forces on/off.  The warmup completes BEFORE process_commands starts
        // claiming, so the first claimed orchestrate command finds a warm cache
        // even independent of the /readyz gate.
        if warm_orchestrate_enabled() {
            self.executor.warm_orchestrate_plugin().await;
        } else {
            crate::metrics::record_plugin_warm("skipped");
        }
        // Mark ready regardless of warm outcome — the worker is functional even
        // cold; the readiness gate exists to hide the warm latency from a
        // rollout, not to fail-closed when a warm misses (e.g. server briefly
        // unreachable at boot).
        crate::metrics::set_worker_ready(true);

        // EHDB in-process readiness preflight (noetl/ehdb#234).  Bounded,
        // stateless, and NON-FATAL: EHDB is auxiliary storage, so a degraded or
        // unavailable EHDB must never block worker startup.  When EHDB is
        // disabled (the default) this is a strict no-op that records no metric,
        // so the worker's behaviour + `/metrics` output are byte-identical to a
        // build without EHDB.  Control-plane roles never perform the read.
        crate::ehdb::readiness::run_preflight(&self.config.worker_id);

        // EHDB durable event-log periodic segment-GC (noetl/ehdb#254).  Spawns
        // ONLY when the operator has opted in on every axis (durable_segment
        // backend + GC policy enabled + a positive interval + a data-plane
        // durable contract); otherwise `from_env` returns None and nothing is
        // spawned, so a default worker is byte-identical.  Reclaims each owned
        // shard's consumed sealed segments (local + shared) on a blocking thread,
        // serialized against appends per shard.
        let eventlog_gc_handle = crate::ehdb::eventlog_gc::GcConfig::from_env().map(|cfg| {
            crate::ehdb::eventlog_gc::spawn(
                cfg,
                self.config.worker_id.clone(),
                // noetl/ai-meta#199 Slice B — gate the reclaim on sink state so a
                // pass never drops a segment referencing un-sunk business context.
                // Same in-process index the drive/drain share; the gate is inert
                // until an operator enables NOETL_SINK_GATE_EVICTION.
                Some(self.state_builder_index.clone()),
            )
        });

        // Platform-automatic sink — observe-only first slice (noetl/ai-meta#199
        // Slice C). Spawns ONLY when NOETL_AUTOSINK is truthy + a positive
        // interval; otherwise from_env returns None and nothing spawns, so a
        // default worker is byte-identical. This slice writes nothing to any
        // store — it classifies the resident set and records candidate metrics.
        let autosink_handle = crate::autosink::AutoSinkConfig::from_env().map(|cfg| {
            crate::autosink::spawn(
                cfg,
                self.config.worker_id.clone(),
                self.state_builder_index.clone(),
            )
        });

        // Dedicated external Flight SQL data-plane endpoint (noetl/ai-meta#184).
        // Off unless NOETL_EHDB_FLIGHT_SQL is truthy AND a data-plane
        // local-reference contract + an auth mode resolve; serves the
        // projection tier read-only to external Flight SQL clients.
        let flight_sql_handle =
            crate::ehdb::flight_sql_endpoint::FlightSqlConfig::from_env().map(|cfg| {
                crate::ehdb::flight_sql_endpoint::spawn(
                    cfg,
                    self.client.clone(),
                    self.config.worker_id.clone(),
                )
            });

        // Process commands
        let result = self.process_commands().await;

        // Stop heartbeat + metrics server + materializer
        heartbeat_handle.abort();
        self.metrics_handle.abort();
        if let Some(h) = materializer_handle {
            h.abort();
        }
        if let Some(h) = projector_handle {
            h.abort();
        }
        if let Some(h) = result_materializer_handle {
            h.abort();
        }
        if let Some(h) = state_materializer_handle {
            h.abort();
        }
        if let Some(h) = state_builder_handle {
            h.abort();
        }
        if let Some(h) = eventlog_gc_handle {
            h.abort();
        }
        if let Some(h) = autosink_handle {
            h.abort();
        }
        if let Some(h) = flight_sql_handle {
            h.abort();
        }

        // Deregister worker. A refusal at exit is degraded, not a failure of the run: the
        // heartbeat stops either way and the registration goes stale. Said at WARN with the
        // status (noetl/ai-meta#514), never as a silent success.
        if let Err(e) = self.deregister().await {
            tracing::warn!(
                worker_id = %self.config.worker_id,
                error = %crate::scrub::error_for_log(e.as_ref()),
                "worker deregistration failed; its registration will expire with the heartbeat"
            );
        }

        result
    }

    /// Register the worker with the control plane.
    async fn register(&self) -> Result<()> {
        let hostname = hostname::get()
            .map(|h| h.to_string_lossy().to_string())
            .unwrap_or_else(|_| "unknown".to_string());

        self.client
            .register_worker(&self.config.worker_id, &self.config.pool_name, &hostname)
            .await?;

        tracing::info!(
            worker_id = %self.config.worker_id,
            pool_name = %self.config.pool_name,
            hostname = %hostname,
            "Worker registered"
        );

        Ok(())
    }

    /// Deregister the worker.
    async fn deregister(&self) -> Result<()> {
        self.client
            .deregister_worker(&self.config.worker_id, &self.config.pool_name)
            .await?;

        tracing::info!(
            worker_id = %self.config.worker_id,
            "Worker deregistered"
        );

        Ok(())
    }

    /// Start the heartbeat background task.
    fn start_heartbeat(&self) -> tokio::task::JoinHandle<()> {
        let client = self.client.clone();
        let worker_id = self.config.worker_id.clone();
        let pool_name = self.config.pool_name.clone();
        let interval = self.config.heartbeat_interval;
        let hostname = hostname::get()
            .map(|h| h.to_string_lossy().to_string())
            .unwrap_or_else(|_| "unknown".to_string());

        tokio::spawn(async move {
            let mut ticker = tokio::time::interval(interval);
            ticker.tick().await; // Skip first immediate tick
            let mut since_attempt: Option<u32> = None;

            loop {
                ticker.tick().await;
                heartbeat_tick(
                    &client,
                    &worker_id,
                    &pool_name,
                    &hostname,
                    &mut since_attempt,
                )
                .await;
            }
        })
    }

    /// Process commands from the configured `CommandSource`.
    ///
    /// R-1.2 PR-2d-2: rewritten to drive through the
    /// `noetl_executor::worker::source::CommandSource` trait
    /// (`source.next()` + `source.ack()` / `source.nack()`).  The live
    /// source is [`crate::command_bus::WorkerCommandSource`] wrapping
    /// [`crate::command_bus::EhdbCommandSource`].  The four `ClaimOutcome`
    /// variants map 1:1 onto the worker's pre-PR-2d-2 control flow.
    async fn process_commands(&self) -> Result<()> {
        // noetl/ai-meta#163: bounded exponential backoff for errors this loop
        // actually sees.  Claim-connection failures (connect / `claim_next`) are
        // retried inside `EhdbCommandSource::next()` and never reach here.  The
        // `Err`s `next()` returns are notification decode errors and control-plane
        // `claim_outcome` errors; ack/nack failures are handled after a successful
        // pull.  Reset to the floor after every healthy pull, so an ack/nack
        // disconnect that follows that pull sleeps at the 250 ms floor.  Only
        // consecutive `next()` `Err`s climb toward the 10s ceiling.
        let mut reconnect_backoff = crate::state_builder::REBUILD_BACKOFF_MIN;
        // Separate from `reconnect_backoff` on purpose (noetl/ai-meta#244).
        // That one tracks CONNECTION health and resets on a healthy pull; a
        // claim failure is application-level, and sharing the counter would let
        // a failing command delay reconnects (or a reconnect shorten the pause
        // that stops the spin).  Reset on any successful claim below.
        let mut claim_fail_backoff = crate::state_builder::REBUILD_BACKOFF_MIN;

        let mut drain = self.drain.subscribe();
        loop {
            if self.draining() {
                break;
            }
            // Wait for available slot. A full worker parks here, so the drain
            // must be able to end the wait — nothing is claimed yet.
            let permit = tokio::select! {
                biased;
                permit = self.semaphore.clone().acquire_owned() => permit?,
                _ = drain.wait_for(|d| *d) => break,
            };

            // Pull one item from the source.  The Mutex is held only
            // for the duration of `next()` + the corresponding ack /
            // nack; dispatch happens after the lock is released.
            //
            // noetl/ai-meta#163: a `next()` error is NO LONGER propagated (which
            // used to `exit(1)` the worker and rely on a k8s crash-restart + full
            // WAL replay).  Claim-connection disconnects never arrive here:
            // `EhdbCommandSource::next()` retries connect and `claim_next`
            // failures internally.  The errors classified here are decode or
            // control-plane claim errors from `next()`.  A disconnect-class
            // match backs off; a non-disconnect blip takes a brief backoff and
            // retries.  Either way the loop keeps running.
            let pulled = {
                let mut source = self.source.lock().await;
                source.next().await
            };
            let pulled = match pulled {
                Ok(p) => {
                    // Healthy pull → the connection is good; reset the backoff.
                    reconnect_backoff = crate::state_builder::REBUILD_BACKOFF_MIN;
                    p
                }
                Err(e) => {
                    drop(permit);
                    self.on_loop_error("pull", &e, &mut reconnect_backoff).await;
                    continue;
                }
            };

            let Some(Pulled { outcome, ack }) = pulled else {
                // Source exhausted, or a draining EHDB source answering
                // `None` instead of parking (noetl/ai-meta#511).  An idle
                // EHDB claim loop parks inside `next()` and does not
                // return `None`; we still tolerate it for testability.
                drop(permit);
                // A draining source answers `None` instead of parking.
                if self.draining() {
                    break;
                }
                tokio::time::sleep(std::time::Duration::from_millis(100)).await;
                continue;
            };

            match outcome {
                ClaimOutcome::Claimed(command) => {
                    crate::metrics::record_claim_succeeded();
                    // A claim succeeded → whatever was failing has cleared.
                    claim_fail_backoff = crate::state_builder::REBUILD_BACKOFF_MIN;
                    tracing::debug!(
                        command_id = %command.command_id,
                        execution_id = command.execution_id,
                        step = %command.step,
                        "Command claimed"
                    );

                    // noetl/ai-meta#53 Gap 1: extract the publishing
                    // server's URL from the command notification BEFORE
                    // we hand the ack back to the source (which owns
                    // the handle).  The dispatch task uses this to
                    // route lifecycle events back to the server that
                    // published the command, not the global env-var
                    // server URL.  Empty string (which the
                    // notification never carries in practice) falls
                    // back to the captured client.
                    let dispatch_server_url = ack.notification.server_url.clone();

                    // Ack the source handle now that we own the command; dispatch
                    // happens off the pull loop.  noetl/ai-meta#163: the claim (in
                    // `next()`) is the execution commitment, not the EHDB ack — so
                    // even if the ack fails we STILL dispatch the claimed command
                    // below, then take a brief backoff.  Pull and ack use separate
                    // connections: a failed ack drops only `ack_conn`, which
                    // `ack_client()` redials lazily on the next ack/nack.  Nothing
                    // redials during the sleep, and the pull connection is
                    // unaffected.  A failed ack leaves the claim unacked → the
                    // coordinator redelivers after ack_wait → re-claim returns
                    // `AlreadyClaimed` → ack + skip (no double execution; the DB
                    // claim is the exactly-once gate).
                    let ack_err = {
                        let source = self.source.lock().await;
                        source.ack(ack).await.err()
                    };

                    // Spawn task to process command
                    let executor = self.executor.clone();
                    let command_id = command.command_id.clone();
                    let execution_id = command.execution_id;
                    let step = command.step.clone();

                    // Bump the in-flight dispatches gauge for the
                    // duration of the spawn.  The matching dec is
                    // in the spawned task's exit path so the
                    // counter is balanced even on error returns.
                    // Per `observability.md` Principle 2.
                    crate::metrics::inc_concurrent_dispatches();

                    let semaphore = self.semaphore.clone();
                    tokio::spawn(async move {
                        // Keep permit until done
                        let _permit = permit;

                        let override_url = if dispatch_server_url.is_empty() {
                            None
                        } else {
                            Some(dispatch_server_url.as_str())
                        };
                        if !crate::local_drive::enabled() {
                            if let Err(e) = executor
                                .execute_with_server_url(&command, override_url)
                                .await
                            {
                                // Per `observability.md` Principle 4:
                                // structured execution_id on every
                                // ERROR.  Includes `step` for the
                                // playbook-level correlation when
                                // looking at a single execution's
                                // trace.
                                //
                                // Invariant (noetl/ai-meta#78): by the time
                                // `execute_with_server_url` returns `Err`,
                                // it has ALREADY emitted the step's terminal
                                // events for every terminal failure —
                                // tool-execution errors (the post-dispatch
                                // error arm) and pre-dispatch errors
                                // (credential-alias 404, malformed tool
                                // config, etc.) both emit `call.error` +
                                // `command.failed` before returning.  The
                                // only `Err` that reaches here WITHOUT a
                                // terminal event is a transient (retryable)
                                // pre-dispatch failure that hasn't exhausted
                                // its attempt counter — that is deliberate,
                                // so the command path's retry/redelivery can
                                // still complete the step.  Therefore this
                                // arm must NOT emit a blanket terminal event
                                // as a "safety net": doing so would
                                // double-emit terminals for the terminal
                                // case and defeat the retry for the
                                // transient case.  It logs only.
                                tracing::error!(
                                    execution_id,
                                    command_id = %command_id,
                                    step = %step,
                                    error = %crate::scrub::error_for_log(e.as_ref()),
                                    "Command execution failed"
                                );
                            }
                        } else {
                            // noetl/ai-meta#558: drive the next step here and,
                            // when it is ours, run it on this same slot. Errors
                            // are logged exactly as on the path above.
                            let mut current = command;
                            loop {
                                // Drive here only with spare capacity: the drive
                                // holds this slot, where the system-pool drive
                                // frees it. Saturated, today's path keeps the
                                // pool's slots for tools (kind C=8: chaining on a
                                // full pool starved queued executions).
                                if !crate::local_drive::has_capacity(semaphore.available_permits())
                                {
                                    crate::metrics::record_local_drive("skipped_no_spare_slot");
                                    if let Err(e) = executor
                                        .execute_with_server_url(&current, override_url)
                                        .await
                                    {
                                        tracing::error!(
                                            execution_id = current.execution_id,
                                            command_id = %current.command_id,
                                            step = %current.step,
                                            error = %crate::scrub::error_for_log(e.as_ref()),
                                            "Command execution failed"
                                        );
                                    }
                                    break;
                                }
                                let (res, done) = crate::local_drive::with_slot(
                                    executor.execute_with_server_url(&current, override_url),
                                )
                                .await;
                                if let Err(e) = res {
                                    tracing::error!(
                                        execution_id = current.execution_id,
                                        command_id = %current.command_id,
                                        step = %current.step,
                                        error = %crate::scrub::error_for_log(e.as_ref()),
                                        "Command execution failed"
                                    );
                                    break;
                                }
                                let Some(done) = done else { break };
                                match executor.local_drive(&current, done, override_url).await {
                                    crate::local_drive::Outcome::Next(next) => current = *next,
                                    _ => break,
                                }
                            }
                        }
                        crate::metrics::dec_concurrent_dispatches();
                    });

                    // The claimed command is now dispatching regardless; if its ack
                    // failed, take a brief backoff (noetl/ai-meta#163).  The ack
                    // connection was dropped and is redialled lazily on the next
                    // ack/nack; the pull connection is separate and was never
                    // blocked.
                    if let Some(e) = ack_err {
                        self.on_loop_error("ack", &e, &mut reconnect_backoff).await;
                    }
                }
                ClaimOutcome::AlreadyClaimed => {
                    // Per `observability.md` Principle 4: every
                    // WARN/ERROR carries `execution_id` as a
                    // structured field.  `ack.notification` gives
                    // us the ids without requiring the ClaimOutcome
                    // variant to carry them.
                    tracing::debug!(
                        execution_id = ack.notification.execution_id,
                        command_id = %ack.notification.command_id,
                        step = %ack.notification.step,
                        "Command already claimed by another worker"
                    );

                    // Ack — another worker has it, no redelivery.
                    let ack_err = {
                        let source = self.source.lock().await;
                        source.ack(ack).await.err()
                    };

                    // Release permit immediately
                    drop(permit);

                    // noetl/ai-meta#163: a failed ack here just leaves the
                    // claim to redeliver after ack_wait (harmless — it re-claims
                    // to `AlreadyClaimed` again).  Brief backoff; the ack
                    // connection was dropped and is redialled lazily on the next
                    // ack/nack, while the pull connection is separate.
                    if let Some(e) = ack_err {
                        self.on_loop_error("ack", &e, &mut reconnect_backoff).await;
                    }
                }
                ClaimOutcome::RetryLater(error) => {
                    tracing::warn!(
                        execution_id = ack.notification.execution_id,
                        command_id = %ack.notification.command_id,
                        step = %ack.notification.step,
                        error = %crate::scrub::scrub_urls_in_text(&error),
                        "Transient claim failure, requesting redelivery"
                    );

                    // Nack for redelivery on transient overload /
                    // contention.
                    let nack_err = {
                        let source = self.source.lock().await;
                        source.nack(ack).await.err()
                    };
                    drop(permit);
                    if let Some(e) = nack_err {
                        self.on_loop_error("nack", &e, &mut reconnect_backoff).await;
                    }
                }
                ClaimOutcome::Failed(error)
                    if dead_letter_enabled()
                        && error.starts_with(crate::client::CLAIM_UNRESOLVABLE) =>
                {
                    // noetl/ai-meta#249 — no row in `noetl.command`; the claim can
                    // never succeed.  Nacking puts it back at the head of the queue
                    // and blocks everything behind it (measured: 30 claim failures /
                    // 0 successes in 5 minutes on a wedged pool).
                    //
                    // ACK to park it.  Never a silent drop: always paired with a
                    // counter and an ERROR log carrying the ids.
                    crate::metrics::record_claim_dead_lettered();
                    tracing::error!(
                        execution_id = ack.notification.execution_id,
                        command_id = %ack.notification.command_id,
                        step = %ack.notification.step,
                        error = %crate::scrub::scrub_urls_in_text(&error),
                        "Poison command parked to dead-letter: no row in noetl.command \
                         (noetl/ai-meta#249)"
                    );
                    let ack_err = {
                        let source = self.source.lock().await;
                        source.ack(ack).await.err()
                    };
                    drop(permit);
                    if let Some(e) = ack_err {
                        self.on_loop_error("ack", &e, &mut reconnect_backoff).await;
                    }
                }
                ClaimOutcome::Failed(error) => {
                    crate::metrics::record_claim_failed();
                    tracing::error!(
                        execution_id = ack.notification.execution_id,
                        command_id = %ack.notification.command_id,
                        step = %ack.notification.step,
                        error = %crate::scrub::scrub_urls_in_text(&error),
                        "Failed to claim command"
                    );

                    // Nack for redelivery.
                    let nack_err = {
                        let source = self.source.lock().await;
                        source.nack(ack).await.err()
                    };
                    drop(permit);
                    if let Some(e) = nack_err {
                        self.on_loop_error("nack", &e, &mut reconnect_backoff).await;
                    }
                    // noetl/ai-meta#244: the nack above makes this command immediately
                    // re-claimable, so without a pause a persistently failing command is
                    // re-claimed at once and the cycle repeats — measured at ~1000
                    // iterations/second, 7,324 failures before the set drained.  The
                    // nack-failure path beside this one already backed off; the
                    // claim-failure path did not.
                    tokio::time::sleep(claim_fail_backoff).await;
                    claim_fail_backoff =
                        (claim_fail_backoff * 2).min(crate::state_builder::REBUILD_BACKOFF_MAX);
                }
            }
        }

        // Draining (noetl/ai-meta#511): nothing new is claimed past this point.
        // `run()` keeps the heartbeat alive until this returns, so the orphan
        // guardrail never sees a draining worker as dead.
        self.wait_in_flight().await;
        Ok(())
    }

    /// React to an error on the command loop's claim path (noetl/ai-meta#163).
    ///
    /// `op` is the operation that failed (`pull` / `ack` / `nack`) — used as the
    /// reconnect metric's `reason` label.  Claim-connection failures never reach
    /// this helper: `EhdbCommandSource::next()` retries those internally.  A
    /// disconnect-class error from `next()` (decode / control-plane claim) or
    /// from ack/nack backs off; consecutive `next()` `Err`s climb toward the 10s
    /// ceiling, while an ack/nack failure follows a successful pull that just
    /// reset the backoff to the 250 ms floor.  Pull and ack use separate
    /// connections: a failed ack/nack drops only `ack_conn`, which is redialled
    /// lazily on the next ack/nack — nothing redials during the sleep, and the
    /// pull connection is unaffected.  A non-disconnect transient error takes a
    /// brief backoff and lets the caller retry (an unacked EHDB claim
    /// redelivers after ack_wait, so nothing is lost).  Never returns an error —
    /// the loop must not `exit(1)` on a transport blip.
    async fn on_loop_error<E: std::fmt::Display>(
        &self,
        op: &str,
        err: &E,
        backoff: &mut std::time::Duration,
    ) {
        match classify_loop_error(err) {
            LoopAction::Reconnect => {
                // Brief backoff only.  Ack/nack failures drop `ack_conn`, which
                // redials lazily on the next ack/nack; claim-connection failures
                // are retried inside `EhdbCommandSource::next()`.  Nothing
                // redials during this sleep.
                crate::metrics::record_command_loop_reconnect(op);
                tracing::warn!(
                    op,
                    error = %crate::scrub::scrub_urls_in_text(&err.to_string()),
                    "command-loop disconnect; the EHDB claim client will redial"
                );
                tokio::time::sleep(*backoff).await;
                *backoff = (*backoff * 2).min(crate::state_builder::REBUILD_BACKOFF_MAX);
            }
            LoopAction::Backoff => {
                // Not a disconnect (e.g. a transient control-plane claim blip).
                // Don't treat it as a claim-connection loss; brief backoff and retry.
                tracing::warn!(
                    op,
                    error = %crate::scrub::scrub_urls_in_text(&err.to_string()),
                    "command-loop transient error (non-disconnect); backing off then retrying"
                );
                tokio::time::sleep(crate::state_builder::REBUILD_BACKOFF_MIN).await;
            }
        }
    }
}

/// Control-loop reaction to a command-path error (noetl/ai-meta#163).
#[derive(Debug, PartialEq, Eq)]
enum LoopAction {
    /// Hard disconnect — back off.  Ack/nack failures drop `ack_conn` for a
    /// later lazy redial; `next()` claim-connection failures never reach here.
    Reconnect,
    /// Transient non-disconnect blip — brief backoff, then retry.
    Backoff,
}

/// True when a command-loop pull/ack/nack error indicates the claim transport
/// is gone (hard disconnect: connection reset, connection closed, orphaned
/// consumer signatures) rather than a transient application-level failure
/// (e.g. a control-plane HTTP claim blip).  Reuses the state-builder's
/// consumer-dead signatures (noetl/ai-meta#161) and still matches the
/// historical NATS-era pull/ack/nack wrapper strings plus raw connection-loss
/// signatures a full client disconnect surfaces.  The live source is EHDB
/// (`EhdbCommandSource`); the matcher keeps those historical prefixes so the
/// classifier and its unit tests stay aligned.  Live EHDB ack/nack errors are
/// wrapped with `EHDB ack failed:` / `EHDB nack failed:`, which match none of
/// those historical prefixes, so they classify as a disconnect only when the
/// inner error text matches a raw transport signature (e.g. "connection reset").
///
/// Deliberately does NOT match bare control-plane HTTP failures ("error sending
/// request", "connection refused" to the server) so a server-side outage does not
/// trigger a disconnect-class reconnect storm — those take the brief-backoff
/// path and let an unacked claim redeliver.
fn is_nats_disconnect<E: std::fmt::Display>(err: &E) -> bool {
    if crate::state_builder::is_consumer_dead(err) {
        return true;
    }
    let s = err.to_string().to_ascii_lowercase();
    // Historical NATS-era pull/ack/nack wrappers the matcher still recognises,
    // plus any live error that happens to carry the same prefixes.
    s.contains("failed to pull command")
        || s.contains("failed to receive message")
        || s.contains("failed to ack message")
        || s.contains("failed to nack")
        // Raw connection-loss signatures (belt-and-braces for errors that reach us
        // unwrapped).
        || s.contains("connection reset")
        || s.contains("connection closed")
        || s.contains("connection lost")
        || s.contains("connection aborted")
        || s.contains("broken pipe")
        || s.contains("disconnected")
}

/// Decide how the command loop should react to a command-path error
/// (noetl/ai-meta#163): back off on a hard disconnect, else a brief
/// backoff-and-retry.  Claim-connection failures never reach this classifier;
/// they are retried inside `EhdbCommandSource::next()`.  Pure so the reconnect
/// decision is unit-tested directly.
fn classify_loop_error<E: std::fmt::Display>(err: &E) -> LoopAction {
    if is_nats_disconnect(err) {
        LoopAction::Reconnect
    } else {
        LoopAction::Backoff
    }
}

/// Wait until every command holding a permit has released it, or `budget`
/// passes (noetl/ai-meta#511). `Err` carries how many were still running.
///
/// Taking all `total` permits back means every command task finished: each
/// holds one from claim until after its result is emitted.
pub(crate) async fn drain_in_flight(
    semaphore: &Semaphore,
    total: usize,
    budget: std::time::Duration,
) -> std::result::Result<(), usize> {
    match tokio::time::timeout(budget, semaphore.acquire_many(total as u32)).await {
        Ok(Ok(_all)) => Ok(()),
        // A closed semaphore has nothing left to wait for.
        Ok(Err(_closed)) => Ok(()),
        Err(_elapsed) => Err(total.saturating_sub(semaphore.available_permits())),
    }
}

/// Default time a draining worker waits for its in-flight commands
/// (noetl/ai-meta#511). Covers a long LLM step plus the result post; the worker
/// Deployments carry `terminationGracePeriodSeconds: 180` so Kubernetes does not
/// SIGKILL a drain that is still within it.
const DEFAULT_DRAIN_BUDGET: std::time::Duration = std::time::Duration::from_secs(150);

/// The writer host (`noetl-cmdbus-writer`) must still seal its logs inside its
/// own, shorter grace period after the drain, so a process hosting a writer
/// waits less by default. It claims a subject nothing publishes, so in practice
/// its drain is instant; this only bounds the case where that changes.
const DEFAULT_WRITER_HOST_DRAIN_BUDGET: std::time::Duration = std::time::Duration::from_secs(20);

/// `NOETL_WORKER_DRAIN_TIMEOUT_SECS` — how long a SIGTERM'd worker waits for
/// its in-flight commands before exiting anyway. `0` restores the pre-#511
/// behaviour of abandoning them at once. Keep it below the pod's
/// `terminationGracePeriodSeconds`, minus the writer seal budget on a writer host.
fn drain_budget(hosts_writer: bool) -> std::time::Duration {
    std::env::var("NOETL_WORKER_DRAIN_TIMEOUT_SECS")
        .ok()
        .and_then(|v| v.trim().parse::<u64>().ok())
        .map(std::time::Duration::from_secs)
        .unwrap_or(if hosts_writer {
            DEFAULT_WRITER_HOST_DRAIN_BUDGET
        } else {
            DEFAULT_DRAIN_BUDGET
        })
}

/// Whether this worker should boot-warm the orchestrate drive plug-in
/// (noetl/ai-meta#130).  `NOETL_WARM_ORCHESTRATE_PLUGIN` forces the decision
/// (`1`/`true`/`yes`/`on` vs `0`/`false`/`no`/`off`); unset, it defaults to the
/// pool that actually drives orchestrate — the system pool, identified by
/// running the off-server state-builder drain (`NOETL_STATE_BUILDER` set) or the
/// CQRS materializer (`NOETL_MATERIALIZER_ENABLED`).  A leaf pool that only runs
/// tools never receives `system/orchestrate`, so warming there would waste
/// startup time + memory.
fn warm_orchestrate_enabled() -> bool {
    match std::env::var("NOETL_WARM_ORCHESTRATE_PLUGIN") {
        Ok(v) => matches!(
            v.trim().to_ascii_lowercase().as_str(),
            "1" | "true" | "yes" | "on"
        ),
        Err(_) => {
            crate::state_builder::builder_mode() != crate::state_builder::BuilderMode::Off
                || crate::materializer::enabled()
                // noetl/ai-meta#561: a local-drive worker runs `system/orchestrate`
                // itself. Unwarmed, its FIRST drive pays the Cranelift compile on
                // the critical path (4.75 s on a fresh prod user-pool pod,
                // 2026-11-15) — the 3–5 s next-step stall after every rollout and
                // scale-out.
                || crate::local_drive::enabled()
        }
    }
}

/// Is poison-command dead-lettering enabled? (noetl/ai-meta#249)
///
/// Default OFF.  Enabling changes DELIVERY GUARANTEES: a command that would have
/// been redelivered for ever is instead acked and parked.  That is the point — an
/// unresolvable claim blocks the whole stream — but it is a semantics change and
/// must be a deliberate flip, not a side effect of a deploy.
fn dead_letter_enabled() -> bool {
    matches!(
        std::env::var("NOETL_CLAIM_DEAD_LETTER")
            .unwrap_or_default()
            .trim()
            .to_ascii_lowercase()
            .as_str(),
        "1" | "true" | "yes" | "on"
    )
}

/// Re-register at most once per this many heartbeats while the server keeps
/// answering `404 Runtime not found` (noetl/ai-meta#495).
pub(crate) const REREGISTER_EVERY_BEATS: u32 = 4;

/// Should this beat re-register? `since_attempt` = beats since the last
/// re-registration attempt (`None` = never tried).
///
/// The first unknown-runtime beat re-registers at once; after that, once per
/// [`REREGISTER_EVERY_BEATS`], so a server that keeps refusing is not hammered
/// at the heartbeat rate.
pub(crate) fn should_reregister(
    outcome: crate::client::HeartbeatOutcome,
    since_attempt: Option<u32>,
) -> bool {
    matches!(outcome, crate::client::HeartbeatOutcome::UnknownRuntime)
        && since_attempt.is_none_or(|n| n + 1 >= REREGISTER_EVERY_BEATS)
}

/// One heartbeat, and — when the server says this worker is unregistered — the
/// re-registration the startup path promises ("the heartbeat will re-assert
/// presence") and, before noetl/ai-meta#495, never performed: a writer whose
/// startup registration hit a transient error 404'd every 15 s indefinitely.
pub(crate) async fn heartbeat_tick(
    client: &ControlPlaneClient,
    worker_id: &str,
    pool_name: &str,
    hostname: &str,
    since_attempt: &mut Option<u32>,
) {
    use crate::client::HeartbeatOutcome;
    match client.heartbeat(worker_id, pool_name).await {
        Ok(HeartbeatOutcome::Accepted) => {
            *since_attempt = None;
            tracing::trace!("Heartbeat sent");
        }
        Ok(outcome @ HeartbeatOutcome::UnknownRuntime) => {
            if should_reregister(outcome, *since_attempt) {
                *since_attempt = Some(0);
                match client.register_worker(worker_id, pool_name, hostname).await {
                    Ok(()) => {
                        crate::metrics::record_worker_registration(true);
                        tracing::info!(
                            worker_id,
                            pool_name,
                            "worker RE-registered after the server reported it unknown \
                             (heartbeat 404) — presence restored (noetl/ai-meta#495)"
                        );
                    }
                    Err(e) => {
                        crate::metrics::record_worker_registration(false);
                        tracing::warn!(
                            error = %crate::scrub::error_for_log(e.as_ref()),
                            worker_id,
                            "re-registration after heartbeat 404 failed; will retry \
                             in {REREGISTER_EVERY_BEATS} beats"
                        );
                    }
                }
            } else {
                *since_attempt = since_attempt.map(|n| n + 1);
            }
        }
        Ok(HeartbeatOutcome::Rejected(_)) => {}
        Err(e) => {
            tracing::warn!(error = %crate::scrub::error_for_log(e.as_ref()), "Heartbeat failed")
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // ---- noetl/ai-meta#495: re-register on heartbeat 404 ----

    #[test]
    fn reregistration_is_immediate_then_rate_limited() {
        use crate::client::HeartbeatOutcome::*;
        // Twelve consecutive 404 beats: attempts at beats 1, 5, 9 — never every beat.
        let mut since: Option<u32> = None;
        let mut attempts = Vec::new();
        for beat in 1..=12u32 {
            if should_reregister(UnknownRuntime, since) {
                attempts.push(beat);
                since = Some(0);
            } else {
                since = since.map(|n| n + 1);
            }
        }
        assert_eq!(attempts, vec![1, 5, 9]);
        // A healthy or otherwise-rejected beat never re-registers.
        assert!(!should_reregister(Accepted, None));
        assert!(!should_reregister(Rejected(500), None));
    }

    /// A fake control plane: heartbeats 404 until the worker is registered;
    /// registration succeeds unless `refuse` is set.
    async fn fake_control_plane(
        refuse: bool,
    ) -> (
        String,
        std::sync::Arc<std::sync::atomic::AtomicBool>,
        std::sync::Arc<std::sync::atomic::AtomicUsize>,
    ) {
        use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
        use std::sync::Arc;
        let registered = Arc::new(AtomicBool::new(false));
        let calls = Arc::new(AtomicUsize::new(0));
        let (r1, r2, c1) = (registered.clone(), registered.clone(), calls.clone());
        let app = axum::Router::new()
            .route(
                "/api/worker/pool/register",
                axum::routing::post(move || {
                    let (r, c) = (r1.clone(), c1.clone());
                    async move {
                        c.fetch_add(1, Ordering::SeqCst);
                        if refuse {
                            (axum::http::StatusCode::INTERNAL_SERVER_ERROR, "no")
                        } else {
                            r.store(true, Ordering::SeqCst);
                            (axum::http::StatusCode::OK, "{}")
                        }
                    }
                }),
            )
            .route(
                "/api/worker/pool/heartbeat",
                axum::routing::post(move || {
                    let r = r2.clone();
                    async move {
                        if r.load(Ordering::SeqCst) {
                            (axum::http::StatusCode::OK, "{}".to_string())
                        } else {
                            (
                                axum::http::StatusCode::NOT_FOUND,
                                r#"{"error":"Runtime not found: worker_pool w","status":404}"#
                                    .to_string(),
                            )
                        }
                    }
                }),
            );
        let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", l.local_addr().unwrap());
        tokio::spawn(async move { axum::serve(l, app).await.unwrap() });
        (url, registered, calls)
    }

    /// The prod shape: startup registration lost, heartbeat 404s. One tick must
    /// restore presence, and the next beat is accepted.
    #[tokio::test]
    async fn a_heartbeat_404_re_registers_the_worker() {
        use crate::client::HeartbeatOutcome;
        let (url, registered, calls) = fake_control_plane(false).await;
        let client = ControlPlaneClient::new(&url);
        assert_eq!(
            client.heartbeat("w", "p").await.unwrap(),
            HeartbeatOutcome::UnknownRuntime,
            "precondition: an unregistered worker's heartbeat is a 404"
        );
        let mut since = None;
        heartbeat_tick(&client, "w", "p", "h", &mut since).await;
        assert!(
            registered.load(std::sync::atomic::Ordering::SeqCst),
            "never re-registered"
        );
        assert_eq!(calls.load(std::sync::atomic::Ordering::SeqCst), 1);
        assert_eq!(
            client.heartbeat("w", "p").await.unwrap(),
            HeartbeatOutcome::Accepted
        );
    }

    /// A server that keeps refusing registration is retried at the rate limit,
    /// not at the heartbeat rate.
    #[tokio::test]
    async fn a_refusing_server_is_retried_at_the_rate_limit() {
        let (url, _registered, calls) = fake_control_plane(true).await;
        let client = ControlPlaneClient::new(&url);
        let mut since = None;
        for _ in 0..12 {
            heartbeat_tick(&client, "w", "p", "h", &mut since).await;
        }
        assert_eq!(
            calls.load(std::sync::atomic::Ordering::SeqCst),
            3,
            "attempts at beats 1, 5, 9"
        );
    }

    #[test]
    fn test_worker_config() {
        let config = WorkerConfig::default();
        assert!(!config.worker_id.is_empty());
        assert_eq!(config.pool_name, "default");
    }

    #[test]
    fn warm_orchestrate_env_override_wins() {
        // Explicit override is honored regardless of pool role.
        std::env::set_var("NOETL_WARM_ORCHESTRATE_PLUGIN", "1");
        assert!(warm_orchestrate_enabled());
        std::env::set_var("NOETL_WARM_ORCHESTRATE_PLUGIN", "off");
        assert!(!warm_orchestrate_enabled());
        std::env::remove_var("NOETL_WARM_ORCHESTRATE_PLUGIN");
    }

    // --- noetl/ai-meta#163: main command-loop disconnect classifier ---

    #[test]
    fn is_nats_disconnect_matches_hard_disconnect_signatures() {
        // Historical NATS-era pull/ack/nack wrapper strings the matcher still
        // recognises (pinned here so the classifier stays aligned with those
        // shapes; the live source is EHDB).
        assert!(is_nats_disconnect(
            &"Failed to pull command: connection reset by peer"
        ));
        assert!(is_nats_disconnect(
            &"Failed to receive message: broken pipe"
        ));
        assert!(is_nats_disconnect(&"Failed to ack message: disconnected"));
        assert!(is_nats_disconnect(&"Failed to nack message: timed out"));
        // Consumer-dead signatures shared with the state-builder self-heal (#161).
        assert!(is_nats_disconnect(
            &"503 no responders available for request"
        ));
        assert!(is_nats_disconnect(&"consumer not found"));
        assert!(is_nats_disconnect(&"consumer deleted"));
        // Raw connection-loss signatures.
        assert!(is_nats_disconnect(&"connection closed"));
        assert!(is_nats_disconnect(&"connection aborted"));
    }

    #[test]
    fn is_nats_disconnect_ignores_control_plane_http_failures() {
        // A control-plane (server) HTTP outage must NOT trigger a disconnect-class
        // reconnect storm — these take the brief-backoff path so an unacked claim
        // just redelivers.  (reqwest's connect-refused shape names the SERVER.)
        assert!(!is_nats_disconnect(
            &"error sending request for url (http://noetl-server:8082/api/commands/claim): error trying to connect: tcp connect error: Connection refused (os error 111)"
        ));
        assert!(!is_nats_disconnect(&"500 Internal Server Error"));
        assert!(!is_nats_disconnect(&"claim rejected: catalog mismatch"));
    }

    #[test]
    fn classify_loop_error_reconnects_on_disconnect_backs_off_otherwise() {
        assert_eq!(
            classify_loop_error(&"Failed to pull command: broken pipe"),
            LoopAction::Reconnect
        );
        assert_eq!(
            classify_loop_error(&"500 Internal Server Error"),
            LoopAction::Backoff
        );
    }

    #[test]
    fn reconnect_backoff_doubles_with_ceiling() {
        // Mirrors the doubling in `on_loop_error`: floor → double per
        // failed attempt → clamp at the 10s ceiling (never hammering a
        // still-down claim coordinator).
        let mut b = crate::state_builder::REBUILD_BACKOFF_MIN;
        assert_eq!(b, std::time::Duration::from_millis(250));
        for _ in 0..10 {
            b = (b * 2).min(crate::state_builder::REBUILD_BACKOFF_MAX);
        }
        assert_eq!(b, crate::state_builder::REBUILD_BACKOFF_MAX);
        assert_eq!(b, std::time::Duration::from_secs(10));
    }

    // A scriptable in-memory `CommandSource` that can inject a hard-disconnect
    // error mid-stream, then (once "reconnected") resume yielding commands — the
    // unit-level simulation of a transport disconnect (historically modelled on
    // a `nats-0` bounce).  Its ack log lets the test assert every command is
    // acked exactly once and in order (cursor intact, no duplicate or lost
    // command across the reconnect).
    enum Scripted {
        Yield(ClaimOutcome),
        Disconnect,
        End,
    }

    #[derive(Clone)]
    struct MockAck {
        command_id: String,
    }

    struct FlakySource {
        script: std::collections::VecDeque<Scripted>,
        acked: Arc<Mutex<Vec<String>>>,
        nacked: Arc<Mutex<Vec<String>>>,
    }

    #[async_trait::async_trait]
    impl CommandSource for FlakySource {
        type AckHandle = MockAck;

        async fn next(&mut self) -> Result<Option<Pulled<MockAck>>> {
            match self.script.pop_front() {
                None | Some(Scripted::End) => Ok(None),
                Some(Scripted::Disconnect) => {
                    // Historical NATS-era pull-wrapper shape the classifier still
                    // matches; injected here to simulate a transport disconnect.
                    Err(anyhow::anyhow!(
                        "Failed to pull command: connection reset by peer"
                    ))
                }
                Some(Scripted::Yield(outcome)) => {
                    let command_id = match &outcome {
                        ClaimOutcome::Claimed(c) => c.command_id.clone(),
                        _ => "n/a".to_string(),
                    };
                    Ok(Some(Pulled {
                        outcome,
                        ack: MockAck { command_id },
                    }))
                }
            }
        }

        async fn ack(&self, handle: MockAck) -> Result<()> {
            self.acked.lock().await.push(handle.command_id);
            Ok(())
        }

        async fn nack(&self, handle: MockAck) -> Result<()> {
            self.nacked.lock().await.push(handle.command_id);
            Ok(())
        }
    }

    fn claimed(id: &str) -> ClaimOutcome {
        ClaimOutcome::Claimed(noetl_executor::worker::source::Command {
            command_id: id.to_string(),
            execution_id: 1,
            step: "s".to_string(),
            tool_kind: "rhai".to_string(),
            input: serde_json::Value::Null,
            render_context: Default::default(),
            attempts: 0,
        })
    }

    /// Faithful model of `process_commands`' disconnect control flow (it shares the
    /// real `classify_loop_error` decision fn): pull → on a disconnect error,
    /// classify + "reconnect" (here: bump a counter; the script models the healed
    /// stream) without propagating → on a claimed command, dispatch + ack.  Proves
    /// the loop SURVIVES a simulated transport disconnect (returns Ok, never
    /// `exit(1)`), fires the reconnect exactly once, and processes/acks every
    /// command exactly once and in order across the reconnect (no cursor
    /// regression, no dup/lost command).
    async fn drive_flaky(source: FlakySource) -> (Vec<String>, Vec<String>, u32) {
        let acked = source.acked.clone();
        let nacked = source.nacked.clone();
        let source = Arc::new(Mutex::new(source));
        let mut processed = Vec::new();
        let mut reconnects = 0u32;
        let mut backoff = crate::state_builder::REBUILD_BACKOFF_MIN;

        loop {
            let pulled = {
                let mut s = source.lock().await;
                s.next().await
            };
            let pulled = match pulled {
                Ok(p) => {
                    backoff = crate::state_builder::REBUILD_BACKOFF_MIN;
                    p
                }
                Err(e) => {
                    // The load-bearing assertion: a hard disconnect is NOT
                    // propagated (no `?`, no `exit(1)`) — it is classified and healed.
                    match classify_loop_error(&e) {
                        LoopAction::Reconnect => {
                            reconnects += 1;
                            // Model the loop's disconnect backoff bump.
                            backoff = (backoff * 2).min(crate::state_builder::REBUILD_BACKOFF_MAX);
                        }
                        LoopAction::Backoff => {}
                    }
                    continue;
                }
            };
            let Some(Pulled { outcome, ack }) = pulled else {
                break; // drained
            };
            match outcome {
                ClaimOutcome::Claimed(cmd) => {
                    processed.push(cmd.command_id.clone());
                    source.lock().await.ack(ack).await.unwrap();
                }
                ClaimOutcome::AlreadyClaimed => {
                    source.lock().await.ack(ack).await.unwrap();
                }
                ClaimOutcome::RetryLater(_) | ClaimOutcome::Failed(_) => {
                    source.lock().await.nack(ack).await.unwrap();
                }
            }
        }

        let acked = acked.lock().await.clone();
        let _ = nacked; // (unused in the claimed-only script)
        (processed, acked, reconnects)
    }

    #[tokio::test]
    async fn reconnect_survives_hard_disconnect_and_preserves_cursor() {
        // Two commands, a hard disconnect, then two more — the unit-level shape of
        // a transport disconnect mid-stream (historically a `nats-0` pod delete).
        let source = FlakySource {
            script: vec![
                Scripted::Yield(claimed("c1")),
                Scripted::Yield(claimed("c2")),
                Scripted::Disconnect,
                Scripted::Yield(claimed("c3")),
                Scripted::Yield(claimed("c4")),
                Scripted::End,
            ]
            .into(),
            acked: Arc::new(Mutex::new(Vec::new())),
            nacked: Arc::new(Mutex::new(Vec::new())),
        };

        let (processed, acked, reconnects) = drive_flaky(source).await;

        // Survived the simulated transport disconnect in-process (drive returned; no exit(1)).
        assert_eq!(reconnects, 1, "exactly one in-process reconnect fired");
        // Every command processed exactly once, in order — no cursor regression,
        // no command lost or replayed across the reconnect boundary.
        assert_eq!(processed, vec!["c1", "c2", "c3", "c4"]);
        // Every processed command acked exactly once (no duplicate acks).
        assert_eq!(acked, vec!["c1", "c2", "c3", "c4"]);
    }

    /// noetl/ai-meta#511 — a drain waits for the commands still running, rather
    /// than returning while they are mid-step (which is what dropped them).
    #[tokio::test]
    async fn a_drain_waits_for_in_flight_commands() {
        let sem = Arc::new(Semaphore::new(4));
        let done = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let permit = sem.clone().acquire_owned().await.unwrap();
        let d = done.clone();
        tokio::spawn(async move {
            tokio::time::sleep(std::time::Duration::from_millis(300)).await;
            d.store(true, std::sync::atomic::Ordering::SeqCst);
            drop(permit);
        });
        let started = std::time::Instant::now();
        assert_eq!(
            drain_in_flight(&sem, 4, std::time::Duration::from_secs(5)).await,
            Ok(())
        );
        assert!(
            done.load(std::sync::atomic::Ordering::SeqCst),
            "the drain returned while a command was still running"
        );
        assert!(started.elapsed() >= std::time::Duration::from_millis(250));
    }

    /// The budget bounds the wait and reports what it gave up on, so a stuck
    /// command cannot hold a pod past its grace period into a SIGKILL.
    #[tokio::test]
    async fn a_drain_gives_up_at_its_budget_and_counts_the_abandoned() {
        let sem = Arc::new(Semaphore::new(4));
        let _stuck_a = sem.clone().acquire_owned().await.unwrap();
        let _stuck_b = sem.clone().acquire_owned().await.unwrap();
        let started = std::time::Instant::now();
        assert_eq!(
            drain_in_flight(&sem, 4, std::time::Duration::from_millis(200)).await,
            Err(2)
        );
        assert!(started.elapsed() < std::time::Duration::from_secs(2));
    }

    /// An idle worker drains at once.
    #[tokio::test]
    async fn an_idle_drain_is_immediate() {
        let sem = Semaphore::new(4);
        let started = std::time::Instant::now();
        assert_eq!(
            drain_in_flight(&sem, 4, std::time::Duration::from_secs(5)).await,
            Ok(())
        );
        assert!(started.elapsed() < std::time::Duration::from_millis(100));
    }

    /// The default budget fits inside the worker pods' grace period, and a
    /// writer host keeps room for its seal.
    #[test]
    fn the_default_drain_budget_fits_the_grace_period() {
        unsafe { std::env::remove_var("NOETL_WORKER_DRAIN_TIMEOUT_SECS") };
        let grace = std::time::Duration::from_secs(180);
        assert!(drain_budget(false) < grace);
        let writer_grace = std::time::Duration::from_secs(60);
        let seal_budget = std::time::Duration::from_secs(15);
        assert!(drain_budget(true) + seal_budget < writer_grace);
    }
}

#[cfg(test)]
mod startup_order_tests {
    /// ⚠⚠ The guard for noetl/ai-meta#469: `/metrics` must bind BEFORE the EHDB
    /// writer hosts.
    ///
    /// The regression this prevents is invisible at runtime — the endpoint still
    /// works, just not for the first five minutes after a restart, and nothing
    /// fails. On the prod cmdbus-writer that gap measured **+313.7 s**, long
    /// enough that KEDA's scaler reported `connection refused` and then
    /// `context deadline exceeded while awaiting headers`, and long enough that
    /// three of my own probes read an empty reply and I filed it as a wedged
    /// HTTP reactor.
    ///
    /// Counts CODE positions, not prose, and refuses to run against a slice it
    /// could not find — a check computed from a failed search reads green.
    /// ⚠⚠ The guard for the +332 s finding: the election must be spawned BEFORE
    /// the writer hosts.
    ///
    /// Measured on prod with it after them, the election acquired at **+332 s**
    /// after process start. Under enforce that is ~5.5 min of fleet-wide refused
    /// dispatch per writer restart instead of the published ~21 s
    /// `lease + renew + 1` window — a different availability trade than the one
    /// that was approved, and the reason enforce was not armed.
    ///
    /// Like its sibling below, this regression is invisible at runtime: the
    /// election still works, just late, and nothing fails.
    #[test]
    fn the_election_is_spawned_before_the_ehdb_writer_hosts() {
        let src = include_str!("worker.rs");
        // The signature is wrapped, so match the introducer rather than one
        // historical parameter list. The first hit is the function; the copy
        // of this needle inside the test sits later in the file.
        let marker = "pub async fn new(";
        let new_fn = src
            .find(marker)
            .map(|at| &src[at + marker.len()..])
            .expect("Worker::new not found — this guard would be vacuous");
        let body: String = new_fn
            .lines()
            .map(str::trim_start)
            .filter(|l| !l.starts_with("//") && !l.starts_with('*'))
            .collect::<Vec<_>>()
            .join("\n");
        assert!(
            body.len() > 500,
            "the non-comment slice of Worker::new came out at {} bytes — \
             a guard computed from an empty region reads green",
            body.len()
        );
        let elect = body
            .find(concat!("election::", "spawn"))
            .expect("Worker::new no longer spawns the election at all");
        for host in [
            concat!("spawn_", "writer_host"),
            concat!("spawn_event_", "writer_host"),
        ] {
            let at = body
                .find(host)
                .unwrap_or_else(|| panic!("{host} not found in Worker::new"));
            assert!(
                elect < at,
                "the election is spawned AFTER {host}. The EHDB opens take minutes \
                 on a real writer, so the writer would hold epoch 0 for that long \
                 — measured at +332 s on prod — and under enforce every durable \
                 mutation in that window is refused fleet-wide."
            );
        }
    }

    #[test]
    fn metrics_binds_before_the_ehdb_writer_hosts() {
        let src = include_str!("worker.rs");
        // The signature is wrapped, so match the introducer rather than one
        // historical parameter list. The first hit is the function; the copy
        // of this needle inside the test sits later in the file.
        let marker = "pub async fn new(";
        let new_fn = src
            .find(marker)
            .map(|at| &src[at + marker.len()..])
            .expect("Worker::new not found — this guard would be vacuous");
        let body: String = new_fn
            .lines()
            .map(str::trim_start)
            .filter(|l| !l.starts_with("//") && !l.starts_with('*'))
            .collect::<Vec<_>>()
            .join("\n");
        assert!(
            body.len() > 500,
            "the non-comment slice of Worker::new came out at {} bytes — \
             a guard computed from an empty region reads green",
            body.len()
        );

        let metrics = body
            .find(concat!("metrics_server::", "spawn_with_index"))
            .expect("Worker::new no longer spawns the metrics server at all");
        for host in [
            concat!("spawn_", "writer_host"),
            concat!("spawn_event_", "writer_host"),
        ] {
            let at = body
                .find(host)
                .unwrap_or_else(|| panic!("{host} not found in Worker::new"));
            assert!(
                metrics < at,
                "the metrics server is spawned AFTER {host}. The EHDB opens take \
                 minutes on a real writer, so /metrics would not bind until they \
                 finish and the writer would be unobservable for exactly the \
                 window a restart is interesting in (noetl/ai-meta#469)."
            );
        }
    }
}
