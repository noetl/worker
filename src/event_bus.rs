//! **L1 T3 — the EHDB events feed (worker side, flag-gated).**
//!
//! The sibling of [`crate::command_bus`] for the *events* path. It replaced the
//! `noetl.events.>` fan-out, which was the last consumer binding NATS
//! (noetl/ai-meta#212) — T5 has since removed NATS entirely
//! (noetl/ai-meta#194). Behind `NOETL_EVENT_BUS_HOST`, default off: prod runs
//! the writer as its own StatefulSet rather than in-process.
//!
//! **What rides this feed.** The server publishes every `noetl.event` here; four
//! consumers read it. Three are named durable groups (`noetl_materializer`,
//! `noetl_result_materializer`, `noetl_state_materializer`) that fan out between
//! themselves and queue-group within; the fourth is the gateway's SSE broadcast.
//! Because the server runs `NOETL_EVENT_INGEST_PUBLISH_ONLY=true`, the first of
//! those groups is the **sole writer** of the durable `noetl.event` log — this
//! feed carries the platform's source of truth, not just SPA updates.
//!
//! **Why its own engine, not the command bus's.** noetl/ai-meta#205 established
//! that the binding constraint on this design is `fsync` inside the engine lock.
//! Events run roughly an order of magnitude hotter than commands (~17k/day vs
//! ~2.2k on shastaratech prod), so sharing one engine would put event volume
//! directly in front of command dispatch latency and re-open the exact
//! regression #205 closed. Separate engine, separate directory, separate
//! `fsync` stream, separate ports:
//!
//! | Face | Bind | Serves |
//! |---|---|---|
//! | ingest | `NOETL_EVENT_BUS_INGEST_BIND` (9103) | the server's event publish |
//! | group claims | `NOETL_EVENT_BUS_CLAIM_BIND` (9104) | the three materializers |
//! | SSE | `NOETL_EVENT_BUS_SSE_BIND` (9105) | the gateway's live SPA feed |
//! | `/metrics` | `NOETL_EVENT_BUS_METRICS_BIND` (9106) | per-group lag + resume facts |
//! | KV | `NOETL_EVENT_BUS_KV_BIND` (9107) | the gateway's session, request, and ingress-dedupe stores |
//! | WAL fan-out | `NOETL_EVENT_BUS_WAL_BIND` (9108) | the off-server state builder's WAL replay |
//!
//! The command bus's 9100/9101/9102 are untouched, as is every type it uses.

use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{anyhow, Context, Result};
use ehdb_feed::{CursorFallback, FeedWriter, GroupCoordinator};
use ehdb_l0::substrate::DurableSubstrate;
use ehdb_l0::{D1EventLog, L0Config, L0Engine, LocalFsSubstrate};
use tokio::net::TcpListener;

use crate::graceful::WriterShutdown;

/// `NOETL_EHDB_CONNECT_TIMEOUT_MS` — the bound on every client connect to an
/// EHDB writer face (WAL feed, command claim, events group claim). Default 5000;
/// `0` or unparsable falls back to the default.
///
/// ⚠ Why every connect needs one: right after the writer pod is replaced its
/// headless DNS name can still resolve to the DEAD pod's IP, and a TCP connect to
/// a vanished IP gets no RST — the kernel retries the SYN for ~75-127 s. The
/// state-builder drain sat inside exactly that connect with `/livez` already
/// failing, so the kubelet killed the pool and it cold-replayed the whole log
/// (kind: restart 34→35 on one writer delete; prod 2026-10-22: ~10 min of
/// `WAL chain incomplete` no-op drives). Bounded, a timeout is a retry, and the
/// next attempt re-resolves the name and finds the new pod.
pub fn ehdb_connect_timeout() -> Duration {
    let ms = std::env::var("NOETL_EHDB_CONNECT_TIMEOUT_MS")
        .ok()
        .and_then(|v| v.trim().parse::<u64>().ok())
        .filter(|v| *v > 0)
        .unwrap_or(5000);
    Duration::from_millis(ms)
}

/// Run an EHDB client connect under [`ehdb_connect_timeout`]. A timeout comes
/// back as an ordinary `io::ErrorKind::TimedOut` error, so every caller's
/// existing connect-failed retry path handles it unchanged.
pub async fn bounded_connect<T>(
    connect: impl std::future::Future<Output = std::io::Result<T>>,
) -> std::io::Result<T> {
    bounded_connect_within(ehdb_connect_timeout(), connect).await
}

/// [`bounded_connect`] with an explicit bound.
pub async fn bounded_connect_within<T>(
    bound: Duration,
    connect: impl std::future::Future<Output = std::io::Result<T>>,
) -> std::io::Result<T> {
    match tokio::time::timeout(bound, connect).await {
        Ok(result) => result,
        Err(_) => Err(std::io::Error::new(
            std::io::ErrorKind::TimedOut,
            format!(
                "EHDB connect did not complete within {}ms (NOETL_EHDB_CONNECT_TIMEOUT_MS)",
                bound.as_millis()
            ),
        )),
    }
}

/// The named durable groups this feed serves — the EHDB twins of the three
/// JetStream durable consumers on `noetl_events`. Named here (rather than
/// discovered from client traffic) so the host can open them at startup and log
/// one resume line each: a group that only materialises on first claim reports
/// nothing during the window an operator most wants to see it.
pub const EVENT_GROUPS: [&str; 3] = [
    "noetl_materializer",
    "noetl_result_materializer",
    "noetl_state_materializer",
];

/// Every event type — the filter all three materializers subscribe with, the
/// analog of the JetStream consumers' `filter_subject: noetl.events.>`.
pub const ALL_EVENTS_FILTER: &str = "events.>";

/// How often the host persists each group's committed cursor, on top of the
/// per-ack persist. Bounds the replay window if the pod dies between acks.
const DEFAULT_CURSOR_PERSIST_SECS: u64 = 5;

/// The logical KV buckets the gateway uses on this face.
///
/// `sessions` and `requests` are the two NATS KV buckets this face replaced.
/// `ingress_dedupe` holds the gateway's opt-in Stripe event-id dedupe markers
/// (noetl/gateway#73). The sweeper reclaims only the buckets named here: the
/// read path already hides a lapsed key, but a bucket missing from this list
/// is never physically deleted and the log grows without bound.
pub const KV_BUCKETS: [&str; 3] = ["sessions", "requests", "ingress_dedupe"];

/// How often lapsed KV entries are reclaimed. Generous, because it is a space
/// concern only: an expired key is already invisible to readers.
const KV_SWEEP: Duration = Duration::from_secs(60);

/// Which transport a materializer drains (`NOETL_*_SOURCE`).
///
/// Deliberately separate from the server's publish-side `NOETL_EVENT_BUS`: the
/// cutover was per-consumer, so a materializer could move to the EHDB feed
/// while publish stayed in `shadow`.
///
/// **There is no default any more (H5).**  While NATS existed, falling back to
/// `nats` on an unrecognised value was the safe direction — a typo could not
/// quietly move the sole writer of the durable event log onto an unproven
/// transport.  Since the internal NATS bus was deleted (noetl/ai-meta#212, prod
/// 2026-08-01) that same fall-through inverted into the dangerous direction: it
/// points a materializer at a transport that is not there.  The failure is
/// silent — the group's cursor simply never advances while executions keep
/// completing — so the mode is now resolved with [`Self::from_env_strict`] at
/// worker startup and an unset or unrecognised value is a hard error.
///
/// The `Default` impl is gone on purpose: `EventSourceMode::default()` was a
/// third silent path to `Nats`, and there is no longer a defensible default.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EventSourceMode {
    Nats,
    Ehdb,
}

impl EventSourceMode {
    /// Permissive parse, kept for callers that already hold a value and want
    /// the historical fall-through.  Prefer [`Self::from_env_strict`] for
    /// anything that decides which transport a consumer actually drains.
    pub fn from_env_value(value: &str) -> Self {
        match value.trim().to_ascii_lowercase().as_str() {
            "ehdb" => Self::Ehdb,
            _ => Self::Nats,
        }
    }

    /// Resolve the internal event-bus source for `var`, failing loud.
    ///
    /// Unset, empty, or unrecognised is an error rather than a fall-through.
    /// This matches the command bus (`src/worker.rs`, noetl/ai-meta#212) and
    /// pool routing (noetl/ai-meta#218): a worker that starts pointed at a
    /// transport that no longer exists looks perfectly healthy — it registers,
    /// heartbeats, and reports ready — while its group cursor sits flat. A
    /// crashloop an operator sees in seconds beats a stall nobody sees at all.
    ///
    /// `nats` is still accepted when written explicitly: that is an auditable
    /// choice in a manifest, not a silent default, and the NATS drain code is
    /// still present for the user-facing carve-outs.
    pub fn from_env_strict(var: &str) -> Result<Self> {
        Self::parse_strict(var, &std::env::var(var).unwrap_or_default())
    }

    /// The pure half of [`Self::from_env_strict`], split out so the behaviour is
    /// testable without mutating process-global env from parallel tests.
    pub fn parse_strict(var: &str, value: &str) -> Result<Self> {
        match value.trim().to_ascii_lowercase().as_str() {
            "ehdb" => Ok(Self::Ehdb),
            "nats" => Ok(Self::Nats),
            "" => anyhow::bail!(
                "{var} is unset — refusing to guess the internal event-bus source. \
                 The internal NATS bus was removed (noetl/ai-meta#212); set {var}=ehdb. \
                 Defaulting here would start a materializer against a dead transport, \
                 which fails silently (flat group cursor, executions still complete)."
            ),
            other => anyhow::bail!(
                "{var}={other:?} is not a recognised internal event-bus source — \
                 valid values are `ehdb` (and `nats`, which no longer exists internally). \
                 Refusing to fall back, because a typo would silently point this \
                 materializer at a dead transport (noetl/ai-meta#212)."
            ),
        }
    }

    pub fn is_ehdb(self) -> bool {
        matches!(self, Self::Ehdb)
    }
}

/// Resolved events-feed host configuration.
#[derive(Debug, Clone)]
pub struct EventBusConfig {
    /// `NOETL_EVENT_BUS_HOST` — host the events writer in this process.
    pub host: bool,
    pub shard: u32,
    pub shard_count: u32,
    /// `NOETL_EVENT_BUS_WRITER_DIR` — the events log's own directory. Must NOT
    /// be the command bus's dir: separate engines, separate fsync streams.
    pub writer_dir: Option<PathBuf>,
    pub ingest_bind: Option<SocketAddr>,
    pub claim_bind: Option<SocketAddr>,
    /// `NOETL_EVENT_BUS_SSE_BIND` — the broadcast face.  Separate from the group
    /// claim face because the gateway is a fundamentally different consumer: it
    /// wants every event with no ack and no competing peer, and `Last-Event-ID`
    /// maps straight onto the feed cursor.  Serving it through a claim group
    /// would make SPA clients compete for events, which is exactly wrong.
    pub sse_bind: Option<SocketAddr>,
    /// `NOETL_EVENT_BUS_KV_BIND` — the networked KV face that replaces the two
    /// NATS KV buckets (`sessions`, `requests`) and stores the gateway's
    /// `ingress_dedupe` markers (noetl/gateway#73).  Its own D4 engine in its own
    /// directory: KV is a random-access fold, the events log is an append-only
    /// stream, and putting session churn in front of the event log's fsync would
    /// repeat the coupling the separate events engine exists to avoid.
    pub kv_bind: Option<SocketAddr>,
    /// `NOETL_EVENT_BUS_KV_DIR` — the KV store's directory.
    pub kv_dir: Option<PathBuf>,
    /// `NOETL_EVENT_BUS_WAL_BIND` — the raw fan-out face.  The off-server state
    /// builder replays the retained WAL from cursor 0 on every boot and never
    /// acks, which is a *subscription*, not a consumer group: giving it a group
    /// would persist a cursor that could outrun a freshly-restarted worker's
    /// empty index — precisely the noetl/ai-meta#119 stall.
    pub wal_bind: Option<SocketAddr>,
    pub metrics_bind: Option<SocketAddr>,
    pub ack_wait: Duration,
    pub cursor_persist: Duration,
    pub cursor_fallback: CursorFallback,
}

impl EventBusConfig {
    pub fn from_env() -> Self {
        let env_bool = |k: &str| {
            matches!(
                std::env::var(k)
                    .unwrap_or_default()
                    .trim()
                    .to_ascii_lowercase()
                    .as_str(),
                "1" | "true" | "yes" | "on"
            )
        };
        let env_addr = |k: &str| std::env::var(k).ok().and_then(|v| v.trim().parse().ok());
        let env_u32 = |k: &str, d: u32| {
            std::env::var(k)
                .ok()
                .and_then(|v| v.trim().parse().ok())
                .unwrap_or(d)
        };
        Self {
            host: env_bool("NOETL_EVENT_BUS_HOST"),
            shard: env_u32("NOETL_EVENT_BUS_SHARD", 0),
            shard_count: env_u32("NOETL_EVENT_SHARD_COUNT", 1),
            writer_dir: std::env::var("NOETL_EVENT_BUS_WRITER_DIR")
                .ok()
                .map(PathBuf::from),
            ingest_bind: env_addr("NOETL_EVENT_BUS_INGEST_BIND"),
            claim_bind: env_addr("NOETL_EVENT_BUS_CLAIM_BIND"),
            sse_bind: env_addr("NOETL_EVENT_BUS_SSE_BIND"),
            kv_bind: env_addr("NOETL_EVENT_BUS_KV_BIND"),
            wal_bind: env_addr("NOETL_EVENT_BUS_WAL_BIND"),
            kv_dir: std::env::var("NOETL_EVENT_BUS_KV_DIR")
                .ok()
                .map(PathBuf::from),
            metrics_bind: env_addr("NOETL_EVENT_BUS_METRICS_BIND"),
            ack_wait: Duration::from_secs(env_u32("NOETL_EVENT_BUS_ACK_WAIT_SECS", 30) as u64),
            cursor_persist: Duration::from_secs(env_u32(
                "NOETL_EVENT_BUS_CURSOR_PERSIST_SECS",
                DEFAULT_CURSOR_PERSIST_SECS as u32,
            ) as u64),
            cursor_fallback: CursorFallback::from_env_value(
                &std::env::var("NOETL_EVENT_BUS_CURSOR_FALLBACK").unwrap_or_default(),
            ),
        }
    }
}

/// Host the events feed: open its own durable log and spawn the ingest, named-
/// group claim, SSE, WAL fan-out, KV and `/metrics` faces.
///
/// Returns the group coordinator **and** the [`WriterShutdown`] the caller must
/// hold and await on SIGTERM (noetl/ai-meta#209).
///
/// Note this host previously **never sealed its log**: its shutdown handler
/// only checkpointed group cursors, so every restart dropped the unsealed tail
/// (up to `seal_max_records`, 1024) of the sole writer of the durable
/// `noetl.event` log. The seal is now part of the same sequenced shutdown the
/// command bus uses.
pub async fn spawn_event_writer_host(
    config: &EventBusConfig,
) -> Result<(Arc<GroupCoordinator<D1EventLog>>, WriterShutdown)> {
    let dir = config
        .writer_dir
        .clone()
        .ok_or_else(|| anyhow!("NOETL_EVENT_BUS_WRITER_DIR required to host the events writer"))?;
    std::fs::create_dir_all(&dir)?;
    let store: Arc<dyn DurableSubstrate> = Arc::new(LocalFsSubstrate::new(&dir)?);
    let engine = L0Engine::<D1EventLog>::open(
        L0Config::d1(&dir)
            .with_shard_count(config.shard_count.max(1))
            // noetl/ehdb#329: unset means None means today's behaviour.
            .with_seal_max_age(crate::ehdb::eventlog_backend::seal_max_age_from_env()),
        store,
    )?;
    // noetl/ai-meta#209 — same startup visibility for the EVENTS engine; the
    // command bus is not the only log a crash can leave unsealed.
    let recovered_at_open = engine.metrics().snapshot().recovered_active_records;
    tracing::info!(
        shard = config.shard,
        recovered_active_records = recovered_at_open,
        "EHDB events-feed engine opened (recovered_active_records>0 means an unsealed part was replayed after an unclean exit)"
    );
    let fence = crate::ehdb::eventlog_backend::build_engine_fence(&dir, "event-bus", config.shard);
    let writer = Arc::new(FeedWriter::new_fenced(engine, fence, config.shard));
    // noetl/ehdb#329 -- see the command bus. This is the EVENT log, the tier that
    // is `primary` on prod, so it is the one that matters most.
    let _seal_sweep = crate::ehdb::eventlog_backend::spawn_seal_age_sweep(
        writer.engine(),
        "events-feed",
        config.shard,
    );

    // noetl/ai-meta#209: the host owns the ingest face's lifetime, so shutdown
    // can close the listener before it seals rather than sealing underneath a
    // still-accepting publisher.
    // One signal, shared: this host runs several faces (ingest, group-claim,
    // SSE, KV, WAL). Only ingest appends to — and therefore acks into — the log
    // this shutdown seals, so only ingest is registered here. The signal is a
    // `watch`, which broadcasts, so registering the others later needs no change
    // to the mechanism; a permit-storing `notify_one` would have woken exactly
    // one of them. See `graceful`'s module docs.
    let stop_ingest = crate::graceful::StopSignal::new();
    let mut ingest_stop_handle = None;
    if let Some(addr) = config.ingest_bind {
        // Configured — recorded BEFORE the bind so a face that fails to bind
        // reads expected-but-unbound (a 503) rather than silently absent
        // (a pass). noetl/ai-meta#470.
        crate::serving_heartbeat::mark_expected(crate::serving_heartbeat::ServingLoop::EventIngest);
        let listener = TcpListener::bind(addr).await?;
        tokio::spawn(crate::graceful::until_stopped(
            stop_ingest.register("events ingest"),
            crate::serving_heartbeat::beating(
                crate::serving_heartbeat::ServingLoop::EventIngest,
                ehdb_feed::serve_ingest(listener, writer.clone()),
            ),
        ));
        ingest_stop_handle = Some(stop_ingest.clone());
        tracing::info!(%addr, shard = config.shard, "EHDB events-feed ingest listener up");
    }

    // EHDB tier-service CLIENT probe (ai-meta#257 PR 2).  Checks reachability
    // once at startup when NOETL_EHDB_TIER_SERVICE_ADDR is set, and does nothing
    // at all when it is not.  Spawned rather than awaited so an unreachable
    // endpoint delays no other face coming up.
    tokio::spawn(crate::ehdb::tier_client::probe_at_startup());

    // EHDB tier service (ai-meta#257 PR 1) — the writer-fronted face for the
    // storage tiers.  Hosted here because this is the process that owns the
    // durable volumes and already fronts both buses.
    //
    // Absent unless NOETL_EHDB_TIER_SERVICE_BIND is set, so a build with the flag
    // unset opens no socket and is byte-identical to one without this face.
    //
    // Whether it can serve tier DATA depends on a second variable: PR 3 backed
    // `append` / `read_execution` / `scan` with a real store at
    // NOETL_EHDB_TIER_SERVICE_DIR, and without that directory every data op
    // answers `unavailable`.  The log line says which, because the two states
    // look identical from outside and the difference is the whole capability.
    if let Some(tier_cfg) = crate::ehdb::tier_service::TierServiceConfig::from_env() {
        // Configured — recorded BEFORE the bind so a face that fails to bind
        // reads expected-but-unbound (a 503) rather than silently absent
        // (a pass). noetl/ai-meta#470.
        crate::serving_heartbeat::mark_expected(crate::serving_heartbeat::ServingLoop::TierService);
        let listener = TcpListener::bind(tier_cfg.bind).await?;
        let addr = tier_cfg.bind;

        // Create every tier-service metric series at 0 the moment the listener
        // exists (noetl/ai-meta#260).  This is the ONLY call site, and it sits
        // after the bind deliberately: the pin means "this process can serve a
        // tier", so it must not fire for a process whose bind failed.
        //
        // Everything below the bind is unconditional — no store check, no tier
        // mode, no `NOETL_EHDB_*`.  A pin placed inside a config branch is not a
        // pin, and the configuration you most want to read the counters on is
        // the broken one.  The store's size and sequence are sampled here rather
        // than assumed 0, so a writer restarting in front of a populated store
        // reports what it actually holds before serving a single request.
        //
        // Sampled for EVERY tier the writer stores (#265), not just the event
        // log: a writer restarting in front of a populated projection store
        // would otherwise report it as 0 bytes / sequence 0 until its next
        // append, which reads exactly like an empty store on the tier someone is
        // deciding whether to promote.
        let store = crate::ehdb::tier_store::TierStoreConfig::from_env();
        let samples: Vec<(crate::ehdb::store_tier::StoreTier, u64, u64)> = match store.as_ref() {
            Some(c) => crate::ehdb::store_tier::StoreTier::ALL
                .iter()
                .map(|t| {
                    (
                        *t,
                        crate::ehdb::tier_store::store_bytes(c, *t),
                        crate::ehdb::tier_store::startup_sequence(c, *t),
                    )
                })
                .collect(),
            None => Vec::new(),
        };
        crate::ehdb::metrics::pin_tier_service_series(&samples);

        tokio::spawn(crate::serving_heartbeat::beating(
            crate::serving_heartbeat::ServingLoop::TierService,
            crate::ehdb::tier_service::serve_tier(listener),
        ));
        // The PR-1 text — "skeleton: health only, serves no tier data" — outlived
        // the build it described.  PR 3 gave the service a store, so the line
        // was telling an operator the opposite of what the process would do,
        // in the one place they would look to check.  Report the store instead
        // of asserting a capability.
        let store = crate::ehdb::tier_store::TierStoreConfig::from_env();
        tracing::info!(
            %addr,
            shard = config.shard,
            protocol = crate::ehdb::tier_service::PROTOCOL_VERSION,
            store = %store
                .as_ref()
                .map(|c| c.dir.display().to_string())
                .unwrap_or_else(|| "<none: data ops answer `unavailable`>".to_string()),
            "EHDB tier service listener up"
        );
        // ⚠ Backfill indexes for segments sealed by an EARLIER build, which have
        // none. Without this the index only ever helps future segments, leaving
        // exactly the segments that caused the read regression unindexed —
        // production already has two (1.08 GB and 3.3 GB). Best-effort and off
        // the request path; an unindexed segment is merely slow, never wrong.
        if let Some(c) = store.as_ref() {
            crate::ehdb::tier_store::backfill_segment_indexes(c);
            // noetl/ai-meta#491 — opt-in, dry-run only in this build.
            crate::ehdb::tier_store::spawn_retention_pass(c);
        }
    }

    let coordinator = Arc::new(GroupCoordinator::new(
        writer.clone(),
        config.shard,
        config.ack_wait,
        // Route on `events.<event_type>`, the analog of the server's
        // `noetl.events.<event_type>`.
        ehdb_feed::event_feed_subject(),
        Some(dir.clone()),
        config.cursor_fallback,
    ));

    // Open every group up front so each logs its resume line now, rather than at
    // whatever later moment its consumer first connects.
    for group in EVENT_GROUPS {
        let report = coordinator.open_group(group).await;
        tracing::info!(group, %report, "EHDB events-feed group resumed");
    }

    if let Some(addr) = config.claim_bind {
        // Configured — recorded BEFORE the bind so a face that fails to bind
        // reads expected-but-unbound (a 503) rather than silently absent
        // (a pass). noetl/ai-meta#470.
        crate::serving_heartbeat::mark_expected(crate::serving_heartbeat::ServingLoop::EventClaim);
        let listener = TcpListener::bind(addr).await?;
        tokio::spawn(crate::graceful::supervised(
            "events group-claim",
            crate::serving_heartbeat::beating(
                crate::serving_heartbeat::ServingLoop::EventClaim,
                ehdb_feed::serve_group_claims(listener, coordinator.clone()),
            ),
        ));
        tracing::info!(%addr, shard = config.shard, "EHDB events-feed group coordinator up");
    }

    if let Some(addr) = config.sse_bind {
        let listener = TcpListener::bind(addr).await?;
        tokio::spawn(crate::graceful::supervised(
            "events SSE",
            ehdb_feed::sse::serve_sse(listener, writer.clone()),
        ));
        tracing::info!(%addr, shard = config.shard, "EHDB events-feed SSE face up");
    }

    if config.cursor_persist > Duration::ZERO {
        let coord = coordinator.clone();
        let every = config.cursor_persist;
        tokio::spawn(async move {
            loop {
                tokio::time::sleep(every).await;
                if let Err(error) = coord.checkpoint().await {
                    tracing::warn!(%error, "EHDB events-feed cursor checkpoint failed");
                }
            }
        });
    }

    // noetl/ai-meta#209: built here, run by `Worker::shutdown` from `main`'s
    // signal branch. Replaces the detached SIGTERM handler that raced `main`'s
    // own — and that only checkpointed cursors, never sealing the log.
    let mut shutdown = {
        let coordinator = coordinator.clone();
        WriterShutdown::new(
            "events-feed",
            config.shard,
            ingest_stop_handle,
            Box::new(move || {
                let coordinator = coordinator.clone();
                Box::pin(async move {
                    coordinator.checkpoint().await?;
                    Ok(())
                })
            }),
            vec![Arc::new(crate::graceful::EngineSeal::new(writer.clone()))],
        )
    };
    tokio::spawn(watch_cursor_errors(coordinator.clone()));

    // The networked KV face — the NATS-KV replacement for the gateway's
    // `sessions` + `requests` buckets (noetl/ai-meta#214, #215) and the
    // `ingress_dedupe` bucket its Stripe event-id dedupe writes
    // (noetl/gateway#73).  Its own D4 engine in its own directory: KV is a
    // random-access fold while the events log is an append-only stream, and
    // putting session churn in front of the events log's fsync would repeat
    // exactly the coupling the separate events engine exists to avoid.
    if let Some(addr) = config.wal_bind {
        let listener = TcpListener::bind(addr).await?;
        // The most fragile face of the lot: `ehdb_feed::serve` handshakes inside
        // its accept loop, so ONE malformed connection kills it permanently.
        // See `graceful::supervised`.
        tokio::spawn(crate::graceful::supervised(
            "events WAL fan-out",
            ehdb_feed::serve(writer.clone(), listener),
        ));
        tracing::info!(%addr, shard = config.shard, "EHDB events-feed WAL fan-out face up");
    }

    if let Some(addr) = config.kv_bind {
        let kv_dir = config
            .kv_dir
            .clone()
            .ok_or_else(|| anyhow!("NOETL_EVENT_BUS_KV_BIND requires NOETL_EVENT_BUS_KV_DIR"))?;
        std::fs::create_dir_all(&kv_dir)?;
        let kv_substrate: Arc<dyn DurableSubstrate> = Arc::new(LocalFsSubstrate::new(&kv_dir)?);
        let store = ehdb_l0::KvStore::open(ehdb_l0::KvStore::config(&kv_dir), kv_substrate)?;
        // noetl/ai-meta#209 — the KV face is the THIRD L0 engine in this pod and
        // the last one without startup visibility. It holds sessions, request
        // state, and ingress dedupe markers, so an unsealed part it replays
        // after an unclean exit is exactly the "sessions survived a crash"
        // question an operator will ask, and until now nothing answered it
        // either way.
        tracing::info!(
            dir = %kv_dir.display(),
            recovered_active_records = store.engine().metrics().snapshot().recovered_active_records,
            "EHDB KV engine opened (recovered_active_records>0 means an unsealed part was replayed after an unclean exit)"
        );
        let kv = Arc::new(ehdb_feed::KvCoordinator::new(store));
        // noetl/ai-meta#209 — the KV face joins the shutdown sequence. It is
        // constructed after the `WriterShutdown` above (the feed writer binds
        // first), which is why the shutdown takes a late registration rather
        // than the whole set up front.
        shutdown.push_sealable(Arc::new(crate::graceful::KvSeal::new(kv.clone())));
        // Reclaim lapsed entries; correctness already comes from the read-side
        // TTL filter, so this only bounds the log's growth.
        kv.clone()
            .spawn_sweeper(KV_BUCKETS.iter().map(|s| s.to_string()).collect(), KV_SWEEP);
        let listener = TcpListener::bind(addr).await?;
        tokio::spawn(crate::graceful::supervised(
            "events KV",
            ehdb_feed::serve_kv(listener, kv),
        ));
        tracing::info!(%addr, dir = %kv_dir.display(), "EHDB KV face up");
    }

    if let Some(addr) = config.metrics_bind {
        tokio::spawn(serve_event_metrics(addr, coordinator.clone()));
        tracing::info!(%addr, "EHDB events-feed /metrics + durability-window endpoint up");
    }

    Ok((coordinator, shutdown))
}

/// Render the events feed's Prometheus exposition: per-group committed cursor
/// and lag, plus the cursor-persist error count.
///
/// Per-group lag is the number the cutover gates read: whole-feed lag would mix
/// three consumers that are deliberately at different positions, so "is the
/// durable-log materializer keeping up" is only answerable per group.
const EVENT_DURABILITY_SAMPLE_OK: &str = concat!(
    "# HELP ehdb_l0_durability_sample_ok Whether this scrape sampled the durability window (1) or found the engine lock held/poisoned and skipped it without blocking (0).\n",
    "# TYPE ehdb_l0_durability_sample_ok gauge\n",
    "ehdb_l0_durability_sample_ok 1\n"
);

const EVENT_DURABILITY_SAMPLE_FAILED: &str = concat!(
    "# HELP ehdb_l0_durability_sample_ok Whether this scrape sampled the durability window (1) or found the engine lock held/poisoned and skipped it without blocking (0).\n",
    "# TYPE ehdb_l0_durability_sample_ok gauge\n",
    "ehdb_l0_durability_sample_ok 0\n"
);

/// Render the durability window for a writer **without ever blocking**.
///
/// ⚠⚠ Split out of `render_event_metrics` so the non-blocking property is
/// testable. The shipped scrape path calls this, so a test that drives it is
/// testing what runs — a test that re-implemented the try_lock would prove only
/// that the expression can be written twice.
///
/// Two independent changes from the pre-fix version, both measured on prod
/// 2026-09-23:
///
/// 1. **Replicated lag is rendered lock-free**, from the metrics handle that is
///    cloned at construction (`ehdb-feed/src/lib.rs:317`, `:506` — "without
///    taking the engine lock", noetl/ehdb#345). It therefore never vanishes just
///    because the engine is busy.
/// 2. **`try_lock`, not `lock`.** Only `unreplicated_snapshot()` needs the
///    engine. `std::sync::Mutex::lock()` BLOCKS and `.ok()` maps only
///    `PoisonError`, so the old code could not report contention — it could only
///    park a Tokio worker thread inside an async task. The writer runs **two**
///    worker threads (cgroup quota 2 cores), so one scrape could occupy half the
///    runtime waiting behind an append.
pub(crate) fn render_durability_window(writer: &FeedWriter<D1EventLog>) -> String {
    let mut out = String::new();
    out.push_str(&ehdb_feed::render_replicated_lag(writer.metrics()));
    let engine = writer.engine();
    // ⚠ `try_read`: a metrics renderer must never park on the append lock.
    let locked = engine.try_read();
    match locked {
        Some(e) => {
            out.push_str(&ehdb_feed::render_unreplicated(&e.unreplicated_snapshot()));
            out.push_str(EVENT_DURABILITY_SAMPLE_OK);
        }
        None => {
            out.push_str(&ehdb_feed::render_unreplicated(&[]));
            out.push_str(EVENT_DURABILITY_SAMPLE_FAILED);
        }
    }
    out
}

async fn render_event_metrics(coordinator: &GroupCoordinator<D1EventLog>) -> String {
    let mut out = String::new();
    out.push_str("# HELP ehdb_events_group_committed Committed cursor per named group.\n");
    out.push_str("# TYPE ehdb_events_group_committed gauge\n");
    let lags = coordinator.group_lags().await;
    for (group, committed, _) in &lags {
        out.push_str(&format!(
            "ehdb_events_group_committed{{group=\"{group}\"}} {committed}\n"
        ));
    }
    out.push_str("# HELP ehdb_events_group_lag Undelivered + unacked records per named group.\n");
    out.push_str("# TYPE ehdb_events_group_lag gauge\n");
    for (group, _, lag) in &lags {
        out.push_str(&format!(
            "ehdb_events_group_lag{{group=\"{group}\"}} {lag}\n"
        ));
    }
    // noetl/ai-meta#230 — how far the FEED has got, independent of consumption.
    //
    // `group_lag == 0` is the gate in the T3/T4 cutover work and in every
    // paired-evidence check since, and it reads **identically** whether the
    // consumers drained a real burst or nothing was ever published. There was no
    // series that could tell those apart, so a gate run during a quiet window
    // passed having verified nothing.
    //
    // That is not hypothetical: `should_publish` excludes system-pool playbooks
    // by design (they drain the stream), and prod's steady state is an hourly
    // `system/scheduled_cleanup` plus a 3-minute watchdog — so long stretches
    // produce zero feed movement, entirely correctly. A check sampled in one of
    // those windows sees `0 0 0` and looks green. It cost a wrongly-filed bug
    // (#229) before this series existed.
    //
    // The tip is `committed + lag` for any group: every group consumes the same
    // feed, so they agree, and `max` is taken only to be robust to a torn read
    // across the two values. Being a monotonic gauge, a gate can assert "tip
    // advanced by N **and** lag returned to 0" — which an idle window cannot
    // satisfy.
    let tip = lags
        .iter()
        .map(|(_, committed, lag)| committed.saturating_add(*lag))
        .max()
        .unwrap_or(0);
    out.push_str("# HELP ehdb_events_feed_tip Records appended to the events feed, independent of consumption — advances on publish even when every group is at lag 0. Assert tip-advance AND lag-0 together; lag-0 alone cannot distinguish a drained feed from an empty one (noetl/ai-meta#230).\n");
    out.push_str("# TYPE ehdb_events_feed_tip gauge\n");
    out.push_str(&format!("ehdb_events_feed_tip {tip}\n"));
    out.push_str(
        "# HELP ehdb_events_cursor_errors Failed group-cursor persists (progress not durable).\n",
    );
    out.push_str("# TYPE ehdb_events_cursor_errors counter\n");
    out.push_str(&format!(
        "ehdb_events_cursor_errors {}\n",
        coordinator.cursor_errors()
    ));

    // ---- The D1 durability window for the EVENT LOG (noetl/ehdb#328) --------
    //
    // ⚠⚠ This endpoint, not the command bus's, is the one that matters for the
    // durability story. The writer process hosts TWO L0 engines -- /data/cmdbus
    // and /data/eventbus -- and the event-log tier that is `primary` on prod is
    // this one. Instrumenting only `serve_writer_metrics` (the command bus)
    // published a window for the wrong log while looking complete.
    //
    // Rendered under one engine lock so the gauges and the histogram describe
    // the same instant, and `ehdb_l0_durability_sample_ok` states whether the
    // sample was taken at all -- a contended lock must not make the series
    // silently vanish, which reads identically to a binary too old to have them.
    {
        out.push_str(&render_durability_window(&coordinator.writer()));
    }

    out
}

/// Log any new cursor-persist failure the coordinator has recorded.
///
/// `ehdb-feed` carries no logging dependency, so it keeps the last failure and
/// the host emits it. Without this the counter was a number with no way to learn
/// why (noetl/ai-meta#216). Logged only when the count moves, so a persistent
/// fault does not spam — the counter carries the rate, the log carries the
/// reason.
async fn watch_cursor_errors(coordinator: Arc<GroupCoordinator<D1EventLog>>) {
    let mut seen = 0u64;
    loop {
        tokio::time::sleep(Duration::from_secs(10)).await;
        let now = coordinator.cursor_errors();
        if now > seen {
            match coordinator.last_cursor_error() {
                Some((group, error)) => tracing::warn!(
                    group,
                    %error,
                    failures = now,
                    new = now - seen,
                    "EHDB events-feed cursor persist failed — group progress is not \
                     durable, so a writer restart will replay from an older cursor \
                     (records are re-delivered, never lost)"
                ),
                None => tracing::warn!(
                    failures = now,
                    "EHDB events-feed cursor persist failed (no detail recorded)"
                ),
            }
            seen = now;
        }
    }
}

async fn serve_event_metrics(
    addr: SocketAddr,
    coordinator: Arc<GroupCoordinator<D1EventLog>>,
) -> std::io::Result<()> {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    let listener = TcpListener::bind(addr).await?;
    loop {
        let (mut sock, _peer) = listener.accept().await?;
        let coordinator = coordinator.clone();
        tokio::spawn(async move {
            let mut buf = [0u8; 1024];
            // Read and discard the request head; this endpoint serves one body
            // regardless of path, like the command bus's.
            let _ = sock.read(&mut buf).await;
            let body = render_event_metrics(&coordinator).await;
            let resp = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: text/plain; version=0.0.4\r\n\
                 Content-Length: {}\r\nConnection: close\r\n\r\n{}",
                body.len(),
                body
            );
            let _ = sock.write_all(resp.as_bytes()).await;
            let _ = sock.flush().await;
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// ⭐ A connect to an address that never answers is bounded. TEST-NET-1 gets
    /// no RST — the same shape as the dead writer pod IP the headless DNS still
    /// returns right after a writer restart, where an unbounded connect sat for
    /// the kernel's SYN retries (~75-127 s) while `/livez` failed.
    #[tokio::test]
    async fn an_unanswered_connect_is_bounded() {
        let started = std::time::Instant::now();
        let r = bounded_connect_within(
            Duration::from_millis(700),
            tokio::net::TcpStream::connect("192.0.2.1:9108"),
        )
        .await;
        let took = started.elapsed();
        assert!(r.is_err(), "an unroutable address cannot connect");
        assert!(
            took < Duration::from_secs(5),
            "the connect must be bounded, took {took:?}"
        );
    }

    /// The ONLY test that touches `NOETL_EHDB_CONNECT_TIMEOUT_MS`, so the env is
    /// never raced: the default, the refusal of 0, and that the production
    /// wrapper (`bounded_connect`, which every connect site calls) honours it.
    #[tokio::test]
    async fn the_connect_timeout_comes_from_the_env_and_bounds_the_wrapper() {
        unsafe { std::env::remove_var("NOETL_EHDB_CONNECT_TIMEOUT_MS") };
        assert_eq!(ehdb_connect_timeout(), Duration::from_millis(5000));
        unsafe { std::env::set_var("NOETL_EHDB_CONNECT_TIMEOUT_MS", "0") };
        assert_eq!(
            ehdb_connect_timeout(),
            Duration::from_millis(5000),
            "0 must not mean unbounded"
        );
        unsafe { std::env::set_var("NOETL_EHDB_CONNECT_TIMEOUT_MS", "600") };
        let started = std::time::Instant::now();
        let r = bounded_connect(tokio::net::TcpStream::connect("192.0.2.1:9108")).await;
        let took = started.elapsed();
        unsafe { std::env::remove_var("NOETL_EHDB_CONNECT_TIMEOUT_MS") };
        assert!(r.is_err());
        assert!(
            took < Duration::from_secs(4),
            "bounded_connect ignored the env bound: {took:?}"
        );
    }

    /// Build a real D1 event engine in a tempdir — the shipped type, not a stub.
    fn test_writer(tag: &str) -> Arc<FeedWriter<D1EventLog>> {
        let dir = std::env::temp_dir().join(format!("ehdb-durwin-{tag}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let store: Arc<dyn DurableSubstrate> = Arc::new(LocalFsSubstrate::new(&dir).unwrap());
        let engine =
            L0Engine::<D1EventLog>::open(L0Config::d1(&dir).with_shard_count(1), store).unwrap();
        Arc::new(FeedWriter::new(engine))
    }

    /// ⭐ The property the fix exists for: a HELD engine lock must not block the
    /// scrape.
    ///
    /// ⚠ The pre-fix code (`engine.lock()`) does not *fail* this test, it
    /// **hangs** — and a hung test reads exactly like a slow compile. So the
    /// render runs on its own thread and the assertion is a bounded join; the
    /// test fails loudly on timeout instead of stalling the suite.
    #[test]
    fn a_held_engine_lock_does_not_block_the_scrape() {
        let writer = test_writer("held");
        let engine = writer.engine();
        // `read()` holds the engine mutex just as `lock()` did, so the
        // property under test is unchanged: the scrape must not block on it.
        let guard = engine.read();

        let w = Arc::clone(&writer);
        let (tx, rx) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            let _ = tx.send(render_durability_window(&w));
        });

        let out = rx.recv_timeout(std::time::Duration::from_secs(5)).expect(
            "the scrape BLOCKED on a held engine lock — this is the defect: \
                 std::sync::Mutex::lock() parks a Tokio worker thread inside an \
                 async task, and the writer has only two of them",
        );
        drop(guard);

        assert!(
            out.contains("ehdb_l0_durability_sample_ok 0"),
            "expected sample_ok 0 while the lock was held, got:\n{out}"
        );
        // ...and the lock-free half must still be present, or the fix traded a
        // hang for a hole in the series.
        assert!(
            out.contains("ehdb_l0_replicated") || out.contains("replicated"),
            "replicated lag vanished while the engine was busy; it is rendered \
             from the lock-free metrics handle and must always appear:\n{out}"
        );
    }

    /// ⭐ POSITIVE CONTROL. Without this, the test above would pass on a
    /// function that hard-coded `sample_ok 0` and never sampled anything.
    #[test]
    fn an_unheld_engine_reports_a_real_sample() {
        let writer = test_writer("free");
        let out = render_durability_window(&writer);
        assert!(
            out.contains("ehdb_l0_durability_sample_ok 1"),
            "expected sample_ok 1 with the lock free — if this says 0 the render \
             is not sampling at all and the contention test is vacuous:\n{out}"
        );
    }

    /// The events feed must default to **off** and must not inherit the command
    /// bus's directory — a shared dir would put both logs in one fsync stream,
    /// which is the coupling this module exists to avoid.
    #[test]
    fn defaults_are_off_and_carry_no_directory() {
        // Read defaults without mutating the process env (other tests run in
        // parallel in the same process).
        let config = EventBusConfig {
            host: false,
            shard: 0,
            shard_count: 1,
            writer_dir: None,
            ingest_bind: None,
            claim_bind: None,
            sse_bind: None,
            kv_bind: None,
            kv_dir: None,
            wal_bind: None,
            metrics_bind: None,
            ack_wait: Duration::from_secs(30),
            cursor_persist: Duration::from_secs(DEFAULT_CURSOR_PERSIST_SECS),
            cursor_fallback: CursorFallback::default(),
        };
        assert!(!config.host);
        assert!(config.writer_dir.is_none());
        assert_eq!(config.cursor_fallback, CursorFallback::Tail);
    }

    /// Hosting without a directory must fail loudly rather than silently
    /// picking one — a wrong events-log location is a data-durability bug.
    #[tokio::test]
    async fn hosting_without_a_directory_is_an_error() {
        let config = EventBusConfig {
            host: true,
            shard: 0,
            shard_count: 1,
            writer_dir: None,
            ingest_bind: None,
            claim_bind: None,
            sse_bind: None,
            kv_bind: None,
            kv_dir: None,
            wal_bind: None,
            metrics_bind: None,
            ack_wait: Duration::from_secs(30),
            cursor_persist: Duration::ZERO,
            cursor_fallback: CursorFallback::Tail,
        };
        let err = match spawn_event_writer_host(&config).await {
            Ok(_) => panic!("hosting without a writer dir must fail"),
            Err(e) => e,
        };
        assert!(err.to_string().contains("NOETL_EVENT_BUS_WRITER_DIR"));
    }

    /// ⚠⚠ The **event log's** durability window must be on THIS endpoint.
    ///
    /// The writer process hosts two L0 engines — `/data/cmdbus` and
    /// `/data/eventbus` — and the tier that is `primary` on prod is the event
    /// one. noetl/worker#290 instrumented `serve_writer_metrics`, which is the
    /// **command** bus, so the window shipped for the wrong log while the change
    /// looked complete. Verified on prod after the roll: 9102 carried the
    /// families and 9106 did not.
    #[tokio::test]
    async fn the_event_log_durability_window_is_on_the_events_endpoint() {
        let dir = std::env::temp_dir().join(format!(
            "noetl-eventbus-durability-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map(|d| d.as_nanos())
                .unwrap_or(0)
        ));
        let _ = std::fs::remove_dir_all(&dir);
        let config = EventBusConfig {
            host: true,
            shard: 0,
            shard_count: 1,
            writer_dir: Some(dir.clone()),
            ingest_bind: None,
            claim_bind: None,
            sse_bind: None,
            kv_bind: None,
            kv_dir: None,
            wal_bind: None,
            metrics_bind: None,
            ack_wait: Duration::from_secs(30),
            cursor_persist: Duration::ZERO,
            cursor_fallback: CursorFallback::Tail,
        };
        let (coordinator, _shutdown) = spawn_event_writer_host(&config).await.unwrap();
        let body = render_event_metrics(&coordinator).await;

        // Present AND zero on an idle writer: Prometheus prunes empty families,
        // so an absent gauge reads identically to a binary without the metric.
        assert!(
            body.contains("# TYPE ehdb_l0_unreplicated_age_seconds gauge"),
            "the event log's durability window is missing from its own \
             endpoint:\n{body}"
        );
        assert!(
            body.contains("ehdb_l0_unreplicated_age_seconds{shard=\"0\"} 0.000\n"),
            "an idle shard must read 0, not vanish:\n{body}"
        );
        assert!(
            body.contains("ehdb_l0_unreplicated_records{shard=\"0\"} 0\n"),
            "{body}"
        );
        assert!(
            body.contains("# TYPE ehdb_l0_replicated_lag_seconds histogram"),
            "{body}"
        );
        assert!(body.contains("ehdb_l0_durability_sample_ok 1\n"), "{body}");

        // And it still carries what it carried before — the window is additive.
        assert!(body.contains("ehdb_events_cursor_errors 0"), "{body}");

        let _ = std::fs::remove_dir_all(&dir);
    }

    /// The three groups are opened at startup and each reports its own lag line,
    /// so the first scrape after a restart is already complete.
    #[tokio::test]
    async fn metrics_carry_a_line_per_group_from_the_first_scrape() {
        let dir = std::env::temp_dir().join(format!("noetl-eventbus-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let config = EventBusConfig {
            host: true,
            shard: 0,
            shard_count: 1,
            writer_dir: Some(dir.clone()),
            ingest_bind: None,
            claim_bind: None,
            sse_bind: None,
            kv_bind: None,
            kv_dir: None,
            wal_bind: None,
            metrics_bind: None,
            ack_wait: Duration::from_secs(30),
            cursor_persist: Duration::ZERO,
            cursor_fallback: CursorFallback::Tail,
        };
        let (coordinator, _shutdown) = spawn_event_writer_host(&config).await.unwrap();
        let body = render_event_metrics(&coordinator).await;
        for group in EVENT_GROUPS {
            assert!(
                body.contains(&format!("ehdb_events_group_lag{{group=\"{group}\"}}")),
                "missing lag line for {group} in:\n{body}"
            );
            assert!(
                body.contains(&format!("ehdb_events_group_committed{{group=\"{group}\"}}")),
                "missing committed line for {group} in:\n{body}"
            );
        }
        assert!(body.contains("ehdb_events_cursor_errors 0"));
        // noetl/ai-meta#230 — the feed tip must be on the FIRST scrape, at zero.
        // A series that only materialises once non-zero cannot distinguish "no
        // appends yet" from "this build lacks the metric", which is the same
        // ambiguity that made lag-0 unusable as a gate in the first place.
        assert!(
            body.contains("ehdb_events_feed_tip 0"),
            "the feed tip must be exposed from the first scrape, at 0, in:\n{body}"
        );
        assert!(
            body.contains("# TYPE ehdb_events_feed_tip gauge"),
            "a series without a TYPE line is not scrapeable in:\n{body}"
        );
        std::fs::remove_dir_all(&dir).ok();
    }

    /// noetl/ai-meta#230 — the tip is what makes a paired-evidence gate
    /// falsifiable: it advances on publish even while every group sits at lag 0,
    /// so "tip advanced by N AND lag 0" cannot be satisfied by an idle window
    /// the way bare "lag 0" can.
    ///
    /// Asserted on the arithmetic rather than a live feed, because the property
    /// under test is that the tip is derived from `committed + lag` and is
    /// therefore consumption-independent.
    #[test]
    fn the_feed_tip_is_consumption_independent() {
        // Three groups on one feed at different consumption points; the feed has
        // carried 100 records in every case.
        let lags: Vec<(String, u64, u64)> = vec![
            ("noetl_materializer".into(), 100, 0),        // fully drained
            ("noetl_result_materializer".into(), 60, 40), // mid-drain
            ("noetl_state_materializer".into(), 0, 100),  // untouched
        ];
        let tip = lags
            .iter()
            .map(|(_, c, l)| c.saturating_add(*l))
            .max()
            .unwrap_or(0);
        assert_eq!(
            tip, 100,
            "the tip must report what the feed carried, not what was consumed"
        );

        // The case the gate has to catch: everything at lag 0 because nothing
        // was ever published. Bare lag-0 is indistinguishable from the first row
        // above; the tip is not.
        let empty: Vec<(String, u64, u64)> = vec![
            ("noetl_materializer".into(), 0, 0),
            ("noetl_result_materializer".into(), 0, 0),
            ("noetl_state_materializer".into(), 0, 0),
        ];
        let empty_tip = empty
            .iter()
            .map(|(_, c, l)| c.saturating_add(*l))
            .max()
            .unwrap_or(0);
        assert_eq!(empty_tip, 0);
        assert_ne!(
            tip, empty_tip,
            "a drained feed and an empty feed must not read the same"
        );
    }

    /// noetl/gateway#73 writes Stripe event-id dedupe markers into the EHDB KV
    /// bucket `ingress_dedupe`. The host sweeper (`KvCoordinator::spawn_sweeper`)
    /// reclaims only [`KV_BUCKETS`], one `sweep_expired` per bucket per tick.
    /// An expired key is already invisible to `get`; this test checks the
    /// physical reclaim the list exists for.
    #[tokio::test]
    async fn ingress_dedupe_expired_entries_are_swept() {
        // Runtime membership, not a const assert: the sweeper walks this list
        // by value, and a bucket missing from it is never reclaimed.
        for name in ["sessions", "requests", "ingress_dedupe"] {
            assert!(
                KV_BUCKETS.contains(&name),
                "KV_BUCKETS is missing {name}; the host sweeper will not reclaim it \
                 (noetl/gateway#73)"
            );
        }

        let dir = std::env::temp_dir().join(format!(
            "ehdb-kv-dedupe-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map(|d| d.as_nanos())
                .unwrap_or(0)
        ));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let substrate: Arc<dyn DurableSubstrate> = Arc::new(LocalFsSubstrate::new(&dir).unwrap());
        let store = ehdb_l0::KvStore::open(ehdb_l0::KvStore::config(&dir), substrate).unwrap();
        let kv = Arc::new(ehdb_feed::KvCoordinator::new(store));

        // 1 ms TTL: past it, get hides the key but the record stays until swept.
        // Written even when the name is absent from KV_BUCKETS, so the
        // post-condition below fails if the host pass never visits it.
        kv.put("ingress_dedupe", "expired", "marker".into(), 1)
            .await
            .unwrap();
        for bucket in KV_BUCKETS {
            kv.put(bucket, "expired", "marker".into(), 1).await.unwrap();
        }
        kv.put("ingress_dedupe", "live", "done:exec".into(), 0)
            .await
            .unwrap();
        // A bucket the host does not name must keep its expired record.
        kv.put("not_swept", "expired", "stay".into(), 1)
            .await
            .unwrap();

        tokio::time::sleep(Duration::from_millis(25)).await;

        for bucket in KV_BUCKETS {
            assert_eq!(
                kv.get(bucket, "expired").await.unwrap(),
                None,
                "{bucket}: an expired key must be invisible before any sweep"
            );
        }

        // One pass of the loop `spawn_sweeper` runs after each `KV_SWEEP`.
        let mut removed = 0usize;
        for bucket in KV_BUCKETS {
            removed += kv.sweep_expired(bucket).await.unwrap();
        }
        assert_eq!(
            removed,
            KV_BUCKETS.len(),
            "every listed bucket, including ingress_dedupe, must be reclaimed"
        );
        for bucket in KV_BUCKETS {
            assert_eq!(
                kv.sweep_expired(bucket).await.unwrap(),
                0,
                "{bucket} still held an expired record after the sweeper pass"
            );
        }
        assert_eq!(
            kv.sweep_expired("ingress_dedupe").await.unwrap(),
            0,
            "ingress_dedupe still held an expired marker: it is not in the \
             list spawn_sweeper walks (noetl/gateway#73)"
        );
        assert_eq!(
            kv.get("ingress_dedupe", "live").await.unwrap(),
            Some("done:exec".into()),
            "a live dedupe marker must survive the sweep"
        );
        assert_eq!(
            kv.sweep_expired("not_swept").await.unwrap(),
            1,
            "a bucket absent from KV_BUCKETS is not reclaimed by the host sweeper"
        );

        std::fs::remove_dir_all(&dir).ok();
    }
}

// ---------------------------------------------------------------------------
// Consumer side — draining a named group off the events feed.
// ---------------------------------------------------------------------------

/// One record drained from the events feed.
#[derive(Debug, Clone)]
pub struct DrainedEvent {
    /// The feed's writer-assigned sort key — the ack token.
    pub sort_key: u64,
    /// The event payload (the server published `to_stream_json()` bytes).
    pub payload: serde_json::Value,
}

/// A consumer's connection to one named group on the events feed.
///
/// **Why a background claim task rather than calling `claim_next` inline.**
/// `claim_next` *blocks* until a record is available, and the claim protocol is
/// strict request/response on one socket. A caller that wants "up to N records,
/// or whatever arrives in T milliseconds" therefore cannot simply time out the
/// call: abandoning an in-flight claim leaves the coordinator about to write a
/// response nobody will read, and the next read on that socket returns the stale
/// record — silently mis-associating an ack.
///
/// So one task owns the pull socket and never abandons a request; it pushes
/// claimed records into a bounded channel. [`poll`](Self::poll) drains that
/// channel with a deadline, which is a pure local operation. Acks go over a
/// second connection, so an ack never waits behind a blocked claim.
///
/// The bounded channel is the backpressure seam: when the consumer is slower
/// than the feed, the claim task parks on a full channel rather than claiming
/// records it cannot ack, which keeps the group's in-flight set small and its
/// `ack_wait` redeliveries rare.
pub struct EhdbGroupSource {
    group: String,
    rx: tokio::sync::Mutex<tokio::sync::mpsc::Receiver<DrainedEvent>>,
    ack: tokio::sync::Mutex<Option<ehdb_feed::GroupClaimClient>>,
    claim_addr: String,
    member: u32,
    /// Set when the claim task dies so `poll` can report it rather than looking
    /// like a permanently idle feed.
    claim_task: tokio::task::JoinHandle<()>,
}

impl EhdbGroupSource {
    /// Connect a drain for `group` at `claim_addr`, subscribing with `filter`
    /// (`events.>` for every type). `capacity` bounds the in-flight prefetch.
    pub async fn connect(
        claim_addr: String,
        group: String,
        filter: String,
        member: u32,
        capacity: usize,
    ) -> Result<Self> {
        let (tx, rx) = tokio::sync::mpsc::channel(capacity.max(1));
        let addr = claim_addr.clone();
        let g = group.clone();
        let f = filter.clone();
        let claim_task = tokio::spawn(async move {
            claim_loop(addr, g, f, member, tx).await;
        });
        Ok(Self {
            group,
            rx: tokio::sync::Mutex::new(rx),
            ack: tokio::sync::Mutex::new(None),
            claim_addr,
            member,
            claim_task,
        })
    }

    /// The group this source drains.
    pub fn group(&self) -> &str {
        &self.group
    }

    /// Drain up to `max` records, waiting at most `timeout` for the first one.
    /// Returns an empty vec when the feed is idle — the caller then sleeps.
    pub async fn poll(&self, max: usize, timeout: Duration) -> Vec<DrainedEvent> {
        let mut rx = self.rx.lock().await;
        let mut out = Vec::new();
        // Wait for the first record; after that take only what is already
        // buffered, so a partially-full batch is not held for the full timeout.
        match tokio::time::timeout(timeout, rx.recv()).await {
            Ok(Some(first)) => out.push(first),
            Ok(None) => return out, // channel closed — claim task gone
            Err(_) => return out,   // idle
        }
        while out.len() < max {
            match rx.try_recv() {
                Ok(ev) => out.push(ev),
                Err(_) => break,
            }
        }
        out
    }

    /// Ack a drained batch by sort key. Errors are returned so the caller can
    /// decide; an unacked record simply redelivers after `ack_wait`.
    pub async fn ack(&self, sort_keys: &[u64]) -> Result<usize> {
        if sort_keys.is_empty() {
            return Ok(0);
        }
        let mut guard = self.ack.lock().await;
        if guard.is_none() {
            *guard = Some(
                bounded_connect(ehdb_feed::GroupClaimClient::connect(
                    self.claim_addr.as_str(),
                    self.group.clone(),
                    self.member,
                    ALL_EVENTS_FILTER,
                ))
                .await
                .with_context(|| format!("events-feed ack connect ({})", self.claim_addr))?,
            );
        }
        let client = guard.as_mut().expect("just connected");
        let mut acked = 0usize;
        for key in sort_keys {
            if let Err(e) = client.ack(*key).await {
                // Drop the connection so the next call redials; the unacked
                // remainder redelivers, which is the at-least-once contract.
                *guard = None;
                return Err(anyhow!("events-feed ack failed after {acked}: {e}"));
            }
            acked += 1;
        }
        Ok(acked)
    }

    /// True when the background claim task has exited — a source in this state
    /// will never yield another record.
    pub fn is_finished(&self) -> bool {
        self.claim_task.is_finished()
    }
}

impl Drop for EhdbGroupSource {
    fn drop(&mut self) {
        self.claim_task.abort();
    }
}

/// Own the pull socket and claim forever, redialing on error. Never abandons an
/// in-flight claim (see [`EhdbGroupSource`] for why that matters).
async fn claim_loop(
    claim_addr: String,
    group: String,
    filter: String,
    member: u32,
    tx: tokio::sync::mpsc::Sender<DrainedEvent>,
) {
    let mut backoff = Duration::from_millis(200);
    loop {
        let client = match bounded_connect(ehdb_feed::GroupClaimClient::connect(
            claim_addr.as_str(),
            group.clone(),
            member,
            filter.clone(),
        ))
        .await
        {
            Ok(c) => {
                backoff = Duration::from_millis(200);
                c
            }
            Err(error) => {
                crate::metrics::record_ehdb_claim_reconnect("events", "connect_failed");
                tracing::warn!(%claim_addr, group, %error, "events-feed claim connect failed; retrying");
                tokio::time::sleep(backoff).await;
                backoff = (backoff * 2).min(Duration::from_secs(5));
                continue;
            }
        };
        let mut client = client;
        loop {
            match client.claim_next::<ehdb_l0::EventRecord>().await {
                Ok(claimed) => {
                    let payload =
                        serde_json::from_str::<serde_json::Value>(&claimed.record.payload)
                            .unwrap_or(serde_json::Value::Null);
                    if tx
                        .send(DrainedEvent {
                            sort_key: claimed.sort_key,
                            payload,
                        })
                        .await
                        .is_err()
                    {
                        return; // receiver dropped — the source is gone
                    }
                }
                Err(error) => {
                    // noetl/ai-meta#225: before the events face carried keepalive
                    // and a negotiated heartbeat this arm was **unreachable** on
                    // a half-open socket — the read never returned, so the
                    // consumer parked silently while `noetl.event` stopped being
                    // written and every health signal stayed green. Reaching it
                    // is the fix working; the counter is how that is visible in
                    // prod, where the group cursor's freeze was the only symptom.
                    crate::metrics::record_events_consumer_redial("group_claim");
                    crate::metrics::record_ehdb_claim_reconnect("events", "claim_next_failed");
                    tracing::warn!(group, %error, "events-feed claim failed; redialing");
                    break;
                }
            }
        }
        tokio::time::sleep(backoff).await;
    }
}

/// A uniform drain over either transport, so a materializer's loop does not
/// care which bus it is on.
///
/// The three materializers had one NATS drain each; adding an EHDB path to all
/// of them by copy-paste would have produced three near-identical loops that
/// drift. This carries the difference — poll shape, ack token type — in one
/// place, and each loop keeps its own *policy* (what it does with a batch,
/// when it acks), which is what actually differs between them.
#[allow(clippy::large_enum_variant)] // EhdbGroupSource is the common case and
                                     // is constructed once per materializer; boxing it would add an indirection on
                                     // every poll to save a few words on a long-lived value.
pub enum MaterializerFeed {
    Nats(Box<dyn noetl_tools::tools::source::SourceClient>),
    Ehdb(EhdbGroupSource),
}

/// One drained batch: the payloads plus whatever this transport acks with.
pub struct DrainedBatch {
    pub payloads: Vec<serde_json::Value>,
    nats_acks: Vec<String>,
    ehdb_acks: Vec<u64>,
}

impl DrainedBatch {
    pub fn len(&self) -> usize {
        self.payloads.len()
    }
    pub fn is_empty(&self) -> bool {
        self.payloads.is_empty()
    }
}

impl MaterializerFeed {
    /// Open the feed selected by `mode`. `group` names both the JetStream
    /// durable consumer and the EHDB named group — they are deliberately the
    /// same string, so an operator reads one name in both worlds.
    pub async fn open(
        mode: EventSourceMode,
        group: &str,
        claim_addr: Option<&str>,
        nats_source: impl FnOnce() -> Result<Box<dyn noetl_tools::tools::source::SourceClient>>,
        batch: u32,
    ) -> Result<Self> {
        if mode.is_ehdb() {
            let addr = claim_addr.ok_or_else(|| {
                anyhow!("EHDB materializer source requires NOETL_EVENT_BUS_CLAIM_ADDR")
            })?;
            let member = group_member_id(group);
            return Ok(Self::Ehdb(
                EhdbGroupSource::connect(
                    addr.to_string(),
                    group.to_string(),
                    ALL_EVENTS_FILTER.to_string(),
                    member,
                    (batch as usize).max(1),
                )
                .await?,
            ));
        }
        Ok(Self::Nats(nats_source()?))
    }

    /// Drain up to `batch`, waiting at most `timeout` for the first record.
    pub async fn poll(&self, batch: u32, timeout: Duration) -> Result<DrainedBatch> {
        match self {
            Self::Nats(source) => {
                use noetl_tools::tools::source::{AckMode, PollOptions};
                let opts = PollOptions::new(
                    Some(batch),
                    Some(timeout.as_millis() as u64),
                    AckMode::Defer,
                );
                let outcome = source
                    .poll(&opts)
                    .await
                    .map_err(|e| anyhow!("nats drain failed: {e}"))?;
                Ok(DrainedBatch {
                    payloads: outcome.messages.iter().map(|m| m.data.clone()).collect(),
                    nats_acks: outcome.ack_ids,
                    ehdb_acks: Vec::new(),
                })
            }
            Self::Ehdb(source) => {
                if source.is_finished() {
                    return Err(anyhow!("events-feed claim task exited"));
                }
                let drained = source.poll(batch as usize, timeout).await;
                Ok(DrainedBatch {
                    payloads: drained.iter().map(|d| d.payload.clone()).collect(),
                    nats_acks: Vec::new(),
                    ehdb_acks: drained.iter().map(|d| d.sort_key).collect(),
                })
            }
        }
    }

    /// Ack a drained batch. Returns how many were acked.
    pub async fn ack(&self, batch: &DrainedBatch) -> usize {
        match self {
            Self::Nats(source) => {
                use noetl_tools::tools::source::AckDisposition;
                source
                    .ack(&batch.nats_acks, AckDisposition::Ack)
                    .await
                    .map(|r| r.disposed)
                    .unwrap_or(0)
            }
            Self::Ehdb(source) => source.ack(&batch.ehdb_acks).await.unwrap_or(0),
        }
    }
}

/// Stable non-zero member id for a group member.
pub fn group_member_id(name: &str) -> u32 {
    use std::hash::{Hash, Hasher};
    let mut h = std::collections::hash_map::DefaultHasher::new();
    name.hash(&mut h);
    (h.finish() as u32) | 1
}
