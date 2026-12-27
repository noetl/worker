//! Execution-affinity sharding — worker-side ownership hash and the
//! retained Phase 4 routing spec (noetl/ai-meta#166).
//!
//! ## What this was
//!
//! Replicas of a worker pool bound the **same** durable JetStream pull
//! consumer (`crate::nats::subscriber`; T5 deleted `src/nats/`), so an
//! off-server drive command (`__orchestrate__`) went to whichever replica
//! pulled it first, with **no execution affinity**. A hop for execution
//! `E` often landed on a replica that did not have `E` warm in its
//! [`crate::state_builder::WalEventIndex`], forcing a Phase-3 cold-load
//! ([`crate::state_reader`]) or a WAL replay.
//!
//! Phase 4 added *cooperative steering*: a replica that pulled a drive
//! command it did **not** own NAK'd it back to the shared consumer (a
//! bounded number of times) so the **owning** replica could pick it up.
//! T5 deleted that steering code from the pull loop. [`AffinityConfig`]
//! retains the written spec; see those docs for the runtime-inert status
//! of `from_env`, `decide`, `is_active`, `owns`, and `max_redirects`.
//!
//! ## Ownership hash — reuse #116
//!
//! [`shard_for`] hashes with [`twox_hash::XxHash64`] at a fixed seed of
//! `0` over the 8 little-endian bytes of `execution_id`, then takes
//! `% shard_count`. `noetl-server` maps via
//! `(xxh64 % PARTITION_COUNT) % shard_count` with `PARTITION_COUNT = 4096`
//! (as documented on [`PARTITION_COUNT`]), so [`shard_for`]'s
//! `xxh64 % shard_count` agrees with the server for every execution id
//! iff `shard_count` is a positive divisor of [`PARTITION_COUNT`] (`4096`)
//! — which worker startup now enforces via
//! [`validate_shard_env_from_process`]. The server crate is a binary (not
//! a library) so the function is duplicated rather than imported;
//! [`twox_hash`] is already in the dependency tree. The unit test
//! `tests::shard_for_matches_server_pinned_vectors` pins the same
//! `(execution_id, shard_count) → shard` vectors the server's own test
//! pins, so the two implementations can never silently drift. Because the
//! hash is stable across replicas, every worker configured with the same
//! `NOETL_SHARD_COUNT` agrees on which replica owns an execution (when
//! ownership is consulted; see below).
//!
//! ## What is still live
//!
//! Shard selection is still live only for the durable event-log stack:
//! when `durable_segment` is selected (`NOETL_EHDB_EVENTLOG_BACKEND`),
//! `NOETL_SHARD_COUNT`/`NOETL_SHARD_INDEX` change ownership via
//! `ehdb::eventlog_backend::ownership_from_env`; the default
//! `local_reference` backend ignores them.
//! [`effective_shard_selection`] is the reference `(shard_index, shard_count)`
//! rule; `ownership_from_env` is tested against it in
//! `ownership_selection_is_the_same_rule_the_affinity_config_uses`.
//!
//! ## Correctness was independent of routing
//!
//! Affinity only biased **where** a hop preferentially ran; it never
//! changed **whether** a hop could run correctly. A NAK-before-claim
//! performed no claim and emitted no event, so a redirect could never
//! double-process a hop (claim atomicity was the exactly-once gate) and
//! redelivery guaranteed it was never dropped. When the owner was
//! absent/dead (pod loss, mid-rebalance) the redirect budget
//! ([`AffinityConfig::max_redirects`]) was exhausted and any replica
//! processed it via the Phase-3 cold-load / WAL-replay backstop. A
//! mis-route or a rebalance was a **latency** regression only, never a
//! divergence — the append-only event log and the idempotent off-server
//! re-drive (noetl/ai-meta#141, noetl/ai-meta#171) remained the safety net.

use std::hash::Hasher;
use std::time::Duration;

use twox_hash::XxHash64;

/// Fixed seed for the shard-routing hash. MUST match `noetl-server`'s
/// `sharding::SHARD_HASH_SEED` (`0`) or a worker and a server would
/// disagree on ownership. Changing it invalidates every existing
/// assignment; see the server module docs.
const SHARD_HASH_SEED: u64 = 0;

/// Fixed partition count used by `noetl/server`'s two-level mapping
/// `(xxh64 % PARTITION_COUNT) % shard_count`. Must match `noetl/server`'s
/// `sharding::PARTITION_COUNT` (`4096`). This worker (and EHDB) map with
/// `xxh64 % shard_count`; the two agree for every hash iff `shard_count`
/// is a positive divisor of this value.
pub const PARTITION_COUNT: u32 = 4096;

/// Whether `shard_count` can be used without diverging from the server's
/// partition-table mapping.
///
/// True exactly when `shard_count` is a positive divisor of
/// [`PARTITION_COUNT`] (`0` is not). Powers of two in `1..=4096` are the
/// legal values.
pub fn partition_compatible(shard_count: u32) -> bool {
    shard_count != 0 && PARTITION_COUNT.is_multiple_of(shard_count)
}

/// A `NOETL_SHARD_INDEX` / `NOETL_SHARD_COUNT` pair that passed
/// [`validate_shard_env`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ValidatedShardEnv {
    /// `0..shard_count-1` — which shard this replica owns.
    pub shard_index: u32,
    /// Total shard count; a positive divisor of [`PARTITION_COUNT`].
    pub shard_count: u32,
}

/// Parse a shard env value the same way
/// `ehdb::eventlog_backend`'s `env_u32` does: unset or whitespace-only
/// yields `default`; otherwise the value is trimmed, then parsed as `u32`.
fn parse_shard_u32(var: &str, raw: Option<&str>, default: u32) -> anyhow::Result<u32> {
    let Some(raw) = raw else {
        return Ok(default);
    };
    if raw.trim().is_empty() {
        return Ok(default);
    }
    raw.trim()
        .parse::<u32>()
        .map_err(|_| anyhow::anyhow!("{var} is not a valid unsigned integer; got {raw:?}"))
}

/// Validate `NOETL_SHARD_COUNT` / `NOETL_SHARD_INDEX` without reading the
/// process environment.
///
/// Unset or empty/whitespace-only values default to `shard_count = 1`,
/// `shard_index = 0`. Non-empty values are trimmed before parsing, matching
/// `ehdb::eventlog_backend`'s `env_u32`. Both `NOETL_SHARD_COUNT` and
/// `NOETL_SHARD_INDEX` are parsed as `u32` first (and checked for valid
/// UTF-8 first in [`validate_shard_env_from_process`]). Once parsed, the
/// range/divisor checks run in this order (matching `noetl/server` PR
/// #666): `shard_count == 0`, then [`partition_compatible`], then
/// `shard_index >= shard_count`.
pub fn validate_shard_env(
    shard_count: Option<&str>,
    shard_index: Option<&str>,
) -> anyhow::Result<ValidatedShardEnv> {
    let shard_count = parse_shard_u32("NOETL_SHARD_COUNT", shard_count, 1)?;
    let shard_index = parse_shard_u32("NOETL_SHARD_INDEX", shard_index, 0)?;

    if shard_count == 0 {
        anyhow::bail!("NOETL_SHARD_COUNT must be >= 1; got 0");
    }
    if !partition_compatible(shard_count) {
        anyhow::bail!(
            "NOETL_SHARD_COUNT {shard_count} is not a positive divisor of the partition count 4096; it must be a power of two up to 4096 (1, 2, 4, ..., 4096)"
        );
    }
    if shard_index >= shard_count {
        anyhow::bail!(
            "NOETL_SHARD_INDEX {shard_index} >= NOETL_SHARD_COUNT {shard_count}; shard_index must be in 0..shard_count"
        );
    }
    Ok(ValidatedShardEnv {
        shard_index,
        shard_count,
    })
}

/// Read `NOETL_SHARD_COUNT` / `NOETL_SHARD_INDEX` from the process
/// environment and [`validate_shard_env`] them.
///
/// A var set to non-UTF-8 bytes is an error; it is not treated as unset.
pub fn validate_shard_env_from_process() -> anyhow::Result<ValidatedShardEnv> {
    let shard_count = utf8_env("NOETL_SHARD_COUNT")?;
    let shard_index = utf8_env("NOETL_SHARD_INDEX")?;
    validate_shard_env(shard_count.as_deref(), shard_index.as_deref())
}

fn utf8_env(key: &str) -> anyhow::Result<Option<String>> {
    match std::env::var_os(key) {
        None => Ok(None),
        Some(value) => value
            .into_string()
            .map(Some)
            .map_err(|_| anyhow::anyhow!("{key} is set to a non-UTF-8 value")),
    }
}

/// The synthetic step name the server assigns to the control-plane drive
/// command (`system/orchestrate` wasm dispatch). Mirrors
/// `crate::executor::command::ORCHESTRATE_STEP_NAME`; the drift guard is
/// `tests::drive_step_name_matches_executor`. In the retained Phase 4 spec,
/// affinity steering fired **only** for commands carrying this step —
/// stateless tool commands (http / postgres / …) ran immediately with zero
/// added latency. T5 deleted that steering code from the pull loop.
pub const DRIVE_STEP_NAME: &str = "__orchestrate__";

/// Default redirect budget in the retained Phase 4 spec: how many times a
/// non-owning replica NAK'd a drive command back to the shared consumer
/// before processing it locally anyway (owner presumed absent). Bounded
/// worst-case added latency to `max_redirects × nak_delay`. Unused at
/// runtime since T5.
const DEFAULT_MAX_REDIRECTS: i64 = 2;

/// Default delay applied to an affinity NAK in the retained Phase 4 spec,
/// so the redelivery gave the owner replica a window to pull it (and the
/// non-owner did not hot-spin re-grabbing its own NAK). Unused at runtime
/// since T5.
const DEFAULT_NAK_DELAY_MS: u64 = 150;

/// Compute the shard index that owns an `execution_id`.
///
/// `XxHash64(seed=0)` over `execution_id.to_le_bytes()`, `% shard_count`.
/// `noetl-server` maps via `(xxh64 % PARTITION_COUNT) % shard_count` with
/// [`PARTITION_COUNT`] `= 4096`, so this `xxh64 % shard_count` agrees with
/// the server for every execution id iff `shard_count` is a positive
/// divisor of [`PARTITION_COUNT`] (`4096`) — which worker startup now
/// enforces via [`validate_shard_env_from_process`]. `shard_count <= 1`
/// short-circuits to shard `0` (the single-owner default).
pub fn shard_for(execution_id: i64, shard_count: u32) -> u32 {
    if shard_count <= 1 {
        return 0;
    }
    let mut h = XxHash64::with_seed(SHARD_HASH_SEED);
    // Hash the i64 as 8 explicit little-endian bytes so the result is
    // stable regardless of `Hasher::write_i64`'s platform behaviour —
    // matches the server exactly.
    h.write(&execution_id.to_le_bytes());
    (h.finish() % shard_count as u64) as u32
}

/// What a replica should do with a freshly-pulled command under the
/// retained Phase 4 execution-affinity spec. Unused at runtime since T5.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AffinityDecision {
    /// Affinity does not apply — not a drive command, or affinity is
    /// disabled / single-shard. Run it now (today's behaviour).
    NotApplicable,
    /// This replica owns the execution — process it (warm-index hit
    /// expected).
    Owned,
    /// A drive command this replica does not own, with redirect budget
    /// remaining — in the retained Phase 4 spec, NAK it back to the shared
    /// consumer to steer it toward the owner.
    Redirect,
    /// A drive command this replica does not own, but the redirect budget
    /// is exhausted (owner presumed absent) — in the retained Phase 4 spec,
    /// process it locally anyway via the Phase-3 cold-load / WAL-replay
    /// backstop. Liveness over affinity; never drop the hop.
    ForcedLocal,
}

impl AffinityDecision {}

/// Execution-affinity routing configuration for one stateful worker
/// replica. Designed to be resolved once from env at source construction
/// ([`AffinityConfig::from_env`]).
///
/// # ⚠ Runtime-inert, and deliberately retained (noetl/ai-meta#266)
///
/// `from_env` has had no callers since T5. `decide`, `is_active`, `owns` and
/// the `max_redirects` field are used only by this module (`decide` calls
/// `is_active` and `owns`) and by tests (unit tests here and
/// `tests/affinity_multi_replica.rs`): T5 deleted the steering block that
/// used them. `NOETL_STATE_AFFINITY_ROUTE` used to be set to `true` on prod
/// and steered nothing. noetl/ops 676f928b (noetl/ai-meta#266) removed it
/// from the prod system-pool manifests. Setting it still steers nothing.
///
/// This type is NOT deleted, because it is not merely dead — it is the written
/// **specification** of how a replica's shard ownership is selected, and
/// `ehdb::eventlog_backend::ownership_from_env` is a live reader that claims to
/// match it exactly. Deleting it would remove the reference the live code is
/// defined against and leave three doc comments pointing at nothing.
///
/// What #266 changed instead: the shared rule now lives in
/// [`effective_shard_selection`], and the durable stack's ownership is tested
/// **against it** rather than against hardcoded numbers. The spec is enforced,
/// so the two can no longer drift apart in silence. Every knob defaults to today's
/// behaviour. Because nothing outside tests reads this config, turning
/// `NOETL_STATE_AFFINITY_ROUTE` on does not enable affinity steering.
/// `NOETL_SHARD_COUNT`/`NOETL_SHARD_INDEX` change shard ownership when the
/// `durable_segment` event-log backend is selected
/// (`NOETL_EHDB_EVENTLOG_BACKEND`, default `local_reference`), via
/// `ehdb::eventlog_backend::ownership_from_env`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AffinityConfig {
    /// `0..shard_count-1` — which shard this replica owns
    /// (`NOETL_SHARD_INDEX`). Matches `noetl-server`'s `ShardConfig`.
    pub shard_index: u32,
    /// Total shard count for the pool (`NOETL_SHARD_COUNT`); every replica
    /// MUST agree. `1` (default) = no sharding, this replica owns every
    /// execution.
    pub shard_count: u32,
    /// Master switch (`NOETL_STATE_AFFINITY_ROUTE`, default off). When off,
    /// [`AffinityConfig::decide`] always returns
    /// [`AffinityDecision::NotApplicable`].
    pub enabled: bool,
    /// Redirect budget in the retained Phase 4 spec
    /// (`NOETL_STATE_AFFINITY_MAX_REDIRECTS`).
    pub max_redirects: i64,
    /// Delay applied to an affinity NAK in the retained Phase 4 spec
    /// (`NOETL_STATE_AFFINITY_NAK_DELAY_MS`). Unused at runtime since T5.
    pub nak_delay: Duration,
}

impl Default for AffinityConfig {
    /// The behaviour-neutral default: single shard, disabled.
    fn default() -> Self {
        Self {
            shard_index: 0,
            shard_count: 1,
            enabled: false,
            max_redirects: DEFAULT_MAX_REDIRECTS,
            nak_delay: Duration::from_millis(DEFAULT_NAK_DELAY_MS),
        }
    }
}

/// The shard-selection rule, as a pure function of the two env values.
///
/// Extracted so it can be **compared against**, not just described. Three doc
/// comments in `ehdb/eventlog_backend.rs` claim its `ownership_from_env` performs
/// "identical selection" to [`AffinityConfig::from_env`] — and until
/// noetl/ai-meta#266 nothing checked that. The test named
/// `ownership_matches_worker_affinity_env` asserted hardcoded values and never
/// referenced this type at all, so the correspondence was prose with nothing
/// forcing it true: change one side and the other stays silently claiming to
/// match.
///
/// Returns the `(shard_index, shard_count)` this replica effectively owns.
/// An index outside the pool degrades to single-owner `(0, 1)` — correctness
/// never depends on the partition, and a single writer is always safe.
pub fn effective_shard_selection(shard_index: u32, shard_count: u32) -> (u32, u32) {
    let count = shard_count.max(1);
    if count > 1 && shard_index >= count {
        (0, 1)
    } else {
        (shard_index, count)
    }
}

impl AffinityConfig {
    /// Resolve the config from env. This is a runtime-inert retained-spec
    /// helper: invalid combinations degrade to the safe (disabled) default
    /// with a WARN for direct/test callers, rather than panicking. Actual
    /// worker startup (`src/main.rs` and `src/bin/ehdb-selfcheck.rs`) now
    /// fails fast with an error via [`validate_shard_env_from_process`] on
    /// any invalid `NOETL_SHARD_COUNT` / `NOETL_SHARD_INDEX` (including
    /// `shard_index >= shard_count`).
    pub fn from_env() -> Self {
        let shard_index = env_u32("NOETL_SHARD_INDEX", 0);
        let shard_count = env_u32("NOETL_SHARD_COUNT", 1).max(1);
        let enabled = env_bool("NOETL_STATE_AFFINITY_ROUTE", false);
        let max_redirects =
            env_i64("NOETL_STATE_AFFINITY_MAX_REDIRECTS", DEFAULT_MAX_REDIRECTS).max(0);
        let nak_delay = Duration::from_millis(env_u64(
            "NOETL_STATE_AFFINITY_NAK_DELAY_MS",
            DEFAULT_NAK_DELAY_MS,
        ));

        // The selection itself is `effective_shard_selection`, shared with the
        // durable event-log stack so the two provably agree (noetl/ai-meta#266).
        debug_assert_eq!(
            effective_shard_selection(shard_index, shard_count),
            if shard_count > 1 && shard_index >= shard_count {
                (0, 1)
            } else {
                (shard_index, shard_count)
            },
            "the shared rule must reproduce this function's own selection"
        );

        // A replica configured for a shard that does not exist in the pool
        // is a config bug. `AffinityConfig::from_env` is a runtime-inert
        // retained-spec helper and keeps this fallback (disable affinity,
        // keep serving) for direct/test callers. Actual worker startup
        // (`src/main.rs` and `src/bin/ehdb-selfcheck.rs`) now fails fast
        // with an error via `validate_shard_env_from_process` on any
        // invalid `NOETL_SHARD_COUNT` / `NOETL_SHARD_INDEX` (including
        // `shard_index >= shard_count`).
        if shard_count > 1 && shard_index >= shard_count {
            tracing::warn!(
                shard_index,
                shard_count,
                "NOETL_SHARD_INDEX >= NOETL_SHARD_COUNT — execution-affinity routing disabled \
                 (replica will process every command it pulls, unchanged from single-owner)"
            );
            return Self {
                enabled: false,
                ..Self::default()
            };
        }

        let cfg = Self {
            shard_index,
            shard_count,
            enabled,
            max_redirects,
            nak_delay,
        };
        if enabled && shard_count > 1 {
            tracing::info!(
                shard_index,
                shard_count,
                max_redirects,
                nak_delay_ms = cfg.nak_delay.as_millis() as u64,
                "Execution-affinity routing enabled (noetl/ai-meta#166 Phase 4)"
            );
        }
        cfg
    }

    /// Does this replica own `execution_id`? Single-shard (or unsharded)
    /// always owns. Matches `noetl-server` `ShardConfig::owns`.
    pub fn owns(&self, execution_id: i64) -> bool {
        if self.shard_count <= 1 {
            return true;
        }
        shard_for(execution_id, self.shard_count) == self.shard_index
    }

    /// Whether affinity steering could ever fire for this replica in the
    /// retained Phase 4 spec — the flag is on and the pool is genuinely
    /// multi-shard. It was used to fast-path the pull loop (skip the
    /// drive-step string compare entirely when off); outside tests, it is
    /// now only used by [`AffinityConfig::decide`].
    pub fn is_active(&self) -> bool {
        self.enabled && self.shard_count > 1
    }

    /// Decide what to do with a pulled command under the retained Phase 4
    /// spec. Unused at runtime since T5; tests still call it.
    ///
    /// - `is_drive_command`: the notification's step is [`DRIVE_STEP_NAME`]
    ///   (only drive builds read the WAL index, so only they benefited).
    /// - `delivered`: the redelivery count for this message (`1` on first
    ///   delivery). In the deleted JetStream pull loop this was
    ///   `msg.info().delivered`. Bounds how many times a non-owner NAK'd
    ///   before giving up and processing locally.
    pub fn decide(
        &self,
        is_drive_command: bool,
        execution_id: i64,
        delivered: i64,
    ) -> AffinityDecision {
        if !self.is_active() || !is_drive_command {
            return AffinityDecision::NotApplicable;
        }
        if self.owns(execution_id) {
            return AffinityDecision::Owned;
        }
        // Non-owner. In the retained Phase 4 spec, steer to the owner while
        // redelivery budget remains, else process locally (owner presumed
        // absent) — never drop it.
        if delivered <= self.max_redirects {
            AffinityDecision::Redirect
        } else {
            AffinityDecision::ForcedLocal
        }
    }
}

fn env_u32(key: &str, default: u32) -> u32 {
    std::env::var(key)
        .ok()
        .and_then(|v| v.trim().parse::<u32>().ok())
        .unwrap_or(default)
}

fn env_u64(key: &str, default: u64) -> u64 {
    std::env::var(key)
        .ok()
        .and_then(|v| v.trim().parse::<u64>().ok())
        .unwrap_or(default)
}

fn env_i64(key: &str, default: i64) -> i64 {
    std::env::var(key)
        .ok()
        .and_then(|v| v.trim().parse::<i64>().ok())
        .unwrap_or(default)
}

fn env_bool(key: &str, default: bool) -> bool {
    match std::env::var(key) {
        Ok(v) => matches!(
            v.trim().to_ascii_lowercase().as_str(),
            "1" | "true" | "yes" | "on"
        ),
        Err(_) => default,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn drive_step_name_matches_executor() {
        // Drift guard: the executor's control-plane drive step name must
        // equal the const the retained affinity spec keyed off. If the
        // executor renames it, this fails. T5 deleted the affinity
        // fast-path; this guard remains so a rename is still caught.
        assert_eq!(DRIVE_STEP_NAME, "__orchestrate__");
    }

    #[test]
    fn shard_for_single_shard_is_zero() {
        assert_eq!(shard_for(1, 1), 0);
        assert_eq!(shard_for(i64::MAX, 0), 0);
        assert_eq!(shard_for(-5, 1), 0);
    }

    #[test]
    fn shard_for_is_stable_across_calls() {
        for eid in [1_i64, 42, 320816801799737344, i64::MAX, i64::MIN] {
            let first = shard_for(eid, 16);
            for _ in 0..100 {
                assert_eq!(shard_for(eid, 16), first);
            }
            assert!(first < 16);
        }
    }

    #[test]
    fn shard_for_matches_server_pinned_vectors() {
        // Cross-repo parity guard.  These are the SAME LITERALS pinned in
        // `noetl-server` `sharding::tests::shard_for_matches_worker_pinned_vectors`.
        //
        // This test used to RECOMPUTE the expected value here with XxHash64 and
        // compare `shard_for` against it.  That could only fail if `shard_for`
        // disagreed with itself: a twox-hash major bump changes both sides of
        // the assertion together, so it passed while the server's literal test
        // failed — the opposite of the "both fail together" the comment claimed.
        // It also covered one vector where the server pins six.
        //
        // Do NOT edit these literals to "fix" a failure.  A change here means
        // the two implementations diverged, and a command would be published to
        // a shard subject no worker consumes.
        assert_eq!(shard_for(320_816_801_799_737_344, 16), 14);
        assert_eq!(shard_for(1, 4), 1);
        assert_eq!(shard_for(42, 4), 3);
        assert_eq!(shard_for(325, 4), 0);
        assert_eq!(shard_for(325, 8), 4);
        assert_eq!(shard_for(i64::MAX, 4), 0);
    }

    #[test]
    fn shard_for_distributes_across_shards() {
        // Sequential snowflake-shaped ids must not all cluster on one
        // shard (the avalanche property the hash buys us).
        let mut hits = [0u32; 8];
        let base = 320816801799737344_i64;
        for i in 0..800 {
            hits[shard_for(base + i, 8) as usize] += 1;
        }
        // Every shard gets a non-trivial share (no clustering); loose
        // bound to stay deterministic.
        for count in hits {
            assert!(count > 40, "uneven distribution: {hits:?}");
        }
    }

    fn validated(count: Option<&str>, index: Option<&str>) -> ValidatedShardEnv {
        validate_shard_env(count, index).expect("valid shard env")
    }

    fn err_msg(count: Option<&str>, index: Option<&str>) -> String {
        validate_shard_env(count, index)
            .expect_err("invalid shard env")
            .to_string()
    }

    #[test]
    fn validate_shard_env_defaults_when_unset_empty_or_whitespace() {
        let want = ValidatedShardEnv {
            shard_index: 0,
            shard_count: 1,
        };
        assert_eq!(validated(None, None), want);
        assert_eq!(validated(Some(""), Some("")), want);
        assert_eq!(validated(Some("   "), Some("\t")), want);
        assert_eq!(validated(Some(""), None), want);
        assert_eq!(validated(None, Some("  ")), want);
    }

    #[test]
    fn validate_shard_env_accepts_every_power_of_two_up_to_partition_count() {
        let mut accepted = 0;
        for exp in 0..=12 {
            let n = 1u32 << exp;
            let n_str = n.to_string();
            let last = (n - 1).to_string();
            assert_eq!(
                validated(Some(&n_str), Some("0")),
                ValidatedShardEnv {
                    shard_index: 0,
                    shard_count: n,
                },
                "index 0 of {n}"
            );
            assert_eq!(
                validated(Some(&n_str), Some(&last)),
                ValidatedShardEnv {
                    shard_index: n - 1,
                    shard_count: n,
                },
                "index {} of {n}",
                n - 1
            );
            accepted += 1;
        }
        assert_eq!(accepted, 13);
        assert_eq!(1u32 << 12, PARTITION_COUNT);
    }

    #[test]
    fn validate_shard_env_rejects_counts_that_do_not_divide_partition_count() {
        for bad in [3u32, 5, 6, 7, 12, 100, 1000, 4095, 4097, 8192, u32::MAX] {
            let msg = err_msg(Some(&bad.to_string()), Some("0"));
            assert!(
                msg.contains("NOETL_SHARD_COUNT"),
                "NOETL_SHARD_COUNT={bad}: {msg}"
            );
            assert!(msg.contains("4096"), "NOETL_SHARD_COUNT={bad}: {msg}");
            assert!(
                msg.contains(&bad.to_string()),
                "NOETL_SHARD_COUNT={bad}: {msg}"
            );
        }
    }

    #[test]
    fn validate_shard_env_rejects_zero_non_numeric_negative_and_overflow() {
        let zero = err_msg(Some("0"), Some("0"));
        assert_eq!(zero, "NOETL_SHARD_COUNT must be >= 1; got 0");

        for (count, index) in [
            (Some("abc"), Some("0")),
            (Some("-1"), Some("0")),
            (Some("999999999999"), Some("0")),
            (Some("2"), Some("abc")),
            (Some("2"), Some("-1")),
            (Some("2"), Some("999999999999")),
        ] {
            let msg = err_msg(count, index);
            let bad_var = if count == Some("2") {
                "NOETL_SHARD_INDEX"
            } else {
                "NOETL_SHARD_COUNT"
            };
            let raw = if count == Some("2") {
                index.unwrap()
            } else {
                count.unwrap()
            };
            assert!(msg.contains(bad_var), "{msg}");
            assert!(msg.contains(raw), "{msg}");
        }
    }

    #[test]
    fn validate_shard_env_rejects_index_at_or_above_count() {
        let unset_count = err_msg(None, Some("1"));
        assert_eq!(
            unset_count,
            "NOETL_SHARD_INDEX 1 >= NOETL_SHARD_COUNT 1; shard_index must be in 0..shard_count"
        );

        let index_eq_count = err_msg(Some("2"), Some("2"));
        assert_eq!(
            index_eq_count,
            "NOETL_SHARD_INDEX 2 >= NOETL_SHARD_COUNT 2; shard_index must be in 0..shard_count"
        );
    }

    #[test]
    fn validate_shard_env_checks_zero_then_divisor_then_index() {
        let zero = err_msg(Some("0"), Some("5"));
        assert_eq!(zero, "NOETL_SHARD_COUNT must be >= 1; got 0");

        let divisor = err_msg(Some("3"), Some("5"));
        assert!(divisor.contains("NOETL_SHARD_COUNT"), "{divisor}");
        assert!(divisor.contains("4096"), "{divisor}");
        assert!(
            !divisor.contains("shard_index must be in"),
            "count=3 index=5 must report the 4096-divisor error, not index range: {divisor}"
        );
    }

    #[test]
    fn incompatible_count_error_names_the_env_var_and_partition_count() {
        let msg = err_msg(Some("3"), Some("0"));
        assert!(msg.contains("NOETL_SHARD_COUNT"), "{msg}");
        assert!(msg.contains("4096"), "{msg}");
    }

    #[test]
    fn partition_compatible_rejects_zero() {
        assert!(!partition_compatible(0));
    }

    #[test]
    fn padded_numeric_values_match_eventlog_backend_env_u32_trimming() {
        // `ehdb::eventlog_backend::env_u32` trims before parse, so `" 2 "`
        // is shard_count 2 there. Startup validation must agree.
        assert_eq!(
            validated(Some(" 2 "), Some(" 1 ")),
            ValidatedShardEnv {
                shard_index: 1,
                shard_count: 2,
            }
        );
        let padded_bad = err_msg(Some(" 3 "), Some("0"));
        assert!(padded_bad.contains("NOETL_SHARD_COUNT"), "{padded_bad}");
        assert!(padded_bad.contains("4096"), "{padded_bad}");
    }

    fn cfg(index: u32, count: u32, enabled: bool) -> AffinityConfig {
        AffinityConfig {
            shard_index: index,
            shard_count: count,
            enabled,
            max_redirects: 2,
            nak_delay: Duration::from_millis(150),
        }
    }

    #[test]
    fn single_shard_owns_everything() {
        let c = cfg(0, 1, true);
        assert!(c.owns(1));
        assert!(c.owns(i64::MAX));
        assert!(!c.is_active(), "single shard is never active");
    }

    #[test]
    fn owns_is_exclusive_partition() {
        // For any execution exactly one shard index owns it.
        let count = 5;
        for eid in [1_i64, 42, 999, 320816801799737344, i64::MIN] {
            let owners: Vec<u32> = (0..count)
                .filter(|&idx| cfg(idx, count, true).owns(eid))
                .collect();
            assert_eq!(owners.len(), 1, "eid {eid} owned by {owners:?}");
            assert_eq!(owners[0], shard_for(eid, count));
        }
    }

    #[test]
    fn decide_not_applicable_when_disabled_or_single_or_non_drive() {
        // Disabled → not applicable even for a drive command we don't own.
        assert_eq!(
            cfg(0, 4, false).decide(true, 123, 1),
            AffinityDecision::NotApplicable
        );
        // Single shard → not applicable.
        assert_eq!(
            cfg(0, 1, true).decide(true, 123, 1),
            AffinityDecision::NotApplicable
        );
        // Non-drive command → not applicable regardless of ownership.
        let c = cfg(0, 4, true);
        assert_eq!(c.decide(false, 123, 1), AffinityDecision::NotApplicable);
    }

    #[test]
    fn decide_owned_is_processed() {
        let eid = 320816801799737344_i64;
        let owner = shard_for(eid, 4);
        let c = cfg(owner, 4, true);
        assert_eq!(c.decide(true, eid, 1), AffinityDecision::Owned);
    }

    #[test]
    fn decide_non_owner_redirects_within_budget_then_forces_local() {
        let eid = 320816801799737344_i64;
        let owner = shard_for(eid, 4);
        let non_owner = (owner + 1) % 4;
        let c = cfg(non_owner, 4, true);
        // First two deliveries redirect (budget = 2)...
        assert_eq!(c.decide(true, eid, 1), AffinityDecision::Redirect);
        assert_eq!(c.decide(true, eid, 2), AffinityDecision::Redirect);
        // ...the third gives up and processes locally (owner absent).
        assert_eq!(c.decide(true, eid, 3), AffinityDecision::ForcedLocal);
        assert_eq!(c.decide(true, eid, 99), AffinityDecision::ForcedLocal);
    }
}
