# NoETL Worker (`noetl-worker`)

Worker executable that consumes command events and executes tools.

## Distribution Channels

- **Crates.io**: `noetl-worker`
- **Container image**: recommended primary runtime channel (GHCR/GCR)
- **Cloud Build**: recommended for image builds and GKE deploy pipelines

## Dependency Policy

- Crates.io dependencies for shared libraries:
  - `noetl-tools = "2.16"` (or matching release version) — the
    tool registry (HTTP, DuckDB, Postgres, shell, Rhai, nats, mcp, …).
  - `noetl-executor = "0.3"` — the shared execution core
    (R-1.2 PR-2c onwards).  Hosts the structured-condition
    surface (`Condition`, `Operator`,
    `evaluate_structured_condition`) and the `CommandSource`
    trait the worker's NATS source implements; ships in the
    [`noetl/cli` workspace][cli] as a workspace-member crate.
- Observability deps (R-1.2 PR-2e):
  - `prometheus = "0.14"` + `axum = "0.8"` for the `/metrics`
    endpoint per [`agents/rules/observability.md`][obs] Principle 2.
- Release order must publish `noetl-tools` and `noetl-executor`
  before `noetl-worker`.

## Observability

`noetl-worker` exposes Prometheus metrics on a dedicated port
(default `0.0.0.0:9090`, configurable via `WORKER_METRICS_BIND`).

### Endpoints

- `GET /metrics` — Prometheus text-format snapshot.
- `GET /healthz` — liveness check.

### Metric inventory

| Metric | Type | Labels | Purpose |
| :---- | :---- | :---- | :---- |
| `noetl_worker_pulls_total` | counter | `outcome` | Pull rate + outcome distribution |
| `noetl_worker_pull_duration_seconds` | histogram | — | NATS pull + claim latency |
| `noetl_worker_dispatch_duration_seconds` | histogram | `tool_kind` | Per-tool-kind dispatch latency |
| `noetl_worker_dispatch_errors_total` | counter | `tool_kind` | Per-tool failure rate |
| `noetl_worker_event_emit_duration_seconds` | histogram | `event_type` | Event-log write latency |
| `noetl_worker_event_emit_retries_total` | counter | `event_type` | Retry rate |
| `noetl_worker_concurrent_dispatches` | gauge | — | Live in-flight dispatches |

NATS consumer lag is a planned follow-up — requires a periodic
poll against the JetStream consumer info API.

Under `NOETL_STATE_BUILDER=offserver` the drive is event-signalled
and releases the WAL index lock per applied message, so per-hop
transition latency stays sub-second instead of stalling on the
idle-stream WAL drain (see noetl/ai-meta#130).

## `kind: wasm` HTTP retry

With the default `wasm-plugin` feature, a `retry:` block on a `kind: wasm`
step is applied by `dispatch_wasm_with_retry`
(`noetl_tools::retry::execute_with_retry` from pinned `noetl-tools` 6.4.2).
No `retry:` block runs the step once. `retry: null` does too: `ToolConfig.retry`
is `Option`, and JSON null deserializes as `None`. The full contract — every default,
`retry_on` category, backoff and budget rule, HTTP method rule, and the
current classification of 408, 501, and 505 — is
[docs/wasm-retry.md](docs/wasm-retry.md). That page is also the rustdoc for
the `executor` module.

`retry_on` filters `ToolError` categories. It does not list status codes.
`retry_on_status` lists codes that retry an `Ok` tool result whose
`data.status_code` is in the list. Wasm catalog errors are `Err(ToolError)`,
and wasm `Ok` results do not carry `status_code`, so the status list does
not classify catalog responses.

`retry: {}` defaults: `max_retries` 3, `initial_delay_ms` 500, `max_delay_ms`
10000, `backoff_multiplier` 2.0, `backoff` `exponential`, `retry_on` absent,
`retry_on_status` **429, 502, 503, 504**. Absent `retry_on` retries every
retryable `ToolError`. The retry budget is `NOETL_TOOL_RETRY_BUDGET_MS`
(alias `NOETL_TOOL_RETRY_MAX_TOTAL_MS`), default **60000** ms.

Catalog HTTP classification (`500..600` is 500 through 599 inclusive):

| Catalog outcome | `ToolError` | Absent `retry_on` |
| --- | --- | --- |
| transport, including the 120s client timeout | `Io` | retried |
| 429, or 500–599 (includes 500, 501, 502, 503, 504, 505) | `Http` | retried |
| any other HTTP status on the `resolve` GET, including **408** | `Configuration` | not retried |
| 404 (`NotLoaded`), 2xx with no ETag | `Configuration` | not retried |

408, 501, and 505 are not named in the classifier or in the default status
list. 408 stays `Configuration` and is not retried. 501 and 505 fall in
500–599, so they are `Http` and the default filter retries them. Adding them
to `retry_on_status` does not change the catalog path.

The wall-clock guardrail (`NOETL_WASM_TIMEOUT_MS`, default 30000) is `Script`
and is not retried unless `retry_on` lists `timeout`. That opt-in maps it to
`ExecutionFailed` and rewrites the filter token `timeout` to `execution`.
The catalog client timeout is `Io`, not this opt-in. The retry loop does not
read the HTTP method. Catalog calls are GET. A failed guest run drops
buffered `result_put` / `object_put` / `event_publish` intents, so those host
writes are not repeated.

## Release Checklist

1. Ensure `noetl-tools` + `noetl-executor` target versions are
   available on crates.io.
2. Bump `version` in `Cargo.toml`.
3. Build and verify:
   - `cargo build --release`
4. Publish crate:
   - `cargo publish`
5. Build and push container image (`worker`).
6. Roll out worker deployment and validate command throughput.

[cli]: https://github.com/noetl/cli
[obs]: https://github.com/noetl/ai-meta/blob/main/agents/rules/observability.md
