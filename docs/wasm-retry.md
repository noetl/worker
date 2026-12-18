## `kind: wasm` HTTP retry

A `kind: wasm` step does not enter `ToolRegistry::execute`. With the `wasm-plugin` feature enabled (it is a default feature), [`CommandExecutor`] applies a `retry:` block in `dispatch_wasm_with_retry` by calling [`noetl_tools::retry::execute_with_retry`] from the pinned `noetl-tools` 6.4.2. The kind string passed to that function is `"wasm"`. `"playbook"` and `"agent"` are the only kinds the engine runs once regardless of `retry:`; `wasm` is not one of them.

This page is the behavior of this tree. It records how 408, 501, and 505 are classified today. Choosing a different policy for those codes is a separate item on [noetl/worker#429](https://github.com/noetl/worker/issues/429).

### When the loop runs

[`noetl_tools::registry::ToolConfig::retry`] is `None` when the step has no `retry:` block, and also when the JSON value is `null`. `retry` is `Option<RetryConfig>`. Serde's `Option` visitor accepts JSON null as `None` in `visit_none` and does not call [`RetryConfig`](noetl_tools::retry::RetryConfig)'s deserializer. `dispatch_wasm_with_retry` then takes the `None` branch and calls `dispatch_wasm` once, the same as an omitted `retry:`. Backoff, the retry budget, `retry_on`, and `retry_on_status` are not consulted. A catalog failure that would have been retryable still runs once.

[`RetryConfig::from_value`](noetl_tools::retry::RetryConfig::from_value) on JSON null is a configuration error, because that function requires a mapping. The worker does not parse the step's `retry` field that way. It deserializes the whole [`ToolConfig`](noetl_tools::registry::ToolConfig).

`retry: {}` selects every default below. A `retry` value that is not null and not a valid mapping fails that [`ToolConfig`](noetl_tools::registry::ToolConfig) deserialize. That includes `retry: true`, `retry: 3`, a `jitter` key, `retry_when`, `stop_when`, an unknown key, two keys that set the same slot, a non-numeric count or delay, a `backoff_multiplier` below 1, a `retry_on_status` entry outside 100–599, and a `retry_on` name outside the category list. [`RetryConfig`](noetl_tools::retry::RetryConfig)'s deserializer reports those as [`ToolError::Configuration`](noetl_tools::error::ToolError::Configuration) text inside a `serde_json::Error`. The worker does not return that [`ToolError`](noetl_tools::error::ToolError) from the retry loop, and the loop does not start. `serde_json::from_value` fails before dispatch. The executor wraps the serde error with the anyhow context `"malformed tool config (pre-dispatch deserialization)"` and emits a terminal `call.error` with status `FAILED` plus a `command.failed`. The `call.error` payload's `error` string is the full anyhow chain: the outer text is that context, and the cause is the serde message.

The Phase E side-effect barrier, when it adopts an existing durable result, does not call `dispatch_wasm_with_retry`.

Each attempt is a full `dispatch_wasm`: plug-in config, optional off-server orchestrate input, then `run_and_apply_locked` (catalog resolve, guest invoke, capability flush). An off-server `__offserver_build__` no-op returns `Ok(ToolResult::success)` and the engine does not retry a success.

### `retry_on` and `retry_on_status` are different keys

`retry_on` filters `ToolError` categories. It does not list HTTP status codes.

`retry_on_status` lists HTTP status codes that retry an `Ok(ToolResult)` which is not a success and whose `data.status_code` is in the list. The default list, used when the key is omitted, is **429, 502, 503, 504** (`DEFAULT_RETRY_ON_STATUS`). Matching is membership. Order does not matter. `retry_on_status: []` matches no code. A single number is accepted (`retry_on_status: 503`).

Wasm catalog failures are `Err(ToolError)`. The worker classifies the catalog status into that error before the engine runs. `retry_on_status` is not read for that classification. Putting 408, 500, 501, or 505 in `retry_on_status` does not change which catalog statuses are retried.

A wasm `Ok` result is built by `plugin_outcome_to_tool_result`. Its `data` object has `output_b64` and `flush` only. It has no `status_code`. `RetryConfig::retryable_status` therefore returns `None` for every wasm `Ok` result, including a flush failure (`ToolResult::error(...).with_data(...)`). The default status list does not retry those results.

### Defaults

`RetryConfig::default`, which is also `retry: {}` and every key that is left out:

| Field | Default |
| --- | --- |
| `max_retries` | 3 (the first run plus 3 retries, 4 runs) |
| `initial_delay_ms` | 500 |
| `max_delay_ms` | 10000 |
| `backoff_multiplier` | 2.0 |
| `backoff` | `exponential` |
| `retry_on_status` | 429, 502, 503, 504 |
| `retry_on` | absent |

Absent `retry_on` retries every `ToolError` for which `is_retryable` is true. It does not opt the wasm wall-clock guardrail in. The wall-clock section below states that opt-in.

Caps, applied when the block is parsed, with a warning:

| Input | Cap |
| --- | --- |
| `max_retries` after `max_attempts` conversion | 10 (`MAX_RETRIES_CAP`) |
| `max_delay_ms` | 60000 (`MAX_DELAY_MS_CAP`) |

`max_attempts` is the total number of runs. `max_retries` becomes `max_attempts.saturating_sub(1)`. `max_attempts` of 0 or 1 stores `max_retries` 0, so the loop runs once and does not sleep. `max_attempts: 12` becomes `max_retries` 11 and is then clamped to 10.

The retry budget is a separate default: `NOETL_TOOL_RETRY_BUDGET_MS`, then `NOETL_TOOL_RETRY_MAX_TOTAL_MS` when the primary name is unset, otherwise **60000** milliseconds (`DEFAULT_RETRY_BUDGET_MS`). It is read once, when `dispatch_wasm_with_retry` enters the loop.

### Accepted `retry:` keys

| Key | Meaning |
| --- | --- |
| `max_retries` | retries after the first run |
| `max_attempts` | total runs; `max_retries = max_attempts - 1` |
| `initial_delay_ms` | first backoff delay, milliseconds |
| `initial_delay`, `backoff_seconds` | first backoff delay, seconds |
| `backoff` | a number of seconds for the first delay, or `exponential` / `linear` / `fixed` (alias `constant`) for the strategy |
| `max_delay_ms` / `max_delay` | delay cap, milliseconds / seconds |
| `backoff_multiplier` | exponential growth factor, must be >= 1 |
| `retry_on_status` | status codes for an `Ok` HTTP error result |
| `retry_on` | category filter described below |

Numeric fields accept a number or a numeric string. Seconds convert with `(seconds * 1000).round()` to the nearest millisecond, half away from zero. A `backoff` value of `exponential`, `linear`, `fixed`, or `constant` (trimmed, any letter case) sets the strategy and leaves the delay unchanged. Any other `backoff` value is a number of seconds for `initial_delay_ms` and leaves the strategy at `exponential`. A non-number that is not one of those four names is a configuration error. One `backoff` key is either a strategy or a delay. `initial_delay_ms` together with `backoff_seconds` (or with a numeric `backoff`), and `max_retries` together with `max_attempts`, is a configuration error.

### `retry_on` categories

Names are trimmed and lowercased. A single string is the same as a one-element list (`retry_on: http`). The accepted names are:

`timeout`, `http`, `database`, `io`, `process`, `execution`, `connection`, `connection_error`.

Any other name, including `script`, `configuration`, and `auth`, is a configuration error. An empty list (`retry_on: []`) parses and matches nothing.

`RetryConfig::should_retry_error` decides in this order:

1. `ToolError::is_retryable` is false: the error is not retried. The filter cannot widen it.
2. `retry_on` is absent: the error is retried.
3. The listed name is `connection` or `connection_error`: the error's category is `http`, `io`, or `database`.
4. Otherwise the listed name equals `ToolError::category`.

`is_retryable` is true for `Http`, `Database`, `Io`, `Process`, `ExecutionFailed`, and `Timeout`. It is false for `NotFound`, `Configuration`, `Template`, `Auth`, `Json`, `Script`, and `AmbiguousSideEffect`.

Categories the wasm dispatcher actually produces:

| `ToolError` | `category()` | Produced for |
| --- | --- | --- |
| `Io` | `io` | catalog transport, including the catalog client's own timeout |
| `Http` | `http` | catalog status 429 or 500–599 |
| `Configuration` | `configuration` | other catalog statuses, protocol errors, 404, compile, instantiate, missing export, host setup |
| `Script` | `script` | guest trap, guest memory fault, fuel exhaustion, memory-limit trip, and the wall-clock guardrail when `timeout` is not listed |
| `ExecutionFailed` | `execution` | the wall-clock guardrail when `retry_on` lists `timeout`, and no other wasm failure |

`AmbiguousSideEffect` reports category `execution` and `is_retryable` is false, so `retry_on: [execution]` does not retry it. Wasm dispatch does not construct that variant. It also does not construct `Timeout`, `Database`, `Process`, `NotFound`, `Template`, `Auth`, or `Json`. `ToolError::Timeout` stays unused because its display is `Execution timed out after {seconds} seconds` and the engine treats that variant as retryable whenever `retry_on` is absent. The wasm wall-clock error keeps the plug-in path and the limit in milliseconds instead.

`connection` and `connection_error` match the same three categories (`http`, `io`, `database`). They do not match `timeout`, `execution`, or `process`.

With the default absent filter, a wasm step retries catalog transport and catalog 429 / 500–599. With `retry_on: [http]` it retries only the `Http` class (429 and 500–599). With `retry_on: [io]` it retries only transport. With `retry_on: [connection]` or `[connection_error]` it retries both.

### Catalog HTTP status

The catalog client on a `kind: wasm` step is [`HttpPluginSource::resolve`](crate::plugin::PluginSource::resolve). Dispatch reaches it through `run_and_apply_locked` → `run_by_ref_entry` → `ensure_loaded_by_ref`. That method uses `reqwest::Client::get` (HTTP GET). The client timeout is 120 seconds. There is no separate connect timeout.

[`HttpPluginSource::fetch`](crate::plugin::PluginSource::fetch) is not on this path. In production, `fetch` is reached from [`WasmPluginHost::ensure_loaded`](crate::plugin::WasmPluginHost::ensure_loaded), which [`WasmDispatcher::run`](crate::plugin::WasmDispatcher::run) calls. Command dispatch does not call `run` or `run_and_apply`. The 409 digest-mismatch branch lives only in `fetch`, so a `kind: wasm` step does not take it. A 409 that `resolve` itself returned would be an ordinary non-success status in the table below, not that digest-mismatch branch.

| Catalog outcome on `resolve` | [`PluginError`](crate::plugin::PluginError) | [`ToolError`](noetl_tools::error::ToolError) | Default `retry_on` (absent) |
| --- | --- | --- | --- |
| `reqwest` error on send or body read (connect, reset, the 120s client timeout) | `Source::Transport` | `Io` | retried |
| HTTP 404 | `NotLoaded` | `Configuration` | not retried |
| HTTP 429 | `Source::Status { status: 429 }` | `Http` | retried |
| HTTP 500 through 599 inclusive (`500..600`) | `Source::Status` | `Http` | retried |
| any other non-success status, including 408 | `Source::Status` | `Configuration` | not retried |
| HTTP 2xx with no ETag | `Source::Protocol` | `Configuration` | not retried |

`resolve` maps 404 to `NotLoaded` before any other non-success status. Every remaining non-success becomes [`PluginSourceError::Status`](crate::plugin::PluginSourceError::Status) with `status.as_u16()`. Non-success statuses are classified from the status line. The body is not required for that classification.

`wasm_plugin_error_to_tool_error` then applies `status == 429 || (500..600).contains(&status)`. The range is 500, 501, …, 599. It includes 500, 501, 502, 503, 504, and 505. Every other code, including 408 and 600, stays `Configuration` when it arrives as `Source::Status`.

#### 408, 501, and 505

These codes are not named in the wasm classifier and they are not in the default `retry_on_status` list.

| Code | Catalog response today | `retry_on_status` default |
| --- | --- | --- |
| 408 | `Source::Status` → `Configuration`. `is_retryable` is false, so the step is not retried. `retry_on: [http]`, `retry_on: [timeout]`, and `retry_on_status` that includes 408 do not change that. | not in the list. A `kind: http` `Ok` result with `status_code` 408 is not retried either, unless the step's `retry_on_status` adds 408. Wasm `Ok` results do not carry `status_code`. |
| 501 | inside `500..600` → `Http`. Retried when `retry_on` is absent, or lists `http`, `connection`, or `connection_error`. A filter of only `timeout` or only `io` does not retry it. | not in the list. That absence does not stop the catalog path, because the catalog path uses the `Http` class rather than `retry_on_status`. |
| 505 | same as 501 | not in the list, same as 501 |

500 is the same catalog class as 501 (retried by default) and is also absent from `DEFAULT_RETRY_ON_STATUS`. For a `kind: http` tool, a non-2xx response is `Ok(ToolResult)` with `data.status_code`, and the noetl-tools test of the default policy retries 429 and 503, and does not retry 404 or 500. That `Ok`-result rule is the status list. The wasm catalog rule is the 429 / 500–599 class split above.

A server that answers the catalog GET with HTTP 408 is `Source::Status`, not a client timeout. The 120s reqwest timeout never produces a status code. It is `Source::Transport` → `Io`. `retry_on: [timeout]` does not match `io`. The absent filter and `retry_on` values `io`, `connection`, and `connection_error` do.

### Wall-clock `timeout`

The guest wall-clock guardrail is `NOETL_WASM_TIMEOUT_MS`. When the variable is unset the limit is **30000** milliseconds (`DEFAULT_PLUGIN_TIMEOUT`). `0`, `off`, `none`, or `unlimited` disables it. An unparseable value keeps 30000. The host enforces it with wasmtime epoch interruption (`Trap::Interrupt`), which `WasmPluginHost::classify` maps to `PluginError::Timeout` before a generic guest trap. The `ms` in that error is the configured limit, not the measured elapsed time.

`ToolConfig.timeout` is not read by the wasm dispatch path.

`wasm_timeout_retry_opt_in` is true only when `retry_on` is `Some` and an entry equals `"timeout"`. The parser stores categories in lowercase, so a playbook value `Timeout` is stored as `timeout`. The comparison itself is case-sensitive. Absent `retry_on` is not an opt-in.

| `retry_on` | Wall-clock `PluginError::Timeout` becomes | Retried |
| --- | --- | --- |
| absent | `Script` | no |
| present, and no entry is `timeout` (including `[http]`, `[execution]`, `[]`) | `Script` | no |
| lists `timeout` | `ExecutionFailed` | yes, after the rewrite below |

`wasm_retry_policy_for_engine` clones the policy and rewrites every stored `timeout` entry to `execution` before `execute_with_retry`. The opt-in check reads the original policy. `retry_on: [timeout, http]` is `[execution, http]` for the engine and still `[timeout, http]` for the opt-in. No other wasm failure uses `ExecutionFailed`, so a filter of `[execution]` with no `timeout` entry matches no wasm error, and the wall-clock trip stays `Script`.

The `ToolError` display keeps the plug-in text: `wasm dispatch {path}@{version} ({entry}): {path}: wall-clock limit of {ms} ms exceeded (NOETL_WASM_TIMEOUT_MS); the module was stopped`, prefixed by `Script error:` or `Execution failed:`. The text contains the path and the millisecond limit. It does not contain `timed out after`.

`retry_on: [timeout]` retries that guardrail only. Catalog transport and catalog 429 / 500–599 stay `Io` and `Http`, and those categories are not in the rewritten filter, so they are not retried.

### Other plug-in failures

These mappings do not depend on the status list.

| `PluginError` | `ToolError` | Retried under a default `retry_on` |
| --- | --- | --- |
| `Invoke` (guest trap; guardrail trips are classified first) | `Script` | no |
| `Memory` | `Script` | no |
| `FuelExhausted` (`NOETL_WASM_FUEL`, default 10000000000) | `Script` | no |
| `MemoryLimit` (`NOETL_WASM_MAX_MEMORY_MB`, default 1024) | `Script` | no |
| `Compile`, `Instantiate`, `MissingExport` | `Configuration` | no |
| `Host` (including `set_fuel` when the engine is not metering fuel) | `Configuration` | no |
| `NotLoaded` | `Configuration` | no |
| invalid plug-in config (`wasm_config_to_ref`, before the guest is loaded) | `Configuration` | no |

`wasm_config_to_ref` runs at the start of `dispatch_wasm`, inside the attempt. It returns [`ToolError::Configuration`](noetl_tools::error::ToolError::Configuration) directly, not a [`PluginError`](crate::plugin::PluginError). The strings are: missing `plugin`, `plugin.path` missing or not a string, `plugin.version` missing or not an integer, and `plugin.version` out of `u32` range. Serializing `args` or `input` to bytes, if that fails, is the same class. `plugin.entry` that is absent or not a string is not an error. The entry defaults to `run`. [`ToolError::is_retryable`](noetl_tools::error::ToolError::is_retryable) is false for `Configuration`, so the engine returns that error without another attempt. This is a dispatch error. It is not the pre-dispatch `"malformed tool config"` `call.error`.

Fuel exhaustion, the memory cap, and the wall-clock interrupt are classified in `WasmPluginHost::classify` before the `Invoke` fallback. A guest `unreachable` stays `Invoke`.

### Backoff

`delay_for_retry(n)` uses a 1-based retry number (`n.max(1)`):

| Strategy | Delay before that retry |
| --- | --- |
| `exponential` (default) | `initial_delay_ms * backoff_multiplier.powi((n - 1).min(64) as i32)` |
| `linear` | `initial_delay_ms * n` |
| `fixed`, also the name `constant` | `initial_delay_ms` |

The value is then capped at `max_delay_ms`, floored at 0, and truncated toward zero to whole milliseconds.

Default schedule (500 ms, multiplier 2, cap 10000): retry 1 sleeps 500 ms, retry 2 sleeps 1000 ms, retry 3 sleeps 2000 ms. The fifth exponential step would be 8000 ms and the sixth would cap at 10000 ms.

The engine stops on the first non-retryable outcome, when retries are exhausted, or when the budget refuses another attempt. The last outcome is returned unchanged.

Attempt numbering inside `execute_with_retry` starts at 1. After a retryable outcome, `attempt > max_retries` returns that outcome without sleeping. Otherwise the delay for the current `attempt` is considered, the warning `tool retry: attempt failed, retrying` is logged (`kind` = `wasm`, `max_attempts` = `max_retries + 1`), the task sleeps, and `attempt` increments. There is no wasm retry counter in the worker metrics. Those warnings are the attempt signal.

### Retry budget

`retry_budget_from_env` checks `NOETL_TOOL_RETRY_BUDGET_MS` first. When that name is unset it reads `NOETL_TOOL_RETRY_MAX_TOTAL_MS`. When both are unset the budget is 60000 ms. When both are set, the primary value is the budget. The chosen string is trimmed and parsed as `u64`. A value that does not parse logs a warning and uses 60000. An empty string does not parse.

The budget is measured from the start of the first attempt (`tokio::time::Instant`). It is checked before every retry:

1. Let `delay` be `delay_for_retry(attempt)`. When `elapsed.saturating_add(delay) > budget`, the loop logs `tool retry: retry budget exhausted, not starting another attempt` and returns the last outcome. It does not sleep.
2. The loop sleeps `delay`.
3. When `elapsed > budget` after that sleep, it logs the same exhaustion warning and returns the outcome from before the sleep. The next attempt does not start.

Both comparisons are strict `>`. An elapsed time equal to the budget still allows the next step.

The budget does not cancel an attempt that is already running. The catalog GET is bounded by the 120s client timeout, and the guest invoke is bounded by `NOETL_WASM_TIMEOUT_MS` when that guardrail is on. Those two limits do not cover the rest of the attempt. One `dispatch_wasm` can also:

- Wait on the process-wide wasm dispatcher mutex in [`run_and_apply_locked`](crate::plugin::run_and_apply_locked). The `lock().await` has no timeout. `NOETL_WASM_FLUSH_UNLOCKED` defaults to off, so the same lock is held through resolve, compile, invoke, and the capability flush. When the variable is on, the flush runs after the lock is released, and the wait for the lock still has no timeout.
- Compile on a cache miss. [`WasmPluginHost::load`](crate::plugin::WasmPluginHost::load) calls `Module::new` before the guest runs. Compile has no timeout. The wall-clock guardrail starts at invoke.
- Build off-server orchestrate input when the command is `system/orchestrate` with `__offserver_build__`. `resolve_offserver_orchestrate_input` runs before the catalog GET. Its WAL wait uses `NOETL_STATE_BUILDER_DRIVE_RETRIES` times `NOETL_STATE_BUILDER_DRIVE_RETRY_MS` (default 5 times 200 ms). That wait is not the catalog client timeout and not the guest guardrail.
- Flush capability intents after a successful guest return. [`apply_intents`](crate::plugin::apply_intents) uses the control-plane HTTP client, whose timeout is 30 seconds per request, not the 120s catalog client and not the guest guardrail. Several intents flush one after another.

The loop can finish later than the retry budget by the whole last attempt, including those phases. The first attempt is not cancelled when it runs longer than the budget. The retry after it is refused when `elapsed + delay` exceeds the budget.

### HTTP method

The retry loop does not read an HTTP method. GET, PUT, POST, PATCH, and DELETE are not separate cases. Nothing in `execute_with_retry` or the wasm wrapper skips a retry because the call is non-idempotent.

Catalog I/O on the dispatch path is one GET, from [`HttpPluginSource::resolve`](crate::plugin::PluginSource::resolve):

`GET {base}/api/internal/plugins/{path}?version={version}`

[`HttpPluginSource::fetch`](crate::plugin::PluginSource::fetch) would GET `{base}/api/internal/plugins/{path}?version={version}&digest={digest}`. `kind: wasm` dispatch does not call `fetch`.

`NOETL_WASM_RESOLVE_TTL_MS` defaults to 0, so every attempt calls `resolve` and therefore issues that GET. `ensure_loaded_by_ref` still skips compile when the resolved digest is already in the module cache. A non-zero TTL reuses a resolution younger than the TTL when that module is still compiled, and that attempt does not GET. Catalog failures happen before a successful resolve is cached, so the following attempt GETs again. The wall-clock opt-in is the wasm failure that reaches a successful resolve and can then be retried. With the default TTL, that retry GETs again too.

Host capability calls (`result_put`, `object_put`, `event_publish`) are buffered during the synchronous guest run. The buffer is taken only after `invoke_bytes_with_entry` returns `Ok`, and `apply_intents` runs only after that success. A failed attempt drops the buffer. A later attempt does not repeat those host writes.

`result_put` is flushed with `PUT /api/result/{execution_id}` after the guest returns `Ok`. That PUT is outside the retry decision. A guest trap after a `result_put` intent sends no PUT. A flush that fails after a successful guest run (including an HTTP 500 from the result store) is `Ok(ToolResult::error)` with the `output_b64` / `flush` data and no `status_code`, so the engine does not retry it. That flush has already been attempted. Earlier intents in the same flush may already have been applied.

HTTP the guest performs on its own, not through those host imports, is invisible to this policy. A retryable failure invokes the guest again. The worker does not inspect whether that guest call was a PUT.

### Where the code lives

| Behavior | Location |
| --- | --- |
| Loop, `timeout` to `execution` rewrite, status-to-[`ToolError`](noetl_tools::error::ToolError) map, `wasm_config_to_ref` | `src/executor/command.rs` (`dispatch_wasm_with_retry`, `wasm_retry_policy_for_engine`, `wasm_timeout_retry_opt_in`, `wasm_plugin_error_to_tool_error`, `wasm_config_to_ref`) |
| Catalog GET on the dispatch path | [`HttpPluginSource::resolve`](crate::plugin::PluginSource::resolve) |
| Guardrail classification (`Timeout`, `FuelExhausted`, `MemoryLimit`) | `src/plugin.rs` (`WasmPluginHost::classify`) |
| Defaults, `retry_on`, `retry_on_status`, backoff, budget | [`noetl_tools::retry`](noetl_tools::retry) in `noetl-tools` 6.4.2 (`RetryConfig`, `execute_with_retry`, `retry_budget_from_env`) |
