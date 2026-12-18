//! Command execution module.
//!
//! With the default `wasm-plugin` feature, `kind: wasm` HTTP retry
//! (`retry_on`, the status-code list, backoff, and the retry budget) is
//! specified below. The same text is kept in `docs/wasm-retry.md`.

#![doc = include_str!("../../docs/wasm-retry.md")]

pub(crate) mod agent_host;
mod auth_alias;
mod case_evaluator;
pub(crate) mod command;
mod keychain_namespace;
pub(crate) mod mcp;

pub use case_evaluator::CaseEvaluator;
pub use command::CommandExecutor;
