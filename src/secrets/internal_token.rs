//! The worker's one internal API bearer, read once at startup.
//!
//! `NOETL_INTERNAL_API_TOKEN` used to be read in four places, and they did not
//! agree: `client/tls.rs` treated any non-empty string as a bearer and panicked
//! (via `ControlPlaneClient::new`) when the value was not a legal HTTP header
//! — a trailing newline from a mounted file is enough; `control_plane.rs`
//! used the same non-empty check without trimming; `materializer.rs` and
//! `projector.rs` trimmed before the emptiness check but then kept the
//! untrimmed value, newline included.
//!
//! [`load_and_scrub`] is the only read. It normalises the value, then
//! `remove_var`s it before the multi-thread runtime exists, and the resolved
//! token is passed into the control-plane client, the materializer, and the
//! projector. Nothing after startup consults the process environment for it,
//! so a step subprocess cannot inherit it. `noetl-tools` 6.3.0 also strips the
//! name from tool subprocesses (`subprocess_env`, default mode
//! `inherit-minus-deny`, no worker-side switch); removing it here is what
//! keeps it out of `/proc/<pid>/environ` as well.
//!
//! # Absence versus a value that cannot be a header
//!
//! * Unset, empty, or whitespace-only (after trim) is [`None`]. A worker that
//!   does not enable the materializer or the projector starts without a bearer
//!   — the in-cluster pool reaches the server over the pod network. Enabling
//!   either loop without a token is an error, and both loops use the same
//!   [`require`] decision so they cannot disagree about what "missing" means.
//! * A value that is not a valid HTTP header (an embedded newline, another
//!   control character, non-UTF-8 bytes) is [`InvalidInternalApiToken`].
//!   Startup returns that error. It does not panic, and it does not silently
//!   drop the bearer and continue unauthenticated.

use std::fmt;

/// Process-environment name. One constant so the file hydrator, the scrub,
/// and the control-plane client cannot drift onto different spellings.
pub const ENV_NAME: &str = "NOETL_INTERNAL_API_TOKEN";

/// Serialises tests that mutate [`ENV_NAME`] (and its `_FILE` companion).
/// `cargo test` runs tests in parallel in one process.
#[cfg(test)]
pub(crate) static PROCESS_ENV_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());

/// Bearer for `/api/internal/*` and the control-plane client's default
/// `Authorization` header.
///
/// `Debug` prints `"[REDACTED]"`, never the raw value. There is no `Display`
/// impl: formatting the token has to go through [`Self::as_str`] at the
/// `bearer_auth` call.
#[derive(Clone, PartialEq, Eq)]
pub struct InternalApiToken(String);

impl InternalApiToken {
    /// The header value, without a `Bearer ` prefix.
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl std::ops::Deref for InternalApiToken {
    type Target = str;

    fn deref(&self) -> &str {
        &self.0
    }
}

impl fmt::Debug for InternalApiToken {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("\"[REDACTED]\"")
    }
}

/// `NOETL_INTERNAL_API_TOKEN` is set, but it cannot be sent as an HTTP header.
///
/// The display text deliberately does not include the value.
#[derive(Debug)]
pub struct InvalidInternalApiToken;

impl fmt::Display for InvalidInternalApiToken {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(
            "NOETL_INTERNAL_API_TOKEN is not a valid HTTP header value \
             (embedded newline, other control character, or non-UTF-8 bytes). \
             Refusing to start rather than panicking when the control-plane \
             client builds its Authorization header",
        )
    }
}

impl std::error::Error for InvalidInternalApiToken {}

/// The token a feature requires is absent (unset, empty, or whitespace-only).
///
/// Callers add their own context naming the feature and the endpoint. The
/// decision itself — `None` means missing, with no second trim and no read of
/// the environment — lives here so the materializer and the projector cannot
/// disagree.
#[derive(Debug)]
pub struct MissingInternalApiToken;

impl fmt::Display for MissingInternalApiToken {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("NOETL_INTERNAL_API_TOKEN is empty")
    }
}

impl std::error::Error for MissingInternalApiToken {}

/// `token` when the feature is enabled, or [`MissingInternalApiToken`].
pub fn require(
    token: Option<&InternalApiToken>,
) -> Result<InternalApiToken, MissingInternalApiToken> {
    token.cloned().ok_or(MissingInternalApiToken)
}

/// Trim, reject empty, and reject bytes `reqwest` will not put in a header.
///
/// Does not read or write the process environment. A trailing newline left by
/// a mounted file trims away. A newline in the middle is an error, not a panic
/// and not a silently dropped bearer.
pub fn normalize(raw: Option<&str>) -> Result<Option<InternalApiToken>, InvalidInternalApiToken> {
    let Some(raw) = raw else {
        return Ok(None);
    };
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Ok(None);
    }
    // Same accept-set as `HeaderValue::from_str`: visible ASCII plus tab.
    // Checking here means `build_http_client` is not the first place a bad
    // token fails, and it cannot panic the process via `unwrap`.
    if reqwest::header::HeaderValue::from_str(trimmed).is_err() {
        return Err(InvalidInternalApiToken);
    }
    Ok(Some(InternalApiToken(trimmed.to_string())))
}

/// Read [`ENV_NAME`], remove it from the process environment, and normalise.
///
/// Removal happens before validation so a value we refuse to use is not left
/// behind for a child if the caller keeps running after the error.
///
/// # Single-threaded invariant
///
/// `std::env::remove_var` is `unsafe` in Rust 2024 because it mutates the
/// process environment. A concurrent `std::env::var` or C `getenv` on another
/// thread is undefined behavior. In edition 2021 the same functions are still
/// callable without an `unsafe` block, but the race is unchanged.
///
/// `main` calls this after `dotenv` and [`crate::secrets::file_env::hydrate`],
/// and before `tokio::runtime::Builder` starts the multi-thread runtime, while
/// the process is still single-threaded. Do not call it from a worker task.
pub fn load_and_scrub() -> Result<Option<InternalApiToken>, InvalidInternalApiToken> {
    let raw = std::env::var_os(ENV_NAME);
    // SAFETY: see the invariant on this function. The only production caller
    // is `main`, before any runtime thread exists.
    unsafe { std::env::remove_var(ENV_NAME) };
    match raw {
        None => Ok(None),
        Some(value) => match value.to_str() {
            None => Err(InvalidInternalApiToken),
            Some(text) => normalize(Some(text)),
        },
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn lock() -> std::sync::MutexGuard<'static, ()> {
        PROCESS_ENV_LOCK.lock().unwrap_or_else(|e| e.into_inner())
    }

    fn sh_var(name: &str, filtered: bool) -> String {
        let script = format!("printf '%s' \"${{{name}-UNSET}}\"");
        let mut cmd = std::process::Command::new("/bin/sh");
        cmd.arg("-c").arg(script);
        if filtered {
            // The same two calls every noetl-tools spawn site makes
            // (`shell`, `python`, `agent`) before step `env:`.
            cmd.env_clear()
                .envs(noetl_tools::subprocess_env::filtered_process_env());
        }
        let out = cmd.output().expect("spawn /bin/sh");
        assert!(out.status.success(), "sh exited {:?}", out.status);
        String::from_utf8_lossy(&out.stdout).into_owned()
    }

    #[test]
    fn normalize_trims_and_treats_empty_as_absent() {
        assert!(normalize(None).unwrap().is_none());
        assert!(normalize(Some("")).unwrap().is_none());
        assert!(normalize(Some("   ")).unwrap().is_none());
        assert!(normalize(Some("\n")).unwrap().is_none());
        assert!(normalize(Some(" \r\n\t ")).unwrap().is_none());
        assert_eq!(
            normalize(Some("  token  ")).unwrap().unwrap().as_str(),
            "token"
        );
        assert_eq!(
            normalize(Some("token\n")).unwrap().unwrap().as_str(),
            "token"
        );
        assert_eq!(
            normalize(Some("\r\n token \r\n"))
                .unwrap()
                .unwrap()
                .as_str(),
            "token"
        );
    }

    #[test]
    fn normalize_rejects_embedded_newline_and_control_bytes_without_panicking() {
        // `HeaderValue::from_str` is the accept-set. Non-ASCII that the header
        // type allows (for example `töken`) is a usable bearer, not an error.
        for raw in ["ab\ncd", "ab\rcd", "ab\u{0000}cd", "ab\u{007f}cd"] {
            let err = normalize(Some(raw)).expect_err(raw);
            let msg = err.to_string();
            assert!(!msg.contains("ab"), "{msg}");
            assert!(msg.contains("not a valid HTTP header value"), "{msg}");
        }
    }

    #[test]
    fn debug_of_the_token_never_contains_the_value() {
        let secret = "debug-secret-token-value";
        let token = normalize(Some(secret)).unwrap().unwrap();
        let owned = format!("{token:?}");
        let present = format!("{:?}", Some(token.clone()));
        let absent = format!("{:?}", None::<InternalApiToken>);
        assert_eq!(owned, "\"[REDACTED]\"");
        assert_eq!(present, "Some(\"[REDACTED]\")");
        assert_eq!(absent, "None");
        assert!(!owned.contains(secret));
        assert!(!present.contains(secret));
        assert!(!absent.contains(secret));
    }

    #[test]
    fn require_is_none_or_the_same_token() {
        assert!(require(None).is_err());
        let token = normalize(Some("needed")).unwrap().unwrap();
        assert_eq!(require(Some(&token)).unwrap().as_str(), "needed");
        let msg = require(None).unwrap_err().to_string();
        assert!(msg.contains("NOETL_INTERNAL_API_TOKEN is empty"));
        assert!(!msg.contains("needed"));
    }

    #[test]
    fn scrub_trims_a_real_token_and_a_child_does_not_inherit_it() {
        let _g = lock();
        let secret = "f1-token-should-not-leak";
        // SAFETY: this test holds PROCESS_ENV_LOCK. Other threads exist; this
        // is the same hazard as the other env-mutating tests in the crate.
        // Production `main` calls `load_and_scrub` before any of them.
        unsafe { std::env::set_var(ENV_NAME, format!("  {secret}\n")) };
        assert_eq!(sh_var(ENV_NAME, false), format!("  {secret}\n"));
        let got = load_and_scrub().unwrap().unwrap();
        assert_eq!(got.as_str(), secret);
        assert!(std::env::var_os(ENV_NAME).is_none());
        assert_eq!(sh_var(ENV_NAME, false), "UNSET");
        let rendered = format!("{got:?}");
        assert!(!rendered.contains(secret));
        assert!(rendered.contains("[REDACTED]"));
    }

    #[test]
    fn scrub_treats_whitespace_as_absent_and_still_removes_the_var() {
        let _g = lock();
        unsafe { std::env::set_var(ENV_NAME, " \n\t") };
        assert!(load_and_scrub().unwrap().is_none());
        assert!(std::env::var_os(ENV_NAME).is_none());
        assert_eq!(sh_var(ENV_NAME, false), "UNSET");
    }

    #[test]
    fn scrub_rejects_an_embedded_newline_without_panicking_and_removes_the_var() {
        let _g = lock();
        let secret = "zzqsplit\nsecretvalue";
        unsafe { std::env::set_var(ENV_NAME, secret) };
        let err = load_and_scrub().expect_err("embedded newline");
        let msg = err.to_string();
        assert!(!msg.contains("zzqsplit"), "{msg}");
        assert!(!msg.contains("secretvalue"), "{msg}");
        assert!(std::env::var_os(ENV_NAME).is_none());
        assert_eq!(sh_var(ENV_NAME, false), "UNSET");
    }

    #[cfg(unix)]
    #[test]
    fn scrub_rejects_non_utf8_without_panicking_and_removes_the_var() {
        use std::os::unix::ffi::OsStringExt;
        let _g = lock();
        let raw = std::ffi::OsString::from_vec(b"tok\xffen".to_vec());
        unsafe { std::env::set_var(ENV_NAME, &raw) };
        let err = load_and_scrub().expect_err("non-utf8");
        assert!(!err.to_string().contains("tok"));
        assert!(std::env::var_os(ENV_NAME).is_none());
    }

    /// The parent still has the token. `noetl-tools`' filter, which the shell /
    /// python / agent spawn sites apply by default, must keep it out of the
    /// child. No `NOETL_SUBPROCESS_ENV_MODE` is set: the crate default
    /// (`inherit-minus-deny`) is what the worker ships.
    #[test]
    fn tools_filter_strips_the_token_from_a_child_even_when_the_parent_has_it() {
        let _g = lock();
        let secret = "f6-token-should-not-leak";
        unsafe { std::env::set_var(ENV_NAME, secret) };
        assert_eq!(
            sh_var(ENV_NAME, false),
            secret,
            "the unfiltered child must see the token, or this test proves nothing"
        );
        let filtered = noetl_tools::subprocess_env::filtered_process_env();
        assert!(
            filtered
                .iter()
                .all(|(k, _)| k != std::ffi::OsStr::new(ENV_NAME)),
            "filtered_process_env still carries {ENV_NAME}"
        );
        assert_eq!(sh_var(ENV_NAME, true), "UNSET");
        let path = sh_var("PATH", true);
        assert!(
            path != "UNSET" && !path.is_empty(),
            "the filtered child must still receive PATH, got {path:?}"
        );
        unsafe { std::env::remove_var(ENV_NAME) };
    }

    #[test]
    fn scrub_runs_after_hydrate_and_before_the_runtime() {
        let src = include_str!("../main.rs");
        let body_start = src
            .find("fn main()")
            .expect("main.rs must define fn main()");
        let body = &src[body_start..];
        let hydrate = body
            .find("file_env::hydrate()")
            .expect("main() must hydrate *_FILE before reading the token");
        let scrub = body
            .find("internal_token::load_and_scrub()")
            .expect("main() must scrub the token");
        let runtime = body
            .find("Builder::new_multi_thread")
            .expect("main() must build the runtime after the scrub");
        assert!(
            hydrate < scrub,
            "file hydration must run first so the *_FILE value is what gets read"
        );
        assert!(
            scrub < runtime,
            "load_and_scrub() must run before the multi-thread runtime starts \
             (remove_var is unsafe once another thread exists, Rust 2024)"
        );
        for reader in ["WorkerConfig::from_env", "envy::prefixed"] {
            if let Some(at) = body.find(reader) {
                assert!(scrub < at, "load_and_scrub() must run before {reader}");
            }
        }
    }
}
