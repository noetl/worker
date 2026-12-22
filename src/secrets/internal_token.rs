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
//! [`load_and_scrub`] is the only read. It copies the value, then on Unix
//! overwrites that value's bytes in the process environment and `remove_var`s
//! the name, before the multi-thread runtime exists. The resolved token is
//! passed into the control-plane client, the materializer, and the projector.
//! Nothing after startup consults the process environment for it, so a step
//! subprocess cannot inherit it. `noetl-tools` 6.3.0 also strips the name from
//! tool subprocesses (`subprocess_env`, default mode `inherit-minus-deny`, no
//! worker-side switch).
//!
//! `remove_var` only drops libc's pointer. On Linux `/proc/<pid>/environ`
//! reads the live initial environment block, so the value bytes have to be
//! overwritten first or they stay visible there. [`crate::secrets::file_env::hydrate`]
//! does that overwrite before `set_var`: `setenv` points the slot at a new
//! heap copy and would otherwise leave the original stack value in the block.
//! The variable's name can remain, and a step `env:` entry is applied later
//! by the tool. Neither is an OS isolation boundary.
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

/// Serialises tests that mutate or read the environment variables shared by
/// the internal-token, materializer, and projector config tests:
/// [`ENV_NAME`] and its `_FILE` companion, `NOETL_MATERIALIZER_ENABLED`, and
/// `NOETL_PROJECTOR_ENABLED`.
///
/// `cargo test` runs tests in parallel in one process. A test that only reads
/// one of these must hold the lock too: otherwise it observes another test's
/// in-progress write and either fails or, worse, returns early and passes.
#[cfg(test)]
pub(crate) static PROCESS_ENV_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());

/// Restores process environment variables when dropped, including on a failed
/// assertion. Capture before mutating. Declare the guard after
/// [`PROCESS_ENV_LOCK`] so the restore runs while the lock is still held.
#[cfg(test)]
pub(crate) struct EnvRestore {
    saved: Vec<(&'static str, Option<std::ffi::OsString>)>,
}

#[cfg(test)]
impl EnvRestore {
    /// `var_os`, not `var`: a non-UTF-8 value must be put back as it was,
    /// not dropped because it failed to decode.
    pub(crate) fn capture(keys: &[&'static str]) -> Self {
        Self {
            saved: keys.iter().map(|k| (*k, std::env::var_os(k))).collect(),
        }
    }
}

#[cfg(test)]
impl Drop for EnvRestore {
    fn drop(&mut self) {
        for (key, prev) in &self.saved {
            match prev {
                Some(value) => unsafe { std::env::set_var(key, value) },
                None => unsafe { std::env::remove_var(key) },
            }
        }
    }
}

/// Removes a temporary directory tree when dropped, including on a failed
/// assertion. Create the directory with [`std::fs::create_dir`] first so an
/// existing path is not adopted, then hold the guard for the rest of the test.
#[cfg(test)]
pub(crate) struct TempDirGuard {
    path: std::path::PathBuf,
}

#[cfg(test)]
impl TempDirGuard {
    pub(crate) fn new(path: std::path::PathBuf) -> Self {
        Self { path }
    }
}

#[cfg(test)]
impl Drop for TempDirGuard {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.path);
    }
}

/// Child-process marker for tests that call raw `libc::getenv` /
/// `zero_current_environ_value`. The value is the full test name, so an
/// ambient flag cannot divert a different test.
#[cfg(test)]
const RAW_ENVIRON_CHILD: &str = "NOETL_RAW_ENVIRON_TEST_CHILD";

/// Run `body` in a single-test child process.
///
/// `zero_current_environ_value` reads raw `libc::getenv` and overwrites the
/// value bytes in place, bypassing Rust std's internal `ENV_LOCK`. Other
/// unlocked tests in this crate can concurrently call `set_var` / `remove_var`
/// or read the environment. Re-executing the one test that needs that write
/// gives it a process where no other test can race `environ`.
///
/// The child is recognised only when this process was invoked with `--exact`
/// and `test_name`, **and** [`RAW_ENVIRON_CHILD`] is set to `test_name`. After
/// `body` returns without panicking the child prints a sentinel that contains
/// `test_name`, so a renamed test cannot pass with zero tests run.
#[cfg(test)]
pub(crate) fn run_isolated_raw_environ_test(test_name: &str, body: impl FnOnce()) {
    let invoked_as_exact_child = std::env::args().any(|arg| arg == "--exact")
        && std::env::args().any(|arg| arg == test_name);
    if invoked_as_exact_child && std::env::var(RAW_ENVIRON_CHILD).ok().as_deref() == Some(test_name)
    {
        body();
        println!("RAW_ENVIRON_CHILD_OK:{test_name}");
        return;
    }

    let exe = std::env::current_exe().expect("current_exe");
    let mut cmd = std::process::Command::new(&exe);
    cmd.arg("--exact")
        .arg(test_name)
        .arg("--test-threads=1")
        .arg("--nocapture")
        .env_clear()
        .env(RAW_ENVIRON_CHILD, test_name);
    if let Some(ld) = std::env::var_os("LD_LIBRARY_PATH") {
        cmd.env("LD_LIBRARY_PATH", ld);
    }
    #[cfg(target_os = "macos")]
    {
        if let Some(dyld) = std::env::var_os("DYLD_LIBRARY_PATH") {
            cmd.env("DYLD_LIBRARY_PATH", dyld);
        }
        if let Some(dyld) = std::env::var_os("DYLD_FALLBACK_LIBRARY_PATH") {
            cmd.env("DYLD_FALLBACK_LIBRARY_PATH", dyld);
        }
    }
    // cargo llvm-cov sets LLVM_PROFILE_FILE in the parent. env_clear would
    // drop it, and the child would write default*.profraw into the working
    // directory.
    if let Some(profile) = std::env::var_os("LLVM_PROFILE_FILE") {
        cmd.env("LLVM_PROFILE_FILE", profile);
    }
    let out = cmd.output().expect("spawn isolated raw-environ child");
    let stdout = String::from_utf8_lossy(&out.stdout);
    let stderr = String::from_utf8_lossy(&out.stderr);
    let sentinel = format!("RAW_ENVIRON_CHILD_OK:{test_name}");
    assert!(
        out.status.success() && stdout.contains(&sentinel),
        "isolated child {test_name} status {:?} stdout {stdout} stderr {stderr}",
        out.status,
    );
}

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
    // Same accept-set as `HeaderValue::from_str`: `0x20..=0x7E`, tab, and
    // `0x80..=0xFF`. Checking here means `build_http_client` is not the first
    // place a bad token fails, and it cannot panic the process via `unwrap`.
    if reqwest::header::HeaderValue::from_str(trimmed).is_err() {
        return Err(InvalidInternalApiToken);
    }
    Ok(Some(InternalApiToken(trimmed.to_string())))
}

/// Read [`ENV_NAME`], scrub it out of the process environment, and normalise.
///
/// The value is copied first. On Unix the bytes `getenv` still points at are
/// then overwritten with zeros, and only after that does `remove_var` drop
/// libc's pointer. `remove_var` alone leaves those bytes in place; on Linux
/// `/proc/<pid>/environ` is the initial environment block, so a pointer that
/// still addresses that block keeps the secret visible until the bytes
/// themselves are cleared. The copy is wiped after it has been parsed.
///
/// The variable's name can remain in the block. A step `env:` entry is applied
/// by the tool after this, on purpose. Neither is an OS isolation boundary:
/// a same-user child can still read a secret file such as
/// `NOETL_INTERNAL_API_TOKEN_FILE`.
///
/// Scrubbing happens before validation so a value we refuse to use is not left
/// for a child if the caller keeps running after the error.
///
/// # Single-threaded invariant
///
/// `std::env::remove_var` and the in-place overwrite are `unsafe` in Rust 2024
/// because they mutate the process environment. A concurrent `std::env::var`
/// or C `getenv` on another thread is undefined behavior. In edition 2021
/// `remove_var` is still callable without an `unsafe` block, but the race is
/// unchanged.
///
/// `main` calls this after `dotenv` and [`crate::secrets::file_env::hydrate`],
/// and before `tokio::runtime::Builder` starts the multi-thread runtime, while
/// the process is still single-threaded. Do not call it from a worker task.
/// Overwriting is sound only in that window: `getenv`'s pointer is the live
/// environment string, and no other thread is reading it.
pub fn load_and_scrub() -> Result<Option<InternalApiToken>, InvalidInternalApiToken> {
    // Copy before the overwrite. Zeroing first would make this read zeros.
    let raw = std::env::var_os(ENV_NAME);
    #[cfg(unix)]
    zero_current_environ_value(ENV_NAME);
    // SAFETY: see the invariant on this function. The only production caller
    // is `main`, before any runtime thread exists.
    unsafe { std::env::remove_var(ENV_NAME) };
    let parsed = match raw.as_deref() {
        None => Ok(None),
        Some(value) => match value.to_str() {
            None => Err(InvalidInternalApiToken),
            Some(text) => normalize(Some(text)),
        },
    };
    wipe_owned_env_copy(raw);
    parsed
}

/// Overwrite the current value of `name` with zeros, in place.
///
/// `getenv` returns a pointer at the value inside the `NAME=value` string the
/// process environment holds. On Linux `/proc/<pid>/environ` reads that
/// initial block live. `setenv` / `std::env::set_var` replaces the pointer
/// with a heap copy and leaves the old bytes in the block, so this has to run
/// *before* [`crate::secrets::file_env::hydrate`] calls `set_var`, and again
/// in [`load_and_scrub`] before `remove_var`. `remove_var` itself does not
/// clear the bytes.
///
/// An empty value is a pointer at the terminating NUL. The length is then 0
/// and [`std::ptr::write_bytes`] writes nothing. A missing variable is a null
/// pointer and is left alone. `getenv` returns a NUL-terminated C string, so
/// the scan runs to that NUL with no length cap.
#[cfg(unix)]
pub(crate) fn zero_current_environ_value(name: &str) {
    // Rust 2024 makes this block `unsafe` to declare; the call is unsafe in
    // every edition because it reads process-global mutable state.
    unsafe extern "C" {
        fn getenv(name: *const std::ffi::c_char) -> *mut std::ffi::c_char;
    }

    let Ok(c_name) = std::ffi::CString::new(name) else {
        return;
    };
    // SAFETY: callers are `load_and_scrub` and `file_env::hydrate`, both from
    // `main` while the process is still single-threaded, before the runtime
    // exists. No other thread is in `getenv` / `setenv` / `putenv`.
    //
    // POSIX does not promise that `getenv` returns a mutable buffer. The
    // pointer is writable in practice on glibc, musl, and macOS during this
    // single-threaded startup window, which is the only place we write it.
    // The scan stops at the first NUL, so `write_bytes` stays inside the
    // value and does not touch the terminator.
    unsafe {
        let ptr = getenv(c_name.as_ptr());
        if ptr.is_null() {
            return;
        }
        let mut len = 0usize;
        while *ptr.add(len) != 0 {
            len += 1;
        }
        std::ptr::write_bytes(ptr, 0, len);
    }
}

/// Wipe the copy [`load_and_scrub`] took before it cleared the environment.
fn wipe_owned_env_copy(raw: Option<std::ffi::OsString>) {
    use zeroize::Zeroize;
    let Some(raw) = raw else {
        return;
    };
    #[cfg(unix)]
    {
        use std::os::unix::ffi::OsStringExt;
        let mut bytes = raw.into_vec();
        bytes.zeroize();
    }
    #[cfg(not(unix))]
    {
        if let Ok(mut text) = raw.into_string() {
            text.zeroize();
        }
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
        run_isolated_raw_environ_test(
            "secrets::internal_token::tests::scrub_trims_a_real_token_and_a_child_does_not_inherit_it",
            || {
                let _g = lock();
                let _restore = EnvRestore::capture(&[ENV_NAME]);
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
            },
        );
    }

    #[test]
    fn scrub_treats_whitespace_as_absent_and_still_removes_the_var() {
        run_isolated_raw_environ_test(
            "secrets::internal_token::tests::scrub_treats_whitespace_as_absent_and_still_removes_the_var",
            || {
                let _g = lock();
                let _restore = EnvRestore::capture(&[ENV_NAME]);
                unsafe { std::env::set_var(ENV_NAME, " \n\t") };
                assert!(load_and_scrub().unwrap().is_none());
                assert!(std::env::var_os(ENV_NAME).is_none());
                assert_eq!(sh_var(ENV_NAME, false), "UNSET");
            },
        );
    }

    #[test]
    fn scrub_rejects_an_embedded_newline_without_panicking_and_removes_the_var() {
        run_isolated_raw_environ_test(
            "secrets::internal_token::tests::scrub_rejects_an_embedded_newline_without_panicking_and_removes_the_var",
            || {
                let _g = lock();
                let _restore = EnvRestore::capture(&[ENV_NAME]);
                let secret = "zzqsplit\nsecretvalue";
                unsafe { std::env::set_var(ENV_NAME, secret) };
                let err = load_and_scrub().expect_err("embedded newline");
                let msg = err.to_string();
                assert!(!msg.contains("zzqsplit"), "{msg}");
                assert!(!msg.contains("secretvalue"), "{msg}");
                assert!(std::env::var_os(ENV_NAME).is_none());
                assert_eq!(sh_var(ENV_NAME, false), "UNSET");
            },
        );
    }

    #[cfg(unix)]
    #[test]
    fn scrub_rejects_non_utf8_without_panicking_and_removes_the_var() {
        run_isolated_raw_environ_test(
            "secrets::internal_token::tests::scrub_rejects_non_utf8_without_panicking_and_removes_the_var",
            || {
                use std::os::unix::ffi::OsStringExt;
                let _g = lock();
                let _restore = EnvRestore::capture(&[ENV_NAME]);
                let raw = std::ffi::OsString::from_vec(b"tok\xffen".to_vec());
                unsafe { std::env::set_var(ENV_NAME, &raw) };
                let err = load_and_scrub().expect_err("non-utf8");
                assert!(!err.to_string().contains("tok"));
                assert!(std::env::var_os(ENV_NAME).is_none());
            },
        );
    }

    /// The parent still has the token. `noetl-tools`' filter, which the shell /
    /// python / agent spawn sites apply by default, must keep it out of the
    /// child. No `NOETL_SUBPROCESS_ENV_MODE` is set: the crate default
    /// (`inherit-minus-deny`) is what the worker ships.
    #[test]
    fn tools_filter_strips_the_token_from_a_child_even_when_the_parent_has_it() {
        let _g = lock();
        let _restore = EnvRestore::capture(&[ENV_NAME]);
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
    }

    /// `remove_var` drops the pointer and leaves the value bytes. The Unix
    /// scrub has to zero the string `getenv` returns before that drop.
    #[cfg(unix)]
    #[test]
    fn unix_scrub_zeroes_the_value_bytes_before_unset() {
        run_isolated_raw_environ_test(
            "secrets::internal_token::tests::unix_scrub_zeroes_the_value_bytes_before_unset",
            || {
                unsafe extern "C" {
                    fn getenv(name: *const std::ffi::c_char) -> *mut std::ffi::c_char;
                }
                let _g = lock();
                let _restore = EnvRestore::capture(&[ENV_NAME]);
                let secret = "environ-bytes-must-be-zero";
                unsafe { std::env::set_var(ENV_NAME, secret) };
                let c_name = std::ffi::CString::new(ENV_NAME).unwrap();
                let ptr = unsafe { getenv(c_name.as_ptr()) };
                assert!(!ptr.is_null(), "getenv must see the value just set");
                {
                    let before =
                        unsafe { std::slice::from_raw_parts(ptr as *const u8, secret.len()) };
                    assert_eq!(before, secret.as_bytes());
                }

                super::zero_current_environ_value(ENV_NAME);

                let after = unsafe { std::slice::from_raw_parts(ptr as *const u8, secret.len()) };
                assert!(
                    after.iter().all(|b| *b == 0),
                    "value bytes must be zeros before remove_var, got {after:?}"
                );
            },
        );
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

    /// The token is in the child's *initial* environment, which is the block
    /// `/proc/self/environ` reads. During a dual-run, `hydrate` must zero the
    /// original env value in that block before `setenv`; `setenv` then hangs a
    /// heap copy of the file value off the `environ` slot, so the file value
    /// itself never occupies the initial block. `load_and_scrub` zeroes
    /// whatever `getenv` currently points at (the initial env value, or that
    /// heap copy) and then `remove_var`s the name. The `!contains(file_secret)`
    /// check is a sanity assertion that the heap file value did not leak into
    /// `/proc/self/environ`; it is not a test of stack scrubbing.
    #[cfg(target_os = "linux")]
    #[test]
    fn linux_proc_environ_drops_the_initial_token() {
        const CHILD: &str = "NOETL_ENVIRON_SCRUB_CHILD";
        const MODE: &str = "NOETL_ENVIRON_SCRUB_MODE";
        const ENV_SECRET: &str = "init-env-token-9f3c";
        const FILE_SECRET: &str = "file-token-a17b";
        const TEST_NAME: &str =
            "secrets::internal_token::tests::linux_proc_environ_drops_the_initial_token";

        // The parent cargo-test process must not take the child path just
        // because CHILD is present in the ambient environment. The spawned
        // child is always invoked with `--exact` and this test's full name.
        let invoked_as_exact_child = std::env::args().any(|arg| arg == "--exact")
            && std::env::args().any(|arg| arg == TEST_NAME);
        if invoked_as_exact_child && std::env::var(CHILD).ok().as_deref() == Some("1") {
            linux_scrub_child(MODE, ENV_SECRET, FILE_SECRET);
            return;
        }

        let dir = std::env::temp_dir().join(format!(
            "environ-scrub-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map(|d| d.as_nanos())
                .unwrap_or(0)
        ));
        std::fs::create_dir(&dir).unwrap();
        let _cleanup = TempDirGuard::new(dir.clone());
        let file = dir.join("token");
        std::fs::write(&file, format!("{FILE_SECRET}\n")).unwrap();

        expect_child_clean("env", None::<&str>, CHILD, MODE, ENV_SECRET, TEST_NAME);
        expect_child_clean(
            "dual",
            Some(file.to_str().expect("temp path is utf-8")),
            CHILD,
            MODE,
            ENV_SECRET,
            TEST_NAME,
        );
    }

    #[cfg(target_os = "linux")]
    fn expect_child_clean(
        mode: &str,
        token_file: Option<&str>,
        child_flag: &str,
        mode_var: &str,
        env_secret: &str,
        test_name: &str,
    ) {
        let exe = std::env::current_exe().expect("current_exe");
        let mut cmd = std::process::Command::new(&exe);
        cmd.arg("--exact")
            .arg(test_name)
            .arg("--test-threads=1")
            .arg("--nocapture")
            .env_clear()
            .env(child_flag, "1")
            .env(mode_var, mode)
            .env(ENV_NAME, env_secret);
        if let Some(path) = token_file {
            cmd.env("NOETL_INTERNAL_API_TOKEN_FILE", path);
        }
        if let Some(ld) = std::env::var_os("LD_LIBRARY_PATH") {
            cmd.env("LD_LIBRARY_PATH", ld);
        }
        // cargo llvm-cov sets LLVM_PROFILE_FILE in the parent. env_clear
        // would drop it, and the child would write default*.profraw into
        // the working directory.
        if let Some(profile) = std::env::var_os("LLVM_PROFILE_FILE") {
            cmd.env("LLVM_PROFILE_FILE", profile);
        }
        let out = cmd.output().expect("spawn environ scrub child");
        let stdout = String::from_utf8_lossy(&out.stdout);
        let stderr = String::from_utf8_lossy(&out.stderr);
        assert!(
            out.status.success() && stdout.contains("SCRUB_CHILD_OK"),
            "mode {mode} status {:?} stdout {stdout} stderr {stderr}",
            out.status,
        );
        assert!(
            !stdout.contains(env_secret) && !stderr.contains(env_secret),
            "child output echoed the initial token"
        );
    }

    #[cfg(target_os = "linux")]
    fn linux_scrub_child(mode_var: &str, env_secret: &str, file_secret: &str) {
        let mode = std::env::var(mode_var).unwrap_or_default();
        let report = crate::secrets::file_env::hydrate();
        let token = crate::secrets::internal_token::load_and_scrub()
            .expect("scrub-child: load_and_scrub rejected the token");
        let environ =
            std::fs::read("/proc/self/environ").expect("scrub-child: read /proc/self/environ");
        let contains = |needle: &str| {
            environ
                .windows(needle.len())
                .any(|window| window == needle.as_bytes())
        };
        assert!(
            !contains(env_secret),
            "scrub-child: initial env token still in /proc/self/environ"
        );
        assert!(
            !contains(file_secret),
            "scrub-child: file token still in /proc/self/environ"
        );
        let ok = match mode.as_str() {
            "env" => {
                token.as_deref() == Some(env_secret)
                    && report
                        .iter()
                        .all(|(_, source)| *source != crate::secrets::file_env::Source::File)
            }
            "dual" => token.as_deref() == Some(file_secret),
            _ => false,
        };
        assert!(
            ok,
            "scrub-child: hydrate/scrub returned the wrong token for mode {mode}"
        );
        println!("SCRUB_CHILD_OK");
    }
}
