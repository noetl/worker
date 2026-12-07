//! **The `async-nats` version must be unique in the dependency graph, and that
//! requirement cannot be expressed as a range.**
//!
//! This crate pins `async-nats = "0.47"`, the client `noetl-tools` has linked
//! since 4.0.6 (this crate is on 6.x, which is past the 4.3 adoption in
//! noetl/worker#381). It used to pin 0.38. Any resolution that picked both put
//! two incompatible `async_nats::jetstream::Context` types in one graph and
//! `src/spool_runtime.rs` failed with `E0308`.
//!
//! ⚠⚠ Two release runs (v6.2.2, v6.2.3) failed exactly that way after
//! ~45-minute builds, on commits whose `cargo test --locked` was **green** —
//! because the test job resolved from the committed lock and the image never
//! did. `cargo chef cook` works from `recipe.json`, a skeleton reconstruction
//! of the manifests, and writes its own `Cargo.lock` over whatever is in the
//! build directory. So `~4.0` plus a lock plus `--locked` was still not enough:
//! the cook stage resolved 4.0.6 regardless.
//!
//! An **exact** pin removes the resolver from the decision. This test keeps it
//! exact, because the next person to "tidy up" a `=` into a `^` would not see
//! a failure for ~45 minutes and would see it in a stage no local command runs.

const CARGO_TOML: &str = include_str!("../Cargo.toml");

#[test]
fn noetl_tools_is_pinned_exactly() {
    assert!(
        CARGO_TOML.len() > 1000,
        "Cargo.toml read as {} bytes — the check below would be vacuous",
        CARGO_TOML.len()
    );
    let line = CARGO_TOML
        .lines()
        .map(str::trim)
        .find(|l| l.starts_with("noetl-tools = "))
        .expect("noetl-tools is a dependency");
    assert!(
        line.contains("\"=") || line.contains("= \"="),
        "⚠ noetl-tools must be pinned EXACTLY (`=x.y.z`). A range delegates the \
         async-nats version to whichever resolver runs last, and the image build's \
         cook stage does not honour the lock — so a range here fails the release \
         ~45 minutes in, in a stage no local command exercises. Found:\n  {line}"
    );
}

/// The invariant the pin exists to protect, asserted against the resolved lock
/// rather than against the manifest.
#[test]
fn exactly_one_async_nats_version_is_resolved() {
    let lock = include_str!("../Cargo.lock");
    let n = lock.matches("name = \"async-nats\"").count();
    assert_eq!(
        n, 1,
        "⚠ {n} async-nats versions in Cargo.lock. Two means `spool_runtime.rs` will fail \
         with E0308 on `async_nats::jetstream::Context` — the shipped build's failure mode, \
         not a tidiness issue."
    );
    let tools = lock.matches("name = \"noetl-tools\"").count();
    assert_eq!(tools, 1, "{tools} noetl-tools versions in Cargo.lock");
}

/// noetl/worker#381: one async-nats, and it is 0.47, with noetl-tools at least
/// 4.3 (pipeline `auth:` preservation and the rhai helpers). Asserted against
/// the lock the test job and `--locked` image build actually compile.
#[test]
fn resolved_async_nats_is_0_47_and_tools_is_at_least_4_3() {
    let lock = include_str!("../Cargo.lock");
    let nats = package_version(lock, "async-nats").expect("async-nats is in the lock");
    assert!(
        nats.starts_with("0.47."),
        "async-nats resolved to {nats}; the worker and noetl-tools must share 0.47"
    );
    let tools = package_version(lock, "noetl-tools").expect("noetl-tools is in the lock");
    let (major, minor) = major_minor(tools);
    assert!(
        major > 4 || (major == 4 && minor >= 3),
        "noetl-tools resolved to {tools}; #381 needs >= 4.3"
    );

    let manifest_nats = CARGO_TOML
        .lines()
        .map(str::trim)
        .find(|l| l.starts_with("async-nats = "))
        .expect("async-nats is a direct dependency");
    assert!(
        manifest_nats.contains("\"0.47\""),
        "the cook stage re-resolves from the manifest, so async-nats must ask for \
         0.47 there and not only in the lock. Found:\n  {manifest_nats}"
    );
}

fn package_version<'a>(lock: &'a str, name: &str) -> Option<&'a str> {
    let needle = format!("name = \"{name}\"");
    let mut lines = lock.lines();
    while let Some(line) = lines.next() {
        if line.trim() == needle {
            let version = lines.next()?.trim();
            let rest = version.strip_prefix("version = \"")?;
            return rest.strip_suffix('"');
        }
    }
    None
}

fn major_minor(version: &str) -> (u64, u64) {
    let mut parts = version.split('.');
    let major = parts.next().and_then(|p| p.parse().ok()).unwrap_or(0);
    let minor = parts.next().and_then(|p| p.parse().ok()).unwrap_or(0);
    (major, minor)
}
