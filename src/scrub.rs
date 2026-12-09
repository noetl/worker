//! Producer-side credential scrubbing for `call.done` payloads.
//!
//! Per [`agents/rules/execution-model.md`][rule]:
//!
//! > HTTP responses that surface execution state, variables, events,
//! > or result payloads must mask resolved credential values before
//! > they leave the server.
//!
//! The Python server already calls
//! [`noetl.core.credential_refs.producer_scrub_payload`][py] on every
//! `PUT /api/result/{execution_id}` body before durable storage, so a
//! worker that doesn't scrub still ends up with redacted values in
//! the durable result store.  This module shortens the **wire-transit
//! window**: a third party watching the worker → server HTTP traffic
//! (mitmproxy on the cluster network, malicious sidecar) sees redacted
//! values too, not just the persisted ones.
//!
//! It also covers the inline `result.context` path and the shared-
//! memory cache stage — neither of those rides through Python's
//! server-side scrubber, so without this module a tool that
//! accidentally surfaces a credential in its stdout / JSON output
//! would leak it into both the event log AND the colocated consumer's
//! shm read.
//!
//! ## What gets redacted
//!
//! 1. **Values whose keys match a known-sensitive name.**  Mirrors
//!    Python's `SENSITIVE_KEYS` set in `noetl/core/sanitize.py`.
//!    Comparison is case-insensitive on the lower-snake form
//!    (`Authorization` → `authorization`, `api-key` → `api_key`).
//! 2. **Values whose string content matches a known-secret pattern.**
//!    Bearer tokens, Basic-auth headers, JWTs, private-key blocks,
//!    common API-key prefixes (`sk-`, `ghp_`, etc.).
//!
//! Both checks recurse into nested objects + arrays.  The replacement
//! string is [`REDACTED`].
//!
//! ## What does NOT get redacted
//!
//! - **Keychain-manifest-driven values** (Python's `_keychain_manifest`
//!   path).  The Rust worker doesn't currently propagate the manifest
//!   into `Command.input.render_context`; once it does, we'll extend
//!   the scrubber to honor it.  Until then the Python server's
//!   manifest-driven scrub at the `PUT /api/result` boundary catches
//!   these for the durable path.
//! - **Arbitrary "long alphanumeric string" values** that COULD be
//!   secrets but also could be execution ids, document ids, etc.
//!   Python ships a separate `_is_response_secret_value` for the
//!   response boundary; we don't run that broader scan here because
//!   it's prone to false positives on production execution ids
//!   (`noetl_event_id` is also a long string).
//!
//! ## Why scrub in place
//!
//! `scrub_in_place` mutates a `serde_json::Value` rather than allocating
//! a fresh tree.  Tool outputs can be > 100 KB; cloning to scrub would
//! double the over-budget memory pressure right where we want it
//! tightest.  Callers that need to keep the original around clone
//! before calling.
//!
//! [rule]: https://github.com/noetl/ai-meta/blob/main/agents/rules/execution-model.md
//! [py]: https://github.com/noetl/noetl/blob/main/noetl/core/credential_refs.py

/// Replacement string for redacted values.  Matches Python's
/// `noetl.core.sanitize.REDACTED` so a credential leak that gets
/// scrubbed on one side and surfaces on the other side via replay
/// produces the same observable string in the event log.
pub const REDACTED: &str = "[REDACTED]";

/// Lowercase + underscored key names that ALWAYS get their value
/// redacted.  Mirrors Python's `noetl/core/sanitize.py` `SENSITIVE_KEYS`
/// set — keep in sync when adding new entries.
///
/// The matching strategy: lowercase the input key, replace `-` with
/// `_`, then check both exact match and substring match (so `db_password`
/// matches against `password` even though the full key isn't in the
/// set).  This is Python's `_is_sensitive_key` shape.
const SENSITIVE_KEY_TOKENS: &[&str] = &[
    // Authentication
    "password",
    "passwd",
    "pwd",
    "secret",
    "token",
    "bearer",
    "api_key",
    "apikey",
    "access_token",
    "refresh_token",
    "auth_token",
    "authorization",
    "auth",
    "credential",
    "credentials",
    "private_key",
    "privatekey",
    "secret_key",
    "secretkey",
    "client_secret",
    "clientsecret",
    // Database
    "connection_string",
    "connectionstring",
    "db_password",
    "database_password",
    // Cloud
    "aws_secret",
    "gcp_key",
    "azure_key",
    // SSH/TLS
    "ssh_key",
    "sshkey",
    "passphrase",
    "pem",
    "cert",
    "certificate",
    // OAuth
    "oauth_token",
    "id_token",
    // Encryption
    "encryption_key",
    "decrypt_key",
    "master_key",
    // Snowflake specific
    "snowflake_password",
    "snowflake_token",
    "private_key_passphrase",
    // Response-boundary additions (Python's RESPONSE_SENSITIVE_KEYS).
    "keychain",
    "api_secret",
    "apisecret",
    "auth0_token",
    "auth0_id_token",
    "auth0_refresh_token",
    "idtoken",
    "oauth",
    "jwt",
];

/// Return `true` if the key name matches any sensitive token (exact
/// or substring).  Case- and separator-insensitive.
pub fn is_sensitive_key(key: &str) -> bool {
    let normalised = key.to_ascii_lowercase().replace('-', "_");
    for token in SENSITIVE_KEY_TOKENS {
        if normalised == *token || normalised.contains(token) {
            return true;
        }
    }
    false
}

/// Return `true` if the string content matches a known-secret pattern
/// regardless of where it lives in the JSON tree.  Catches credentials
/// that leak through a non-sensitive key name (`stdout: "Bearer ..."`,
/// `error: "...private key..."`, etc.).
///
/// Heuristics — keep them tight to avoid false positives on execution
/// ids, document ids, hashes:
///
/// - `Bearer <anything>` (auth header content).
/// - `Basic <base64>` (basic-auth header content).
/// - `eyJ<base64>.eyJ<base64>.<base64>` (compact-JWT format).
/// - `-----BEGIN ... PRIVATE KEY-----` (PEM block).
/// - `sk-<chars>` / `sk-ant-<chars>` (OpenAI / Anthropic API keys).
/// - `AIza<chars>` (Google API keys).
/// - `ya29.<chars>` (Google OAuth tokens).
/// - `ghp_<chars>` / `ghs_<chars>` / `gho_<chars>` / `ghu_<chars>` /
///   `ghr_<chars>` / `github_pat_<chars>` (GitHub tokens).
/// - `xoxb-`, `xoxa-`, `xoxp-`, `xoxr-`, `xoxs-` (Slack tokens).
pub fn looks_like_secret_value(s: &str) -> bool {
    if s.len() < 8 {
        // Tokens shorter than 8 chars are too noisy to scrub (an
        // execution id would trip them).
        return false;
    }

    if s.starts_with("-----BEGIN ") && s.contains("PRIVATE KEY-----") {
        return true;
    }

    // Bearer / Basic — case-insensitive prefix check.
    let lower = s.to_ascii_lowercase();
    if (lower.starts_with("bearer ") || lower.starts_with("basic "))
        && s.split_whitespace().count() >= 2
    {
        return true;
    }

    // Compact JWT — three base64url segments separated by dots,
    // first segment starts with `eyJ` (the base64 for `{"`).
    if s.starts_with("eyJ") {
        let parts: Vec<&str> = s.split('.').collect();
        if parts.len() == 3 && parts[1].starts_with("eyJ") && parts.iter().all(|p| !p.is_empty()) {
            return true;
        }
    }

    // Vendor-prefixed tokens.  Match anywhere in the string —
    // tokens often surface embedded in error messages or shell
    // stdout (`"failed to auth with sk-ant-..."`), not just as
    // standalone values.  Python's `SECRET_VALUE_PATTERNS` apply
    // the same "anywhere with separator" check.
    static VENDOR_PREFIXES: &[&str] = &[
        "sk-ant-",
        "sk-",
        "AIza",
        "ya29.",
        "ghp_",
        "ghs_",
        "gho_",
        "ghu_",
        "ghr_",
        "github_pat_",
        "xoxb-",
        "xoxa-",
        "xoxp-",
        "xoxr-",
        "xoxs-",
    ];
    for prefix in VENDOR_PREFIXES {
        let mut search_from = 0;
        while let Some(rel) = s[search_from..].find(prefix) {
            let abs = search_from + rel;
            // Require the prefix to be at the start of the string
            // OR preceded by a separator — guards against the
            // sub-prefix landing inside a longer harmless token.
            let at_boundary = abs == 0
                || matches!(
                    s.as_bytes()[abs - 1],
                    b' ' | b'\t' | b'\n' | b'\r' | b'"' | b'\'' | b':' | b'=' | b','
                );
            if at_boundary {
                let after = &s[abs + prefix.len()..];
                // Take the contiguous run of token-y chars after
                // the prefix; if it's ≥ 12 chars it's almost
                // certainly a real credential.
                let run: String = after
                    .chars()
                    .take_while(|c| c.is_ascii_alphanumeric() || *c == '_' || *c == '-')
                    .collect();
                if run.len() >= 12 {
                    return true;
                }
            }
            search_from = abs + prefix.len();
            if search_from >= s.len() {
                break;
            }
        }
    }

    false
}

/// Walk a JSON value in place and redact:
///
/// - Any value whose key matches [`is_sensitive_key`].
/// - Any string value whose content matches [`looks_like_secret_value`].
///
/// Recurses into nested objects + arrays.  Replaces the matched value
/// with [`REDACTED`] (a string) — same shape Python ships.
pub fn scrub_in_place(value: &mut serde_json::Value) {
    match value {
        serde_json::Value::Object(map) => {
            for (key, child) in map.iter_mut() {
                if is_sensitive_key(key) {
                    // Replace the whole subtree with the REDACTED
                    // marker — mirrors Python's behaviour on
                    // sensitive keys (the value is opaque from the
                    // consumer's perspective).
                    *child = serde_json::Value::String(REDACTED.to_string());
                } else {
                    scrub_in_place(child);
                }
            }
        }
        serde_json::Value::Array(items) => {
            for item in items.iter_mut() {
                scrub_in_place(item);
            }
        }
        serde_json::Value::String(s) => {
            if looks_like_secret_value(s) {
                *s = REDACTED.to_string();
            }
        }
        serde_json::Value::Null | serde_json::Value::Bool(_) | serde_json::Value::Number(_) => {}
    }
}

/// Convenience wrapper: clone the input, scrub the clone, return it.
/// Used when the caller needs to keep the original around (logging,
/// metrics, etc.) AND still emit a scrubbed copy.  Prefer
/// [`scrub_in_place`] when the original is no longer needed.
pub fn scrub_cloned(value: &serde_json::Value) -> serde_json::Value {
    let mut clone = value.clone();
    scrub_in_place(&mut clone);
    clone
}

/// Placeholder for a value that must not be logged as itself.
///
/// Used when [`redact_url_for_log`] cannot produce a host-bearing URL.
/// Callers log this constant and never the raw input: a failed parse, or a
/// cannot-be-a-base parse such as `user:secret@host`, would otherwise print
/// the secret.
pub const UNPARSEABLE_URL: &str = "<unparseable url>";

/// Log-safe form of a URL (audit F15).
///
/// Keeps the scheme, host, port, and path.  Any userinfo (`user:pass@`,
/// including an empty user `nats://:secret@host` and a password that contains
/// an unencoded `/`) is replaced with `***@`.  Percent-encoded userinfo is
/// replaced the same way, before the `url` crate parses it.  The query string
/// and the fragment are dropped: both are common places for tokens.
///
/// Userinfo is the text before the last `@` that still sits in the authority
/// (before the first `/`).  A password that itself contains `/`
/// (`user:1234/xyz@host`) is the exception: the slice before that `/` holds a
/// `:` and no `@`, and there is a single `@` after it.  An `@` later in the
/// path is not a userinfo boundary.  When a `/` in the password and an `@` in
/// the path are both present, the host cannot be told apart from a path
/// segment, so the result is `scheme://***` and nothing after it.
///
/// A value [`url::Url`] cannot parse, or that parses without a host, becomes
/// [`UNPARSEABLE_URL`].  The raw string is never returned.  `strip_userinfo`
/// in the NATS dial path is a different helper: it prepares an address for
/// `connect` and, on a parse failure, returns the input unchanged.  Do not
/// use it for logs.
///
/// Serialization is the `url` crate's own, so a plain URL is unchanged apart
/// from that normalization (scheme and host case, default ports, an empty
/// HTTP path gaining a trailing `/`).
pub fn redact_url_for_log(raw: &str) -> String {
    let prepared = match hoist_raw_userinfo(raw.trim()) {
        Hoist::Closed(scheme) => return format!("{scheme}://***"),
        Hoist::Url(prepared) => prepared,
    };
    let Ok(mut url) = url::Url::parse(&prepared) else {
        return UNPARSEABLE_URL.to_string();
    };
    // `user:secret@host` parses as a cannot-be-a-base URL (scheme `user`,
    // secret in the path).  A connection URL we are willing to log has a host.
    // `is_none_or` is 1.82. This crate has no `rust-version`; rust-toolchain.toml
    // pins 1.99.0.
    if url.host_str().is_none_or(|h| h.is_empty()) {
        return UNPARSEABLE_URL.to_string();
    }
    if (!url.username().is_empty() || url.password().is_some())
        && (url.set_username("***").is_err() || url.set_password(None).is_err())
    {
        return UNPARSEABLE_URL.to_string();
    }
    url.set_query(None);
    url.set_fragment(None);
    url.to_string()
}

/// MCP catalog endpoints often carry a secret in the path.  Log only
/// `scheme://host[:port]`, and `/***` when the path is non-empty.  Userinfo
/// and the query are dropped.
pub fn redact_mcp_endpoint_for_log(raw: &str) -> String {
    let prepared = match hoist_raw_userinfo(raw.trim()) {
        Hoist::Closed(scheme) => return format!("{scheme}://***"),
        Hoist::Url(prepared) => prepared,
    };
    let Ok(mut url) = url::Url::parse(&prepared) else {
        return UNPARSEABLE_URL.to_string();
    };
    if (!url.username().is_empty() || url.password().is_some())
        && (url.set_username("").is_err() || url.set_password(None).is_err())
    {
        return UNPARSEABLE_URL.to_string();
    }
    url.set_query(None);
    url.set_fragment(None);
    let Some(host) = url.host_str().filter(|h| !h.is_empty()) else {
        return UNPARSEABLE_URL.to_string();
    };
    let mut out = format!("{}://", url.scheme());
    if host.contains(':') && !host.starts_with('[') {
        out.push('[');
        out.push_str(host);
        out.push(']');
    } else {
        out.push_str(host);
    }
    if let Some(port) = url.port() {
        out.push(':');
        out.push_str(&port.to_string());
    }
    let path = url.path();
    if !path.is_empty() && path != "/" {
        out.push_str("/***");
    }
    out
}

/// Outcome of the raw userinfo scan.
enum Hoist {
    /// Parse this string.  Userinfo, when there was any, is already `***@`.
    Url(String),
    /// A `/` in the password and an `@` in the path both match.  The host
    /// cannot be separated from a path segment, so drop everything after the
    /// scheme.
    Closed(String),
}

/// Replace raw userinfo with `***@` before [`url::Url`] parses the string.
///
/// The authority ends at the first `/` after `://`.  An `@` hoists only when
/// it occurs before that slash (or there is no slash).  A password containing
/// `/` is the one exception: the text before the first `/` contains a `:` and
/// no `@`, and exactly one `@` follows that slash.  Any further `@` is a path
/// segment; guessing which one ends the userinfo would publish that segment
/// as the host, so the scan fails closed.
fn hoist_raw_userinfo(raw: &str) -> Hoist {
    let Some(scheme_end) = raw.find("://") else {
        return Hoist::Url(raw.to_string());
    };
    let scheme = &raw[..scheme_end];
    if scheme.is_empty()
        || !scheme
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'+' || b == b'.' || b == b'-')
    {
        return Hoist::Url(raw.to_string());
    }
    let after = &raw[scheme_end + 3..];
    let cut = after.find(['?', '#']).unwrap_or(after.len());
    let body = &after[..cut];
    let tail = &after[cut..];
    let slash = body.find('/');
    let at_in_authority = match slash {
        Some(slash) => body[..slash].rfind('@'),
        None => body.rfind('@'),
    };
    if let Some(at) = at_in_authority {
        let host_and_rest = &body[at + 1..];
        if host_and_rest.is_empty() {
            return Hoist::Closed(scheme.to_string());
        }
        return Hoist::Url(format!("{scheme}://***@{host_and_rest}{tail}"));
    }
    let Some(slash) = slash else {
        return Hoist::Url(raw.to_string());
    };
    let pre = &body[..slash];
    let ats: Vec<usize> = body.match_indices('@').map(|(i, _)| i).collect();
    let slash_in_password =
        pre.contains(':') && !pre.contains('@') && ats.iter().any(|at| *at > slash);
    if !slash_in_password {
        // The `@` is in the path.  Leave it there; do not promote it to a host.
        return Hoist::Url(raw.to_string());
    }
    if ats.len() != 1 {
        return Hoist::Closed(scheme.to_string());
    }
    let at = ats[0];
    let host_and_rest = &body[at + 1..];
    if host_and_rest.is_empty() {
        return Hoist::Closed(scheme.to_string());
    }
    Hoist::Url(format!("{scheme}://***@{host_and_rest}{tail}"))
}

/// Log-safe display of an error.
///
/// A [`reqwest::Error`]'s `Display` appends ` for url (...)`, and that URL can
/// carry `NOETL_SERVER_URL` userinfo or a query token.  [`reqwest::Error::without_url`]
/// drops it, but it takes the error by value.  This walks the source chain on
/// a reference, removes that same span (the URL [`reqwest::Error::url`] would
/// hand to `without_url`), and runs any URL still left in the text through
/// [`redact_url_for_log`].
///
/// When nothing in the chain contained a URL, the historical top-level
/// `Display` is returned unchanged.
pub fn error_for_log(err: &(dyn std::error::Error + 'static)) -> String {
    let (raw, safe) = error_chain(err);
    if raw == safe {
        err.to_string()
    } else {
        safe.join(": ")
    }
}

/// Full source chain, with request URLs removed.  Use this where `{:#}` was
/// required so a cause (a serde key, a connect error) is not discarded.
pub fn error_chain_for_log(err: &(dyn std::error::Error + 'static)) -> String {
    error_chain(err).1.join(": ")
}

/// Owned reqwest error whose `Display` and `Debug` omit the request URL.
pub fn reqwest_without_url(err: reqwest::Error) -> reqwest::Error {
    err.without_url()
}

/// Replace every URL in `text` with [`redact_url_for_log`].
///
/// A URL token runs until whitespace, or until a closing `"`, `'`, `)`, or
/// `>` that matches an opener sitting immediately before the scheme.  IPv6
/// brackets and commas inside userinfo are part of the token.  When the token
/// does not parse, the whole span through the next whitespace is replaced, so
/// a character that used to end the scan early (`]`, `,`) cannot leave the
/// rest of the URL in the log.
pub fn scrub_urls_in_text(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    let mut i = 0;
    let bytes = text.as_bytes();
    while i < text.len() {
        let Some(rel) = text[i..].find("://") else {
            out.push_str(&text[i..]);
            break;
        };
        let sep = i + rel;
        let mut scheme_start = sep;
        while scheme_start > i {
            let b = bytes[scheme_start - 1];
            if b.is_ascii_alphanumeric() || b == b'+' || b == b'.' || b == b'-' {
                scheme_start -= 1;
            } else {
                break;
            }
        }
        if scheme_start == sep {
            out.push_str(&text[i..sep + 3]);
            i = sep + 3;
            continue;
        }
        let end = url_token_end(bytes, scheme_start, sep + 3);
        let token = &text[scheme_start..end];
        let redacted = redact_url_for_log(token);
        out.push_str(&text[i..scheme_start]);
        if redacted == UNPARSEABLE_URL {
            let mut ws = end;
            while ws < bytes.len() && !bytes[ws].is_ascii_whitespace() {
                ws += 1;
            }
            out.push_str(UNPARSEABLE_URL);
            i = ws;
        } else {
            out.push_str(&redacted);
            i = end;
        }
    }
    out
}

/// End of one URL token.  `scheme_start` is the first scheme byte, `from` is
/// the first byte after `://`.
fn url_token_end(bytes: &[u8], scheme_start: usize, from: usize) -> usize {
    let opener = if scheme_start > 0 {
        bytes[scheme_start - 1]
    } else {
        0
    };
    let closer = match opener {
        b'(' => Some(b')'),
        b'"' => Some(b'"'),
        b'\'' => Some(b'\''),
        b'<' => Some(b'>'),
        _ => None,
    };
    let mut i = from;
    let mut ipv6 = 0i32;
    while i < bytes.len() {
        let b = bytes[i];
        if b.is_ascii_whitespace() {
            break;
        }
        if b == b'[' {
            ipv6 += 1;
            i += 1;
            continue;
        }
        if b == b']' && ipv6 > 0 {
            ipv6 -= 1;
            i += 1;
            continue;
        }
        if ipv6 == 0 && closer == Some(b) {
            break;
        }
        i += 1;
    }
    i
}

fn error_chain(err: &(dyn std::error::Error + 'static)) -> (Vec<String>, Vec<String>) {
    let mut raw = Vec::new();
    let mut safe = Vec::new();
    push_chain(err, &mut raw, &mut safe, 0);
    (raw, safe)
}

fn push_chain(
    err: &(dyn std::error::Error + 'static),
    raw: &mut Vec<String>,
    safe: &mut Vec<String>,
    depth: usize,
) {
    if depth > 12 {
        return;
    }
    let shown = err.to_string();
    let redacted = if let Some(re) = err.downcast_ref::<reqwest::Error>() {
        display_reqwest_without_url(re)
    } else {
        scrub_urls_in_text(&shown)
    };
    raw.push(shown);
    safe.push(redacted);
    if let Some(source) = err.source() {
        push_chain(source, raw, safe, depth + 1);
    }
}

/// `Display` of `err.without_url()`, computed from a reference.
fn display_reqwest_without_url(err: &reqwest::Error) -> String {
    let shown = err.to_string();
    let stripped = if let Some(url) = err.url() {
        shown.replacen(&format!(" for url ({url})"), "", 1)
    } else {
        shown
    };
    scrub_urls_in_text(&stripped)
}

#[cfg(test)]
mod tests {
    use super::*;

    // --- is_sensitive_key ---

    #[test]
    fn sensitive_keys_match_case_and_separator_insensitively() {
        for key in [
            "password",
            "Password",
            "PASSWORD",
            "api_key",
            "api-key",
            "API-Key",
            "Authorization",
            "authorization",
            "client_secret",
            "Client-Secret",
            "DB_PASSWORD",
        ] {
            assert!(
                is_sensitive_key(key),
                "key `{}` must be flagged as sensitive",
                key
            );
        }
    }

    #[test]
    fn sensitive_keys_match_substrings() {
        // `db_password` includes `password`; `oauth_id_token` includes
        // `oauth` + `id_token`; etc.
        for key in [
            "db_password",
            "user_password",
            "snowflake_token",
            "header_authorization",
            "step_credentials",
        ] {
            assert!(is_sensitive_key(key), "substring key `{}`", key);
        }
    }

    #[test]
    fn non_sensitive_keys_are_not_flagged() {
        for key in [
            "stdout",
            "exit_code",
            "duration_ms",
            "user_name",
            "row_count",
            "rows",
            "columns",
            "step",
            "node_name",
            "execution_id",
            "event_type",
        ] {
            assert!(!is_sensitive_key(key), "key `{}` must NOT be flagged", key);
        }
    }

    // --- looks_like_secret_value ---

    #[test]
    fn looks_like_secret_recognises_bearer_and_basic() {
        assert!(looks_like_secret_value("Bearer abc123token"));
        assert!(looks_like_secret_value("bearer abc123token"));
        assert!(looks_like_secret_value("Basic dXNlcjpwYXNzd29yZA=="));
        // Bare "Bearer" with nothing after must NOT match (no token).
        assert!(!looks_like_secret_value("Bearer"));
    }

    #[test]
    fn looks_like_secret_recognises_jwt() {
        let jwt = "eyJhbGciOiJIUzI1NiJ9.eyJzdWIiOiIxMjM0NTY3In0.abcd1234efgh";
        assert!(looks_like_secret_value(jwt));
        // Missing one segment → not a JWT.
        let two_parts = "eyJhbGciOiJIUzI1NiJ9.eyJzdWIiOiIxMjM0NTY3In0";
        assert!(!looks_like_secret_value(two_parts));
    }

    #[test]
    fn looks_like_secret_recognises_private_key_block() {
        let pem = "-----BEGIN RSA PRIVATE KEY-----\nMIIEpAIBAAKCAQEA...\n-----END";
        assert!(looks_like_secret_value(pem));
        let openssh = "-----BEGIN OPENSSH PRIVATE KEY-----\nb3BlbnNzaC1rZXktdjEAAA...\n";
        assert!(looks_like_secret_value(openssh));
    }

    #[test]
    fn looks_like_secret_recognises_vendor_prefixes() {
        // OpenAI / Anthropic-style API keys.
        assert!(looks_like_secret_value("sk-1234567890ab"));
        assert!(looks_like_secret_value("sk-ant-1234567890ab"));
        // Google API key.
        assert!(looks_like_secret_value(
            "AIzaSyDdI0hCZtE6vySjMm-WEfRq3CPzqKqqsHI"
        ));
        // GitHub PAT.
        assert!(looks_like_secret_value(
            "ghp_16C7e42F292c6912E7710c838347Ae178B4a"
        ));
        // Slack bot token.
        assert!(looks_like_secret_value("xoxb-12345-67890-abcdefghijklmnop"));
    }

    #[test]
    fn looks_like_secret_does_not_false_positive_on_execution_ids() {
        // Execution / event / command ids are bigint snowflakes;
        // they can be 18+ digits and would trip a naive "long
        // alphanumeric" rule.  We intentionally don't run that rule.
        assert!(!looks_like_secret_value("639085882888160059"));
        assert!(!looks_like_secret_value(
            "noetl_event_id_639085882888160059"
        ));
        // Document ids, request ids, names.
        assert!(!looks_like_secret_value("user-12345"));
        assert!(!looks_like_secret_value("hello world"));
        assert!(!looks_like_secret_value("short"));
        // Random base64 that's not a JWT (no leading `eyJ`).
        assert!(!looks_like_secret_value(
            "YWJjZGVmZ2hpamtsbW5vcHFyc3R1dnd4eXo="
        ));
    }

    // --- scrub_in_place ---

    #[test]
    fn scrub_in_place_redacts_sensitive_keys_recursively() {
        let mut value = serde_json::json!({
            "user": "alice",
            "password": "hunter2",
            "headers": {
                "Authorization": "Bearer xyz",
                "Accept": "application/json"
            },
            "nested": {
                "credentials": {
                    "api_key": "AIzaSyDdI0hCZtE6vySjMm-WEfRq3CPzqKqqsHI",
                    "user": "bob"
                }
            }
        });
        scrub_in_place(&mut value);
        assert_eq!(value["user"], "alice");
        assert_eq!(value["password"], REDACTED);
        assert_eq!(value["headers"]["Authorization"], REDACTED);
        assert_eq!(value["headers"]["Accept"], "application/json");
        // `credentials` key is itself sensitive → whole subtree
        // redacted in one shot, not recursed into.
        assert_eq!(value["nested"]["credentials"], REDACTED);
    }

    #[test]
    fn scrub_in_place_recurses_through_non_sensitive_dict_keys() {
        // `nested.api_keys.primary` — `nested` is not sensitive
        // (recurse), `api_keys` IS sensitive (matches `api_key`
        // substring) so the whole subtree gets redacted.
        let mut value = serde_json::json!({
            "nested": {
                "api_keys": {
                    "primary": "AIzaSyDdI0hCZtE6vySjMm-WEfRq3CPzqKqqsHI",
                    "secondary": "another-key"
                },
                "user": "alice"
            }
        });
        scrub_in_place(&mut value);
        assert_eq!(value["nested"]["api_keys"], REDACTED);
        assert_eq!(value["nested"]["user"], "alice");
    }

    #[test]
    fn scrub_in_place_redacts_secret_values_in_non_sensitive_keys() {
        let mut value = serde_json::json!({
            "stdout": "Bearer leaked-token-12345",
            "exit_code": 0,
            "error": "could not authenticate with sk-ant-1234567890abcdef"
        });
        scrub_in_place(&mut value);
        assert_eq!(value["stdout"], REDACTED);
        assert_eq!(value["exit_code"], 0);
        // The whole `error` string is replaced — we don't do partial
        // redaction of substrings.  Tighter than necessary but
        // doesn't leak the embedded token.
        assert_eq!(value["error"], REDACTED);
    }

    #[test]
    fn scrub_in_place_recurses_into_arrays() {
        let mut value = serde_json::json!({
            "rows": [
                { "user": "alice", "password": "hunter2" },
                { "user": "bob", "password": "qwerty" }
            ]
        });
        scrub_in_place(&mut value);
        assert_eq!(value["rows"][0]["user"], "alice");
        assert_eq!(value["rows"][0]["password"], REDACTED);
        assert_eq!(value["rows"][1]["password"], REDACTED);
    }

    #[test]
    fn scrub_in_place_preserves_non_string_non_sensitive_values() {
        let mut value = serde_json::json!({
            "row_count": 1234,
            "active": true,
            "duration_ms": 42,
            "ratio": 0.95,
            "null_field": null,
            "tags": ["a", "b", "c"]
        });
        let original = value.clone();
        scrub_in_place(&mut value);
        assert_eq!(value, original);
    }

    #[test]
    fn scrub_cloned_does_not_mutate_input() {
        let original = serde_json::json!({
            "password": "hunter2",
            "user": "alice"
        });
        let scrubbed = scrub_cloned(&original);
        assert_eq!(original["password"], "hunter2");
        assert_eq!(scrubbed["password"], REDACTED);
    }

    // --- DuckDB-shape rowset round-trip ---

    /// Tool outputs that contain credential-bearing rows (e.g. a
    /// SELECT against a users table) must have those rows redacted
    /// before they ride into shm / durable storage.  Locks in the
    /// behaviour for the tabular path that R-2.2 ships through.
    #[test]
    fn scrub_in_place_handles_tabular_rowset() {
        let mut value = serde_json::json!({
            "status": "Success",
            "data": {
                "columns": ["user", "password", "role"],
                "rows": [
                    {"user": "alice", "password": "hunter2", "role": "admin"},
                    {"user": "bob", "password": "qwerty", "role": "viewer"}
                ],
                "row_count": 2
            }
        });
        scrub_in_place(&mut value);
        let row0 = &value["data"]["rows"][0];
        assert_eq!(row0["user"], "alice");
        assert_eq!(row0["password"], REDACTED);
        assert_eq!(row0["role"], "admin");
    }

    // --- redact_url_for_log (audit F15) ---

    #[test]
    fn redact_url_for_log_replaces_userinfo() {
        let http = redact_url_for_log("https://alice:s3cret@noetl.example:8443/api");
        assert_eq!(http, "https://***@noetl.example:8443/api");
        assert!(!http.contains("alice"));
        assert!(!http.contains("s3cret"));

        // Username only, and a password with no username, are both userinfo.
        assert_eq!(
            redact_url_for_log("http://alice@noetl.example/api"),
            "http://***@noetl.example/api"
        );
        let pass_only = redact_url_for_log("http://:s3cret@noetl.example:8082/api");
        assert_eq!(pass_only, "http://***@noetl.example:8082/api");
        assert!(!pass_only.contains("s3cret"));

        // NATS and database URLs use the same shape.
        let nats = redact_url_for_log("nats://noetl:s3cret@nats.example:4222");
        assert_eq!(nats, "nats://***@nats.example:4222");
        assert!(!nats.contains("s3cret"));
        let pg = redact_url_for_log("postgres://dbuser:s3cret@db.example:5432/app");
        assert_eq!(pg, "postgres://***@db.example:5432/app");
        assert!(!pg.contains("dbuser"));
        assert!(!pg.contains("s3cret"));
    }

    #[test]
    fn redact_url_for_log_drops_query_and_fragment() {
        let out = redact_url_for_log(
            "http://noetl.example:8082/api/v1?access_token=s3cret&x=1#frag-s3cret",
        );
        assert_eq!(out, "http://noetl.example:8082/api/v1");
        assert!(!out.contains('?'));
        assert!(!out.contains('#'));
        assert!(!out.contains("access_token"));
        assert!(!out.contains("s3cret"));
        assert!(!out.contains("frag"));

        // Userinfo and a query together: both go, host and path stay.
        let both = redact_url_for_log("https://alice:s3cret@noetl.example/hook?token=s3cret#x");
        assert_eq!(both, "https://***@noetl.example/hook");
        assert!(!both.contains("alice"));
        assert!(!both.contains("s3cret"));
        assert!(!both.contains("token"));
    }

    #[test]
    fn redact_url_for_log_leaves_a_plain_url_apart_from_normalization() {
        // Already in the form the parser serializes: unchanged.
        let plain = "http://noetl.example:8082/api/v1";
        assert_eq!(redact_url_for_log(plain), plain);
        assert_eq!(
            redact_url_for_log("nats://nats.example:4222"),
            "nats://nats.example:4222"
        );

        // Normalization only: scheme and host case, and an empty HTTP path
        // gains the trailing slash the parser emits.
        assert_eq!(
            redact_url_for_log("HTTP://Noetl.Example:8082"),
            "http://noetl.example:8082/"
        );
        // Default port is omitted.
        assert_eq!(
            redact_url_for_log("https://noetl.example:443/api"),
            "https://noetl.example/api"
        );
    }

    #[test]
    fn redact_url_for_log_keeps_ipv6_host_and_port() {
        assert_eq!(
            redact_url_for_log("http://[2001:db8::1]:8082/health"),
            "http://[2001:db8::1]:8082/health"
        );
        assert_eq!(
            redact_url_for_log("http://[::1]:9090/metrics"),
            "http://[::1]:9090/metrics"
        );
        let with_secret =
            redact_url_for_log("http://alice:s3cret@[2001:db8::1]:8082/health?token=s3cret#frag");
        assert_eq!(with_secret, "http://***@[2001:db8::1]:8082/health");
        assert!(with_secret.contains("[2001:db8::1]:8082"));
        assert!(!with_secret.contains("s3cret"));
        assert!(!with_secret.contains("alice"));
        assert!(!with_secret.contains("token"));
    }

    #[test]
    fn redact_url_for_log_garbage_is_not_the_raw_string() {
        // Parse failures, and cannot-be-a-base values whose "path" would
        // otherwise be the secret (`user:s3cret@host` is scheme `user`).
        let samples = [
            "",
            "   ",
            "not a url",
            "://missing-scheme",
            "http://",
            "http://[::1",
            "user:s3cret@host",
            "/api?token=s3cret",
        ];
        for raw in samples {
            let out = redact_url_for_log(raw);
            assert_eq!(out, UNPARSEABLE_URL, "input produced {out}");
            assert!(!out.contains("s3cret"));
            assert_ne!(out, raw);
        }
    }

    #[test]
    fn redact_url_for_log_slash_in_the_password_does_not_land_in_the_path() {
        let out = redact_url_for_log("http://admin:1234/xyz@noetl.example/api");
        assert_eq!(out, "http://***@noetl.example/api");
        assert!(!out.contains("1234"));
        assert!(!out.contains("xyz"));
        assert!(!out.contains("admin"));
    }

    #[test]
    fn at_in_the_path_is_not_a_userinfo_boundary() {
        let raw = "https://mcp.example/session/@s3cret/mcp";
        let out = redact_url_for_log(raw);
        assert!(out.starts_with("https://mcp.example/"), "{out}");
        assert!(
            !out.contains("://s3cret") && !out.contains("://***@s3cret"),
            "{out}"
        );
        let mcp = redact_mcp_endpoint_for_log(raw);
        assert_eq!(mcp, "https://mcp.example/***");
        assert!(!mcp.contains("s3cret"));
    }

    #[test]
    fn slash_in_the_password_and_at_in_the_path_fail_closed() {
        let raw = "http://admin:1234/xyz@noetl.example/session/@s3cret/mcp";
        for out in [redact_url_for_log(raw), redact_mcp_endpoint_for_log(raw)] {
            assert_eq!(out, "http://***");
            assert!(!out.contains("s3cret"));
            assert!(!out.contains("xyz"));
            assert!(!out.contains("1234"));
            assert!(!out.contains("noetl.example"));
        }
    }

    #[test]
    fn scrub_urls_in_text_keeps_ipv6_and_a_comma_in_the_password() {
        let ipv6 = scrub_urls_in_text("dial http://[::1]:8082/x?token=t now");
        assert_eq!(ipv6, "dial http://[::1]:8082/x now");
        assert!(!ipv6.contains("token=t"));

        let comma = scrub_urls_in_text("postgres://u:p,ss@db/x");
        assert_eq!(comma, "postgres://***@db/x");
        assert!(!comma.contains("p,ss") && !comma.contains(",ss"));
    }

    #[test]
    fn scrub_urls_in_text_stops_at_a_matching_wrapper_and_keeps_the_rest() {
        let paren = scrub_urls_in_text("err (http://user:s3cret@h.example/x?token=t): later");
        assert_eq!(paren, "err (http://***@h.example/x): later");
        assert!(!paren.contains("s3cret") && !paren.contains("token=t"));

        let quoted = scrub_urls_in_text("got \"https://u:s3cret@h.example/a?token=t\" ok");
        assert_eq!(quoted, "got \"https://***@h.example/a\" ok");
        assert!(!quoted.contains("s3cret") && !quoted.contains("token=t"));
    }

    #[test]
    fn scrub_urls_in_text_redacts_every_url_and_leaves_prose_alone() {
        let line = scrub_urls_in_text("http://[::1]:9/x?token=t postgres://u:p,ss@db/y");
        assert_eq!(line, "http://[::1]:9/x postgres://***@db/y");
        assert!(!line.contains("token=t") && !line.contains("p,ss"));

        let prose = "no url here, just words.";
        assert_eq!(scrub_urls_in_text(prose), prose);

        // A token that does not parse is consumed through the next whitespace,
        // so the tail after an early `]` cannot survive.
        let broken = scrub_urls_in_text("bad http://%%%?token=t next");
        assert_eq!(broken, format!("bad {UNPARSEABLE_URL} next"));
        assert!(!broken.contains("token=t"));
    }

    #[test]
    fn redact_url_for_log_percent_encoded_userinfo() {
        let out = redact_url_for_log("http://alice:s%33cret@noetl.example:8082/api");
        assert_eq!(out, "http://***@noetl.example:8082/api");
        assert!(!out.contains("s%33cret"));
        assert!(!out.contains("alice"));
        let encoded_slash = redact_url_for_log("http://admin:1234%2Fxyz@noetl.example/api");
        assert_eq!(encoded_slash, "http://***@noetl.example/api");
        assert!(!encoded_slash.contains("1234"));
        assert!(!encoded_slash.contains("%2F"));
    }

    #[test]
    fn redact_url_for_log_scheme_less_is_unparseable() {
        let out = redact_url_for_log("user:s3cret@noetl.example/api");
        assert_eq!(out, UNPARSEABLE_URL);
        assert!(!out.contains("s3cret"));
        assert!(!out.contains("noetl.example"));
    }

    #[test]
    fn redact_url_for_log_empty_user_password_only() {
        let nats = redact_url_for_log("nats://:s3cret@nats.example:4222");
        assert_eq!(nats, "nats://***@nats.example:4222");
        assert!(!nats.contains("s3cret"));
        let http = redact_url_for_log("http://:s3cret@noetl.example:8082/api");
        assert_eq!(http, "http://***@noetl.example:8082/api");
        assert!(!http.contains("s3cret"));
    }

    #[test]
    fn redact_mcp_endpoint_keeps_origin_and_hides_the_path() {
        assert_eq!(
            redact_mcp_endpoint_for_log(
                "http://user:s3cret@noetl.example:8082/ehgraph/token-s3cret/mcp?token=t"
            ),
            "http://noetl.example:8082/***"
        );
        assert_eq!(
            redact_mcp_endpoint_for_log("https://h/mcp"),
            "https://h/***"
        );
        // An empty path (`/` after the parser normalizes it) is not `/***`.
        assert_eq!(
            redact_mcp_endpoint_for_log("http://noetl.example:8082"),
            "http://noetl.example:8082"
        );
        assert_eq!(
            redact_mcp_endpoint_for_log("http://noetl.example:8082/"),
            "http://noetl.example:8082"
        );
        assert_eq!(
            redact_mcp_endpoint_for_log("http://[2001:db8::1]:9090/mcp"),
            "http://[2001:db8::1]:9090/***"
        );
        let garbage = redact_mcp_endpoint_for_log("not a url");
        assert_eq!(garbage, UNPARSEABLE_URL);
    }

    #[tokio::test]
    async fn reqwest_error_log_omits_userinfo_and_query() {
        let err = reqwest::Client::builder()
            .connect_timeout(std::time::Duration::from_millis(200))
            .timeout(std::time::Duration::from_millis(500))
            .build()
            .expect("client")
            .get("http://user:pass@127.0.0.1:1/x?token=t")
            .send()
            .await
            .expect_err("port 1 refuses the connection");
        let raw = err.to_string();
        // reqwest 0.12 drops userinfo from the error URL and keeps the query.
        // The query is the leak this test has to close. `pass` must not appear
        // either, including if a future client starts printing userinfo again.
        assert!(
            raw.contains("token=t"),
            "the fixture must carry the query so the assertion can fail closed"
        );
        let logged = error_for_log(&err);
        assert!(
            !logged.contains("pass") && !logged.contains("token=t"),
            "log form still has userinfo or query"
        );
        assert!(!logged.contains("for url"));
        // `without_url` is the reqwest API for the same strip. The log form
        // must be at least as strict as that Display.
        let stripped = reqwest_without_url(err);
        let bare = stripped.to_string();
        assert!(!bare.contains("pass") && !bare.contains("token=t"));
        assert!(
            logged.starts_with(&bare),
            "log form must start with the without_url display"
        );

        let err = reqwest::Client::builder()
            .connect_timeout(std::time::Duration::from_millis(200))
            .timeout(std::time::Duration::from_millis(500))
            .build()
            .expect("client")
            .get("http://user:pass@127.0.0.1:1/x?token=t")
            .send()
            .await
            .expect_err("port 1 refuses the connection");
        let wrapped = anyhow::Error::from(err).context("emit failed");
        let logged = error_for_log(wrapped.as_ref());
        assert!(!logged.contains("pass") && !logged.contains("token=t"));
        let chain = error_chain_for_log(wrapped.as_ref());
        assert!(chain.contains("emit failed"));
        assert!(!chain.contains("pass") && !chain.contains("token=t"));
    }
}
