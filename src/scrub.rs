//! Producer-side credential scrubbing for `call.done` payloads.
//!
//! Per [`agents/rules/execution-model.md`][rule]:
//!
//! > HTTP responses that surface execution state, variables, events,
//! > or result payloads must mask resolved credential values before
//! > they leave the server.
//!
//! The Rust noetl-server stores `PUT /api/result/{execution_id}` bodies
//! as received: [`put_result`][put] hands the body to
//! `ResultStoreService::put` (or `mint_ref_only` when dual-write is
//! retired) and does not scrub credentials.  The worker-side scrub in
//! this module is the only scrub on that path.  Scrubbing here also
//! shortens the **wire-transit window**: a third party watching the
//! worker → server HTTP traffic (mitmproxy on the cluster network,
//! malicious sidecar) sees redacted values.
//!
//! It also covers the inline `result.context` path and the shared-
//! memory cache stage.  Without this module a tool that accidentally
//! surfaces a credential in its stdout / JSON output would leak it
//! into the event log, the durable result store, AND the colocated
//! consumer's shm read.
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
//! Free-text errors are a third case.  [`scrub_secrets_in_text`] redacts
//! a known value, a `password=` assignment, a `Bearer` token, or a PEM
//! block inside a sentence and leaves the surrounding words in place.
//! [`scrub_in_place`] still replaces a string only when the whole value
//! looks like a secret.
//!
//! ## What does NOT get redacted
//!
//! - **Keychain-manifest-driven values** (Python's `_keychain_manifest`
//!   path).  The Rust worker doesn't currently propagate the manifest
//!   into `Command.input.render_context`; once it does, we'll extend
//!   the scrubber to honor it.  The Rust noetl-server `put_result`
//!   handler does not apply a manifest-driven scrub at the
//!   `PUT /api/result` boundary, so those values are stored as
//!   received unless they also match a sensitive key or secret
//!   pattern above.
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
//! [put]: https://github.com/noetl/server/blob/main/src/handlers/result_store.rs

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

/// How many characters after a vendor prefix are part of the token.
///
/// Strict bodies keep short identifier names (`hf_hub_download`,
/// `npm_lifecycle_event`, `ASIA_PACIFIC`) from being treated as keys.
#[derive(Clone, Copy)]
enum VendorBody {
    /// `[A-Za-z0-9_-]{12,}`.
    Flexible12,
    /// Exactly 16 `[A-Z0-9]`, and the next byte is not one of those.
    Upper16,
    /// 30 or more `[A-Za-z0-9]` (an underscore ends the run).
    Alnum30Plus,
    /// Exactly 36 `[A-Za-z0-9]`.
    Alnum36,
}

struct VendorSpec {
    prefix: &'static str,
    body: VendorBody,
}

/// One table for [`looks_like_secret_value`] and the text scrubber.
/// Longer prefixes are listed first so `sk-ant-` wins over `sk-`.
const VENDOR_SPECS: &[VendorSpec] = &[
    VendorSpec {
        prefix: "github_pat_",
        body: VendorBody::Flexible12,
    },
    VendorSpec {
        prefix: "sk-ant-",
        body: VendorBody::Flexible12,
    },
    VendorSpec {
        prefix: "sk_live_",
        body: VendorBody::Flexible12,
    },
    VendorSpec {
        prefix: "rk_live_",
        body: VendorBody::Flexible12,
    },
    VendorSpec {
        prefix: "glpat-",
        body: VendorBody::Flexible12,
    },
    VendorSpec {
        prefix: "xapp-",
        body: VendorBody::Flexible12,
    },
    VendorSpec {
        prefix: "ya29.",
        body: VendorBody::Flexible12,
    },
    VendorSpec {
        prefix: "ghp_",
        body: VendorBody::Flexible12,
    },
    VendorSpec {
        prefix: "ghs_",
        body: VendorBody::Flexible12,
    },
    VendorSpec {
        prefix: "gho_",
        body: VendorBody::Flexible12,
    },
    VendorSpec {
        prefix: "ghu_",
        body: VendorBody::Flexible12,
    },
    VendorSpec {
        prefix: "ghr_",
        body: VendorBody::Flexible12,
    },
    VendorSpec {
        prefix: "xoxb-",
        body: VendorBody::Flexible12,
    },
    VendorSpec {
        prefix: "xoxa-",
        body: VendorBody::Flexible12,
    },
    VendorSpec {
        prefix: "xoxp-",
        body: VendorBody::Flexible12,
    },
    VendorSpec {
        prefix: "xoxr-",
        body: VendorBody::Flexible12,
    },
    VendorSpec {
        prefix: "xoxs-",
        body: VendorBody::Flexible12,
    },
    VendorSpec {
        prefix: "AIza",
        body: VendorBody::Flexible12,
    },
    VendorSpec {
        prefix: "AKIA",
        body: VendorBody::Upper16,
    },
    VendorSpec {
        prefix: "ASIA",
        body: VendorBody::Upper16,
    },
    VendorSpec {
        prefix: "sk-",
        body: VendorBody::Flexible12,
    },
    VendorSpec {
        prefix: "hf_",
        body: VendorBody::Alnum30Plus,
    },
    VendorSpec {
        prefix: "npm_",
        body: VendorBody::Alnum36,
    },
];

fn is_vendor_ident_byte(b: u8) -> bool {
    b.is_ascii_alphanumeric() || b == b'_' || b == b'-'
}

/// `rest` is the identifier run after the prefix, and nothing beyond it.
/// Upper16 and Alnum36 are exact lengths; a longer run does not match.
fn vendor_rest_matches(body: VendorBody, rest: &str) -> bool {
    if rest.bytes().any(|b| !is_vendor_ident_byte(b)) {
        return false;
    }
    match body {
        VendorBody::Flexible12 => rest.len() >= 12,
        VendorBody::Upper16 => {
            rest.len() == 16
                && rest
                    .bytes()
                    .all(|b| b.is_ascii_uppercase() || b.is_ascii_digit())
        }
        VendorBody::Alnum30Plus => {
            rest.len() >= 30 && rest.bytes().all(|b| b.is_ascii_alphanumeric())
        }
        VendorBody::Alnum36 => rest.len() == 36 && rest.bytes().all(|b| b.is_ascii_alphanumeric()),
    }
}

fn ident_run(text: &str) -> &str {
    let n = text
        .bytes()
        .take_while(|b| is_vendor_ident_byte(*b))
        .count();
    &text[..n]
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
    for spec in VENDOR_SPECS {
        let mut search_from = 0;
        while let Some(rel) = s[search_from..].find(spec.prefix) {
            let abs = search_from + rel;
            // The prefix is at the start, or the previous byte is not an
            // identifier character. `(`, `[`, `/`, `{`, `<`, `` ` `` and
            // `;` are boundaries. `notsk-ant-…` is not: `t` is.
            let prev = abs.checked_sub(1).map(|i| s.as_bytes()[i]);
            let at_boundary = prev.is_none_or(|b| !is_vendor_ident_byte(b));
            if at_boundary
                && vendor_rest_matches(spec.body, ident_run(&s[abs + spec.prefix.len()..]))
            {
                return true;
            }
            search_from = abs + spec.prefix.len();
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
/// Logs show the origin only.  Path, query, and fragment text is never copied
/// into the result: a non-empty path, or any query or fragment, becomes
/// `/***`.  An `@` or `%40` anywhere after `://` is `scheme://***`.  That
/// covers userinfo, a slash inside a password, a path segment, and a
/// percent-encoded `@`.  `%4A` is not an `@`.  No recognizable `scheme://`,
/// or a parse failure, is [`UNPARSEABLE_URL`].
///
/// `strip_userinfo` in the NATS dial path is a different helper: it prepares
/// an address for `connect` and, on a parse failure, returns the input
/// unchanged.  Do not use it for logs.
pub fn redact_url_for_log(raw: &str) -> String {
    let raw = raw.trim();
    let Some((scheme, rest)) = split_after_scheme(raw) else {
        return UNPARSEABLE_URL.to_string();
    };
    if contains_at_marker(rest) {
        return format!("{}://***", scheme.to_ascii_lowercase());
    }
    let Ok(url) = url::Url::parse(raw) else {
        return UNPARSEABLE_URL.to_string();
    };
    // `is_none_or` is 1.82. This crate has no `rust-version`; rust-toolchain.toml
    // pins 1.99.0.
    if url.host_str().is_none_or(|h| h.is_empty()) {
        return UNPARSEABLE_URL.to_string();
    }
    let path = url.path();
    let mask =
        (!path.is_empty() && path != "/") || url.query().is_some() || url.fragment().is_some();
    format_origin(&url, mask)
}

/// MCP catalog endpoints.  Same fail-closed rule as [`redact_url_for_log`]:
/// `@` or `%40` after `://` is `scheme://***`, otherwise the origin, with
/// `/***` when anything followed the host.
pub fn redact_mcp_endpoint_for_log(raw: &str) -> String {
    redact_url_for_log(raw)
}

/// `scheme://host[:port]`, with `/***` when `mask` is set.  IPv6 hosts are
/// bracketed.  The path itself is not copied.
fn format_origin(url: &url::Url, mask: bool) -> String {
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
    if mask {
        out.push_str("/***");
    }
    out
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
/// `Display` is returned unchanged.  Either way the text then goes through
/// [`scrub_secrets_in_text`] with no known values, so a credential embedded
/// in the message is redacted too.  Callers that hold the step's secret
/// values use [`error_chain_for_log_with`] on the stored payload.
pub fn error_for_log(err: &(dyn std::error::Error + 'static)) -> String {
    let (raw, safe) = error_chain(err);
    let base = if raw == safe {
        err.to_string()
    } else {
        safe.join(": ")
    };
    scrub_secrets_in_text(&base, &[]).into_owned()
}

/// Full source chain, with request URLs removed and embedded secrets
/// redacted.  Use this where `{:#}` was required so a cause (a serde key,
/// a connect error) is not discarded.
///
/// Patterns only: no known secret values.  Stored payloads that can name
/// the step's credentials use [`error_chain_for_log_with`].
pub fn error_chain_for_log(err: &(dyn std::error::Error + 'static)) -> String {
    error_chain_for_log_with(err, &[])
}

/// [`error_chain_for_log`] plus exact replacement of `known` secret values
/// (length at least 8). URLs are scrubbed first, then known values, then
/// patterns, so a known URL cannot leave a `?sig=` query behind.
pub fn error_chain_for_log_with(err: &(dyn std::error::Error + 'static), known: &[&str]) -> String {
    let mut parts = Vec::new();
    push_scrubbed_chain(err, known, &mut parts, 0);
    parts.join(": ")
}

fn push_scrubbed_chain(
    err: &(dyn std::error::Error + 'static),
    known: &[&str],
    out: &mut Vec<String>,
    depth: usize,
) {
    if depth > 12 {
        return;
    }
    // Reqwest's `Display` appends ` for url (...)`.  Strip that span the
    // same way [`error_chain`] does, then let [`scrub_secrets_in_text`]
    // scrub any URL still left, known values, and embedded patterns.
    let shown = if let Some(re) = err.downcast_ref::<reqwest::Error>() {
        display_reqwest_without_url(re)
    } else {
        err.to_string()
    };
    out.push(scrub_secrets_in_text(&shown, known).into_owned());
    if let Some(source) = err.source() {
        push_scrubbed_chain(source, known, out, depth + 1);
    }
}

/// Redact secrets inside free text.  The surrounding words stay.
///
/// Order, each pass linear:
///
/// 1. [`scrub_urls_in_text`].  This runs before known values so a known URL
///    that is only a prefix of a longer URL cannot leave `?sig=` behind.
/// 2. Exact `known` values of at least 8 bytes.  Overlapping matches are
///    replaced as one span, so a shorter value inside a longer one does not
///    leave a fragment.  A shorter string is ignored.  A value that is
///    itself a substring of [`REDACTED`] is ignored so the marker is not
///    rewritten.
/// 3. Embedded patterns, replacing the match rather than the whole string:
///    - `Bearer` / `Basic` and a credential token (not an English word)
///    - an identifier containing `password` / `passwd` / `pwd` / `pass` /
///      `secret` / `token` / `api_key` / `access_key` / `private_key` /
///      `credential` / `passphrase`.  `pass` counts only as the whole key,
///      after `_` / `.` / `-`, or as the ending of an uppercase key
///      (`PGPASS`).  A following capital counts only when the keyword ends
///      in a lowercase letter (`SecretAccessKey`, not `TOKENIZER`).  The
///      separator is `:` or `=`.  Quoted values are read by one forward
///      scan.  A quote after an odd run of backslashes closes immediately
///      only when the next assignment is one this pass would redact.  A
///      non-keyword key (`b="..."`) does not, and neither does a quote
///      that still closes this value.  A space or punctuation mark after
///      that quote is only a candidate.  Later even quotes are closers
///      when they are glued or followed by punctuation
///      (`Qw":`, `b"hunter2secret`), and the value runs to the last of
///      those.  A quote that opens a new token (`retrying "connection
///      refused"`) stops the search.  A quote after `"`, `'`, or a
///      non-ASCII byte does not (`\"\"tail`).  With no closer the candidate
///      still closes (`password="C:\dir\" user=bob`).  A glued unterminated
///      `\"tail`
///      is part of the value through the end of the line.  A bare value
///      is one repetition of `[REDACTED]`, of `=` or
///      `:` plus a quoted segment, or of a single character.  An embedded
///      keyword assignment stays inside it, so a skipped key is scanned
///      again (`token:password= hunter2secret`).  It may
///      contain `\` and stops at whitespace, `&`, `;`, `,`, a quote, or
///      `} ) ]`.  `Bearer` / `Basic` leave a keyword assignment
///      (`password=`, `secret=`, `token=`) unchanged so this pass redacts
///      it.  All-digit values
///      are kept only when the keyword does not end the key
///      (`token_limit=4096`).  Keys ending in `_name` / `_type` / `_ref`
///      (and the camelCase `Name` / `Type` / `Ref`) stay.  A skipped match
///      is scanned again for an assignment inside the value.
///    - `authorization`, `proxy-authorization`, `cookie`, `set-cookie`,
///      and `x-auth-token` headers.  A known scheme word stays and its
///      credential is redacted, digits included; `digest`,
///      `aws4-hmac-sha256`, `signature`, and `oauth` take the rest of the
///      line (or the inside of the quotes).  `cookie` redacts the whole
///      value.
///    - a compact JWT (`eyJ….eyJ….…`)
///    - vendor-prefix tokens from the shared spec table.  The match does not
///      consume the following separator, and the body after the prefix must
///      be exact (`Flexible12` at least 12, `AKIA`/`ASIA` exactly 16
///      `[A-Z0-9]`, `hf_` 30 or more alphanumerics, `npm_` exactly 36)
///    - a PEM or PGP private-key block
///
/// A backslash skips one character, including a multibyte character, so
/// the index stays on a character boundary.  Nothing here panics on input.
/// The `regex` crate's engine is linear time.  Known-value replacement is
/// one Aho-Corasick scan.
pub fn scrub_secrets_in_text<'a>(text: &'a str, known: &[&str]) -> std::borrow::Cow<'a, str> {
    let finder = KnownFinder::prepare(known);
    scrub_secrets_with(text, &finder)
}

fn scrub_secrets_with<'a>(text: &'a str, finder: &KnownFinder) -> std::borrow::Cow<'a, str> {
    let with_urls = scrub_urls_in_text(text);
    let with_known = finder.replace(with_urls.as_ref());
    let with_patterns = apply_secret_patterns(with_known.as_ref());
    if with_patterns == text {
        std::borrow::Cow::Borrowed(text)
    } else {
        std::borrow::Cow::Owned(with_patterns)
    }
}

/// Run [`scrub_secrets_in_text`] on every string in `value`.
///
/// Keys are left alone.  This is the free-text pass for a stored tool
/// result.  [`scrub_in_place`] still replaces a string only when the whole
/// value looks like a secret, or when its key is sensitive.
///
/// The known-value automaton is built once for the walk.  A build failure
/// falls back to sequential replacement for every leaf.
pub fn scrub_text_in_place(value: &mut serde_json::Value, known: &[&str]) {
    let finder = KnownFinder::prepare(known);
    scrub_text_with(value, &finder);
}

fn scrub_text_with(value: &mut serde_json::Value, finder: &KnownFinder) {
    match value {
        serde_json::Value::Object(map) => {
            for child in map.values_mut() {
                scrub_text_with(child, finder);
            }
        }
        serde_json::Value::Array(items) => {
            for item in items.iter_mut() {
                scrub_text_with(item, finder);
            }
        }
        serde_json::Value::String(text) => {
            let scrubbed = scrub_secrets_with(text, finder);
            if scrubbed.as_ref() != text {
                *text = scrubbed.into_owned();
            }
        }
        serde_json::Value::Null | serde_json::Value::Bool(_) | serde_json::Value::Number(_) => {}
    }
}

struct KnownFinder {
    secrets: Vec<String>,
    ac: Option<aho_corasick::AhoCorasick>,
}

impl KnownFinder {
    fn prepare(known: &[&str]) -> Self {
        let mut secrets: Vec<String> = known
            .iter()
            .copied()
            .filter(|secret| secret.len() >= 8 && !REDACTED.contains(secret))
            .map(str::to_string)
            .collect();
        secrets.sort_unstable();
        secrets.dedup();
        let ac = if secrets.is_empty() {
            None
        } else {
            aho_corasick::AhoCorasick::new(&secrets).ok()
        };
        Self { secrets, ac }
    }

    fn replace<'a>(&self, text: &'a str) -> std::borrow::Cow<'a, str> {
        if self.secrets.is_empty() {
            return std::borrow::Cow::Borrowed(text);
        }
        if let Some(ac) = &self.ac {
            return replace_with_automaton(text, ac);
        }
        replace_known_sequential(text, &self.secrets)
    }
}

fn replace_with_automaton<'a>(
    text: &'a str,
    ac: &aho_corasick::AhoCorasick,
) -> std::borrow::Cow<'a, str> {
    let mut spans: Vec<(usize, usize)> = ac
        .find_overlapping_iter(text)
        .map(|hit| (hit.start(), hit.end()))
        .filter(|(start, end)| text.get(*start..*end).is_some_and(|span| span != REDACTED))
        .collect();
    if spans.is_empty() {
        return std::borrow::Cow::Borrowed(text);
    }
    spans.sort_unstable();
    let mut merged: Vec<(usize, usize)> = Vec::with_capacity(spans.len());
    for (start, end) in spans {
        if let Some(last) = merged.last_mut() {
            if start < last.1 {
                last.1 = last.1.max(end);
                continue;
            }
        }
        merged.push((start, end));
    }
    let mut out = String::with_capacity(text.len());
    let mut cursor = 0;
    for (start, end) in merged {
        out.push_str(&text[cursor..start]);
        out.push_str(REDACTED);
        cursor = end;
    }
    out.push_str(&text[cursor..]);
    std::borrow::Cow::Owned(out)
}

fn replace_known_sequential<'a>(text: &'a str, secrets: &[String]) -> std::borrow::Cow<'a, str> {
    let mut ordered: Vec<&str> = secrets.iter().map(String::as_str).collect();
    ordered.sort_by(|a, b| b.len().cmp(&a.len()).then_with(|| a.cmp(b)));
    let mut out = std::borrow::Cow::Borrowed(text);
    for secret in ordered {
        if secret.is_empty() || !out.as_ref().contains(secret) {
            continue;
        }
        out = std::borrow::Cow::Owned(out.as_ref().replace(secret, REDACTED));
    }
    out
}

struct SecretPatterns {
    pem: regex::Regex,
    jwt: regex::Regex,
    vendor: regex::Regex,
    /// Longest prefix first. Built once so `redact_vendor` does not sort.
    vendor_specs: Vec<&'static VendorSpec>,
    bearer: regex::Regex,
    /// Key and separator only. The value is read by [`scan_assignment_value`].
    assignment: regex::Regex,
    authorization: regex::Regex,
}

/// An identifier that contains a credential keyword. The closure decides
/// whether that keyword sits at the end of the key, before `_` / `.` / `-`,
/// or before a camelCase capital. `pass` only counts when it ends the key,
/// so `bypass_cache` stays.
const ASSIGNMENT_KEY: &str = r"[A-Za-z0-9_.-]*?(?:private[-_]?key|access[-_]?key|api[-_]?key|passw(?:or)?d|oldpwd|credentials?|passphrase|secret|token|pwd|pass)[A-Za-z0-9_.-]*";

const HEADER_KEY: &str = r"(?:proxy-)?authorization|set-cookie|x-auth-token|cookie";

const KEYWORD_RE: &str = r"(?i)private[-_]?key|access[-_]?key|api[-_]?key|passw(?:or)?d|oldpwd|credentials?|passphrase|secret|token|pwd|pass";

static SECRET_PATTERNS: std::sync::LazyLock<SecretPatterns> = std::sync::LazyLock::new(|| {
    let mut vendor_specs: Vec<&VendorSpec> = VENDOR_SPECS.iter().collect();
    vendor_specs.sort_by_key(|spec| std::cmp::Reverse(spec.prefix.len()));
    let alts = vendor_specs
        .iter()
        .map(|spec| regex::escape(spec.prefix))
        .collect::<Vec<_>>()
        .join("|");
    // The body is checked in `redact_vendor`. The separator after the token
    // is not consumed, so the next token is still visible.
    let vendor = regex::Regex::new(&format!(
        "(?P<bdy>^|[^A-Za-z0-9_-])(?P<tok>(?:{alts})[A-Za-z0-9_-]*)"
    ))
    .expect("vendor secret pattern");
    let quoted_key = format!(
        r#"(?:(?P<kq1>\\?["'])(?P<key_q>{key})(?P<kq2>\\?["'])|(?P<key_bare>{key}))"#,
        key = ASSIGNMENT_KEY,
    );
    // The value after the separator is scanned in `scan_assignment_value`,
    // not matched here, so an odd trailing backslash cannot swallow the
    // next assignment on the line.
    let assignment = format!(r"(?im){quoted_key}(?P<sep>[ \t]*[:=][ \t]*)");
    let header_key = format!(
        r#"(?:(?P<hkq1>\\?["'])(?P<hkey_q>{key})(?P<hkq2>\\?["'])|(?P<hkey_bare>{key}))"#,
        key = HEADER_KEY,
    );
    // `cookie` is its own alternative so `set-cookie` is not split on the
    // hyphen, and its value runs to the closing quote or the end of the line.
    let authorization = format!(
        r#"(?im)(?:(?P<cprefix>^|[^A-Za-z0-9-])(?P<ckq1>\\?["'])?(?P<ckey>cookie)(?P<ckq2>\\?["'])?(?P<csep>[ \t]*[:=][ \t]*)(?:(?P<cvq1>\\?")(?P<cval_dq>(?:[^"\\\n]|\\[^"\n])*)(?P<cvq2>\\?"|$)|(?P<csq1>\\?')(?P<cval_sq>(?:[^'\n]|\\[^'\n])*)(?P<csq2>\\?'|$)|(?P<cline>[^\n]*))|(?P<hprefix>^|[^A-Za-z0-9]){header_key}(?P<hsep>[ \t]*[:=][ \t]*)(?:(?P<hvq1>\\?")(?P<hval_dq>(?:[^"\\\n]|\\[^"\n])*)(?P<hvq2>\\?"|$)|(?P<hsq1>\\?')(?P<hval_sq>(?:[^'\n]|\\[^'\n])*)(?P<hsq2>\\?'|$)|(?P<eol>digest|aws4-hmac-sha256|signature|oauth)\b(?P<eol_rest>[^\n]*)|(?P<scheme>[A-Za-z][A-Za-z-]*)[ \t]+(?P<scheme_tok>[A-Za-z0-9\-._~+/=]+)|(?P<hbare>\[REDACTED\]|[A-Za-z0-9\-._~+/=]+)))"#
    );
    SecretPatterns {
        pem: regex::Regex::new(
            r"-----BEGIN [A-Z0-9 ]*PRIVATE KEY(?: BLOCK)?-----[\s\S]*?(?:-----END [A-Z0-9 ]*PRIVATE KEY(?: BLOCK)?-----|$)",
        )
        .expect("pem secret pattern"),
        jwt: regex::Regex::new(r"eyJ[A-Za-z0-9_-]+\.eyJ[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+")
            .expect("jwt secret pattern"),
        vendor,
        vendor_specs,
        bearer: regex::Regex::new(
            r"(?i)\b(?P<scheme>bearer|basic)[ \t]+(?P<tok>[A-Za-z0-9\-._~+/]{8,}=*)",
        )
        .expect("bearer secret pattern"),
        assignment: regex::Regex::new(&assignment).expect("assignment secret pattern"),
        authorization: regex::Regex::new(&authorization).expect("authorization secret pattern"),
    }
});

fn apply_secret_patterns(text: &str) -> String {
    let patterns = &*SECRET_PATTERNS;
    let text = patterns.pem.replace_all(text, REDACTED);
    let text = patterns.jwt.replace_all(&text, REDACTED);
    let text = patterns.vendor.replace_all(&text, redact_vendor);
    let text = patterns.bearer.replace_all(&text, redact_bearer);
    let text = scrub_assignments(&text);
    patterns
        .authorization
        .replace_all(&text, redact_authorization)
        .into_owned()
}

fn cap<'a>(caps: &'a regex::Captures<'a>, name: &str) -> Option<&'a str> {
    caps.name(name).map(|m| m.as_str())
}

fn full_match(caps: &regex::Captures<'_>) -> String {
    caps.get(0)
        .map(|m| m.as_str().to_string())
        .unwrap_or_default()
}

fn credential_token(token: &str) -> bool {
    token.len() >= 8
        && token.bytes().any(|b| {
            b.is_ascii_digit() || matches!(b, b'+' | b'/' | b'=' | b'_' | b'-' | b'.' | b'~')
        })
}

fn redact_vendor(caps: &regex::Captures<'_>) -> String {
    let bdy = cap(caps, "bdy").unwrap_or("");
    let tok = cap(caps, "tok").unwrap_or("");
    for spec in &SECRET_PATTERNS.vendor_specs {
        let Some(rest) = tok.strip_prefix(spec.prefix) else {
            continue;
        };
        if vendor_rest_matches(spec.body, rest) {
            return format!("{bdy}{REDACTED}");
        }
    }
    full_match(caps)
}

struct KeywordPlace {
    /// A keyword sits where an assignment is allowed.
    ok: bool,
    /// That keyword is the end of the key. All-digit values are secrets
    /// only in this case (`password=12345678`, not `token_limit=4096`).
    ends: bool,
}

fn keyword_place(key: &str) -> KeywordPlace {
    static KEYWORD: std::sync::LazyLock<regex::Regex> = std::sync::LazyLock::new(|| {
        regex::Regex::new(KEYWORD_RE).expect("assignment keyword pattern")
    });
    let mut place = KeywordPlace {
        ok: false,
        ends: false,
    };
    for hit in KEYWORD.find_iter(key) {
        let kw = hit.as_str();
        let post = &key[hit.end()..];
        let pre = &key[..hit.start()];
        let accepted = if kw.eq_ignore_ascii_case("pass") {
            pass_keyword_ok(pre, post)
        } else if post.is_empty() {
            true
        } else {
            let b = post.as_bytes()[0];
            if b == b'_' || b == b'.' || b == b'-' {
                true
            } else if b.is_ascii_uppercase() {
                // CamelCase: `SecretAccessKey`, not `TOKENIZER`.
                key.as_bytes()
                    .get(hit.end().wrapping_sub(1))
                    .is_some_and(|c| c.is_ascii_lowercase())
            } else {
                false
            }
        };
        if accepted {
            place.ok = true;
            if post.is_empty() {
                place.ends = true;
            }
        }
    }
    place
}

/// `pass` is the whole key, follows `_` / `.` / `-`, or ends an uppercase
/// key (`PGPASS`). `bypass` / `compass` / `surpass` end in `pass` after a
/// lowercase letter and stay.
fn pass_keyword_ok(pre: &str, post: &str) -> bool {
    let prev = pre.as_bytes().last().copied();
    let follows_sep = prev.is_some_and(|b| matches!(b, b'_' | b'.' | b'-'));
    let ends_upper = post.is_empty() && prev.is_some_and(|b| b.is_ascii_uppercase());
    (pre.is_empty() && post.is_empty()) || follows_sep || ends_upper
}

fn quote_was_present(token: Option<&str>) -> &str {
    match token {
        Some(token) if !token.is_empty() => token,
        _ => "",
    }
}

/// `password=`, `secret=`, `token=`, and the other assignment keywords.
/// The bearer/basic token class stops at `=`, so the match is the key plus
/// that separator. Leaving it unchanged lets the assignment pass redact the
/// value (`Bearer password="..."` must not hide the password).
fn token_is_keyword_assignment(token: &str) -> bool {
    let Some(key) = token.strip_suffix('=') else {
        return false;
    };
    if key.is_empty() || key.contains('=') {
        return false;
    }
    let place = keyword_place(key);
    place.ok && place.ends
}

fn redact_bearer(caps: &regex::Captures<'_>) -> String {
    let Some(token) = cap(caps, "tok") else {
        return full_match(caps);
    };
    // Unchanged-match guard: a keyword assignment is not a bearer token.
    if token_is_keyword_assignment(token) {
        return full_match(caps);
    }
    if !credential_token(token) {
        return full_match(caps);
    }
    let scheme = cap(caps, "scheme").unwrap_or("Bearer");
    format!("{scheme} [REDACTED]")
}

fn value_is_status(value: &str) -> bool {
    if value.is_empty() || value == REDACTED {
        return true;
    }
    let lower = value.trim().to_ascii_lowercase();
    matches!(
        lower.as_str(),
        "true"
            | "false"
            | "null"
            | "none"
            | "required"
            | "missing"
            | "expired"
            | "invalid"
            | "empty"
            | "unset"
            | "not set"
            | "provided"
            | "present"
    )
}

/// All-digit values are inert only when the keyword does not end the key.
/// Header paths never call this.
fn digits_are_inert(value: &str, keyword_ends: bool) -> bool {
    !keyword_ends && !value.is_empty() && value.bytes().all(|b| b.is_ascii_digit())
}

fn key_is_metadata_suffix(key: &str) -> bool {
    const SUFFIXES: &[&str] = &[
        "_expires_in",
        "_length",
        "_count",
        "_name",
        "_path",
        "_file",
        "_type",
        "_uri",
        "_url",
        "_ttl",
        "_ref",
        "_len",
    ];
    const CAMEL: &[&str] = &[
        "ExpiresIn",
        "Length",
        "Count",
        "Name",
        "Path",
        "File",
        "Type",
        "Uri",
        "Url",
        "Ttl",
        "Ref",
        "Len",
    ];
    let normalised = key.to_ascii_lowercase().replace('-', "_");
    if SUFFIXES.iter().any(|suffix| normalised.ends_with(suffix)) {
        return true;
    }
    let bytes = key.as_bytes();
    CAMEL.iter().any(|suffix| {
        key.ends_with(suffix)
            && key.len() > suffix.len()
            && bytes
                .get(key.len() - suffix.len() - 1)
                .is_some_and(|b| b.is_ascii_lowercase())
    })
}

struct Scanned<'a> {
    inner: &'a str,
    open_q: &'a str,
    close_q: &'a str,
    consumed: usize,
}

fn next_char(s: &str, i: usize) -> usize {
    s[i..]
        .chars()
        .next()
        .map(|ch| i + ch.len_utf8())
        .unwrap_or(s.len())
}

fn backslash_run(bytes: &[u8], quote_at: usize) -> usize {
    let mut count = 0;
    let mut j = quote_at;
    while j > 0 && bytes[j - 1] == b'\\' {
        count += 1;
        j -= 1;
    }
    count
}

fn is_ident_byte(byte: u8) -> bool {
    byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'.' | b'-')
}

fn is_terminator(byte: u8) -> bool {
    matches!(
        byte,
        b' ' | b'\t'
            | b'\n'
            | b'\r'
            | b'&'
            | b';'
            | b','
            | b')'
            | b'}'
            | b']'
            | b':'
            | b'.'
            | b'!'
            | b'?'
            | b'>'
            | b'|'
            | b'\''
            | b'"'
    )
}

/// One forward index walk. No trim, so a long run of spaces is not re-scanned.
fn skip_spaces(bytes: &[u8], mut i: usize) -> usize {
    while i < bytes.len() && (bytes[i] == b' ' || bytes[i] == b'\t') {
        i += 1;
    }
    i
}

/// The same skip decision `render_assignment` uses. Closing an outer quote
/// on an assignment this returns true for leaves the rest of the value behind.
fn assignment_is_skipped(key: &str, sep: &str, open_q: &str, value: &str) -> bool {
    let place = keyword_place(key);
    let bare = open_q.is_empty();
    let runner_pass = key == "PASS" && sep.contains(':');
    let bare_token_colon = bare && key.eq_ignore_ascii_case("token") && sep.contains(':');
    let pwd_path = {
        let lower = key.to_ascii_lowercase();
        (lower == "pwd" || lower == "oldpwd") && value.starts_with('/')
    };
    !place.ok
        || runner_pass
        || value_is_status(value)
        || digits_are_inert(value, place.ends)
        || key_is_metadata_suffix(key)
        || bare_token_colon
        || pwd_path
}

/// Whether `render_assignment` would redact this assignment.
///
/// `[REDACTED]` is skipped so a second pass does not wrap it again, but it
/// still closes an outer quote when a real secret under the same key would
/// have been redacted. The stand-in is not a status word, not all digits,
/// and not a path, so only the key rules change the answer.
fn assignment_would_redact(key: &str, sep: &str, open_q: &str, value: &str) -> bool {
    if value == REDACTED {
        return !assignment_is_skipped(key, sep, open_q, "secret-value");
    }
    !assignment_is_skipped(key, sep, open_q, value)
}

/// The text after an odd `\"` is an assignment this pass would actually redact.
fn redacted_assignment_follows(after: &str) -> bool {
    let bytes = after.as_bytes();
    let mut i = skip_spaces(bytes, 0);
    let key_start = i;
    while i < bytes.len() && is_ident_byte(bytes[i]) {
        i += 1;
    }
    if i == key_start {
        return false;
    }
    let key = &after[key_start..i];
    let sep_start = i;
    i = skip_spaces(bytes, i);
    if i >= bytes.len() || (bytes[i] != b'=' && bytes[i] != b':') {
        return false;
    }
    i = skip_spaces(bytes, i + 1);
    let sep = &after[sep_start..i];
    // A non-recursive peek. `scan_assignment_value` would re-enter this scan.
    let scanned = peek_following_value(&after[i..]);
    let rest = &after[i + scanned.consumed..];
    let quote_remains = rest
        .bytes()
        .take_while(|byte| *byte != b'\n' && *byte != b'\r')
        .any(|byte| byte == b'"' || byte == b'\'');
    let would_redact = assignment_would_redact(key, sep, scanned.open_q, scanned.inner);
    // A plain peek can stop on the next value's opening quote. The inner
    // then ends at `=` or `:`, and that assignment sits outside this value.
    let ate_next_opener = scanned.open_q.len() == 1
        && scanned
            .inner
            .as_bytes()
            .last()
            .is_some_and(|byte| *byte == b'=' || *byte == b':');
    if !scanned.open_q.is_empty() && would_redact && ate_next_opener {
        return true;
    }
    // Only a following assignment this pass would redact closes the value.
    // `b="hunter2secret"` is not one of those, so the tail stays inside.
    if !scanned.open_q.is_empty() && !quote_remains && would_redact {
        return true;
    }
    // A bare value uses the same decision. `pwd=[REDACTED]` still closes,
    // so a second pass does not swallow it into the outer quote.
    would_redact && !quote_remains
}

/// Value span for [`redacted_assignment_follows`]. Even quotes close; odd
/// quotes stay inside. It does not look for a following assignment.
fn peek_following_value(s: &str) -> Scanned<'_> {
    let bytes = s.as_bytes();
    if bytes.first() == Some(&b'\\') && bytes.get(1).is_some_and(|b| *b == b'"' || *b == b'\'') {
        let quote = bytes[1];
        let mut i = 2;
        while i < bytes.len() && bytes[i] != b'\n' && bytes[i] != b'\r' {
            if bytes[i] == b'\\' && i + 1 < bytes.len() && bytes[i + 1] == quote {
                return scanned(s, 2, i, i, i + 2);
            }
            if bytes[i] == b'\\' && i + 1 < bytes.len() && bytes[i + 1] != b'\n' {
                // One character, not two bytes. `\` + `é` must not land mid-char.
                i = next_char(s, i + 1);
                continue;
            }
            i = next_char(s, i);
        }
        return scanned(s, 2, i, i, i);
    }
    if bytes.first().is_some_and(|b| *b == b'"' || *b == b'\'') {
        let quote = bytes[0];
        let mut i = 1;
        while i < bytes.len() && bytes[i] != b'\n' && bytes[i] != b'\r' {
            if bytes[i] == quote && backslash_run(bytes, i).is_multiple_of(2) {
                return scanned(s, 1, i, i, i + 1);
            }
            i = next_char(s, i);
        }
        return scanned(s, 1, i, i, i);
    }
    let mut i = 0;
    while i < bytes.len() && bare_single_ok(bytes[i]) {
        if s[i..].starts_with(REDACTED) {
            i += REDACTED.len();
            continue;
        }
        i = next_char(s, i);
    }
    Scanned {
        inner: &s[..i],
        open_q: "",
        close_q: "",
        consumed: i,
    }
}

/// Space, tab, newline, or a delimiter. The quote ends a token.
fn at_token_end(after: &str) -> bool {
    match after.as_bytes().first() {
        None => true,
        Some(&byte) => is_terminator(byte),
    }
}

/// `retrying "connection refused"` opens a new token. `Qw":` and
/// `b"hunter2secret` do not: those quotes belong to the value. A quote
/// after `"`, `'`, or a non-ASCII byte does not either (`\"\"tail`).
fn even_quote_is_opener(bytes: &[u8], quote_at: usize) -> bool {
    let preceded_by_boundary = match quote_at.checked_sub(1).map(|i| bytes[i]) {
        None => true,
        Some(b'"' | b'\'') => false,
        Some(byte) if !byte.is_ascii() => false,
        Some(byte) => !is_ident_byte(byte),
    };
    let followed_by_non_terminator = match bytes.get(quote_at + 1) {
        Some(&byte) => !is_terminator(byte),
        None => false,
    };
    preceded_by_boundary && followed_by_non_terminator
}

fn scanned<'a>(
    s: &'a str,
    inner_start: usize,
    inner_end: usize,
    close_start: usize,
    close_end: usize,
) -> Scanned<'a> {
    Scanned {
        inner: &s[inner_start..inner_end],
        open_q: &s[..inner_start],
        close_q: &s[close_start..close_end],
        consumed: close_end,
    }
}

/// `\"...\"` or `\'...\'`. A trailing `\` at end of line stays in the value.
fn scan_escaped_quoted(s: &str) -> Option<Scanned<'_>> {
    let bytes = s.as_bytes();
    if bytes.len() < 2 || bytes[0] != b'\\' || (bytes[1] != b'"' && bytes[1] != b'\'') {
        return None;
    }
    let quote = bytes[1];
    let mut i = 2;
    while i < bytes.len() {
        if bytes[i] == b'\n' {
            break;
        }
        if bytes[i] == b'\\' {
            if i + 1 < bytes.len() && bytes[i + 1] == quote {
                return Some(scanned(s, 2, i, i, i + 2));
            }
            if i + 1 < bytes.len() && bytes[i + 1] != b'\n' {
                // One character, not two bytes. `\` + `é` must not land mid-char.
                i = next_char(s, i + 1);
                continue;
            }
            i += 1;
            break;
        }
        i = next_char(s, i);
    }
    Some(scanned(s, 2, i, i, i))
}

fn close_at_odd_quote<'a>(s: &'a str, quote_at: usize) -> Scanned<'a> {
    scanned(s, 1, quote_at - 1, quote_at - 1, quote_at + 1)
}

fn close_at_even_quote<'a>(s: &'a str, quote_at: usize) -> Scanned<'a> {
    scanned(s, 1, quote_at, quote_at, quote_at + 1)
}

/// One forward pass over `"..."` or `'...'`.
///
/// An even run of backslashes before a quote closes the value when no
/// earlier odd quote is still pending. An odd run closes immediately only
/// when the following assignment would itself be redacted, so
/// `password="C:\dir\" password="next"` redacts both and bare `token:` does
/// not cut the value short. A space or punctuation mark after the odd quote
/// is only a candidate. Each later even quote is then either an opener
/// (`retrying "connection refused"`, which stops the search) or a closer /
/// glued quote (`Qw":`, `b"hunter2secret`, `\"\"tail`, which is recorded).
/// A quote after `"`, `'`, or a non-ASCII byte is a closer. The value
/// ends at the last recorded quote. With none, the candidate closes
/// (`password="C:\dir\" user=bob`). With no candidate, a glued `\"tail`
/// runs to the end of the line.
fn scan_plain_quoted(s: &str) -> Option<Scanned<'_>> {
    let bytes = s.as_bytes();
    let quote = *bytes.first()?;
    if quote != b'"' && quote != b'\'' {
        return None;
    }
    let mut i = 1;
    let mut pending: Option<usize> = None;
    let mut last_even: Option<usize> = None;
    while i < bytes.len() {
        if bytes[i] == b'\n' || bytes[i] == b'\r' {
            break;
        }
        if bytes[i] == quote {
            let after = &s[i + 1..];
            if backslash_run(bytes, i).is_multiple_of(2) {
                if pending.is_some() {
                    if even_quote_is_opener(bytes, i) {
                        break;
                    }
                    last_even = Some(i);
                    i += 1;
                    continue;
                }
                return Some(close_at_even_quote(s, i));
            }
            if redacted_assignment_follows(after) {
                return Some(close_at_odd_quote(s, i));
            }
            if pending.is_none() && at_token_end(after) {
                pending = Some(i);
            }
            i += 1;
            continue;
        }
        i = next_char(s, i);
    }
    if let Some(quote_at) = last_even {
        return Some(close_at_even_quote(s, quote_at));
    }
    if let Some(quote_at) = pending {
        return Some(close_at_odd_quote(s, quote_at));
    }
    Some(scanned(s, 1, i, i, i))
}

fn scan_quoted_piece(s: &str) -> Option<Scanned<'_>> {
    scan_escaped_quoted(s).or_else(|| scan_plain_quoted(s))
}

fn bare_follower_ok(byte: u8) -> bool {
    !matches!(
        byte,
        b'"' | b'\'' | b' ' | b'\t' | b'\n' | b'&' | b';' | b',' | b')' | b'}' | b']'
    )
}

fn bare_single_ok(byte: u8) -> bool {
    byte != b'\\' && bare_follower_ok(byte)
}

/// `[REDACTED]`, then `=` or `:` plus a quoted segment, then one character.
/// `\` stays outside the value when it escapes a quote.
fn scan_bare_value(s: &str) -> Scanned<'_> {
    let bytes = s.as_bytes();
    let mut i = 0;
    while i < bytes.len() {
        if s[i..].starts_with(REDACTED) {
            i += REDACTED.len();
            continue;
        }
        if bytes[i] == b'=' || bytes[i] == b':' {
            if let Some(quoted) = scan_quoted_piece(&s[i + 1..]) {
                i += 1 + quoted.consumed;
                continue;
            }
        }
        if bytes[i] == b'\\' {
            let next = i + 1;
            if next < bytes.len() && bare_follower_ok(bytes[next]) {
                i = next_char(s, next);
                continue;
            }
            break;
        }
        if is_ident_byte(bytes[i]) {
            let start = i;
            while i < bytes.len() && is_ident_byte(bytes[i]) {
                i += 1;
            }
            let after = skip_spaces(bytes, i);
            if after < bytes.len()
                && (bytes[after] == b'=' || bytes[after] == b':')
                && keyword_place(&s[start..i]).ok
            {
                // Keep `password=` and the value after its separator inside
                // this span. A skipped key (`token:`) is scanned again, so
                // `token:password= hunter2secret` redacts the secret.
                i = skip_spaces(bytes, after + 1);
                if let Some(quoted) = scan_quoted_piece(&s[i..]) {
                    i += quoted.consumed;
                }
                continue;
            }
            continue;
        }
        if bare_single_ok(bytes[i]) {
            i = next_char(s, i);
            continue;
        }
        break;
    }
    Scanned {
        inner: &s[..i],
        open_q: "",
        close_q: "",
        consumed: i,
    }
}

fn scan_assignment_value(s: &str) -> Scanned<'_> {
    scan_quoted_piece(s).unwrap_or_else(|| scan_bare_value(s))
}

fn render_assignment(
    kq1: &str,
    key: &str,
    kq2: &str,
    sep: &str,
    open_q: &str,
    value: &str,
    close_q: &str,
) -> String {
    let skip = assignment_is_skipped(key, sep, open_q, value);
    let rendered = if skip {
        scrub_nested_assignments(value)
    } else {
        std::borrow::Cow::Borrowed(REDACTED)
    };
    format!("{kq1}{key}{kq2}{sep}{open_q}{rendered}{close_q}")
}

/// Find each assignment key and read its value in one forward pass.
fn scrub_assignments(text: &str) -> std::borrow::Cow<'_, str> {
    let re = &SECRET_PATTERNS.assignment;
    let mut out = String::new();
    let mut cursor = 0;
    let mut changed = false;
    while cursor < text.len() {
        let Some(caps) = re.captures_at(text, cursor) else {
            break;
        };
        let Some(matched) = caps.get(0) else {
            break;
        };
        if matched.end() <= cursor {
            let step = text[cursor..]
                .chars()
                .next()
                .map(|ch| ch.len_utf8())
                .unwrap_or(1);
            cursor = (cursor + step).min(text.len());
            continue;
        }
        if matched.start() > 0 && text.as_bytes()[matched.start() - 1].is_ascii_alphanumeric() {
            // The match must not start after an ASCII letter or digit.
            // `password` still ends the key, so `notpassword=secret` redacts.
            // `_` is a boundary, so `_password=` and `DB_PASS=` match too.
            // The bytes we step over still belong in the output
            // (`password=x a"password"=y` keeps ` a"`).
            let next = matched.start() + 1;
            if next > cursor {
                out.push_str(&text[cursor..next]);
            }
            cursor = next;
            continue;
        }
        let Some(key) = cap(&caps, "key_q").or_else(|| cap(&caps, "key_bare")) else {
            cursor = matched.end();
            continue;
        };
        let scanned = scan_assignment_value(&text[matched.end()..]);
        let end = matched.end() + scanned.consumed;
        let sep = cap(&caps, "sep").unwrap_or("");
        let kq1 = quote_was_present(cap(&caps, "kq1"));
        let kq2 = quote_was_present(cap(&caps, "kq2"));
        // The boundary before the key stays in the gap copied above.
        let rendered = render_assignment(
            kq1,
            key,
            kq2,
            sep,
            scanned.open_q,
            scanned.inner,
            scanned.close_q,
        );
        let original = &text[matched.start()..end];
        if rendered != original {
            changed = true;
        }
        out.push_str(&text[cursor..matched.start()]);
        out.push_str(&rendered);
        cursor = end;
    }
    if !changed {
        return std::borrow::Cow::Borrowed(text);
    }
    out.push_str(&text[cursor..]);
    std::borrow::Cow::Owned(out)
}

/// One extra pass over a skipped value, bounded so a chain of skipped keys
/// cannot recurse without limit. Each pass scans only the value, which is
/// shorter than the match that contained it.
fn scrub_nested_assignments(value: &str) -> std::borrow::Cow<'_, str> {
    thread_local! {
        static DEPTH: std::cell::Cell<u8> = const { std::cell::Cell::new(0) };
    }
    struct DepthGuard;
    impl Drop for DepthGuard {
        fn drop(&mut self) {
            DEPTH.with(|cell| cell.set(cell.get().saturating_sub(1)));
        }
    }
    if value.is_empty() {
        return std::borrow::Cow::Borrowed(value);
    }
    // Nine skipped keys still reach an inner assignment. Past that, a value
    // that still contains an assignment is redacted whole so the tail cannot leak.
    if DEPTH.with(|cell| cell.get()) >= 9 {
        if SECRET_PATTERNS.assignment.is_match(value) {
            return std::borrow::Cow::Borrowed(REDACTED);
        }
        return std::borrow::Cow::Borrowed(value);
    }
    DEPTH.with(|cell| cell.set(cell.get() + 1));
    let _guard = DepthGuard;
    scrub_assignments(value)
}

fn scheme_is_known(scheme: &str) -> bool {
    matches!(
        scheme.to_ascii_lowercase().as_str(),
        "bearer"
            | "basic"
            | "token"
            | "bot"
            | "ssws"
            | "apikey"
            | "key"
            | "negotiate"
            | "ntlm"
            | "aws"
            | "splunk"
            | "digest"
            | "aws4-hmac-sha256"
            | "signature"
            | "oauth"
    )
}

fn redact_authorization(caps: &regex::Captures<'_>) -> String {
    if cap(caps, "csep").is_some() {
        return redact_cookie(caps);
    }
    let Some(key) = cap(caps, "hkey_q").or_else(|| cap(caps, "hkey_bare")) else {
        return full_match(caps);
    };
    let sep = cap(caps, "hsep").unwrap_or("");
    let prefix = cap(caps, "hprefix").unwrap_or("");
    let kq1 = quote_was_present(cap(caps, "hkq1"));
    let kq2 = quote_was_present(cap(caps, "hkq2"));
    let key_src = format!("{kq1}{key}{kq2}");
    let cookie = key.eq_ignore_ascii_case("cookie");
    if cap(caps, "hval_dq").is_some() || cap(caps, "hval_sq").is_some() {
        let value = cap(caps, "hval_dq")
            .or_else(|| cap(caps, "hval_sq"))
            .unwrap_or("");
        if !cookie && value_is_status(value) {
            return full_match(caps);
        }
        let (open_q, close_q) = if cap(caps, "hval_dq").is_some() {
            (
                quote_was_present(cap(caps, "hvq1")),
                quote_was_present(cap(caps, "hvq2")),
            )
        } else {
            (
                quote_was_present(cap(caps, "hsq1")),
                quote_was_present(cap(caps, "hsq2")),
            )
        };
        return format!("{prefix}{key_src}{sep}{open_q}{REDACTED}{close_q}");
    }
    if cap(caps, "eol").is_some() {
        return format!("{prefix}{key_src}{sep}{REDACTED}");
    }
    if let Some(token) = cap(caps, "scheme_tok") {
        let scheme = cap(caps, "scheme").unwrap_or("");
        // Same unchanged-match guard as `redact_bearer`: `password=` is an
        // assignment, not the scheme token.
        if token_is_keyword_assignment(token) {
            return full_match(caps);
        }
        if !scheme_is_known(scheme) && !credential_token(token) {
            return full_match(caps);
        }
        if value_is_status(token) && !scheme_is_known(scheme) {
            return full_match(caps);
        }
        return format!("{prefix}{key_src}{sep}{scheme} [REDACTED]");
    }
    if let Some(value) = cap(caps, "hbare") {
        if value == REDACTED || (!cookie && (value_is_status(value) || !credential_token(value))) {
            return full_match(caps);
        }
        if cookie || credential_token(value) || value == REDACTED {
            return format!("{prefix}{key_src}{sep}{REDACTED}");
        }
    }
    full_match(caps)
}

fn redact_cookie(caps: &regex::Captures<'_>) -> String {
    let prefix = cap(caps, "cprefix").unwrap_or("");
    let kq1 = quote_was_present(cap(caps, "ckq1"));
    let kq2 = quote_was_present(cap(caps, "ckq2"));
    let sep = cap(caps, "csep").unwrap_or("");
    let (open_q, close_q) = if cap(caps, "cval_dq").is_some() {
        (
            quote_was_present(cap(caps, "cvq1")),
            quote_was_present(cap(caps, "cvq2")),
        )
    } else if cap(caps, "cval_sq").is_some() {
        (
            quote_was_present(cap(caps, "csq1")),
            quote_was_present(cap(caps, "csq2")),
        )
    } else {
        ("", "")
    };
    let key = cap(caps, "ckey").unwrap_or("cookie");
    format!("{prefix}{kq1}{key}{kq2}{sep}{open_q}{REDACTED}{close_q}")
}

/// Owned reqwest error whose `Display` and `Debug` omit the request URL.
pub fn reqwest_without_url(err: reqwest::Error) -> reqwest::Error {
    err.without_url()
}

/// Replace `scheme://` spans in `text`.
///
/// Spans are found by each `:` followed by `//`, then a backward walk over
/// `[A-Za-z0-9+.-]`.  The scan is linear.  Each whitespace-delimited token is
/// examined once for `@` or `%40`, and that `token_end` / `token_has_marker`
/// pair is reused for every later `scheme://` in the token.  A scheme-character
/// run is still walked at most once per colon.  It matches `scheme://` after
/// a comma or a non-scheme prefix (`-http://`, `1http://`, `+http://`,
/// `.http://`).
///
/// After `scheme://`, an `@` or `%40` anywhere before the next Unicode
/// whitespace extends the span to that whitespace.  `/`, `?`, `#`, and a
/// later `scheme://` do not end it, so [`redact_url_for_log`] returns
/// `scheme://***` and the userinfo is not echoed.  That includes
/// `postgres://admin:12/pw://y@h` and `https://host/pkg@1.2`.  A second URL
/// after whitespace, as in `http://a/x http://u:p@b`, is its own span.
///
/// With no `@` or `%40` before whitespace, the span runs to that whitespace,
/// the end of the text, or a later `scheme://` that begins after the
/// authority has ended (the first `/`, `?`, `#`, or whitespace).  A trailing
/// `)"'>]}` is peeled off and put back only when its opener is the character
/// immediately before the scheme.
///
/// A credential is detected only when a `scheme://` form is present.  These
/// are left unchanged:
///
/// - scheme-less `user:pass@host`
/// - single-slash and backslash forms (`http:/...`, `http:\...`, `C:\Users`)
/// - a fully percent-encoded URL (no literal `scheme://`)
///
/// Unicode whitespace inside userinfo ends the span there, not only an ASCII
/// space.  `http://u:se cret@h` becomes `<unparseable url> cret@h`: the scheme
/// half has no host, and `cret@h` has no `scheme://`.  A numeric password split
/// the same way parses as host and port and is echoed, as in
/// `http://admin:1234 5678@h`.  Over-redaction, such as `https://host/pkg@1.2`
/// becoming `https://***`, also applies to the error text stored on
/// `call.error` and `command.failed`.
pub fn scrub_urls_in_text(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    let mut i = 0;
    // One pass per whitespace-delimited token.  Later schemes in that token
    // reuse the cached end and marker bit instead of scanning to whitespace again.
    let mut token_end = 0usize;
    let mut token_has_marker = false;
    while let Some(scheme_at) = find_scheme(text, i) {
        if scheme_at >= token_end {
            (token_end, token_has_marker) = token_marker(text, scheme_at);
        }
        out.push_str(&text[i..scheme_at]);
        let end = if token_has_marker {
            token_end
        } else {
            url_span_end(text, scheme_at, token_end)
        };
        let span = &text[scheme_at..end];
        let (core, peeled) = peel_trailing_closer(text, scheme_at, span);
        out.push_str(&redact_url_for_log(core));
        out.push_str(peeled);
        i = end;
    }
    out.push_str(&text[i..]);
    out
}

/// Next scheme start at or after `from`.  Searches colons, not every byte.
fn find_scheme(text: &str, from: usize) -> Option<usize> {
    let mut search = from;
    while search < text.len() {
        let rel = text[search..].find(':')?;
        let colon = search + rel;
        if separator_len(text, colon).is_some() {
            if let Some(start) = scheme_start_before_colon(text, colon) {
                if start >= from {
                    return Some(start);
                }
            }
        }
        search = colon + 1;
    }
    None
}

/// Bytes from `colon` through `://`.  `:/` and `:\` are not separators:
/// they occur in Windows paths, `path:/tmp`, and `PATH` lists.
fn separator_len(text: &str, colon: usize) -> Option<usize> {
    let after = text.get(colon + 1..)?;
    if after.starts_with("//") {
        Some(3)
    } else {
        None
    }
}

/// Scheme start for the separator at `colon`, if the backward walk finds one.
///
/// The walk covers the `[A-Za-z0-9+.-]` run immediately before the colon, once.
/// The scheme is the longest suffix of that run that starts with a letter, so
/// `1http` and `-http` both yield `http`.
fn scheme_start_before_colon(text: &str, colon: usize) -> Option<usize> {
    separator_len(text, colon)?;
    let mut start = colon;
    while start > 0 {
        let ch = text[..start].chars().next_back()?;
        if is_scheme_char(ch) {
            start -= ch.len_utf8();
        } else {
            break;
        }
    }
    let run = text.get(start..colon)?;
    let rel = run.find(|c: char| c.is_ascii_alphabetic())?;
    Some(start + rel)
}

fn is_scheme_char(c: char) -> bool {
    c.is_ascii_alphanumeric() || c == '+' || c == '.' || c == '-'
}

/// `(scheme, text after the separator)` when `raw` itself begins with a scheme.
fn split_after_scheme(raw: &str) -> Option<(&str, &str)> {
    let colon = raw.find(':')?;
    let sep = separator_len(raw, colon)?;
    let start = scheme_start_before_colon(raw, colon)?;
    if start != 0 {
        return None;
    }
    Some((&raw[..colon], &raw[colon + sep..]))
}

fn contains_at_marker(s: &str) -> bool {
    last_at_marker(s).is_some()
}

/// Start index and byte length of the last `@` or `%40`.
///
/// Hex digits are compared case-insensitively.  `4` and `0` have no letter
/// forms, so only the spelling `%40` matches.  `%4A` is `J`, not `@`.
fn last_at_marker(s: &str) -> Option<(usize, usize)> {
    let mut found = None;
    let mut i = 0;
    while i < s.len() {
        if let Some(len) = at_marker_len(s, i) {
            found = Some((i, len));
            i += len;
        } else {
            i += 1;
        }
    }
    found
}

/// Byte length of an `@` or `%40` starting at `i`.
///
/// Hex digits are compared case-insensitively.  `4` and `0` have no letter
/// forms, so only `%40` matches.  `%4A` is `J`, not `@`.
fn at_marker_len(text: &str, i: usize) -> Option<usize> {
    let b = text.as_bytes();
    if b.get(i) == Some(&b'@') {
        return Some(1);
    }
    if i + 3 <= b.len()
        && b[i] == b'%'
        && b[i + 1].eq_ignore_ascii_case(&b'4')
        && b[i + 2].eq_ignore_ascii_case(&b'0')
    {
        Some(3)
    } else {
        None
    }
}

/// `(token_end, token_has_marker)` for the whitespace-delimited token that
/// contains `from`.
///
/// `token_end` is the next Unicode whitespace, or `text.len()`.  The marker
/// bit is `@` or `%40` anywhere in `[from, token_end)`.  Each byte is visited
/// once; the caller caches the pair for every later scheme in the token.
fn token_marker(text: &str, from: usize) -> (usize, bool) {
    let mut i = from;
    let mut has_marker = false;
    let mut scanned = 0usize;
    let found = loop {
        if i >= text.len() {
            break (text.len(), has_marker);
        }
        let Some(c) = text[i..].chars().next() else {
            break (text.len(), has_marker);
        };
        if c.is_whitespace() {
            break (i, has_marker);
        }
        if let Some(len) = at_marker_len(text, i) {
            has_marker = true;
            i += len;
            scanned += len;
        } else {
            let len = c.len_utf8();
            i += len;
            scanned += len;
        }
    };
    record_token_scan(scanned);
    found
}

#[cfg(test)]
thread_local! {
    static TOKEN_SCAN_BYTES: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
}

fn record_token_scan(nbytes: usize) {
    #[cfg(test)]
    TOKEN_SCAN_BYTES.with(|c| c.set(c.get().saturating_add(nbytes as u64)));
    #[cfg(not(test))]
    let _ = nbytes;
}

/// End of the span that starts at a scheme, exclusive, when the cached token
/// has no `@` or `%40`.
///
/// A later `scheme://` starts a new span only after the authority has ended,
/// at the first `/`, `?`, `#`, or whitespace after `://`.  `limit` is the
/// cached token end, so this walk does not rescan the rest of the token.
/// When the token does contain a marker, the caller extends the span to
/// `limit` instead, and [`redact_url_for_log`] returns `scheme://***`.
fn url_span_end(text: &str, scheme_at: usize, limit: usize) -> usize {
    let Some(rel) = text[scheme_at..].find(':') else {
        return limit.min(text.len());
    };
    let colon = scheme_at + rel;
    let Some(sep) = separator_len(text, colon) else {
        return limit.min(text.len());
    };
    let mut i = colon + sep;
    let mut in_authority = true;
    while i < limit && i < text.len() {
        let Some(c) = text[i..].chars().next() else {
            return limit.min(text.len());
        };
        if c.is_whitespace() {
            return i;
        }
        if in_authority {
            if matches!(c, '/' | '?' | '#') {
                in_authority = false;
            }
        } else if c == ':' {
            if let Some(next) = scheme_start_before_colon(text, i).filter(|next| *next > scheme_at)
            {
                return next;
            }
        }
        i += c.len_utf8();
    }
    limit.min(text.len())
}

/// Peel one trailing closer when its opener is the char before the scheme.
fn peel_trailing_closer<'a>(text: &str, scheme_at: usize, span: &'a str) -> (&'a str, &'a str) {
    let Some(last) = span.chars().next_back() else {
        return (span, "");
    };
    let opener = match last {
        ')' => '(',
        '"' => '"',
        '\'' => '\'',
        '>' => '<',
        ']' => '[',
        '}' => '{',
        _ => return (span, ""),
    };
    if text[..scheme_at].ends_with(opener) {
        let cut = span.len() - last.len_utf8();
        (&span[..cut], &span[cut..])
    } else {
        (span, "")
    }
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

    fn assert_secrets_absent(out: &str, secrets: &[&str]) {
        for secret in secrets {
            assert!(
                !out.contains(secret),
                "redacted text still contains a secret substring"
            );
        }
    }

    #[test]
    fn redact_url_for_log_at_sign_is_scheme_star_only() {
        let cases = [
            (
                "postgres://u:p,ss@db/x",
                "postgres://***",
                &["p,ss", "ss@", "u:"][..],
            ),
            (
                "https://mcp.example/session/@s3cret/mcp",
                "https://***",
                &["s3cret", "mcp.example"],
            ),
            (
                "https://mcp.example:8443/session/@s3cret/mcp",
                "https://***",
                &["s3cret", "8443", "mcp.example"],
            ),
            (
                "http://[::1]:8443/a/@s/b",
                "http://***",
                &["::1", "8443", "/a/", "@s"],
            ),
            (
                "http://admin:1234/xyz@noetl.example/api",
                "http://***",
                &["1234", "xyz", "admin", "noetl.example"],
            ),
            ("nats://:secret@host", "nats://***", &["secret", "host"]),
            (
                "http://alice:s%33cret@noetl.example:8082/api",
                "http://***",
                &["s%33cret", "alice", "noetl.example"],
            ),
            (
                "http://admin:1234%2Fxyz@noetl.example/api",
                "http://***",
                &["1234", "%2F", "xyz"],
            ),
            (
                "nats://user%3Asecret%40host",
                "nats://***",
                &["secret", "%40", "%3A", "user"],
            ),
            (
                "postgres://u%3Ap%40h/db",
                "postgres://***",
                &["%3A", "%40", "u%3A", "p%40"],
            ),
            (
                "postgres://admin:Pa55word:\\x@db/app",
                "postgres://***",
                &["admin", "Pa55word", "pa55word", "adminpa55word"],
            ),
        ];
        for (raw, expect, secrets) in cases {
            let out = redact_url_for_log(raw);
            assert_eq!(out, expect);
            assert_secrets_absent(&out, secrets);
        }
    }

    #[test]
    fn redact_url_for_log_without_at_is_origin_only() {
        assert_eq!(
            redact_url_for_log("http://[::1]:8082/x?token=t"),
            "http://[::1]:8082/***"
        );
        assert_secrets_absent(
            &redact_url_for_log("http://[::1]:8082/x?token=t"),
            &["token=t", "token"],
        );
        assert_eq!(
            redact_url_for_log("http://noetl.example:8082/api/v1"),
            "http://noetl.example:8082/***"
        );
        assert_eq!(
            redact_url_for_log("nats://nats.example:4222"),
            "nats://nats.example:4222"
        );
        assert_eq!(
            redact_url_for_log("HTTP://Noetl.Example:8082"),
            "http://noetl.example:8082"
        );
        assert_eq!(
            redact_url_for_log("https://noetl.example:443/api"),
            "https://noetl.example/***"
        );
        assert_eq!(
            redact_url_for_log("http://[2001:db8::1]:8082/health"),
            "http://[2001:db8::1]:8082/***"
        );
        let query = redact_url_for_log("http://noetl.example:8082/?access_token=s3cret#frag");
        assert_eq!(query, "http://noetl.example:8082/***");
        assert_secrets_absent(&query, &["s3cret", "access_token", "frag"]);
        // `%4A` is `J`, not `@`, so the origin stays.
        assert_eq!(
            redact_url_for_log("http://noetl.example:8082/a%4Ab"),
            "http://noetl.example:8082/***"
        );
    }

    #[test]
    fn redact_url_for_log_garbage_is_not_the_raw_string() {
        let samples = [
            "",
            "   ",
            "not a url",
            "://missing-scheme",
            "http://",
            "http://[::1",
            "user:s3cret@host",
            "/api?token=s3cret",
            "http:/x",
            "http:\\x",
        ];
        for raw in samples {
            let out = redact_url_for_log(raw);
            assert_eq!(out, UNPARSEABLE_URL);
            assert_secrets_absent(&out, &["s3cret", "token=t", "missing-scheme"]);
        }
    }

    #[test]
    fn scrub_urls_in_text_covers_the_review_cases() {
        let ipv6 = scrub_urls_in_text("dial http://[::1]:8082/x?token=t now");
        assert_eq!(ipv6, "dial http://[::1]:8082/*** now");
        assert_secrets_absent(&ipv6, &["token=t"]);

        let comma = scrub_urls_in_text("postgres://u:p,ss@db/x");
        assert_eq!(comma, "postgres://***");
        assert_secrets_absent(&comma, &["p,ss", "ss@", "u:"]);

        // `@` before whitespace keeps the second URL inside the first span.
        let glued = scrub_urls_in_text("http://a/x,http://u:secret@b/y");
        assert_eq!(glued, "http://***");
        assert_secrets_absent(&glued, &["secret", "u:"]);

        let paren = scrub_urls_in_text("err (http://u:12)x@h/) next");
        assert_eq!(paren, "err (http://***) next");
        assert_secrets_absent(&paren, &["12", "x@h"]);

        let quoted = scrub_urls_in_text("err 'http://u:12)x@h/' next");
        assert_eq!(quoted, "err 'http://***' next");
        assert_secrets_absent(&quoted, &["12", "x@h"]);

        let nbsp = scrub_urls_in_text("left\u{00A0}http://u:secret@b/y\u{00A0}right");
        assert_eq!(nbsp, "left\u{00A0}http://***\u{00A0}right");
        assert_secrets_absent(&nbsp, &["secret", "u:"]);

        let nats = scrub_urls_in_text("nats://h1,nats://u:p@h2");
        assert_secrets_absent(&nats, &["u:p", "p@", ":p"]);
        assert!(nats.contains("nats://***"), "{nats}");

        let prose = "no url here, just words.";
        assert_eq!(scrub_urls_in_text(prose), prose);

        let utf8 = scrub_urls_in_text("pré http://u:s3cret@h.example/z après");
        assert_eq!(utf8, "pré http://*** après");
        assert_secrets_absent(&utf8, &["s3cret", "h.example"]);
        let beside = scrub_urls_in_text("éhttp://u:s3cret@h/z");
        assert_eq!(beside, "éhttp://***");
        assert_secrets_absent(&beside, &["s3cret"]);

        let dash = scrub_urls_in_text("-http://u:secret@h");
        assert_eq!(dash, "-http://***");
        assert_secrets_absent(&dash, &["secret", "u:"]);
        let digit = scrub_urls_in_text("1http://u:secret@h");
        assert_eq!(digit, "1http://***");
        assert_secrets_absent(&digit, &["secret", "u:"]);
        let plus = scrub_urls_in_text("+http://u:secret@h");
        assert_eq!(plus, "+http://***");
        assert_secrets_absent(&plus, &["secret", "u:"]);
        let dot = scrub_urls_in_text(".http://u:secret@h");
        assert_eq!(dot, ".http://***");
        assert_secrets_absent(&dot, &["secret", "u:"]);

        let backslash_pw = scrub_urls_in_text("postgres://admin:Pa55word:\\x@db/app");
        assert_eq!(backslash_pw, "postgres://***");
        assert_secrets_absent(
            &backslash_pw,
            &["admin", "Pa55word", "pa55word", "adminpa55word"],
        );

        let percent_j = scrub_urls_in_text("see http://noetl.example:8082/a%4Ab");
        assert_eq!(percent_j, "see http://noetl.example:8082/***");

        let mail = "ping alice@example.com today";
        assert_eq!(scrub_urls_in_text(mail), mail);

        // A `scheme://` inside the authority stays in the span. Splitting it
        // used to log `postgres://adminabc://***`.
        for raw in [
            "postgres://admin:abc://d@h",
            "postgres://admin:x://y:z@db/app",
            "https://u:p://q@host:5432/x?y=1",
        ] {
            let out = scrub_urls_in_text(raw);
            let scheme = raw.split_once("://").unwrap().0;
            assert_eq!(out, format!("{scheme}://***"), "{raw}");
            assert_secrets_absent(&out, &["admin", "abc", "d"]);
        }

        let pair = scrub_urls_in_text("http://a.example/x https://b.example/y");
        assert_eq!(pair, "http://a.example/*** https://b.example/***");

        // `@` after `/` or `?`, or a later `://`, still redacts the whole token.
        let secrets = ["admin", "12", "pw", "u", "x", "99", "d"];
        for raw in [
            "postgres://admin:12/pw://y@h",
            "http://u://x://y@h",
            "http://u:99?x://d@h",
        ] {
            let out = scrub_urls_in_text(raw);
            let scheme = raw.split_once("://").unwrap().0;
            assert_eq!(out, format!("{scheme}://***"), "{raw}");
            assert_secrets_absent(&out, &secrets);
        }
        let pkg = scrub_urls_in_text("https://host/pkg@1.2");
        assert_eq!(pkg, "https://***");

        let split = scrub_urls_in_text("http://a/x http://u:p@b");
        assert_eq!(split, "http://a/*** http://***");
        assert_secrets_absent(&split, &["u:p", "p@", ":p"]);

        let spaced = scrub_urls_in_text("http://u:se cret@h");
        assert_eq!(spaced, format!("{UNPARSEABLE_URL} cret@h"));
        let nbsp_pw = scrub_urls_in_text("http://u:se\u{00A0}cret@h");
        assert_eq!(nbsp_pw, format!("{UNPARSEABLE_URL}\u{00A0}cret@h"));
        // `1234` parses as a port, so the split password is echoed.
        let numeric = "http://admin:1234 5678@h";
        assert_eq!(scrub_urls_in_text(numeric), numeric);
    }

    #[test]
    fn scrub_urls_in_text_leaves_non_urls_unchanged() {
        let samples = [
            "key:value@host",
            "12:30@host",
            "email:alice@example.com",
            "ghcr.io/noetl/worker:1.2@sha256:abc",
            "C:\\Users\\alice",
            "path:/tmp/report",
            "/usr/bin:/bin",
            "Type::Assoc@rev",
            "{\"email\":\"alice@example.com\"}",
            "D:/data",
        ];
        for sample in samples {
            assert_eq!(scrub_urls_in_text(sample), sample, "{sample}");
        }
    }

    #[test]
    fn scrub_urls_in_text_scans_a_large_blob_linearly() {
        // A per-scheme rescan to the next whitespace is quadratic.  Both inputs
        // are about 200 KB of `scheme://` with no `@` and no whitespace, so the
        // token scan must visit each byte once.
        let comma = "http://h/x,".repeat(20_000);
        let glued = "http://h/x".repeat(22_222);
        assert!(comma.len() >= 199_000 && glued.len() >= 199_000);

        TOKEN_SCAN_BYTES.with(|c| c.set(0));
        let started = std::time::Instant::now();
        let comma_out = scrub_urls_in_text(&comma);
        let comma_elapsed = started.elapsed();
        let comma_steps = TOKEN_SCAN_BYTES.with(|c| c.get());
        assert_eq!(comma_out, "http://h/***".repeat(20_000));
        assert!(
            comma_steps <= comma.len() as u64,
            "comma list visited {comma_steps} bytes of {}",
            comma.len()
        );
        assert!(
            comma_elapsed < std::time::Duration::from_millis(500),
            "comma list took {comma_elapsed:?}"
        );

        // `x` is a scheme character, so the next scheme is `xhttp`, not `http`.
        TOKEN_SCAN_BYTES.with(|c| c.set(0));
        let started = std::time::Instant::now();
        let glued_out = scrub_urls_in_text(&glued);
        let glued_elapsed = started.elapsed();
        let glued_steps = TOKEN_SCAN_BYTES.with(|c| c.get());
        assert!(
            glued_out.starts_with("http://hxhttp://h"),
            "{glued_out:.40}"
        );
        assert_eq!(glued_out.matches("http://h").count(), 22_222);
        assert!(
            glued_steps <= glued.len() as u64,
            "glued list visited {glued_steps} bytes of {}",
            glued.len()
        );
        assert!(
            glued_elapsed < std::time::Duration::from_millis(500),
            "glued list took {glued_elapsed:?}"
        );
    }

    #[test]
    fn redact_mcp_endpoint_uses_the_fail_closed_core() {
        let slash = redact_mcp_endpoint_for_log("https://admin:1234/xyz@mcp.example/mcp");
        assert_eq!(slash, "https://***");
        assert_secrets_absent(&slash, &["1234", "xyz", "admin", "mcp.example"]);

        let path = redact_mcp_endpoint_for_log("https://mcp.example/session/@s3cret/mcp");
        assert_eq!(path, "https://***");
        assert_secrets_absent(&path, &["s3cret", "mcp.example"]);

        let port = redact_mcp_endpoint_for_log("https://mcp.example:8443/session/@s3cret/mcp");
        assert_eq!(port, "https://***");
        assert_secrets_absent(&port, &["s3cret", "8443", "mcp.example"]);

        let ipv6 = redact_mcp_endpoint_for_log("http://[::1]:8443/a/@s/b");
        assert_eq!(ipv6, "http://***");
        assert_secrets_absent(&ipv6, &["::1", "8443", "@s"]);

        assert_eq!(
            redact_mcp_endpoint_for_log("https://h/mcp"),
            "https://h/***"
        );
        assert_eq!(
            redact_mcp_endpoint_for_log("http://noetl.example:8082"),
            "http://noetl.example:8082"
        );
        assert_eq!(
            redact_mcp_endpoint_for_log("http://[2001:db8::1]:9090/mcp"),
            "http://[2001:db8::1]:9090/***"
        );
        assert_eq!(redact_mcp_endpoint_for_log("not a url"), UNPARSEABLE_URL);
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

    #[test]
    fn scrub_secrets_in_text_redacts_probe_leaks_and_keeps_surrounding_text() {
        let jwt = "eyJhbGciOiJIUzI1NiJ9.eyJzdWIiOiIxMjM0NTY3In0.abcd1234efgh";
        let pem = "-----BEGIN RSA PRIVATE KEY-----\nMIIBogIBAAJB\n-----END RSA PRIVATE KEY-----";
        let text = format!(
            "login password=hunter2 then Bearer abcdef123456 and Authorization: Basic dXNlcjpwYXNzd29yZA== plus sk-ant-1234567890abcdef jwt {jwt} pem {pem} known SUPERSECRET"
        );
        assert_eq!(
            scrub_secrets_in_text(&text, &["SUPERSECRET"]).as_ref(),
            "login password=[REDACTED] then Bearer [REDACTED] and Authorization: Basic [REDACTED] plus [REDACTED] jwt [REDACTED] pem [REDACTED] known [REDACTED]"
        );
    }

    #[test]
    fn scrub_secrets_in_text_redacts_each_assignment_key() {
        for key in [
            "password",
            "passwd",
            "pwd",
            "token",
            "access_token",
            "api_key",
            "apikey",
            "secret",
            "client_secret",
            "client-secret",
            "api-key",
            "PASSWORD",
        ] {
            let text = format!("use {key}=hunter2 now");
            assert_eq!(
                scrub_secrets_in_text(&text, &[]).as_ref(),
                format!("use {key}=[REDACTED] now")
            );
        }
        let spaced = scrub_secrets_in_text("password = hunter2 now", &[]);
        assert_eq!(spaced, "password = [REDACTED] now");
        let quoted = scrub_secrets_in_text("password=\"hunter2\" ok", &[]);
        assert_eq!(quoted, "password=\"[REDACTED]\" ok");
        let cut = scrub_secrets_in_text("password=hunter2&x=1;pwd=abcdef,tail", &[]);
        assert_eq!(cut, "password=[REDACTED]&x=1;pwd=[REDACTED],tail");
    }

    #[test]
    fn scrub_secrets_in_text_redacts_bearer_basic_and_authorization() {
        let bearer = scrub_secrets_in_text("mid Bearer abcdef123456 end", &[]);
        assert_eq!(bearer, "mid Bearer [REDACTED] end");
        let basic = scrub_secrets_in_text("mid Basic dXNlcjpwYXNzd29yZA== end", &[]);
        assert_eq!(basic, "mid Basic [REDACTED] end");
        let lower = scrub_secrets_in_text("mid bearer abcdef123456 end", &[]);
        assert_eq!(lower, "mid bearer [REDACTED] end");
        let header = scrub_secrets_in_text(
            "prefix Authorization: Basic dXNlcjpwYXNzd29yZA== suffix",
            &[],
        );
        assert_eq!(header, "prefix Authorization: Basic [REDACTED] suffix");
        let raw = scrub_secrets_in_text("prefix authorization: rawtoken12345678 suffix", &[]);
        assert_eq!(raw, "prefix authorization: [REDACTED] suffix");
    }

    #[test]
    fn scrub_secrets_in_text_redacts_jwt_pem_and_vendor_prefixes() {
        let jwt = "eyJhbGciOiJIUzI1NiJ9.eyJzdWIiOiIxMjM0NTY3In0.abcd1234efgh";
        let jwt_text = format!("header {jwt} trailer");
        let jwt_out = scrub_secrets_in_text(&jwt_text, &[]);
        assert_eq!(jwt_out, "header [REDACTED] trailer");

        let pem = "-----BEGIN OPENSSH PRIVATE KEY-----\nAAAAB3NzaC1yc2E\n-----END OPENSSH PRIVATE KEY-----";
        let pem_text = format!("key {pem} end");
        let pem_out = scrub_secrets_in_text(&pem_text, &[]);
        assert_eq!(pem_out, "key [REDACTED] end");
        assert_eq!(
            scrub_secrets_in_text("key -----BEGIN PRIVATE KEY-----\nMIIBogIBAAJB still", &[])
                .as_ref(),
            "key [REDACTED]"
        );

        for token in [
            "sk-ant-1234567890abcdef",
            "sk-1234567890abcdef",
            "ghp_16C7e42F292c6912E7710c838347Ae178B4a",
            "gho_16C7e42F292c6912E7710c838347Ae178B4a",
            "github_pat_11AAAAAAA0123456789abcdef",
            "xoxb-12345-67890-abcdefghijklmnop",
            "xoxp-12345-67890-abcdefghijklmnop",
            "AKIAIOSFODNN7EXAMPLE",
            "AIzaSyA1234567890abcdef",
            "ya29.a0AfH6SMB1234567890ab",
        ] {
            assert_eq!(
                scrub_secrets_in_text(&format!("before {token} after"), &[]).as_ref(),
                "before [REDACTED] after",
                "{token}"
            );
        }
        // Under the 12-character run, or glued to a word, the prefix is not a token.
        assert_eq!(
            scrub_secrets_in_text("code sk-short end", &[]).as_ref(),
            "code sk-short end"
        );
        let glued = "notsk-ant-1234567890abcdef";
        assert_eq!(scrub_secrets_in_text(glued, &[]).as_ref(), glued);
    }

    #[test]
    fn scrub_secrets_in_text_redacts_known_values_longest_first() {
        let text = "saw SHORTSECRET and SHORTSECRET-LONGER-VALUE end";
        let out = scrub_secrets_in_text(text, &["SHORTSECRET", "SHORTSECRET-LONGER-VALUE"]);
        assert_eq!(out, "saw [REDACTED] and [REDACTED] end");
        let repeated = scrub_secrets_in_text(
            "supersecretvalue then supersecretvalue",
            &["supersecretvalue"],
        );
        assert_eq!(repeated, "[REDACTED] then [REDACTED]");
        // A URL with userinfo is still rewritten, and the password is not echoed.
        let url = scrub_secrets_in_text("dial http://u:s3cret@h.example/z now", &[]);
        assert_eq!(url, "dial http://*** now");
    }

    #[test]
    fn scrub_secrets_in_text_leaves_harmless_words() {
        for sample in [
            "token count=5",
            "password reset failed",
            "the bearer of bad news",
            "secret handshake",
            "short",
            "",
        ] {
            assert_eq!(
                scrub_secrets_in_text(sample, &[]).as_ref(),
                sample,
                "{sample}"
            );
        }
        // Shorter than 8 bytes: not treated as a known secret.
        assert_eq!(
            scrub_secrets_in_text("hunter2", &["hunter2"]).as_ref(),
            "hunter2"
        );
    }

    #[test]
    fn scrub_secrets_in_text_is_linear_on_adversarial_input() {
        // Near-misses: a vendor run one character short, a two-segment JWT,
        // a Bearer token under 8 bytes, and the harmless phrases that must
        // not be rewritten. A backtracking engine is quadratic on this shape.
        let near = "sk-abc1234567 eyJaaaa.bbbb Bearer abcdef1 token count=5 password reset failed tokenizer=\"aaaa\" tokenizer=[REDACTED] ";
        let mut blob = String::with_capacity(220_000);
        let mut repeats = 0;
        while blob.len() < 200_000 {
            blob.push_str(near);
            repeats += 1;
        }
        let tail = "TAIL password=hunter2 Bearer abcdef123456 sk-ant-1234567890abcdef";
        blob.push_str(tail);
        assert!(blob.len() >= 200_000);

        let started = std::time::Instant::now();
        let out = scrub_secrets_in_text(&blob, &[]);
        let elapsed = started.elapsed();
        assert!(
            elapsed < std::time::Duration::from_millis(500),
            "adversarial scrub took {elapsed:?} for {} bytes",
            blob.len()
        );
        let expect = format!(
            "{}TAIL password=[REDACTED] Bearer [REDACTED] [REDACTED]",
            near.repeat(repeats)
        );
        assert_eq!(out.as_ref(), expect);
    }

    #[test]
    fn error_for_log_redacts_embedded_secrets() {
        let err = std::io::Error::other("connect failed password=hunter2 Bearer abcdef123456");
        assert_eq!(
            error_for_log(&err),
            "connect failed password=[REDACTED] Bearer [REDACTED]"
        );
    }

    #[test]
    fn error_chain_for_log_with_redacts_known_values() {
        let err = std::io::Error::other("rejected supersecretvalue password=hunter2");
        assert_eq!(
            error_chain_for_log_with(&err, &["supersecretvalue"]),
            "rejected [REDACTED] password=[REDACTED]"
        );
        // Patterns only on the no-known path still catch the assignment.
        assert_eq!(
            error_chain_for_log(&err),
            "rejected supersecretvalue password=[REDACTED]"
        );
    }

    #[test]
    fn scrub_secrets_in_text_redacts_quoted_colon_and_json_assignments() {
        let cases = [
            ("password='hunter2'", "password='[REDACTED]'"),
            ("password='my secret pass'", "password='[REDACTED]'"),
            ("password=\"abc def\"", "password=\"[REDACTED]\""),
            (
                "{\"password\": \"hunter2\"}",
                "{\"password\": \"[REDACTED]\"}",
            ),
            (
                "{'client_secret': 'abc123def456'}",
                "{'client_secret': '[REDACTED]'}",
            ),
            (
                "Config { password: \"hunter2\" }",
                "Config { password: \"[REDACTED]\" }",
            ),
            ("password: hunter2", "password: [REDACTED]"),
            (
                "AWS_SECRET_ACCESS_KEY=wJalrXUtnFEMI",
                "AWS_SECRET_ACCESS_KEY=[REDACTED]",
            ),
            ("secret_key=abcdef123456", "secret_key=[REDACTED]"),
            ("private_key=abcdef123456", "private_key=[REDACTED]"),
            ("x-api-key: abcdef123456", "x-api-key: [REDACTED]"),
        ];
        for (raw, expect) in cases {
            assert_eq!(scrub_secrets_in_text(raw, &[]).as_ref(), expect, "{raw}");
        }
        let lines = scrub_secrets_in_text("password='hunter2'\nsecret: \"other secret\"", &[]);
        assert_eq!(lines, "password='[REDACTED]'\nsecret: \"[REDACTED]\"");
    }

    #[test]
    fn scrub_secrets_in_text_skips_inert_assignment_values_and_plain_words() {
        for sample in [
            "password=true",
            "password=\"\"",
            "secret_name=hunter2",
            "token_type=access",
            "password_file=/tmp/secret",
            "pwd=/tmp/hunter2",
            "oldpwd=/home/hunter2",
            "unexpected token: }",
            "tokenizer=abcdef123456",
            "secretary=abcdef123456",
            "passwords_reset=abcdef123456",
            "token_limit=4096",
            "secret_version=3",
            "bypass=hunter2",
            "compass=hunter2",
            "surpass=hunter2",
            "trespass=hunter2",
            "repass=hunter2",
            "PASS: hunter2",
            "--- PASS: hunter2",
            "TOKENIZER=hunter2",
            "secretName=hunter2",
            "tokenType=access",
            "secretRef=hunter2",
            "basic authentication failed badly",
            "authorization: required",
            "authorization failed",
            "the bearer of bad news",
        ] {
            assert_eq!(
                scrub_secrets_in_text(sample, &[]).as_ref(),
                sample,
                "{sample}"
            );
        }
        assert_eq!(
            scrub_secrets_in_text("pwd=hunter2", &[]).as_ref(),
            "pwd=[REDACTED]"
        );
        assert_eq!(
            scrub_secrets_in_text("Bearer abcdef123456\"}", &[]).as_ref(),
            "Bearer [REDACTED]\"}"
        );
    }

    #[test]
    fn scrub_secrets_in_text_redacts_authorization_cookie_and_digest() {
        assert_eq!(
            scrub_secrets_in_text("Authorization: Token abcdef123456 next", &[]).as_ref(),
            "Authorization: Token [REDACTED] next"
        );
        assert_eq!(
            scrub_secrets_in_text(
                "Authorization: Digest username=\"bob\", response=\"abcdef123456\"",
                &[],
            )
            .as_ref(),
            "Authorization: [REDACTED]"
        );
        assert_eq!(
            scrub_secrets_in_text("{\"authorization\": \"Token abcdef123456\"}", &[]).as_ref(),
            "{\"authorization\": \"[REDACTED]\"}"
        );
        assert_eq!(
            scrub_secrets_in_text("cookie: session=abcdef123456", &[]).as_ref(),
            "cookie: [REDACTED]"
        );
        assert_eq!(
            scrub_secrets_in_text("set-cookie: sid=abcdef123456; Path=/", &[]).as_ref(),
            "set-cookie: [REDACTED]; Path=/"
        );
    }

    #[test]
    fn scrub_secrets_in_text_vendor_boundary_covers_wrappers() {
        let token = "sk-ant-1234567890abcdef";
        for wrapped in [
            format!("({token})"),
            format!("[{token}]"),
            format!("{{{token}}}"),
            format!("<{token}>"),
            format!("`{token}`"),
            format!(";{token};"),
            format!("/{token}"),
        ] {
            assert_eq!(
                scrub_secrets_in_text(&wrapped, &[]).as_ref(),
                wrapped.replace(token, "[REDACTED]"),
                "{wrapped}"
            );
        }
        let ghp = "ghp_16C7e42F292c6912E7710c838347Ae178B4a";
        assert_eq!(
            scrub_secrets_in_text(&format!("[/{ghp}]"), &[]).as_ref(),
            "[/[REDACTED]]"
        );
        let glued = "notsk-ant-1234567890abcdef";
        assert_eq!(scrub_secrets_in_text(glued, &[]).as_ref(), glued);
        assert!(looks_like_secret_value(&format!("({token})")));
        assert!(!looks_like_secret_value(glued));
    }

    #[test]
    fn scrub_secrets_in_text_redacts_pgp_and_added_vendor_prefixes() {
        let pgp = "-----BEGIN PGP PRIVATE KEY BLOCK-----\nversion: 1\n-----END PGP PRIVATE KEY BLOCK-----";
        let text = format!("armored {pgp} done");
        let out = scrub_secrets_in_text(&text, &[]);
        assert_eq!(out, "armored [REDACTED] done");
        for token in [
            "sk_live_1234567890abcdef",
            "rk_live_1234567890abcdef",
            "glpat-1234567890abcdef",
            "xapp-1234567890abcdef",
            "hf_abcdefghijklmnopqrstuvwxyz1234",
            "npm_abcdefghijklmnopqrstuvwxyz0123456789",
            "ASIAIOSFODNN7EXAMPLE",
        ] {
            let raw = format!("see {token} here");
            let out = scrub_secrets_in_text(&raw, &[]);
            assert_eq!(out, "see [REDACTED] here", "{token}");
        }
    }

    #[test]
    fn scrub_secrets_in_text_scrubs_urls_before_known_values() {
        assert_eq!(
            scrub_secrets_in_text(
                "see https://files.example/a?sig=sekret99 now",
                &["https://files.example/a"],
            )
            .as_ref(),
            "see https://files.example/*** now"
        );
    }

    #[test]
    fn scrub_text_in_place_redacts_every_string() {
        let mut value = serde_json::json!({
            "summary": "failed password=hunter2",
            "detail": "supersecretvalue",
            "nested": ["keep", "password: hunter2"],
            "count": 2
        });
        scrub_text_in_place(&mut value, &["supersecretvalue"]);
        assert_eq!(value["summary"], "failed password=[REDACTED]");
        assert_eq!(value["detail"], "[REDACTED]");
        assert_eq!(value["nested"][0], "keep");
        assert_eq!(value["nested"][1], "password: [REDACTED]");
        assert_eq!(value["count"], 2);
    }

    #[test]
    fn scrub_secrets_in_text_redacts_assignments_inside_quotes() {
        let cases = [
            (r#""password=hunter2secret""#, r#""password=[REDACTED]""#),
            (
                "stderr: 'password=hunter2secret'",
                "stderr: 'password=[REDACTED]'",
            ),
            (r#""token=abcdef123456""#, r#""token=[REDACTED]""#),
            (
                r#"failed: \"password=hunter2secret\""#,
                r#"failed: \"password=[REDACTED]\""#,
            ),
            (
                r#"{\"password\":\"hunter2secret\"}"#,
                r#"{\"password\":\"[REDACTED]\"}"#,
            ),
            ("password=\"unterminated secret", "password=\"[REDACTED]"),
        ];
        for (raw, expect) in cases {
            assert_eq!(scrub_secrets_in_text(raw, &[]).as_ref(), expect, "{raw}");
        }
    }

    #[test]
    fn scrub_secrets_in_text_is_idempotent_and_keeps_one_marker() {
        let ghp = "ghp_16C7e42F292c6912E7710c838347Ae178B4a";
        let samples = [
            "api_key=sk-ant-1234567890abcdef".to_string(),
            "password=hunter2".to_string(),
            "Authorization: Basic dXNlcjpwYXNzd29yZA==".to_string(),
            "password=[REDACTED]".to_string(),
            "keys: sk-ant-1234567890abcdef ghp_16C7e42F292c6912E7710c838347Ae178B4a".to_string(),
            "sk-ant-1234567890abcdef\nghp_16C7e42F292c6912E7710c838347Ae178B4a".to_string(),
            "AKIAIOSFODNN7EXAMPLE,ASIAIOSFODNN7EXAMPLE".to_string(),
            "secret_name: password=hunter2".to_string(),
            "token: password=hunter2".to_string(),
            "token_uri=/oauth?client_secret=abc12345".to_string(),
            "tokenizer: password=[REDACTED]".to_string(),
            "token: [password=hunter2]".to_string(),
            "secret_name: password=\"hunter2secret\"".to_string(),
            "token: password=\"hunter2\"".to_string(),
            "secret_name: password=\\\"hunter2secret\\\"".to_string(),
            "token_uri=/oauth?client_secret=\"abc12345\"".to_string(),
            "credentials: password=\"hunter2\"".to_string(),
            format!("credentials=user:{ghp}"),
            "password=\"C:\\dir\\\" user=bob".to_string(),
            "password=\"C:\\dir\\\" password=\\\"hunter2secret\\\"".to_string(),
            "password=\"hunter2\\\"tail".to_string(),
            "token_type: Bearer password=\\\"hunter2secret\\\"".to_string(),
            "auth: Basic password=hunter2secret".to_string(),
        ];
        for sample in samples {
            let once = scrub_secrets_in_text(&sample, &[]).into_owned();
            let twice = scrub_secrets_in_text(&once, &[]).into_owned();
            let thrice = scrub_secrets_in_text(&twice, &[]);
            assert_eq!(twice, once, "{sample}");
            assert_eq!(thrice.as_ref(), once, "{sample}");
        }
        assert_eq!(
            scrub_secrets_in_text("api_key=sk-ant-1234567890abcdef", &[]).as_ref(),
            "api_key=[REDACTED]"
        );
        assert_eq!(
            scrub_secrets_in_text("password=supersecretvalue", &["supersecretvalue"]).as_ref(),
            "password=[REDACTED]"
        );
    }

    #[test]
    fn scrub_secrets_in_text_redacts_glued_and_camel_case_keys() {
        let cases = [
            ("PGPASSWORD=hunter2", "PGPASSWORD=[REDACTED]"),
            ("DB_PASS=hunter2", "DB_PASS=[REDACTED]"),
            ("SecretAccessKey=hunter2", "SecretAccessKey=[REDACTED]"),
            ("SessionToken=hunter2", "SessionToken=[REDACTED]"),
            ("clientSecret=hunter2", "clientSecret=[REDACTED]"),
            ("accessToken=hunter2", "accessToken=[REDACTED]"),
        ];
        for (raw, expect) in cases {
            assert_eq!(scrub_secrets_in_text(raw, &[]).as_ref(), expect, "{raw}");
        }
        for sample in [
            "tokenizer=abcdef123456",
            "secretary=abcdef123456",
            "passwords_reset=abcdef123456",
            "bypass_cache=abcdef123456",
        ] {
            assert_eq!(scrub_secrets_in_text(sample, &[]).as_ref(), sample);
        }
    }

    #[test]
    fn scrub_secrets_in_text_redacts_known_authorization_schemes() {
        let cases = [
            (
                "Authorization: SSWS abcdef123456",
                "Authorization: SSWS [REDACTED]",
            ),
            (
                "Authorization: Bot abcdef123456",
                "Authorization: Bot [REDACTED]",
            ),
            (
                "Authorization: ApiKey abcdef123456",
                "Authorization: ApiKey [REDACTED]",
            ),
            (
                "Authorization: Negotiate abcdef123456",
                "Authorization: Negotiate [REDACTED]",
            ),
            (
                "Authorization: NTLM abcdef123456",
                "Authorization: NTLM [REDACTED]",
            ),
            (
                "Authorization: AWS abcdef123456",
                "Authorization: AWS [REDACTED]",
            ),
            (
                "Authorization: Basic dXNlcjpwYXNz",
                "Authorization: Basic [REDACTED]",
            ),
            ("authorization: required", "authorization: required"),
            ("authorization failed", "authorization failed"),
            ("password=required", "password=required"),
            ("password=\"not set\"", "password=\"not set\""),
        ];
        for (raw, expect) in cases {
            assert_eq!(scrub_secrets_in_text(raw, &[]).as_ref(), expect, "{raw}");
        }
    }

    #[test]
    fn scrub_secrets_in_text_vendor_bodies_do_not_eat_identifiers() {
        assert_eq!(
            scrub_secrets_in_text("Traceback hf_hub_download failed", &[]).as_ref(),
            "Traceback hf_hub_download failed"
        );
        assert_eq!(
            scrub_secrets_in_text("npm_lifecycle_event=build", &[]).as_ref(),
            "npm_lifecycle_event=build"
        );
        assert_eq!(
            scrub_secrets_in_text("region ASIA_PACIFIC_JAPAN", &[]).as_ref(),
            "region ASIA_PACIFIC_JAPAN"
        );
        assert!(!looks_like_secret_value("hf_hub_download"));
        assert!(!looks_like_secret_value("npm_lifecycle_event"));
        assert!(!looks_like_secret_value("ASIA_PACIFIC_JAPAN"));
        assert!(looks_like_secret_value("ASIAIOSFODNN7EXAMPLE"));
    }

    #[test]
    fn scrub_secrets_in_text_redacts_adjacent_vendor_tokens() {
        let sk = "sk-ant-1234567890abcdef";
        let ghp = "ghp_16C7e42F292c6912E7710c838347Ae178B4a";
        let akia = "AKIAIOSFODNN7EXAMPLE";
        let asia = "ASIAIOSFODNN7EXAMPLE";
        assert_eq!(
            scrub_secrets_in_text(&format!("keys: {sk} {ghp}"), &[]).as_ref(),
            "keys: [REDACTED] [REDACTED]"
        );
        assert_eq!(
            scrub_secrets_in_text(&format!("{sk}\n{ghp}"), &[]).as_ref(),
            "[REDACTED]\n[REDACTED]"
        );
        assert_eq!(
            scrub_secrets_in_text(&format!("{akia},{asia}"), &[]).as_ref(),
            "[REDACTED],[REDACTED]"
        );
    }

    #[test]
    fn scrub_secrets_in_text_redacts_numeric_passwords_and_nested_assignments() {
        let cases = [
            ("password=12345", "password=[REDACTED]"),
            ("password=12345678", "password=[REDACTED]"),
            ("PGPASSWORD=20240101", "PGPASSWORD=[REDACTED]"),
            (
                "{\"password\": \"123456\"}",
                "{\"password\": \"[REDACTED]\"}",
            ),
            ("api_key=12345678901234", "api_key=[REDACTED]"),
            ("DB_PASS=hunter2", "DB_PASS=[REDACTED]"),
            ("PGPASS=hunter2", "PGPASS=[REDACTED]"),
            ("pass=hunter2", "pass=[REDACTED]"),
            (
                "secret_name: password=hunter2",
                "secret_name: password=[REDACTED]",
            ),
            ("token: password=hunter2", "token: password=[REDACTED]"),
            (
                "tokenizer: \"x password=hunter2\"",
                "tokenizer: \"x password=[REDACTED]\"",
            ),
            ("password=\"a\\\"b\" end", "password=\"[REDACTED]\" end"),
            ("password=abc\\def", "password=[REDACTED]"),
            ("password=\"unterminated\\", "password=\"[REDACTED]"),
            ("x-auth-token: 12345678", "x-auth-token: [REDACTED]"),
        ];
        for (raw, expect) in cases {
            assert_eq!(scrub_secrets_in_text(raw, &[]).as_ref(), expect, "{raw}");
        }
    }

    #[test]
    fn scrub_secrets_in_text_redacts_nested_quoted_values_without_growing_markers() {
        let ghp = "ghp_16C7e42F292c6912E7710c838347Ae178B4a";
        let creds = format!("credentials=user:{ghp}");
        let cases = [
            (
                "secret_name: password=\"hunter2secret\" tail",
                "secret_name: password=\"[REDACTED]\" tail",
            ),
            (
                "secret_name: password='hunter2secret' tail",
                "secret_name: password='[REDACTED]' tail",
            ),
            (
                "secret_name: password=\\\"hunter2secret\\\" tail",
                "secret_name: password=\\\"[REDACTED]\\\" tail",
            ),
            (
                "token_uri=/oauth?client_secret=\"abc12345\"",
                "token_uri=/oauth?client_secret=\"[REDACTED]\"",
            ),
            (
                "token: password=\"hunter2\"",
                "token: password=\"[REDACTED]\"",
            ),
            (
                "credentials: password=\"hunter2\"",
                "credentials: [REDACTED]",
            ),
            (creds.as_str(), "credentials=[REDACTED]"),
            (
                "password=\"C:\\dir\\\" user=bob",
                "password=\"[REDACTED]\\\" user=bob",
            ),
        ];
        for (raw, expect) in cases {
            assert_eq!(scrub_secrets_in_text(raw, &[]).as_ref(), expect, "{raw}");
        }
        for n in 1..=9 {
            let mut raw = "password=\"hunter2secret\"".to_string();
            for _ in 0..n {
                raw = format!("secret_name: {raw}");
            }
            let out = scrub_secrets_in_text(&raw, &[]);
            assert!(
                !out.contains("hunter2secret"),
                "{n} secret_name wrappers leaked: {out}"
            );
        }
        for sample in [
            "secret_name: [REDACTED]] x",
            "secret_name: db-creds",
            "token_limit=4096",
            "tokenizer: enabled",
        ] {
            assert_eq!(scrub_secrets_in_text(sample, &[]).as_ref(), sample);
        }
    }

    #[test]
    fn scrub_secrets_in_text_redacts_the_password_after_an_odd_backslash() {
        let cases = [
            (
                "password=\"C:\\dir\\\" password=\\\"hunter2secret\\\"",
                "password=\"[REDACTED]\\\" password=\\\"[REDACTED]\\\"",
            ),
            (
                "password=\"C:\\dir\\\\\\\" password=\\\"hunter2secret\\\"",
                "password=\"[REDACTED]\\\" password=\\\"[REDACTED]\\\"",
            ),
            (
                "password=\"a\\\"password=\"hunter2secret\"",
                "password=\"[REDACTED]\\\"password=\"[REDACTED]\"",
            ),
            ("password=\"hunter2\\\"tail", "password=\"[REDACTED]"),
            ("password=\"hunter2\\\"tail more", "password=\"[REDACTED]"),
            (
                "token_type: Bearer password=\\\"hunter2secret\\\"",
                "token_type: Bearer password=\\\"[REDACTED]\\\"",
            ),
            (
                "auth: Basic password=hunter2secret",
                "auth: Basic password=[REDACTED]",
            ),
            (
                "auth: Basic secret=hunter2secret",
                "auth: Basic secret=[REDACTED]",
            ),
            (
                "token_type: Bearer token=hunter2secret",
                "token_type: Bearer token=[REDACTED]",
            ),
        ];
        for (raw, expect) in cases {
            let once = scrub_secrets_in_text(raw, &[]);
            assert_eq!(once.as_ref(), expect, "{raw}");
            assert_eq!(scrub_secrets_in_text(&once, &[]).as_ref(), expect, "{raw}");
        }
        for n in 1..=9 {
            let mut raw = "password=\"hunter2secret\"".to_string();
            for _ in 0..n {
                raw = format!("secret_name:{raw}");
            }
            let out = scrub_secrets_in_text(&raw, &[]);
            assert!(
                !out.contains("hunter2secret"),
                "{n} glued secret_name wrappers leaked: {out}"
            );
        }
        let unit = "password=\"a\\\"";
        let copies = 12_000;
        let blob = unit.repeat(copies);
        assert!(blob.len() >= 150_000);
        let started = std::time::Instant::now();
        let out = scrub_secrets_in_text(&blob, &[]);
        let elapsed = started.elapsed();
        // A loose ceiling, not a benchmark. Quadratic rescans of this chain
        // blow past it; a linear scan on a quiet or busy runner does not.
        assert!(
            elapsed < std::time::Duration::from_secs(5),
            "glued quote chain took {elapsed:?} for {} bytes",
            blob.len()
        );
        assert!(!out.contains("=\"a"));
        assert_eq!(out.matches(REDACTED).count(), copies);
        assert_eq!(scrub_secrets_in_text(&out, &[]).as_ref(), out.as_ref());
    }

    #[test]
    fn scrub_secrets_in_text_keeps_escaped_quotes_inside_the_value() {
        let cases = [
            (
                "password=\"a \\\" b \\\" hunter2secret\" end",
                "password=\"[REDACTED]\" end",
            ),
            (
                "secret=\"foo \\\"bar\\\" hunter2secret\"",
                "secret=\"[REDACTED]\"",
            ),
            (
                "api_key=\"x \\\"y\\\" hunter2secret\" tail",
                "api_key=\"[REDACTED]\" tail",
            ),
            (
                "{\"password\":\"a \\\"b\\\" hunter2secret\"}",
                "{\"password\":\"[REDACTED]\"}",
            ),
            ("password=\"Ab3\\\",xYz9Qw\"", "password=\"[REDACTED]\""),
            (
                "credentials=\"{\\\"name\\\": \\\"x\\\", \\\"conn\\\": \\\"AccountName=a;AccountKey=hunter2secret\\\"}\"",
                "credentials=\"[REDACTED]\"",
            ),
        ];
        for (raw, expect) in cases {
            let once = scrub_secrets_in_text(raw, &[]);
            assert_eq!(once.as_ref(), expect, "{raw}");
            assert!(!once.contains("hunter2secret"), "{raw}");
            assert_eq!(scrub_secrets_in_text(&once, &[]).as_ref(), expect, "{raw}");
        }
    }

    #[test]
    fn scrub_secrets_in_text_closes_at_the_last_even_quote() {
        let leaked = "xYz9Qw";
        let tails = [":", ".", "!", "?", ">", "|", "'"];
        for tail in tails {
            let raw = format!("password=\"Ab3\\\" {leaked}\"{tail} next");
            let expect = format!("password=\"[REDACTED]\"{tail} next");
            let once = scrub_secrets_in_text(&raw, &[]);
            assert_eq!(once.as_ref(), expect, "{raw}");
            assert!(!once.contains(leaked), "{raw}");
            assert_eq!(scrub_secrets_in_text(&once, &[]).as_ref(), expect, "{raw}");
        }
        let cases = [
            (
                "password=\"Ab3\\\" xYz9Qw\": connection refused",
                "password=\"[REDACTED]\": connection refused",
            ),
            (
                "password=\"Ab3\\\" xYz9Qw\"\r\nnext",
                "password=\"[REDACTED]\"\r\nnext",
            ),
            ("'password=\"Ab3\\\" xYz9Qw\"'", "'password=\"[REDACTED]\"'"),
            (
                "password=\"a \\\" b\"hunter2secret\" end",
                "password=\"[REDACTED]\" end",
            ),
        ];
        for (raw, expect) in cases {
            let once = scrub_secrets_in_text(raw, &[]);
            assert_eq!(once.as_ref(), expect, "{raw}");
            assert_eq!(scrub_secrets_in_text(&once, &[]).as_ref(), expect, "{raw}");
        }
    }

    #[test]
    fn scrub_secrets_in_text_does_not_stop_inside_a_quoted_assignment() {
        let cases = [
            (
                "credentials=\"{\\\"id\\\": \\\"svc\\\", \\\"key\\\": \\\"AbCdSecretValue\\\", \\\"dsn\\\": \\\"host=db password=pw\\\"}\"",
                "credentials=\"[REDACTED]\"",
            ),
            (
                "password=\"a \\\" b, token: hunter2secret\" end",
                "password=\"[REDACTED]\" end",
            ),
            (
                "password=\"a \\\" token: hunter2secret\" end",
                "password=\"[REDACTED]\" end",
            ),
            (
                "password=\"C:\\dir\\\" retrying \"connection refused\"",
                "password=\"[REDACTED]\\\" retrying \"connection refused\"",
            ),
        ];
        for (raw, expect) in cases {
            let once = scrub_secrets_in_text(raw, &[]);
            assert_eq!(once.as_ref(), expect, "{raw}");
            assert!(!once.contains("AbCdSecretValue"), "{raw}");
            assert!(!once.contains("hunter2secret"), "{raw}");
            assert!(!once.contains("password=pw"), "{raw}");
            assert_eq!(scrub_secrets_in_text(&once, &[]).as_ref(), expect, "{raw}");
        }
        let mut spaced = String::from("password=\"a\\\" ");
        spaced.extend(std::iter::repeat_n(' ', 400_000));
        spaced.push_str("x\"");
        let started = std::time::Instant::now();
        let out = scrub_secrets_in_text(&spaced, &[]);
        let elapsed = started.elapsed();
        assert!(
            elapsed < std::time::Duration::from_secs(5),
            "whitespace run took {elapsed:?}"
        );
        assert_eq!(out.as_ref(), "password=\"[REDACTED]\"");
        assert_eq!(scrub_secrets_in_text(&out, &[]).as_ref(), out.as_ref());
    }

    #[test]
    fn scrub_secrets_in_text_keeps_inert_assignments_inside_the_quote() {
        let inners = [
            "password=true",
            "password=false",
            "secret=null",
            "password=1234",
            "pwd=x",
            "token=[REDACTED]",
        ];
        for inner in inners {
            let raw = format!("password=\"a \\\" {inner} hunter2secret\" end");
            let once = scrub_secrets_in_text(&raw, &[]);
            assert_eq!(once.as_ref(), "password=\"[REDACTED]\" end", "{raw}");
            assert!(!once.contains("hunter2secret"), "{raw}");
            assert_eq!(
                scrub_secrets_in_text(&once, &[]).as_ref(),
                "password=\"[REDACTED]\" end",
                "{raw}"
            );
        }
    }

    #[test]
    fn scrub_secrets_in_text_keeps_escaped_inner_assignments_inside_the_quote() {
        // Debug form (`\"` inside a quoted value) and JSON form (the same
        // value inside a JSON string). The last pair is Debug of a string
        // that already contains `\"`, so each quote is written `\\\"`.
        let cases = [
            (
                "password=\"a \\\" b=\\\"hunter2secret\" end",
                "password=\"[REDACTED]\" end",
            ),
            (
                "password=\"a \\\" password=\\\"hunter2secret\\\"\" end",
                "password=\"[REDACTED]\" end",
            ),
            (
                "password=\"a \\\" password=\\\"hunter2secret\\\" tailsecret\" end",
                "password=\"[REDACTED]\" end",
            ),
            (
                "password=\"a \\\" b=\\\"hunter2secret\\\" tailsecret\" end",
                "password=\"[REDACTED]\" end",
            ),
            (
                "{\"password\":\"a \\\" b=\\\"hunter2secret\"}",
                "{\"password\":\"[REDACTED]\"}",
            ),
            (
                "{\"password\":\"a \\\" password=\\\"hunter2secret\\\"\"}",
                "{\"password\":\"[REDACTED]\"}",
            ),
            (
                "password=\"a \\\\\\\" b=\\\\\\\"hunter2secret\"",
                "password=\"[REDACTED]\"",
            ),
            (
                "password=\"a \\\\\\\" password=\\\\\\\"hunter2secret\\\\\\\"\"",
                "password=\"[REDACTED]\"",
            ),
        ];
        for (raw, expect) in cases {
            let once = scrub_secrets_in_text(raw, &[]);
            assert_eq!(once.as_ref(), expect, "{raw}");
            assert!(!once.contains("hunter2secret"), "{raw}");
            assert!(!once.contains("tailsecret"), "{raw}");
            assert_eq!(scrub_secrets_in_text(&once, &[]).as_ref(), expect, "{raw}");
        }
    }

    #[test]
    fn scrub_secrets_in_text_escaped_quote_corpus_is_idempotent_and_does_not_leak() {
        let secret = "hunter2secret";
        let corpus = [
            "password=\"a \\\" b=\\\"hunter2secret\" end",
            "password=\"a \\\" password=\\\"hunter2secret\\\"\" end",
            "password=\"a \\\" password=\\\"hunter2secret\\\" tailsecret\" end",
            "password=\"a \\\" b=\\\"hunter2secret\\\" tailsecret\" end",
            "{\"password\":\"a \\\" b=\\\"hunter2secret\"}",
            "{\"password\":\"a \\\" password=\\\"hunter2secret\\\"\"}",
            "password=\"a \\\\\\\" b=\\\\\\\"hunter2secret\"",
            "password=\"a \\\\\\\" password=\\\\\\\"hunter2secret\\\\\\\"\"",
            "password=\"a \\\" b \\\" hunter2secret\" end",
            "secret=\"foo \\\"bar\\\" hunter2secret\"",
            "api_key=\"x \\\"y\\\" hunter2secret\" tail",
            "{\"password\":\"a \\\"b\\\" hunter2secret\"}",
            "password=\"Ab3\\\",xYz9Qw\"",
            "credentials=\"{\\\"name\\\": \\\"x\\\", \\\"conn\\\": \\\"AccountName=a;AccountKey=hunter2secret\\\"}\"",
            "password=\"Ab3\\\" xYz9Qw\": connection refused",
            "password=\"Ab3\\\" xYz9Qw\"\r\nnext",
            "'password=\"Ab3\\\" xYz9Qw\"'",
            "password=\"a \\\" b\"hunter2secret\" end",
            "credentials=\"{\\\"id\\\": \\\"svc\\\", \\\"key\\\": \\\"AbCdSecretValue\\\", \\\"dsn\\\": \\\"host=db password=pw\\\"}\"",
            "password=\"a \\\" b, token: hunter2secret\" end",
            "password=\"a \\\" token: hunter2secret\" end",
            "password=\"C:\\dir\\\" retrying \"connection refused\"",
            "password=\"C:\\dir\\\" password=\\\"hunter2secret\\\"",
            "password=\"C:\\dir\\\\\\\" password=\\\"hunter2secret\\\"",
            "password=\"a\\\"password=\"hunter2secret\"",
            "password=\"hunter2\\\"tail",
            "password=\"C:\\dir\\\" user=bob",
            "password=\"a \\\" password=true hunter2secret\" end",
            "password=\"a \\\" password=false hunter2secret\" end",
            "password=\"a \\\" secret=null hunter2secret\" end",
            "password=\"a \\\" password=1234 hunter2secret\" end",
            "password=\"a \\\" pwd=x hunter2secret\" end",
            "password=\"a \\\" token=[REDACTED] hunter2secret\" end",
            "token_type: Bearer password=\\\"hunter2secret\\\"",
            "auth: Basic password=hunter2secret",
            "secret=\"\\\"pwd=a",
            "password=\"a \\\" b=\\\"hunter2secret\\\"\"tail\"",
            "password=\"a \\\" x=\\\"hunter2secret\\\"\"tail\"",
            "password=\"a \\\" name=\\\"hunter2secret\\\"\"tail\"",
            "token:password= hunter2secret",
            "password=x a\"password\"=y",
            "password=x 9\"password\"=y",
            "password=x a'password'=y",
            "token=abc {b'password': b'x'}",
            "password=x a\"password\"=y b\"secret\"=z",
            "password=x 1'secret'=y 2\"password\"=z",
        ];
        for raw in corpus {
            let once = scrub_secrets_in_text(raw, &[]).into_owned();
            let twice = scrub_secrets_in_text(&once, &[]);
            assert_eq!(twice.as_ref(), once, "{raw}");
            assert!(!once.contains(secret), "{raw} -> {once}");
            assert!(!once.contains("AbCdSecretValue"), "{raw} -> {once}");
            assert!(!once.contains("tailsecret"), "{raw} -> {once}");
            assert!(!once.contains("password=pw"), "{raw} -> {once}");
        }
    }

    #[test]
    fn scrub_secrets_in_text_redacts_a_bare_assignment_after_an_odd_quote() {
        let raw = "secret=\"\\\"pwd=a";
        let expect = "secret=\"\\\"pwd=[REDACTED]";
        let once = scrub_secrets_in_text(raw, &[]);
        assert_eq!(once.as_ref(), expect);
        assert_eq!(scrub_secrets_in_text(&once, &[]).as_ref(), expect);
    }

    #[test]
    fn scrub_secrets_in_text_redacts_a_glued_tail_after_a_quoted_closer() {
        for key in ["b", "x", "name"] {
            let raw = format!("password=\"a \\\" {key}=\\\"hunter2secret\\\"\"tail\"");
            let once = scrub_secrets_in_text(&raw, &[]);
            assert_eq!(once.as_ref(), "password=\"[REDACTED]\"", "{raw}");
            assert!(!once.contains("hunter2secret"), "{raw}");
            assert_eq!(scrub_secrets_in_text(&once, &[]).as_ref(), once.as_ref());
        }
    }

    #[test]
    fn scrub_secrets_in_text_redacts_the_value_after_a_swallowed_keyword() {
        let raw = "token:password= hunter2secret";
        let once = scrub_secrets_in_text(raw, &[]);
        assert_eq!(once.as_ref(), "token:password= [REDACTED]");
        assert!(!once.contains("hunter2secret"));
        assert_eq!(scrub_secrets_in_text(&once, &[]).as_ref(), once.as_ref());
    }

    #[test]
    fn scrub_secrets_in_text_redacts_a_backslash_before_a_multibyte_char() {
        let chars = ["é", "€", "😀"];
        for ch in chars {
            let cases = [
                (
                    format!("password=\\\"{ch}"),
                    "password=\\\"[REDACTED]".to_string(),
                ),
                (
                    format!("token: \\\"C:\\{ch}cole"),
                    "token: \\\"[REDACTED]".to_string(),
                ),
                (
                    format!("api_key=\\'{ch}"),
                    "api_key=\\'[REDACTED]".to_string(),
                ),
                (
                    format!("password=\"a \\\" b=\\\"{ch}"),
                    format!("password=\"[REDACTED]\\\" b=\\\"{ch}"),
                ),
            ];
            for (raw, expect) in cases {
                let once = scrub_secrets_in_text(&raw, &[]);
                assert_eq!(once.as_ref(), expect, "{raw}");
                assert!(once.contains(REDACTED), "{raw}");
                assert_eq!(scrub_secrets_in_text(&once, &[]).as_ref(), expect, "{raw}");
            }
        }
    }

    #[test]
    fn scrub_secrets_in_text_does_not_panic_on_edge_strings() {
        let mut samples = vec![
            "\\".to_string(),
            "password=\\".to_string(),
            "password=\"\\".to_string(),
            "password=\\\"".to_string(),
            "password=\\'".to_string(),
            "token:\\".to_string(),
            "\"\\".to_string(),
            "\\é".to_string(),
            "\\€".to_string(),
            "\\😀".to_string(),
            "secret=\"\\\"pwd=a".to_string(),
        ];
        let template = "password=\"a\\\"b=x\"";
        for ch in ["é", "€", "😀"] {
            let chars: Vec<char> = template.chars().collect();
            for i in 0..=chars.len() {
                let mut s = String::new();
                for (n, c) in chars.iter().enumerate() {
                    if n == i {
                        s.push_str(ch);
                    }
                    s.push(*c);
                }
                if i == chars.len() {
                    s.push_str(ch);
                }
                samples.push(s);
            }
        }
        let alphabet = [
            "a", "\\", "\"", "'", "=", ":", " ", "é", "€", "😀", "p", "\n", "pwd", "/",
        ];
        let mut state = 0x1234_5678_u64;
        for _ in 0..400 {
            state = state.wrapping_mul(6364136223846793005).wrapping_add(1);
            let len = (state % 32) as usize;
            let mut s = String::new();
            let mut step = state;
            for _ in 0..len {
                step = step.wrapping_mul(6364136223846793005).wrapping_add(1);
                s.push_str(alphabet[(step as usize) % alphabet.len()]);
            }
            samples.push(s);
        }
        for sample in samples {
            let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                let once = scrub_secrets_in_text(&sample, &[]);
                let _ = scrub_secrets_in_text(&once, &[]);
            }));
            assert!(result.is_ok(), "panic on {sample:?}");
        }
    }

    #[test]
    fn scrub_secrets_in_text_keeps_text_before_a_glued_quoted_key() {
        let cases = [
            (
                "password=x a\"password\"=y",
                "password=[REDACTED] a\"password\"=y",
            ),
            (
                "password=x 9\"password\"=y",
                "password=[REDACTED] 9\"password\"=y",
            ),
            (
                "password=x a'password'=y",
                "password=[REDACTED] a'password'=y",
            ),
            (
                "token=abc {b'password': b'x'}",
                "token=[REDACTED] {b'password': b'x'}",
            ),
            (
                "password=x a\"password\"=y b\"secret\"=z",
                "password=[REDACTED] a\"password\"=y b\"secret\"=z",
            ),
            (
                "password=x 1'secret'=y 2\"password\"=z",
                "password=[REDACTED] 1'secret'=y 2\"password\"=z",
            ),
        ];
        for (raw, expect) in cases {
            let once = scrub_secrets_in_text(raw, &[]);
            assert_eq!(once.as_ref(), expect, "{raw}");
            assert_eq!(scrub_secrets_in_text(&once, &[]).as_ref(), expect, "{raw}");
        }
    }

    #[test]
    fn scrub_secrets_in_text_redacts_past_the_skipped_key_depth_cap() {
        for prefix in ["token:", "PASS:"] {
            for spaced in [false, true] {
                for n in [8, 9, 10, 11, 12, 50] {
                    let mut raw = String::new();
                    for _ in 0..n {
                        raw.push_str(prefix);
                        if spaced {
                            raw.push(' ');
                        }
                    }
                    raw.push_str("password=hunter2secret");
                    let once = scrub_secrets_in_text(&raw, &[]);
                    assert!(
                        !once.contains("hunter2secret"),
                        "{n} {prefix:?} spaced={spaced} leaked: {once}"
                    );
                    let kept = if n < 10 { n } else { 10 };
                    let mut expect = String::new();
                    for _ in 0..kept {
                        expect.push_str(prefix);
                        if spaced {
                            expect.push(' ');
                        }
                    }
                    if n < 10 {
                        expect.push_str("password=[REDACTED]");
                    } else {
                        expect.push_str("[REDACTED]");
                    }
                    assert_eq!(once.as_ref(), expect, "{n} {prefix:?} spaced={spaced}");
                    assert_eq!(
                        scrub_secrets_in_text(&once, &[]).as_ref(),
                        expect,
                        "{n} {prefix:?} spaced={spaced}"
                    );
                }
            }
        }
        let mut long = "token: ".repeat(20_000);
        long.push_str("password=hunter2secret");
        let started = std::time::Instant::now();
        let out = scrub_secrets_in_text(&long, &[]);
        let elapsed = started.elapsed();
        assert!(
            elapsed < std::time::Duration::from_secs(5),
            "token chain took {elapsed:?} for {} bytes",
            long.len()
        );
        assert!(!out.contains("hunter2secret"));
        assert_eq!(out.as_ref(), format!("{}[REDACTED]", "token: ".repeat(10)));
        assert_eq!(scrub_secrets_in_text(&out, &[]).as_ref(), out.as_ref());
    }
}
