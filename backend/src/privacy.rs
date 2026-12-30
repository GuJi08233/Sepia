//! Local privacy protection for chat and auxiliary JSON requests. Spans in the
//! request text are detected with local rules BEFORE anything is sent
//! upstream; the policy warns, blocks, or replaces each span with a
//! placeholder. Only chat replies support restoration.
//!
//! Ordinary requests use shared `ChatRequest` text: system text, message text,
//! tool-call arguments and tool results. Persistent Responses instead inspect
//! the assembled native payload, including replayed items and tool schemas.
//! Opaque continuation data must never be rewritten.
//!
//! A placeholder is derived from the gateway master key, so one value keeps
//! one placeholder across turns and restarts. The plaintext↔placeholder map
//! lives in the request's memory only: it is never logged or persisted.
//!
//! The built-in rules, validators, boundary checks, allowlist matching and
//! placeholder derivation are a Rust port of the privacy module of AstrLink
//! (https://github.com/Calcium-Ion/AstrLink, Apache-2.0), modified for this
//! gateway; see `frontend/THIRD_PARTY_NOTICES.md`.
mod history;
pub(crate) use history::HistoryPrivacy;

use crate::protocol::{ChatRequest, ChatResponse, ContentBlock, StreamEvent};
use crate::responses::InstructionSource;
use hmac::{Hmac, Mac};
use ipnet::IpNet;
use regex::Regex;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::Sha256;
use std::collections::{BTreeMap, HashMap};
use std::sync::LazyLock;

const DERIVATION_INFO: &[u8] = b"sepia/privacy-placeholder/v1";
const PLACEHOLDER_HEX: usize = 16;
static PLACEHOLDER: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"<[a-z_]+_[0-9a-f]{16}>").expect("placeholder pattern"));
pub(crate) fn placeholder_ranges(text: &str) -> impl Iterator<Item = std::ops::Range<usize>> + '_ {
    PLACEHOLDER.find_iter(text).map(|m| m.range())
}

static LOWER_NAME: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"^[a-z_][a-z0-9_]*$").expect("name pattern"));
static CONSTANT_NAME: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"^[A-Z_][A-Z0-9_]*$").expect("name pattern"));
static CAMEL_NAME: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"^[a-z][a-z0-9]*(?:[A-Z][a-z0-9]+)+$").expect("name pattern"));
static PASCAL_NAME: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"^(?:[A-Z][a-z0-9]+)+$").expect("name pattern"));

/// What the policy does with a request that carries sensitive content.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Action {
    Warn,
    Block,
    Redact,
}

/// Every detection category. Chinese mobile numbers and resident identity
/// numbers extend the category set the rules were ported from.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Kind {
    Email,
    Phone,
    CnMobile,
    IdCard,
    Account,
    PaymentCard,
    IpAddress,
    Url,
    CommonSecret,
}

impl Kind {
    pub const ALL: [Kind; 9] = [
        Kind::Email,
        Kind::Phone,
        Kind::CnMobile,
        Kind::IdCard,
        Kind::Account,
        Kind::PaymentCard,
        Kind::IpAddress,
        Kind::Url,
        Kind::CommonSecret,
    ];

    pub fn as_str(self) -> &'static str {
        match self {
            Kind::Email => "email",
            Kind::Phone => "phone",
            Kind::CnMobile => "cn_mobile",
            Kind::IdCard => "id_card",
            Kind::Account => "account",
            Kind::PaymentCard => "payment_card",
            Kind::IpAddress => "ip_address",
            Kind::Url => "url",
            Kind::CommonSecret => "common_secret",
        }
    }

    pub fn parse(id: &str) -> Option<Self> {
        Self::ALL.into_iter().find(|kind| kind.as_str() == id)
    }

    /// More specific categories win a span that several rules match.
    fn priority(self) -> u8 {
        match self {
            Kind::CommonSecret => 8,
            Kind::PaymentCard => 7,
            Kind::CnMobile | Kind::IdCard => 6,
            Kind::Phone => 5,
            Kind::Email => 4,
            Kind::Account => 3,
            Kind::IpAddress => 2,
            Kind::Url => 1,
        }
    }
}

/// The workspace settings that configure privacy protection.
pub const SETTING_KEYS: [&str; 6] = [
    "privacy_enabled",
    "privacy_action",
    "privacy_restore",
    "privacy_kinds",
    "privacy_allowlist",
    "privacy_custom_rules",
];

/// Value contract for the `privacy_*` workspace settings.
pub fn validate_setting(key: &str, value: &Value) -> Result<(), String> {
    match key {
        "privacy_enabled" | "privacy_restore" => {
            if !value.is_boolean() {
                return Err(format!("{key} must be true or false"));
            }
        }
        "privacy_action" => match value.as_str() {
            Some("warn" | "block" | "redact") => {}
            _ => return Err("privacy_action must be warn, block or redact".into()),
        },
        "privacy_kinds" => {
            let kinds = value
                .as_array()
                .ok_or("privacy_kinds must be an array of category ids")?;
            if kinds
                .iter()
                .any(|kind| kind.as_str().is_none_or(|id| Kind::parse(id).is_none()))
            {
                return Err("privacy_kinds contains an unknown category".into());
            }
        }
        "privacy_allowlist" => {
            let entries = value
                .as_array()
                .ok_or("privacy_allowlist must be an array of strings")?;
            if entries.len() > 500 {
                return Err("privacy_allowlist accepts at most 500 entries".into());
            }
            for entry in entries {
                let Some(entry) = entry.as_str() else {
                    return Err("privacy_allowlist must be an array of strings".into());
                };
                if entry.trim().is_empty() || entry.len() > 256 {
                    return Err("privacy_allowlist entries must be 1-256 characters".into());
                }
                if entry.contains('/') && entry.parse::<IpNet>().is_err() {
                    return Err(format!("invalid CIDR in privacy_allowlist: {entry}"));
                }
            }
        }
        "privacy_custom_rules" => {
            let rules = value
                .as_array()
                .ok_or("privacy_custom_rules must be an array of {kind, pattern}")?;
            if rules.len() > 100 {
                return Err("privacy_custom_rules accepts at most 100 rules".into());
            }
            for (index, rule) in rules.iter().enumerate() {
                if !rule
                    .get("kind")
                    .and_then(Value::as_str)
                    .and_then(Kind::parse)
                    .is_some()
                {
                    return Err(format!("privacy_custom_rules[{index}]: unknown kind"));
                }
                let pattern = rule
                    .get("pattern")
                    .and_then(Value::as_str)
                    .filter(|pattern| !pattern.is_empty() && pattern.len() <= 2000)
                    .ok_or_else(|| {
                        format!("privacy_custom_rules[{index}]: pattern must be 1-2000 characters")
                    })?;
                Regex::new(pattern).map_err(|error| {
                    format!("privacy_custom_rules[{index}]: invalid pattern: {error}")
                })?;
            }
        }
        _ => {}
    }
    Ok(())
}

/// Values the policy leaves untouched: exact literals, host suffixes for
/// addresses and URLs, and CIDR blocks.
#[derive(Debug, Default)]
struct Allowlist {
    literals: Vec<String>,
    suffixes: Vec<String>,
    blocks: Vec<IpNet>,
}

impl Allowlist {
    fn from_settings(value: Option<&Value>) -> Self {
        let Some(entries) = value.and_then(Value::as_array) else {
            return Self::default();
        };
        let mut result = Self::default();
        for entry in entries.iter().filter_map(Value::as_str) {
            let entry = entry.trim().to_lowercase();
            if entry.contains('/') {
                if let Ok(block) = entry.parse::<IpNet>() {
                    result.blocks.push(block.trunc());
                }
            } else if let Some(suffix) = entry.strip_prefix('.') {
                result.suffixes.push(suffix.to_owned());
            } else {
                // A bare host also exempts every address and URL beneath it.
                result.literals.push(entry.clone());
                result.suffixes.push(entry);
            }
        }
        result
    }

    fn allows(&self, kind: Kind, value: &str) -> bool {
        let normalized = value.trim().to_lowercase();
        if self.literals.contains(&normalized) {
            return true;
        }
        let host = match kind {
            Kind::Email => normalized.rsplit_once('@').map(|(_, host)| host.to_owned()),
            Kind::Url => url_host(&normalized).map(str::to_owned),
            _ => None,
        };
        if let Some(host) = host
            && self
                .suffixes
                .iter()
                .any(|suffix| host == *suffix || host.ends_with(&format!(".{suffix}")))
        {
            return true;
        }
        let address = match kind {
            Kind::IpAddress => normalized.parse().ok(),
            Kind::Url => url_host(&normalized).and_then(|host| host.parse().ok()),
            _ => None,
        };
        address.is_some_and(|address: std::net::IpAddr| {
            self.blocks.iter().any(|block| block.contains(&address))
        })
    }
}

/// Hostname of a URL without userinfo, port, brackets or trailing dot.
fn url_host(value: &str) -> Option<&str> {
    let rest = value
        .strip_prefix("http://")
        .or_else(|| value.strip_prefix("https://"))?;
    let authority = rest.split(['/', '?', '#']).next()?;
    let authority = authority
        .rsplit_once('@')
        .map_or(authority, |(_, host)| host);
    let host = if let Some(bracketed) = authority.strip_prefix('[') {
        bracketed.split_once(']')?.0
    } else {
        authority
            .rsplit_once(':')
            .filter(|(_, port)| !port.is_empty() && port.bytes().all(|byte| byte.is_ascii_digit()))
            .map_or(authority, |(host, _)| host)
    };
    Some(host.strip_suffix('.').unwrap_or(host))
}

enum Validator {
    PaymentCard,
    IpAddress,
    Phone,
    Account,
    Iban,
    IdCard,
    GenericSecret,
    /// A value assigned to a login password: short or low-entropy values are
    /// accepted, because a missed password leaves the gateway.
    Credential,
}

enum Boundary {
    Number,
    DottedNumber,
    Email,
    Ipv6,
    GenericSecret,
    Credential,
}

/// A span adjustment applied after the rule matched.
enum Adjust {
    /// Drops sentence punctuation a Chinese sentence leaves glued to a
    /// value (Chinese text has no spaces to end it): fullwidth marks
    /// always, ASCII marks only when Han text follows, because a value may
    /// legitimately end in `!` or `?`.
    CredentialPunctuation,
    /// The same for a URL, where an ASCII sentence mark ending the span is
    /// never part of the address.
    UrlPunctuation,
}

/// A compiled detection rule. `value_group` narrows a match to the capture
/// group named `value`, so a rule such as `token=(?P<value>…)` replaces the
/// credential and leaves the key name readable.
struct Spec {
    kind: Kind,
    regex: Regex,
    value_group: Option<usize>,
    validator: Option<Validator>,
    boundary: Option<Boundary>,
    adjust: Option<Adjust>,
}

impl Spec {
    fn new(
        kind: Kind,
        pattern: &str,
        validator: Option<Validator>,
        boundary: Option<Boundary>,
    ) -> Option<Self> {
        let regex = Regex::new(pattern).ok()?;
        let value_group = regex.capture_names().position(|name| name == Some("value"));
        Some(Self {
            kind,
            regex,
            value_group,
            validator,
            boundary,
            adjust: None,
        })
    }

    /// A login-password rule: any value shape of six or more characters,
    /// with sentence punctuation trimmed.
    fn credential(pattern: &str) -> Option<Self> {
        Self::new(
            Kind::CommonSecret,
            pattern,
            Some(Validator::Credential),
            Some(Boundary::Credential),
        )
        .map(|mut spec| {
            spec.adjust = Some(Adjust::CredentialPunctuation);
            spec
        })
    }

    fn spans<'t>(&self, text: &'t str) -> Vec<(usize, usize, &'t str)> {
        let mut spans = Vec::new();
        for captures in self.regex.captures_iter(text) {
            let group = match self.value_group {
                Some(index) => captures.get(index),
                None => captures.get(0),
            };
            let Some(group) = group else {
                continue;
            };
            let (start, mut end) = (group.start(), group.end());
            if let Some(adjust) = &self.adjust {
                end = trim_terminal_punctuation(
                    text,
                    start,
                    end,
                    matches!(adjust, Adjust::UrlPunctuation),
                );
            }
            let Some(value) = text.get(start..end).filter(|value| !value.is_empty()) else {
                continue;
            };
            let boundary_ok = match self.boundary {
                Some(Boundary::Number) => number_boundary(text, start, end),
                Some(Boundary::DottedNumber) => dotted_number_boundary(text, start, end),
                Some(Boundary::Email) => email_boundary(text, end),
                Some(Boundary::Ipv6) => ipv6_boundary(text, start, end),
                Some(Boundary::GenericSecret) => generic_secret_boundary(text, end),
                Some(Boundary::Credential) => credential_boundary(text, end),
                None => true,
            };
            let valid = match self.validator {
                Some(Validator::PaymentCard) => valid_payment_card(value),
                Some(Validator::IpAddress) => value.parse::<std::net::IpAddr>().is_ok(),
                Some(Validator::Phone) => valid_phone(value),
                Some(Validator::Account) => valid_account(value),
                Some(Validator::Iban) => valid_iban(value),
                Some(Validator::IdCard) => valid_id_card(value),
                Some(Validator::GenericSecret) => plausible_generic_secret(value),
                Some(Validator::Credential) => plausible_credential(value),
                None => true,
            };
            if boundary_ok && valid {
                spans.push((start, end, value));
            }
        }
        spans
    }
}

fn builtin_specs() -> Vec<Spec> {
    // These formats use ASCII word characters. Unicode \b treats adjacent
    // CJK text as part of the same word. Scope ASCII mode to the boundaries
    // so whitespace, punctuation and custom patterns keep their semantics.
    [
        // Known credential formats.
        Spec::new(
            Kind::CommonSecret,
            r"(?-u:\b)(?:sk-(?:proj-|ant-)?[A-Za-z0-9_-]{20,}|AKIA[0-9A-Z]{16}|AIza[0-9A-Za-z_-]{35}|gh[pousr]_[A-Za-z0-9]{20,}|github_pat_[A-Za-z0-9_]{20,})(?-u:\b)",
            None,
            None,
        ),
        // An HTTP bearer credential (RFC 6750 b64token, which covers JWTs).
        // Only the token is replaced; "Bearer" stays.
        Spec::new(
            Kind::CommonSecret,
            r"(?i)(?-u:\b)bearer[ \t]+(?P<value>[A-Za-z0-9._~+/-]{16,}=*)",
            Some(Validator::GenericSecret),
            Some(Boundary::GenericSecret),
        ),
        // A credential assigned to a key in prose, code, env files, YAML,
        // JSON and query strings. Only the value is replaced.
        Spec::new(
            Kind::CommonSecret,
            r#"(?i)(?:^|[^A-Za-z0-9])(?:api[_-]?key|(?:(?:access|auth|refresh)[_-]?)?token|secret)["']?\s*[:=]\s*["']?(?P<value>[A-Za-z0-9_./+=-]{12,})"#,
            Some(Validator::GenericSecret),
            Some(Boundary::GenericSecret),
        ),
        // A login value written in prose, forms, env files or JSON. The value
        // may be short and may contain any punctuation (and, when quoted,
        // spaces), so these rules are broader than the API-key rule above: a
        // missed value leaves the gateway, while a false hit only becomes a
        // placeholder the reply restores. Quoted values end at their quote,
        // and a quoted key (`"password": "…"` in JSON or env files) is
        // followed through its closing quote.
        Spec::credential(
            r#"(?i)(?:^|[^A-Za-z0-9])(?:password|passwd|pwd|passphrase)(?:是|为|\s)*["']?[:=：]\s*"(?P<value>[^"]{6,})""#,
        ),
        Spec::credential(
            r#"(?i)(?:^|[^A-Za-z0-9])(?:password|passwd|pwd|passphrase)(?:是|为|\s)*["']?[:=：]\s*'(?P<value>[^']{6,})'"#,
        ),
        Spec::credential(
            r##"(?i)(?:^|[^A-Za-z0-9])(?:password|passwd|pwd|passphrase)(?:是|为|\s)*["']?[:=：]\s*(?P<value>[^\s\p{Han}“”‘’"']{6,})"##,
        ),
        // The same in Chinese prose. Chinese has no spaces, so the value
        // runs until whitespace, a Han character or a quote.
        Spec::credential(
            r#"(?:密码|口令|密钥|通行码|验证码)(?:是|为|[:=：]|\s)*["']?(?P<value>[^\s\p{Han}“”‘’"']{6,})"#,
        ),
        Spec::new(
            Kind::PaymentCard,
            r"(?-u:\b)[0-9](?:[ -]?[0-9]){12,18}(?-u:\b)",
            Some(Validator::PaymentCard),
            Some(Boundary::DottedNumber),
        ),
        // A numeric final domain label is typically a package version
        // (package@1.2.3), so the suffix must be alphabetic or punycode.
        Spec::new(
            Kind::Email,
            r"(?i)(?-u:\b)[A-Z0-9.!#$%&'*+/=?^_`{|}~-]+@(?:[A-Z0-9](?:[A-Z0-9-]{0,61}[A-Z0-9])?\.)+(?:XN--[A-Z0-9](?:[A-Z0-9-]{0,57}[A-Z0-9])?|[A-Z]{2,63})(?-u:\b)",
            None,
            Some(Boundary::Email),
        ),
        Spec::new(
            Kind::Account,
            r"(?-u:\b)[A-Z]{2}[0-9]{2}[A-Z0-9]{11,30}(?-u:\b)",
            Some(Validator::Iban),
            Some(Boundary::Number),
        ),
        Spec::new(
            Kind::Account,
            r"(?i)(?-u:\b)(?:account|acct)\s*(?:number|no\.?|#)?\s*[:=-]\s*[0-9][0-9 -]{6,22}[0-9](?-u:\b)",
            Some(Validator::Account),
            Some(Boundary::Number),
        ),
        Spec::new(
            Kind::Phone,
            r"\+[1-9][0-9 ()-]{8,20}[0-9](?:[xX][0-9]+)?(?-u:\b)",
            Some(Validator::Phone),
            Some(Boundary::Number),
        ),
        Spec::new(
            Kind::Phone,
            r"(?:\([0-9]{2,4}\)[- .]?|(?-u:\b)[0-9]{2,4}[-.])[0-9]{3,4}[-.][0-9]{3,4}(?-u:\b)",
            Some(Validator::Phone),
            Some(Boundary::Number),
        ),
        // Mainland China mobile numbers.
        Spec::new(Kind::CnMobile, r"(?-u:\b)1[3-9][0-9]{9}(?-u:\b)", None, Some(Boundary::Number)),
        // Mainland China resident identity number (18 characters, GB 11643
        // checksum); the final character may be X.
        Spec::new(
            Kind::IdCard,
            r"(?-u:\b)[1-9][0-9]{5}(?:19|20)[0-9]{2}(?:0[1-9]|1[0-2])(?:0[1-9]|[12][0-9]|3[01])[0-9]{3}[0-9Xx](?-u:\b)",
            Some(Validator::IdCard),
            Some(Boundary::Number),
        ),
        Spec::new(Kind::Url, r#"https?://[^\s<>"'\p{Han}]+"#, None, None).map(|mut spec| {
            spec.adjust = Some(Adjust::UrlPunctuation);
            spec
        }),
        Spec::new(
            Kind::IpAddress,
            r"(?-u:\b)(?:[0-9]{1,3}\.){3}[0-9]{1,3}(?-u:\b)",
            Some(Validator::IpAddress),
            Some(Boundary::DottedNumber),
        ),
        Spec::new(
            Kind::IpAddress,
            // A leading or trailing :: can give eight colons. An IPv4-mapped
            // tail is a dotted quad whose first octet is the last hex group,
            // so it is exactly three more octets: a partial tail (`::1.5`) is
            // never swallowed and left to fail the whole address.
            r"(?:[0-9A-Fa-f]{0,4}:){2,8}[0-9A-Fa-f]{0,4}(?:(?:\.[0-9]{1,3}){3})?",
            Some(Validator::IpAddress),
            Some(Boundary::Ipv6),
        ),
    ]
    .into_iter()
    .flatten()
    .collect()
}

fn decimal_digits(value: &str) -> Vec<u8> {
    value.bytes().filter(|byte| byte.is_ascii_digit()).collect()
}

fn all_same(digits: &[u8]) -> bool {
    digits.windows(2).all(|pair| pair[0] == pair[1])
}

/// Luhn check over the digits, plus the common card grouping layouts. Luhn
/// alone accepts roughly one in ten arbitrary digit sequences, so SVG
/// coordinates must not become cards just because their digits concatenate
/// to a valid checksum.
fn valid_payment_card(value: &str) -> bool {
    let digits = decimal_digits(value);
    if !(13..=19).contains(&digits.len()) || all_same(&digits) {
        return false;
    }
    let separator = if value.contains('-') {
        if value.contains(' ') {
            return false;
        }
        '-'
    } else {
        ' '
    };
    let lengths: Vec<usize> = value.split(separator).map(str::len).collect();
    if lengths.len() > 1 {
        let grouped = (lengths.len() == 3
            && lengths[0] == 4
            && lengths[1] == 6
            && matches!(lengths[2], 4 | 5))
            || ((4..=5).contains(&lengths.len())
                && lengths[..lengths.len() - 1]
                    .iter()
                    .all(|length| *length == 4)
                && (1..=4).contains(lengths.last().unwrap_or(&0)));
        if !grouped {
            return false;
        }
    }
    let parity = digits.len() % 2;
    let sum: u32 = digits.iter().enumerate().fold(0, |sum, (index, digit)| {
        let mut number = u32::from(digit - b'0');
        if index % 2 == parity {
            number *= 2;
            if number > 9 {
                number -= 9;
            }
        }
        sum + number
    });
    sum.is_multiple_of(10)
}

// ASCII word boundaries allow CJK prose, but a fullwidth digit next to
// an ASCII digit still extends the same number. A leading '+' separates it.
fn number_boundary(text: &str, start: usize, end: usize) -> bool {
    let fullwidth_digit = |ch: char| matches!(ch, '０'..='９');
    let bytes = text.as_bytes();
    !(bytes[start].is_ascii_digit() && text[..start].ends_with(fullwidth_digit)
        || bytes[end - 1].is_ascii_digit() && text[end..].starts_with(fullwidth_digit))
}

fn dotted_number_boundary(text: &str, start: usize, end: usize) -> bool {
    if !number_boundary(text, start, end) {
        return false;
    }
    // A card or address must not be just part of a longer dotted number.
    let bytes = text.as_bytes();
    if start >= 2 && bytes[start - 1] == b'.' && bytes[start - 2].is_ascii_digit() {
        return false;
    }
    !(end + 1 < bytes.len() && bytes[end] == b'.' && bytes[end + 1].is_ascii_digit())
}

fn email_boundary(text: &str, end: usize) -> bool {
    let bytes = text.as_bytes();
    // Avoid accepting only the alphabetic prefix of a longer domain label or
    // version suffix. A sentence-ending dot is still outside the email span.
    match bytes.get(end) {
        Some(b'-') => false,
        Some(b'.') => bytes
            .get(end + 1)
            .is_none_or(|next| !next.is_ascii_alphanumeric() && *next != b'-'),
        _ => true,
    }
}

fn ipv6_boundary(text: &str, start: usize, end: usize) -> bool {
    let identifier = |byte: u8| byte == b':' || byte == b'_' || byte.is_ascii_alphanumeric();
    let bytes = text.as_bytes();
    !(start > 0 && identifier(bytes[start - 1]))
        && bytes.get(end).is_none_or(|byte| !identifier(*byte))
        // The pattern only ever ends in a complete dotted quad, so a
        // `.digit` after the match belongs to the surrounding text (a
        // sentence ending in a number), never to the address.
        && number_boundary(text, start, end)
}

fn valid_phone(value: &str) -> bool {
    // The extension is private too, but only the main number counts
    // towards the international length limit.
    let main = value.split_once(['x', 'X']).map_or(value, |(main, _)| main);
    let digits = decimal_digits(main);
    (10..=15).contains(&digits.len()) && !all_same(&digits)
}

fn valid_account(value: &str) -> bool {
    let digits = decimal_digits(value);
    (8..=20).contains(&digits.len()) && !all_same(&digits)
}

fn valid_iban(value: &str) -> bool {
    let compact = value.replace(' ', "");
    if !(15..=34).contains(&compact.len()) {
        return false;
    }
    let mut remainder: u32 = 0;
    for character in compact[4..].chars().chain(compact[..4].chars()) {
        let number = match character {
            '0'..='9' => character as u32 - '0' as u32,
            'A'..='Z' => character as u32 - 'A' as u32 + 10,
            _ => return false,
        };
        remainder = if character.is_ascii_digit() {
            (remainder * 10 + number) % 97
        } else {
            (remainder * 100 + number) % 97
        };
    }
    remainder == 1
}

/// GB 11643-1999: ISO 7064 MOD 11-2 over the first 17 digits.
fn valid_id_card(value: &str) -> bool {
    const WEIGHTS: [u32; 17] = [7, 9, 10, 5, 8, 4, 2, 1, 6, 3, 7, 9, 10, 5, 8, 4, 2];
    const CHECKS: [char; 11] = ['1', '0', 'X', '9', '8', '7', '6', '5', '4', '3', '2'];
    let bytes = value.as_bytes();
    if bytes.len() != 18 {
        return false;
    }
    let sum: u32 = bytes[..17]
        .iter()
        .zip(WEIGHTS)
        .map(|(digit, weight)| u32::from(digit - b'0') * weight)
        .sum();
    (bytes[17] as char).to_ascii_uppercase() == CHECKS[(sum % 11) as usize]
}

fn plausible_generic_secret(value: &str) -> bool {
    const STOPWORDS: [&str; 8] = [
        "example",
        "sample",
        "placeholder",
        "your_",
        "redacted",
        "xxxx",
        "secret_key",
        "changeme",
    ];
    // A generated credential is random, so it mixes characters and carries
    // at least 3 bits of Shannon entropy per byte.
    if !value.bytes().any(|byte| byte.is_ascii_digit()) || shannon_entropy(value) < 3.0 {
        return false;
    }
    if identifier_path(value) {
        return false;
    }
    let lower = value.to_lowercase();
    !STOPWORDS.iter().any(|word| lower.contains(word))
}

/// A value assigned to a login password: six or more characters that are
/// not a template or a description of the password.
fn plausible_credential(value: &str) -> bool {
    const NON_VALUES: [&str; 8] = [
        "password",
        "passwd",
        "passphrase",
        "example",
        "your_",
        "xxxx",
        "<",
        "changeme",
    ];
    // A template, markup or code reference (`${PASSWORD}`, `os.environ[`)
    // is not a value.
    if value.starts_with(['$', '{', '<', '%']) || value.ends_with(['[', '(', '{', '.', '<']) {
        return false;
    }
    let lower = value.to_lowercase();
    !NON_VALUES.iter().any(|needle| lower.contains(needle))
}

/// Rejects a value the text goes on to use as code or a template, such as
/// `os.environ[PASS]` or `${PASSWORD}`.
fn credential_boundary(text: &str, end: usize) -> bool {
    text.as_bytes()
        .get(end)
        .is_none_or(|byte| !matches!(byte, b'(' | b'[' | b'{' | b'$' | b'<' | b'%'))
}

/// Ends a value before sentence punctuation. Fullwidth marks are always
/// dropped. An ASCII sentence mark is dropped when Han text follows, or —
/// for a URL, where such a mark never belongs to the address — when
/// whitespace or the end of the text follows too.
fn trim_terminal_punctuation(text: &str, start: usize, mut end: usize, url: bool) -> usize {
    while let Some(last) = text[start..end].chars().next_back() {
        let next = text[end..].chars().next();
        let han_follows = next.is_some_and(|next| ('\u{4e00}'..='\u{9fff}').contains(&next));
        let fullwidth =
            ('\u{3000}'..='\u{303F}').contains(&last) || ('\u{FF00}'..='\u{FFEF}').contains(&last);
        let ascii_mark = matches!(last, ',' | '.' | ';' | ':' | '!' | '?' | ')' | ']' | '}');
        let ascii_terminal =
            ascii_mark && (han_follows || (url && next.is_none_or(char::is_whitespace)));
        if !fullwidth && !ascii_terminal {
            break;
        }
        end -= last.len_utf8();
    }
    end
}

/// A dotted reference such as `process.env.API_KEY` or `settings.SECRET_KEY`.
fn identifier_path(value: &str) -> bool {
    let mut parts = value.split('.');
    let Some(head) = parts.next() else {
        return false;
    };
    if !LOWER_NAME.is_match(head) {
        return false;
    }
    parts.all(|part| {
        LOWER_NAME.is_match(part)
            || CONSTANT_NAME.is_match(part)
            || CAMEL_NAME.is_match(part)
            || PASCAL_NAME.is_match(part)
    })
}

fn generic_secret_boundary(text: &str, end: usize) -> bool {
    // Reject a value the text goes on to use as code or a template, such as
    // `config.get_token(` or `os.environ["TOKEN"]`.
    text.as_bytes()
        .get(end)
        .is_none_or(|byte| !matches!(byte, b'(' | b'[' | b'{' | b'$' | b'<' | b'%'))
}

fn shannon_entropy(value: &str) -> f64 {
    let mut counts = [0usize; 256];
    for byte in value.bytes() {
        counts[byte as usize] += 1;
    }
    let length = value.len() as f64;
    counts
        .iter()
        .filter(|count| **count > 0)
        .map(|count| {
            let share = *count as f64 / length;
            -share * share.log2()
        })
        .sum()
}

/// The effective privacy policy of a runtime snapshot. `None` when
/// protection is switched off, which is the default.
pub struct Policy {
    pub action: Action,
    /// Whether replies get their placeholders restored.
    pub restore: bool,
    specs: Vec<Spec>,
    allowlist: Allowlist,
}

impl Policy {
    pub(crate) fn can_record_model(&self, model: &str) -> bool {
        self.action == Action::Warn || detect(self, model).is_empty()
    }
}

/// Builds the policy from workspace settings. Invalid persisted values fall
/// back to their defaults; saving a setting validates it first.
pub fn policy(settings: &HashMap<String, Value>) -> Option<Policy> {
    if !settings
        .get("privacy_enabled")
        .and_then(Value::as_bool)
        .unwrap_or(false)
    {
        return None;
    }
    let action = match settings
        .get("privacy_action")
        .and_then(Value::as_str)
        .unwrap_or("redact")
    {
        "warn" => Action::Warn,
        "block" => Action::Block,
        _ => Action::Redact,
    };
    // An absent or empty list enables every category.
    let enabled: Vec<Kind> = settings
        .get("privacy_kinds")
        .and_then(Value::as_array)
        .map(|kinds| {
            kinds
                .iter()
                .filter_map(|kind| kind.as_str().and_then(Kind::parse))
                .collect()
        })
        .unwrap_or_default();
    let enabled = |kind: Kind| enabled.is_empty() || enabled.contains(&kind);
    let mut specs: Vec<Spec> = builtin_specs()
        .into_iter()
        .filter(|spec| enabled(spec.kind))
        .collect();
    for rule in settings
        .get("privacy_custom_rules")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
    {
        let (Some(kind), Some(pattern)) = (
            rule.get("kind")
                .and_then(Value::as_str)
                .and_then(Kind::parse),
            rule.get("pattern").and_then(Value::as_str),
        ) else {
            continue;
        };
        if enabled(kind)
            && let Some(spec) = Spec::new(kind, pattern, None, None)
        {
            specs.push(spec);
        }
    }
    Some(Policy {
        action,
        restore: settings
            .get("privacy_restore")
            .and_then(Value::as_bool)
            .unwrap_or(true),
        specs,
        allowlist: Allowlist::from_settings(settings.get("privacy_allowlist")),
    })
}

/// HMAC key behind every placeholder suffix, derived from the gateway master
/// key. Deriving (rather than hashing the value bare) keeps an email or IP
/// from being recovered by enumeration.
pub fn placeholder_key(master: &[u8; 32]) -> [u8; 32] {
    let mut mac = Hmac::<Sha256>::new_from_slice(master).expect("HMAC accepts any key length");
    mac.update(DERIVATION_INFO);
    mac.finalize().into_bytes().into()
}

/// One placeholder standing in for one original value.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Redaction {
    pub placeholder: String,
    pub value: String,
}

/// What the policy did with a request.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Decision {
    /// Nothing sensitive was found.
    Allow,
    Warn,
    Block,
    Redact,
}

pub struct Outcome {
    pub decision: Decision,
    /// Accepted findings per category. The request record stores these
    /// counts; the matched plaintext is never persisted.
    pub counts: BTreeMap<Kind, usize>,
    pub redactions: Vec<Redaction>,
}

impl Outcome {
    /// Error text for a blocked request: categories and counts, no values.
    pub fn block_message(&self) -> String {
        if self.counts.is_empty() {
            return "request blocked by the privacy policy: invalid function call arguments".into();
        }
        let categories = self
            .counts
            .iter()
            .map(|(kind, count)| format!("{} ({count})", kind.as_str()))
            .collect::<Vec<_>>()
            .join(", ");
        format!("request blocked by the privacy policy: {categories}")
    }

    pub fn decision_name(&self) -> &'static str {
        match self.decision {
            Decision::Allow => "allow",
            Decision::Warn => "warn",
            Decision::Block => "block",
            Decision::Redact => "redact",
        }
    }

    /// Short summary for the `X-Sepia-Privacy-Warning` response header.
    pub fn warning_summary(&self) -> String {
        self.counts
            .iter()
            .map(|(kind, count)| format!("{}x{count}", kind.as_str()))
            .collect::<Vec<_>>()
            .join(", ")
    }
}

/// Mints one placeholder per distinct (category, value) pair.
struct Allocator<'a> {
    key: &'a [u8; 32],
    issued: HashMap<(Kind, String), String>,
}

impl Allocator<'_> {
    fn placeholder(&mut self, kind: Kind, value: &str) -> String {
        if let Some(placeholder) = self.issued.get(&(kind, value.to_owned())) {
            return placeholder.clone();
        }
        let mut mac =
            Hmac::<Sha256>::new_from_slice(self.key).expect("HMAC accepts any key length");
        mac.update(kind.as_str().as_bytes());
        mac.update(&[0]);
        mac.update(value.as_bytes());
        let digest = mac.finalize().into_bytes();
        let suffix: String = digest[..PLACEHOLDER_HEX / 2]
            .iter()
            .map(|byte| format!("{byte:02x}"))
            .collect();
        let placeholder = format!("<{}_{}>", kind.as_str(), suffix);
        self.issued
            .insert((kind, value.to_owned()), placeholder.clone());
        placeholder
    }
}

struct Finding<'t> {
    start: usize,
    end: usize,
    kind: Kind,
    value: &'t str,
}

#[cfg(test)]
thread_local! {
    static OVERLAP_PROBES: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

// Half-open intervals in start order may touch at an endpoint.
fn overlaps_in_order(left: &Finding<'_>, right: &Finding<'_>) -> bool {
    #[cfg(test)]
    OVERLAP_PROBES.set(OVERLAP_PROBES.get() + 1);
    left.end > right.start
}

/// Every accepted, non-overlapping span of one text segment, in text order.
fn detect<'t>(policy: &Policy, text: &'t str) -> Vec<Finding<'t>> {
    let mut candidates: Vec<Finding> = Vec::new();
    for spec in &policy.specs {
        for (start, end, value) in spec.spans(text) {
            // A value that is already a placeholder belongs to an earlier
            // turn; redacting it again would chain placeholders.
            if placeholder_ranges(value).next() == Some(0..value.len())
                || policy.allowlist.allows(spec.kind, value)
            {
                continue;
            }
            candidates.push(Finding {
                start,
                end,
                kind: spec.kind,
                value,
            });
        }
    }
    // The most specific category wins a span several rules match, then the
    // longer span; overlaps are dropped so every byte is replaced once.
    candidates.sort_by(|left, right| {
        right
            .kind
            .priority()
            .cmp(&left.kind.priority())
            .then_with(|| (right.end - right.start).cmp(&(left.end - left.start)))
            .then_with(|| left.start.cmp(&right.start))
            .then_with(|| left.kind.cmp(&right.kind))
    });
    // Accepted spans are disjoint. Only the nearest earlier start and
    // the first start at or after this one can conflict with the candidate.
    let mut accepted = BTreeMap::<usize, Finding>::new();
    for candidate in candidates {
        if accepted
            .range(..candidate.start)
            .next_back()
            .is_some_and(|(_, left)| overlaps_in_order(left, &candidate))
            || accepted
                .range(candidate.start..)
                .next()
                .is_some_and(|(_, right)| overlaps_in_order(&candidate, right))
        {
            continue;
        }
        accepted.insert(candidate.start, candidate);
    }
    accepted.into_values().collect()
}

/// Finds the sensitive spans of one text segment. With `redact` the text is
/// rewritten in place; the other actions only count. Returns whether any
/// span was accepted.
fn inspect_text(
    policy: &Policy,
    redact: bool,
    allocator: &mut Allocator<'_>,
    counts: &mut BTreeMap<Kind, usize>,
    redactions: &mut Vec<Redaction>,
    text: &mut String,
) -> bool {
    let findings = detect(policy, text);
    if findings.is_empty() {
        return false;
    }
    // The plan is resolved while the findings still borrow the text; the
    // text is then rebuilt from it.
    let replacements = plan(&findings, redact, allocator, counts, redactions);
    rewrite_spans(text, &replacements);
    true
}

/// Counts the findings and, with `redact`, resolves the placeholder for
/// each span: `(start, end, placeholder)` in text offsets.
fn plan(
    findings: &[Finding<'_>],
    redact: bool,
    allocator: &mut Allocator<'_>,
    counts: &mut BTreeMap<Kind, usize>,
    redactions: &mut Vec<Redaction>,
) -> Vec<(usize, usize, String)> {
    for finding in findings {
        *counts.entry(finding.kind).or_default() += 1;
    }
    if !redact {
        return Vec::new();
    }
    let mut replacements = Vec::with_capacity(findings.len());
    for finding in findings {
        let placeholder = allocator.placeholder(finding.kind, finding.value);
        remember_redaction(redactions, &placeholder, finding.value);
        replacements.push((finding.start, finding.end, placeholder));
    }
    replacements
}

/// Replaces the planned spans of the text with their placeholders.
fn rewrite_spans(text: &mut String, replacements: &[(usize, usize, String)]) {
    if replacements.is_empty() {
        return;
    }
    let mut rewritten = String::with_capacity(text.len());
    let mut cursor = 0;
    let original = std::mem::take(text);
    for (start, end, placeholder) in replacements {
        rewritten.push_str(&original[cursor..*start]);
        rewritten.push_str(placeholder);
        cursor = *end;
    }
    rewritten.push_str(&original[cursor..]);
    *text = rewritten;
}

fn remember_redaction(redactions: &mut Vec<Redaction>, placeholder: &str, value: &str) {
    if !redactions
        .iter()
        .any(|entry| entry.placeholder == placeholder)
    {
        redactions.push(Redaction {
            value: value.to_owned(),
            placeholder: placeholder.to_owned(),
        });
    }
}

enum NativeContext {
    Request,
    Input(usize),
    Part(Vec<history::Span>),
    StreamEnvelope,
    Other,
}

/// A single inspection shares counts and placeholder allocation across the
/// fields of the request representation that will actually be sent.
struct Inspection<'a> {
    // A storage projection never publishes findings or a restoration map.
    history: Option<&'a [Redaction]>,
    history_budget: Option<&'a crate::stream_capture::ResponseBudget>,
    instructions: BTreeMap<InstructionSource, Vec<history::Span>>,
    policy: &'a Policy,
    allocator: Allocator<'a>,
    outcome: Outcome,
}

impl<'a> Inspection<'a> {
    fn new(policy: &'a Policy, key: &'a [u8; 32]) -> Self {
        Self {
            history: None,
            history_budget: None,
            instructions: BTreeMap::new(),
            policy,
            allocator: Allocator {
                key,
                issued: HashMap::new(),
            },
            outcome: Outcome {
                decision: Decision::Allow,
                counts: BTreeMap::new(),
                redactions: Vec::new(),
            },
        }
    }

    fn text(&mut self, text: &mut String) -> bool {
        inspect_text(
            self.policy,
            self.policy.action == Action::Redact,
            &mut self.allocator,
            &mut self.outcome.counts,
            &mut self.outcome.redactions,
            text,
        )
    }

    // A placeholder in a JSON key, number or opaque payload would break
    // the schema or corrupt continuation data. Fail closed on a match.
    fn cannot_rewrite(&mut self, kind: Kind) {
        *self.outcome.counts.entry(kind).or_default() += 1;
        if self.policy.action == Action::Redact {
            self.outcome.decision = Decision::Block;
        }
    }

    fn protected(&mut self, text: &str) {
        // Restoration can move a contextual match into a key or an opaque
        // field without its original label. Such fields cannot be rewritten.
        if self.history.is_some_and(|restored| {
            restored
                .iter()
                .any(|entry| !entry.value.is_empty() && text.contains(&entry.value))
        }) {
            self.outcome.decision = Decision::Block;
        }
        self.structural(text);
    }

    // The stream restorer only edits content and serialized arguments.
    // Protocol field names and fixed values cannot contain its substitutions.
    fn structural(&mut self, text: &str) {
        for finding in detect(self.policy, text) {
            self.cannot_rewrite(finding.kind);
        }
    }

    fn native_request(&mut self, body: &mut Value) {
        let mut sources = Vec::new();
        let joined = crate::responses::folded_instructions(body, |source, range| {
            sources.push((source, range));
        });
        if sources.len() > 1 {
            self.instructions = self.project_spans(&joined, sources);
        }
        self.native_with_text(body, NativeContext::Request);
        for span in std::mem::take(&mut self.instructions)
            .into_values()
            .flatten()
        {
            self.unmappable(&span);
        }
    }

    // Inspect native concatenation as well as the decoded system prompt.
    // Both projections and local rules use offsets in the original strings.
    fn text_parts(&mut self, items: &mut [Value], message: Option<usize>) {
        let parts = items
            .iter()
            .enumerate()
            .filter_map(|(index, item)| item["text"].as_str().map(|text| (index, text)));
        let mut spans = BTreeMap::new();
        if parts.clone().nth(1).is_some() {
            let joined = parts.clone().map(|(_, text)| text).collect::<String>();
            let mut offset = 0;
            let sources = parts.map(|(index, text)| {
                let start = offset;
                offset += text.len();
                (index, start..offset)
            });
            spans = self.project_spans(&joined, sources);
        }
        for (index, item) in items.iter_mut().enumerate() {
            let mut local = spans.remove(&index).unwrap_or_default();
            if let Some(i) = message
                && let Some(extra) = self.instructions.remove(&InstructionSource::Part(i, index))
            {
                local.extend(extra);
            }
            self.native_with_text(item, NativeContext::Part(local));
        }
    }

    fn native_string(&mut self, text: &mut String, contextual: Vec<history::Span>) -> bool {
        // A data URI is opaque regardless of the field carrying it.
        if text
            .trim_start()
            .get(..5)
            .is_some_and(|scheme| scheme.eq_ignore_ascii_case("data:"))
        {
            if contextual.is_empty() {
                self.protected(text);
            } else {
                for span in self.text_spans(text, contextual) {
                    self.unmappable(&span);
                }
            }
            return false;
        }
        let redact = self.policy.action == Action::Redact;
        let report = self.history.is_none() || !redact;
        if contextual.is_empty() && report {
            return self.text(text) && redact;
        }
        let spans = self.text_spans(text, contextual);
        if spans.is_empty() {
            return false;
        }
        let mut rewritten = String::new();
        let mut copied = 0;
        for span in spans {
            if report && let Some(kind) = span.kind {
                *self.outcome.counts.entry(kind).or_default() += 1;
                if redact && self.policy.restore {
                    remember_redaction(
                        &mut self.outcome.redactions,
                        &span.replacement,
                        &text[span.start..span.end],
                    );
                }
            }
            if redact {
                rewritten.push_str(&text[copied..span.start]);
                rewritten.push_str(&span.replacement);
                copied = span.end;
            }
        }
        if redact {
            rewritten.push_str(&text[copied..]);
            *text = rewritten;
        }
        redact
    }

    fn invalid_arguments(&mut self, raw: &str) {
        // A raw scan cannot see values hidden behind JSON escapes.
        match self.policy.action {
            Action::Warn => self.protected(raw),
            Action::Block | Action::Redact => self.outcome.decision = Decision::Block,
        }
    }

    fn arguments(&mut self, raw: &mut String) {
        // Validate the document first. Read scalars with their original byte
        // offsets so replacing a string never rounds numbers, collapses
        // duplicate keys or changes the rest of the JSON.
        if serde_json::from_str::<serde::de::IgnoredAny>(raw).is_err() {
            return self.invalid_arguments(raw);
        }
        let before = self.outcome.counts.values().sum::<usize>();
        // The string values of the document, at their offsets in the text
        // once the values rewritten below are serialized again.
        let mut string_values: Vec<(usize, usize)> = Vec::new();
        let mut rest = raw.as_str();
        let mut rewritten = String::new();
        let mut copied = 0;
        while !rest.is_empty() {
            rest = rest.trim_start_matches([' ', '\t', '\r', '\n', '{', '}', '[', ']', ':', ',']);
            if rest.is_empty() {
                break;
            }
            // IgnoredAny also accepts numbers outside the f64 range. A
            // large number must not hide later escaped keys or values.
            let mut scalars =
                serde_json::Deserializer::from_str(rest).into_iter::<serde::de::IgnoredAny>();
            let Some(Ok(_)) = scalars.next() else {
                return self.invalid_arguments(raw);
            };
            let start = raw.len() - rest.len();
            let (literal, tail) = rest.split_at(scalars.byte_offset());
            rest = tail;
            // Only strings need decoding. Inspect numbers in their original
            // spelling, including valid literals outside the f64 range.
            if !literal.starts_with('"') {
                if !matches!(literal, "true" | "false" | "null") {
                    self.protected(literal);
                }
                continue;
            }
            let Ok(mut text) = serde_json::from_str::<String>(literal) else {
                return self.invalid_arguments(raw);
            };
            if rest.trim_start().starts_with(':') {
                self.protected(&text);
            } else if self.native_string(&mut text, Vec::new()) {
                rewritten.push_str(&raw[copied..start]);
                let serialized = Value::String(text).to_string();
                string_values.push((rewritten.len(), serialized.len()));
                rewritten.push_str(&serialized);
                copied = start + literal.len();
            } else {
                string_values.push((start + rewritten.len() - copied, literal.len()));
            }
        }
        if copied != 0 && self.outcome.decision != Decision::Block {
            rewritten.push_str(&raw[copied..]);
            *raw = rewritten;
        }
        // Some rules need the assignment context (a key and its value): a
        // login password or an API key behind its key is only a match when
        // the two are read together. Such a match inside one string value
        // rewrites that value like any other; a match anywhere else, or
        // across two fields, cannot be rewritten.
        if self.outcome.counts.values().sum::<usize>() == before
            || (self.policy.action == Action::Redact && self.outcome.decision != Decision::Block)
        {
            let mut inside = Vec::new();
            for finding in detect(self.policy, raw) {
                if string_values
                    .iter()
                    .any(|&(start, len)| start < finding.start && finding.end < start + len)
                {
                    inside.push(finding);
                } else {
                    self.cannot_rewrite(finding.kind);
                }
            }
            let replacements = plan(
                &inside,
                self.policy.action == Action::Redact,
                &mut self.allocator,
                &mut self.outcome.counts,
                &mut self.outcome.redactions,
            );
            if self.outcome.decision != Decision::Block {
                rewrite_spans(raw, &replacements);
            }
        }
    }

    fn native(&mut self, value: &mut Value) {
        self.native_with_text(value, NativeContext::Other);
    }

    fn native_with_text(&mut self, value: &mut Value, mut context: NativeContext) {
        match value {
            Value::String(text) => {
                self.native_string(text, Vec::new());
            }
            Value::Array(items) => {
                for item in items {
                    self.native(item);
                }
            }
            Value::Object(fields) => {
                let envelope = matches!(context, NativeContext::StreamEnvelope);
                let kind = fields.get("type").and_then(Value::as_str);
                let function_call = kind == Some("function_call")
                    || (self.history.is_some()
                        && kind == Some("response.function_call_arguments.done"));
                let starting_call = self.history.is_some()
                    && fields.get("status").is_some_and(|s| s == "in_progress");
                let media = matches!(kind, Some("input_image" | "input_file"));
                for (name, field) in fields {
                    self.structural(name);
                    match (name.as_str(), field) {
                        // Only follow StreamEncoder's event, response and output
                        // items. Nested user data can have the same field names.
                        ("response" | "item", field) if envelope => {
                            self.native_with_text(field, NativeContext::StreamEnvelope);
                        }
                        ("output", Value::Array(items)) if envelope => {
                            for item in items {
                                self.native_with_text(item, NativeContext::StreamEnvelope);
                            }
                        }
                        (name, Value::String(value))
                            if envelope
                                && matches!(
                                    (name, value.as_str()),
                                    ("id" | "item_id" | "object", _)
                                        | ("truncation", "disabled" | "auto")
                                        | ("tool_choice", "auto" | "none" | "required")
                                ) =>
                        {
                            self.structural(value);
                        }
                        ("input", Value::Array(items))
                            if matches!(context, NativeContext::Request) =>
                        {
                            for (index, item) in items.iter_mut().enumerate() {
                                self.native_with_text(item, NativeContext::Input(index));
                            }
                        }
                        ("instructions", Value::String(text))
                            if matches!(context, NativeContext::Request) =>
                        {
                            let spans = self.instructions.remove(&InstructionSource::Instructions);
                            self.native_string(text, spans.unwrap_or_default());
                        }
                        ("content", Value::String(text)) => {
                            let spans = match context {
                                NativeContext::Input(i) => {
                                    self.instructions.remove(&InstructionSource::Content(i))
                                }
                                _ => None,
                            };
                            self.native_string(text, spans.unwrap_or_default());
                        }
                        ("output" | "content" | "summary", Value::Array(parts)) => {
                            let message = match context {
                                NativeContext::Input(i) if name == "content" => Some(i),
                                _ => None,
                            };
                            self.text_parts(parts, message);
                        }
                        ("text", Value::String(text)) => {
                            let spans = match &mut context {
                                NativeContext::Part(spans) => std::mem::take(spans),
                                _ => Vec::new(),
                            };
                            self.native_string(text, spans);
                        }
                        ("arguments", Value::String(raw)) if function_call => {
                            if !starting_call || !raw.is_empty() {
                                self.arguments(raw);
                            }
                        }
                        ("status" | "role" | "type", Value::String(value))
                            if self.history.is_some() =>
                        {
                            self.structural(value)
                        }
                        (
                            "id" | "item_id" | "call_id" | "previous_response_id" | "file_id",
                            Value::String(id),
                        ) if self.history.is_some() => self.protected(id),
                        // A placeholder would point to a different resource.
                        ("image_url" | "file_url" | "file_id", Value::String(reference))
                            if media =>
                        {
                            self.protected(reference)
                        }
                        (
                            "encrypted_content" | "file_data" | "data" | "model",
                            Value::String(data),
                        ) => {
                            self.protected(data);
                        }
                        (_, field) => self.native(field),
                    }
                }
            }
            Value::Number(number) => self.structural(&number.to_string()),
            _ => {}
        }
    }

    // Direct requests retain the literal, while a model rewrite can send the
    // normalized number. Count each kind at most once per matching occurrence
    // across the two representations.
    fn auxiliary_number(&mut self, literal: &str, normalized: &str) {
        if literal == normalized {
            self.protected(literal);
            return;
        }
        let mut remaining = detect(self.policy, normalized);
        for finding in detect(self.policy, literal) {
            self.cannot_rewrite(finding.kind);
            if let Some(i) = remaining
                .iter()
                .position(|other| other.kind == finding.kind)
            {
                remaining.swap_remove(i);
            }
        }
        for finding in remaining {
            self.cannot_rewrite(finding.kind);
        }
    }

    // Walk already validated JSON in wire order. Value may reorder object keys
    // and lose numeric precision, so read each number alongside its own spelling.
    // Count fields in the same pass to catch duplicate (including escaped) keys.
    fn auxiliary_wire(&mut self, mut raw: &[u8], encoded_input: bool) -> Option<usize> {
        use serde::de::IgnoredAny;

        fn take<'a, T: Deserialize<'a>>(raw: &mut &'a [u8]) -> Option<(&'a [u8], T)> {
            let source = *raw;
            let mut stream = serde_json::Deserializer::from_slice(source).into_iter::<T>();
            let value = stream.next()?.ok()?;
            let (literal, tail) = source.split_at(stream.byte_offset());
            *raw = tail;
            Some((literal, value))
        }

        let mut depth = 0;
        let mut fields = 0;
        while let Some((&byte, tail)) = raw.split_first() {
            match byte {
                b'"' => {
                    let (literal, _) = take::<IgnoredAny>(&mut raw)?;
                    if let Some(value) = raw.trim_ascii_start().strip_prefix(b":") {
                        fields += 1;
                        if encoded_input
                            && depth == 1
                            && serde_json::from_slice::<String>(literal).ok()? == "input"
                        {
                            // Only the top-level embedding vector or batch is exempt.
                            raw = value;
                            take::<IgnoredAny>(&mut raw)?;
                        }
                    }
                    continue;
                }
                b'-' | b'0'..=b'9' => {
                    let (literal, number) = take::<serde_json::Number>(&mut raw)?;
                    self.auxiliary_number(std::str::from_utf8(literal).ok()?, &number.to_string());
                    continue;
                }
                b'{' | b'[' => depth += 1,
                b'}' | b']' => depth -= 1,
                _ => {}
            }
            raw = tail;
        }
        Some(fields)
    }

    // Only known text inputs and their text parts can safely take placeholders.
    // Inspect other strings without changing resource references or the schema.
    fn auxiliary_value(&mut self, value: &mut Value, text: bool) {
        match value {
            Value::String(s) if text => {
                self.native_string(s);
            }
            Value::String(s) => self.protected(s),
            Value::Array(items) => {
                for item in items {
                    self.auxiliary_value(item, text);
                }
            }
            Value::Object(fields) => {
                for (name, field) in fields {
                    self.protected(name);
                    // Each document owns its parts. Never join separate batch entries.
                    if name == "content"
                        && let Value::Array(parts) = field
                    {
                        self.check_text_parts(parts);
                    }
                    let part = matches!(name.as_str(), "text" | "content" | "title");
                    self.auxiliary_value(field, text && part);
                }
            }
            // Numbers were inspected with their original spelling above.
            _ => {}
        }
    }

    fn finish(mut self) -> Outcome {
        if !self.outcome.counts.is_empty() && self.outcome.decision == Decision::Allow {
            self.outcome.decision = match self.policy.action {
                Action::Warn => Decision::Warn,
                Action::Block => Decision::Block,
                Action::Redact => Decision::Redact,
            };
        }
        if !self.policy.restore || self.outcome.decision != Decision::Redact {
            self.outcome.redactions.clear();
        }
        self.outcome
    }
}

// Only a numeric vector or a batch of numeric vectors is already encoded.
fn is_encoded_embedding_input(input: &Value) -> bool {
    let Value::Array(items) = input else {
        return false;
    };
    items.iter().all(Value::is_number)
        || items.iter().all(|item| {
            item.as_array()
                .is_some_and(|vector| vector.iter().all(Value::is_number))
        })
}

pub(crate) fn inspect_auxiliary(
    policy: &Policy,
    key: &[u8; 32],
    path: &str,
    bytes: &[u8],
    body: &mut Value,
) -> Result<Outcome, &'static str> {
    fn field_count(value: &Value) -> usize {
        match value {
            Value::Object(fields) => fields.len() + fields.values().map(field_count).sum::<usize>(),
            Value::Array(items) => items.iter().map(field_count).sum(),
            _ => 0,
        }
    }

    let mut inspection = Inspection::new(policy, key);
    let encoded_input =
        path == "embeddings" && body.get("input").is_some_and(is_encoded_embedding_input);
    let fields = inspection
        .auxiliary_wire(bytes, encoded_input)
        .ok_or("invalid JSON body")?;
    // Value keeps only the last occurrence of a field.
    if fields != field_count(body) {
        return Err("duplicate JSON fields");
    }
    if let Value::Object(fields) = body {
        for (name, field) in fields {
            inspection.protected(name);
            if path == "suno/fetch" && name == "ids" {
                // These are already authorized gateway task IDs.
                continue;
            }
            if encoded_input && name == "input" {
                continue;
            }
            let text = match path {
                "embeddings" | "moderations" => name == "input",
                "rerank" => matches!(name.as_str(), "query" | "documents"),
                "images/generations" | "videos" | "video/generations" => {
                    matches!(name.as_str(), "prompt" | "negative_prompt" | "content")
                }
                "audio/speech" => matches!(name.as_str(), "input" | "instructions"),
                "search" | "alpha/search" | "tools/search" | "tools/fetch" => {
                    matches!(name.as_str(), "query" | "queries" | "q")
                }
                _ if path.starts_with("suno/submit/") => matches!(
                    name.as_str(),
                    "prompt"
                        | "gpt_description_prompt"
                        | "title"
                        | "lyrics"
                        | "tags"
                        | "negative_tags"
                        | "style"
                        | "text"
                ),
                _ => false,
            };
            // Join parts of one logical text, keeping batch entries independent.
            if ((path == "moderations" && name == "input") || (text && name == "content"))
                && let Value::Array(parts) = field
            {
                inspection.check_text_parts(parts);
            }
            inspection.auxiliary_value(field, text);
        }
    } else {
        inspection.auxiliary_value(body, false);
    }
    Ok(inspection.finish())
}

pub(crate) fn apply_persistent(policy: &Policy, key: &[u8; 32], body: &mut Value) -> Outcome {
    let mut inspection = Inspection::new(policy, key);
    inspection.native_request(body);
    inspection.finish()
}

/// Inspects a decoded request. With `redact` the request is rewritten in
/// place before it is encoded for any upstream; the other actions leave it
/// untouched.
pub fn apply(policy: &Policy, key: &[u8; 32], request: &mut ChatRequest) -> Outcome {
    let mut inspection = Inspection::new(policy, key);
    if let Some(system) = request.system.as_mut() {
        inspection.text(system);
    }
    for message in &mut request.messages {
        let mut changed = false;
        for block in &mut message.content {
            match block {
                ContentBlock::Text(text) => changed |= inspection.text(text),
                ContentBlock::ToolResult { content, .. } => changed |= inspection.text(content),
                // Arguments are a JSON document that the protocol encoders
                // parse again. A placeholder spliced into a key, a number or
                // between two tokens leaves it unparsable, and the encoder
                // hands the model a single opaque value instead of the call.
                // They are inspected like a native function call's: string
                // values are rewritten in place, a match anywhere else fails
                // closed. Nothing is looked for in an empty document.
                ContentBlock::ToolCall { arguments, .. } if !arguments.trim().is_empty() => {
                    inspection.arguments(arguments)
                }
                _ => {}
            }
        }
        if changed {
            message.text = message
                .content
                .iter()
                .filter_map(ContentBlock::as_text)
                .collect();
        }
    }
    inspection.finish()
}

/// A dry run over one text: the categories and spans it would hit, plus the
/// placeholder each would get. Plaintext never leaves this result.
pub fn dry_run(policy: &Policy, key: &[u8; 32], text: &str) -> Vec<(Kind, usize, usize, String)> {
    let mut allocator = Allocator {
        key,
        issued: HashMap::new(),
    };
    detect(policy, text)
        .into_iter()
        .map(|finding| {
            (
                finding.kind,
                finding.start,
                finding.end,
                allocator.placeholder(finding.kind, finding.value),
            )
        })
        .collect()
}

/// Replaces placeholders with their original values. Values re-enter a
/// Rust string, so quoting is handled by the protocol encoder.
pub fn restore_text(text: &str, redactions: &[Redaction]) -> String {
    replace_all(redactions, text.to_owned(), RestoreAs::Text)
}

enum RestoreAs {
    Text,
    JsonString,
}

fn replace_all(redactions: &[Redaction], mut text: String, context: RestoreAs) -> String {
    if !text.contains('<') {
        return text;
    }
    for redaction in redactions {
        if !text.contains(&redaction.placeholder) {
            continue;
        }
        let encoded;
        let replacement = match context {
            RestoreAs::Text => redaction.value.as_str(),
            RestoreAs::JsonString => {
                // The argument document already supplies the surrounding
                // quotes. Only insert the escaped contents, even in a delta.
                encoded = serde_json::to_string(&redaction.value).expect("serialize JSON string");
                &encoded[1..encoded.len() - 1]
            }
        };
        text = text.replace(&redaction.placeholder, replacement);
    }
    text
}

// String fields of a native Responses output item that carry model text.
const NATIVE_TEXT_FIELDS: [&str; 5] = ["text", "arguments", "refusal", "input", "output"];

fn restore_native_item(value: &mut Value, redactions: &[Redaction]) {
    match value {
        Value::Object(map) => {
            for (name, field) in map.iter_mut() {
                if NATIVE_TEXT_FIELDS.contains(&name.as_str())
                    && let Value::String(text) = field
                {
                    let context = if name == "arguments" {
                        RestoreAs::JsonString
                    } else {
                        RestoreAs::Text
                    };
                    *text = replace_all(redactions, std::mem::take(text), context);
                } else {
                    restore_native_item(field, redactions);
                }
            }
        }
        Value::Array(items) => {
            for item in items {
                restore_native_item(item, redactions);
            }
        }
        _ => {}
    }
}

/// Restores placeholders in a finished reply: answer text, tool-call
/// arguments and native Responses output text.
pub fn restore_response(response: &mut ChatResponse, redactions: &[Redaction]) {
    if redactions.is_empty() {
        return;
    }
    for block in &mut response.content {
        match block {
            ContentBlock::Text(text) | ContentBlock::OpenAIReasoning(text) => {
                *text = restore_text(text, redactions)
            }
            ContentBlock::ToolCall { arguments, .. } => {
                *arguments =
                    replace_all(redactions, std::mem::take(arguments), RestoreAs::JsonString)
            }
            _ => {}
        }
    }
    response.text = response
        .content
        .iter()
        .filter_map(ContentBlock::as_text)
        .collect();
    if let Some(output) = response.native_responses_output.as_mut() {
        for item in output {
            restore_native_item(item, redactions);
        }
    }
}

/// Appends a delta to `pending` and returns the part that can be sent.
fn push(redactions: &[Redaction], pending: &mut String, delta: &str, context: RestoreAs) -> String {
    pending.push_str(delta);
    if let Some(position) = pending.rfind('<') {
        let tail = &pending[position..];
        // Only a strict prefix can still grow into a placeholder.
        if redactions.iter().any(|redaction| {
            tail.len() < redaction.placeholder.len() && redaction.placeholder.starts_with(tail)
        }) {
            let head = pending[..position].to_owned();
            pending.drain(..position);
            return replace_all(redactions, head, context);
        }
    }
    replace_all(redactions, std::mem::take(pending), context)
}

/// An empty restored text carries no event.
trait IntoEvent {
    fn into_event<T>(self, wrap: impl FnOnce(String) -> T) -> Option<T>;
}

impl IntoEvent for String {
    fn into_event<T>(self, wrap: impl FnOnce(String) -> T) -> Option<T> {
        (!self.is_empty()).then(|| wrap(self))
    }
}

/// Stream-side restoration. A placeholder can be split across two upstream
/// frames, so the tail of the text that could still start a placeholder is
/// held back until more text arrives or the text block ends.
pub struct Restorer {
    redactions: Vec<Redaction>,
    pending_text: String,
    pending_reasoning: String,
    /// Tool-call argument tails, per tool-call index. Arguments are a JSON
    /// document assembled from deltas, so a tail is released before the
    /// call's closing event.
    pending_arguments: BTreeMap<usize, String>,
}

impl Restorer {
    /// `None` when there is nothing to restore.
    pub fn new(redactions: &[Redaction]) -> Option<Self> {
        if redactions.is_empty() {
            return None;
        }
        Some(Self {
            redactions: redactions.to_vec(),
            pending_text: String::new(),
            pending_reasoning: String::new(),
            pending_arguments: BTreeMap::new(),
        })
    }

    fn restore_arguments(&mut self, index: usize, delta: &str) -> Option<StreamEvent> {
        let pending = self.pending_arguments.entry(index).or_default();
        push(&self.redactions, pending, delta, RestoreAs::JsonString)
            .into_event(|arguments| StreamEvent::ToolCallDelta { index, arguments })
    }

    fn settle_text(&mut self) -> Vec<StreamEvent> {
        replace_all(
            &self.redactions,
            std::mem::take(&mut self.pending_text),
            RestoreAs::Text,
        )
        .into_event(StreamEvent::Delta)
        .into_iter()
        .collect()
    }

    /// Releases the tail held back for one tool call, if any.
    fn settle_argument(&mut self, index: usize) -> Vec<StreamEvent> {
        let Some(tail) = self.pending_arguments.remove(&index) else {
            return Vec::new();
        };
        replace_all(&self.redactions, tail, RestoreAs::JsonString)
            .into_event(|arguments| StreamEvent::ToolCallDelta { index, arguments })
            .into_iter()
            .collect()
    }

    /// Restores one upstream event. The result is empty when the event
    /// produced nothing sendable yet (its text is held back as a possible
    /// placeholder prefix) and holds two events when a tail must precede
    /// the start or end of a tool call.
    pub fn restore_event(&mut self, mut event: StreamEvent) -> Vec<StreamEvent> {
        match event {
            StreamEvent::Delta(text) => push(
                &self.redactions,
                &mut self.pending_text,
                &text,
                RestoreAs::Text,
            )
            .into_event(StreamEvent::Delta)
            .into_iter()
            .collect(),
            StreamEvent::Content(ContentBlock::Text(text)) => push(
                &self.redactions,
                &mut self.pending_text,
                &text,
                RestoreAs::Text,
            )
            .into_event(|text| StreamEvent::Content(ContentBlock::Text(text)))
            .into_iter()
            .collect(),
            StreamEvent::Content(ContentBlock::OpenAIReasoning(text)) => push(
                &self.redactions,
                &mut self.pending_reasoning,
                &text,
                RestoreAs::Text,
            )
            .into_event(|text| StreamEvent::Content(ContentBlock::OpenAIReasoning(text)))
            .into_iter()
            .collect(),
            StreamEvent::ToolCallDelta { index, arguments } => self
                .restore_arguments(index, &arguments)
                .into_iter()
                .collect(),
            // The call's argument document ends here: a tail still held back
            // is no placeholder, so it goes out before the closing event.
            StreamEvent::ToolCallEnd { index } => {
                let mut events = self.settle_argument(index);
                events.push(StreamEvent::ToolCallEnd { index });
                events
            }
            // A tool block ends the preceding text, but other calls may
            // still have incomplete argument deltas.
            StreamEvent::ToolCallStart { .. }
            | StreamEvent::Content(ContentBlock::ToolCall { .. }) => {
                let mut events = self.settle_text();
                if let StreamEvent::Content(ContentBlock::ToolCall { arguments, .. }) = &mut event {
                    *arguments = replace_all(
                        &self.redactions,
                        std::mem::take(arguments),
                        RestoreAs::JsonString,
                    );
                }
                events.push(event);
                events
            }
            other => vec![other],
        }
    }

    /// Releases every held-back tail: text that was still a possible
    /// placeholder prefix and argument tails of calls the upstream closed
    /// without an end event.
    pub fn finish(&mut self) -> Vec<StreamEvent> {
        let mut events = self.settle_text();
        let reasoning = replace_all(
            &self.redactions,
            std::mem::take(&mut self.pending_reasoning),
            RestoreAs::Text,
        );
        if !reasoning.is_empty() {
            events.push(StreamEvent::Content(ContentBlock::OpenAIReasoning(
                reasoning,
            )));
        }
        for (index, tail) in std::mem::take(&mut self.pending_arguments) {
            let restored = replace_all(&self.redactions, tail, RestoreAs::JsonString);
            if !restored.is_empty() {
                events.push(StreamEvent::ToolCallDelta {
                    index,
                    arguments: restored,
                });
            }
        }
        events
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::protocol::Role;

    fn policy_with(action: Action) -> Policy {
        policy(&HashMap::from([
            ("privacy_enabled".to_owned(), Value::Bool(true)),
            (
                "privacy_action".to_owned(),
                Value::String(action_name(action)),
            ),
        ]))
        .unwrap()
    }

    fn action_name(action: Action) -> String {
        match action {
            Action::Warn => "warn",
            Action::Block => "block",
            Action::Redact => "redact",
        }
        .to_owned()
    }

    fn decision_of(action: Action) -> Decision {
        match action {
            Action::Warn => Decision::Warn,
            Action::Block => Decision::Block,
            Action::Redact => Decision::Redact,
        }
    }

    fn request_with(text: &str) -> ChatRequest {
        ChatRequest {
            messages: vec![crate::protocol::Message::new(Role::User, text)],
            ..ChatRequest::default()
        }
    }

    #[test]
    fn auxiliary_json_rewrites_only_supported_text() {
        use serde_json::json;
        let policy = policy(&HashMap::from([
            ("privacy_enabled".into(), json!(true)),
            ("privacy_kinds".into(), json!(["email"])),
            (
                "privacy_custom_rules".into(),
                json!([{"kind":"email","pattern":"marigold"}]),
            ),
        ]))
        .unwrap();
        let key = placeholder_key(&crate::KeyStore::testing().backup_master_key());
        for (path, mut body) in [
            ("embeddings", json!({"input":["marigold", "other"]})),
            (
                "moderations",
                json!({"input":[{"type":"text","text":"marigold"}]}),
            ),
            (
                "rerank",
                json!({"query":"marigold","documents":["marigold",{"text":"marigold"}]}),
            ),
            ("images/generations", json!({"prompt":"marigold"})),
            ("videos", json!({"prompt":"marigold"})),
            ("video/generations", json!({"negative_prompt":"marigold"})),
            (
                "audio/speech",
                json!({"input":"marigold","instructions":"marigold"}),
            ),
            ("search", json!({"query":"marigold"})),
            ("alpha/search", json!({"q":"marigold"})),
            ("tools/search", json!({"queries":["marigold"]})),
            ("tools/fetch", json!({"query":"marigold"})),
            (
                "suno/submit/music",
                json!({"prompt":"marigold","lyrics":"marigold"}),
            ),
        ] {
            let matches = body.to_string().matches("marigold").count();
            let bytes = serde_json::to_vec(&body).unwrap();
            let outcome = inspect_auxiliary(&policy, &key, path, &bytes, &mut body).unwrap();
            assert_eq!(outcome.decision, Decision::Redact, "{path}");
            assert_eq!(outcome.counts[&Kind::Email], matches);
            assert_eq!(outcome.redactions.len(), 1);
            assert!(!body.to_string().contains("marigold"));
        }
        for (path, mut body, decision) in [
            (
                "embeddings",
                json!({"input":[[1,2],[3,4]]}),
                Decision::Allow,
            ),
            ("suno/fetch", json!({"ids":["marigold"]}), Decision::Allow),
            (
                "tools/fetch",
                json!({"url":"https://example.org/marigold"}),
                Decision::Block,
            ),
            (
                "embeddings",
                json!({"extra":{"notes":"marigold"}}),
                Decision::Block,
            ),
            (
                "moderations",
                json!({"input":[{"text":"mari"},{"text":"gold"}]}),
                Decision::Block,
            ),
        ] {
            let original = body.clone();
            let bytes = serde_json::to_vec(&body).unwrap();
            let outcome = inspect_auxiliary(&policy, &key, path, &bytes, &mut body).unwrap();
            assert_eq!(outcome.decision, decision, "{path}");
            assert_eq!(body, original);
        }
    }

    #[test]
    fn auxiliary_numbers_and_split_text_follow_native_privacy_decisions() {
        use serde_json::json;
        let parts = json!([{"type":"text","text":"42"},{"type":"text","text":"42"}]);
        for (action, expected) in [
            (Action::Warn, Decision::Warn),
            (Action::Block, Decision::Block),
            (Action::Redact, Decision::Block),
        ] {
            let policy = policy(&HashMap::from([
                ("privacy_enabled".into(), json!(true)),
                ("privacy_action".into(), json!(action)),
                ("privacy_kinds".into(), json!(["account"])),
                (
                    "privacy_custom_rules".into(),
                    json!([{"kind":"account","pattern":"^4242$"}]),
                ),
            ]))
            .unwrap();
            for (path, mut body) in [
                ("images/generations", json!({"seed":4242})),
                ("embeddings", json!({"input":[4242],"dimensions":4242})),
                ("embeddings", json!({"input":4242})),
                ("embeddings", json!({"input":[4242,"other"]})),
                ("embeddings", json!({"input":[{"metadata":[4242]}]})),
                ("rerank", json!({"documents":[{"content":parts}]})),
                ("moderations", json!({"input":[4242]})),
                ("moderations", json!({"input":parts})),
                ("images/generations", json!({"content":parts})),
                ("videos", json!({"content":parts})),
                ("video/generations", json!({"content":parts})),
            ] {
                let original = body.clone();
                let bytes = serde_json::to_vec(&body).unwrap();
                let outcome =
                    inspect_auxiliary(&policy, &Default::default(), path, &bytes, &mut body)
                        .unwrap();
                assert_eq!(outcome.decision, expected, "{path} {action:?}");
                assert_eq!(outcome.counts, BTreeMap::from([(Kind::Account, 1)]));
                assert_eq!(body, original);
            }
            for (path, mut body) in [
                ("embeddings", json!({"input":[4242]})),
                ("embeddings", json!({"input":[[4242],[1,2]]})),
                ("embeddings", json!({"input":["42","42"]})),
                ("rerank", json!({"documents":parts})),
                (
                    "rerank",
                    json!({"documents":[
                        {"content":[{"text":"42"}]},
                        {"content":[{"text":"42"}]}
                    ]}),
                ),
            ] {
                let original = body.clone();
                let bytes = serde_json::to_vec(&body).unwrap();
                let outcome =
                    inspect_auxiliary(&policy, &Default::default(), path, &bytes, &mut body)
                        .unwrap();
                assert_eq!(outcome.decision, Decision::Allow, "{path} {action:?}");
                assert!(outcome.counts.is_empty());
                assert_eq!(body, original);
            }
        }
    }

    #[test]
    fn auxiliary_checks_normalized_numbers_without_counting_both_spellings() {
        use serde_json::json;
        let policy = policy(&HashMap::from([
            ("privacy_enabled".into(), json!(true)),
            ("privacy_action".into(), json!("warn")),
            ("privacy_kinds".into(), json!(["account"])),
            (
                "privacy_custom_rules".into(),
                json!([{"kind":"account","pattern":"^-4200[.]0+$"}]),
            ),
        ]))
        .unwrap();
        // The exponent matches only after serialization. The decimal matches both ways.
        for raw in [r#"{"seed":-42e2}"#, r#"{"seed":-4200.00}"#] {
            let mut body = serde_json::from_str(raw).unwrap();
            let outcome = inspect_auxiliary(
                &policy,
                &Default::default(),
                "images/generations",
                raw.as_bytes(),
                &mut body,
            )
            .unwrap();
            assert_eq!(outcome.decision, Decision::Warn);
            assert_eq!(outcome.counts, BTreeMap::from([(Kind::Account, 1)]));
        }
    }

    #[test]
    fn protection_is_off_by_default_and_switches_off() {
        assert!(policy(&HashMap::new()).is_none());
        assert!(
            policy(&HashMap::from([(
                "privacy_enabled".to_owned(),
                Value::Bool(false)
            )]))
            .is_none()
        );
    }

    #[test]
    fn redact_replaces_each_value_once_and_restore_brings_it_back() {
        let mut request = request_with(
            "Mail me at Jane.Doe@Example.com or call +1 (415) 555-2671. Card 4111-1111-1111-1111. ID 11010519491231002X. 手机 13812345678。",
        );
        request
            .messages
            .push(crate::protocol::Message::with_content(
                Role::Tool,
                vec![ContentBlock::ToolResult {
                    call_id: "call_1".into(),
                    name: None,
                    content: "token=9f8e7d6c5b4a3210".into(),
                    is_error: false,
                }],
            ));
        let policy = policy_with(Action::Redact);
        let key = placeholder_key(&[7; 32]);
        let outcome = apply(&policy, &key, &mut request);
        assert_eq!(outcome.decision, Decision::Redact);
        let text = &request.messages[0].content[0];
        let ContentBlock::Text(text) = text else {
            panic!("text block");
        };
        assert!(!text.contains("Jane.Doe"), "{text}");
        assert!(!text.contains("415"), "{text}");
        assert!(!text.contains("4111"), "{text}");
        assert!(!text.contains("13812345678"), "{text}");
        assert!(text.contains("<email_"), "{text}");
        assert!(text.contains("<payment_card_"), "{text}");
        assert!(text.contains("<cn_mobile_"), "{text}");
        assert_eq!(outcome.counts[&Kind::IdCard], 1, "{text}");
        assert!(
            !request.messages[0].text.contains("Jane"),
            "aggregate text is rewritten too"
        );
        let ContentBlock::ToolResult { content, .. } = &request.messages[1].content[0] else {
            panic!("tool result");
        };
        assert!(content.starts_with("token=<common_secret_"), "{content}");
        let restored = restore_text(text, &outcome.redactions);
        assert!(restored.contains("Jane.Doe@Example.com"), "{restored}");
        assert!(restored.contains("+1 (415) 555-2671"), "{restored}");
        assert!(restored.contains("13812345678"), "{restored}");
    }

    #[test]
    fn one_value_keeps_one_placeholder_across_turns_and_keys_differ() {
        let policy = policy_with(Action::Redact);
        let key = placeholder_key(&[7; 32]);
        let placeholder = |text: &str| {
            let mut request = request_with(text);
            let outcome = apply(&policy, &key, &mut request);
            outcome.redactions[0].placeholder.clone()
        };
        let first = placeholder("a@b.com");
        assert_eq!(first, placeholder("contact a@b.com now"));
        assert_ne!(first, placeholder("c@d.com"));
        let mut request = request_with("a@b.com a@b.com");
        let outcome = apply(&policy, &key, &mut request);
        assert_eq!(outcome.redactions.len(), 1);
        assert_eq!(outcome.counts[&Kind::Email], 2);
        assert_eq!(
            restore_text(&request.messages[0].text, &outcome.redactions),
            "a@b.com a@b.com"
        );
    }

    #[test]
    fn placeholders_are_not_redacted_again() {
        let policy = policy_with(Action::Redact);
        let key = placeholder_key(&[7; 32]);
        let mut request = request_with("a@b.com");
        let placeholder = apply(&policy, &key, &mut request).redactions[0]
            .placeholder
            .clone();
        let mut replay = request_with(&placeholder);
        let outcome = apply(&policy, &key, &mut replay);
        assert_eq!(outcome.decision, Decision::Allow);
        assert_eq!(replay.messages[0].text, placeholder);
    }

    // Reference for the fixed-width rules below, with no allowlist or
    // placeholders in the input. Keep the old linear conflict scan here.
    fn linear_reference<'t>(policy: &Policy, text: &'t str, count: usize) -> Vec<Finding<'t>> {
        use std::cmp::Reverse;
        let mut candidates = Vec::new();
        for spec in &policy.specs {
            for (start, end, value) in spec.spans(text) {
                candidates.push(Finding {
                    start,
                    end,
                    kind: spec.kind,
                    value,
                });
            }
        }
        assert_eq!(candidates.len(), count);
        candidates.sort_by_key(|hit| {
            (
                Reverse(hit.kind.priority()),
                Reverse(hit.end - hit.start),
                hit.start,
                hit.kind,
            )
        });
        let mut accepted: Vec<Finding> = Vec::new();
        for hit in candidates {
            if accepted
                .iter()
                .all(|other| hit.end <= other.start || hit.start >= other.end)
            {
                accepted.push(hit);
            }
        }
        accepted.sort_by_key(|hit| hit.start);
        accepted
    }

    #[test]
    fn warn_checks_at_most_two_neighbors_for_each_of_256_adjacent_hits() {
        let mut policy = policy_with(Action::Warn);
        policy.specs = vec![Spec::new(Kind::Email, "甲", None, None).unwrap()];
        let text = "甲".repeat(256);
        let expected = linear_reference(&policy, &text, 256);
        assert_eq!(expected.len(), 256);
        let mut request = request_with(&text);
        OVERLAP_PROBES.set(0);
        let outcome = apply(&policy, &[7; 32], &mut request);
        let probes = OVERLAP_PROBES.get();
        eprintln!("overlap probes: warn {probes}");
        assert!((1..=512).contains(&probes), "{probes} probes");
        assert_eq!(outcome.decision, Decision::Warn);
        assert_eq!(
            outcome.counts,
            BTreeMap::from([(Kind::Email, expected.len())])
        );
        assert_eq!(outcome.warning_summary(), "emailx256");
        assert!(outcome.redactions.is_empty());
        assert_eq!(request.messages[0].text, text);
    }

    #[test]
    fn dry_run_matches_linear_selection_with_at_most_768_probes_for_384_candidates() {
        let mut policy = policy_with(Action::Redact);
        // "bc" wins against a longer match with the same start, an
        // overlap from either side, and still permits both touching spans.
        policy.specs = [
            (Kind::Url, "de"),
            (Kind::Email, "甲"),
            (Kind::Phone, "甲b"),
            (Kind::CnMobile, "cd"),
            (Kind::PaymentCard, "bcd"),
            (Kind::CommonSecret, "bc"),
        ]
        .map(|(kind, pattern)| Spec::new(kind, pattern, None, None).unwrap())
        .into();
        let text = "甲bcde".repeat(64);
        let key = [7; 32];
        let mut allocator = Allocator {
            key: &key,
            issued: HashMap::new(),
        };
        let expected: Vec<_> = linear_reference(&policy, &text, 384)
            .into_iter()
            .map(|hit| {
                (
                    hit.kind,
                    hit.start,
                    hit.end,
                    allocator.placeholder(hit.kind, hit.value),
                )
            })
            .collect();
        assert_eq!(expected.len(), 192);
        OVERLAP_PROBES.set(0);
        let actual = dry_run(&policy, &key, &text);
        let probes = OVERLAP_PROBES.get();
        eprintln!("overlap probes: dry_run {probes}");
        assert!((1..=768).contains(&probes), "{probes} probes");
        assert_eq!(actual, expected);
    }

    #[test]
    fn warn_and_block_count_without_rewriting() {
        let original = "Reach me at a@b.com.";
        for action in [Action::Warn, Action::Block] {
            let mut request = request_with(original);
            let outcome = apply(
                &policy_with(action),
                &placeholder_key(&[7; 32]),
                &mut request,
            );
            assert_eq!(outcome.decision, decision_of(action));
            assert_eq!(request.messages[0].text, original);
            assert!(outcome.redactions.is_empty());
            assert_eq!(
                outcome.block_message(),
                "request blocked by the privacy policy: email (1)"
            );
            assert_eq!(outcome.warning_summary(), "emailx1");
        }
    }

    fn ip_block_policy() -> Policy {
        policy(&HashMap::from([
            ("privacy_enabled".into(), Value::Bool(true)),
            ("privacy_action".into(), Value::String("block".into())),
            ("privacy_kinds".into(), serde_json::json!(["ip_address"])),
        ]))
        .unwrap()
    }

    #[test]
    fn ip_preview_reports_only_complete_addresses() {
        let text = "at 12:34:56 ignore 999.42.0.7 and 1.2.3.4.5; \
                    connect to 192.0.2.7:443 or [2001:db8::1]:443, ::ffff:192.0.2.7.";
        let spans: Vec<_> = dry_run(&ip_block_policy(), &[0; 32], text)
            .into_iter()
            .map(|(kind, start, end, _)| (kind, &text[start..end]))
            .collect();
        assert_eq!(
            spans,
            [
                (Kind::IpAddress, "192.0.2.7"),
                (Kind::IpAddress, "2001:db8::1"),
                (Kind::IpAddress, "::ffff:192.0.2.7"),
            ]
        );
    }

    #[test]
    fn ip_block_rejects_addresses_but_allows_times_and_invalid_numbers() {
        let policy = ip_block_policy();
        for text in [
            "12:34:56",
            "999.42.0.7",
            "192.0.2.256",
            "1.2.3.4.5",
            "2001:db8::1::2",
            "prefix2001:db8::1",
        ] {
            let outcome = apply(&policy, &[0; 32], &mut request_with(text));
            assert_eq!(outcome.decision, Decision::Allow, "{text}");
            assert!(outcome.counts.is_empty());
        }
        for text in [
            "192.0.2.7",
            "255.255.255.255",
            "2001:db8::1",
            "::1",
            "1:2:3:4:5:6:7::",
            "2001:db8:0:0:0:0:0:1",
            "::ffff:192.0.2.7",
            // A number after a sentence-ending dot is not a lost tail.
            "2001:db8::1.5 nodes",
            "host 2001:db8::1. 5 nodes",
        ] {
            let outcome = apply(&policy, &[0; 32], &mut request_with(text));
            assert_eq!(outcome.decision, Decision::Block, "{text}");
            assert_eq!(outcome.counts[&Kind::IpAddress], 1);
        }
    }

    #[test]
    fn allowlist_and_disabled_kinds_skip_matches() {
        let settings = |extra: &[(&str, Value)]| {
            let mut map: HashMap<String, Value> = HashMap::from([
                ("privacy_enabled".to_owned(), Value::Bool(true)),
                ("privacy_action".to_owned(), Value::String("redact".into())),
            ]);
            for (key, value) in extra {
                map.insert((*key).to_owned(), value.clone());
            }
            policy(&map).unwrap()
        };
        let key = placeholder_key(&[7; 32]);
        let allowed = settings(&[(
            "privacy_allowlist",
            serde_json::json!(["Example.com", "10.0.0.0/8", "203.0.113.9"]),
        )]);
        let mut request = request_with(
            "a@example.com b@corp.example.com c@other.com http://example.com/x http://10.1.2.3/ 10.0.0.5 203.0.113.9",
        );
        let outcome = apply(&allowed, &key, &mut request);
        assert_eq!(outcome.counts[&Kind::Email], 1, "{:?}", outcome.counts);
        assert_eq!(outcome.counts.get(&Kind::Url), None, "{:?}", outcome.counts);
        assert_eq!(
            outcome.counts.get(&Kind::IpAddress),
            None,
            "{:?}",
            outcome.counts
        );
        let every = settings(&[("privacy_kinds", serde_json::json!([]))]);
        let mut request = request_with("a@b.com 13812345678");
        let outcome = apply(&every, &key, &mut request);
        assert_eq!(
            outcome.counts.len(),
            2,
            "an empty list enables every category"
        );
        let url_only = settings(&[("privacy_kinds", serde_json::json!(["url"]))]);
        let mut request = request_with("a@b.com https://example.com/");
        let outcome = apply(&url_only, &key, &mut request);
        assert_eq!(outcome.counts.len(), 1);
        assert_eq!(outcome.counts[&Kind::Url], 1);
        let custom = settings(&[(
            "privacy_custom_rules",
            serde_json::json!([{"kind": "account", "pattern": r"(?i)ticket\s*#(?P<value>\d{6,})"}]),
        )]);
        let mut request = request_with("ticket #483920");
        let outcome = apply(&custom, &key, &mut request);
        assert_eq!(outcome.counts[&Kind::Account], 1);
        let placeholder = request.messages[0].text.strip_prefix("ticket #").unwrap();
        assert_eq!(placeholder, outcome.redactions[0].placeholder);
        assert_eq!(
            restore_text(&request.messages[0].text, &outcome.redactions),
            "ticket #483920"
        );
    }

    #[test]
    fn secrets_need_entropy_and_digits() {
        let settings = HashMap::from([
            ("privacy_enabled".to_owned(), Value::Bool(true)),
            (
                "privacy_kinds".to_owned(),
                serde_json::json!(["common_secret"]),
            ),
        ]);
        let policy = policy(&settings).unwrap();
        let key = placeholder_key(&[7; 32]);
        for text in [
            "api_key=YOUR_API_KEY_HERE",
            "token=process.env.API_KEY",
            "api_key: abcdefghijklmnop",
            "get_secret()",
        ] {
            let mut request = request_with(text);
            let outcome = apply(&policy, &key, &mut request);
            assert_eq!(outcome.decision, Decision::Allow, "{text}");
        }
        for text in [
            "api_key=7f3b9c2e1d8a4b60",
            "Authorization: Bearer 7f3b9c2e1d8a4b609ca1",
            "client_secret: 7f3b9c2e1d8a4b60",
        ] {
            let mut request = request_with(text);
            let outcome = apply(&policy, &key, &mut request);
            assert_eq!(outcome.decision, Decision::Redact, "{text}");
            assert!(!request.messages[0].text.contains("7f3b9c2e"), "{text}");
        }
    }

    #[test]
    fn login_passwords_in_english_and_chinese_prose_are_redacted_whole() {
        let policy = policy_with(Action::Redact);
        let key = placeholder_key(&[7; 32]);
        // Every sensitive value is replaced as a whole, so restoring the
        // text gives the original back exactly.
        for original in [
            "密码是 abc123，请登录",
            "账号 alice，密码：Tr0ub4dor&3！",
            "登录密码hunter2",
            "密码为 \"hunter2\"",
            "验证码：123456。",
            "password=Zq7Lm2Xv9Rt4Wb8N",
            "passphrase: 'correct horse battery'",
        ] {
            let mut request = request_with(original);
            let outcome = apply(&policy, &key, &mut request);
            assert_eq!(outcome.decision, Decision::Redact, "{original}");
            assert!(
                request.messages[0].text.contains("<common_secret_"),
                "{original} -> {}",
                request.messages[0].text
            );
            assert_eq!(
                restore_text(&request.messages[0].text, &outcome.redactions),
                original,
                "restored text differs"
            );
        }
        // Prose about a password, templates and code references carry no
        // value.
        for text in [
            "The password is not stored here",
            "修改密码后请重新登录",
            "password: ${DB_PASS}",
            "password: <enter yours>",
            "password = os.environ[\"PASS\"]",
            "password: changeme",
        ] {
            let mut request = request_with(text);
            let outcome = apply(&policy, &key, &mut request);
            assert_eq!(outcome.decision, Decision::Allow, "{text}");
        }
    }

    #[test]
    fn urls_keep_sentence_punctuation_out_of_the_span() {
        let policy = policy_with(Action::Redact);
        let key = placeholder_key(&[7; 32]);
        for original in [
            "登录 https://example.com/login，账号 alice",
            "访问https://example.com/login后告诉我",
            "See https://example.com/a?b=1, then reply.",
            "读 https://example.com/wiki/Foo_(bar) 这一页",
        ] {
            let mut request = request_with(original);
            let outcome = apply(&policy, &key, &mut request);
            assert_eq!(outcome.counts.get(&Kind::Url), Some(&1), "{original}");
            let restored = restore_text(&request.messages[0].text, &outcome.redactions);
            assert_eq!(restored, original);
            let url = outcome.redactions[0].value.as_str();
            assert!(
                url.starts_with("https://example.com/")
                    && !url.ends_with(['，', ',', '.', '后', ' ']),
                "{original} -> {url}"
            );
            // An address a tool call receives is the exact value.
            assert!(
                !request.messages[0].text.contains("example.com"),
                "{original}"
            );
        }
    }

    #[test]
    fn disabled_restore_keeps_placeholders_in_the_reply() {
        let settings = HashMap::from([
            ("privacy_enabled".to_owned(), Value::Bool(true)),
            ("privacy_restore".to_owned(), Value::Bool(false)),
        ]);
        let policy = policy(&settings).unwrap();
        let mut request = request_with("a@b.com");
        let outcome = apply(&policy, &placeholder_key(&[7; 32]), &mut request);
        assert_eq!(outcome.decision, Decision::Redact);
        assert!(outcome.redactions.is_empty());
    }

    #[test]
    fn builtin_spans_are_exact_next_to_cjk_and_punctuation() {
        let policy = policy_with(Action::Redact);
        let known = format!("AKIA{}", "A".repeat(16));
        let bearer = format!("Bearer {}", "0123456789abcdef".repeat(2));
        for (kind, sample, offset) in [
            (Kind::Email, "alice@example.com", 0),
            (Kind::CnMobile, "13800138000", 0),
            (Kind::IdCard, "11010519491231002X", 0),
            (Kind::Phone, "415-555-2671", 0),
            (Kind::Phone, "(415) 555-2671", 0),
            (Kind::Phone, "+1 (415) 555-2671", 0),
            (Kind::Phone, "+442079460018x123", 0),
            (Kind::Phone, "+14155552671x123", 0),
            (Kind::Phone, "+442079460018X12345", 0),
            (Kind::IpAddress, "10.0.0.1", 0),
            (Kind::IpAddress, "2001:db8::1", 0),
            (Kind::Account, "DE44500105175407324931", 0),
            (Kind::Account, "account:12345678", 0),
            (Kind::PaymentCard, "4111-1111-1111-1111", 0),
            (Kind::CommonSecret, known.as_str(), 0),
            (Kind::CommonSecret, bearer.as_str(), "Bearer ".len()),
        ] {
            for (before, after) in [
                ("前", "后"),
                ("は", "です"),
                ("은", "입니다"),
                ("（", "），"),
                ("", ""),
            ] {
                let text = format!("{before}{sample}{after}");
                let spans = detect(&policy, &text);
                assert_eq!(spans.len(), 1, "{kind:?} between {before} and {after}");
                assert_eq!(spans[0].kind, kind);
                assert_eq!(spans[0].start, before.len() + offset);
                assert_eq!(spans[0].end, before.len() + sample.len());
            }
        }
    }

    #[test]
    fn numeric_identifiers_next_to_a_dotted_number_are_still_detected() {
        let policy = policy_with(Action::Redact);
        // Account, phone and identity rules stop at digits only: a number glued
        // to a dotted figure is still personal data, not part of a decimal.
        for text in [
            "v3.13800138000",
            "x1.DE44500105175407324931",
            "n.11010519491231002X",
        ] {
            let spans = detect(&policy, text);
            assert_eq!(spans.len(), 1, "{text}");
        }
        // A payment card is not a slice of a longer dotted number.
        assert!(detect(&policy, "1.4111111111111111").is_empty());
    }
    #[test]
    fn fullwidth_digits_do_not_split_numeric_identifiers() {
        let policy = policy_with(Action::Redact);
        for number in [
            "13800138000",
            "110105199003071239",
            "4111111111111111",
            "10.0.0.1",
            "415-555-2671",
        ] {
            assert_eq!(detect(&policy, number).len(), 1, "{number}");
            for text in [
                format!("２{number}４"),
                format!("２{number}"),
                format!("{number}４"),
            ] {
                assert!(detect(&policy, &text).is_empty(), "{text}");
            }
        }
        assert!(detect(&policy, "前+442079460018x123４后").is_empty());
    }

    #[test]
    fn builtin_boundaries_do_not_extract_ascii_fragments() {
        let policy = policy_with(Action::Redact);
        let email = detect(&policy, "邮箱fooalice@example.com收");
        assert_eq!(email.len(), 1);
        assert_eq!(email[0].value, "fooalice@example.com");
        for text in [
            "x13800138000",
            "13800138000_",
            "1138001380001",
            "x11010519491231002X",
            "11010519491231002X9",
            // The #265 example has an invalid checksum (expected 9).
            "身份证110105199003071234",
            "x415-555-2671",
            "415-555-2671a",
            "415-555-26710",
            "+14155552671x",
            "前+442079460018x后",
            "前+442079460018abc后",
            "前+14155552671xabc后",
            "前+14155552671x123abc后",
            "+14155552671123456",
            "前+14155552671123456x123后",
            "x10.0.0.1",
            "10.0.0.1_",
            "12345.10.0.0.1",
            "10.0.0.1.23456",
            "xDE44500105175407324931",
            "_account:12345678",
            "account:12345678x",
            "x4111111111111111",
            "4111111111111111_",
            "41111111111111111111",
            "alice@example.com123",
            "package@1.2.3",
            "版本v1.2.3.4",
            "时间12:30",
            "2026-01-01T12:34:56Z",
        ] {
            assert!(detect(&policy, text).is_empty(), "{text}");
        }
        let known = format!("AKIA{}", "A".repeat(16));
        assert!(detect(&policy, &format!("x{known}")).is_empty());
        assert!(detect(&policy, &format!("{known}9")).is_empty());
        assert!(
            detect(
                &policy,
                &format!("xBearer {}", "0123456789abcdef".repeat(2))
            )
            .is_empty()
        );
    }

    #[test]
    fn validator_rejects_false_positives() {
        assert!(valid_payment_card("4111-1111-1111-1111"));
        assert!(valid_payment_card("4111 1111 1111 1111"));
        assert!(!valid_payment_card("4111-1111-1111-1112"));
        assert!(!valid_payment_card("41111111111111111111"));
        assert!(!valid_payment_card("4111 11 1111 1111 1111"));
        assert!(decimal_digits("a1b2") == b"12");
        assert!(valid_id_card("11010519491231002X"));
        assert!(!valid_id_card("110105194912310021"));
        assert!(valid_iban("DE44 5001 0517 5407 3249 31"));
        assert!(!valid_iban("DE44 5001 0517 5407 3249 32"));
        assert!(!valid_iban("GB82 WEST 1234 5698 7654 33"));
        assert_eq!(
            url_host("https://user:pw@example.com:8443/a?b"),
            Some("example.com")
        );
        assert_eq!(url_host("https://example.com.:8443/a"), Some("example.com"));
        assert_eq!(url_host("http://[::1]:5000/x"), Some("::1"));
        assert_eq!(url_host("https://example.com"), Some("example.com"));
        assert_eq!(url_host("ftp://example.com"), None);
    }

    #[test]
    fn restorer_joins_placeholders_split_across_frames() {
        let policy = policy_with(Action::Redact);
        let key = placeholder_key(&[7; 32]);
        let mut request = request_with("a@b.com 1.2.3.4");
        let redactions = apply(&policy, &key, &mut request).redactions;
        let placeholder = redactions[0].placeholder.clone();
        // Split the placeholder across frames, including a split right after
        // the opening angle bracket.
        let text = format!("send to {placeholder} today");
        let split = text.find('<').unwrap() + 1;
        let mut restorer = Restorer::new(&redactions).unwrap();
        let mut out = String::new();
        for delta in [
            &text[..split],
            &text[split..split + 12],
            &text[split + 12..],
        ] {
            for event in restorer.restore_event(StreamEvent::Delta(delta.to_owned())) {
                let StreamEvent::Delta(delta) = event else {
                    panic!("unexpected {event:?}");
                };
                out.push_str(&delta);
            }
        }
        for event in restorer.finish() {
            let StreamEvent::Delta(tail) = event else {
                panic!("unexpected {event:?}");
            };
            out.push_str(&tail);
        }
        assert_eq!(out, "send to a@b.com today");
    }

    #[test]
    fn stream_restores_a_complete_short_placeholder_before_the_tool_call() {
        let mut request = request_with("a@b.com 192.0.2.7");
        let redactions = apply(&policy_with(Action::Redact), &[0; 32], &mut request).redactions;
        let email = &redactions[0].placeholder;
        assert!(email.len() < redactions[1].placeholder.len());
        let mut restorer = Restorer::new(&redactions).unwrap();
        let call = [
            StreamEvent::ToolCallStart {
                index: 0,
                id: "call".into(),
                name: "lookup".into(),
            },
            StreamEvent::ToolCallDelta {
                index: 0,
                arguments: "{}".into(),
            },
            StreamEvent::ToolCallEnd { index: 0 },
        ];
        let mut events = restorer.restore_event(StreamEvent::Delta(format!("ok {email}")));
        for event in &call {
            events.extend(restorer.restore_event(event.clone()));
        }
        events.extend(restorer.finish());
        let mut expected = vec![StreamEvent::Delta("ok a@b.com".into())];
        expected.extend(call);
        assert_eq!(events, expected);

        // The last fragment must release the email even without another event.
        for split in 1..email.len() {
            let prefix = StreamEvent::Delta(email[..split].into());
            assert!(restorer.restore_event(prefix).is_empty());
            let suffix = StreamEvent::Delta(email[split..].into());
            assert_eq!(
                restorer.restore_event(suffix),
                vec![StreamEvent::Delta("a@b.com".into())]
            );
        }
    }

    #[test]
    fn stream_releases_literal_text_tails_before_tool_blocks() {
        let mut request = request_with("a@b.com");
        let redactions = apply(&policy_with(Action::Redact), &[0; 32], &mut request).redactions;
        for call in [
            StreamEvent::ToolCallStart {
                index: 0,
                id: "call".into(),
                name: "lookup".into(),
            },
            StreamEvent::Content(ContentBlock::ToolCall {
                id: "call".into(),
                name: "lookup".into(),
                arguments: "{}".into(),
            }),
        ] {
            let mut restorer = Restorer::new(&redactions).unwrap();
            let tail = StreamEvent::Content(ContentBlock::Text("<".into()));
            assert!(restorer.restore_event(tail).is_empty());
            assert_eq!(
                restorer.restore_event(call.clone()),
                vec![StreamEvent::Delta("<".into()), call]
            );
            assert!(restorer.finish().is_empty());
        }
    }

    #[test]
    fn contextual_prompt_matches_are_counted_once_across_projections() {
        use serde_json::json;
        let original = json!({
            "instructions":"标记=",
            "input":[
                {"role":"system","content":"north"},
                {"role":"developer","content":[
                    {"type":"input_text","text":"标记="},
                    {"type":"input_text","text":"south"}
                ]}
            ]
        });
        for action in [Action::Warn, Action::Block, Action::Redact] {
            let mut policy = policy_with(action);
            policy.specs = vec![
                Spec::new(Kind::Email, r"标记=\s*(?P<value>north|south)", None, None).unwrap(),
            ];
            let mut body = original.clone();
            let outcome = apply_persistent(&policy, &[7; 32], &mut body);
            assert_eq!(outcome.decision, decision_of(action));
            assert_eq!(outcome.counts, BTreeMap::from([(Kind::Email, 2)]));
            if action == Action::Redact {
                assert_eq!(outcome.redactions.len(), 2);
                assert!(!body.to_string().contains("north"));
                assert!(!body.to_string().contains("south"));
            } else {
                assert_eq!(body, original);
            }
        }
    }

    #[test]
    fn persistent_privacy_protects_native_only_fields_even_without_restoration() {
        let mut policy = policy_with(Action::Redact);
        policy.restore = false;
        let mut body = serde_json::json!({
            "input":[{"type":"reasoning","encrypted_content":"sealed"}],
            "tools":[{"type":"clock","note":"a@b.com"}],
            "user":"a@b.com"
        });
        let outcome = apply_persistent(&policy, &[7; 32], &mut body);
        assert_eq!(outcome.decision, Decision::Redact);
        assert_eq!(outcome.counts[&Kind::Email], 2);
        assert!(outcome.redactions.is_empty());
        assert_eq!(body["input"][0]["encrypted_content"], "sealed");
        assert_eq!(body["user"], body["tools"][0]["note"]);
        assert!(body["user"].as_str().unwrap().starts_with("<email_"));
    }

    #[test]
    fn persistent_privacy_blocks_matches_that_cannot_be_rewritten_safely() {
        let policy = policy_with(Action::Redact);
        for mut body in [
            serde_json::json!({"input":[{"type":"reasoning","encrypted_content":"a@b.com"}]}),
            serde_json::json!({"tools":[{"parameters":{"properties":{"a@b.com":{}}}}]}),
            serde_json::json!({"input":[{"number":13800138000_i64}]}),
            serde_json::json!({"input":[{"type":"function_call_output","call_id":"c",
                "output":[{"type":"input_text","text":"a@"},{"type":"input_text","text":"b.com"}]}]}),
        ] {
            let original = body.clone();
            let outcome = apply_persistent(&policy, &[7; 32], &mut body);
            assert_eq!(outcome.decision, Decision::Block);
            assert_eq!(body, original);
        }
    }

    #[test]
    fn persistent_privacy_preserves_unmatched_media_references_verbatim() {
        use serde_json::json;
        let mut body = json!({"input":[{"role":"user","content":[
            {"type":"input_image","image_url":"https://cdn.example.org/a%2Fb.png?size=L"},
            {"type":"input_file","file_url":"https://cdn.example.org/a%20b.pdf"},
            {"type":"input_file","file_id":"file-AbCd"},
            {"type":"input_image","file_id":"file-XyZ"}
        ]}]});
        let original = body.clone();
        for action in [Action::Redact, Action::Block] {
            let mut policy = policy_with(action);
            policy.allowlist = Allowlist::from_settings(Some(&json!(["cdn.example.org"])));
            let outcome = apply_persistent(&policy, &Default::default(), &mut body);
            assert_eq!(outcome.decision, Decision::Allow);
            assert_eq!(body, original);
        }
    }

    #[test]
    fn persistent_privacy_checks_decoded_arguments_and_preserves_json_literals() {
        use serde_json::json;
        let policy = policy_with(Action::Redact);
        let raw = r#"{ "items": [1e400,"a\u0040b.com",true,null,1.2300], "n":42, "n":43 }"#;
        let mut body = json!({"type":"function_call","arguments":raw});
        let outcome = apply_persistent(&policy, &[7; 32], &mut body);
        assert_eq!(outcome.decision, Decision::Redact);
        assert_eq!(outcome.counts, BTreeMap::from([(Kind::Email, 1)]));
        let replacement = &outcome.redactions[0].placeholder;
        assert_eq!(body["arguments"], raw.replace(r"a\u0040b.com", replacement));
        serde_json::from_str::<serde::de::IgnoredAny>(body["arguments"].as_str().unwrap()).unwrap();

        for raw in [
            r#"{"nested":[{"a\u0040b.com":1}]}"#,
            r#"{"n":13800138000}"#,
            r#"{"to":"a@b.com""#,
            r#"{"url":" DATA:text/plain,a@b.com"}"#,
        ] {
            let mut body = json!({"type":"function_call","arguments":raw});
            let outcome = apply_persistent(&policy, &[7; 32], &mut body);
            assert_eq!(outcome.decision, Decision::Block);
            assert_eq!(body["arguments"], raw);
            assert!(outcome.redactions.is_empty());
        }
    }

    #[test]
    fn decoded_tool_arguments_stay_a_json_document() {
        use serde_json::json;
        let call = |arguments: &str| {
            crate::protocol::Message::with_content(
                Role::Assistant,
                vec![ContentBlock::ToolCall {
                    id: "c".into(),
                    name: "send".into(),
                    arguments: arguments.into(),
                }],
            )
        };
        let policy = policy_with(Action::Redact);
        let key = placeholder_key(&[7; 32]);

        // A match in a string value is rewritten in place; every other
        // field, its spelling included, survives for the protocol encoder.
        let original = json!({"to":"a@b.com","mobile":"13800138000","retry":true,"n":1.2300});
        let mut request = ChatRequest {
            messages: vec![call(
                r#"{"to":"a@b.com","mobile":"13800138000","retry":true,"n":1.2300}"#,
            )],
            ..ChatRequest::default()
        };
        let outcome = apply(&policy, &key, &mut request);
        assert_eq!(outcome.decision, Decision::Redact);
        assert_eq!(
            outcome.counts,
            BTreeMap::from([(Kind::Email, 1), (Kind::CnMobile, 1)])
        );
        let ContentBlock::ToolCall { arguments, .. } = &request.messages[0].content[0] else {
            panic!("missing tool call");
        };
        let sent: Value = serde_json::from_str(arguments).unwrap();
        assert!(sent["to"].as_str().unwrap().starts_with("<email_"));
        assert!(sent["mobile"].as_str().unwrap().starts_with("<cn_mobile_"));
        assert_eq!(sent["retry"], true);
        assert!(arguments.contains("\"n\":1.2300"), "{arguments}");
        // The reply's call carries the placeholders back inside its string
        // values; restoring them rebuilds the original document.
        let mut response = ChatResponse::from_content(
            "r".into(),
            "m".into(),
            vec![ContentBlock::ToolCall {
                id: "c".into(),
                name: "send".into(),
                arguments: arguments.clone(),
            }],
            crate::protocol::FinishReason::ToolUse,
            1,
            1,
        );
        restore_response(&mut response, &outcome.redactions);
        let ContentBlock::ToolCall { arguments, .. } = &response.content[0] else {
            panic!("missing tool call");
        };
        assert_eq!(serde_json::from_str::<Value>(arguments).unwrap(), original);

        // A value that needs JSON escaping round-trips as the same string.
        let rules = json!([{"kind":"account", "pattern":regex::escape("lab\\tester")}]);
        validate_setting("privacy_custom_rules", &rules).unwrap();
        let custom = super::policy(&HashMap::from([
            ("privacy_enabled".into(), json!(true)),
            ("privacy_custom_rules".into(), rules),
        ]))
        .unwrap();
        let original = json!({"path":"lab\\tester"});
        let mut request = ChatRequest {
            messages: vec![call(&original.to_string())],
            ..ChatRequest::default()
        };
        let outcome = apply(&custom, &key, &mut request);
        assert_eq!(outcome.decision, Decision::Redact);
        let ContentBlock::ToolCall { arguments, .. } = &request.messages[0].content[0] else {
            panic!("missing tool call");
        };
        let sent = arguments.clone();
        assert!(sent.contains(r#""path":"<account_"#), "{sent}");
        let mut response = ChatResponse::from_content(
            "r".into(),
            "m".into(),
            vec![ContentBlock::ToolCall {
                id: "c".into(),
                name: "send".into(),
                arguments: sent,
            }],
            crate::protocol::FinishReason::ToolUse,
            1,
            1,
        );
        restore_response(&mut response, &outcome.redactions);
        let ContentBlock::ToolCall { arguments, .. } = &response.content[0] else {
            panic!("missing tool call");
        };
        assert_eq!(serde_json::from_str::<Value>(arguments).unwrap(), original);

        // A login password matches only behind its key. A call replayed by
        // the client carries it as a JSON value: that value is rewritten in
        // place and the key and the other fields stay readable.
        let original =
            json!({"account":"alice","password":"hunter2","website":"https://example.com/login"});
        let mut request = ChatRequest {
            messages: vec![call(&original.to_string())],
            ..ChatRequest::default()
        };
        let outcome = apply(&policy, &key, &mut request);
        assert_eq!(outcome.decision, Decision::Redact);
        assert_eq!(
            outcome.counts,
            BTreeMap::from([(Kind::CommonSecret, 1), (Kind::Url, 1)])
        );
        let ContentBlock::ToolCall { arguments, .. } = &request.messages[0].content[0] else {
            panic!("missing tool call");
        };
        let sent: Value = serde_json::from_str(arguments).unwrap();
        assert_eq!(sent["account"], "alice");
        let password = outcome
            .redactions
            .iter()
            .find(|redaction| redaction.value == "hunter2")
            .unwrap();
        assert_eq!(
            sent["password"].as_str(),
            Some(password.placeholder.as_str())
        );
        assert!(sent["website"].as_str().unwrap().starts_with("<url_"));
        let mut response = ChatResponse::from_content(
            "r".into(),
            "m".into(),
            vec![ContentBlock::ToolCall {
                id: "c".into(),
                name: "login".into(),
                arguments: arguments.clone(),
            }],
            crate::protocol::FinishReason::ToolUse,
            1,
            1,
        );
        restore_response(&mut response, &outcome.redactions);
        let ContentBlock::ToolCall { arguments, .. } = &response.content[0] else {
            panic!("missing tool call");
        };
        assert_eq!(serde_json::from_str::<Value>(arguments).unwrap(), original);

        // A number, a key or a broken document cannot take a placeholder:
        // the request fails closed instead of reaching the model as one
        // opaque value with its fields gone.
        for raw in [
            r#"{"mobile":13800138000,"retry":true}"#,
            r#"{"13800138000":1}"#,
            r#"{"to":"a@b.com""#,
        ] {
            let mut request = ChatRequest {
                messages: vec![call(raw)],
                ..ChatRequest::default()
            };
            let outcome = apply(&policy_with(Action::Redact), &key, &mut request);
            assert_eq!(outcome.decision, Decision::Block, "{raw}");
            assert!(outcome.redactions.is_empty(), "{raw}");
            let ContentBlock::ToolCall { arguments, .. } = &request.messages[0].content[0] else {
                panic!("missing tool call");
            };
            assert_eq!(arguments, raw);
        }

        // An empty document carries nothing to look at.
        for raw in ["", "  "] {
            let mut request = ChatRequest {
                messages: vec![call(raw)],
                ..ChatRequest::default()
            };
            assert_eq!(
                apply(&policy_with(Action::Redact), &key, &mut request).decision,
                Decision::Allow
            );
            let ContentBlock::ToolCall { arguments, .. } = &request.messages[0].content[0] else {
                panic!("missing tool call");
            };
            assert_eq!(arguments, raw);
        }
    }

    #[test]
    fn restores_responses_reasoning_separately_from_answer_text() {
        let mut request = request_with("a@b.com");
        let redactions = apply(&policy_with(Action::Redact), &[7; 32], &mut request).redactions;
        let (head, tail) = redactions[0].placeholder.split_at(5);
        let reasoning =
            |text: &str| StreamEvent::Content(ContentBlock::OpenAIReasoning(text.into()));
        let mut restorer = Restorer::new(&redactions).unwrap();
        assert!(restorer.restore_event(reasoning(head)).is_empty());
        assert_eq!(
            restorer.restore_event(StreamEvent::Delta("answer".into())),
            vec![StreamEvent::Delta("answer".into())],
        );
        assert_eq!(
            restorer.restore_event(reasoning(tail)),
            vec![reasoning("a@b.com")]
        );
        assert!(restorer.restore_event(reasoning(head)).is_empty());
        assert_eq!(restorer.finish(), vec![reasoning(head)]);

        // A complete placeholder shorter than another mapping can be held
        // until the terminal frame too.
        let mut request = request_with("a@b.com 10.0.0.1");
        let redactions = apply(&policy_with(Action::Redact), &[7; 32], &mut request).redactions;
        let mut restorer = Restorer::new(&redactions).unwrap();
        let mut events = restorer.restore_event(reasoning(&redactions[0].placeholder));
        events.extend(restorer.finish());
        assert_eq!(events, vec![reasoning("a@b.com")]);
    }

    #[test]
    fn restorer_releases_argument_tails_before_the_call_ends() {
        let policy = policy_with(Action::Redact);
        let key = placeholder_key(&[7; 32]);
        let mut request = request_with("a@b.com");
        let redactions = apply(&policy, &key, &mut request).redactions;
        let placeholder = &redactions[0].placeholder;
        // The call's arguments arrive as deltas whose last one ends in the
        // opening bracket of a possible placeholder.
        let mut restorer = Restorer::new(&redactions).unwrap();
        let first = restorer.restore_event(StreamEvent::ToolCallDelta {
            index: 0,
            arguments: format!("{{\"to\":\"{placeholder}\"}}"),
        });
        assert_eq!(
            first,
            vec![StreamEvent::ToolCallDelta {
                index: 0,
                arguments: "{\"to\":\"a@b.com\"}".into()
            }]
        );
        let held = restorer.restore_event(StreamEvent::ToolCallDelta {
            index: 0,
            arguments: "{\"q\":\"<".into(),
        });
        // The text before the bracket goes out; only the bracket waits.
        assert_eq!(
            held,
            vec![StreamEvent::ToolCallDelta {
                index: 0,
                arguments: "{\"q\":\"".into()
            }]
        );
        assert_eq!(
            restorer.restore_event(StreamEvent::ToolCallEnd { index: 0 }),
            vec![
                StreamEvent::ToolCallDelta {
                    index: 0,
                    arguments: "<".into()
                },
                StreamEvent::ToolCallEnd { index: 0 },
            ]
        );
        assert!(restorer.finish().is_empty());
    }

    #[test]
    fn restorer_holds_only_a_real_placeholder_prefix() {
        let redactions = vec![Redaction {
            placeholder: "<email_0123456789abcdef>".into(),
            value: "a@b.com".into(),
        }];
        let mut restorer = Restorer::new(&redactions).unwrap();
        // A bare angle bracket is held back until the next frame proves it
        // is not a placeholder.
        assert!(
            restorer
                .restore_event(StreamEvent::Delta("<".into()))
                .is_empty()
        );
        assert_eq!(
            restorer.restore_event(StreamEvent::Delta("b>".into())),
            vec![StreamEvent::Delta("<b>".into())]
        );
        // Text without a bracket goes straight through.
        assert_eq!(
            restorer.restore_event(StreamEvent::Delta("hello".into())),
            vec![StreamEvent::Delta("hello".into())]
        );
    }

    #[test]
    fn escaped_tool_arguments_round_trip_in_complete_calls_and_four_byte_deltas() {
        use serde_json::json;
        let label = "tag \"first\"\\path\nsecond";
        let rules = json!([{"kind":"account", "pattern":regex::escape(label)}]);
        validate_setting("privacy_custom_rules", &rules).unwrap();
        let policy = policy(&HashMap::from([
            ("privacy_enabled".into(), json!(true)),
            ("privacy_custom_rules".into(), rules),
        ]))
        .unwrap();
        let original = json!({"label":label,"to":"alice@example.com"});
        let mut item = json!({"type":"function_call","arguments":original.to_string()});
        let outcome = apply_persistent(&policy, &Default::default(), &mut item);
        assert_eq!(outcome.decision, Decision::Redact);
        let arguments = item["arguments"].as_str().unwrap().to_owned();
        let sent: Value = serde_json::from_str(&arguments).unwrap();
        let placeholder = sent["label"].as_str().unwrap();
        assert!(placeholder.starts_with("<account_"));
        assert!(sent["to"].as_str().unwrap().starts_with("<email_"));

        let call = ContentBlock::ToolCall {
            id: "c".into(),
            name: "send".into(),
            arguments: arguments.clone(),
        };
        let mut response = ChatResponse::from_content(
            "r".into(),
            "m".into(),
            vec![ContentBlock::Text(placeholder.into()), call.clone()],
            crate::protocol::FinishReason::ToolUse,
            1,
            1,
        );
        response.native_responses_output = Some(vec![item]);
        restore_response(&mut response, &outcome.redactions);
        assert_eq!(response.text, label);
        let check = |raw: &str| assert_eq!(serde_json::from_str::<Value>(raw).unwrap(), original);
        let ContentBlock::ToolCall {
            arguments: complete,
            ..
        } = &response.content[1]
        else {
            panic!("missing tool call");
        };
        check(complete);
        let output = response.native_responses_output.unwrap();
        check(output[0]["arguments"].as_str().unwrap());

        let mut restorer = Restorer::new(&outcome.redactions).unwrap();
        assert_eq!(
            restorer.restore_event(StreamEvent::Content(call)),
            vec![StreamEvent::Content(response.content[1].clone())]
        );
        let mut restored = String::new();
        for chunk in arguments.as_bytes().chunks(4) {
            for event in restorer.restore_event(StreamEvent::ToolCallDelta {
                index: 0,
                arguments: std::str::from_utf8(chunk).unwrap().into(),
            }) {
                let StreamEvent::ToolCallDelta {
                    index: 0,
                    arguments,
                } = event
                else {
                    panic!("unexpected tool call event");
                };
                restored.push_str(&arguments);
            }
        }
        assert_eq!(
            restorer.restore_event(StreamEvent::ToolCallEnd { index: 0 }),
            vec![StreamEvent::ToolCallEnd { index: 0 }]
        );
        assert!(restorer.finish().is_empty());
        check(&restored);
    }

    #[test]
    fn restore_response_handles_text_arguments_and_native_output() {
        let redactions = vec![Redaction {
            placeholder: "<email_0123456789abcdef>".into(),
            value: "a@b.com".into(),
        }];
        let mut response = ChatResponse::from_content(
            "r".into(),
            "m".into(),
            vec![
                ContentBlock::Text("reply <email_0123456789abcdef>".into()),
                ContentBlock::ToolCall {
                    id: "c".into(),
                    name: "send".into(),
                    arguments: "{\"to\":\"<email_0123456789abcdef>\"}".into(),
                },
                ContentBlock::OpenAIReasoning("think <email_0123456789abcdef>".into()),
            ],
            crate::protocol::FinishReason::ToolUse,
            1,
            1,
        );
        response.native_responses_output = Some(vec![serde_json::json!({
            "type": "message",
            "content": [
                {"type": "output_text", "text": "hi <email_0123456789abcdef>"},
                {"type": "refusal", "refusal": "no <email_0123456789abcdef>"}
            ]
        })]);
        restore_response(&mut response, &redactions);
        assert_eq!(response.text, "reply a@b.com");
        let ContentBlock::ToolCall { arguments, .. } = &response.content[1] else {
            panic!("tool call");
        };
        assert_eq!(arguments, "{\"to\":\"a@b.com\"}");
        assert_eq!(
            response.content[2],
            ContentBlock::OpenAIReasoning("think a@b.com".into())
        );
        let items = response.native_responses_output.unwrap();
        assert_eq!(items[0]["content"][0]["text"], "hi a@b.com");
        assert_eq!(items[0]["content"][1]["refusal"], "no a@b.com");
    }
}
