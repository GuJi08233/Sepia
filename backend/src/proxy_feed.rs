//! Subscription feeds for proxy pools.
//!
//! The gateway consumes two kinds of nodes: plain proxies reqwest can speak
//! directly (`http`, `https`, `socks5`, `socks5h`) and airport tunnel protocols
//! (`vmess`, `vless`, `trojan`, `ss`). Tunnel nodes carry a sing-box outbound
//! spec; the tunnel supervisor runs a local sing-box sidecar that exposes one
//! loopback SOCKS inlet per node, so the pool/health/round-robin machinery is
//! reused unchanged.
//!
//! Supported feed shapes: raw URI list, v2ray base64 list, Clash YAML
//! (`proxies:`), SIP008 JSON (Shadowsocks). `auto` sniffs the body. Parsing is
//! pure: no network, no storage.

use base64::Engine;
use serde::Deserialize;
use serde_json::{Value, json};

/// Tunnel protocols served through the local sing-box sidecar.
pub const TUNNEL_SCHEMES: &[&str] = &["vmess", "vless", "trojan", "ss"];

/// One node extracted from a feed. Credentials are decoded (percent-decoding
/// applied) and stored encrypted by the caller. Tunnel nodes additionally
/// carry a complete sing-box outbound object (tag filled in by the caller).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FeedNode {
    pub scheme: String,
    pub host: String,
    pub port: i64,
    pub username: String,
    pub password: String,
    /// sing-box outbound spec for tunnel nodes; `None` for plain proxies.
    pub tunnel: Option<Value>,
}

impl FeedNode {
    /// Merge identity: two nodes describing the same endpoint and account are
    /// the same entry, so a refresh keeps its id and health state. Tunnel
    /// credentials live inside the spec (not `username`), so the spec hash
    /// joins the identity — a rotated uuid/password becomes a new node.
    pub fn identity(&self) -> (String, String, i64, String) {
        let account = match &self.tunnel {
            Some(spec) => {
                use sha2::{Digest, Sha256};
                hex::encode(Sha256::digest(spec.to_string().as_bytes()))
            }
            None => self.username.clone(),
        };
        (self.scheme.clone(), self.host.clone(), self.port, account)
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Feed {
    pub nodes: Vec<FeedNode>,
    /// Nodes the gateway cannot consume (unsupported protocols, malformed lines).
    pub skipped: usize,
}

pub const FORMATS: &[&str] = &["auto", "raw", "v2ray", "clash", "sip008"];

pub fn validate_format(format: &str) -> Result<(), String> {
    if FORMATS.contains(&format) {
        Ok(())
    } else {
        Err("subscription format must be auto, raw, v2ray, clash or sip008".into())
    }
}

/// Parse a subscription body. `format` is one of [`FORMATS`]; an unknown
/// format is rejected rather than silently treated as raw.
pub fn parse_feed(format: &str, body: &str) -> Result<Feed, String> {
    validate_format(format)?;
    let trimmed = body.trim();
    if trimmed.is_empty() {
        return Err("subscription body is empty".into());
    }
    match format {
        "raw" => Ok(parse_lines(trimmed)),
        "v2ray" => Ok(parse_lines(&decode_base64(trimmed)?)),
        "clash" => parse_clash(trimmed),
        "sip008" => parse_sip008(trimmed),
        _ => parse_auto(trimmed),
    }
}

fn untrimmed_feed_lines(body: &str) -> impl Iterator<Item = &str> {
    body.lines().filter(|line| {
        let line = line.trim_start();
        !line.is_empty() && !line.starts_with(['#', ';'])
    })
}

fn feed_lines(body: &str) -> impl Iterator<Item = &str> {
    untrimmed_feed_lines(body).map(str::trim)
}

fn has_uri_scheme(line: &str) -> bool {
    line.split_once("://").is_some_and(|(scheme, _)| {
        scheme.starts_with(|c: char| c.is_ascii_alphabetic())
            && scheme
                .chars()
                .all(|c| c.is_ascii_alphanumeric() || matches!(c, '+' | '-' | '.'))
    })
}

// A YAML node may have an anchor and a tag in either order.
fn yaml_node_content(mut value: &str) -> &str {
    while value.starts_with(['&', '!']) {
        let Some((_, rest)) = value.split_once(char::is_whitespace) else {
            return "";
        };
        value = rest.trim_start();
    }
    value
}

// The opening quote has been consumed. Only a double-quoted scalar has
// backslash escapes. Inside single quotes YAML escapes a quote by doubling it.
fn skip_quoted_scalar(quote: char, chars: &mut std::iter::Peekable<std::str::Chars<'_>>) -> bool {
    while let Some(ch) = chars.next() {
        match (quote, ch) {
            ('"', '\\') => {
                chars.next();
            }
            ('\'', '\'') if chars.next_if_eq(&'\'').is_some() => {}
            _ if ch == quote => return true,
            _ => {}
        }
    }
    false
}

fn starts_multiline_scalar(value: &str) -> bool {
    // A URI list can only contain self-contained rows. If the quote stays
    // open at the line break, leave all continuations to the YAML parser.
    let mut chars = value.chars().peekable();
    if let Some(quote @ ('\'' | '"')) = chars.next() {
        return !skip_quoted_scalar(quote, &mut chars);
    }
    let Some(rest) = value.strip_prefix(['|', '>']) else {
        return false;
    };
    // Only a chomping indicator and an indentation digit may precede a
    // comment. A fragment label like "#speed: >100Mbps" is still a URI.
    let flags = rest
        .split_once('#')
        .map_or(rest, |(flags, _)| flags)
        .trim_end();
    matches!(
        flags.as_bytes(),
        [] | [b'+' | b'-' | b'1'..=b'9'] | [b'+' | b'-', b'1'..=b'9'] | [b'1'..=b'9', b'+' | b'-']
    )
}

// A YAML separator precedes whitespace or the end of the line, unlike
// the colons in URI schemes, ports and IPv6 addresses.
fn mapping_parts(line: &str) -> Option<(&str, &str)> {
    line.match_indices(':').find_map(|(i, _)| {
        let rest = &line[i + 1..];
        (rest.is_empty() || rest.starts_with(char::is_whitespace))
            .then(|| (&line[..i], rest.trim()))
    })
}

fn is_fragment_label(key: &str, value: &str) -> bool {
    if !key.contains('#') || value.is_empty() {
        return false;
    }
    let content = yaml_node_content(value);
    // Region labels are text, including punctuation such as "[#1]". The
    // brackets must balance on this row, before any trailing description.
    if let Some(label) = content.strip_prefix('[') {
        let mut depth = 0usize;
        let mut chars = label.chars().peekable();
        let mut previous = '[';
        while let Some(ch) = chars.next() {
            match ch {
                // Quotes can start a flow item, but an apostrophe within a
                // plain label (e.g. O'Hare) is just part of the text.
                '"' | '\'' if matches!(previous, '[' | ',' | ':') || previous.is_whitespace() => {
                    if !skip_quoted_scalar(ch, &mut chars) {
                        return false;
                    }
                }
                '[' => depth += 1,
                ']' if depth == 0 => return true,
                ']' => depth -= 1,
                '{' => return false,
                // A bracket in a YAML comment cannot close the sequence.
                '#' if previous.is_whitespace() => return false,
                _ => {}
            }
            previous = ch;
        }
        return false;
    }
    !content.starts_with(['#', '{']) && !starts_multiline_scalar(content)
}

// Explicit keys, sequence items and flow nodes can enclose a URL without
// a mapping separator. A tag or anchor may be on its own line.
fn is_yaml_indicator(line: &str) -> bool {
    let node = yaml_node_content(line);
    matches!(
        node.split_whitespace().next(),
        None | Some("---" | "..." | "?" | ":" | "-")
    ) || node.starts_with(['#', '{', '[', '}', ']'])
        || starts_multiline_scalar(node)
}

fn is_nested_metadata<'a>(
    header: &str,
    rows: &mut std::iter::Peekable<impl Iterator<Item = &'a str>>,
) -> bool {
    // Validate the entire indented block in isolation. YAML handles quoted
    // keys (including embedded colons) and rejects unfinished collections.
    let mut block = header.to_owned();
    while let Some(child) = rows.next_if(|row| row.starts_with(char::is_whitespace)) {
        let line = child.trim();
        // parse_lines trims every row, so even a nested URI would be imported.
        if has_uri_scheme(line) || is_yaml_indicator(line) {
            return false;
        }
        block.push('\n');
        block.push_str(child);
    }
    serde_yaml::from_str::<serde_yaml::Mapping>(&block).is_ok_and(|map| {
        map.len() == 1
            && !map.contains_key("proxies")
            && map.values().all(serde_yaml::Value::is_mapping)
    })
}

fn is_uri_list(body: &str) -> bool {
    if !body.contains("://") {
        return false;
    }
    let mut rows = untrimmed_feed_lines(body).peekable();
    let mut bare_uri = false;
    let mut fragment_label = false;
    let mut nested_metadata = false;
    let mut placeholder = None;
    while let Some(row) = rows.next() {
        let line = row.trim();
        let uri = has_uri_scheme(line);
        if !uri && is_yaml_indicator(line) {
            return false;
        }
        // Sequence parents were excluded above. Only a mapping can now
        // introduce children. Whitespace between ordinary URI rows is padding.
        let mapping = mapping_parts(line);
        if mapping.is_some()
            && rows
                .peek()
                .is_some_and(|row| row.starts_with(char::is_whitespace))
        {
            if uri || !is_nested_metadata(line, &mut rows) {
                return false;
            }
            nested_metadata = true;
            continue;
        }

        // A bare URL is evidence for the list, never an early exit past YAML.
        match (uri, mapping) {
            (true, None) => bare_uri = true,
            (true, Some((key, value))) if is_fragment_label(key, value) => fragment_label = true,
            (false, Some((_, "[]"))) if placeholder.is_none() => placeholder = Some(line),
            (false, None) => {} // Let parse_lines count malformed rows.
            _ => return false,
        }
    }
    // Nested metadata requires a standalone URI. An empty-list placeholder
    // must repeat an actual fragment, even when another URL is present.
    (bare_uri || (fragment_label && !nested_metadata))
        && placeholder.is_none_or(|key| {
            feed_lines(body).any(|line| {
                has_uri_scheme(line) && line.split_once('#').is_some_and(|(_, label)| label == key)
            })
        })
}

fn parse_auto(body: &str) -> Result<Feed, String> {
    const INVALID: &str = "invalid subscription document";
    let body = body.trim_start_matches('\u{feff}');
    let first = feed_lines(body).next().unwrap_or_default();
    let flow = first.starts_with(['{', '[']);
    if flow {
        // JSON is also YAML. A valid SIP008 list takes precedence over Clash.
        if let Ok(value) = serde_json::from_str::<Value>(body) {
            if value.is_array() || value.get("servers").is_some_and(Value::is_array) {
                return feed_from_sip008(&value);
            }
            if value.get("proxies").is_some_and(Value::is_array) {
                let document =
                    serde_json::from_value(value).map_err(|_| "invalid clash subscription")?;
                return feed_from_clash(document);
            }
            return Err(INVALID.into());
        }
    } else {
        // Keep fragments intact and let parse_lines account for malformed rows.
        if is_uri_list(body) {
            return Ok(parse_lines(body));
        }
        if let Ok(decoded) = decode_base64(body) {
            let decoded = decoded.trim_start_matches('\u{feff}');
            if is_uri_list(decoded) {
                return Ok(parse_lines(decoded));
            }
        }
    }

    let yaml: serde_yaml::Value = serde_yaml::from_str(body).map_err(|_| INVALID)?;
    if let Some(proxies) = yaml.get("proxies") {
        if !proxies.is_sequence() {
            return Err("invalid clash subscription".into());
        }
        let document = serde_yaml::from_value(yaml).map_err(|_| "invalid clash subscription")?;
        return feed_from_clash(document);
    }
    if flow || yaml.is_mapping() || yaml.is_sequence() {
        return Err(INVALID.into());
    }
    // No standalone URI was found. Preserve the raw skipped count without
    // interpreting the contents of a multiline scalar as feed rows.
    Ok(Feed {
        skipped: feed_lines(body).count(),
        ..Feed::default()
    })
}

fn decode_base64(value: &str) -> Result<String, String> {
    let compact: String = value.chars().filter(|c| !c.is_whitespace()).collect();
    let bytes = base64::engine::general_purpose::STANDARD
        .decode(&compact)
        .or_else(|_| base64::engine::general_purpose::STANDARD_NO_PAD.decode(&compact))
        .or_else(|_| base64::engine::general_purpose::URL_SAFE.decode(&compact))
        .or_else(|_| base64::engine::general_purpose::URL_SAFE_NO_PAD.decode(&compact))
        .map_err(|_| "subscription body is not valid base64".to_string())?;
    String::from_utf8(bytes).map_err(|_| "subscription body is not UTF-8".into())
}

/// One URI per line. Comments (`#`, `;`) and blank lines are ignored; any
/// scheme the gateway cannot speak counts as skipped.
fn parse_lines(body: &str) -> Feed {
    let mut feed = Feed::default();
    let mut seen = std::collections::HashSet::new();
    for line in feed_lines(body) {
        match parse_uri(line) {
            Some(node) => {
                if seen.insert(node.identity()) {
                    feed.nodes.push(node);
                }
            }
            None => feed.skipped += 1,
        }
    }
    feed
}

fn parse_uri(line: &str) -> Option<FeedNode> {
    let (scheme, payload) = line.split_once("://")?;
    let scheme = scheme.to_ascii_lowercase();
    match scheme.as_str() {
        "vmess" => return parse_vmess(payload),
        "vless" | "trojan" => return parse_vless_trojan(&scheme, line),
        "ss" => return parse_ss(payload),
        _ => {}
    }
    if !crate::proxy::SCHEMES.contains(&scheme.as_str()) {
        return None;
    }
    let url = url::Url::parse(line).ok()?;
    let host = match url.host()? {
        url::Host::Ipv6(address) => address.to_string(),
        _ => url.host_str()?.to_string(),
    };
    let port = url.port().unwrap_or(match scheme.as_str() {
        "http" => 80,
        "https" => 443,
        _ => 1080,
    }) as i64;
    crate::proxy::validate_port(port).ok()?;
    Some(FeedNode {
        scheme,
        host,
        port,
        username: percent_decode(url.username()),
        password: percent_decode(url.password().unwrap_or("")),
        tunnel: None,
    })
}

fn percent_decode(value: &str) -> String {
    percent_encoding::percent_decode_str(value)
        .decode_utf8_lossy()
        .into_owned()
}

/// Validated server endpoint shared by every tunnel parser.
fn tunnel_endpoint(host: &str, port: i64) -> Option<(String, i64)> {
    let host = host.trim();
    if host.is_empty()
        || host
            .chars()
            .any(|c| c.is_whitespace() || c == '/' || c == '@')
        || !(1..=65535).contains(&port)
    {
        return None;
    }
    Some((host.to_string(), port))
}

/// vmess:// links carry a base64 JSON object (v2rayN style).
fn parse_vmess(payload: &str) -> Option<FeedNode> {
    // Some airports wrap the JSON in a second URL-encoding layer.
    // Escapes may appear only in the trailing Base64 padding.
    let decoded = decode_base64(&percent_decode(payload)).ok()?;
    let value: Value = serde_json::from_str(&decoded).ok()?;
    let host = value.get("add").and_then(Value::as_str)?;
    let port = match value.get("port") {
        Some(Value::Number(number)) => number.as_i64()?,
        Some(Value::String(text)) => text.trim().parse::<i64>().ok()?,
        _ => return None,
    };
    let (host, port) = tunnel_endpoint(host, port)?;
    let uuid = value.get("id").and_then(Value::as_str)?.trim();
    if uuid.is_empty() {
        return None;
    }
    let text = |key: &str| -> String {
        match value.get(key) {
            Some(Value::String(text)) => text.trim().to_string(),
            Some(Value::Number(number)) => number.to_string(),
            _ => String::new(),
        }
    };
    let net = match text("net").to_ascii_lowercase().as_str() {
        "" | "tcp" | "raw" => "tcp",
        other => other,
    }
    .to_string();
    let mut outbound = json!({
        "type": "vmess",
        "server": host,
        "server_port": port,
        "uuid": uuid,
        "security": match text("scy").as_str() {
            "" => "auto",
            scy => scy,
        },
        "alter_id": value
            .get("aid")
            .and_then(|aid| match aid {
                Value::Number(number) => number.as_i64(),
                Value::String(text) => text.trim().parse::<i64>().ok(),
                _ => None,
            })
            .unwrap_or(0),
    });
    let tls = text("tls").to_ascii_lowercase();
    if tls == "tls" || tls == "reality" {
        let mut tls_spec = json!({"enabled": true});
        let sni = text("sni");
        let peer = text("peer");
        let server_name = if !sni.is_empty() {
            sni
        } else if !peer.is_empty() {
            peer
        } else {
            host.clone()
        };
        tls_spec["server_name"] = json!(server_name);
        if matches!(text("alpn").as_str(), "" | "h2" | "http/1.1") {
            // leave unset unless the feed declares an explicit list
        }
        let alpn = text("alpn");
        if !alpn.is_empty() {
            tls_spec["alpn"] = json!(alpn.split(',').map(str::trim).collect::<Vec<_>>());
        }
        tls_spec["insecure"] = json!(text("allowInsecure") == "1");
        outbound["tls"] = tls_spec;
    }
    // VMess supplies a raw JSON field. Keep its WebSocket decode here,
    // since VLESS and Trojan paths are already decoded by query_pairs().
    let path = text("path");
    let path = match net.as_str() {
        "ws" | "websocket" => percent_decode(&path),
        _ => path,
    };
    if !apply_transport(&mut outbound, &net, &path, &text("host"), &text("type")) {
        return None;
    }
    Some(FeedNode {
        scheme: "vmess".into(),
        host,
        port,
        username: String::new(),
        password: String::new(),
        tunnel: Some(outbound),
    })
}

/// vless:// and trojan:// share the URI shape: credentials in userinfo,
/// transport/TLS in query parameters.
fn parse_vless_trojan(scheme: &str, line: &str) -> Option<FeedNode> {
    let url = url::Url::parse(line).ok()?;
    let host = url.host_str()?.to_string();
    let port = url.port().unwrap_or(443) as i64;
    let (host, port) = tunnel_endpoint(&host, port)?;
    let credential = percent_decode(url.username());
    if credential.is_empty() {
        return None;
    }
    let params: std::collections::HashMap<String, String> = url
        .query_pairs()
        .map(|(key, value)| (key.to_ascii_lowercase(), value.into_owned()))
        .collect();
    let param = |key: &str| params.get(key).cloned().unwrap_or_default();
    let mut outbound = json!({
        "type": scheme,
        "server": host,
        "server_port": port,
    });
    if scheme == "vless" {
        outbound["uuid"] = json!(credential);
        let flow = param("flow");
        if !flow.is_empty() {
            outbound["flow"] = json!(flow);
        }
    } else {
        outbound["password"] = json!(credential);
    }
    // Share-link convention: an omitted `security` means plain TCP for vless
    // (plain vless links routinely drop the parameter) and TLS for trojan
    // (TLS by definition). Defaulting both to TLS breaks every plain vless.
    let security = match param("security").to_ascii_lowercase().as_str() {
        "" if scheme == "trojan" => "tls".to_string(),
        "" => "none".to_string(),
        other => other.to_string(),
    };
    if security == "tls" || security == "reality" {
        let mut tls_spec = json!({"enabled": true});
        let sni = param("sni");
        let peer = param("peer");
        tls_spec["server_name"] = json!(if !sni.is_empty() {
            sni
        } else if !peer.is_empty() {
            peer
        } else {
            host.clone()
        });
        let alpn = param("alpn");
        if !alpn.is_empty() {
            tls_spec["alpn"] = json!(alpn.split(',').map(str::trim).collect::<Vec<_>>());
        }
        if param("allowinsecure") == "1" || param("insecure") == "1" {
            tls_spec["insecure"] = json!(true);
        }
        let fp = param("fp");
        if !fp.is_empty() {
            tls_spec["utls"] = json!({"enabled": true, "fingerprint": fp});
        }
        if security == "reality" {
            let pbk = param("pbk");
            if pbk.is_empty() {
                // Reality without a public key cannot handshake.
                return None;
            }
            tls_spec["reality"] = json!({
                "enabled": true,
                "public_key": pbk,
                "short_id": param("sid"),
            });
            if fp.is_empty() {
                tls_spec["utls"] = json!({"enabled": true, "fingerprint": "chrome"});
            }
        }
        outbound["tls"] = tls_spec;
    }
    let net = match param("type").to_ascii_lowercase().as_str() {
        "" | "tcp" | "raw" => "tcp",
        other => other,
    }
    .to_string();
    if !apply_transport(
        &mut outbound,
        &net,
        &param("path"),
        &param("host"),
        &param("headertype"),
    ) {
        return None;
    }
    let service_name = param("servicename");
    if net == "grpc" && !service_name.is_empty() {
        outbound["transport"]["service_name"] = json!(service_name);
    }
    Some(FeedNode {
        scheme: scheme.into(),
        host,
        port,
        username: String::new(),
        password: String::new(),
        tunnel: Some(outbound),
    })
}

/// Shared transport mapping for vmess JSON and vless/trojan query params.
/// Returns false for transports sing-box cannot serve here (kcp/quic/…):
/// the caller skips the node so it counts as skipped, never imported dead.
fn apply_transport(
    outbound: &mut Value,
    net: &str,
    path: &str,
    host: &str,
    header_type: &str,
) -> bool {
    match net {
        "ws" | "websocket" => {
            let mut transport = json!({"type": "ws"});
            if !path.is_empty() {
                transport["path"] = json!(path);
            }
            if !host.is_empty() {
                transport["headers"] = json!({"Host": host});
            }
            outbound["transport"] = transport;
        }
        "grpc" => {
            outbound["transport"] = json!({"type": "grpc"});
            if !path.is_empty() {
                outbound["transport"]["service_name"] = json!(path);
            }
        }
        "h2" | "http" => {
            let mut transport = json!({"type": "http"});
            if !path.is_empty() {
                transport["path"] = json!(path);
            }
            if !host.is_empty() {
                transport["host"] = json!(host.split(',').map(str::trim).collect::<Vec<_>>());
            }
            outbound["transport"] = transport;
        }
        "httpupgrade" => {
            let mut transport = json!({"type": "httpupgrade"});
            if !path.is_empty() {
                transport["path"] = json!(path);
            }
            if !host.is_empty() {
                transport["host"] = json!(host);
            }
            outbound["transport"] = transport;
        }
        "tcp" => {
            // tcp with an http obfuscation header (vmess type=http).
            if header_type == "http" {
                let mut transport = json!({"type": "http"});
                if !path.is_empty() {
                    transport["path"] = json!(path);
                }
                if !host.is_empty() {
                    transport["host"] = json!(host.split(',').map(str::trim).collect::<Vec<_>>());
                }
                outbound["transport"] = transport;
            }
        }
        _ => return false,
    }
    true
}

/// ss:// links: SIP002 (base64 userinfo) and the legacy whole-payload base64
/// form. ssr:// is deliberately unsupported (counted as skipped).
fn parse_ss(payload: &str) -> Option<FeedNode> {
    let payload = payload.split('#').next().unwrap_or(payload);
    let (method, password, host, port) = if let Some((userinfo, rest)) = payload.rsplit_once('@') {
        // SIP002: base64(method:password)@host:port[/?plugin…]. A plugin
        // (obfs/v2ray-plugin) needs a sidecar the gateway does not run, so
        // the node is skipped instead of imported as plain ss.
        if rest
            .split_once('?')
            .is_some_and(|(_, query)| query.contains("plugin="))
        {
            return None;
        }
        let decoded = decode_base64(&percent_decode(userinfo)).ok()?;
        let (method, password) = decoded.split_once(':')?;
        let authority = rest.split(['/', '?']).next().unwrap_or(rest);
        let (host, port) = split_host_port(authority)?;
        (method.to_string(), password.to_string(), host, port)
    } else {
        // Legacy: base64(method:password@host:port)
        let decoded = decode_base64(&percent_decode(payload)).ok()?;
        let (credentials, authority) = decoded.rsplit_once('@')?;
        let (method, password) = credentials.split_once(':')?;
        let (host, port) = split_host_port(authority)?;
        (method.to_string(), password.to_string(), host, port)
    };
    let (host, port) = tunnel_endpoint(&host, port)?;
    if method.is_empty() || password.is_empty() {
        return None;
    }
    Some(FeedNode {
        scheme: "ss".into(),
        host: host.clone(),
        port,
        username: String::new(),
        password: String::new(),
        tunnel: Some(json!({
            "type": "shadowsocks",
            "server": host,
            "server_port": port,
            "method": method,
            "password": password,
        })),
    })
}

/// Split `host:port`, tolerating bracketed IPv6 literals.
fn split_host_port(authority: &str) -> Option<(String, i64)> {
    if let Some(rest) = authority.strip_prefix('[') {
        let (host, tail) = rest.split_once(']')?;
        let port = tail.strip_prefix(':')?.parse::<i64>().ok()?;
        return Some((host.to_string(), port));
    }
    let (host, port) = authority.rsplit_once(':')?;
    Some((host.to_string(), port.parse::<i64>().ok()?))
}

#[derive(Deserialize)]
struct ClashDocument {
    proxies: Option<Vec<ClashProxy>>,
}

#[derive(Deserialize)]
struct ClashProxy {
    #[serde(rename = "type")]
    kind: String,
    server: Option<String>,
    port: Option<serde_yaml::Value>,
    #[serde(default)]
    username: Option<serde_yaml::Value>,
    #[serde(default)]
    password: Option<serde_yaml::Value>,
    // Tunnel fields (clash.meta naming).
    #[serde(default)]
    uuid: Option<serde_yaml::Value>,
    #[serde(default)]
    cipher: Option<serde_yaml::Value>,
    #[serde(default, alias = "alterId")]
    alter_id: Option<serde_yaml::Value>,
    #[serde(default)]
    network: Option<String>,
    #[serde(default)]
    tls: Option<bool>,
    #[serde(default)]
    sni: Option<String>,
    #[serde(default)]
    servername: Option<String>,
    #[serde(default)]
    flow: Option<String>,
    #[serde(default, rename = "client-fingerprint", alias = "client_fingerprint")]
    client_fingerprint: Option<String>,
    #[serde(default, rename = "reality-opts", alias = "reality_opts")]
    reality_opts: Option<ClashReality>,
    #[serde(default, rename = "skip-cert-verify")]
    skip_cert_verify: Option<bool>,
    #[serde(default, rename = "ws-opts")]
    ws_opts: Option<ClashWsOpts>,
    #[serde(default, rename = "grpc-opts")]
    grpc_opts: Option<ClashGrpcOpts>,
    #[serde(default)]
    plugin: Option<String>,
}

#[derive(Deserialize)]
struct ClashReality {
    #[serde(default, rename = "public-key")]
    public_key: Option<String>,
    #[serde(default, rename = "short-id")]
    short_id: Option<serde_yaml::Value>,
}

#[derive(Deserialize)]
struct ClashWsOpts {
    #[serde(default)]
    path: Option<String>,
    #[serde(default)]
    headers: Option<std::collections::HashMap<String, String>>,
}

#[derive(Deserialize)]
struct ClashGrpcOpts {
    #[serde(default, rename = "grpc-service-name")]
    service_name: Option<String>,
}

fn yaml_i64(value: &serde_yaml::Value) -> Option<i64> {
    match value {
        serde_yaml::Value::Number(number) => number.as_i64(),
        serde_yaml::Value::String(text) => text.trim().parse::<i64>().ok(),
        _ => None,
    }
}

/// YAML credentials are routinely unquoted numbers (`password: 123456`);
/// accept String and Number alike instead of failing the whole document.
fn yaml_text(value: &serde_yaml::Value) -> String {
    match value {
        serde_yaml::Value::String(text) => text.clone(),
        serde_yaml::Value::Number(number) => number.to_string(),
        _ => String::new(),
    }
}

/// Clash YAML: http/socks5 are plain proxies; ss/vmess/vless/trojan become
/// sing-box tunnel nodes. Unknown types are skipped and counted.
fn parse_clash(body: &str) -> Result<Feed, String> {
    // The serde_yaml error embeds the offending literal (a node password),
    // and parse errors land in the public `last_error` field — never leak it.
    let document: ClashDocument =
        serde_yaml::from_str(body).map_err(|_| "invalid clash subscription".to_string())?;
    feed_from_clash(document)
}

fn feed_from_clash(document: ClashDocument) -> Result<Feed, String> {
    let proxies = document
        .proxies
        .ok_or_else(|| "clash subscription has no proxies list".to_string())?;
    let mut feed = Feed::default();
    let mut seen = std::collections::HashSet::new();
    for proxy in proxies {
        let kind = proxy.kind.to_ascii_lowercase();
        let Some(host) = proxy.server.as_ref().filter(|host| !host.trim().is_empty()) else {
            feed.skipped += 1;
            continue;
        };
        let Some(port) = proxy.port.as_ref().and_then(yaml_i64) else {
            feed.skipped += 1;
            continue;
        };
        let Some((host, port)) = tunnel_endpoint(host, port) else {
            feed.skipped += 1;
            continue;
        };
        let node = match kind.as_str() {
            "http" | "socks5" => Some(FeedNode {
                scheme: kind.clone(),
                host,
                port,
                username: proxy.username.as_ref().map(yaml_text).unwrap_or_default(),
                password: proxy.password.as_ref().map(yaml_text).unwrap_or_default(),
                tunnel: None,
            }),
            "ss" => {
                let method = proxy.cipher.as_ref().map(yaml_text).unwrap_or_default();
                let password = proxy.password.as_ref().map(yaml_text).unwrap_or_default();
                if method.is_empty()
                    || password.is_empty()
                    || proxy
                        .plugin
                        .as_deref()
                        .is_some_and(|p| !p.trim().is_empty())
                {
                    // A plugin (obfs/v2ray-plugin) needs a sidecar the gateway
                    // does not run; importing it as plain SS would be dead.
                    None
                } else {
                    Some(FeedNode {
                        scheme: "ss".into(),
                        host: host.clone(),
                        port,
                        username: String::new(),
                        password: String::new(),
                        tunnel: Some(json!({
                            "type": "shadowsocks",
                            "server": host.clone(),
                            "server_port": port,
                            "method": method,
                            "password": password,
                        })),
                    })
                }
            }
            "vmess" | "vless" | "trojan" => clash_tunnel(&kind, host, port, &proxy),
            _ => None,
        };
        match node {
            Some(node) => {
                if seen.insert(node.identity()) {
                    feed.nodes.push(node);
                }
            }
            None => feed.skipped += 1,
        }
    }
    Ok(feed)
}

/// Map one clash vmess/vless/trojan node onto a sing-box outbound.
fn clash_tunnel(kind: &str, host: String, port: i64, proxy: &ClashProxy) -> Option<FeedNode> {
    let mut outbound = json!({"type": kind, "server": host, "server_port": port});
    match kind {
        "vmess" => {
            let uuid = proxy.uuid.as_ref().map(yaml_text).unwrap_or_default();
            if uuid.is_empty() {
                return None;
            }
            outbound["uuid"] = json!(uuid.trim());
            outbound["security"] = json!(
                proxy
                    .cipher
                    .as_ref()
                    .map(yaml_text)
                    .filter(|cipher| !cipher.is_empty())
                    .unwrap_or_else(|| "auto".into())
            );
            outbound["alter_id"] = json!(proxy.alter_id.as_ref().and_then(yaml_i64).unwrap_or(0));
        }
        "vless" => {
            let uuid = proxy.uuid.as_ref().map(yaml_text).unwrap_or_default();
            if uuid.is_empty() {
                return None;
            }
            outbound["uuid"] = json!(uuid.trim());
            if let Some(flow) = proxy.flow.as_deref().filter(|flow| !flow.is_empty()) {
                outbound["flow"] = json!(flow);
            }
        }
        "trojan" => {
            let password = proxy.password.as_ref().map(yaml_text).unwrap_or_default();
            if password.is_empty() {
                return None;
            }
            outbound["password"] = json!(password.trim());
        }
        _ => return None,
    }
    let reality = proxy.reality_opts.as_ref();
    // Trojan is TLS by definition; clash configs routinely omit `tls: true`.
    let tls_enabled = proxy.tls == Some(true) || reality.is_some() || kind == "trojan";
    if tls_enabled {
        let mut tls_spec = json!({"enabled": true});
        let server_name = proxy
            .sni
            .clone()
            .or_else(|| proxy.servername.clone())
            .unwrap_or_else(|| host.clone());
        tls_spec["server_name"] = json!(server_name);
        if proxy.skip_cert_verify == Some(true) {
            tls_spec["insecure"] = json!(true);
        }
        if let Some(fingerprint) = proxy
            .client_fingerprint
            .as_deref()
            .filter(|fp| !fp.is_empty() && *fp != "none")
        {
            tls_spec["utls"] = json!({"enabled": true, "fingerprint": fingerprint});
        }
        if let Some(reality) = reality {
            let public_key = reality
                .public_key
                .as_deref()
                .filter(|key| !key.is_empty())?;
            let short_id = match &reality.short_id {
                Some(serde_yaml::Value::String(text)) => text.clone(),
                Some(serde_yaml::Value::Number(number)) => number.to_string(),
                _ => String::new(),
            };
            tls_spec["reality"] =
                json!({"enabled": true, "public_key": public_key, "short_id": short_id});
            if tls_spec.get("utls").is_none() {
                tls_spec["utls"] = json!({"enabled": true, "fingerprint": "chrome"});
            }
        }
        outbound["tls"] = tls_spec;
    }
    match proxy
        .network
        .as_deref()
        .unwrap_or("tcp")
        .to_ascii_lowercase()
        .as_str()
    {
        "ws" => {
            let mut transport = json!({"type": "ws"});
            if let Some(opts) = &proxy.ws_opts {
                if let Some(path) = opts.path.as_deref().filter(|path| !path.is_empty()) {
                    transport["path"] = json!(path);
                }
                if let Some(headers) = &opts.headers
                    && !headers.is_empty()
                {
                    transport["headers"] = json!(headers);
                }
            }
            outbound["transport"] = transport;
        }
        "grpc" => {
            let mut transport = json!({"type": "grpc"});
            if let Some(opts) = &proxy.grpc_opts
                && let Some(name) = opts.service_name.as_deref().filter(|name| !name.is_empty())
            {
                transport["service_name"] = json!(name);
            }
            outbound["transport"] = transport;
        }
        // h2/kcp/quic/… cannot be served by this sidecar mapping: skip the
        // node (counted) instead of importing it as plain TCP that never
        // handshakes.
        "tcp" => {}
        _ => return None,
    }
    Some(FeedNode {
        scheme: kind.into(),
        host,
        port,
        username: String::new(),
        password: String::new(),
        tunnel: Some(outbound),
    })
}

/// SIP008 servers become Shadowsocks tunnel nodes unless they require a plugin.
fn parse_sip008(body: &str) -> Result<Feed, String> {
    let value: Value =
        serde_json::from_str(body).map_err(|e| format!("invalid SIP008 subscription: {e}"))?;
    feed_from_sip008(&value)
}

fn feed_from_sip008(value: &Value) -> Result<Feed, String> {
    let servers = value
        .as_array()
        .or_else(|| value.get("servers").and_then(Value::as_array))
        .ok_or_else(|| "SIP008 subscription has no servers list".to_string())?;
    let mut feed = Feed::default();
    let mut seen = std::collections::HashSet::new();
    for server in servers {
        let node = (|| -> Option<FeedNode> {
            if server
                .get("plugin")
                .and_then(Value::as_str)
                .is_some_and(|plugin| !plugin.trim().is_empty())
            {
                return None;
            }
            let host = server.get("server").and_then(Value::as_str)?;
            let port = server.get("server_port").and_then(Value::as_i64)?;
            let (host, port) = tunnel_endpoint(host, port)?;
            let method = server.get("method").and_then(Value::as_str)?.trim();
            let password = server.get("password").and_then(Value::as_str)?;
            if method.is_empty() || password.is_empty() {
                return None;
            }
            Some(FeedNode {
                scheme: "ss".into(),
                host: host.clone(),
                port,
                username: String::new(),
                password: String::new(),
                tunnel: Some(json!({
                    "type": "shadowsocks",
                    "server": host,
                    "server_port": port,
                    "method": method,
                    "password": password,
                })),
            })
        })();
        match node {
            Some(node) => {
                if seen.insert(node.identity()) {
                    feed.nodes.push(node);
                }
            }
            None => feed.skipped += 1,
        }
    }
    Ok(feed)
}

/// Subscription URLs frequently redirect (CDN/link services) and may be slow;
/// this client is separate from the inference client, which forbids redirects.
pub fn feed_client() -> Result<reqwest::Client, String> {
    reqwest::Client::builder()
        .redirect(reqwest::redirect::Policy::limited(5))
        .connect_timeout(std::time::Duration::from_secs(10))
        .timeout(std::time::Duration::from_secs(60))
        .user_agent(concat!("Sepia/", env!("CARGO_PKG_VERSION")))
        .build()
        .map_err(|e| e.to_string())
}

/// Subscription links embed account tokens in the path/query. The console and
/// logs only ever see scheme + host; the full URL stays in the database and is
/// used solely for fetching.
pub fn mask_url(url: &str) -> String {
    match url::Url::parse(url) {
        Ok(parsed) => {
            let host = parsed.host_str().unwrap_or("");
            let port = parsed
                .port()
                .map(|port| format!(":{port}"))
                .unwrap_or_default();
            let path = if parsed.path().trim_matches('/').is_empty() {
                String::new()
            } else {
                "/…".to_string()
            };
            format!("{}://{host}{port}{path}", parsed.scheme())
        }
        Err(_) => "(invalid url)".into(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn raw_list_keeps_plain_proxies_and_imports_tunnels() {
        let vmess = base64::engine::general_purpose::STANDARD.encode(
            r#"{"add":"v.example.com","port":"443","id":"uuid-1","aid":"0","scy":"auto","net":"ws","path":"/ray","host":"cdn.example.com","tls":"tls","sni":"cdn.example.com"}"#,
        );
        let feed = parse_feed(
            "raw",
            &format!(
                "# comment\nhttp://user:p%40ss@proxy.example.com:8080\nsocks5://127.0.0.1:7890\nvmess://{vmess}\ntrojan://secret@t.example.com:443?sni=t.example.com\nnot-a-proxy://x\n"
            ),
        )
        .unwrap();
        assert_eq!(feed.nodes.len(), 4);
        assert_eq!(feed.skipped, 1);
        assert_eq!(feed.nodes[0].username, "user");
        assert_eq!(feed.nodes[0].password, "p@ss");
        assert_eq!(feed.nodes[1].scheme, "socks5");
        assert!(feed.nodes[1].tunnel.is_none());
        let vmess_node = &feed.nodes[2];
        assert_eq!(vmess_node.scheme, "vmess");
        let spec = vmess_node.tunnel.as_ref().unwrap();
        assert_eq!(spec["uuid"], json!("uuid-1"));
        assert_eq!(spec["transport"]["type"], json!("ws"));
        assert_eq!(spec["transport"]["path"], json!("/ray"));
        assert_eq!(
            spec["transport"]["headers"]["Host"],
            json!("cdn.example.com")
        );
        assert_eq!(spec["tls"]["server_name"], json!("cdn.example.com"));
        let trojan = feed.nodes[3].tunnel.as_ref().unwrap();
        assert_eq!(trojan["type"], json!("trojan"));
        assert_eq!(trojan["password"], json!("secret"));
        assert_eq!(trojan["tls"]["enabled"], json!(true));
    }

    #[test]
    fn default_ports_and_deduplication() {
        let feed = parse_feed(
            "raw",
            "http://a.example.com\nhttp://a.example.com\nsocks5h://b.example.com\nhttps://c.example.com\n",
        )
        .unwrap();
        assert_eq!(feed.nodes.len(), 3);
        assert_eq!(feed.nodes[0].port, 80);
        assert_eq!(feed.nodes[1].port, 1080);
        assert_eq!(feed.nodes[2].port, 443);
    }

    #[test]
    fn plain_proxy_uris_with_port_zero_are_skipped() {
        for scheme in crate::proxy::SCHEMES {
            let feed = parse_feed("raw", &format!("{scheme}://two.example:0")).unwrap();
            assert!(feed.nodes.is_empty(), "{scheme}");
            assert_eq!(feed.skipped, 1, "{scheme}");
        }
    }

    #[test]
    fn plain_ipv6_proxy_uri_stores_unbracketed_host() {
        let feed = parse_feed("raw", "http://[2001:db8::1]:8080\n").unwrap();
        assert_eq!(feed.nodes.len(), 1);
        assert_eq!(feed.nodes[0].host, "2001:db8::1");
        assert_eq!(feed.nodes[0].port, 8080);
    }

    #[test]
    fn v2ray_base64_decodes_to_the_same_nodes() {
        let raw = "http://p1.example.com:3128\nsocks5://p2.example.com:1080\n";
        let encoded = base64::engine::general_purpose::STANDARD.encode(raw);
        let feed = parse_feed("v2ray", &encoded).unwrap();
        assert_eq!(feed.nodes.len(), 2);
        assert_eq!(feed.skipped, 0);
        assert_eq!(parse_feed("auto", &encoded).unwrap(), feed);
    }

    #[test]
    fn vless_reality_maps_public_key_and_flow() {
        let feed = parse_feed(
            "raw",
            "vless://uuid-2@r.example.com:443?security=reality&pbk=PUBKEY&sid=ab12&fp=chrome&flow=xtls-rprx-vision&sni=www.example.com&type=tcp\n",
        )
        .unwrap();
        assert_eq!(feed.nodes.len(), 1);
        let spec = feed.nodes[0].tunnel.as_ref().unwrap();
        assert_eq!(spec["type"], json!("vless"));
        assert_eq!(spec["uuid"], json!("uuid-2"));
        assert_eq!(spec["flow"], json!("xtls-rprx-vision"));
        assert_eq!(spec["tls"]["reality"]["enabled"], json!(true));
        assert_eq!(spec["tls"]["reality"]["public_key"], json!("PUBKEY"));
        assert_eq!(spec["tls"]["reality"]["short_id"], json!("ab12"));
        assert_eq!(spec["tls"]["utls"]["fingerprint"], json!("chrome"));
        // Reality without a public key is unusable.
        let bad = parse_feed("raw", "vless://u@r.example.com:443?security=reality\n").unwrap();
        assert_eq!(bad.nodes.len(), 0);
        assert_eq!(bad.skipped, 1);
    }

    #[test]
    fn ss_supports_sip002_and_legacy_forms() {
        let userinfo = base64::engine::general_purpose::URL_SAFE_NO_PAD.encode("aes-256-gcm:pass1");
        let legacy = base64::engine::general_purpose::STANDARD
            .encode("aes-256-gcm:pass2@legacy.example.com:8389");
        let feed = parse_feed(
            "raw",
            &format!(
                "ss://{userinfo}@s.example.com:8388#node1\nss://{legacy}#node2\nssr://whatever\n"
            ),
        )
        .unwrap();
        assert_eq!(feed.nodes.len(), 2);
        assert_eq!(feed.skipped, 1);
        let first = feed.nodes[0].tunnel.as_ref().unwrap();
        assert_eq!(first["type"], json!("shadowsocks"));
        assert_eq!(first["method"], json!("aes-256-gcm"));
        assert_eq!(first["password"], json!("pass1"));
        assert_eq!(first["server_port"], json!(8388));
        let second = feed.nodes[1].tunnel.as_ref().unwrap();
        assert_eq!(second["server"], json!("legacy.example.com"));
        assert_eq!(second["password"], json!("pass2"));
    }

    #[test]
    fn clash_yaml_extracts_proxies_and_tunnels() {
        let feed = parse_feed(
            "clash",
            "proxies:\n  - name: h\n    type: http\n    server: h.example.com\n    port: 8080\n    username: u\n    password: p\n  - name: s\n    type: socks5\n    server: s.example.com\n    port: \"1080\"\n  - name: v\n    type: vmess\n    server: v.example.com\n    port: 443\n    uuid: uuid-3\n    alterId: 0\n    cipher: auto\n    tls: true\n    network: ws\n    ws-opts:\n      path: /ws\n      headers:\n        Host: cdn.example.com\n  - name: t\n    type: trojan\n    server: t.example.com\n    port: 443\n    password: tp\n    sni: t.example.com\n  - name: x\n    type: snell\n    server: x.example.com\n    port: 443\n",
        )
        .unwrap();
        assert_eq!(feed.nodes.len(), 4);
        assert_eq!(feed.skipped, 1);
        assert_eq!(feed.nodes[0].password, "p");
        assert_eq!(feed.nodes[1].port, 1080);
        let vmess = feed.nodes[2].tunnel.as_ref().unwrap();
        assert_eq!(vmess["uuid"], json!("uuid-3"));
        assert_eq!(vmess["transport"]["path"], json!("/ws"));
        assert_eq!(
            vmess["transport"]["headers"]["Host"],
            json!("cdn.example.com")
        );
        let trojan = feed.nodes[3].tunnel.as_ref().unwrap();
        assert_eq!(trojan["password"], json!("tp"));
        assert_eq!(trojan["tls"]["server_name"], json!("t.example.com"));
    }

    #[test]
    fn clash_meta_reality_fields_are_mapped() {
        // clash.meta spellings: alterId (camelCase), client-fingerprint and
        // reality-opts (hyphenated). All three must reach the sing-box spec.
        let feed = parse_feed(
            "clash",
            "proxies:\n  - name: r\n    type: vless\n    server: r.example.com\n    port: 443\n    uuid: uuid-r\n    tls: true\n    client-fingerprint: chrome\n    reality-opts:\n      public-key: PUBKEY\n      short-id: ab12\n  - name: v\n    type: vmess\n    server: v.example.com\n    port: 443\n    uuid: uuid-v\n    alterId: 2\n    cipher: auto\n",
        )
        .unwrap();
        assert_eq!(feed.nodes.len(), 2);
        let vless = feed.nodes[0].tunnel.as_ref().unwrap();
        assert_eq!(vless["tls"]["reality"]["enabled"], json!(true));
        assert_eq!(vless["tls"]["reality"]["public_key"], json!("PUBKEY"));
        assert_eq!(vless["tls"]["reality"]["short_id"], json!("ab12"));
        assert_eq!(vless["tls"]["utls"]["fingerprint"], json!("chrome"));
        let vmess = feed.nodes[1].tunnel.as_ref().unwrap();
        assert_eq!(vmess["alter_id"], json!(2));
    }

    #[test]
    fn sip008_skips_only_nonempty_plugins() {
        let server = |port, plugin: Option<&str>| {
            let mut node = json!({
                "server": "ss.example", "server_port": port,
                "method": "aes-256-gcm", "password": "placeholder",
            });
            if let Some(plugin) = plugin {
                node["plugin"] = json!(plugin);
            }
            node
        };
        let required = server(8388, Some("obfs-local"));
        let mixed = json!({"servers": [
            required,
            server(8389, Some("")),
            server(8390, Some("  ")),
            server(8391, None),
        ]})
        .to_string();
        for format in ["sip008", "auto"] {
            let feed = parse_feed(format, &mixed).unwrap();
            assert_eq!(feed.skipped, 1);
            let ports: Vec<_> = feed.nodes.iter().map(|node| node.port).collect();
            assert_eq!(ports, [8389, 8390, 8391]);
        }

        // An all-plugin feed must reach the empty-feed refresh guard.
        let feed = parse_feed("auto", &json!([required]).to_string()).unwrap();
        assert!(feed.nodes.is_empty());
        assert_eq!(feed.skipped, 1);
    }

    #[test]
    fn sip008_imports_shadowsocks_nodes() {
        let feed = parse_feed(
            "sip008",
            r#"{"version":1,"servers":[{"id":"a","server":"s1.example.com","server_port":8388,"method":"aes-256-gcm","password":"pw1"},{"id":"b","server":"s2.example.com","server_port":8388,"method":"aes-256-gcm","password":"pw2"},{"id":"c","server":"s3","server_port":8388}]}"#,
        )
        .unwrap();
        assert_eq!(feed.nodes.len(), 2);
        assert_eq!(feed.skipped, 1);
        assert_eq!(feed.nodes[0].scheme, "ss");
        assert_eq!(
            feed.nodes[0].tunnel.as_ref().unwrap()["password"],
            json!("pw1")
        );
    }

    #[test]
    fn tunnel_identity_tracks_the_credential_spec() {
        let a = parse_feed("raw", "trojan://pw1@t.example.com:443\n")
            .unwrap()
            .nodes;
        let b = parse_feed("raw", "trojan://pw2@t.example.com:443\n")
            .unwrap()
            .nodes;
        assert_ne!(a[0].identity(), b[0].identity());
        let c = parse_feed("raw", "trojan://pw1@t.example.com:443\n")
            .unwrap()
            .nodes;
        assert_eq!(a[0].identity(), c[0].identity());
    }

    #[test]
    fn auto_sniffs_each_shape() {
        assert_eq!(
            parse_feed("auto", "http://a.example.com:1\n")
                .unwrap()
                .nodes
                .len(),
            1
        );
        assert_eq!(
            parse_feed("auto", "proxies:\n  - {type: http, server: a, port: 1}\n")
                .unwrap()
                .nodes
                .len(),
            1
        );
        assert_eq!(parse_feed("auto", r#"{"servers":[]}"#).unwrap().skipped, 0);
    }

    #[test]
    fn auto_matches_explicit_clash() {
        for body in [
            r#"{"proxies":[{"type":"http","server":"a.example","port":80},{"type":"other"}]}"#,
            "{proxies: [{type: http, server: a.example, port: 80}, {type: other}]}",
            "note: |\n  http://example.org\nproxies: [{type: http, server: a.example, port: 80}, {type: other}]",
            "ftp://docs.example: |\n  http://example.org\nproxies: [{type: http, server: a.example, port: 80}, {type: other}]",
            "# list\r\n'proxies' :\r\n  - {type: http, server: a.example, port: 80}\r\n  - {type: other}\r\n",
            "---\n\"proxies\" : # list\n  - {type: http, server: a.example, port: 80}\n  - {type: other}",
        ] {
            let expected = parse_feed("clash", body).unwrap();
            assert_eq!((expected.nodes.len(), expected.skipped), (1, 1));
            assert_eq!(parse_feed("auto", body).unwrap(), expected);
        }
    }

    #[test]
    fn auto_keeps_fragment_url_keys_out_of_clash_nodes() {
        let expected = parse_feed("raw", "http://real.example:8080").unwrap();
        for body in [
            "---\nhttp://docs.example#section:\nproxies: [{type: http, server: real.example, port: 8080}]\n...",
            "http://docs.example#section: notes\nproxies: [{type: http, server: real.example, port: 8080}]",
            "http://docs.example#section: &note text\n? proxies\n: [{type: http, server: real.example, port: 8080}]",
            "---\n{\nproxies: [{type: http, server: real.example, port: 8080}],\nhttp://docs.example#section\n}\n...",
            "{\nproxies: [{type: http, server: real.example, port: 8080}],\nhttp://docs.example#section\n}",
            "&root {\nproxies: [{type: http, server: real.example, port: 8080}],\nhttp://docs.example#section\n}",
            "\u{feff}&root {\nproxies: [{type: http, server: real.example, port: 8080}],\nhttp://docs.example#section\n}",
            "!!map &root\n{\nproxies: [{type: http, server: real.example, port: 8080}],\nhttp://docs.example#section\n}",
            "proxies: [{type: http, server: real.example, port: 8080}]\nnote: &nested {\nhttp://docs.example#section\n}",
            "proxies: [{type: http, server: real.example, port: 8080}]\n\"note: title\": &nested {\nhttp://docs.example#section\n}",
            "proxies: [{type: http, server: real.example, port: 8080}]\n'note: title': {\nhttp://docs.example#section\n}",
        ] {
            assert_eq!(parse_feed("auto", body).unwrap(), expected);
            assert_encoded_yaml_imports_no_nodes(body);
        }
    }

    #[test]
    fn auto_ignores_yaml_values_on_fragment_url_keys() {
        for body in [
            "\u{feff}http://docs.example#section: {title: intro}\n\"proxies\": []",
            "http://docs.example#section: [intro]\nproxies: []",
            "http://docs.example#section: []\nproxies: []",
            "http://docs.example#section: |-\n\"proxies\": []",
            "http://docs.example#section: >+\nproxies: []",
            "http://docs.example#section: &note |-\n\"proxies\": []",
            "http://docs.example#section: &note text\nproxies: []",
            "http://docs.example#section: !!str &note >+\nproxies: []",
            "http://docs.example#section: |2- # empty\nproxies: []",
            "http://docs.example#section: >+2\nproxies: []",
        ] {
            assert_eq!(parse_feed("auto", body).unwrap(), Feed::default());
            assert_encoded_yaml_imports_no_nodes(body);
        }
    }

    #[test]
    fn auto_ignores_false_keys() {
        for body in [
            "http://[2001:db8::1]:8080",
            "# proxies: []\r\n; proxies: []\r\nhttp://a.example:80#proxies:demo\r\n",
            "http://a.example:80#speed: >100Mbps",
            "http://a.example:80#speed: &fast >100Mbps",
            "http://a.example:80#priority: !important",
        ] {
            assert_auto_matches_raw(body, 1, 0);
        }
        assert_auto_matches_raw("http://a.example:80#proxies: []\nproxies: []", 1, 1);
        assert_auto_matches_raw("proxies: []\nhttp://a.example:80#proxies: []", 1, 1);
    }

    fn assert_auto_matches_raw(body: &str, nodes: usize, skipped: usize) {
        let raw = parse_feed("raw", body).unwrap();
        assert_eq!((raw.nodes.len(), raw.skipped), (nodes, skipped));
        let encoded = base64::engine::general_purpose::STANDARD.encode(body);
        let expected = Ok(raw);
        assert_eq!(parse_feed("auto", body), expected, "{body:?}");
        assert_eq!(parse_feed("auto", &encoded), expected, "Base64 {body:?}");
    }

    #[test]
    fn auto_keeps_delimited_uri_labels_in_either_order() {
        for label in [
            "[HK] 01",
            "[HK]",
            "[HK: 01] label",
            "[#1]",
            "[[HK]] 01",
            "[O'Hare] 01",
            r#"["HK\"[ # {"] 01"#,
            r#"['HK''['] 01"#,
            r#"["HK\\"] 01"#,
            "\"HK\" 01",
            "'HK' 01",
        ] {
            let tagged = format!("http://a.example:80#region: {label}");
            let bare = "http://b.example:80";
            assert_auto_matches_raw(&format!("{tagged}\n{bare}"), 2, 0);
            assert_auto_matches_raw(&format!("{bare}\n{tagged}"), 2, 0);
        }
    }

    #[test]
    fn auto_trims_uri_rows_without_a_yaml_parent_in_either_order() {
        let first = "http://a.example:80";
        for second in ["  socks5://b.example:1080", "\tsocks5://b.example:1080"] {
            assert_auto_matches_raw(&format!("{first}\n{second}"), 2, 0);
            assert_auto_matches_raw(&format!("{second}\n{first}"), 2, 0);
        }
        assert_auto_matches_raw("invalid\n  socks5://b.example:1080", 1, 1);
    }

    #[test]
    fn auto_ignores_nested_keys_beside_uri_rows_in_either_order() {
        for key in ["proxies", "\"proxies\"", "'proxies'", "\"note: title\""] {
            let nested = format!("other:\n  {key}: []");
            let uri = "socks5://b.example:1080";
            assert_auto_matches_raw(&format!("{nested}\n{uri}\ninvalid"), 1, 3);
            assert_auto_matches_raw(&format!("{uri}\n{nested}\ninvalid"), 1, 3);
        }
    }

    #[test]
    fn auto_keeps_tagged_fragment_labels_in_uri_lists() {
        for (body, nodes, skipped) in [
            ("# list\nhttp://a.example:80#speed: &fast >100Mbps", 1, 0),
            (
                "# list\r\nhttp://b.example:80#priority: !important\r\n",
                1,
                0,
            ),
            (
                "http://a.example:80#speed: &fast >100Mbps\nhttp://b.example:80#priority: !important",
                2,
                0,
            ),
            (
                "http://a.example:80#speed: &fast >100Mbps\ninvalid\nhttp://b.example:80#priority: !important",
                2,
                1,
            ),
        ] {
            assert_auto_matches_raw(body, nodes, skipped);
        }
    }

    fn assert_encoded_yaml_imports_no_nodes(body: &str) {
        let encoded = base64::engine::general_purpose::STANDARD.encode(body);
        assert!(
            parse_feed("auto", &encoded).unwrap().nodes.is_empty(),
            "Base64 {body:?}"
        );
    }

    fn assert_auto_rejects_yaml(body: &str, error: &str) {
        assert_eq!(parse_feed("auto", body).unwrap_err(), error, "{body:?}");
        assert_encoded_yaml_imports_no_nodes(body);
    }

    fn assert_auto_skips_scalar(body: &str, skipped: usize) {
        let feed = parse_feed("auto", body).unwrap();
        assert_eq!((feed.nodes.len(), feed.skipped), (0, skipped), "{body:?}");
        assert_encoded_yaml_imports_no_nodes(body);
    }

    #[test]
    fn auto_rejects_explicit_yaml_keys_with_a_null_proxies_value() {
        let url_key = "http://docs.example#section: &note text";
        for key in ["? proxies", "? \"proxies\"", "?\n  proxies"] {
            for body in [format!("{url_key}\n{key}"), format!("{key}\n{url_key}")] {
                assert_auto_rejects_yaml(&body, "invalid clash subscription");
            }
        }
    }

    #[test]
    fn auto_rejects_bare_urls_in_truncated_flow_collections() {
        let uri = "http://docs.example#section";
        for opener in ["- {", "- [", "{", "[", "- &nested {", "- !!seq ["] {
            for prefix in ["proxies: []\nnotes:\n  ", "notes:\n  ", ""] {
                let block = format!("{prefix}{opener}");
                assert_auto_rejects_yaml(
                    &format!("{block}\n{uri}"),
                    "invalid subscription document",
                );
                let reversed = format!("{uri}\n{block}");
                if prefix.is_empty() {
                    // YAML folds the opener into the preceding plain scalar.
                    assert_auto_skips_scalar(&reversed, 2);
                } else {
                    assert_auto_rejects_yaml(&reversed, "invalid subscription document");
                }
            }
        }
    }

    #[test]
    fn auto_ignores_quoted_brackets_in_multiline_flow_sequences() {
        for item in [
            r#""end]""#,
            "'end]'",
            r#""end\"]""#,
            "'end'']'",
            r#"["end]"]"#,
        ] {
            let open = format!("http://docs.example#section: [{item},\nhttp://nested.example#part");
            assert_auto_rejects_yaml(&format!("{open}]"), "invalid subscription document");
            assert_auto_rejects_yaml(&open, "invalid subscription document");
        }
    }

    #[test]
    fn auto_skips_uris_inside_multiline_scalars() {
        assert_auto_skips_scalar("|\n  http://example.org:80", 2);
        for body in [
            "\"intro\nhttp://docs.example#section\nend\"",
            "'intro\nhttp://docs.example#section\nend'",
            "\"intro\\\"\nhttp://docs.example#section\nend\"",
            "'intro''\nhttp://docs.example#section\nend'",
            "!!str &note \"intro\nhttp://docs.example#section\nend\"",
        ] {
            assert_auto_skips_scalar(body, 3);
            assert_auto_rejects_yaml(&body[..body.len() - 1], "invalid subscription document");
        }
    }

    #[test]
    fn auto_rejects_uris_embedded_in_yaml() {
        for body in [
            "notes: text\nhttp://docs.example#section",
            "http://docs.example#section\nnotes: text",
            "notes:\n  socks5://b.example:1080",
            "- intro\n  socks5://b.example:1080",
            "http://docs.example#section: intro\n  socks5://b.example:1080",
            "http://docs.example#section: [\nhttp://nested.example",
            "http://docs.example#section: [[title]\nhttp://nested.example",
            "http://docs.example#section: [ # ]\nhttp://nested.example",
            "http://docs.example#section: \"intro\nhttp://nested.example\n\"",
            "http://docs.example#section: 'intro\nhttp://nested.example\n'",
            "proxies: [{type: http, server: real.example, port: 8080}]\n\"note: title\": &nested {\nhttp://docs.example#section",
            "'note: title': {\nhttp://docs.example#section",
            "proxies: []\nother:\n  \"note: title\": &nested {\nhttp://docs.example#section",
            "http://docs.example#section:\nother: []",
            "---\nhttp://docs.example#section: notes\n...",
            "ftp://docs.example: |\n  http://example.org:80",
            "https://docs.example:8080:\r\n  http://example.org:80",
            "ftp://docs.example#section: >-\n  http://example.org:80",
            "note: |\n  http://example.org:80\nother:\n  proxies: []",
            "note: >\n  http://example.org:80\nproxies: [",
            "- |\n  http://example.org:80",
        ] {
            assert_auto_rejects_yaml(body, "invalid subscription document");
        }
    }

    #[test]
    fn auto_keeps_structured_precedence() {
        for body in [
            "[{}]",
            r#"{"servers":[{}],"proxies":[]}"#,
            r#"{"servers":[],"proxies":"ignored"}"#,
        ] {
            assert_eq!(parse_feed("auto", body), parse_feed("sip008", body));
        }
        let body =
            r#"{"servers":null,"proxies":[{"type":"socks5","server":"b.example","port":1080}]}"#;
        assert_eq!(parse_feed("auto", body), parse_feed("clash", body));
        assert_eq!(parse_feed("auto", "proxies: []").unwrap(), Feed::default());
        for body in [
            r#"{"nested":{"proxies":[]}}"#,
            r#"{"servers":{},"proxies":false}"#,
            "{proxies: [",
            "[broken",
            "proxies: [",
            "proxies: wrong",
            "proxies: null",
            "{proxies: [wrong]}",
        ] {
            let error = parse_feed("auto", body).unwrap_err();
            assert!(matches!(
                error.as_str(),
                "invalid subscription document" | "invalid clash subscription"
            ));
        }
    }

    #[test]
    fn invalid_inputs_are_rejected() {
        assert!(parse_feed("raw", "   ").is_err());
        assert!(parse_feed("nope", "http://a").is_err());
        assert!(parse_feed("v2ray", "!!!not base64!!!").is_err());
        assert!(parse_feed("clash", "proxies: [").is_err());
        assert!(parse_feed("sip008", "{}").is_err());
    }

    #[test]
    fn mask_url_hides_tokens() {
        assert_eq!(
            mask_url("https://airport.example.com/link/SECRET_TOKEN?sub=3&mu=4"),
            "https://airport.example.com/…"
        );
        assert_eq!(mask_url("http://127.0.0.1:7890"), "http://127.0.0.1:7890");
        assert_eq!(mask_url("not a url"), "(invalid url)");
    }

    fn vmess_link(json: &str) -> String {
        format!(
            "vmess://{}\n",
            base64::engine::general_purpose::STANDARD.encode(json)
        )
    }

    fn check_vmess_padding(json: &str, padding: &str) {
        let link = vmess_link(json);
        let unpadded = link.trim_end().strip_suffix(padding).unwrap();
        assert!(!unpadded.ends_with('='));
        let plain = parse_feed("raw", &link).unwrap();
        assert_eq!((plain.nodes.len(), plain.skipped), (1, 0));
        assert_eq!(parse_feed("raw", unpadded).unwrap(), plain);
        let escaped = link.replace('=', "%3D");
        let parsed = parse_feed("raw", &escaped).unwrap();
        assert_eq!((parsed.nodes.len(), parsed.skipped), (1, 0));
        assert_eq!(parsed, plain);
    }

    #[test]
    fn vmess_escaped_single_padding() {
        check_vmess_padding(r#"{"add":"vm.example","port":443,"id":"node1"}"#, "=");
    }

    #[test]
    fn vmess_escaped_double_padding() {
        check_vmess_padding(r#"{"add":"vm.example","port":443,"id":"node"}"#, "==");
    }

    #[test]
    fn websocket_query_paths_decode_once_before_deduplication() {
        for (scheme, transport) in [("vless", "ws"), ("trojan", "websocket")] {
            let link = |path: &str| {
                format!("{scheme}://node@edge.example.com:443?type={transport}&path={path}")
            };
            let escaped = link("%2Fa%252Fb");
            let plain = link("%2Fa%2Fb");
            let body = format!("{escaped}\n{plain}\n{escaped}");
            for format in ["raw", "auto"] {
                let feed = parse_feed(format, &body).unwrap();
                assert_eq!(feed.skipped, 0);
                assert_eq!(feed.nodes.len(), 2, "{scheme} {format}");
                let paths: Vec<_> = feed
                    .nodes
                    .iter()
                    .map(|node| {
                        node.tunnel.as_ref().unwrap()["transport"]["path"]
                            .as_str()
                            .unwrap()
                    })
                    .collect();
                assert_eq!(paths, ["/a%2Fb", "/a/b"]);
                assert_ne!(feed.nodes[0].identity(), feed.nodes[1].identity());
            }
        }
    }

    #[test]
    fn websocket_vmess_paths_keep_their_single_decode() {
        for (path, expected) in [("/a/b", "/a/b"), ("%2Fa%252Fb", "/a%2Fb")] {
            let node = json!({
                "add": "edge.example.com", "port": 443, "id": "node",
                "net": "ws", "path": path,
            });
            let feed = parse_feed("raw", &vmess_link(&node.to_string())).unwrap();
            assert_eq!(feed.skipped, 0);
            assert_eq!(feed.nodes.len(), 1);
            let spec = feed.nodes[0].tunnel.as_ref().unwrap();
            assert_eq!(spec["transport"]["path"], expected);
        }
    }

    #[test]
    fn tunnel_scheme_case_preserves_payload_and_identity() {
        let vmess = vmess_link(r#"{"add":"vm.example","port":443,"id":"CaseSensitive"}"#);
        let ss = base64::engine::general_purpose::STANDARD.encode("aes-128-gcm:Example");
        let feed = format!("{vmess}ss://{ss}@ss.example:8388");
        let original = parse_feed("raw", &feed).unwrap();
        assert_eq!((original.nodes.len(), original.skipped), (2, 0));
        for (vm, shadowsocks) in [("VMESS", "SS"), ("VmEsS", "Ss")] {
            let changed = feed
                .replace("vmess://", &format!("{vm}://"))
                .replace("ss://", &format!("{shadowsocks}://"));
            let parsed = parse_feed("raw", &changed).unwrap();
            assert_eq!((parsed.nodes.len(), parsed.skipped), (2, 0));
            assert_eq!(parsed, original);
            let combined = parse_feed("raw", &format!("{feed}\n{changed}")).unwrap();
            assert_eq!(combined, original);
        }
    }

    #[test]
    fn vmess_allow_insecure_is_unconditional() {
        // M6: allowInsecure must reach the spec regardless of other TLS fields.
        let feed = parse_feed(
            "raw",
            &vmess_link(
                r#"{"add":"v.example.com","port":443,"id":"uuid-1","net":"ws","path":"/ray","tls":"tls","fp":"chrome","allowInsecure":"1"}"#,
            ),
        )
        .unwrap();
        let spec = feed.nodes[0].tunnel.as_ref().unwrap();
        assert_eq!(spec["tls"]["insecure"], json!(true));
        // Absent allowInsecure stays false (never trust-by-default).
        let feed = parse_feed(
            "raw",
            &vmess_link(
                r#"{"add":"v.example.com","port":443,"id":"uuid-1","net":"tcp","tls":"tls"}"#,
            ),
        )
        .unwrap();
        assert_eq!(
            feed.nodes[0].tunnel.as_ref().unwrap()["tls"]["insecure"],
            json!(false)
        );
    }

    #[test]
    fn omitted_security_defaults_to_plain_vless_and_tls_trojan() {
        // M7: plain vless links routinely omit `security`; forcing TLS breaks them.
        let feed = parse_feed(
            "raw",
            "vless://uuid-p@plain.example.com:80?type=ws&path=/v\n",
        )
        .unwrap();
        let spec = feed.nodes[0].tunnel.as_ref().unwrap();
        assert!(
            spec.get("tls").is_none(),
            "plain vless must not carry TLS: {spec}"
        );
        // Trojan is TLS by definition even without the parameter.
        let feed = parse_feed("raw", "trojan://pw@t.example.com:443\n").unwrap();
        let spec = feed.nodes[0].tunnel.as_ref().unwrap();
        assert_eq!(spec["tls"]["enabled"], json!(true));
        assert_eq!(spec["tls"]["server_name"], json!("t.example.com"));
        // Explicit security=none on trojan disables TLS.
        let feed = parse_feed("raw", "trojan://pw@t.example.com:80?security=none\n").unwrap();
        assert!(feed.nodes[0].tunnel.as_ref().unwrap().get("tls").is_none());
    }

    #[test]
    fn unsupported_transports_and_plugins_are_skipped_not_imported_dead() {
        // L3: transports sing-box cannot serve here must count as skipped.
        let feed = parse_feed(
            "raw",
            &vmess_link(r#"{"add":"k.example.com","port":443,"id":"uuid-k","net":"kcp"}"#),
        )
        .unwrap();
        assert_eq!(feed.nodes.len(), 0);
        assert_eq!(feed.skipped, 1);
        let feed = parse_feed(
            "raw",
            "vless://uuid-q@q.example.com:443?type=quic&security=tls\n",
        )
        .unwrap();
        assert_eq!(feed.nodes.len(), 0);
        assert_eq!(feed.skipped, 1);
        // ss with an obfs/v2ray plugin needs a sidecar the gateway does not run.
        let userinfo = base64::engine::general_purpose::URL_SAFE_NO_PAD.encode("aes-256-gcm:pw");
        let feed = parse_feed(
            "raw",
            &format!("ss://{userinfo}@s.example.com:8388/?plugin=obfs-local%3Bobfs%3Dhttp\n"),
        )
        .unwrap();
        assert_eq!(feed.nodes.len(), 0);
        assert_eq!(feed.skipped, 1);
        // Clash: unsupported network on an otherwise valid node.
        let feed = parse_feed(
            "clash",
            "proxies:\n  - name: k\n    type: vmess\n    server: k.example.com\n    port: 443\n    uuid: uuid-k\n    network: kcp\n",
        )
        .unwrap();
        assert_eq!(feed.nodes.len(), 0);
        assert_eq!(feed.skipped, 1);
        // Clash SS with a plugin (obfs/v2ray-plugin) must skip too — the
        // gateway runs no plugin sidecar, so importing it as plain SS is dead.
        let feed = parse_feed(
            "clash",
            "proxies:\n  - name: p\n    type: ss\n    server: p.example.com\n    port: 8388\n    cipher: aes-256-gcm\n    password: pw\n    plugin: obfs\n    plugin-opts:\n      mode: http\n",
        )
        .unwrap();
        assert_eq!(feed.nodes.len(), 0);
        assert_eq!(feed.skipped, 1);
    }

    #[test]
    fn clash_numeric_credentials_are_accepted() {
        // M5: airports emit unquoted numeric passwords/uuids; the whole
        // document must not fail on one typed field.
        let feed = parse_feed(
            "clash",
            "proxies:\n  - name: h\n    type: http\n    server: h.example.com\n    port: 8080\n    username: 10001\n    password: 123456\n  - name: s\n    type: ss\n    server: s.example.com\n    port: 8388\n    cipher: aes-256-gcm\n    password: 654321\n  - name: t\n    type: trojan\n    server: t.example.com\n    port: 443\n    password: 999888\n",
        )
        .unwrap();
        assert_eq!(feed.nodes.len(), 3);
        assert_eq!(feed.skipped, 0);
        assert_eq!(feed.nodes[0].username, "10001");
        assert_eq!(feed.nodes[0].password, "123456");
        assert_eq!(
            feed.nodes[1].tunnel.as_ref().unwrap()["password"],
            json!("654321")
        );
        assert_eq!(
            feed.nodes[2].tunnel.as_ref().unwrap()["password"],
            json!("999888")
        );
    }

    #[test]
    fn clash_parse_error_never_leaks_node_credentials() {
        // M5: serde_yaml errors embed the offending literal (a password) and
        // land in the public last_error field — only the sanitized label may escape.
        let error = parse_feed(
            "clash",
            "proxies:\n  - name: bad\n    type: http\n    server: h.example.com\n    port: [8080\n    password: SUPER_SECRET_PW\n",
        )
        .unwrap_err();
        assert_eq!(error, "invalid clash subscription");
        assert!(!error.contains("SUPER_SECRET_PW"));
    }
}
