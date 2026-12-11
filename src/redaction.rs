//! HTTP 请求、响应和代理的调试输出脱敏。
// [INPUT]: 依赖 reqwest 的 URL 解析。
// [OUTPUT]: 提供脱敏包装类型和敏感请求头识别函数。
// [POS]: 供 HTTP DTO 和代理格式化 Debug 输出。
// [PROTOCOL]: 变更时更新此头部，然后检查 CLAUDE.md

use std::fmt;

/// Debug 辅助：body 仅长度。
pub(super) struct BodyDebug(pub(super) Option<usize>);

impl fmt::Debug for BodyDebug {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.0 {
            None => write!(f, "None"),
            Some(n) => write!(f, "Some(<{n} bytes>)"),
        }
    }
}

/// Debug 辅助：敏感 header 脱敏。
pub(super) struct RedactedHeaders<'a>(pub(super) &'a [(String, String)]);

/// Debug 辅助：只保留 URL 的安全 origin（scheme/host/port）。
///
/// path、query 名和值、userinfo、fragment 一律不输出；解析失败或没有 host 时
/// fail-closed，且不回显原文。
pub(super) struct RedactedUrl<'a>(pub(super) &'a str);

impl fmt::Debug for RedactedUrl<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let Ok(url) = reqwest::Url::parse(self.0) else {
            return f.write_str("\"<invalid-url-redacted>\"");
        };
        if url.cannot_be_a_base() || url.host().is_none() {
            return f.write_str("\"<invalid-url-redacted>\"");
        }
        fmt::Debug::fmt(&url.origin().ascii_serialization(), f)
    }
}

impl fmt::Debug for RedactedHeaders<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut list = f.debug_list();
        for (name, value) in self.0 {
            if is_sensitive_header_name(name) {
                list.entry(&(name.as_str(), "***"));
            } else {
                list.entry(&(name.as_str(), value.as_str()));
            }
        }
        list.finish()
    }
}

/// 判断 header 名是否敏感（Authorization / Cookie / *token* / *secret* / *api-key* 等）。
///
/// # Examples
///
/// ```
/// use transportx::is_sensitive_header_name;
///
/// assert!(is_sensitive_header_name("Authorization"));
/// assert!(is_sensitive_header_name("X-Auth-Token"), "按子串识别 token");
/// assert!(!is_sensitive_header_name("content-type"), "普通头不脱敏");
/// ```
#[must_use]
pub fn is_sensitive_header_name(name: &str) -> bool {
    let n = name.to_ascii_lowercase();
    matches!(
        n.as_str(),
        "authorization"
            | "proxy-authorization"
            | "cookie"
            | "set-cookie"
            | "x-api-key"
            | "x-auth-token"
            // OKX v5 鉴权头（勿把 passphrase/key 打进 Debug）
            | "ok-access-key"
            | "ok-access-sign"
            | "ok-access-timestamp"
            | "ok-access-passphrase"
    ) || n.contains("token")
        || n.contains("secret")
        || n.contains("password")
        || n.contains("api-key")
        || n.contains("apikey")
        || n.contains("passphrase")
}
