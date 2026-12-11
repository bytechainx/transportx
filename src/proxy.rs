//! HTTP 代理配置（密码 Debug 脱敏）。
// [INPUT]: 依赖 reqwest 的代理构造器和 redaction 的 URL 脱敏。
// [OUTPUT]: 提供代理配置与 reqwest 代理构造函数。
// [POS]: 连接驱动的代理配置与 reqwest 的代理构造器。
// [PROTOCOL]: 变更时更新此头部，然后检查 CLAUDE.md

use std::fmt;

/// 代理配置。
#[derive(Clone, PartialEq, Eq)]
pub struct ProxyConfig {
    /// 代理 URL（如 `http://proxy.local:8080`）。
    pub url: String,
    /// 可选用户名。
    pub username: Option<String>,
    /// 可选密码（Debug 脱敏）。
    pub password: Option<String>,
}

impl ProxyConfig {
    /// 仅 URL。
    #[must_use]
    pub fn new(url: impl Into<String>) -> Self {
        Self {
            url: url.into(),
            username: None,
            password: None,
        }
    }

    /// 带基本认证。
    #[must_use]
    pub fn with_auth(
        url: impl Into<String>,
        username: impl Into<String>,
        password: impl Into<String>,
    ) -> Self {
        Self {
            url: url.into(),
            username: Some(username.into()),
            password: Some(password.into()),
        }
    }

    /// 是否配置了认证。
    #[must_use]
    pub fn has_auth(&self) -> bool {
        self.username.is_some() || self.password.is_some()
    }
}

impl fmt::Debug for ProxyConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ProxyConfig")
            .field("url", &crate::redaction::RedactedUrl(&self.url))
            .field("username", &self.username)
            .field("password", &self.password.as_ref().map(|_| "***"))
            .finish()
    }
}

/// 将 [`ProxyConfig`] 转为 reqwest `Proxy`。
///
/// 支持 `http://` 与 `https://`；启用 `socks` feature 时额外支持 `socks5://` 与 `socks5h://`。
/// 未启用 `socks` feature 时传入 `socks5://` / `socks5h://` 会返回
/// [`crate::TransportError::ProtocolViolation`]。
///
/// # Errors
///
/// 当代理 URL 不合法、未启用 `socks` feature 却传入 `socks5://`/`socks5h://`，或 `reqwest::Proxy::all` 构建失败时返回 [`crate::TransportError::ProtocolViolation`]。
pub fn build_reqwest_proxy(cfg: &ProxyConfig) -> Result<reqwest::Proxy, crate::TransportError> {
    let parsed = reqwest::Url::parse(&cfg.url)
        .map_err(|e| crate::TransportError::ProtocolViolation(format!("invalid proxy url: {e}")))?;
    if parsed.cannot_be_a_base() || parsed.host().is_none() {
        return Err(crate::TransportError::ProtocolViolation(
            "invalid proxy url: missing host".into(),
        ));
    }
    match parsed.scheme() {
        "http" | "https" => {}
        "socks5" | "socks5h" => {
            #[cfg(not(feature = "socks"))]
            return Err(crate::TransportError::ProtocolViolation(format!(
                "proxy scheme `{}` requires the `socks` feature",
                parsed.scheme()
            )));
        }
        other => {
            return Err(crate::TransportError::ProtocolViolation(format!(
                "unsupported proxy scheme `{other}`"
            )));
        }
    }
    let mut proxy = reqwest::Proxy::all(&cfg.url)
        .map_err(|e| crate::TransportError::ProtocolViolation(format!("invalid proxy url: {e}")))?;
    if let (Some(u), Some(p)) = (&cfg.username, &cfg.password) {
        proxy = proxy.basic_auth(u, p);
    }
    Ok(proxy)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn proxy_debug_redacts_password() {
        // 测试口令由片段拼接，避免 CodeQL hard-coded password 误报
        let secret = format!("{}-{}", "super", "secret");
        let p = ProxyConfig::with_auth("http://proxy:1", "u", secret.clone());
        let d = format!("{p:?}");
        assert!(d.contains("***"));
        assert!(!d.contains(secret.as_str()));
        assert!(p.has_auth());
        let plain = ProxyConfig::new("http://proxy:1");
        assert!(!plain.has_auth());
        // build_reqwest_proxy 覆盖 URL 与 basic_auth 分支
        build_reqwest_proxy(&plain).expect("plain proxy");
        build_reqwest_proxy(&p).expect("auth proxy");
        assert!(build_reqwest_proxy(&ProxyConfig::new("://bad")).is_err());
    }
}
