//! 将 HTTP 驱动配置应用到 reqwest 客户端。
// [INPUT]: 依赖 HTTP 驱动配置、TLS 模式、代理构造函数与构建错误映射。
// [OUTPUT]: 提供默认 HTTP 驱动的完整构造入口。
// [POS]: 构造 HTTP 客户端并从文件或内存加入可信 CA。
// [PROTOCOL]: 变更时更新此头部，然后检查 CLAUDE.md

use std::time::Duration;

use reqwest::{Certificate, Client, ClientBuilder};

use super::{map_client_build_error, HttpDriverConfig, RedirectPolicy, ReqwestHttpDriver};
use crate::{build_reqwest_proxy, ProxyConfig, TlsConfig, TlsMode, TransportError};

impl ReqwestHttpDriver {
    /// 完整构造：超时 / 体限 / TLS / 代理。
    ///
    /// # Errors
    ///
    /// 当 TLS 或代理配置无效、读取自定义 CA 失败或构建底层 `reqwest::Client` 失败时返回 [`TransportError`]。
    pub fn builder(
        timeout: Option<Duration>,
        max_response_body_bytes: usize,
        max_request_body_bytes: usize,
        tls: Option<TlsConfig>,
        proxy: Option<ProxyConfig>,
    ) -> Result<Self, TransportError> {
        Self::from_config(HttpDriverConfig {
            timeout,
            max_response_body_bytes,
            max_request_body_bytes,
            tls,
            proxy,
            ..HttpDriverConfig::default()
        })
    }

    /// 从 [`HttpDriverConfig`] 构造驱动（支持独立连接超时、重定向策略与 `.no_proxy()` 隔离）。
    ///
    /// # Errors
    ///
    /// 当 TLS 或代理配置无效、读取自定义 CA 失败或构建底层 `reqwest::Client` 失败时返回 [`TransportError`]。
    pub fn from_config(config: HttpDriverConfig) -> Result<Self, TransportError> {
        let mut builder = Client::builder();
        if let Some(timeout) = config.timeout {
            builder = builder.timeout(timeout);
        }
        if let Some(connect_timeout) = config.connect_timeout {
            builder = builder.connect_timeout(connect_timeout);
        }
        if let Some(tls) = config.tls {
            if !tls.sni {
                return Err(TransportError::ProtocolViolation(
                    "SNI=false 当前未接线，拒绝静默忽略".into(),
                ));
            }
            match tls.mode {
                TlsMode::SystemRoots => {}
                TlsMode::CustomCa { path } => {
                    let pem = std::fs::read(&path).map_err(|e| {
                        TransportError::Io(Box::new(std::io::Error::new(
                            e.kind(),
                            format!("read custom CA {}: {e}", path.display()),
                        )))
                    })?;
                    builder = add_pem_roots(builder, &pem)?;
                }
                TlsMode::CustomCaPem(pem) => {
                    builder = add_pem_roots(builder, &pem)?;
                }
                TlsMode::InsecureDevOnly => {
                    builder = builder.danger_accept_invalid_certs(true);
                }
            }
        }
        if config.ignore_env_proxy {
            builder = builder.no_proxy();
        }
        if let Some(proxy_cfg) = config.proxy {
            builder = builder.proxy(build_reqwest_proxy(&proxy_cfg)?);
        }
        let redirect = match config.redirect_policy {
            RedirectPolicy::None => reqwest::redirect::Policy::none(),
            RedirectPolicy::Limited(max) => reqwest::redirect::Policy::limited(max),
        };
        builder = builder.redirect(redirect);
        let client = builder.build().map_err(map_client_build_error)?;
        Ok(Self {
            client,
            max_response_body_bytes: config.max_response_body_bytes,
            max_request_body_bytes: config.max_request_body_bytes,
        })
    }
}

fn add_pem_roots(mut builder: ClientBuilder, pem: &[u8]) -> Result<ClientBuilder, TransportError> {
    std::str::from_utf8(pem)
        .map_err(|_| TransportError::ProtocolViolation("invalid CA pem: not utf-8".into()))?;
    let certificates = Certificate::from_pem_bundle(pem).map_err(map_client_build_error)?;
    if certificates.is_empty() {
        return Err(TransportError::ProtocolViolation(
            "invalid CA pem: no certificates".into(),
        ));
    }
    for certificate in certificates {
        builder = builder.add_root_certificate(certificate);
    }
    Ok(builder)
}
