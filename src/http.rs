//! reqwest 默认 HTTP 驱动。
//!
//! 公开类型 [`ReqwestHttpDriver`] 经 crate 根 `pub use` 导出，路径与拆分前一致；
//! 本模块只承载实现，不含边界 trait（见 crate 根的 [`crate::HttpDriver`]）。

use std::fmt;
use std::time::{Duration, SystemTime};

use async_trait::async_trait;
use bytes::Bytes;
use reqwest::header::HeaderMap;
use reqwest::{Client, Method};

use crate::{
    build_reqwest_proxy, parse_retry_after_at, HttpDetailedResponse, HttpDriver, HttpRequest,
    HttpResponse, ProxyConfig, TlsConfig, TlsMode, TransportError, DEFAULT_MAX_REDIRECTS,
    DEFAULT_MAX_REQUEST_BODY_BYTES, DEFAULT_MAX_RESPONSE_BODY_BYTES, DEFAULT_REQUEST_TIMEOUT,
};

/// HTTP 重定向跟随策略。
#[non_exhaustive]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RedirectPolicy {
    /// 禁止自动跟随任何 HTTP 重定向（3xx 响应原样返回）。
    None,
    /// 最多跟随指定次数的 HTTP 重定向（默认 10 次，与 reqwest 默认一致）。
    Limited(usize),
}

impl Default for RedirectPolicy {
    fn default() -> Self {
        Self::Limited(DEFAULT_MAX_REDIRECTS)
    }
}

/// [`ReqwestHttpDriver`] 完整构建配置。
///
/// 默认值保持生产 fail-closed 约束：30s 总超时、无独立连接超时、16 MiB 请求/响应体上限、
/// 最多 10 次重定向、遵循系统环境代理；可经链式方法覆写后交由
/// [`ReqwestHttpDriver::from_config`] 构造驱动。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HttpDriverConfig {
    /// 请求总超时；`None` 表示显式关闭总超时。
    pub timeout: Option<Duration>,
    /// 独立 TCP / TLS 连接超时；`None` 表示不单独设置连接超时。
    pub connect_timeout: Option<Duration>,
    /// 响应体上限（字节）；`0` 表示关闭上限。
    pub max_response_body_bytes: usize,
    /// 请求体上限（字节）；`0` 表示关闭上限。
    pub max_request_body_bytes: usize,
    /// 可选 TLS 配置；`None` 表示系统根证书默认。
    pub tls: Option<TlsConfig>,
    /// 可选显式代理配置。
    pub proxy: Option<ProxyConfig>,
    /// 为 `true` 时对底层客户端显式调用 `.no_proxy()`，阻断 `HTTP_PROXY`/`HTTPS_PROXY`/`ALL_PROXY`/`NO_PROXY` 隐式劫持。
    pub ignore_env_proxy: bool,
    /// HTTP 重定向策略。
    pub redirect_policy: RedirectPolicy,
}

impl Default for HttpDriverConfig {
    fn default() -> Self {
        Self {
            timeout: Some(DEFAULT_REQUEST_TIMEOUT),
            connect_timeout: None,
            max_response_body_bytes: DEFAULT_MAX_RESPONSE_BODY_BYTES,
            max_request_body_bytes: DEFAULT_MAX_REQUEST_BODY_BYTES,
            tls: None,
            proxy: None,
            ignore_env_proxy: false,
            redirect_policy: RedirectPolicy::default(),
        }
    }
}

impl HttpDriverConfig {
    /// 使用生产默认参数创建配置。
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// 设置请求总超时；`None` 表示关闭总超时。
    #[must_use]
    pub fn with_timeout(mut self, timeout: Option<Duration>) -> Self {
        self.timeout = timeout;
        self
    }

    /// 设置独立 TCP / TLS 连接超时；`None` 表示不单独设置连接超时。
    #[must_use]
    pub fn with_connect_timeout(mut self, connect_timeout: Option<Duration>) -> Self {
        self.connect_timeout = connect_timeout;
        self
    }

    /// 设置响应体与请求体字节上限；`0` 表示关闭对应上限。
    #[must_use]
    pub fn with_limits(
        mut self,
        max_response_body_bytes: usize,
        max_request_body_bytes: usize,
    ) -> Self {
        self.max_response_body_bytes = max_response_body_bytes;
        self.max_request_body_bytes = max_request_body_bytes;
        self
    }

    /// 设置 TLS 配置。
    #[must_use]
    pub fn with_tls(mut self, tls: TlsConfig) -> Self {
        self.tls = Some(tls);
        self
    }

    /// 设置显式代理配置。
    #[must_use]
    pub fn with_proxy(mut self, proxy: ProxyConfig) -> Self {
        self.proxy = Some(proxy);
        self
    }

    /// 控制是否忽略进程环境代理（`HTTP_PROXY`/`HTTPS_PROXY`/`ALL_PROXY`/`NO_PROXY`）。
    #[must_use]
    #[expect(
        clippy::fn_params_excessive_bools,
        reason = "公开 builder 开关 API，保持单 bool 形参语义清晰"
    )]
    pub fn with_ignore_env_proxy(mut self, ignore_env_proxy: bool) -> Self {
        self.ignore_env_proxy = ignore_env_proxy;
        self
    }

    /// 设置 HTTP 重定向策略。
    #[must_use]
    pub fn with_redirect_policy(mut self, redirect_policy: RedirectPolicy) -> Self {
        self.redirect_policy = redirect_policy;
        self
    }
}

/// reqwest-backed HTTP driver. The reqwest type remains private to this crate.
///
/// 默认 [`Debug`] **不**展开内部 `Client`。
#[derive(Clone)]
pub struct ReqwestHttpDriver {
    client: Client,
    max_response_body_bytes: usize,
    max_request_body_bytes: usize,
}

impl fmt::Debug for ReqwestHttpDriver {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ReqwestHttpDriver")
            .field("max_response_body_bytes", &self.max_response_body_bytes)
            .field("max_request_body_bytes", &self.max_request_body_bytes)
            .finish_non_exhaustive()
    }
}

impl ReqwestHttpDriver {
    /// 构建驱动：默认 **30s** 总超时 + 16 MiB 请求/响应体上限。
    ///
    /// # Errors
    ///
    /// 当底层 `reqwest::Client` 构建失败时返回 [`TransportError`]。
    pub fn new() -> Result<Self, TransportError> {
        Self::with_timeout(Some(DEFAULT_REQUEST_TIMEOUT))
    }

    /// 构建驱动：可选总超时；体上限仍为默认 16 MiB。
    ///
    /// `timeout = None` 表示**显式**关闭超时（测试/特殊路径）；生产请优先 [`Self::new`]。
    ///
    /// # Errors
    ///
    /// 当底层 `reqwest::Client` 构建失败时返回 [`TransportError`]。
    pub fn with_timeout(timeout: Option<Duration>) -> Result<Self, TransportError> {
        Self::with_limits(
            timeout,
            DEFAULT_MAX_RESPONSE_BODY_BYTES,
            DEFAULT_MAX_REQUEST_BODY_BYTES,
        )
    }

    /// 完整限制构造。
    ///
    /// - `max_*_bytes == 0`：关闭对应体上限（仅测试逃生口）。
    ///
    /// # Errors
    ///
    /// 当底层 `reqwest::Client` 构建失败时返回 [`TransportError`]。
    pub fn with_limits(
        timeout: Option<Duration>,
        max_response_body_bytes: usize,
        max_request_body_bytes: usize,
    ) -> Result<Self, TransportError> {
        Self::builder(
            timeout,
            max_response_body_bytes,
            max_request_body_bytes,
            None,
            None,
        )
    }

    /// 带 TLS 配置。
    ///
    /// # Errors
    ///
    /// 当 TLS 配置不合法、自定义 CA 读取/解析失败或客户端构建失败时返回 [`TransportError`]。
    pub fn with_tls(tls: TlsConfig) -> Result<Self, TransportError> {
        Self::builder(
            Some(DEFAULT_REQUEST_TIMEOUT),
            DEFAULT_MAX_RESPONSE_BODY_BYTES,
            DEFAULT_MAX_REQUEST_BODY_BYTES,
            Some(tls),
            None,
        )
    }

    /// 带代理配置。
    ///
    /// # Errors
    ///
    /// 当代理 URL 不合法或客户端构建失败时返回 [`TransportError`]。
    pub fn with_proxy(proxy: ProxyConfig) -> Result<Self, TransportError> {
        Self::builder(
            Some(DEFAULT_REQUEST_TIMEOUT),
            DEFAULT_MAX_RESPONSE_BODY_BYTES,
            DEFAULT_MAX_REQUEST_BODY_BYTES,
            None,
            Some(proxy),
        )
    }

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
                    // 当前 reqwest TLS 后端的 from_pem 对多数非法输入返回 Ok，
                    // 真正的编码错误往往在 Client::build。先做 PEM 头校验以便可测失败路径。
                    let pem_text = std::str::from_utf8(&pem).map_err(|_| {
                        TransportError::ProtocolViolation("invalid CA pem: not utf-8".into())
                    })?;
                    if !pem_text.contains("-----BEGIN CERTIFICATE-----") {
                        return Err(TransportError::ProtocolViolation(
                            "invalid CA pem: missing BEGIN CERTIFICATE".into(),
                        ));
                    }
                    // from_pem 在现后端通常延迟到 build 才报告编码错误；若后端在此
                    // 提前拒绝，也必须返回结构化错误，不能在库代码中 panic。
                    let cert =
                        reqwest::Certificate::from_pem(&pem).map_err(map_client_build_error)?;
                    builder = builder.add_root_certificate(cert);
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

    async fn execute_inner(
        &self,
        request: HttpRequest,
        capture: HeaderCapture,
    ) -> Result<HttpDetailedResponse, TransportError> {
        if let Some(ref body) = request.body {
            if self.max_request_body_bytes > 0 && body.len() > self.max_request_body_bytes {
                return Err(TransportError::PayloadTooLarge {
                    kind: "request_body",
                    limit: self.max_request_body_bytes,
                    got: body.len(),
                });
            }
        }
        let method = Method::from_bytes(request.method.as_bytes())
            .map_err(|error| TransportError::ProtocolViolation(error.to_string()))?;
        let mut builder = self.client.request(method, &request.url);
        for (name, value) in request.headers {
            builder = builder.header(name, value);
        }
        if let Some(body) = request.body {
            builder = builder.body(body);
        }
        let request = builder.build().map_err(map_reqwest_error)?;
        let mut response = self
            .client
            .execute(request)
            .await
            .map_err(map_reqwest_error)?;
        let status = response.status().as_u16();
        let retry_after = matches!(status, 429 | 503)
            .then(|| extract_retry_after(response.headers(), SystemTime::now()))
            .flatten();
        if status == 429 {
            return Err(TransportError::RateLimited { retry_after });
        }
        let headers = match capture {
            HeaderCapture::Skip => Vec::new(),
            HeaderCapture::Collect => response
                .headers()
                .iter()
                .filter_map(|(name, value)| {
                    value
                        .to_str()
                        .ok()
                        .map(|v| (name.as_str().to_owned(), v.to_owned()))
                })
                .collect(),
        };
        if let Some(cl) = response.content_length() {
            let cl = usize::try_from(cl).unwrap_or(usize::MAX);
            if self.max_response_body_bytes > 0 && cl > self.max_response_body_bytes {
                return Err(TransportError::PayloadTooLarge {
                    kind: "response_body",
                    limit: self.max_response_body_bytes,
                    got: cl,
                });
            }
        }
        let mut body = Vec::new();
        while let Some(chunk) = response.chunk().await.map_err(map_reqwest_error)? {
            let got = body.len().saturating_add(chunk.len());
            if self.max_response_body_bytes > 0 && got > self.max_response_body_bytes {
                return Err(TransportError::PayloadTooLarge {
                    kind: "response_body",
                    limit: self.max_response_body_bytes,
                    got,
                });
            }
            body.extend_from_slice(&chunk);
        }
        Ok(HttpDetailedResponse {
            status,
            headers,
            body: Bytes::from(body),
            retry_after,
        })
    }
}

enum HeaderCapture {
    Skip,
    Collect,
}

fn extract_retry_after(headers: &HeaderMap, now: SystemTime) -> Option<Duration> {
    headers
        .get(reqwest::header::RETRY_AFTER)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| parse_retry_after_at(value, now))
}

/// `ClientBuilder::build` 失败映射（构建期错误统一为 Io）。
pub(crate) fn map_client_build_error(error: reqwest::Error) -> TransportError {
    TransportError::Io(Box::new(error))
}

/// `reqwest::Error` 超时分类标志，避免函数签名使用裸 `bool` 参数。
#[derive(Debug, Clone, Copy)]
pub(crate) struct ReqwestErrorFlags {
    pub(crate) is_timeout: bool,
    pub(crate) is_connect: bool,
}

/// 将 reqwest 错误映射为 [`TransportError`]。
///
/// 仅在 crate 内复用，保持构建请求、执行请求和读取响应的映射一致。
pub(crate) fn map_reqwest_error(error: reqwest::Error) -> TransportError {
    let flags = ReqwestErrorFlags {
        is_timeout: error.is_timeout(),
        is_connect: error.is_connect(),
    };
    if let Some(timeout) = classify_reqwest_timeout(flags) {
        timeout
    } else if error.is_builder() {
        TransportError::ProtocolViolation(error.to_string())
    } else {
        TransportError::Io(Box::new(error))
    }
}

pub(crate) fn classify_reqwest_timeout(flags: ReqwestErrorFlags) -> Option<TransportError> {
    if !flags.is_timeout {
        None
    } else if flags.is_connect {
        Some(TransportError::ConnectTimeout)
    } else {
        Some(TransportError::ReadTimeout)
    }
}

#[async_trait]
impl HttpDriver for ReqwestHttpDriver {
    async fn execute(&self, request: HttpRequest) -> Result<HttpResponse, TransportError> {
        self.execute_inner(request, HeaderCapture::Skip)
            .await
            .map(HttpDetailedResponse::into_response)
    }

    async fn execute_detailed(
        &self,
        request: HttpRequest,
    ) -> Result<HttpDetailedResponse, TransportError> {
        self.execute_inner(request, HeaderCapture::Collect).await
    }
}
