//! reqwest 默认 HTTP 驱动。
// [INPUT]: 依赖 crate 根的 HTTP 边界与 client、response 子模块。
// [OUTPUT]: 提供默认 HTTP 驱动、可单独读取的响应头和有界响应体。
// [POS]: 执行 HTTP 请求，映射错误并限制请求和响应体大小。
// [PROTOCOL]: 变更时更新此头部，然后检查 CLAUDE.md
//!
//! 公开类型 [`ReqwestHttpDriver`] 经 crate 根 `pub use` 导出，路径与拆分前一致；
//! 本模块只承载实现，不含边界 trait（见 crate 根的 [`crate::HttpDriver`]）。

use std::fmt;
use std::num::NonZeroUsize;
use std::time::Duration;

use async_trait::async_trait;
use bytes::Bytes;
use reqwest::header::{HeaderValue, AUTHORIZATION};
use reqwest::{Client, Method, Request};

use crate::{
    HttpDetailedResponse, HttpDriver, HttpRequest, HttpResponse, ProxyConfig, TlsConfig,
    TransportError, DEFAULT_MAX_REDIRECTS, DEFAULT_MAX_REQUEST_BODY_BYTES,
    DEFAULT_MAX_RESPONSE_BODY_BYTES, DEFAULT_REQUEST_TIMEOUT,
};

mod client;
mod response;

use response::HeaderCapture;
pub use response::{HttpResponseWithHeaders, PendingHttpResponse};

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
}

impl ReqwestHttpDriver {
    /// 发送请求并交付响应头，之后可按需读取同一响应的体。
    ///
    /// 所有已收到的 HTTP 状态码均可交付，包括 429。读头和读体共用原请求的总超时。
    ///
    /// # Errors
    ///
    /// 请求无效、请求体超限、连接或发送失败、读头超时时返回 [`TransportError`]。
    pub async fn send_head(
        &self,
        request: HttpRequest,
    ) -> Result<PendingHttpResponse, TransportError> {
        let request = self.build_request(request)?;
        let response = self
            .client
            .execute(request)
            .await
            .map_err(map_reqwest_error)?;
        Ok(PendingHttpResponse::new(
            response,
            self.max_response_body_bytes,
        ))
    }

    /// 执行请求并返回详细响应，可为本次请求指定响应体上限（字节）。
    ///
    /// `None` 沿用驱动配置。`Some` 替换本次响应体上限，同时用于
    /// `Content-Length` 预检和分块读取。默认驱动上限为 16 MiB。
    ///
    /// HTTP 429 在读体前返回状态码、响应头和空响应体。
    /// 通过 [`HttpDetailedResponse::header`] 读取 `Retry-After` 的文本值。
    /// 原始字节可通过 [`Self::execute_with_raw_retry_after`] 读取。
    ///
    /// # Errors
    ///
    /// 传输失败、请求无效或载荷超限时返回 [`TransportError`]。
    pub async fn execute_detailed_with_limit(
        &self,
        request: HttpRequest,
        max_response_bytes: Option<NonZeroUsize>,
    ) -> Result<HttpDetailedResponse, TransportError> {
        self.send_head(request)
            .await?
            .into_legacy_response(
                HeaderCapture::CollectIncludingRateLimited,
                max_response_bytes,
            )
            .await
    }

    /// 执行请求并返回详细响应及首个 `Retry-After` 头值的原始字节。
    ///
    /// 响应体上限和 HTTP 429 行为与 [`Self::execute_detailed_with_limit`] 一致。
    /// 头名匹配忽略大小写。缺少该头时原始字节为 `None`。
    /// 非 UTF-8 值仍返回 `Some`，HTTP 429 或 503 的 `retry_after` 为 `None`。
    ///
    /// # Errors
    ///
    /// 传输失败、请求无效或载荷超限时返回 [`TransportError`]。
    pub async fn execute_with_raw_retry_after(
        &self,
        request: HttpRequest,
        max_response_bytes: Option<NonZeroUsize>,
    ) -> Result<(HttpDetailedResponse, Option<Bytes>), TransportError> {
        let response = self.send_head(request).await?;
        let raw_retry_after = response.retry_after_raw().map(Bytes::copy_from_slice);
        let detailed = response
            .into_legacy_response(
                HeaderCapture::CollectIncludingRateLimited,
                max_response_bytes,
            )
            .await?;
        Ok((detailed, raw_retry_after))
    }

    pub(crate) fn build_request(&self, request: HttpRequest) -> Result<Request, TransportError> {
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
            builder = if name.eq_ignore_ascii_case(AUTHORIZATION.as_str()) {
                let mut value = HeaderValue::try_from(value).map_err(|_| {
                    TransportError::ProtocolViolation("Authorization 头包含非法字节".into())
                })?;
                value.set_sensitive(true);
                builder.header(AUTHORIZATION, value)
            } else {
                builder.header(name, value)
            };
        }
        if let Some(body) = request.body {
            builder = builder.body(body);
        }
        builder.build().map_err(map_reqwest_error)
    }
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

/// 将请求构建、连接、发送或读头阶段的 reqwest 错误映射为 [`TransportError`]。
pub(crate) fn map_reqwest_error(error: reqwest::Error) -> TransportError {
    let error = error.without_url();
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
        self.send_head(request)
            .await?
            .into_legacy_response(HeaderCapture::Skip, None)
            .await
            .map(HttpDetailedResponse::into_response)
    }

    async fn execute_detailed(
        &self,
        request: HttpRequest,
    ) -> Result<HttpDetailedResponse, TransportError> {
        self.send_head(request)
            .await?
            .into_legacy_response(HeaderCapture::Collect, None)
            .await
    }
}
