//! # transportx — 统一网络客户端抽象
// [INPUT]: 依赖默认驱动、连接池、代理、TLS 配置与脱敏模块。
// [OUTPUT]: 提供 HTTP 和 WebSocket 边界、默认驱动与内存 Mock。
// [POS]: crate 根定义传输契约，并显式导出各模块的公开 API。
// [PROTOCOL]: 变更时更新此头部，然后检查 CLAUDE.md
//!
//! 提供驱动无关的 HTTP / WebSocket 传输边界，以及基于 `reqwest` / `tokio-tungstenite`
//! 的默认驱动。驱动私有类型（`reqwest::Client`、tungstenite stream）封装在 crate 内部。
//!
//! ## 职责
//!
//! - 统一 HTTP / WebSocket 客户端侧传输边界
//! - 只承载传输，不承载业务契约
//! - 零内部耦合：可被任意 Rust 工程复用
//!
//! ## 非目标
//!
//! - 不实现重试 / 熔断 / 限流 / 调度
//! - 不成为应用的组合根
//!
//! ## 生产默认
//!
//! - [`HttpRequest`] / [`HttpResponse`] 默认 [`Debug`] **脱敏**（URL 仅 origin、敏感 header、body 长度）
//! - [`ReqwestHttpDriver::new`]：30s 总超时 + 16 MiB 请求/响应体上限
//! - `TungsteniteWsConnector::new`（`ws` feature，默认启用）：30s 连接超时 + 4 MiB 单帧上限
//! - 超限 → [`TransportError::PayloadTooLarge`]（fail-closed）
//! - TLS：[`TlsConfig`] / [`TlsMode`]；池：[`HttpClientPool`]；代理：[`ProxyConfig`]（Debug 脱敏）
//!
//! # 最小示例
//!
//! ```
//! use bytes::Bytes;
//! use transportx::{HttpDriver, HttpRequest, MockHttpTransport, TransportError};
//!
//! # #[tokio::main]
//! # async fn main() -> Result<(), TransportError> {
//! let mock = MockHttpTransport::new();
//! mock.set_get("https://api/ping", Bytes::from_static(b"{}"));
//!
//! let response = mock
//!     .execute(HttpRequest {
//!         method: "GET".into(),
//!         url: "https://api/ping".into(),
//!         headers: vec![],
//!         body: None,
//!     })
//!     .await?;
//!
//! assert_eq!(response.status, 200, "已登记的 GET 应返回 200");
//! # Ok(())
//! # }
//! ```

#![cfg_attr(
    test,
    allow(
        clippy::unwrap_used,
        clippy::expect_used,
        clippy::panic,
        clippy::unreachable,
        reason = "单元测试允许使用 unwrap/expect/panic/unreachable 快速失败"
    )
)]
#![forbid(unsafe_code)]
#![deny(missing_docs)]
#![deny(unreachable_pub)]

use async_trait::async_trait;
use bytes::Bytes;
use std::collections::HashMap;
use std::fmt;
use std::sync::RwLock;
use std::time::{Duration, SystemTime};

mod http;
mod pool;
mod proxy;
mod redaction;
mod tls;
#[cfg(feature = "ws")]
mod ws;
pub use http::{
    HttpDriverConfig, HttpResponseWithHeaders, PendingHttpResponse, RedirectPolicy,
    ReqwestHttpDriver,
};
pub use pool::{HttpClientLease, HttpClientPool, PoolConfig, SharedHttpClientPool};
pub use proxy::{build_reqwest_proxy, ProxyConfig};
#[doc(inline)]
pub use redaction::is_sensitive_header_name;
use redaction::{BodyDebug, RedactedHeaders, RedactedUrl};
pub use tls::{TlsConfig, TlsMode};
#[cfg(feature = "ws")]
pub use ws::TungsteniteWsConnector;

// ---------------------------------------------------------------------------
// Errors
// ---------------------------------------------------------------------------

/// 传输层失败错误；保留足够语义供重连 / 重试策略决策。
///
/// 标记 `#[non_exhaustive]`：随传输场景演进可能新增变体，外部 crate 的 match
/// 必须保留兜底臂；重试 / 熔断决策优先使用 [`Self::is_retryable`] 而非穷举变体。
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum TransportError {
    /// TCP / TLS 握手超时。
    #[error("connect timeout")]
    ConnectTimeout,
    /// 读响应头、旧 HTTP 接口的响应体或 WebSocket 帧超时。
    #[error("read timeout")]
    ReadTimeout,
    /// 两阶段 HTTP 接口读取响应体时达到原请求期限。
    #[error("读取 HTTP 响应体超时")]
    BodyTimeout,
    /// 两阶段 HTTP 接口读取响应体失败，例如对端提前关闭连接导致响应体截断。
    #[error("读取 HTTP 响应体失败：{0}")]
    BodyRead(#[source] Box<dyn std::error::Error + Send + Sync>),
    /// 连接已关闭；`clean` 表示是否为协议层正常关闭。
    #[error("connection closed ({clean})")]
    ConnectionClosed {
        /// `true` 表示对端/本端已完成协议关闭握手。
        clean: bool,
    },
    /// HTTP 429；可选 RFC 9110 `Retry-After`（整数秒或 HTTP-date）。
    #[error("rate limited{retry_after:?}")]
    RateLimited {
        /// 建议等待时长（来自 delay-seconds 或相对当前时间的 HTTP-date）。
        retry_after: Option<Duration>,
    },
    /// 连接池耗尽：资源临时不可用（可重试），不是协议违规。
    ///
    /// 调用方应退避后重试（参考 [`TransportError::is_retryable`]），
    /// 不得将其当作永久失败处理。
    #[error("连接池已耗尽（上限 {limit}）：资源临时不可用，可退避后重试")]
    PoolExhausted {
        /// 池的最大对象数上限。
        limit: usize,
    },
    /// 请求/响应/帧超过资源上限（fail-closed）。
    #[error("载荷过大: {kind} 上限 {limit} 字节，实际 {got} 字节")]
    PayloadTooLarge {
        /// 资源类别（`request_body` / `response_body` / `ws_frame` / `ws_message`）。
        kind: &'static str,
        /// 配置上限（字节）。
        limit: usize,
        /// 实际大小（字节）。
        got: usize,
    },
    /// 协议 / 方法 / URL 等不可恢复语义错误。
    #[error("protocol violation: {0}")]
    ProtocolViolation(String),
    /// 底层 I/O 或客户端构建失败。
    #[error("I/O error: {0}")]
    Io(#[source] Box<dyn std::error::Error + Send + Sync>),
}

impl TransportError {
    /// 判断是否在建立连接时失败，例如 TCP 连接遭拒或 TLS 握手超时。
    ///
    /// 请求发送、读头和读体阶段的超时或 I/O 错误返回 `false`。
    #[must_use]
    pub fn is_connect_failure(&self) -> bool {
        match self {
            Self::ConnectTimeout => true,
            Self::Io(source) => source
                .downcast_ref::<reqwest::Error>()
                .is_some_and(reqwest::Error::is_connect),
            _ => false,
        }
    }

    /// 判断错误是否为可重试的临时性失败，供上层重试 / 熔断策略决策。
    ///
    /// 分类语义：
    /// - **可重试**：连接 / 读超时、连接关闭、限流、池耗尽、底层 I/O 错误
    ///   （网络或资源的临时状况，退避后重试可能成功）
    /// - **不可重试**：载荷过大、协议违规
    ///   （fail-closed 永久错误，同样输入重试必然再次失败）
    #[must_use]
    pub const fn is_retryable(&self) -> bool {
        // 定义 crate 内穷尽 match：未来新增变体时编译器强制显式做出可重试分类决策。
        match self {
            Self::ConnectTimeout
            | Self::ReadTimeout
            | Self::BodyTimeout
            | Self::BodyRead(_)
            | Self::ConnectionClosed { .. }
            | Self::RateLimited { .. }
            | Self::PoolExhausted { .. }
            | Self::Io(_) => true,
            Self::PayloadTooLarge { .. } | Self::ProtocolViolation(_) => false,
        }
    }
}

// ---------------------------------------------------------------------------
// HTTP boundary
// ---------------------------------------------------------------------------

/// Request passed to an HTTP driver. Concrete HTTP clients stay behind this boundary.
///
/// 默认 [`Debug`] **脱敏**：URL 只显示 scheme/host/port，敏感 header 值显示为
/// `***`，body 仅显示字节长度。
#[derive(Clone, PartialEq, Eq)]
pub struct HttpRequest {
    /// HTTP method（如 `"GET"` / `"POST"`）。
    pub method: String,
    /// 完整请求 URL。
    pub url: String,
    /// 请求头（name, value）。
    pub headers: Vec<(String, String)>,
    /// 可选请求体。
    pub body: Option<Bytes>,
}

impl fmt::Debug for HttpRequest {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("HttpRequest")
            .field("method", &self.method)
            .field("url", &RedactedUrl(&self.url))
            .field("headers", &RedactedHeaders(&self.headers))
            .field("body", &BodyDebug(self.body.as_ref().map(Bytes::len)))
            .finish()
    }
}

/// Transport-neutral HTTP response.
///
/// 当前只保留 status/body（SSOT §4.4）。如需保留原始响应头，见 [`HttpResponseWithHeaders`]。
/// 默认 [`Debug`] 仅显示响应体长度。
#[derive(Clone, PartialEq, Eq)]
pub struct HttpResponse {
    /// HTTP 状态码。
    pub status: u16,
    /// 响应体。
    pub body: Bytes,
}

impl fmt::Debug for HttpResponse {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("HttpResponse")
            .field("status", &self.status)
            .field("body", &BodyDebug(Some(self.body.len())))
            .finish()
    }
}

/// 带响应头与 429/503 `Retry-After` 元数据的传输无关 HTTP 响应。
///
/// 独立于 [`HttpResponse`] 存在以保证既有结构体字面量 100% 向后兼容。
/// 默认 [`Debug`] 对敏感响应头脱敏，且仅打印 body 字节长度。
#[derive(Clone, PartialEq, Eq)]
pub struct HttpDetailedResponse {
    /// HTTP 状态码。
    pub status: u16,
    /// 响应头（保留名称和可表示为文本的原始值）。
    pub headers: Vec<(String, String)>,
    /// 响应体。
    pub body: Bytes,
    /// HTTP 429 或 503 携带有效 `Retry-After`（非负整数秒或 HTTP-date）时的建议等待时长。
    pub retry_after: Option<Duration>,
}

impl HttpDetailedResponse {
    /// 按大小写无关方式读取首个同名响应头值。
    #[must_use]
    pub fn header(&self, name: &str) -> Option<&str> {
        self.headers
            .iter()
            .find(|(k, _)| k.eq_ignore_ascii_case(name))
            .map(|(_, v)| v.as_str())
    }

    /// 转换为仅包含 `status` 与 `body` 的 [`HttpResponse`]。
    #[must_use]
    pub fn into_response(self) -> HttpResponse {
        HttpResponse {
            status: self.status,
            body: self.body,
        }
    }
}

impl fmt::Debug for HttpDetailedResponse {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("HttpDetailedResponse")
            .field("status", &self.status)
            .field("headers", &RedactedHeaders(&self.headers))
            .field("body", &BodyDebug(Some(self.body.len())))
            .field("retry_after", &self.retry_after)
            .finish()
    }
}

/// Typed HTTP driver boundary.
#[async_trait]
pub trait HttpDriver: Send + Sync {
    /// 执行一次 HTTP 请求。
    ///
    /// - HTTP 429 → [`TransportError::RateLimited`]（delay-seconds / HTTP-date）
    /// - 其他 4xx/5xx → [`Ok`]`(`[`HttpResponse`]`)`
    /// - 体超限 → [`TransportError::PayloadTooLarge`]
    async fn execute(&self, request: HttpRequest) -> Result<HttpResponse, TransportError>;

    /// 执行一次 HTTP 请求并返回响应头及 503 `Retry-After` 解析结果。
    ///
    /// - HTTP 429 → [`TransportError::RateLimited`]（delay-seconds / HTTP-date）
    /// - HTTP 503 → [`Ok`]`(`[`HttpDetailedResponse`]`)`，其中 `retry_after` 解析自 `Retry-After` 头
    /// - 其他状态码 → [`Ok`]`(`[`HttpDetailedResponse`]`)`，附带响应头
    ///
    /// 默认实现回退到 [`Self::execute`]，保证既有自定义 `HttpDriver` 100% 源码兼容。
    /// 如需读取 429 响应头，请使用 [`ReqwestHttpDriver::execute_detailed_with_limit`]。
    async fn execute_detailed(
        &self,
        request: HttpRequest,
    ) -> Result<HttpDetailedResponse, TransportError> {
        let response = self.execute(request).await?;
        Ok(HttpDetailedResponse {
            status: response.status,
            headers: Vec::new(),
            body: response.body,
            retry_after: None,
        })
    }
}

/// 按 RFC 9110 解析 `Retry-After` 的 delay-seconds 或 HTTP-date。
///
/// 显式传入 `now` 以便调用方和测试获得确定性结果；过去日期钳制为零，非法输入返回 `None`。
#[must_use]
pub fn parse_retry_after_at(value: &str, now: SystemTime) -> Option<Duration> {
    let value = value.trim();
    if !value.is_empty() && value.bytes().all(|b| b.is_ascii_digit()) {
        return value.parse::<u64>().ok().map(Duration::from_secs);
    }
    httpdate::parse_http_date(value)
        .ok()
        .map(|deadline| deadline.duration_since(now).unwrap_or(Duration::ZERO))
}

// ---------------------------------------------------------------------------
// WebSocket boundary
// ---------------------------------------------------------------------------

/// WebSocket 连接器边界。
#[async_trait]
pub trait WsConnector: Send + Sync {
    /// 建立到 `url` 的 WebSocket 连接。
    async fn connect(&self, url: &str) -> Result<Box<dyn WsConnection>, TransportError>;
}

/// 已建立的 WebSocket 连接（帧级生命周期）。
#[async_trait]
pub trait WsConnection: Send + Sync {
    /// 读取下一帧。
    ///
    /// - text / binary → `Some(Bytes)`
    /// - Ping / Pong / Frame → 跳过
    /// - Close → `Ok(None)`（不保留 code/reason）
    /// - 流自然结束 → [`TransportError::ConnectionClosed`] `{ clean: false }`
    /// - 帧超限 → [`TransportError::PayloadTooLarge`]
    async fn next_frame(&mut self) -> Result<Option<Bytes>, TransportError>;
    /// 发送一帧 binary payload。
    async fn send_frame(&mut self, frame: Bytes) -> Result<(), TransportError>;
    /// 发送 Close 并结束发送侧。
    async fn close(&mut self) -> Result<(), TransportError>;
}

// ---------------------------------------------------------------------------
// Limits & defaults（生产默认 fail-closed；0 = 关闭对应上限）
// ---------------------------------------------------------------------------

/// `ReqwestHttpDriver::new` 默认请求总超时。
pub const DEFAULT_REQUEST_TIMEOUT: Duration = Duration::from_secs(30);

/// 默认 HTTP 响应体上限（16 MiB）。
pub const DEFAULT_MAX_RESPONSE_BODY_BYTES: usize = 16 * 1024 * 1024;

/// 默认 HTTP 请求体上限（16 MiB）。
pub const DEFAULT_MAX_REQUEST_BODY_BYTES: usize = 16 * 1024 * 1024;

/// 默认最大 HTTP 重定向跟随次数（与 reqwest 默认一致）。
pub const DEFAULT_MAX_REDIRECTS: usize = 10;

/// `TungsteniteWsConnector::new` 默认连接超时。
pub const DEFAULT_WS_CONNECT_TIMEOUT: Duration = Duration::from_secs(30);

/// 默认 WebSocket 单帧上限（4 MiB）。
pub const DEFAULT_MAX_WS_FRAME_BYTES: usize = 4 * 1024 * 1024;

// ---------------------------------------------------------------------------
// 内存 Mock
// ---------------------------------------------------------------------------

/// 内存模拟 HTTP 传输（不依赖任何 HTTP 驱动）。
///
/// 通过 [`MockHttpTransport::set_get`] / [`MockHttpTransport::set_post`]
/// 预置 `(url, response)` 映射；未预置的 url 返回
/// [`TransportError::ProtocolViolation`]，不支持的方法同样返回 `ProtocolViolation`。
/// POST 的 `body` 参数在 mock 中被忽略（不校验请求体）。
#[derive(Debug, Default)]
pub struct MockHttpTransport {
    gets: RwLock<HashMap<String, Bytes>>,
    posts: RwLock<HashMap<String, Bytes>>,
}

impl MockHttpTransport {
    /// 创建空 mock。
    pub fn new() -> Self {
        Self::default()
    }

    /// 预置 GET `url` 的响应。
    pub fn set_get(&self, url: &str, response: Bytes) {
        // 锁中毒（此前持写锁线程 panic）时恢复内层数据；mock 辅助路径不回传错误。
        self.gets
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .insert(url.to_string(), response);
    }

    /// 预置 POST `url` 的响应。
    pub fn set_post(&self, url: &str, response: Bytes) {
        // 锁中毒（此前持写锁线程 panic）时恢复内层数据；mock 辅助路径不回传错误。
        self.posts
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .insert(url.to_string(), response);
    }
}

#[async_trait]
impl HttpDriver for MockHttpTransport {
    async fn execute(&self, request: HttpRequest) -> Result<HttpResponse, TransportError> {
        let response = match request.method.to_ascii_uppercase().as_str() {
            "GET" => self
                .gets
                .read()
                .map_err(|_| TransportError::Io(Box::new(std::io::Error::other("mock lock"))))?
                .get(&request.url)
                .cloned(),
            "POST" => self
                .posts
                .read()
                .map_err(|_| TransportError::Io(Box::new(std::io::Error::other("mock lock"))))?
                .get(&request.url)
                .cloned(),
            method => {
                return Err(TransportError::ProtocolViolation(format!(
                    "mock method unsupported: {method}"
                )));
            }
        };
        response
            .map(|body| HttpResponse { status: 200, body })
            .ok_or_else(|| {
                TransportError::ProtocolViolation(format!(
                    "mock response missing for {} {}",
                    request.method, request.url
                ))
            })
    }
}

#[cfg(test)]
mod tests;
