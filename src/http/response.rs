//! 保留响应头和原请求期限，并按需读取有界响应体。
// [INPUT]: 依赖 reqwest 的原始响应与传输错误类型。
// [OUTPUT]: 提供读头后可消费的响应句柄和带原始响应头的完整响应。
// [POS]: 在同一响应上执行头读取、体限检查与分块读取。
// [PROTOCOL]: 变更时更新此头部，然后检查 CLAUDE.md

use std::fmt;
use std::num::NonZeroUsize;
use std::time::SystemTime;

use bytes::Bytes;
use reqwest::header::{HeaderMap, HeaderValue, RETRY_AFTER};
use reqwest::Response;

use crate::{parse_retry_after_at, HttpDetailedResponse, HttpResponse, TransportError};

/// 已收到响应头、由调用方决定是否继续读体的 HTTP 响应。
///
/// 原响应持有请求总超时计时器。检查响应头所用的时间也计入总预算。
/// 丢弃句柄即可放弃读体。
#[must_use]
pub struct PendingHttpResponse {
    response: Response,
    max_response_body_bytes: usize,
}

impl PendingHttpResponse {
    pub(super) fn new(response: Response, max_response_body_bytes: usize) -> Self {
        Self {
            response,
            max_response_body_bytes,
        }
    }

    /// 返回 HTTP 状态码。
    pub fn status(&self) -> u16 {
        self.response.status().as_u16()
    }

    /// 遍历响应头的名称与原始值。同名头按收到的顺序迭代。
    pub fn headers(&self) -> impl Iterator<Item = (&str, &[u8])> {
        self.response
            .headers()
            .iter()
            .map(|(name, value)| (name.as_str(), value.as_bytes()))
    }

    /// 按大小写无关的头名匹配，返回首个值的原始字节。
    /// 即使首值不能转成文本，也会原样返回。
    pub fn header_bytes(&self, name: &str) -> Option<&[u8]> {
        self.response.headers().get(name).map(HeaderValue::as_bytes)
    }

    /// 返回首个 `Retry-After` 的原始字节，适用于任何状态码。
    pub fn retry_after_raw(&self) -> Option<&[u8]> {
        self.header_bytes(RETRY_AFTER.as_str())
    }

    /// 按驱动配置的大小上限读取任意状态码的响应体。
    ///
    /// # Errors
    ///
    /// 响应体超限、达到原请求期限或读体失败时返回 [`TransportError`]。
    pub async fn read_body(mut self) -> Result<Bytes, TransportError> {
        self.read_bounded_body(None).await
    }

    /// 以 `max_bytes` 替换驱动响应体上限，读取任意状态码的响应体。
    ///
    /// `0` 只允许空响应体。上限同时用于长度预检和分块读取。
    ///
    /// # Errors
    ///
    /// 响应体超限、达到原请求期限或读体失败时返回 [`TransportError`]。
    pub async fn read_body_with_limit(mut self, max_bytes: usize) -> Result<Bytes, TransportError> {
        self.read_bounded_body(Some(max_bytes)).await
    }

    /// 按驱动配置读取完整响应，并保留原始响应头。
    ///
    /// # Errors
    ///
    /// 响应体超限、达到原请求期限或读体失败时返回 [`TransportError`]。
    pub async fn read_response(mut self) -> Result<HttpResponseWithHeaders, TransportError> {
        let body = self.read_bounded_body(None).await?;
        Ok(HttpResponseWithHeaders {
            status: self.status(),
            headers: std::mem::take(self.response.headers_mut()),
            body,
        })
    }

    async fn read_bounded_body(&mut self, limit: Option<usize>) -> Result<Bytes, TransportError> {
        let default_limit = self.max_response_body_bytes;
        let limit = limit.or((default_limit > 0).then_some(default_limit));
        if let (Some(limit), Some(length)) = (limit, self.response.content_length()) {
            if length > u64::try_from(limit).unwrap_or(u64::MAX) {
                return Err(TransportError::PayloadTooLarge {
                    kind: "response_body",
                    limit,
                    got: usize::try_from(length).unwrap_or(usize::MAX),
                });
            }
        }
        let mut body = Vec::new();
        while let Some(chunk) = self.response.chunk().await.map_err(map_body_error)? {
            let got = body.len().saturating_add(chunk.len());
            if let Some(limit) = limit.filter(|limit| got > *limit) {
                return Err(TransportError::PayloadTooLarge {
                    kind: "response_body",
                    limit,
                    got,
                });
            }
            body.extend_from_slice(&chunk);
        }
        Ok(Bytes::from(body))
    }

    pub(super) async fn into_legacy_response(
        mut self,
        capture: HeaderCapture,
        limit: Option<NonZeroUsize>,
    ) -> Result<HttpDetailedResponse, TransportError> {
        let status = self.status();
        let retry_after = if matches!(status, 429 | 503) {
            self.response
                .headers()
                .get(RETRY_AFTER)
                .and_then(|value| value.to_str().ok())
                .and_then(|value| parse_retry_after_at(value, SystemTime::now()))
        } else {
            None
        };
        if status == 429 && !matches!(capture, HeaderCapture::CollectIncludingRateLimited) {
            return Err(TransportError::RateLimited { retry_after });
        }
        let headers = match capture {
            HeaderCapture::Skip => Vec::new(),
            HeaderCapture::Collect | HeaderCapture::CollectIncludingRateLimited => self
                .response
                .headers()
                .iter()
                .filter_map(|(name, value)| {
                    value
                        .to_str()
                        .ok()
                        .map(|value| (name.as_str().to_owned(), value.to_owned()))
                })
                .collect(),
        };
        let body = if status == 429 {
            Bytes::new()
        } else {
            self.read_bounded_body(limit.map(NonZeroUsize::get))
                .await
                .map_err(|error| match error {
                    TransportError::BodyTimeout => TransportError::ReadTimeout,
                    TransportError::BodyRead(source) => TransportError::Io(source),
                    other => other,
                })?
        };
        Ok(HttpDetailedResponse {
            status,
            headers,
            body,
            retry_after,
        })
    }
}

impl fmt::Debug for PendingHttpResponse {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PendingHttpResponse")
            .field("status", &self.status())
            .finish_non_exhaustive()
    }
}

/// 带原始响应头的完整 HTTP 响应，由 [`PendingHttpResponse::read_response`] 返回。
///
/// [`HttpResponse`] 仍可用公开的 `status` 和 `body` 字段构造。
#[derive(Clone)]
pub struct HttpResponseWithHeaders {
    status: u16,
    headers: HeaderMap,
    body: Bytes,
}

impl HttpResponseWithHeaders {
    /// 返回 HTTP 状态码。
    #[must_use]
    pub fn status(&self) -> u16 {
        self.status
    }

    /// 按大小写无关的头名匹配，返回首个值的原始字节。
    /// 即使首值不能转成文本，也会原样返回。
    #[must_use]
    pub fn header_bytes(&self, name: &str) -> Option<&[u8]> {
        self.headers.get(name).map(HeaderValue::as_bytes)
    }

    /// 借用完整响应体。
    #[must_use]
    pub fn body(&self) -> &Bytes {
        &self.body
    }

    /// 消费完整响应，移交状态码和响应体。
    #[must_use]
    pub fn into_response(self) -> HttpResponse {
        HttpResponse {
            status: self.status,
            body: self.body,
        }
    }
}

impl fmt::Debug for HttpResponseWithHeaders {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("HttpResponseWithHeaders")
            .field("status", &self.status)
            .field("body_bytes", &self.body.len())
            .finish_non_exhaustive()
    }
}

pub(super) enum HeaderCapture {
    Skip,
    Collect,
    CollectIncludingRateLimited,
}

fn map_body_error(error: reqwest::Error) -> TransportError {
    if error.is_timeout() {
        TransportError::BodyTimeout
    } else {
        TransportError::BodyRead(Box::new(error.without_url()))
    }
}
