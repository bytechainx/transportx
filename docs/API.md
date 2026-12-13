# transportx 公开 API

**角色**：HTTP/WS 传输

## 公开消费面

- `HttpDriver` / `HttpRequest` / `HttpResponse` / `ReqwestHttpDriver`
- `PendingHttpResponse` / `HttpResponseWithHeaders`
- `WsConnector` / `WsConnection` / `TungsteniteWsConnector`
- `MockHttpTransport`（测试）
- `TransportError`
- `HttpClientPool` / `PoolConfig` / `HttpClientLease`（可恢复 `try_new` + RAII checkout；
  兼容 `new` 在配置无效时 fail-fast panic）
- `TlsConfig` / `TlsMode` / `ProxyConfig`
- `parse_retry_after_at`（确定性 RFC 9110 解析）

## 两阶段 HTTP 响应

- `ReqwestHttpDriver::send_head(request)` 返回 `PendingHttpResponse`。可先用 `status()`、
  `headers()`、`header_bytes(name)` 或 `retry_after_raw()` 检查响应头，再选择读体或丢弃句柄。
- `header_bytes(name)` 按大小写无关的头名匹配。首个同名值含有非 UTF-8 字节时，仍返回该值。
  `read_response()` 返回保留原始头的 `HttpResponseWithHeaders`，提供同样的 `header_bytes(name)`，
  `into_response()` 可移交状态码和体给旧接口使用的 `HttpResponse`。
- `read_body()` 沿用驱动配置的上限，`read_body_with_limit(max_bytes)` 为本次读取替换该上限。
  显式传入 `0` 仅允许空体。两个方法均可读取 429 等任意状态码的响应体。
- 头阶段和体阶段使用同一响应及原请求总超时，检查响应头所花的时间也计入预算。头阶段的非连接
  超时返回 `ReadTimeout`。读体阶段分别通过 `BodyTimeout`、`BodyRead` 和 `PayloadTooLarge`
  报告超时、读体失败（包括截断）和大小超限。
- `TransportError::is_connect_failure()` 识别连接超时以及 reqwest 判定的连接失败，例如 TCP
  连接拒绝。调用方可分别在读头和读体返回时处理相应的错误。

## 安全语义

- HTTP 响应体上限默认为 16 MiB。`ReqwestHttpDriver::execute_detailed_with_limit` 接受
  `Option<NonZeroUsize>`，只为本次请求替换上限。驱动先检查 `Content-Length`，再逐块累计体积。
- `execute_detailed_with_limit` 在读取 429 响应体前返回详细响应，`body` 为空。
  `response.header("Retry-After")` 提供文本值。秒数溢出时，`retry_after` 为 `None`。
- `ReqwestHttpDriver::execute_with_raw_retry_after` 接受相同的逐请求上限参数，遇到 429 时同样
  在读体前返回。结果为 `(HttpDetailedResponse, Option<Bytes>)`，第二项是首个
  `Retry-After` 头值的原始字节，头名匹配忽略大小写。未发送时为 `None`，收到 `b"12\xff"`
  等非 UTF-8 值时为 `Some(raw_bytes)`，详细响应的 `retry_after` 为 `None`。
- `HttpDriver::execute` 和 `HttpDriver::execute_detailed` 对 429 返回 `RateLimited`。
- HTTP 请求的 `Authorization` 头按大小写无关的头名匹配并标记为敏感。
- WS 入站 frame/message 限额在 tungstenite 解码/聚合前配置。
- Request/Proxy Debug 仅保留 URL scheme/host/port；path、query 名和值、userinfo、
  fragment 全部隐藏，非法 URL 不回显。
- `TlsConfig.sni=false` 当前明确拒绝，不代表企业 TLS 已支持。
- `TlsConfig::custom_ca_pem` 将内存 PEM 证书加入客户端根证书库。无效或空证书包会使构建失败。
  `TlsMode::CustomCaPem` 的 `Debug` 仅显示证书包字节数。

## 最小用法

```rust
use bytes::Bytes;
use transportx::{HttpDriver, HttpRequest, MockHttpTransport};

# async fn demo() {
let mock = MockHttpTransport::new();
mock.set_get("https://ex/ping", Bytes::from_static(b"ok"));
let r = mock.execute(HttpRequest {
    method: "GET".into(),
    url: "https://ex/ping".into(),
    headers: vec![],
    body: None,
}).await.unwrap();
assert_eq!(r.status, 200, "已登记的 GET 应返回 200");
# }
```
