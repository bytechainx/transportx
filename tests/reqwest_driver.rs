//! `ReqwestHttpDriver` + `map_reqwest_error` 本地 loopback 测试。
// [INPUT]: 依赖公开 HTTP 驱动 API 和本地回环服务端。
// [OUTPUT]: 提供两阶段响应、错误分类和脱敏、原始首值头与 `Retry-After` 回归测试。
// [POS]: 验证 reqwest 驱动的 HTTP 协议边界。
// [PROTOCOL]: 变更时更新此头部，然后检查 CLAUDE.md

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::unreachable,
    reason = "集成测试允许使用 unwrap/expect/panic/unreachable 快速失败"
)]

use bytes::Bytes;
use std::fmt::Write as _;
use std::io::{Read, Write};
use std::net::SocketAddr;
use std::thread;
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use transportx::{
    parse_retry_after_at, HttpDriver, HttpDriverConfig, HttpRequest, ReqwestHttpDriver,
    TransportError,
};

/// 极简阻塞 HTTP/1.1 响应服务端（单连接）。
fn spawn_http_server(
    status_line: &'static str,
    headers: &'static [(&'static str, &'static str)],
    body: &'static [u8],
) -> SocketAddr {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    thread::spawn(move || {
        let (mut stream, _) = listener.accept().unwrap();
        let mut buf = [0u8; 4096];
        let _ = stream.read(&mut buf);
        let mut response = format!("{status_line}\r\n");
        for (k, v) in headers {
            let _ = write!(response, "{k}: {v}\r\n");
        }
        let _ = write!(response, "Content-Length: {}\r\n\r\n", body.len());
        stream.write_all(response.as_bytes()).unwrap();
        stream.write_all(body).unwrap();
    });
    addr
}

fn spawn_owned_http_server(status_line: String, headers: Vec<(String, String)>) -> SocketAddr {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    thread::spawn(move || {
        let (mut stream, _) = listener.accept().unwrap();
        let mut buf = [0u8; 4096];
        let _ = stream.read(&mut buf);
        let mut response = format!("{status_line}\r\n");
        for (key, value) in headers {
            let _ = write!(response, "{key}: {value}\r\n");
        }
        response.push_str("Content-Length: 0\r\n\r\n");
        stream.write_all(response.as_bytes()).unwrap();
    });
    addr
}

#[test]
fn reqwest_driver_new_and_with_timeout() {
    let d = ReqwestHttpDriver::new().unwrap();
    let _ = format!("{d:?}");
    let _ = ReqwestHttpDriver::with_timeout(Some(Duration::from_secs(2))).unwrap();
    let _ = ReqwestHttpDriver::with_timeout(None).unwrap();
}

#[test]
fn reqwest_driver_rejects_invalid_method_without_network() {
    let driver = ReqwestHttpDriver::new().unwrap();
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let error = runtime
        .block_on(driver.execute(HttpRequest {
            method: "not a method".into(),
            url: "https://api.invalid".into(),
            headers: Vec::new(),
            body: None,
        }))
        .unwrap_err();
    assert!(matches!(error, TransportError::ProtocolViolation(_)));
}

#[tokio::test]
async fn reqwest_driver_ok_2xx_with_headers_and_body() {
    let addr = spawn_http_server(
        "HTTP/1.1 200 OK",
        &[("Content-Type", "text/plain")],
        b"hello-body",
    );
    let driver = ReqwestHttpDriver::with_timeout(Some(Duration::from_secs(5))).unwrap();
    let response = driver
        .execute(HttpRequest {
            method: "POST".into(),
            url: format!("http://{addr}/echo"),
            headers: vec![("X-Test".into(), "1".into())],
            body: Some(Bytes::from_static(b"payload")),
        })
        .await
        .unwrap();
    assert_eq!(response.status, 200);
    assert_eq!(response.body.as_ref(), b"hello-body");
}

#[tokio::test]
async fn reqwest_driver_4xx_returns_ok_response() {
    let addr = spawn_http_server("HTTP/1.1 404 Not Found", &[], b"missing");
    let driver = ReqwestHttpDriver::new().unwrap();
    let response = driver
        .execute(HttpRequest {
            method: "GET".into(),
            url: format!("http://{addr}/nope"),
            headers: Vec::new(),
            body: None,
        })
        .await
        .unwrap();
    assert_eq!(response.status, 404);
    assert_eq!(response.body.as_ref(), b"missing");
}

#[tokio::test]
async fn reqwest_driver_5xx_returns_ok_response() {
    let addr = spawn_http_server("HTTP/1.1 503 Service Unavailable", &[], b"down");
    let driver = ReqwestHttpDriver::new().unwrap();
    let response = driver
        .execute(HttpRequest {
            method: "GET".into(),
            url: format!("http://{addr}/down"),
            headers: Vec::new(),
            body: None,
        })
        .await
        .unwrap();
    assert_eq!(response.status, 503);
}

#[tokio::test]
async fn reqwest_driver_429_with_retry_after_integer_seconds() {
    let addr = spawn_http_server(
        "HTTP/1.1 429 Too Many Requests",
        &[("Retry-After", "7")],
        b"",
    );
    let driver = ReqwestHttpDriver::new().unwrap();
    let err = driver
        .execute(HttpRequest {
            method: "GET".into(),
            url: format!("http://{addr}/rl"),
            headers: Vec::new(),
            body: None,
        })
        .await
        .unwrap_err();
    match err {
        TransportError::RateLimited { retry_after } => {
            assert_eq!(retry_after, Some(Duration::from_secs(7)));
        }
        other => panic!("unexpected: {other:?}"),
    }
}

async fn spawn_incomplete_rate_limit_response(
    retry_after: Option<&'static [u8]>,
) -> (SocketAddr, tokio::task::JoinHandle<()>) {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        let (mut stream, _) = listener.accept().await.unwrap();
        let mut request = [0; 4096];
        assert!(
            stream.read(&mut request).await.unwrap() > 0,
            "服务端收到请求后才能发送 429 响应头"
        );

        let mut headers = b"HTTP/1.1 429 Too Many Requests\r\n".to_vec();
        if let Some(value) = retry_after {
            headers.extend_from_slice(b"rEtRy-AfTeR: ");
            headers.extend_from_slice(value);
            headers.extend_from_slice(b"\r\n");
        }
        headers.extend_from_slice(b"Content-Length: 100\r\n\r\n");
        stream.write_all(&headers).await.unwrap();
        // 保持连接打开，让等待读体的实现触发测试超时。
        std::future::pending::<()>().await;
    });
    (addr, server)
}

#[tokio::test]
async fn detailed_rate_limit_retains_retry_after_text_even_when_parsing_overflows() {
    let driver =
        ReqwestHttpDriver::from_config(HttpDriverConfig::new().with_ignore_env_proxy(true))
            .expect("驱动可构造");
    for (raw, expected) in [
        ("007", Some(Duration::from_secs(7))),
        ("Sun, 06 Nov 1994 08:49:37 GMT", Some(Duration::ZERO)),
        ("9999999999999999999999999999999999999999", None),
    ] {
        let (addr, server) = spawn_incomplete_rate_limit_response(Some(raw.as_bytes())).await;
        let response = tokio::time::timeout(
            Duration::from_secs(5),
            driver.execute_detailed_with_limit(
                HttpRequest {
                    method: "GET".into(),
                    url: format!("http://{addr}/"),
                    headers: Vec::new(),
                    body: None,
                },
                None,
            ),
        )
        .await;
        server.abort();
        let response = response.expect("429 不等待响应体").expect("取得限流响应");
        assert_eq!(response.status, 429);
        assert_eq!(response.header("Retry-After"), Some(raw));
        assert_eq!(response.retry_after, expected);
        assert!(response.body.is_empty());
    }
}

#[tokio::test]
async fn detailed_rate_limit_distinguishes_non_utf8_retry_after_from_missing_header() {
    let driver =
        ReqwestHttpDriver::from_config(HttpDriverConfig::new().with_ignore_env_proxy(true))
            .expect("驱动可构造");
    for raw in [Some(b"12\xff".as_slice()), None] {
        let (addr, server) = spawn_incomplete_rate_limit_response(raw).await;
        let result = tokio::time::timeout(
            Duration::from_secs(5),
            driver.execute_with_raw_retry_after(
                HttpRequest {
                    method: "GET".into(),
                    url: format!("http://{addr}/"),
                    headers: Vec::new(),
                    body: None,
                },
                None,
            ),
        )
        .await;
        server.abort();
        let (response, raw_retry_after) = result.expect("429 不等待读体").expect("取得限流响应");
        assert_eq!(response.status, 429);
        assert_eq!(response.retry_after, None);
        assert_eq!(response.header("Retry-After"), None);
        assert_eq!(raw_retry_after.as_deref(), raw);
        assert!(response.body.is_empty());
    }
}

#[tokio::test]
async fn reqwest_driver_429_with_retry_after_http_date() {
    let retry_at = SystemTime::now() + Duration::from_secs(60);
    let addr = spawn_owned_http_server(
        "HTTP/1.1 429 Too Many Requests".into(),
        vec![("Retry-After".into(), httpdate::fmt_http_date(retry_at))],
    );
    let driver = ReqwestHttpDriver::new().unwrap();
    let error = driver
        .execute(HttpRequest {
            method: "GET".into(),
            url: format!("http://{addr}/rl-date"),
            headers: Vec::new(),
            body: None,
        })
        .await
        .expect_err("429 HTTP-date 必须接入生产 execute 路径");
    match error {
        TransportError::RateLimited {
            retry_after: Some(delay),
        } => {
            assert!(
                (Duration::from_secs(55)..=Duration::from_secs(60)).contains(&delay),
                "HTTP-date 应映射为接近 60 秒的延迟，实际：{delay:?}"
            );
        }
        other => panic!("非预期错误：{other:?}"),
    }
}

#[test]
fn retry_after_parser_supports_delay_seconds_and_http_date() {
    let now = UNIX_EPOCH + Duration::from_secs(784_111_767);
    assert_eq!(parse_retry_after_at("7", now), Some(Duration::from_secs(7)));
    assert_eq!(
        parse_retry_after_at("Sun, 06 Nov 1994 08:49:37 GMT", now),
        Some(Duration::from_secs(10))
    );
    assert_eq!(
        parse_retry_after_at(
            "Sun, 06 Nov 1994 08:49:37 GMT",
            SystemTime::UNIX_EPOCH + Duration::from_secs(784_111_787)
        ),
        Some(Duration::ZERO),
        "过去的 HTTP-date 应钳制为零"
    );
    assert_eq!(parse_retry_after_at("not-a-date", now), None);
}

#[tokio::test]
async fn reqwest_driver_429_without_or_invalid_retry_after() {
    let addr = spawn_http_server(
        "HTTP/1.1 429 Too Many Requests",
        &[("Retry-After", "not-an-int")],
        b"",
    );
    let driver = ReqwestHttpDriver::new().unwrap();
    let err = driver
        .execute(HttpRequest {
            method: "GET".into(),
            url: format!("http://{addr}/rl2"),
            headers: Vec::new(),
            body: None,
        })
        .await
        .unwrap_err();
    match err {
        TransportError::RateLimited { retry_after } => assert_eq!(retry_after, None),
        other => panic!("unexpected: {other:?}"),
    }
}

#[tokio::test]
async fn reqwest_driver_429_no_retry_after_header() {
    let addr = spawn_http_server("HTTP/1.1 429 Too Many Requests", &[], b"");
    let driver = ReqwestHttpDriver::new().unwrap();
    let err = driver
        .execute(HttpRequest {
            method: "GET".into(),
            url: format!("http://{addr}/rl3"),
            headers: Vec::new(),
            body: None,
        })
        .await
        .unwrap_err();
    assert!(matches!(
        err,
        TransportError::RateLimited { retry_after: None }
    ));
}

#[tokio::test]
async fn reqwest_driver_connection_refused_maps_to_io() {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    drop(listener);
    let driver = ReqwestHttpDriver::with_timeout(Some(Duration::from_secs(2))).unwrap();
    let err = driver
        .execute(HttpRequest {
            method: "GET".into(),
            url: format!("http://{addr}/"),
            headers: Vec::new(),
            body: None,
        })
        .await
        .unwrap_err();
    assert!(matches!(err, TransportError::Io(_)), "got {err:?}");
}

async fn spawn_raw_response(
    response: &'static [u8],
    head_delay: Duration,
) -> (HttpRequest, tokio::task::JoinHandle<()>) {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("应能绑定回环端口");
    let addr = listener.local_addr().expect("应取得回环地址");
    let server = tokio::spawn(async move {
        let (mut stream, _) = listener.accept().await.expect("应接受客户端连接");
        let mut request = [0; 4096];
        assert!(
            stream.read(&mut request).await.expect("应收到请求") > 0,
            "发送响应前必须收到请求字节"
        );
        tokio::time::sleep(head_delay).await;
        stream.write_all(response).await.expect("应能发送夹具响应");
    });
    let request = HttpRequest {
        method: "GET".into(),
        url: format!("http://{addr}/"),
        headers: Vec::new(),
        body: None,
    };
    (request, server)
}

fn direct_driver(timeout: Duration) -> ReqwestHttpDriver {
    ReqwestHttpDriver::from_config(
        HttpDriverConfig::new()
            .with_ignore_env_proxy(true)
            .with_timeout(Some(timeout)),
    )
    .expect("应能构造回环测试驱动")
}

const URL_USERNAME: &str = "loopback-test-user";
const URL_PASSWORD: &str = "loopback-test-pass";
const URL_PATH: &str = "/private-test-resource";
const URL_TOKEN: &str = "loopback-test-token";

fn url_with_credentials(url: &str) -> String {
    let mut url = reqwest::Url::parse(url).expect("回环 URL 应可解析");
    url.set_username(URL_USERNAME).expect("应能设置测试用户名");
    url.set_password(Some(URL_PASSWORD))
        .expect("应能设置测试口令");
    url.set_path(URL_PATH);
    url.query_pairs_mut().append_pair("token", URL_TOKEN);
    url.into()
}

fn assert_error_redacts_url(error: &TransportError) {
    for (format, rendered) in [
        ("Display", error.to_string()),
        ("Debug", format!("{error:?}")),
    ] {
        for marker in [
            "http://",
            URL_USERNAME,
            URL_PASSWORD,
            URL_PATH,
            "token=",
            URL_TOKEN,
        ] {
            assert!(
                !rendered.contains(marker),
                "{format} 不得包含请求 URL 或其凭据（命中 {marker}）"
            );
        }
    }
}

#[tokio::test]
async fn two_phase_response_exposes_503_before_truncated_body() {
    const RESPONSE: &[u8] =
        b"HTTP/1.1 503 Service Unavailable\r\nRetry-After: 7\r\nContent-Length: 100\r\n\r\npartial";
    let driver = direct_driver(Duration::from_secs(3));
    let (request, server) = spawn_raw_response(RESPONSE, Duration::ZERO).await;
    let pending = driver.send_head(request).await.expect("503 头应可读取");
    assert_eq!(pending.status(), 503, "截断体不能掩盖已收到的状态码");
    assert_eq!(
        pending.retry_after_raw(),
        Some(b"7".as_slice()),
        "上层应能在读取响应体前取得 Retry-After"
    );
    drop(pending);
    server.await.expect("服务端应已发送截断响应");

    let (mut request, server) = spawn_raw_response(RESPONSE, Duration::ZERO).await;
    request.url = url_with_credentials(&request.url);
    let error = driver
        .send_head(request)
        .await
        .expect("503 头应可读取")
        .read_body()
        .await
        .expect_err("显式读取截断体应报告错误");
    assert!(
        matches!(error, TransportError::BodyRead(_)),
        "截断应报告读体错误，实际为 {error:?}"
    );
    assert!(!error.is_connect_failure(), "截断属于读体阶段");
    assert_error_redacts_url(&error);
    server.await.expect("服务端应已发送截断响应");
}

#[tokio::test]
async fn two_phase_response_reads_429_json() {
    let (request, server) = spawn_raw_response(
        b"HTTP/1.1 429 Too Many Requests\r\nContent-Type: application/json\r\nContent-Length: 10\r\n\r\n{\"code\":1}",
        Duration::ZERO,
    )
    .await;
    let pending = direct_driver(Duration::from_secs(3))
        .send_head(request)
        .await
        .expect("应交付 429 响应头");
    assert_eq!(pending.status(), 429, "应保留 HTTP 429 状态");
    assert_eq!(
        pending.header_bytes("Content-Type"),
        Some(b"application/json".as_slice()),
        "应保留响应的 JSON 媒体类型"
    );
    let body = pending.read_body().await.expect("应能显式读取 429 JSON");
    assert_eq!(body.as_ref(), br#"{"code":1}"#, "应完整交付 429 JSON 字节");
    server.await.expect("服务端应已发送 429 响应");
}

#[tokio::test]
async fn two_phase_response_uses_original_request_deadline() {
    let driver = direct_driver(Duration::from_secs(1));
    let (request, server) = spawn_raw_response(
        b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nok",
        Duration::from_millis(600),
    )
    .await;
    let pending = driver.send_head(request).await.expect("头应在截止前到达");
    server.await.expect("服务端应已连同响应头发出完整响应体");
    tokio::time::sleep(Duration::from_millis(500)).await;
    let error = pending
        .read_body()
        .await
        .expect_err("原截止时间已到，即使响应体已发出也应超时");
    assert!(
        matches!(error, TransportError::BodyTimeout),
        "超时应归于读体阶段，实际为 {error:?}"
    );
    assert!(!error.is_connect_failure(), "原请求预算耗尽属于读体超时");
}

#[tokio::test]
async fn two_phase_response_preserves_non_utf8_first_header() {
    let (request, server) = spawn_raw_response(
        b"HTTP/1.1 302 Found\r\nLoCaTiOn: \xff\r\nlocation: /valid\r\nContent-Length: 0\r\n\r\n",
        Duration::ZERO,
    )
    .await;
    let driver = ReqwestHttpDriver::from_config(
        HttpDriverConfig::new()
            .with_ignore_env_proxy(true)
            .with_redirect_policy(transportx::RedirectPolicy::None),
    )
    .expect("应能构造禁用自动重定向的驱动");
    let pending = driver.send_head(request).await.expect("应交付 302 响应头");
    assert_eq!(pending.status(), 302, "驱动应交付原始 302 状态");
    assert_eq!(
        pending.header_bytes("LOCATION"),
        Some(b"\xff".as_slice()),
        "首个 Location 含非 UTF-8 字节时必须返回原始首值"
    );
    let locations: Vec<_> = pending
        .headers()
        .filter(|(name, _)| *name == "location")
        .map(|(_, value)| value)
        .collect();
    assert_eq!(
        locations,
        [b"\xff".as_slice(), b"/valid".as_slice()],
        "同名头应保留服务端发送顺序"
    );
    let response = pending.read_response().await.expect("应能读取完整响应");
    assert_eq!(
        response.header_bytes("Location"),
        Some(b"\xff".as_slice()),
        "完整响应也必须保留 Location 的原始首值"
    );
    assert_eq!(
        response.header_bytes("missing"),
        None,
        "缺失的头应返回 None"
    );
    server.await.expect("服务端应已发送 302 响应");
}

#[tokio::test]
async fn two_phase_response_applies_default_and_per_read_body_limits() {
    const RESPONSE: &[u8] =
        b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n2\r\nab\r\n2\r\ncd\r\n0\r\n\r\n";
    let driver = ReqwestHttpDriver::from_config(
        HttpDriverConfig::new()
            .with_ignore_env_proxy(true)
            .with_limits(3, 1024),
    )
    .expect("应能构造默认响应体上限为 3 字节的驱动");

    let (request, server) = spawn_raw_response(RESPONSE, Duration::ZERO).await;
    let error = driver
        .send_head(request)
        .await
        .expect("响应体预算不能影响读头")
        .read_body()
        .await
        .expect_err("分块累计超出驱动响应体上限");
    assert!(
        matches!(
            error,
            TransportError::PayloadTooLarge {
                kind: "response_body",
                limit: 3,
                got: 4
            }
        ),
        "应按默认上限拒绝，实际为 {error:?}"
    );
    assert!(!error.is_connect_failure(), "响应体超限属于读体阶段");
    server.await.expect("服务端应已发送分块响应");

    let (request, server) = spawn_raw_response(RESPONSE, Duration::ZERO).await;
    let body = driver
        .send_head(request)
        .await
        .expect("应读到分块响应头")
        .read_body_with_limit(4)
        .await
        .expect("4 字节覆盖值应允许读取恰好 4 字节");
    assert_eq!(body.as_ref(), b"abcd", "应完整读取分块响应体");
    server.await.expect("服务端应已发送分块响应");

    let (request, server) = spawn_raw_response(
        b"HTTP/1.1 200 OK\r\nContent-Length: 4\r\n\r\n",
        Duration::ZERO,
    )
    .await;
    let error = driver
        .send_head(request)
        .await
        .expect("应读到声明长度的响应头")
        .read_body_with_limit(0)
        .await
        .expect_err("显式零上限应通过长度预检拒绝声明非空的响应体");
    assert!(
        matches!(
            error,
            TransportError::PayloadTooLarge {
                kind: "response_body",
                limit: 0,
                got: 4
            }
        ),
        "应报告预检超限，实际为 {error:?}"
    );
    server.await.expect("服务端应已发送声明长度的响应头");
}

#[tokio::test]
async fn two_phase_response_accepts_empty_chunked_body_with_zero_limit() {
    let (request, server) = spawn_raw_response(
        b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n0\r\n\r\n",
        Duration::ZERO,
    )
    .await;
    let body = direct_driver(Duration::from_secs(3))
        .send_head(request)
        .await
        .expect("应读到分块响应头")
        .read_body_with_limit(0)
        .await
        .expect("零上限应允许空体");
    assert!(body.is_empty(), "空分块响应应返回空体");
    server.await.expect("服务端应已发送空分块响应");
}

#[tokio::test]
async fn two_phase_response_rejects_chunked_body_with_stricter_limits() {
    const RESPONSE: &[u8] =
        b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n4\r\nabcd\r\n0\r\n\r\n";
    let driver = ReqwestHttpDriver::from_config(
        HttpDriverConfig::new()
            .with_ignore_env_proxy(true)
            .with_limits(4, 1024),
    )
    .expect("应能构造默认接受 4 字节响应体的驱动");

    for override_limit in [0, 2] {
        let (request, server) = spawn_raw_response(RESPONSE, Duration::ZERO).await;
        let pending = driver.send_head(request).await.expect("应读到分块响应头");
        assert_eq!(
            pending.header_bytes("Content-Length"),
            None,
            "夹具必须走分块读取路径"
        );
        let error = pending
            .read_body_with_limit(override_limit)
            .await
            .expect_err("较小的逐请求上限应拒绝默认配置允许的分块响应体");
        assert!(
            matches!(error, TransportError::PayloadTooLarge { kind: "response_body", limit, got }
                if limit == override_limit && got > override_limit),
            "应按覆盖值 {override_limit} 报告读体超限，实际为 {error:?}"
        );
        server.await.expect("服务端应已发送非空分块响应");
    }
}

#[tokio::test]
async fn two_phase_connect_failure_distinguishes_refusal_from_header_timeout() {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("应能保留回环端口");
    let addr = listener.local_addr().expect("应取得回环地址");
    drop(listener);
    let driver = direct_driver(Duration::from_millis(500));
    let error = driver
        .send_head(HttpRequest {
            method: "GET".into(),
            url: url_with_credentials(&format!("http://{addr}/")),
            headers: Vec::new(),
            body: None,
        })
        .await
        .expect_err("无监听端口应拒绝 TCP 连接");
    assert!(
        matches!(error, TransportError::Io(_)),
        "拒绝连接仍映射为 Io"
    );
    assert!(error.is_connect_failure(), "连接拒绝应归于连接阶段");
    assert_error_redacts_url(&error);
    assert!(
        TransportError::ConnectTimeout.is_connect_failure(),
        "ConnectTimeout 应归于连接阶段"
    );

    let (request, server) =
        spawn_raw_response(b"HTTP/1.1 204 No Content\r\n\r\n", Duration::from_secs(5)).await;
    let error = driver.send_head(request).await.expect_err("响应头应超时");
    server.abort();
    assert!(
        matches!(error, TransportError::ReadTimeout),
        "读头超时应保留 ReadTimeout，实际为 {error:?}"
    );
    assert!(!error.is_connect_failure(), "等待响应头超时不属于连接阶段");
}

#[tokio::test]
async fn two_phase_disconnect_before_headers_is_not_a_connect_failure() {
    let (request, server) = spawn_raw_response(b"", Duration::ZERO).await;
    let error = direct_driver(Duration::from_secs(3))
        .send_head(request)
        .await
        .expect_err("对端收到请求后关闭连接应导致读头失败");
    server.await.expect("服务端应在收到请求后关闭连接");
    assert!(
        matches!(error, TransportError::Io(_)),
        "发头前断连应报告 Io，实际为 {error:?}"
    );
    assert!(
        !error.is_connect_failure(),
        "收到请求后的断连发生在连接建立之后"
    );
}

#[tokio::test]
async fn reqwest_driver_read_timeout() {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    thread::spawn(move || {
        let (mut stream, _) = listener.accept().unwrap();
        let mut buf = [0u8; 1024];
        let _ = stream.read(&mut buf);
        thread::sleep(Duration::from_secs(1));
    });
    let driver = ReqwestHttpDriver::with_timeout(Some(Duration::from_millis(200))).unwrap();
    let err = driver
        .execute(HttpRequest {
            method: "GET".into(),
            url: format!("http://{addr}/slow"),
            headers: Vec::new(),
            body: None,
        })
        .await
        .expect_err("stalling server must not succeed");
    assert!(
        matches!(err, TransportError::ReadTimeout),
        "实际错误：{err:?}"
    );
}

#[tokio::test]
async fn reqwest_partial_response_maps_error() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        let (mut stream, _) = listener.accept().await.unwrap();
        let mut buf = [0u8; 2048];
        let _ = stream.read(&mut buf).await;
        let headers = b"HTTP/1.1 200 OK\r\nContent-Length: 100\r\n\r\npartial";
        let _ = stream.write_all(headers).await;
    });
    let driver = ReqwestHttpDriver::with_timeout(Some(Duration::from_secs(2))).unwrap();
    let err = driver
        .execute(HttpRequest {
            method: "GET".into(),
            url: format!("http://{addr}/partial"),
            headers: Vec::new(),
            body: None,
        })
        .await
        .expect_err("truncated body must not yield Ok(HttpResponse)");
    // body 读取失败映射为 Io 或超时类错误，绝不能是成功响应
    assert!(
        matches!(
            err,
            TransportError::Io(_) | TransportError::ReadTimeout | TransportError::ConnectTimeout
        ),
        "expected body-read TransportError, got {err:?}"
    );
}
