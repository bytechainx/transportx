//! 敏感 Debug 脱敏、deadline 默认、body/frame 上限 fail-closed。
// [INPUT]: 依赖公开 HTTP 和 WebSocket 驱动 API 及本地回环服务端。
// [OUTPUT]: 提供体积上限、超时和调试脱敏回归测试。
// [POS]: 验证默认传输约束和逐请求上限。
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
use std::num::NonZeroUsize;
use std::thread;
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio::task::JoinHandle;
use transportx::{
    is_sensitive_header_name, HttpDriver, HttpDriverConfig, HttpRequest, HttpResponse, ProxyConfig,
    ReqwestHttpDriver, TlsConfig, TlsMode, TransportError, DEFAULT_MAX_REQUEST_BODY_BYTES,
    DEFAULT_MAX_RESPONSE_BODY_BYTES, DEFAULT_REQUEST_TIMEOUT,
};
#[cfg(feature = "ws")]
use transportx::{TungsteniteWsConnector, WsConnector};

const LARGE_RESPONSE_BYTES: usize = 64 * 1024 * 1024;

enum ChunkedEnding {
    Complete,
    Stall,
}

async fn spawn_chunked_server(
    payload_bytes: usize,
    chunk_bytes: usize,
    ending: ChunkedEnding,
) -> (HttpRequest, JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        let (mut stream, _) = listener.accept().await.unwrap();
        let mut request = [0_u8; 4096];
        assert!(
            stream.read(&mut request).await.unwrap() > 0,
            "服务端收到请求后才能发送分块响应"
        );
        stream
            .write_all(b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n")
            .await
            .unwrap();
        let payload = vec![b'x'; chunk_bytes];
        let mut remaining = payload_bytes;
        while remaining > 0 {
            let len = remaining.min(chunk_bytes);
            stream
                .write_all(format!("{len:X}\r\n").as_bytes())
                .await
                .unwrap();
            stream.write_all(&payload[..len]).await.unwrap();
            stream.write_all(b"\r\n").await.unwrap();
            remaining -= len;
        }
        match ending {
            ChunkedEnding::Complete => stream.write_all(b"0\r\n\r\n").await.unwrap(),
            // 无结束块，客户端越界即返回才会在测试超时前完成。
            ChunkedEnding::Stall => std::future::pending::<()>().await,
        }
    });
    let request = HttpRequest {
        method: "GET".into(),
        url: format!("http://{addr}/chunked"),
        headers: vec![],
        body: None,
    };
    (request, server)
}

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

#[test]
fn sensitive_header_names_detected() {
    assert!(is_sensitive_header_name("Authorization"));
    assert!(is_sensitive_header_name("cookie"));
    assert!(is_sensitive_header_name("X-Api-Key"));
    assert!(is_sensitive_header_name("x-session-token"));
    // OKX v5 鉴权头必须脱敏
    assert!(is_sensitive_header_name("OK-ACCESS-KEY"));
    assert!(is_sensitive_header_name("OK-ACCESS-PASSPHRASE"));
    assert!(is_sensitive_header_name("OK-ACCESS-SIGN"));
    assert!(is_sensitive_header_name("ok-access-timestamp"));
    assert!(!is_sensitive_header_name("Accept"));
    assert!(!is_sensitive_header_name("Content-Type"));
}

#[test]
fn http_request_debug_redacts_secrets_and_body() {
    let req = HttpRequest {
        method: "POST".into(),
        url: "https://api.example/v1".into(),
        headers: vec![
            ("Authorization".into(), "Bearer super-secret-token".into()),
            ("Accept".into(), "application/json".into()),
        ],
        body: Some(Bytes::from_static(b"{\"password\":\"hunter2\"}")),
    };
    let dbg = format!("{req:?}");
    assert!(dbg.contains("***"), "auth must be redacted: {dbg}");
    assert!(!dbg.contains("super-secret-token"), "token leaked: {dbg}");
    assert!(!dbg.contains("hunter2"), "body leaked: {dbg}");
    assert!(
        dbg.contains("<32 bytes>") || dbg.contains("bytes"),
        "body len: {dbg}"
    );
    assert!(dbg.contains("application/json"));
}

#[test]
fn request_and_proxy_debug_only_expose_safe_url_origin() {
    let secret_url = "https://alice:login-secret@api.example:8443/path-credential/query-secret?no-value-query-key&token=query-secret#fragment-secret";
    let request = HttpRequest {
        method: "GET".into(),
        url: secret_url.into(),
        headers: vec![],
        body: None,
    };
    let request_debug = format!("{request:?}");
    assert!(request_debug.contains("https://api.example:8443"));
    for leaked in [
        "alice",
        "login-secret",
        "path-credential",
        "no-value-query-key",
        "query-secret",
        "fragment-secret",
    ] {
        assert!(
            !request_debug.contains(leaked),
            "请求 URL 泄漏敏感值：{request_debug}"
        );
    }

    let proxy = ProxyConfig::new(secret_url);
    let proxy_debug = format!("{proxy:?}");
    assert!(proxy_debug.contains("https://api.example:8443"));
    for leaked in [
        "alice",
        "login-secret",
        "path-credential",
        "no-value-query-key",
        "query-secret",
        "fragment-secret",
    ] {
        assert!(
            !proxy_debug.contains(leaked),
            "代理 URL 泄漏敏感值：{proxy_debug}"
        );
    }
}

#[test]
fn invalid_url_debug_is_fail_closed() {
    let raw = "not a url?token=must-not-leak";
    let request = HttpRequest {
        method: "GET".into(),
        url: raw.into(),
        headers: vec![],
        body: None,
    };
    let debug = format!("{request:?}");
    assert!(
        !debug.contains("must-not-leak"),
        "无效 URL 泄漏敏感值：{debug}"
    );
    assert!(debug.contains("<invalid-url-redacted>"));

    let opaque = HttpRequest {
        method: "GET".into(),
        url: "mailto:alice@example.test?token=opaque-secret".into(),
        headers: vec![],
        body: None,
    };
    let debug = format!("{opaque:?}");
    assert!(
        !debug.contains("opaque-secret"),
        "不透明 URL 泄漏敏感值：{debug}"
    );
    assert!(debug.contains("<invalid-url-redacted>"));
}

#[test]
fn disabled_sni_is_rejected_instead_of_silently_ignored() {
    let tls = TlsConfig {
        mode: TlsMode::SystemRoots,
        sni: false,
    };
    let error = ReqwestHttpDriver::with_tls(tls).expect_err("未接线的 SNI=false 必须关闭失败");
    assert!(
        matches!(error, TransportError::ProtocolViolation(_)),
        "实际错误：{error:?}"
    );
    assert!(error.to_string().contains("SNI"));
}

#[test]
fn http_response_debug_hides_body_bytes() {
    let resp = HttpResponse {
        status: 200,
        body: Bytes::from_static(b"secret-payload"),
    };
    let dbg = format!("{resp:?}");
    assert!(!dbg.contains("secret-payload"), "body leaked: {dbg}");
    assert!(
        dbg.contains("14") || dbg.contains("bytes"),
        "len missing: {dbg}"
    );
}

#[test]
fn reqwest_new_uses_production_defaults() {
    let d = ReqwestHttpDriver::new().expect("new");
    let dbg = format!("{d:?}");
    assert!(dbg.contains(&DEFAULT_MAX_RESPONSE_BODY_BYTES.to_string()));
    assert!(dbg.contains(&DEFAULT_MAX_REQUEST_BODY_BYTES.to_string()));
    assert!(
        !dbg.to_lowercase().contains("client {"),
        "must not dump client: {dbg}"
    );
    // 常量文档契约：默认 30s（实现侧 with_timeout(Some(DEFAULT))）
    assert_eq!(DEFAULT_REQUEST_TIMEOUT, Duration::from_secs(30));
}

#[tokio::test]
async fn request_body_over_limit_fail_closed() {
    let driver =
        ReqwestHttpDriver::with_limits(Some(Duration::from_secs(2)), 1024, 8).expect("driver");
    let err = driver
        .execute(HttpRequest {
            method: "POST".into(),
            url: "http://127.0.0.1:1/never".into(),
            headers: vec![],
            body: Some(Bytes::from(vec![0u8; 16])),
        })
        .await
        .expect_err("must reject oversize request body before network");
    match err {
        TransportError::PayloadTooLarge { kind, limit, got } => {
            assert_eq!(kind, "request_body");
            assert_eq!(limit, 8);
            assert_eq!(got, 16);
        }
        other => panic!("unexpected {other:?}"),
    }
}

#[tokio::test]
async fn response_body_over_limit_fail_closed() {
    let body = b"0123456789abcdef"; // 16 bytes
    let addr = spawn_http_server("HTTP/1.1 200 OK", &[], body);
    let driver =
        ReqwestHttpDriver::with_limits(Some(Duration::from_secs(5)), 8, 1024).expect("driver");
    let err = driver
        .execute(HttpRequest {
            method: "GET".into(),
            url: format!("http://{addr}/big"),
            headers: vec![],
            body: None,
        })
        .await
        .expect_err("must reject oversize response");
    match err {
        TransportError::PayloadTooLarge { kind, limit, got } => {
            assert_eq!(kind, "response_body");
            assert_eq!(limit, 8);
            assert!(got >= 8, "got={got}");
        }
        other => panic!("unexpected {other:?}"),
    }
}

#[tokio::test]
async fn chunked_response_stops_at_first_cumulative_overflow() {
    let driver =
        ReqwestHttpDriver::from_config(HttpDriverConfig::new().with_ignore_env_proxy(true))
            .expect("驱动可构造");
    for (limit, chunk_bytes) in [(8, 4), (LARGE_RESPONSE_BYTES, 64 * 1024)] {
        let (request, server) =
            spawn_chunked_server(limit + 1, chunk_bytes, ChunkedEnding::Stall).await;
        let result = tokio::time::timeout(
            Duration::from_secs(5),
            driver.execute_detailed_with_limit(request, NonZeroUsize::new(limit)),
        )
        .await;
        server.abort();
        let error = result
            .expect("越界后必须立即中止，无需等待结束块")
            .expect_err("超限的分块响应体必须被拒绝");
        assert!(
            matches!(error, TransportError::PayloadTooLarge {
                kind: "response_body", limit: actual_limit, got
            } if actual_limit == limit && got == limit + 1),
            "实际错误：{error:?}"
        );
    }
}

#[tokio::test]
async fn chunked_response_accepts_exactly_configured_64_mib() {
    let driver = ReqwestHttpDriver::from_config(
        HttpDriverConfig::new()
            .with_limits(LARGE_RESPONSE_BYTES, DEFAULT_MAX_REQUEST_BODY_BYTES)
            .with_ignore_env_proxy(true),
    )
    .expect("64 MiB 驱动可构造");
    let (request, server) =
        spawn_chunked_server(LARGE_RESPONSE_BYTES, 64 * 1024, ChunkedEnding::Complete).await;
    let response = driver
        .execute_detailed_with_limit(request, None)
        .await
        .expect("接受恰好 64 MiB 的分块响应体");
    assert_eq!(response.body.len(), LARGE_RESPONSE_BYTES);
    server.await.expect("服务端完整发送结束块");
}

#[tokio::test]
async fn chunked_response_accepts_exactly_64_mib_with_request_override() {
    let config = HttpDriverConfig::new().with_ignore_env_proxy(true);
    assert_eq!(config.max_response_body_bytes, 16 * 1024 * 1024);
    let driver = ReqwestHttpDriver::from_config(config).expect("默认上限的驱动可构造");
    let (request, server) =
        spawn_chunked_server(LARGE_RESPONSE_BYTES, 64 * 1024, ChunkedEnding::Complete).await;
    let response = driver
        .execute_detailed_with_limit(request, NonZeroUsize::new(LARGE_RESPONSE_BYTES))
        .await
        .expect("逐请求上限接受恰好 64 MiB 的分块响应体");
    assert_eq!(response.body.len(), LARGE_RESPONSE_BYTES);
    server.await.expect("服务端完整发送结束块");
}

#[tokio::test]
async fn response_limit_override_applies_to_content_length_for_one_request() {
    let driver =
        ReqwestHttpDriver::from_config(HttpDriverConfig::new().with_ignore_env_proxy(true))
            .expect("驱动可构造");
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        let (mut stream, _) = listener.accept().await.unwrap();
        let mut request = [0; 4096];
        assert!(stream.read(&mut request).await.unwrap() > 0);
        stream
            .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 9\r\n\r\n")
            .await
            .unwrap();
        std::future::pending::<()>().await;
    });
    let mut request = HttpRequest {
        method: "GET".into(),
        url: format!("http://{addr}/"),
        headers: vec![],
        body: None,
    };
    let result = tokio::time::timeout(
        Duration::from_secs(5),
        driver.execute_detailed_with_limit(request.clone(), NonZeroUsize::new(8)),
    )
    .await;
    server.abort();
    let error = result
        .expect("预检无需读取响应体")
        .expect_err("声明长度超过逐请求上限");
    assert!(matches!(
        error,
        TransportError::PayloadTooLarge {
            kind: "response_body",
            limit: 8,
            got: 9
        }
    ));
    let expected = b"123456789";
    let addr = spawn_http_server("HTTP/1.1 200 OK", &[], expected);
    request.url = format!("http://{addr}/");
    let response = driver.execute(request).await.expect("下一请求沿用驱动上限");
    assert_eq!(response.body.as_ref(), expected);
}

#[cfg(feature = "ws")]
#[tokio::test]
async fn ws_send_frame_over_limit_fail_closed() {
    // 本地 echo 服务：accept + websocket handshake 太重；只测 connect 前 send 路径
    // 通过已连接 mock 不可用 → 使用真实 loopback 最小 WS 服务。
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        let mut ws = tokio_tungstenite::accept_async(stream).await.unwrap();
        // 保持打开直到对端 close
        while let Some(Ok(_)) = futures_util::StreamExt::next(&mut ws).await {}
    });

    // 等服务就绪
    tokio::time::sleep(Duration::from_millis(50)).await;

    let connector = TungsteniteWsConnector::with_limits(Duration::from_secs(2), 8);
    let mut conn = connector
        .connect(&format!("ws://{addr}/"))
        .await
        .expect("connect");
    let err = conn
        .send_frame(Bytes::from(vec![0u8; 32]))
        .await
        .expect_err("frame limit");
    match err {
        TransportError::PayloadTooLarge { kind, limit, got } => {
            assert_eq!(kind, "ws_frame");
            assert_eq!(limit, 8);
            assert_eq!(got, 32);
        }
        other => panic!("unexpected {other:?}"),
    }
    let _ = conn.close().await;
}

#[cfg(feature = "ws")]
#[tokio::test]
async fn ws_connect_timeout_maps_to_connect_timeout() {
    // TCP 已在本地建立，但服务端永不返回 WebSocket 握手，精确覆盖握手 deadline。
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (accepted_tx, accepted_rx) = tokio::sync::oneshot::channel();
    let server = tokio::spawn(async move {
        let (_stream, _) = listener.accept().await.unwrap();
        let _ = accepted_tx.send(());
        tokio::time::sleep(Duration::from_secs(1)).await;
    });

    let connector = TungsteniteWsConnector::with_limits(Duration::from_millis(100), 1024);
    let result = connector.connect(&format!("ws://{addr}/")).await;
    let Err(err) = result else {
        panic!("expected connect failure");
    };
    accepted_rx.await.expect("服务端必须已接受本地 TCP 连接");
    server.abort();
    assert!(
        matches!(err, TransportError::ConnectTimeout),
        "实际错误：{err:?}"
    );
}

#[test]
fn http_request_debug_none_body_branch() {
    let req = HttpRequest {
        method: "GET".into(),
        url: "https://api.example/".into(),
        headers: vec![],
        body: None,
    };
    let dbg = format!("{req:?}");
    assert!(
        dbg.contains("body: None"),
        "expected None body branch: {dbg}"
    );
}

#[cfg(feature = "ws")]
#[test]
fn tungstenite_default_matches_new() {
    let a = TungsteniteWsConnector::default();
    let b = TungsteniteWsConnector::new();
    assert_eq!(format!("{a:?}"), format!("{b:?}"));
}
