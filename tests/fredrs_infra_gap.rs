//! 上游 INFRA-GAP 扩展能力集成测试（均基于本地 loopback，不触外网）：
//! 1. 可选 `socks` feature 对 `socks5://` / `socks5h://` 的门控与放行
//! 2. `HttpDriverConfig::ignore_env_proxy` 显式 `.no_proxy()` 阻断隐式环境代理
//! 3. 独立 `connect_timeout` 与可配置 `RedirectPolicy`（`None` / `Limited`）
//! 4. 可选 `ws` feature 条件编译
//! 5. 429 与 503 `Retry-After`（秒数与 HTTP-date）及响应头暴露与 Debug 脱敏

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::unreachable,
    reason = "集成测试夹具允许直接解包与断言"
)]

use std::fmt::Write as _;
use std::io::{Read, Write};
use std::net::SocketAddr;
use std::thread;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use bytes::Bytes;
#[cfg(feature = "ws")]
use transportx::TungsteniteWsConnector;
use transportx::{
    build_reqwest_proxy, parse_retry_after_at, HttpDriver, HttpDriverConfig, HttpRequest,
    ProxyConfig, RedirectPolicy, ReqwestHttpDriver, TransportError, DEFAULT_MAX_REDIRECTS,
};

static ENV_PROXY_LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

struct EnvVarGuard {
    saved: Vec<(&'static str, Option<String>)>,
}

impl EnvVarGuard {
    fn set(vars: &[(&'static str, Option<&str>)]) -> Self {
        let mut saved = Vec::with_capacity(vars.len());
        for &(key, value) in vars {
            saved.push((key, std::env::var(key).ok()));
            match value {
                Some(v) => std::env::set_var(key, v),
                None => std::env::remove_var(key),
            }
        }
        Self { saved }
    }
}

impl Drop for EnvVarGuard {
    fn drop(&mut self) {
        for (key, original) in self.saved.drain(..) {
            match original {
                Some(v) => std::env::set_var(key, v),
                None => std::env::remove_var(key),
            }
        }
    }
}

fn spawn_single_response_server(
    status_line: String,
    headers: Vec<(String, String)>,
    body: Vec<u8>,
) -> SocketAddr {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    thread::spawn(move || {
        let (mut stream, _) = listener.accept().unwrap();
        let mut buf = [0_u8; 4096];
        let _ = stream.read(&mut buf);
        let mut response = format!("{status_line}\r\n");
        for (k, v) in headers {
            let _ = write!(response, "{k}: {v}\r\n");
        }
        let _ = write!(
            response,
            "Content-Length: {}\r\nConnection: close\r\n\r\n",
            body.len()
        );
        let _ = stream.write_all(response.as_bytes());
        let _ = stream.write_all(&body);
    });
    addr
}

fn spawn_redirect_server(expected_requests: usize) -> SocketAddr {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    thread::spawn(move || {
        for _ in 0..expected_requests {
            let Ok((mut stream, _)) = listener.accept() else {
                break;
            };
            let mut buf = [0_u8; 4096];
            let n = stream.read(&mut buf).unwrap_or(0);
            let head = String::from_utf8_lossy(&buf[..n]);
            let first_line = head.lines().next().unwrap_or_default();
            if first_line.starts_with("GET /start ") {
                let response = format!(
                    "HTTP/1.1 302 Found\r\nLocation: http://{addr}/final\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
                );
                let _ = stream.write_all(response.as_bytes());
            } else {
                let body = b"reached";
                let response = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: text/plain\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                    body.len()
                );
                let _ = stream.write_all(response.as_bytes());
                let _ = stream.write_all(body);
            }
        }
    });
    addr
}

fn direct_driver() -> ReqwestHttpDriver {
    ReqwestHttpDriver::from_config(
        HttpDriverConfig::new()
            .with_timeout(Some(Duration::from_secs(5)))
            .with_ignore_env_proxy(true),
    )
    .expect("应成功构造直连驱动")
}

#[test]
fn socks5_and_socks5h_proxy_behavior_respects_socks_feature() {
    for url in ["socks5://127.0.0.1:1080", "socks5h://127.0.0.1:1080"] {
        let cfg = ProxyConfig::new(url);
        let proxy_res = build_reqwest_proxy(&cfg);
        let driver_res = ReqwestHttpDriver::with_proxy(cfg);

        #[cfg(not(feature = "socks"))]
        {
            let err = proxy_res.expect_err("未启用 socks feature 时必须拒绝 socks5/socks5h");
            assert!(
                matches!(err, TransportError::ProtocolViolation(ref msg) if msg.contains("socks")),
                "应返回带 socks 提示的 ProtocolViolation，实际：{err:?}"
            );
            let driver_err = driver_res.expect_err("驱动构造也应拒绝 socks 代理");
            assert!(matches!(driver_err, TransportError::ProtocolViolation(_)));
        }

        #[cfg(feature = "socks")]
        {
            assert!(
                proxy_res.is_ok(),
                "启用 socks feature 后应放行 {url}，实际：{proxy_res:?}"
            );
            assert!(
                driver_res.is_ok(),
                "启用 socks feature 后驱动应支持 {url}，实际：{driver_res:?}"
            );
        }
    }

    #[cfg(feature = "socks")]
    {
        let secret = format!("{}-{}", "socks", "pass");
        let auth_cfg = ProxyConfig::with_auth("socks5h://127.0.0.1:1080", "alice", secret);
        assert!(build_reqwest_proxy(&auth_cfg).is_ok());
        let driver = ReqwestHttpDriver::from_config(HttpDriverConfig::new().with_proxy(auth_cfg));
        assert!(driver.is_ok());
    }

    // 不支持的 scheme 与缺 host 的代理 URL 在任何 feature 下都必须 fail-closed
    for bad in ["ftp://127.0.0.1:21", "socks5://", "not-a-url"] {
        let err = build_reqwest_proxy(&ProxyConfig::new(bad)).expect_err("非法代理必须拒绝");
        assert!(
            matches!(err, TransportError::ProtocolViolation(_)),
            "bad={bad} 实际错误：{err:?}"
        );
    }
}

#[tokio::test]
async fn ignore_env_proxy_blocks_implicit_http_proxy_env() {
    let _lock = ENV_PROXY_LOCK.lock().await;

    let proxy_addr =
        spawn_single_response_server("HTTP/1.1 200 OK".into(), Vec::new(), b"from-proxy".to_vec());
    let direct_addr = spawn_single_response_server(
        "HTTP/1.1 200 OK".into(),
        Vec::new(),
        b"from-direct".to_vec(),
    );
    let proxy_url = format!("http://{proxy_addr}");
    let _env_guard = EnvVarGuard::set(&[
        ("HTTP_PROXY", Some(proxy_url.as_str())),
        ("http_proxy", Some(proxy_url.as_str())),
        ("ALL_PROXY", Some(proxy_url.as_str())),
        ("all_proxy", Some(proxy_url.as_str())),
        ("NO_PROXY", None),
        ("no_proxy", None),
    ]);

    let target_url = format!("http://{direct_addr}/check");

    // 1. 默认行为（ignore_env_proxy = false）：受环境 HTTP_PROXY 路由到 proxy_addr
    let env_driver = ReqwestHttpDriver::from_config(
        HttpDriverConfig::new()
            .with_timeout(Some(Duration::from_secs(5)))
            .with_ignore_env_proxy(false),
    )
    .expect("默认环境代理驱动");
    let via_proxy = env_driver
        .execute(HttpRequest {
            method: "GET".into(),
            url: target_url.clone(),
            headers: Vec::new(),
            body: None,
        })
        .await
        .expect("经环境代理请求成功");
    assert_eq!(via_proxy.body.as_ref(), b"from-proxy");

    // 2. 开启 ignore_env_proxy = true：显式 .no_proxy()，直连 direct_addr
    let isolated_driver = ReqwestHttpDriver::from_config(
        HttpDriverConfig::new()
            .with_timeout(Some(Duration::from_secs(5)))
            .with_ignore_env_proxy(true),
    )
    .expect("隔离环境代理驱动");
    let direct = isolated_driver
        .execute(HttpRequest {
            method: "GET".into(),
            url: target_url,
            headers: Vec::new(),
            body: None,
        })
        .await
        .expect("忽略环境代理后直连成功");
    assert_eq!(direct.body.as_ref(), b"from-direct");
}

#[tokio::test]
async fn connect_timeout_triggers_independently_of_total_timeout() {
    // 接受 TCP 后不响应 TLS ClientHello，使 reqwest 连接阶段在 connect_timeout 内超时
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (accepted_tx, accepted_rx) = tokio::sync::oneshot::channel();
    let server = tokio::spawn(async move {
        let (_stream, _) = listener.accept().await.unwrap();
        let _ = accepted_tx.send(());
        tokio::time::sleep(Duration::from_secs(5)).await;
    });

    let driver = ReqwestHttpDriver::from_config(
        HttpDriverConfig::new()
            .with_timeout(Some(Duration::from_secs(10)))
            .with_connect_timeout(Some(Duration::from_millis(120)))
            .with_ignore_env_proxy(true),
    )
    .expect("构造独立 connect_timeout 驱动");

    let start = Instant::now();
    let err = driver
        .execute(HttpRequest {
            method: "GET".into(),
            url: format!("https://{addr}/stall"),
            headers: Vec::new(),
            body: None,
        })
        .await
        .expect_err("TLS 握手卡住必须触发 connect_timeout");
    let elapsed = start.elapsed();

    accepted_rx.await.expect("服务端应已接受本地 TCP 连接");
    server.abort();

    assert!(
        matches!(err, TransportError::ConnectTimeout),
        "独立 connect_timeout 必须映射为 ConnectTimeout，实际：{err:?}"
    );
    assert!(
        elapsed < Duration::from_secs(3),
        "应在 connect_timeout 内尽快返回，而非等待 10s 总超时，实际耗时：{elapsed:?}"
    );
}

#[tokio::test]
async fn redirect_policy_none_and_limited_behave_as_configured() {
    assert_eq!(
        RedirectPolicy::default(),
        RedirectPolicy::Limited(DEFAULT_MAX_REDIRECTS)
    );

    // 4 次请求：None(1) + Limited(2)(2) + Limited(0)(1)
    let addr = spawn_redirect_server(4);
    let start_url = format!("http://{addr}/start");
    let final_url = format!("http://{addr}/final");

    // 1. RedirectPolicy::None：不跟随，直接返回 302 与 Location 头
    let no_redirect = ReqwestHttpDriver::from_config(
        HttpDriverConfig::new()
            .with_timeout(Some(Duration::from_secs(5)))
            .with_ignore_env_proxy(true)
            .with_redirect_policy(RedirectPolicy::None),
    )
    .expect("RedirectPolicy::None 驱动");
    let resp_302 = no_redirect
        .execute_detailed(HttpRequest {
            method: "GET".into(),
            url: start_url.clone(),
            headers: Vec::new(),
            body: None,
        })
        .await
        .expect("禁用重定向时 302 应原样返回");
    assert_eq!(resp_302.status, 302);
    assert_eq!(resp_302.header("location"), Some(final_url.as_str()));

    // 2. RedirectPolicy::Limited(2)：正常跟随到 200 /final
    let limited_ok = ReqwestHttpDriver::from_config(
        HttpDriverConfig::new()
            .with_timeout(Some(Duration::from_secs(5)))
            .with_ignore_env_proxy(true)
            .with_redirect_policy(RedirectPolicy::Limited(2)),
    )
    .expect("RedirectPolicy::Limited(2) 驱动");
    let resp_200 = limited_ok
        .execute_detailed(HttpRequest {
            method: "GET".into(),
            url: start_url.clone(),
            headers: Vec::new(),
            body: None,
        })
        .await
        .expect("允许 2 次重定向时应跟随至 200");
    assert_eq!(resp_200.status, 200);
    assert_eq!(resp_200.body.as_ref(), b"reached");
    assert_eq!(resp_200.header("content-type"), Some("text/plain"));

    // 3. RedirectPolicy::Limited(0)：遇重定向即报错
    let limited_zero = ReqwestHttpDriver::from_config(
        HttpDriverConfig::new()
            .with_timeout(Some(Duration::from_secs(5)))
            .with_ignore_env_proxy(true)
            .with_redirect_policy(RedirectPolicy::Limited(0)),
    )
    .expect("RedirectPolicy::Limited(0) 驱动");
    let err = limited_zero
        .execute_detailed(HttpRequest {
            method: "GET".into(),
            url: start_url,
            headers: Vec::new(),
            body: None,
        })
        .await
        .expect_err("Limited(0) 遇到 302 应返回错误");
    assert!(matches!(err, TransportError::Io(_)), "实际错误：{err:?}");
}

#[tokio::test]
async fn retry_after_429_and_503_parse_seconds_http_date_past_and_invalid() {
    // 解析器边界：拒绝带前导 '+' / '-' 的非 RFC 9110 delay-seconds
    let fixed_now = UNIX_EPOCH + Duration::from_secs(1_700_000_000);
    assert_eq!(parse_retry_after_at("0", fixed_now), Some(Duration::ZERO));
    assert_eq!(parse_retry_after_at("+5", fixed_now), None);
    assert_eq!(parse_retry_after_at("-5", fixed_now), None);

    let driver = direct_driver();

    // --- 429: 秒数 / 未来 HTTP-date / 过去 HTTP-date / 非法 ---
    let addr_429_sec = spawn_single_response_server(
        "HTTP/1.1 429 Too Many Requests".into(),
        vec![("Retry-After".into(), "9".into())],
        Vec::new(),
    );
    let err = driver
        .execute_detailed(HttpRequest {
            method: "GET".into(),
            url: format!("http://{addr_429_sec}/429-sec"),
            headers: Vec::new(),
            body: None,
        })
        .await
        .expect_err("429 应映射为 RateLimited");
    match err {
        TransportError::RateLimited { retry_after } => {
            assert_eq!(retry_after, Some(Duration::from_secs(9)));
        }
        other => panic!("非预期 429 错误：{other:?}"),
    }

    let future_date = httpdate::fmt_http_date(SystemTime::now() + Duration::from_secs(60));
    let addr_429_date = spawn_single_response_server(
        "HTTP/1.1 429 Too Many Requests".into(),
        vec![("Retry-After".into(), future_date.clone())],
        Vec::new(),
    );
    let err = driver
        .execute_detailed(HttpRequest {
            method: "GET".into(),
            url: format!("http://{addr_429_date}/429-date"),
            headers: Vec::new(),
            body: None,
        })
        .await
        .expect_err("429 HTTP-date 应映射为 RateLimited");
    match err {
        TransportError::RateLimited {
            retry_after: Some(delay),
        } => assert!(
            (Duration::from_secs(55)..=Duration::from_secs(60)).contains(&delay),
            "429 HTTP-date 延迟应在 55..=60s，实际：{delay:?}"
        ),
        other => panic!("非预期 429 错误：{other:?}"),
    }

    let addr_429_past = spawn_single_response_server(
        "HTTP/1.1 429 Too Many Requests".into(),
        vec![("Retry-After".into(), "Thu, 01 Jan 1970 00:00:00 GMT".into())],
        Vec::new(),
    );
    let err = driver
        .execute_detailed(HttpRequest {
            method: "GET".into(),
            url: format!("http://{addr_429_past}/429-past"),
            headers: Vec::new(),
            body: None,
        })
        .await
        .expect_err("429 过去时间应映射为 RateLimited");
    match err {
        TransportError::RateLimited { retry_after } => {
            assert_eq!(retry_after, Some(Duration::ZERO));
        }
        other => panic!("非预期 429 错误：{other:?}"),
    }

    // --- 503: 秒数 / 未来 HTTP-date / 过去 HTTP-date / 非法 / 缺失 ---
    let addr_503_sec = spawn_single_response_server(
        "HTTP/1.1 503 Service Unavailable".into(),
        vec![("Retry-After".into(), "15".into())],
        b"maintenance".to_vec(),
    );
    let resp = driver
        .execute_detailed(HttpRequest {
            method: "GET".into(),
            url: format!("http://{addr_503_sec}/503-sec"),
            headers: Vec::new(),
            body: None,
        })
        .await
        .expect("503 应返回 HttpDetailedResponse");
    assert_eq!(resp.status, 503);
    assert_eq!(resp.retry_after, Some(Duration::from_secs(15)));
    assert_eq!(resp.header("retry-after"), Some("15"));
    assert_eq!(resp.body.as_ref(), b"maintenance");

    let addr_503_date = spawn_single_response_server(
        "HTTP/1.1 503 Service Unavailable".into(),
        vec![("Retry-After".into(), future_date)],
        Vec::new(),
    );
    let resp = driver
        .execute_detailed(HttpRequest {
            method: "GET".into(),
            url: format!("http://{addr_503_date}/503-date"),
            headers: Vec::new(),
            body: None,
        })
        .await
        .expect("503 HTTP-date 应返回 HttpDetailedResponse");
    assert_eq!(resp.status, 503);
    let delay = resp.retry_after.expect("503 未来 HTTP-date 应解析为 Some");
    assert!(
        (Duration::from_secs(55)..=Duration::from_secs(60)).contains(&delay),
        "503 HTTP-date 延迟应在 55..=60s，实际：{delay:?}"
    );

    let addr_503_past = spawn_single_response_server(
        "HTTP/1.1 503 Service Unavailable".into(),
        vec![("Retry-After".into(), "Thu, 01 Jan 1970 00:00:00 GMT".into())],
        Vec::new(),
    );
    let resp = driver
        .execute_detailed(HttpRequest {
            method: "GET".into(),
            url: format!("http://{addr_503_past}/503-past"),
            headers: Vec::new(),
            body: None,
        })
        .await
        .expect("503 过去日期应返回 HttpDetailedResponse");
    assert_eq!(resp.status, 503);
    assert_eq!(resp.retry_after, Some(Duration::ZERO));

    let addr_503_invalid = spawn_single_response_server(
        "HTTP/1.1 503 Service Unavailable".into(),
        vec![("Retry-After".into(), "not-a-valid-retry-after".into())],
        Vec::new(),
    );
    let resp = driver
        .execute_detailed(HttpRequest {
            method: "GET".into(),
            url: format!("http://{addr_503_invalid}/503-invalid"),
            headers: Vec::new(),
            body: None,
        })
        .await
        .expect("503 非法 Retry-After 不得 panic 或报错");
    assert_eq!(resp.status, 503);
    assert_eq!(resp.retry_after, None);
    assert_eq!(resp.header("Retry-After"), Some("not-a-valid-retry-after"));

    let addr_503_none = spawn_single_response_server(
        "HTTP/1.1 503 Service Unavailable".into(),
        Vec::new(),
        Vec::new(),
    );
    let resp = driver
        .execute_detailed(HttpRequest {
            method: "GET".into(),
            url: format!("http://{addr_503_none}/503-none"),
            headers: Vec::new(),
            body: None,
        })
        .await
        .expect("503 缺省 Retry-After 应返回 None");
    assert_eq!(resp.status, 503);
    assert_eq!(resp.retry_after, None);
}

#[tokio::test]
async fn response_headers_exposed_and_debug_redacts_sensitive_values() {
    let addr = spawn_single_response_server(
        "HTTP/1.1 200 OK".into(),
        vec![
            ("Content-Type".into(), "application/json".into()),
            (
                "Last-Modified".into(),
                "Wed, 21 Oct 2015 07:28:00 GMT".into(),
            ),
            ("Set-Cookie".into(), "sid=top-secret-cookie".into()),
            ("X-Trace".into(), "trace-123".into()),
        ],
        b"{\"secret\":\"payload\"}".to_vec(),
    );

    let driver = direct_driver();
    let resp = driver
        .execute_detailed(HttpRequest {
            method: "GET".into(),
            url: format!("http://{addr}/meta"),
            headers: Vec::new(),
            body: None,
        })
        .await
        .expect("200 响应应成功");

    assert_eq!(resp.status, 200);
    assert_eq!(resp.retry_after, None);
    assert_eq!(resp.header("content-type"), Some("application/json"));
    assert_eq!(
        resp.header("Last-Modified"),
        Some("Wed, 21 Oct 2015 07:28:00 GMT")
    );
    assert_eq!(resp.header("x-trace"), Some("trace-123"));
    assert_eq!(resp.header("x-missing"), None);

    let dbg = format!("{resp:?}");
    assert!(dbg.contains("***"), "Set-Cookie 必须脱敏：{dbg}");
    assert!(
        !dbg.contains("top-secret-cookie"),
        "敏感响应头值不得进 Debug：{dbg}"
    );
    assert!(!dbg.contains("payload"), "响应体原文不得进 Debug：{dbg}");
    assert!(dbg.contains("20 bytes"), "应显示响应体长度：{dbg}");

    let plain = resp.into_response();
    assert_eq!(plain.status, 200);
    assert_eq!(plain.body, Bytes::from_static(b"{\"secret\":\"payload\"}"));
}

#[cfg(feature = "ws")]
#[test]
fn ws_feature_exports_tungstenite_connector() {
    let connector = TungsteniteWsConnector::new();
    let _ = format!("{connector:?}");
}
