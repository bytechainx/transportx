//! E2E（transportx）：端到端执行**全部**公开接口，不依赖任何外部真服务。
// [INPUT]: 依赖 transportx 公开 API、内存替身和本地回环服务端。
// [OUTPUT]: 提供公开 API 的 E2E 清单和执行记录。
// [POS]: 核对公开 API 在传输边界上的可达性与行为。
// [PROTOCOL]: 变更时更新此头部，然后检查 CLAUDE.md
//!
//! 本仓是「驱动无关的传输边界」：对外行为落在**边界契约**上，而不是某个具体厂商端点。
//! 因此 E2E 的端到端落点是：用 crate 自带的 `MockHttpTransport` 走完整
//! `HttpDriver::execute` 往返；用测试内实现走完整 `WsConnector::connect` →
//! `send_frame` → `next_frame` → `close` 帧级生命周期。
//! 默认驱动覆盖离线构造，reqwest 另以本地回环验证 429、两阶段读体与错误分类。
//!
//! 对齐对象是 `cargo +nightly public-api --simplified` 导出的完整公开面：
//! `fn` / `type` / `field` / `const` / `variant` 五类逐条登记在 [`E2E_MANIFEST`]，
//! 运行期由 `cover` 登记表核对「声明 = 实际执行」（缺一即失败）。
//!
//! **独立核对**：`scripts/verify-e2e-coverage.mjs` 会重新派生公开面与清单双向 diff，
//! 并用 `-C instrument-coverage` + `llvm-cov report --show-functions` 断言每条公开
//! 函数执行次数 > 0；本文件内的登记表只是**声明**，不是唯一证据。
//!
//! ```text
//! cd /home/workspace/bytechainx/infra/transportx
//! cargo test --test e2e_transport
//! node scripts/verify-e2e-coverage.mjs transportx --no-coverage
//! ```

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::unreachable,
    reason = "集成测试允许使用 unwrap/expect/panic/unreachable 快速失败"
)]
use std::collections::BTreeSet;
use std::path::PathBuf;
use std::time::{Duration, SystemTime};

use async_trait::async_trait;
use bytes::Bytes;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

#[cfg(feature = "ws")]
use transportx::TungsteniteWsConnector;
use transportx::{
    build_reqwest_proxy, is_sensitive_header_name, parse_retry_after_at, HttpClientLease,
    HttpClientPool, HttpDetailedResponse, HttpDriver, HttpDriverConfig, HttpRequest, HttpResponse,
    HttpResponseWithHeaders, MockHttpTransport, PendingHttpResponse, PoolConfig, ProxyConfig,
    RedirectPolicy, ReqwestHttpDriver, SharedHttpClientPool, TlsConfig, TlsMode, TransportError,
    WsConnection, WsConnector, DEFAULT_MAX_REDIRECTS, DEFAULT_MAX_REQUEST_BODY_BYTES,
    DEFAULT_MAX_RESPONSE_BODY_BYTES, DEFAULT_MAX_WS_FRAME_BYTES, DEFAULT_REQUEST_TIMEOUT,
    DEFAULT_WS_CONNECT_TIMEOUT,
};

/// 公开面清单：`(条目类别, 入口 id)`，由 `cargo +nightly public-api --simplified` 派生并冻结。
///
/// 类别取值域：`fn` / `type` / `field` / `const` / `variant`。
/// 该清单是运行时登记的**唯一事实源**——`cover::hit` 拒绝清单外的 id，收尾断言拒绝
/// 「声明了却没执行」的条目。清单本身的时效性由外部核对器与公开面 diff 保证。
const E2E_MANIFEST: &[(&str, &str)] = &[
    ("type", "TlsMode"),
    ("variant", "TlsMode::CustomCa"),
    ("variant", "TlsMode::CustomCaPem"),
    ("variant", "TlsMode::InsecureDevOnly"),
    ("variant", "TlsMode::SystemRoots"),
    ("type", "TransportError"),
    ("variant", "TransportError::BodyRead"),
    ("variant", "TransportError::BodyTimeout"),
    ("variant", "TransportError::ConnectTimeout"),
    ("variant", "TransportError::ConnectionClosed"),
    ("variant", "TransportError::Io"),
    ("variant", "TransportError::PayloadTooLarge"),
    ("variant", "TransportError::PoolExhausted"),
    ("variant", "TransportError::ProtocolViolation"),
    ("variant", "TransportError::RateLimited"),
    ("variant", "TransportError::ReadTimeout"),
    ("fn", "TransportError::is_connect_failure"),
    ("fn", "TransportError::is_retryable"),
    ("type", "HttpClientLease"),
    ("type", "HttpClientPool"),
    ("type", "HttpRequest"),
    ("field", "HttpRequest::body"),
    ("field", "HttpRequest::headers"),
    ("field", "HttpRequest::method"),
    ("field", "HttpRequest::url"),
    ("type", "HttpResponse"),
    ("field", "HttpResponse::body"),
    ("field", "HttpResponse::status"),
    ("type", "HttpDetailedResponse"),
    ("field", "HttpDetailedResponse::body"),
    ("field", "HttpDetailedResponse::headers"),
    ("field", "HttpDetailedResponse::retry_after"),
    ("field", "HttpDetailedResponse::status"),
    ("fn", "HttpDetailedResponse::header"),
    ("fn", "HttpDetailedResponse::into_response"),
    ("type", "HttpResponseWithHeaders"),
    ("fn", "HttpResponseWithHeaders::body"),
    ("fn", "HttpResponseWithHeaders::header_bytes"),
    ("fn", "HttpResponseWithHeaders::into_response"),
    ("fn", "HttpResponseWithHeaders::status"),
    ("type", "PendingHttpResponse"),
    ("fn", "PendingHttpResponse::header_bytes"),
    ("fn", "PendingHttpResponse::headers"),
    ("fn", "PendingHttpResponse::read_body"),
    ("fn", "PendingHttpResponse::read_body_with_limit"),
    ("fn", "PendingHttpResponse::read_response"),
    ("fn", "PendingHttpResponse::retry_after_raw"),
    ("fn", "PendingHttpResponse::status"),
    ("type", "RedirectPolicy"),
    ("variant", "RedirectPolicy::Limited"),
    ("variant", "RedirectPolicy::None"),
    ("type", "HttpDriverConfig"),
    ("field", "HttpDriverConfig::connect_timeout"),
    ("field", "HttpDriverConfig::ignore_env_proxy"),
    ("field", "HttpDriverConfig::max_request_body_bytes"),
    ("field", "HttpDriverConfig::max_response_body_bytes"),
    ("field", "HttpDriverConfig::proxy"),
    ("field", "HttpDriverConfig::redirect_policy"),
    ("field", "HttpDriverConfig::timeout"),
    ("field", "HttpDriverConfig::tls"),
    ("fn", "HttpDriverConfig::new"),
    ("fn", "HttpDriverConfig::with_connect_timeout"),
    ("fn", "HttpDriverConfig::with_ignore_env_proxy"),
    ("fn", "HttpDriverConfig::with_limits"),
    ("fn", "HttpDriverConfig::with_proxy"),
    ("fn", "HttpDriverConfig::with_redirect_policy"),
    ("fn", "HttpDriverConfig::with_timeout"),
    ("fn", "HttpDriverConfig::with_tls"),
    ("type", "MockHttpTransport"),
    ("fn", "MockHttpTransport::new"),
    ("fn", "MockHttpTransport::set_get"),
    ("fn", "MockHttpTransport::set_post"),
    ("type", "PoolConfig"),
    ("field", "PoolConfig::max_idle"),
    ("field", "PoolConfig::max_pool_size"),
    ("fn", "PoolConfig::new"),
    ("fn", "PoolConfig::validate"),
    ("type", "ProxyConfig"),
    ("field", "ProxyConfig::password"),
    ("field", "ProxyConfig::url"),
    ("field", "ProxyConfig::username"),
    ("fn", "ProxyConfig::has_auth"),
    ("fn", "ProxyConfig::new"),
    ("fn", "ProxyConfig::with_auth"),
    ("type", "ReqwestHttpDriver"),
    ("fn", "ReqwestHttpDriver::builder"),
    ("fn", "ReqwestHttpDriver::execute_detailed_with_limit"),
    ("fn", "ReqwestHttpDriver::execute_with_raw_retry_after"),
    ("fn", "ReqwestHttpDriver::from_config"),
    ("fn", "ReqwestHttpDriver::new"),
    ("fn", "ReqwestHttpDriver::send_head"),
    ("fn", "ReqwestHttpDriver::with_limits"),
    ("fn", "ReqwestHttpDriver::with_proxy"),
    ("fn", "ReqwestHttpDriver::with_timeout"),
    ("fn", "ReqwestHttpDriver::with_tls"),
    ("type", "TlsConfig"),
    ("field", "TlsConfig::mode"),
    ("field", "TlsConfig::sni"),
    ("fn", "TlsConfig::custom_ca"),
    ("fn", "TlsConfig::custom_ca_pem"),
    ("fn", "TlsConfig::insecure_dev_only"),
    ("fn", "TlsConfig::is_insecure"),
    ("fn", "TlsConfig::system_roots"),
    #[cfg(feature = "ws")]
    ("type", "TungsteniteWsConnector"),
    #[cfg(feature = "ws")]
    ("fn", "TungsteniteWsConnector::new"),
    #[cfg(feature = "ws")]
    ("fn", "TungsteniteWsConnector::with_limits"),
    ("const", "DEFAULT_MAX_REDIRECTS"),
    ("const", "DEFAULT_MAX_REQUEST_BODY_BYTES"),
    ("const", "DEFAULT_MAX_RESPONSE_BODY_BYTES"),
    ("const", "DEFAULT_MAX_WS_FRAME_BYTES"),
    ("const", "DEFAULT_REQUEST_TIMEOUT"),
    ("const", "DEFAULT_WS_CONNECT_TIMEOUT"),
    ("type", "HttpDriver"),
    ("fn", "HttpDriver::execute"),
    ("fn", "HttpDriver::execute_detailed"),
    ("type", "WsConnection"),
    ("fn", "WsConnection::close"),
    ("fn", "WsConnection::next_frame"),
    ("fn", "WsConnection::send_frame"),
    ("type", "WsConnector"),
    ("fn", "WsConnector::connect"),
    ("fn", "build_reqwest_proxy"),
    ("fn", "is_sensitive_header_name"),
    ("fn", "parse_retry_after_at"),
    ("type", "SharedHttpClientPool"),
];

mod cover {
    use std::collections::BTreeSet;
    use std::sync::{Mutex, OnceLock};

    static EXECUTED: OnceLock<Mutex<BTreeSet<(&'static str, &'static str)>>> = OnceLock::new();

    fn log() -> &'static Mutex<BTreeSet<(&'static str, &'static str)>> {
        EXECUTED.get_or_init(|| Mutex::new(BTreeSet::new()))
    }

    /// 登记一次真实执行。清单外的 `(类别, id)` 立即 panic，防止调用点与清单漂移。
    pub(super) fn hit(kind: &'static str, id: &'static str) {
        assert!(
            super::E2E_MANIFEST
                .iter()
                .any(|(declared_kind, declared_id)| *declared_kind == kind && *declared_id == id),
            "登记了清单外的公开条目：{kind} {id}"
        );
        log().lock().expect("覆盖登记表锁中毒").insert((kind, id));
    }

    /// 已登记的执行集合（收尾断言用）。
    pub(super) fn executed() -> BTreeSet<(&'static str, &'static str)> {
        log().lock().expect("覆盖登记表锁中毒").clone()
    }
}

/// 覆盖登记的简写入口（保持调用点可读）。
fn hit(kind: &'static str, id: &'static str) {
    cover::hit(kind, id);
}

/// 清单自身良构：类别取值域合法、`(类别, id)` 不重复。
fn assert_manifest_wellformed() {
    let mut seen: BTreeSet<(&str, &str)> = BTreeSet::new();
    for (kind, id) in E2E_MANIFEST {
        assert!(
            matches!(*kind, "fn" | "type" | "field" | "const" | "variant"),
            "未知条目类别 {kind}（id={id}）"
        );
        assert!(seen.insert((*kind, *id)), "清单重复条目：{kind} {id}");
    }
}

/// 覆盖完整性：清单里每一条都必须被真实执行过。
fn assert_coverage_complete() {
    let executed = cover::executed();
    let mut missing: Vec<(&str, &str)> = Vec::new();
    for (kind, id) in E2E_MANIFEST {
        if !executed.contains(&(*kind, *id)) {
            missing.push((kind, id));
        }
    }
    assert!(missing.is_empty(), "声明了却未执行：{missing:?}");
}

/// 供 `type` 条目落地：泛型容器在此只做类型可达性 / 约定断言，不发起连接。
fn assert_sized<T>() {}
fn assert_send_sync<T: Send + Sync + ?Sized>() {}

/// 测试侧 WS 连接：真实走完帧级生命周期，不触网。
#[derive(Debug, Default)]
struct FakeWsConnection {
    inbox: Vec<Bytes>,
    closed: bool,
}

#[async_trait]
impl WsConnection for FakeWsConnection {
    async fn next_frame(&mut self) -> Result<Option<Bytes>, TransportError> {
        Ok(self.inbox.pop())
    }

    async fn send_frame(&mut self, frame: Bytes) -> Result<(), TransportError> {
        self.inbox.push(frame);
        Ok(())
    }

    async fn close(&mut self) -> Result<(), TransportError> {
        self.closed = true;
        Ok(())
    }
}

/// 测试侧 WS 连接器：返回值只能是 trait object，这同时验证了边界的对象安全性。
#[derive(Debug, Default)]
struct FakeWsConnector;

#[async_trait]
impl WsConnector for FakeWsConnector {
    async fn connect(&self, _url: &str) -> Result<Box<dyn WsConnection>, TransportError> {
        Ok(Box::new(FakeWsConnection {
            inbox: vec![Bytes::from_static(b"server-frame")],
            closed: false,
        }))
    }
}

/// 错误枚举：逐个构造变体并断言 `is_retryable` 的分类。
fn phase_error_variants() {
    hit("type", "TransportError");
    let cases = [
        (
            TransportError::ConnectTimeout,
            "TransportError::ConnectTimeout",
            true,
        ),
        (
            TransportError::ConnectionClosed { clean: true },
            "TransportError::ConnectionClosed",
            true,
        ),
        (
            TransportError::Io(Box::new(std::io::Error::other("io"))),
            "TransportError::Io",
            true,
        ),
        (
            TransportError::PayloadTooLarge {
                got: 64,
                kind: "response",
                limit: 16,
            },
            "TransportError::PayloadTooLarge",
            false,
        ),
        (
            TransportError::PoolExhausted { limit: 4 },
            "TransportError::PoolExhausted",
            true,
        ),
        (
            TransportError::ProtocolViolation("bad frame".to_owned()),
            "TransportError::ProtocolViolation",
            false,
        ),
        (
            TransportError::RateLimited {
                retry_after: Some(Duration::from_secs(2)),
            },
            "TransportError::RateLimited",
            true,
        ),
        (
            TransportError::ReadTimeout,
            "TransportError::ReadTimeout",
            true,
        ),
    ];
    for (error, id, expected) in cases {
        hit("variant", id);
        hit("fn", "TransportError::is_retryable");
        assert_eq!(
            error.is_retryable(),
            expected,
            "{id} 的 is_retryable 分类不符"
        );
    }
}

/// TLS 模式与配置：覆盖四种校验模式。
fn phase_tls() {
    hit("type", "TlsMode");
    hit("variant", "TlsMode::SystemRoots");
    hit("variant", "TlsMode::CustomCa");
    hit("variant", "TlsMode::CustomCaPem");
    hit("variant", "TlsMode::InsecureDevOnly");
    hit("type", "TlsConfig");
    hit("fn", "TlsConfig::system_roots");
    hit("fn", "TlsConfig::custom_ca");
    hit("fn", "TlsConfig::custom_ca_pem");
    hit("fn", "TlsConfig::insecure_dev_only");
    hit("fn", "TlsConfig::is_insecure");
    hit("field", "TlsConfig::mode");
    hit("field", "TlsConfig::sni");

    let system = TlsConfig::system_roots();
    assert!(
        matches!(system.mode, TlsMode::SystemRoots),
        "默认使用系统根证书"
    );
    assert!(system.sni, "默认必须启用 SNI");
    assert!(!system.is_insecure(), "系统根证书模式须校验证书");

    let custom = TlsConfig::custom_ca(PathBuf::from("/etc/ssl/custom.pem"));
    assert!(
        matches!(custom.mode, TlsMode::CustomCa { .. }),
        "自定义 CA 模式应记录证书来源"
    );

    let pem = include_bytes!("fixtures/test-ca.pem.fixture");
    let custom_pem = TlsConfig::custom_ca_pem(pem.as_slice());
    assert!(
        matches!(&custom_pem.mode, TlsMode::CustomCaPem(bytes) if bytes == pem),
        "内存 CA 模式应保留传入的 PEM 字节"
    );
    ReqwestHttpDriver::with_tls(custom_pem).expect("内存 PEM 配置应可构造驱动");

    let insecure = TlsConfig::insecure_dev_only();
    assert!(
        matches!(insecure.mode, TlsMode::InsecureDevOnly),
        "开发模式应选择 InsecureDevOnly"
    );
    assert!(insecure.is_insecure(), "开发模式须标记为不安全");
}

/// 代理：认证与非认证两条构造路径，外加 reqwest 转换。
fn phase_proxy() {
    hit("type", "ProxyConfig");
    hit("fn", "ProxyConfig::new");
    hit("fn", "ProxyConfig::with_auth");
    hit("fn", "ProxyConfig::has_auth");
    hit("field", "ProxyConfig::url");
    hit("field", "ProxyConfig::username");
    hit("field", "ProxyConfig::password");
    hit("fn", "build_reqwest_proxy");

    let plain = ProxyConfig::new("http://proxy.local:8080");
    assert_eq!(plain.url, "http://proxy.local:8080", "无认证代理应保留 URL");
    assert!(!plain.has_auth(), "无凭据时应关闭代理认证");
    assert!(
        plain.username.is_none() && plain.password.is_none(),
        "无认证代理的凭据应为空"
    );

    let auth = ProxyConfig::with_auth("http://proxy.local:8080", "user", "pa55");
    assert_eq!(
        auth.username.as_deref(),
        Some("user"),
        "认证代理应记录用户名"
    );
    assert_eq!(auth.password.as_deref(), Some("pa55"), "认证代理应记录密码");
    assert!(auth.has_auth(), "配置凭据后应开启代理认证");
    assert!(build_reqwest_proxy(&auth).is_ok(), "合法认证代理应可转换");
    assert!(
        !format!("{auth:?}").contains("pa55"),
        "代理口令不得进 Debug"
    );
}

/// 连接池配置：构造 + 校验路径（含 fail-closed 的非法配置）。
fn phase_pool() {
    hit("type", "PoolConfig");
    hit("fn", "PoolConfig::new");
    hit("fn", "PoolConfig::validate");
    hit("field", "PoolConfig::max_pool_size");
    hit("field", "PoolConfig::max_idle");
    hit("type", "HttpClientPool");
    hit("type", "HttpClientLease");
    hit("type", "SharedHttpClientPool");

    let ok = PoolConfig::new(8, 2);
    assert_eq!(ok.max_pool_size, 8, "池配置应保留容量");
    assert_eq!(ok.max_idle, 2, "池配置应保留空闲上限");
    assert!(ok.validate().is_ok(), "合法池配置应通过校验");

    let bad = PoolConfig::new(0, 0);
    assert!(bad.validate().is_err(), "非法池配置必须 fail-closed");

    assert_sized::<HttpClientPool<u8>>();
    assert_sized::<SharedHttpClientPool<u8>>();
    assert_send_sync::<HttpClientLease<'static, u8>>();
}

/// HTTP 边界：`MockHttpTransport` 走完整 `HttpDriver::execute` 往返（GET 与 POST）。
async fn phase_http() {
    hit("type", "HttpRequest");
    hit("field", "HttpRequest::method");
    hit("field", "HttpRequest::url");
    hit("field", "HttpRequest::headers");
    hit("field", "HttpRequest::body");
    hit("type", "HttpResponse");
    hit("field", "HttpResponse::status");
    hit("field", "HttpResponse::body");
    hit("type", "HttpDetailedResponse");
    hit("field", "HttpDetailedResponse::status");
    hit("field", "HttpDetailedResponse::headers");
    hit("field", "HttpDetailedResponse::body");
    hit("field", "HttpDetailedResponse::retry_after");
    hit("fn", "HttpDetailedResponse::header");
    hit("fn", "HttpDetailedResponse::into_response");
    hit("type", "HttpDriver");
    hit("fn", "HttpDriver::execute");
    hit("fn", "HttpDriver::execute_detailed");
    hit("type", "MockHttpTransport");
    hit("fn", "MockHttpTransport::new");
    hit("fn", "MockHttpTransport::set_get");
    hit("fn", "MockHttpTransport::set_post");

    let driver = MockHttpTransport::new();
    driver.set_get("https://example.invalid/get", Bytes::from_static(b"ok"));
    driver.set_post(
        "https://example.invalid/post",
        Bytes::from_static(b"created"),
    );

    let get = HttpRequest {
        method: "GET".to_owned(),
        url: "https://example.invalid/get".to_owned(),
        headers: vec![("authorization".to_owned(), "Bearer x".to_owned())],
        body: None,
    };
    assert_eq!(get.method, "GET", "请求应保留 GET 方法");
    assert_eq!(get.url, "https://example.invalid/get", "请求应保留完整 URL");
    assert_eq!(get.headers.len(), 1, "请求应包含认证头");
    assert!(get.body.is_none(), "GET 请求体应为空");
    assert!(
        !format!("{get:?}").contains("Bearer x"),
        "敏感 header 值不得进 Debug"
    );

    let response: HttpResponse = driver.execute(get).await.expect("GET 必须成功");
    assert_eq!(response.status, 200, "GET 状态应为 200");
    assert_eq!(
        response.body,
        Bytes::from_static(b"ok"),
        "GET 应返回预置响应体"
    );

    let post = HttpRequest {
        method: "POST".to_owned(),
        url: "https://example.invalid/post".to_owned(),
        headers: Vec::new(),
        body: Some(Bytes::from_static(b"payload")),
    };
    let created = driver.execute(post).await.expect("POST 必须成功");
    assert_eq!(created.status, 200, "POST 状态应为 200");
    assert_eq!(
        created.body,
        Bytes::from_static(b"created"),
        "POST 应返回预置响应体"
    );

    verify_detailed_response(&driver).await;
}

async fn verify_detailed_response(driver: &MockHttpTransport) {
    let detailed: HttpDetailedResponse = driver
        .execute_detailed(HttpRequest {
            method: "GET".to_owned(),
            url: "https://example.invalid/get".to_owned(),
            headers: Vec::new(),
            body: None,
        })
        .await
        .expect("execute_detailed 必须成功");
    assert_eq!(detailed.status, 200, "详细响应应保留状态码");
    assert_eq!(
        detailed.headers,
        Vec::<(String, String)>::new(),
        "默认详细响应不含响应头"
    );
    assert!(detailed.retry_after.is_none(), "默认详细响应不含重试时长");
    assert!(
        detailed.header("content-type").is_none(),
        "缺失的响应头应返回 None"
    );
    assert_eq!(
        detailed.body,
        Bytes::from_static(b"ok"),
        "详细响应应保留响应体"
    );
    let downgraded = detailed.into_response();
    assert_eq!(downgraded.status, 200, "转换后应保留状态码");
    assert_eq!(
        downgraded.body,
        Bytes::from_static(b"ok"),
        "转换后应保留响应体"
    );
}

/// 真实驱动只做离线构造：不发连接，但把每条构造路径都走一遍。
fn phase_real_drivers() {
    hit("type", "RedirectPolicy");
    hit("variant", "RedirectPolicy::None");
    hit("variant", "RedirectPolicy::Limited");
    hit("type", "HttpDriverConfig");
    hit("field", "HttpDriverConfig::timeout");
    hit("field", "HttpDriverConfig::connect_timeout");
    hit("field", "HttpDriverConfig::max_response_body_bytes");
    hit("field", "HttpDriverConfig::max_request_body_bytes");
    hit("field", "HttpDriverConfig::tls");
    hit("field", "HttpDriverConfig::proxy");
    hit("field", "HttpDriverConfig::ignore_env_proxy");
    hit("field", "HttpDriverConfig::redirect_policy");
    hit("fn", "HttpDriverConfig::new");
    hit("fn", "HttpDriverConfig::with_timeout");
    hit("fn", "HttpDriverConfig::with_connect_timeout");
    hit("fn", "HttpDriverConfig::with_limits");
    hit("fn", "HttpDriverConfig::with_tls");
    hit("fn", "HttpDriverConfig::with_proxy");
    hit("fn", "HttpDriverConfig::with_ignore_env_proxy");
    hit("fn", "HttpDriverConfig::with_redirect_policy");
    hit("type", "ReqwestHttpDriver");
    hit("fn", "ReqwestHttpDriver::new");
    hit("fn", "ReqwestHttpDriver::with_timeout");
    hit("fn", "ReqwestHttpDriver::with_limits");
    hit("fn", "ReqwestHttpDriver::with_tls");
    hit("fn", "ReqwestHttpDriver::with_proxy");
    hit("fn", "ReqwestHttpDriver::builder");
    hit("fn", "ReqwestHttpDriver::from_config");

    let cfg = HttpDriverConfig::new()
        .with_timeout(Some(Duration::from_secs(5)))
        .with_connect_timeout(Some(Duration::from_secs(2)))
        .with_limits(1024, 1024)
        .with_tls(TlsConfig::system_roots())
        .with_proxy(ProxyConfig::new("http://proxy.local:8080"))
        .with_ignore_env_proxy(true)
        .with_redirect_policy(RedirectPolicy::Limited(3));
    assert_eq!(
        cfg.timeout,
        Some(Duration::from_secs(5)),
        "配置应保留请求总超时"
    );
    assert_eq!(
        cfg.connect_timeout,
        Some(Duration::from_secs(2)),
        "配置应保留连接超时"
    );
    assert_eq!(cfg.max_response_body_bytes, 1024, "配置应保留响应体上限");
    assert_eq!(cfg.max_request_body_bytes, 1024, "配置应保留请求体上限");
    assert!(cfg.tls.is_some(), "配置应保留 TLS 模式");
    assert!(cfg.proxy.is_some(), "配置应保留显式代理");
    assert!(cfg.ignore_env_proxy, "配置应忽略环境代理");
    assert_eq!(
        cfg.redirect_policy,
        RedirectPolicy::Limited(3),
        "配置应限制重定向次数"
    );
    assert!(
        ReqwestHttpDriver::from_config(cfg).is_ok(),
        "完整配置应可构造驱动"
    );

    let no_redirect_cfg = HttpDriverConfig::new()
        .with_ignore_env_proxy(true)
        .with_redirect_policy(RedirectPolicy::None);
    assert_eq!(
        no_redirect_cfg.redirect_policy,
        RedirectPolicy::None,
        "应保留禁用重定向的配置"
    );
    assert!(
        ReqwestHttpDriver::from_config(no_redirect_cfg).is_ok(),
        "禁用重定向的配置应可构造驱动"
    );

    verify_driver_constructors();
}

fn verify_driver_constructors() {
    assert!(ReqwestHttpDriver::new().is_ok(), "默认驱动应可构造");
    assert!(
        ReqwestHttpDriver::with_timeout(Some(Duration::from_secs(5))).is_ok(),
        "指定总超时应可构造驱动"
    );
    assert!(
        ReqwestHttpDriver::with_limits(Some(Duration::from_secs(5)), 1024, 1024).is_ok(),
        "显式限制构造必须成功"
    );
    assert!(
        ReqwestHttpDriver::with_tls(TlsConfig::system_roots()).is_ok(),
        "指定系统根证书应可构造驱动"
    );
    assert!(
        ReqwestHttpDriver::with_proxy(ProxyConfig::new("http://proxy.local:8080")).is_ok(),
        "指定代理应可构造驱动"
    );
    assert!(
        ReqwestHttpDriver::builder(None, 1024, 1024, None, None).is_ok(),
        "完整构造入口应接受合法参数"
    );

    #[cfg(feature = "ws")]
    {
        hit("type", "TungsteniteWsConnector");
        hit("fn", "TungsteniteWsConnector::new");
        hit("fn", "TungsteniteWsConnector::with_limits");
        let _unbounded = TungsteniteWsConnector::new();
        let _bounded = TungsteniteWsConnector::with_limits(Duration::from_secs(5), 1024);
        assert_send_sync::<TungsteniteWsConnector>();
    }
}

async fn serve_response(listener: &TcpListener, response: &[u8]) -> TcpStream {
    let (mut stream, _) = listener.accept().await.expect("应接受回环连接");
    let mut request = [0; 4096];
    assert!(
        stream.read(&mut request).await.expect("应收到请求") > 0,
        "服务端收到请求后才能发送响应"
    );
    stream.write_all(response).await.expect("应能发送回环响应");
    stream
}

async fn phase_reqwest_responses() {
    const RATE_LIMITED: &[u8] = b"HTTP/1.1 429 Too Many Requests\r\nRetry-After: 007\r\nContent-Length: 4\r\nConnection: close\r\n\r\nbusy";
    const TRUNCATED: &[u8] = b"HTTP/1.1 200 OK\r\nContent-Length: 4\r\nConnection: close\r\n\r\nx";

    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("应能绑定回环端口");
    let addr = listener.local_addr().expect("应取得回环地址");
    let server = tokio::spawn(async move {
        for _ in 0..5 {
            drop(serve_response(&listener, RATE_LIMITED).await);
        }
        drop(serve_response(&listener, TRUNCATED).await);
        // 测试持有最后一个连接，直到读体用尽请求期限。
        serve_response(&listener, TRUNCATED).await
    });
    let driver =
        ReqwestHttpDriver::from_config(HttpDriverConfig::new().with_ignore_env_proxy(true))
            .expect("驱动可构造");
    let request = HttpRequest {
        method: "GET".into(),
        url: format!("http://{addr}/"),
        headers: vec![],
        body: None,
    };
    verify_legacy_rate_limit(&driver, &request).await;
    verify_two_phase_response(&driver, &request).await;
    verify_body_errors(&driver, request, server).await;
}

async fn verify_legacy_rate_limit(driver: &ReqwestHttpDriver, request: &HttpRequest) {
    let response = driver
        .execute_detailed_with_limit(request.clone(), None)
        .await
        .expect("应返回 429 详细响应");
    assert_eq!(response.status, 429, "详细响应应保留服务端状态码");
    assert_eq!(
        response.header("Retry-After"),
        Some("007"),
        "详细响应中的 Retry-After 文本应保留前导零"
    );
    hit("fn", "ReqwestHttpDriver::execute_detailed_with_limit");

    let (detailed, raw_retry_after) = driver
        .execute_with_raw_retry_after(request.clone(), None)
        .await
        .expect("应返回 429 详细响应和原始头值");
    assert_eq!(detailed, response, "两个入口应返回相同的详细响应");
    assert_eq!(
        raw_retry_after,
        Some(Bytes::from_static(b"007")),
        "原始 Retry-After 应保留服务端发送的每个字节"
    );
    hit("fn", "ReqwestHttpDriver::execute_with_raw_retry_after");
}

async fn verify_two_phase_response(driver: &ReqwestHttpDriver, request: &HttpRequest) {
    let pending: PendingHttpResponse = driver
        .send_head(request.clone())
        .await
        .expect("应交付 429 头");
    hit("fn", "ReqwestHttpDriver::send_head");
    hit("type", "PendingHttpResponse");
    assert_eq!(pending.status(), 429, "应保留服务端状态码");
    hit("fn", "PendingHttpResponse::status");
    assert_eq!(
        pending.header_bytes("Retry-After"),
        Some(b"007".as_slice()),
        "应保留原始头字节"
    );
    hit("fn", "PendingHttpResponse::header_bytes");
    assert!(
        pending
            .headers()
            .any(|(name, value)| name == "retry-after" && value == b"007"),
        "应能遍历原始头"
    );
    hit("fn", "PendingHttpResponse::headers");
    assert_eq!(
        pending.retry_after_raw(),
        Some(b"007".as_slice()),
        "应保留 Retry-After 的前导零"
    );
    hit("fn", "PendingHttpResponse::retry_after_raw");
    let body = pending.read_body().await.expect("应能读取 429 响应体");
    assert_eq!(body.as_ref(), b"busy", "应交付完整响应体");
    hit("fn", "PendingHttpResponse::read_body");

    let limited_body = driver
        .send_head(request.clone())
        .await
        .expect("应交付 429 头")
        .read_body_with_limit(body.len())
        .await
        .expect("等于上限的响应体应可读取");
    assert_eq!(limited_body, body, "逐请求体限应保留全部响应字节");
    hit("fn", "PendingHttpResponse::read_body_with_limit");

    let response: HttpResponseWithHeaders = driver
        .send_head(request.clone())
        .await
        .expect("应交付 429 头")
        .read_response()
        .await
        .expect("应能读取带原始头的完整响应");
    hit("fn", "PendingHttpResponse::read_response");
    hit("type", "HttpResponseWithHeaders");
    assert_eq!(response.status(), 429, "完整响应应保留状态码");
    hit("fn", "HttpResponseWithHeaders::status");
    assert_eq!(
        response.header_bytes("Retry-After"),
        Some(b"007".as_slice()),
        "完整响应应保留原始头"
    );
    hit("fn", "HttpResponseWithHeaders::header_bytes");
    assert_eq!(response.body(), &body, "应能借用完整响应体");
    hit("fn", "HttpResponseWithHeaders::body");
    assert_eq!(
        response.into_response(),
        HttpResponse { status: 429, body },
        "转换后应保留状态码和响应体"
    );
    hit("fn", "HttpResponseWithHeaders::into_response");
}

async fn verify_body_errors(
    driver: &ReqwestHttpDriver,
    request: HttpRequest,
    server: tokio::task::JoinHandle<TcpStream>,
) {
    let error = driver
        .send_head(request.clone())
        .await
        .expect("应交付截断体前的响应头")
        .read_body()
        .await
        .expect_err("截断体应触发读体错误");
    assert!(
        matches!(error, TransportError::BodyRead(_)),
        "截断体应产生 BodyRead，实际为 {error:?}"
    );
    hit("variant", "TransportError::BodyRead");
    assert!(!error.is_connect_failure(), "截断响应体属于读体阶段");
    hit("fn", "TransportError::is_connect_failure");

    let timed_driver = ReqwestHttpDriver::from_config(
        HttpDriverConfig::new()
            .with_ignore_env_proxy(true)
            .with_timeout(Some(Duration::from_secs(1))),
    )
    .expect("应能构造带期限的驱动");
    let pending = timed_driver
        .send_head(request)
        .await
        .expect("应在请求期限内交付响应头");
    let stream = server.await.expect("服务端应保留未完成的响应连接");
    let error = pending
        .read_body()
        .await
        .expect_err("未发送完整响应体应触发超时");
    assert!(
        matches!(error, TransportError::BodyTimeout),
        "等待响应体应产生 BodyTimeout，实际为 {error:?}"
    );
    hit("variant", "TransportError::BodyTimeout");
    drop(stream);
}

/// 常量与自由函数：默认值必须存在且可达。
fn phase_constants_and_free_fns() {
    hit("const", "DEFAULT_REQUEST_TIMEOUT");
    hit("const", "DEFAULT_MAX_RESPONSE_BODY_BYTES");
    hit("const", "DEFAULT_MAX_REQUEST_BODY_BYTES");
    hit("const", "DEFAULT_MAX_REDIRECTS");
    hit("const", "DEFAULT_WS_CONNECT_TIMEOUT");
    hit("const", "DEFAULT_MAX_WS_FRAME_BYTES");

    let durations = [DEFAULT_REQUEST_TIMEOUT, DEFAULT_WS_CONNECT_TIMEOUT];
    for value in durations {
        assert!(value > Duration::ZERO, "默认超时必须为正");
    }
    let byte_limits = [
        DEFAULT_MAX_RESPONSE_BODY_BYTES,
        DEFAULT_MAX_REQUEST_BODY_BYTES,
        DEFAULT_MAX_REDIRECTS,
        DEFAULT_MAX_WS_FRAME_BYTES,
    ];
    for value in byte_limits {
        assert!(value > 0, "默认体限必须为正");
    }

    hit("fn", "is_sensitive_header_name");
    assert!(
        is_sensitive_header_name("Authorization"),
        "Authorization 应判为敏感头"
    );
    assert!(
        is_sensitive_header_name("X-Auth-Token"),
        "含 token 的头应判为敏感"
    );
    assert!(
        !is_sensitive_header_name("content-type"),
        "Content-Type 应判为普通头"
    );

    hit("fn", "parse_retry_after_at");
    let now = SystemTime::UNIX_EPOCH + Duration::from_secs(1_000);
    assert_eq!(
        parse_retry_after_at("7", now),
        Some(Duration::from_secs(7)),
        "整数秒应解析为等待时长"
    );
    assert_eq!(
        parse_retry_after_at("not-a-date", now),
        None,
        "非法日期应返回 None"
    );
}

/// WS 边界：连接 → 发送 → 接收 → 关闭，走完整帧级生命周期。
async fn phase_ws() {
    hit("type", "WsConnector");
    hit("fn", "WsConnector::connect");
    hit("type", "WsConnection");
    hit("fn", "WsConnection::send_frame");
    hit("fn", "WsConnection::next_frame");
    hit("fn", "WsConnection::close");

    let connector = FakeWsConnector;
    let mut boxed = connector
        .connect("ws://127.0.0.1:1/stream")
        .await
        .expect("connect 必须成功");
    boxed
        .send_frame(Bytes::from_static(b"client-frame"))
        .await
        .expect("send_frame 必须成功");
    assert_eq!(
        boxed.next_frame().await.expect("next_frame 必须成功"),
        Some(Bytes::from_static(b"client-frame")),
        "连接后应收到发送的帧"
    );
    boxed.close().await.expect("close 必须成功");

    let mut direct = FakeWsConnection::default();
    direct
        .send_frame(Bytes::from_static(b"roundtrip"))
        .await
        .expect("send_frame 必须成功");
    assert_eq!(
        direct.next_frame().await.expect("next_frame 必须成功"),
        Some(Bytes::from_static(b"roundtrip")),
        "直接发送后应收到相同的帧"
    );
    direct.close().await.expect("close 必须成功");
    assert!(direct.closed, "close 后必须置关闭标记");
}

/// 单一驱动用例：保证阶段顺序与覆盖断言在同一个进程内完成。
#[tokio::test]
async fn e2e_transport_all_public_api() {
    assert_manifest_wellformed();
    phase_constants_and_free_fns();
    phase_tls();
    phase_proxy();
    phase_pool();
    phase_error_variants();
    phase_real_drivers();
    phase_reqwest_responses().await;
    phase_http().await;
    phase_ws().await;
    assert_coverage_complete();
}
