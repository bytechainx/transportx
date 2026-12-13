//! HTTP 驱动构建、错误映射与锁中毒路径的单元测试。
// [INPUT]: 依赖驱动构造器、驱动内部错误映射与内存 Mock。
// [OUTPUT]: 验证 TLS、代理、错误分类与 Mock 锁中毒路径。
// [POS]: crate 根的单元测试模块。
// [PROTOCOL]: 变更时更新此头部，然后检查 CLAUDE.md

use super::{
    HttpDriver, HttpRequest, MockHttpTransport, ProxyConfig, ReqwestHttpDriver, TlsConfig,
    TransportError,
};
use crate::http::{
    classify_reqwest_timeout, map_client_build_error, map_reqwest_error, ReqwestErrorFlags,
};
#[cfg(feature = "ws")]
use crate::ws::map_tungstenite_error;
use std::io::Write;
use std::time::Duration;

#[test]
fn with_tls_system_and_insecure() {
    let _ = ReqwestHttpDriver::with_tls(TlsConfig::system_roots()).expect("system roots");
    let _ = ReqwestHttpDriver::with_tls(TlsConfig::insecure_dev_only()).expect("insecure");
}

#[test]
fn with_tls_custom_ca_missing_and_valid() {
    let missing = TlsConfig::custom_ca("/tmp/definitely-no-such-ca-file-transportx.pem");
    assert!(ReqwestHttpDriver::with_tls(missing).is_err());

    let dir = std::env::temp_dir().join(format!("transportx-ca-{}", std::process::id()));
    let _ = std::fs::create_dir_all(&dir);
    // 缺 PEM 头 → ProtocolViolation
    {
        let bad = dir.join("bad.pem");
        let mut f = std::fs::File::create(&bad).unwrap();
        write!(f, "not-a-pem-at-all").unwrap();
        let err = ReqwestHttpDriver::with_tls(TlsConfig::custom_ca(&bad)).unwrap_err();
        assert!(
            matches!(err, TransportError::ProtocolViolation(_)),
            "expected missing PEM header, got {err:?}"
        );
    }
    // 非 utf-8 → ProtocolViolation
    {
        let bad = dir.join("bin.pem");
        std::fs::write(&bad, [0xff, 0xfe, 0xfd]).unwrap();
        let err = ReqwestHttpDriver::with_tls(TlsConfig::custom_ca(&bad)).unwrap_err();
        assert!(
            matches!(err, TransportError::ProtocolViolation(_)),
            "expected non-utf8 pem, got {err:?}"
        );
    }
    // 源码内固定 PEM fixture 验证正向路径，不依赖发行版 CA 安装位置。
    {
        let path = dir.join("ca.pem");
        std::fs::write(
            &path,
            include_bytes!("../tests/fixtures/test-ca.pem.fixture"),
        )
        .expect("可写入固定 CA fixture");
        let _ = ReqwestHttpDriver::with_tls(TlsConfig::custom_ca(&path)).expect("有效 CA");
    }
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn with_tls_custom_ca_pem_accepts_valid_roots_and_redacts_debug() {
    let pem = include_bytes!("../tests/fixtures/test-ca.pem.fixture");
    let tls = TlsConfig::custom_ca_pem([pem.as_slice(), pem.as_slice()].concat());
    let debug = format!("{tls:?}");
    assert!(tls.sni);
    assert!(!tls.is_insecure());
    assert_eq!(
        debug,
        format!(
            "TlsConfig {{ mode: CustomCaPem {{ bytes: {} }}, sni: true }}",
            pem.len() * 2
        )
    );
    ReqwestHttpDriver::with_tls(tls).expect("有效 PEM 证书包可加入根证书库");
}

#[test]
fn with_tls_custom_ca_pem_rejects_missing_or_invalid_certificates() {
    for pem in [
        b"".as_slice(),
        b"invalid-pem",
        b"\xFF",
        b"-----BEGIN CERTIFICATE-----\n!!!!\n-----END CERTIFICATE-----\n",
        b"-----BEGIN CERTIFICATE-----\nYWJj\n-----END CERTIFICATE-----\n",
        b"-----BEGIN CERTIFICATE-----\nYWJj\n",
    ] {
        let error = ReqwestHttpDriver::with_tls(TlsConfig::custom_ca_pem(pem))
            .expect_err("无效 PEM 必须导致驱动构建失败");
        assert!(matches!(
            error,
            TransportError::ProtocolViolation(_) | TransportError::Io(_)
        ));
    }
}

#[test]
fn with_tls_custom_ca_pem_rejects_invalid_second_certificate() {
    let valid_pem = include_bytes!("../tests/fixtures/test-ca.pem.fixture");
    let invalid_der_pem = b"-----BEGIN CERTIFICATE-----\nYWJj\n-----END CERTIFICATE-----\n";
    let pem = [valid_pem.as_slice(), invalid_der_pem.as_slice()].concat();
    ReqwestHttpDriver::with_tls(TlsConfig::custom_ca_pem(pem))
        .expect_err("第二张证书的 DER 损坏必须导致整个驱动构建失败");
}

#[test]
fn with_proxy_and_builder_combo() {
    let _ = ReqwestHttpDriver::with_proxy(ProxyConfig::new("http://127.0.0.1:9")).expect("proxy");
    let _ = ReqwestHttpDriver::builder(
        Some(Duration::from_secs(1)),
        1024,
        1024,
        Some(TlsConfig::system_roots()),
        Some(ProxyConfig::with_auth(
            "http://127.0.0.1:9",
            "u",
            format!("{}{}", "p", "w"),
        )),
    )
    .expect("builder combo");
}

#[test]
fn request_builder_marks_authorization_sensitive() {
    let driver = ReqwestHttpDriver::new().expect("驱动应可构造");
    let request = driver
        .build_request(HttpRequest {
            method: "GET".into(),
            url: "https://example.com/".into(),
            headers: vec![
                ("aUtHoRiZaTiOn".into(), "Bearer first".into()),
                ("Authorization".into(), "Bearer second".into()),
            ],
            body: None,
        })
        .expect("请求头应可构造");
    let values: Vec<_> = request
        .headers()
        .get_all(reqwest::header::AUTHORIZATION)
        .iter()
        .collect();
    assert_eq!(values.len(), 2, "重复的 Authorization 头应按原顺序追加");
    assert_eq!(values[0].as_bytes(), b"Bearer first", "应保留首值");
    assert_eq!(values[1].as_bytes(), b"Bearer second", "应保留次值");
    assert!(
        values.iter().all(|value| value.is_sensitive()),
        "所有 Authorization 值都应标记为敏感"
    );
}

#[test]
fn private_reqwest_mappers_cover_builder_and_io_branches() {
    let invalid_header = || {
        reqwest::Client::new()
            .request(reqwest::Method::GET, "http://example.com")
            .header("X-Bad", "\n")
            .build()
            .expect_err("非法 header 必须产生 reqwest 错误")
    };

    assert!(matches!(
        map_reqwest_error(invalid_header()),
        TransportError::ProtocolViolation(_)
    ));
    assert!(matches!(
        map_client_build_error(invalid_header()),
        TransportError::Io(_)
    ));
}

#[test]
fn private_reqwest_timeout_classifier_is_deterministic() {
    assert!(matches!(
        classify_reqwest_timeout(ReqwestErrorFlags {
            is_timeout: true,
            is_connect: true,
        }),
        Some(TransportError::ConnectTimeout)
    ));
    assert!(matches!(
        classify_reqwest_timeout(ReqwestErrorFlags {
            is_timeout: true,
            is_connect: false,
        }),
        Some(TransportError::ReadTimeout)
    ));
    assert!(classify_reqwest_timeout(ReqwestErrorFlags {
        is_timeout: false,
        is_connect: true,
    })
    .is_none());
}

#[cfg(feature = "ws")]
#[test]
fn private_tungstenite_mapper_covers_error_variants() {
    use tokio_tungstenite::tungstenite::error::{Error, ProtocolError, UrlError};

    assert!(matches!(
        map_tungstenite_error(Error::ConnectionClosed),
        TransportError::ConnectionClosed { clean: true }
    ));
    assert!(matches!(
        map_tungstenite_error(Error::AlreadyClosed),
        TransportError::ConnectionClosed { clean: true }
    ));
    assert!(matches!(
        map_tungstenite_error(Error::Io(std::io::Error::from(
            std::io::ErrorKind::UnexpectedEof
        ))),
        TransportError::ConnectionClosed { clean: false }
    ));
    assert!(matches!(
        map_tungstenite_error(Error::Io(std::io::Error::other("e"))),
        TransportError::Io(_)
    ));
    assert!(matches!(
        map_tungstenite_error(Error::Protocol(ProtocolError::ResetWithoutClosingHandshake)),
        TransportError::ConnectionClosed { clean: false }
    ));
    assert!(matches!(
        map_tungstenite_error(Error::Protocol(ProtocolError::InvalidOpcode(3))),
        TransportError::ProtocolViolation(_)
    ));
    assert!(matches!(
        map_tungstenite_error(Error::Url(UrlError::UnableToConnect("x".into()))),
        TransportError::ProtocolViolation(_)
    ));
    assert!(matches!(
        map_tungstenite_error(Error::Utf8("invalid utf8".into())),
        TransportError::ProtocolViolation(_)
    ));
}

#[tokio::test]
async fn private_mock_lock_poison_paths_map_to_io() {
    let driver = MockHttpTransport::new();
    let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let _guard = driver.gets.write().expect("可取得 GET mock 锁");
        panic!("投毒 GET mock 锁");
    }));
    let get_error = driver
        .execute(HttpRequest {
            method: "GET".into(),
            url: "u".into(),
            headers: Vec::new(),
            body: None,
        })
        .await
        .expect_err("中毒 GET 锁必须映射为错误");
    assert!(matches!(get_error, TransportError::Io(_)));

    let driver = MockHttpTransport::new();
    let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let _guard = driver.posts.write().expect("可取得 POST mock 锁");
        panic!("投毒 POST mock 锁");
    }));
    let post_error = driver
        .execute(HttpRequest {
            method: "POST".into(),
            url: "u".into(),
            headers: Vec::new(),
            body: None,
        })
        .await
        .expect_err("中毒 POST 锁必须映射为错误");
    assert!(matches!(post_error, TransportError::Io(_)));
}
