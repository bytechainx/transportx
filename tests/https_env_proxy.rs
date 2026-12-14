//! `HTTPS_PROXY` 对 HTTPS 请求路由的回环测试。
// [INPUT]: 依赖公开 HTTP 驱动 API 和本地 TCP 服务端。
// [OUTPUT]: 验证忽略环境代理时 TLS 握手直达源站。
// [POS]: 补齐 HTTP 环境代理测试的 HTTPS 场景。
// [PROTOCOL]: 变更时更新此头部，然后检查 CLAUDE.md

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    reason = "集成测试夹具允许直接解包"
)]

use std::process::Command;
use std::time::Duration;
use tokio::io::AsyncReadExt;
use tokio::net::TcpListener;
use tokio::time::timeout;
use transportx::{HttpDriver, HttpDriverConfig, HttpRequest, ReqwestHttpDriver};

const ORIGIN_URL: &str = "TRANSPORTX_TEST_HTTPS_ORIGIN_URL";

async fn assert_wire_prefix(listener: &TcpListener, expected: &[u8]) {
    let (mut stream, _) = listener.accept().await.unwrap();
    let mut prefix = vec![0; expected.len()];
    stream.read_exact(&mut prefix).await.unwrap();
    assert_eq!(prefix, expected, "回环端点收到的协议前缀不符");
}

#[tokio::test]
async fn ignore_env_proxy_bypasses_https_proxy() {
    // 子进程拥有独立环境，避免并行测试读取到临时代理配置。
    if let Ok(url) = std::env::var(ORIGIN_URL) {
        for ignore_env_proxy in [false, true] {
            let driver = ReqwestHttpDriver::from_config(
                HttpDriverConfig::new()
                    .with_ignore_env_proxy(ignore_env_proxy)
                    .with_timeout(Some(Duration::from_secs(5))),
            )
            .unwrap();
            let result = driver
                .execute(HttpRequest {
                    method: "GET".into(),
                    url: url.clone(),
                    headers: Vec::new(),
                    body: None,
                })
                .await;
            assert!(result.is_err(), "回环服务端记录路由前缀后关闭连接");
        }
        return;
    }

    let proxy = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let origin = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let origin_addr = origin.local_addr().unwrap();
    let proxy_addr = proxy.local_addr().unwrap();
    let child = tokio::task::spawn_blocking(move || {
        Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "ignore_env_proxy_bypasses_https_proxy"])
            .env(ORIGIN_URL, format!("https://{origin_addr}/check"))
            .env("HTTPS_PROXY", format!("http://{proxy_addr}"))
            .env_remove("https_proxy")
            .env_remove("ALL_PROXY")
            .env_remove("all_proxy")
            .env_remove("NO_PROXY")
            .env_remove("no_proxy")
            .output()
            .unwrap()
    });

    timeout(Duration::from_secs(12), async {
        assert_wire_prefix(
            &proxy,
            format!("CONNECT {origin_addr} HTTP/1.1\r\n").as_bytes(),
        )
        .await;
        assert_wire_prefix(&origin, &[0x16, 0x03]).await;
    })
    .await
    .expect("默认驱动应连接代理，忽略环境代理的驱动应直连源站");
    let output = child.await.unwrap();
    assert!(
        output.status.success(),
        "子进程失败：{}{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
}
