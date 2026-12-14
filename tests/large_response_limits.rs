//! 64 MiB HTTP 响应体上限与中止行为的回环测试。
// [INPUT]: 依赖公开 HTTP 驱动 API 和本地 TCP 服务端。
// [OUTPUT]: 验证分块响应越界以及声明长度超限时关闭连接。
// [POS]: 补齐 64 MiB 体限回归测试。
// [PROTOCOL]: 变更时更新此头部，然后检查 CLAUDE.md

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    reason = "集成测试夹具允许直接解包"
)]

use std::io;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::{TcpListener, TcpStream};
use tokio::time::timeout;
use transportx::{HttpDriver, HttpDriverConfig, HttpRequest, ReqwestHttpDriver, TransportError};

const LIMIT: usize = 64 * 1024 * 1024;
const PLANNED_BYTES: usize = 80 * 1024 * 1024;
const TEST_TIMEOUT: Duration = Duration::from_secs(15);
static BLOCK: [u8; 64 * 1024] = [b'x'; 64 * 1024];

async fn start_response(listener: TcpListener, headers: &str) -> TcpStream {
    let (stream, _) = listener.accept().await.unwrap();
    let mut stream = BufReader::new(stream);
    let mut line = String::new();
    loop {
        line.clear();
        assert!(
            stream.read_line(&mut line).await.unwrap() > 0,
            "请求在头部结束前关闭"
        );
        if line == "\r\n" {
            break;
        }
    }
    let mut stream = stream.into_inner();
    stream.write_all(headers.as_bytes()).await.unwrap();
    stream
}

async fn write_chunk(
    stream: &mut TcpStream,
    mut payload: &[u8],
    written: &AtomicUsize,
) -> io::Result<()> {
    let len = payload.len();
    stream.write_all(format!("{len:X}\r\n").as_bytes()).await?;
    let result = stream.write_all_buf(&mut payload).await;
    written.fetch_add(len - payload.len(), Ordering::Relaxed);
    result?;
    stream.write_all(b"\r\n").await
}

fn request_to(listener: &TcpListener) -> HttpRequest {
    HttpRequest {
        method: "GET".into(),
        url: format!("http://{}/large", listener.local_addr().unwrap()),
        headers: Vec::new(),
        body: None,
    }
}

fn limited_driver() -> ReqwestHttpDriver {
    let mut config = HttpDriverConfig::new().with_ignore_env_proxy(true);
    config.max_response_body_bytes = LIMIT;
    ReqwestHttpDriver::from_config(config).unwrap()
}

fn assert_one_byte_over(error: &TransportError) {
    assert!(
        matches!(error, TransportError::PayloadTooLarge {
            kind: "response_body", limit: LIMIT, got
        } if *got == LIMIT + 1),
        "应报告响应体超限 1 字节，实际错误：{error:?}"
    );
}

#[tokio::test]
async fn chunked_64_mib_plus_one_closes_connection_before_tail() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let request = request_to(&listener);
    let written = AtomicUsize::new(0);
    let server = async {
        let mut stream = start_response(
            listener,
            "HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n",
        )
        .await;
        for _ in 0..LIMIT / BLOCK.len() {
            write_chunk(&mut stream, &BLOCK, &written).await.unwrap();
        }
        if write_chunk(&mut stream, b"x", &written).await.is_err() {
            // 客户端可能在读取越界字节后、块尾写完前关闭连接。
            return;
        }

        // 给客户端关闭连接的机会。若客户端继续等体流，则发送余下数据以暴露回归。
        if let Ok(read) = timeout(Duration::from_secs(5), stream.read(&mut [0])).await {
            assert!(
                matches!(read, Ok(0))
                    || read
                        .as_ref()
                        .is_err_and(|error| error.kind() == io::ErrorKind::ConnectionReset),
                "越界后客户端应关闭连接，实际读取结果：{read:?}"
            );
            return;
        }
        let mut remaining = PLANNED_BYTES - LIMIT - 1;
        while remaining > 0 {
            let len = remaining.min(BLOCK.len());
            if write_chunk(&mut stream, &BLOCK[..len], &written)
                .await
                .is_err()
            {
                return;
            }
            remaining -= len;
        }
        let _ = stream.write_all(b"0\r\n\r\n").await;
    };

    let driver = limited_driver();
    let (response, ()) = timeout(TEST_TIMEOUT, async {
        tokio::join!(driver.execute(request), server)
    })
    .await
    .expect("服务端应在发送结束块之前观察到客户端关闭连接");
    assert_one_byte_over(&response.expect_err("越界的分块响应应被拒绝"));
    assert_eq!(
        written.load(Ordering::Relaxed),
        LIMIT + 1,
        "计划发送 80 MiB，服务端实际应只写到越界字节"
    );
}

#[tokio::test]
async fn content_length_64_mib_plus_one_is_rejected_without_body() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let request = request_to(&listener);
    let server = async {
        let headers = format!("HTTP/1.1 200 OK\r\nContent-Length: {}\r\n\r\n", LIMIT + 1);
        let mut stream = start_response(listener, &headers).await;
        assert_eq!(
            stream.read(&mut [0]).await.unwrap(),
            0,
            "客户端应在服务端发送任何响应体之前关闭连接"
        );
    };

    let driver = limited_driver();
    let (response, ()) = timeout(TEST_TIMEOUT, async {
        tokio::join!(driver.execute(request), server)
    })
    .await
    .expect("客户端应仅读取响应头便返回超限错误");
    assert_one_byte_over(&response.expect_err("声明长度超限的响应应被拒绝"));
}
