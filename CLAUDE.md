# transportx

驱动无关的 HTTP 和 WebSocket 传输边界。

- 技术栈：Rust 2021（MSRV 1.88）、reqwest 0.12、tokio-tungstenite 0.29。
- [src/](src/CLAUDE.md)：传输契约、默认驱动、连接池与内存 Mock。
- [tests/](tests/)：公开 API、传输约束与本地回环集成测试。
- [examples/](examples/)：内存 Mock 和 HTTP 回环消费示例。
- [benches/](benches/)：内存 Mock 热路径基准。
- [docs/](docs/)：公开 API 与语义契约。
- [Cargo.toml](Cargo.toml)：依赖、feature 与 crate 级 lint。
