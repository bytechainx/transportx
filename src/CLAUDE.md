# src

层级：L2。父级：[CLAUDE.md](../CLAUDE.md)。

- `lib.rs`：定义传输契约、默认上限和内存 Mock，并汇总公开导出。
- `http.rs`：构造出站请求并交付响应头，映射连接、发送和读头错误。
- [http/](http/CLAUDE.md)：构造 reqwest 客户端与限制响应体读取。
- `pool.rs`：维护客户端池许可、空闲对象与 RAII 借用。
- `proxy.rs`：将代理配置转换为 reqwest 代理。
- `redaction.rs`：为 HTTP DTO 和代理隐藏敏感调试数据。
- `tests.rs`：验证驱动构建、错误映射和 Mock 锁中毒路径。
- `tls.rs`：定义客户端 TLS 验证模式及文件、内存 CA 来源。
- `ws.rs`：在 `ws` feature 下建立 WebSocket 连接并收发帧。

`[PROTOCOL]: 变更时更新此头部，然后检查 CLAUDE.md`
