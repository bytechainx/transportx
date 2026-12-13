# src/http

层级：L2。父级：[CLAUDE.md](../CLAUDE.md)。

- `client.rs`：构造 reqwest 客户端，从文件或内存加载 PEM 根证书。
- `response.rs`：保留原始响应头，按原请求期限和大小上限读取响应体。

`[PROTOCOL]: 变更时更新此头部，然后检查 CLAUDE.md`
