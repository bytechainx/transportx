# Changelog — transportx

本文件记录 `transportx` 的用户可见变更，遵循 [Keep a Changelog](https://keepachangelog.com/)
与 [Semantic Versioning](https://semver.org/)。

本仓库代码自 `xhyper.rs` 的 `crates/infra/transport` 抽取而来（抽取时点为 `0.1.6`）。
该工程内的版本线不在本文件中延续，本仓库从 `0.1.0` 重新起算。

## [Unreleased]

## [0.2.1] - 2026-12-24

### 新增

- 支持 SOCKS 代理、代理绕过、连接超时与重定向配置，完善 `Retry-After` 处理，并将 WebSocket 能力置于默认启用的 `ws` feature 下。

- `ReqwestHttpDriver::send_head` 交付响应头，调用方可在原请求期限内决定是否读取有界响应体。
- `PendingHttpResponse` 和 `HttpResponseWithHeaders` 保留首个同名响应头的原始字节。
- `TransportError::is_connect_failure()` 识别建立连接阶段的失败。两阶段响应单独报告读体超时和读体失败。

### 修复

- 构造出站请求时将所有 `Authorization` 头值标记为敏感。

### 破坏性变更

- MSRV 由 `1.77` 上调至 `1.88`：依赖链中的 `icu_provider 2.3.1`（经 `idna_adapter`）
  要求 rustc 1.88，原声明值不可满足。同时入库 `Cargo.lock` 并新增 `deny.toml`
  （供应链可重现，见组织基线 `R-SEC-009` / `R-DEP-005`）。

## [0.2.0] - 2026-09-23

### 新增

- `TransportError::PoolExhausted { limit }` 专用变体：连接池耗尽时返回语义明确的
  资源临时不可用错误（可退避后重试），文案携带池上限上下文。
- `TransportError::is_retryable()`：统一的可重试 / 永久错误分类入口，供上层重试与
  熔断策略决策；临时状况类（超时、连接关闭、限流、池耗尽、I/O）返回 `true`，
  fail-closed 永久类（载荷过大、协议违规）返回 `false`。

### 修复

- 池耗尽此前被误分类为 `ProtocolViolation`（协议违规类永久错误），误导上层把
  资源临时不可用当永久失败处理（对抗审查 Top10 #3）。

### 破坏性变更

- `TransportError` 增加 `#[non_exhaustive]`：外部 crate 对该枚举的穷尽 `match`
  需补兜底臂。迁移：在 match 末尾加 `_ => …` 分支，或改用 `is_retryable()` 分类。
- `HttpClientPool::checkout_with` / `checkout_lease_with` 在池耗尽时返回
  `PoolExhausted` 而非 `ProtocolViolation`。迁移：原先依赖 `ProtocolViolation`
  识别池耗尽的调用方改为匹配 `PoolExhausted`（池配置校验错误仍为
  `ProtocolViolation`，不受影响）。

## [0.1.1] - 2026-09-22

### 新增

- 特性 002：`tests/tdd_contracts.rs`（覆盖公开接口契约全部 10 个入口的行为契约 +
  TDD-PROBE 变异探测表）、`tests/sdd_spec.rs`（`docs/标准.md` 全部 3 个 `##` 章节的
  可执行断言）、`tests/aidd_boundary.rs`（8 条经复核的 AI 生成对抗 / 边界用例）。

### 变更

- **内部结构改写（公开 API 与可观察契约均不变）**：按 `docs/module-rules.md` §5.5 的手法，
  把两个默认驱动从 `src/lib.rs` 下沉为独立子模块 —— reqwest 驱动 → `src/http.rs`、
  tungstenite 驱动 → `src/ws.rs`。门面 `src/lib.rs` 保留边界类型 / trait / 常量 / 内存 Mock
  与**原有内联测试**；`ReqwestHttpDriver` / `TungsteniteWsConnector` 经 crate 根 `pub use`
  导出，公开路径与 `Debug` 输出均不变。`src/lib.rs` 生产段由 **787 → 403** 行。
  动机：`module-rules` 已是元仓库必需检查，而它审计各仓默认分支，故 `lib.rs` 生产段距
  `MR-STRUCT-007` 的 800 行 ERROR 阈值只剩 13 行时，任一仓的任意改动都可能卡住元仓库的
  全部 PR。属纯搬移，全部 97 项测试与 doctest 结果不变。

## [0.1.0] - 2026-09-21

### 新增

- 从 `xhyper.rs` 抽取为独立 crate，移除对内部 crate `kernel` 的依赖。
- `HttpDriver` 边界：带 method / headers / body 的 typed HTTP 请求，响应按 chunk 流式累计，
  未知长度越界时立即中止。
- `WsConnector` / `WsConnection`：帧级 WebSocket 生命周期边界；tungstenite 在解码与聚合前
  设置入站 frame / message 上限。
- `ReqwestHttpDriver` 与 `TungsteniteWsConnector` 真实驱动，驱动私有类型保持 crate-private。
- `HttpClientPool` / `HttpClientLease` / `PoolConfig`：有界对象池、配置校验与 RAII 租约；
  `try_new` 返回可恢复错误，兼容构造 `new` 对无效配置 fail-fast。
- `TlsConfig` / `TlsMode::{SystemRoots, CustomCa, InsecureDevOnly}`；未接线的 `sni = false`
  被明确拒绝而非静默忽略。
- `ProxyConfig` / `build_reqwest_proxy`，凭据在 `Debug` 中脱敏。
- `MockHttpTransport`：`set_get` / `set_post` 预置响应并实现 `HttpDriver`。
- `parse_retry_after_at`：RFC 9110 `Retry-After` 解析（delay-seconds 与 HTTP-date）。
- `TransportError`：超时、连接关闭（区分 clean）、限流（携带 `retry_after`）、载荷超限、
  协议违背与 I/O。

### 移除

- 已废弃的 legacy `HttpTransport` trait 及其 `MockHttpTransport` 实现。它是 monorepo 内的
  staged compatibility 面，在独立 crate 首版中不再提供；`MockHttpTransport` 仍然可用，
  只需通过 `HttpDriver::execute` 调用。

### 变更

- `ReqwestHttpDriver::execute` 中的 let-chain 改写为等价的嵌套 `if let`，
  使代码可在 edition 2021 下编译。

### 说明

测试全部走 loopback（`127.0.0.1:0`），不访问外网。企业 PKI / mTLS、WS 企业 TLS 与
完整业务 live 均未实现。
