//! TLS 模式与配置（构建 reqwest Client 时消费）。
// [INPUT]: 依赖标准库路径、PEM 字节和 Debug 格式化。
// [OUTPUT]: 提供 TLS 校验模式与客户端配置。
// [POS]: 表达 HTTP 驱动的根证书来源与校验策略。
// [PROTOCOL]: 变更时更新此头部，然后检查 CLAUDE.md

use std::fmt;
use std::path::PathBuf;

/// TLS 校验模式。
#[non_exhaustive]
#[derive(Clone, PartialEq, Eq, Default)]
pub enum TlsMode {
    /// 使用系统根证书（生产默认）。
    #[default]
    SystemRoots,
    /// 自定义 CA 证书文件路径（PEM）。
    CustomCa {
        /// PEM 文件路径。
        path: PathBuf,
    },
    /// 内存中的自定义 CA 证书（PEM）。Debug 仅显示字节数。
    CustomCaPem(Vec<u8>),
    /// **仅开发**：跳过证书校验（危险）。
    InsecureDevOnly,
}

impl fmt::Debug for TlsMode {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::SystemRoots => f.write_str("SystemRoots"),
            Self::CustomCa { path } => f.debug_struct("CustomCa").field("path", path).finish(),
            Self::CustomCaPem(pem) => f
                .debug_struct("CustomCaPem")
                .field("bytes", &pem.len())
                .finish(),
            Self::InsecureDevOnly => f.write_str("InsecureDevOnly"),
        }
    }
}

/// TLS 相关客户端配置。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TlsConfig {
    /// 模式。
    pub mode: TlsMode,
    /// 是否启用 SNI（默认 true）；当前设为 false 会被驱动构造明确拒绝。
    pub sni: bool,
}

impl Default for TlsConfig {
    fn default() -> Self {
        Self::system_roots()
    }
}

impl TlsConfig {
    /// 系统根证书默认。
    #[must_use]
    pub fn system_roots() -> Self {
        Self {
            mode: TlsMode::SystemRoots,
            sni: true,
        }
    }

    /// 自定义 CA。
    #[must_use]
    pub fn custom_ca(path: impl Into<PathBuf>) -> Self {
        Self {
            mode: TlsMode::CustomCa { path: path.into() },
            sni: true,
        }
    }

    /// 从内存提供 PEM CA 证书，可以包含多张证书。构建驱动时解析证书。
    #[must_use]
    pub fn custom_ca_pem(pem: impl Into<Vec<u8>>) -> Self {
        Self {
            mode: TlsMode::CustomCaPem(pem.into()),
            sni: true,
        }
    }

    /// 开发用 insecure。
    #[must_use]
    pub fn insecure_dev_only() -> Self {
        Self {
            mode: TlsMode::InsecureDevOnly,
            sni: true,
        }
    }

    /// 是否为危险 insecure 模式。
    #[must_use]
    pub fn is_insecure(&self) -> bool {
        matches!(self.mode, TlsMode::InsecureDevOnly)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn tls_defaults() {
        let d = TlsConfig::default();
        assert_eq!(d.mode, TlsMode::SystemRoots);
        assert!(d.sni);
        assert!(!d.is_insecure());
        assert!(TlsConfig::system_roots().sni);
        assert!(TlsConfig::insecure_dev_only().is_insecure());
        let ca = TlsConfig::custom_ca("/tmp/ca.pem");
        assert!(matches!(ca.mode, TlsMode::CustomCa { .. }));
    }
}
