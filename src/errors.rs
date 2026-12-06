//! 错误码渲染：下载器对外的失败协议是稳定码前缀，前端按码分支，不依赖文案。
//!
//! 所有错误串统一为 `CODE: message`。新增前缀必须在同一变更里同步
//! 主仓 `docs/development.md`「契约」、主仓 `commands/downloader.rs` 的
//! `DOWNLOAD_METHODS` 注释与前端 `ipc.ts` 的 `IpcErrorCode` / `STABLE_CODES`。

pub const DOWNLOADER_UNAVAILABLE: &str = "DOWNLOADER_UNAVAILABLE";
pub const DOWNLOADER_INVALID_URL: &str = "DOWNLOADER_INVALID_URL";
pub const DOWNLOADER_INVALID_PATH: &str = "DOWNLOADER_INVALID_PATH";
pub const DOWNLOADER_INVALID_PARAMS: &str = "DOWNLOADER_INVALID_PARAMS";
pub const DOWNLOADER_NETWORK: &str = "DOWNLOADER_NETWORK";
pub const DOWNLOADER_SERVER: &str = "DOWNLOADER_SERVER";
pub const DOWNLOADER_IO: &str = "DOWNLOADER_IO";
pub const DOWNLOADER_TASK_NOT_FOUND: &str = "DOWNLOADER_TASK_NOT_FOUND";
pub const DOWNLOADER_TARGET_EXISTS: &str = "DOWNLOADER_TARGET_EXISTS";
pub const DOWNLOADER_CHECKSUM_MISMATCH: &str = "DOWNLOADER_CHECKSUM_MISMATCH";
pub const DOWNLOADER_CANCELLED: &str = "DOWNLOADER_CANCELLED";
pub const DOWNLOADER_INTERNAL: &str = "DOWNLOADER_INTERNAL";
pub const METHOD_NOT_FOUND: &str = "METHOD_NOT_FOUND";

/// 结构化失败：`code` 是稳定前缀，`message` 是给人看的上下文。
#[derive(Debug, Clone)]
pub struct DownloaderError {
    pub code: &'static str,
    pub message: String,
}

impl DownloaderError {
    pub fn new(code: &'static str, message: impl Into<String>) -> Self {
        Self {
            code,
            message: message.into(),
        }
    }

    /// 渲染成 IPC 错误串。前端 `ipc.ts` 的 `parseHostError` 按冒号剥出 code。
    pub fn render(&self) -> String {
        format!("{}: {}", self.code, self.message)
    }

    /// 是否属于可重试的瞬时网络失败。退避重试只认这一类，服务器与校验错误立即上抛。
    pub fn is_retryable(&self) -> bool {
        self.code == DOWNLOADER_NETWORK
    }
}

pub fn invalid_url(message: impl Into<String>) -> DownloaderError {
    DownloaderError::new(DOWNLOADER_INVALID_URL, message)
}

pub fn invalid_path(message: impl Into<String>) -> DownloaderError {
    DownloaderError::new(DOWNLOADER_INVALID_PATH, message)
}

pub fn invalid_params(message: impl Into<String>) -> DownloaderError {
    DownloaderError::new(DOWNLOADER_INVALID_PARAMS, message)
}

pub fn network(message: impl Into<String>) -> DownloaderError {
    DownloaderError::new(DOWNLOADER_NETWORK, message)
}

pub fn server(message: impl Into<String>) -> DownloaderError {
    DownloaderError::new(DOWNLOADER_SERVER, message)
}

pub fn io(message: impl Into<String>) -> DownloaderError {
    DownloaderError::new(DOWNLOADER_IO, message)
}

pub fn task_not_found(task_id: &str) -> DownloaderError {
    DownloaderError::new(
        DOWNLOADER_TASK_NOT_FOUND,
        format!("找不到下载任务「{task_id}」"),
    )
}

pub fn target_exists(target: &str) -> DownloaderError {
    DownloaderError::new(
        DOWNLOADER_TARGET_EXISTS,
        format!("目标文件已存在：{target}"),
    )
}

pub fn checksum_mismatch(message: impl Into<String>) -> DownloaderError {
    DownloaderError::new(DOWNLOADER_CHECKSUM_MISMATCH, message)
}

pub fn cancelled() -> DownloaderError {
    DownloaderError::new(DOWNLOADER_CANCELLED, "任务已取消")
}

pub fn internal(message: impl Into<String>) -> DownloaderError {
    DownloaderError::new(DOWNLOADER_INTERNAL, message)
}

pub fn method_not_found(method: &str) -> DownloaderError {
    DownloaderError::new(METHOD_NOT_FOUND, format!("未知下载器方法：{method}"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn render_is_code_colon_message() {
        let error = network("连接被重置");
        assert_eq!(error.render(), "DOWNLOADER_NETWORK: 连接被重置");
        assert_eq!(error.code, DOWNLOADER_NETWORK);
    }

    #[test]
    fn only_network_is_retryable() {
        assert!(network("x").is_retryable());
        assert!(!server("HTTP 500").is_retryable());
        assert!(!io("磁盘满").is_retryable());
        assert!(!cancelled().is_retryable());
        assert!(!checksum_mismatch("x").is_retryable());
    }
}
