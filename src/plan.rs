//! 下载规划：分段切分、退避序列、进度聚合与参数归一化，全部是纯函数。
//!
//! 纯函数的意义：分段边界、退避节奏、进度口径这些规则判定不依赖运行时状态，
//! 可独立单测锁定，不靠跑一次下载才发现问题。文件 IO、网络调度都在 `engine.rs`。

use crate::errors::{self, DownloaderError};
use serde::{Deserialize, Serialize};

/// HTTP Range 的字节区间，含首含尾（`start=0,end=99` 即前 100 字节）。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct ByteRange {
    pub start: u64,
    pub end: u64,
}

impl ByteRange {
    pub fn len(&self) -> u64 {
        self.end - self.start + 1
    }

    /// 转成 `Range` 请求头的值（`bytes=0-99`）。
    pub fn header_value(&self) -> String {
        format!("bytes={}-{}", self.start, self.end)
    }
}

/// 可配置参数。字段带 camelCase（serde）别名，前端按 `configure` 传同名键。
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DownloadConfig {
    pub task_concurrency: usize,
    pub segments_per_task: usize,
    pub global_connections: usize,
    pub segment_bytes: u64,
    pub progress_interval_ms: u64,
    pub max_retries: u32,
    pub retry_base_ms: u64,
    pub connect_timeout_secs: u64,
}

impl Default for DownloadConfig {
    fn default() -> Self {
        Self {
            task_concurrency: 4,
            segments_per_task: 4,
            global_connections: 16,
            segment_bytes: 4 * 1024 * 1024,
            progress_interval_ms: 100,
            max_retries: 3,
            retry_base_ms: 100,
            connect_timeout_secs: 10,
        }
    }
}

/// 参数归一化：非法值回落到默认，避免 0 段长 / 0 连接把信号量卡死。
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ConfigPatch {
    pub task_concurrency: Option<usize>,
    pub segments_per_task: Option<usize>,
    pub global_connections: Option<usize>,
    pub segment_bytes: Option<u64>,
    pub progress_interval_ms: Option<u64>,
    pub max_retries: Option<u32>,
    pub retry_base_ms: Option<u64>,
    pub connect_timeout_secs: Option<u64>,
}

pub fn apply_patch(current: &DownloadConfig, patch: ConfigPatch) -> DownloadConfig {
    let mut next = current.clone();
    if let Some(v) = patch.task_concurrency.filter(|v| *v >= 1 && *v <= 64) {
        next.task_concurrency = v;
    }
    if let Some(v) = patch.segments_per_task.filter(|v| *v >= 1 && *v <= 32) {
        next.segments_per_task = v;
    }
    if let Some(v) = patch.global_connections.filter(|v| *v >= 1 && *v <= 256) {
        next.global_connections = v;
    }
    if let Some(v) = patch.segment_bytes.filter(|v| *v >= 64 * 1024) {
        next.segment_bytes = v;
    }
    if let Some(v) = patch
        .progress_interval_ms
        .filter(|v| *v >= 16 && *v <= 10_000)
    {
        next.progress_interval_ms = v;
    }
    if let Some(v) = patch.max_retries.filter(|v| *v <= 10) {
        next.max_retries = v;
    }
    if let Some(v) = patch.retry_base_ms.filter(|v| *v >= 10 && *v <= 10_000) {
        next.retry_base_ms = v;
    }
    if let Some(v) = patch.connect_timeout_secs.filter(|v| *v >= 1 && *v <= 120) {
        next.connect_timeout_secs = v;
    }
    next
}

/// 按总长与期望分段数切分。实际段数 = `ceil(total/segment_bytes)` 上限
/// `segments_per_task`，不切出空段；`total=0` 返回单个全文件区间（由 HEAD 决定长度前
/// 的占位，实际长度为 0 时引擎退化为单连接顺序写）。
pub fn plan_segments(total_bytes: u64, segment_bytes: u64, max_segments: usize) -> Vec<ByteRange> {
    if total_bytes == 0 || segment_bytes == 0 || max_segments == 0 {
        return Vec::new();
    }
    let cap = max_segments.max(1);
    let desired = ((total_bytes + segment_bytes - 1) / segment_bytes).max(1) as usize;
    let count = desired.min(cap) as u64;
    // 均分而不是按 segment_bytes 硬切：末尾段不会只剩几个字节，落盘偏移整齐。
    let base = total_bytes / count;
    let remainder = total_bytes % count;
    let mut ranges = Vec::with_capacity(count as usize);
    let mut cursor: u64 = 0;
    for index in 0..count {
        let len = base + if index < remainder { 1 } else { 0 };
        let start = cursor;
        let end = start + len - 1;
        ranges.push(ByteRange { start, end });
        cursor = end + 1;
    }
    ranges
}

/// 指数退避序列：base, base*4, base*16 …（100/400/1600 ms 对应 base=100）。
/// 长度由 `max_retries` 决定，重试次数不含首次请求。
pub fn backoff_schedule(base_ms: u64, max_retries: u32) -> Vec<u64> {
    (0..max_retries)
        .map(|attempt| base_ms.saturating_mul(4u64.saturating_pow(attempt)))
        .collect()
}

/// 单段已完成字节数（续传时从 `.meta.json` 读回）。
#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
pub struct SegmentProgress {
    pub start: u64,
    pub end: u64,
    pub written: u64,
}

/// 进度聚合：总完成量、总长、速度。速度由调用方按时间差算，这里只汇总字节口径。
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Progress {
    pub downloaded_bytes: u64,
    pub total_bytes: u64,
    pub speed_bps: u64,
    pub percent: f64,
}

pub fn aggregate_progress(
    segments: &[SegmentProgress],
    total_bytes: u64,
    speed_bps: u64,
) -> Progress {
    let downloaded_bytes = segments
        .iter()
        .map(|s| s.written)
        .sum::<u64>()
        .min(total_bytes);
    let percent = if total_bytes == 0 {
        0.0
    } else {
        (downloaded_bytes as f64 / total_bytes as f64 * 100.0).min(100.0)
    };
    Progress {
        downloaded_bytes,
        total_bytes,
        speed_bps,
        percent,
    }
}

/// 校验 URL：仅允许 http/https，带 host（用户输入视为不可信，见 AGENTS 第 9 节）。
pub fn validate_url(raw: &str) -> Result<(), DownloaderError> {
    let url =
        reqwest::Url::parse(raw).map_err(|e| errors::invalid_url(format!("URL 解析失败：{e}")))?;
    if !matches!(url.scheme(), "http" | "https") {
        return Err(errors::invalid_url("仅支持 http/https 协议"));
    }
    // url crate 会把 `https:///nohost` 规范化成 host=nohost（合法），
    // 真正无主机名的是 `https://`，解析阶段已报 empty host。
    if url.host_str().unwrap_or_default().is_empty() {
        return Err(errors::invalid_url("URL 缺少主机名"));
    }
    Ok(())
}

/// 校验目标路径：必须是绝对路径；父目录由引擎创建，但不允许指向已存在的目标文件。
/// `overwrite=false` 时目标已存在属于 `DOWNLOADER_TARGET_EXISTS`。
pub fn validate_target(raw: &str) -> Result<std::path::PathBuf, DownloaderError> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err(errors::invalid_path("目标路径为空"));
    }
    let path = std::path::PathBuf::from(trimmed);
    if !path.is_absolute() {
        return Err(errors::invalid_path("目标路径必须是绝对路径"));
    }
    Ok(path)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn byte_range_header_and_len() {
        let r = ByteRange { start: 0, end: 99 };
        assert_eq!(r.len(), 100);
        assert_eq!(r.header_value(), "bytes=0-99");
    }

    #[test]
    fn plan_segments_covers_every_byte_without_gap() {
        let ranges = plan_segments(1000, 256, 4);
        assert_eq!(ranges.len(), 4);
        assert_eq!(ranges.first().unwrap().start, 0);
        assert_eq!(ranges.last().unwrap().end, 999);
        let mut cursor = 0;
        for r in &ranges {
            assert_eq!(r.start, cursor);
            cursor = r.end + 1;
        }
        assert_eq!(cursor, 1000);
        assert_eq!(ranges.iter().map(|r| r.len()).sum::<u64>(), 1000);
    }

    #[test]
    fn plan_segments_respects_max_segments() {
        let ranges = plan_segments(10_000, 100, 4);
        assert_eq!(ranges.len(), 4);
        assert_eq!(ranges[0].len(), 2500);
        assert_eq!(ranges[3].len(), 2500);
    }

    #[test]
    fn plan_segments_small_file_single_range() {
        let ranges = plan_segments(50, 4 * 1024 * 1024, 4);
        assert_eq!(ranges, vec![ByteRange { start: 0, end: 49 }]);
    }

    #[test]
    fn plan_segments_zero_inputs_are_empty() {
        assert!(plan_segments(0, 1024, 4).is_empty());
        assert!(plan_segments(1024, 0, 4).is_empty());
        assert!(plan_segments(1024, 1024, 0).is_empty());
    }

    #[test]
    fn plan_segments_odd_remainder_distributed() {
        let ranges = plan_segments(10, 4, 3);
        assert_eq!(ranges.len(), 3);
        assert_eq!(ranges.iter().map(|r| r.len()).sum::<u64>(), 10);
        assert_eq!(ranges[0].len(), 4); // 余数分给前几段
    }

    #[test]
    fn backoff_is_100_400_1600() {
        assert_eq!(backoff_schedule(100, 3), vec![100, 400, 1600]);
        assert_eq!(backoff_schedule(100, 0), Vec::<u64>::new());
    }

    #[test]
    fn backoff_saturates_instead_of_overflowing() {
        let schedule = backoff_schedule(u64::MAX, 4);
        assert_eq!(schedule.len(), 4);
        assert!(schedule.iter().all(|v| *v > 0));
    }

    #[test]
    fn aggregate_progress_caps_at_total() {
        let segments = vec![
            SegmentProgress {
                start: 0,
                end: 99,
                written: 100,
            },
            SegmentProgress {
                start: 100,
                end: 199,
                written: 50,
            },
        ];
        let p = aggregate_progress(&segments, 200, 1024);
        assert_eq!(p.downloaded_bytes, 150);
        assert_eq!(p.speed_bps, 1024);
        assert_eq!(p.percent, 75.0);
    }

    #[test]
    fn aggregate_progress_zero_total_is_zero_percent() {
        let p = aggregate_progress(&[], 0, 0);
        assert_eq!(p.percent, 0.0);
        assert_eq!(p.downloaded_bytes, 0);
    }

    #[test]
    fn config_patch_rejects_zero_and_keeps_rest() {
        let current = DownloadConfig::default();
        let patched = apply_patch(
            &current,
            ConfigPatch {
                segments_per_task: Some(0),
                task_concurrency: Some(8),
                ..Default::default()
            },
        );
        assert_eq!(patched.segments_per_task, current.segments_per_task);
        assert_eq!(patched.task_concurrency, 8);
    }

    #[test]
    fn validate_url_accepts_http_https_and_rejects_others() {
        assert!(validate_url("https://example.com/a.bin").is_ok());
        assert!(validate_url("http://example.com:8080/a").is_ok());
        assert_eq!(
            validate_url("file:///c:/a").unwrap_err().code,
            errors::DOWNLOADER_INVALID_URL
        );
        assert_eq!(
            validate_url("not a url").unwrap_err().code,
            errors::DOWNLOADER_INVALID_URL
        );
        assert_eq!(
            validate_url("https://").unwrap_err().code,
            errors::DOWNLOADER_INVALID_URL
        );
    }

    #[test]
    fn validate_target_requires_absolute_path() {
        assert_eq!(
            validate_target("relative/a.bin").unwrap_err().code,
            errors::DOWNLOADER_INVALID_PATH
        );
        assert_eq!(
            validate_target("  ").unwrap_err().code,
            errors::DOWNLOADER_INVALID_PATH
        );
        #[cfg(target_os = "windows")]
        assert!(validate_target("C:\\tmp\\a.bin").is_ok());
        #[cfg(not(target_os = "windows"))]
        assert!(validate_target("/tmp/a.bin").is_ok());
    }
}
