//! 断点信息与落盘：`.part`（部分文件）随机偏移写、`.meta.json`（元数据）、原子改名、SHA-256。
//!
//! 布局：`<data_directory>/downloads/<task_id>.part` 与 `<task_id>.meta.json`。
//! 完成时同盘 `rename` 成目标路径：同盘重命名是原子操作，读者不会看到半个文件。
//! 取消/暂停保留 `.part` 与 `.meta.json`，`resume` 按 `written` 续写。

use std::fmt::Write;
use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use tokio::io::{AsyncReadExt, AsyncSeekExt, AsyncWriteExt};

use crate::errors::{self, DownloaderError};
use crate::plan::SegmentProgress;

/// 持久化元数据：恢复续传所需的全部信息。
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DownloadMeta {
    pub task_id: String,
    pub url: String,
    pub target_path: String,
    pub total_bytes: u64,
    pub etag: Option<String>,
    /// `.part` 里的字节是否按 `segments` 的偏移分段写入。顺序降级时为 false，
    /// `resume` 遇到服务器开始支持 Range 时按新边界重新规划。
    #[serde(default)]
    pub segmented: bool,
    pub segments: Vec<SegmentProgress>,
    pub sha256_expected: Option<String>,
}

pub fn downloads_dir(data_directory: &str) -> PathBuf {
    Path::new(data_directory).join("downloads")
}

pub fn part_path(data_directory: &str, task_id: &str) -> PathBuf {
    downloads_dir(data_directory).join(format!("{task_id}.part"))
}

pub fn meta_path(data_directory: &str, task_id: &str) -> PathBuf {
    downloads_dir(data_directory).join(format!("{task_id}.meta.json"))
}

/// 确保 `downloads/` 存在；父目录不存在时属宿主数据目录未初始化，报 `DOWNLOADER_IO`。
pub async fn ensure_dir(data_directory: &str) -> Result<(), DownloaderError> {
    tokio::fs::create_dir_all(downloads_dir(data_directory))
        .await
        .map_err(|e| errors::io(format!("创建下载目录失败：{e}")))
}

/// 预分配 `.part` 到总长：随机偏移写要求文件先有长度，否则段间空洞由稀疏文件语义补齐。
///
/// 已存在且长度一致时原样保留：续传要接着已写字节继续，重新 `create` 会把 `.part`
/// 截断成 0，断点信息随之失效。长度不符说明文件损坏，才重建。
pub async fn ensure_part(path: &Path, total_bytes: u64) -> Result<(), DownloaderError> {
    if let Ok(metadata) = tokio::fs::metadata(path).await {
        if metadata.len() == total_bytes {
            return Ok(());
        }
    }
    let file = tokio::fs::File::create(path)
        .await
        .map_err(|e| errors::io(format!("创建 .part 失败：{e}")))?;
    file.set_len(total_bytes)
        .await
        .map_err(|e| errors::io(format!("预分配 .part 失败：{e}")))
}

/// 单段顺序写入器：每段独占一个已打开的文件句柄，打开时定位到该段起始偏移。
///
/// 分段下载的段区间互不相交，各自持有独立句柄顺序写，段间无需加锁；断点续传时
/// 起始偏移 = 该段已写字节数之后的位置，重试也从当前偏移继续，不重头写。
/// 避免「每个数据块都重新开文件」的 syscall（系统调用）开销。
pub struct SegmentWriter {
    file: tokio::fs::File,
    offset: u64,
}

impl SegmentWriter {
    /// 打开文件并定位到 `start_offset`；文件已由 `allocate_part` 预分配到总长。
    pub async fn open(path: &Path, start_offset: u64) -> Result<Self, DownloaderError> {
        let mut file = tokio::fs::OpenOptions::new()
            .write(true)
            .open(path)
            .await
            .map_err(|e| errors::io(format!("打开 .part 失败：{e}")))?;
        file.seek(std::io::SeekFrom::Start(start_offset))
            .await
            .map_err(|e| errors::io(format!("定位 .part 失败：{e}")))?;
        Ok(Self {
            file,
            offset: start_offset,
        })
    }

    /// 顺序写入一个数据块并推进偏移。调用方保证块长不越过该段末尾。
    pub async fn write_chunk(&mut self, bytes: &[u8]) -> Result<(), DownloaderError> {
        self.file
            .write_all(bytes)
            .await
            .map_err(|e| errors::io(format!("写入 .part 失败：{e}")))?;
        self.offset += bytes.len() as u64;
        Ok(())
    }

    pub async fn flush(&mut self) -> Result<(), DownloaderError> {
        self.file
            .flush()
            .await
            .map_err(|e| errors::io(format!("刷新 .part 失败：{e}")))
    }

    pub fn offset(&self) -> u64 {
        self.offset
    }
}

/// 顺序追加写（服务器不支持 Range 时的降级路径）。
pub async fn append_part(path: &Path, bytes: &[u8]) -> Result<u64, DownloaderError> {
    let mut file = tokio::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(path)
        .await
        .map_err(|e| errors::io(format!("打开 .part 失败：{e}")))?;
    file.write_all(bytes)
        .await
        .map_err(|e| errors::io(format!("写入 .part 失败：{e}")))?;
    file.flush()
        .await
        .map_err(|e| errors::io(format!("刷新 .part 失败：{e}")))?;
    Ok(bytes.len() as u64)
}

pub async fn save_meta(data_directory: &str, meta: &DownloadMeta) -> Result<(), DownloaderError> {
    ensure_dir(data_directory).await?;
    let path = meta_path(data_directory, &meta.task_id);
    // 先写临时文件再 rename：元数据本身也要原子，避免断电留下半截 JSON。
    let temp = path.with_extension("tmp");
    let body =
        serde_json::to_vec(meta).map_err(|e| errors::internal(format!("序列化元数据失败：{e}")))?;
    tokio::fs::write(&temp, body)
        .await
        .map_err(|e| errors::io(format!("写元数据失败：{e}")))?;
    tokio::fs::rename(&temp, &path)
        .await
        .map_err(|e| errors::io(format!("落盘元数据失败：{e}")))
}

pub async fn load_meta(
    data_directory: &str,
    task_id: &str,
) -> Result<Option<DownloadMeta>, DownloaderError> {
    let path = meta_path(data_directory, task_id);
    match tokio::fs::read(&path).await {
        Ok(bytes) => serde_json::from_slice(&bytes)
            .map(Some)
            .map_err(|e| errors::io(format!("元数据损坏：{e}"))),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(e) => Err(errors::io(format!("读元数据失败：{e}"))),
    }
}

pub async fn remove_meta(data_directory: &str, task_id: &str) -> Result<(), DownloaderError> {
    let path = meta_path(data_directory, task_id);
    match tokio::fs::remove_file(&path).await {
        Ok(()) => Ok(()),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(e) => Err(errors::io(format!("删除元数据失败：{e}"))),
    }
}

/// 同盘原子改名 `.part` → 目标；目标已存在且 `overwrite=false` 时先拒绝，避免覆盖用户文件。
pub async fn finalize(part: &Path, target: &Path, overwrite: bool) -> Result<(), DownloaderError> {
    if !overwrite && target.exists() {
        return Err(errors::target_exists(&target.to_string_lossy()));
    }
    if let Some(parent) = target.parent() {
        tokio::fs::create_dir_all(parent)
            .await
            .map_err(|e| errors::io(format!("创建目标目录失败：{e}")))?;
    }
    // 跨盘 rename 会失败：下载目录固定在应用数据盘，目标可在任意盘；此时退化为复制。
    match tokio::fs::rename(part, target).await {
        Ok(()) => Ok(()),
        Err(rename_error) => match tokio::fs::copy(part, target).await {
            Ok(_) => {
                let _ = tokio::fs::remove_file(part).await;
                Ok(())
            }
            Err(copy_error) => Err(errors::io(format!(
                "落盘失败：rename {rename_error}，copy {copy_error}"
            ))),
        },
    }
}

/// 流式计算文件 SHA-256（摘要校验）：分块读，避免整文件进内存。
pub async fn sha256_file(path: &Path) -> Result<String, DownloaderError> {
    let mut file = tokio::fs::File::open(path)
        .await
        .map_err(|e| errors::io(format!("打开文件做校验失败：{e}")))?;
    let mut hasher = Sha256::new();
    let mut buffer = vec![0u8; 256 * 1024];
    loop {
        let read = file
            .read(&mut buffer)
            .await
            .map_err(|e| errors::io(format!("读文件做校验失败：{e}")))?;
        if read == 0 {
            break;
        }
        hasher.update(&buffer[..read]);
    }
    let digest = hasher.finalize();
    let mut hex = String::with_capacity(64);
    for byte in digest {
        let _ = write!(hex, "{byte:02x}");
    }
    Ok(hex)
}

/// 校验期望摘要：大小写不敏感；不匹配返回 `DOWNLOADER_CHECKSUM_MISMATCH`。
pub fn verify_checksum(actual: &str, expected: &str) -> Result<(), DownloaderError> {
    if actual.eq_ignore_ascii_case(expected.trim()) {
        Ok(())
    } else {
        Err(errors::checksum_mismatch(format!(
            "SHA-256 不符：期望 {expected}，实际 {actual}"
        )))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn temp_dir() -> tempfile::TempDir {
        tempfile::tempdir().expect("建临时目录")
    }

    #[tokio::test]
    async fn segment_writers_write_non_overlapping_offsets() {
        let dir = temp_dir();
        let part = dir.path().join("a.part");
        ensure_part(&part, 16).await.unwrap();
        let mut first = SegmentWriter::open(&part, 0).await.unwrap();
        first.write_chunk(b"AAAA").await.unwrap();
        first.flush().await.unwrap();
        assert_eq!(first.offset(), 4);
        let mut second = SegmentWriter::open(&part, 8).await.unwrap();
        second.write_chunk(b"BBBB").await.unwrap();
        second.flush().await.unwrap();
        assert_eq!(second.offset(), 12);
        let body = tokio::fs::read(&part).await.unwrap();
        assert_eq!(&body[0..4], b"AAAA");
        assert_eq!(&body[4..8], &[0, 0, 0, 0]);
        assert_eq!(&body[8..12], b"BBBB");
        assert_eq!(body.len(), 16);
    }

    #[tokio::test]
    async fn append_part_grows_sequentially() {
        let dir = temp_dir();
        let part = dir.path().join("a.part");
        assert_eq!(append_part(&part, b"abc").await.unwrap(), 3);
        assert_eq!(append_part(&part, b"de").await.unwrap(), 2);
        assert_eq!(tokio::fs::read(&part).await.unwrap(), b"abcde");
    }

    #[tokio::test]
    async fn meta_roundtrip_and_missing() {
        let dir = temp_dir();
        let base = dir.path().to_string_lossy().into_owned();
        assert!(load_meta(&base, "nope").await.unwrap().is_none());
        let meta = DownloadMeta {
            task_id: "t1".into(),
            url: "https://example.com/a".into(),
            target_path: "C:/x/a.bin".into(),
            total_bytes: 100,
            etag: Some("\"v1\"".into()),
            segmented: true,
            segments: vec![SegmentProgress {
                start: 0,
                end: 99,
                written: 40,
            }],
            sha256_expected: None,
        };
        save_meta(&base, &meta).await.unwrap();
        let loaded = load_meta(&base, "t1").await.unwrap().unwrap();
        assert_eq!(loaded.total_bytes, 100);
        assert_eq!(loaded.segments[0].written, 40);
        remove_meta(&base, "t1").await.unwrap();
        assert!(load_meta(&base, "t1").await.unwrap().is_none());
    }

    #[tokio::test]
    async fn finalize_refuses_existing_target_without_overwrite() {
        let dir = temp_dir();
        let part = dir.path().join("a.part");
        let target = dir.path().join("a.bin");
        tokio::fs::write(&part, b"data").await.unwrap();
        tokio::fs::write(&target, b"old").await.unwrap();
        let error = finalize(&part, &target, false).await.unwrap_err();
        assert_eq!(error.code, errors::DOWNLOADER_TARGET_EXISTS);
        assert_eq!(tokio::fs::read(&target).await.unwrap(), b"old");
    }

    #[tokio::test]
    async fn finalize_overwrites_when_allowed() {
        let dir = temp_dir();
        let part = dir.path().join("a.part");
        let target = dir.path().join("a.bin");
        tokio::fs::write(&part, b"new").await.unwrap();
        tokio::fs::write(&target, b"old").await.unwrap();
        finalize(&part, &target, true).await.unwrap();
        assert_eq!(tokio::fs::read(&target).await.unwrap(), b"new");
        assert!(!part.exists());
    }

    #[tokio::test]
    async fn sha256_and_verify() {
        let dir = temp_dir();
        let file = dir.path().join("a.bin");
        tokio::fs::write(&file, b"abc").await.unwrap();
        let digest = sha256_file(&file).await.unwrap();
        assert_eq!(
            digest,
            "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
        );
        assert!(verify_checksum(&digest, &digest.to_uppercase()).is_ok());
        assert_eq!(
            verify_checksum(&digest, "deadbeef").unwrap_err().code,
            errors::DOWNLOADER_CHECKSUM_MISMATCH
        );
    }
}
