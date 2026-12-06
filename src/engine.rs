//! 异步下载引擎：任务表、HTTP 探测、分段调度、断点续传、进度节流与生命周期。
//!
//! 并发模型（高性能的落点）：
//! - 任务级并发由 `task_gate`（`task_concurrency`）控制；连接级并发由
//!   `connection_gate`（`global_connections`）控制，多任务不会同时打满连接；
//! - 单任务按 `plan::plan_segments` 切成互不相交的字节区间，每段一个
//!   `tokio::spawn`，各自独占 `SegmentWriter`（独立文件句柄 + 顺序写），段间无锁；
//! - 磁盘写走 tokio 文件线程池，不卡住网络 reactor；
//! - 进度事件按 `progress_interval_ms` 节流，由独立任务发，完成时补一次 100%。
//!
//! 暂停 / 取消是「停掉在途请求 + 回填断点」：信号由 `Task.signal`（`Notify`）即时
//! 打断 `send()` 与 `chunk()`，各段把已写字节写回 `.meta.json` 后退出，`resume`
//! 按持久化的分段边界重新发 Range 请求续写。暂停中的任务释放任务槽与连接许可。
//!
//! 降级：服务器不支持 `Accept-Ranges` 或 HEAD/GET 拿不到总长时，退化为单连接
//! 顺序写；这条路径拿不到 Range，续传从头开始（`resume` 会重新探测）。

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, RwLock};
use std::time::{Duration, Instant};

use serde::{Deserialize, Serialize};
use tokio::sync::{Mutex, Notify, RwLock as AsyncRwLock};

use crate::errors::{self, DownloaderError};
use crate::events::{
    self, CompletedEvent, EventSink, FailedEvent, ProgressEvent, StateEvent, TaskSnapshot,
    TaskState,
};
use crate::plan::{
    self, aggregate_progress, backoff_schedule, plan_segments, validate_target, validate_url,
    ByteRange, ConfigPatch, DownloadConfig, SegmentProgress,
};
use crate::store::{
    ensure_part, finalize, load_meta, part_path, remove_meta, save_meta, sha256_file,
    verify_checksum, DownloadMeta, SegmentWriter,
};

/// 入队参数。前端 `downloader_invoke("enqueue", payload)` 传同名字段（camelCase）。
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct EnqueueRequest {
    pub url: String,
    pub target_path: String,
    pub task_id: Option<String>,
    pub sha256: Option<String>,
    pub overwrite: Option<bool>,
}

// ---------- 动态并发闸门 ----------

/// 并发上限闸门：`configure` 改上限后立即生效，在途任务照常完成，等待者按新上限放行。
///
/// `tokio::sync::Semaphore` 的许可数只能增加，下调上限要等任务归还许可，这里自己维护
/// `active` 计数：`std::sync::Mutex` 让 `GatePermit::drop` 能同步扣减，`Notify` 唤醒等待者。
struct Gate {
    state: std::sync::Mutex<GateState>,
    notify: Notify,
}

struct GateState {
    limit: usize,
    active: usize,
}

impl Gate {
    fn new(limit: usize) -> Arc<Self> {
        Arc::new(Self {
            state: std::sync::Mutex::new(GateState {
                limit: limit.max(1),
                active: 0,
            }),
            notify: Notify::new(),
        })
    }

    async fn acquire(self: &Arc<Self>) -> GatePermit {
        loop {
            let notified = self.notify.notified();
            tokio::pin!(notified);
            // 先登记再判定：登记后到 await 之间到达的通知会留住，不会丢唤醒。
            notified.as_mut().enable();
            {
                let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
                if state.active < state.limit {
                    state.active += 1;
                    return GatePermit { gate: self.clone() };
                }
            }
            notified.await;
        }
    }

    fn set_limit(&self, limit: usize) {
        self.state.lock().unwrap_or_else(|e| e.into_inner()).limit = limit.max(1);
        // 上限提高时唤醒等待者重新判定；下调时等许可自然归还即可。
        self.notify.notify_waiters();
    }
}

struct GatePermit {
    gate: Arc<Gate>,
}

impl Drop for GatePermit {
    fn drop(&mut self) {
        {
            let mut state = self.gate.state.lock().unwrap_or_else(|e| e.into_inner());
            state.active -= 1;
        }
        self.gate.notify.notify_waiters();
    }
}

// ---------- 任务与终止原因 ----------

/// 任务运行期状态。字段小、读写都在锁内同步完成，用 `std::sync::RwLock` 足够。
struct TaskRuntime {
    state: TaskState,
    code: Option<String>,
    message: Option<String>,
}

/// 单个任务。`status` / `list` 与后台运行实例共享同一份 `Arc<Task>`。
struct Task {
    task_id: String,
    url: String,
    target_path: String,
    total_bytes: u64,
    overwrite: bool,
    downloaded_bytes: AtomicU64,
    speed_bps: AtomicU64,
    runtime: RwLock<TaskRuntime>,
    cancel: AtomicBool,
    paused: AtomicBool,
    /// 某段失败后通知兄弟段立即停，避免其余段继续写盘或占连接。
    aborting: AtomicBool,
    removed: AtomicBool,
    signal: Notify,
    /// 保护「同一任务只有一个运行实例」：`resume` 先等旧实例退出再起新的。
    runner: Arc<Mutex<()>>,
}

impl Task {
    fn snapshot(&self) -> TaskSnapshot {
        let downloaded = self.downloaded_bytes.load(Ordering::Relaxed);
        let total = self.total_bytes;
        let percent = if total == 0 {
            0.0
        } else {
            (downloaded as f64 / total as f64 * 100.0).min(100.0)
        };
        let runtime = self.runtime.read().unwrap_or_else(|e| e.into_inner());
        TaskSnapshot {
            task_id: self.task_id.clone(),
            url: self.url.clone(),
            target_path: self.target_path.clone(),
            state: runtime.state,
            downloaded_bytes: downloaded,
            total_bytes: total,
            speed_bps: self.speed_bps.load(Ordering::Relaxed),
            percent,
            code: runtime.code.clone(),
            message: runtime.message.clone(),
        }
    }
}

/// 任务级终止原因。暂停 / 取消是控制流，不上报 `downloader.failed`。
enum RunFailure {
    Paused,
    Cancelled,
    Failed(DownloaderError),
}

/// 单段终止原因。`AbortedBySibling` 的原始错误由先失败的那一段持有。
enum SegmentStop {
    Paused,
    Cancelled,
    AbortedBySibling,
    Failed(DownloaderError),
}

/// 响应体消费结果。`Incomplete` 表示服务器提前断开，可按退避重试。
enum StreamEnd {
    Complete,
    Incomplete(DownloaderError),
    Stop(SegmentStop),
    Failed(DownloaderError),
}

fn check_stop(task: &Task) -> Option<SegmentStop> {
    if task.cancel.load(Ordering::Relaxed) {
        return Some(SegmentStop::Cancelled);
    }
    if task.paused.load(Ordering::Relaxed) {
        return Some(SegmentStop::Paused);
    }
    if task.aborting.load(Ordering::Relaxed) {
        return Some(SegmentStop::AbortedBySibling);
    }
    None
}

fn stop_to_failure(stop: SegmentStop) -> RunFailure {
    match stop {
        SegmentStop::Cancelled => RunFailure::Cancelled,
        SegmentStop::Paused => RunFailure::Paused,
        SegmentStop::Failed(error) => RunFailure::Failed(error),
        SegmentStop::AbortedBySibling => {
            RunFailure::Failed(errors::internal("分段全部中止，缺少原始错误"))
        }
    }
}

// ---------- 引擎 ----------

/// 下载引擎：进程内单例（对齐账户模块的 `service()` 单例约定）。
///
/// 构造即返回 `Arc<Self>`：后台任务靠 `Arc` 脱离 `&self` 生命周期，`configure`
/// 改的闸门、HTTP 客户端、配置对在途任务即时可见。`EventSink` 由宿主注入
/// （Tauri 的 `AppHandle::emit`），独立仓测试用收集器或空槽。
pub struct DownloadEngine {
    config: AsyncRwLock<DownloadConfig>,
    http: AsyncRwLock<reqwest::Client>,
    tasks: Mutex<HashMap<String, Arc<Task>>>,
    task_gate: Arc<Gate>,
    connection_gate: Arc<Gate>,
    sink: Arc<dyn EventSink>,
    data_directory: String,
    next_id: AtomicU64,
}

impl DownloadEngine {
    /// 建引擎。`sink` 为 `None` 时事件静默丢弃（仅用于纯逻辑测试）。
    pub fn new(data_directory: &str, sink: Option<Arc<dyn EventSink>>) -> Arc<Self> {
        let config = DownloadConfig::default();
        Arc::new(Self {
            task_gate: Gate::new(config.task_concurrency),
            connection_gate: Gate::new(config.global_connections),
            http: AsyncRwLock::new(build_client(config.connect_timeout_secs)),
            sink: sink.unwrap_or_else(|| Arc::new(NullSink)),
            data_directory: data_directory.to_string(),
            config: AsyncRwLock::new(config),
            tasks: Mutex::new(HashMap::new()),
            next_id: AtomicU64::new(1),
        })
    }

    async fn client(&self) -> reqwest::Client {
        self.http.read().await.clone()
    }

    /// 应用配置补丁。闸门上限即时生效；连接超时才重建 HTTP 客户端，避免
    /// 每次 configure 都丢掉连接池。在途任务持有旧的客户端克隆，不受影响。
    pub async fn configure(self: &Arc<Self>, patch: ConfigPatch) -> DownloadConfig {
        let (next, timeout_changed) = {
            let mut guard = self.config.write().await;
            let next = plan::apply_patch(&guard, patch);
            let changed = guard.connect_timeout_secs != next.connect_timeout_secs;
            *guard = next.clone();
            (next, changed)
        };
        self.task_gate.set_limit(next.task_concurrency);
        self.connection_gate.set_limit(next.global_connections);
        if timeout_changed {
            *self.http.write().await = build_client(next.connect_timeout_secs);
        }
        next
    }

    pub async fn current_config(&self) -> DownloadConfig {
        self.config.read().await.clone()
    }

    /// 入队：校验 → 探测 → 登记任务 → 写 meta → 后台跑。返回 `task_id`。
    ///
    /// 目标文件已存在且 `overwrite=false` 时在网络请求之前就拒绝，避免白下一遍。
    pub async fn enqueue(
        self: &Arc<Self>,
        request: EnqueueRequest,
    ) -> Result<String, DownloaderError> {
        let url = request.url.trim().to_string();
        validate_url(&url)?;
        let target = validate_target(&request.target_path)?;
        let overwrite = request.overwrite.unwrap_or(false);
        if !overwrite && target.exists() {
            return Err(errors::target_exists(&target.to_string_lossy()));
        }

        let task_id = request
            .task_id
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty())
            .unwrap_or_else(|| format!("dl-{}", self.next_id.fetch_add(1, Ordering::Relaxed)));
        {
            let tasks = self.tasks.lock().await;
            if tasks.contains_key(&task_id) {
                return Err(errors::invalid_params(format!("任务 ID 重复：{task_id}")));
            }
        }

        let probe = self.probe(&url).await?;
        let segmented = !probe.ranges.is_empty();
        let segments: Vec<SegmentProgress> = if segmented {
            probe
                .ranges
                .iter()
                .map(|r| SegmentProgress {
                    start: r.start,
                    end: r.end,
                    written: 0,
                })
                .collect()
        } else {
            // 顺序降级也存一段，让 `.meta.json` 记下已写字节数供诊断。
            vec![SegmentProgress {
                start: 0,
                end: probe.total_bytes.saturating_sub(1),
                written: 0,
            }]
        };
        let meta = DownloadMeta {
            task_id: task_id.clone(),
            url: url.clone(),
            target_path: target.to_string_lossy().into_owned(),
            total_bytes: probe.total_bytes,
            etag: probe.etag.clone(),
            segmented,
            segments,
            sha256_expected: request.sha256.clone(),
        };
        let task = Arc::new(Task {
            task_id: task_id.clone(),
            url: url.clone(),
            target_path: target.to_string_lossy().into_owned(),
            total_bytes: probe.total_bytes,
            overwrite,
            downloaded_bytes: AtomicU64::new(0),
            speed_bps: AtomicU64::new(0),
            runtime: RwLock::new(TaskRuntime {
                state: TaskState::Queued,
                code: None,
                message: None,
            }),
            cancel: AtomicBool::new(false),
            paused: AtomicBool::new(false),
            aborting: AtomicBool::new(false),
            removed: AtomicBool::new(false),
            signal: Notify::new(),
            runner: Arc::new(Mutex::new(())),
        });

        {
            let mut tasks = self.tasks.lock().await;
            if tasks.contains_key(&task_id) {
                return Err(errors::invalid_params(format!("任务 ID 重复：{task_id}")));
            }
            tasks.insert(task_id.clone(), task.clone());
        }
        if let Err(error) = save_meta(&self.data_directory, &meta).await {
            self.tasks.lock().await.remove(&task_id);
            return Err(error);
        }
        self.set_state(&task, TaskState::Queued, None, None).await;

        let guard = task.runner.clone().lock_owned().await;
        let engine = self.clone();
        tokio::spawn(async move {
            let _guard = guard;
            engine.run_task(task, probe, meta).await;
        });
        Ok(task_id)
    }

    /// 暂停：置标记并打断在途请求，状态事件由命令立即发出。
    pub async fn pause(&self, task_id: &str) -> Result<(), DownloaderError> {
        let task = self.get_task(task_id).await?;
        task.paused.store(true, Ordering::Release);
        task.signal.notify_waiters();
        self.set_state(&task, TaskState::Paused, None, None).await;
        Ok(())
    }

    /// 继续：等待旧运行实例退出，从 `.meta.json` 按持久化边界重排剩余段。
    ///
    /// 先重新探测：源文件长度或 ETag 变了就拒绝续传，避免把新旧两版字节拼进同一文件。
    pub async fn resume(self: &Arc<Self>, task_id: &str) -> Result<(), DownloaderError> {
        let task = self.get_task(task_id).await?;
        {
            let runtime = task.runtime.read().unwrap_or_else(|e| e.into_inner());
            if matches!(
                runtime.state,
                TaskState::Queued | TaskState::Running | TaskState::Completed
            ) {
                // 仍在跑的任务只需清掉暂停标记；已完成的任务无需动作。
                task.paused.store(false, Ordering::Release);
                return Ok(());
            }
        }

        // 探测不依赖断点；先等旧实例退出，再读它回填后的最新 `.meta.json`，
        // 否则会拿旧进度覆盖刚写下的字节，续传从更早的位置重下。
        let probe = self.probe(&task.url).await?;
        let guard = task.runner.clone().lock_owned().await;
        let mut meta = load_meta(&self.data_directory, task_id)
            .await?
            .ok_or_else(|| errors::task_not_found(task_id))?;
        if probe.total_bytes != meta.total_bytes {
            return Err(errors::server("源文件长度已变化，请重新入队该任务"));
        }
        if let (Some(old), Some(new)) = (&meta.etag, &probe.etag) {
            if old != new {
                return Err(errors::server("源文件 ETag 已变化，请重新入队该任务"));
            }
        }

        let (ranges, segments, segmented) = if probe.ranges.is_empty() {
            // 服务器这次不给 Range：退回顺序写，从头开始。
            (
                Vec::new(),
                vec![SegmentProgress {
                    start: 0,
                    end: meta.total_bytes.saturating_sub(1),
                    written: 0,
                }],
                false,
            )
        } else if !meta.segmented {
            // 原任务是顺序降级：旧 `.part` 的字节无法对齐新分段边界，重新规划。
            let segs: Vec<SegmentProgress> = probe
                .ranges
                .iter()
                .map(|r| SegmentProgress {
                    start: r.start,
                    end: r.end,
                    written: 0,
                })
                .collect();
            (probe.ranges.clone(), segs, true)
        } else {
            // 保持持久化的分段边界：`.part` 里的字节就在这些偏移上。
            let ranges = meta
                .segments
                .iter()
                .map(|s| ByteRange {
                    start: s.start,
                    end: s.end,
                })
                .collect();
            (ranges, meta.segments.clone(), true)
        };
        meta.etag = probe.etag.clone();
        meta.segmented = segmented;
        meta.segments = segments;

        task.cancel.store(false, Ordering::Release);
        task.paused.store(false, Ordering::Release);
        task.aborting.store(false, Ordering::Release);

        save_meta(&self.data_directory, &meta).await?;
        self.set_state(&task, TaskState::Running, None, None).await;

        let continue_probe = Probe {
            total_bytes: meta.total_bytes,
            etag: probe.etag,
            ranges,
        };
        let engine = self.clone();
        tokio::spawn(async move {
            let _guard = guard;
            engine.run_task(task, continue_probe, meta).await;
        });
        Ok(())
    }

    /// 取消：置标记并打断在途请求，保留 `.part` 与 `.meta.json` 供 `resume` 续传。
    pub async fn cancel(&self, task_id: &str) -> Result<(), DownloaderError> {
        let task = self.get_task(task_id).await?;
        task.cancel.store(true, Ordering::Release);
        task.signal.notify_waiters();
        self.set_state(&task, TaskState::Cancelled, None, None)
            .await;
        Ok(())
    }

    /// 移除任务记录与 `.part` / `.meta.json`；运行中的任务先取消再删。
    pub async fn remove(&self, task_id: &str) -> Result<(), DownloaderError> {
        let task = self.get_task(task_id).await?;
        task.removed.store(true, Ordering::Release);
        task.cancel.store(true, Ordering::Release);
        task.signal.notify_waiters();
        self.tasks.lock().await.remove(task_id);
        match tokio::fs::remove_file(part_path(&self.data_directory, task_id)).await {
            Ok(()) => {}
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            Err(e) => return Err(errors::io(format!("删除 .part 失败：{e}"))),
        }
        remove_meta(&self.data_directory, task_id).await
    }

    pub async fn status(&self, task_id: &str) -> Result<TaskSnapshot, DownloaderError> {
        let task = self.get_task(task_id).await?;
        Ok(task.snapshot())
    }

    pub async fn list(&self) -> Vec<TaskSnapshot> {
        let tasks = self.tasks.lock().await;
        let mut snapshots: Vec<TaskSnapshot> = tasks.values().map(|t| t.snapshot()).collect();
        snapshots.sort_by(|a, b| a.task_id.cmp(&b.task_id));
        snapshots
    }

    async fn get_task(&self, task_id: &str) -> Result<Arc<Task>, DownloaderError> {
        self.tasks
            .lock()
            .await
            .get(task_id)
            .cloned()
            .ok_or_else(|| errors::task_not_found(task_id))
    }

    /// 状态变更的唯一入口。状态未变时不重复发 `downloader.state`；被移除的任务静默。
    async fn set_state(
        &self,
        task: &Arc<Task>,
        state: TaskState,
        code: Option<String>,
        message: Option<String>,
    ) {
        if task.removed.load(Ordering::Relaxed) {
            return;
        }
        let changed = {
            let mut runtime = task.runtime.write().unwrap_or_else(|e| e.into_inner());
            let changed = runtime.state != state;
            runtime.state = state;
            runtime.code = code;
            runtime.message = message.clone();
            changed
        };
        if changed {
            self.sink.emit(
                events::EVENT_STATE,
                serde_json::to_value(StateEvent {
                    task_id: task.task_id.clone(),
                    state,
                    reason: message,
                })
                .unwrap_or(serde_json::Value::Null),
            );
        }
    }

    async fn emit_progress(&self, task: &Task) {
        if task.removed.load(Ordering::Relaxed) {
            return;
        }
        let total = task.total_bytes;
        let downloaded = task.downloaded_bytes.load(Ordering::Relaxed);
        let speed = task.speed_bps.load(Ordering::Relaxed);
        let progress = aggregate_progress(
            &[SegmentProgress {
                start: 0,
                end: total.saturating_sub(1),
                written: downloaded,
            }],
            total,
            speed,
        );
        let state = task.runtime.read().unwrap_or_else(|e| e.into_inner()).state;
        self.sink.emit(
            events::EVENT_PROGRESS,
            serde_json::to_value(ProgressEvent {
                task_id: task.task_id.clone(),
                downloaded_bytes: progress.downloaded_bytes,
                total_bytes: progress.total_bytes,
                speed_bps: progress.speed_bps,
                percent: progress.percent,
                state,
            })
            .unwrap_or(serde_json::Value::Null),
        );
    }

    fn emit_completed(&self, task: &Task, sha256: Option<String>) {
        if task.removed.load(Ordering::Relaxed) {
            return;
        }
        self.sink.emit(
            events::EVENT_COMPLETED,
            serde_json::to_value(CompletedEvent {
                task_id: task.task_id.clone(),
                target_path: task.target_path.clone(),
                total_bytes: task.total_bytes,
                sha256,
            })
            .unwrap_or(serde_json::Value::Null),
        );
    }

    fn emit_failed(&self, task: &Task, error: &DownloaderError) {
        if task.removed.load(Ordering::Relaxed) {
            return;
        }
        self.sink.emit(
            events::EVENT_FAILED,
            serde_json::to_value(FailedEvent {
                task_id: task.task_id.clone(),
                code: error.code.to_string(),
                message: error.message.clone(),
            })
            .unwrap_or(serde_json::Value::Null),
        );
    }

    /// 探测：优先 HEAD；HEAD 被拒时退化为 Range GET 取前 0–0 字节。
    /// `ranges` 为空表示服务器不支持 Range，引擎走顺序写。
    async fn probe(&self, url: &str) -> Result<Probe, DownloaderError> {
        let config = self.config.read().await.clone();
        let head = retry_request(&config, || async {
            self.client()
                .await
                .head(url)
                .send()
                .await
                .map_err(|e| errors::network(format!("HEAD 请求失败：{e}")))
        })
        .await?;
        let response = if head.status().is_client_error() || head.status().is_server_error() {
            retry_request(&config, || async {
                self.client()
                    .await
                    .get(url)
                    .header(reqwest::header::RANGE, "bytes=0-0")
                    .send()
                    .await
                    .map_err(|e| errors::network(format!("探测 GET 失败：{e}")))
            })
            .await?
        } else {
            head
        };
        if !response.status().is_success()
            && response.status() != reqwest::StatusCode::PARTIAL_CONTENT
        {
            return Err(errors::server(format!(
                "服务器返回 HTTP {}",
                response.status()
            )));
        }
        let etag = response
            .headers()
            .get(reqwest::header::ETAG)
            .and_then(|v| v.to_str().ok())
            .map(|s| s.to_string());
        let total_bytes = response
            .content_length()
            .or_else(|| parse_content_range_total(response.headers()))
            .unwrap_or(0);
        let accepts_ranges = response
            .headers()
            .get(reqwest::header::ACCEPT_RANGES)
            .and_then(|v| v.to_str().ok())
            .map(|s| s.eq_ignore_ascii_case("bytes"))
            .unwrap_or(false)
            || response.status() == reqwest::StatusCode::PARTIAL_CONTENT;
        let ranges = if accepts_ranges && total_bytes > 0 {
            plan_segments(total_bytes, config.segment_bytes, config.segments_per_task)
        } else {
            Vec::new()
        };
        Ok(Probe {
            total_bytes,
            etag,
            ranges,
        })
    }

    /// 跑一个任务：占任务槽 → 分段并发或顺序降级 → 回填断点 → 校验落盘 → 收尾事件。
    async fn run_task(self: Arc<Self>, task: Arc<Task>, probe: Probe, mut meta: DownloadMeta) {
        let _slot = self.task_gate.acquire().await;
        if task.removed.load(Ordering::Relaxed) || task.cancel.load(Ordering::Relaxed) {
            return;
        }
        if task.paused.load(Ordering::Relaxed) {
            self.set_state(&task, TaskState::Paused, None, None).await;
            return;
        }
        self.set_state(&task, TaskState::Running, None, None).await;

        let part = part_path(&self.data_directory, &task.task_id);
        let written: Arc<Vec<AtomicU64>> = Arc::new(
            meta.segments
                .iter()
                .map(|s| AtomicU64::new(s.written))
                .collect(),
        );
        let initial: u64 = meta.segments.iter().map(|s| s.written).sum();
        task.downloaded_bytes.store(initial, Ordering::Relaxed);
        task.speed_bps.store(0, Ordering::Relaxed);

        let progress_handle = {
            let engine = self.clone();
            let progress_task = task.clone();
            tokio::spawn(async move { engine.progress_loop(progress_task).await })
        };

        let result = if probe.ranges.is_empty() {
            self.run_sequential(&task, &probe, &part, &written).await
        } else {
            self.run_segmented(&task, &probe, &meta.segments, &part, &written)
                .await
        };
        // 进度循环没有自然终点，由调用方显式取消，避免任务结束后继续发事件。
        progress_handle.abort();
        if task.removed.load(Ordering::Relaxed) {
            return;
        }

        for (index, counter) in written.iter().enumerate() {
            if let Some(segment) = meta.segments.get_mut(index) {
                segment.written = counter.load(Ordering::Relaxed);
            }
        }
        let mut failure = result.err();
        if let Err(error) = save_meta(&self.data_directory, &meta).await {
            if failure.is_none() {
                failure = Some(RunFailure::Failed(error));
            }
        }

        match failure {
            None => match self.finalize_task(&task, &part, &meta).await {
                Ok(digest) => {
                    self.set_state(&task, TaskState::Completed, None, None)
                        .await;
                    self.emit_progress(&task).await;
                    self.emit_completed(&task, digest);
                }
                Err(error) => {
                    self.set_state(
                        &task,
                        TaskState::Failed,
                        Some(error.code.to_string()),
                        Some(error.message.clone()),
                    )
                    .await;
                    self.emit_failed(&task, &error);
                }
            },
            Some(RunFailure::Paused) => {
                self.set_state(&task, TaskState::Paused, None, None).await;
            }
            Some(RunFailure::Cancelled) => {
                self.set_state(&task, TaskState::Cancelled, None, None)
                    .await;
            }
            Some(RunFailure::Failed(error)) => {
                self.set_state(
                    &task,
                    TaskState::Failed,
                    Some(error.code.to_string()),
                    Some(error.message.clone()),
                )
                .await;
                self.emit_failed(&task, &error);
            }
        }
    }

    /// 完成收尾：可选 SHA-256 校验 → 原子改名 → 清 meta。
    async fn finalize_task(
        &self,
        task: &Task,
        part: &Path,
        meta: &DownloadMeta,
    ) -> Result<Option<String>, DownloaderError> {
        let mut digest = None;
        if let Some(expected) = meta.sha256_expected.as_ref() {
            let actual = sha256_file(part).await?;
            verify_checksum(&actual, expected)?;
            digest = Some(actual);
        }
        finalize(part, Path::new(&task.target_path), task.overwrite).await?;
        remove_meta(&self.data_directory, &task.task_id).await?;
        Ok(digest)
    }

    /// 分段并发：每段一个 spawn，段内带退避重试与停止信号检查。
    async fn run_segmented(
        self: &Arc<Self>,
        task: &Arc<Task>,
        probe: &Probe,
        segments: &[SegmentProgress],
        part: &Path,
        written: &Arc<Vec<AtomicU64>>,
    ) -> Result<(), RunFailure> {
        ensure_part(part, probe.total_bytes)
            .await
            .map_err(RunFailure::Failed)?;

        let mut handles = Vec::with_capacity(segments.len());
        for (index, segment) in segments.iter().enumerate() {
            if segment.written >= segment.end - segment.start + 1 {
                continue; // 该段已完成（续传场景）
            }
            let engine = self.clone();
            let task = task.clone();
            let part = part.to_path_buf();
            let written = written.clone();
            let range = ByteRange {
                start: segment.start,
                end: segment.end,
            };
            let start_written = segment.written;
            let etag = probe.etag.clone();
            handles.push(tokio::spawn(async move {
                engine
                    .download_segment(task, part, index, range, start_written, etag, written)
                    .await
            }));
        }

        let mut first_failed: Option<DownloaderError> = None;
        let mut saw_cancelled = false;
        let mut saw_paused = false;
        let mut saw_aborted = false;
        for handle in handles {
            match handle.await {
                Ok(Ok(())) => {}
                Ok(Err(SegmentStop::Failed(error))) => {
                    if first_failed.is_none() {
                        first_failed = Some(error);
                    }
                }
                Ok(Err(SegmentStop::Cancelled)) => saw_cancelled = true,
                Ok(Err(SegmentStop::Paused)) => saw_paused = true,
                Ok(Err(SegmentStop::AbortedBySibling)) => saw_aborted = true,
                Err(join) => {
                    if first_failed.is_none() {
                        first_failed = Some(errors::internal(format!("分段任务异常：{join}")));
                    }
                }
            }
        }
        if let Some(error) = first_failed {
            return Err(RunFailure::Failed(error));
        }
        if saw_cancelled {
            return Err(RunFailure::Cancelled);
        }
        if saw_paused {
            return Err(RunFailure::Paused);
        }
        if saw_aborted {
            return Err(RunFailure::Failed(errors::internal(
                "分段全部中止，缺少原始错误",
            )));
        }
        Ok(())
    }

    /// 顺序降级：单连接流式写。服务器不给 Range，续传从头开始。
    async fn run_sequential(
        self: &Arc<Self>,
        task: &Arc<Task>,
        probe: &Probe,
        part: &Path,
        written: &Arc<Vec<AtomicU64>>,
    ) -> Result<(), RunFailure> {
        reset_part(part).await.map_err(RunFailure::Failed)?;
        let mut writer = SegmentWriter::open(part, 0)
            .await
            .map_err(RunFailure::Failed)?;
        task.downloaded_bytes.store(0, Ordering::Relaxed);
        // meta.segments 至少有 1 段（顺序降级入队时写入），这里直接取首段计数器。
        let counter = &written[0];
        counter.store(0, Ordering::Relaxed);

        let _permit = self.connection_gate.acquire().await;
        let config = self.config.read().await.clone();
        let response = retry_request(&config, || async {
            self.client()
                .await
                .get(&task.url)
                .send()
                .await
                .map_err(|e| errors::network(format!("GET 失败：{e}")))
        })
        .await
        .map_err(RunFailure::Failed)?;
        if !response.status().is_success() {
            return Err(RunFailure::Failed(errors::server(format!(
                "HTTP {}",
                response.status()
            ))));
        }

        let mut response = response;
        let mut cursor = 0u64;
        match self
            .consume_chunks(task, &mut writer, &mut response, &mut cursor, None, counter)
            .await
        {
            StreamEnd::Complete => writer.flush().await.map_err(RunFailure::Failed)?,
            StreamEnd::Incomplete(error) | StreamEnd::Failed(error) => {
                return Err(RunFailure::Failed(error))
            }
            StreamEnd::Stop(stop) => return Err(stop_to_failure(stop)),
        }
        if probe.total_bytes > 0 && cursor != probe.total_bytes {
            return Err(RunFailure::Failed(errors::network(format!(
                "顺序下载长度不符：期望 {}，实得 {}",
                probe.total_bytes, cursor
            ))));
        }
        Ok(())
    }

    /// 下载一个段：从 `start_written` 续写，仅网络类失败按退避重试。
    async fn download_segment(
        self: Arc<Self>,
        task: Arc<Task>,
        part: PathBuf,
        index: usize,
        range: ByteRange,
        start_written: u64,
        etag: Option<String>,
        written: Arc<Vec<AtomicU64>>,
    ) -> Result<(), SegmentStop> {
        if start_written >= range.len() {
            return Ok(());
        }
        let _permit = self.connection_gate.acquire().await;
        let config = self.config.read().await.clone();
        let backoffs = backoff_schedule(config.retry_base_ms, config.max_retries);
        let mut cursor = range.start + start_written;
        let mut attempts = 0usize;
        let counter = &written[index];
        let mut writer = match SegmentWriter::open(&part, cursor).await {
            Ok(writer) => writer,
            Err(error) => return Err(self.propagate_failure(&task, error)),
        };

        loop {
            if let Some(stop) = check_stop(&task) {
                return Err(stop);
            }
            let request = {
                let client = self.http.read().await.clone();
                let mut builder = client.get(&task.url).header(
                    reqwest::header::RANGE,
                    ByteRange {
                        start: cursor,
                        end: range.end,
                    }
                    .header_value(),
                );
                if let Some(tag) = etag.as_ref() {
                    builder = builder.header(reqwest::header::IF_MATCH, tag);
                }
                builder
            };

            let notified = task.signal.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if let Some(stop) = check_stop(&task) {
                return Err(stop);
            }
            let send = request.send();
            tokio::pin!(send);
            let sent = tokio::select! {
                result = &mut send => Some(result),
                _ = &mut notified => None,
            };
            let response = match sent {
                None => {
                    return Err(check_stop(&task).unwrap_or(SegmentStop::AbortedBySibling));
                }
                Some(Ok(response)) => response,
                Some(Err(error)) => {
                    let error = errors::network(format!("分段 GET 失败：{error}"));
                    if attempts < backoffs.len() {
                        attempts += 1;
                        tokio::time::sleep(Duration::from_millis(backoffs[attempts - 1])).await;
                        continue;
                    }
                    return Err(self.propagate_failure(&task, error));
                }
            };
            if response.status() != reqwest::StatusCode::PARTIAL_CONTENT {
                let error = errors::server(format!(
                    "分段请求返回 HTTP {}（服务器未按 Range 返回 206）",
                    response.status()
                ));
                return Err(self.propagate_failure(&task, error));
            }
            if let Some(start) = content_range_start(response.headers()) {
                if start != cursor {
                    let error =
                        errors::server(format!("分段响应起点 {start} 与请求起点 {cursor} 不符"));
                    return Err(self.propagate_failure(&task, error));
                }
            }

            let mut response = response;
            match self
                .consume_chunks(
                    &task,
                    &mut writer,
                    &mut response,
                    &mut cursor,
                    Some(range.end),
                    counter,
                )
                .await
            {
                StreamEnd::Complete => {
                    writer
                        .flush()
                        .await
                        .map_err(|error| self.propagate_failure(&task, error))?;
                    return Ok(());
                }
                StreamEnd::Incomplete(error) | StreamEnd::Failed(error)
                    if error.is_retryable() && attempts < backoffs.len() =>
                {
                    attempts += 1;
                    tokio::time::sleep(Duration::from_millis(backoffs[attempts - 1])).await;
                    // writer 的偏移与 cursor 同步，下轮用新 Range 从 cursor 续写。
                    continue;
                }
                StreamEnd::Incomplete(error) | StreamEnd::Failed(error) => {
                    return Err(self.propagate_failure(&task, error));
                }
                StreamEnd::Stop(stop) => return Err(stop),
            }
        }
    }

    /// 消费响应体：逐块写盘并累计完成量，停止信号能即时打断 `chunk()` 等待。
    ///
    /// `range_end = Some(end)` 时按段末尾裁剪，服务器多给的字节丢弃；
    /// `None` 时是顺序降级，整块写入。
    async fn consume_chunks(
        &self,
        task: &Arc<Task>,
        writer: &mut SegmentWriter,
        response: &mut reqwest::Response,
        cursor: &mut u64,
        range_end: Option<u64>,
        written: &AtomicU64,
    ) -> StreamEnd {
        loop {
            if let Some(end) = range_end {
                if *cursor > end {
                    return StreamEnd::Complete;
                }
            }
            let notified = task.signal.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if let Some(stop) = check_stop(task) {
                return StreamEnd::Stop(stop);
            }
            let chunk_fut = response.chunk();
            tokio::pin!(chunk_fut);
            let chunk = tokio::select! {
                result = &mut chunk_fut => result,
                _ = &mut notified => {
                    return StreamEnd::Stop(
                        check_stop(task).unwrap_or(SegmentStop::AbortedBySibling),
                    );
                }
            };
            match chunk {
                Ok(Some(bytes)) => {
                    let slice = match range_end {
                        Some(end) => {
                            let allowed = end - *cursor + 1;
                            if (bytes.len() as u64) > allowed {
                                &bytes[..allowed as usize]
                            } else {
                                &bytes[..]
                            }
                        }
                        None => &bytes[..],
                    };
                    if slice.is_empty() {
                        continue;
                    }
                    if let Err(error) = writer.write_chunk(slice).await {
                        return StreamEnd::Failed(error);
                    }
                    let len = slice.len() as u64;
                    *cursor += len;
                    written.fetch_add(len, Ordering::Relaxed);
                    task.downloaded_bytes.fetch_add(len, Ordering::Relaxed);
                }
                Ok(None) => {
                    return match range_end {
                        Some(end) if *cursor <= end => StreamEnd::Incomplete(errors::network(
                            "服务器提前结束分段响应体".to_string(),
                        )),
                        _ => StreamEnd::Complete,
                    };
                }
                Err(error) => {
                    return StreamEnd::Incomplete(errors::network(format!(
                        "读取响应体失败：{error}"
                    )));
                }
            }
        }
    }

    /// 某段遇到真实失败：广播中止，其余段立刻停，原始错误只上报一次。
    fn propagate_failure(&self, task: &Task, error: DownloaderError) -> SegmentStop {
        task.aborting.store(true, Ordering::Release);
        task.signal.notify_waiters();
        SegmentStop::Failed(error)
    }

    /// 进度循环：按配置间隔汇总 B/s 并节流发 `downloader.progress`。
    /// 由 `run_task` 持有 JoinHandle，结束时 `abort()`，本循环没有自然终点。
    async fn progress_loop(self: Arc<Self>, task: Arc<Task>) {
        let mut last_bytes = task.downloaded_bytes.load(Ordering::Relaxed);
        let mut last_time = Instant::now();
        loop {
            let interval_ms = self.config.read().await.progress_interval_ms;
            tokio::time::sleep(Duration::from_millis(interval_ms)).await;
            if task.removed.load(Ordering::Relaxed) {
                return;
            }
            let now = Instant::now();
            let current = task.downloaded_bytes.load(Ordering::Relaxed);
            let elapsed = now.duration_since(last_time).as_secs_f64().max(0.001);
            let speed = (current.saturating_sub(last_bytes) as f64 / elapsed) as u64;
            last_bytes = current;
            last_time = now;
            task.speed_bps.store(speed, Ordering::Relaxed);
            self.emit_progress(&task).await;
        }
    }
}

struct Probe {
    total_bytes: u64,
    etag: Option<String>,
    ranges: Vec<ByteRange>,
}

/// 退避重试包装：只重试 `DOWNLOADER_NETWORK`，次数由 `max_retries` 决定。
async fn retry_request<F, Fut, T>(
    config: &DownloadConfig,
    mut make: F,
) -> Result<T, DownloaderError>
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = Result<T, DownloaderError>>,
{
    let schedule = backoff_schedule(config.retry_base_ms, config.max_retries);
    let mut attempts = 0usize;
    loop {
        match make().await {
            Ok(value) => return Ok(value),
            Err(error) if error.is_retryable() && attempts < schedule.len() => {
                tokio::time::sleep(Duration::from_millis(schedule[attempts])).await;
                attempts += 1;
            }
            Err(error) => return Err(error),
        }
    }
}

/// 从 `Content-Range: bytes 0-0/1234` 解析总长（探测 GET 的 206 响应）。
fn parse_content_range_total(headers: &reqwest::header::HeaderMap) -> Option<u64> {
    let value = headers.get(reqwest::header::CONTENT_RANGE)?.to_str().ok()?;
    let total = value.rsplit('/').next()?.trim();
    total.parse::<u64>().ok()
}

/// 从 `Content-Range: bytes 100-199/1234` 解析起点，校验服务器没串段。
fn content_range_start(headers: &reqwest::header::HeaderMap) -> Option<u64> {
    let value = headers.get(reqwest::header::CONTENT_RANGE)?.to_str().ok()?;
    let range = value.strip_prefix("bytes ")?.split('/').next()?;
    let start = range.split('-').next()?.trim();
    start.parse::<u64>().ok()
}

async fn reset_part(part: &Path) -> Result<(), DownloaderError> {
    match tokio::fs::remove_file(part).await {
        Ok(()) => Ok(()),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(e) => Err(errors::io(format!("清理 .part 失败：{e}"))),
    }
}

fn build_client(connect_timeout_secs: u64) -> reqwest::Client {
    reqwest::Client::builder()
        .connect_timeout(Duration::from_secs(connect_timeout_secs))
        .build()
        .unwrap_or_else(|_| reqwest::Client::new())
}

/// 空事件槽：纯逻辑测试不装收集器时用，避免 `Option` 到处判空。
struct NullSink;
impl EventSink for NullSink {
    fn emit(&self, _event: &str, _payload: serde_json::Value) {}
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::events::collector::Collector;

    fn new_engine(
        dir: &tempfile::TempDir,
        sink: Option<Arc<dyn EventSink>>,
    ) -> Arc<DownloadEngine> {
        DownloadEngine::new(&dir.path().to_string_lossy(), sink)
    }

    #[test]
    fn parse_content_range_total_reads_total() {
        let mut headers = reqwest::header::HeaderMap::new();
        headers.insert(
            reqwest::header::CONTENT_RANGE,
            "bytes 0-0/1234".parse().unwrap(),
        );
        assert_eq!(parse_content_range_total(&headers), Some(1234));
    }

    #[test]
    fn content_range_start_reads_start() {
        let mut headers = reqwest::header::HeaderMap::new();
        headers.insert(
            reqwest::header::CONTENT_RANGE,
            "bytes 100-199/1234".parse().unwrap(),
        );
        assert_eq!(content_range_start(&headers), Some(100));
    }

    #[test]
    fn null_sink_emits_without_panic() {
        NullSink.emit(events::EVENT_PROGRESS, serde_json::json!({}));
    }

    #[tokio::test]
    async fn gate_limit_is_dynamic() {
        let gate = Gate::new(1);
        let first = gate.acquire().await;
        gate.set_limit(2);
        let second = gate.acquire().await; // 上限提高后立刻放行
        drop(first);
        let third = gate.acquire().await;
        drop(second);
        drop(third);
    }

    #[tokio::test]
    async fn engine_enqueue_validates_url_before_probe() {
        let dir = tempfile::tempdir().unwrap();
        let sink = Arc::new(Collector::default());
        let engine = new_engine(&dir, Some(sink));
        let error = engine
            .enqueue(EnqueueRequest {
                url: "file:///nope".into(),
                target_path: "C:/x/a.bin".into(),
                task_id: None,
                sha256: None,
                overwrite: None,
            })
            .await
            .unwrap_err();
        assert_eq!(error.code, errors::DOWNLOADER_INVALID_URL);
        assert!(engine.list().await.is_empty());
    }

    #[tokio::test]
    async fn engine_status_reports_unknown_task_with_stable_code() {
        let dir = tempfile::tempdir().unwrap();
        let engine = new_engine(&dir, None);
        let error = engine.status("missing").await.unwrap_err();
        assert_eq!(error.code, errors::DOWNLOADER_TASK_NOT_FOUND);
        assert_eq!(
            engine.pause("missing").await.unwrap_err().code,
            errors::DOWNLOADER_TASK_NOT_FOUND
        );
        assert_eq!(
            engine.remove("missing").await.unwrap_err().code,
            errors::DOWNLOADER_TASK_NOT_FOUND
        );
    }

    #[tokio::test]
    async fn configure_applies_patch_and_returns_new_config() {
        let dir = tempfile::tempdir().unwrap();
        let engine = new_engine(&dir, None);
        let config = engine
            .configure(ConfigPatch {
                task_concurrency: Some(8),
                segments_per_task: Some(2),
                ..Default::default()
            })
            .await;
        assert_eq!(config.task_concurrency, 8);
        assert_eq!(config.segments_per_task, 2);
        assert_eq!(engine.current_config().await.segments_per_task, 2);
    }

    #[tokio::test]
    async fn stop_to_failure_maps_cancelled_and_paused() {
        let cancelled = stop_to_failure(SegmentStop::Cancelled);
        assert!(matches!(cancelled, RunFailure::Cancelled));
        let paused = stop_to_failure(SegmentStop::Paused);
        assert!(matches!(paused, RunFailure::Paused));
    }
}
