//! 事件与状态：引擎只对宿主发「发生了什么」的 JSON 值，不关心谁订阅。
//!
//! 事件名是 IPC 契约（`downloader.progress` / `downloader.state` /
//! `downloader.completed` / `downloader.failed`），新增或改名须同步
//! `docs/development.md`「契约」与前端订阅处。事件名与载荷字段统一在常量与
//! 各 `serde` 结构里，避免宿主侧手写字符串漂移。

use serde::{Deserialize, Serialize};

pub const EVENT_PROGRESS: &str = "downloader.progress";
pub const EVENT_STATE: &str = "downloader.state";
pub const EVENT_COMPLETED: &str = "downloader.completed";
pub const EVENT_FAILED: &str = "downloader.failed";

/// 任务生命周期状态。前端按这个字段渲染按钮（暂停/继续/重试）。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum TaskState {
    Queued,
    Running,
    Paused,
    Completed,
    Failed,
    Cancelled,
}

/// 事件订阅回调：宿主把 `AppHandle::emit` 包成这个 trait 传进引擎。
/// 引擎不依赖 tauri，独立仓可单测与复用。
pub trait EventSink: Send + Sync {
    fn emit(&self, event: &str, payload: serde_json::Value);
}

/// 进度事件载荷。速度单位字节/秒（B/s），进度百分比 0–100。
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ProgressEvent {
    pub task_id: String,
    pub downloaded_bytes: u64,
    pub total_bytes: u64,
    pub speed_bps: u64,
    pub percent: f64,
    pub state: TaskState,
}

/// 状态变更事件载荷。
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct StateEvent {
    pub task_id: String,
    pub state: TaskState,
    pub reason: Option<String>,
}

/// 完成事件载荷。
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CompletedEvent {
    pub task_id: String,
    pub target_path: String,
    pub total_bytes: u64,
    pub sha256: Option<String>,
}

/// 失败事件载荷。`code` 是稳定前缀，前端按码分支。
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct FailedEvent {
    pub task_id: String,
    pub code: String,
    pub message: String,
}

/// 任务快照（`status` / `list` 返回的形状）。
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TaskSnapshot {
    pub task_id: String,
    pub url: String,
    pub target_path: String,
    pub state: TaskState,
    pub downloaded_bytes: u64,
    pub total_bytes: u64,
    pub speed_bps: u64,
    pub percent: f64,
    pub code: Option<String>,
    pub message: Option<String>,
}

/// 测试用收集器：把事件攒进 `Mutex<Vec<_>>`，让单测断言事件顺序与载荷。
#[cfg(test)]
pub mod collector {
    use super::*;
    use std::sync::Mutex;

    #[derive(Default)]
    pub struct Collector {
        pub events: Mutex<Vec<(String, serde_json::Value)>>,
    }

    impl EventSink for Collector {
        fn emit(&self, event: &str, payload: serde_json::Value) {
            self.events
                .lock()
                .expect("事件收集器锁被毒化")
                .push((event.to_string(), payload));
        }
    }
}

#[cfg(test)]
mod tests {
    use super::collector::Collector;
    use super::*;

    #[test]
    fn event_names_are_stable() {
        assert_eq!(EVENT_PROGRESS, "downloader.progress");
        assert_eq!(EVENT_STATE, "downloader.state");
        assert_eq!(EVENT_COMPLETED, "downloader.completed");
        assert_eq!(EVENT_FAILED, "downloader.failed");
    }

    #[test]
    fn progress_event_serializes_camel_case() {
        let value = serde_json::to_value(ProgressEvent {
            task_id: "t1".into(),
            downloaded_bytes: 50,
            total_bytes: 100,
            speed_bps: 1024,
            percent: 50.0,
            state: TaskState::Running,
        })
        .unwrap();
        assert_eq!(value["taskId"], "t1");
        assert_eq!(value["downloadedBytes"], 50);
        assert_eq!(value["speedBps"], 1024);
        assert_eq!(value["state"], "running");
    }

    #[test]
    fn collector_records_in_order() {
        let sink = Collector::default();
        sink.emit(EVENT_STATE, serde_json::json!({"taskId":"a"}));
        sink.emit(EVENT_PROGRESS, serde_json::json!({"taskId":"a"}));
        let events = sink.events.lock().unwrap();
        assert_eq!(events.len(), 2);
        assert_eq!(events[0].0, EVENT_STATE);
        assert_eq!(events[1].0, EVENT_PROGRESS);
    }
}
