//! 方法名 → 处理器分发表。宿主只认识方法名用于路由，业务语义全在本 crate。
//!
//! `invoke` 是子模块仓与装配壳共用的唯一入口：裸方法名 + JSON 载荷 → JSON 结果，
//! 失败返回 `CODE: message`。新增方法时同步 `METHODS`、本文件分发表、主仓
//! `commands/downloader.rs` 的 `DOWNLOAD_METHODS` 与前端 `api/downloader.ts`。

use std::sync::Arc;

use serde::de::DeserializeOwned;
use serde_json::Value;

use crate::engine::{DownloadEngine, EnqueueRequest};
use crate::errors::{self, DownloaderError};
use crate::events::{EventSink, TaskSnapshot};
use crate::plan::ConfigPatch;

/// 方法名全集。宿主用这张表校验路由，不解释任何方法语义。
pub const METHODS: &[&str] = &[
    "enqueue",
    "pause",
    "resume",
    "cancel",
    "status",
    "list",
    "remove",
    "configure",
];

/// 带 `taskId` 的控制方法载荷（camelCase）。
#[derive(serde::Deserialize)]
#[serde(rename_all = "camelCase")]
struct TaskIdPayload {
    task_id: String,
}

/// 从 JSON 载荷解析出结构化参数。字段缺失、类型错误归为 `DOWNLOADER_INVALID_PARAMS`。
fn parse<T: DeserializeOwned>(payload: &Value) -> Result<T, DownloaderError> {
    serde_json::from_value(payload.clone())
        .map_err(|error| errors::invalid_params(format!("参数解析失败：{error}")))
}

/// 执行一个下载器方法。
///
/// `engine` 是进程级单例，`data_directory` 由宿主传入。返回 `Ok(value)` 的 value
/// 为 `Value::Null` 时表示无返回值；失败时 `Err` 已是 `CODE: message` 渲染串。
pub async fn invoke(
    engine: &Arc<DownloadEngine>,
    method: &str,
    payload: &Value,
) -> Result<Value, String> {
    dispatch(engine, method, payload)
        .await
        .map_err(|error| error.render())
}

async fn dispatch(
    engine: &Arc<DownloadEngine>,
    method: &str,
    payload: &Value,
) -> Result<Value, DownloaderError> {
    match method {
        "enqueue" => {
            let request: EnqueueRequest = parse(payload)?;
            let task_id = engine.enqueue(request).await?;
            Ok(serde_json::json!({ "taskId": task_id }))
        }
        "pause" => {
            let args: TaskIdPayload = parse(payload)?;
            engine.pause(&args.task_id).await?;
            Ok(Value::Null)
        }
        "resume" => {
            let args: TaskIdPayload = parse(payload)?;
            engine.resume(&args.task_id).await?;
            Ok(Value::Null)
        }

        "cancel" => {
            let args: TaskIdPayload = parse(payload)?;
            engine.cancel(&args.task_id).await?;
            Ok(Value::Null)
        }
        "status" => {
            let args: TaskIdPayload = parse(payload)?;
            let snapshot: TaskSnapshot = engine.status(&args.task_id).await?;
            serde_json::to_value(snapshot)
                .map_err(|error| errors::internal(format!("序列化任务快照失败：{error}")))
        }
        "list" => {
            let snapshots: Vec<TaskSnapshot> = engine.list().await;
            serde_json::to_value(snapshots)
                .map_err(|error| errors::internal(format!("序列化任务列表失败：{error}")))
        }
        "remove" => {
            let args: TaskIdPayload = parse(payload)?;
            engine.remove(&args.task_id).await?;
            Ok(Value::Null)
        }
        "configure" => {
            let patch: ConfigPatch = parse(payload)?;
            let config = engine.configure(patch).await;
            serde_json::to_value(config)
                .map_err(|error| errors::internal(format!("序列化配置失败：{error}")))
        }
        other => Err(errors::method_not_found(other)),
    }
}

/// 引擎单例的构造入口（供装配壳调用）。`sink` 为 `None` 时事件静默丢弃。
pub fn build_engine(data_directory: &str, sink: Option<Arc<dyn EventSink>>) -> Arc<DownloadEngine> {
    DownloadEngine::new(data_directory, sink)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn engine(dir: &tempfile::TempDir) -> Arc<DownloadEngine> {
        build_engine(&dir.path().to_string_lossy(), None)
    }

    #[tokio::test]
    async fn methods_are_dispatchable_or_stably_unknown() {
        let dir = tempfile::tempdir().unwrap();
        let engine = engine(&dir);
        assert!(METHODS.contains(&"enqueue"));
        assert_eq!(METHODS.len(), 8);
        let error = invoke(&engine, "not.a.method", &Value::Null)
            .await
            .unwrap_err();
        assert!(error.starts_with("METHOD_NOT_FOUND:"));
    }

    #[tokio::test]
    async fn list_returns_empty_array() {
        let dir = tempfile::tempdir().unwrap();
        let engine = engine(&dir);
        let value = invoke(&engine, "list", &serde_json::json!({}))
            .await
            .unwrap();
        assert_eq!(value, serde_json::json!([]));
    }

    #[tokio::test]
    async fn invalid_params_uses_stable_code() {
        let dir = tempfile::tempdir().unwrap();
        let engine = engine(&dir);
        let error = invoke(&engine, "status", &serde_json::json!({}))
            .await
            .unwrap_err();
        assert!(error.starts_with("DOWNLOADER_INVALID_PARAMS:"));
    }
}
