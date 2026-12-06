//! MeetStar 异步下载器内核：任务并发、HTTP Range 分段、断点续传、进度事件。
//!
//! 边界：本 crate 是子模块仓 `MeetStar-Launcher.Downloader/` 的唯一实现，可独立
//! `cargo test`；主仓 `src-tauri/downloader-bridge/` 经 `#[path]` 把这些源文件
//! 编译进装配壳。内核不依赖 tauri，事件经 `EventSink` trait 注入。
//!
//! 平台：仅 Windows 与 macOS（与主仓一致）。下载对象按通用二进制文件处理，
//! 不绑定游戏或账户业务。数据目录由宿主传入，落盘布局见 `store.rs`。

pub mod api;
pub mod engine;
pub mod errors;
pub mod events;
pub mod plan;
pub mod store;

pub use api::{invoke, METHODS};
pub use engine::DownloadEngine;
pub use errors::DownloaderError;
pub use events::{EventSink, TaskSnapshot, TaskState};
pub use plan::{ConfigPatch, DownloadConfig};
