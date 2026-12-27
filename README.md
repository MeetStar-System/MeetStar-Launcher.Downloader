# MeetStar Launcher 下载器

这个 Rust 库负责 MeetStar Launcher 的 HTTP 文件下载。它可以同时下载多个文件，也能用 HTTP Range 把单个文件分段下载。服务器不支持 Range 或无法取得文件大小时，下载器改用单连接顺序写入。

## 暂停与恢复

下载过程中的内容和进度分别保存在宿主数据目录的 `downloads/<task_id>.part` 和 `downloads/<task_id>.meta.json`。暂停和取消会保留这两个文件，移除任务会删除它们。继续分段下载时，下载器从已保存的位置续写。服务器当前不支持分段时，从头下载。

如果任务提供了 SHA-256 摘要，下载器会在交付文件前检查摘要。下载器先尝试把临时文件重命名到目标路径。重命名失败时（例如目标位于另一磁盘），改用复制。

## 本地验证

在下载器仓库根目录运行以下命令。

```sh
cargo fmt --check
cargo test
```

## 在启动器中使用

[主仓](https://github.com/MeetStar-System/MeetStar-Launcher)通过 Git 子模块引用本仓。`src-tauri/downloader-bridge/` 将下载器源码编译进宿主，并通过 `EventSink` 把进度和状态事件传给 Tauri。修改依赖时，同步检查两个仓库的 `Cargo.toml`。

下载方法的分发入口在 [`src/api.rs`](src/api.rs)。新增方法时，同步更新本仓的 `METHODS` 和分发表、主仓 `src-tauri/src/commands/downloader.rs` 的 `DOWNLOAD_METHODS` 以及前端的 `src/api/downloader.ts`。启动器命令、事件和错误码见[主仓开发文档](https://github.com/MeetStar-System/MeetStar-Launcher/blob/main/docs/development.md#契约)。
