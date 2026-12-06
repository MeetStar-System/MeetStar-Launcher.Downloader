# MeetStar-Launcher.Downloader

MeetStar Launcher 的异步分段下载器内核，以 Git 子模块形式嵌入主仓。

## 职责与边界

- 任务级并发、单任务 HTTP Range 分段并行、连接级并发闸门、断点续传、
  进度节流事件、暂停/取消/恢复、可选 SHA-256 校验、落盘时原子改名。
- 服务器不支持 Range 时退化为单连接顺序写。
- 本仓是内核的唯一实现，不依赖 Tauri；事件经 `events::EventSink` trait 注入。
  主仓 `src-tauri/downloader-bridge/` 经 `#[path]` 把 `src/*.rs` 编译进装配壳。
- 下载对象按通用二进制文件处理，不绑定游戏或账户业务；数据目录由宿主传入。

## 目录

| 路径 | 内容 |
|---|---|
| `Cargo.toml` | crate 定义；依赖版本须与主仓 `src-tauri/downloader-bridge/Cargo.toml` 一致 |
| `src/api.rs` | 方法名 → 处理器分发表（`METHODS`）与 `invoke` 入口 |
| `src/engine.rs` | 任务表、并发闸门、探测、分段调度、续传、进度循环 |
| `src/plan.rs` | 分段切分、退避序列、进度聚合、参数与 URL/路径校验（纯函数） |
| `src/events.rs` | 事件名常量、状态枚举与载荷形状、`EventSink` trait |
| `src/store.rs` | `SegmentWriter` 顺序写句柄、`.part` / `.meta.json` 读写、原子改名、SHA-256 |
| `src/errors.rs` | 稳定错误码前缀与 `CODE: message` 渲染 |

## 落盘布局

`<data_directory>/downloads/<task_id>.part`（部分文件）与 `<task_id>.meta.json`（断点元数据）。
完成时将 `.part` 同盘改名到目标路径；暂停或取消保留两者供 `resume` 续写。

## 构建与验证

```bash
cargo test
cargo fmt --check
```

错误码、command 名、事件名与配置字段的对外契约登记在主仓 `docs/development.md`「契约」。
新增方法时同步 `src/api.rs` 的 `METHODS` 与分发表、主仓 `commands/downloader.rs` 的
`DOWNLOAD_METHODS`、前端 `src/api/downloader.ts`。
