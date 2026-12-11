# Changelog

本文件记录本项目的所有重要变更。

格式遵循 [Keep a Changelog](https://keepachangelog.com/zh-CN/1.1.0/)，
版本号遵循 [语义化版本](https://semver.org/lang/zh-CN/)。

约定：

- 类别固定为 `Added` / `Changed` / `Deprecated` / `Removed` / `Fixed` / `Security`
- **状态文件格式变更**必须在 `Changed` 里显式标注 `state-schema`，
  因为它是唯一需要写迁移代码的变更（见 architecture.md §6）
- 破坏「不变量」的变更不允许发布，只允许修

---

## [Unreleased]

### Added

- **v0 骨架**：单机 daemon，从日志文件读取、按行切分、至少一次投递
- 位置持久化：append-only `state.log` + CRC32C，撕裂尾部按 I6 回退
- 断点续读：跨 `kill -9` / 重启从持久位置继续，不重读
- `epoch` 机制：处理截断与 inode 复用
- 三个 sink：`stdout`、`recorder`（诚实记录器，测试用）、`file`（一条一文件，精确幂等）
- 优雅退出：`SIGTERM` 后 5 秒内刷出并退出
- 混沌测试工装（Python）：`gen.py` / `check.py` / `run.py`，
  把「不丢不重」变成 A1/A2/A3 三条可判定断言
- 文档基线：`docs/requirements.md`（必须满足什么 + 怎么证明）、
  `docs/architecture.md`（怎么做到 + 为什么这么选）

### Fixed

- 源端曾按「读到多少就推进多少」，导致持久化游标落在半条记录之后，
  重启后丢失那半条的前半段。改为只推进到最后一个换行符并把多余字节退回文件。
  回归测试：`TestNextOnlyReturnsCompleteRecords`
- 配置解析容忍 UTF-8 BOM（Windows 编辑器保存 JSON 时的常见情况）

### Security

- 状态文件权限 `0600`，状态目录 `0700`
