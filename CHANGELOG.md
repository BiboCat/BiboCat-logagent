# Changelog

本文件记录本项目的所有重要变更。

---

## [0.1.1] - 2026-12-13

### Fixed

- 修复载荷缺少 `width`：记录现在带 `width`（含行分隔符的原始字节数），
  `length` 仍是内容字节数；CRLF 行可以按 `width-length == 2` 判定并逐字节还原。

- 修复 `Record.End()` 在 CRLF 下少 1 字节：优先按 `Width` 计算。

- 修复非法 UTF-8 被 `encoding/json` 静默替换成 `U+FFFD`：原始字节写入 `data_b64`，
  `length`/`width` 仍按原始字节计。

- 修复空文件或不足 64 字节的文件启动后，重启时 head 指纹从短变长被误判为换文件，
  导致 `epoch++` 全量重读、幂等键不稳定。

- 修复运行期截断后立即涨回未被捕获：身份检查提前到每次读取之前，并区分
  rename 与同 inode 就地改写；同 inode 改写立刻 `epoch++`，不再按旧 offset 读取。

- 修复 rename 后旧 fd 被立即关闭：旧 fd 先读到 EOF，连续 3 次轮询无新字节才切换。

- 修复 `rm` 后 agent 以退出码 0 静默停采：路径消失时保留旧 fd 并等待，
  路径重现后重新判身份继续采集；旧 fd 的后续写入不再丢失。

- 修复目录项未落盘：`file` sink 的 rename 后、`recorder` 与 `state.log`
  创建后都 fsync 父目录；`state.Load` 截断撕裂尾部后也 fsync 文件。

- 修复缺少 `sink.type` 时静默回落到不持久化的 `stdout`：现在必填并在启动时报错。

- 修复 `batch.*` 与 `sources[].tags` 被配置接受却完全不生效：配置解析不再静默忽略未知字段。

- 修复退出码无法区分故障类型：0 正常、1 永久错误、2 sink 暂时错误、3 启动时源不存在。

- 修复 agent 停采时没有可观测信号：每分钟输出 heartbeat，并支持 `SIGUSR1` 即时快照。

- 修复 `config.MaxLineBytes` 注释与实际执行上限不一致。

---

## [Unreleased]

### Added

- **v0 骨架**：单机 daemon，从指定日志文件读取、按行切分、至少一次投递

- 位置持久化：append-only `state.log` + CRC32C，撕裂尾部按 I6 回退

- 断点续读：跨 `kill -9` / 重启从持久位置继续，已确认部分不重读
  （在途批会重发，产生重复）

- `epoch` 机制：检测截断与 inode 复用，位置语义失效时自增 epoch 并从头重读

- 三个 sink：`stdout`、`recorder`（诚实记录器，测试用）、`file`（一条一文件，精确幂等）

- 优雅退出：`SIGTERM` 后 5 秒上限内关闭 sink 并退出（无待刷出的缓冲）

- 混沌测试工装（Python）：`gen.py` / `check.py` / `run.py`，
  把「不丢」「键稳定」「键不碰撞」变成 A1/A2/A3 三条可判定断言
  （重复率只统计，不判定）

- 文档基线：`docs/requirements.md`（必须满足什么 + 怎么证明）、
  `docs/architecture.md`（怎么做到 + 为什么这么选）

### Fixed

- 源端曾按「读到多少就推进多少」，导致持久化游标落在半条记录之后，
  重启后丢失那半条的前半段。改为只推进到最后一个换行符并把多余字节退回文件。
  回归测试：`TestNextOnlyReturnsCompleteRecords`

- 配置解析容忍 UTF-8 BOM（Windows 编辑器保存 JSON 时的常见情况）

### Security

- 状态文件权限 `0600`，状态目录 `0700`
