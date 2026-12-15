# Changelog

本文件记录本项目的所有重要变更。

---

## [0.1.2] - 2026-12-14

### Fixed

- 修复 `logfile.Source` 的并发数据竞争：`Next` / `Resume` / `Close` 共享的文件与游标状态
  统一由互斥锁保护；`LagBytes` 与新增的 `Counters` 只读原子快照，不再访问正在
  open/read/close 的 fd。`go test -race` 下真实 logfile + 心跳/`Snapshot` + 轮转无 race。

- 修复后台 goroutine 生命周期：`Pipeline.Run` 返回前 join heartbeat；`main` 的
  `SIGUSR1` 循环改为可取消、可 join，且 `Stop` 优先于信号风暴，关闭 sink/source 前
  不会再有回调访问 source；`SIGUSR1` 在进程启动早期就注册，避免信号在 pipeline
  就绪前按默认动作终止进程。

- 修复 `Pipeline.Snapshot` 在锁外直接调用 `LagBytes` 的问题：只读取 Source 的原子快照。

- 修复 rename 轮转跳过中间文件：发现路径换 inode 时立即 open 并 pin 住新文件，旧 fd
  排空后按发现顺序切换；A→B→C 三个文件的完整记录都能送达，不丢 B。

- 修复轮转身份检查的 TOCTOU：`checkPath` 改为“一次 open + fstat + 同一 fd 读前缀”，
  不再把 `stat(path)` 与 `open(path)` 拆成两次查询。

- 修复读取中途 copytruncate/就地改写可能产出跨代记录：读取结束后、交给 sink 前再
  校验一次 size 与前缀；坏批次在 ack 前丢弃（`ErrReset`）。path 换 inode 只标记
  `rotated`，不丢弃旧 fd 已读数据。

- 修复 `refreshHead` 可能采纳未经校验的新头：旧前缀不匹配时返回 `ErrReset`；
  `Resume` 校验 cursor 自洽（`HeadLen` 0..64、`Offset>0` 必须有 head、head 与长度
  不一致拒绝），不再持久化“新 head + 旧 offset”。

- 修复 `durable.SyncDir` 的 EINVAL 降级不生效：`syscall.EINVAL` 不是 `os.ErrInvalid`。

- 修复 `recorder` / `state` 新建目录链时未逐级落盘：新增 `durable.EnsureDir`，目录链
  每一级都 fsync 父目录与自身；`file` sink 也统一使用它。

- 修复 v0.1.1 的绝对承诺：旧 fd 的写入只在 drain 窗口内保证不丢，窗口外不在本版本
  保证范围，切换时会记录 warning。v0.1.1 CHANGELOG 中“旧 fd 的后续写入不再丢失”
  仅应理解为窗口内。

### Changed

- 新增配置 `drain_window_ms`（默认 600ms，对应默认轮询间隔 200ms × 3 次）：rename
  轮转后保留旧 fd 的静默窗口可调；窗口到期切换时记录 `drain window expired` warning。

- 心跳/快照新增 `source_rotations`、`source_gone` 字段；`LagBytes` 在 rename 后反映
  当前 path 的新文件，path gone 时返回 unknown 而不是旧 fd 的 size。

- 轮询读取改用 `ReadAt`，不再共享文件偏移，也不需要“读完再 Seek 退回”。

### Tests

- 新增真实 `logfile.Source` + `Pipeline` 心跳/`Snapshot`/轮转/关闭的 `-race` 测试。

- 新增 A→B→C 多轮转、检查中途 rename、读取中途 copytruncate、`refreshHead` 旧前缀
  校验、cursor 自洽校验、drain 窗口外写入边界等用例。

- 新增 `main` 信号循环 join 测试、`Run` join heartbeat 测试、`EnsureDir`/EINVAL 测试。

- 混沌工具新增 `--rotate-every` 与 `--sigusr1-every`，可复现“SIGUSR1 风暴 + 100ms
  rename 轮转 10s”场景，并检查 stderr 无 panic / DATA RACE。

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
