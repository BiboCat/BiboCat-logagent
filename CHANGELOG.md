# Changelog

本文件记录本项目的所有重要变更。

---

## [0.2.0] - 2026-12-16

### Added

- 轮转交接日志：`<state_dir>/handoff/<sha256(StreamID)>.json`，保存已发现但尚未证明
  被 state cursor 越过的文件身份（`(dev, ino)`、前缀指纹、路径提示）；不保存 offset
  或 ack，不推进水位。完整快照原子替换（临时文件 + fsync + rename + 目录 fsync），
  CRC32C 校验，单日志最多 4096 条。当前文件也会记账。

- 按身份查找待读文件：当前 path、上次路径提示、源目录树扫描；扫描不跟随符号链接、
  不跨文件系统、深度上限 8、最多访问 50000 个目录项，结果固定顺序；待读文件在轮到
  时按身份打开。

- `source.EpochStarter` 与 `state.Tracker.ResetTo`：文件源进入新 epoch 时由
  `StartEpoch` 返回确定的非空起始 cursor，Pipeline 先 `ResetTo` 落盘再读取；`state.log`
  schema 仍为 1。`Reset` 保留给尚未支持 `EpochStarter` 的源。

- Linux inotify watcher：监听源目录与当前文件，只做唤醒；初始化/监听失败回退轮询，
  `IN_Q_OVERFLOW` 触发目录树重扫，`Close` 关闭 fd 并 join 读取 goroutine。

- 源端恢复测试与 kill -9 注入：覆盖 R-01～R-18 的源端场景与 H1～H10（发现前后、
  pin 前后、`StartEpoch`/`ResetTo` 前后、B 部分 ack、B 读完未切 C、B 改名、A 丢失
  但有 pending 等）；新增 inotify 失败回退、溢出重扫、关闭 join 与空状态/交接日志
  重放测试。

- `make chaos-full`：轮转 + kill -9 + SIGUSR1 + SIGTERM 的组合场景。

### Changed

- drain 窗口按真实经过时间判断 `drain_window_ms`，不再按检查次数判断；inotify
  唤醒频率远高于轮询间隔时不会提前关闭旧 fd。

- 恢复分支明确化：当前文件找不到但交接日志还有 pending 时，记录告警并从最早、
  可定位的 pending 继续，不按当前 path 打开更晚文件；pending 丢失、当前文件已失效
  且仍有 pending、交接日志损坏时返回 `ErrHandoffLost` 失败关闭（退出码 1）。

- state cursor 为空而交接日志非空时，从最早条目保守重放且不额外自增 epoch；state
  cursor 非空、当前文件不在交接日志中时，不把它追加到列表中（兼容 v0.1.3 升级）。

- `lag_bytes` 的 Source 侧统计补充交接日志里尚未打开、按路径提示 stat 的 pending；
  无法取得可信大小时仍输出 `lag_known=false`。

- 删除已不再使用的 `openLocked`/`takePendingLocked` 路径，切换统一走 pending 队列与
  `StartEpoch`/`ResetTo`；旧测试仍可通过 `Resume("")` 兼容路径通过。

### Documentation

- `docs/requirements.md` 在 FR-3 增加轮转交接、失败关闭、外部删除边界与事件驱动
  轮询兜底的规范性要求，不写版本进度或实现现状。

- `docs/architecture.md` 补充交接日志格式与写入顺序、恢复分支、身份查找、inotify
  边界、`EpochStarter`/`ResetTo` 和新的恢复分支 R11/R12；同步更新 Source/State
  契约与并发模型说明。

- `README.md` 更新为 v0.2.0 限制：写清交接日志保证、明确不保证的边界、inotify
  回退、交接损坏失败关闭、drain 窗口、v0.2.1 投递端尚未包含，以及从 v0.1.3
  升级的影响（升级前内存 pending 不可恢复）。

- `CHANGELOG.md` 增加本条目。

### Known limitations

- 本版本只做源端完整轮转，不含 v0.2.1 的进程内重试与 DLQ：sink 暂时/永久失败时
  仍按原行为退出并由 systemd 重启；不会丢已确认数据，但会停流直到重启。

- 仍不包含多源/glob/多流、多行、HTTP sink、systemd 运维化、metrics endpoint、
  `instance_id` 持久化、state 目录进程锁、完整 WAL/状态压实等（见计划文件的范围）。

- 明确不保证的轮转边界见 README「当前版本限制」：停机期间外部删除/压缩、发现前
  就被改名/删除、移出源目录树、就地截断/改写、unlink 后进程重启、事件队列溢出
  期间出现又消失的文件。

- 从 v0.1.3 升级时，升级前只在内存中、尚未写入交接日志的 pending 文件无法恢复；
  升级后新发现的文件才受交接日志保护。`state.log` schema 不变，无需迁移。

## [0.1.3] - 2026-12-15

### Changed

- `lag_bytes` 从“当前路径未读字节”改为“源端已生成、但尚未被 sink 确认的字节”：
  Source 统计当前 fd 剩余字节 + 所有已 pin 的轮转文件，Pipeline 再加上已读出但
  尚未 ack 的在途批次。`sink.Write` 阻塞时在途批次仍计入 lag，不再显示为 0。
- 心跳/快照新增 `lag_known`：路径消失、fd 无法 stat 等不可信场景输出
  `lag_known=false`（`lag_bytes=-1`），与可信的 `lag_known=true` / `lag_bytes=0`
  明确区分。
- 当前版本“只支持 1 个源”的校验移入配置 `Validate`，`--check` 与正常启动共用同一条
  判断，不再出现检查通过、启动拒绝；错误仍为 `ErrInvalid` 并定位到 `sources` 字段。
- SIGTERM 有界退出改为覆盖整个进程的 5 秒总预算：独立看门狗不等待业务 goroutine、
  日志锁或 sink 锁；停止读取、join 后台循环、关闭 sink 任一步卡住都会在超时后
  以非零码强制退出，正常路径仍走完 `Run → join → sink.Close` 并返回 0。

### Fixed

- 修复路径持续消失期间切换到 pinned 轮转文件时重复计入 `source_gone` 的问题：
  同一次持续路径消失只计数一次。
- 修复 lag 只覆盖当前 path、忽略已 pin 轮转文件和已读出未 ack 批次的问题。

### Documentation

- `docs/requirements.md` 只保留规范性需求：移除 FR-3/FR-4 的“当前实现边界”与
  “当前实现选择”，以及 FR-4/FR-9 的“v1 起”“v2 起”等进度措辞。
- `docs/architecture.md` 修正与代码不一致的现状：去掉“R1–R8 已实现”、旧 `Seek`
  描述、未创建的 `state/instance_id` / `state.version`；补充 lag 统计口径，
  恢复分支表改为设计契约并指向 README 的实际能力与限制。
- `README.md` 新增「当前版本限制（v0.1.3）」，写明单源/单流/按行、轮询与 drain
  窗口边界、内存 pinned 队列的崩溃窗口，以及该问题留待 v0.2.0 完整轮转。

### Known limitations

- **多轮转 pinned 文件在进程异常退出时仍可能丢失**：B 只存在于内存 pin 队列中；
  如果 A 排空后切换到 B、但 B 尚未消费时进程被杀，重启只会按当前路径打开 C，B 被
  跳过。本版不修这个窗口，也不对外承诺“A→B→C 在崩溃下不丢”；该问题进入 v0.2.0
  的“完整轮转”验收，必须用 `kill -9` 覆盖。需求文档仍保留“任何轮转不得造成数据丢失”。

### Tests

- 新增多源 `--check`/启动共用校验、锁定 sink 时在途 lag、A→B 轮转后 B 未读的 lag、
  当前 fd + 多个 pinned 文件 lag 求和、`lag_known=false` 与 0 的区分、`source_gone`
  不重复计数，以及阻塞 Source / Sink.Write / Sink.Close 时 SIGTERM 5 秒退出与
  非零超时退出码的子进程测试。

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
