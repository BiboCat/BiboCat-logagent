# Changelog

本文件记录本项目的所有重要变更。

---

## [0.2.5] - 2026-12-30

### Changed

- 实例名（含默认主机名）禁止包含 ASCII `@`，源路径仍可包含该字符。
- 轮转搜索跳过深度 8 以外的同设备子目录时，每次扫描汇总告警并报告是否命中。

### Fixed

- 恢复时先同步已有状态文件再使用进度，避免连续故障导致已采用的进度回退。同步失败停止启动。
- 从空文件开始采集时，在首批投递前持久化缺失的起点指纹，不提前确认数据。
- 多行模式在读完启动时已有的完整行前暂停静默超时，避免慢重放提前切分。已保存的切点仍优先。
- 未打开的后继路径与记录的文件身份不符时，积压量报告未知。

### Upgrade notes

- 保持 state schema 1、流标识和幂等键算法。先用运行账号执行 `--check`。
  改名会产生新流，可能重采。请先评估历史进度，保留完整状态、日志及输出。
- 旧版本已投递但未保存的身份无法追溯补齐。若升级前已发生进度回退，需先核对切点与交接记录。

### Known limitations

- 单独还原或深度回退进度可能复用历史键或丢失跨代超时切点。仍只保存最新切点。
- 同 inode 原地改写且采样前缀相同时仍可能覆盖旧输出。建议使用 rename + create。
- 搜索范围外的旧文件可能漏采。深度告警不扩展恢复范围。

---

## [0.2.4] - 2026-12-26

### Added

- 提供 systemd 服务、Ubuntu amd64 的 deb 包和 Linux amd64、arm64 的 tar.gz 包。
  使用独立 logagent 账号，安装后手动启用，卸载保留配置和业务数据。详见[部署说明](docs/deployment.md)。

### Changed

- file 输出根和分片目录要求运行用户所有且权限为 `0700`，输出文件要求 `0600`、单链接。
  file 模式拒绝多硬链接源。stdout 和 recorder 保留原有输入策略。
- 配置中只有 `sources[i].multiline` 允许显式指定 null，含义为关闭多行。

### Fixed

- 修复标准错误管道写满后停机看门狗无法退出的问题。5 秒预算覆盖最终错误日志。
- 修复 file 分片可被符号链接重定向、换名硬链接可绕过输入检查的问题。
- 修复 state 和 recorder 扫描无换行残尾时内存随尾部长度增长的问题。
  完整长行分块校验，进程内 recorder 修复失败时停止投递。
- 修复 Windows 测试路径的 JSON 转义及测试忽略存储初始化错误的问题。

### Upgrade notes

- `state.log` schema 仍为 1。保留实例名、源路径和完整状态目录。
  升级前按 [README](README.md) 核对配置、属主、目录权限及链接数。

### Known limitations

- 深度回退进度可能复用幂等键或改变多行切分。不要单独清空或回滚 `state.log`。

## [0.2.3] - 2026-12-25

### Changed

- 同一 `state_dir` 同时只允许一个实例运行。启动时先取得排他锁，再加载状态、修复残尾和
  打开输出。第二个实例获取锁失败时退出，退出码 1。`--check` 不加锁、不创建文件或目录。
- 恢复前先只读检查状态、交接日志、启用的多行边界和 recorder 输出。遇到未知状态版本、
  已换行的非法 JSON 或 CRC 不匹配时，保留原件并退出，退出码 1。只有确认读到 EOF 且
  所有检查通过后，才会截去未换行的残尾并执行 `fsync`。
- 文件源仅接受普通文件。配置检查和运行时都拒绝采集本实例的持久化输出及其别名。
  恢复和轮转重开时重新核对文件身份，打开无写端的 FIFO 不再阻塞。
- 状态目录及私有子目录须归运行用户所有、权限为 `0700`。锁、状态、交接日志、多行边界、
  DLQ 和 recorder 输出须为运行用户所有的普通文件，权限为 `0600`，拒绝符号链接和多重硬链接。

### Fixed

- 修复首次读取或扩展短文件前缀时，可能将改写前的数据与改写后的指纹一同保存，
  导致重启后跳过新内容的问题。
- 修复 rename 轮转后旧文件仍在写入半行时提前切换的问题。每次观测到字节增长都重新
  计算静默时间，切换前再次检查旧文件。停止增长的残行不阻塞交接。
- 修复读取 `state.log` 时同时返回部分数据和错误，可能误截断状态文件的问题。
  读取或 `Stat` 失败时保留原件并报错退出。
- 修复 recorder 重开文件或短写后重试时，新记录接到残缺 JSON 后面的问题。
  已写完的记录原样保留，包括重复交付的记录。
- 修复 `multiline.timeout_ms` 和 `drain_window_ms` 将显式 `null` 当作省略、
  过大的毫秒值转换为 `time.Duration` 时溢出的问题。
- 修复停机期间同一 inode 被改写后，再次启动可能把已确认的当前文件当作后继文件，
  产生额外 epoch 并重复投递的问题。
- 修复多行记录跨批重放时，新的超时可能提前拆分记录并覆盖原结束位置的问题。
  未确认记录按已保存的边界收尾，迟到的续行独立处理。
- 修复从已有交接日志恢复或首次接管待采集文件时未初始化 inotify 的问题。
  初始化失败时告警并回退到轮询。
- 修复持久化 cursor 无法解析或字段矛盾时反复尝试切换 epoch 的问题。
  进程报告错误并以退出码 1 退出，保留状态文件和交接日志。

### Upgrade notes

- `state.log` schema 仍为 1。v0.2.2 的合法状态、交接日志和多行边界可直接读取，无需迁移。
- 升级前停止旧实例，备份状态目录和 recorder 输出，按 [README](README.md) 核对属主和权限。
  启动时不会自动修改已有对象的属主或权限。recorder 的父目录可以共享，输出文件须独立。
- 两个时间参数均只接受整数，最大值为 `9223372036854` 毫秒。省略时多行超时为 2000ms，
  轮转静默窗口为 600ms。仅 `drain_window_ms` 允许显式指定 0，仍使用默认窗口。

### Known limitations

- 旧文件持续在静默窗口内增长时，即使一直没有换行，也会延迟接管新文件。
  投递阻塞期间未发现的轮转文件、静默窗口结束后写入旧文件的数据仍可能漏采。
- 文件前缀之外的等长改写可能无法识别。交付仍为至少一次，投递成功但尚未持久化确认时，
  重启后可能以相同幂等键重发。

## [0.2.2] - 2026-12-21

### Added

- 多行记录：`sources[].multiline` 支持 `start_pattern`（RE2，必填）和 `timeout_ms`
  （省略时 2000ms，显式值必须 > 0）。匹配起始行开始新记录；未闭合记录中的非起始行作为
  续行；无未闭合记录且不匹配的行、空行按单行/普通行处理。记录 `Data` 去掉整条记录最后
  一行行尾、保留内部换行，`Width` 覆盖全部原始字节，`Offset` 为第一条行起始偏移，
  `Length = len(Data)`，`ReadAt` 为记录形成并交给 Pipeline 的时刻；幂等键公式不变。
- 静默超时：从最后一条完整物理行被读入开始计时，每条新完整行重置；没有换行符的半行不
  参与计时、永不产出。超时只结束当前未闭合记录；超时不产生错误。普通 EOF 不是收尾
  信号。超时后迟到的续行按新记录/单行记录处理，不拼回上一条。
- 新增 `source.LineSource`（`NextLines`，完整物理行、宽度、起始 offset、结束 cursor、
  稳定 `PositionKey`）与 `source.RecordSource`（记录批次）契约；`logfile.Source`
  实现行级接口并保留 `Next` 兼容适配；Pipeline 改为只消费完整记录批次，不再使用
  `frame.Line` 按换行切分源数据。单行模式和多行模式都经过同一个包装器。
- 新包 `internal/source/multiline`：单行/多行规则、超时状态机、记录批次、旧 epoch
  收尾与 `ErrReset` 延迟、生命周期/`EpochStarter`/lag/counter 转发。包装器不持锁阻塞
  在行源等待中，心跳/SIGUSR1 可安全读取 pending/lag 快照。
- 超时边界持久化：`<state_dir>/multiline/<sha256(StreamID)>.json`，目录 `0700`、
  文件 `0600`、真实目录/普通文件/非符号链接/属主校验；文件含版本、stream、CRC32C 和
  稳定边界键列表（当前至多一个条目）。只在返回批次包含“由静默超时结束”的记录时写入，
  先同目录临时文件 → 完整写入 → fsync → rename → 目录 fsync，再交给 Pipeline；写/读/
  校验失败不返回该批、不 ack、退出码 1。`StartEpoch` 在旧 epoch 记录确认后清理旧边界。
  边界文件不是 ack，不推动 `state.log`。
- 稳定边界键使用文件身份 `(dev, ino)` + 行结束 offset，不使用随文件增长变化的 head 指纹；
  `source.Cursor` 与 `state.log` 格式/schema 保持 `1` 不变。
- 指标：心跳和 SIGUSR1 新增 `pending_records`（包装器未闭合记录数，0/1）和
  `pending_bytes`（未闭合记录已缓冲原始字节数）；`lag_bytes` 包含源未读、包装器已读入
  未交付字节和 Pipeline 在途字节，源侧未知时整体保持 `lag_known=false`；`records_read`
  按交给 Pipeline 的记录数、`bytes_read` 按记录 `Width` 之和计；`source_rotations` /
  `source_gone` 经包装器转发。
- 配置：`sources[].multiline` 结构与校验（非法正则/空 pattern/显式 timeout <= 0/未知
  字段拒绝），`--check` 仍无任何文件系统副作用。示例配置增加多行示例。
- 测试：新增 M-01～M-31 对应的行接口、单行/多行分组、超时/半行/迟到续行/入口超时、
  CRLF/字段/Key、max_line_bytes、轮转/截断、边界文件格式/权限/损坏/失败、稳定键 head
  增长、取消、指标与 `--check` 用例；新增 H13 真实超时边界 + kill -9 恢复子进程测试，
  以及决策 A 无边界重启重放测试。
- 真实进程测试覆盖：多行分组与超时边界落盘、单行模式不创建 multiline 目录、多行启动
  准备目录、非法正则 `--check` 退出码 1 且无副作用。

### Changed

- Pipeline 输入从 `source.Source` 改为 `source.RecordSource`；交付、重试、逐条隔离、
  DLQ 和退出码语义不变，`state.Batch.From/To/Offset` 按最后一条返回记录的 `End` 与
  `Width` 计算。
- 记录切分从 Pipeline 移到 `multiline` 包装器；`internal/frame` 保留行切分工具和既有
  行为测试，但 Pipeline 不再使用它。
- 正式启动仅在配置了 `multiline` 时准备并校验 `<state_dir>/multiline/`；单行模式不
  创建、不校验、不读取、不删除边界文件。`--check` 始终不产生文件系统副作用。
- 文档：`README.md`、`docs/architecture.md`、示例配置更新为 v0.2.2 行为；
  `docs/requirements.md` 保持只写需求，不写入本版进展或计划。
- 版本号更新为 `0.2.2`（`internal/version.Version`、Makefile 默认值与 CI 构建参数）。

### Upgrade notes

- `state.log` schema 仍为 1，旧状态文件可直接加载，无迁移。旧配置没有 `multiline` 时
  行为按单行模式保持，且不会创建 `<state_dir>/multiline/`。
- 旧配置开启 `multiline` 后，正式启动会创建并校验 `<state_dir>/multiline/`
  （缺失时 `durable.EnsureDir` 创建为 `0700`；已有目录必须真实、非符号链接、`0700`、
  当前运行用户属主，否则启动失败、退出码 1，不自动 chmod）。`--check` 不创建目录。
- 边界文件在第一次由静默超时结束的批次时才创建；单行模式忽略外部遗留的边界文件。
  配置变更不是热重载；修改多行规则/`timeout_ms` 可能改变未确认数据的切法。
- 边界文件只保留最新一条：崩溃恢复保证覆盖正常崩溃和 `state.log` 末尾撕裂/最多回到
  最后一条 ack；若 `state.log` 损坏回退跨过已被覆盖的旧边界，重放切法和幂等键可能
  变化。外部删除边界文件与“尚未保存边界”不可区分，不在崩溃恢复保证范围内。

### Known limitations

- 超时按 agent 实际观察时间计算，进程停止/崩溃/停机期间的时间不计入；重启后没有已保存
  边界时从确认位置重放并重新计时，停机期间写入的续行可能并入重新形成的记录。旧边界
  仍用于恢复已经切出的记录。
- 投递阻塞（含 sink 重试）期间包装器不会被调用，超时、轮转发现和源端 lag 刷新延迟到
  恢复后补做；恢复调用时若已超过超时，先收尾并返回旧记录，不先读取新行。该窗口内的
  多轮轮转仍不保证。
- 旧 epoch 记录在 `ErrReset` / `ErrTruncated` 之前先交付；读后身份确认失效的当前批次
  作废，不按旧 epoch 交付。未闭合的半行永不产出。
- 多行仅支持起始行模式 + 静默超时；不支持 continuation pattern、negate、内置预设、
  `max_lines`、多源/glob、CRI、journald、网络 push、HTTP sink、systemd、metrics endpoint、
  完整 WAL、热重载、state 目录进程锁、DLQ 清理/回放。
- 非 Linux 平台没有 `(dev, ino)` 身份时，多行模式遇到空稳定键失败关闭；单行模式不受
  影响。生产目标仍为 Linux。
- `max_line_bytes` 限制整条多行记录；超限永久错误，不截断、不拆条。`ReadAt` 是记录形成
  并交给 Pipeline 的时间，不是业务时间。

## [0.2.1] - 2026-12-19

### Added

- 投递端进程内重试：`Retryable` / `Backoff` 不再退出进程，不设最大重试次数，不推进
  水位。Retryable 从约 200ms 起逐次翻倍、封顶约 30s，成功或移出永久失败记录后
  清零；Backoff 的 `Hint > 0` 按 Hint 等待，`Hint <= 0` 回落到指数退避；等待可被
  context 取消，不持 Pipeline/日志/sink 锁。未包装错误和未知 `Failure` 枚举值按
  `Retryable` 处理。
- `sink.RecordError` 可选错误类型：包含 `Op`、`Index`、`HasIndex`、`Failure`、
  `Hint`、`Err`。索引相对本次 `Write` 收到的切片，不表示前缀已成功；`HasIndex`
  显式表示索引是否有意义。`sink.Classify` 优先识别 `RecordError`，再识别
  `SinkError`，未知失败按 `Retryable`。
- 永久失败逐条隔离：合法索引只把对应记录写 DLQ；无索引、索引越界或一次多条永久
  失败时改逐条发送；批内全部永久失败后仍对原批次批尾 ack 一次；逐条模式只作用于
  当前逻辑批次。sink 返回错误时可能已部分写入，Pipeline 必须重发 pending 中所有
  其余记录。
- 新包 `internal/dlq`：DLQ 位置 `<state_dir>/dlq/<sha256(StreamID)>.jsonl`，目录
  `0700`、文件 `0600`，`v=1` JSONL 行包含 `stream`、`key`、`record`
  （`sink.WireRecord`，保留 `data`/`data_b64`/`width`/`read_at`）、
  `failure=permanent`、`error`、`recorded_at`。每条记录写完并 fsync 后才计数和
  允许跳过；首次创建文件后 fsync 父目录。
- 启动准备：正式启动在采集前创建/校验 DLQ 目录并做可写探针（`O_EXCL`、`0600`、
  写入、fsync 文件、fsync 目录、关闭并删除）。已存在目录须为真实目录、`0700`、
  当前用户属主、非符号链接，否则启动失败（退出码 1），不自动 chmod；`--check` 不
  创建目录、不打开文件、不写文件。
- DLQ 运行期检查：已有文件 `0600`/属主/符号链接校验；失败尾行在下一次真实追加前
  补 `
` 并与新记录一起 fsync；追加前后按路径校验文件身份（dev/ino）和长度，
  失败不 ack、不继续发送、退出码 1；Writer 关闭纳入 5 秒退出预算。
- 指标：心跳与 SIGUSR1 新增 `retry_failures`、`dlq_records`，保留 `send_failures`；
  每条 DLQ 记录至少一条 warning（stream、key、failure、最多 512 字节错误摘要，
  不含载荷），非法索引回退另有 warning。
- 测试：覆盖 D-01～D-20、H11（DLQ fsync 后、ack 前崩溃）和 H12（sink 成功、ack
  前崩溃）的真实 state/DLQ 崩溃恢复，DLQ 权限/启动探针/坏尾行/运行期删除替换
  截断/写入与 fsync 失败、重试退避与取消、逐条隔离、部分成功重发、真实进程的
  DLQ 启动校验与 `--check` 副作用。

### Changed

- `Sink.Write` 契约澄清：返回 nil 表示整个传入批次已持久化；返回错误时可能已部分
  写入，调用方必须重发所有未确认记录；同一逻辑批次允许被多次调用，且必须接受长度
  为 1 的批次。
- 退出码：`0` 正常退出/SIGTERM/context 取消；`1` 配置、状态、超长行、交接丢失、
  DLQ 写/fsync 等永久错误；`2` 保留语义位，当前版本不再产生；`3` 启动时源路径
  不存在。sink 暂时失败不再通过退出交给 systemd。
- `dlq_records` 按成功写入并 fsync 的记录数计；`retry_failures` 按进入重试的失败
  次数计；`send_failures` 按每次失败的 `Write` 调用计。
- `docs/requirements.md` 只调整 FR-6/FR-7/FR-9 的规范性措辞（不写版本进度）；
  `docs/architecture.md` 增加投递失败处理与 DLQ 章节、更新 Sink 契约与恢复分支；
  `README.md` 更新为 v0.2.1 当前限制。`state.log` schema 仍为 1，DLQ 的 `v=1` 独立。
- 版本号更新为 `0.2.1`（`internal/version.Version`、Makefile 默认值与 CI 构建参数）。

### Upgrade notes

- 从 v0.2.0 升级不需要迁移 `state.log`。首次启动会准备 `<state_dir>/dlq/`；如果
  该目录已存在，必须满足 `0700`、当前运行用户属主、非符号链接，否则启动失败并
  返回退出码 1，需要运维先修正权限。
- 此前依赖退出码 2 判断 sink 暂时失败并交给 systemd 重启的部署，需要改为观察
  `send_failures` / `retry_failures` / 心跳与日志；sink 暂时失败现在会让进程保持
  运行并持续重试。
- 已有 DLQ 文件在首次写入时校验 `0600`、属主与最终一级符号链接；不合规时拒绝
  写入且不 ack。

### Known limitations

- 重试不设上限，也没有主动告警通道；sink 永久不可用时进程保持运行且不 ack。
- 投递阻塞（含重试）期间不调用 `Source.Next`，源端轮转发现与源端 lag 刷新窗口会
  延长到 sink 恢复为止；当前批次与已读出的 in-flight 字节仍不丢，但不承诺这段
  期间的多轮轮转不丢。本版不改变源端轮转、drain、inotify 机制。
- DLQ 只追加，不清理、不轮转、不设保留期、不提供回放工具、不加 CRC；崩溃可能
  留下最后一行半条 JSON，解析时跳过坏行。
- 运行中外部删除/替换/截断 DLQ 文件只在检查点被检测；检查与 ack 之间仍有并发
  竞态，不属于支持范围。`state_dir` 本身不校验权限，`dlq/` 的 `0700` 保护以
  `state_dir` 不被 group/other 可写为前提。
- 多个进程共用同一个 `state_dir` 仍不受支持，DLQ 不提供进程锁；`instance_id` 变化
  会产生新的 `StreamID` 与新的 DLQ 文件。
- 仍不支持多源/glob/多行、HTTP sink、metrics endpoint、systemd 运维化、完整 WAL。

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
