# logagent

Linux 单机日志采集 agent。从**可重放的本地源**读日志，切分成记录、打标记，
以**至少一次**方式交付给 sink；在下方「当前版本限制」声明的边界内保证**不丢**，
且**重复可被 sink 消除**。

## 文档

| 文件                                           | 作用                           |
| -------------------------------------------- | ---------------------------- |
| [docs/requirements.md](docs/requirements.md) | 系统**必须满足什么**，以及**怎么证明**它被满足了 |
| [docs/architecture.md](docs/architecture.md) | **怎么做到的**，以及**为什么这么选**       |
| [CHANGELOG.md](CHANGELOG.md)                 | 每个版本**变了什么**                 |

---

## 术语

| 术语                | 含义                                              |
| ----------------- | ----------------------------------------------- |
| **源**（source）     | 日志从哪里来。本项目只接受**可重放**的源                          |
| **流**（stream）     | 一个有独立读取位置的字节序列，用 `StreamID` 标识                  |
| **游标**（cursor）    | 「读到哪儿了」的不透明标记，由源自己解释，内核不解析                      |
| **记录**（record）    | 从流中切分出来的、边界完整的一条日志（当前版本按行切分；多行记录尚未支持）          |
| **`epoch`**       | 位置语义的代际编号。源被轮转 / 截断 / inode 复用时自增               |
| **幂等键**           | `(StreamID, Epoch, Offset, Length)` 四元组的摘要，用于去重 |
| **水位**（watermark） | 一个进度值。本项目有两个：读取水位、确认水位                          |
| **sink**          | 日志的下游终点                                         |
| **死信队列**（DLQ）     | 永久失败的记录的去处，防止一条毒记录堵死整条流                         |
| **lag**           | 源端已经产生、但还没被 sink 确认的数据量（字节或秒）                   |



---

## 快速开始

```bash
# 编译（交叉编译到 Linux，开发机可以是任意平台）
make build          # → bin/logagent（本机平台）
make cross          # → bin/logagent-linux-amd64 / arm64

# 校验配置
./bin/logagent --check --config configs/logagent.example.json

# 跑单元测试
make test

# 跑混沌测试：随机 kill -9 后验证不丢不重
make build && python3 tools/chaos/run.py --binary ./bin/logagent

# 轮转 + SIGUSR1 风暴场景（rename 每 100ms 一次，持续约 10s）
make chaos-rotate

# 轮转 + kill -9 + SIGUSR1 + SIGTERM 组合场景
make chaos-full
```

最小可用配置：

```json
{
  "instance_id": "web-01",
  "state_dir": "/var/lib/logagent",
  "sources": [{ "path": "/var/log/app/app.log" }],
  "sink": { "type": "stdout" }
}
```

`sink.type` 是必填项。`stdout` 不提供持久化保证，适合调试或交给 journald；
要求 agent 侧确认落盘的场景请显式选 `file` / `recorder`。

---

## 当前版本限制（v0.2.1）

当前版本只支持**单源、单流、按行**采集一个具体文件。文件源使用 Linux inotify
提前唤醒，并以 200ms 轮询兜底：

- 不支持多源、glob、多行记录、HTTP sink；
- 不提供 metrics endpoint；自监控以每分钟心跳与 `SIGUSR1` 即时快照的日志形式导出；
- 状态目录没有进程锁，`instance_id` 只来自配置（不落盘），`state.log` 没有压实；
- DLQ 只追加，不自动清理、不自动轮转、不设保留期、不自动回放，也不提供回放工具；
  磁盘增长由运维负责。

### 投递端保证（v0.2.1）

- **sink 暂时失败不再退出**：`Retryable` / `Backoff` 在进程内退避重试，不设最大
  重试次数，不推进水位；退避从约 200ms 起逐次翻倍、封顶约 30s，`Backoff` 的
  `Hint` 大于 0 时按它等待；等待可被 SIGTERM / context 取消。不新增重试配置项。
  未包装或无法分类的错误按 `Retryable` 处理，不会被当作永久失败写 DLQ。
- **永久失败按记录隔离**：sink 能指出一条永久失败记录（`RecordError`，索引相对
  本次传入切片）时只把该条写 DLQ；没有可靠索引、索引越界或一次有多条永久失败时，
  改为逐条发送来定位。批内其余正常记录必须继续送达，不能因一条毒记录把整批写
  DLQ 或停流。批次只剩一条时直接按该条处理，避免非法索引导致的死循环。
- **DLQ 先持久化再跳过**：位置为 `<state_dir>/dlq/<sha256(StreamID)>.jsonl`，
  目录 `0700`、文件 `0600`；每条记录是 `v=1` 的 JSONL，包含 `stream`、稳定幂等键
  `key`、完整 `record`（保留 `data`/`data_b64`/`width`/`read_at`）、
  `failure=permanent`、`error` 与 `recorded_at`。每条记录写完后 fsync 文件，之后
  才允许从待发送列表移除；文件首次创建后 fsync 父目录。
- **启动准备**：正式启动在开始采集前创建并校验 `<state_dir>/dlq/`，并在目录内
  创建临时文件做可写探针（写入、fsync 文件、fsync 目录、关闭并删除）。已有目录
  必须是真实目录（非符号链接）、权限恰为 `0700`、属主为当前运行用户，任一不符
  启动失败（退出码 1），不会自动 chmod。已有 DLQ 文件权限不是 `0600`、属主不符
  或是符号链接时拒绝写入、不 ack。`--check` 只校验配置，不创建目录、不打开文件、
  不写任何文件。
- **DLQ 失败即停止**：DLQ 打开、追加、文件 fsync、目录 fsync、运行期文件身份或
  长度检查失败时，不 ack、不继续发送后续记录、不推进水位，以永久错误退出
  （退出码 1）；`dlq_records` 不加。DLQ Writer 的关闭纳入 5 秒退出总预算。
- **DLQ 的崩溃语义**：崩溃可能留下最后一行半条 JSON；本版不加 CRC，解析时跳过
  坏行。下次真实追加前会检查文件尾，并在需要时先补一个 `\n`，让新记录从独立行
  开始；旧半行仍保留。只追加的语义不变。
- **确认时机**：批内其余记录都成功送达或永久失败记录都已 fsync 进 DLQ 后，才对
  原批次批尾 ack 一次；DLQ 写成功本身不等于水位立即前进。批内所有记录都进 DLQ
  时不再调用 `sink.Write`，但仍执行这一次 ack。取消优先于失败分类：取消期间返回
  的错误即使被包装成 Permanent 也不写 DLQ；只有在途写成功且整批已有归宿时才
  允许完成 ack。
- **指标与告警**：心跳与 SIGUSR1 输出 `send_failures`（每次 `Write` 返回错误）、
  `retry_failures`（每次因 Retryable/Backoff 进入重试）、`dlq_records`（每条记录
  成功写入 DLQ 并 fsync）。每成功写入一条 DLQ 记录至少有一条 warning（含 stream、
  key、failure 与最多 512 字节的错误摘要），不包含记录载荷；重试期间已读出未确认
  的 in-flight 字节继续计入 `lag_bytes`。
- **退出码**：`0` 正常退出 / SIGTERM 完成有界清理 / context 取消；`1` 配置、状态、
  超长行、交接文件丢失、DLQ 写/fsync 等无法继续的错误；`2` 保留语义位，当前版本
  不再产生（sink 的 Retryable/Backoff 不退出）；`3` 启动时源路径不存在。
- **多进程与 DLQ 文件**：多个进程共用同一个 `state_dir` 仍不受支持，DLQ 也不提供
  进程锁。`instance_id` 变化会对应新的 `StreamID` 和新的 DLQ 文件。
- **权限与外部修改边界**：`state_dir` 本身不校验权限；`dlq/` 的 `0700` 保护以
  `state_dir` 不被 group/other 可写为前提。运行中外部删除、替换或截断 DLQ 文件
  会在检查点被发现并导致停止，但不属于支持范围；检查与 ack 之间仍有并发竞态，
  运维应在进程停止后清理 DLQ 文件。

### 轮转与崩溃保证的边界

- **轮转交接**：已发现文件的身份写入 `<state_dir>/handoff/<hash>.json` 并 fsync 后，
  才允许 pin/切换；当前文件也会记账。只要文件仍在源路径所在目录树中（包括被改名），
  即使进程在发现后、读完前被 `kill -9`，重启后仍会按发现顺序找回，不跳过。
- **明确不保证**：agent 停机期间外部进程删除或压缩已轮转文件；文件出现后在 agent
  打开并写入交接日志之前就被改名/删除；文件被移出源路径所在目录树；文件被就地
  截断/改写导致身份或前缀不匹配；文件被 unlink 后进程重启（旧进程的 fd 无法跨进程
  存活）。这些情况下系统必须告警或失败关闭，不能伪装成已读到文件末尾。
- **交接日志损坏**、CRC/版本不匹配，或 cursor/日志要求的待读文件无法定位时，进程以
  退出码 1 失败关闭，不忽略日志、不重建列表、不跳过该条目去读更晚的文件。
- **drain 窗口**：rename 轮转后旧 fd 只保留到 `drain_window_ms`（默认 600ms）的静默
  窗口。窗口内写入旧 fd 的数据不丢；窗口外的写入不在保证范围内，切换时记录 warning。
- **inotify 只优化发现延迟**：事件丢失、队列溢出或 inotify 初始化失败都不会影响
  正确性（轮询兜底）；溢出后会做一次目录树重扫。事件队列溢出期间出现又消失、
  已经不在磁盘上的文件无法恢复。
- **drain 窗口与多轮转**：A→B→C 的完整记录按发现顺序送达；崩溃恢复保证的是已写入
  交接日志的文件，不包含“尚未被发现”的边界。
- **投递阻塞会延长源端窗口**：源端的轮转发现与交接登记只在 `Next` 调用时发生。
  sink 重试（以及任何投递阻塞）期间不调用 `Next`，期间发生的多轮轮转可能跳过未登记
  的中间文件，源端 lag 也不会刷新。该窗口在 v0.2.0 源端实现中已经存在，v0.2.1 的
  无限重试会把它延长到 sink 恢复为止；本版不改变源端轮转、drain、inotify 机制，
  也不承诺这段期间的多轮轮转不丢；当前批次和已读出的 in-flight 字节仍按本版规则
  保证不丢。
- 需求文档仍保留“任何轮转不得造成数据丢失”的要求，不因当前实现没做到而把需求降级；
  当前实现与需求之间的差距以本节和 [CHANGELOG](CHANGELOG.md) 为准。

从 v0.2.0 升级：`state.log` 的 schema 仍为 1，可直接读取；首次启动（或 DLQ 目录
尚不存在时）会创建 `<state_dir>/dlq/` 并做校验/探针。如果运维预先创建了该目录，
必须满足 `0700`、当前运行用户属主、非符号链接，否则启动失败并返回退出码 1，
不会自动修正权限。已有 DLQ 文件在第一次写入时同样会校验权限/属主/符号链接。

从 v0.1.3 升级：`state.log` 的 schema 仍为 1，可以直接读取；首次启动会创建交接日志。
升级前只存在于内存、尚未写入交接日志的 pending 文件无法在升级后恢复，升级后新发现的
文件才享有跨进程交接保证。

---

## 目录结构

```
cmd/logagent/          入口：配置、装配、信号、退出码
internal/
  config/              配置结构与校验（JSON，零第三方依赖）
  record/              Record + 幂等键（叶子包，不依赖任何内部包）
  frame/               字节流 → 记录
  source/              Source 接口 + 不透明 Cursor + 错误语义
    logfile/           日志文件源（轮转交接、身份查找、inotify）
  sink/                Sink 接口 + Idempotency + Failure 分类
    stdout/            标准输出
    recorder/          诚实记录器（不去重，测试用）
    file/              本地文件（一条一文件，精确幂等）
  state/               唯一有权推进进度的 Tracker + append-only Store
  dlq/                 死信队列目录准备、append + fsync、v1 JSONL
  durable/             目录 fsync 等持久化小工具
  pipeline/            编排：read → frame → deliver（重试/隔离/DLQ）→ ack
  version/             版本常量
docs/                  需求文档 + 架构文档
tools/chaos/           混沌测试工装（Python）
```

依赖方向是单向的，`record` / `frame` / `config` 是叶子，
`sink` / `source` / `state` 互不依赖，只有 `pipeline` 认识三者。
加一个新 source 或新 sink 不需要改内核。

---

## 技术选型

| 选择         | 理由                                                                                         |
| ---------- | ------------------------------------------------------------------------------------------ |
| **Go**     | 瓶颈是把混沌工装建起来跑起来，不是极限性能；多流并发的形状与 Go 天然匹配；单静态二进制、交叉编译省事；生态里 Filebeat / Promtail 都是 Go，有大量前例可查 |
| **零第三方依赖** | 构建不需要网络，审计面小。配置用标准库 `encoding/json`                                                        |
| **编译期插件**  | sink / source 用接口 + `switch` 分发，不做 `.so` 动态加载——避免 ABI、跨库内存管理、卸载时序问题                        |

---

## 平台

目标：Linux（systemd 系），x86_64 / arm64，内核 ≥ 4.18。

开发可以在 Windows / macOS 上做：平台相关代码被隔离在
`internal/source/logfile/stat_linux.go`，并带 `!linux` 降级实现。
混沌测试需要 Linux（用到 `SIGKILL` 与 POSIX 文件语义），建议用 WSL 或容器。
