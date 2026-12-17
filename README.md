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
| **记录**（record）    | 从流中切分出来的、边界完整的一条日志（可能跨多行）                       |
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

## 当前版本限制（v0.2.0）

当前版本只支持**单源、单流、按行**采集一个具体文件。文件源使用 Linux inotify
提前唤醒，并以 200ms 轮询兜底：

- 不支持多源、glob、多行记录；

- 不做进程内重试与 DLQ：sink 暂时或永久失败时进程按退出码交给 systemd
  （投递端重试/DLQ 尚未包含在本版本）；

- 不提供 metrics endpoint；自监控以每分钟心跳与 `SIGUSR1` 即时快照的日志形式导出；

- 状态目录没有进程锁，`instance_id` 只来自配置（不落盘），`state.log` 没有压实。

轮转与崩溃保证的边界：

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

- 需求文档仍保留“任何轮转不得造成数据丢失”的要求，不因当前实现没做到而把需求降级；
  当前实现与需求之间的差距以本节和 [CHANGELOG](CHANGELOG.md) 为准。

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
  durable/             目录 fsync 等持久化小工具
  pipeline/            编排：read → frame → write → ack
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
