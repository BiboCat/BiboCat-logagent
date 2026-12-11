# logagent

Linux 单机日志采集 agent。从**可重放的本地源**读日志，切分成记录、打标记，
以**至少一次**方式交付给 sink，并在进程被杀、机器重启、日志轮转、
下游故障的情况下保证**不丢**、且**重复可被 sink 消除**。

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

## 当前状态与里程碑

**v0 骨架已经能跑通的**：

- 读单个日志文件（轮询，无 inotify）
- 按行切分，半条记录不产出
- 位置持久化（append-only + CRC + 撕裂尾部丢弃）
- 崩溃后续读，`epoch` 处理截断 / inode 复用
- 三个 sink：`stdout`、`recorder`（不去重，测试用）、`file`（一条一文件，精确幂等）
- 优雅退出（`SIGTERM`，5 秒上限）
- 核心不变量的单元测试

| 能力                     | v0  | v1    | v2  | v3  | v4  |
| ---------------------- |:---:|:-----:|:---:|:---:|:---:|
| 源：日志文件（轮询）             | ✅   | ✅     | ✅   | ✅   | ✅   |
| 源：日志文件（inotify + 完整轮转） |     | ✅     | ✅   | ✅   | ✅   |
| 源：容器 CRI 日志            |     |       | ✅   | ✅   | ✅   |
| 源：journald             |     |       |     | ✅   | ✅   |
| 源：网络 push              |     |       |     |     | ✅   |
| 记录切分：行                 | ✅   | ✅     | ✅   | ✅   | ✅   |
| 记录切分：多行 + 静默超时         |     | ✅     | ✅   | ✅   | ✅   |
| 断点续读（状态持久化）            | ✅   | ✅     | ✅   | ✅   | ✅   |
| WAL                    |     | ⚠️ 按需 | ✅   | ✅   | ✅   |
| 死信队列                   |     | ✅     | ✅   | ✅   | ✅   |
| sink：stdout            | ✅   | ✅     | ✅   | ✅   | ✅   |
| sink：recorder（测试用）     | ✅   | ✅     | ✅   | ✅   | ✅   |
| sink：本地文件（精确幂等）        | ✅   | ✅     | ✅   | ✅   | ✅   |
| sink：HTTP 通用           |     | ✅     | ✅   | ✅   | ✅   |
| sink：ES / S3           |     |       | ✅   | ✅   | ✅   |
| sink：Kafka（声明 None）    |     |       |     | ✅   | ✅   |
| 发布：systemd unit + 打包   |     | ✅     | ✅   | ✅   | ✅   |
| 自监控指标                  | 部分  | ✅     | ✅   | ✅   | ✅   |

**v0 缺口的后果，按严重程度排序**（对应 [requirements](docs/requirements.md) 的条目）：

- **没有死信队列**（FR-7）：一条被 sink 永久拒绝的记录会堵死整条流。最该先补。
- **轮转只做检测，没做「排空旧 inode」**（FR-3）：rename 之后写入方可能还持有旧文件。
- **多行记录不支持**（FR-4）：栈追踪会被拆成多条。
- **只有轮询，没有 inotify**（FR-2）：延迟上限等于轮询间隔。

超长行（> `max_line_bytes`）当前会**报错停下**并指明原因，而不是静默截断——
因为截断会产出内容错误的记录且事后极难发现。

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

---

## 目录结构

```
cmd/logagent/          入口：配置、装配、信号、退出码
internal/
  config/              配置结构与校验（JSON，零第三方依赖）
  record/              Record + 幂等键（叶子包，不依赖任何内部包）
  frame/               字节流 → 记录
  source/              Source 接口 + 不透明 Cursor + 错误语义
    logfile/           日志文件源
  sink/                Sink 接口 + Idempotency + Failure 分类
    stdout/            标准输出
    recorder/          诚实记录器（不去重，测试用）
    file/              本地文件（一条一文件，精确幂等）
  state/               唯一有权推进进度的 Tracker + append-only Store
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

---

## 阅读顺序

1. [术语](#术语) —— 先建立共同词汇
2. [requirements.md#12-边界](docs/requirements.md#12-边界) —— 为什么"恰好一次"做不到
3. [architecture.md#2-核心不变量](docs/architecture.md#2-核心不变量) —— 六条宪法
4. [architecture.md#4-两个水位](docs/architecture.md#4-两个水位) —— 设计的枢纽
5. `internal/state/state.go` —— 唯一能推进进度的 API
6. `internal/pipeline/pipeline.go` —— 那五行顺序
7. `tools/chaos/check.py` —— "不丢不重"到底怎么判定
