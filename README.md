# logagent

Linux 单机日志采集 agent。从**可重放的本地源**读日志，切分成记录、打标记，
以**至少一次**方式交付给 sink，并在进程被杀、机器重启、日志轮转、
下游故障的情况下保证**不丢**、且**重复可被 sink 消除**。

需求与设计的权威文档：

- [docs/requirements.md](docs/requirements.md) —— 要做什么、做到什么程度、怎么验收
- [docs/architecture.md](docs/architecture.md) —— 接口契约、两个水位、状态文件格式、崩溃恢复分支

---

## 当前状态：v0 骨架

**能跑通的**：

- 读单个日志文件（轮询，无 inotify）
- 按行切分，半条记录不产出
- 位置持久化（append-only + CRC + 撕裂尾部丢弃）
- 崩溃后续读，`epoch` 处理截断/inode 复用
- 三个 sink：`stdout`、`recorder`（不去重，测试用）、`file`（一条一文件，精确幂等）
- 优雅退出（`SIGTERM`，5 秒上限）
- 核心不变量的单元测试

**明确还没做的**（都已在文档里标了 v1）：

| 缺口 | 影响 | 对应需求 |
|---|---|---|
| 死信队列 | 一条毒记录会堵死整条流 | FR-7 / D6 |
| 重试与退避 | sink 抖动会导致进程重启 | FR-6 |
| 多行记录 | 栈追踪会被拆成多条 | FR-4 |
| inotify | 只有轮询延迟 | FR-2 |
| 多流并发 | v0 单源单流 | architecture §6 |
| WAL | 无（依赖源端保留期） | requirements §8 |
| 轮转的完整跟随 | 只做检测，未做"排空旧 inode" | FR-3 |
| 指标导出 | 仅日志 | FR-9 |

超长行（> `max_line_bytes`）当前会**报错停下**并指明原因，而不是静默截断——
故意选这个方向，因为截断会产出内容错误的记录且事后极难发现。

**v0 的定位是：把最难的状态机和崩溃恢复在零并发下跑对。**
并发、inotify、WAL 都是后面增量加的东西，它们不该和"正确性"同时学。

---

## 快速开始

```bash
# 编译（交叉编译到 Linux，开发机可以是任意平台）
make build          # → bin/logagent（本机平台）
make cross          # → bin/logagent-linux-amd64 / arm64

# 校验配置
./bin/logagent --check --config configs/logagent.example.json

# 跑单元测试（其中 -race 会抓并发 bug）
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

## 六条不变量

改代码前请对照。任何改动违反其中一条即为缺陷。

| | 不变量 | 违反后果 |
|---|---|---|
| **I1** | 持久化进度只在 sink 返回成功之后推进 | 丢数据 |
| **I2** | WAL 回收只跟随确认水位，不跟随读取水位 | 丢数据 |
| **I3** | 每个流的进度单调且**连续**，跳批即报错 | 静默丢数据 |
| **I4** | 持久化进度必须落在记录边界上 | 恢复时产出截断记录 |
| **I5** | 幂等键必须稳定，任何时候重算结果相同 | 去重失效 |
| **I6** | 状态损坏时回退（重复）而非前进（丢失） | 丢数据 |

这些不是口号，是能被测试证明的：

- I1 / I3 → `internal/state/state_test.go`（`ErrGap` 拒绝推进）
- I4 → `internal/frame/frame_test.go`（半条记录不产出、Width 记账自洽）
- I5 → `internal/record/record_test.go`（键与内容无关、不同元组不碰撞）
- I6 → `internal/state/store_file_test.go`（撕裂尾部被丢弃）

---

## 建议的阅读顺序

1. [docs/requirements.md §4](docs/requirements.md) —— 为什么"恰好一次"做不到
2. [docs/architecture.md §3](docs/architecture.md) —— 两个水位
3. `internal/state/state.go` —— 唯一能推进进度的 API
4. `internal/pipeline/pipeline.go` —— 那五行顺序
5. `internal/frame/frame.go` —— 半条记录为什么不能产出
6. `tools/chaos/check.py` —— "不丢不重"到底怎么判定

---

## 平台

目标：Linux（systemd 系），x86_64 / arm64，内核 ≥ 4.18。

开发可以在 Windows/macOS 上做：平台相关代码被隔离在
`internal/source/logfile/stat_linux.go`，并带 `!linux` 降级实现。
混沌测试需要 Linux（用到 `SIGKILL` 与 POSIX 文件语义），建议用 WSL 或容器。
