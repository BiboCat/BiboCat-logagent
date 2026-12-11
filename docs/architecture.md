# logagent 架构与状态机

| 项 | 值 |
|---|---|
| 文档版本 | v0.1 |
| 关联文档 | [requirements.md](requirements.md) |
| 读者 | 实现者 |

本文档定义**接口契约**、**两个水位**、**状态文件磁盘格式**、**崩溃恢复分支**。需求层面「为什么不丢不重」的论证见 requirements.md §4。

---

## 1. 分层与依赖方向

```
         cmd/logagent          （main：读配置、装配、信号）
                │
                ▼
         internal/pipeline     （唯一的编排者：串起 源→切分→投递→确认）
        ╱        │        ╲
       ▼         ▼         ▼
  internal/   internal/  internal/
   source      sink       state
       │         │         │
       └────┬────┴────┬────┘
            ▼         ▼
     internal/record  internal/frame
                │
                ▼
         internal/config
```

**依赖规则（必须遵守）**：

| 规则 | 原因 |
|---|---|
| `record`、`frame`、`config` 不依赖任何其他内部包 | 它们是叶子，改动成本最低 |
| `source`、`sink`、`state` 互相**不依赖** | 三者可独立替换、独立测试 |
| 只有 `pipeline` 认识三者 | 编排逻辑集中在一处，改流程只改一个文件 |
| 具体实现（`source/logfile`、`sink/file`）只依赖对应接口包 | 加一个新源/新 sink 不触碰内核 |
| `record` 绝不知道 inode、路径、文件格式 | 它是纯数据单元 |

**关键约束：核心只认识「不透明游标 + 字节流」**，不认识 inode / offset / 路径。这是 D3 的落地方式：v1 只有 file 一个源，但接口按 journald（cursor）、容器 CRI、push→WAL 三种未来形态设计过，三者都能装进来。

---

## 2. 接口契约

### 2.1 Source

```go
type Cursor string   // 不透明。由具体 Source 解释，核心绝不解析

type Source interface {
    ID() record.StreamID
    Resume(cursor Cursor) error
    Next(ctx context.Context) (data []byte, next Cursor, err error)
    Close() error
}
```

**契约要点**：

1. **可重放性**：同一个 `Cursor` 重放必须得到同样的字节序列。不满足它的东西（网络 push socket）不能直接实现本接口——必须先落成本地 WAL，再把 WAL 当作 Source。
2. **`ID()` 跨重启稳定**，且包含 `instance_id`。
3. **返回的字节必须落在记录边界上**（本项目最容易被误实现的一条）。对按行切分的源来说，`data` 的最后一个字节必须是分隔符；不完整的尾部由 Source 自己退回或缓冲。若 Source 只顾"读了多少就推进多少"，持久化位置就会落在记录中间，重启后从半条记录中间开始读，**那半条的前半段永久丢失**。这条有回归测试：`internal/source/logfile/logfile_test.go` 的 `TestNextOnlyReturnsCompleteRecords`。
4. `Next` 返回的 `next` 只是**候选位置**，尚未成为事实。只有经过 `state.Acknowledge` 才写入磁盘。
5. `Next` 返回的 `data` 归调用方所有：Source 保证返回后不再改写该切片（否则跨 goroutine 传递会读到被覆盖的内存——经典的 slice 别名 bug）。

错误语义：

| 错误 | 含义 | 上层动作 |
|---|---|---|
| `ErrSourceGone` | 文件被删 / pod 被回收 | 标记流消失，计数告警，不阻塞其他流 |
| `ErrTruncated` | 文件变短（copytruncate） | `epoch++`，从 0 重读 |
| `ErrReset` | 位置语义失效（inode 复用、指纹不匹配） | `epoch++`，从 0 重读 |
| `ErrLineTooLong` | 单条记录超过 `max_line_bytes` | **停下来报错**，不静默截断 |

### 2.2 Sink

```go
type Idempotency int    // Exact | Eventual | None
type Failure int        // Retryable | Backoff | Permanent

type Sink interface {
    Name() string
    Idempotency() Idempotency
    Write(ctx context.Context, batch []record.Record) error
    Close(ctx context.Context) error
}
```

**三条契约**（每条都是踩过坑的）：

1. **`Write` 返回 `nil` 表示「这批已持久化」**。只有 `nil` 才能让确认水位前进。
2. **批次是原子单位**：要么全部成功，要么整体返回错误由核心整批重试。不支持「部分成功」——那会让确认水位无法单调推进，并且需要记录「第 3/7/9 条没成功」这种状态，会毁掉恢复逻辑的简洁性。（除非 sink 原生支持逐条 ack。）
3. **实现必须幂等或能容忍重试**：核心可能因崩溃恢复而重发已成功的批次。

**核心不实现去重**（D4）。核心只保证 P1（至少一次）和 P2（键稳定）。去重是 sink 的契约。

### 2.3 State

```go
type Batch struct {
    Stream  record.StreamID
    Epoch   uint64
    From    source.Cursor   // 读这批之前的位置，必须等于当前持久位置
    To      source.Cursor   // 这批之后的位置
    Offset  uint64          // To 对应的字节偏移（仅可观测用）
    Records []record.Record
}

type Tracker struct { /* ... */ }

func (t *Tracker) Position(stream record.StreamID) (Position, bool)
func (t *Tracker) Acknowledge(ctx context.Context, b Batch) error
func (t *Tracker) Reset(ctx context.Context, stream record.StreamID, reason string) error
```

**刻意不提供 `SetCursor` / `SetOffset`**。`Acknowledge` 是**唯一**能推进进度的入口——这是 I1 的物理保证：你无法把「推进进度」和「sink 已确认」分开调用。

`Acknowledge` 的校验：

- `b.From != 当前持久游标` → 返回 `ErrGap`，**拒绝推进**（I3：跳批即丢数据）
- `b.Epoch != 当前 epoch` → 返回错误（epoch 变更必须走 `Reset`）
- 校验通过后才持久化

---

## 3. 两个水位

```
   源文件 ──read──▶  readCursor（内存）  ──send──▶  sink
                          │                          │
                          │              sink 返回 nil │
                          ▼                          ▼
                   ┌──────────────────────────────────────┐
                   │  DurableCursor（磁盘，唯一的事实）    │
                   └──────────────────────────────────────┘
                            ▲
                    ack 水位（有 WAL 时与 WAL 回收水位分离）
```

| 水位 | 存在哪 | 谁推进 | 用途 |
|---|---|---|---|
| **readCursor** | 内存 | 每次 `Next` 成功 | 下一次从哪读 |
| **DurableCursor** | 磁盘 | **只有** sink 返回 `nil` 之后 | 重启后从哪恢复 |
| **WAL 回收水位** | 磁盘 | ack 之后 | 决定哪段 WAL 可以删除（I2） |

**无 WAL 时（v1 默认）**：两个水位合一，`DurableCursor` 就是「已确认」位置。崩溃后从 `DurableCursor` 重读源文件 → 重发 → 产生重复 → 被 sink 幂等吃掉。这就是 checkpoint-on-ack。

**有 WAL 时（按需）**：`readCursor` 可越过 `DurableCursor`，只要数据已 fsync 进 WAL。此时：

- I1 变为 `readOffset ≤ WAL_end`（读到的一定已落 WAL）
- I2 要求 **WAL 回收只能跟 ack 水位**，绝不能因为「已经读完了」就删 WAL。这是最经典的丢数据 bug 来源。

**无 WAL 的前提条件**：`源端保留时长 >> sink 最长故障时长`。否则源被 logrotate 删掉，那段就真丢了。

---

## 4. 状态文件磁盘格式

### 4.1 设计选择

**append-only 的 JSON Lines + 每行 CRC**，而不是「原地改写一个文件」。

| 选择 | 理由 |
|---|---|
| append-only | 原地改写被撕裂会一次性毁掉所有流的进度；append 最坏只毁最后一行 |
| 每行带 CRC | 断电/撕裂可检测 |
| 一行一个流的最新进度 | 加载 = 逐行读，`last-wins per stream` |
| JSON | 可人眼调试。性能不是瓶颈（只在 ack 后写，且可批量） |

### 4.2 文件

| 路径 | 内容 |
|---|---|
| `<state_dir>/instance_id` | 本机实例标识，首次启动生成 |
| `<state_dir>/state.log` | 进度记录，append-only |
| `<state_dir>/state.version` | 格式版本号，用于升级迁移 |

`state.log` 每行：

```json
{"v":1,"stream":"file://7f3a@/var/log/app/app.log","epoch":3,"cursor":"{\"ino\":123,\"off\":456}","offset":456,"updated":"2024-01-01T00:00:00Z","crc":"a1b2c3d4"}
```

`crc` = CRC32C(该行除 `crc` 字段外的规范化 JSON 字节)。

### 4.3 加载与恢复

```
1. 打开 state.log
2. 逐行读，解析 + 校验 crc
   - 某行 crc 失败或 JSON 不完整 → 停止，丢弃该行及之后所有行（I6：回退不前进）
   - 同一 stream 出现多次 → 后面的覆盖前面的
3. 加载完成后，重写为紧凑形态（tmp + fsync + rename），减少下次加载时间
4. 若 state.version 与程序不匹配 → 走迁移；迁移失败则按 I6 保守回退
```

**I6 的落地**：任何校验失败都解释为「可能没送到」→ 用更早的进度 → 重发 → 被幂等吃掉。**宁可重，不可丢。**

### 4.4 写入顺序（每一步都不能换位置）

```
sink.Write(batch) 返回 nil
      │
      ▼
  追加一行到 state.log（覆盖该 stream 最新进度）
      │
      ▼
  fdatasync(state.log)          ← 这一步之后，进度才算成立
      │
      ▼
  返回 Acknowledge 成功
```

**组提交**：为保证吞吐，允许把多个流的 ack 攒到一个 fsync 组里（每 50–200 ms 或每 1–4 MiB 触发一次）。但**必须先 fsync 再向上返回成功**，否则就是 I1 的反例。

---

## 5. 崩溃恢复分支

启动时对每个流走这张表。**这是实现的核心，也是混沌测试要逐条覆盖的对象。**

| 分支 | 条件 | 动作 | 是否可能重复 |
|---|---|---|---|
| **R1** | `state.log` 不存在 | 全新启动，所有流从 0 | — |
| **R2** | `state.log` 尾部撕裂 | 丢弃最后一条不完整行，用之前的进度 | 是（安全） |
| **R3** | 源路径不存在 | 标记 `gone`，计数告警，不阻塞其他流 | — |
| **R4** | 源 inode 变了 | 若旧 inode 仍可读则先排空；`epoch++`；从 0 读新文件 | — |
| **R5** | 源变短（`offset > size`） | `epoch++`，从 0 重读 | 否 |
| **R6** | 头部指纹不匹配 | 判定为 inode 复用；`epoch++`，从 0 重读 | — |
| **R7** | 持久化位置不在记录边界上 | **理论上不应发生（I4）**。若发生：回退到本记录起点重读 | 是（安全） |
| **R8** | sink 不可达 | 进度不动，退避重试，`lag` 上升，超阈值告警 | 是（安全） |
| **R9** | 永久失败（poison） | 写 DLQ → 跳过并推进水位 → 计数告警 | — |
| **R10** | 状态版本不匹配 | 迁移；失败则保守回退 | 是（安全） |

**注意 R3 的隐藏损失**：agent 停机期间如果 logrotate 把文件转走并压缩/删除，那段数据永久丢失。缓解手段见 requirements.md §11（保留期 > 最长停机时间），以及 v2 的 journald 方案。

---

## 6. 并发模型演进

刻意分期引入并发。**v0 零并发**，因为它已能验证全部核心不变量。

| 阶段 | 模型 | 验证什么 |
|---|---|---|
| **v0** | 单 goroutine，轮询单文件，阻塞式 | 状态机、两个水位、崩溃恢复 |
| **v1** | 每流一个 reader goroutine；sender 串行 | 多流、轮转、inode 复用 |
| **v2** | sender 按 `stream` 哈希分到 N 个 worker（同流串行、跨流并行） | 吞吐、保序 |
| **v3** | WAL 写入者独立 goroutine + 组提交 | 全量 |

**保序规则**：同一个 `stream` 上任何时刻**最多一个在途批次**。跨流可并发。

**背压规则**：所有 channel 必须有界。有界即背压，无界即 OOM。

---

## 7. 目录结构

```
.
├── docs/
│   ├── requirements.md        需求文档
│   └── architecture.md        本文档
├── cmd/logagent/main.go       入口：配置、装配、信号、退出码
├── internal/
│   ├── config/                配置结构与校验（JSON，零第三方依赖）
│   ├── record/                Record + 幂等键（叶子包）
│   ├── frame/                 字节流 → 记录（行 / 多行）
│   ├── source/                Source 接口 + Cursor + 错误语义
│   │   └── logfile/           日志文件源（v0：轮询；v1：inotify）
│   ├── sink/                  Sink 接口 + Idempotency + Failure
│   │   ├── stdout/            标准输出
│   │   ├── recorder/          诚实记录器（不做去重，测试用）
│   │   └── file/              本地文件（按 id 一文件一记录，精确幂等）
│   ├── state/                 Tracker（唯一有权推进进度）+ Store
│   ├── pipeline/              编排
│   └── version/               版本常量
└── tools/chaos/               混沌测试工装（Python）
```

---

## 8. 每次改动的自检清单

提交前逐条问：

1. 我有没有在 `sink.Write` 返回 `nil` **之前**推进进度？（I1）
2. 我有没有因为「读完了」而回收某段缓冲区，而不是因为「确认了」？（I2）
3. 我的 ack 是否可能跳过一个批次？（I3）
4. 我持久化的位置是否一定落在记录边界上？（I4）
5. 我重算的幂等键是否可能和上次不同？（I5）
6. 状态损坏时，我的代码是往前走还是往后退？（I6）
7. 新增的 channel 有界吗？
8. 我是否在跨 goroutine 传递了可能被复用的 slice？
