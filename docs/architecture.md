# logagent 架构与状态机

| 项 | 值 |
|---|---|
| 文档版本 | v0.2 |
| 职责 | **只回答：怎么做到的，以及为什么这么选** |
| 读者 | 实现者、贡献者 |

**本文件不包含**：

| 内容 | 去哪 |
|---|---|
| 术语定义 | [README#术语](../README.md#术语) |
| 系统必须满足什么 | [requirements.md](requirements.md) |
| 进度与路线图 | [README#当前状态与里程碑](../README.md#当前状态与里程碑) |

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

**关键约束：内核只认识「不透明游标 + 字节流」**，不认识 inode / offset / 路径。
这是 D3 的落地方式：v0/v1 只有 file 一个源，但接口按 journald（cursor）、容器 CRI、
push→WAL 三种未来形态设计过，三者都能装进来。

---

## 2. 核心不变量

这六条是实现的宪法。任何改动违反其中一条即为缺陷，且必须有对应的测试守着。

| 编号 | 不变量 | 违反后果 | 守护测试 |
|---|---|---|---|
| **I1** | 持久化进度**只能**在 sink 返回成功之后推进 | 丢数据 | `state_test.go`（`ErrGap` 拒绝推进） |
| **I2** | WAL 回收**只能**跟随确认水位，绝不能跟随读取水位 | 丢数据 | 待补（WAL 未实现） |
| **I3** | 每个流的持久化进度必须**单调递增且连续**；跳过一批即视为丢数据，必须报错而非静默接受 | 静默丢数据 | `state_test.go`（`TestAcknowledgeRejectsGap`） |
| **I4** | 持久化进度必须**落在记录边界上** | 恢复时产出被截断的记录 | `logfile_test.go`（`TestNextOnlyReturnsCompleteRecords`）、`frame_test.go` |
| **I5** | 幂等键必须**稳定**：同一记录任何时候重算结果相同 | 去重失效 → 永久重复 | `record_test.go` |
| **I6** | 状态损坏时**回退（产生重复）而不是前进（产生丢失）** | 丢数据 | `store_file_test.go`（撕裂尾部被丢弃） |

**I6 的落地方式**：状态文件校验失败 → 丢弃最后一个不完整记录 → 用更早的进度重读 →
重发 → 被 sink 幂等吃掉。**宁可重，不可丢**，这是全局默认取值（D7）。

**I3 为什么是"必修项"的来源**：确认水位不允许跳批，所以一条被 sink 永久拒绝的记录
会堵死整条流。唯一的合法出口是 DLQ——写 DLQ 之后水位才被允许越过它（FR-7）。

---

## 3. 接口契约

### 3.1 Source

```go
type Cursor string   // 不透明。由具体 Source 解释，内核绝不解析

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
3. **返回的字节必须落在记录边界上**（本项目最容易被误实现的一条）。若 Source 只顾"读了多少就推进多少"，持久化位置就会落在记录中间，重启后从半条记录中间开始读，**那半条的前半段永久丢失**。详见 §5.1。
4. `Next` 返回的 `next` 只是**候选位置**，尚未成为事实。只有经过 `state.Acknowledge` 才写入磁盘。
5. `Next` 返回的 `data` 归调用方所有：Source 保证返回后不再改写该切片（否则跨 goroutine 传递会读到被覆盖的内存——经典的 slice 别名 bug）。

错误语义：

| 错误 | 含义 | 上层动作 |
|---|---|---|
| `ErrSourceGone` | 文件被删 / pod 被回收 | 标记流消失，计数告警，不阻塞其他流 |
| `ErrTruncated` | 文件变短（copytruncate） | `epoch++`，从 0 重读 |
| `ErrReset` | 位置语义失效（inode 复用、指纹不匹配） | `epoch++`，从 0 重读 |
| `ErrLineTooLong` | 单条记录超过 `max_line_bytes` | **停下来报错**，不静默截断（D12） |

### 3.2 Sink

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

1. **`Write` 返回 `nil` 表示「这批已持久化」**。只有 `nil` 才能让确认水位前进（I1）。
2. **批次是原子单位**：要么全部成功，要么整体返回错误由内核整批重试。不支持「部分成功」——那会让确认水位无法单调推进，并且需要记录「第 3/7/9 条没成功」这种状态，会毁掉恢复逻辑的简洁性。（除非 sink 原生支持逐条 ack。）
3. **实现必须幂等或能容忍重试**：内核可能因崩溃恢复而重发已成功的批次。

**内核不实现去重**（D4）。内核只保证 P1（至少一次）和 P2（键稳定）。去重是 sink 的契约。

### 3.3 State

```go
type Batch struct {
    Stream  record.StreamID
    Epoch   uint64
    From    source.Cursor   // 读这批之前的位置，必须等于当前持久位置
    To      source.Cursor   // 这批之后的位置
    Offset  uint64          // To 对应的字节偏移（仅可观测用）
    Records []record.Record
}

func (t *Tracker) Position(stream record.StreamID) (Position, bool)
func (t *Tracker) Acknowledge(ctx context.Context, b Batch) error
func (t *Tracker) Reset(ctx context.Context, stream record.StreamID, reason string) error
```

**刻意不提供 `SetCursor` / `SetOffset`**。`Acknowledge` 是**唯一**能推进进度的入口——
这是 I1 的物理保证：你无法把「推进进度」和「sink 已确认」分开调用。

`Acknowledge` 的校验：

- `b.From != 当前持久游标` → 返回 `ErrGap`，**拒绝推进**（I3）
- `b.Epoch != 当前 epoch` → 返回错误（epoch 变更必须走 `Reset`）
- 校验通过后才持久化

Go 没有 typestate，编译器帮不上忙，所以只能用「让错误写法写不出来」来替代。

---

## 4. 两个水位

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

**无 WAL 时（v0/v1 默认）**：两个水位合一，`DurableCursor` 就是「已确认」位置。
崩溃后从 `DurableCursor` 重读源文件 → 重发 → 产生重复 → 被 sink 幂等吃掉。
这就是 checkpoint-on-ack。

**有 WAL 时（按需）**：`readCursor` 可越过 `DurableCursor`，只要数据已 fsync 进 WAL。此时：

- I1 变为 `readOffset ≤ WAL_end`（读到的一定已落 WAL）
- I2 要求 **WAL 回收只能跟 ack 水位**，绝不能因为「已经读完了」就删 WAL。
  这是最经典的丢数据 bug 来源：看到「我读完了」就把 WAL 删了，但 sink 还没确认。

**无 WAL 的前提条件**：`源端保留时长 >> sink 最长故障时长`。
否则源被 logrotate 删掉，那段就真丢了。

---

## 5. 记录切分与轮转检测

这一节把 requirements 里 FR-3 / FR-4 的「必须做到」翻译成「用什么信号、怎么处理」。

### 5.1 记录边界：为什么必须在这里推进

一条硬约束：**Source 只在记录边界上推进游标**。

按行切分的源，读到 64 KiB 时最后一个字节很可能不是换行符。如果这时整个推进游标，
持久化的位置就落在记录中间（破坏 I4）。重启后从那里 `seek`，那半条记录的前半段
就再也读不到了——**永久丢失**。

实现方式（`source/logfile`）：

1. 读到 `n` 字节后，用 `LastIndexByte` 找最后一个 `\n`
2. 只消费到该位置（`consumed = idx + 1`）
3. 多余字节用 `Seek(consumed-n, io.SeekCurrent)` **退回文件**，下次再读
4. 整块没有换行符 → 退回全部，安静等待（写入方还没写完，是正常状态）

这个 bug 真实发生过：端到端测试里 `state.log` 出现 `cursor.off=65536` 而
`offset=65502`，差值正好是那条未闭合记录的字节数。回归测试：
`TestNextOnlyReturnsCompleteRecords`。

### 5.2 字节记账

`frame.Frame` 同时带 `Data` 和 `Width`（含分隔符的原始字节数）。
偏移记账必须用 `Width` 而不是 `len(Data)+1`——后者遇到 CRLF 会产生 1 字节漂移，
同样破坏 I4。

`frame.Line` 的 `Pending()` 对 logfile 源恒为 0（因为 Source 已保证边界）。
它在这里是一层防御性检查，真正会发挥作用的场合是：换成天然按条目分条的源
（journald、WAL），或 v1 引入多行记录后边界不再等于换行符。

### 5.3 超长行

单条记录超过 `max_line_bytes` 时，**扩大读取窗口**重试（几何增长，上限即
`max_line_bytes`），而不是无限吃内存。到上限仍无分隔符 → 返回 `ErrLineTooLong`。

选择报错而不是静默截断（D12）：截断会产出内容错误的记录，而且它占一个**正常的位置键**，
事后极难发现。让 agent 停下来并报清楚原因，符合「宁可停住，不可丢」。

### 5.4 轮转检测

四种形态的信号与处理：

| 形态 | 检测信号 | 处理 |
|---|---|---|
| `rename` 轮转 | 路径处 `(dev, ino)` 变化 | `epoch++` → 新文件从 0 读。**旧 inode 需先排空**（见 §5.5） |
| `copytruncate` | 同 inode，`size < offset` | `epoch++`，从 0 重读 |
| 轮转后压缩（`.gz`） | 同名 `.gz` 出现 | 已打开 fd 继续读到 EOF；归档文件不追新 |
| unlink 但写入方仍持有 | 路径不存在、fd 仍可读 | 继续读到 EOF；关闭后标记流消失，计数告警 |

**inode 复用防御**（三重判定，任一不匹配即视为新文件）：

1. `(st_dev, st_ino)` —— 两者一起才构成文件身份，只比 inode 不够（不同设备可同号）
2. **文件头 64 字节的 sha256 前 8 字节** —— 主要防线。新文件的头部几乎不可能与旧文件相同
3. `statx` 的 `btime`（v1 补）—— 在支持它的文件系统上提供第三种独立信号

只用 offset 判断是危险的：重启后 inode 号会被系统回收复用，
按旧 offset 去读一个新文件，会**直接跳过一大段真实日志**。

### 5.5 已知未覆盖（v1）

| 缺口 | 现象 | 为什么 v0 可以接受 |
|---|---|---|
| **排空旧 inode** | rename 后写入方仍持有旧文件并继续写，那部分不会读到 | 检测点只在旧 fd 读到 EOF 之后触发，已读部分不丢；但会漏掉后续写入 |
| 多行记录 | 栈追踪被拆成多条 | 需求里标为 v1（FR-4） |
| inotify | 延迟上限 = 轮询间隔（200 ms） | 需求里标为 v1（FR-2） |
| `btime` | inode 复用只剩两重判定 | 头部指纹已覆盖绝大多数情况 |

---

## 6. 状态文件磁盘格式

### 6.1 设计选择

**append-only 的 JSON Lines + 每行 CRC**，而不是「原地改写一个文件」。

| 选择 | 理由 |
|---|---|
| append-only | 原地改写被撕裂会一次性毁掉所有流的进度；append 最坏只毁最后一行 |
| 每行带 CRC | 断电 / 撕裂可检测 |
| 一行一个流的最新进度 | 加载 = 逐行读，`last-wins per stream` |
| JSON | 可人眼调试。性能不是瓶颈（只在 ack 后写，且可批量） |

### 6.2 文件

| 路径 | 内容 |
|---|---|
| `<state_dir>/state.log` | 进度记录，append-only，权限 `0600` |
| `<state_dir>/instance_id` | 本机实例标识（v1 补：当前直接取 hostname） |
| `<state_dir>/state.version` | 格式版本号，用于升级迁移（v1 补：当前版本号写在每行的 `v` 字段里） |

`state.log` 每行：

```json
{"v":1,"stream":"file://7f3a@/var/log/app/app.log","epoch":3,"cursor":"{\"dev\":2049,\"ino\":123,\"off\":456,\"head\":\"a1b2c3d4e5f6a7b8\"}","offset":456,"updated":"2024-01-01T00:00:00Z","crc":"a1b2c3d4"}
```

`crc` = CRC32C(该行除 `crc` 字段外的规范化 JSON 字节)。

注意 `cursor` 里的 `off` 与行里的 `offset` **必须相等**——它们不相等就说明 §5.1 的边界约束被破坏了。

### 6.3 加载与恢复

```
1. 打开 state.log
2. 逐行读，解析 + 校验 crc
   - 行末尾不是换行 → 视为撕裂，停止（即使 JSON 恰好能解析也不信任）
   - crc 失败或 JSON 不完整 → 停止，丢弃该行及之后所有行（I6：回退不前进）
   - 同一 stream 出现多次 → 后面的覆盖前面的
3. 截断文件到最后一个合法行的末尾，避免脏尾部每次启动都被重扫
4. 若版本不匹配 → 走迁移；迁移失败则按 I6 保守回退
```

**I6 的落地**：任何校验失败都解释为「可能没送到」→ 用更早的进度 → 重发 →
被幂等吃掉。**宁可重，不可丢。**

### 6.4 写入顺序（每一步都不能换位置）

```
sink.Write(batch) 返回 nil
      │
      ▼
  追加一行到 state.log
      │
      ▼
  fsync(state.log)          ← 这一步之后，进度才算成立
      │
      ▼
  返回 Acknowledge 成功
```

**组提交**：为保证吞吐，允许把多个流的 ack 攒到一个 fsync 组里（每 50–200 ms 或
每 1–4 MiB 触发一次）。但**必须先 fsync 再向上返回成功**，否则就是 I1 的反例。

当前实现是每 ack 一次 fsync（保守）。用 `fsync` 而非 `fdatasync` 也是保守选择。

---

## 7. 崩溃恢复分支

启动时对每个流走这张表。**这是实现的核心，也是混沌测试要逐条覆盖的对象。**

| 分支 | 条件 | 动作 | 是否可能重复 |
|---|---|---|---|
| **R1** | `state.log` 不存在 | 全新启动，所有流从 0 | — |
| **R2** | `state.log` 尾部撕裂 | 丢弃最后一条不完整行，用之前的进度 | 是（安全） |
| **R3** | 源路径不存在 | 标记 `gone`，计数告警，不阻塞其他流 | — |
| **R4** | 源 inode 变了 | 若旧 inode 仍可读则先排空（§5.5）；`epoch++`；从 0 读新文件 | — |
| **R5** | 源变短（`offset > size`） | `epoch++`，从 0 重读 | 否 |
| **R6** | 头部指纹不匹配 | 判定为 inode 复用；`epoch++`，从 0 重读 | — |
| **R7** | 持久化位置不在记录边界上 | **理论上不应发生（I4）**。若发生：回退到本记录起点重读 | 是（安全） |
| **R8** | sink 不可达 | 进度不动，退避重试，`lag` 上升，超阈值告警 | 是（安全） |
| **R9** | 永久失败（poison） | 写 DLQ → 跳过并推进水位 → 计数告警 | — |
| **R10** | 状态版本不匹配 | 迁移；失败则保守回退 | 是（安全） |

**注意 R3 的隐藏损失**：agent 停机期间如果 logrotate 把文件转走并压缩 / 删除，
那段数据永久丢失。唯一的缓解手段是让**源端保留期 > 最长计划停机时间**（见 NFR 4.5）；
根本解法是 v3 的 journald 方案。

实现现状：R1/R2/R3/R4/R5/R6/R7/R8 已实现；R9（DLQ）与 R10（迁移）待 v1。

---

## 8. 并发模型演进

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

## 附录 A 已定决策

> **规则：只追加，不修改。**
> 决策被推翻时，保留原条目并标注 `已被 Dxx 取代`，不要删、不要改理由。
> 历史记录的全部价值就在于它不被改写。

| 编号 | 决策 | 理由 |
|---|---|---|
| **D1** | 单机 daemon，systemd 管理 | 「装到任何机器就能干活」的唯一形态；sidecar 和进程内库都会绑死特定环境 |
| **D2** | v1 只做日志文件源 | 文件源把最难的部分（轮转、inode、崩溃恢复）逼出来；push 源需要 WAL，复杂度翻倍 |
| **D3** | 但接口按「不透明游标」设计 | 推迟实现可以，推迟决定不行。否则以后加 push/journald 要改状态格式和恢复逻辑 |
| **D4** | 内核**不实现去重** | 去重是 sink 的契约。内核只承诺 P1 + P2。这样新增 sink 是纯增量 |
| **D5** | sink 的 `Idempotency` 必须显式声明 | 声称 `None` 的链路（Kafka/Loki）文档里必须明说「至少一次」，否则用户会把重复当 bug 报 |
| **D6** | 死信队列进 v1 | 一条毒记录堵死整条流是必然会发生的事故，不是边界情况 |
| **D7** | 默认「宁可重复，不可丢失」 | 落在 I6 |
| **D8** | 实现语言 Go | 瓶颈是把混沌工装建起来跑起来，不是极限性能；并发形状与 Go 天然匹配；静态单二进制 |
| **D9** | 编译期插件，不做 `.so` 动态加载 | 避免 ABI / 跨库内存管理 / 卸载时序问题 |
| **D10** | 配置用 JSON，零第三方依赖 | 学习成本低、构建不需要网络；YAML 可在 v2 评估 |
| **D11** | agent 不解析业务内容（severity、结构），解析放 sink | 解析规则会变，规则一变就要回放历史；agent 不该被日志格式绑死。唯一例外是多行聚合，它跨多次 read，只能在 agent 做 |
| **D12** | 超长行报错停止，不静默截断 | 截断会产出内容错误的记录，且占一个正常的位置键，事后极难发现。符合 D7 |
| **D13** | 记录型文档按「只回答一个问题」拆分，引用用锚点不用章节号 | 章节号会随插入错位（本项目发生过 6 处悬空引用）；一个事实只允许有一个权威出处，其他位置只链接 |
