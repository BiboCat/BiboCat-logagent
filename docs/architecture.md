# logagent 架构与状态机

| 项    | 值                      |
| ---- | ---------------------- |
| 文档版本 | v0.2.5                 |
| 职责   | **只回答：怎么做到的，以及为什么这么选** |
| 读者   | 实现者、贡献者                |

**本文件不包含**：

| 内容       | 去哪                                 |
| -------- | ---------------------------------- |
| 术语定义     | [README#术语](../README.md#术语)       |
| 系统必须满足什么 | [requirements.md](requirements.md) |
| 版本限制与已知边界 | [README](../README.md) 当前版本限制    |

---

## 1. 分层与依赖方向

```
         cmd/logagent          （main：读配置、装配、信号、注入 DLQ Writer）
                │
                ▼
         internal/pipeline     （唯一的编排者：串起 记录批次→投递/重试/DLQ→确认）
        ╱        │        ╲
       ▼         ▼         ▼
  internal/   internal/  internal/
   source      sink       state
       │         │          │
       │         │          ├──▶ internal/source（Cursor）
       │         │          ├──▶ internal/record
       │         │          └──▶ internal/durable、internal/version
       │         └──▶ internal/record
       └──▶ internal/record

  叶子包：record、frame、config、durable、version
  具体实现（source/logfile、source/multiline、sink/file、sink/recorder）还依赖 durable。
  frame 当前没有生产代码导入。
```

投递端另有 `internal/dlq`：它实现 `pipeline` 定义的 `DLQWriter` 接口，由
`cmd/logagent` 注入；只依赖 `record` / `sink` / `durable`。

**依赖规则（必须遵守）**：

| 规则                                         | 原因                  |
| ------------------------------------------ | ------------------- |
| `record`、`frame`、`config`、`durable`、`version` 不依赖任何其他内部包 | 它们是叶子，改动成本最低        |
| `sink` / `source` 不互相依赖；`state` 依赖 `source`、`record`、`durable`、`version` | 保持可替换性；`state` 需要共享 `Cursor` 等类型 |
| `pipeline` 是唯一同时编排 `source`、`sink`、`state` 的内部包；`cmd/logagent` 只负责装配 | 编排逻辑集中在一处，改流程只改一个文件 |
| 具体实现（`source/logfile`、`sink/file`）依赖对应接口包及 `record` / `durable` 等共享叶子 | 加一个新源/新 sink 不触碰内核  |
| `internal/dlq` 只依赖 `record` / `sink` / `durable`，不依赖 `pipeline`；`pipeline` 只通过自己定义的 `DLQWriter` 接口调用，具体 Writer 由 `cmd/logagent` 注入 | DLQ 可独立测试，投递失败处理不绑定具体落盘实现 |
| `record` 绝不知道 inode、路径、文件格式                | 它是纯数据单元             |
| 生产代码当前没有包导入 `frame`                         | `frame` 仅保留兼容与测试，不再是生产依赖 |

**关键约束：Pipeline 内核只认识「不透明游标 + 完整记录批次」**，不认识 inode / offset /
路径，也不按换行拆源数据。行级细节留在 `source/logfile`，多行切分留在
`source/multiline`；二者都面对 `source` 包的窄接口。这是 D3 的落地方式，接口按
journald（cursor）、容器 CRI、push→WAL 三种未来形态保留。

---

## 2. 核心不变量

这六条是实现的宪法。任何改动违反其中一条即为缺陷，且必须有对应的测试守着。

| 编号     | 不变量                                          | 违反后果        | 守护测试                                                                    |
| ------ | -------------------------------------------- | ----------- | ----------------------------------------------------------------------- |
| **I1** | 持久化进度**只能**在记录已有归宿之后推进：整批 sink 成功，或永久失败记录已 fsync 进 DLQ 且批次内其余记录都已成功；DLQ 写成功本身不等于水位立即前进 | 丢数据         | `state_test.go`（`ErrGap` 拒绝推进）、`pipeline/delivery_test.go`  |
| **I2** | WAL 回收**只能**跟随确认水位，绝不能跟随读取水位                 | 丢数据         | —                                                                       |
| **I3** | 每个流的持久化进度必须**单调递增且连续**；跳过一批即视为丢数据，必须报错而非静默接受 | 静默丢数据       | `state_test.go`（`TestAcknowledgeRejectsGap`）                            |
| **I4** | 持久化进度必须**落在记录边界上**                           | 恢复时产出被截断的记录 | `logfile_test.go`（`TestNextOnlyReturnsCompleteRecords`、`TestNextLinesReturnsCompletePhysicalLines`）、`frame_test.go` |
| **I5** | 幂等键必须**稳定**：同一记录任何时候重算结果相同                   | 去重失效 → 永久重复 | `record_test.go`                                                        |
| **I6** | 仅确定为未写完的尾段允许回退，完整坏行和未知版本必须保留原件并停止 | 丢数据 | `store_file_test.go` |

**I6 的适用条件**：只有正常读到 EOF、全部完整行通过校验且其余恢复对象预检成功后，才能截断未换行残尾。
状态确认仍在交付之后，重启可能同键重发。recorder 保留每次交付，不能依赖其去重。

**I3 为什么是"必修项"的来源**：确认水位不允许跳批，所以一条被 sink 永久拒绝的记录
会堵死整条流。唯一的合法出口是 DLQ——记录完整写入 DLQ 并 fsync 之后，才允许在
整批其余记录都有归宿时把水位越过它（FR-6 / FR-7）。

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

// 可选能力：位置语义失效后，由源确定新 epoch 的起点。
type EpochStarter interface {
    StartEpoch(ctx context.Context) (Cursor, error)
}
```

`EpochStarter` 不扩大 `Source` 主体。文件源实现它，使 `state.log` 在新 epoch
保存确定的起始 cursor，而不是空串；还没有“起点是什么”的源继续走旧路径。

v0.2.3 另有两层内部契约（`internal/source`）：

```go
type PositionKey string // 稳定的行/记录结束边界键，不用于 Resume

type Line struct {
    Data   []byte        // 含行尾的原始字节
    Width  int
    Offset uint64        // 行起始数值 offset
    End    Cursor        // 行结束后的位置
    EndKey PositionKey
}
type LineSource interface {
    ID() record.StreamID
    Resume(Cursor) error
    NextLines(ctx context.Context) ([]Line, error)
    Close() error
}

type RecordEntry struct {
    Data   []byte
    Width  int
    End    Cursor
    EndKey PositionKey
}
type RecordSource interface {
    ID() record.StreamID
    Resume(Cursor) error
    NextRecords(ctx context.Context) ([]RecordEntry, error)
    Close() error
}
```

- `line→record` 的边界由 `internal/source/multiline` 包装器决定；Pipeline 只消费
  `RecordSource` 的非空记录批次，`Stream/Epoch/Offset/Length/ReadAt` 仍由 Pipeline
  按当前持久 offset 与每条 `Width` 填充。
- `NextLines` 一次返回一批完整物理行（含原始行尾），不返回半行、不返回空成功批次；
  在成功返回前检查 context，未成功时不得消费行或推进位置；不得在一次返回里同时给出
  旧行和 `ErrReset`/`ErrTruncated`。
- 行源 `logfile.Source` 同时保留旧的 `Source.Next` 作为 `NextLines` 的兼容适配；
  生产 Pipeline 不再调用 `Next`。`multiline.Wrapper` 实现 `RecordSource` 并转发
  `ID/Resume/Close/StartEpoch`、lag/counter 与源统计能力。
- 记录内容内部的换行不代表记录边界；`RecordEntry.End` 指向整条记录之后，`EndKey`
  只用于超时边界重放比较。

**契约要点**：

1. **可重放性**：同一个 `Cursor` 重放必须得到同样的字节序列。不满足它的东西（网络 push socket）不能直接实现本接口——必须先落成本地 WAL，再把 WAL 当作 Source。
2. **`ID()` 跨重启稳定**，且包含 `instance_id`。
3. **返回的数据/记录必须落在记录边界上**（本项目最容易被误实现的一条）。若源只顾"读了多少就推进多少"，持久化位置就会落在记录中间，重启后从半条记录中间开始读，**那半条的前半段永久丢失**。详见 §5.1 与 §5.7。
4. `Next` 返回的 `next` 只是**候选位置**，尚未成为事实。只有经过 `state.Acknowledge` 才写入磁盘。
5. `Next` 返回的 `data` 归调用方所有：Source 保证返回后不再改写该切片（否则跨 goroutine 传递会读到被覆盖的内存——经典的 slice 别名 bug）。

错误语义：

| 错误               | 含义                      | 上层动作                 |
| ---------------- | ----------------------- | -------------------- |
| `ErrSourceGone`  | 启动时源不存在               | 退出码 3；运行中路径消失由 Source 保留旧 fd 等待 |
| `ErrTruncated`   | 文件变短（copytruncate）      | `epoch++`，从 0 重读     |
| `ErrReset`       | 位置语义失效（inode 复用、前缀指纹不匹配、同 inode 就地改写） | `epoch++`，从 0 重读     |
| `ErrLineTooLong` | 单条物理行或整条多行记录超过 `max_line_bytes` | **停下来报错**，不静默截断（D12）；错误带 stream、记录起始 offset、limit |
| `ErrHandoffLost` | 交接日志损坏，或 cursor / 交接日志要求的文件无法定位/校验 | 永久错误，失败关闭，不跳过该条目去读更晚的文件 |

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

失败分类可以通过两种可选错误带上来：

```go
type SinkError struct {       // 整批失败
    Op      string
    Failure Failure
    Hint    time.Duration
    Err     error
}

type RecordError struct {     // 整批失败的同时指出一条永久失败记录
    Op       string
    Index    int        // 本次 Write 收到切片内的 0 基索引
    HasIndex bool       // Index 是否有意义
    Failure  Failure
    Hint     time.Duration
    Err      error
}
```

**`Write` 契约**：

1. **返回 `nil` 表示整个传入批次已持久化**。只有全部记录都有归宿（本批成功，或
   永久失败记录已 fsync 进 DLQ）才能确认水位（I1）。
2. **返回错误时，这批可能已经写入任意一部分记录**。调用方不能假设索引之前的前缀
   已经成功，必须重发 pending 中所有未确认记录；允许因此产生重复，由幂等键消除。
   不能因部分成功提前确认。
3. 批次仍是成功单位，但为了定位永久失败，调用方可以对同一个逻辑批次多次调用
   `Write`，也可能改为逐条发送。实现必须接受长度为 1 的批次，并允许同一个逻辑
   批次被调用多次。
4. 一次 `Write` 最多通过一个 `RecordError` 报告一条永久失败。只有确认本次只有一条
   时才能带索引；发现多条或无法确定数量时返回 `HasIndex == false` 的 `Permanent`
   错误，由调用方逐条定位。`Index` 只指出那条永久失败记录，**不表示它之前的记录
   已经成功**；索引始终相对本次传入的切片。
5. `HasIndex` 显式表示索引是否有意义；`HasIndex == false` 是合法的无可靠索引降级，
   不告警。`HasIndex == true` 但索引为负或越界属于 Sink 实现错误，调用方必须记
   warning 后逐条定位，不能据此删除任何记录。
6. 只有 `Failure == Permanent` 才使用索引；`Retryable` / `Backoff` 即使带了索引也
   忽略索引，重试当前待发送记录，不写 DLQ。
7. 批次只剩一条记录时，索引缺失或非法不再有歧义，直接按这一条的失败分类处理，
   避免“非法索引 → 逐条 → 还是非法索引”的死循环。
8. `RecordError` 与 `SinkError` 嵌套时，只要 `errors.As` 能找到 `RecordError`，就以
   它的 `Failure` / `Hint` / `HasIndex` / `Index` 为准。`Classify` 先识别 `RecordError`，
   再识别 `SinkError`；未知错误和未知 `Failure` 枚举值一律按 `Retryable` 处理。
9. 实现必须幂等或能容忍重试：核心可能因为崩溃恢复而重发已成功的批次。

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
func (t *Tracker) ResetTo(ctx context.Context, stream record.StreamID, cursor source.Cursor, offset uint64, reason string) error
```

**刻意不提供 `SetCursor` / `SetOffset`**。`Acknowledge` 是**唯一**能推进同一 epoch
进度的入口——这是 I1 的物理保证：你无法把「推进进度」和「sink 已确认」分开调用。

`ResetTo` 只用于源进入新 epoch 时建立起点：它自增 epoch 并写入新 cursor，
不校验 `From`，不能越过任何未确认记录。文件源的新 epoch 起点由 `StartEpoch`
给出且必须非空；`Reset` 保留给尚不支持 `EpochStarter` 的源。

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

| 水位                | 存在哪 | 谁推进                     | 用途                |
| ----------------- | --- | ----------------------- | ----------------- |
| **readCursor**    | 内存  | 每次 `Next` 成功            | 下一次从哪读            |
| **DurableCursor** | 磁盘  | **只有** sink 返回 `nil` 之后 | 重启后从哪恢复           |
| **WAL 回收水位**      | 磁盘  | ack 之后                  | 决定哪段 WAL 可以删除（I2） |

**当前实现（无 WAL）**：两个水位合一，`DurableCursor` 就是「已确认」位置。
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

### 5.1 记录边界：为什么必须在这里推进

一条硬约束：**源只在完整行/记录边界上推进游标**。

行源读到 64 KiB 时最后一个字节很可能不是换行符。如果这时整个推进游标，
持久化的位置就落在记录中间（破坏 I4）。重启后从那里 `seek`，那半条记录的前半段
就再也读不到了——**永久丢失**。

实现方式（`source/logfile`）：

1. 用 `ReadAt` 从当前 offset 读一个窗口，不共享文件偏移
2. 用 `LastIndexByte` 找窗口内最后一个 `\n`
3. 先检查 context、读后身份和 head 校验；确认可交付后才一次性提交 offset，
   返回窗口内所有完整物理行及各自结束位置
4. 窗口内没有换行符 → 不推进 offset，下次从同一位置重读（写入方还没写完是正常状态）；
   窗口读满仍无换行则扩大窗口，直到 `max_line_bytes`
5. 计时器取消等待时，context 检查失败，行源不返回行、不推进位置，之后可从原位置重试

**读后身份失效**必须区分两类：rename 轮转且旧 fd 未排空时，已读出的旧行可交付；同
inode 被截断/就地改写或读后前缀校验失败时，当前批次作废，不按旧 epoch 交付。

这个 bug 真实发生过：端到端测试里 `state.log` 出现 `cursor.off=65536` 而
`offset=65502`，差值正好是那条未闭合记录的字节数。回归测试：
`TestNextOnlyReturnsCompleteRecords`。

### 5.2 字节记账

行和记录都同时带 `Data` 和 `Width`（原始字节数，含行尾/内部行尾）。
偏移记账必须用 `Width` 而不是 `len(Data)+1`：单行 CRLF 会产生 1 字节漂移，
多行记录的 `Data` 还去掉了整条记录最后一行的行尾，用 `len(Data)+1` 会破坏 I4。
落到 sink 的 `WireRecord` 也带 `width`。

单行模式：每行一条记录，`Data` 去掉该行行尾。多行模式：`Data` 去掉整条记录最后
一行的行尾（CRLF 去掉 `\r\n`），保留内部换行和内部 CRLF；`Width` 覆盖所有行尾。
`frame` 的行切分工具和既有行为测试保留，Pipeline 不再使用 `frame.Line`。

### 5.3 超长行

单条记录超过 `max_line_bytes` 时，**扩大读取窗口**重试（几何增长，上限即
`max_line_bytes`），而不是无限吃内存。到上限仍无分隔符 → 返回 `ErrLineTooLong`。
v0.2.3 中该上限同时约束整条多行记录（所有行原始宽度之和）和单条物理行；多行包装器
在追加续行前检查，超限错误带 stream、记录起始 offset 和 limit。

选择报错而不是静默截断（D12）：截断会产出内容错误的记录，而且它占一个**正常的位置键**，
事后极难发现。让 agent 停下来并报清楚原因，符合「宁可停住，不可丢」。

### 5.4 轮转检测与交接

四种形态的信号与处理：

| 形态             | 检测信号                    | 处理                                            |
| -------------- | ----------------------- | --------------------------------------------- |
| `rename` 轮转    | 路径处 `(dev, ino)` 变化     | 先写交接日志并 fsync，再 pin 新文件；旧 fd 读到 EOF，连续 drain 窗口无新字节后 `epoch++`，按发现顺序切到下一个文件 |
| `copytruncate` | 同 inode，`size < offset` 或前缀指纹不匹配 | 没有 pending 时 `epoch++`，从 0 重读；有 pending 时失败关闭            |
| 轮转后压缩（`.gz`）   | 路径被改名并压缩              | 不读取压缩后的新文件；只跟随路径处能被 identity 校验定位的文件            |
| unlink 但写入方仍持有 | 路径不存在、fd 仍可读            | 继续读到 EOF；路径不存在期间等待，路径重现后重新判身份                |

**发现即交接**。发现一个新文件的过程固定为：

1. 用一次 `open + fstat + 同一 fd 读前缀` 建立一致快照；
2. 把它的身份写入交接日志并 `fsync`；
3. 之后才允许 pin 住 fd 并加入内存 pending 队列。

交接日志在 `<state_dir>/handoff/<sha256(StreamID)>.json`，保存的是
“已经发现、但尚未证明被 state cursor 越过”的文件身份：`(dev, ino)`（可用时）、
`id_ok`、前缀指纹及其长度、上次看到的路径。它**不保存 offset，不记录 ack，
不参与 `Acknowledge`**；`state.log` 仍是唯一进度真相。当前文件也会记账：空的
state cursor 加空交接日志时，先把当前文件写入日志，才允许读取。日志写入失败时
关闭新 fd 并返回错误，不 pin、不切换。

**恢复顺序**。`Resume` 先读交接日志（文件不存在视为空；损坏、CRC 失败、版本
未知或 stream 不一致都返回 `ErrHandoffLost`），再按 state cursor 定位当前文件：

- 当前文件能定位：按 cursor 的 offset 续读；交接日志中当前条目之后的条目就是
  pending，按发现顺序恢复。查找顺序为当前 path、条目记录的上次路径、源路径所在
  目录树内按身份扫描。
- 当前文件找不到但还有 pending：记录告警，不按当前 path 打开更晚的文件；
  `StartEpoch` 从最早、可定位的 pending 继续新 epoch。
- 当前文件找不到且没有 pending：沿既有路径做身份校验，走 `ErrReset` /
  `ErrSourceGone`。
- pending 条目找不到，或当前文件已失效且仍有 pending：返回 `ErrHandoffLost`
  并失败关闭，不跳过它去读后面的文件。
- state cursor 为空但交接日志非空：从最早条目保守重放，不额外自增 epoch。
- state cursor 为空且交接日志为空：按当前 path 打开，并把当前文件写入日志。

目录树查找以源 path 所在目录为根（源 path 或父目录是符号链接时先解析一次），
不跟随扫描中的符号链接、不跨文件系统，按稳定顺序遍历；深度上限 8、最多访问
50000 个目录项。读取或权限错误会记录在“搜索不完整”的原因里，不能静默声称
文件不存在。

**切换与新 epoch**。drain 窗口按真实经过时间判断（`drain_window_ms`），不是按
检查次数：inotify 会让检查频率远高于轮询间隔。旧 fd 在窗口内继续被读取；窗口
到期后切换，切换时记录 warning。进入新 epoch 时，文件源实现 `EpochStarter`，
由 `StartEpoch` 定位下一个文件（pinned 文件、最早 pending，或当前 path）并返回
**非空起始 cursor**；Pipeline 先调用 `state.ResetTo` 把它落盘，然后才读取新
epoch。崩溃在 `StartEpoch` 与 `ResetTo` 之间时，旧 cursor 与交接日志仍足以
重新定位；崩溃在 `ResetTo` 之后时，新 cursor 直接定位新文件。

清理只删除“当前文件条目之前”的前缀，时机是下一次 `Resume` 或切换准备时；
清理失败只告警，不阻塞读取，下一次恢复会把多留下的旧条目按当前 cursor 忽略。

**inotify 的边界**。inotify watcher 只负责提前唤醒：监听源目录和当前文件，
事件合并成一次“重新检查”。正确性仍由轮询、身份比较和交接日志承担；初始化
失败、add watch 失败或读取失败都退回轮询，不退出进程。`IN_Q_OVERFLOW` 设置
溢出标记并触发一次目录树重扫，刷新尚未打开的 pending 路径提示；重扫不读数据、
不推进 ack。`Close` 关闭 inotify fd 并 join 读取 goroutine。

**pin 队列与身份**：检测到新 inode 时不能等旧 fd 排空后按当前 path 重开，
否则 A→B→C 连续轮转只会打开 C，B 从未被 open。每个新文件必须先完成交接日志
落盘，再按发现顺序排队；旧 fd 排空后切换到队首，上层进入新 epoch 后使用这个
fd。身份检查是“一次 open + fstat + 同一 fd 读前缀”，读后还会再确认 size 与
前缀；就地改写导致的坏批次在 ack 前丢弃。

**多行未闭合记录与新 epoch**：包装器只能有一条未闭合记录。收到 `ErrReset` /
`ErrTruncated` 时，先把旧 epoch 已形成的完整记录（包括由轮转收尾的未闭合记录）
返回给 Pipeline，确认后才在下一次调用返回错误；`StartEpoch` 在旧记录确认后清理
旧 epoch 的边界文件，再把源的起点落盘。轮转/截断收尾不写超时边界，也不能把新文件
内容拼到旧记录后面。

**drain 窗口**：窗口由 `drain_window_ms`（默认 600ms）配置。窗口内写入旧 fd
的数据会继续被读取；窗口到期后切换并关闭旧 fd，切换时记录 warning。**窗口外**
对旧 fd 的写入不在保证范围内；要做到任意时长不丢，需要在源端常驻多个 fd /
多个 epoch 的状态机。

**inode 复用防御**（任一不匹配即视为新文件）：

1. `(st_dev, st_ino)` —— 两者一起才构成文件身份，只比 inode 不够（不同设备可同号）
2. **文件前缀指纹** —— 取文件开头 `min(64, size)` 字节的 sha256 前 8 字节，
   并同时记录前缀长度 `head_len`。空文件/短文件启动后，文件继续增长时旧前缀
   仍然匹配；前缀被改写时能检出

只用 offset 判断是危险的：重启后 inode 号会被系统回收复用，
按旧 offset 去读一个新文件，会**直接跳过一大段真实日志**。

### 5.5 lag 的统计口径

`lag_bytes` 是**源端已生成、但尚未被 sink 确认**的字节数，不是“当前文件
还没读的字节数”。v0.2.3 由三部分相加：

- 源侧：当前 fd 的剩余字节（`size - off`）+ 所有 pending（已 pin 的 fd，
  或交接日志里尚未打开、按路径提示 stat 的文件）；
- 包装器侧：已从行源读入但尚未交给 Pipeline 的字节（包括未闭合记录和正在写
  超时边界的完整记录）；
- Pipeline 侧：已经通过 `NextRecords` 读出、但还没成功 `Acknowledge` 的在途批次。

包装器把批次交给 Pipeline 前扣除自己侧并清空 pending，Pipeline 接手后加入在途；
交接瞬间快照允许短暂少算，但稳定态不重复计数。Source/包装器不知道 ack 是否发生，
Pipeline 也不解析文件；把 lag 拆成这些部分，才能让 sink 阻塞时在途批次仍计入 lag。
Retryable / Backoff 重试、逐条隔离和 DLQ 写入期间都不 ack，已读出未确认的 in-flight
字节继续计入。任一部分无法取得可信值（路径消失、fd 不可 stat 等）时，心跳输出
`lag_known=false`、`lag_bytes=-1`，不使用 0 冒充未知；源侧未知时不能拿 pending
字节把它变成已知。

源端侧 lag 只在 `NextLines` / 路径检查时刷新；投递重试期间不调用包装器，所以源端
lag、超时和轮转发现可能停在旧值，恢复后补做。运维通过 `send_failures`、
`retry_failures`、`pending_records` / `pending_bytes`、心跳和日志观察投递阻塞。

### 5.6 发现延迟与模型边界

- 正常情况下由 inotify 提前唤醒，发现延迟不再等于轮询间隔；inotify 不可用时
  延迟上限为轮询间隔（默认 200ms）。
- 事件只触发重新检查，不携带读取决定；事件丢失由轮询兜底。
- rename 后如果写入方持续写旧 fd，切换会继续等待旧 fd 静默；只有连续 drain
  窗口没有新字节才切换。半行增长按最后观察时间重新计时，重复看到同一残行不续期。到期复查完整行和大小，连续增长可以无限延迟交接。
- drain 窗口外的旧 fd 写入不保证送达；窗口到期切换时记录 warning。
- inotify 队列溢出期间出现又消失、已经不在磁盘上的文件无法恢复；外部在停机
  期间删除或把文件压缩成新文件，也属于无法恢复的边界。
- 文件出现后在 agent 打开并写入交接日志之前就被改名/删除，不属于已发现文件
  的保证范围；文件被移出源路径所在目录树、就地截断/改写导致身份不匹配，也
  不在完整恢复保证内。
- 交接日志损坏或必需的 pending 无法定位时失败关闭，不静默重建。
- **投递阻塞期间源端不发现轮转**：轮转发现与交接登记只在 `NextLines` /
  `NextRecords` 调用时发生（包装器不在调用之外后台运行）；sink 重试（以及任何
  投递阻塞）期间不调用包装器，期间发生的多轮轮转可能跳过未登记的中间文件，
  超时、轮转发现和源端 lag 也不会刷新。该窗口在 v0.2.0 的源端实现中已经存在，
  v0.2.1 的无限重试会把窗口延长到 sink 恢复为止；本版不修复该窗口，也不承诺
  这段期间的多轮轮转不丢，当前批次和已读出的 in-flight 字节仍按本版规则保证不丢。
- `.gz` 归档文件不读取；只跟随路径处能被身份校验定位的文件。
- 多行记录的能力边界见 §5.7；本版不支持多源/glob、CRI、journald、网络 push。
- inode 复用防御依赖 `(dev, ino)` 与前缀指纹，不使用 `btime`。

### 5.7 多行记录与静默超时

数据流固定为：

```text
文件
  → 原始行源（logfile：物理行 + 位置）
  → 多行包装器（起始行规则、静默超时、超时边界）
  → Pipeline（记录批次：投递、重试、DLQ、ack；批大小由包装器返回决定）
  → sink
```

`logfile` 不认识多行规则或静默超时；`multiline.Wrapper` 不认识 sink、重试和 DLQ；
Pipeline 不认识行、正则和 epoch 细节。单行模式也经过同一个包装器，每行就是一条记录。

**起始规则**（`sources[].multiline.start_pattern`，RE2，必填）：

| 当前状态 | 新行 | 动作 |
| --- | --- | --- |
| 无未闭合记录 | 匹配起始模式 | 开始一条新记录 |
| 无未闭合记录 | 不匹配 | 该行作为单行记录立即产出 |
| 有未闭合记录 | 匹配起始模式 | 立即结束当前记录，并开始新记录 |
| 有未闭合记录 | 不匹配 | 追加为续行 |

空行按普通行处理。匹配目标是去掉行尾（含 CRLF 的 `\r`）的行内容。包装器最多持有
一条未闭合记录，且不能把其后的行越过该记录提前返回。`Data` 去掉整条记录最后一行的
行尾、保留内部换行；`Width` 是全部原始字节跨度；`Offset` 是第一条行起始偏移；
`Length = len(Data)`；`ReadAt` 是记录形成并交给 Pipeline 的时刻。`max_line_bytes`
约束整条记录的原始字节与单条物理行，超限返回永久错误，不截断、不拆条。

**超时状态机**（`timeout_ms` 默认 2000，显式值必须大于 0）：

- 计时从最后一条完整物理行被读入开始，每读入一条新行重置；没有换行符的半行不参与
  计时，也不产出。
- 优先级：父 context 取消最高；进入等待前发现当前未闭合记录已超时，则立即收尾、
  写边界并返回，本次不读取新行；否则等待 `NextLines`。
- 等待可以用派生子 context 被计时器取消。等待返回行则以实际返回为准（行成功返回后
  发生的超时按“行已返回”处理）；计时器到点且没有新行则超时收尾；`ErrReset` /
  `ErrTruncated` 时先收尾旧 epoch 未闭合记录（不写超时边界），下一次调用再返回错误；
  其他错误按既有语义退出。
- 超时收尾后本次调用立即返回，不继续等待下一次超时；一次返回至多有一条记录由静默
  超时结束。普通 EOF 不是收尾信号，最后一条未闭合记录要等超时、下一条起始行或
  epoch 切换。
- 投递阻塞（sink 重试/逐条隔离）期间不调用包装器；恢复调用时若已经超过超时，先
  收尾旧记录并返回，不先读新行。这是进程内观察时间，不是停机时间。
- 取消（SIGTERM / context）：不产生新批次、不写完新边界、不把未闭合缓冲刷成记录；
  已经在途且整批都有归宿的批次按 v0.2.1 规则完成 ack；包装器缓冲丢弃，重启从最后
  确认位置重读。取消发生在边界已经 fsync 之后时，边界保留但不 ack。

**超时边界持久化**：

- 路径 `<state_dir>/multiline/<sha256(StreamID)>.json`；目录 `0700`、文件 `0600`，
  目录在启用 `multiline` 的正式启动中准备/校验（与 DLQ 同等），文件首次出现超时
  批次时才创建。单行模式不创建、不校验、不读取、不匹配边界文件；`--check` 始终无
  副作用。
- 文件包含格式版本、stream、CRC32C 和稳定边界键列表（当前至多一个条目）。只在要
  返回的批次包含“由静默超时结束”的记录时写入，写入顺序为同目录临时文件 → 完整写入
  → fsync → rename → 目录 fsync；写入失败不返回该批、不 ack、退出码 1。文件损坏、
  版本/stream/CRC 不匹配、权限/属主/符号链接不符合要求或读取失败都是永久错误。
- 启动/恢复时先加载并校验边界再转发源 `Resume`。重放时行结束稳定键与保存键精确匹配，
  就在该行后收尾当前记录，即使下一行看起来是续行也不合并。命中的是旧边界时不重写；
  只有新产生的超时批次写边界。边界文件按批覆盖，不追加增长。
- 稳定键对日志文件使用 `(dev, ino) + 行结束 offset`，不使用随文件增长变化的 `head`/
  `headLen`。`Cursor` 继续用于 `Resume` 和 `state.log`；边界比较不使用完整 cursor
  字符串。没有稳定身份（非 Linux / `id_ok=false`）时行源返回空键，多行模式遇到空键
  失败关闭；单行模式不受影响。
- 边界文件不是 ack：不推动 `state.log`。`StartEpoch` 只在旧 epoch 记录确认后清理
  旧边界，清理/fsync 失败为永久错误；清理成功但转发源 `StartEpoch` 失败时旧边界已
  无用。外部删除边界文件与“尚未保存边界”不可区分，按无边界处理，不在崩溃恢复保证
  范围内。
- 恢复保证范围：正常崩溃，以及 `state.log` 末尾撕裂/最多回到最后一条 ack。若
  人工恢复旧备份跨过已被覆盖的旧边界，重放切法和幂等键可能变化；这是已知边界。
- 停机/崩溃时间不计入超时：重启后没有已保存边界时，从确认位置重放并重新计时，停机
  期间写入的续行可能并入重新形成的记录；已经落盘的超时边界仍用于恢复已经切出的记录。

**错误、轮转与取消顺序**：轮转/截断时旧 epoch 已形成的完整记录先交付并确认，再传播
`ErrReset` / `ErrTruncated`；读后身份确认发现同 inode 被改写/截断时，本次刚读的
批次作废、不交付；读后确认发现 rename 轮转且旧 fd 未排空时，旧行仍可交付。`StartEpoch`
由包装器转发给原始行源，并先在旧记录确认后清理旧边界。

**指标**：`pending_records` 是未闭合记录数（0/1），`pending_bytes` 是该记录已缓冲的
原始字节；`lag_bytes` 包含源未读、包装器已读入未交付、Pipeline 在途三部分（§5.5）。
`records_read` / `bytes_read` 按交给 Pipeline 的记录数与 `Width` 之和计。

**已知边界**：超时由 agent 观察决定，不是写入方时间戳；sink 投递阻塞期间包装器不被
调用，超时、轮转发现和源端 lag 刷新延迟到恢复后补做；由下一条起始行、轮转、epoch
切换决定的边界不持久化；边界文件只保留最新一条，状态回退跨过旧边界时切法可能变化；
半行永不产出；`max_line_bytes` 对整条记录有效；多行边界不跨 epoch；外部删除边界文件
不在恢复保证内。

---

## 6. 状态文件磁盘格式

state 和 recorder 按 LF 定位，每次读取至多 64 KiB，确认行结束后才校验。
长行通过原文件的区间读取器分块解码字符串。state 按规范字段顺序计算 CRC32C，校验成功
后才保留流标识和游标。recorder 验证字段和 Base64，不保留历史负载。真实 EOF、长度、
修改时间及文件身份检查通过后才能截尾，截尾后同步。恢复错误不得作为坏记录进入 DLQ。

### 6.1 设计选择

**append-only 的 JSON Lines + 每行 CRC**，而不是「原地改写一个文件」。

| 选择          | 理由                                  |
| ----------- | ----------------------------------- |
| append-only | 原地改写被撕裂会一次性毁掉所有流的进度；append 最坏只毁最后一行 |
| 每行带 CRC     | 断电 / 撕裂可检测                          |
| 一行一个流的最新进度  | 加载 = 逐行读，`last-wins per stream`     |
| JSON        | 可人眼调试。性能不是瓶颈（只在 ack 后写，且可批量）        |

### 6.2 文件

| 路径                          | 内容                                    |
| --------------------------- | ------------------------------------- |
| `<state_dir>/state.log` | 进度记录，append-only，权限 `0600` |
| `<state_dir>/handoff/<sha256(StreamID)>.json` | 轮转交接日志：已发现但未证明被 cursor 越过的文件身份，快照替换，权限 `0600` |
| `<state_dir>/dlq/<sha256(StreamID)>.jsonl` | 死信队列：永久失败记录，append-only，权限 `0600`；目录 `0700`，由启动准备校验 |
| `<state_dir>/multiline/<sha256(StreamID)>.json` | 超时边界（启用多行时）：稳定结束键、版本/stream/CRC32C；快照覆盖，权限 `0600`；目录 `0700`，只由多行模式准备/校验 |

交接日志是一个完整 JSON 快照（不是 append-only）：`v`、`stream`、`crc`、
`entries`。`entries` 按发现顺序排列，每条只含 `dev`、`ino`、`id_ok`、`path`、
`head`、`head_len`；不写 offset，不写 ack。写入顺序为同目录临时文件 → 写完整 →
`fsync` → `rename` 覆盖 → `durable.SyncDir`；读取时 CRC 或版本不匹配就失败关闭。
条目上限 4096，超过上限返回 `ErrHandoffLost`。

多行超时边界文件也是完整 JSON 快照（`v`、`stream`、`crc`、`keys`），由
`internal/source/multiline` 写入；`keys` 当前至多一个稳定位置键。每次超时批次按
“临时文件 → 完整写入 → fsync → rename → 目录 fsync”覆盖整个文件，只保留最新一条，
不累积历史。读取时校验文件类型/权限/属主/符号链接、版本/stream/CRC 与条目数量，
任一不符失败关闭。它不是 `state.log`，不参与 ack。

`state.log` 每行：

```json
{"v":1,"stream":"file://7f3a@/var/log/app/app.log","epoch":3,"cursor":"{\"dev\":2049,\"ino\":123,\"off\":456,\"head\":\"a1b2c3d4e5f6a7b8\",\"head_len\":64}","offset":456,"updated":"2024-01-01T00:00:00Z","crc":"a1b2c3d4"}
```

`crc` = CRC32C(该行除 `crc` 字段外的规范化 JSON 字节)。

注意 `cursor` 里的 `off` 与行里的 `offset` **必须相等**——它们不相等就说明 §5.1 的边界约束被破坏了。

### 6.3 加载与恢复

```
1. 只读检查配置和输入输出冲突。--check 到此结束。运行时核实状态目录，打开 agent.lock 并取得非阻塞排他锁。
2. 持锁校验私有对象类型、属主、模式和链接数。逐行读 state.log，先辨认版本，再核对 schema 1 数据与 CRC。每条流采用最后一条有效进度。
3. 只读加载交接快照和启用的多行边界。在内存副本定位所需文件，核实进度和可达性，流式校验 recorder 的完整行。
4. 任一阻断错误都保留原件。只有确认 EOF、末段未换行且预检成功才允许截断并同步。修复出错立即停止，不保证跨文件回滚。
5. 初始化输出并开始采集。最后一次写入、停止和关闭都在锁内完成。进程退出时内核释放锁，锁文件是否存在不代表进程存活。
```

**交接匹配**：先按设备、inode 和可核实的前缀定位同代条目。精确匹配优先，长度不同可能是正常追加。无法消除歧义或会越过其他文件时停止。StartEpoch 已保存交接而 ResetTo 尚未落盘时，仍用旧游标判断是否需要换代。

**重放顺序**：文件源核对结束键所属文件和位置，已确认或不同文件的边界不参与切分。有效的未确认边界优先于新计时器，命中后立即收尾。确认不可达时报告恢复错误。切代清理旧边界，边界本身不能推进确认。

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

## 7. 投递失败处理与 DLQ

### 7.1 重试循环与失败分类

sink 失败只分三类：

| 分类 | 含义 | 处理 |
| --- | --- | --- |
| `Retryable` | 暂时性失败（连接重置、5xx、超时） | 退避后重试当前待发送记录，不推进水位 |
| `Backoff` | 下游要求放慢（429 + Retry-After 类提示） | `Hint > 0` 时等待 `Hint` 后重试当前记录；`Hint <= 0` 按 Retryable 处理 |
| `Permanent` | 记录本身永远无法成功（schema 拒绝等） | 定位记录 → 写 DLQ 并 fsync → 跳过它 → 继续其余记录 |

- 未包装、无法分类的错误和未知 `Failure` 枚举值一律按 `Retryable` 处理，不直接
  写入 DLQ。
- `Retryable` / `Backoff` 不设最大重试次数，不推进水位、不退出进程；等待必须响应
  context 取消。取消优先于失败分类：`ctx` 已取消或错误是 `context.Canceled` 时，
  不把这次 `Write` 的结果当作 Permanent 写入 DLQ。
- `Retryable` 的指数退避：初始约 200ms，每次连续失败翻倍，封顶约 30s；成功一次
  或把一条永久失败移出 pending 后清零；不引入 jitter。参数是内部常量，不新增
  配置项；测试通过可注入的等待函数模拟时间，生产路径用响应 context 的 timer。
- 等待期间不持有 Pipeline 状态锁、日志锁或 sink 锁；心跳、`Snapshot` 和 SIGTERM
  看门狗仍能工作。
- `context.Canceled`、SIGTERM 属于生命周期，不是 sink 失败分类，按正常退出处理。
- 投递调用和重试等待期间不调用 `RecordSource.NextRecords`；源端轮转发现与
  lag 刷新只在 `NextLines` / `NextRecords` / 路径检查时发生，窗口边界见 §5.6。

### 7.2 永久失败、索引与逐条隔离

Pipeline 对一个逻辑批次 `batch` 的处理：

1. 整批调用 `snk.Write(ctx, pending)`。返回 `nil` → 整个批次已有归宿，对原批次
   批尾 `Acknowledge` 一次。
2. 返回 `Retryable` / `Backoff` → 计数后等待并重试当前 pending。
3. 返回 `Permanent`：
   - 批次只剩一条：索引缺失或非法不再有歧义，直接按这一条的分类处理
     （Permanent → DLQ；Retryable / Backoff → 重试）。`HasIndex == true` 但索引
     非法仍然告警。
   - `RecordError` 带 `HasIndex == true` 且 `0 <= Index < len(pending)`：只把
     `pending[Index]` 写 DLQ 并 fsync，从 pending 移除，然后重发 pending 中**所有
     其他记录**（包括索引之前的记录）。索引只指出永久失败记录，不表示前缀成功。
   - `HasIndex == false`、不是 `RecordError`、或索引越界：改为按原顺序逐条发送
     当前 pending 来定位永久失败。`HasIndex == false` 是合法降级，不告警；
     `HasIndex == true` 但索引为负/越界必须记 warning（包含 sink、索引、当前批
     大小、错误信息），然后降级，不能 panic、删错记录或把整批写 DLQ。
4. 逐条模式的作用域是当前逻辑批次：单条成功 → 移除并继续下一条；单条
   Retryable / Backoff → 重试这一条；单条 Permanent → 写 DLQ、fsync、移除并继续；
   进入逐条模式后当前批次不再切回整批，下一个逻辑批次重新从整批 `Write` 开始。
5. DLQ 写入、文件 fsync、目录创建/fsync、运行期身份/长度检查失败：不 ack、不继续
   发送后续记录、不推进水位，返回永久错误（退出码 1）。
6. pending 为空（批内所有记录都已进 DLQ）时不再调用 `sink.Write`，但对原批次批尾
   仍执行一次 `Acknowledge`。
7. 所有剩余记录都成功送达或已 fsync 进 DLQ 之后，才对**原批次**批尾执行一次
   `Acknowledge`；确认水位只能推进到原批次的批尾。DLQ 写成功本身不等于水位前进。
8. 取消时：停止发起新的发送和新的 DLQ 写入，取消退避等待。已经在途的单次写若
   成功返回，且整个逻辑批次的所有记录都已成功送达或已 fsync 进 DLQ，允许完成
   这一次 ack；否则不 ack。已经完成 fsync 的 DLQ 记录可以保留，但不得仅因它已
   落盘就推进水位。

`Sink.Write` 返回错误时可能已经写入任意一部分记录；因此 Pipeline 必须重发 pending
中所有其他记录，允许重发产生重复，幂等键 `record.Key.ID()` 始终不变。崩溃在
“DLQ 已 fsync、ack 未写”之间时重启会产生 DLQ 重复；崩溃在“sink 成功、ack 未写”
之间同样产生重复，两者都不丢原记录。

### 7.3 DLQ 目录、格式与持久化

**位置与权限**。`<state_dir>/dlq/<sha256(StreamID)>.jsonl`；目录 `0700`，文件
`0600`。状态根目录和私有子目录均要求运行用户所有、0700。
共享祖先和 recorder 父目录无需私有化。已存在文件须核实打开后的身份再写入。

**启动准备**。正式启动在开始采集前调用 `dlq.Prepare`：

- 缺失时用 `durable.EnsureDir` 创建目录链并逐级 fsync；新建的最终目录显式保证
  为 `0700`。
- 已存在时必须校验：是目录、不是符号链接、权限恰为 `0700`、属主为当前运行用户。
  任一不符启动失败（退出码 1），不自动 chmod。
- 随后在目录内创建临时探针文件（`O_EXCL`、`0600`），写入少量数据、fsync 文件、
  fsync 目录、关闭并删除；任一步失败启动失败。崩溃遗留的探针文件不当作 DLQ
  数据，也不阻止后续启动。
- 目录 fsync 沿用 `durable.SyncDir` 语义：`EINVAL` 按平台不支持降级为成功，其他
  错误按启动或写入失败处理。
- `--check` 只做配置校验，不调用这套准备逻辑，不创建/打开任何目录或文件。

**行格式 v1**。每行一条 JSON，至少包含：

```json
{
  "v": 1,
  "stream": "file://web-01@/var/log/app/app.log",
  "key": "sha256-hex-record-key",
  "record": { "stream": "...", "epoch": 1, "offset": 0, "length": 10, "width": 11, "read_at": "...", "data": "..." },
  "failure": "permanent",
  "error": "sink: ...",
  "recorded_at": "2026-12-19T00:00:00Z"
}
```

`record` 使用 `sink.WireRecord`（保留 `data` / `data_b64`、`width`、`read_at`），
`key` 是 `record.Key.ID()`，`failure` 固定为 `permanent`。DLQ 格式版本 `v=1` 与
`state.log` 的 schema 版本相互独立。

**文件打开与追加**。首次写入时按流打开文件：

- 已有文件必须校验权限 `0600`、属主为当前用户，且是普通文件；Linux 上用
  `O_NOFOLLOW` 拒绝最终一级符号链接。不满足返回永久错误，不 ack。
- 首次创建文件后 fsync 父目录；文件以 `O_APPEND|O_CREATE` 语义打开，只写句柄
  可用 `O_WRONLY`；需要检查文件尾时使用 `O_RDWR` 或单独的只读句柄。
- 每条记录完整写入（含行尾 `
`）并成功 `fsync` 后，`dlq_records` 才加一，且之后
  才允许跳过/移除该记录。每条记录一次 fsync，不做组提交。
- 崩溃半行：首次打开已有文件时检查最后一个字节；文件非空且不以 `
` 结尾时，
  下一次真实追加在 JSON 记录前补一个 `
`，并与该记录在同一次写入中一起 fsync。
  旧半行保留为坏行，新记录一定从独立行开始；解析时跳过坏行。
- 运行期检查：Writer 打开文件后记住身份（`dev/ino`）和期望长度；每次追加前
  `stat` 路径，确认仍是同一文件且长度等于期望值；追加并 fsync 后再次确认同一
  文件且长度等于期望值。路径消失、inode 改变、长度变化或其他变化都视为 DLQ
  写入失败：不 ack、不继续发送后续记录、返回永久错误（退出码 1）。
- 只追加，不自动清理、不自动轮转、不设保留期、不加 CRC、不提供回放工具。多个
  进程由状态目录的排他锁互斥。DLQ 不另加锁。`instance_id` 变化会
  对应新的 `StreamID` 和新的 DLQ 文件。
- 检查与 ack 之间仍存在外部并发删除/替换/截断的残余竞态；运行中修改 DLQ 文件
  不属于支持范围，运维应在进程停止后清理。

### 7.4 指标、告警与退出码

- `send_failures`：每次 `Sink.Write` 返回错误都加一，包括初始整批失败、逐条隔离
  失败、Retryable/Backoff 失败和 Permanent 失败；成功不加。
- `retry_failures`：每次因 `Retryable` / `Backoff` 进入重试加一，按失败发生次数计，
  不按记录数计。
- `dlq_records`：每条记录成功写入 DLQ 并 fsync 后加一，按记录数计，不按批次数计；
  写失败不加。
- `records_read` 按交给 Pipeline 的记录数计；`bytes_read` 按这些记录的 `Width`
  之和计（含内部与末尾行尾）。
- `pending_records` 是包装器当前未闭合记录数（0/1）；`pending_bytes` 是该记录已缓冲
  原始字节数。心跳与 SIGUSR1 同时输出两者，和 `lag_bytes` 分开。
- 心跳与 SIGUSR1 快照都输出上述字段。重试期间不 ack，已读出未确认的 in-flight
  字节继续计入 `lag_bytes`。
- 每成功写入一条 DLQ 记录至少输出一条 warning，包含 stream、key、failure 与错误
  摘要（摘要最多 512 字节），不得包含记录的 `data` / `data_b64` 载荷。`HasIndex`
  非法的回退也必须 warning；`HasIndex == false` 的合法降级不按非法索引告警。
  重试不要求每次失败都记录日志，由计数器和心跳体现。
- 退出码：`0` 正常退出 / SIGTERM 完成有界清理 / context 取消；`1` 不可继续的
  永久错误（配置、状态、超长行、交接文件丢失、DLQ 写/fsync 失败等）；`2` 保留
  语义位，当前版本不再产生（sink 的 Retryable/Backoff 进程内重试，不退出）；
  `3` 启动时源路径不存在。
- 5 秒退出总预算覆盖停止读取、join 后台 goroutine、等待重试、关闭 sink 与关闭
  DLQ Writer；超时看门狗独立于业务 goroutine，不等待 Pipeline 状态锁、日志锁或
  sink 锁。最终诊断仍受预算约束，超时路径不写 stderr，直接以 1 退出。正常路径先完成 `Run → join → sink.Close`，
  再关闭 DLQ Writer。

### 7.5 已知边界

- 重试不设上限：sink 永久不可用时进程保持运行、不 ack；没有主动告警通道。
- 投递阻塞期间源端不发现轮转、源端 lag 不刷新，窗口可能延长到 sink 恢复为止
  （见 §5.6）。
- DLQ 只追加、不清理、不回放；磁盘增长由运维负责，人工回放必须保留原幂等键。
- 崩溃最后一行可能是半条 JSON；无 CRC，解析时跳过坏行。下次真实追加前补 `
`
  只修复行边界，不改变“不自动清理”的语义。
- 非法索引会降级为逐条发送，性能下降但不丢、不误删；sink 实现必须修复。
- 运行期外部修改 DLQ 文件只在检查点被发现；检查与 ack 之间仍有并发竞态。
- 每记录 fsync，不做组提交；批量永久失败的吞吐不在本版优化范围。

## 8. 崩溃恢复分支

下表是恢复与失败分支的**设计契约**；实际能力与限制见 [README](../README.md)
与 CHANGELOG。**这是实现的核心，也是混沌测试要逐条覆盖的对象。**

| 分支      | 条件                   | 动作                                        | 是否可能重复 |
| ------- | -------------------- | ----------------------------------------- | ------ |
| **R1**  | `state.log` 不存在      | 全新启动，所有流从 0                               | —      |
| **R2**  | `state.log` 尾部撕裂     | 丢弃最后一条不完整行，用之前的进度                         | 是（安全）  |
| **R3**  | 启动时源路径不存在            | 退出码 3，交由 systemd 退避重启                     | —      |
| **R4**  | 源 inode 变了           | 交接日志落盘后 pin 新文件；旧 fd 排空（drain 窗口无新字节）；`epoch++`；从 0 读 pinned 文件 | —      |
| **R5**  | 源变短（`offset > size`） | `epoch++`，从 0 重读                          | 否      |
| **R6**  | 前缀指纹不匹配              | 判定为文件被改写或 inode 复用；`epoch++`，从 0 重读      | —      |
| **R7**  | 持久化位置不在记录边界上         | **理论上不应发生（I4）**。若发生：回退到本记录起点重读            | 是（安全）  |
| **R8**  | sink 暂时不可达（Retryable / Backoff） | 进程内退避重试，不推进水位、不退出；`lag` 中的 in-flight 字节保留；等待可取消 | 是（安全）  |
| **R9**  | 永久失败（poison）         | 定位记录 → 写 DLQ 并 fsync → 跳过 → 其余记录成功或进 DLQ 后 ack 原批次；DLQ 失败则停止 | 允许 DLQ/sink 重复 |
| **R10** | 状态版本不匹配 | 保留原件并报告版本错误，退出 1 | 否 |
| **R11** | 当前文件找不到，交接日志还有 pending | 告警；从最早、可定位的 pending 进入新 epoch；不按当前 path 跳过它 | 是（安全）  |
| **R12** | pending 找不到 / 交接日志损坏  | `ErrHandoffLost` 失败关闭，不跳过该条目去读更晚文件            | —      |
| **R13** | 有已保存的超时边界，state 尚未越过该切点 | 重放时按稳定位置键在该行后收尾，重新形成同一条超时记录；写完本批再确认 | 是（安全） |
| **R14** | 无已保存边界（首次运行、正常超时前崩溃或外部删除） | 从 state cursor 重放并重新计时；停机期间续行可能并入重开记录；不从时间上猜测超时 | 是（安全） |

**R3 的恢复边界**：停机期间，若 logrotate 压缩或删除了仍有未读数据的轮转文件，
agent 无法自动补读这部分数据。建议保留可定位的未压缩原文件，保留期应覆盖停机前
已有的积压、最长计划停机时间及重启后的追赶时间。

运行中路径消失不走 R3：Source 保留旧 fd 读到 EOF，等待路径重现后重新判身份，进程不退出。

---

## 9. 并发模型演进

并发按阶段引入：先保证单流串行模型下的核心不变量，再扩展多流与并行。

| 阶段     | 模型                                           | 验证什么           |
| ------ | -------------------------------------------- | -------------- |
| **当前** | 单 reader goroutine；inotify 唤醒 + 轮询兜底；sender 串行；重试、逐条隔离与 DLQ 在同一 goroutine | 状态机、两个水位、轮转交接、投递失败处理 |
| **后续：多流** | 每流一个 reader goroutine；sender 串行              | 多流、公平性      |
| **后续：并行 sender** | sender 按 `stream` 哈希分到 N 个 worker（同流串行、跨流并行） | 吞吐、保序          |
| **后续：WAL** | WAL 写入者独立 goroutine + 组提交                    | 全量             |

当前实现仍只有一个 reader goroutine；inotify watcher 只是唤醒者，heartbeat
与 `SIGUSR1` 循环只读 Source 的原子快照，它们在 `Run` / `main` 返回前被 join，
不会与 `Close` 重叠。watcher 的 `Close` 也会 join 自己的读取 goroutine。
投递重试、逐条隔离和 DLQ 写入都在这个 reader/sender goroutine 上串行发生；
重试等待不持有 Pipeline 状态锁、日志锁或 sink 锁，外部 `Snapshot`、心跳与
`SIGUSR1` 可以继续读取计数。DLQ Writer 只由这个 goroutine 调用，并在 `Run`
返回后、退出预算内关闭。表中的多流并发模型是设计演进方向，不是当前能力。

**保序规则**：同一个 `stream` 上任何时刻**最多一个在途批次**。跨流可并发。

**背压规则**：所有 channel 必须有界。有界即背压，无界即 OOM。

---

## 附录 A 已定决策

> **规则：只追加，不修改。**
> 决策被推翻时，保留原条目并标注 `已被 Dxx 取代`，不要删、不要改理由。
> 历史记录的全部价值就在于它不被改写。

| 编号      | 决策                                  | 理由                                                                |
| ------- | ----------------------------------- | ----------------------------------------------------------------- |
| **D1**  | 单机 daemon，systemd 管理                | 「装到任何机器就能干活」的唯一形态；sidecar 和进程内库都会绑死特定环境                           |
| **D2**  | v1 只做日志文件源                          | 文件源把最难的部分（轮转、inode、崩溃恢复）逼出来；push 源需要 WAL，复杂度翻倍                    |
| **D3**  | 但接口按「不透明游标」设计                       | 推迟实现可以，推迟决定不行。否则以后加 push/journald 要改状态格式和恢复逻辑                     |
| **D4**  | 内核**不实现去重**                         | 去重是 sink 的契约。内核只承诺 P1 + P2。这样新增 sink 是纯增量                         |
| **D5**  | sink 的 `Idempotency` 必须显式声明         | 声称 `None` 的链路（Kafka/Loki）文档里必须明说「至少一次」，否则用户会把重复当 bug 报            |
| **D6**  | 死信队列进 v1                            | 一条毒记录堵死整条流是必然会发生的事故，不是边界情况                                        |
| **D7**  | 默认「宁可重复，不可丢失」                       | 落在 I6                                                             |
| **D8**  | 实现语言 Go                             | 瓶颈是把混沌工装建起来跑起来，不是极限性能；并发形状与 Go 天然匹配；静态单二进制                        |
| **D9**  | 编译期插件，不做 `.so` 动态加载                 | 避免 ABI / 跨库内存管理 / 卸载时序问题                                          |
| **D10** | 配置用 JSON，零第三方依赖                     | 学习成本低、构建不需要网络；YAML 可在 v2 评估                                       |
| **D11** | agent 不解析业务内容（severity、结构），解析放 sink | 解析规则会变，规则一变就要回放历史；agent 不该被日志格式绑死。唯一例外是多行聚合，它跨多次 read，只能在 agent 做 |
| **D12** | 超长行报错停止，不静默截断                       | 截断会产出内容错误的记录，且占一个正常的位置键，事后极难发现。符合 D7                              |
| **D13** | 记录型文档按「只回答一个问题」拆分，引用用锚点不用章节号        | 章节号会随插入错位（本项目发生过 6 处悬空引用）；一个事实只允许有一个权威出处，其他位置只链接                  |
| **D14** | 投递端失败处理：Retryable/Backoff 在进程内无限重试；Permanent 先写 DLQ 并 fsync 再跳过；DLQ 只追加、不自动清理 | 暂时故障恢复后自动追平，毒记录不再堵死整条流；删除死信需要单独定义数据丢失政策，不能默认自动清理 |

## v0.2.5 恢复顺序

只读预检完成后，FileStore.Load 复核文件、修复未换行残尾，并在返回水位前同步已有文件一次。
失败不发布水位。首次投递使用首条完整记录的结束游标补齐缺失指纹，Tracker 在锁内核验代际、
旧游标和零偏移，先追加并同步再更新内存。该写入不确认字节，后续 Ack 从绑定后的游标开始。

多行 Resume 从已打开的文件尾部逆向扫描，最多读取 max_line_bytes 字节。固定终点只抑制静默
超时，不取代起始行或持久化切点。关闭、换代及再次 Resume 清空保护。切点仍是单槽，
新超时覆盖旧值，StartEpoch 清除旧值。不能依赖它恢复人工回滚后的多个历史代际。
