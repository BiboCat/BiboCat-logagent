# logagent 架构与状态机

| 项    | 值                      |
| ---- | ---------------------- |
| 文档版本 | v0.2                   |
| 职责   | **只回答：怎么做到的，以及为什么这么选** |
| 读者   | 实现者、贡献者                |

**本文件不包含**：

| 内容       | 去哪                                 |
| -------- | ---------------------------------- |
| 术语定义     | [README#术语](../README.md#术语)       |
| 系统必须满足什么 | [requirements.md](requirements.md) |
| 进度与路线图   | [README](../README.md) 当前状态与里程碑    |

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

| 规则                                         | 原因                  |
| ------------------------------------------ | ------------------- |
| `record`、`frame`、`config` 不依赖任何其他内部包       | 它们是叶子，改动成本最低        |
| `source`、`sink`、`state` 互相**不依赖**          | 三者可独立替换、独立测试        |
| 只有 `pipeline` 认识三者                         | 编排逻辑集中在一处，改流程只改一个文件 |
| 具体实现（`source/logfile`、`sink/file`）只依赖对应接口包 | 加一个新源/新 sink 不触碰内核  |
| `record` 绝不知道 inode、路径、文件格式                | 它是纯数据单元             |

**关键约束：内核只认识「不透明游标 + 字节流」**，不认识 inode / offset / 路径。
这是 D3 的落地方式：v0/v1 只有 file 一个源，但接口按 journald（cursor）、容器 CRI、
push→WAL 三种未来形态设计过，三者都能装进来。

---

## 2. 核心不变量

这六条是实现的宪法。任何改动违反其中一条即为缺陷，且必须有对应的测试守着。

| 编号     | 不变量                                          | 违反后果        | 守护测试                                                                    |
| ------ | -------------------------------------------- | ----------- | ----------------------------------------------------------------------- |
| **I1** | 持久化进度**只能**在 sink 返回成功之后推进                   | 丢数据         | `state_test.go`（`ErrGap` 拒绝推进）                                          |
| **I2** | WAL 回收**只能**跟随确认水位，绝不能跟随读取水位                 | 丢数据         | —                                                                       |
| **I3** | 每个流的持久化进度必须**单调递增且连续**；跳过一批即视为丢数据，必须报错而非静默接受 | 静默丢数据       | `state_test.go`（`TestAcknowledgeRejectsGap`）                            |
| **I4** | 持久化进度必须**落在记录边界上**                           | 恢复时产出被截断的记录 | `logfile_test.go`（`TestNextOnlyReturnsCompleteRecords`）、`frame_test.go` |
| **I5** | 幂等键必须**稳定**：同一记录任何时候重算结果相同                   | 去重失效 → 永久重复 | `record_test.go`                                                        |
| **I6** | 状态损坏时**回退（产生重复）而不是前进（产生丢失）**                 | 丢数据         | `store_file_test.go`（撕裂尾部被丢弃）                                           |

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

// 可选能力：位置语义失效后，由源确定新 epoch 的起点。
type EpochStarter interface {
    StartEpoch(ctx context.Context) (Cursor, error)
}
```

`EpochStarter` 不扩大 `Source` 主体。文件源实现它，使 `state.log` 在新 epoch
保存确定的起始 cursor，而不是空串；还没有“起点是什么”的源继续走旧路径。

**契约要点**：

1. **可重放性**：同一个 `Cursor` 重放必须得到同样的字节序列。不满足它的东西（网络 push socket）不能直接实现本接口——必须先落成本地 WAL，再把 WAL 当作 Source。
2. **`ID()` 跨重启稳定**，且包含 `instance_id`。
3. **返回的字节必须落在记录边界上**（本项目最容易被误实现的一条）。若 Source 只顾"读了多少就推进多少"，持久化位置就会落在记录中间，重启后从半条记录中间开始读，**那半条的前半段永久丢失**。详见 §5.1。
4. `Next` 返回的 `next` 只是**候选位置**，尚未成为事实。只有经过 `state.Acknowledge` 才写入磁盘。
5. `Next` 返回的 `data` 归调用方所有：Source 保证返回后不再改写该切片（否则跨 goroutine 传递会读到被覆盖的内存——经典的 slice 别名 bug）。

错误语义：

| 错误               | 含义                      | 上层动作                 |
| ---------------- | ----------------------- | -------------------- |
| `ErrSourceGone`  | 启动时源不存在               | 退出码 3；运行中路径消失由 Source 保留旧 fd 等待 |
| `ErrTruncated`   | 文件变短（copytruncate）      | `epoch++`，从 0 重读     |
| `ErrReset`       | 位置语义失效（inode 复用、前缀指纹不匹配、同 inode 就地改写） | `epoch++`，从 0 重读     |
| `ErrLineTooLong` | 单条记录超过 `max_line_bytes` | **停下来报错**，不静默截断（D12） |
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

一条硬约束：**Source 只在记录边界上推进游标**。

按行切分的源，读到 64 KiB 时最后一个字节很可能不是换行符。如果这时整个推进游标，
持久化的位置就落在记录中间（破坏 I4）。重启后从那里 `seek`，那半条记录的前半段
就再也读不到了——**永久丢失**。

实现方式（`source/logfile`）：

1. 用 `ReadAt` 从当前 offset 读一个窗口，不共享文件偏移
2. 用 `LastIndexByte` 找窗口内最后一个 `\n`
3. 只消费到该位置（`consumed = idx + 1`），推进 offset 并返回这段完整记录
4. 窗口内没有换行符 → 不推进 offset，下次从同一位置重读（写入方还没写完是正常状态）；
   窗口读满仍无换行则扩大窗口，直到 `max_line_bytes`

这个 bug 真实发生过：端到端测试里 `state.log` 出现 `cursor.off=65536` 而
`offset=65502`，差值正好是那条未闭合记录的字节数。回归测试：
`TestNextOnlyReturnsCompleteRecords`。

### 5.2 字节记账

`frame.Frame` 同时带 `Data` 和 `Width`（含分隔符的原始字节数）。
偏移记账必须用 `Width` 而不是 `len(Data)+1`——后者遇到 CRLF 会产生 1 字节漂移，
同样破坏 I4。落到 sink 的 `WireRecord` 也带 `width`，消费方按
`width-length` 判断分隔符：1 字节是 LF，2 字节是 CRLF，从而逐字节还原源文件。

`frame.Line` 的 `Pending()` 对 logfile 源恒为 0（因为 Source 已保证边界）。
它在这里是一层防御性检查，真正会发挥作用的场合是：换成天然按条目分条的源
（journald、WAL），边界不再等于换行符。

### 5.3 超长行

单条记录超过 `max_line_bytes` 时，**扩大读取窗口**重试（几何增长，上限即
`max_line_bytes`），而不是无限吃内存。到上限仍无分隔符 → 返回 `ErrLineTooLong`。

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
还没读的字节数”。它由两部分相加：

- Source 侧：当前 fd 的剩余字节（`size - off`）+ 所有 pending（已 pin 的 fd，
  或交接日志里尚未打开、按路径提示 stat 的文件）；
- Pipeline 侧：已经通过 `Next` 读出、但还没成功 `Acknowledge` 的在途批次。

Source 不知道 ack 是否发生，Pipeline 也不解析文件；把 lag 拆成这两部分，
才能让 sink 阻塞时在途批次仍计入 lag，同时不把 `Cursor` 语义泄漏进内核。
任一部分无法取得可信值（路径消失、fd 不可 stat 等）时，心跳输出
`lag_known=false`、`lag_bytes=-1`，不使用 0 冒充未知。

### 5.6 发现延迟与模型边界

- 正常情况下由 inotify 提前唤醒，发现延迟不再等于轮询间隔；inotify 不可用时
  延迟上限为轮询间隔（默认 200ms）。
- 事件只触发重新检查，不携带读取决定；事件丢失由轮询兜底。
- rename 后如果写入方持续写旧 fd，切换会继续等待旧 fd 静默；只有连续 drain
  窗口没有新字节才切换，新文件在这之后才被读。
- drain 窗口外的旧 fd 写入不保证送达；窗口到期切换时记录 warning。
- inotify 队列溢出期间出现又消失、已经不在磁盘上的文件无法恢复；外部在停机
  期间删除或把文件压缩成新文件，也属于无法恢复的边界。
- 文件出现后在 agent 打开并写入交接日志之前就被改名/删除，不属于已发现文件
  的保证范围；文件被移出源路径所在目录树、就地截断/改写导致身份不匹配，也
  不在完整恢复保证内。
- 交接日志损坏或 required pending 无法定位时失败关闭，不静默重建。
- `.gz` 归档文件不读取；只跟随路径处能被身份校验定位的文件。
- 多行日志按行切分。
- inode 复用防御依赖 `(dev, ino)` 与前缀指纹，不使用 `btime`。

---

## 6. 状态文件磁盘格式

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

交接日志是一个完整 JSON 快照（不是 append-only）：`v`、`stream`、`crc`、
`entries`。`entries` 按发现顺序排列，每条只含 `dev`、`ino`、`id_ok`、`path`、
`head`、`head_len`；不写 offset，不写 ack。写入顺序为同目录临时文件 → 写完整 →
`fsync` → `rename` 覆盖 → `durable.SyncDir`；读取时 CRC 或版本不匹配就失败关闭。
条目上限 4096，超过上限返回 `ErrHandoffLost`。

`state.log` 每行：

```json
{"v":1,"stream":"file://7f3a@/var/log/app/app.log","epoch":3,"cursor":"{\"dev\":2049,\"ino\":123,\"off\":456,\"head\":\"a1b2c3d4e5f6a7b8\",\"head_len\":64}","offset":456,"updated":"2024-01-01T00:00:00Z","crc":"a1b2c3d4"}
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
4. 若版本不匹配 → 视为不可信行并按 I6 回退；引入新 schema 时必须在
   这里提供迁移，迁移失败仍按 I6 保守回退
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
| **R8**  | sink 不可达             | 进度不动，进程以非零码退出，由 systemd 重启；`lag` 上升            | 是（安全）  |
| **R9**  | 永久失败（poison）         | 写 DLQ → 跳过并推进水位 → 计数告警                    | —      |
| **R10** | 状态版本不匹配              | 迁移；失败则保守回退                                | 是（安全）  |
| **R11** | 当前文件找不到，交接日志还有 pending | 告警；从最早、可定位的 pending 进入新 epoch；不按当前 path 跳过它 | 是（安全）  |
| **R12** | pending 找不到 / 交接日志损坏  | `ErrHandoffLost` 失败关闭，不跳过该条目去读更晚文件            | —      |

**注意 R3 的隐藏损失**：agent 停机期间如果 logrotate 把文件转走并压缩 / 删除，
那段数据永久丢失。唯一的缓解手段是让**源端保留期 > 最长计划停机时间**（见 NFR 3.5）。

运行中路径消失不走 R3：Source 保留旧 fd 读到 EOF，等待路径重现后重新判身份，进程不退出。

---

## 8. 并发模型演进

刻意分期引入并发。**v0 零并发**，因为它已能验证全部核心不变量。

| 阶段     | 模型                                           | 验证什么           |
| ------ | -------------------------------------------- | -------------- |
| **v0** | 单 goroutine，轮询单文件，阻塞式                        | 状态机、两个水位、崩溃恢复  |
| **v1** | 每流一个 reader goroutine；sender 串行              | 多流、轮转、inode 复用 |
| **v2** | sender 按 `stream` 哈希分到 N 个 worker（同流串行、跨流并行） | 吞吐、保序          |
| **v3** | WAL 写入者独立 goroutine + 组提交                    | 全量             |

当前实现仍只有一个 reader goroutine；inotify watcher 只是唤醒者，heartbeat
与 `SIGUSR1` 循环只读 Source 的原子快照，它们在 `Run` / `main` 返回前被 join，
不会与 `Close` 重叠。watcher 的 `Close` 也会 join 自己的读取 goroutine。
表中的多流并发模型是设计演进方向，不是当前能力。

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
