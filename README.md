# logagent

logagent 在 Linux 上采集可重放的本地日志。整批记录成功交付或按规则写入死信队列后，才确认该批进度。
崩溃后，已交付但尚未确认的记录可能重发。file 按位置键覆盖同名文件，stdout 和 recorder 不去重。
可恢复范围见[轮转与崩溃保证的边界](#轮转与崩溃保证的边界)。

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
| **记录**（record）    | 从流中切分出来的、边界完整的一条日志；单行模式一行一条，多行模式按起始行模式和静默超时切分          |
| **`epoch`**       | 位置语义的代际编号。源被轮转 / 截断 / inode 复用时自增               |
| **幂等键**           | `(StreamID, Epoch, Offset, Length)` 四元组的摘要，用于去重 |
| **水位**（watermark） | 读取水位记录已读位置，确认水位记录已持久化的恢复位置                          |
| **sink**          | 日志的下游终点                                         |
| **死信队列**（DLQ）     | 永久失败记录的去处，防止一条毒记录堵死整条流                         |
| **lag**           | `lag_bytes` 统计源端未读、包装器缓冲和投递在途的字节数，结合 `lag_known` 判断是否完整                   |



---

## 快速开始

安装包、服务账号、手动启用、日志和卸载步骤见 [Linux 部署说明](docs/deployment.md)。
在 Linux 中执行 `make package`，产物和 SHA256SUMS 位于 dist。

```bash
# 以下命令在 Linux 项目根目录执行，需要 Go、Make 和 Python 3
make build          # → bin/logagent（本机平台）
make cross          # → bin/logagent-linux-amd64 / arm64

# 校验配置
./bin/logagent --check --config configs/logagent.example.json

# 跑单元测试
make test

# 跑混沌测试：按预设间隔强杀并重启，检查序号覆盖和位置键稳定性
make build && python3 tools/chaos/run.py --binary ./bin/logagent

# 轮转 + SIGUSR1 风暴场景（rename 每 100ms 一次，持续约 10s）
make chaos-rotate

# 轮转 + kill -9 + SIGUSR1 + SIGTERM 组合场景
make chaos-full
```

生产运行与完整测试使用 Linux。Windows 可运行以下可移植测试。持久化、文件身份和 Unix 信号用例须在 Linux 执行。

```powershell
go test -count=1 ./internal/config ./internal/record ./internal/frame ./internal/sink ./internal/version
go test -count=1 ./internal/state ./cmd/logagent -run 'Test(Acknowledge|Reset|Tracker|Position|MultiSource|CheckDoes|InvalidRegex)'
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

多行配置示例（省略 `multiline` 就是单行模式）：

```json
{
  "instance_id": "web-01",
  "state_dir": "/var/lib/logagent",
  "sources": [
    {
      "path": "/var/log/app/app.log",
      "multiline": {
        "start_pattern": "^\\d{4}-\\d{2}-\\d{2}",
        "timeout_ms": 2000
      }
    }
  ],
  "sink": { "type": "stdout" }
}
```

`start_pattern` 必填，按 RE2 编译；`timeout_ms` 省略时为 `2000`，显式值必须大于 0。
配置和 `--check` 都会校验正则；本版不提供 continuation pattern、negate、内置预设或
热重载。

---

## 启动和升级检查

从 v0.2.4 升级时保留实例名、源路径和整个状态目录。状态格式仍为 schema 1。先核对原配置的 null 值、路径和权限。停止旧实例后备份完整状态及输出。用运行用户执行以下只读检查，将示例路径替换为实际路径。

```sh
find ./state -printf '%m %u %n %y %p\n'
stat -c '%a %U %h %F %n' ./out/sink.jsonl  # 使用 recorder 时
./bin/logagent --config configs/logagent.example.json --check
```

核对属主、模式、链接数和类型。状态根目录、handoff、multiline 和 dlq 私有目录应为 0700，锁和私有普通文件为 0600，文件只允许一个硬链接。确认对象真实且归属正确后，可逐项运行 `chmod 700 目录`、`chmod 600 文件`。属主错误由管理员核实后单独更正，不要对共享目录递归修改。recorder 可使用共享父目录，每个实例须有独立输出。源日志权限不变。

- file 模式下，用 `stat -c '%a %U %h %F %n' /实际日志路径` 检查链接数。多硬链接日志会被拒绝，包括与输出无关的链接。更换路径可能改变流身份。
- 用 `find ./out -printf '%m %u %n %y %p\n'` 核对 file 根及分片为运行用户的 0700 真目录，记录文件为运行用户所有的 0600 单链接普通文件。祖先须由 root 或运行用户所有且不可组写或全局写。共享 sticky 目录下须预先建好可信子目录。路径不可含符号链接。检查模式只核对根及祖先，分片及目标在写入时复核。
- 仅 `sources[i].multiline` 可以为 null，表示关闭多行。其他字段需要默认值时请省略，重复字段中的 null 也会被检查。
- 进度和 recorder 恢复按 64 KiB 分块扫描，长行按字段校验，不用当前采集上限裁剪历史记录。恢复后保留的流标识和游标仍占用相应内存。勿单独回退进度，否则可能复用旧键或改变多行切分。

- `--check` 不创建文件或加锁。可检查尚不存在的源。实际运行只接收普通文件，拒绝自身输出及其别名。
- `multiline.timeout_ms` 默认 2000，必须大于零。 `drain_window_ms` 默认 600，显式零也取默认值。两者均为整数，最大 9223372036854，不接受 null。
- 状态目录已被另一个实例锁定（`agent.lock` 被占用）时退出 1。检查正在运行的实例，不要删除 agent.lock。单独存在锁文件不代表实例存活。
- 启动时找不到源且无文件可恢复时退出 3。轮转中短暂缺失可等待。完整行损坏、未知版本、非法进度、权限异常或读写失败时退出 1。先备份并查看报错路径，核对文件来源和版本，必要时从可信备份恢复。不要删除进度强行启动。
- 正式启动的只读预检全部通过后，才允许清理未换行的状态或 recorder 残尾。修复失败时检查已完成的截断和同步结果，不能假设所有文件自动回滚。
- 读取变慢不会提前拆开未确认的多行记录。若原结束位置确定不可达，将停止恢复。已交付但尚未确认的记录可能以相同键重发。

## 当前版本限制（v0.2.5）

- 实例名（含自动取得的主机名）不能含 ASCII `@`，路径允许。改名产生新流，可能重采。
- 轮转搜索从根目录第 0 层至第 8 层，最多检查 50000 个目录项。跳过更深子目录会汇总告警，
  即使命中也请核对轮转策略。范围外旧尾可能漏采。后继文件身份无法确认时，
  `lag_known=false` 且 `lag_bytes=-1`，不代表无积压。
- 推荐 rename + create 并保留旧文件。相同 inode 和相同采样前缀的原地改写仍可能覆盖旧记录。
  不要单独回退 state.log，历史代际和跨代切点可能无法还原。

当前版本只支持**单源、单流**：采集一个具体文件，支持单行记录和“起始行模式＋静默超时”
的多行记录。文件源使用 Linux inotify 提前唤醒，并以 200ms 轮询兜底：

- 不支持多源、glob、容器 CRI、journald、网络 push、HTTP sink、sd_notify 心跳；
- 不提供 metrics endpoint；自监控以每分钟心跳与 `SIGUSR1` 即时快照的日志形式导出；
- `instance_id` 留空时取 hostname，不单独落盘；`state.log` 没有压实；
- 不提供完整 WAL、组提交、配置热重载；`state.log` 的 `schema` 仍为 1；
- DLQ 只追加，不自动清理、不自动轮转、不设保留期、不自动回放，也不提供回放工具；
  磁盘增长由运维负责；
- 多行只支持起始行模式 + 静默超时，不支持 continuation pattern、negate、`max_lines`
  或内置多行预设。

### 多行记录与超时边界（v0.2.5）

数据流固定为：**文件 → 原始行源 → 多行包装器 → Pipeline（投递/重试/DLQ/ack）
→ sink**。原始行源只返回完整物理行和位置，不认识多行规则；单行模式和多行模式都经过
同一个包装器，Pipeline 只消费完整记录批次。

- **起始规则**：匹配 `start_pattern` 的行开始一条新记录；当前有未闭合记录时，不匹配的
  行作为续行追加；当前没有未闭合记录且不匹配的行作为单行记录立即产出；空行按普通行处理。
  匹配目标是去掉行尾（包括 CRLF 的 `\r`）的行内容，原始字节仍原样保留。
- **记录字段**：`Offset` 是第一条行起始偏移；`Width` 是整条记录的原始跨度（含内部和最后
  一行行尾）；`Data` 去掉整条记录最后一行行尾、保留内部换行；`Length = len(Data)`；
  `ReadAt` 是记录形成并交给 Pipeline 的时刻。幂等键公式仍为
  `(StreamID, Epoch, Offset, Length)`。
- **静默超时**：从最后一条完整行被读入开始计时，每条新完整行重置计时。没有换行符的半行
  不参与计时、永远不产出。超时只结束当前未闭合记录；超时后迟到的续行按新记录或单行记录
  处理。普通读取到文件末尾（EOF）不是收尾信号，最后一条未闭合记录要等超时、下一条起始行
  或 epoch 切换。
- **轮转/截断**：多行记录不能跨 epoch。检测到 rename 轮转、copytruncate 或就地改写时，
  包装器先返回旧 epoch 已形成的完整记录，确认后再向上传播 `ErrReset` / `ErrTruncated`；
  drain 窗口与静默超时谁先到就按谁收尾，不能把新文件内容拼到旧记录后面。
- **超时边界持久化**：每个流一个 `<state_dir>/multiline/<sha256(StreamID)>.json`，目录
  `0700`、文件 `0600`，只在要返回的批次包含“由静默超时结束”的记录时写入，先原子替换
  （临时文件 → fsync → rename → 目录 fsync）再交给 Pipeline。文件包含格式版本、stream、
  CRC32C 和稳定边界键列表；当前规则下至多一个条目，每次超时批次覆盖整个文件，不累积历史。
  多个进程共用同一个 `state_dir` 仍不受支持。
- **恢复**：启动时先加载并校验边界，再调用源 `Resume`。重放时某行结束位置与保存的边界
  精确匹配，就在该行后收尾当前记录，即使下一行看起来是续行也不合并。边界文件缺失视为
  “还没有保存过切点”，是正常情况；文件损坏、版本/stream/CRC 不匹配、读取或写入/fsync
  失败都是永久错误，退出码 1，不 ack 该批次。边界文件不是 ack，不推动 `state.log` 水位；
  `StartEpoch` 在旧 epoch 记录确认后清掉旧边界。
- **单行模式**：不创建、不校验 `<state_dir>/multiline/`，也不读取或匹配旧边界文件。
  只有配置了 `multiline` 时，正式启动才准备并校验该目录；`--check` 始终不产生文件系统
  副作用。
- **停机/崩溃时间不计超时**：静默超时只按 agent 实际观察时间计算。重启后没有已保存边界时，
  从 `state.log` 的确认位置重放并重新计时，停机期间写入的续行可能并入重新形成的记录；
  崩溃前已经落盘的超时边界仍然用于恢复已经切出的记录。进程停止、崩溃或停机期间的时间
  不计入。恢复时固定当前文件最后一个未读完整行的终点，半行不计，追加不移动终点。
  读到终点前不因慢读或投递阻塞触发静默超时，仍执行已保存的切点。终点本身不切分。
  读完后恢复正常计时，投递阻塞期间已过期的记录先收尾并返回，
  新数据在下一次调用读取。
- **取消**：SIGTERM、SIGINT 或上下文取消不强制把未闭合记录或缓冲刷成新记录，也不为尚未有归宿的
  记录推进水位；已经在途且整批都有归宿（sink 成功，或永久失败记录已写入 DLQ）的一批仍可完成确认。
  重启后从最后一次持久化的确认位置续读。收到停止信号后，清理和最终诊断共用 5 秒预算，超时直接以 1 退出。
- **指标**：心跳和 `SIGUSR1` 同时输出 `pending_records`（包装器当前未闭合记录数，0/1）
  与 `pending_bytes`（该记录已缓冲的原始字节数）。`lag_bytes` 包含源未读、包装器已读入
  但尚未交给 Pipeline 的字节、以及 Pipeline 在途字节，三者不重复计数；源侧无法取得可信
  lag 时仍输出 `lag_known=false` / `lag_bytes=-1`，不能拿 pending 字节伪装成已知。
  `records_read` 按交给 Pipeline 的记录数计，`bytes_read` 按这些记录的 `Width` 之和计；
  `source_rotations` / `source_gone` 经包装器转发。本版仍不新增 metrics endpoint。
- **限制**：`max_line_bytes` 限制整条多行记录的原始字节（单条物理行也受同一上限约束）；
  超限是永久错误，不截断、不自动拆条。多行只支持“起始行模式+静默超时”；不新增 source /
  sink 类型，也不提供跨平台多行恢复保证（生产目标 Linux，稳定边界键使用
  `(dev, ino, offset)`）。
- **已知边界**：超时边界只保护超时切分；由下一条起始行、轮转、epoch 切换决定的边界不
  需要持久化。边界文件只保留最新一条，崩溃恢复保证覆盖正常崩溃和 `state.log` 末尾撕裂/
  最多回到最后一条 ack；若人工恢复旧备份跨过已被覆盖的旧边界，重放切法和幂等键
  可能变化。外部删除边界文件与“尚未保存边界”不可区分，不在崩溃恢复保证范围内。

### 投递端保证

- **sink 暂时失败不再退出**：`Retryable` / `Backoff` 在进程内退避重试，不设最大
  重试次数，不推进水位；退避从约 200ms 起逐次翻倍、封顶约 30s，`Backoff` 的
  `Hint` 大于 0 时按它等待；等待可被 SIGTERM / context 取消。不新增重试配置项。
  发现不安全的输出路径或 recorder 修复失败时，进程停止，不重试、不写 DLQ、不确认该批。
  其余无法分类的投递错误按 `Retryable` 处理。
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
  不再产生（sink 的 Retryable/Backoff 不退出）；`3` 启动时源路径缺失且没有可恢复的文件。
- **多进程与 DLQ 文件**：同一状态目录由进程锁保护。改变实例名会产生新流和新 DLQ 文件。
- **权限与外部修改边界**：不支持运行中从外部删除、替换或截断 DLQ 文件。
  检查发现异常时停止。检查与确认之间仍可能发生变化，
  运维应在进程停止后清理 DLQ 文件。

### 轮转与崩溃保证的边界

- **轮转交接**：已发现文件的身份写入 `<state_dir>/handoff/<hash>.json` 并 fsync 后，
  才允许 pin/切换；当前文件也会记账。重启时，已登记的文件须仍可在源目录树内定位、通过身份和权限检查且内容可重放。
  满足这些条件时，按登记顺序恢复。
- **明确不保证**：agent 停机期间外部进程删除或压缩已轮转文件；文件出现后在 agent
  打开并写入交接日志之前就被改名/删除；文件被移出源路径所在目录树；文件被就地
  截断/改写导致身份或前缀不匹配；文件被 unlink 后进程重启（旧进程的 fd 无法跨进程
  存活）。从未被发现的文件可能无法检测。已登记的后继文件无法定位时停止恢复。
- **交接日志损坏**、CRC/版本不匹配，或已登记的后继文件无法定位时，进程以
  退出码 1 失败关闭，不忽略日志、不重建列表、不跳过该条目去读更晚的文件。
- **drain 窗口**：rename 轮转后旧 fd 只保留到 `drain_window_ms`（默认 600ms）的静默
  窗口。每次观测到字节增长都重新计时。半行持续增长也会延后切换，没有强制时限。停止增长的残行不会跨文件拼接，窗口外的写入不在保证范围内。
- **inotify 只优化发现延迟**：事件丢失、队列溢出或 inotify 初始化失败都不会影响
  正确性（轮询兜底）；溢出后会做一次目录树重扫。事件队列溢出期间出现又消失、
  已经不在磁盘上的文件无法恢复。
- **drain 窗口与多轮转**：A→B→C 的完整记录按发现顺序送达；崩溃恢复保证的是已写入
  交接日志的文件，不包含“尚未被发现”的边界。
- **投递阻塞会延长源端窗口**：源端的轮转发现与交接登记只在 `NextLines` /
  `NextRecords` 调用时发生（包装器不会在 `NextRecords` 之外后台运行）。sink 重试
  （以及任何投递阻塞）期间不调用包装器，期间发生的多轮轮转可能跳过未登记的中间文件，
  超时、轮转发现和源端 lag 刷新都会延迟到恢复后补做；当前批次和已读出的 in-flight
  字节仍按本版规则保证不丢，但不承诺这段期间的多轮轮转不丢。
- 需求文档仍保留“任何轮转不得造成数据丢失”的要求，不因当前实现没做到而把需求降级；
  当前实现与需求之间的差距以本节和 [CHANGELOG](CHANGELOG.md) 为准。

从 v0.2.1 升级：`state.log` 的 schema 仍为 1，可直接读取，不需要迁移。不含
`multiline` 的旧配置继续按单行模式工作，并且不会创建、校验或读取
`<state_dir>/multiline/`。开启 `multiline` 只影响之后读取的数据；配置变更不是热重载，
重启后按新配置生效，修改多行规则可能改变未确认数据的切法。旧配置升级后若添加
`multiline`，首次启动会创建并校验 `<state_dir>/multiline/`（`0700`、当前用户属主、
非符号链接，否则启动失败、退出码 1）；边界文件在第一次由静默超时结束的批次时才创建。
外部的旧边界文件在单行模式下会被忽略，切换回多行时重新参与恢复匹配。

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
  frame/               兼容保留的行切分工具（Pipeline 已不再按换行切分）
  source/              Source/LineSource/RecordSource 接口 + Cursor + 稳定 PositionKey + 错误语义
    logfile/           日志文件源（物理行接口、轮转交接、身份查找、inotify）
    multiline/         多行包装器（起始规则、静默超时、超时边界持久化）
  sink/                Sink 接口 + Idempotency + Failure 分类
    stdout/            标准输出
    recorder/          诚实记录器（不去重，测试用）
    file/              本地文件（一条一文件，精确幂等）
  state/               唯一有权推进进度的 Tracker + append-only Store
  dlq/                 死信队列目录准备、append + fsync、v1 JSONL
  durable/             目录 fsync 等持久化小工具
  pipeline/            编排：记录批次 → deliver（重试/隔离/DLQ）→ ack
  version/             版本常量
docs/                  需求、架构与部署说明
packaging/             systemd unit、安装脚本、打包和容器测试
tools/chaos/           混沌测试工装（Python）
```

依赖方向是单向的，`record` / `frame` / `durable` / `version` 是不依赖其他
内部包的叶子包。`config` 依赖 `durable` 校验路径和链接数。`sink` 不依赖 `source` / `state`；`source` 不依赖 `sink` / `state`；
`state` 依赖 `source`（`Cursor`）、`record`、`durable` 和 `version`；编排逻辑集中在
`pipeline`，`cmd/logagent` 只负责装配。`source/multiline` 依赖 `source`、`record` 和
`durable`，不认识 sink、重试或 DLQ。
新增源或输出时须复核游标恢复、确认边界和重试语义。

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

Windows 和 macOS 可用于开发。文件身份、目录安全、锁和信号处理含平台专用实现，
非 Linux 平台不支持安全持久化。完整测试和混沌测试需在 Linux 上执行，可使用具备相应文件系统和信号语义的虚拟机或容器。
