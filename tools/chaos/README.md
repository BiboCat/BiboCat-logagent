# 混沌测试工装

脚本检查预期序号是否全部到达、同一序号的位置键是否稳定，以及不同序号是否共用一个位置键。
允许重复投递，范围外序号仅作提示。默认生成 20 000 条日志，最多强杀 8 次，按预设间隔执行。
这些检查覆盖 [AC-1、AC-2](../../docs/requirements.md) 的部分要求，不能单独证明 Exact sink 已消除重复。

## 三个脚本

| 脚本         | 作用                                        |
| ---------- | ----------------------------------------- |
| `gen.py`   | 生成带唯一序号的日志行                               |
| `check.py` | 校验 sink 输出：不丢、键稳定、键不碰撞                    |
| `run.py`   | 编排：起 agent → 灌日志 → 按预设间隔 `kill -9` → 重启 → 校验 |

## 快速开始

```bash
# 1. 编译 agent
make build

# 2. 跑一次完整混沌测试
python3 tools/chaos/run.py --binary ./bin/logagent

# 组合场景：轮转 + kill -9 + SIGUSR1 + SIGTERM（也可 make chaos-full）
python3 tools/chaos/run.py --binary ./bin/logagent \
  --count 20000 --kills 8 --rotate-every 0.2 --sigusr1-every 0.01

# 3. 只想检查某次结果
python3 tools/chaos/check.py --sink /path/to/sink.jsonl --count 20000
```

## 本工装尚未覆盖的故障注入

`run.py` 支持按预设间隔 `kill -9`、按间隔 rename 轮转（`--rotate-every`）和
SIGUSR1 风暴（`--sigusr1-every`）；结束时会发送 SIGTERM。它只做源端与
真实二进制的混沌，不注入 sink 故障。

v0.2.1 的投递端行为由 `internal/pipeline` 的 Go 集成测试和子进程崩溃测试
覆盖，不由本 Python 工装覆盖：

- AC-8：永久失败记录写 DLQ、不堵流——`TestD05`～`TestD09`、`TestD13`、`TestD14` 和 `TestH11CrashAfterDLQFsyncBeforeAck`；
- AC-9：`TestD01` 注入等待函数，模拟累计退避至少 60 秒后恢复并确认原批次；`TestD03` 验证持续失败时重试至取消。两者均未测量持续写入时的追赶过程。

其余需求文档 AC-3 到 AC-14 中，本工装尚未覆盖：

- [ ] 把 `state.log` 截断到随机偏移（AC-3）
- [ ] 读一半时 `logrotate -f`（AC-4）
- [ ] copytruncate 截断（AC-5）
- [ ] 同路径 `rm` + 新建，模拟 inode 复用（AC-6）
- [ ] `echo b > /proc/sysrq-trigger` 模拟掉电（AC-7）
- [ ] 系统时间前后跳变（AC-10）
- [ ] 随机破坏状态文件字节（AC-11）
- [ ] 单流 50 MB/s 压测（AC-13）
- [ ] 多流公平性（AC-14）

每加一条，就有一条需求从「文档里的形容词」变成「能跑的测试」。
