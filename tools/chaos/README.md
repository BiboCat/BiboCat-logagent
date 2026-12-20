# 混沌测试工装

这套脚本的作用是：把「不丢不重」这个需求变成**机器可判定**的断言。

## 三个脚本

| 脚本         | 作用                                        |
| ---------- | ----------------------------------------- |
| `gen.py`   | 生成带唯一序号的日志行                               |
| `check.py` | 校验 sink 输出：不丢、键稳定、键不碰撞                    |
| `run.py`   | 编排：起 agent → 灌日志 → 随机 `kill -9` → 重启 → 校验 |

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

`run.py` 支持随机 `kill -9`、按间隔 rename 轮转（`--rotate-every`）和
SIGUSR1 风暴（`--sigusr1-every`）；结束时会发送 SIGTERM。它只做源端与
真实二进制的混沌，不注入 sink 故障。

v0.2.1 的投递端行为由 `internal/pipeline` 的 Go 集成测试和子进程崩溃测试
覆盖，不由本 Python 工装覆盖：

- AC-8：永久失败记录写 DLQ、不堵流——`TestD05`～`TestD14` 与 H11/H12；
- AC-9：sink 持续 503 60 秒后自动追平——`TestD01`、`TestD03`（注入等待函数）。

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
