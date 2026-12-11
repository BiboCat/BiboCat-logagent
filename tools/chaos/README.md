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

# 3. 只想检查某次结果
python3 tools/chaos/check.py --sink /path/to/sink.jsonl --count 20000
```

## 后续要加的故障注入

当前 `run.py` 只做了 `kill -9`。需求文档 AC-3 到 AC-14 还要求：

- [ ] 把 `state.log` 截断到随机偏移（AC-3）
- [ ] 读一半时 `logrotate -f`（AC-4）
- [ ] copytruncate 截断（AC-5）
- [ ] 同路径 `rm` + 新建，模拟 inode 复用（AC-6）
- [ ] `echo b > /proc/sysrq-trigger` 模拟掉电（AC-7）
- [ ] sink 注入永久失败，验证 DLQ 不堵流（AC-8）
- [ ] sink 注入 503，验证自动追平（AC-9）
- [ ] 系统时间前后跳变（AC-10）
- [ ] 随机破坏状态文件字节（AC-11）
- [ ] 单流 50 MB/s 压测（AC-13）
- [ ] 多流公平性（AC-14）

每加一条，就有一条需求从「文档里的形容词」变成「能跑的测试」。
