#!/usr/bin/env python3
"""混沌测试编排器：起 agent、灌日志、按预设间隔 kill -9、重启、最后校验。

本工装覆盖 docs/requirements.md 中 AC-1、AC-2 的部分要求。
校验 1..N 中每个序号至少出现一次、同一序号的位置键稳定且不同序号的键不冲突。
重复投递不判失败，范围外序号仅提示。

用法：
    python run.py --binary ../../bin/logagent
    python run.py --binary ../../bin/logagent --count 50000 --kills 12

说明：
  * 本脚本面向 Linux（用到 SIGKILL 语义与 POSIX 文件行为）。
    Windows 上请用 WSL 或容器运行。
  * 它不依赖 Go 工具链；--binary 指向已编译好的 agent。
"""

from __future__ import annotations

import argparse
import json
import pathlib
import shutil
import signal
import subprocess
import sys
import tempfile
import threading
import time

HERE = pathlib.Path(__file__).resolve().parent


def write_config(workdir: pathlib.Path, log_path: pathlib.Path,
                 state_dir: pathlib.Path, sink_dir: pathlib.Path) -> pathlib.Path:
    cfg = {
        "instance_id": "chaos-test",
        "state_dir": str(state_dir),
        "max_line_bytes": 1048576,
        "sources": [{"path": str(log_path)}],
        # 用 recorder 而不是 file sink：recorder 不做去重，
        # 这样重复率是真实测量出来的，而不是被 sink 悄悄抹平。
        "sink": {"type": "recorder", "dir": str(sink_dir)},
    }
    path = workdir / "config.json"
    path.write_text(json.dumps(cfg, indent=2), encoding="utf-8")
    return path


def start_agent(binary: pathlib.Path, cfg: pathlib.Path,
                stderr_path: pathlib.Path) -> subprocess.Popen:
    err = stderr_path.open("ab")
    return subprocess.Popen(
        [str(binary), "--config", str(cfg)],
        stdout=subprocess.DEVNULL,
        stderr=err,
        start_new_session=True,
    )


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__,
                                 formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--binary", required=True, help="已编译的 logagent 可执行文件")
    ap.add_argument("--count", type=int, default=20000, help="生成的日志条数 N")
    ap.add_argument("--rate", type=int, default=2000, help="每秒写入行数")
    ap.add_argument("--kills", type=int, default=8, help="按预设间隔执行 kill -9 的次数上限")
    ap.add_argument("--rotate-every", type=float, default=0.0,
                    help="每 N 秒 rename 轮转一次（0 关闭）；配合 --rate/--count 控制持续时长")
    ap.add_argument("--sigusr1-every", type=float, default=0.0,
                    help="每 N 秒发送一次 SIGUSR1（0 关闭），用于信号风暴")
    ap.add_argument("--keep", action="store_true", help="保留临时目录以便排查")
    args = ap.parse_args()

    binary = pathlib.Path(args.binary).resolve()
    if not binary.exists():
        print(f"失败：找不到可执行文件 {binary}", file=sys.stderr)
        print("提示：先执行 make build，或 go build -o bin/logagent ./cmd/logagent",
              file=sys.stderr)
        return 2

    workdir = pathlib.Path(tempfile.mkdtemp(prefix="logagent-chaos-"))
    log_path = workdir / "app.log"
    state_dir = workdir / "state"
    sink_dir = workdir / "sink"
    state_dir.mkdir(mode=0o700)
    sink_dir.mkdir()

    cfg = write_config(workdir, log_path, state_dir, sink_dir)
    log_path.touch()

    print(f"工作目录: {workdir}")
    print(f"目标: {args.count} 条，{args.kills} 次 kill -9")

    gen = subprocess.Popen(
        [sys.executable, str(HERE / "gen.py"),
         "--out", str(log_path), "--count", str(args.count), "--rate", str(args.rate)],
        stdout=subprocess.DEVNULL,
        stderr=subprocess.PIPE,
    )

    agent = start_agent(binary, cfg, workdir / "agent.stderr")
    agent_box = {"agent": agent}
    disturb = None
    if args.rotate_every > 0 or args.sigusr1_every > 0:
        # 等 agent 打印 starting 再开始扰动：SIGUSR1 在 Go 进程完成初始化
        # 之前到达会按默认动作终止进程（-race 构建启动更慢，尤其明显）。
        if wait_for_start(agent, workdir / "agent.stderr"):
            disturb = start_disturbance(
                agent_box, log_path, args.rotate_every, args.sigusr1_every
            )
            print(f"扰动: rotate_every={args.rotate_every}s, "
                  f"sigusr1_every={args.sigusr1_every}s")
        else:
            print("警告：agent 未在 5 秒内就绪，跳过扰动", file=sys.stderr)

    # 按预设间隔杀进程。注意：kill -9 是刻意选的——它不给 agent 任何
    # 清理机会，能真正考验"进度只在 sink 确认后推进"这条不变量。
    for i in range(args.kills):
        time.sleep(0.4 + 0.25 * (i % 8))
        if gen.poll() is not None and i > 2:
            break
        try:
            agent.send_signal(signal.SIGKILL)
        except ProcessLookupError:
            pass
        agent.wait()
        print(f"  第 {i + 1} 次 kill -9（已写入约 "
              f"{_line_count(log_path)} 行）")
        agent = start_agent(binary, cfg, workdir / "agent.stderr")
        agent_box["agent"] = agent

    gen.wait()
    if disturb is not None:
        stop, thread = disturb
        stop.set()
        thread.join(timeout=2)
    if gen.returncode != 0:
        err = gen.stderr.read().decode(errors="replace") if gen.stderr else ""
        print(f"失败：生成器异常退出 {gen.returncode}\n{err}", file=sys.stderr)

    # 等排空：连续 3 秒记录数不再增长即认为追平
    sink_file = sink_dir / "sink.jsonl"
    last = -1
    stable = 0
    deadline = time.monotonic() + 120
    while time.monotonic() < deadline:
        n = _line_count(sink_file) if sink_file.exists() else 0
        if n > 0 and n == last:
            stable += 1
            if stable >= 3:
                break
        else:
            stable = 0
        last = n
        time.sleep(1.0)

    # 优雅退出，验证 AC-12
    try:
        agent.send_signal(signal.SIGTERM)
        agent.wait(timeout=10)
        print(f"  SIGTERM 后退出码: {agent.returncode}")
    except subprocess.TimeoutExpired:
        print("  警告：SIGTERM 后 10 秒未退出，强制 kill", file=sys.stderr)
        agent.kill()
        agent.wait()

    print("\n开始校验 ...")
    rc = subprocess.call(
        [sys.executable, str(HERE / "check.py"),
         "--sink", str(sink_file), "--count", str(args.count)]
    )

    # 信号/轮转场景还要求进程没有 panic、没有 race 报告。
    stderr_text = ""
    stderr_file = workdir / "agent.stderr"
    if stderr_file.exists():
        stderr_text = stderr_file.read_text(errors="replace")
    markers = [m for m in ("panic:", "fatal error:", "WARNING: DATA RACE")
               if m in stderr_text]
    if markers:
        print(f"失败：agent stderr 中出现 {markers}", file=sys.stderr)
        print(stderr_text[-4000:], file=sys.stderr)
        if rc == 0:
            rc = 1

    if args.keep or rc != 0:
        print(f"\n排查用：工作目录保留在 {workdir}")
    else:
        shutil.rmtree(workdir, ignore_errors=True)

    return rc


def wait_for_start(agent: subprocess.Popen, stderr_path: pathlib.Path,
                   timeout: float = 5.0) -> bool:
    """等 agent 完成初始化（stderr 出现 msg=starting）。"""
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if agent.poll() is not None:
            return False
        try:
            if stderr_path.exists() and "msg=starting" in stderr_path.read_text(
                    errors="replace"):
                return True
        except OSError:
            pass
        time.sleep(0.02)
    return False


def start_disturbance(agent_box: dict, log_path: pathlib.Path,
                      rotate_every: float, sigusr1_every: float):
    """后台扰动：rename 轮转 + SIGUSR1 风暴。

    返回 (stop_event, thread)。agent_box["agent"] 会在 kill -9 重启后更新。
    """
    stop = threading.Event()

    def run() -> None:
        rotates = 0
        last_pid = None
        next_rotate = time.monotonic() + rotate_every if rotate_every > 0 else float("inf")
        next_sigusr1 = time.monotonic() + sigusr1_every if sigusr1_every > 0 else float("inf")
        while not stop.is_set():
            now = time.monotonic()
            if now >= next_rotate:
                archive = log_path.with_name(f"{log_path.name}.rot{rotates}")
                rotates += 1
                try:
                    if log_path.exists():
                        log_path.rename(archive)
                        log_path.touch()
                except OSError as exc:
                    print(f"警告：轮转失败：{exc}", file=sys.stderr)
                next_rotate = now + rotate_every
            if now >= next_sigusr1:
                agent = agent_box.get("agent")
                if agent is not None and agent.poll() is None:
                    if agent.pid != last_pid:
                        # kill -9 重启后的新进程需要一点时间装好信号处理器。
                        last_pid = agent.pid
                        next_sigusr1 = now + 0.5
                    else:
                        try:
                            agent.send_signal(signal.SIGUSR1)
                        except ProcessLookupError:
                            pass
                        next_sigusr1 = now + sigusr1_every
                else:
                    next_sigusr1 = now + sigusr1_every

            wake = min(next_rotate, next_sigusr1) - time.monotonic()
            if wake > 0:
                stop.wait(min(wake, 0.05))

    thread = threading.Thread(target=run, name="chaos-disturb", daemon=True)
    thread.start()
    return stop, thread


def _line_count(p: pathlib.Path) -> int:
    try:
        with p.open("rb") as f:
            return sum(1 for _ in f)
    except OSError:
        return 0


if __name__ == "__main__":
    raise SystemExit(main())
