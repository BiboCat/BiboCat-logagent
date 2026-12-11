#!/usr/bin/env python3
"""混沌测试编排器：起 agent、灌日志、随机 kill -9、重启、最后校验。

这就是 docs/requirements.md 里 AC-1 / AC-2 的自动化版本：

    在随机 kill -9 的干扰下，sink 中按幂等键去重后，
    序号集合必须【恰好】等于 1..N。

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
import time

HERE = pathlib.Path(__file__).resolve().parent


def write_config(workdir: pathlib.Path, log_path: pathlib.Path,
                 state_dir: pathlib.Path, sink_dir: pathlib.Path) -> pathlib.Path:
    cfg = {
        "instance_id": "chaos-test",
        "state_dir": str(state_dir),
        "max_line_bytes": 1048576,
        "sources": [{"path": str(log_path), "tags": {"env": "chaos"}}],
        # 用 recorder 而不是 file sink：recorder 不做去重，
        # 这样重复率是真实测量出来的，而不是被 sink 悄悄抹平。
        "sink": {"type": "recorder", "dir": str(sink_dir)},
        "batch": {"max_records": 500, "max_bytes": 1048576, "max_delay_ms": 100},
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
    ap.add_argument("--kills", type=int, default=8, help="随机 kill -9 次数")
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
    state_dir.mkdir()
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

    # 随机杀进程。注意：kill -9 是刻意选的——它不给 agent 任何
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

    gen.wait()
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

    if args.keep or rc != 0:
        print(f"\n排查用：工作目录保留在 {workdir}")
    else:
        shutil.rmtree(workdir, ignore_errors=True)

    return rc


def _line_count(p: pathlib.Path) -> int:
    try:
        with p.open("rb") as f:
            return sum(1 for _ in f)
    except OSError:
        return 0


if __name__ == "__main__":
    raise SystemExit(main())
