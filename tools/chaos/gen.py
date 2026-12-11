#!/usr/bin/env python3
"""生成带序号的测试日志。

每一行形如：

    seq=00000042 payload=xxxxxxxx

序号是唯一的、单调的，因此"最终 sink 里的序号集合是否恰好等于 1..N"
就成了"不丢不重"的机器可判定形式。

用法：
    python gen.py --out /tmp/app.log --count 20000 --rate 2000
"""

from __future__ import annotations

import argparse
import time


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--out", required=True, help="输出文件路径")
    ap.add_argument("--count", type=int, default=1000, help="生成多少行")
    ap.add_argument("--start", type=int, default=1, help="起始序号")
    ap.add_argument(
        "--rate",
        type=int,
        default=0,
        help="每秒行数上限；0 表示不限速（用于快速灌满）",
    )
    ap.add_argument("--append", action="store_true", help="追加而不是覆盖")
    ap.add_argument(
        "--flush-every",
        type=int,
        default=1,
        help="每写多少行 flush 一次。设大一点可以模拟'批量落盘'",
    )
    args = ap.parse_args()

    mode = "a" if args.append else "w"
    interval = 1.0 / args.rate if args.rate > 0 else 0.0

    with open(args.out, mode, encoding="utf-8", newline="\n") as f:
        started = time.monotonic()
        for n in range(args.count):
            seq = args.start + n
            f.write(f"seq={seq:08d} payload={'x' * 32}\n")

            if args.flush_every > 0 and (n + 1) % args.flush_every == 0:
                f.flush()

            if interval > 0.0:
                # 按绝对时间调度，避免累积漂移
                target = started + (n + 1) * interval
                now = time.monotonic()
                if target > now:
                    time.sleep(target - now)
        f.flush()

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
