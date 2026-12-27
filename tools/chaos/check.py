#!/usr/bin/env python3
"""校验序号覆盖、位置键稳定性和键冲突。重复投递不判失败，范围外序号仅提示。

输入可以是：
  * recorder sink 的输出（一个 JSON Lines 文件，包含重复）
  * file sink 的输出目录（一条记录一个 JSON 文件，天然去重）

执行的断言：

  A1 不丢     预期范围内每个序号至少出现一次（默认从 1 开始）
  A2 键稳定   同一个序号在所有出现中，位置键必须完全相同
              （若不稳定，sink 端就无法去重 —— 破坏承诺 P2）
  A3 键不碰撞 同一个位置键不能对应两个不同序号
              （若碰撞，去重会错杀真实数据 —— 这是最危险的情况）

用法：
    python check.py --sink /tmp/sink.jsonl --count 20000
    python check.py --sink /tmp/sinkdir  --count 20000
"""

from __future__ import annotations

import argparse
import json
import pathlib
import re
import sys
from collections import defaultdict

SEQ_RE = re.compile(r"seq=(\d+)")


def iter_records(path: pathlib.Path):
    """按记录产出，兼容两种 sink 的输出形态。"""
    if path.is_file():
        with path.open(encoding="utf-8") as f:
            for lineno, line in enumerate(f, 1):
                line = line.strip()
                if not line:
                    continue
                try:
                    yield json.loads(line)
                except json.JSONDecodeError as exc:
                    print(f"警告：第 {lineno} 行不是合法 JSON（{exc}），已跳过",
                          file=sys.stderr)
        return

    # 目录形态：一条记录一个文件
    for p in sorted(path.rglob("*.json")):
        try:
            with p.open(encoding="utf-8") as f:
                yield json.load(f)
        except (json.JSONDecodeError, OSError) as exc:
            print(f"警告：无法读取 {p}（{exc}），已跳过", file=sys.stderr)


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--sink", required=True, help="sink 输出文件或目录")
    ap.add_argument("--count", type=int, required=True, help="期望的记录总数 N")
    ap.add_argument("--start", type=int, default=1, help="起始序号")
    args = ap.parse_args()

    path = pathlib.Path(args.sink)
    if not path.exists():
        print(f"失败：sink 路径不存在：{path}", file=sys.stderr)
        return 2

    expected = set(range(args.start, args.start + args.count))

    # seq -> 出现过的位置键集合
    keys_by_seq: dict[int, set[tuple]] = defaultdict(set)
    # 位置键 -> 出现过的 seq 集合
    seqs_by_key: dict[tuple, set[int]] = defaultdict(set)
    total = 0
    unparsable = 0

    for rec in iter_records(path):
        total += 1
        m = SEQ_RE.search(rec.get("data", ""))
        if not m:
            unparsable += 1
            continue
        seq = int(m.group(1))
        key = (rec.get("stream"), rec.get("epoch"), rec.get("offset"), rec.get("length"))
        keys_by_seq[seq].add(key)
        seqs_by_key[key].add(seq)

    seen = set(keys_by_seq)
    missing = expected - seen
    unexpected = seen - expected

    unstable = {s: k for s, k in keys_by_seq.items() if len(k) > 1}
    collisions = {k: s for k, s in seqs_by_key.items() if len(s) > 1}

    duplicates = total - len(seen)

    print("=" * 68)
    print(f"总收到记录      : {total}")
    print(f"唯一序号        : {len(seen)} / {len(expected)}")
    print(f"重复记录        : {duplicates} "
          f"({duplicates / total * 100:.2f}%)" if total else "重复记录        : 0")
    print(f"无法解析序号    : {unparsable}")
    print("=" * 68)

    ok = True

    if missing:
        ok = False
        sample = sorted(missing)[:10]
        print(f"[A1 失败] 丢失 {len(missing)} 条，示例：{sample}")
    else:
        print("[A1 通过] 不丢：所有序号都至少到达一次")

    if unstable:
        ok = False
        seq, keys = next(iter(unstable.items()))
        print(f"[A2 失败] {len(unstable)} 个序号的幂等键不稳定，"
              f"例如 seq={seq} 对应 {keys}")
    else:
        print("[A2 通过] 键稳定：同一序号的任何一次重发，位置键相同")

    if collisions:
        ok = False
        key, seqs = next(iter(collisions.items()))
        print(f"[A3 失败] {len(collisions)} 个位置键被多个序号占用，"
              f"例如 {key} 对应 {sorted(seqs)}")
    else:
        print("[A3 通过] 键不碰撞：同一位置键只对应一个序号")

    if unexpected:
        print(f"提示：出现 {len(unexpected)} 个超出期望范围的序号，"
              f"示例 {sorted(unexpected)[:10]}")

    print("=" * 68)
    print("结论：通过" if ok else "结论：失败")
    return 0 if ok else 1


if __name__ == "__main__":
    raise SystemExit(main())
