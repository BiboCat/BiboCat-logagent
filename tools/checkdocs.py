#!/usr/bin/env python3
"""检查文档之间的相对链接、锚点与“需求/实现/进度”边界。

为什么要这个工具：本项目曾经出现 6 处悬空引用（`见 §11` 但 §11 不存在、
`P1/P2` 的定表被删掉了引用还在）。这类错误肉眼很难发现，
但它是自动化能 100% 抓住的——所以它不该靠人 review。

另外检查需求/架构文档里不应出现的进度或现状措辞，避免
“当前实现”“已实现”“v1 起”之类的话漂回规范文档。

规则与 GitHub 的锚点生成保持一致：
  小写 → 去掉标点（保留字母、数字、下划线、连字符、CJK）→ 空格转连字符

用法：
    python tools/checkdocs.py            # 检查全仓库
    python tools/checkdocs.py docs/       # 只检查某个目录
退出码：0 全部有效，1 存在悬空引用。
"""

from __future__ import annotations

import pathlib
import re
import sys

# [文本](目标) —— 目标是相对路径，可带 #锚点
LINK = re.compile(r"\[[^\]]*\]\(([^)\s]+)\)")
HEADING = re.compile(r"^(#{1,6})\s+(.+?)\s*$", re.M)

# 文档边界：需求文档只写要求，架构文档只写机制与决策，进度属于
# README / CHANGELOG / idea。这里抓住最容易混进来的措辞；它不替代
# 评审，但能防止“当前实现”“已实现”“v1 起”之类的话再次漂回需求文档。
BOUNDARY_RULES = {
    "requirements.md": re.compile(
        r"当前实现|实现现状|已实现|未实现|本次不做|下一步|已完成|未完成"
        r"|v\d+(?:\.\d+)*\s*起"
    ),
    "architecture.md": re.compile(r"实现现状|已实现|未实现"),
}


def slug(text: str) -> str:
    """按 GitHub 的规则把标题转成锚点。"""
    s = text.strip().lower()
    s = re.sub(r"[^\w\s\u4e00-\u9fff-]", "", s, flags=re.UNICODE)
    s = re.sub(r"\s+", "-", s)
    return s


def anchors_of(path: pathlib.Path) -> set[str]:
    text = path.read_text(encoding="utf-8", errors="replace")
    return {slug(m.group(2)) for m in HEADING.finditer(text)}


def main(argv: list[str]) -> int:
    root = pathlib.Path(argv[1]) if len(argv) > 1 else pathlib.Path(".")
    root = root.resolve()

    md_files = sorted(
        p for p in root.rglob("*.md")
        # idea/ 是本地未公开的构想与草稿（已进 .gitignore），
        # 不应作为发布文档的门禁输入。
        if ".git" not in p.parts and ".toolchain" not in p.parts
        and "node_modules" not in p.parts and "idea" not in p.parts
    )
    if not md_files:
        print(f"未找到 Markdown 文件：{root}")
        return 0

    anchor_cache: dict[pathlib.Path, set[str]] = {}
    problems: list[str] = []
    checked = 0
    boundary_checked = 0

    for src in md_files:
        text = src.read_text(encoding="utf-8", errors="replace")
        rule = BOUNDARY_RULES.get(src.name)
        if rule is not None:
            boundary_checked += 1
            for lineno, line in enumerate(text.splitlines(), 1):
                if rule.search(line):
                    problems.append(
                        f"{src}:{lineno}: 文档边界可疑（需求/实现/进度混写）→ {line.strip()}"
                    )
        for match in LINK.finditer(text):
            target = match.group(1)

            # 跳过外部链接与页内纯锚点（页内锚点单独校验）
            if target.startswith(("http://", "https://", "mailto:")):
                continue

            path_part, _, anchor = target.partition("#")
            if path_part:
                dest = (src.parent / path_part).resolve()
                checked += 1
                if not dest.exists():
                    problems.append(f"{src}: 链接目标不存在 → {target}")
                    continue
            else:
                dest = src

            if not anchor:
                continue

            if dest.suffix.lower() != ".md":
                continue

            if dest not in anchor_cache:
                anchor_cache[dest] = anchors_of(dest)
            checked += 1
            if anchor not in anchor_cache[dest]:
                problems.append(
                    f"{src}: 锚点不存在 → {target}\n"
                    f"    {dest.name} 现有锚点：{', '.join(sorted(anchor_cache[dest]))}"
                )

    print(f"检查 {len(md_files)} 个 Markdown 文件，{checked} 处引用，"
          f"{boundary_checked} 个文档边界检查")

    if problems:
        print(f"\n发现 {len(problems)} 处悬空引用：\n")
        for p in problems:
            print("  " + p)
        return 1

    print("全部有效")
    return 0


if __name__ == "__main__":
    raise SystemExit(main(sys.argv))
