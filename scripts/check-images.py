#!/usr/bin/env python3
"""镜像供应链检查门禁。

默认检查：
  - 禁止 :latest（或未指定 tag）
  - 镜像 digest 为空时给出告警
设置环境变量 REQUIRE_DIGEST=1 时，digest 为空将直接失败（生产发布流水线建议开启）。
"""
from __future__ import annotations

from pathlib import Path
import os
import re
import sys

TAG_RE = re.compile(r'^\s*tag:\s*"?([^"\s]*)"?\s*$')
DIGEST_RE = re.compile(r'^\s*digest:\s*"([^"]*)"\s*$')
REPO_RE = re.compile(r'^\s*repository:\s*(\S+)\s*$')


def main(argv: list[str]) -> int:
    if len(argv) != 2:
        print(__doc__, file=sys.stderr)
        return 2
    values = Path(argv[1])
    if not values.is_file():
        print(f"values file not found: {values}", file=sys.stderr)
        return 2

    require_digest = os.environ.get("REQUIRE_DIGEST", "0") == "1"
    repository = ""
    tag = ""
    errors: list[str] = []
    warnings: list[str] = []

    for line in values.read_text(encoding="utf-8").splitlines():
        if repo := REPO_RE.match(line):
            repository = repo.group(1).strip('"\'')
            continue
        if tag_match := TAG_RE.match(line):
            tag = tag_match.group(1)
            if not tag or tag == "latest":
                errors.append(f"{repository or 'unknown image'}: tag must be an explicit version, got '{tag}'")
            continue
        if digest_match := DIGEST_RE.match(line):
            if not digest_match.group(1):
                message = f"{repository}:{tag} has no digest pinned (run: make pin-images)"
                if require_digest:
                    errors.append(message)
                else:
                    warnings.append(message)

    for warning in warnings:
        print(f"WARN  {warning}")
    for error in errors:
        print(f"ERROR {error}")
    if errors:
        return 1
    print("image checks passed")
    return 0


if __name__ == "__main__":
    raise SystemExit(main(sys.argv))
