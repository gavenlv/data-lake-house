#!/usr/bin/env python3
"""把 Docker Hub 镜像的不可变 digest 写回 Helm values.yaml。

用法：python scripts/pin-images.py charts/clickhouse/values.yaml

- 仅处理 repository/tag 指向 Docker Hub 官方镜像（clickhouse/*）的条目
- 需要外网访问 auth.docker.io / registry-1.docker.io（或配置 HTTPS_PROXY）
- 已写入 digest 的行不会重复请求
"""
from __future__ import annotations

import hashlib
import json
from pathlib import Path
import re
import sys
import urllib.parse
import urllib.request

ACCEPT = ", ".join(
    [
        "application/vnd.oci.image.index.v1+json",
        "application/vnd.docker.distribution.manifest.list.v2+json",
        "application/vnd.docker.distribution.manifest.v2+json",
    ]
)


def resolve_digest(repository: str, tag: str) -> str:
    token_url = "https://auth.docker.io/token?" + urllib.parse.urlencode(
        {"service": "registry.docker.io", "scope": f"repository:{repository}:pull"}
    )
    with urllib.request.urlopen(token_url, timeout=30) as resp:
        token = json.load(resp)["token"]

    manifest_url = f"https://registry-1.docker.io/v2/{repository}/manifests/{tag}"
    request = urllib.request.Request(
        manifest_url,
        headers={"Authorization": f"Bearer {token}", "Accept": ACCEPT},
    )
    with urllib.request.urlopen(request, timeout=60) as resp:
        digest = resp.headers.get("Docker-Content-Digest")
        body = resp.read()
    if not digest:
        digest = "sha256:" + hashlib.sha256(body).hexdigest()
    return digest


def pin_values(path: Path) -> int:
    lines = path.read_text(encoding="utf-8").splitlines(keepends=True)
    repository = ""
    tag = ""
    updated = 0

    for index, line in enumerate(lines):
        match = re.match(r'^(\s*)repository:\s*(\S+)\s*$', line)
        if match:
            repository = match.group(2).strip('"\'')
            continue
        match = re.match(r'^(\s*)tag:\s*"?([^"\s]+)"?\s*$', line)
        if match:
            tag = match.group(2)
            continue
        match = re.match(r'^(\s*)digest:\s*"([^"]*)"\s*$', line)
        if not match:
            continue
        indent, current = match.group(1), match.group(2)
        if not repository or not tag:
            continue
        if "/" in repository and not repository.startswith("clickhouse/"):
            print(f"skip non Docker Hub image: {repository}", file=sys.stderr)
            continue
        digest = current or resolve_digest(repository, tag)
        if not current:
            lines[index] = f'{indent}digest: "{digest}"\n'
            updated += 1
            print(f"pinned {repository}:{tag} -> {digest}")

    if updated:
        path.write_text("".join(lines), encoding="utf-8")
    print(f"{updated} digest(s) updated in {path}")
    return 0


def main() -> int:
    if len(sys.argv) != 2:
        print(__doc__, file=sys.stderr)
        return 2
    path = Path(sys.argv[1])
    if not path.is_file():
        print(f"file not found: {path}", file=sys.stderr)
        return 2
    return pin_values(path)


if __name__ == "__main__":
    raise SystemExit(main())
