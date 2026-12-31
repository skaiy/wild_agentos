#!/usr/bin/env python3
"""Reject benchmark output paths that can escape the repository target/ directory."""

from __future__ import annotations

import sys
from pathlib import Path


def resolve_loose(path: Path) -> Path:
    missing: list[str] = []
    current = path
    while not current.exists():
        missing.append(current.name)
        parent = current.parent
        if parent == current:
            break
        current = parent
    resolved = current.resolve()
    for name in reversed(missing):
        resolved = resolved / name
    return resolved


def constrain_target_output_dir(repo_root: Path, raw: str) -> Path:
    if not raw:
        raise ValueError("output path is empty")
    if Path(raw).is_absolute() or raw.startswith("/"):
        raise ValueError("output path must be relative and below target/")
    if ".." in raw:
        raise ValueError("output path must not contain ..")
    target = resolve_loose(repo_root / "target")
    resolved = resolve_loose(repo_root / raw)
    if resolved == target or target not in resolved.parents:
        raise ValueError("output path must resolve below the repository target/ directory")
    return resolved


def main() -> int:
    if len(sys.argv) != 3:
        print("usage: require_target_output_dir.py <repo-root> <path>", file=sys.stderr)
        return 64
    repo_root = Path(sys.argv[1])
    raw = sys.argv[2]
    try:
        constrain_target_output_dir(repo_root, raw)
    except ValueError as error:
        print(f"{error}: {raw}", file=sys.stderr)
        return 64
    return 0


if __name__ == "__main__":
    sys.exit(main())
