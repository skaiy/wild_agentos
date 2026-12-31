#!/usr/bin/env python3
"""Reject benchmark output paths that can escape the repository target/ directory."""

from __future__ import annotations

import os
import shutil
import stat
import sys
import tempfile
from pathlib import Path


def strip_trailing_slashes(raw: str) -> str:
    while len(raw) > 1 and raw.endswith("/"):
        raw = raw[:-1]
    return raw


def reject_symlink_components(repo_root: Path, raw: str) -> None:
    current = repo_root
    for part in Path(raw).parts:
        current = current / part
        try:
            mode = current.lstat().st_mode
        except FileNotFoundError:
            break
        if stat.S_ISLNK(mode):
            raise ValueError("output path must not contain a symlink")


def constrain_target_output_dir(repo_root: Path, raw: str) -> Path:
    raw = strip_trailing_slashes(raw)
    if not raw:
        raise ValueError("output path is empty")
    if Path(raw).is_absolute() or raw.startswith("/"):
        raise ValueError("output path must be relative and below target/")
    if ".." in raw:
        raise ValueError("output path must not contain ..")
    parts = Path(raw).parts
    if len(parts) < 2 or parts[0] != "target":
        raise ValueError("output path must resolve below the repository target/ directory")
    reject_symlink_components(repo_root, raw)
    return repo_root.joinpath(*parts)


def delete_output_dir(repo_root: Path, raw: str) -> None:
    output_dir = constrain_target_output_dir(repo_root, raw)
    try:
        mode = output_dir.lstat().st_mode
    except FileNotFoundError:
        return
    if stat.S_ISLNK(mode):
        raise ValueError("output path must not contain a symlink")
    # Re-check immediately before the rename so a replaced path cannot be deleted.
    constrain_target_output_dir(repo_root, raw)
    fd, tmp_name = tempfile.mkstemp(prefix=".perf-delete-", dir=repo_root / "target")
    os.close(fd)
    tmp_path = Path(tmp_name)
    tmp_path.unlink()
    output_dir.rename(tmp_path)
    if tmp_path.is_symlink() or tmp_path.is_file():
        tmp_path.unlink()
    else:
        shutil.rmtree(tmp_path)


def main() -> int:
    delete = False
    args = sys.argv[1:]
    if args[:1] == ["--delete"]:
        delete = True
        args = args[1:]
    if len(args) != 2:
        print(
            "usage: require_target_output_dir.py [--delete] <repo-root> <path>",
            file=sys.stderr,
        )
        return 64
    repo_root = Path(args[0])
    raw = args[1]
    try:
        if delete:
            delete_output_dir(repo_root, raw)
        else:
            constrain_target_output_dir(repo_root, raw)
    except ValueError as error:
        print(f"{error}: {raw}", file=sys.stderr)
        return 64
    return 0


if __name__ == "__main__":
    sys.exit(main())
