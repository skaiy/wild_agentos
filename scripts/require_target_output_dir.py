#!/usr/bin/env python3
"""Reject benchmark output paths that can escape the repository target/ directory."""

from __future__ import annotations

import errno
import os
import stat
import sys
import time
from pathlib import Path

DIR_FLAGS = os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW | os.O_CLOEXEC


def strip_trailing_slashes(raw: str) -> str:
    while len(raw) > 1 and raw.endswith("/"):
        raw = raw[:-1]
    return raw


def checked_parts(raw: str) -> tuple[str, ...]:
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
    return parts


def open_dir_nofollow(parent_fd: int | None, name: str | Path) -> int:
    try:
        if parent_fd is None:
            return os.open(name, DIR_FLAGS)
        return os.open(name, DIR_FLAGS, dir_fd=parent_fd)
    except OSError as error:
        if error.errno in (errno.ELOOP, errno.ENOTDIR):
            raise ValueError("output path must not contain a symlink") from error
        raise


def close_fds(fds: list[int]) -> None:
    for fd in fds:
        os.close(fd)


def walk_existing_dirs(repo_root: Path, parts: tuple[str, ...]) -> list[int]:
    fds = [open_dir_nofollow(None, repo_root)]
    try:
        for part in parts:
            try:
                fds.append(open_dir_nofollow(fds[-1], part))
            except FileNotFoundError:
                break
        return fds
    except Exception:
        close_fds(fds)
        raise


def real_repo_root(repo_root: Path) -> Path:
    return repo_root.resolve()


def constrain_target_output_dir(repo_root: Path, raw: str) -> Path:
    repo_root = real_repo_root(repo_root)
    parts = checked_parts(raw)
    fds = walk_existing_dirs(repo_root, parts)
    close_fds(fds)
    return repo_root.joinpath(*parts)


def remove_at(parent_fd: int, name: str) -> None:
    info = os.stat(name, dir_fd=parent_fd, follow_symlinks=False)
    if stat.S_ISLNK(info.st_mode) or not stat.S_ISDIR(info.st_mode):
        os.unlink(name, dir_fd=parent_fd)
        return
    child_fd = open_dir_nofollow(parent_fd, name)
    try:
        for entry in os.listdir(child_fd):
            remove_at(child_fd, entry)
    finally:
        os.close(child_fd)
    os.rmdir(name, dir_fd=parent_fd)


def delete_output_dir(repo_root: Path, raw: str) -> None:
    repo_root = real_repo_root(repo_root)
    parts = checked_parts(raw)
    fds = [open_dir_nofollow(None, repo_root)]
    try:
        for part in parts[:-1]:
            try:
                fds.append(open_dir_nofollow(fds[-1], part))
            except FileNotFoundError:
                return
        parent_fd = fds[-1]
        name = parts[-1]
        try:
            info = os.stat(name, dir_fd=parent_fd, follow_symlinks=False)
        except FileNotFoundError:
            return
        if stat.S_ISLNK(info.st_mode):
            raise ValueError("output path must not contain a symlink")
        temporary = f".perf-delete-{os.getpid()}-{time.time_ns()}"
        os.rename(name, temporary, src_dir_fd=parent_fd, dst_dir_fd=parent_fd)
        remove_at(parent_fd, temporary)
    finally:
        close_fds(fds)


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
