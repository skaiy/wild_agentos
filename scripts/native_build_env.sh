#!/usr/bin/env bash
# Source this file to pick a C++ compiler and Rust linker that can actually
# build native dependencies. Some machines point `cc`/`c++` at clang without a
# matching libstdc++. The script never prints secrets.
#
# Usage:
#   # shellcheck source=scripts/native_build_env.sh
#   source scripts/native_build_env.sh
#   wao_prepare_native_build_env

wao_cxx_ok() {
  local compiler="$1"
  local src out
  src="$(mktemp --suffix=.cc 2>/dev/null || mktemp)"
  out="$(mktemp --suffix=.out 2>/dev/null || mktemp)"
  printf '#include <memory>\n#include <string>\nint main(){return std::string("ok").empty();}\n' >"$src"
  if "$compiler" -std=c++17 "$src" -o "$out" >/dev/null 2>&1; then
    rm -f "$src" "$out"
    return 0
  fi
  rm -f "$src" "$out"
  return 1
}

wao_native_link_lib() {
  if [[ "$(uname -s)" == "Darwin" ]]; then
    printf 'c++'
  else
    printf 'stdc++'
  fi
}

wao_linker_ok() {
  local linker="$1"
  local dir src out lib
  dir="$(mktemp -d)"
  src="$dir/probe.rs"
  out="$dir/probe"
  lib="$(wao_native_link_lib)"
  printf '#[link(name = "%s")] extern "C" {}\nfn main() {}\n' "$lib" >"$src"
  if rustc --crate-name wao_link_probe -C "linker=${linker}" "$src" -o "$out" >/dev/null 2>&1; then
    rm -rf "$dir"
    return 0
  fi
  rm -rf "$dir"
  return 1
}

wao_default_linker() {
  if [[ -n "${CARGO_TARGET_X86_64_UNKNOWN_LINUX_GNU_LINKER:-}" ]]; then
    printf '%s' "$CARGO_TARGET_X86_64_UNKNOWN_LINUX_GNU_LINKER"
  elif [[ -n "${CARGO_TARGET_AARCH64_UNKNOWN_LINUX_GNU_LINKER:-}" ]]; then
    printf '%s' "$CARGO_TARGET_AARCH64_UNKNOWN_LINUX_GNU_LINKER"
  else
    printf 'cc'
  fi
}

wao_prepare_native_build_env() {
  local default_linker
  default_linker="$(wao_default_linker)"
  if wao_cxx_ok "${CXX:-c++}" && wao_linker_ok "$default_linker"; then
    return 0
  fi
  if [[ "$(uname -s)" == "Darwin" ]]; then
    echo "native-build: cannot compile and link C++ (needed by RocksDB/tree-sitter)." >&2
    echo "Install Xcode Command Line Tools with: xcode-select --install" >&2
    return 1
  fi
  if wao_cxx_ok g++ && wao_linker_ok gcc; then
    echo "native-build: default C++ compiler/linker cannot build native dependencies; using gcc/g++" >&2
    export CC=gcc CXX=g++
    export CARGO_TARGET_X86_64_UNKNOWN_LINUX_GNU_LINKER=gcc
    export CARGO_TARGET_AARCH64_UNKNOWN_LINUX_GNU_LINKER=gcc
    return 0
  fi
  echo "native-build: cannot compile and link C++ (needed by RocksDB/tree-sitter)." >&2
  echo "Install the C++ packages for your OS (see docs/00-quickstart.md), then re-run." >&2
  echo "Setting CXX=g++ is not enough if the default linker cannot find libstdc++." >&2
  return 1
}
