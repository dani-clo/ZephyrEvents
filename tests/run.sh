#!/usr/bin/env bash
set -euo pipefail
repo_dir="$(cd "$(dirname "$0")/.." && pwd)"
test_dir="$(mktemp -d)"
trap 'rm -rf "$test_dir"' EXIT
"${CXX:-g++}" -std=c++17 -g -O0 -fsanitize=address,undefined \
  -I"$repo_dir/tests/stubs" \
  "$repo_dir/tests/runtime.cpp" -o "$test_dir/runtime"
"$test_dir/runtime"
