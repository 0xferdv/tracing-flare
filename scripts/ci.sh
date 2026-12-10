#!/usr/bin/env bash
# 本地/CI 统一门禁.
#
# 参数：无；返回值：任一命令失败即非零退出.
# Windows 可在 Git Bash 中运行；Unix 直接运行.
# 性能门禁需要专用 runner：共享开发机只做 advisory，不进入本脚本的硬失败.
set -euo pipefail

cd "$(dirname "$0")/.."

cargo fmt --check
cargo clippy --all-targets --all-features -- -D warnings
cargo test --all-features
cargo test --doc
RUSTDOCFLAGS="-D warnings" cargo doc --no-deps --all-features

# Unix fork 用例被标记为 ignored（必须单线程进程）；Linux CI 显式运行.
if [ "$(uname -s)" = "Linux" ]; then
    cargo test --all-features --lib lock::fork_tests -- --ignored --test-threads=1
fi
