# 持续集成

[English](ci.md) | [中文](ci_CN.md)

## GitHub Actions

GitHub Actions（`.github/workflows/ci.yml`）在 `ubuntu-24.04` 上通过 `actions/setup-python@v7`（Python 3.12）运行，仅验证 `linux/x86_64` 平台（CI 未测试 macOS、Windows 与 `linux/aarch64`）：

- **`build` 任务**：
  - 按版本矩阵（`2.56.1`、`2.58.2`、`2.60.1`）逐一下载并解压 `ray-cpp` wheel，将 `RAY_CPP_DIR` 指向解压出的 `ray/cpp` 目录。
  - 依次执行 `cargo build --release --all-targets`、`cargo test`、`cargo test --release`、`cargo test --doc` 与 `RUSTDOCFLAGS="-D missing_docs -D rustdoc::broken_intra_doc_links" cargo doc --no-deps --workspace`。
  - 在 `2.60.1` 矩阵项上清除 `RAY_CPP_DIR`、设置 `RAYRUST_DOWNLOAD=1` 与全新 `RAYRUST_CACHE_DIR`，验证显式开启的 PyPI 下载分支（首次空缓存下载警告带有 `(from download, Ray 2.60.1, sha256 <digest>)`，再次构建复用缓存断言 `(from cache, Ray 2.60.1, sha256 <digest>)`）。
- **`cluster` 任务**：
  - 通过 `actions/setup-python@v7`（Python 3.12）安装 `ray[cpp]==2.56.1` 且不设置 `RAY_CPP_DIR`（验证通过 `python3` 查找已安装 SDK 的路径）。
  - 设置 `RAY_OBJECT_STORE_ALLOW_SLOW_STORAGE=1` 使对象存储大小超过 `/dev/shm` 时回退到 Ray 自己的临时目录，启动单节点集群（`ray start --head --num-cpus=2`）。
  - 依次运行 `full_test`、`actor_e2e`、`async_demo`、`error_kinds_test`、`mixed_batch_test`、`worker_runtime_test`、`actor_soundness_test`、`actor_async_concurrent_test`、`actor_pool_test`、`xlang_decode_test`、`object_ref_args_test` 与 `shutdown_gate_test` 示例，最后执行 `ray stop --force` 停止集群。

CI 未包含 `cargo fmt --check` 与 `cargo clippy`：仓库在 `main` 分支上已存在既有的 `rustfmt` 格式差异与 `clippy` 警告，`cargo fmt --check` 在 `main` 上无法通过。

## GitLab CI

GitLab CI（`.gitlab-ci.yml`）运行同样的两条作业：

- runner 使用 shell executor，跑在镜像 `rl_public_images/gitlab-ci-runner-rust` 里（Dockerfile 在 `fuxi-rl/gitlab-ci/dockerfiles`），提供 Python 3.10、g++、git 与 Rust stable；容器没有 docker daemon，作业不声明 `image:`，也没有安装 Python 的步骤。
- 每条作业用 `rustup update stable` 跟上当前 stable，用 `python3 -m zipfile` 解开 `ray-cpp` 轮子。
- Ray 版本矩阵、构建与测试命令、以及 `2.60.1` 上对下载分支的断言均与 GitHub workflow 一致；集群作业另外设置 `RAY_USAGE_STATS_ENABLED=0`，关掉 Ray 的远程使用统计上报。
