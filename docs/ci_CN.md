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
  - 依次运行 `full_test`、`actor_e2e`、`async_demo`、`error_kinds_test`、`mixed_batch_test`、`worker_runtime_test`、`runtime_context_cluster_test`、`patched_features_cluster_test`（在官方 PyPI SDK 上验证补丁能力返回 `RayError::Unsupported` 与 `is_detached == None`）、`actor_soundness_test`、`actor_async_concurrent_test`、`actor_pool_test`、`xlang_decode_test`、`object_ref_args_test` 与 `shutdown_gate_test` 示例，最后执行 `ray stop --force` 停止集群。

CI 未包含 `cargo fmt --check` 与 `cargo clippy`：仓库在 `main` 分支上已存在既有的 `rustfmt` 格式差异与 `clippy` 警告，`cargo fmt --check` 在 `main` 上无法通过。

## GitLab CI

GitLab CI（`.gitlab-ci.yml`）在 shell executor runner 上运行，宿主镜像为 `rl_public_images/gitlab-ci-runner-rust`（Dockerfile 在 `fuxi-rl/gitlab-ci/dockerfiles`），提供 Python 3.10、g++、git 与 Rust stable；容器内没有 docker daemon，因此作业不声明 `image:`，也不含安装 Python 的步骤。每条作业先执行 `rustup update stable`，并设置 `RAY_USAGE_STATS_ENABLED=0` 关闭 Ray 遥测上报。

GitLab CI 同时覆盖官方 PyPI SDK 与自建 `ray-cpp` 补丁 SDK 双轨道（补丁包取自 `guankai1/ray-cpp` 的 GitLab Generic Package Registry，当前 `RAY_CPP_PATCH_REV=4`）：

- **`build` 作业**：官方 SDK 矩阵（`2.56.1`、`2.58.2`、`2.60.1`），使用 `python3 -m zipfile` 解包 `ray-cpp` wheel，执行与 GitHub Actions 一致的构建、测试、文档校验及 `2.60.1` 上 `RAYRUST_DOWNLOAD=1` 首次下载与缓存复用断言。
- **`build_patched` 作业**：补丁 SDK 矩阵（`2.56.1`、`2.61.0`）；下载 `ray-cpp-<ver>-patched-linux-x86_64.tar.gz` 并校验 `.sha256`，将 `RAY_CPP_DIR` 指向解压后的 `ray/cpp`，执行全量构建、测试、文档校验与 `version_mismatch_probe local` 同轨道握手断言；同时在 `2.56.1` 上用 `LD_LIBRARY_PATH` 加载官方 PyPI `libray_api.so`，验证跨轨道运行期错配拒绝。
- **`cluster` 作业**：安装官方 `ray[cpp]==2.56.1` 且不设置 `RAY_CPP_DIR`，运行全部 `.cluster_examples`（包含 `patched_features_cluster_test` 对官方轨道 `RayError::Unsupported` 的校验）。
- **`cluster_patched` 作业**：安装 `ray[cpp]==2.56.1` 后用 `2.56.1-patch.4` 整套替换 `site-packages/ray/cpp/`（不设置 `RAY_CPP_DIR`，同时验证 `python3` 自动探测补丁 SDK），运行 `version_mismatch_probe connect` 集群握手校验与全部 `.cluster_examples`（包含 `patched_features_cluster_test` 对补丁版 `RuntimeContext`、detached placement group 与 `NodeAffinitySchedulingStrategy` 的端到端验证）。
