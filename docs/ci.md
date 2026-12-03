# Continuous Integration

[English](ci.md) | [中文](ci_CN.md)

## GitHub Actions

GitHub Actions (`.github/workflows/ci.yml`) runs on `ubuntu-24.04` (`linux/x86_64` only; macOS, Windows, and `linux/aarch64` are not tested in CI) using `actions/setup-python@v7` (Python 3.12):

- **`build` job**:
  - Downloads and extracts the `ray-cpp` wheel for each Ray version in the matrix (`2.56.1`, `2.58.2`, `2.60.1`) and points `RAY_CPP_DIR` at the extracted `ray/cpp`.
  - Runs `cargo build --release --all-targets`, `cargo test`, `cargo test --release`, `cargo test --doc`, and `RUSTDOCFLAGS="-D missing_docs -D rustdoc::broken_intra_doc_links" cargo doc --no-deps --workspace`.
  - On the `2.60.1` matrix entry, also unsets `RAY_CPP_DIR` with a fresh `RAYRUST_CACHE_DIR` and `RAYRUST_DOWNLOAD=1` to verify the opt-in PyPI download branch on a cold cache (`(from download, Ray 2.60.1, sha256 <digest>)`) followed by cache reuse (`(from cache, Ray 2.60.1, sha256 <digest>)`).
- **`cluster` job**:
  - Installs `ray[cpp]==2.56.1` via `actions/setup-python@v7` (Python 3.12) without setting `RAY_CPP_DIR` (exercising `python3` SDK discovery).
  - Sets `RAY_OBJECT_STORE_ALLOW_SLOW_STORAGE=1` so an object store larger than `/dev/shm` falls back to Ray's own temporary directory, and starts a single-node Ray cluster (`ray start --head --num-cpus=2`).
  - Runs `full_test`, `actor_e2e`, `async_demo`, `error_kinds_test`, `mixed_batch_test`, `worker_runtime_test`, `actor_soundness_test`, `actor_async_concurrent_test`, `actor_pool_test`, `xlang_decode_test`, `object_ref_args_test`, and `shutdown_gate_test`, then stops the cluster with `ray stop --force`.

`cargo fmt --check` and `cargo clippy` are omitted because the repository carries pre-existing `rustfmt` diffs and `clippy` warnings on `main`.

## GitLab CI

GitLab CI (`.gitlab-ci.yml`) runs the same two jobs:

- The runner is a shell executor on the `rl_public_images/gitlab-ci-runner-rust` image (Dockerfile in `fuxi-rl/gitlab-ci/dockerfiles`), providing Python 3.10, g++, git, and a Rust stable toolchain; because there is no Docker daemon, jobs declare no `image:` and omit Python setup.
- Every job refreshes the toolchain with `rustup update stable` and extracts the `ray-cpp` wheel with `python3 -m zipfile`.
- Ray versions, build and test commands, and the `2.60.1` download-branch assertions match the GitHub workflow; the cluster job additionally sets `RAY_USAGE_STATS_ENABLED=0` to keep Ray's usage-stats reporting off CI runs.
