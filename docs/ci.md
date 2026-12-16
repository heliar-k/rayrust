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
  - Runs `full_test`, `actor_e2e`, `async_demo`, `error_kinds_test`, `mixed_batch_test`, `worker_runtime_test`, `runtime_context_cluster_test`, `patched_features_cluster_test` (verifying `RayError::Unsupported` and `is_detached == None` on the Official PyPI SDK), `actor_soundness_test`, `actor_async_concurrent_test`, `actor_pool_test`, `xlang_decode_test`, `object_ref_args_test`, and `shutdown_gate_test`, then stops the cluster with `ray stop --force`.

`cargo fmt --check` and `cargo clippy` are omitted because the repository carries pre-existing `rustfmt` diffs and `clippy` warnings on `main`.

## GitLab CI

GitLab CI (`.gitlab-ci.yml`) runs on a shell executor backed by `rl_public_images/gitlab-ci-runner-rust` (Dockerfile in `fuxi-rl/gitlab-ci/dockerfiles`), providing Python 3.10, g++, git, and a Rust stable toolchain; because there is no Docker daemon, jobs declare no `image:` and omit Python setup. Every job refreshes the toolchain with `rustup update stable` and sets `RAY_USAGE_STATS_ENABLED=0`.

GitLab CI verifies both the Official PyPI SDK track and the Patched `ray-cpp` SDK track (`RAY_CPP_PATCH_REV=4` from the `guankai1/ray-cpp` GitLab Generic Package Registry):

- **`build` job**: same official-SDK matrix (`2.56.1`, `2.58.2`, `2.60.1`), build/test/doc commands, and `2.60.1` `RAYRUST_DOWNLOAD=1` cold-download / cache-reuse assertions as GitHub Actions (extracting wheels with `python3 -m zipfile`).
- **`build_patched` job**: matrix over `2.56.1` and `2.61.0`; downloads `ray-cpp-<ver>-patched-linux-x86_64.tar.gz`, verifies its `.sha256`, sets `RAY_CPP_DIR` to the extracted `ray/cpp`, runs the full build/test/doc suite plus `version_mismatch_probe local` asserting matching `BUILD_RAY_CPP_PATCH_REV` / `LOADED_RAY_CPP_PATCH_REV`, and on `2.56.1` also runs the patched binary with `LD_LIBRARY_PATH` pointing at the Official PyPI `libray_api.so` to verify cross-track mismatch rejection.
- **`cluster` job**: installs official `ray[cpp]==2.56.1` without setting `RAY_CPP_DIR` and runs the full `.cluster_examples` list (including `patched_features_cluster_test` verifying official-SDK `RayError::Unsupported` behavior).
- **`cluster_patched` job**: installs `ray[cpp]==2.56.1`, replaces `site-packages/ray/cpp/` with the `2.56.1-patch.4` archive (keeping `RAY_CPP_DIR` unset to test `python3` discovery of a patched SDK), verifies `version_mismatch_probe connect` against the running head node, and runs the full `.cluster_examples` list (including `patched_features_cluster_test` exercising `RuntimeContext` patch queries, detached placement groups, and `NodeAffinitySchedulingStrategy`).
