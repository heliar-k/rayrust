# Architecture & Design

[English](architecture.md) | [中文](architecture_CN.md)

## Architecture

![Architecture](architecture.svg)

## Build System

`rayrust` requires **`Ray >= 2.56.1`**; any `RAY_VERSION` or `RAY_CPP_DIR` SDK earlier than `2.56.1` is rejected at build time. Build scripts share `rayrust-build` to acquire the Ray C++ SDK:

1. **`RAY_CPP_DIR` env var** — use a specified SDK directory (probed for minimum supported version `>= 2.56.1`; need not match `RAY_VERSION`)
2. **`~/.cache/rayrust/ray-cpp-{version}-{platform}/`** (or `$RAYRUST_CACHE_DIR/ray-cpp-{version}-{platform}/`) — shared cache (debug + release)
3. **`python3` (`ray[cpp]`)** — probe `sys.path` for an installed `ray/cpp/` whose `ray` version matches `RAY_VERSION`
4. **Opt-in download from PyPI (`RAYRUST_DOWNLOAD=1`)** — only runs when `RAYRUST_DOWNLOAD` is enabled (`1`/`true`/`yes`; `0`/`false`/`no` or unset disables it): fetches the PyPI JSON index for that version's `ray-cpp` wheel, verifies its SHA-256 digest against `digests.sha256` (writing the digest to `ray-cpp-{version}-{platform}.sha256` alongside the cache directory), and extracts `ray/cpp/`. When `RAYRUST_DOWNLOAD` is unset, the build makes zero network requests and on failure lists the three ways to acquire the SDK (`RAY_CPP_DIR`, `pip install ray[cpp]`, or `RAYRUST_DOWNLOAD=1`).

`RAY_VERSION` (default `2.56.1`) names the cache directory in step 2, the version matched in step 3, and the wheel downloaded in step 4; step 1 uses `RAY_CPP_DIR` directly and verifies that its Ray version is `>= 2.56.1`. The `.sha256` pin file alongside the cache directory records the identity of the wheel verified at download time; cache hits validate and read that pin file without re-hashing the extracted SDK directory on every build.

Relative values in `RAY_CPP_DIR` and `RAYRUST_CACHE_DIR` are resolved against the directory `cargo` runs in (`PWD`, or the workspace root when `PWD` is unset); `~` is not expanded, so write `$HOME` instead.

Build warnings print the resolved SDK directory, source, and Ray version:

- `cargo:warning=Using Ray C++ SDK at <dir> (from RAY_CPP_DIR, version not checked)`
- `cargo:warning=Using Ray C++ SDK at <dir> (from cache, Ray <ver>)` (or `(from cache, Ray <ver>, sha256 <64-hex>)` when the `.sha256` pin file is present)
- `cargo:warning=Using Ray C++ SDK at <dir> (from python3, Ray <ver>)`
- `cargo:warning=Using Ray C++ SDK at <dir> (from download, Ray <ver>, sha256 <64-hex>)`

- **Build-time verification**: `rayrust-sys/build.rs` extracts `_ZL11kRayVersion` from `libray_api.so` ELF64 `SHT_SYMTAB` (or reads `../_version.py` when symbol tables are absent), verifies `>= 2.56.1`, records it as `RAYRUST_BUILD_RAY_VERSION`, probes `include/ray/api/patch_info.h` and the dynamic symbol `ray_cpp_patch_rev` in `libray_api.so` to record `RAYRUST_BUILD_RAY_CPP_PATCH_REV` (`0` for Official PyPI SDK, `>= 4` for Patched `ray-cpp` SDK, rejecting partial or legacy patch layouts), probes `ray::RuntimeEnv::Deserialize` for `_GLIBCXX_USE_CXX11_ABI`, and checks the 136-byte `ray::RayObject` layout.
- **Runtime verification**: `Ray::connect` and worker callback entry points verify both `kRayVersion` and `ray_cpp_patch_rev` in the loaded `libray_api.so` against `RAYRUST_BUILD_RAY_VERSION` and `RAYRUST_BUILD_RAY_CPP_PATCH_REV`. In cluster mode, `Ray::connect` also queries GCS internal KV `("cluster", "CLUSTER_METADATA")` via `dlsym`-resolved `ray::gcs::GlobalStateAccessor::GetInternalKV` to verify that the cluster `ray_version` matches the build version (reporting `rayrust requires Ray >= 2.56.1` alongside the mismatch when the loaded library or cluster version is earlier than `2.56.1`). Callers can inspect both versions and patch revisions via `Ray::sdk_version()`, `Ray::loaded_sdk_version()`, `Ray::sdk_patch_rev()`, and `Ray::loaded_sdk_patch_rev()`.

## Key Design Decisions

| Decision | Reason |
|---|---|
| Wrap C++ SDK, not native rewrite | `libray_api.so` is 38MB of Bazel-built code |
| C ABI wrapper | C++ templates have no stable ABI |
| Opt-in `build.rs` download (`RAYRUST_DOWNLOAD=1`) | Offline by default; optional SHA-256-verified wheel fetch without requiring Python |
| Binary-safe IDs (`ptr + len`) | Ray ObjectIDs may contain null bytes |
| XLANG header auto-detection | Ray 2.56.1+ header format (non-zero padding) |
| `rmpv::Value` for dynamic types | Python returns unknown types at compile time |
| Persistent global tokio runtime | Avoid per-call runtime creation overhead |
| `#[actor]` macro | Reduces 40 lines of boilerplate to 10 |
| Thread-local `ray_last_error_bytes()` | Length-delimited error propagation from C++ to Rust; `last_error()` extracts formatted exception text with UTF-8 lossy fallback |
| `clear_error()` before FFI call | Prevents stale errors from prior operations |

## Design Paradigm

rayrust follows idiomatic Rust patterns, not C-in-Rust:

### RAII Context — `Ray`

All operations are methods on a `Ray` context object. All handles in a process share one runtime, and `shutdown()` runs when the last handle is dropped — impossible to forget cleanup, even on panic. A second `connect` with the same config returns the runtime that is already live instead of initializing it again; a different config is refused with `RayError::Runtime`. `Ray` is `!Clone` (pass `&Ray` to share).

```rust
let ray = Ray::connect(&config)?;  // init
let obj = ray.put(&42i32)?;         // method call
// drop(ray) → automatic shutdown
```

### Builder Pattern — `RayConfig`, `ActorOptions`, `TaskOptions`

All configuration uses chainable builder methods returning `Self`:

```rust
let config = RayConfig::new("127.0.0.1:6379")
    .node_ip("192.168.1.5")
    .namespace("production")
    .default_actor_lifetime(ActorLifetime::Detached);

let opts = ActorOptions::new()
    .name("counter")
    .max_restarts(3)
    .max_concurrency(10)
    .resource("GPU", 1.0);
```

### `'static` Futures — async methods don't borrow `&Ray`

`task_call_async` and `actor_call_async` return `impl Future + Send + 'static`. The `&Ray` reference is only needed to submit the task, not to poll the result. This allows spawning futures on `JoinSet` without lifetime issues:

```rust
// These futures can be spawned on JoinSet — no &ray borrow needed
let futs = (0..10).map(|i| add_remote_async(&ray, i, 1));
```

### Error Handling — `Result` everywhere, no hidden panics

- **Fallible entry points**: `put`, `kill_actor`, `get_actor`, and every macro-generated caller return `Result`, so argument serialization and task/actor submission errors reach the caller instead of panicking.
- **Pre-FFI validation**:
  - `Ray::connect` validates `RayConfig::address` and `RayConfig::runtime_env` before entering the SDK, so malformed `runtime_env` JSON (or a non-object JSON value) returns `Err` instead of terminating the process.
  - Calling `Ray::connect` or `Ray::local` inside a Ray worker process (`default_worker`) returns `RayError::Runtime`, and manual `register_member_function` calls after initialization return `RayError::Runtime`.
  - `ActorOptions` rejects `max_restarts < -1` or `max_concurrency < 1` with `RayError::Ffi` before entering the SDK.
  - Resource values in `TaskOptions::resource` and `ActorOptions::resource` follow the Ray Python layer's rules at submission: values must be finite and non-negative, non-zero fractions cannot be finer than `0.0001`, and `GPU`/`neuron_cores`/`TPU`/`NPU`/`HPU`/`RBLN`/`FURIOSA` take whole numbers from `1` upward (`TPU` additionally takes only `1`, `2`, `4`, or `8`). For example, `("GPU", 1.5)` is refused the way Python refuses `num_gpus=1.5`, while `("GPU", 0.5)` and `("CPU", 0.5)` are passed to the scheduler as in Python.
- **Error origins and thread-local extraction**:
  - `RayError::Ffi` covers every refusal the C wrapper writes itself (input validation, unsupported local-mode operations, interior NUL bytes). A `RayException` raised by Ray's own interface layer that fits none of the more specific variants (for example `Function not found` on an empty task or actor method name) is reported as `RayError::Ray`, so the two origins can be distinguished by variant.
  - The C ABI's thread-local `last_error()` is checked after FFI calls, and `clear_error()` is called beforehand to prevent stale errors.
  - Failed tasks and actors carry the formatted exception text (such as a Python traceback) extracted from the error payload, falling back to UTF-8 lossy rendering of the raw bytes.
- **Unclassified errors and error frames (`RayError::Unclassified`)**:
  - Objects that record no error text (such as a cancelled task) return `RayError::Unclassified` with a message explaining the condition and naming `TASK_CANCELLED`.
  - Objects carrying an error frame (such as a failed `runtime_env` setup) are recognised before decoding, so `get`, `get_value`, `Vec<u8>`, and the batch and async forms all surface the text Ray recorded instead of decoding the frame as a value. A payload counts as an error frame only when it matches the frame rules exactly (total length `9 + N`, a msgpack `bin` body, known protobuf field numbers and wire types, non-empty UTF-8 text), so normal values are not reclassified; any payload matching those rules is reported as `RayError::Unclassified` and is not decoded.
- **Worker callback safety**: Worker callbacks generated by `#[remote]` and `#[actor]` catch argument decoding errors and function-body panics and return them through the callback error channel as task errors, without unwinding across `extern "C"` to abort the worker process.
