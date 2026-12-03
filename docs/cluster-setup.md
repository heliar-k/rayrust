# Cluster Setup

[English](cluster-setup.md) | [中文](cluster-setup_CN.md)

## Multi-node C++ Actor Support

Rust actors and `#[remote]` tasks use the Ray C++ SDK's worker process (`default_worker`). Every node that may run them **must** have `ray[cpp]` installed, and the Rust worker library (`.so`) must exist at the same `code_search_path` path on that node:

```bash
# On ALL worker nodes (not just the driver node):
pip install "ray[cpp]==2.56.1"
```

If a node only has `pip install ray` (Python only, no `[cpp]` extra), it lacks:
- `ray/cpp/default_worker` — the C++ worker binary that Ray's raylet launches
- `ray/cpp/lib/libray_api.so` — the C++ SDK shared library

C++ actors scheduled to such nodes will crash immediately (`never_started: true`, `NODE_DIED`). Without `default_worker`, `ray start` passes an empty `--cpp_worker_command=` to the raylet, which then holds no C++ worker state, so the first C++ request aborts that node's raylet with `Check failed: state != states_by_lang_.end() Required Language isn't supported: CPP` (`src/ray/raylet/worker_pool.cc:1623`):

- **Driver's node**: `Ray::connect` registers the driver as a C++ worker, the local raylet aborts in `WorkerPool::RegisterDriver`, and the driver exits with code 1 after `Failed to register worker to Raylet: IOError: Failed to read data from the socket: End of file`.
- **Worker node**: the `#[remote]` task is submitted and its lease reaches that node, whose raylet aborts in `WorkerPool::PrestartWorkers`; GCS marks the node `UNEXPECTED_TERMINATION` (`health check failed due to missing too many heartbeats`), the driver logs `Retrying attempt to schedule lease ... Disconnected: GRPC client is shut down`, and `get()` waits for a node that has CPUs and the C++ worker.

**Symptom**: `actor_create()` succeeds (returns an actor ID), but `actor_call()` hangs until timeout. Driver log shows `NODE_DIED` / `health check failed due to missing too many heartbeats`.

**Quick check** — verify C++ SDK on each node:
```bash
ssh <worker-node> 'test -f $(python3 -c "import ray,os;print(os.path.join(os.path.dirname(ray.__file__),\"cpp\",\"default_worker\"))") && echo "C++ SDK OK" || echo "MISSING: install ray[cpp]"'
```

**Workaround**: If only the driver node has the C++ SDK, use local mode or single-node cluster:
```bash
ray start --head --port=6380  # on the node with ray[cpp] installed
```

## Remote Tasks vs Actors

| Feature | Needs `ray[cpp]` on worker nodes? | Why |
|---|---|---|
| `put` / `get` / `wait` | No | Runs in driver process |
| `#[remote]` task | **Yes** | The raylet starts `default_worker` on the node that runs the task; the Rust worker library must also be reachable at the `code_search_path` path there |
| `#[actor]` (cluster mode) | **Yes** | Ray launches `default_worker` on a worker node |
| `#[actor]` (local mode) | No | Everything runs in-process |
| Python task/actor (xlang) | No | Uses Python workers (available everywhere) |

## Worker `.so` RUNPATH (dlopen compatibility)

When Ray's `default_worker` dlopens your `librayrust_worker.so`, the dynamic linker resolves its direct NEEDED dependency `libray_api.so` using `LD_LIBRARY_PATH` first and then the `.so`'s own `DT_RUNPATH`. Without an embedded `DT_RUNPATH` (and without `LD_LIBRARY_PATH` pointing to `ray/cpp/lib`), the worker `.so` fails to load with `libray_api.so: cannot open shared object file`.

The `rayrust-example-worker` build script sets `DT_RUNPATH` automatically (leaving `LD_LIBRARY_PATH` able to override the SDK path at runtime):

```bash
# Verify: should show DT_RUNPATH
readelf -d target/release/librayrust_worker.so | grep RUNPATH
# 0x000000000000001d (RUNPATH) Library runpath: [$ORIGIN:/path/to/ray/cpp/lib]
```

**If you build your own worker crate** (not using `rayrust-example-worker`), add this to your `build.rs`:

```rust
fn main() {
    // ... locate ray_cpp_dir (RAY_CPP_DIR or pip-installed) ...

    let lib_dir = std::path::PathBuf::from(&ray_cpp_dir).join("lib");
    println!("cargo:rustc-link-search=native={}", lib_dir.display());

    // Default DT_RUNPATH (searched after LD_LIBRARY_PATH):
    //   1. $ORIGIN — copy libray_api.so next to your worker .so (deployment)
    //   2. absolute path — same machine builds and runs (dev)
    println!("cargo:rustc-link-arg-cdylib=-Wl,-rpath,$ORIGIN");
    println!("cargo:rustc-link-arg-cdylib=-Wl,-rpath,{}", lib_dir.display());

    // Force libray_api.so into NEEDED (linker may drop unreferenced libs).
    println!("cargo:rustc-link-arg-cdylib=-Wl,--no-as-needed");
    println!("cargo:rustc-link-arg-cdylib=-lray_api");
    println!("cargo:rustc-link-arg-cdylib=-Wl,--as-needed");
}
```

| Deployment method | How it works |
|---|---|
| **Dev (same machine)** | RPATH entry #2 points to `ray/cpp/lib` — automatic |
| **Cluster (copy .so)** | Copy `libray_api.so` to the same directory as your worker `.so` — RPATH entry #1 (`$ORIGIN`) finds it |
| **Cluster (shared path)** | Set `RAY_CPP_DIR` at build time so RPATH points to the worker node's `ray/cpp/lib` |
