# rayrust

[English](README.md) | [中文](README_CN.md)

A Rust SDK for [Ray](https://ray.io) — the distributed computing framework for scaling AI and Python applications.

rayrust wraps the Ray C++ SDK (`libray_api.so`) via a C ABI layer, providing idiomatic Rust APIs for Ray's core distributed primitives: object store, remote tasks, actors, placement groups, and cross-language calls.

## Features

| Feature | Local Mode | Cluster Mode |
|---|:---:|:---:|
| `Ray::connect` / `Ray::local` / `drop` (RAII lifecycle; `Ray::local()` is the local-mode shorthand) | ✅ | ✅ |
| `put` / `get` / `wait` | ✅ | ✅ |
| `get_many` / `get_many_timeout` (batch get, optional deadline; one `Wait` + per-element `Get`, see #41) | ✅ | ✅ |
| `get_many_async` / `get_many_timeout_async` / `wait_async` (batch get and `Wait` on the tokio blocking pool) | ✅ | ✅ |
| `#[remote]` sync task | ✅ | ✅ |
| `#[remote]` async task (persistent runtime) | ✅ | ✅ |
| `#[actor]` / `#[actor(concurrent)]` macro (auto-generate factory + sync/`async fn` methods, optional `RwLock` concurrent `&self`) | ✅ | ✅ |
| `ActorPool` (sync `submit`, sync/async `get_next*`/`get_next_unordered*`/`map*`/`map_unordered*`) | ✅ | ✅ |
| `actor_call_async` (non-blocking) | ✅ | ✅ |
| `get_async` (bounded `Get` on the tokio blocking pool) | ✅ | ✅ |
| Python task (cross-language, complex types) | ✅ | ✅ |
| Python actor (cross-language; local mode refuses creation #68 and calls #59) | ❌ | ✅ |
| Resource scheduling (`TaskOptions` / `ActorOptions` builder; `node_affinity` via `NodeAffinitySchedulingStrategy` requires Patched SDK `PATCH_REV >= 4` and cluster mode) | ✅ | ✅ |
| `ActorOptions`: name, ray_namespace, max_restarts, max_concurrency, runtime_env, placement_group, node_affinity (Patched SDK) | ✅ | ✅ |
| `ActorLifetime::Detached` (detached actors) | ✅ | ✅ |
| `RayConfig.namespace` (job-level namespace) | ✅ | ✅ |
| PlacementGroup (`create` / `remove` work in both modes; `wait_ready`, `placement_groups`, `by_id`, `by_name`, and `TaskOptions`/`ActorOptions` binding require cluster mode; `placement_group_create_detached` and `PlacementGroupInfo.is_detached` require Patched SDK `PATCH_REV >= 4`) | ✅ | ✅ |
| `get_actor` (named actor, cross-namespace) | ✅ | ✅ |
| `cancel` (task cancellation; local mode has no cancellation path and returns an error, see #58) | ❌ | ✅ |
| `kill_actor` (local mode returns an error and the actor ends with the process, see #53) | ❌ | ✅ |
| XLANG header auto-detection (Ray 2.56.1+ compatible) | ✅ | ✅ |
| `rmpv::Value` dynamic deserialization | ✅ | ✅ |
| `put_xlang` (writes the 9-byte XLANG header and `XLANG` metadata via `CoreWorker::Put` in cluster mode; local mode has no `CoreWorker` or Python executor and returns an error, see #21) | ❌ | ✅ |
| `ActorHandle::serialize()` / `ActorHandle::from_serialized()` (actor handle handoff across processes; local mode has no `CoreWorker` and returns `RayError::Ffi`) | ❌ | ✅ |
| `exit_actor()` / `ray.was_current_actor_restarted()` (actor lifecycle helpers inside actor methods; local mode treats `exit_actor()` as a no-op and `was_current_actor_restarted()` always returns `false`) | ✅ | ✅ |
| `RuntimeContext` via `get_runtime_context()` / `ray.runtime_context()` (job, worker, task, actor and placement group identity, `is_canceled()`, plus `get_node_id()`, `get_node_ip_address()`, `get_accelerator_ids()` on Patched SDK `PATCH_REV >= 4`; usable inside remote tasks and actors without a `Ray` handle; task-level fields answer `None` in the driver and on spawned threads) | ✅ | ✅ |
| Metrics (`Gauge`, `Counter`, `Histogram`, `Sum` via `libray_api.so`; local mode is a no-op; upstream `metrics_agent_port = -1` skips agent export) | ✅ | ✅ |
| `ray_last_error_bytes()` (thread-local error bytes + length; Rust extracts formatted exception text with UTF-8 lossy fallback) | ✅ | ✅ |

## Quick Start

### Prerequisites

Provide the Ray C++ SDK through an installed `ray[cpp]` package, `RAY_CPP_DIR`, or an opt-in download from PyPI (`RAYRUST_DOWNLOAD=1`):

```bash
git clone https://github.com/heliar-k/rayrust.git
cd rayrust
RAYRUST_DOWNLOAD=1 cargo build --release -p rayrust-example-worker
```

With `RAYRUST_DOWNLOAD=1`, the first build downloads the `ray-cpp` wheel from PyPI, verifies its SHA-256 digest, and extracts the C++ SDK to `~/.cache/rayrust/`. Subsequent builds reuse the cache without setting `RAYRUST_DOWNLOAD=1`.

To use a pre-installed Ray C++ SDK (e.g. from `pip install ray[cpp]`) or a Patched `ray-cpp` SDK archive (`PATCH_REV >= 4`):

```bash
export RAY_CPP_DIR=/path/to/ray/cpp
```

`rayrust` supports both the Official PyPI SDK and the Patched `ray-cpp` SDK (`PATCH_REV >= 4`). Patched-only capabilities (`RuntimeContext::get_node_id`, `get_node_ip_address`, `get_accelerator_ids`, `Ray::placement_group_create_detached`, `NodeAffinitySchedulingStrategy`) return `RayError::Unsupported` when built against the Official PyPI SDK. `rayrust` enforces a build-time and runtime patch-revision handshake (`Ray::sdk_patch_rev()` / `Ray::loaded_sdk_patch_rev()`), rejecting cross-track `libray_api.so` mismatches with `RayError::Runtime`; see [Cluster Setup](docs/cluster-setup.md) and [ADR-0001](docs/adr/0001-dual-track-ray-cpp-sdk-and-patch-abi-handshake.md).

### Run in local mode (no cluster needed)

```bash
cargo run --example hello_ray
```

### Run against a Ray cluster

```bash
export PYTHONPATH="$(pwd)/tests/python"  # required before `ray start` for Python xlang examples
export RAY_ADDRESS='<head-node-ip>:6379'
export RAY_NODE_IP='<this-node-ip>'
export RAY_WORKER_SO="$(pwd)/target/release/librayrust_worker.so"

cargo run --example full_test
```

On Linux, the build embeds the SDK's `lib` directory into the RPATH of binaries, tests and the worker `.so` built from this repository, so `cargo test` and `cargo run --example ...` work directly; `LD_LIBRARY_PATH` is only needed if the SDK is moved after building. A crate of your own that depends on `rayrust` does not inherit those entries: add the link arguments to its own build configuration, or set `LD_LIBRARY_PATH` when running it.

## Usage

### Remote Tasks (`#[remote]`)

Supports sync and `async fn`. Async functions use a persistent global tokio runtime (created once, reused across calls).

```rust
use rayrust::prelude::*;

#[rayrust::remote]
fn add(a: i32, b: i32) -> i32 { a + b }

#[rayrust::remote]
async fn fetch(url: String) -> Vec<u8> { /* ... */ }

#[tokio::main]
async fn main() -> Result<(), RayError> {
    let ray = Ray::connect(&RayConfig::new("127.0.0.1:6379"))?;

    // Async get: one bounded Get runs on the tokio blocking pool, so no tokio thread is held
    let r = add_remote(&ray, 1, 2)?;
    let v: i32 = r.get_async().await?;
    println!("add(1, 2) = {}", v);

    // Async submission (concurrent)
    let r = add_remote_async(&ray, 10, 20).await?;
    let v: i32 = r.get_async().await?;

    drop(ray);
    Ok(())
}
```

### Passing an `ObjectRef` as an argument

A reference can stand in for a value parameter: pass `ObjectRef<T>` (the handle moves into the call) or `&ObjectRef<T>` (the handle stays with you; one reference is cloned for the duration of the submission), and the driver does not have to `get` the value first. In cluster mode the core worker delivers the object's value to the worker; in local mode the C wrapper reads it before submission. The generated caller holds its own reference until the submission call returns, so dropping your handle before an async future is polled is safe.

```rust
let a = ray.put(&40i32)?;
let sum: ObjectRef<i32> = add_remote(&ray, 2, &a)?;  // same as add_remote(&ray, 2, 40)
let v: i32 = sum.get_async().await?;                 // 42
```

Every macro-generated caller returns `Result`, so argument serialization and submission errors both reach the caller instead of panicking. Actor methods take references the same way (`counter_increment(&ray, &handle, &a)`).

Two limits apply to `ObjectRef` arguments (both documented on `rayrust::TaskArg`):

- **Rust vs Python references**: Rust tasks and actors take non-xlang references such as those from `Ray::put` (`TaskArg` rejects `Ray::put_xlang` handles with `RayError::Serialization` because C++ workers do not strip the 9-byte XLANG header). To pass a driver-written object by reference to a Python task or actor in cluster mode, write it with `Ray::put_xlang` so it carries `XLANG` metadata (`Ray::put` writes empty metadata, which Python rejects).
- **Returning references from Rust tasks**: a Rust task cannot hand back a usable reference; the id it returns carries no nested references, and the driver has no owner path for it, so reading that id gives `ObjectUnknownOwner` even while the object is alive.

### Actors (`#[actor]` macro)

The `#[rayrust::actor]` macro auto-generates the factory callback, member function callbacks, `#[ctor]` registration, and convenience callers:

```rust
use rayrust::prelude::*;

struct Counter { value: i64 }

#[rayrust::actor]
impl Counter {
    fn new(start: i64) -> Self {
        Counter { value: start }
    }

    fn increment(&mut self, n: i64) -> i64 {
        self.value += n;
        self.value
    }

    fn get(&self) -> i64 {
        self.value
    }
}

#[tokio::main]
async fn main() -> Result<(), RayError> {
    let ray = Ray::connect(&RayConfig::new("127.0.0.1:6379"))?;

    // Create actor and call methods via macro-generated typed callers
    let handle = counter_actor_create(&ray, &ActorOptions::new(), 100)?;
    let r = counter_increment(&ray, &handle, 5).await?;
    let v: i64 = r.get_async().await?; // 105

    // Sync caller is also generated (`counter_get_sync`)
    let r = counter_get_sync(&ray, &handle)?;
    let v: i64 = r.get_async().await?; // 105

    ray.kill_actor(&handle, true)?;
    drop(ray);
    Ok(())
}
```

`#[rayrust::actor]` covers two further capabilities for instance methods:

- **`async fn` methods.** `new` and instance methods may be `async fn`. As soon as one instance method is `async`, the actor state moves from `std::sync::Mutex` to `tokio::sync::Mutex` so the lock can be held across `.await`; synchronous methods in the same `impl` block take that same lock.
- **`#[rayrust::actor(concurrent)]`.** The state moves to a read-write lock (`std::sync::RwLock`, or `tokio::sync::RwLock` when an instance method is `async`) and `T` gains a `Sync` bound, so `&self` calls share the read lock and run in parallel up to `ActorOptions::max_concurrency`, while `&mut self` calls take the write lock and stay exclusive.

Both forms generate the same callers as the default mode: `{type}_{method}(&ray, &handle, args...)` returns a future, and `{type}_{method}_sync(...)` submits synchronously.

```rust
struct SharedCounter { value: i64 }

#[rayrust::actor(concurrent)]
impl SharedCounter {
    async fn new(start: i64) -> Self {
        SharedCounter { value: start }
    }

    async fn get(&self) -> i64 {
        self.value
    }

    async fn add(&mut self, n: i64) -> i64 {
        self.value += n;
        self.value
    }
}

let opts = ActorOptions::new().max_concurrency(4);
let handle = sharedcounter_actor_create(&ray, &opts, 10)?;
let v: i64 = sharedcounter_get(&ray, &handle).await?.get_async().await?;
```

Local-mode actor call constraints:

- Invoking an actor synchronously (`{type}_{method}_sync` or `Ray::actor_call`) directly from a Tokio executor thread returns an error naming the call whenever the actor lock (`std::sync` or `tokio::sync`, for either sync or `async fn` methods) is contended, preventing the executor thread from stalling. Prefer the generated async caller (`{type}_{method}(&ray, &handle, ...).await`), or wrap blocking calls inside `tokio::task::spawn_blocking` with `rayrust::with_blocking_context`.
- When an `async fn` actor method running in local mode spawns a Tokio subtask that issues nested actor calls, use `rayrust::spawn_in_actor_context` so the child task inherits the live actor lock and callback context.

### Actor Pools

`ActorPool` mirrors Python's `ray.util.ActorPool`. A pool keeps at most one task in flight per actor: `submit` dispatches to an idle actor immediately and queues the closure in FIFO order once every actor is busy.

```rust
let actors = vec![
    counter_actor_create(&ray, &ActorOptions::new(), 0)?,
    counter_actor_create(&ray, &ActorOptions::new(), 0)?,
];
let mut pool: ActorPool<'_, i64> = ActorPool::new(&ray, actors);

// Collect one result in submission order
pool.submit(|actor| counter_increment_sync(&ray, actor, 1))?;
let first = pool.get_next(None)?;

// Backpressured map: one task per actor, results in input order
let ordered = pool.map(vec![1i64, 2, 3, 4, 5], |actor, n| {
    counter_increment_sync(&ray, actor, n)
})?;
```

- **Timeouts and variants**: `get_next` / `get_next_unordered` take the timeout in milliseconds with `Ray::wait`'s convention (`None` and `Some(-1)` wait forever); `get_next_async` / `get_next_unordered_async` take `Option<Duration>`; `map_async` / `map_unordered_async` are the async twins of `map` / `map_unordered`.
- **Ordering and retirement**: `get_next*` returns results in submission order and `get_next_unordered*` returns whichever task `Ray::wait` reports ready. A returned result retires its entry and gives the actor back to the idle queue, while a timeout leaves the task in flight.
- **Membership and `Send`**: `push`, `pop_idle`, `has_free`, `has_next`, `idle_count`, `in_flight_count`, `pending_count`, `len`, `is_empty`, and `into_actors` manage pool membership. A pool is `!Send` because queued submissions carry no `Send` bound.

### Cross-language (Python)

Rust ↔ Python with automatic XLANG header handling and complex type support (ensure target Python modules are importable on workers via `PYTHONPATH` or `runtime_env`, e.g. `tests/python/rayrust_test.py`):

```rust
// Python → Rust: list, dict, nested, None, mixed types
let obj = ray.task_call_python("my_module", "return_list", &[], &[])?;
let val: Vec<i64> = obj.cast().get_async().await?; // [1, 2, 3, 4, 5]

// Dynamic type (when return type is unknown)
let obj = ray.task_call_python("my_module", "complex_func", &[], &[])?;
let val = obj.get_value_async().await?; // rmpv::Value

// Rust → Python: send complex args or pass options / XLANG ObjectRef
let arg = serialize(&vec![1i64, 2, 3])?;
let obj = ray.task_call_python_with_options(
    "my_module", "echo_list", &[&arg], &[], &TaskOptions::new().resource("CPU", 0.0),
)?;
let xlang_ref = ray.put_xlang(&42i32)?;
let obj = ray.task_call_python("my_module", "echo", &[xlang_ref.id()], &[true])?;

// Python actors (cluster mode)
let init_arg = serialize(&10i64)?;
let py_actor = ray.actor_create_python("my_module", "Counter", &[&init_arg], &ActorOptions::new())?;
let step = serialize(&5i64)?;
let res = ray.actor_call_python(py_actor.id(), "increment", &[&step], &[])?;
let count: i64 = res.cast().get_async().await?; // 15
```

### Resource Scheduling

Request CPU/GPU resources for tasks and actors:

```rust
// Task with GPU
let obj = ray.task_call(
    "train_model", &args, &[], &TaskOptions::new().resource("GPU", 1.0).resource("CPU", 4.0)
)?;

// Actor with resources
let handle = ray.actor_create(
    "gpu_actor_factory", &args, &ActorOptions::new().resource("GPU", 1.0)
)?;
```

In cluster mode every task requests one CPU by default, the same default
Python's `@ray.remote` applies, so `--num-cpus` limits how many tasks run at
once. To ask for zero CPU (a task that only waits or only does I/O and should not
hold a CPU slot), say `.resource("CPU", 0.0)` explicitly. Giving another
resource without a `CPU` key still leaves the task at one CPU: the default 1.0 is
merged in. This covers both Rust task entries: `Ray::task_call` and
`Ray::task_call_python_with_options` take a `TaskOptions`, so either can ask for
zero CPU here. `Ray::task_call_python` is the entry without options; it keeps the
one-CPU default. Local mode drops resource requirements entirely, so none of this
applies there.

An actor follows Ray's two presets as far as the C++ SDK allows. Without
`resources` it reserves no CPU for its lifetime, like Python's no-options actor,
whose methods each cost one CPU; `ActorCreationOptions` has no method-CPU field, so
method calls here request no CPU. Naming any resource other than `memory` and
`object_store_memory` reserves one CPU for the actor's lifetime as well, which is
Python's rule for an actor that names resources; `.resource("CPU", 0.0)` opts out,
and an actor that names only the memory keys stays at zero.

### Placement Groups and Node Affinity

Reserve resource bundles across nodes and bind tasks or actors to specific bundle indices (`strategy`: `0=PACK`, `1=SPREAD`, `2=STRICT_PACK`, `3=STRICT_SPREAD`):

```rust
let pg_id = ray.placement_group_create("my_pg", r#"[{"CPU":1},{"CPU":1}]"#, 0)?;
let ready = ray.placement_group_wait_ready(&pg_id, 30)?;

let task_opts = TaskOptions::new().placement_group(pg_id.clone(), 0);
let actor_opts = ActorOptions::new().placement_group(pg_id.clone(), 1);

let info = ray.placement_group_by_name("my_pg")?;
let all = ray.placement_groups()?;
ray.placement_group_remove(&pg_id)?;

// Patched ray-cpp SDK (PATCH_REV >= 4): detached placement group & node affinity
let detached_pg = ray.placement_group_create_detached("shared_pg", r#"[{"CPU":1}]"#, 0)?;
let node_id = ray.runtime_context().get_node_id()?.expect("cluster node id");
let affinity_opts = TaskOptions::new().node_affinity(node_id, false);
```

### Object Store

```rust
let obj = ray.put(&42i32)?;
let val: i32 = ray.get(&obj)?;

// Async put/get (with optional timeout)
let obj = ray.put_async(42i32).await?;
let val: i32 = obj.get_async().await?;
let val: i32 = obj.get_timeout_async(std::time::Duration::from_secs(5)).await?;

// Batch get
let vals = ray.get_many(&[obj1, obj2, obj3])?;

// Wait for readiness
let (ready, unready) = ray.wait(&[obj1, obj2], 2, 5000)?;

// Raw bytes (useful when Python returns a pickle5 payload -> RayError::Pickle5Section)
let raw: Vec<u8> = obj.get_raw_bytes()?;
```

`get_many*` deduplicates IDs for a single `Wait` and then runs one single-object
`Get` per ready element (at most one per input slot), because upstream's batch
`Get` leaves null `RayObject` entries on mixed batches containing an exception
object and dereferences them in `NativeObjectStore::GetRaw` (#41). That `Wait`
does not return early when the batch already holds a failed object, so a batch
with several elements waits for all of them or for the deadline: undeadlined
`get_many` blocks until every element is ready, and the deadline-carrying entries
report the first failing element only after the deadline expires.

In cluster mode (the core worker is initialized) the `ObjectRef` returned by
`put` and by a task or actor call holds one Ray local reference for its id:
`Clone` adds one and `Drop` removes one, so the object lives while at least one
such reference exists and may be freed once the last one is dropped. Local mode
and Ray worker processes do not take part in reference counting, so dropping a
reference there frees nothing. A reference rebuilt from id bytes
(`ObjectRef::from(id_bytes)`) holds no reference at all: whether the object is
still alive is up to whoever else holds it, so read it with `get_timeout`.

### Metrics

```rust
use rayrust::prelude::*;

let gauge = Gauge::new("queue_depth", "Pending items", "items", &["worker"])?;
gauge.set(4.0, &[("worker", "w1")])?;

let counter = Counter::new("requests_total", "Processed requests", "count", &["status"])?;
counter.inc(1.0, &[("status", "ok")])?;

let hist = Histogram::new(
    "request_latency_ms",
    "Request latency",
    "ms",
    &[1.0, 5.0, 10.0, 50.0],
    &["route"],
)?;
hist.observe(3.5, &[("route", "/predict")])?;

let sum = Sum::new("bytes_transferred", "Net payload delta", "bytes", &[])?;
sum.record(256.0, &[])?;
```

Metric handles can be constructed before `Ray::connect` or inside tasks and actors, and reused across runtime shutdown and re-initialization cycles. Recording calls validate arguments first and are protected by the shutdown gate on an active runtime: local mode starts no `CoreWorker` and returns `Ok(())` as a no-op, while cluster mode registers and aggregates views in-process because upstream `ProcessHelper::RayStart` fixes `CoreWorkerOptions::metrics_agent_port` to `-1`.

### Runtime context

```rust
use rayrust::prelude::*;

#[rayrust::remote]
fn trace_work(load: u64) -> Result<String, String> {
    let ctx = rayrust::get_runtime_context();
    let job_id = ctx.get_job_id().map_err(|e| e.to_string())?;
    let task_id = ctx
        .get_task_id()
        .map_err(|e| e.to_string())?
        .expect("runs inside a worker task");
    Ok(format!("job {job_id} task {task_id}"))
}

struct Bounded;

#[rayrust::actor]
impl Bounded {
    fn new() -> Self {
        Bounded
    }

    fn run_until_cancelled(&self) -> Result<usize, String> {
        let ctx = rayrust::get_runtime_context();
        let actor_id = ctx
            .get_actor_id()
            .map_err(|e| e.to_string())?
            .expect("runs inside an actor");
        let mut rounds = 0;
        while !ctx.is_canceled().map_err(|e| e.to_string())? {
            std::thread::sleep(std::time::Duration::from_millis(10));
            rounds += 1;
        }
        Ok(rounds)
    }
}
```

`RuntimeContext` needs no `Ray` handle, so remote functions and actors call it directly inside the worker process. Process-level fields (`get_job_id`, `get_worker_id`, `get_actor_id`, `get_actor_name`, `namespace`, and on Patched SDK `PATCH_REV >= 4`: `get_node_id`, `get_node_ip_address`, `get_accelerator_ids`) do not depend on `WorkerContext::GetCurrentTask()`; thread-level fields (`get_task_id`, `get_task_name`, `is_canceled`) answer only on the thread Ray dispatched the task to and return `None` / `RayError::Runtime` on threads started with `std::thread::spawn` or `tokio::spawn`. Every method returns `RayError::Runtime` before `Ray::connect` and after shutdown (and the three Patched-SDK methods return `RayError::Unsupported` on an Official PyPI SDK). `docs/api-comparison.md` lists each field's value in the driver, in cluster tasks and actors, and in local mode.

## Examples

| Example | Description |
|---|---|
| `hello_ray` | Basic put/get/init |
| `full_test` | All features (tasks, actors, xlang, placement groups) |
| `async_demo` | Concurrent async tasks with tokio |
| `xlang_complex` | Cross-language complex types (11 tests) |
| `actor_e2e` | Rust actor e2e with `#[actor]` macro |
| `raybench` | SDK dispatch overhead & task-body benchmark (paired with `tests/python/pybench.py`) |

Additional `*_test` binaries under `crates/rayrust/examples/` are standalone integration and regression test drivers (several take a mode argument such as `local` or `cluster`; see each file's header comment and `.github/workflows/ci.yml`), alongside unit and integration tests under `crates/rayrust/tests/` (`cargo test` / `cargo test --doc`). Cross-language examples and tests load helper functions and actors from `tests/python/rayrust_test.py` (`PYTHONPATH="$(pwd)/tests/python"`).

## Documentation

| Document | Contents |
|---|---|
| [Python & C++ API Comparison](docs/api-comparison.md) | Side-by-side mapping across `rayrust`, Ray Python, and Ray C++ SDK, error mappings, semantic differences, local-mode limits, and unexposed features |
| [Architecture & Design](docs/architecture.md) | FFI layers, build system (`RAY_CPP_DIR`, `RAYRUST_DOWNLOAD=1`, version checks), design decisions, RAII / builder / error handling patterns |
| [Cluster Setup](docs/cluster-setup.md) | Multi-node `ray[cpp]` requirements, raylet failure diagnostics, and worker `.so` `DT_RUNPATH` configuration |
| [Benchmark](docs/benchmark.md) | SDK dispatch overhead, task-body comparison against Python, and reproduction commands |
| [Continuous Integration](docs/ci.md) | GitHub Actions and GitLab CI build matrices and cluster E2E jobs |

## License

Apache-2.0 (same as Ray)
