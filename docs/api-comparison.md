# API Comparison: Rust (`rayrust`), Python (`ray`), and C++ SDK (`ray::`)

[English](api-comparison.md) | [中文](api-comparison_CN.md)

`rayrust` wraps the Ray C++ SDK (`libray_api.so`) behind a C ABI layer and exposes idiomatic Rust APIs. Where the Python frontend and the C++ SDK disagree on defaults or input validation (such as task CPU defaults and resource quantities), `rayrust` follows the Python layer where feasible; exact differences are noted below.

This guide maps `rayrust` APIs against Ray Python (`ray >= 2.56.1`) and the Ray C++ SDK (`<ray/api.h>`), and lists semantic differences, local-mode limitations, and features not exposed by this crate.

## Runtime Lifecycle and Configuration

| Capability | Rust (`rayrust`) | Python (`ray`) | C++ SDK (`ray::`) |
| --- | --- | --- | --- |
| Connect to cluster | `Ray::connect(&RayConfig::new("host:port"))` | `ray.init(address="host:port")` | `ray::Init(config)` |
| Single-process local mode | `Ray::local()` / `Ray::connect(&RayConfig::local())` | Unsupported in Ray 2.56.1 (`local_mode=True` raises `RuntimeError`) | `config.local_mode = true; ray::Init(config)` |
| Shutdown | Automatic on last `Ray` handle `Drop` (RAII) | `ray.shutdown()` | `ray::Shutdown()` |
| Check initialization | `ray.is_initialized()` | `ray.is_initialized()` | `ray::IsInitialized()` |
| Check local mode | `ray.is_local_mode()` | — | `ray::internal::GetRayRuntime()->IsLocalMode()` |
| Current job namespace | `ray.namespace()` / `get_runtime_context().namespace()` | `ray.get_runtime_context().namespace` | `ray::GetNamespace()` (cluster mode; accesses CoreWorker directly) |
| Node IP | `RayConfig::node_ip(ip)` | `ray.init(_node_ip_address=ip)` | `ray::Init(config, argc, argv)` with `--ray_node_ip_address` (`RayConfig` has no field) |
| Worker library search path | `RayConfig::code_search_path(paths)` | `ray.init(job_config=JobConfig(code_search_path=...))` | `config.code_search_path` |
| Job runtime environment | `RayConfig::runtime_env(json)` | `ray.init(runtime_env={...})` | `config.runtime_env` |
| Log directory | `RayConfig::log_dir(dir)` | `ray.init(_temp_dir=...)` (Ray temp root directory; logs live under its session directory) | `ray::Init(config, argc, argv)` with `--ray_logs_dir` (`RayConfig` has no field) |
| Default actor lifetime | `RayConfig::default_actor_lifetime(ActorLifetime::Detached)` | `ray.init(job_config=JobConfig(default_actor_lifetime="detached"))` (or per-actor `lifetime="detached"`) | `config.default_actor_lifetime` |
| Job namespace config | `RayConfig::namespace(ns)` | `ray.init(namespace=ns)` | `config.ray_namespace` |
| SDK version inspection | `Ray::sdk_version()`, `Ray::loaded_sdk_version()` | `ray.__version__` | `kRayVersion` (internal) |

Notes:
- `Ray::connect` is reference-counted within a process: calling `connect` again with an equal `RayConfig` returns another handle sharing the live runtime; calling with a differing `RayConfig` returns `RayError::Runtime`.
- Calling `Ray::connect` or `Ray::local` inside a Ray worker process (`default_worker`) returns `RayError::Runtime` so a worker never overwrites or shuts down the runtime owned by `default_worker`.
- `Ray::connect` checks that the loaded `libray_api.so` version matches `Ray::sdk_version()` and `>= 2.56.1` (skipped only if the shared library's version symbol is unreadable). In cluster mode, `Ray::connect` requires GCS internal KV `("cluster", "CLUSTER_METADATA")` to provide a valid `ray_version` matching `Ray::sdk_version()` and `>= 2.56.1`, returning `RayError::Ffi` if the metadata is missing, malformed, or mismatched.

## Object Store

| Capability | Rust (`rayrust`) | Python (`ray`) | C++ SDK (`ray::`) |
| --- | --- | --- | --- |
| Put value | `ray.put(&val)` | `ray.put(val)` | `ray::Put(val)` |
| Put cross-language value | `ray.put_xlang(&val)` | `ray.put(val)` (handled by serializer) | No direct public `<ray/api.h>` entry (`ray::Put` re-serializes without `XLANG` metadata) |
| Async put | `ray.put_async(val).await` | — | — |
| Get single value (blocking) | `obj.get()` / `ray.get(&obj)` | `ray.get(ref)` | `ray::Get(ref)` / `ref.Get()` |
| Get single value (timeout) | `obj.get_timeout(ms)` | `ray.get(ref, timeout=sec)` | `ray::Get(ref, timeout_ms)` |
| Async get | `obj.get_async().await` / `obj.get_timeout_async(dur).await` / `ray.get_async(&obj).await` | `await ref` | — |
| Dynamic msgpack get | `obj.get_value()` / `obj.get_value_async().await` / `obj.get_value_timeout_async(dur).await` | `ray.get(ref)` (dynamic typing) | — |
| Raw bytes get | `obj.get_raw_bytes()` | — | — |
| Batch get | `ray.get_many(&refs)` / `ray.get_many_timeout(&refs, ms)` | `ray.get(refs, timeout=sec)` | `ray::Get(refs, timeout_ms)` |
| Async batch get | `ray.get_many_async(&refs).await` / `ray.get_many_timeout_async(&refs, dur).await` | `await asyncio.gather(*refs)` | — |
| Wait for readiness | `ray.wait(&refs, num, timeout_ms)` (rejects empty `refs`; `num` in `1..=len`) | `ray.wait(refs, num_returns=num, timeout=sec)` (`ray.wait([])` returns `([], [])`) | `ray::Wait(refs, num, timeout_ms)` |
| Async wait | `ray.wait_async(&refs, num, dur).await` | — | — |
| Reconstruct handle from ID bytes | `ObjectRef::from(id_bytes)` (does not add a local ref) | `ray.ObjectRef(id_bytes)` (adds a local ref by default when CoreWorker is active, unless `skip_adding_local_ref=True`; ID alone does not populate owner metadata) | `ray::ObjectRef<T>(id)` |
| Extract ID bytes | `obj.id()`, `obj.id_hex()`, `Vec::from(obj)` | `ref.binary()`, `ref.hex()` | `ref.ID()` |

Notes:
- `Ray::get_async`, `Ray::get_many_async`, `Ray::get_many_timeout_async`, and `Ray::wait_async` are `async fn` methods whose futures borrow `&self` and their input references while running the blocking SDK call on tokio's blocking pool. `ObjectRef::get_async` / `get_timeout_async` / `get_value_async` / `get_value_timeout_async` borrow only `&ObjectRef` (not `&Ray`). Default timeout for `get_async`, `get_value_async`, and `get_many_async` is 300 seconds; `wait_async` always takes an explicit `Duration`.
- `ObjectRef` holds one CoreWorker local reference in cluster mode (`Clone` increments, `Drop` decrements). Handles rebuilt via `ObjectRef::from(Vec<u8>)` do not add a local reference, whereas Python's `ray.ObjectRef(id_bytes)` adds one by default (`skip_adding_local_ref=False`); in neither language do raw ID bytes alone supply owner metadata.

## Remote Tasks

| Capability | Rust (`rayrust`) | Python (`ray`) | C++ SDK (`ray::`) |
| --- | --- | --- | --- |
| Declare remote function | `#[rayrust::remote]` | `@ray.remote` | `RAY_REMOTE(fn)` |
| Submit sync | `fn_remote(&ray, ...)` / `ray.task_call(name, args, is_ref, &TaskOptions::new())` | `fn.remote(...)` | `ray::Task(fn).Remote(...)` |
| Submit sync with options | `fn_remote_with_options(&ray, &opts, ...)` / `ray.task_call(..., &opts)` | `fn.options(...).remote(...)` | `ray::Task(fn).SetName(...).SetResource(...).Remote(...)` |
| Submit async (`'static` future) | `fn_remote_async(&ray, ...).await` / `fn_remote_async_with_options(...)` / `ray.task_call_async(...)` | `fn.remote(...)` | — |
| Pass `ObjectRef` as argument | Pass `obj` or `&obj` directly to generated callers (`TaskArg`) or `is_ref` slice on `task_call` | Pass `ObjectRef` directly to `fn.remote(ref)` | Pass `ray::ObjectRef<T>` to `.Remote(ref)` |
| Task options | `TaskOptions` (`name`, `resource`/`resources`, `placement_group`, `node_affinity`*, `runtime_env`) | `fn.options(name=..., num_cpus=..., num_gpus=..., resources=..., scheduling_strategy=..., runtime_env=...)` | `TaskCaller::SetName` / `SetResource` / `SetPlacementGroup` / `SetNodeAffinitySchedulingStrategy`* / `SetRuntimeEnv` |
| Cancel task | `ray.cancel(obj.id(), force_kill, recursive)` | `ray.cancel(ref, force=..., recursive=...)` | Not in public `<ray/api.h>` (`rayrust` resolves `CoreWorker::CancelTask` via `dlsym`) |

Note: async task submission entry points (`fn_remote_async`, `fn_remote_async_with_options`, `Ray::task_call_async`) return `'static` futures that do not borrow `&Ray` and can be spawned onto a `JoinSet`.

## Actors

| Capability | Rust (`rayrust`) | Python (`ray`) | C++ SDK (`ray::`) |
| --- | --- | --- | --- |
| Declare actor | `#[rayrust::actor]` or `#[rayrust::actor(concurrent)]` on inherent `impl` with `new(...) -> Self` (sync or `async fn`) | `@ray.remote class Foo:` | `RAY_REMOTE(Foo::FactoryCreate, &Foo::Method)` |
| Concurrent `&self` / async actor methods | `#[rayrust::actor(concurrent)]` uses a read-write lock for concurrent `&self` calls (`T: Send + Sync + 'static`); both `#[rayrust::actor]` and `#[rayrust::actor(concurrent)]` support `async fn` constructors and methods (`tokio::sync::Mutex` / `RwLock`) | `async def` actor methods / `max_concurrency` | C++ `max_concurrency` threads (manual sync) |
| Actor pool | `ActorPool::new(&ray, actors)` (`submit`, `get_next*`, `get_next_unordered*`, `map*`, `map_unordered*`, `push`, `pop_idle`) | `ray.util.ActorPool(actors)` | — |
| Create actor | `{type}_actor_create(&ray, &opts, ...)` / `ray.actor_create(...)` | `Foo.options(...).remote(...)` | `ray::Actor(Foo::FactoryCreate).Set...().Remote(...)` |
| Call actor method (async, `'static` future) | `{type}_{method}(&ray, &handle, ...).await` / `ray.actor_call_async(...)` | `actor.method.remote(...)` | — |
| Call actor method (sync) | `{type}_{method}_sync(&ray, &handle, ...)` / `ray.actor_call(...)` | `actor.method.remote(...)` | `handle.Task(&Foo::Method).Remote(...)` |
| Actor options | `ActorOptions` (`name`, `ray_namespace`, `resource`/`resources`, `max_restarts`, `max_concurrency`, `runtime_env`, `placement_group`, `node_affinity`*) | `Foo.options(name=..., namespace=..., num_cpus=..., num_gpus=..., resources=..., max_restarts=..., max_concurrency=..., runtime_env=..., scheduling_strategy=...)` | `ActorCreator::SetName` / `SetResource` / `SetMaxRestarts` / `SetMaxConcurrency` / `SetPlacementGroup` / `SetNodeAffinitySchedulingStrategy`* / `SetRuntimeEnv` |
| Look up named actor | `ray.get_actor(name, namespace)` (returns `Ok(None)` when absent) | `ray.get_actor(name, namespace=...)` (raises `ValueError` when absent) | `ray::GetActor<T>(name, namespace)` |
| Kill actor | `ray.kill_actor(&handle, no_restart)` | `ray.kill(actor, no_restart=...)` | `handle.Kill(no_restart)` |
| Intentional self-exit | `rayrust::exit_actor()` | `ray.actor.exit_actor()` | `ray::ExitActor()` |
| Check actor restart | `ray.was_current_actor_restarted()` / `get_runtime_context().was_current_actor_restarted()` | `ray.get_runtime_context().was_current_actor_reconstructed` | `ray::WasCurrentActorRestarted()` |
| Serialize / restore handle | `handle.serialize()` / `ActorHandle::from_serialized(bytes)` | Pickling an `ActorHandle` | `ray::ActorHandle<T>::FromBytes(bytes)`; low-level `ray::internal::RayRuntime::SerializeActorHandle` / `DeserializeAndRegisterActorHandle` |

## Runtime Context

`get_runtime_context()` (or `ray.runtime_context()`) returns a `Copy` handle whose methods query the calling process and thread. Unlike `Ray`, it needs no handle, so remote functions and actors call it directly inside the worker process; every method returns `RayError::Runtime` before `ray_init` and after shutdown.

| Field | Rust (`RuntimeContext`) | Python (`ray.get_runtime_context()`) | C++ SDK (`ray::`) | Driver | Cluster task / actor | Local mode |
| --- | --- | --- | --- | --- | --- | --- |
| Job ID (8 hex chars) | `get_job_id()` | `get_job_id()` | `WorkerContext::GetCurrentJobID()` (private) | own job ID | same as driver | `01000000` |
| Worker ID (56 hex chars) | `get_worker_id()` | `get_worker_id()` | `WorkerContext::GetWorkerID()` (private) | driver's own | distinct from driver | local `WorkerContext` value |
| Task ID (48 hex chars) | `get_task_id()` | `get_task_id()` | `WorkerContext::GetCurrentTaskID()` (private) | `None` | `Some(id)`, distinct per task or actor method call | `None` |
| Task name | `get_task_name()` | `get_task_name()` | `TaskSpecification::GetName()` (private) | `None` | `Some(name)` (registered name or `TaskOptions::name`; actor creation task is `<actor name>:<factory>`) | `None` |
| Actor ID (32 hex chars) | `get_actor_id()` | `get_actor_id()` | `WorkerContext::GetCurrentActorID()` (private) | `None` | `Some(id)` matching the driver's `ActorHandle::id()` in an actor, `None` in a plain task | `None` |
| Actor name | `get_actor_name()` | `get_actor_name()` | `CoreWorker::GetActorName()` (private) | `None` | `Some(name)` for a named actor, `Some("")` for an anonymous actor, `None` in a plain task | `None` |
| Placement group ID (36 hex chars) | `get_placement_group_id()` | `get_placement_group_id()` | `WorkerContext::GetCurrentPlacementGroupId()` (private) | `None` | `Some(id)` when bound through `TaskOptions` / `ActorOptions`, else `None` | `None` |
| Capture child tasks into placement group | `should_capture_child_tasks_in_placement_group()` | `should_capture_child_tasks_in_placement_group` | `WorkerContext::ShouldCaptureChildTasksInPlacementGroup()` (private) | `false` | reads the task spec's flag; the C++ SDK has no `capture_child_tasks` option, so actors created through it report `false` as well | `false` |
| Was current actor restarted | `was_current_actor_restarted()` | `was_current_actor_reconstructed` | `ray::WasCurrentActorRestarted()` | `false` | `true` after a restart when `max_restarts > 0` | `false` |
| Namespace | `namespace()` | `namespace` | `ray::GetNamespace()` | job namespace | same as driver | value passed to `RayConfig::namespace` |
| Is current task canceled | `is_canceled()` | `is_canceled()` | `CoreWorker::IsTaskCanceled(const TaskID &)` (private) | `Err(RayError::Runtime)` | `Ok(true)` after `Ray::cancel` on the task | `Err(RayError::Runtime)` |
| Node ID (56 hex chars)* | `get_node_id()` | `get_node_id()` | `RuntimeContext::GetCurrentNodeId()` (patched SDK) | `Some(id)` | `Some(id)` | `None` |
| Node IP address* | `get_node_ip_address()` | `ray.util.get_node_ip_address()` | `RuntimeContext::GetNodeIpAddress()` (patched SDK) | node IP | node IP | local node IP |
| Accelerator IDs* | `get_accelerator_ids()` | `get_accelerator_ids()` | `RuntimeContext::GetAcceleratorIds()` (patched SDK) | visible accelerator map | task/actor accelerator map | empty map |

\* Rows marked with `*` require a Patched `ray-cpp` SDK (`PATCH_REV >= 4`); on an Official PyPI SDK they return `RayError::Unsupported`.

Thread and async boundaries: `job_id`, `worker_id`, `actor_id`, `actor_name`, `namespace`, `node_id`, `node_ip_address`, and `accelerator_ids` are process-level (or task-visible environment for accelerators) and do not depend on `WorkerContext::GetCurrentTask()`. `task_id`, `task_name` and `is_canceled` answer only on the thread Ray dispatched the task to: inside a thread started with `std::thread::spawn` or `tokio::spawn` from a task or actor, `get_task_id()` and `get_task_name()` return `None` and `is_canceled()` returns `Err(RayError::Runtime)`, never the random task ID Ray assigns to an unannounced thread. Inside an `async fn` task or actor method the task identity stays the same across `.await` points.

The non-patched queries resolve `WorkerContext`, `CoreWorker` and `TaskSpecification` members from `libray_api.so` through `dlsym`. If a Ray upgrade removes or renames a symbol, the ABI guard test and queries that need the symbol report the missing name. The `*` queries call public `RayRuntime` virtual methods added by the Patched `ray-cpp` SDK directly.

## Cross-Language Calls (Python)

| Capability | Rust (`rayrust`) | Python (`ray`) | C++ SDK (`ray::`) |
| --- | --- | --- | --- |
| Call Python function | `ray.task_call_python(module, func, args, is_ref)` | `fn.remote(...)` | `ray::Task(ray::PyFunction<R>{module, func}).Remote(...)` |
| Call Python function with options | `ray.task_call_python_with_options(module, func, args, is_ref, &opts)` | `fn.options(...).remote(...)` | `ray::Task(ray::PyFunction<R>{module, func}).Set...().Remote(...)` |
| Create Python actor | `ray.actor_create_python(module, class, args, &opts)` | `Cls.options(...).remote(...)` | `ray::Actor(ray::PyActorClass{module, class}).Remote(...)` |
| Call Python actor method | `ray.actor_call_python(actor_id, method, args, is_ref)` | `actor.method.remote(...)` | `handle.Task(ray::PyActorMethod<R>{method}).Remote(...)` |
| Prepare cross-language arguments / cast untyped result | Value args: `serialize(&val)` (the C wrapper adds the XLANG header); driver-stored ref args: `ray.put_xlang(&val)` + `obj.id()`; untyped results: `obj.cast::<T>()` | Automatic | Automatic via templates |
| Decode unknown Python return type | `obj.get_value()` / `obj.get_value_async().await` (`rmpv::Value`) | Dynamic Python object | — |
| Handle pickle5 payload | Catch `RayError::Pickle5Section { .. }`, then `obj.get_raw_bytes()` | Transparent via cloudpickle/pickle5 | — |

## Placement Groups

| Capability | Rust (`rayrust`) | Python (`ray`) | C++ SDK (`ray::`) |
| --- | --- | --- | --- |
| Create | `ray.placement_group_create(name, bundles_json, strategy)` | `ray.util.placement_group(bundles, strategy=..., name=...)` | `ray::CreatePlacementGroup(opts)` |
| Create detached* | `ray.placement_group_create_detached(name, bundles_json, strategy)` | `ray.util.placement_group(bundles, strategy=..., name=..., lifetime="detached")` | `ray::CreatePlacementGroup(opts)` (`opts.is_detached = true`, patched SDK) |
| Wait until ready | `ray.placement_group_wait_ready(&id, timeout_secs)` (returns `Result<bool, _>`) | `pg.wait(timeout_seconds=...)` (returns `bool`; `ray.get(pg.ready(), timeout=...)` raises on timeout) | `pg.Wait(timeout_seconds)` |
| Remove | `ray.placement_group_remove(&id)` | `ray.util.remove_placement_group(pg)` | `ray::RemovePlacementGroup(id)` |
| List all | `ray.placement_groups()` | `ray.util.placement_group_table()` | `ray::GetAllPlacementGroups()` |
| Look up by ID | `ray.placement_group_by_id(&id)` | `ray.util.placement_group_table(pg)` | `ray::GetPlacementGroupById(id)` |
| Look up by name | `ray.placement_group_by_name(name)` | `ray.util.get_placement_group(name)` | `ray::GetPlacementGroup(name)` |

- Strategy integer codes match `ray::PlacementStrategy`: `0 = PACK`, `1 = SPREAD`, `2 = STRICT_PACK`, `3 = STRICT_SPREAD`.
- `PlacementGroupInfo::state` matches `ray::PlacementGroupState`: `0 = PENDING`, `1 = PREPARED`, `2 = CREATED`, `3 = REMOVED`, `4 = RESCHEDULING`, `-1 = UNRECOGNIZED`.
- `PlacementGroupInfo::is_detached` is `Some(bool)` on a Patched `ray-cpp` SDK (`PATCH_REV >= 4`) and `None` on an Official PyPI SDK. Calling `placement_group_create_detached` on an Official PyPI SDK returns `RayError::Unsupported`.

## Metrics

| Capability | Rust (`rayrust`) | Python (`ray.util.metrics`) | C++ SDK (`<ray/api/metric.h>`) |
| --- | --- | --- | --- |
| Gauge | `Gauge::new(...)`, `gauge.set(v, tags)` / `record` | `Gauge(...)`, `gauge.set(v, tags)` | `ray::Gauge`, `Set` / `Record` |
| Counter | `Counter::new(...)`, `counter.inc(v, tags)` / `record` | `Counter(...)`, `counter.inc(v, tags)` | `ray::Counter`, `Inc` / `Record` |
| Histogram | `Histogram::new(..., boundaries, tags)`, `hist.observe(v, tags)` / `record` | `Histogram(..., boundaries=...)`, `hist.observe(v, tags)` | `ray::Histogram`, `Observe` / `Record` |
| Sum | `Sum::new(...)`, `sum.record(v, tags)` | — | `ray::Sum`, `Record` |

Note: upstream `ProcessHelper::RayStart` in the C++ SDK sets `CoreWorkerOptions::metrics_agent_port` to `-1`, so metrics register and aggregate in-process but cannot connect over gRPC to the node metrics agent.

## Error Mapping

| Rust (`RayError`) | C Wrapper (`ErrorKind`) | C++ SDK / Rust Source | Python Equivalent |
| --- | --- | --- | --- |
| `RayError::Task` | `ErrorKind::Task` | `RayTaskException` | `ray.exceptions.RayTaskError` |
| `RayError::Actor` | `ErrorKind::Actor` | `RayActorException` | `ray.exceptions.RayActorError` |
| `RayError::Worker` | `ErrorKind::Worker` | `RayWorkerException` | `ray.exceptions.WorkerCrashedError` |
| `RayError::Timeout` | `ErrorKind::Timeout` | `RayTimeoutException` | `ray.exceptions.GetTimeoutError` |
| `RayError::Unreconstructable` | `ErrorKind::Unreconstructable` | `UnreconstructableException` | `ray.exceptions.ObjectLostError` / `ObjectReconstructionFailedError` |
| `RayError::Ray` | `ErrorKind::Ray` | Base `RayException` (e.g. `ObjectUnknownOwner`, empty function name) | `ray.exceptions.RayError` |
| `RayError::Unclassified` | `ErrorKind::Unclassified` (zero-length) or Rust decode layer (non-empty) | Two sources: (1) zero-length error object flagged by the C wrapper as `ErrorKind::Unclassified`; (2) non-empty error payload unclassified by the C++ SDK, extracted in Rust by `error_payload::extract` before msgpack decoding | `RaySystemError`, `TaskCancelledError`, `RuntimeEnvSetupError`, etc. |
| `RayError::Ffi` | `ErrorKind::Generic` | Wrapper-side validation failure or `std::exception` | `ValueError` / `TypeError` |
| `RayError::Runtime` | `ErrorKind::Runtime` | Runtime shutting down, stale handle epoch, worker init refusal, config conflict, SDK patch revision mismatch | `RuntimeError` |
| `RayError::Unsupported` | `ErrorKind::Unsupported` | Invoking a Patched SDK capability (`PATCH_REV >= 4`) when built against an Official PyPI SDK | `NotImplementedError` |
| `RayError::ObjectNotFound` | — | Public variant reserved on `RayError`; no current entry point produces it | — |
| `RayError::Pickle5Section` | — | Rust XLANG decoder detects trailing pickle5 section | Handled transparently by Python pickle5 |
| `RayError::Serialization` / `MsgpackEncode` / `MsgpackDecode` | — | Rust serialization / deserialization layer | Serialization errors |
| `RayError::NullByte` / `Utf8` | — | Rust FFI string boundary | — |

## Key Semantic Differences and Guardrails

1. **Task and actor default resources**:
   - Tasks default to `CPU: 1.0` in cluster mode (matching Python `@ray.remote`). Pass `.resource("CPU", 0.0)` to opt out. Adding another resource without `CPU` still merges in `CPU: 1.0`.
   - In Python, a no-options actor has three distinct CPU settings: `0` CPU reserved for its lifetime, `1` CPU placement requirement during creation, and `1` CPU default per method call. Because the C++ SDK's `ActorCreationOptions` has no per-method CPU field, `rayrust` reserves `0` CPU for the lifetime of an actor with no `resources` and no CPU on method calls. Naming any resource other than `memory` and `object_store_memory` merges in `CPU: 1.0` unless `.resource("CPU", 0.0)` is set.
2. **Resource quantity validation**:
   - **Rust (`check_resource_value`)**: every value must be finite and non-negative; non-zero values that truncate to `0` when scaled by `10000` (`0 < value < 0.0001`) are rejected (larger decimals with extra digits such as `CPU: 1.23456` pass pre-validation). Unit-instance resources (`GPU`, `neuron_cores`, `TPU`, `NPU`, `HPU`, `RBLN`, `FURIOSA`) must be whole numbers when `>= 1.0`; `TPU` additionally allows only `1`, `2`, `4`, or `8` (so `TPU: 0.5` is rejected, while `GPU: 0.5` is allowed for sharing a GPU).
   - **Python (Ray 2.56.1)**: shares the `10000` scaling check and the `>= 1.0` whole-number rule in `prepare_resources`, and rejects `TPU` outside `{1, 2, 4, 8}`, while the Python accelerator managers for `HPU`, `RBLN`, `neuron_cores`, `NPU`, and `FURIOSA` also reject fractional quantities `< 1.0` (for example `HPU: 0.5` passes Rust pre-validation but is rejected by Python's `HPUAcceleratorManager`).
   - **C++ SDK (`CheckTaskOptions`)**: enforces whole numbers when `> 1.0` uniformly across all resource names (including `CPU`), and also rejects zero resource values (including `CPU: 0.0`) and empty resource names.
   - **Placement group `bundles_json`**: neither Python `_validate_bundles`, the C++ SDK, nor `rayrust` applies integer validation to bundle quantities.
3. **Batch `get_many*` safety**:
   - Upstream's batch `Get` dereferences a null `RayObject` on mixed batches containing an exception object. `rayrust` runs a deduplicated `Wait` followed by per-element `Get` calls. If the batch-level `Wait` itself fails (for example, an unowned 28-byte ID triggers `ObjectUnknownOwner`), that error is returned immediately without an element index; once `Wait` succeeds, the per-element fetch stage waits until all elements are ready or the deadline expires, then returns the first error in input order without partial results.
4. **Pre-FFI validation instead of process abort**:
   - Binary ID widths (28 bytes for `ObjectID`, 16 bytes for `ActorID`, 18 bytes for `PlacementGroupID`), `ActorOptions` ranges (`max_restarts >= -1`, `max_concurrency >= 1`), `ActorHandle::from_serialized` protobuf structure and non-nil IDs, `RayConfig::address` format, `ray_wait` bounds and uniqueness, and interior NUL bytes are checked before entering the C++ SDK instead of hitting `RAY_CHECK` aborts (returning `RayError::Ffi`, except `register_member_function`, which returns `RayError::NullByte` for interior NUL bytes).
5. **Actor concurrency and async locking with `#[rayrust::actor]`**:
   - By default, `#[rayrust::actor]` wraps sync-only actor state in `Arc<std::sync::Mutex<T>>` (`T: Send + 'static`), so `&self` and `&mut self` methods execute serially even when `ActorOptions::max_concurrency(n)` is `n > 1` (only associated functions without `self` run concurrently). When the `impl` contains any `async fn` instance method, state switches to `Arc<tokio::sync::Mutex<T>>` (still requiring only `T: Send + 'static`).
   - With `#[rayrust::actor(concurrent)]` (requiring `T: Send + Sync + 'static`), sync actors use `Arc<std::sync::RwLock<T>>` and actors with `async fn` instance methods use `Arc<tokio::sync::RwLock<T>>`, allowing `&self` methods to run concurrently under a shared read lock while `&mut self` holds an exclusive write lock.
   - In local mode, calling an actor synchronously (`*_sync` / `Ray::actor_call`) directly from a Tokio executor thread returns an error on lock contention across all four lock types rather than stalling the executor; use the generated async caller (`{type}_{method}(...).await`), or wrap calls inside `tokio::task::spawn_blocking` with `rayrust::with_blocking_context`. Inside local-mode `async fn` actor methods, spawn subtasks that issue nested actor calls with `rayrust::spawn_in_actor_context` so live actor lock and callback context propagate.
6. **Returned `ObjectRef` IDs from Rust tasks**:
   - C++ `TaskExecutor` passes an empty nested-reference table on task return, so returning raw ID bytes from a Rust task does not transfer owner metadata to the driver. Reading a returned ID still succeeds if the driver's CoreWorker already knows the owner (for example it still holds the original `ObjectRef`), and returns `ObjectUnknownOwner` in cluster mode when the local CoreWorker lacks an owner entry. Put shared objects on the driver or return values directly.
7. **Local mode limitations**:
   - `TaskOptions` (`name`, `resources`, `runtime_env`) are ignored by upstream's local submitter; binding a `placement_group_id` returns `RayError::Ffi`, and setting `node_affinity` returns `RayError::Ray` on a Patched SDK or `RayError::Unsupported` on an Official PyPI SDK.
   - `ActorOptions::max_concurrency` is enforced in local mode via a per-actor semaphore on top-level calls; nested calls issued inside an active local callback or actor method bypass that semaphore to avoid reentrant stalls.
   - `placement_group_wait_ready`, `placement_groups`, `placement_group_by_id`, `placement_group_by_name`, `ActorHandle::serialize`, `ActorHandle::from_serialized`, `kill_actor`, `cancel`, `put_xlang`, `actor_create_python`, and `actor_call_python` return `RayError::Ffi` in local mode.
   - `task_call_python` / `task_call_python_with_options` reject submission in local mode when the function name collides with a registered Rust function; otherwise valid inputs may still reach the local C++ submitter without running Python (reading the result fails during decoding, e.g. `RayError::Serialization`).
   - `exit_actor()` is a documented no-op in local mode.
   - CoreWorker local reference counting does not run in local mode (no CoreWorker exists) or inside worker processes.

## Features Not Exposed by `rayrust`

The following Ray Python or C++ SDK features are not currently exposed in `rayrust`:
- Java cross-language calls (`JavaFunction`, `JavaActorClass`, `JavaActorMethod`)
- Streaming generators (`yield` tasks / `ObjectRefGenerator`), Ray Data, Ray Train, Ray Tune, and Ray Serve
- Custom scheduling strategies beyond placement groups and `NodeAffinitySchedulingStrategy`, task retries (`max_retries` / `retry_exceptions`), and actor `max_task_retries` / `max_pending_calls`
- Runtime context fields beyond the table above (`get_temp_dir`, `get_session_name`, `get_assigned_resources`, `get_node_labels`, `get_runtime_env_string`, `current_actor`, `gcs_address`, `get_task_function_name`)
- Reading nested `ObjectRef`s returned inside Python objects (`RayObject::GetNestedRefs` is not in the public C++ SDK headers)
