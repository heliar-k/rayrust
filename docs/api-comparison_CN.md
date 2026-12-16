# API 对照：Rust（`rayrust`）、Python（`ray`）与 C++ SDK（`ray::`）

[English](api-comparison.md) | [中文](api-comparison_CN.md)

`rayrust` 通过一层 C ABI 封装 Ray C++ SDK（`libray_api.so`），对外提供 Rust 接口。在默认值和输入校验规则上，Python 层与 C++ SDK 存在分歧时（例如任务的默认 CPU 与资源数量校验），`rayrust` 尽可能按 Python 层行为处理，具体差异见文末各节。

本文把 `rayrust` 的公开接口与 Ray Python（`ray >= 2.56.1`）及 Ray C++ SDK（`<ray/api.h>`）逐项对应，并列出语义差异、本地模式限制以及当前未提供的能力。

## 运行时生命周期与配置

| 能力 | Rust（`rayrust`） | Python（`ray`） | C++ SDK（`ray::`） |
| --- | --- | --- | --- |
| 连接集群 | `Ray::connect(&RayConfig::new("host:port"))` | `ray.init(address="host:port")` | `ray::Init(config)` |
| 单进程本地模式 | `Ray::local()` / `Ray::connect(&RayConfig::local())` | Ray 2.56.1 不再支持（传 `local_mode=True` 抛出 `RuntimeError`） | `config.local_mode = true; ray::Init(config)` |
| 关闭运行时 | 最后一个 `Ray` 句柄 `Drop` 时自动关闭（RAII） | `ray.shutdown()` | `ray::Shutdown()` |
| 查询初始化状态 | `ray.is_initialized()` | `ray.is_initialized()` | `ray::IsInitialized()` |
| 查询是否本地模式 | `ray.is_local_mode()` | 无 | `ray::internal::GetRayRuntime()->IsLocalMode()` |
| 当前作业 namespace | `ray.namespace()` / `get_runtime_context().namespace()` | `ray.get_runtime_context().namespace` | `ray::GetNamespace()`（集群模式可用，直接访问 CoreWorker） |
| 节点 IP | `RayConfig::node_ip(ip)` | `ray.init(_node_ip_address=ip)` | 通过 `ray::Init(config, argc, argv)` 传入 `--ray_node_ip_address`（`RayConfig` 无此字段） |
| worker 动态库路径 | `RayConfig::code_search_path(paths)` | `ray.init(job_config=JobConfig(code_search_path=...))` | `config.code_search_path` |
| 作业级 runtime_env | `RayConfig::runtime_env(json)` | `ray.init(runtime_env={...})` | `config.runtime_env` |
| 日志目录 | `RayConfig::log_dir(dir)` | `ray.init(_temp_dir=...)`（Ray 临时根目录，日志位于其下的 session 目录） | 通过 `ray::Init(config, argc, argv)` 传入 `--ray_logs_dir`（`RayConfig` 无此字段） |
| 默认 actor 生命周期 | `RayConfig::default_actor_lifetime(ActorLifetime::Detached)` | `ray.init(job_config=JobConfig(default_actor_lifetime="detached"))`（或按 actor 设 `lifetime="detached"`） | `config.default_actor_lifetime` |
| 作业 namespace 配置 | `RayConfig::namespace(ns)` | `ray.init(namespace=ns)` | `config.ray_namespace` |
| SDK 版本查询 | `Ray::sdk_version()`、`Ray::loaded_sdk_version()` | `ray.__version__` | `kRayVersion`（内部符号） |

补充说明：
- `Ray::connect` 在进程内使用引用计数：以相同 `RayConfig` 再次调用会共享已有运行时并返回新句柄；以不同 `RayConfig` 再次调用返回 `RayError::Runtime`。
- 在 Ray worker 进程（`default_worker`）内调用 `Ray::connect` 或 `Ray::local` 返回 `RayError::Runtime`，防止覆盖或关闭由 `default_worker` 管理的运行时。
- `Ray::connect` 会核对已加载的 `libray_api.so` 版本与 `Ray::sdk_version()` 一致且 `>= 2.56.1`（仅在共享库版本符号不可读时跳过该项检查）。集群模式下要求 GCS 内部 KV `("cluster", "CLUSTER_METADATA")` 提供有效且匹配的 `ray_version`（且 `>= 2.56.1`），元数据缺失、格式无效或版本不匹配均返回 `RayError::Ffi`。

## 对象存储

| 能力 | Rust（`rayrust`） | Python（`ray`） | C++ SDK（`ray::`） |
| --- | --- | --- | --- |
| 写入对象 | `ray.put(&val)` | `ray.put(val)` | `ray::Put(val)` |
| 写入跨语言对象 | `ray.put_xlang(&val)` | `ray.put(val)`（序列化层自动处理） | 公开 `<ray/api.h>` 无直接入口（`ray::Put` 会重新序列化，不支持指定 `XLANG` metadata） |
| 异步写入 | `ray.put_async(val).await` | 无 | 无 |
| 阻塞读取单个对象 | `obj.get()` / `ray.get(&obj)` | `ray.get(ref)` | `ray::Get(ref)` / `ref.Get()` |
| 带超时读取单个对象 | `obj.get_timeout(ms)` | `ray.get(ref, timeout=sec)` | `ray::Get(ref, timeout_ms)` |
| 异步读取单个对象 | `obj.get_async().await` / `obj.get_timeout_async(dur).await` / `ray.get_async(&obj).await` | `await ref` | 无 |
| 动态类型读取（msgpack） | `obj.get_value()` / `obj.get_value_async().await` / `obj.get_value_timeout_async(dur).await` | `ray.get(ref)`（动态类型） | 无 |
| 读取原始字节 | `obj.get_raw_bytes()` | 无 | 无 |
| 批量读取 | `ray.get_many(&refs)` / `ray.get_many_timeout(&refs, ms)` | `ray.get(refs, timeout=sec)` | `ray::Get(refs, timeout_ms)` |
| 异步批量读取 | `ray.get_many_async(&refs).await` / `ray.get_many_timeout_async(&refs, dur).await` | `await asyncio.gather(*refs)` | 无 |
| 等待对象就绪 | `ray.wait(&refs, num, timeout_ms)`（拒绝空列表，`num` 须在 `1..=len`） | `ray.wait(refs, num_returns=num, timeout=sec)`（`ray.wait([])` 返回 `([], [])`） | `ray::Wait(refs, num, timeout_ms)` |
| 异步等待就绪 | `ray.wait_async(&refs, num, dur).await` | 无 | 无 |
| 由 ID 字节重建句柄 | `ObjectRef::from(id_bytes)`（不增加本地引用） | `ray.ObjectRef(id_bytes)`（CoreWorker 活跃时默认增加本地引用，除非设 `skip_adding_local_ref=True`；仅凭 ID 不会补齐 owner 信息） | `ray::ObjectRef<T>(id)` |
| 取出 ID 字节 | `obj.id()`、`obj.id_hex()`、`Vec::from(obj)` | `ref.binary()`、`ref.hex()` | `ref.ID()` |

补充说明：
- `Ray::get_async`、`Ray::get_many_async`、`Ray::get_many_timeout_async` 与 `Ray::wait_async` 是 `async fn`，返回的 future 借用 `&self` 与输入引用，底层阻塞调用运行在 tokio blocking pool 上。`ObjectRef::get_async` / `get_timeout_async` / `get_value_async` / `get_value_timeout_async` 只借用 `&ObjectRef`（不借用 `&Ray`）。`get_async`、`get_value_async` 与 `get_many_async` 的默认超时是 300 秒，`wait_async` 必须显式传入 `Duration`。
- 集群模式下，`put` 与任务/actor 调用返回的 `ObjectRef` 持有一个 CoreWorker 本地引用（`Clone` 加一、`Drop` 减一）。通过 `ObjectRef::from(Vec<u8>)` 重建的句柄不增加本地引用，而 Python 的 `ray.ObjectRef(id_bytes)` 在 CoreWorker 活跃时默认增加本地引用（`skip_adding_local_ref=False`）；在两种语言中，仅凭 ID 字节都不会补齐 owner 信息。

## 远程任务

| 能力 | Rust（`rayrust`） | Python（`ray`） | C++ SDK（`ray::`） |
| --- | --- | --- | --- |
| 声明远程函数 | `#[rayrust::remote]` | `@ray.remote` | `RAY_REMOTE(fn)` |
| 同步提交 | `fn_remote(&ray, ...)` / `ray.task_call(name, args, is_ref, &TaskOptions::new())` | `fn.remote(...)` | `ray::Task(fn).Remote(...)` |
| 带选项同步提交 | `fn_remote_with_options(&ray, &opts, ...)` / `ray.task_call(..., &opts)` | `fn.options(...).remote(...)` | `ray::Task(fn).SetName(...).SetResource(...).Remote(...)` |
| 异步提交（`'static` future） | `fn_remote_async(&ray, ...).await` / `fn_remote_async_with_options(...)` / `ray.task_call_async(...)` | `fn.remote(...)` | 无 |
| 传入 `ObjectRef` 参数 | 直接向宏生成的调用函数传 `obj` 或 `&obj`（`TaskArg`），或给 `task_call` 传 `is_ref` 标志 | 直接传 `fn.remote(ref)` | 直接传 `.Remote(ref)` |
| 任务选项 | `TaskOptions`（`name`、`resource`/`resources`、`placement_group`、`node_affinity`*、`runtime_env`） | `fn.options(name=..., num_cpus=..., num_gpus=..., resources=..., scheduling_strategy=..., runtime_env=...)` | `TaskCaller::SetName` / `SetResource` / `SetPlacementGroup` / `SetNodeAffinitySchedulingStrategy`* / `SetRuntimeEnv` |
| 取消任务 | `ray.cancel(obj.id(), force_kill, recursive)` | `ray.cancel(ref, force=..., recursive=...)` | 公开 `<ray/api.h>` 未提供（`rayrust` 通过 `dlsym` 调用 `CoreWorker::CancelTask`） |

说明：异步任务提交入口（`fn_remote_async`、`fn_remote_async_with_options`、`Ray::task_call_async`）返回的 future 为 `'static`，不借用 `&Ray`，可直接放进 `JoinSet`。

## Actor

| 能力 | Rust（`rayrust`） | Python（`ray`） | C++ SDK（`ray::`） |
| --- | --- | --- | --- |
| 声明 Actor | `#[rayrust::actor]` 或 `#[rayrust::actor(concurrent)]` 标注带 `new(...) -> Self`（支持同步与 `async fn`）的固有 `impl` 块 | `@ray.remote class Foo:` | `RAY_REMOTE(Foo::FactoryCreate, &Foo::Method)` |
| 并发只读 / 异步 Actor 方法 | `#[rayrust::actor(concurrent)]` 用读写锁放开 `&self` 并发（要求 `T: Send + Sync + 'static`）；`#[rayrust::actor]` 与 `#[rayrust::actor(concurrent)]` 均支持 `async fn` 构造与成员方法（自动切换为 `tokio::sync::Mutex` / `RwLock`） | `async def` 异步 Actor 方法 / `max_concurrency` 并发执行 | C++ `max_concurrency` 线程并发（需自行同步） |
| Actor 池 | `ActorPool::new(&ray, actors)`（`submit`、`get_next*`、`get_next_unordered*`、`map*`、`map_unordered*`、`push`、`pop_idle`） | `ray.util.ActorPool(actors)` | 无 |
| 创建 Actor | `{type}_actor_create(&ray, &opts, ...)` / `ray.actor_create(...)` | `Foo.options(...).remote(...)` | `ray::Actor(Foo::FactoryCreate).Set...().Remote(...)` |
| 异步调用方法（`'static` future） | `{type}_{method}(&ray, &handle, ...).await` / `ray.actor_call_async(...)` | `actor.method.remote(...)` | 无 |
| 同步调用方法 | `{type}_{method}_sync(&ray, &handle, ...)` / `ray.actor_call(...)` | `actor.method.remote(...)` | `handle.Task(&Foo::Method).Remote(...)` |
| Actor 选项 | `ActorOptions`（`name`、`ray_namespace`、`resource`/`resources`、`max_restarts`、`max_concurrency`、`runtime_env`、`placement_group`、`node_affinity`*） | `Foo.options(name=..., namespace=..., num_cpus=..., num_gpus=..., resources=..., max_restarts=..., max_concurrency=..., runtime_env=..., scheduling_strategy=...)` | `ActorCreator::SetName` / `SetResource` / `SetMaxRestarts` / `SetMaxConcurrency` / `SetPlacementGroup` / `SetNodeAffinitySchedulingStrategy`* / `SetRuntimeEnv` |
| 按名查找 Actor | `ray.get_actor(name, namespace)`（不存在时返回 `Ok(None)`） | `ray.get_actor(name, namespace=...)`（不存在时抛出 `ValueError`） | `ray::GetActor<T>(name, namespace)` |
| 终止 Actor | `ray.kill_actor(&handle, no_restart)` | `ray.kill(actor, no_restart=...)` | `handle.Kill(no_restart)` |
| Actor 主动退出 | `rayrust::exit_actor()` | `ray.actor.exit_actor()` | `ray::ExitActor()` |
| 检查当前 Actor 是否重启过 | `ray.was_current_actor_restarted()` / `get_runtime_context().was_current_actor_restarted()` | `ray.get_runtime_context().was_current_actor_reconstructed` | `ray::WasCurrentActorRestarted()` |
| 序列化与还原句柄 | `handle.serialize()` / `ActorHandle::from_serialized(bytes)` | pickle 序列化 `ActorHandle` | `ray::ActorHandle<T>::FromBytes(bytes)`；底层为 `ray::internal::RayRuntime::SerializeActorHandle` / `DeserializeAndRegisterActorHandle` |

## 运行时上下文

`get_runtime_context()`（或 `ray.runtime_context()`）返回一个 `Copy` 句柄，它的方法查询调用进程与调用线程的运行时上下文。与 `Ray` 不同，它不需要句柄，远程函数与 Actor 可以在 worker 进程里直接调用；`ray_init` 之前与关闭之后，每个方法都返回 `RayError::Runtime`。

| 字段 | Rust（`RuntimeContext`） | Python（`ray.get_runtime_context()`） | C++ SDK（`ray::`） | 驱动进程 | 集群任务 / Actor | 本地模式 |
| --- | --- | --- | --- | --- | --- | --- |
| 作业 ID（8 位十六进制） | `get_job_id()` | `get_job_id()` | `WorkerContext::GetCurrentJobID()`（私有） | 本作业的 ID | 与驱动一致 | `01000000` |
| worker ID（56 位十六进制） | `get_worker_id()` | `get_worker_id()` | `WorkerContext::GetWorkerID()`（私有） | 驱动自己的 ID | 与驱动不同 | 本地 `WorkerContext` 的值 |
| 任务 ID（48 位十六进制） | `get_task_id()` | `get_task_id()` | `WorkerContext::GetCurrentTaskID()`（私有） | `None` | `Some(id)`，每个任务或 Actor 方法调用各不相同 | `None` |
| 任务名 | `get_task_name()` | `get_task_name()` | `TaskSpecification::GetName()`（私有） | `None` | `Some(name)`（注册名或 `TaskOptions::name`；Actor 创建任务名为 `<Actor 名>:<factory>`） | `None` |
| Actor ID（32 位十六进制） | `get_actor_id()` | `get_actor_id()` | `WorkerContext::GetCurrentActorID()`（私有） | `None` | Actor 内为 `Some(id)`，与驱动手里 `ActorHandle::id()` 一致；普通任务内为 `None` | `None` |
| Actor 名 | `get_actor_name()` | `get_actor_name()` | `CoreWorker::GetActorName()`（私有） | `None` | 命名 Actor 为 `Some(name)`，匿名 Actor 为 `Some("")`，普通任务为 `None` | `None` |
| Placement Group ID（36 位十六进制） | `get_placement_group_id()` | `get_placement_group_id()` | `WorkerContext::GetCurrentPlacementGroupId()`（私有） | `None` | 通过 `TaskOptions` / `ActorOptions` 绑定时为 `Some(id)`，否则为 `None` | `None` |
| 子任务是否捕获进 Placement Group | `should_capture_child_tasks_in_placement_group()` | `should_capture_child_tasks_in_placement_group` | `WorkerContext::ShouldCaptureChildTasksInPlacementGroup()`（私有） | `false` | 读取任务规格里的标志；C++ SDK 没有 `capture_child_tasks` 选项，经它创建的 Actor 同样读到 `false` | `false` |
| 当前 Actor 是否重启过 | `was_current_actor_restarted()` | `was_current_actor_reconstructed` | `ray::WasCurrentActorRestarted()` | `false` | `max_restarts > 0` 时重启后为 `true` | `false` |
| namespace | `namespace()` | `namespace` | `ray::GetNamespace()` | 作业 namespace | 与驱动一致 | 传给 `RayConfig::namespace` 的值 |
| 当前任务是否被取消 | `is_canceled()` | `is_canceled()` | `CoreWorker::IsTaskCanceled(const TaskID &)`（私有） | `Err(RayError::Runtime)` | 对该任务调用 `Ray::cancel` 之后为 `Ok(true)` | `Err(RayError::Runtime)` |
| 节点 ID（56 位十六进制）* | `get_node_id()` | `get_node_id()` | `RuntimeContext::GetCurrentNodeId()`（补丁 SDK） | `Some(id)` | `Some(id)` | `None` |
| 节点 IP 地址* | `get_node_ip_address()` | `ray.util.get_node_ip_address()` | `RuntimeContext::GetNodeIpAddress()`（补丁 SDK） | 节点 IP | 节点 IP | 本机节点 IP |
| 可见加速器资源 ID* | `get_accelerator_ids()` | `get_accelerator_ids()` | `RuntimeContext::GetAcceleratorIds()`（补丁 SDK） | 可见加速器映射 | 任务 / Actor 加速器映射 | 空映射 |

\* 标注 `*` 的条目依赖自建 `ray-cpp` 补丁 SDK（`PATCH_REV >= 4`）；在官方 PyPI SDK 上调用时返回 `RayError::Unsupported`。

线程与异步边界：`job_id`、`worker_id`、`actor_id`、`actor_name`、`namespace`、`node_id`、`node_ip_address` 与 `accelerator_ids` 属于进程级或可见设备环境字段，不依赖 `WorkerContext::GetCurrentTask()`。`task_id`、`task_name` 与 `is_canceled` 只在 Ray 派发任务的那条线程上有答案：在任务或 Actor 内部用 `std::thread::spawn` 或 `tokio::spawn` 派生出的线程里，`get_task_id()` 与 `get_task_name()` 返回 `None`，`is_canceled()` 返回 `Err(RayError::Runtime)`，不会读到 Ray 为未登记线程懒分配的随机任务 ID。在 `async fn` 任务或 Actor 方法内，任务标识在 `.await` 前后保持一致。

非补丁查询通过 `dlsym` 从 `libray_api.so` 解析 `WorkerContext`、`CoreWorker` 与 `TaskSpecification` 的成员函数。Ray 升级移除符号或更改符号名称时，ABI 守卫测试和依赖该符号的查询会报告缺失的符号名称。带 `*` 的查询直接调用补丁版 `ray-cpp` SDK 新增的 `RayRuntime` 公开虚函数。

## 跨语言调用（Python）

| 能力 | Rust（`rayrust`） | Python（`ray`） | C++ SDK（`ray::`） |
| --- | --- | --- | --- |
| 调用 Python 函数 | `ray.task_call_python(module, func, args, is_ref)` | `fn.remote(...)` | `ray::Task(ray::PyFunction<R>{module, func}).Remote(...)` |
| 带选项调用 Python 函数 | `ray.task_call_python_with_options(module, func, args, is_ref, &opts)` | `fn.options(...).remote(...)` | `ray::Task(ray::PyFunction<R>{module, func}).Set...().Remote(...)` |
| 创建 Python Actor | `ray.actor_create_python(module, class, args, &opts)` | `Cls.options(...).remote(...)` | `ray::Actor(ray::PyActorClass{module, class}).Remote(...)` |
| 调用 Python Actor 方法 | `ray.actor_call_python(actor_id, method, args, is_ref)` | `actor.method.remote(...)` | `handle.Task(ray::PyActorMethod<R>{method}).Remote(...)` |
| 准备跨语言参数与转换返回句柄类型 | 值参数：`serialize(&val)`（C 包装层自动封装 XLANG 头）；驱动写入的引用参数：`ray.put_xlang(&val)` 配 `obj.id()`；无类型返回值：`obj.cast::<T>()` | 自动处理 | 模板自动处理 |
| 解码未知结构的 Python 返回值 | `obj.get_value()` / `obj.get_value_async().await`（`rmpv::Value`） | Python 动态对象 | 无 |
| 处理 pickle5 载荷 | 匹配 `RayError::Pickle5Section { .. }`，改用 `obj.get_raw_bytes()` | Python 通过 cloudpickle/pickle5 自动解码 | 无 |

## Placement Group

| 能力 | Rust（`rayrust`） | Python（`ray`） | C++ SDK（`ray::`） |
| --- | --- | --- | --- |
| 创建 | `ray.placement_group_create(name, bundles_json, strategy)` | `ray.util.placement_group(bundles, strategy=..., name=...)` | `ray::CreatePlacementGroup(opts)` |
| 创建 detached* | `ray.placement_group_create_detached(name, bundles_json, strategy)` | `ray.util.placement_group(bundles, strategy=..., name=..., lifetime="detached")` | `ray::CreatePlacementGroup(opts)`（`opts.is_detached = true`，补丁 SDK） |
| 等待就绪 | `ray.placement_group_wait_ready(&id, timeout_secs)`（返回 `Result<bool, _>`） | `pg.wait(timeout_seconds=...)`（返回 `bool`；`ray.get(pg.ready(), timeout=...)` 超时会抛异常） | `pg.Wait(timeout_seconds)` |
| 移除 | `ray.placement_group_remove(&id)` | `ray.util.remove_placement_group(pg)` | `ray::RemovePlacementGroup(id)` |
| 列出全部 | `ray.placement_groups()` | `ray.util.placement_group_table()` | `ray::GetAllPlacementGroups()` |
| 按 ID 查询 | `ray.placement_group_by_id(&id)` | `ray.util.placement_group_table(pg)` | `ray::GetPlacementGroupById(id)` |
| 按名称查询 | `ray.placement_group_by_name(name)` | `ray.util.get_placement_group(name)` | `ray::GetPlacementGroup(name)` |

- `strategy` 整数编码与 `ray::PlacementStrategy` 一致：`0 = PACK`、`1 = SPREAD`、`2 = STRICT_PACK`、`3 = STRICT_SPREAD`。
- `PlacementGroupInfo::state` 与 `ray::PlacementGroupState` 一致：`0 = PENDING`、`1 = PREPARED`、`2 = CREATED`、`3 = REMOVED`、`4 = RESCHEDULING`、`-1 = UNRECOGNIZED`。
- `PlacementGroupInfo::is_detached` 在补丁版 `ray-cpp` SDK（`PATCH_REV >= 4`）上返回 `Some(bool)`，在官方 PyPI SDK 上返回 `None`。在官方 PyPI SDK 上调用 `placement_group_create_detached` 返回 `RayError::Unsupported`。

## 指标（Metrics）

| 能力 | Rust（`rayrust`） | Python（`ray.util.metrics`） | C++ SDK（`<ray/api/metric.h>`） |
| --- | --- | --- | --- |
| Gauge | `Gauge::new(...)`、`gauge.set(v, tags)` / `record` | `Gauge(...)`、`gauge.set(v, tags)` | `ray::Gauge`、`Set` / `Record` |
| Counter | `Counter::new(...)`、`counter.inc(v, tags)` / `record` | `Counter(...)`、`counter.inc(v, tags)` | `ray::Counter`、`Inc` / `Record` |
| Histogram | `Histogram::new(..., boundaries, tags)`、`hist.observe(v, tags)` / `record` | `Histogram(..., boundaries=...)`、`hist.observe(v, tags)` | `ray::Histogram`、`Observe` / `Record` |
| Sum | `Sum::new(...)`、`sum.record(v, tags)` | 无 | `ray::Sum`、`Record` |

说明：上游 C++ SDK 的 `ProcessHelper::RayStart` 把 `CoreWorkerOptions::metrics_agent_port` 固定设为 `-1`，进程内可以正常注册与聚合视图，但无法通过 gRPC 连接到节点的 metrics agent 导出。

## 错误类型映射

| Rust（`RayError`） | C 包装层（`ErrorKind`） | C++ SDK / Rust 来源 | Python 对应异常 |
| --- | --- | --- | --- |
| `RayError::Task` | `ErrorKind::Task` | `RayTaskException` | `ray.exceptions.RayTaskError` |
| `RayError::Actor` | `ErrorKind::Actor` | `RayActorException` | `ray.exceptions.RayActorError` |
| `RayError::Worker` | `ErrorKind::Worker` | `RayWorkerException` | `ray.exceptions.WorkerCrashedError` |
| `RayError::Timeout` | `ErrorKind::Timeout` | `RayTimeoutException` | `ray.exceptions.GetTimeoutError` |
| `RayError::Unreconstructable` | `ErrorKind::Unreconstructable` | `UnreconstructableException` | `ray.exceptions.ObjectLostError` / `ObjectReconstructionFailedError` |
| `RayError::Ray` | `ErrorKind::Ray` | `RayException` 基类（例如 `ObjectUnknownOwner`、空函数名） | `ray.exceptions.RayError` |
| `RayError::Unclassified` | `ErrorKind::Unclassified`（零长度）或 Rust 解码层（非空） | 两个来源：(1) 零长度错误对象由 C 包装层标记为 `ErrorKind::Unclassified`；(2) 非空且 C++ SDK 未归类的错误载荷由 Rust 层 `error_payload::extract` 在 msgpack 解码前识别 | `RaySystemError`、`TaskCancelledError`、`RuntimeEnvSetupError` 等 |
| `RayError::Ffi` | `ErrorKind::Generic` | C 包装层前置校验失败或 `std::exception` | `ValueError` / `TypeError` |
| `RayError::Runtime` | `ErrorKind::Runtime` | 运行时正在关闭、引用属于已关闭的运行时、在 worker 进程内尝试初始化、配置冲突、SDK 补丁修订号错配 | `RuntimeError` |
| `RayError::Unsupported` | `ErrorKind::Unsupported` | 在官方 PyPI SDK 上调用需要补丁 SDK（`PATCH_REV >= 4`）的能力 | `NotImplementedError` |
| `RayError::ObjectNotFound` | 无 | `RayError` 上保留的公开变体，当前无入口返回该变体 | 无 |
| `RayError::Pickle5Section` | 无 | Rust XLANG 解码器检测到尾部 pickle5 段 | Python 由 pickle5 自动处理 |
| `RayError::Serialization` / `MsgpackEncode` / `MsgpackDecode` | 无 | Rust 序列化与反序列化层 | 序列化错误 |
| `RayError::NullByte` / `Utf8` | 无 | Rust FFI 字符串边界 | 无 |

## 语义差异与边界约束

1. **任务与 Actor 的默认资源**：
   - 集群模式下任务默认申请 `CPU: 1.0`，与 Python `@ray.remote` 一致；需要 0 CPU 时显式写 `.resource("CPU", 0.0)`。只指定其他资源时会自动合并 `CPU: 1.0`。
   - Python 无选项 Actor 包含三项不同的 CPU 设定：生命周期预留 `0` CPU、创建放置需要 `1` CPU、方法调用默认 `1` CPU。由于 C++ SDK 的 `ActorCreationOptions` 没有方法级 CPU 字段，`rayrust` 对未设置 `resources` 的 Actor 生命周期预留 `0` CPU，方法调用也不预留 CPU。指定了 `memory` 和 `object_store_memory` 以外的资源且未指定 `CPU` 时，会合并 `CPU: 1.0`（可用 `.resource("CPU", 0.0)` 显式设为 0）。
2. **资源数量校验**：
   - **Rust（`check_resource_value`）**：资源值必须为有限数、非负数；乘以 `10000` 截断后变成 `0` 的非零值（`0 < value < 0.0001`）会被拒绝（像 `CPU: 1.23456` 这类不缩成 0 的小数可以通过前置校验）。单位实例资源（`GPU`、`neuron_cores`、`TPU`、`NPU`、`HPU`、`RBLN`、`FURIOSA`）在数值 `>= 1.0` 时必须为整数；`TPU` 另外只接受 `1`、`2`、`4`、`8`（因此 `TPU: 0.5` 被拒绝，而 `GPU: 0.5` 允许用于共享 GPU）。
   - **Python（Ray 2.56.1）**：同样按 `10000` 缩放截断规则并在 `prepare_resources` 中要求单位实例资源 `>= 1.0` 时为整数、且拒绝 `{1, 2, 4, 8}` 之外的 `TPU`；此外 Python 侧的 `HPU`、`RBLN`、`neuron_cores`、`NPU`、`FURIOSA` accelerator manager 对小于 `1.0` 的小数也会拒绝（例如 `HPU: 0.5` 可通过 Rust 前置校验，但会被 Python `HPUAcceleratorManager` 拒绝）。
   - **C++ SDK（`CheckTaskOptions`）**：对全部资源名（包含 `CPU`）统一要求大于 `1.0` 时为整数，同时拒绝零资源量（包含 `CPU: 0.0`）与空资源名。
   - **Placement group 的 `bundles_json`**：Python `_validate_bundles`、C++ SDK 与 `rayrust` 均不对 bundle 数值做整数校验。
3. **批量 `get_many*` 行为**：
   - 上游批量 `Get` 在包含异常对象的混合批次上会解引用空 `RayObject` 指针触发崩溃。`rayrust` 先按去重 ID 执行一次 `Wait`，再对每个就绪元素单独执行 `Get`。如果批次级 `Wait` 本身失败（例如某个缺少 owner 的 28 字节 ID 触发 `ObjectUnknownOwner`），调用会直接返回该错误且不带元素下标；`Wait` 成功后，逐项读取阶段会等到全部元素就绪或超时，再按输入顺序返回首个错误，不返回部分结果。
4. **进入 C++ SDK 前的输入校验**：
   - 二进制 ID 长度（`ObjectID` 28 字节、`ActorID` 16 字节、`PlacementGroupID` 18 字节）、`ActorOptions` 范围（`max_restarts >= -1`、`max_concurrency >= 1`）、`ActorHandle::from_serialized` 的 protobuf 结构与非 nil ID、`RayConfig::address` 格式、`ray_wait` 边界与去重检查、以及字符串内部 NUL 字节，都会在进入 C++ SDK 前拦截，避免触发 `RAY_CHECK` 终止进程（默认返回 `RayError::Ffi`，其中 `register_member_function` 对内部 NUL 字节返回 `RayError::NullByte`）。
5. **`#[rayrust::actor]` 的并发与异步锁模型**：
   - 默认 `#[rayrust::actor]` 将仅含同步实例方法的 Actor 装在 `Arc<std::sync::Mutex<T>>`（要求 `T: Send + 'static`），即便 `ActorOptions::max_concurrency(n)` 设为大于 1，`&self` 与 `&mut self` 方法也在互斥锁上串行执行（无 `self` 的关联函数可并发）。含 `async fn` 实例方法时切换为 `Arc<tokio::sync::Mutex<T>>`（仍仅要求 `T: Send + 'static`）。
   - 使用 `#[rayrust::actor(concurrent)]` 时（要求 `T: Send + Sync + 'static`），同步 Actor 使用 `Arc<std::sync::RwLock<T>>`，含 `async fn` 实例方法时使用 `Arc<tokio::sync::RwLock<T>>`：`&self` 方法持读锁并发执行，`&mut self` 方法持写锁独占执行。
   - 本地模式下，直接在 Tokio 执行器线程上同步调用 Actor（`*_sync` / `Ray::actor_call`）时，上述四类锁在争用时均直接返回错误，避免阻塞执行器线程；应改用生成的异步调用器（`{type}_{method}(...).await`），或在 `tokio::task::spawn_blocking` 中套 `rayrust::with_blocking_context`。本地模式 `async fn` Actor 方法内部派生会发起嵌套 Actor 调用的子任务时，使用 `rayrust::spawn_in_actor_context` 传播当前 Actor 锁与回调上下文。
6. **Rust 任务交回 `ObjectRef` ID 的限制**：
   - C++ `TaskExecutor` 返回对象时传入空的嵌套引用表，因此 Rust 任务交回的 ID 字节不会向驱动端传递 owner 信息。如果驱动端 CoreWorker 已知该对象的 owner（例如驱动仍持有原 `ObjectRef`），读取交回的 ID 仍能成功；集群模式下仅当读取方 CoreWorker 缺少 owner 记录时才会返回 `RayError::Ray`（`ObjectUnknownOwner`）。需要共享对象时在驱动端 `put`，或直接返回值本身。
7. **本地模式差异**：
   - 上游本地提交器会忽略 `TaskOptions` 的 `name`、`resources`、`runtime_env`；传入 `placement_group_id` 会返回 `RayError::Ffi`，传入 `node_affinity` 在补丁 SDK 上返回 `RayError::Ray`，在官方 PyPI SDK 上返回 `RayError::Unsupported`。
   - 本地模式通过每个 Actor 独立的信号量在顶层调用上执行 `ActorOptions::max_concurrency` 并发限流；来自活跃本地回调或 Actor 方法内部的嵌套调用会绕过该信号量，防止重入互锁。
   - 本地模式下 `placement_group_wait_ready`、`placement_groups`、`placement_group_by_id`、`placement_group_by_name`、`ActorHandle::serialize`、`ActorHandle::from_serialized`、`kill_actor`、`cancel`、`put_xlang`、`actor_create_python` 与 `actor_call_python` 均返回 `RayError::Ffi`。
   - `task_call_python` 与 `task_call_python_with_options` 在本地模式下若函数名与已注册的 Rust 函数冲突会拒绝提交；其余有效输入仍可能交给本地 C++ 提交器，Python 函数不会执行（读取结果会在解码阶段失败，例如返回 `RayError::Serialization`）。
   - `exit_actor()` 在本地模式下为空操作。
   - 本地模式（无 CoreWorker）与 worker 进程内不更新 CoreWorker 本地引用计数。

## 当前未提供的能力

以下 Ray Python 或 C++ SDK 能力尚未在 `rayrust` 中暴露：
- Java 跨语言调用（`JavaFunction`、`JavaActorClass`、`JavaActorMethod`）
- 流式生成器（`yield` 任务 / `ObjectRefGenerator`），以及 Ray Data、Ray Train、Ray Tune、Ray Serve
- placement group 与 `NodeAffinitySchedulingStrategy` 之外的自定义调度策略、任务自动重试（`max_retries` / `retry_exceptions`），以及 Actor 的 `max_task_retries` / `max_pending_calls`
- 上表之外的运行时上下文字段（`get_temp_dir`、`get_session_name`、`get_assigned_resources`、`get_node_labels`、`get_runtime_env_string`、`current_actor`、`gcs_address`、`get_task_function_name`）
- 读取 Python 返回对象内部的嵌套 `ObjectRef`（`RayObject::GetNestedRefs` 未在公开 C++ SDK 头文件中暴露）
