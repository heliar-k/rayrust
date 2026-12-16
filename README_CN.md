# rayrust

[English](README.md) | [中文](README_CN.md)

Ray 的 Rust SDK —— 通过 FFI 封装 Ray C++ SDK，提供地道的 Rust API 来使用 Ray 的核心分布式原语：对象存储、远程任务、Actor、Placement Group 和跨语言调用。

## 特性

| 特性 | 本地模式 | 集群模式 |
|---|:---:|:---:|
| `Ray::connect` / `Ray::local` / `drop`（RAII 生命周期管理；`Ray::local()` 为本地模式快捷入口） | ✅ | ✅ |
| `put` / `get` / `wait` | ✅ | ✅ |
| `get_many` / `get_many_timeout`（批量获取，可带期限；一次 `Wait` 加逐元素 `Get`，见 #41） | ✅ | ✅ |
| `get_many_async` / `get_many_timeout_async` / `wait_async`（批量获取与 `Wait` 跑在 tokio blocking pool 上） | ✅ | ✅ |
| `#[remote]` 同步任务 | ✅ | ✅ |
| `#[remote]` 异步任务（持久化 runtime） | ✅ | ✅ |
| `#[actor]` / `#[actor(concurrent)]` 宏（自动生成 factory + 同步/`async fn` 方法，可选读写锁并发 `&self`） | ✅ | ✅ |
| `ActorPool`（同步 `submit`，以及同步/异步 `get_next*`/`get_next_unordered*`/`map*`/`map_unordered*`） | ✅ | ✅ |
| `actor_call_async`（非阻塞） | ✅ | ✅ |
| `get_async`（带期限的 `Get` 跑在 tokio blocking pool 上） | ✅ | ✅ |
| Python 任务（跨语言，复杂类型） | ✅ | ✅ |
| Python Actor（跨语言；本地模式拒绝创建（#68）与调用（#59）） | ❌ | ✅ |
| 资源调度（`TaskOptions` / `ActorOptions` builder；`node_affinity` / `NodeAffinitySchedulingStrategy` 需补丁 SDK `PATCH_REV >= 4` 与集群模式） | ✅ | ✅ |
| `ActorOptions`：name、ray_namespace、max_restarts、max_concurrency、runtime_env、placement_group、node_affinity（补丁 SDK） | ✅ | ✅ |
| `ActorLifetime::Detached`（detached actor） | ✅ | ✅ |
| `RayConfig.namespace`（job 级命名空间） | ✅ | ✅ |
| PlacementGroup（`create` / `remove` 在两种模式下可用；`wait_ready`、`placement_groups`、`by_id`、`by_name` 以及 `TaskOptions`/`ActorOptions` 绑定需集群模式；`placement_group_create_detached` 与 `PlacementGroupInfo.is_detached` 需补丁 SDK `PATCH_REV >= 4`） | ✅ | ✅ |
| `get_actor`（命名 actor，跨 namespace） | ✅ | ✅ |
| `cancel`（任务取消；本地模式没有取消路径，返回错误，见 #58） | ❌ | ✅ |
| `kill_actor`（本地模式返回错误，actor 随进程结束，见 #53） | ❌ | ✅ |
| XLANG header 自动检测（兼容 Ray 2.56.1+） | ✅ | ✅ |
| `rmpv::Value` 动态反序列化 | ✅ | ✅ |
| `put_xlang`（集群模式经 `CoreWorker::Put` 写入 9 字节 XLANG 头与 `XLANG` metadata；本地模式无 `CoreWorker` 与 Python 执行器，返回错误，见 #21） | ❌ | ✅ |
| `ActorHandle::serialize()` / `ActorHandle::from_serialized()`（跨进程交接 actor 句柄；本地模式无 `CoreWorker`，返回 `RayError::Ffi`） | ❌ | ✅ |
| `exit_actor()` / `ray.was_current_actor_restarted()`（actor 方法内的生命周期辅助接口；本地模式下 `exit_actor()` 为空操作且 `was_current_actor_restarted()` 始终返回 `false`） | ✅ | ✅ |
| `RuntimeContext`（`get_runtime_context()` / `ray.runtime_context()`：作业、worker、任务、actor 与 placement group 的标识、`is_canceled()`，以及补丁 SDK `PATCH_REV >= 4` 提供的 `get_node_id()`、`get_node_ip_address()`、`get_accelerator_ids()`；远程任务与 actor 内部无需 `Ray` 句柄即可调用；任务级字段在驱动与派生线程上返回 `None`） | ✅ | ✅ |
| 指标 API（基于 `libray_api.so` 的 `Gauge`、`Counter`、`Histogram`、`Sum`；本地模式空操作返回；上游将 `metrics_agent_port` 固定为 `-1`，仅在进程内注册与聚合） | ✅ | ✅ |
| `ray_last_error_bytes()`（带长度的线程局部错误字节；Rust 提取格式化异常文本，失败时按 UTF-8 lossy 回退） | ✅ | ✅ |

## 快速开始

### 前置条件

通过预先安装的 `ray[cpp]`、`RAY_CPP_DIR` 环境变量或显式开启 PyPI 下载（`RAYRUST_DOWNLOAD=1`）提供 Ray C++ SDK：

```bash
git clone https://github.com/heliar-k/rayrust.git
cd rayrust
RAYRUST_DOWNLOAD=1 cargo build --release -p rayrust-example-worker
```

设置 `RAYRUST_DOWNLOAD=1` 时，首次构建从 PyPI 下载 `ray-cpp` wheel、校验 SHA-256 摘要并解压 C++ SDK 到 `~/.cache/rayrust/`；后续构建直接复用缓存，无需继续设置 `RAYRUST_DOWNLOAD=1`。

使用预先安装的 Ray C++ SDK（如 `pip install ray[cpp]`）或自建补丁版 `ray-cpp` 归档（`PATCH_REV >= 4`）：

```bash
export RAY_CPP_DIR=/path/to/ray/cpp
```

`rayrust` 同时支持官方 PyPI SDK 与补丁版 `ray-cpp` SDK（`PATCH_REV >= 4`）。在官方 PyPI SDK 上调用补丁专属能力（`RuntimeContext::get_node_id`、`get_node_ip_address`、`get_accelerator_ids`、`Ray::placement_group_create_detached`、`NodeAffinitySchedulingStrategy`）会返回 `RayError::Unsupported`。`rayrust` 在编译期与运行期均执行补丁修订号握手（`Ray::sdk_patch_rev()` / `Ray::loaded_sdk_patch_rev()`），跨轨道混用 `libray_api.so` 时返回 `RayError::Runtime`；部署步骤见[集群配置](docs/cluster-setup_CN.md)与 [ADR-0001](docs/adr/0001-dual-track-ray-cpp-sdk-and-patch-abi-handshake.md)。

### 本地模式运行（无需集群）

```bash
cargo run --example hello_ray
```

### 集群模式运行

```bash
export PYTHONPATH="$(pwd)/tests/python"  # 跨语言 Python 示例需在 ray start 前设置
export RAY_ADDRESS='<head节点IP>:6379'
export RAY_NODE_IP='<本机IP>'
export RAY_WORKER_SO="$(pwd)/target/release/librayrust_worker.so"

cargo run --example full_test
```

在 Linux 上，构建过程会把 SDK 的 `lib` 目录写进本仓库构建出的二进制、测试与 worker `.so` 的 RPATH，`cargo test` 与 `cargo run --example ...` 可直接使用；`LD_LIBRARY_PATH` 仅在构建完成后移动了 SDK 目录时才需要。把自己的 crate 依赖 `rayrust` 时不会继承这些条目：需要在自身构建配置里加链接参数，或在运行它的时候设置 `LD_LIBRARY_PATH`。

## 使用方式

### 远程任务（`#[remote]`）

支持同步和 `async fn`。异步函数使用持久化全局 tokio runtime（创建一次，复用调用）。

```rust
use rayrust::prelude::*;

#[rayrust::remote]
fn add(a: i32, b: i32) -> i32 { a + b }

#[rayrust::remote]
async fn fetch(url: String) -> Vec<u8> { /* ... */ }

#[tokio::main]
async fn main() -> Result<(), RayError> {
    let ray = Ray::connect(&RayConfig::new("127.0.0.1:6379"))?;

    // 异步获取：一次带期限的 Get 跑在 tokio blocking pool 上，tokio 线程不被占用
    let r = add_remote(&ray, 1, 2)?;
    let v: i32 = r.get_async().await?;
    println!("add(1, 2) = {}", v);

    // 异步提交（并发）
    let r = add_remote_async(&ray, 10, 20).await?;
    let v: i32 = r.get_async().await?;

    drop(ray);
    Ok(())
}
```

### 引用参数

引用可以顶替一个值参数：传 `ObjectRef<T>`（句柄转移进调用）或 `&ObjectRef<T>`（调用方保留句柄，调用器克隆一份），驱动不必先 `get`。集群模式下 core worker 把对象的值投递给工人，本地模式下 C 包装层在提交前取成值。生成的调用器自己持有一份引用直到提交的 FFI 调用返回，所以异步 future 轮询之前 drop 掉自己的句柄是安全的。

```rust
let a = ray.put(&40i32)?;
let sum: ObjectRef<i32> = add_remote(&ray, 2, &a)?;  // 等价于 add_remote(&ray, 2, 40)
let v: i32 = sum.get_async().await?;                 // 42
```

宏生成的调用器都返回 `Result`：参数序列化错误与提交错误都回到调用方，不变成 panic。actor 方法的引用参数写法相同（`counter_increment(&ray, &handle, &a)`）。

`ObjectRef` 参数的两条限制（详见 `rayrust::TaskArg` 文档）：

- **Rust 与 Python 引用区分**：Rust 任务与 actor 只接收 `Ray::put` 等非跨语言引用（C++ 工人不剥离 9 字节 XLANG 头，`TaskArg` 会将 `Ray::put_xlang` 句柄拒绝为 `RayError::Serialization`）；集群模式下向 Python 任务或 actor 按引用传参须使用 `Ray::put_xlang` 写入 `XLANG` metadata（`Ray::put` 不写 metadata，Python 侧会拒绝）。
- **Rust 任务不能交回可用引用**：Rust 任务交回的 id 不附带嵌套引用，驱动侧也没有这个 id 的 owner 路径，因此读取该 id 会得到 `ObjectUnknownOwner`，对象活着也一样。

### Actor（`#[actor]` 宏）

`#[rayrust::actor]` 宏自动生成 factory callback、成员函数 callback、`#[ctor]` 注册和便捷调用函数：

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

    // 通过宏生成的带类型调用函数创建 Actor 并异步调用方法
    let handle = counter_actor_create(&ray, &ActorOptions::new(), 100)?;
    let r = counter_increment(&ray, &handle, 5).await?;
    let v: i64 = r.get_async().await?; // 105

    // 同时生成同步调用函数（`counter_get_sync`）
    let r = counter_get_sync(&ray, &handle)?;
    let v: i64 = r.get_async().await?; // 105

    ray.kill_actor(&handle, true)?;
    drop(ray);
    Ok(())
}
```

`#[rayrust::actor]` 还支持两种实例方法能力：

- **`async fn` 方法。** `new` 与实例方法都可以写成 `async fn`。只要有一个实例方法是 `async`，Actor 状态就从 `std::sync::Mutex` 换成 `tokio::sync::Mutex`，锁可以跨 `.await` 持有；同一个 `impl` 块里的同步方法使用同一把锁。
- **`#[rayrust::actor(concurrent)]`。** 状态换成读写锁（`std::sync::RwLock`；有 `async` 实例方法时用 `tokio::sync::RwLock`），并给 `T` 加上 `Sync` 约束：`&self` 方法持读锁并发执行，并发上限由 `ActorOptions::max_concurrency` 决定；`&mut self` 方法持写锁独占执行。

两种形式生成的调用函数与默认模式一致：`{type}_{method}(&ray, &handle, 参数...)` 返回 future，`{type}_{method}_sync(...)` 同步提交。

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

本地模式下调用 Actor 的注意事项：

- 直接在 Tokio 执行器线程上通过同步调用器（`{type}_{method}_sync` 或 `Ray::actor_call`）调用 Actor 方法时，无论底层锁是 `std::sync` 还是 `tokio::sync`、也无论目标方法是同步还是 `async fn`，只要遇到锁争用都会返回带方法名的错误，避免阻塞执行器线程。优先改用生成的异步调用器（`{type}_{method}(&ray, &handle, ...).await`），或把同步调用放进 `tokio::task::spawn_blocking` 并在闭包内套一层 `rayrust::with_blocking_context`。
- 在 `async fn` Actor 方法内派生会发起嵌套 Actor 调用的 Tokio 子任务时，使用 `rayrust::spawn_in_actor_context` 让子任务继承当前的 Actor 锁与回调上下文。

### Actor 池

`ActorPool` 对应 Python 的 `ray.util.ActorPool`。池里每个 Actor 同一时刻最多跑一个任务：`submit` 遇到空闲 Actor 立即派发，全部 Actor 忙碌时按 FIFO 排队。

```rust
let actors = vec![
    counter_actor_create(&ray, &ActorOptions::new(), 0)?,
    counter_actor_create(&ray, &ActorOptions::new(), 0)?,
];
let mut pool: ActorPool<'_, i64> = ActorPool::new(&ray, actors);

// 按提交顺序取回一个结果
pool.submit(|actor| counter_increment_sync(&ray, actor, 1))?;
let first = pool.get_next(None)?;

// 带反压的 map：每个 Actor 同时只跑一个任务，结果按输入顺序返回
let ordered = pool.map(vec![1i64, 2, 3, 4, 5], |actor, n| {
    counter_increment_sync(&ray, actor, n)
})?;
```

- **超时与变体**：`get_next` / `get_next_unordered` 的超时参数是毫秒，与 `Ray::wait` 一致（`None` 与 `Some(-1)` 表示一直等）；`get_next_async` / `get_next_unordered_async` 接收 `Option<Duration>`；`map_async` / `map_unordered_async` 是 `map` / `map_unordered` 的异步版本。
- **顺序与退役**：`get_next*` 按提交顺序返回，`get_next_unordered*` 返回 `Ray::wait` 报告已就绪的任意一个；拿到结果时退役该条目并把 Actor 还给空闲队列，超时则任务继续在途。
- **成员管理与 `Send`**：池成员变更与状态查询用 `push`、`pop_idle`、`has_free`、`has_next`、`idle_count`、`in_flight_count`、`pending_count`、`len`、`is_empty`、`into_actors`。池类型不是 `Send`，因为排队的提交闭包没有 `Send` 约束。

### 跨语言调用（Python）

Rust ↔ Python，自动处理 XLANG header，支持复杂类型（需通过 `PYTHONPATH` 或 `runtime_env` 确保 worker 能导入目标 Python 模块，例如 `tests/python/rayrust_test.py`）：

```rust
// Python → Rust: list、dict、nested、None、混合类型
let obj = ray.task_call_python("my_module", "return_list", &[], &[])?;
let val: Vec<i64> = obj.cast().get_async().await?; // [1, 2, 3, 4, 5]

// 动态类型（返回类型未知时）
let obj = ray.task_call_python("my_module", "complex_func", &[], &[])?;
let val = obj.get_value_async().await?; // rmpv::Value

// Rust → Python: 发送复杂参数、带选项调用或传递 XLANG ObjectRef
let arg = serialize(&vec![1i64, 2, 3])?;
let obj = ray.task_call_python_with_options(
    "my_module", "echo_list", &[&arg], &[], &TaskOptions::new().resource("CPU", 0.0),
)?;
let xlang_ref = ray.put_xlang(&42i32)?;
let obj = ray.task_call_python("my_module", "echo", &[xlang_ref.id()], &[true])?;

// Python Actor（集群模式）
let init_arg = serialize(&10i64)?;
let py_actor = ray.actor_create_python("my_module", "Counter", &[&init_arg], &ActorOptions::new())?;
let step = serialize(&5i64)?;
let res = ray.actor_call_python(py_actor.id(), "increment", &[&step], &[])?;
let count: i64 = res.cast().get_async().await?; // 15
```

### 资源调度

为 task 和 actor 请求 CPU/GPU 资源：

```rust
// 带 GPU 的 task
let obj = ray.task_call(
    "train_model", &args, &[], &TaskOptions::new().resource("GPU", 1.0).resource("CPU", 4.0)
)?;

// 带资源的 actor
let handle = ray.actor_create(
    "gpu_actor_factory", &args, &ActorOptions::new().resource("GPU", 1.0)
)?;
```

集群模式下每个任务默认请求 1 个 CPU（与 Python 的 `@ray.remote` 默认行为一致），因此 `--num-cpus` 会限制同时运行的任务数量。如果任务只需要等待或执行 I/O、不希望占用 CPU 槽位，可以通过 `.resource("CPU", 0.0)` 显式清零。仅指定其他资源而未设置 `CPU` 键时，默认值 `1.0` 仍会被合并进去，任务依旧请求 1 个 CPU。这一规则适用于两个接收 `TaskOptions` 的任务入口：`Ray::task_call` 与 `Ray::task_call_python_with_options` 都可以借此将 CPU 设为 0，而无选项入口 `Ray::task_call_python` 始终沿用 1 个 CPU 的默认值。本地模式会忽略全部资源需求，上述规则仅在集群模式生效。

Actor 在 C++ SDK 支持范围内遵循 Ray 的两套默认预设：未指定 `resources` 时，Actor 在整个生命周期内不预留 CPU（与 Python 无选项 Actor 一致；由于 `ActorCreationOptions` 不提供方法级 CPU 字段，方法调用本身也不占用 CPU）。一旦指定了除 `memory` 和 `object_store_memory` 之外的任何资源，就会默认同时为 Actor 的生命周期预留 1 个 CPU；调用 `.resource("CPU", 0.0)` 可显式取消该默认预留，仅指定 `memory` 或 `object_store_memory` 时同样保持为 0 CPU。

### Placement Group 与节点亲和性

跨节点预留资源 bundle，并将任务或 Actor 绑定到指定 bundle 下标（`strategy`：`0=PACK`、`1=SPREAD`、`2=STRICT_PACK`、`3=STRICT_SPREAD`）：

```rust
let pg_id = ray.placement_group_create("my_pg", r#"[{"CPU":1},{"CPU":1}]"#, 0)?;
let ready = ray.placement_group_wait_ready(&pg_id, 30)?;

let task_opts = TaskOptions::new().placement_group(pg_id.clone(), 0);
let actor_opts = ActorOptions::new().placement_group(pg_id.clone(), 1);

let info = ray.placement_group_by_name("my_pg")?;
let all = ray.placement_groups()?;
ray.placement_group_remove(&pg_id)?;

// 补丁版 ray-cpp SDK（PATCH_REV >= 4）：detached placement group 与节点亲和性调度
let detached_pg = ray.placement_group_create_detached("shared_pg", r#"[{"CPU":1}]"#, 0)?;
let node_id = ray.runtime_context().get_node_id()?.expect("cluster node id");
let affinity_opts = TaskOptions::new().node_affinity(node_id, false);
```

### 对象存储

```rust
let obj = ray.put(&42i32)?;
let val: i32 = ray.get(&obj)?;

// 异步 put/get（支持超时）
let obj = ray.put_async(42i32).await?;
let val: i32 = obj.get_async().await?;
let val: i32 = obj.get_timeout_async(std::time::Duration::from_secs(5)).await?;

// 批量获取
let vals = ray.get_many(&[obj1, obj2, obj3])?;

// 等待就绪
let (ready, unready) = ray.wait(&[obj1, obj2], 2, 5000)?;

// 读取原始字节（Python 返回 pickle5 载荷触发 RayError::Pickle5Section 时使用）
let raw: Vec<u8> = obj.get_raw_bytes()?;
```

`get_many*` 先按去重后的 ID 调用一次 `Wait`，再对每个就绪元素执行一次单对象 `Get`（最多每个输入槽位一次）：上游 C++ SDK 的批量 `Get` 在含有异常对象的混合批次中会留下空 `RayObject` 指针并在 `NativeObjectStore::GetRaw` 中直接解引用触发段错误（见 #41）。这次 `Wait` 不会因为批次里已有失败对象而提前返回，所以含多个元素的批次会等到全部就绪或期限到期：无期限的 `get_many` 会阻塞到每个元素就绪，带期限的入口在期限到期后才报告首个失败元素。

集群模式（core worker 已初始化）下，`put` 与任务、actor 调用返回的 `ObjectRef` 为它的 id 持有一个 Ray 本地引用：`Clone` 加一个、`Drop` 减一个，只要还有这样的引用活着对象就活着，最后一个被 drop 之后对象可能被释放。本地模式与 Ray 工人进程不参与引用计数，在那里 drop 引用不会释放任何东西。从 id 字节重建的引用（`ObjectRef::from(id_bytes)`）不持有引用：对象能不能活到你读它的时候取决于别处是否还有引用，读取时用 `get_timeout`。

### 指标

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

指标句柄可在 `Ray::connect` 之前或任务与 actor 内部构造，并可跨越运行时关闭与重建周期复用。录制调用在参数校验之后受活跃运行时的关闭拦截保护：本地模式不启动 `CoreWorker` 且作为空操作返回 `Ok(())`，集群模式受上游 `ProcessHelper::RayStart` 将 `CoreWorkerOptions::metrics_agent_port` 固定设为 `-1` 的限制只在进程内完成注册与聚合。

### 运行时上下文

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

`RuntimeContext` 不需要 `Ray` 句柄，远程函数与 actor 可以在 worker 进程里直接调用。进程级与设备环境字段（`get_job_id`、`get_worker_id`、`get_actor_id`、`get_actor_name`、`namespace`，以及补丁 SDK `PATCH_REV >= 4` 提供的 `get_node_id`、`get_node_ip_address`、`get_accelerator_ids`）不依赖 `WorkerContext::GetCurrentTask()`；线程级字段（`get_task_id`、`get_task_name`、`is_canceled`）只在 Ray 派发任务的那条线程上有答案，在用 `std::thread::spawn` 或 `tokio::spawn` 启动的线程上返回 `None` / `RayError::Runtime`。`Ray::connect` 之前与关闭之后，每个方法都返回 `RayError::Runtime`（三个补丁查询在官方 PyPI SDK 上返回 `RayError::Unsupported`）。`docs/api-comparison_CN.md` 逐项列出每个字段在驱动、集群任务与 actor、本地模式下的取值。

## 示例

| 示例 | 描述 |
|---|---|
| `hello_ray` | 基本的 put/get/init |
| `full_test` | 全功能测试（task、actor、xlang、placement group） |
| `async_demo` | tokio 并发异步任务 |
| `xlang_complex` | 跨语言复杂类型（11 项测试） |
| `actor_e2e` | Rust actor 端到端测试（`#[actor]` 宏） |
| `raybench` | SDK 调度开销与任务函数体基准测试（配对 `tests/python/pybench.py`） |

`crates/rayrust/examples/` 下其余 `*_test` 二进制为独立的集成与回归测试驱动（其中多项接受 `local` 或 `cluster` 等模式参数，详见各文件头注释及 `.github/workflows/ci.yml`），与 `crates/rayrust/tests/` 下的集成测试及单元测试共同组成测试集（通过 `cargo test` 与 `cargo test --doc` 运行）。跨语言示例与测试从 `tests/python/rayrust_test.py` 加载 Python 辅助函数与 Actor（需配置 `PYTHONPATH="$(pwd)/tests/python"`）。

## 进阶文档

| 文档 | 内容 |
|---|---|
| [Python 与 C++ API 对照](docs/api-comparison_CN.md) | `rayrust`、Ray Python 与 Ray C++ SDK 接口对照、错误类型映射、语义差异、本地模式限制与未提供能力 |
| [架构与设计](docs/architecture_CN.md) | FFI 分层、构建系统（`RAY_CPP_DIR`、`RAYRUST_DOWNLOAD=1`、版本校验）、设计决策与 RAII / builder / 错误处理范式 |
| [集群配置](docs/cluster-setup_CN.md) | 多节点 `ray[cpp]` 依赖要求、raylet 异常排查与 worker `.so` `DT_RUNPATH` 配置 |
| [性能基准](docs/benchmark_CN.md) | SDK 调度开销、与 Python 的函数体计算对比与复现命令 |
| [持续集成](docs/ci_CN.md) | GitHub Actions 与 GitLab CI 的版本矩阵与集群端到端测试任务 |

## License

Apache-2.0（与 Ray 一致）
