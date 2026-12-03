# Spec: Runtime Context Queries

## Problem Statement

在当前的 `rayrust` 中，运行时上下文查询能力存在两方面缺口：

1. 公开接口仅覆盖 `namespace` 与 `was_current_actor_restarted`，缺少作业、工作进程、任务、Actor、Placement Group 以及任务取消状态等基础运行时上下文查询（如 `get_job_id`、`get_worker_id`、`get_task_id`、`get_actor_id`、`get_actor_name`、`get_task_name`、`get_placement_group_id`、`should_capture_child_tasks_in_placement_group`、`is_canceled`）。
2. 现有的 `namespace` 与 `was_current_actor_restarted` 只挂载在 `Ray` 句柄上；在集群模式的 `default_worker` 进程中调用 `Ray::connect` 或 `Ray::local` 会被拒绝并返回 `RayError::Runtime`，导致远程任务（`#[rayrust::remote]`）与 Actor（`#[rayrust::actor]`）内部无法获取 `Ray` 句柄，从而既无法调用新增的上下文查询，也无法调用原有的 `namespace` 与 `was_current_actor_restarted`。

用户在编写分布式日志关联、任务追踪、Actor 自我识别、Placement Group 感知及协作式取消检查时，缺少直接可用的 Rust 接口。

## Solution

在 `rayrust` 中新增独立的 `RuntimeContext` 句柄与顶层自由入口 `get_runtime_context()`（同时在 `Ray` 上提供 `runtime_context()` 便捷入口，并保留现有 `Ray::namespace` 与 `Ray::was_current_actor_restarted` 向后兼容），使驱动进程、集群模式下的远程任务与 Actor（含同步、`async fn` 与并发 Actor）、以及本地模式都能以统一方式查询运行时上下文。

底层复用 `libray_api.so` 已全局导出的 `WorkerContext`、`NativeRayRuntime`、`LocalModeRayRuntime`、`CoreWorker` 与 `TaskSpecification` 私有符号，通过现有的 `dlsym` 运行时解析与 `static_assert` 布局替身机制封装为二进制安全的 C ABI 接口，并在 C 层执行全部前置安全守卫与线程上下文过滤，避免触发上游 `RAY_CHECK` 或返回伪造的随机任务 ID。

## User Stories

1. 作为在驱动进程中使用 `rayrust` 的开发者，我希望调用 `get_runtime_context()` 或 `ray.runtime_context()` 获取当前 `job_id`（小写十六进制字符串），以便将本作业的日志与监控指标按作业维度关联。
2. 作为在驱动进程中使用 `rayrust` 的开发者，我希望查询当前驱动的 `worker_id`（小写十六进制字符串），以便在集群状态与调试日志中唯一标识当前驱动进程。
3. 作为在驱动进程中使用 `rayrust` 的开发者，我希望在驱动中调用 `get_task_id()`、`get_task_name()`、`get_actor_id()`、`get_actor_name()` 与 `get_placement_group_id()` 时稳定得到 `Ok(None)`，以便通用工具函数无需手动区分驱动与 worker 进程。
4. 作为在驱动进程中使用 `rayrust` 的开发者，我希望调用 `should_capture_child_tasks_in_placement_group()` 获取布尔值，以便判断当前上下文是否隐式捕获 Placement Group。
5. 作为在驱动进程中使用 `rayrust` 的开发者，我希望在驱动中调用 `is_canceled()` 时收到明确的 `RayError::Runtime` 错误，以便尽早发现误用（任务取消检测仅适用于 worker 侧执行中的任务）。
6. 作为编写 `#[rayrust::remote]` 远程任务的开发者，我希望在没有 `&Ray` 句柄的 worker 进程内直接调用 `rayrust::get_runtime_context()`，以便在任务体内安全查询所有运行时上下文。
7. 作为编写 `#[rayrust::remote]` 远程任务的开发者，我希望在任务体内通过 `get_job_id()` 拿到与驱动端完全一致的作业 ID，以便跨进程关联同一作业的链路。
8. 作为编写 `#[rayrust::remote]` 远程任务的开发者，我希望在任务体内通过 `get_worker_id()` 拿到当前 worker 进程的 ID，以便区分不同 worker 进程的执行记录。
9. 作为编写 `#[rayrust::remote]` 远程任务的开发者，我希望在任务体内通过 `get_task_id()` 拿到当前任务的 48 位小写十六进制 ID，以便追踪单次任务执行。
10. 作为编写 `#[rayrust::remote]` 远程任务的开发者，我希望在任务体内通过 `get_task_name()` 拿到当前任务名称（包括通过 `TaskOptions::name` 指定的自定义名称），以便按任务名称记录日志与指标。
11. 作为编写 `#[rayrust::remote]` 普通任务的开发者，我希望在普通任务内调用 `get_actor_id()` 与 `get_actor_name()` 返回 `Ok(None)`，并且不会因为缺少 Actor 句柄而导致 worker 进程崩溃。
12. 作为编写 `#[rayrust::remote]` 远程任务的开发者，我希望在长耗时任务内周期性调用 `is_canceled()` 检测外部是否对该任务调用了 `Ray::cancel`，以便执行优雅清理与提前退出。
13. 作为编写 `#[rayrust::remote]` 异步任务（`async fn`）的开发者，我希望在顶层异步函数体（含 `.await` 前后）调用 `get_task_id()`、`get_task_name()` 与 `get_placement_group_id()` 能读到当前任务的上下文，以便异步任务与同步任务行为一致。
14. 作为编写 `#[rayrust::actor]` 的开发者，我希望在 Actor 构造函数（`new`）与成员方法内直接调用 `get_runtime_context().get_actor_id()` 获取自身 32 位小写十六进制 ID，且与驱动端 `ActorHandle::id()` 的十六进制编码一致，以便 Actor 向协调器注册或自我标识。
15. 作为编写命名 Actor 的开发者，我希望在 Actor 方法内通过 `get_actor_name()` 得到 `Ok(Some(name))`，其中 `name` 与创建时配置的 `ActorOptions::name` 一致。
16. 作为编写匿名 Actor 的开发者，我希望在未配置名称的 Actor 内调用 `get_actor_name()` 得到 `Ok(Some(""))`，以区分“当前是匿名 Actor”与“当前非 Actor（`Ok(None)`）”。
17. 作为编写可重启 Actor（`max_restarts > 0`）的开发者，我希望在 Actor 方法内无需持有 `&Ray` 即可调用 `get_runtime_context().was_current_actor_restarted()`，以便在重启后执行状态恢复逻辑。
18. 作为编写 `#[rayrust::actor]` 的开发者，我希望在 Actor 方法内无需持有 `&Ray` 即可调用 `get_runtime_context().namespace()` 获取当前作业的 namespace，以便在同一 namespace 下查找其他命名 Actor 或记录归属。
19. 作为编写 `#[rayrust::actor]` 与 `#[rayrust::actor(concurrent)]`（含同步与 `async fn` 方法）的开发者，我希望在 Actor 方法执行期间调用 `get_task_id()` 与 `get_task_name()` 获取当前 Actor 方法调用对应的任务 ID 与任务名称，且两次不同方法调用返回不同的任务 ID。
20. 作为在 Placement Group 内调度任务或创建 Actor 的开发者，我希望在任务或 Actor 内部调用 `get_placement_group_id()` 返回 `Ok(Some(pg_id_hex))`（与创建时返回的 Placement Group ID 一致），并在未绑定 Placement Group 时返回 `Ok(None)`。
21. 作为在 Placement Group 内调度任务或 Actor 的开发者，我希望调用 `should_capture_child_tasks_in_placement_group()` 获知当前执行上下文是否开启子任务捕获，以便决定提交子任务时的调度选项。
22. 作为在任务或 Actor 内部通过 `std::thread::spawn` 或 `tokio::spawn` 派生后台线程的开发者，我希望后台线程查询进程级字段（`get_job_id`、`get_worker_id`、`get_actor_id`、`get_actor_name`、`namespace`）时仍能得到正确值，而查询线程级任务字段（`get_task_id`、`get_task_name`）时得到 `Ok(None)`（不会读到 Ray 懒初始化的随机任务 ID），以便避免静默得到错误 ID。
23. 作为使用本地模式（`Ray::local()`）进行开发和单测的开发者，我希望在本地模式下调用 `get_job_id()`、`get_worker_id()`、`namespace()`、`was_current_actor_restarted()`、`should_capture_child_tasks_in_placement_group()` 能稳定返回本地模式对应值，调用 `get_task_id()`、`get_task_name()`、`get_actor_id()`、`get_actor_name()`、`get_placement_group_id()` 返回 `Ok(None)`，调用 `is_canceled()` 返回 `Err(RayError::Runtime)`，且全程绝不触发缺失 `CoreWorker` 的崩溃。
24. 作为在运行时尚未初始化或正在关闭期间调用上下文查询的开发者，我希望所有 `RuntimeContext` 方法均返回 `Err(RayError::Runtime)`，不会触发空指针解引用、竞态或进程终止。
25. 作为维护 `rayrust` ABI 兼容性的开发者，我希望新增的所有私有 `libray_api.so` 符号在初始化阶段预热、在持有关闭闸门前完成冷解析、并纳入 ABI 符号守卫测试，以便在 Ray 升级导致符号缺失或 ABI 变更时立即暴露清晰诊断信息。
26. 作为查阅仓库文档的用户，我希望中英文 README、API 对照文档、C 头文件注释与 Rust 文档注释准确记录 `RuntimeContext` 全部公开方法及其在集群模式、本地模式、多线程与异步场景下的行为边界。

## Implementation Decisions

### 1. Rust 公开 API 设计

- 在 `rayrust` 核心 crate 中新增轻量值类型 `RuntimeContext`（实现 `Clone`、`Copy`、`Debug`），在 crate 根模块与 `prelude` 中导出 `RuntimeContext` 与自由函数 `get_runtime_context() -> RuntimeContext`。
- 在 `Ray` 上新增便捷方法 `pub fn runtime_context(&self) -> RuntimeContext`，直接返回 `get_runtime_context()`。保留现有的 `Ray::namespace(&self) -> Result<String, RayError>` 与 `Ray::was_current_actor_restarted(&self) -> bool` 签名不变以维持向后兼容。
- `RuntimeContext` 暴露以下公开方法（全部返回 `Result<..., RayError>`，在未初始化或运行时关闭期间统一返回 `Err(RayError::Runtime)`）：
  - `namespace(&self) -> Result<String, RayError>`
  - `was_current_actor_restarted(&self) -> Result<bool, RayError>`
  - `get_job_id(&self) -> Result<String, RayError>`（4 字节原始 ID 转为 8 字符小写十六进制）
  - `get_worker_id(&self) -> Result<String, RayError>`（28 字节原始 ID 转为 56 字符小写十六进制）
  - `get_task_id(&self) -> Result<Option<String>, RayError>`（24 字节原始 ID 转为 48 字符小写十六进制）
  - `get_task_name(&self) -> Result<Option<String>, RayError>`
  - `get_actor_id(&self) -> Result<Option<String>, RayError>`（16 字节原始 ID 转为 32 字符小写十六进制）
  - `get_actor_name(&self) -> Result<Option<String>, RayError>`（命名 Actor 为 `Ok(Some(name))`，匿名 Actor 为 `Ok(Some(""))`，非 Actor 为 `Ok(None)`）
  - `get_placement_group_id(&self) -> Result<Option<String>, RayError>`（18 字节原始 ID 转为 36 字符小写十六进制）
  - `should_capture_child_tasks_in_placement_group(&self) -> Result<bool, RayError>`
  - `is_canceled(&self) -> Result<bool, RayError>`

### 2. C ABI 包装层与错误处理约定

- 在 `rayrust-sys` 的 C ABI 头文件与实现中新增对应 C 函数：
  - 返回 `ray_bytes_t` 的二进制/字符串查询：`ray_get_job_id`、`ray_get_worker_id`、`ray_get_task_id`、`ray_get_task_name`、`ray_get_actor_id`、`ray_get_actor_name`、`ray_get_placement_group_id`。沿用 `ray_get_namespace` 与 `ray_get_actor` 的约定：`data == NULL` 表示出错（错误类别与文本记录在线程局部错误通道）；非空且 `len == 0` 表示合法的空值/缺失。
  - 对于 `ray_get_actor_name`，由于需要区分“非 Actor（`None`）”与“匿名 Actor（`Some("")`）”，通过额外输出标志参数（如 `int *has_actor`）或三态返回码明确区分三种状态（错误、非 Actor、有效 Actor 名称含空串），避免空缓冲区产生歧义。
  - 返回 `int` 三态码的布尔查询：`ray_was_current_actor_restarted_checked`、`ray_should_capture_child_tasks_in_placement_group`、`ray_is_current_task_canceled`，约定 `1 = true`、`0 = false`、`-1 = error`（写入错误类别与原因）。
- 所有新增 C 函数均复用现有 `process_runtime()`（支持主程序自建运行时与 `default_worker` 借用运行时）与全进程共享 `RefCountTicket` 关闭闸门，确保关闭期间一律以 `RAY_ERROR_KIND_RUNTIME` 拒绝。

### 3. 私有 ABI 符号解析与布局替身

- 在 `rayrust-sys` 的私有 ABI 头文件中，将现有 `ObjectID` 替身泛化为 `#pragma pack(push, 1)` 下的模板化 `BaseID<Tag, KLength>`（成员顺序固定为偏移 `0` 的 `mutable size_t hash_` 与偏移 `sizeof(size_t)` 的 `uint8_t id_[KLength]`），为 `JobID`（4 字节）、`ActorID`（16 字节）、`PlacementGroupID`（18 字节）、`TaskID`（24 字节）、`WorkerID`（28 字节）与 `ObjectID`（28 字节）分别保留标准布局、对齐为 1、总大小等于 `KLength + sizeof(size_t)` 及字段偏移的 `static_assert`，并提供 `IsNil()`（全 `0xFF` 字节判定）与 `Binary()` 方法。
- `WorkerContext` 的获取方式不依赖虚函数表槽位偏移：根据 `runtime->IsLocalMode()` 分别通过 `dlsym` 调用 `LocalModeRayRuntime::GetWorkerContext()` 或 `NativeRayRuntime::GetWorkerContext()`，直接取得 `const ray::core::WorkerContext &`。
- 通过 `dlsym` 解析并缓存以下新增私有符号，同时纳入 `kPrivateSymbols` 描述表（零未定义私有符号）：
  - `NativeRayRuntime::GetWorkerContext()`
  - `LocalModeRayRuntime::GetWorkerContext()`
  - `WorkerContext::GetWorkerType() const`（返回 `int32_t`，`WORKER = 0`、`DRIVER = 1`、`SPILL_WORKER = 2`、`RESTORE_WORKER = 3`）
  - `WorkerContext::GetWorkerID() const`（返回 `const WorkerID &`）
  - `WorkerContext::GetCurrentJobID() const`（按值返回 12 字节 `JobID`，经 `%rax` + `%edx` 传递）
  - `WorkerContext::GetCurrentTaskID() const`（返回 `const TaskID &`）
  - `WorkerContext::GetCurrentActorID() const`（返回 `const ActorID &`）
  - `WorkerContext::GetCurrentPlacementGroupId() const`（按值 `sret` 返回 26 字节 `PlacementGroupID`）
  - `WorkerContext::ShouldCaptureChildTasksInPlacementGroup() const`（返回 `bool`）
  - `WorkerContext::GetCurrentTask() const`（按值 `sret` 返回 `std::shared_ptr<const TaskSpecification>`；`TaskSpecification` 保持前向声明，析构由 `shared_ptr` 控制块虚函数 `_M_dispose` 完成）
  - `TaskSpecification::GetName() const`（按值 `sret` 返回 `std::string`，按 `RAYRUST_GLIBCXX_CXX11_ABI` 切换 legacy 与 cxx11 修饰名）
  - `CoreWorker::GetActorName() const`（按值 `sret` 返回 `std::string`，按 `RAYRUST_GLIBCXX_CXX11_ABI` 切换 legacy 与 cxx11 修饰名）
  - `CoreWorker::IsTaskCanceled(const TaskID &) const`（返回 `bool`）
- 严守防循环等待约束：上述所有私有符号均在 `ray_init` 获取互斥锁前预热，且每次查询在进入 `RefCountTicket` 之前完成冷符号解析，确保持有 `RefCountTicket` 期间绝不调用 `dlsym()`。

### 4. 安全守卫与模式/线程语义

- **任务上下文过滤（防止 `GetThreadContext()` 随机 ID 误报）**：
  - `get_task_id` 与 `get_task_name` 必须先确认 `!runtime->IsLocalMode()`、`WorkerContext::GetWorkerType() == WORKER` 且 `WorkerContext::GetCurrentTask() != nullptr`，再读取 `GetCurrentTaskID()`（同时检查 `!IsNil()`）或 `TaskSpecification::GetName()`。在驱动进程、本地模式或 worker 内部用户自建线程（`std::thread::spawn` / `tokio::spawn`）中统一返回 `Ok(None)`。
- **Actor 名称安全守卫（防止 `RAY_CHECK` 终止进程）**：
  - `get_actor_name` 必须先确认 `!runtime->IsLocalMode()`、`CoreWorkerProcess::IsInitialized()`、`WorkerContext::GetWorkerType() == WORKER` 且 `!GetCurrentActorID().IsNil()`，确认当前进程处于真实 Actor 后才调用 `CoreWorker::GetActorName()`；否则直接返回非 Actor（`Ok(None)`），绝不触碰 `ActorManager::GetActorHandle` 的 `RAY_CHECK`。
- **任务取消检测守卫**：
  - `is_canceled` 仅在集群模式且 `WorkerContext::GetWorkerType() == WORKER` 且 `WorkerContext::GetCurrentTask() != nullptr`（且 `CoreWorkerProcess::IsInitialized()`）时，以当前线程的 `TaskID` 调用 `CoreWorker::IsTaskCanceled(task_id)`；在驱动进程、本地模式或脱离任务执行线程调用时返回 `Err(RayError::Runtime)`。
- **Placement Group 查询守卫**：
  - 在本地模式下 `get_placement_group_id` 直接返回 `Ok(None)`；在集群模式下读取 `WorkerContext::GetCurrentPlacementGroupId()`，若 `IsNil()` 返回 `Ok(None)`，否则返回 18 字节原始 ID。
  - `should_capture_child_tasks_in_placement_group` 在本地模式与集群模式下均读取 `WorkerContext::ShouldCaptureChildTasksInPlacementGroup()`。
- **本地模式行为汇总**：
  - 绝不调用 `CoreWorkerProcess::GetCoreWorker()`。
  - `get_job_id` 返回 `LocalModeRayRuntime::GetWorkerContext().GetCurrentJobID()`（即 `01000000`）；`get_worker_id` 返回本地 `WorkerContext::GetWorkerID()`；`namespace` 返回初始化记录的 namespace；`was_current_actor_restarted` 返回 `Ok(false)`；`get_task_id`、`get_task_name`、`get_actor_id`、`get_actor_name`、`get_placement_group_id` 返回 `Ok(None)`；`is_canceled` 返回 `Err(RayError::Runtime)`。

### 5. 文档同步

- 同步更新中英文 README、API 对照文档（更新“当前未提供的能力”与运行时上下文表格）、C 头文件注释及所有新增公开 Rust 项的 rustdoc（确保通过 `RUSTDOCFLAGS="-W missing_docs -D warnings" cargo doc --no-deps --workspace` 检查）。

## Testing Decisions

### 测试原则

- 只针对公开外部行为编写断言（方法返回值格式、跨驱动与 worker 的 ID 一致性、边界条件与错误类别），不测试内部私有函数调用顺序或内部数据结构状态，不使用任何 mock 或伪造对象。
- 所有集群专用路径（借用运行时、`default_worker` 线程上下文、命名与匿名 Actor、Placement Group 绑定、任务取消与 Actor 重启）必须在真实本地 Ray head 集群加载编译产物动态库运行验证，测试完成后执行 `ray stop --force` 清理。

### 测试接缝与被测模块

全部复用仓库现有的两条最高层测试接缝，不引入新的内部测试接缝：

1. **公开 Rust API 端到端接缝（测试 `rayrust` 公开接口穿透至 `rayrust-sys` 与 `libray_api.so` 的完整链路）**：
   - **本地与生命周期边界集成测试**（参照现有 `rayrust` 集成测试先例）：
     - 未初始化前调用 `get_runtime_context()` 全部方法均返回 `Err(RayError::Runtime)`。
     - 本地模式初始化后验证 `get_job_id`（8 字符十六进制）、`get_worker_id`（56 字符十六进制）、`namespace`、`was_current_actor_restarted`（`Ok(false)`）、`should_capture_child_tasks_in_placement_group`；验证 `get_task_id`、`get_task_name`、`get_actor_id`、`get_actor_name`、`get_placement_group_id` 在驱动与本地任务/Actor 内均返回 `Ok(None)`；验证 `is_canceled` 返回 `Err(RayError::Runtime)`。
     - 运行时释放关闭后再次调用全部方法均返回 `Err(RayError::Runtime)`。
   - **真实集群端到端测试**（参照现有 `worker_runtime_test` 与 `runtime_api_test` 先例，在示例 worker 动态库中添加测试用远程函数与 Actor）：
     - 驱动进程验证：`job_id` 非空 8 位十六进制、`worker_id` 非空 56 位十六进制、`namespace` 匹配配置、`task_id`/`task_name`/`actor_id`/`actor_name`/`placement_group_id` 均为 `None`、`is_canceled` 返回 `Err(RayError::Runtime)`。
     - 集群普通任务（同步与 `async fn`）验证：`job_id` 与驱动端一致、`worker_id` 与驱动端不同且合法、`task_id` 非空 48 位十六进制且两次调用不同、`task_name` 匹配默认名或 `TaskOptions::name`、`actor_id` 与 `actor_name` 均为 `None`、`namespace` 与驱动端一致、`is_canceled` 正常返回 `Ok(false)`。
     - 集群 Actor（命名、匿名、同步、`async fn`、并发与重启后）验证：`actor_id` 与驱动端 `ActorHandle::id()` 的十六进制编码一致；命名 Actor 的 `actor_name` 为 `Some(name)`，匿名 Actor 为 `Some("")`；构造函数与成员方法内 `task_id` 非空且每次调用不同；重启后的 Actor 内 `was_current_actor_restarted()` 返回 `Ok(true)`；`namespace` 与作业一致。
     - Placement Group 绑定验证：绑定到指定 Placement Group 的任务与 Actor 内 `get_placement_group_id()` 返回 `Ok(Some(pg_id_hex))` 且与创建 ID 一致，未绑定的任务返回 `Ok(None)`。
     - 任务取消协作检测验证：驱动端对运行中的任务调用 `Ray::cancel(id, false, false)` 后，任务内 `is_canceled()` 变为 `Ok(true)`。
     - 派生线程边界验证：在集群任务/Actor 内通过 `std::thread::spawn` 与 `tokio::spawn` 派生的子线程中，进程级字段（`job_id`、`worker_id`、`actor_id`、`actor_name`、`namespace`）与主执行线程一致，线程级字段（`task_id`、`task_name`）返回 `Ok(None)`，不返回随机 ID。
2. **私有符号 ABI 守卫接缝（测试 `rayrust-sys` 符号表与加载库的兼容性）**：
   - 复用现有 `abi_guard_test` 的 `ray_check_private_symbol` 接缝，将全部新增私有符号（含 `_GLIBCXX_USE_CXX11_ABI` 对应的 legacy 与 cxx11 修饰名分支）并入现有私有符号列表进行解析验证。

## Out of Scope

- **`get_node_id()`**：上游 `CoreWorker::GetCurrentNodeId()` 为内联函数且未在 `libray_api.so` 导出，获取它需绕行 `MessageLite::SerializeToCord`（耦合 `absl::lts_*` 与 `Cord` 布局）或按偏移解引用 protobuf `ArenaStringPtr`。该项留待上游 Ray Issue #68777 推进，不纳入本 Spec。
- **其他非核心或依赖额外外部状态/未导出结构的 Python `RuntimeContext` 字段**：`get_temp_dir`、`get_session_name`、`get_assigned_resources`、`get_accelerator_ids`、`get_node_labels`、`get_runtime_env_string` / `runtime_env`、`current_actor`、`gcs_address`、`get_task_function_name`。
- **跨线程传播或伪造 `task_id`**：不在 `spawn_in_actor_context` 或用户 `tokio::spawn` / `std::thread::spawn` 上额外镜像或伪造 Ray 线程局部任务 ID。
- **非 Linux 平台支持**：保持与现有 `rayrust-sys` 一致，仅覆盖 Linux ELF64 + `libray_api.so` 目标。

## Further Notes

- 上游已提交 Feature Request（`ray-project/ray#68777`）请求在公开 C++ SDK 与 `libray_api.so` 中导出包括 `get_node_id` 在内的运行时上下文查询接口；待上游发布后可平滑补充 `get_node_id`，并按需将底层实现切换至上游公开接口。
- 实施时需确认 `cxx11 ABI`（`_GLIBCXX_USE_CXX11_ABI=1`）下的 `TaskSpecification::GetName()` 与 `CoreWorker::GetActorName()` 修饰名拼写正确，避免仅在 legacy ABI 环境下编译通过而遗漏 `B5cxx11` 后缀。
