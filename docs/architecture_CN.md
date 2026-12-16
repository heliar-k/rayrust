# 架构与设计

[English](architecture.md) | [中文](architecture_CN.md)

## 架构

![架构](architecture_CN.svg)

## 构建系统

`rayrust` 要求 **`Ray >= 2.56.1`**，任何低于 `2.56.1` 的 `RAY_VERSION` 或 `RAY_CPP_DIR` SDK 在构建期即被拒绝。各包的 `build.rs` 共用 `rayrust-build` 获取 Ray C++ SDK：

1. **`RAY_CPP_DIR` 环境变量** — 使用指定的 SDK 目录（探测最低支持版本 `>= 2.56.1`，无需与 `RAY_VERSION` 相同）
2. **`~/.cache/rayrust/ray-cpp-{version}-{platform}/`**（或 `$RAYRUST_CACHE_DIR/ray-cpp-{version}-{platform}/`）— 共享缓存（debug + release）
3. **`python3`（`ray[cpp]`）** — 在 `sys.path` 中查找已安装的 `ray/cpp/`，要求其 `ray` 版本与 `RAY_VERSION` 一致
4. **显式开启从 PyPI 下载（`RAYRUST_DOWNLOAD=1`）** — 仅在启用 `RAYRUST_DOWNLOAD`（`1`/`true`/`yes`；`0`/`false`/`no` 或未设置时关闭）时执行：从 PyPI JSON 索引获取对应版本的 `ray-cpp` wheel，按 `digests.sha256` 流式校验 SHA-256（摘要写进缓存旁边的 `ray-cpp-{version}-{platform}.sha256`），解开 `ray/cpp/`。不设置该变量时构建不发出任何网络请求，失败信息列出取得 SDK 的三种办法（设置 `RAY_CPP_DIR`、`pip install ray[cpp]` 或设置 `RAYRUST_DOWNLOAD=1`）。

`RAY_VERSION`（默认 `2.56.1`）决定第 2 步的缓存目录名、第 3 步的版本匹配与第 4 步下载的 wheel；第 1 步直接使用 `RAY_CPP_DIR` 给出的目录并校验其版本 `>= 2.56.1`。缓存目录旁的 `.sha256` pin 文件记录下载时的产物身份；缓存命中时读取并校验该 pin 文件格式，每次构建不重新计算 SDK 目录内容的哈希。

`RAY_CPP_DIR` 与 `RAYRUST_CACHE_DIR` 中的相对路径按执行 `cargo` 的目录（`PWD`；`PWD` 未设时按工作区根）解释；`~` 不做展开，需要家用目录时写 `$HOME`。

构建警告会打印解析到的 SDK 路径、来源与 Ray 版本：

- `cargo:warning=Using Ray C++ SDK at <dir> (from RAY_CPP_DIR, version not checked)`
- `cargo:warning=Using Ray C++ SDK at <dir> (from cache, Ray <ver>)`（存在 `.sha256` pin 文件时为 `(from cache, Ray <ver>, sha256 <64 个十六进制字符的摘要>)`）
- `cargo:warning=Using Ray C++ SDK at <dir> (from python3, Ray <ver>)`
- `cargo:warning=Using Ray C++ SDK at <dir> (from download, Ray <ver>, sha256 <64 个十六进制字符的摘要>)`

- **构建期校验**：`rayrust-sys/build.rs` 从 `libray_api.so` 的 ELF64 `SHT_SYMTAB` 提取 `_ZL11kRayVersion`（无符号表时读取 `../_version.py`），校验版本 `>= 2.56.1` 并记录为 `RAYRUST_BUILD_RAY_VERSION`；同时探测 `include/ray/api/patch_info.h` 与 `libray_api.so` 的动态符号 `ray_cpp_patch_rev` 并记录 `RAYRUST_BUILD_RAY_CPP_PATCH_REV`（官方 PyPI SDK 为 `0`，补丁版 `ray-cpp` SDK 为 `>= 4`，拒绝头库不一致或缺少元数据的旧补丁布局），并通过 `ray::RuntimeEnv::Deserialize` 导出符号探测 `_GLIBCXX_USE_CXX11_ABI`、校验 136 字节 `ray::RayObject` 布局。
- **运行期校验**：`Ray::connect` 与工人回调同时核对已加载 `libray_api.so` 的 `kRayVersion` 与 `ray_cpp_patch_rev` 是否与构建期一致；集群模式下连接时通过 `dlsym` 解析的 `ray::gcs::GlobalStateAccessor::GetInternalKV` 自动读取 GCS 内部 KV `("cluster", "CLUSTER_METADATA")`，校验集群 `ray_version` 与构建版本一致（低于 `2.56.1` 时同时指明最低版本要求 `Ray >= 2.56.1`）。调用方可通过 `Ray::sdk_version()`、`Ray::loaded_sdk_version()`、`Ray::sdk_patch_rev()` 与 `Ray::loaded_sdk_patch_rev()` 查询构建期与运行期的 SDK 版本及补丁修订号。

## 关键设计决策

| 决策 | 原因 |
|---|---|
| 封装 C++ SDK，非原生重写 | `libray_api.so` 是 38MB 的 Bazel 产物 |
| C ABI 封装层 | C++ 模板无稳定 ABI |
| `build.rs` 显式下载开关（`RAYRUST_DOWNLOAD=1`） | 默认不联网；开启后经 SHA-256 校验获取 wheel，构建无需依赖 Python 环境 |
| 二进制安全 ID（`ptr + len`） | Ray ObjectID 可能包含 null 字节 |
| XLANG header 自动检测 | Ray 2.56.1+ header 格式（非零 padding） |
| `rmpv::Value` 动态类型 | Python 返回类型编译时未知 |
| 持久化全局 tokio runtime | 避免每次调用创建 runtime 的开销 |
| `#[actor]` 宏 | 将 40 行样板代码减少到 10 行 |
| 线程局部 `ray_last_error_bytes()` | 带长度的错误字节从 C++ 传到 Rust，`last_error()` 提取格式化异常文本并在无法提取时按 UTF-8 lossy 呈现原始字节 |
| FFI 调用前 `clear_error()` | 防止上次操作的残留错误被误报 |

## 编程范式

rayrust 遵循地道的 Rust 设计模式，而非 C 风格的全局函数：

### RAII Context — `Ray`

所有操作都是 `Ray` 上下文对象的方法。同一进程里的所有句柄共享一个运行时，`shutdown()` 在最后一个句柄 drop 时执行 —— 不可能忘记清理，即使 panic 也能正确关闭。同配置的第二次 `connect` 返回已经在运行的运行时，不会重新初始化；配置不同则返回 `RayError::Runtime`。`Ray` 是 `!Clone`（传 `&Ray` 共享）。

```rust
let ray = Ray::connect(&config)?;  // 初始化
let obj = ray.put(&42i32)?;         // 方法调用
// drop(ray) → 自动 shutdown
```

### Builder 模式 — `RayConfig`、`ActorOptions`、`TaskOptions`

所有配置类使用链式 builder 方法，返回 `Self`：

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

### `'static` Future — async 方法不借用 `&Ray`

`task_call_async` 和 `actor_call_async` 返回 `impl Future + Send + 'static`。`&Ray` 引用仅在提交任务时需要，不跨 `.await` 存活。因此可以在 `JoinSet` 上 spawn，无生命周期问题：

```rust
// 这些 future 可以 spawn 到 JoinSet —— 不需要借用 &ray
let futs = (0..10).map(|i| add_remote_async(&ray, i, 1));
```

### 错误处理 —— 全部 `Result`，无隐藏 panic

- **全入口返回 `Result`**：`put`、`kill_actor`、`get_actor` 与全部宏生成的调用器都返回 `Result`，参数序列化错误与任务、actor 提交错误都会回到调用方，不会触发 `panic!`。
- **进入 SDK 前置校验**：
  - `Ray::connect` 在进入 SDK 之前校验 `RayConfig::address` 与 `RayConfig::runtime_env`，畸形 `runtime_env` JSON（或非对象的合法 JSON 值）返回 `Err`，不会终止进程。
  - 在 Ray worker 进程（`default_worker`）内调用 `Ray::connect` 或 `Ray::local`、以及在运行时初始化之后手动调用 `register_member_function` 都会返回 `RayError::Runtime`。
  - `ActorOptions` 在进入 SDK 之前校验 `max_restarts >= -1` 与 `max_concurrency >= 1`，越界值返回 `RayError::Ffi`。
  - `TaskOptions::resource` 与 `ActorOptions::resource` 的资源值按 Ray Python 层的规则在提交时校验：必须是有限非负数，非零小数的精度不能超过 `0.0001`，`GPU`/`neuron_cores`/`TPU`/`NPU`/`HPU`/`RBLN`/`FURIOSA` 从 `1` 起必须是整数（`TPU` 另外只接受 `1`、`2`、`4`、`8`）。因此 `("GPU", 1.5)` 会像 Python 层拒绝 `num_gpus=1.5` 那样被拒绝，`("GPU", 0.5)` 与 `("CPU", 0.5)` 则像 Python 层一样原样交给调度器。
- **错误来源区分与文本提取**：
  - `RayError::Ffi` 覆盖 C 包装层自己写出的全部拒绝（参数校验、本地模式不支持的操作、字符串内的 NUL 字节）；Ray 接口层抛出、又归不进更具体变体的 `RayException`（例如空任务名或空 actor 方法名触发的 `Function not found`）以 `RayError::Ray` 返回，调用方按变体即可区分两种来源。
  - C ABI 的线程局部 `last_error()` 在 FFI 调用后检查，调用前先执行 `clear_error()` 防止残留错误。
  - 失败的任务与 actor 从错误载荷中提取格式化异常文本（如 Python traceback），无法提取时按 UTF-8 lossy 呈现原始字节。
- **未归类错误与错误帧（`RayError::Unclassified`）**：
  - 不带错误文本的对象（如已取消的任务）由 `RayError::Unclassified` 消息说明该情况并点名 `TASK_CANCELLED`。
  - 携带错误帧的对象（如 `runtime_env` 安装失败）在解码之前就被识别，因此 `get`、`get_value`、`Vec<u8>` 以及批量与异步入口都返回 Ray 记录的错误文本，不把帧字节当成值解出来。判定要求载荷严格满足帧规则（总长为 `9 + N`、正文是 msgpack `bin`、protobuf 顶层字段号与 wire type 都在允许集合内、文本非空且是合法 UTF-8），正常值不会被改判；恰好满足这些规则的载荷会以 `RayError::Unclassified` 返回，不再参与解码。
- **Worker 回调异常捕获**：`#[remote]` 与 `#[actor]` 生成的工人回调将参数解码错误与函数体 `panic!` 捕获并通过回调错误通道回传为任务错误，不会跨 `extern "C"` 终止工人进程。
