# 集群配置

[English](cluster-setup.md) | [中文](cluster-setup_CN.md)

## 多节点 C++ Actor 支持

Rust Actor 与 `#[remote]` 任务都使用 Ray C++ SDK 的 worker 进程（`default_worker`）。每个可能运行它们的节点**必须**安装 `ray[cpp]`，并且该节点的相同 `code_search_path` 路径下必须存在对应的 Rust worker 动态库（`.so`）：

```bash
# 在所有 worker 节点上（不仅仅是 driver 节点）：
pip install "ray[cpp]==2.56.1"
```

如果节点只安装了 `pip install ray`（仅 Python，没有 `[cpp]`），则缺少：
- `ray/cpp/default_worker` — Ray raylet 启动的 C++ worker 二进制
- `ray/cpp/lib/libray_api.so` — C++ SDK 共享库

C++ Actor 被调度到此类节点会立即崩溃（`never_started: true`，`NODE_DIED`）。缺少 `default_worker` 时，`ray start` 传给 raylet 的 `--cpp_worker_command=` 为空，该 raylet 因此没有任何 C++ worker 状态，第一个 C++ 请求就会以 `Check failed: state != states_by_lang_.end() Required Language isn't supported: CPP`（`src/ray/raylet/worker_pool.cc:1623`）终止该节点的 raylet 进程：

- **driver 所在的节点**：`Ray::connect` 把 driver 作为 C++ worker 注册，本机 raylet 在 `WorkerPool::RegisterDriver` 中终止，driver 在打印 `Failed to register worker to Raylet: IOError: Failed to read data from the socket: End of file` 后以退出码 1 结束。
- **执行任务的 worker 节点**：`#[remote]` 任务提交成功，租约到达该节点后其 raylet 在 `WorkerPool::PrestartWorkers` 中终止；GCS 因心跳超时把该节点记为 `UNEXPECTED_TERMINATION`（`health check failed due to missing too many heartbeats`），driver 日志出现 `Retrying attempt to schedule lease ... Disconnected: GRPC client is shut down`，`get()` 持续等待具备 CPU 与 C++ worker 的节点。

**症状**：`actor_create()` 成功（返回 actor ID），但 `actor_call()` 超时挂起。Driver 日志显示 `NODE_DIED`。

**快速检查** — 验证各节点的 C++ SDK：
```bash
ssh <worker-node> 'test -f $(python3 -c "import ray,os;print(os.path.join(os.path.dirname(ray.__file__),\"cpp\",\"default_worker\"))") && echo "C++ SDK OK" || echo "缺失: 请安装 ray[cpp]"'
```

**变通方案**：如果只有 driver 节点有 C++ SDK，使用 local mode 或单节点集群：
```bash
ray start --head --port=6380  # 在安装了 ray[cpp] 的节点上
```

## 部署补丁版 `ray-cpp` SDK

`rayrust` 同时支持官方 PyPI SDK（`ray-cpp` / `ray[cpp]`）与自建 `ray-cpp` 补丁 SDK（`PATCH_REV >= 4`）。使用补丁 SDK 可开启 `RuntimeContext::get_node_id`、`RuntimeContext::get_node_ip_address`、`RuntimeContext::get_accelerator_ids`、detached placement group（`Ray::placement_group_create_detached` 与 `PlacementGroupInfo::is_detached`）以及 `NodeAffinitySchedulingStrategy`（`TaskOptions::node_affinity` / `ActorOptions::node_affinity`）。

由于 `PATCH_REV >= 2` 扩展了 C++ 选项结构体布局（`PlacementGroupCreationOptions`、`CallOptions`、`ActorCreationOptions`），即便 Ray 版本号相同，**官方 SDK 与补丁 SDK（或不同 `PATCH_REV`）也不可混用**：

1. **编译期**：解压 `ray-cpp-<version>-patched-linux-x86_64.tar.gz`，设置 `RAY_CPP_DIR=/path/to/ray/cpp` 并重新编译全部驱动二进制与 worker `.so`（`rayrust-sys` 会校验头文件 `include/ray/api/patch_info.h` 与 `libray_api.so` 导出的 `ray_cpp_patch_rev` 符号是否一致）。
2. **集群运行期**：在所有 driver 与 worker 节点上，用同一归档中的 `ray/cpp/`（`lib/libray_api.so`、`default_worker`、`include/`）整套替换 Python 环境的 `site-packages/ray/cpp/`，其余同版本官方 Python `ray==<version>` 包保持不变。
3. **运行期 ABI 握手**：`Ray::connect` 会比对构建期与运行期加载的 `libray_api.so` 补丁修订号（可通过 `Ray::sdk_patch_rev()` 与 `Ray::loaded_sdk_patch_rev()` 查询），出现错配时直接返回 `RayError::Runtime`。详见 [ADR-0001](adr/0001-dual-track-ray-cpp-sdk-and-patch-abi-handshake.md)。

## 远程任务 vs Actor

| 功能 | 需要 worker 节点安装 `ray[cpp]`？ | 原因 |
|---|---|---|
| `put` / `get` / `wait` | 否 | 在 driver 进程内执行 |
| `#[remote]` task | **是** | 执行任务的节点由 raylet 启动 `default_worker`，且该节点的相同 `code_search_path` 路径下必须能访问 Rust worker 动态库 |
| `#[actor]`（集群模式） | **是** | Ray 在 worker 节点启动 `default_worker` |
| `#[actor]`（本地模式） | 否 | 全部在进程内 |
| Python task/actor（xlang） | 否 | 使用 Python worker（所有节点可用） |

## Worker `.so` RUNPATH（dlopen 兼容性）

Ray 的 `default_worker` 通过 dlopen 加载 `librayrust_worker.so` 时，动态链接器先查 `LD_LIBRARY_PATH`，再使用 `.so` 自身的 `DT_RUNPATH` 搜索直接 NEEDED 依赖 `libray_api.so`。如果没有嵌入 `DT_RUNPATH`（且 `LD_LIBRARY_PATH` 未指向 `ray/cpp/lib`），worker `.so` 会加载失败并报 `libray_api.so: cannot open shared object file`。

`rayrust-example-worker` 的 build script 已自动设置默认 `DT_RUNPATH`（保留运行时通过 `LD_LIBRARY_PATH` 替换 SDK 的能力）：

```bash
# 验证：应显示 DT_RUNPATH
readelf -d target/release/librayrust_worker.so | grep RUNPATH
# 0x000000000000001d (RUNPATH) Library runpath: [$ORIGIN:/path/to/ray/cpp/lib]
```

**如果你构建自己的 worker crate**（不使用 `rayrust-example-worker`），在 `build.rs` 中添加：

```rust
fn main() {
    // ... 定位 ray_cpp_dir（RAY_CPP_DIR 或 pip 安装路径）...

    let lib_dir = std::path::PathBuf::from(&ray_cpp_dir).join("lib");
    println!("cargo:rustc-link-search=native={}", lib_dir.display());

    // 默认 DT_RUNPATH（位于 LD_LIBRARY_PATH 之后）：
    //   1. $ORIGIN — 把 libray_api.so 复制到 worker .so 旁边（部署）
    //   2. 绝对路径 — 同一台机器编译和运行（开发）
    println!("cargo:rustc-link-arg-cdylib=-Wl,-rpath,$ORIGIN");
    println!("cargo:rustc-link-arg-cdylib=-Wl,-rpath,{}", lib_dir.display());

    // 强制 libray_api.so 进入 NEEDED（链接器可能丢弃未被引用的库）。
    println!("cargo:rustc-link-arg-cdylib=-Wl,--no-as-needed");
    println!("cargo:rustc-link-arg-cdylib=-lray_api");
    println!("cargo:rustc-link-arg-cdylib=-Wl,--as-needed");
}
```

| 部署方式 | 原理 |
|---|---|
| **开发（同一台机器）** | RPATH #2 指向 `ray/cpp/lib` — 自动生效 |
| **集群（复制 .so）** | 把 `libray_api.so` 复制到 worker `.so` 同目录 — RPATH #1（`$ORIGIN`）命中 |
| **集群（共享路径）** | 构建时设 `RAY_CPP_DIR`，使 RPATH 指向 worker 节点的 `ray/cpp/lib` |
