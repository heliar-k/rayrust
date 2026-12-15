/// C ABI wrapper implementation — bridges Ray C++ SDK to plain C functions.
///
/// This file wraps `RayRuntime` methods through `process_runtime()`,
/// bypassing the C++ template API. Serialization uses msgpack.
///
/// IMPORTANT: Ray object/actor IDs are binary strings that may contain
/// null bytes. All ID parameters use (ptr, len) pairs, and all ID
/// returns use ray_bytes_t (ptr + len).

#include "ray_c.h"
#include "ray_private_abi.h"

#include <ray/api.h>
#include <ray/api/function_manager.h>
#include <ray/api/internal_api.h>
#include <ray/api/metric.h>
#include <ray/api/ray_exception.h>
#include <ray/api/ray_runtime.h>
#include <ray/api/ray_runtime_holder.h>
#include <ray/api/serializer.h>

// ─── Thread-local error storage ─────────────────────────────────
// Instead of fprintf(stderr), we store the error message in a thread-local
// string so the Rust side can retrieve it via ray_last_error_bytes().
#include <algorithm>
#include <atomic>
#include <chrono>
#include <climits>
#include <cmath>
#include <condition_variable>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <functional>
#include <limits>
#include <memory>
#include <msgpack.hpp>
#include <mutex>
#include <new>
#include <nlohmann/json.hpp>
#include <optional>
#include <random>
#include <string>
#include <type_traits>
#include <dlfcn.h>
#include <link.h>
#include <pthread.h>
#include <unordered_map>
#include <unordered_set>
#include <vector>

namespace {

/// 每线程 FFI 错误槽（平凡 POD `.tbss` 存储：常规 `< 64 KiB` 错误零堆分配、零 `pthread_key_t`、
/// 零析构器；超长 `>= 64 KiB` 载荷按需扩展至 `overflow_data` 避免截断二进制 Python 异常帧，
/// 并在 `ray_clear_error()`、覆写为短错误或 `on_thread_exit` 末轮立即 `std::free` 释放）：
/// - 由常驻 hub 创建者镜像内的单份槽跨主程序与全部 worker `.so` 共享；
/// - 仅在 `GetFunctionManager` 缺失或版本不匹配导致共享 hub 未建立时，回退写入镜像本地的
///   平凡 POD 4 KiB `.tbss` 槽。
struct ThreadErrorSlot {
    int kind;
    size_t len;
    char *overflow_data;
    size_t overflow_cap;
    char data[65536];
};

struct FallbackErrorSlot {
    int kind;
    size_t len;
    char data[4096];
};

static thread_local FallbackErrorSlot g_fallback_error{RAY_ERROR_KIND_NONE, 0, {}};

static ThreadErrorSlot *try_shared_error_slot(bool init_hub);
static bool can_allocate_error_overflow();

}  // namespace

static constexpr const char *kRuntimeClosingMessage =
    "the Ray runtime is shutting down or has shut down: calls are refused until a new runtime is initialized";

/// Store an error byte slice and its class without intermediate heap allocation for `< 64 KiB`
/// payloads, and without truncation for oversized (`>= 64 KiB`) payloads.
static void set_last_error_kind_bytes(const char *data, size_t len, int kind) {
    if (ThreadErrorSlot *slot = try_shared_error_slot(true)) {
        g_fallback_error.kind = RAY_ERROR_KIND_NONE;
        g_fallback_error.len = 0;
        if (len < sizeof(slot->data)) {
            if (slot->overflow_data != nullptr) {
                std::free(slot->overflow_data);
                slot->overflow_data = nullptr;
                slot->overflow_cap = 0;
            }
            slot->kind = kind;
            slot->len = len;
            if (len > 0 && data != nullptr) {
                std::memcpy(slot->data, data, len);
            }
            slot->data[len] = '\0';
            return;
        }
        // 超长错误（>= 64 KiB，如巨型带帧 Python 异常）：正常线程及前几轮析构绝不静默截断，
        // 按需扩展溢出堆缓冲并注册 `on_thread_exit` 末轮释放；若已过 `on_thread_exit` 末轮或
        // `cleanup_key` 不可用，则退回 64 KiB 零泄漏内联缓冲。
        if (!can_allocate_error_overflow()) {
            if (slot->overflow_data != nullptr) {
                std::free(slot->overflow_data);
                slot->overflow_data = nullptr;
                slot->overflow_cap = 0;
            }
            const size_t n = sizeof(slot->data) - 1;
            slot->kind = kind;
            slot->len = n;
            if (data != nullptr) {
                std::memcpy(slot->data, data, n);
            }
            slot->data[n] = '\0';
            return;
        }
        if (slot->overflow_cap < len) {
            auto *grown = static_cast<char *>(std::realloc(slot->overflow_data, len + 1));
            if (grown == nullptr) {
                // OOM 时退回 64 KiB 内联缓冲，绝不把旧错误原样留给调用方。
                if (slot->overflow_data != nullptr) {
                    std::free(slot->overflow_data);
                    slot->overflow_data = nullptr;
                    slot->overflow_cap = 0;
                }
                const size_t n = sizeof(slot->data) - 1;
                slot->kind = kind;
                slot->len = n;
                if (data != nullptr) {
                    std::memcpy(slot->data, data, n);
                }
                slot->data[n] = '\0';
                return;
            }
            slot->overflow_data = grown;
            slot->overflow_cap = len;
        }
        slot->kind = kind;
        slot->len = len;
        if (data != nullptr) {
            std::memcpy(slot->overflow_data, data, len);
        }
        slot->overflow_data[len] = '\0';
        return;
    }
    const size_t n = std::min<size_t>(len, sizeof(g_fallback_error.data) - 1);
    g_fallback_error.kind = kind;
    g_fallback_error.len = n;
    if (n > 0 && data != nullptr) {
        std::memcpy(g_fallback_error.data, data, n);
    }
    g_fallback_error.data[n] = '\0';
}

/// Store an error byte string and its class.
static void set_last_error_kind(const std::string &msg, int kind) {
    set_last_error_kind_bytes(msg.data(), msg.size(), kind);
}

/// Store a NUL-terminated error message and its class.
static void set_last_error_kind(const char *msg, int kind) {
    if (msg == nullptr) {
        set_last_error_kind_bytes("", 0, kind);
    } else {
        set_last_error_kind_bytes(msg, std::strlen(msg), kind);
    }
}

/// Store an error message (called from catch blocks).
static void set_last_error(const char *msg) {
    set_last_error_kind(msg, RAY_ERROR_KIND_GENERIC);
}

/// 内部异常：当前编译链接的 Ray C++ SDK 不支持请求的补丁能力。
/// 经 `ray_exception_kind` 映射为 `RAY_ERROR_KIND_UNSUPPORTED`。
struct UnsupportedSdkFeatureError : public std::runtime_error {
    using std::runtime_error::runtime_error;
};

/// Classify a C++ exception by the Ray exception hierarchy.
static int ray_exception_kind(const std::exception &e) {
    using namespace ray::internal;
    if (dynamic_cast<const UnsupportedSdkFeatureError *>(&e)) {
        return RAY_ERROR_KIND_UNSUPPORTED;
    }
    if (dynamic_cast<const RayActorException *>(&e)) return RAY_ERROR_KIND_ACTOR;
    if (dynamic_cast<const RayTaskException *>(&e)) return RAY_ERROR_KIND_TASK;
    if (dynamic_cast<const RayWorkerException *>(&e)) return RAY_ERROR_KIND_WORKER;
    if (dynamic_cast<const UnreconstructableException *>(&e)) {
        return RAY_ERROR_KIND_UNRECONSTRUCTABLE;
    }
    if (dynamic_cast<const RayTimeoutException *>(&e)) return RAY_ERROR_KIND_TIMEOUT;
    if (dynamic_cast<const RayException *>(&e)) return RAY_ERROR_KIND_RAY;
    return RAY_ERROR_KIND_GENERIC;
}

/// Store an error message from a C++ exception, with its class.
/// `RayException::what()` returns `msg_.c_str()`, which stops at the first NUL
/// byte; a failed Python task carries a binary payload whose header padding
/// holds such a byte a few bytes in, so `what()` keeps almost nothing and the
/// rest of the message is lost. Read `RayException::msg_`
/// (`ray/api/ray_exception.h:29`) directly instead.
static void set_last_error_exception(const std::exception &e) {
    const int kind = ray_exception_kind(e);
    if (const auto *ray_ex = dynamic_cast<const ray::internal::RayException *>(&e)) {
        set_last_error_kind(ray_ex->msg_, kind);
        return;
    }
    set_last_error_kind(e.what(), kind);
}

// Macro to reduce boilerplate in catch blocks.
#define RAY_CATCH \
    catch (const std::exception &e) { \
        set_last_error_exception(e); \
    } catch (...) { \
        set_last_error("unknown C++ exception"); \
    }

// ─── Function Registration ────────────────────────────────────

// Global map of Rust function callbacks, indexed by function name.
// Uses a function-local static to guarantee initialization order:
// the map is constructed on first call, which is always before any
// #[ctor] registration (which calls ray_register_function).
static std::unordered_map<std::string, ray_func_callback_t> &get_rust_functions() {
    static std::unordered_map<std::string, ray_func_callback_t> map;
    return map;
}

/// 仅记录实际成功安装进 `FunctionManager`（即 `map.emplace` 返回 `inserted == true`）的
/// Rust 函数名，避免已被原生 C++ `RAY_REMOTE` 抢占的函数名被误认为 Rust 派发器。
static std::unordered_set<std::string> &get_installed_rust_functions() {
    static std::unordered_set<std::string> set;
    return set;
}

/// `get_rust_functions()` 的互斥锁。
///
/// 注册发生在启动阶段、读取发生在 worker 线程，两者之间没有任何次序保证；这个表
/// 是 `std::unordered_map`，并发读写是未定义行为。查询时持锁拿到指针就放开，调用
/// 用户回调时不持锁。
static std::mutex &rust_functions_mutex() {
    static std::mutex mutex;
    return mutex;
}

/// 管理 Rust 回调堆分配缓冲区的 RAII 守卫：离开作用域时释放非空 `data`。
struct CallbackBufferGuard {
    const char *data;
    explicit CallbackBufferGuard(const char *p) : data(p) {}
    ~CallbackBufferGuard() {
        if (data != nullptr) {
            std::free(const_cast<char *>(data));
        }
    }
    CallbackBufferGuard(const CallbackBufferGuard &) = delete;
    CallbackBufferGuard &operator=(const CallbackBufferGuard &) = delete;
};

/// 解析 Rust 回调返回的 `ray_callback_result_t`：无论成功还是抛出异常，都在返回前
/// 释放 `result.data`。
static msgpack::sbuffer unwrap_callback_result(ray_callback_result_t result) {
    CallbackBufferGuard guard(result.data);
    switch (result.status) {
        case RAY_CALLBACK_OK: {
            if (result.len > 0 && !result.data) {
                throw ray::internal::RayException(
                    "Rust callback returned RAY_CALLBACK_OK with null data and non-zero length");
            }
            msgpack::sbuffer sbuf(result.len);
            if (result.len > 0) {
                sbuf.write(result.data, result.len);
            }
            return sbuf;
        }
        case RAY_CALLBACK_ERROR: {
            std::string msg = (result.data && result.len > 0)
                                  ? std::string(result.data, result.len)
                                  : std::string("Rust callback failed without an error message");
            throw ray::internal::RayException(msg);
        }
        case RAY_CALLBACK_INTENTIONAL_EXIT:
            // 与 AbstractRayRuntime::ExitActor 抛出的异常同属一类：GetExecuteResult 的
            // `catch (RayIntentionalSystemExitException &)`（cpp/src/ray/runtime/task/task_executor.cc:97-100）
            // 用它把故意退出与普通失败区分开。
            throw ray::internal::RayIntentionalSystemExitException("SystemExit");
        case RAY_CALLBACK_EXIT_OUTSIDE_ACTOR:
            // 任务与 actor 构造函数走这条：GetExecuteResult 的通用
            // `catch (const std::exception &)`（同文件 `:101-111`）把它变成该次调用的失败。
            throw ray::internal::RayException(
                "exit_actor() can only be called from inside an actor method");
        default:
            throw ray::internal::RayException(
                "unknown Rust callback status: " + std::to_string(result.status));
    }
}

static void check_worker_abi_or_throw() {
    std::string reg_err = rayrust_abi::get_registration_error();
    if (!reg_err.empty()) {
        throw ray::internal::RayException(reg_err);
    }
    std::string ver_err;
    if (!rayrust_abi::verify_loaded_sdk_version(ver_err)) {
        throw ray::internal::RayException(ver_err);
    }
    if (!ver_err.empty()) {
        // 读不到版本号时核验失败开放，把原因写出来但不是每次调用都刷一遍。
        static std::atomic<bool> warned{false};
        if (!warned.exchange(true)) {
            std::fprintf(stderr, "rayrust: warning: %s\n", ver_err.c_str());
        }
    }
}

namespace {
struct LocalTaskContext {
    std::vector<ray_held_actor_entry_t> held_actors;
    std::vector<uint64_t> cb_tokens;
};
}  // namespace

static bool try_take_local_task_context(const msgpack::sbuffer &tail_buf, LocalTaskContext &out);
static uint64_t append_local_task_context_envelope(const std::string &func_name,
                                                   std::vector<ray::internal::TaskArg> &task_args);
static void discard_local_task_context(uint64_t ctx_id);
static void record_registered_rust_function(const std::string &func_name);

static msgpack::sbuffer invoke_rust_function(const std::string &func_name,
                                              const ray::internal::ArgsBufferList &args_buffer) {
    check_worker_abi_or_throw();
    ray_func_callback_t callback = nullptr;
    {
        std::lock_guard<std::mutex> lock(rust_functions_mutex());
        auto &fns = get_rust_functions();
        auto it = fns.find(func_name);
        if (it == fns.end()) {
            throw std::runtime_error("Rust function not found: " + func_name);
        }
        callback = it->second;
    }

    // 本地模式下若提交线程持有活跃 actor 锁或回调令牌，尾部会附带一个 25 字节运行期随机
    // 魔数信封（首字节 0xc1 为 msgpack 永久禁用字节）；精确匹配取出后剥离，在当前 Ray
    // 线程池线程上合并恢复祖先锁与回调令牌并在退出时还原。
    LocalTaskContext inherited_ctx;
    size_t user_arg_count = args_buffer.size();
    bool has_inherited = false;
    if (!args_buffer.empty() && try_take_local_task_context(args_buffer.back(), inherited_ctx)) {
        user_arg_count -= 1;
        has_inherited = true;
    }

    struct ScopedRestoredContext {
        bool active{false};
        ray_bytes_t prev_held{nullptr, 0};
        ray_bytes_t prev_cb{nullptr, 0};

        ScopedRestoredContext(bool enable, const LocalTaskContext &ctx) : active(enable) {
            if (!active) return;
            prev_held = ray_ctx_held_actor_swap(
                ctx.held_actors.empty() ? nullptr : ctx.held_actors.data(),
                ctx.held_actors.size(),
                true);
            prev_cb = ray_ctx_cb_tokens_swap(
                ctx.cb_tokens.empty() ? nullptr : ctx.cb_tokens.data(),
                ctx.cb_tokens.size(),
                true);
        }

        ~ScopedRestoredContext() {
            if (!active) return;
            const auto *held_ptr =
                reinterpret_cast<const ray_held_actor_entry_t *>(prev_held.data);
            const size_t held_cnt = prev_held.len / sizeof(ray_held_actor_entry_t);
            ray_bytes_t drop_h = ray_ctx_held_actor_swap(held_ptr, held_cnt, false);
            ray_free_bytes(&drop_h);
            ray_free_bytes(&prev_held);

            const auto *cb_ptr = reinterpret_cast<const uint64_t *>(prev_cb.data);
            const size_t cb_cnt = prev_cb.len / sizeof(uint64_t);
            ray_bytes_t drop_c = ray_ctx_cb_tokens_swap(cb_ptr, cb_cnt, false);
            ray_free_bytes(&drop_c);
            ray_free_bytes(&prev_cb);
        }
    } ctx_guard(has_inherited, inherited_ctx);

    // Build ray_bytes_t array from ArgsBufferList (excluding internal envelope if present)
    std::vector<ray_bytes_t> args_arr;
    args_arr.reserve(user_arg_count);
    for (size_t i = 0; i < user_arg_count; ++i) {
        const auto &buf = args_buffer[i];
        args_arr.push_back(ray_bytes_t{buf.data(), buf.size()});
    }

    ray_callback_result_t result = callback(args_arr.data(), args_arr.size());
    return unwrap_callback_result(result);
}

/// 串行化对 SDK `FunctionManager` 函数表与成员表的写入。
static std::mutex &function_manager_mutex() {
    static std::mutex mutex;
    return mutex;
}

static constexpr const char *kActorStateIdCounterKey =
    "\x01__rayrust_internal_state_id_counter__";

static bool is_reserved_internal_function_name(const char *func_name) {
    return func_name != nullptr && std::strcmp(func_name, kActorStateIdCounterKey) == 0;
}

/// 使用预先缓存的 `AbstractRayRuntime::GetInstance` 函数指针检查进程内任意镜像是否已初始化
/// Ray 运行时；绝不在调用点重新触发 `dlsym`。
static bool is_runtime_initialized_with(
    rayrust_abi::AbstractRayRuntimeGetInstanceFn get_inst) {
    if (ray::IsInitialized()) {
        return true;
    }
    return get_inst != nullptr && get_inst() != nullptr;
}

/// 通过 glibc `dl_iterate_phdr` 获取全进程唯一的动态加载器递归锁，在跨镜像尚未解析共享
/// `ProcessContextHub` 时也能将 `FunctionManager` 的引导查找与注册写入严格串行化。
/// 回调内绝不再触发 `dlopen` / `dlsym` 或等待 `local_tasks().mutex`。
template <typename Fn>
static void with_process_loader_lock(Fn &&fn) {
    struct Ctx {
        Fn *fn;
        bool ran;
    };
    Ctx ctx{&fn, false};
    dl_iterate_phdr(
        [](struct dl_phdr_info *, size_t, void *data) -> int {
            auto *c = static_cast<Ctx *>(data);
            c->ran = true;
            (*c->fn)();
            return 1;
        },
        &ctx);
    if (!ctx.ran) {
        fn();
    }
}

namespace {
struct RegistrationTicket {
    bool entered = false;
    RegistrationTicket();
    ~RegistrationTicket();
    RegistrationTicket(const RegistrationTicket &) = delete;
    RegistrationTicket &operator=(const RegistrationTicket &) = delete;
};
static std::mutex &shared_function_manager_mutex();
static bool try_ensure_context_hub_ready();
static bool ensure_current_image_pinned_resident();
static bool pin_address_image_resident(const void *addr);
}  // namespace

void ray_register_function(const char *func_name, ray_func_callback_t callback) {
    try {
        // 最优先核验已加载的 `libray_api.so` 版本：若版本不匹配，即使同时伴随非法参数或缺失
        // `GetFunctionManager` 也必须优先记录版本不匹配错误，且严禁按构建期布局触碰可能不兼容的
        // `FunctionManager`；同时向 stderr 打印一次诊断（供不调 `ray_init()` 的集群 worker 可见）。
        std::string ver_err;
        if (!rayrust_abi::verify_loaded_sdk_version(ver_err)) {
            rayrust_abi::record_registration_error(ver_err);
            static std::atomic<bool> logged{false};
            if (!logged.exchange(true)) {
                std::fprintf(
                    stderr,
                    "[rayrust] error: %s; refusing to register callbacks into an "
                    "ABI-incompatible FunctionManager\n",
                    ver_err.c_str());
            }
            return;
        }
        // 登记阶段就把空名字与空回调送到延迟的登记错误通道（`ray_init` 经由
        // `get_registration_error` 读出来）：空回调卡进函数表后，第一个用这个名字提交的
        // 任务会在 worker 线程上调用空函数指针，出错位置离登记处很远。
        if (!func_name || func_name[0] == '\0') {
            rayrust_abi::record_registration_error(
                "ray_register_function: func_name is null or empty; nothing was "
                "registered");
            return;
        }
        if (is_reserved_internal_function_name(func_name)) {
            rayrust_abi::record_registration_error(
                "ray_register_function: reserved internal function name; nothing was registered");
            return;
        }
        if (!callback) {
            rayrust_abi::record_registration_error(
                std::string("ray_register_function: callback is null for \"") + func_name +
                "\"; nothing was registered");
            return;
        }

        // 符号解析在持有任何包装层锁之前完成，防止 `RegistrationTicket` 临界区内调用 `dlsym`。
        std::string sym_err;
        auto get_fm = rayrust_abi::resolve_get_function_manager(sym_err);
        if (get_fm == nullptr) {
            rayrust_abi::record_registration_error(sym_err);
            return;
        }
        std::string ignored_err;
        auto get_inst = rayrust_abi::resolve_abstract_runtime_get_instance(ignored_err);
        if (!try_ensure_context_hub_ready()) {
            rayrust_abi::record_registration_error(
                std::string("ray_register_function: cannot register \"") + func_name +
                "\" because the process-wide ProcessContextHub is unavailable "
                "(Ray runtime is already initialized or the owning library could not be pinned "
                "resident)");
            return;
        }
        // 即将向进程级 `FunctionManager` 写入指向本镜像代码段的闭包及用户传入的 `callback`：
        // 必须同时确保本包装镜像与 `callback` 所属镜像均常驻不可卸载，避免外部 `dlclose()`
        // 卸载次级 `.so` 后导致派发或进程退出析构跳转到已卸载代码页。
        if (!ensure_current_image_pinned_resident() ||
            !pin_address_image_resident(reinterpret_cast<const void *>(callback))) {
            rayrust_abi::record_registration_error(
                std::string("ray_register_function: cannot register \"") + func_name +
                "\" because the registering or callback library could not be pinned resident");
            return;
        }

        std::string name(func_name);
        bool rejected = false;
        // 与跨镜像 `dlopen()` 引导查找统一受进程级 loader lock 保护，锁序固定为
        // `loader lock -> gate.mutex -> hub->function_manager_mutex -> hub->mutex`，
        // 并在释放 `RegistrationTicket` 之前同步登记 `registered_rust_functions`，
        // 确保 `ray_init()` 启动后本地任务上下文信封立即对该函数可见。
        with_process_loader_lock([&]() {
            RegistrationTicket ticket;
            if (!ticket.entered || is_runtime_initialized_with(get_inst)) {
                rejected = true;
                return;
            }
            {
                std::lock_guard<std::mutex> lock(rust_functions_mutex());
                get_rust_functions()[name] = callback;
            }
            bool installed = false;
            {
                std::lock_guard<std::mutex> fm_lock(shared_function_manager_mutex());
                auto &fm = get_fm();
                auto [map_ref, _] = fm.GetRemoteFunctions();
                auto &map = const_cast<ray::internal::RemoteFunctionMap_t &>(map_ref);

                auto [it, inserted] = map.emplace(
                    name, [name](const ray::internal::ArgsBufferList &args) -> msgpack::sbuffer {
                        return invoke_rust_function(name, args);
                    });
                (void)it;
                installed = inserted;
            }
            if (installed) {
                {
                    std::lock_guard<std::mutex> lock(rust_functions_mutex());
                    get_installed_rust_functions().insert(name);
                }
                record_registered_rust_function(name);
            }
        });

        if (rejected) {
            rayrust_abi::record_registration_error(
                std::string("ray_register_function: cannot register \"") + func_name +
                "\" after Ray runtime is already initialized; load worker libraries before "
                "calling Ray::connect / Ray::local");
            return;
        }
    } catch (const std::exception &e) {
        rayrust_abi::record_registration_error(
            std::string("ray_register_function threw: ") + e.what());
    } catch (...) {
        rayrust_abi::record_registration_error(
            "ray_register_function threw an unknown C++ exception");
    }
}

// ─── Actor Member Function Registration ───────────────────────

// Global map of Rust member function callbacks.
static std::unordered_map<std::string, ray_member_callback_t> &get_rust_member_functions() {
    static std::unordered_map<std::string, ray_member_callback_t> map;
    return map;
}

/// `get_rust_member_functions()` 的互斥锁，作用同 `rust_functions_mutex()`。
static std::mutex &rust_member_functions_mutex() {
    static std::mutex mutex;
    return mutex;
}

// Invoke a Rust member function: deserialize actor pointer, forward to callback.
static msgpack::sbuffer invoke_rust_member_function(
    const std::string &func_name,
    msgpack::sbuffer *actor_ptr_buf,
    const ray::internal::ArgsBufferList &args_buffer) {
    check_worker_abi_or_throw();
    ray_member_callback_t callback = nullptr;
    {
        std::lock_guard<std::mutex> lock(rust_member_functions_mutex());
        auto &fns = get_rust_member_functions();
        auto it = fns.find(func_name);
        if (it == fns.end()) {
            throw std::runtime_error("Rust member function not found: " + func_name);
        }
        callback = it->second;
    }

    if (!actor_ptr_buf) {
        throw ray::internal::RayException(
            "actor pointer buffer is null in Rust member function '" + func_name + "'");
    }

    // Deserialize the actor pointer (uint64_t) from actor_ptr_buf
    uint64_t actor_ptr = ray::internal::Serializer::Deserialize<uint64_t>(
        actor_ptr_buf->data(), actor_ptr_buf->size());

    // Build ray_bytes_t array from ArgsBufferList
    std::vector<ray_bytes_t> args_arr;
    args_arr.reserve(args_buffer.size());
    for (const auto &buf : args_buffer) {
        args_arr.push_back(ray_bytes_t{buf.data(), buf.size()});
    }

    ray_callback_result_t result = callback(actor_ptr, args_arr.data(), args_arr.size());
    return unwrap_callback_result(result);
}

void ray_register_member_function(const char *func_name, ray_member_callback_t callback) {
    try {
        std::string ver_err;
        if (!rayrust_abi::verify_loaded_sdk_version(ver_err)) {
            rayrust_abi::record_registration_error(ver_err);
            static std::atomic<bool> logged{false};
            if (!logged.exchange(true)) {
                std::fprintf(
                    stderr,
                    "[rayrust] error: %s; refusing to register actor methods into an "
                    "ABI-incompatible FunctionManager\n",
                    ver_err.c_str());
            }
            return;
        }
        if (!func_name || func_name[0] == '\0') {
            rayrust_abi::record_registration_error(
                "ray_register_member_function: func_name is null or empty; nothing was "
                "registered");
            return;
        }
        if (!callback) {
            rayrust_abi::record_registration_error(
                std::string("ray_register_member_function: callback is null for \"") +
                func_name + "\"; nothing was registered");
            return;
        }
        std::string sym_err;
        auto get_fm = rayrust_abi::resolve_get_function_manager(sym_err);
        if (get_fm == nullptr) {
            rayrust_abi::record_registration_error(sym_err);
            return;
        }
        std::string ignored_err;
        auto get_inst = rayrust_abi::resolve_abstract_runtime_get_instance(ignored_err);
        if (!try_ensure_context_hub_ready()) {
            rayrust_abi::record_registration_error(
                std::string("ray_register_member_function: cannot register \"") + func_name +
                "\" because the process-wide ProcessContextHub is unavailable "
                "(Ray runtime is already initialized or the owning library could not be pinned "
                "resident)");
            return;
        }
        if (!ensure_current_image_pinned_resident() ||
            !pin_address_image_resident(reinterpret_cast<const void *>(callback))) {
            rayrust_abi::record_registration_error(
                std::string("ray_register_member_function: cannot register \"") + func_name +
                "\" because the registering or callback library could not be pinned resident");
            return;
        }

        std::string name(func_name);
        bool rejected = false;
        bool verify_failed = false;
        bool was_inserted = false;
        size_t map_size = 0;
        with_process_loader_lock([&]() {
            RegistrationTicket ticket;
            if (!ticket.entered || is_runtime_initialized_with(get_inst)) {
                rejected = true;
                return;
            }
            {
                std::lock_guard<std::mutex> lock(rust_member_functions_mutex());
                get_rust_member_functions()[name] = callback;
            }
            std::lock_guard<std::mutex> fm_lock(shared_function_manager_mutex());
            auto &fm = get_fm();
            auto [_, mem_map_ref] = fm.GetRemoteFunctions();
            auto &mem_map = const_cast<ray::internal::RemoteMemberFunctionMap_t &>(mem_map_ref);

            auto [it, inserted] = mem_map.emplace(
                name,
                [name](msgpack::sbuffer *actor_ptr,
                       const ray::internal::ArgsBufferList &args) -> msgpack::sbuffer {
                    return invoke_rust_member_function(name, actor_ptr, args);
                });
            (void)it;
            was_inserted = inserted;
            map_size = mem_map.size();
            verify_failed = (fm.GetMemberFunction(name) == nullptr);
        });

        if (rejected) {
            rayrust_abi::record_registration_error(
                std::string("ray_register_member_function: cannot register \"") + func_name +
                "\" after Ray runtime is already initialized; load worker libraries before "
                "calling Ray::connect / Ray::local");
            return;
        }

        // Verify registration
        if (verify_failed) {
            std::fprintf(
                stderr,
                "[rayrust] register_member_fn: GetMemberFunction('%s') returned null (%s, map_size=%zu)\n",
                name.c_str(),
                was_inserted ? "inserted" : "existing",
                map_size);
        }
    } catch (const std::exception &e) {
        rayrust_abi::record_registration_error(
            std::string("ray_register_member_function threw: ") + e.what());
    } catch (...) {
        rayrust_abi::record_registration_error(
            "ray_register_member_function threw an unknown C++ exception");
    }
}

// ─── Process-wide Shared Actor State ID Counter & Context Hub ─
//
// 主程序与在 `Ray::connect` / `Ray::local` 之前通过 `dlopen` 加载的 Rust worker `.so`
// 各自静态链接了一份 `libray_c.a` 和 `rayrust`，但共享进程内唯一的 `libray_api.so` 与其中的
// `FunctionManager` 单例。库加载阶段（`__attribute__((constructor))`）在 `FunctionManager` 上用
// 不可打印控制前缀保留键（全 5 个注册/提交入口均显式拒绝）登记唯一闭包，同时托管全进程共享的
// `actor_state_id` 计数器与唯一的 `ProcessContextHub`：
// 无论哪个镜像率先发起本地提交，所有镜像在第一次分配令牌、设置执行器标记、登记本地任务或
// 读取上下文之前都必然解析到同一个 `ProcessContextHub *`，绝无双 hub 分裂窗口。

namespace {

struct HeldEntryHash {
    size_t operator()(const std::pair<uint64_t, uint64_t> &p) const noexcept {
        return std::hash<uint64_t>{}(p.first) ^
               (std::hash<uint64_t>{}(p.second) * 0x9e3779b97f4a7c15ULL);
    }
};

/// 本地模式提交过的任务结果 id 与在途本地同步 actor 计数，跨主程序与全部 worker `.so` 共享。
/// 线程池在 `~LocalModeTaskSubmitter` 里 join，而 `object_store_` 先于 `task_submitter_` 析构
/// （cpp/src/ray/runtime/abstract_ray_runtime.h:122-124），在途任务会往已释放的 store 写结果。
/// `ray_shutdown` 因此必须把主程序及所有 worker `.so` 提交的本地任务全部排空，再清空上下文并关闭运行时。
struct LocalTaskBookkeeping {
    /// 递归锁：保护本地任务登记集合、`in_flight_actors` 计数与关闭状态切换。
    std::recursive_mutex mutex;
    /// 在途本地同步 actor 调用归零时唤醒 `ray_shutdown`。
    std::condition_variable_any actors_drained;
    std::vector<std::string> ids;
    /// 当前正在锁外同步执行的本地模式 `CreateActor` / `CallActor` 数量。
    size_t in_flight_actors = 0;
    /// 关闭已经开始，从取快照一直到 `ray::Shutdown()` 返回：拒绝新的本地任务提交、
    /// 本地 actor 创建与调用、排空期间的 `ray_init` 及并发的 `ray_shutdown`。
    bool shutting_down = false;
};

/// 进程级注册闸门：在 `ray_init()` 调用 `ray::Init()` 之前冻结并排空在途的
/// `ray_register_*` 写入，且绝不在持锁或等待期间执行 `dlsym` / `ray::Init()`，
/// 彻底避免并发 `dlopen()` loader lock 死锁与无锁读取非原子 SDK 状态的数据竞争。
struct RegistrationGate {
    std::mutex mutex;
    std::condition_variable drained;
    size_t in_flight = 0;
    bool frozen = false;
};

/// 进程级运行时关闭闸门状态，跨主程序与全部 worker `.so` 共享。
struct RuntimeGate {
    std::mutex mutex;
    std::condition_variable drained;
    int in_flight = 0;
    std::atomic<bool> closing{false};
    bool initializing = false;
};

/// 运行时发布前拒绝上下文查询；在同一互斥锁下开始初始化和读取 SDK 的运行时指针。
class RuntimeInitializationGuard {
public:
    explicit RuntimeInitializationGuard(RuntimeGate *gate) : gate_(gate) {
        if (gate_) {
            std::lock_guard<std::mutex> lock(gate_->mutex);
            gate_->initializing = true;
        }
    }
    ~RuntimeInitializationGuard() {
        if (gate_) {
            std::lock_guard<std::mutex> lock(gate_->mutex);
            gate_->initializing = false;
        }
    }
    RuntimeInitializationGuard(const RuntimeInitializationGuard &) = delete;
    RuntimeInitializationGuard &operator=(const RuntimeInitializationGuard &) = delete;

private:
    RuntimeGate *gate_;
};

struct ProcessContextHub {
    std::atomic<uint64_t> next_token_id{1};
    std::atomic<uint64_t> next_task_ctx_id{1};
    /// 全进程单调递增、永不复用的 64 位线程身份计数器（由常驻 hub 创建者镜像内的单份
    /// 平凡 POD `.tbss` `thread_local uint64_t` 缓存，主程序与全部 worker `.so` 通过
    /// `get_or_alloc_thread_uid` 函数指针读到同一 ID：不消耗 `pthread_key_t`、不会被 glibc
    /// `nptl_deallocate_tsd.c` 在任何析构轮次清零、且新线程即使复用 `pthread_t` 也必从 0 开始）。
    std::atomic<uint64_t> next_thread_uid{1};
    uint64_t (*get_or_alloc_thread_uid)(ProcessContextHub *hub, bool allocate){nullptr};
    ThreadErrorSlot *(*get_thread_error_slot)(){nullptr};
    bool (*thread_in_error_teardown)(bool mark){nullptr};
    bool (*thread_in_final_tsd_pass)(bool mark){nullptr};
    /// 当前运行时模式（0 = 未初始化/已关闭，1 = local mode，2 = cluster mode），
    /// 供 `ray_is_local_mode()` 无锁原子读取，绝不触碰非原子 SDK `shared_ptr`。
    std::atomic<int> runtime_mode{0};
    uint8_t envelope_magic[16]{};
    std::mutex mutex;
    std::mutex function_manager_mutex;
    std::unordered_set<uint64_t> live_tokens;
    std::unordered_map<uint64_t, std::vector<ray_held_actor_entry_t>> thread_held_actors;
    std::unordered_map<uint64_t, std::vector<uint64_t>> thread_cb_tokens;
    std::unordered_map<uint64_t, uint32_t> thread_executor_depth;
    std::unordered_map<uint64_t, uint32_t> thread_blocking_depth;
    /// 父线程作用域令牌表：由 `invoke_callback` 的父线程在 `join()` 外栈上持有 `scope_token`，
    /// 保证辅助线程上的全部 Rust/C++/原生 pthread 析构器（含最后一轮高编号析构器）期间上下文
    /// 完整保留，`join()` 返回后父线程释放令牌并回收该永不复用的 64 位 `uid`，绝不干扰复用
    /// `pthread_t` 的新线程。
    std::unordered_map<uint64_t, uint64_t> thread_scope_tokens;
    /// 已退出分离线程（及末轮析构期间追加令牌的线程）的倒排索引：`live_parent_token ->
    /// 引用该令牌的待回收 uid 列表`，以及每个待回收 `uid` 仍挂载的去重父令牌集合。
    /// `ray_ctx_release_token` 释放父令牌时按 O(k) 立刻摘除并在集合为空时删除该 `uid`，
    /// 摊还 O(1)、支持幂等追加、无二次方扫描且绝不滞留到关闭阶段。
    std::unordered_map<uint64_t, std::vector<uint64_t>> token_to_reapable_uids;
    std::unordered_map<uint64_t, std::unordered_set<uint64_t>> reapable_uid_deps;
    std::unordered_map<uint64_t, LocalTaskContext> local_task_contexts;
    std::unordered_set<std::string> registered_rust_functions;
    LocalTaskBookkeeping local_tasks;
    RegistrationGate registration_gate;
    RuntimeGate runtime_gate;
    pthread_key_t cleanup_key{};
    bool cleanup_key_valid{false};

    ProcessContextHub() {
        get_or_alloc_thread_uid = &ProcessContextHub::get_or_alloc_thread_uid_impl;
        get_thread_error_slot = &ProcessContextHub::get_thread_error_slot_impl;
        thread_in_error_teardown = &ProcessContextHub::thread_in_error_teardown_impl;
        thread_in_final_tsd_pass = &ProcessContextHub::thread_in_final_tsd_pass_impl;
        // 生成当前进程唯一的 16 字节随机信封魔数，避免与任何外部输入碰撞。
        std::random_device rd;
        for (size_t i = 0; i < sizeof(envelope_magic); i += 4) {
            uint32_t v = rd();
            std::memcpy(envelope_magic + i, &v, 4);
        }
        if (pthread_key_create(&cleanup_key, &ProcessContextHub::on_thread_exit) == 0) {
            cleanup_key_valid = true;
        }
    }

    ~ProcessContextHub() {
        // 仅在发布到 `FunctionManager` 前抛出异常或并发落败导致未发布时由 `unique_ptr`
        // 析构回收 `cleanup_key`；已发布的进程唯一 hub 经空 deleter 伴随进程存活。
        if (cleanup_key_valid) {
            pthread_key_delete(cleanup_key);
        }
    }

    static uint64_t get_or_alloc_thread_uid_impl(ProcessContextHub *hub, bool allocate) {
        // 平凡 POD `.tbss` 变量（零析构器、零 pthread key）：glibc `nptl_deallocate_tsd.c`
        // 在全部 pthread 析构轮次期间绝不触碰 ELF TLS，新创建线程则必然以 0 起步。
        static thread_local uint64_t t_uid = 0;
        if (t_uid == 0 && allocate) {
            t_uid = hub->next_thread_uid.fetch_add(1, std::memory_order_relaxed);
        }
        return t_uid;
    }

    static ThreadErrorSlot *get_thread_error_slot_impl() {
        static thread_local ThreadErrorSlot t_error{RAY_ERROR_KIND_NONE, 0, nullptr, 0, {}};
        return &t_error;
    }

    static bool thread_in_error_teardown_impl(bool mark) {
        static thread_local bool t_in_error_teardown = false;
        if (mark) {
            t_in_error_teardown = true;
        }
        return t_in_error_teardown;
    }

    static bool thread_in_final_tsd_pass_impl(bool mark) {
        static thread_local bool t_in_final_tsd_pass = false;
        if (mark) {
            t_in_final_tsd_pass = true;
        }
        return t_in_final_tsd_pass;
    }

    uint64_t thread_uid(bool allocate) {
        return get_or_alloc_thread_uid(this, allocate);
    }

    static void prune_held_entries_locked(const std::unordered_set<uint64_t> &live,
                                          std::vector<ray_held_actor_entry_t> &vec) {
        vec.erase(
            std::remove_if(vec.begin(), vec.end(),
                           [&](const ray_held_actor_entry_t &e) {
                               return live.find(e.token_id) == live.end();
                           }),
            vec.end());
    }

    static void prune_cb_entries_locked(const std::unordered_set<uint64_t> &live,
                                        std::vector<uint64_t> &vec) {
        vec.erase(
            std::remove_if(vec.begin(), vec.end(),
                           [&](uint64_t tok) { return live.find(tok) == live.end(); }),
            vec.end());
    }

    bool has_live_scope_locked(uint64_t tid) const {
        auto it = thread_scope_tokens.find(tid);
        return it != thread_scope_tokens.end() &&
               live_tokens.find(it->second) != live_tokens.end();
    }

    void index_reapable_token_locked(uint64_t tid, uint64_t tok) {
        // 受父线程作用域监管的辅助线程（`invoke_callback`）由父线程在 `join()` 返回后经
        // `ray_ctx_purge_thread_scope` 直接回收，绝不向长命父令牌的倒排向量累积历史辅助线程 UID。
        if (has_live_scope_locked(tid)) {
            return;
        }
        if (live_tokens.find(tok) == live_tokens.end()) {
            return;
        }
        auto &deps = reapable_uid_deps[tid];
        if (deps.insert(tok).second) {
            token_to_reapable_uids[tok].push_back(tid);
        }
    }

    void reap_token_locked(uint64_t token_id) {
        auto it = token_to_reapable_uids.find(token_id);
        if (it == token_to_reapable_uids.end()) {
            return;
        }
        std::vector<uint64_t> uids = std::move(it->second);
        token_to_reapable_uids.erase(it);
        for (uint64_t uid : uids) {
            auto dep_it = reapable_uid_deps.find(uid);
            if (dep_it == reapable_uid_deps.end()) {
                continue;
            }
            dep_it->second.erase(token_id);
            if (dep_it->second.empty()) {
                reapable_uid_deps.erase(dep_it);
                // 若存在存活的父作用域令牌（`invoke_callback` 仍在 `join()` 等待辅助线程），
                // 绝不擦除辅助线程的上下文或执行器标记；仅对无存活作用域的线程按失效令牌
                // 裁剪 `thread_held_actors` 与 `thread_cb_tokens`，绝不误删存活线程的执行器深度。
                auto scope_it = thread_scope_tokens.find(uid);
                if (scope_it != thread_scope_tokens.end() &&
                    live_tokens.find(scope_it->second) != live_tokens.end()) {
                    continue;
                }
                auto hit = thread_held_actors.find(uid);
                if (hit != thread_held_actors.end()) {
                    prune_held_entries_locked(live_tokens, hit->second);
                    if (hit->second.empty()) {
                        thread_held_actors.erase(hit);
                    }
                }
                auto cit = thread_cb_tokens.find(uid);
                if (cit != thread_cb_tokens.end()) {
                    prune_cb_entries_locked(live_tokens, cit->second);
                    if (cit->second.empty()) {
                        thread_cb_tokens.erase(cit);
                    }
                }
            }
        }
    }

    void finish_detached_thread_cleanup_locked(uint64_t tid) {
        thread_scope_tokens.erase(tid);
        thread_executor_depth.erase(tid);
        thread_blocking_depth.erase(tid);
        // 收集当前线程仍存活的父令牌集合；无存活令牌则立即删除，有存活令牌则按 O(k)
        // 幂等登记到倒排索引，在最后一个父令牌经 `ray_ctx_release_token` 释放时立即 O(1) 回收。
        auto hit = thread_held_actors.find(tid);
        if (hit != thread_held_actors.end()) {
            prune_held_entries_locked(live_tokens, hit->second);
            if (hit->second.empty()) {
                thread_held_actors.erase(hit);
            } else {
                for (const auto &e : hit->second) {
                    index_reapable_token_locked(tid, e.token_id);
                }
            }
        }
        auto cit = thread_cb_tokens.find(tid);
        if (cit != thread_cb_tokens.end()) {
            prune_cb_entries_locked(live_tokens, cit->second);
            if (cit->second.empty()) {
                thread_cb_tokens.erase(cit);
            } else {
                for (uint64_t tok : cit->second) {
                    index_reapable_token_locked(tid, tok);
                }
            }
        }
    }

    void purge_if_scope_expired_locked(uint64_t tid) {
        auto it = thread_scope_tokens.find(tid);
        if (it != thread_scope_tokens.end() &&
            live_tokens.find(it->second) == live_tokens.end()) {
            thread_scope_tokens.erase(it);
            thread_held_actors.erase(tid);
            thread_cb_tokens.erase(tid);
            thread_executor_depth.erase(tid);
            thread_blocking_depth.erase(tid);
        }
    }

    static void on_thread_exit(void *arg) {
        const uintptr_t raw = reinterpret_cast<uintptr_t>(arg);
        const uintptr_t pass = raw & uintptr_t(7);
        auto *hub = reinterpret_cast<ProcessContextHub *>(raw & ~uintptr_t(7));
        if (!hub) return;
        // 任一轮 `on_thread_exit`（即便 `cleanup_key` 是在第 2/3 轮原生析构器里晚注册而无法
        // 走到 `kMaxPass`，或本线程存在存活父作用域）都立即置位错误拆卸标志并释放当前线程的
        // `overflow_data`：跨不同 pthread key 析构器之间不存在错误延续语义，确保绝不泄漏。
        (void)hub->thread_in_error_teardown(true);
        if (hub->get_thread_error_slot != nullptr) {
            ThreadErrorSlot *err_slot = hub->get_thread_error_slot();
            if (err_slot->overflow_data != nullptr) {
                std::free(err_slot->overflow_data);
                err_slot->overflow_data = nullptr;
                err_slot->overflow_cap = 0;
                err_slot->len = 0;
                err_slot->kind = RAY_ERROR_KIND_NONE;
            }
        }
        // 多轮延迟清理：在 glibc `PTHREAD_DESTRUCTOR_ITERATIONS`（通常为 4 轮）前几轮仅
        // 重设递增的轮次标记，让包括可重武装的高编号用户 `pthread_key_t` 析构器在内的全部
        // 原生析构器都在执行器标记、弱锁与回调令牌有效期间运行完毕，到最后一轮再清理。
#ifdef PTHREAD_DESTRUCTOR_ITERATIONS
        constexpr uintptr_t kMaxPass =
            (PTHREAD_DESTRUCTOR_ITERATIONS > 1 && PTHREAD_DESTRUCTOR_ITERATIONS <= 8)
                ? static_cast<uintptr_t>(PTHREAD_DESTRUCTOR_ITERATIONS - 1)
                : uintptr_t(3);
#else
        constexpr uintptr_t kMaxPass = uintptr_t(3);
#endif
        if (pass < kMaxPass && hub->cleanup_key_valid) {
            if (pthread_setspecific(
                    hub->cleanup_key,
                    reinterpret_cast<void *>(reinterpret_cast<uintptr_t>(hub) | (pass + 1))) ==
                0) {
                return;
            }
        }
        const uint64_t tid = hub->thread_uid(false);
        if (tid == 0) {
            (void)hub->thread_in_final_tsd_pass(true);
            return;
        }
        std::lock_guard<std::mutex> lock(hub->mutex);
        auto scope_it = hub->thread_scope_tokens.find(tid);
        if (scope_it != hub->thread_scope_tokens.end() &&
            hub->live_tokens.find(scope_it->second) != hub->live_tokens.end()) {
            // 父线程仍在 `join()` 等待本辅助线程完全退出（最后一轮中仍可能有更高编号用户
            // pthread 析构器运行）；保留表项且不把该作用域线程标入分离末轮回收路径，
            // 直到父线程 `join()` 返回后立即通过 `ray_ctx_release_token` +
            // `ray_ctx_purge_thread_scope` 回收（该 `uid` 永不复用）。
            return;
        }
        // 标记已进入 glibc 末轮析构（仅针对非存活作用域线程）。
        (void)hub->thread_in_final_tsd_pass(true);
        hub->finish_detached_thread_cleanup_locked(tid);
    }

    bool ensure_thread_cleanup_registered() {
        if (!cleanup_key_valid) {
            return false;
        }
        if (pthread_getspecific(cleanup_key) != nullptr) {
            return true;
        }
        return pthread_setspecific(cleanup_key, this) == 0;
    }
};
static_assert(alignof(ProcessContextHub) >= 8,
              "ProcessContextHub pointer low 3 bits must be free for multi-pass pthread cleanup");

static std::atomic<ray::internal::RemoteFunction *> g_shared_actor_state_id_fn{nullptr};
static std::atomic<ProcessContextHub *> g_bound_context_hub{nullptr};

static constexpr const char kSharedHubQueryTag[4] = {'\x01', 'h', 'u', 'b'};

static void merge_installed_rust_functions_into(ProcessContextHub *hub) {
    if (!hub) return;
    std::vector<std::string> local_names;
    {
        std::lock_guard<std::mutex> lock(rust_functions_mutex());
        const auto &installed = get_installed_rust_functions();
        local_names.reserve(installed.size());
        for (const auto &name : installed) {
            local_names.push_back(name);
        }
    }
    if (!local_names.empty()) {
        std::lock_guard<std::mutex> lock(hub->mutex);
        for (const auto &name : local_names) {
            hub->registered_rust_functions.insert(name);
        }
    }
}

static ProcessContextHub *query_shared_hub_from_fn(ray::internal::RemoteFunction *fn) {
    if (!fn) return nullptr;
    ray::internal::ArgsBufferList query_args;
    msgpack::sbuffer tag(sizeof(kSharedHubQueryTag));
    tag.write(kSharedHubQueryTag, sizeof(kSharedHubQueryTag));
    query_args.push_back(std::move(tag));
    msgpack::sbuffer resp = (*fn)(query_args);
    uint64_t raw = ray::internal::Serializer::Deserialize<uint64_t>(resp.data(), resp.size());
    return reinterpret_cast<ProcessContextHub *>(static_cast<uintptr_t>(raw));
}

/// 确认给定代码地址 `addr` 所在的镜像在进程生命周期内常驻不可卸载：
/// - 通过 `dl_iterate_phdr` 检查 `addr` 是否落在主可执行文件（`dlpi_name` 为空）的
///   任意 `PT_LOAD` 段区间 `[dlpi_addr + p_vaddr, dlpi_addr + p_vaddr + p_memsz)` 内
///   （兼容 PIE 与非 PIE 可执行文件）；主可执行文件不可被 `dlclose()` 卸载，直接返回 `true`；
/// - 否则通过 `dladdr` + `dlopen(path, RTLD_NOW | RTLD_NOLOAD | RTLD_NODELETE)` 钉驻该共享库，
///   仅在成功返回非空句柄时返回 `true`。
/// 若返回 `false`，调用方必须拒绝安装 hub、闭包或外部回调指针，避免后续 `dlclose()` 卸载代码页。
/// 必须在 `with_process_loader_lock` 之外调用，避免 `dl_iterate_phdr` 与 `dlopen` 锁序冲突。
static bool pin_address_image_resident(const void *addr) {
    if (addr == nullptr) {
        return false;
    }
    const uintptr_t target_addr = reinterpret_cast<uintptr_t>(addr);
    struct MainExeCheck {
        uintptr_t target_addr;
        bool is_main_exe;
    };
    MainExeCheck check{target_addr, false};
    dl_iterate_phdr(
        [](struct dl_phdr_info *phdr, size_t, void *data) -> int {
            auto *c = static_cast<MainExeCheck *>(data);
            if (phdr->dlpi_name == nullptr || phdr->dlpi_name[0] == '\0') {
                for (ElfW(Half) i = 0; i < phdr->dlpi_phnum; ++i) {
                    const auto &seg = phdr->dlpi_phdr[i];
                    if (seg.p_type == PT_LOAD) {
                        const uintptr_t seg_start =
                            static_cast<uintptr_t>(phdr->dlpi_addr) + seg.p_vaddr;
                        const uintptr_t seg_end = seg_start + seg.p_memsz;
                        if (c->target_addr >= seg_start && c->target_addr < seg_end) {
                            c->is_main_exe = true;
                            break;
                        }
                    }
                }
                return 1;
            }
            return 0;
        },
        &check);
    if (check.is_main_exe) {
        return true;
    }
    Dl_info info{};
    if (dladdr(addr, &info) == 0 || info.dli_fname == nullptr || info.dli_fname[0] == '\0') {
        return false;
    }
    return dlopen(info.dli_fname, RTLD_NOW | RTLD_NOLOAD | RTLD_NODELETE) != nullptr;
}

static bool ensure_current_image_pinned_resident() {
    // 缓存本镜像的钉驻状态（不跨 `dlopen`/`dl_iterate_phdr` 持互斥锁以避免与 loader lock 成环）。
    static std::atomic<int> state{0};  // 0 = 未尝试，1 = 已钉驻，2 = 失败
    int cur = state.load(std::memory_order_acquire);
    if (cur != 0) {
        return cur == 1;
    }
    const bool ok =
        pin_address_image_resident(reinterpret_cast<const void *>(&pin_address_image_resident));
    state.store(ok ? 1 : 2, std::memory_order_release);
    return ok;
}

static void init_shared_actor_state_id_fn() {
    static std::mutex init_mutex;
    std::lock_guard<std::mutex> lock(init_mutex);
    if (g_shared_actor_state_id_fn.load(std::memory_order_acquire) != nullptr &&
        g_bound_context_hub.load(std::memory_order_acquire) != nullptr) {
        return;
    }

    try {
        // 加载期先核验已加载 `libray_api.so` 版本，避免版本不匹配时在 `ray_init()`
        // 报告错误之前就按当前构建布局解引用 `FunctionManager`。
        std::string ver_err;
        if (!rayrust_abi::verify_loaded_sdk_version(ver_err)) {
            return;
        }
        std::string abi_err;
        auto get_fm = rayrust_abi::resolve_get_function_manager(abi_err);
        if (get_fm == nullptr) {
            return;
        }
        std::string ignored_err;
        auto get_inst = rayrust_abi::resolve_abstract_runtime_get_instance(ignored_err);

        static const std::string kKey(kActorStateIdCounterKey);
        ProcessContextHub *resolved_hub = nullptr;
        bool need_create = false;

        // 第一阶段：只读查找是否已有其他常驻镜像安装了唯一 hub，避免把次级可卸载 `.so` 误钉驻。
        with_process_loader_lock([&]() {
            auto &fm = get_fm();
            if (auto *existing = fm.GetFunction(kKey)) {
                g_shared_actor_state_id_fn.store(existing, std::memory_order_release);
                if (ProcessContextHub *shared_hub = query_shared_hub_from_fn(existing)) {
                    g_bound_context_hub.store(shared_hub, std::memory_order_release);
                    resolved_hub = shared_hub;
                }
                return;
            }
            if (!is_runtime_initialized_with(get_inst)) {
                need_create = true;
            }
        });

        // 第二阶段：当前镜像将成为 hub 持有者。先在 `dl_iterate_phdr` 锁外确认本镜像已永久驻留；
        // 若无法钉驻，严禁安装 hub 与闭包，防止后续 `dlclose()` 留下悬空回调。
        if (resolved_hub == nullptr && need_create && ensure_current_image_pinned_resident()) {
            with_process_loader_lock([&]() {
                auto &fm = get_fm();
                if (auto *existing = fm.GetFunction(kKey)) {
                    g_shared_actor_state_id_fn.store(existing, std::memory_order_release);
                    if (ProcessContextHub *shared_hub = query_shared_hub_from_fn(existing)) {
                        g_bound_context_hub.store(shared_hub, std::memory_order_release);
                        resolved_hub = shared_hub;
                    }
                    return;
                }
                if (is_runtime_initialized_with(get_inst)) {
                    return;
                }

                auto counter = std::make_shared<std::atomic<uint64_t>>(1);
                // 先由 `unique_ptr` 持有，仅在 `fn_map.emplace` 成功发布后才 `release()` 给
                // 空 deleter 的 `shared_ptr`，确保异常或并发未插入时自动回收 hub 与 cleanup_key。
                auto owned_hub = std::make_unique<ProcessContextHub>();
                ProcessContextHub *raw_hub = owned_hub.get();
                std::shared_ptr<ProcessContextHub> shared_hub(
                    raw_hub, [](ProcessContextHub *) {});
                auto [map_ref, _] = fm.GetRemoteFunctions();
                auto &fn_map = const_cast<ray::internal::RemoteFunctionMap_t &>(map_ref);
                auto [it, inserted] = fn_map.emplace(
                    kKey,
                    [counter, shared_hub](const ray::internal::ArgsBufferList &args)
                        -> msgpack::sbuffer {
                        if (args.size() == 1 && args[0].size() == sizeof(kSharedHubQueryTag) &&
                            std::memcmp(args[0].data(), kSharedHubQueryTag,
                                        sizeof(kSharedHubQueryTag)) == 0) {
                            uint64_t raw = static_cast<uint64_t>(
                                reinterpret_cast<uintptr_t>(shared_hub.get()));
                            return ray::internal::Serializer::Serialize(raw);
                        }
                        uint64_t next_id = counter->fetch_add(1, std::memory_order_relaxed);
                        return ray::internal::Serializer::Serialize(next_id);
                    });
                if (inserted) {
                    owned_hub.release();
                    g_shared_actor_state_id_fn.store(&it->second, std::memory_order_release);
                    g_bound_context_hub.store(raw_hub, std::memory_order_release);
                    resolved_hub = raw_hub;
                } else {
                    g_shared_actor_state_id_fn.store(&it->second, std::memory_order_release);
                    if (ProcessContextHub *existing_hub =
                            query_shared_hub_from_fn(&it->second)) {
                        g_bound_context_hub.store(existing_hub, std::memory_order_release);
                        resolved_hub = existing_hub;
                    }
                }
            });
        }
        if (resolved_hub != nullptr) {
            merge_installed_rust_functions_into(resolved_hub);
        }
    } catch (...) {
        // 加载阶段初始化失败时保持 nullptr，绝不退化到私有 hub 造成跨镜像令牌分裂。
    }
}

static ProcessContextHub *try_active_context_hub() {
    ProcessContextHub *hub = g_bound_context_hub.load(std::memory_order_acquire);
    if (hub != nullptr) {
        return hub;
    }
    init_shared_actor_state_id_fn();
    return g_bound_context_hub.load(std::memory_order_acquire);
}

static ProcessContextHub *active_context_hub() {
    ProcessContextHub *hub = try_active_context_hub();
    if (hub == nullptr) {
        std::fprintf(stderr,
                     "[rayrust] fatal: failed to resolve process-wide ProcessContextHub; "
                     "refusing to fall back to a private hub\n");
        std::abort();
    }
    return hub;
}

static ThreadErrorSlot *try_shared_error_slot(bool init_hub) {
    ProcessContextHub *hub = init_hub ? try_active_context_hub()
                                      : g_bound_context_hub.load(std::memory_order_acquire);
    if (hub == nullptr || hub->get_thread_error_slot == nullptr) {
        return nullptr;
    }
    return hub->get_thread_error_slot();
}

static bool can_allocate_error_overflow() {
    ProcessContextHub *hub = g_bound_context_hub.load(std::memory_order_acquire);
    if (hub == nullptr || !hub->cleanup_key_valid || hub->thread_in_error_teardown(false)) {
        return false;
    }
    // 若 `pthread_setspecific` 失败，绝不分配无析构器兜底的溢出堆缓冲。
    return hub->ensure_thread_cleanup_registered();
}

static bool try_ensure_context_hub_ready() {
    return try_active_context_hub() != nullptr;
}

static std::mutex &shared_function_manager_mutex() {
    return active_context_hub()->function_manager_mutex;
}

RegistrationTicket::RegistrationTicket() {
    RegistrationGate &gate = active_context_hub()->registration_gate;
    std::lock_guard<std::mutex> lock(gate.mutex);
    if (gate.frozen) {
        entered = false;
        return;
    }
    ++gate.in_flight;
    entered = true;
}

RegistrationTicket::~RegistrationTicket() {
    if (!entered) return;
    RegistrationGate &gate = active_context_hub()->registration_gate;
    std::lock_guard<std::mutex> lock(gate.mutex);
    --gate.in_flight;
    if (gate.in_flight == 0) {
        gate.drained.notify_all();
    }
}

static void freeze_registrations_and_wait() {
    RegistrationGate &gate = active_context_hub()->registration_gate;
    std::unique_lock<std::mutex> lock(gate.mutex);
    gate.frozen = true;
    gate.drained.wait(lock, [&] { return gate.in_flight == 0; });
}

static void unfreeze_registrations() {
    RegistrationGate &gate = active_context_hub()->registration_gate;
    std::lock_guard<std::mutex> lock(gate.mutex);
    gate.frozen = false;
}

struct RegistrationFreezeGuard {
    bool active = false;
    bool committed = false;

    explicit RegistrationFreezeGuard(bool should_freeze) {
        if (should_freeze) {
            freeze_registrations_and_wait();
            active = true;
        }
    }

    void commit() { committed = true; }

    ~RegistrationFreezeGuard() {
        if (active && !committed) {
            unfreeze_registrations();
        }
    }

    RegistrationFreezeGuard(const RegistrationFreezeGuard &) = delete;
    RegistrationFreezeGuard &operator=(const RegistrationFreezeGuard &) = delete;
};

static uint64_t current_thread_key_for(ProcessContextHub *hub, bool allocate) {
    return hub->thread_uid(allocate);
}

template <typename T>
static ray_bytes_t pack_pod_vec(const std::vector<T> &vec) {
    if (vec.empty()) {
        return ray_bytes_t{nullptr, 0};
    }
    const size_t total = vec.size() * sizeof(T);
    char *buf = static_cast<char *>(std::malloc(total));
    if (!buf) {
        // 绝不把非空快照在 OOM 时伪装成空快照返回，避免调用方恢复空列表擦除活跃重入守卫。
        std::fprintf(stderr,
                     "[rayrust] fatal: out of memory allocating context snapshot (%zu bytes)\n",
                     total);
        std::abort();
    }
    std::memcpy(buf, vec.data(), total);
    return ray_bytes_t{buf, total};
}

static void prune_held_locked(const std::unordered_set<uint64_t> &live,
                              std::vector<ray_held_actor_entry_t> &vec) {
    vec.erase(
        std::remove_if(vec.begin(), vec.end(),
                       [&](const ray_held_actor_entry_t &e) {
                           return live.find(e.token_id) == live.end();
                       }),
        vec.end());
}

static void prune_tokens_locked(const std::unordered_set<uint64_t> &live,
                                std::vector<uint64_t> &vec) {
    vec.erase(
        std::remove_if(vec.begin(), vec.end(),
                       [&](uint64_t tok) { return live.find(tok) == live.end(); }),
        vec.end());
}

}  // namespace

__attribute__((constructor))
static void rayrust_init_shared_state_id_counter_ctor() {
    init_shared_actor_state_id_fn();
}

uint64_t ray_next_actor_state_id(void) {
    ray::internal::RemoteFunction *fn =
        g_shared_actor_state_id_fn.load(std::memory_order_acquire);
    if (fn == nullptr) {
        return 0;
    }
    try {
        ray::internal::ArgsBufferList empty_args;
        msgpack::sbuffer buf = (*fn)(empty_args);
        return ray::internal::Serializer::Deserialize<uint64_t>(buf.data(), buf.size());
    } catch (...) {
        return 0;
    }
}

void ray_run_actor_cleanup_hooks(void) {
    // 脱离 Ray 任务派发通道：通过进程已加载 ELF 共享对象列表（dl_iterate_phdr +
    // RTLD_NOLOAD）查找并调用每个 worker .so 导出的强类型清理符号
    // `__rayrust_internal_release_all_actor_ptrs`。回调中仅收集路径，退出后再打开句柄
    // 并调用，避免在动态链接器内部锁内重入。
    try {
        std::vector<std::string> so_names;
        dl_iterate_phdr(
            [](struct dl_phdr_info *info, size_t, void *data) -> int {
                if (info && info->dlpi_name && info->dlpi_name[0] != '\0') {
                    auto *out = static_cast<std::vector<std::string> *>(data);
                    out->emplace_back(info->dlpi_name);
                }
                return 0;
            },
            &so_names);

        std::unordered_set<void *> invoked;
        for (const auto &name : so_names) {
            void *handle = dlopen(name.c_str(), RTLD_LAZY | RTLD_NOLOAD);
            if (!handle) {
                continue;
            }
            void *sym = dlsym(handle, "__rayrust_internal_release_all_actor_ptrs");
            if (sym != nullptr && invoked.insert(sym).second) {
                using CleanupFn = void (*)(void);
                auto fn = reinterpret_cast<CleanupFn>(sym);
                fn();
            }
            dlclose(handle);
        }
    } catch (...) {
        // Rust 清理符号内部已通过 SafeDropActor / catch_unwind 吞掉 panic。
    }
}

static constexpr uint8_t kLocalTaskEnvelopeMarker = 0xc1;  // msgpack 规范永久保留禁用字节
static constexpr size_t kLocalTaskEnvelopeSize = 1 + 16 + sizeof(uint64_t);

static void record_registered_rust_function(const std::string &func_name) {
    ProcessContextHub *hub = active_context_hub();
    std::lock_guard<std::mutex> lock(hub->mutex);
    hub->registered_rust_functions.insert(func_name);
}

static uint64_t append_local_task_context_envelope(const std::string &func_name,
                                                   std::vector<ray::internal::TaskArg> &task_args) {
    ProcessContextHub *hub = active_context_hub();
    const uint64_t tid = current_thread_key_for(hub, false);
    if (tid == 0) {
        return 0;
    }
    LocalTaskContext ctx;
    uint64_t ctx_id = 0;
    {
        std::lock_guard<std::mutex> lock(hub->mutex);
        hub->purge_if_scope_expired_locked(tid);
        // 仅对确认由 Rust `invoke_rust_function` 派发的函数追加上下文信封，绝不向
        // 原生 C++ `RAY_REMOTE` 函数传递额外参数。
        if (hub->registered_rust_functions.find(func_name) ==
            hub->registered_rust_functions.end()) {
            return 0;
        }
        auto hit = hub->thread_held_actors.find(tid);
        if (hit != hub->thread_held_actors.end()) {
            prune_held_locked(hub->live_tokens, hit->second);
            ctx.held_actors = hit->second;
            if (hit->second.empty()) {
                hub->thread_held_actors.erase(hit);
            }
        }
        auto cit = hub->thread_cb_tokens.find(tid);
        if (cit != hub->thread_cb_tokens.end()) {
            prune_tokens_locked(hub->live_tokens, cit->second);
            ctx.cb_tokens = cit->second;
            if (cit->second.empty()) {
                hub->thread_cb_tokens.erase(cit);
            }
        }
        if (ctx.held_actors.empty() && ctx.cb_tokens.empty()) {
            return 0;
        }
        // O(1) 入表：过期令牌在任务消费信封时清理，未消费条目在 `ray_shutdown` 统一回收。
        ctx_id = hub->next_task_ctx_id.fetch_add(1, std::memory_order_relaxed);
        hub->local_task_contexts.emplace(ctx_id, std::move(ctx));
    }

    uint8_t envelope[kLocalTaskEnvelopeSize];
    envelope[0] = kLocalTaskEnvelopeMarker;
    std::memcpy(envelope + 1, hub->envelope_magic, 16);
    std::memcpy(envelope + 17, &ctx_id, sizeof(uint64_t));

    ray::internal::TaskArg env_arg;
    env_arg.buf = msgpack::sbuffer(kLocalTaskEnvelopeSize);
    env_arg.buf->write(reinterpret_cast<const char *>(envelope), kLocalTaskEnvelopeSize);
    task_args.push_back(std::move(env_arg));
    return ctx_id;
}

static bool try_take_local_task_context(const msgpack::sbuffer &tail_buf, LocalTaskContext &out) {
    if (tail_buf.size() != kLocalTaskEnvelopeSize) {
        return false;
    }
    const auto *bytes = reinterpret_cast<const uint8_t *>(tail_buf.data());
    if (bytes[0] != kLocalTaskEnvelopeMarker) {
        return false;
    }
    ProcessContextHub *hub = active_context_hub();
    if (std::memcmp(bytes + 1, hub->envelope_magic, 16) != 0) {
        return false;
    }
    uint64_t ctx_id = 0;
    std::memcpy(&ctx_id, bytes + 17, sizeof(uint64_t));
    std::lock_guard<std::mutex> lock(hub->mutex);
    auto it = hub->local_task_contexts.find(ctx_id);
    if (it != hub->local_task_contexts.end()) {
        out = std::move(it->second);
        hub->local_task_contexts.erase(it);
        prune_held_locked(hub->live_tokens, out.held_actors);
        prune_tokens_locked(hub->live_tokens, out.cb_tokens);
    }
    // 魔数与 0xc1 标记已唯一识别本进程内部信封：即使其中所有父令牌均已过期也必须剥离，
    // 绝不把 25 字节信封当成多余参数传给用户回调。
    return true;
}

static void clear_local_task_contexts() {
    ProcessContextHub *hub = active_context_hub();
    std::lock_guard<std::mutex> lock(hub->mutex);
    hub->local_task_contexts.clear();
}

static void discard_local_task_context(uint64_t ctx_id) {
    if (ctx_id == 0) return;
    ProcessContextHub *hub = active_context_hub();
    std::lock_guard<std::mutex> lock(hub->mutex);
    hub->local_task_contexts.erase(ctx_id);
}

uint64_t ray_ctx_alloc_token(void) {
    ProcessContextHub *hub = active_context_hub();
    const uint64_t tok = hub->next_token_id.fetch_add(1, std::memory_order_relaxed);
    std::lock_guard<std::mutex> lock(hub->mutex);
    hub->live_tokens.insert(tok);
    return tok;
}

void ray_ctx_release_token(uint64_t token_id) {
    if (token_id == 0) return;
    ProcessContextHub *hub = try_active_context_hub();
    if (hub == nullptr) return;
    std::lock_guard<std::mutex> lock(hub->mutex);
    hub->live_tokens.erase(token_id);
    hub->reap_token_locked(token_id);
}

bool ray_ctx_is_token_live(uint64_t token_id) {
    if (token_id == 0) return false;
    ProcessContextHub *hub = try_active_context_hub();
    if (hub == nullptr) return false;
    std::lock_guard<std::mutex> lock(hub->mutex);
    return hub->live_tokens.find(token_id) != hub->live_tokens.end();
}

bool ray_ctx_held_actor_try_push(uint64_t actor_id, uint64_t token_id) {
    ProcessContextHub *hub = active_context_hub();
    const uint64_t tid = current_thread_key_for(hub, true);
    std::lock_guard<std::mutex> lock(hub->mutex);
    hub->purge_if_scope_expired_locked(tid);
    auto &vec = hub->thread_held_actors[tid];
    prune_held_locked(hub->live_tokens, vec);
    for (const auto &e : vec) {
        if (e.actor_id == actor_id) {
            return true;
        }
    }
    vec.push_back(ray_held_actor_entry_t{actor_id, token_id});
    // 始终将存活令牌登记进倒排索引：即便首次写入发生在 glibc 末轮原生析构器（不再有下一轮
    // `on_thread_exit`），令牌释放时也会按 O(1) 立即裁剪回收；而存活线程的执行器标记不受影响。
    hub->index_reapable_token_locked(tid, token_id);
    if (!hub->thread_in_final_tsd_pass(false)) {
        hub->ensure_thread_cleanup_registered();
    }
    return false;
}

void ray_ctx_held_actor_pop(uint64_t actor_id, uint64_t token_id) {
    ProcessContextHub *hub = active_context_hub();
    const uint64_t tid = current_thread_key_for(hub, false);
    if (tid == 0) return;
    std::lock_guard<std::mutex> lock(hub->mutex);
    hub->purge_if_scope_expired_locked(tid);
    auto it = hub->thread_held_actors.find(tid);
    if (it == hub->thread_held_actors.end()) return;
    auto &vec = it->second;
    vec.erase(
        std::remove_if(vec.begin(), vec.end(),
                       [&](const ray_held_actor_entry_t &e) {
                           return (e.actor_id == actor_id && e.token_id == token_id) ||
                                  hub->live_tokens.find(e.token_id) == hub->live_tokens.end();
                       }),
        vec.end());
    if (vec.empty()) {
        hub->thread_held_actors.erase(it);
    }
}

ray_bytes_t ray_ctx_held_actor_snapshot(void) {
    ProcessContextHub *hub = try_active_context_hub();
    if (hub == nullptr) return ray_bytes_t{nullptr, 0};
    const uint64_t tid = current_thread_key_for(hub, false);
    if (tid == 0) return ray_bytes_t{nullptr, 0};
    std::vector<ray_held_actor_entry_t> out;
    {
        std::lock_guard<std::mutex> lock(hub->mutex);
        hub->purge_if_scope_expired_locked(tid);
        auto it = hub->thread_held_actors.find(tid);
        if (it != hub->thread_held_actors.end()) {
            prune_held_locked(hub->live_tokens, it->second);
            out = it->second;
            if (it->second.empty()) {
                hub->thread_held_actors.erase(it);
            }
        }
    }
    return pack_pod_vec(out);
}

ray_bytes_t ray_ctx_held_actor_swap(const ray_held_actor_entry_t *entries,
                                    size_t count,
                                    bool merge) {
    ProcessContextHub *hub = try_active_context_hub();
    if (hub == nullptr) return ray_bytes_t{nullptr, 0};
    const uint64_t tid = current_thread_key_for(hub, count > 0);
    if (tid == 0) return ray_bytes_t{nullptr, 0};
    ray_bytes_t prev_bytes{nullptr, 0};
    {
        std::lock_guard<std::mutex> lock(hub->mutex);
        hub->purge_if_scope_expired_locked(tid);
        std::vector<ray_held_actor_entry_t> prev;
        auto it = hub->thread_held_actors.find(tid);
        if (it != hub->thread_held_actors.end()) {
            prune_held_locked(hub->live_tokens, it->second);
            prev = it->second;
        }
        // 在提交表修改之前先完成旧快照内存分配，避免分配失败擦除活跃重入守卫。
        prev_bytes = pack_pod_vec(prev);
        std::vector<ray_held_actor_entry_t> next;
        std::unordered_set<std::pair<uint64_t, uint64_t>, HeldEntryHash> seen;
        if (merge) {
            next.reserve(prev.size() + count);
            for (const auto &e : prev) {
                if (hub->live_tokens.find(e.token_id) != hub->live_tokens.end() &&
                    seen.insert({e.actor_id, e.token_id}).second) {
                    next.push_back(e);
                }
            }
        } else {
            next.reserve(count);
        }
        if (entries != nullptr && count > 0) {
            for (size_t i = 0; i < count; ++i) {
                const auto &e = entries[i];
                if (hub->live_tokens.find(e.token_id) != hub->live_tokens.end() &&
                    seen.insert({e.actor_id, e.token_id}).second) {
                    next.push_back(e);
                }
            }
        }
        if (next.empty()) {
            hub->thread_held_actors.erase(tid);
        } else {
            for (const auto &e : next) {
                hub->index_reapable_token_locked(tid, e.token_id);
            }
            hub->thread_held_actors[tid] = std::move(next);
            if (!hub->thread_in_final_tsd_pass(false)) {
                hub->ensure_thread_cleanup_registered();
            }
        }
    }
    return prev_bytes;
}

ray_bytes_t ray_ctx_cb_tokens_snapshot(void) {
    ProcessContextHub *hub = try_active_context_hub();
    if (hub == nullptr) return ray_bytes_t{nullptr, 0};
    const uint64_t tid = current_thread_key_for(hub, false);
    if (tid == 0) return ray_bytes_t{nullptr, 0};
    std::vector<uint64_t> out;
    {
        std::lock_guard<std::mutex> lock(hub->mutex);
        hub->purge_if_scope_expired_locked(tid);
        auto it = hub->thread_cb_tokens.find(tid);
        if (it != hub->thread_cb_tokens.end()) {
            prune_tokens_locked(hub->live_tokens, it->second);
            out = it->second;
            if (it->second.empty()) {
                hub->thread_cb_tokens.erase(it);
            }
        }
    }
    return pack_pod_vec(out);
}

ray_bytes_t ray_ctx_cb_tokens_swap(const uint64_t *tokens,
                                   size_t count,
                                   bool merge) {
    ProcessContextHub *hub = try_active_context_hub();
    if (hub == nullptr) return ray_bytes_t{nullptr, 0};
    const uint64_t tid = current_thread_key_for(hub, count > 0);
    if (tid == 0) return ray_bytes_t{nullptr, 0};
    ray_bytes_t prev_bytes{nullptr, 0};
    {
        std::lock_guard<std::mutex> lock(hub->mutex);
        hub->purge_if_scope_expired_locked(tid);
        std::vector<uint64_t> prev;
        auto it = hub->thread_cb_tokens.find(tid);
        if (it != hub->thread_cb_tokens.end()) {
            prune_tokens_locked(hub->live_tokens, it->second);
            prev = it->second;
        }
        // 在提交表修改之前先完成旧快照内存分配。
        prev_bytes = pack_pod_vec(prev);
        std::vector<uint64_t> next;
        std::unordered_set<uint64_t> seen;
        if (merge) {
            next.reserve(prev.size() + count);
            for (uint64_t tok : prev) {
                if (hub->live_tokens.find(tok) != hub->live_tokens.end() &&
                    seen.insert(tok).second) {
                    next.push_back(tok);
                }
            }
        } else {
            next.reserve(count);
        }
        if (tokens != nullptr && count > 0) {
            for (size_t i = 0; i < count; ++i) {
                uint64_t tok = tokens[i];
                if (hub->live_tokens.find(tok) != hub->live_tokens.end() &&
                    seen.insert(tok).second) {
                    next.push_back(tok);
                }
            }
        }
        if (next.empty()) {
            hub->thread_cb_tokens.erase(tid);
        } else {
            for (uint64_t tok : next) {
                hub->index_reapable_token_locked(tid, tok);
            }
            hub->thread_cb_tokens[tid] = std::move(next);
            if (!hub->thread_in_final_tsd_pass(false)) {
                hub->ensure_thread_cleanup_registered();
            }
        }
    }
    return prev_bytes;
}

void ray_ctx_executor_enter(void) {
    ProcessContextHub *hub = try_active_context_hub();
    if (hub == nullptr) return;
    const uint64_t tid = current_thread_key_for(hub, true);
    std::lock_guard<std::mutex> lock(hub->mutex);
    hub->purge_if_scope_expired_locked(tid);
    hub->thread_executor_depth[tid] += 1;
    hub->ensure_thread_cleanup_registered();
}

void ray_ctx_executor_leave(void) {
    ProcessContextHub *hub = try_active_context_hub();
    if (hub == nullptr) return;
    const uint64_t tid = current_thread_key_for(hub, false);
    if (tid == 0) return;
    std::lock_guard<std::mutex> lock(hub->mutex);
    hub->purge_if_scope_expired_locked(tid);
    auto it = hub->thread_executor_depth.find(tid);
    if (it == hub->thread_executor_depth.end()) return;
    if (it->second <= 1) {
        hub->thread_executor_depth.erase(it);
    } else {
        it->second -= 1;
    }
}

bool ray_ctx_is_on_tokio_executor(void) {
    ProcessContextHub *hub = try_active_context_hub();
    if (hub == nullptr) return false;
    const uint64_t tid = current_thread_key_for(hub, false);
    if (tid == 0) return false;
    std::lock_guard<std::mutex> lock(hub->mutex);
    hub->purge_if_scope_expired_locked(tid);
    auto it = hub->thread_executor_depth.find(tid);
    return it != hub->thread_executor_depth.end() && it->second > 0;
}

uint32_t ray_ctx_blocking_depth_swap(uint32_t new_depth) {
    ProcessContextHub *hub = try_active_context_hub();
    if (hub == nullptr) return 0;
    const uint64_t tid = current_thread_key_for(hub, new_depth > 0);
    if (tid == 0) return 0;
    std::lock_guard<std::mutex> lock(hub->mutex);
    hub->purge_if_scope_expired_locked(tid);
    uint32_t prev = 0;
    auto it = hub->thread_blocking_depth.find(tid);
    if (it != hub->thread_blocking_depth.end()) {
        prev = it->second;
    }
    if (new_depth == 0) {
        hub->thread_blocking_depth.erase(tid);
    } else {
        hub->thread_blocking_depth[tid] = new_depth;
        hub->ensure_thread_cleanup_registered();
    }
    return prev;
}

uint32_t ray_ctx_blocking_depth_get(void) {
    ProcessContextHub *hub = try_active_context_hub();
    if (hub == nullptr) return 0;
    const uint64_t tid = current_thread_key_for(hub, false);
    if (tid == 0) return 0;
    std::lock_guard<std::mutex> lock(hub->mutex);
    hub->purge_if_scope_expired_locked(tid);
    auto it = hub->thread_blocking_depth.find(tid);
    return it != hub->thread_blocking_depth.end() ? it->second : 0;
}

bool ray_ctx_has_thread_cleanup_key(void) {
    ProcessContextHub *hub = try_active_context_hub();
    if (hub == nullptr) return false;
    const uint64_t tid = current_thread_key_for(hub, false);
    std::lock_guard<std::mutex> lock(hub->mutex);
    if (tid != 0) {
        hub->purge_if_scope_expired_locked(tid);
    }
    if (hub->cleanup_key_valid) return true;
    if (tid == 0) return false;
    auto it = hub->thread_scope_tokens.find(tid);
    return it != hub->thread_scope_tokens.end() &&
           hub->live_tokens.find(it->second) != hub->live_tokens.end();
}

uint64_t ray_ctx_bind_thread_scope(uint64_t scope_token) {
    ProcessContextHub *hub = try_active_context_hub();
    if (hub == nullptr || scope_token == 0) {
        return 0;
    }
    // `thread_uid(true)` 来自常驻 hub 创建者镜像内的 `.tbss` 永不复用 64 位 ID，
    // 绝不依赖 `pthread_key_t`，不会失败也不会与复用 `pthread_t` 的新线程碰撞。
    const uint64_t tid = current_thread_key_for(hub, true);
    std::lock_guard<std::mutex> lock(hub->mutex);
    hub->purge_if_scope_expired_locked(tid);
    hub->thread_scope_tokens[tid] = scope_token;
    hub->ensure_thread_cleanup_registered();
    return tid;
}

void ray_ctx_purge_thread_scope(uint64_t tid, uint64_t scope_token) {
    if (tid == 0 || scope_token == 0) return;
    ProcessContextHub *hub = try_active_context_hub();
    if (hub == nullptr) return;
    std::lock_guard<std::mutex> lock(hub->mutex);
    auto it = hub->thread_scope_tokens.find(tid);
    if (it != hub->thread_scope_tokens.end() && it->second == scope_token) {
        hub->thread_scope_tokens.erase(it);
        hub->reapable_uid_deps.erase(tid);
        hub->thread_held_actors.erase(tid);
        hub->thread_cb_tokens.erase(tid);
        hub->thread_executor_depth.erase(tid);
        hub->thread_blocking_depth.erase(tid);
    }
}

void ray_ctx_clear_current_thread(void) {
    ProcessContextHub *hub = try_active_context_hub();
    if (hub == nullptr) return;
    const uint64_t tid = current_thread_key_for(hub, false);
    if (tid == 0) return;
    std::lock_guard<std::mutex> lock(hub->mutex);
    // 与 `on_thread_exit` 保持一致：若分离线程在退出时仍有父弱锁/回调令牌存活
    // （保护随后运行的原生 pthread 析构器），暂留其永不复用的 64 位 `uid` 待惰性回收。
    hub->finish_detached_thread_cleanup_locked(tid);
}

// ─── Helpers ──────────────────────────────────────────────────

/// Copy a std::string (may contain null bytes) into a heap-allocated ray_bytes_t.
///
/// 空串也要拿到非空指针：`malloc(0)` 允许返回 null，而 Rust 侧的 `CBytesGuard`
/// 把 null 当成错误（见 `crates/rayrust-sys/src/lib.rs` 中的 `CBytesGuard`），本地模式未配置
/// namespace 时就会把 `""` 读成失败。
static ray_bytes_t dup_bytes(const std::string &s) {
    char *data = static_cast<char *>(std::malloc(s.size() ? s.size() : 1));
    if (!data) {
        // 所有返回 ray_bytes_t 的入口都经由这里复制结果，OOM 必须留下错误信息，
        // 否则 Rust 侧看到的是「null 指针 + RAY_ERROR_KIND_NONE」，与成功返回的
        // 空结果无法区分。
        set_last_error("out of memory copying the result bytes");
        return ray_bytes_t{nullptr, 0};
    }
    std::memcpy(data, s.data(), s.size());
    return ray_bytes_t{data, s.size()};
}

/// Decode a hex-encoded string into raw bytes (binary-safe).
/// Returns empty string on malformed input.
static std::string hex_decode(const std::string &hex) {
    if (hex.size() % 2 != 0) return {};
    std::string out;
    out.reserve(hex.size() / 2);
    auto hex_val = [](char c) -> int {
        if (c >= '0' && c <= '9') return c - '0';
        if (c >= 'a' && c <= 'f') return c - 'a' + 10;
        if (c >= 'A' && c <= 'F') return c - 'A' + 10;
        return -1;
    };
    for (size_t i = 0; i < hex.size(); i += 2) {
        int hi = hex_val(hex[i]);
        int lo = hex_val(hex[i + 1]);
        if (hi < 0 || lo < 0) return {};
        out.push_back(static_cast<char>((hi << 4) | lo));
    }
    return out;
}

/// `ray::PlacementGroupID::kLength`：14 个唯一字节 + 4 字节 JobID
/// （src/ray/common/id.h:300-306）。wheel 不带 id.h（见 #19），常量在此手抄；
/// `PlacementGroupID::FromBinary` 对非空且长度不符的输入 RAY_CHECK 终止进程，
/// 所以每个拿到 group id 的入口都在进 SDK 之前按它检查长度。
static constexpr size_t kPlacementGroupIdLength = 18;

/// `ray::ActorID` 的长度：12 个唯一字节 + 4 字节 JobID
/// （src/ray/common/id.h:124-142）。手抄的原因与 group id 相同：
/// `ActorID::FromBinary` 对非空且长度不符的输入 RAY_CHECK。
static constexpr size_t kActorIdLength = 16;

/// `ray::JobID` 的长度：`JobID::kLength` 是 4（src/ray/common/id.h:105）。
/// `JobID::FromBinary` 同样 RAY_CHECK 长度；`rpc::ActorHandle` 的
/// `creation_job_id`（字段 4）在第一次调用时按它解码，所以载荷校验按它检查。
/// 字段缺省时解码成 nil job id，调用会在 actor 侧终止 worker（见下面的载荷校验注释）。
static constexpr size_t kJobIdLength = 4;

/// group id 的共同前置检查：非空且正好 18 字节。
static int check_placement_group_id(const char *group_id_data, size_t group_id_len) {
    if (!group_id_data || group_id_len == 0) {
        set_last_error("placement group id is empty");
        return -1;
    }
    if (group_id_len != kPlacementGroupIdLength) {
        std::string msg = "placement group id must be " +
                          std::to_string(kPlacementGroupIdLength) + " bytes, got " +
                          std::to_string(group_id_len) + " bytes";
        set_last_error(msg.c_str());
        return -1;
    }
    return 0;
}

/// object id 的共同前置检查：非空且正好 28 字节。
/// `ObjectID::FromBinary` 对非空且长度不符的输入 RAY_CHECK 终止进程，对空串返回
/// nil（src/ray/common/id.h:430-440），长度必须先在这里拒掉：空串变成 nil 之后
/// `get` 报 TimedOut、`wait` 把它当成永不就绪的对象。
static int check_object_id(const char *id_data, size_t id_len) {
    if (!id_data) {
        set_last_error("object id is null");
        return -1;
    }
    if (id_len != ray::ObjectID::kLength) {
        std::string msg = "object id must be "
            + std::to_string(ray::ObjectID::kLength) + " bytes, got "
            + std::to_string(id_len) + " bytes";
        set_last_error(msg.c_str());
        return -1;
    }
    return 0;
}

/// actor id 的共同前置检查：非空且正好 16 字节。理由与 object id 相同：
/// `ActorID::FromBinary` 对长度不符的输入 RAY_CHECK 终止进程
/// （src/ray/common/id.h:430-441）。
static int check_actor_id(const char *id_data, size_t id_len) {
    if (!id_data) {
        set_last_error("actor id is null");
        return -1;
    }
    if (id_len != kActorIdLength) {
        std::string msg = "actor id must be " + std::to_string(kActorIdLength) +
                          " bytes, got " + std::to_string(id_len) + " bytes";
        set_last_error(msg.c_str());
        return -1;
    }
    return 0;
}

/// 校验 `host:port`，`field` 只用于错误消息（`"address"` 或 `"RAY_ADDRESS"`）。
///
/// 分段方式与上游 `ParseAddress`（src/ray/util/network_util.cc:53-73）一致：按最后一个
/// `:` 分成 host 与 port，host 含 `:` 时必须是 `[` 开头 `]` 结尾再把方括号去掉。剩下的每条都必须自己判，
/// 因为下游 `ConfigInternal::SetBootstrapAddress`
/// （cpp/src/ray/config_internal.cc:253-262）对解析不出来的地址 RAY_CHECK 终止进程，
/// `std::from_chars` 只吃前缀且不查范围：`"127.0.0.1:6399abc"` 静默变成端口 6399，
/// `"127.0.0.1:65536"` 交给后续连接，`RAY_CATCH` 拦不住这两条。
///
/// 空串走调用方：集群模式的空地址表示「没有地址」，不是非法形状；环境变量那一路由
/// `ray_init` 无条件调用，空串在那里按「没有 `:`」拒掉，与上游一致。
static int check_bootstrap_address(const char *field,
                                   const std::string &address,
                                   std::string *out_host = nullptr,
                                   int *out_port = nullptr) {
    const std::string prefix =
        std::string(field) + " \"" + address + "\" is not host:port: ";
    const size_t pos = address.find_last_of(':');
    if (pos == std::string::npos) {
        set_last_error((prefix + "no ':' separator").c_str());
        return -1;
    }
    std::string host = address.substr(0, pos);
    const std::string port = address.substr(pos + 1);
    if (host.find(':') != std::string::npos) {
        if (host.size() < 2 || host.front() != '[' || host.back() != ']') {
            set_last_error(
                (prefix + "an IPv6 host must be bracketed, e.g. \"[::1]:6379\"").c_str());
            return -1;
        }
        host = host.substr(1, host.size() - 2);
    }
    if (host.empty()) {
        set_last_error((prefix + "the host is empty").c_str());
        return -1;
    }
    if (port.empty()) {
        set_last_error((prefix + "the port is empty").c_str());
        return -1;
    }
    // 边加边判：超出 65535 立即拒，`value` 不会在多位数上溢出成负数。
    int value = 0;
    for (const char c : port) {
        if (c < '0' || c > '9') {
            set_last_error((prefix + "the port must be decimal digits").c_str());
            return -1;
        }
        value = value * 10 + (c - '0');
        if (value > 65535) {
            set_last_error((prefix + "the port must be 0..=65535").c_str());
            return -1;
        }
    }
    if (out_host != nullptr) *out_host = host;
    if (out_port != nullptr) *out_port = value;
    return 0;
}

/// 把 `j` 读成 `int`，超出 int 范围与浮点值一律拒绝。
///
/// 与 `parse_bundle_index` 同一个原因：wheel 里的 nlohmann 3.9.1 的 `get<int>()`
/// 只有 `static_cast`，`{"max_restarts": 4294967296}` 会静默变成 0（重启关闭），
/// `{"max_concurrency": 2147483648}` 会变成 INT_MIN，`1.9` 会截断成 1。
static int parse_json_int(const nlohmann::json &j, const char *field) {
    if (!j.is_number_integer()) {
        throw std::runtime_error(std::string(field) +
                                 " must be a JSON integer, got " + j.dump());
    }
    const std::string out_of_range =
        std::string(field) + " must be between " +
        std::to_string(std::numeric_limits<int>::min()) + " and " +
        std::to_string(std::numeric_limits<int>::max()) + ", got ";
    if (j.is_number_unsigned()) {
        uint64_t raw = j.get<uint64_t>();
        if (raw > static_cast<uint64_t>(std::numeric_limits<int>::max())) {
            throw std::runtime_error(out_of_range + std::to_string(raw));
        }
        return static_cast<int>(raw);
    }
    int64_t raw = j.get<int64_t>();
    if (raw < std::numeric_limits<int>::min() ||
        raw > std::numeric_limits<int>::max()) {
        throw std::runtime_error(out_of_range + std::to_string(raw));
    }
    return static_cast<int>(raw);
}

/// `bundle_index` 的 JSON 解码与范围检查：-1，或 0 .. INT_MAX。
///
/// wheel 里的 nlohmann 是 3.9.1，`get<int>()` 走 `get_arithmetic_value`
/// （include/nlohmann/json.hpp:3440-3463），里面只有 `static_cast`，没有范围检查。
/// 超出 int 的值被截到低 32 位：`-4294967296` 变成 0（钉在第一个 bundle）、
/// `-4294967297` 变成 -1（当成「组内任意 bundle」），于是「必须是 -1 或非负」的
/// 检查看到的是截断后的值，输入从来没有被拒。所以先按 64 位读出原始值再判断。
///
/// `number_unsigned` 单独走一遍：大于 INT64_MAX 的无符号值读成 `int64_t` 同样只是
/// `static_cast`，`18446744073709551615` 会回绕成 -1 并被当成合法值。调用方已判过
/// `is_number_integer()`，它对 `number_integer` 与 `number_unsigned` 都返回真
/// （json.hpp:18973-18976）。
static int parse_bundle_index(const nlohmann::json &j) {
    const std::string out_of_range =
        "bundle_index must be -1 or between 0 and " +
        std::to_string(std::numeric_limits<int>::max()) + ", got ";
    if (j.is_number_unsigned()) {
        uint64_t raw = j.get<uint64_t>();
        if (raw > static_cast<uint64_t>(std::numeric_limits<int>::max())) {
            throw std::runtime_error(out_of_range + std::to_string(raw));
        }
        return static_cast<int>(raw);
    }
    int64_t raw = j.get<int64_t>();
    if (raw < -1 || raw > static_cast<int64_t>(std::numeric_limits<int>::max())) {
        throw std::runtime_error(out_of_range + std::to_string(raw));
    }
    return static_cast<int>(raw);
}

/// `placement_group_id` 与 `bundle_index` 两个字段的解码与校验，任务
/// （`CallOptions`）与 actor（`ActorCreationOptions`）共用。
///
/// 两个字段在进 SDK 之前逐项校验，因为每条兼容路径都会静默换掉语义或终止进程：
/// - 不是 18 字节的 `placement_group_id` 会进
///   `AbstractRayRuntime::GetPlacementGroupById`（cpp/src/ray/runtime/
///   abstract_ray_runtime.cc:353-361），`PlacementGroupID::FromBinary` 对长度不符的
///   输入 RAY_CHECK 终止驱动进程（src/ray/common/id.h:435），RAY_CATCH 拦不住；
/// - `bundle_index` 小于 -1 会进 `ray::AddPlacementGroupConstraint`
///   （src/ray/common/bundle_spec.cc:167）的 RAY_CHECK，同样终止进程；
/// - 查不到的合法 id 拿到空的 `PlacementGroup`（`id_.empty()`，
///   cpp/include/ray/api/task_options.h:85），下游当成「没有组」，任务或 actor 在组外
///   建出来且不报错；
/// - 本地模式没有 GCS accessor，`GetPlacementGroupById` 会解引用空指针，所以本地模式的
///   检查必须在这个调用之前。
///
/// `bundle_index` 由调用方先置 -1：`CallOptions` 与 `ActorCreationOptions` 里的这个
/// 成员都没有默认成员初始化器（cpp/include/ray/api/task_options.h:100、:111），而
/// `GetBundleID`（cpp/src/ray/runtime/task/native_task_submitter.cc:57-65）在组非空时
/// 会读它。JSON 里没有这个键时就保持 -1。
static std::shared_ptr<ray::internal::RayRuntime> process_runtime(
    rayrust_abi::AbstractRayRuntimeGetInstanceFn get_instance = nullptr);

static void parse_placement_group_fields(ray::internal::RayRuntime *runtime,
                                         const nlohmann::json &j,
                                         ray::PlacementGroup &group,
                                         int &bundle_index) {
    const bool has_group = j.contains("placement_group_id");
    if (j.contains("bundle_index")) {
        if (!has_group) {
            throw std::runtime_error(
                "bundle_index requires placement_group_id, but no group was given");
        }
        if (!j["bundle_index"].is_number_integer()) {
            throw std::runtime_error(
                "bundle_index must be a JSON integer, got " +
                j["bundle_index"].dump());
        }
        bundle_index = parse_bundle_index(j["bundle_index"]);
    }
    if (!has_group) return;
    if (!j["placement_group_id"].is_string()) {
        throw std::runtime_error(
            "placement_group_id must be a JSON string of hex, got " +
            j["placement_group_id"].dump());
    }
    std::string pg_hex = j["placement_group_id"].get<std::string>();
    // hex_decode 对空串、奇数个字符、任意非 hex 字符都返回空串。
    std::string pg_id = hex_decode(pg_hex);
    if (pg_id.empty()) {
        throw std::runtime_error(
            "placement group id must be 18 bytes of hex, got \"" + pg_hex +
            "\"");
    }
    if (pg_id.size() != kPlacementGroupIdLength) {
        throw std::runtime_error(
            "placement group id must be " +
            std::to_string(kPlacementGroupIdLength) + " bytes, got " +
            std::to_string(pg_id.size()));
    }
    if (!runtime) {
        throw std::runtime_error("Ray runtime is not initialized");
    }
    if (runtime->IsLocalMode()) {
        throw std::runtime_error(
            "placement groups are not supported in local mode");
    }
    auto found = runtime->GetPlacementGroupById(pg_id);
    if (found.Empty()) {
        throw std::runtime_error("placement group not found for id " + pg_hex);
    }
    group = found;
}

/// 把 options JSON 里的 `runtime_env` 转成 SDK 的 runtime env info。
///
/// Rust 侧把这个字段当成 JSON 字符串值放进外层 options，所以外层文档没有拼接机会，
/// 标量也不会被当成对象。内容必须是 JSON 对象：转换走
/// `ray::RuntimeEnv::Deserialize(...).SerializeToRuntimeEnvInfo()`
/// （cpp/src/ray/runtime/runtime_env.cc:57-76），它把用户文档的 `dump()` 放进
/// `serialized_runtime_env`，再用 `MessageToJsonString` 生成 proto-JSON，交给 core
/// worker 的永远是合法 proto-JSON。core worker 自己用
/// `RAY_CHECK(JsonStringToMessage(...).ok())` 解析这个字段
/// （src/ray/core_worker/core_worker.cc:1792-1796），原文不是 proto-JSON 时 RAY_CHECK
/// 直接终止驱动进程，RAY_CATCH 拦不住，所以校验必须在这里做完（抛异常由调用侧的
/// catch 转成 `RayError::Ffi`）。任务与 actor 两个入口共用这一份判定。
static void apply_runtime_env(const nlohmann::json &j, std::string &out) {
    if (!j.contains("runtime_env")) return;
    if (!j["runtime_env"].is_string()) {
        throw std::runtime_error(
            "runtime_env must be a JSON string holding a runtime env object, "
            "got " + j["runtime_env"].dump());
    }
    std::string runtime_env_json = j["runtime_env"].get<std::string>();
    auto runtime_env = nlohmann::json::parse(runtime_env_json);
    if (!runtime_env.is_object()) {
        throw std::runtime_error(
            "runtime_env must be a JSON object, got " + runtime_env.dump());
    }
    out = ray::RuntimeEnv::Deserialize(runtime_env_json)
              .SerializeToRuntimeEnvInfo();
}

static bool is_ascii_hex_digit(unsigned char ch) {
    return (ch >= '0' && ch <= '9') || (ch >= 'a' && ch <= 'f') ||
           (ch >= 'A' && ch <= 'F');
}

/// 解析 options JSON 中的 `node_affinity` 字段：
/// `{"node_id": "<56-char hex>", "soft": false}`。
/// 先做形状、56 字符非 nil hex 与互斥校验，再按构建期补丁修订号填充或返回 Unsupported。
template <typename OptionsT>
static void parse_node_affinity_field(const nlohmann::json &j,
                                      bool has_placement_group,
                                      OptionsT &options) {
    if (!j.contains("node_affinity")) return;
    const auto &affinity = j["node_affinity"];
    if (!affinity.is_object()) {
        throw std::runtime_error(
            "node_affinity must be a JSON object, got " + affinity.dump());
    }
    if (!affinity.contains("node_id") || !affinity["node_id"].is_string()) {
        throw std::runtime_error(
            "node_affinity.node_id must be a 56-char hex JSON string");
    }
    const std::string node_id = affinity["node_id"].get<std::string>();
    constexpr size_t kNodeIdHexLength = 56;
    if (node_id.size() != kNodeIdHexLength) {
        throw std::runtime_error(
            "node_affinity.node_id must be 56 hex chars (28 bytes), got " +
            std::to_string(node_id.size()) + " chars");
    }
    bool all_ff = true;
    for (unsigned char ch : node_id) {
        if (!is_ascii_hex_digit(ch)) {
            throw std::runtime_error(
                "node_affinity.node_id contains a non-hex character");
        }
        if (ch != 'f' && ch != 'F') {
            all_ff = false;
        }
    }
    if (all_ff) {
        throw std::runtime_error(
            "node_affinity.node_id cannot be the nil NodeID (all 0xff)");
    }
    bool soft = false;
    if (affinity.contains("soft")) {
        if (!affinity["soft"].is_boolean()) {
            throw std::runtime_error(
                "node_affinity.soft must be a JSON boolean, got " +
                affinity["soft"].dump());
        }
        soft = affinity["soft"].get<bool>();
    }
    if (has_placement_group) {
        throw std::runtime_error(
            "cannot specify both placement_group_id and node_affinity "
            "scheduling strategy");
    }
#if RAYRUST_BUILD_RAY_CPP_PATCH_REV >= 4
    ray::NodeAffinitySchedulingStrategy strategy;
    strategy.node_id = node_id;
    strategy.soft = soft;
    options.node_affinity_scheduling_strategy = std::move(strategy);
#else
    (void)soft;
    (void)options;
    throw UnsupportedSdkFeatureError(
        "NodeAffinitySchedulingStrategy requires a patched Ray C++ SDK "
        "(PATCH_REV >= 4)");
#endif
}

/// 解析 options JSON 并填充 ActorCreationOptions。`options_json` 可以为 NULL 或
/// 空串（全部取默认值）。
static void parse_actor_options(ray::internal::RayRuntime *runtime,
                                const char *options_json,
                                ray::internal::ActorCreationOptions &options) {
    if (!options_json || options_json[0] == '\0') return;
    auto j = nlohmann::json::parse(options_json);
    if (j.contains("name")) {
        if (!j["name"].is_string()) {
            throw std::runtime_error(
                "name must be a JSON string, got " + j["name"].dump());
        }
        options.name = j["name"].get<std::string>();
    }
    if (j.contains("ray_namespace")) {
        if (!j["ray_namespace"].is_string()) {
            throw std::runtime_error(
                "ray_namespace must be a JSON string, got " +
                j["ray_namespace"].dump());
        }
        options.ray_namespace = j["ray_namespace"].get<std::string>();
    }
    if (j.contains("resources")) {
        if (!j["resources"].is_object()) {
            throw std::runtime_error("resources must be a JSON object");
        }
        for (auto it = j["resources"].begin(); it != j["resources"].end(); ++it) {
            if (!it.value().is_number()) {
                throw std::runtime_error("resources." + it.key() +
                                         " must be a JSON number, got " +
                                         it.value().dump());
            }
            options.resources[it.key()] = it.value().get<double>();
        }
    }
    if (j.contains("max_restarts")) {
        int val = parse_json_int(j["max_restarts"], "max_restarts");
        if (val < -1) {
            throw std::runtime_error(
                "max_restarts must be -1 (unlimited) or non-negative, got " +
                std::to_string(val));
        }
        options.max_restarts = val;
    }
    if (j.contains("max_concurrency")) {
        int val = parse_json_int(j["max_concurrency"], "max_concurrency");
        if (val <= 0) {
            throw std::runtime_error(
                "max_concurrency must be at least 1, got " + std::to_string(val));
        }
        options.max_concurrency = val;
    }
    parse_node_affinity_field(j, j.contains("placement_group_id"), options);
    parse_placement_group_fields(runtime, j, options.group, options.bundle_index);
    apply_runtime_env(j, options.serialized_runtime_env_info);
}

/// Parse an options JSON string and fill a CallOptions struct.
/// `options_json` may be NULL or empty (returns default options).
///
/// The placement group fields go through `parse_placement_group_fields` and the
/// runtime env through `apply_runtime_env`; both throw instead of letting the SDK
/// terminate the driver or run the task somewhere the caller did not ask for.
static void parse_call_options(ray::internal::RayRuntime *runtime,
                               const char *options_json,
                               ray::internal::CallOptions &options) {
    if (!options_json || options_json[0] == '\0') return;
    auto j = nlohmann::json::parse(options_json);
    if (j.contains("name")) {
        if (!j["name"].is_string()) {
            throw std::runtime_error(
                "name must be a JSON string, got " + j["name"].dump());
        }
        options.name = j["name"].get<std::string>();
    }
    if (j.contains("resources")) {
        if (!j["resources"].is_object()) {
            throw std::runtime_error("resources must be a JSON object");
        }
        for (auto it = j["resources"].begin(); it != j["resources"].end(); ++it) {
            options.resources[it.key()] = it.value().get<double>();
        }
    }
    parse_node_affinity_field(j, j.contains("placement_group_id"), options);
    parse_placement_group_fields(runtime, j, options.group, options.bundle_index);
    apply_runtime_env(j, options.serialized_runtime_env_info);
}

/// 补上任务的默认 CPU：Python 的 `@ray.remote` 给每个任务要 1 个 CPU
/// （`ray/_common/ray_option_utils.py:179` 的 `num_cpus` 默认 1，由
/// `ray/remote_function.py:125-126` 填进 `_num_cpus`），调用方写了别的资源而没写
/// CPU 时也照样合并 1.0（`ray/_common/utils.py:130,147-154` 先复制 `resources` 再按
/// `num_cpus` 写 `CPU`）。C++ SDK 的 `CallOptions` 没有这个默认
/// （`include/ray/api/task_options.h:96-102`），少了这一步任务不占 CPU，
/// `--num-cpus` 限不住并发。
///
/// `emplace` 不覆盖已有的键：显式写 `"CPU":0` 的调用方保留 0。本地模式的
/// `LocalModeTaskSubmitter::SubmitTask` 丢掉整个 `CallOptions`
/// （`local_mode_task_submitter.cc:138-140` 调 `Submit(invocation, {})`，任务规格里的资源表是
/// 空的），这一步在本地模式没有效果。
static void apply_default_task_cpu(ray::internal::CallOptions &options) {
    options.resources.emplace("CPU", 1.0);
}

/// 补上 actor 的默认 CPU：Python 的 `@ray.remote` 在 `resources` 里出现除
/// `"memory"` 与 `"object_store_memory"` 之外的键时，给 actor 的 lifetime 加 1 个 CPU
/// （`ray/actor.py:1660` 用 `not set(resources.keys()).difference({"memory",
/// "object_store_memory"})` 分成两支，`else` 那支取常量
/// `DEFAULT_ACTOR_CREATION_CPU_SPECIFIED = 1`，见 `ray/_private/ray_constants.py:179`）。
/// 内存键进得了这张表却不算资源：
/// `ray/_common/utils.py:136-140` 不允许在 `resources=` 里写 `memory` 与
/// `object_store_memory`，它们只能经 `memory=` 与 `object_store_memory=` 写进同一张表
/// （同文件 `:157-160`），所以「只有内存键」这一支在本绑定里对应写了 `memory` 而没写别的
/// 资源的 `resources`。C++ SDK 的 `ActorCreationOptions` 没有这个默认
/// （`cpp/include/ray/api/task_options.h:104-112`，`resources` 就在这几行），少了这一步
/// actor 只占它自己写的资源，`--num-cpus` 限不住它。
///
/// `emplace` 不覆盖已有的键：显式写 `"CPU":0` 是退出这一默认的方式，显式写
/// `"CPU":2` 保留 2。本地模式的提交器给 actor 的任务规格传的是空资源表
/// （`local_mode_task_submitter.cc:42-43`、`:66-67`），资源字段在本地模式没有效果；
/// `name`、`max_restarts`、`max_concurrency` 仍然会读（同文件 `:146-149`、`:81`、`:84`）。
static void apply_default_actor_cpu(ray::internal::ActorCreationOptions &options) {
    bool names_other_resources = false;
    for (const auto &entry : options.resources) {
        if (entry.first != "memory" && entry.first != "object_store_memory") {
            names_other_resources = true;
            break;
        }
    }
    if (names_other_resources) options.resources.emplace("CPU", 1.0);
}

// ─── Lifecycle ────────────────────────────────────────────────

/// `ray_init` 收到的 job namespace。
///
/// 本地模式不启动 core worker，`AbstractRayRuntime::GetNamespace`
/// （cpp/src/ray/runtime/abstract_ray_runtime.cc:374-377）第一句
/// `CoreWorkerProcess::GetCoreWorker()` 在 core worker 不存在时走
/// `EnsureInitialized` 的 `QuickExit()` 终止进程
/// （src/ray/core_worker/core_worker_process.cc:842-850）。本地模式也没有 job config，
/// 而 `ConfigInternal` 的类定义（`config_internal.h`）不在 wheel 的 `ray/cpp/include`
/// 里：`ConfigInternal::Instance()` 虽然是 `libray_api.so` 导出的弱符号，但没有成员
/// 布局就定位不到 `ray_namespace`，所以这里留一份 init 时传入的值给
/// `ray_get_namespace` 在本地模式返回。
namespace {

std::mutex &init_namespace_mutex() {
    static std::mutex mutex;
    return mutex;
}

std::string &init_namespace() {
    static std::string value;
    return value;
}

}  // namespace

/// 读回 `ray_init` 记下的 namespace（空串表示没有配置过）。
static std::string saved_init_namespace() {
    std::lock_guard<std::mutex> lock(init_namespace_mutex());
    return init_namespace();
}

static void open_runtime_gate(void);

namespace {

std::atomic<bool> &runtime_closing();

LocalTaskBookkeeping &local_tasks() {
    return active_context_hub()->local_tasks;
}

/// 本地模式同步 actor 创建/调用的在途凭证。
///
/// 构造时短暂持锁校验关闭状态并递增 `in_flight_actors`，随后立即释放
/// `local_tasks().mutex`，让 actor 构造体与方法体在锁外执行，从而允许其内部
/// 或线程池中的并发本地任务获取该锁。析构时递减计数，归零时唤醒等待拆卸的
/// `ray_shutdown`。
struct LocalActorTicket {
    bool entered = false;

    explicit LocalActorTicket(ray::internal::RayRuntime *runtime) {
        std::lock_guard<std::recursive_mutex> lock(local_tasks().mutex);
        if (runtime_closing() || local_tasks().shutting_down || !ray::IsInitialized() ||
            process_runtime().get() != runtime) {
            return;
        }
        ++local_tasks().in_flight_actors;
        entered = true;
    }

    ~LocalActorTicket() {
        if (!entered) return;
        std::lock_guard<std::recursive_mutex> lock(local_tasks().mutex);
        --local_tasks().in_flight_actors;
        if (local_tasks().in_flight_actors == 0) {
            local_tasks().actors_drained.notify_all();
        }
    }

    LocalActorTicket(const LocalActorTicket &) = delete;
    LocalActorTicket &operator=(const LocalActorTicket &) = delete;
};

/// id 列表的裁剪阈值：长跑的本地驱动每提交一个任务就增加 28 字节，达到这个大小时先丢掉已就绪的。
constexpr size_t kLocalTaskPruneThreshold = 1024;

/// 持 `local_tasks().mutex` 调用。用一次零期限的 `Wait` 取就绪快照，把已经就绪的 id 删掉。
/// 本地模式下 `Wait` 的 `MemoryStore::Wait` 会忽略 TimedOut 并把找到的都报回来
/// （src/ray/core_worker/store_provider/memory_store/memory_store.cc:450-486）。
void prune_ready_local_tasks(ray::internal::RayRuntime &runtime,
                             std::vector<std::string> &ids) {
    if (ids.empty()) return;
    auto ready = runtime.Wait(ids, static_cast<int>(ids.size()), 0);
    std::vector<std::string> remaining;
    remaining.reserve(ids.size());
    for (size_t i = 0; i < ids.size(); ++i) {
        if (i >= ready.size() || !ready[i]) {
            remaining.push_back(std::move(ids[i]));
        }
    }
    ids.swap(remaining);
}

}  // namespace

/// 经 `GlobalStateAccessor::GetInternalKV`（`src/ray/gcs_rpc_client/global_state_accessor.cc:375-382`）
/// 读取 GCS internal KV 的 `("cluster", "CLUSTER_METADATA")` JSON，核对集群的 `"ray_version"`
/// （由 `Node._write_cluster_info_to_kv` 在 `python/ray/_private/node.py:1295-1344` 调用
/// `put_cluster_metadata` 在 `python/ray/_common/usage/usage_lib.py:521-543` 写入）与构建期
/// `RAYRUST_BUILD_RAY_VERSION` 一致。
static bool verify_cluster_version_from_gsa(ray::gcs::GlobalStateAccessor *gsa,
                                            std::string &err_out) {
    if (gsa == nullptr) {
        err_out = "failed to verify Ray cluster version: GlobalStateAccessor is null";
        return false;
    }
    auto get_kv_fn = rayrust_abi::resolve_gsa_get_internal_kv(err_out);
    if (get_kv_fn == nullptr) {
        return false;
    }
    std::unique_ptr<std::string> raw =
        get_kv_fn(gsa, std::string("cluster"), std::string("CLUSTER_METADATA"));
    if (!raw) {
        err_out =
            "failed to verify Ray cluster version: GCS internal KV entry "
            "cluster/CLUSTER_METADATA is missing";
        return false;
    }
    nlohmann::json meta;
    try {
        meta = nlohmann::json::parse(*raw);
    } catch (const std::exception &e) {
        err_out = std::string("failed to parse GCS cluster/CLUSTER_METADATA JSON: ") +
                  e.what();
        return false;
    }
    if (!meta.is_object() || !meta.contains("ray_version") ||
        !meta["ray_version"].is_string()) {
        err_out =
            "GCS cluster/CLUSTER_METADATA does not contain string field 'ray_version'";
        return false;
    }
    const std::string cluster_version = meta["ray_version"].get<std::string>();
    if (cluster_version != RAYRUST_BUILD_RAY_VERSION ||
        rayrust_abi::is_below_minimum_ray_version(cluster_version)) {
        err_out = "Ray cluster version mismatch: cluster reports Ray " +
                  cluster_version +
                  ", built against Ray C++ SDK " RAYRUST_BUILD_RAY_VERSION;
        if (rayrust_abi::is_below_minimum_ray_version(cluster_version)) {
            err_out += std::string("; Ray ") + cluster_version +
                       " is unsupported; rayrust requires Ray >= " +
                       rayrust_abi::min_supported_ray_version();
        }
        return false;
    }
    return true;
}

/// 前向声明：`ray_init` 的版本校验失败路径在定义点之前使用。
static void close_runtime_gate(void);

static bool verify_cluster_version_from_runtime(std::string &err_out) {
    auto get_inst_fn = rayrust_abi::resolve_abstract_runtime_get_instance(err_out);
    if (get_inst_fn == nullptr) {
        return false;
    }
    auto get_gsa_fn = rayrust_abi::resolve_abstract_runtime_get_gsa(err_out);
    if (get_gsa_fn == nullptr) {
        return false;
    }
    auto abs_rt = get_inst_fn();
    if (!abs_rt) {
        err_out =
            "failed to verify Ray cluster version: AbstractRayRuntime::GetInstance() "
            "returned null";
        return false;
    }
    const auto &gsa_ptr = get_gsa_fn(abs_rt.get());
    return verify_cluster_version_from_gsa(gsa_ptr.get(), err_out);
}

// 引用符号锚（ray_worker_export.cc 定义）：ray_c.o 必然被提取（Rust 侧引用
// ray_* 入口），它对锚的引用连带把 ray_worker_export.o 拉出归档，锚携带的
// libray_api.so 未解析引用因此一定上到最终链接行，--as-needed 也不会把它剔掉。
extern "C" void (*const rayrust_lib_anchor)(void);
__attribute__((used)) void (*const ray_c_anchor_use)(void) = rayrust_lib_anchor;

int ray_init(const char *address, int local_mode, const char *node_ip,
             const char *code_search_path,
             const char *runtime_env_json,
             const char *log_dir,
             int actor_lifetime,
             const char *ns) {
    ray_clear_error();
    try {
        const bool local = local_mode != 0;
        ray::RayConfig config;
        std::string gcs_host;
        int gcs_port = 0;
        bool has_bootstrap_address = false;
        // 本地模式忽略地址：`ConfigInternal::Init` 只在 `config.address` 非空时调用
        // `SetBootstrapAddress`（cpp/src/ray/config_internal.cc:124-126），而 `SINGLE_PROCESS`
        // 创建的是 `LocalModeRayRuntime`（cpp/src/ray/runtime/abstract_ray_runtime.cc:48-51），
        // 本地模式没有 bootstrap 地址可用。
        //
        // 交给 SDK 的不合规地址在上游分四种结局：`ParseAddress` 解析不出来的停在
        // `config_internal.cc:255`，端口为空或非十进制数字的停在 `:261`，端口超出 65535
        // 或带尾缀被 `std::from_chars` 截断的交给后续连接、约 35 秒后停在
        // `process_helper.cc:110`，负端口停在 `util.cc:42`；空 host 让上游把 bootstrap 地址
        // 当成未设置，转去启动 head 节点（`process_helper.cc:84-92`）。
        //
        // 全部参数校验与配置构建都在 `local_tasks().mutex` 之前：被拒绝的 init 不在关闭闸门上排队。
        // `init_namespace()` 的写入推到了新运行时初始化成功之后（见下方），因为已初始化时
        // `ray::Init` 是空操作、运行时不换，命名空间也不该换。
        if (!local && address && address[0] != '\0') {
            if (check_bootstrap_address("address", address, &gcs_host, &gcs_port) != 0) {
                return -1;
            }
            config.address = address;
            has_bootstrap_address = true;
        }
        config.local_mode = local;
        // 空地址时下游会读取 `RAY_ADDRESS`（cpp/src/ray/config_internal.cc:207-215）并进入
        // 同一个 `SetBootstrapAddress`，所以环境变量按同一规则校验；被设置时（包括空串）
        // 都要判定，空串在那里同样是解析不出地址的输入。
        if (!local && config.address.empty()) {
            const char *env = std::getenv("RAY_ADDRESS");
            if (env) {
                if (check_bootstrap_address("RAY_ADDRESS", env, &gcs_host, &gcs_port) != 0) {
                    return -1;
                }
                has_bootstrap_address = true;
            }
        }

        // Set default actor lifetime: 0 = NON_DETACHED (default), 1 = DETACHED.
        // 其他值拒掉：`check_bootstrap_address` 一类输入都是「拒掉而不是静默换语义」，
        // 静默把 2 当成 NON_DETACHED 会让拼写错误直接改掉 actor 的生命周期。
        if (actor_lifetime != 0 && actor_lifetime != 1) {
            set_last_error(
                "actor_lifetime must be 0 (NON_DETACHED) or 1 (DETACHED)");
            return -1;
        }
        if (actor_lifetime == 1) {
            config.default_actor_lifetime = ray::ActorLifetime::DETACHED;
        }

        // Set job-level namespace for named actors.
        if (ns && ns[0] != '\0') {
            config.ray_namespace = ns;
        }

        // Set code search path for worker to find .so with remote functions.
        if (code_search_path && code_search_path[0] != '\0') {
            std::string paths(code_search_path);
            size_t start = 0, end;
            while ((end = paths.find(':', start)) != std::string::npos) {
                if (end > start) {
                    config.code_search_path.push_back(paths.substr(start, end - start));
                }
                start = end + 1;
            }
            if (start < paths.size()) {
                config.code_search_path.push_back(paths.substr(start));
            }
        }

        // 先对 runtime_env_json 做纯 JSON 形状校验（不触碰 SDK），确保参数错误最先报告。
        std::string raw_runtime_env;
        const bool has_runtime_env = runtime_env_json && runtime_env_json[0] != '\0';
        if (has_runtime_env) {
            try {
                raw_runtime_env.assign(runtime_env_json);
                const auto parsed_runtime_env = nlohmann::json::parse(raw_runtime_env);
                if (!parsed_runtime_env.is_object()) {
                    throw std::runtime_error("runtime_env must be a JSON object, got type " +
                                             std::string(parsed_runtime_env.type_name()));
                }
            } catch (const std::exception &e) {
                set_last_error_kind(std::string("runtime_env JSON is invalid: ") + e.what(),
                                    RAY_ERROR_KIND_GENERIC);
                return -1;
            }
        }

        // 检查 #[ctor] 阶段是否存在 GetFunctionManager 缺失错误，并校验已加载 libray_api.so 版本。
        const std::string reg_err = rayrust_abi::get_registration_error();
        if (!reg_err.empty()) {
            set_last_error(reg_err.c_str());
            return -1;
        }
        std::string sdk_ver_err;
        if (!rayrust_abi::verify_loaded_sdk_version(sdk_ver_err)) {
            set_last_error(sdk_ver_err.c_str());
            return -1;
        }
        if (!sdk_ver_err.empty()) {
            static std::atomic<bool> warned{false};
            if (!warned.exchange(true)) {
                std::fprintf(stderr, "rayrust: warning: %s\n", sdk_ver_err.c_str());
            }
        }

        // 已加载 libray_api.so 版本核验通过后，再调用 ray::RuntimeEnv::Deserialize
        // （cpp/src/ray/runtime/runtime_env.cc:57-76）。
        if (has_runtime_env) {
            try {
                config.runtime_env = ray::RuntimeEnv::Deserialize(raw_runtime_env);
            } catch (const std::exception &e) {
                set_last_error_kind(std::string("runtime_env JSON is invalid: ") + e.what(),
                                    RAY_ERROR_KIND_GENERIC);
                return -1;
            }
        }

        // Build argv to pass node_ip_address and log_dir via command-line flags.
        std::vector<std::string> arg_strings;
        arg_strings.reserve(5);
        arg_strings.push_back("rayrust");
        if (node_ip && node_ip[0] != '\0') {
            arg_strings.push_back("--ray_node_ip_address");
            arg_strings.push_back(node_ip);
        }
        if (log_dir && log_dir[0] != '\0') {
            arg_strings.push_back("--ray_logs_dir");
            arg_strings.push_back(log_dir);
        }
        std::vector<const char *> arg_ptrs;
        arg_ptrs.reserve(arg_strings.size());
        for (const auto &arg : arg_strings) {
            arg_ptrs.push_back(arg.c_str());
        }
        const int argc = static_cast<int>(arg_ptrs.size());

        // 在获取 `local_tasks().mutex` 之前预热全部私有符号（含命中与未命中缓存）并完成
        // hub 引导，确保持有 `local_tasks().mutex` 或 `RefCountTicket` 期间绝不再调用 `dlsym()`
        // 争夺 loader lock。
        {
            std::string ignored_err;
            (void)rayrust_abi::resolve_abstract_runtime_get_instance(ignored_err);
            (void)rayrust_abi::resolve_native_get_worker_context(ignored_err);
            (void)rayrust_abi::resolve_local_mode_get_worker_context(ignored_err);
            (void)rayrust_abi::resolve_worker_context_get_worker_type(ignored_err);
            (void)rayrust_abi::resolve_worker_context_get_worker_id(ignored_err);
            (void)rayrust_abi::resolve_worker_context_get_current_job_id(ignored_err);
            (void)rayrust_abi::resolve_worker_context_get_current_task_id(ignored_err);
            (void)rayrust_abi::resolve_worker_context_get_current_actor_id(ignored_err);
            (void)rayrust_abi::resolve_worker_context_get_current_placement_group_id(ignored_err);
            (void)rayrust_abi::resolve_worker_context_should_capture_child_tasks(ignored_err);
            (void)rayrust_abi::resolve_worker_context_get_current_task(ignored_err);
            (void)rayrust_abi::resolve_core_worker_is_task_canceled(ignored_err);
            (void)rayrust_abi::resolve_task_spec_get_name(ignored_err);
            (void)rayrust_abi::resolve_core_worker_get_actor_name(ignored_err);
            if (!local) {
                (void)rayrust_abi::resolve_abstract_runtime_get_gsa(ignored_err);
                (void)rayrust_abi::resolve_gsa_get_internal_kv(ignored_err);
                (void)rayrust_abi::resolve_gsa_dtor(ignored_err);
                (void)rayrust_abi::resolve_process_helper_create_gsa(ignored_err);
                (void)rayrust_abi::resolve_core_worker_is_initialized(ignored_err);
                (void)rayrust_abi::resolve_core_worker_get(ignored_err);
                (void)rayrust_abi::resolve_core_worker_put(ignored_err);
                (void)rayrust_abi::resolve_core_worker_cancel_task(ignored_err);
                (void)rayrust_abi::resolve_status_dtor(ignored_err);
                (void)rayrust_abi::resolve_status_to_string(ignored_err);
            }
        }
        // 在获取 `local_tasks().mutex` 之前检查 `GetFunctionManager` 并完成 hub 引导：
        // 若符号缺失或无法建立共享 hub，走错误通道返回 `-1` 而非 `abort()`。
        std::string fm_err;
        if (rayrust_abi::resolve_get_function_manager(fm_err) == nullptr) {
            set_last_error(fm_err.c_str());
            return -1;
        }
        ProcessContextHub *init_hub = try_active_context_hub();
        if (init_hub == nullptr) {
            set_last_error_kind(
                "ray_init: process-wide ProcessContextHub is unavailable "
                "(Ray runtime may already be initialized by another host or image pinning failed)",
                RAY_ERROR_KIND_RUNTIME);
            return -1;
        }
        auto &tasks = init_hub->local_tasks;
        std::lock_guard<std::recursive_mutex> lock(tasks.mutex);
        if (tasks.shutting_down) {
            set_last_error("a ray_shutdown is still in progress");
            return -1;
        }
        if (ray_runtime_is_borrowed() != 0) {
            set_last_error_kind(
                "cannot initialize a Ray driver runtime inside a Ray worker process: "
                "the runtime is owned by the worker process",
                RAY_ERROR_KIND_RUNTIME);
            return -1;
        }
        // 上游 `ray::Init` 在已经初始化时什么都不做（raysrc/cpp/src/ray/api.cc:25-31）：
        // 运行时没有换，登记必须保留，否则在途任务不会被排空。
        const bool already_initialized = ray::IsInitialized();
        // 前一次 `ray_shutdown` 若在 `ray::Shutdown()` 抛异常导致 `ray::IsInitialized()`
        // 仍为真，关闭闸门保持关闭，绝不能跳过 `ray::Init` 重新打开闸门放行调用访问
        // 已部分销毁的运行时。
        if (already_initialized && runtime_closing()) {
            set_last_error_kind(
                "previous ray_shutdown did not complete cleanly; refusing to reopen the "
                "runtime gate",
                RAY_ERROR_KIND_RUNTIME);
            return -1;
        }
        RuntimeInitializationGuard initializing(already_initialized ? nullptr : &init_hub->runtime_gate);
        // 在 `ray::Init()` 之前冻结并排空所有在途 `ray_register_*` 写入，避免与派发竞态。
        // 若初始化失败且原先未初始化，RAII 析构自动解冻。
        RegistrationFreezeGuard reg_freeze(!already_initialized);
        if (!local) {
            std::string cluster_err;
            if (!already_initialized && has_bootstrap_address) {
                // 分支 A：连接已有集群，在调用 ray::Init 之前经临时 GlobalStateAccessor
                // 核对集群版本；不匹配时完全不调用 ray::Init，ray::IsInitialized() 保持 false。
                rayrust_abi::OwnedGlobalStateAccessor temp_gsa;
                if (!rayrust_abi::create_temp_global_state_accessor(
                        gcs_host, gcs_port, temp_gsa, cluster_err)) {
                    set_last_error(cluster_err.c_str());
                    return -1;
                }
                const bool version_ok =
                    verify_cluster_version_from_gsa(temp_gsa.get(), cluster_err);
                temp_gsa.reset();
                if (!version_ok) {
                    set_last_error(cluster_err.c_str());
                    return -1;
                }
                ray::Init(config, argc, const_cast<char **>(arg_ptrs.data()));
            } else if (!already_initialized) {
                // 分支 B：自动启动本地 head 节点，先预检所需私有符号，调用 ray::Init 后
                // 经运行时持有的 GlobalStateAccessor 核对版本；不匹配时调用 ray::Shutdown 清理。
                if (rayrust_abi::resolve_abstract_runtime_get_instance(cluster_err) == nullptr ||
                    rayrust_abi::resolve_abstract_runtime_get_gsa(cluster_err) == nullptr ||
                    rayrust_abi::resolve_gsa_get_internal_kv(cluster_err) == nullptr) {
                    set_last_error(cluster_err.c_str());
                    return -1;
                }
                ray::Init(config, argc, const_cast<char **>(arg_ptrs.data()));
                if (!verify_cluster_version_from_runtime(cluster_err)) {
                    // 运行时已被 `ray::Shutdown()` 拆掉，但门没有关上的话，后续调用
                    // 会拿到一个指向已亡运行时的非空指针（`RayRuntimeHolder::runtime_`
                    // 不被 `DoShutdown()` 清空），一路走进
                    // `CoreWorkerProcess::EnsureInitialized` 的 `QuickExit()/_Exit(1)`。
                    // 先关门再拆：`close_runtime_gate()` 排空在途调用之后置位
                    // `runtime_closing()`，所有后续入口被拒。
                    close_runtime_gate();
                    ray::Shutdown();
                    set_last_error(cluster_err.c_str());
                    return -1;
                }
            } else {
                // 分支 C：已经初始化；若当前运行时处于集群模式则通过其 GlobalStateAccessor 复核。
                auto cur = process_runtime();
                if (cur && !cur->IsLocalMode()) {
                    if (!verify_cluster_version_from_runtime(cluster_err)) {
                        set_last_error(cluster_err.c_str());
                        return -1;
                    }
                }
                ray::Init(config, argc, const_cast<char **>(arg_ptrs.data()));
            }
        } else {
            ray::Init(config, argc, const_cast<char **>(arg_ptrs.data()));
        }
        if (!already_initialized) {
            active_context_hub()->runtime_mode.store(local ? 1 : 2, std::memory_order_release);
        } else if (auto cur = process_runtime()) {
            active_context_hub()->runtime_mode.store(
                cur->IsLocalMode() ? 1 : 2, std::memory_order_release);
        }
        reg_freeze.commit();
        if (!already_initialized) {
            local_tasks().ids.clear();
            local_tasks().shutting_down = false;
            // 本地 namespace 与运行时一起开放给查询。
            std::lock_guard<std::mutex> namespace_lock(init_namespace_mutex());
            init_namespace().swap(config.ray_namespace);
        }
        open_runtime_gate();
        return 0;
    } RAY_CATCH
    return -1;
}

bool ray_is_initialized(void) {
    try {
        return ray::IsInitialized();
    } catch (...) {
        return false;
    }
}

/// 运行时关闭闸门。
///
/// `CoreWorkerProcess::Shutdown()`（`src/ray/core_worker/core_worker_process.cc:101-108`）
/// 先调 `ShutdownDriver()` 把 `core_worker_` 置空（同文件 `:945-957`），再执行
/// `core_worker_process.reset()`；`RayRuntimeHolder::runtime_`
/// （`cpp/include/ray/api/ray_runtime_holder.h:22-45`）在 `DoShutdown()`
/// （`cpp/src/ray/runtime/abstract_ray_runtime.cc:72-77`）里不会被清空，
/// `GetRayRuntime()` 在关闭开始与结束之后仍返回非空指针。关闭开始后访问 core worker
/// 会在 `CoreWorkerProcessImpl::GetCoreWorker()`（`core_worker_process.cc:964-984`）或
/// `CoreWorkerProcess::EnsureInitialized`（同文件 `:842-856`）里调用 `QuickExit()`
/// （`_Exit(1)`，`src/ray/util/process.cc:845-848`）直接终止进程，Rust 侧没有捕获机会。
///
/// 关闭标志 `runtime_closing()` 有两类读者：
/// - 41 个取运行时的入口经 `runtime_for_call()` 读这个原子标志，命中时写入
///   `RAY_ERROR_KIND_RUNTIME` 并立即拒绝，不等待也不计入在途计数（`get`/`put`/`wait`
///   等阻塞调用不能让关闭等待，例如无期限的 `Get`）；
/// - 两个引用计数入口在 `ref_count_gate_mutex()` 下读这个标志并计入 `ref_count_in_flight()`，
///   关闭一开始拒绝新的引用计数调用，并等待已经进入的调用退出（微秒级），采用「在途计数 +
///   关闭标志」可保证关闭线程不被持续涌入的读者饿住。
namespace {

std::mutex &ref_count_gate_mutex() {
    return active_context_hub()->runtime_gate.mutex;
}

std::condition_variable &ref_count_gate_drained() {
    return active_context_hub()->runtime_gate.drained;
}

int &ref_count_in_flight() {
    return active_context_hub()->runtime_gate.in_flight;
}

/// 关闭标志：`ray_shutdown` 一开始置位，`ray_init` 成功之后清掉。
/// 跨主程序与全部 worker `.so` 共享，每个取运行时的入口在碰运行时之前读一次，命中就拒。
std::atomic<bool> &runtime_closing() {
    return active_context_hub()->runtime_gate.closing;
}

}  // namespace

/// 进入一次引用计数调用。共享 hub 不可用或关闭已经开始时返回 false，调用方跳过计数。
static bool enter_ref_count(bool &hub_missing) {
    ProcessContextHub *hub = try_active_context_hub();
    if (hub == nullptr) {
        hub_missing = true;
        return false;
    }
    hub_missing = false;
    std::lock_guard<std::mutex> lock(hub->runtime_gate.mutex);
    if (hub->runtime_gate.closing) return false;
    ++hub->runtime_gate.in_flight;
    return true;
}

static void leave_ref_count(void) {
    std::lock_guard<std::mutex> lock(ref_count_gate_mutex());
    --ref_count_in_flight();
    if (ref_count_in_flight() == 0) ref_count_gate_drained().notify_all();
}

/// `ray_shutdown` 一开始调用：置位关闭标志以拒绝所有取运行时的入口与新的引用计数
/// 调用，并等待已经进入的引用计数调用退出。
///
/// 也被 `ray_init` 的版本校验失败路径使用：运行时已被拆掉后保持关闭状态，直到
/// 下一次成功的 `ray_init`。
static void close_runtime_gate(void) {
    std::unique_lock<std::mutex> lock(ref_count_gate_mutex());
    runtime_closing() = true;
    ref_count_gate_drained().wait(lock, [] { return ref_count_in_flight() == 0; });
}

/// `ray_init` 成功之后调用：清除关闭标志，重新放行所有取运行时的入口与引用计数调用。
///
/// 只清关闭标志。在途计数不能在这里抹平：`ray_init` 与引用计数调用没有互斥，
/// 清零之后那几次在途调用的 `leave` 会把计数减成负数，`close_runtime_gate`
/// 的谓词从此不成立，关闭永远等下去。不变量成立时它本来就是 0。
static void open_runtime_gate(void) {
    std::lock_guard<std::mutex> lock(ref_count_gate_mutex());
    runtime_closing() = false;
}

/// 一次引用计数调用的在途凭证：析构时退出闸门，异常路径也不会漏掉。
struct RefCountTicket {
    RefCountTicket() { entered = enter_ref_count(hub_missing); }
    ~RefCountTicket() {
        if (entered) leave_ref_count();
    }
    RefCountTicket(const RefCountTicket &) = delete;
    RefCountTicket &operator=(const RefCountTicket &) = delete;

    void set_refusal_error() const {
        if (hub_missing) {
            set_last_error("Ray runtime is not initialized");
        } else {
            set_last_error_kind(kRuntimeClosingMessage, RAY_ERROR_KIND_RUNTIME);
        }
    }

    bool entered = false;
    bool hub_missing = false;
};

/// 取当前进程的运行时。工人进程里本 .so 内联的 `RayRuntimeHolder` 是独立的一份
/// （#38）：`RayRuntimeHolder::Instance()` 的函数内静态变量在 cdylib 里被链接成局部
/// 符号（rustc 给 cdylib 的 version script 只放行 `#[no_mangle]` 的导出），无法与
/// `libray_api.so` 的同一符号统一；上游 `function_helper.cc` 那次 `InitRayRuntime`
/// 调用命中的也是 `libray_api.so` 的定义。所以自建的那份为空时改问
/// `AbstractRayRuntime::GetInstance()`：它是 `libray_api.so` 导出的函数，`DoInit()`
/// 把两个位置都设成同一个指针。
static std::shared_ptr<ray::internal::RayRuntime> borrowed_abstract_runtime() {
    std::string err;
    auto fn = rayrust_abi::resolve_abstract_runtime_get_instance(err);
    if (fn == nullptr) {
        return nullptr;
    }
    return fn();
}

static std::shared_ptr<ray::internal::RayRuntime> process_runtime(
    rayrust_abi::AbstractRayRuntimeGetInstanceFn get_instance) {
    if (auto runtime = ray::internal::GetRayRuntime()) {
        return runtime;
    }
    return get_instance ? get_instance() : borrowed_abstract_runtime();
}

/// 运行时是不是由别的 DSO 建的：本 .so 内联的 `RayRuntimeHolder` 为空，而
/// `libray_api.so` 里进程唯一的那份有运行时。工人进程满足这条；驱动（含直接调
/// `ray_init` 的原始 C 驱动）不满足，因为 `ray::Init` 填的就是本 .so 的 holder。
/// 只给 Rust 侧的代次检查（`object_ref::check_epoch`）用。
int ray_runtime_is_borrowed(void) {
    try {
        return ray::internal::GetRayRuntime() == nullptr &&
                       borrowed_abstract_runtime() != nullptr
                   ? 1
                   : 0;
    } catch (...) {
        return 0;
    }
}

ray_bytes_t ray_build_sdk_version(void) {
    ray_clear_error();
    try {
        ray_bytes_t out = dup_bytes(std::string(RAYRUST_BUILD_RAY_VERSION));
        if (!out.data) {
            set_last_error("out of memory copying build SDK version");
        }
        return out;
    } RAY_CATCH
    return ray_bytes_t{nullptr, 0};
}

ray_bytes_t ray_loaded_sdk_version(void) {
    ray_clear_error();
    try {
        const auto &state = rayrust_abi::loaded_sdk_version_state();
        if (state.loaded_version.empty()) {
            set_last_error(state.parse_error.empty()
                               ? "failed to extract kRayVersion from loaded libray_api.so"
                               : state.parse_error.c_str());
            return ray_bytes_t{nullptr, 0};
        }
        ray_bytes_t out = dup_bytes(state.loaded_version);
        if (!out.data) {
            set_last_error("out of memory copying loaded SDK version");
        }
        return out;
    } RAY_CATCH
    return ray_bytes_t{nullptr, 0};
}

int ray_loaded_sdk_patch_rev(uint32_t *out_rev) {
    ray_clear_error();
    try {
        if (!out_rev) {
            set_last_error("out_rev is null");
            return -1;
        }
        std::string err;
        if (!rayrust_abi::validate_loaded_sdk_patch_rev_state(err)) {
            set_last_error(err.c_str());
            return -1;
        }
        *out_rev = rayrust_abi::loaded_sdk_patch_rev_state().loaded_rev;
        return 0;
    } RAY_CATCH
    return -1;
}

int ray_check_private_symbol(const char *mangled_name) {
    ray_clear_error();
    try {
        if (!mangled_name) {
            set_last_error("mangled_name is null");
            return -1;
        }
        if (mangled_name[0] == '\0') {
            set_last_error("mangled_name is empty");
            return -1;
        }
        std::string err;
        const char *human = rayrust_abi::human_name_for_symbol(mangled_name);
        if (rayrust_abi::resolve_private_symbol(mangled_name, human, err) == nullptr) {
            set_last_error(err.c_str());
            return -1;
        }
        return 0;
    } RAY_CATCH
    return -1;
}

/// 取这次调用要用的运行时。先检查全进程共享的关闭闸门，再读取运行时指针，
/// 避免关闭期间与 SDK 拆卸竞态或误报“未初始化”。关闭标志用 RAY_ERROR_KIND_RUNTIME 的
/// 类别，Rust 侧据此得到 RayError::Runtime。共享 hub 不可用时干净报错而非终止进程。
static std::shared_ptr<ray::internal::RayRuntime> runtime_for_call(
    rayrust_abi::AbstractRayRuntimeGetInstanceFn get_instance = nullptr) {
    ProcessContextHub *hub = try_active_context_hub();
    if (hub == nullptr) {
        set_last_error("Ray runtime is not initialized");
        return nullptr;
    }
    if (hub->runtime_gate.closing) {
        set_last_error_kind(kRuntimeClosingMessage, RAY_ERROR_KIND_RUNTIME);
        return nullptr;
    }
    auto runtime = process_runtime(get_instance);
    if (!runtime) {
        set_last_error("Ray runtime is not initialized");
        return nullptr;
    }
    return runtime;
}

namespace {

/// 短查询在解析私有符号后进入关闭闸门，并与 `ray_init` 串行读取 SDK 运行时指针。
class RuntimeContextCall {
    std::optional<RefCountTicket> ticket_;
    rayrust_abi::NativeRayRuntimeGetWorkerContextFn native_ = nullptr;
    rayrust_abi::LocalModeRayRuntimeGetWorkerContextFn local_ = nullptr;
    std::string native_error_;
    std::string local_error_;

public:
    std::shared_ptr<ray::internal::RayRuntime> runtime;

    explicit RuntimeContextCall(bool needs_worker_context = true) {
        std::string err;
        auto get_instance = rayrust_abi::resolve_abstract_runtime_get_instance(err);
        if (!get_instance) {
            set_last_error(err.c_str());
            return;
        }
        if (needs_worker_context) {
            native_ = rayrust_abi::resolve_native_get_worker_context(native_error_);
            local_ = rayrust_abi::resolve_local_mode_get_worker_context(local_error_);
        }
        ticket_.emplace();
        if (!ticket_->entered) {
            ticket_->set_refusal_error();
            return;
        }
        auto &gate = active_context_hub()->runtime_gate;
        std::lock_guard<std::mutex> lock(gate.mutex);
        if (gate.initializing && !gate.closing) {
            set_last_error_kind("the Ray runtime is still initializing", RAY_ERROR_KIND_RUNTIME);
            return;
        }
        runtime = runtime_for_call(get_instance);
        if (runtime && !ray::IsInitialized()) {
            runtime.reset();
            set_last_error("Ray runtime is not initialized");
        }
    }

    const ray::core::WorkerContext *worker_context() const {
        if (runtime->IsLocalMode()) {
            if (local_) {
                return &local_(reinterpret_cast<ray::internal::LocalModeRayRuntime *>(runtime.get()));
            }
            set_last_error(local_error_.c_str());
        } else {
            if (native_) {
                return &native_(reinterpret_cast<ray::internal::NativeRayRuntime *>(runtime.get()));
            }
            set_last_error(native_error_.c_str());
        }
        return nullptr;
    }
};

/// 提交普通任务；本地模式持锁检查关闭标志、按阈值裁剪并记录返回的 object id。
/// 集群模式直接提交，由调用方在解析 options 之前已持有 `RefCountTicket`。
ray_bytes_t submit_task_and_record(
    ray::internal::RayRuntime &runtime,
    const ray::internal::RemoteFunctionHolder &holder,
    std::vector<ray::internal::TaskArg> &task_args,
    const ray::internal::CallOptions &options) {
    if (!runtime.IsLocalMode()) {
        std::string id = runtime.Call(holder, task_args, options);
        return dup_bytes(id);
    }
    // 提交与 `ray_shutdown` 的排空用同一把锁互斥：排空取走快照之后不会再有 id 进来，
    // 关闭开始之后提交的本地任务直接被拒。
    std::string id;
    {
        std::lock_guard<std::recursive_mutex> lock(local_tasks().mutex);
        // 关闭已经开始；或者调用方取到 `runtime` 之后已经发生了关闭（关闭已结束，
        // 或关闭之后又建了另一个运行时）。两种情况都不能再用这条运行时：它的线程池
        // 已经 join 过，再投递任务会让进程在退出析构时崩溃。
        if (runtime_closing() || local_tasks().shutting_down || !ray::IsInitialized() ||
            process_runtime().get() != &runtime) {
            set_last_error_kind(kRuntimeClosingMessage, RAY_ERROR_KIND_RUNTIME);
            return ray_bytes_t{nullptr, 0};
        }
        auto &ids = local_tasks().ids;
        if (ids.size() >= kLocalTaskPruneThreshold) {
            prune_ready_local_tasks(runtime, ids);
        }
        id = runtime.Call(holder, task_args, options);
        if (!id.empty()) {
            ids.push_back(id);
        }
    }
    return dup_bytes(id);
}

}  // namespace

void ray_shutdown(void) {
    try {
        // 若共享 hub 从未成功建立（例如 SDK 版本不匹配或缺失 GetFunctionManager 导致
        // `ray_init()` 已返回 `-1`），本包装层没有已启动的运行时，直接安全返回。
        if (try_active_context_hub() == nullptr) {
            return;
        }
        std::shared_ptr<ray::internal::RayRuntime> runtime;
        std::vector<std::string> pending;
        {
            std::lock_guard<std::recursive_mutex> lock(local_tasks().mutex);
            // 另一个线程已经在关闭：这一次直接返回，由那一次把运行时关掉。
            if (local_tasks().shutting_down) return;
            local_tasks().shutting_down = true;
            // 关闭标志必须在本地任务排空之前置位：排空期间放进来的调用可能活过排空、
            // 随后撞上 `ray::Shutdown()`。锁的次序固定为 `local_tasks().mutex` ->
            // `ref_count_gate_mutex()`；`leave_ref_count` 只取后者，不会反过来取前者。
            close_runtime_gate();
            pending.swap(local_tasks().ids);
            // 与快照同一把锁：排空的 id 一定属于这个运行时；这条引用也让它在排空期间活下来。
            runtime = process_runtime();
        }
        if (runtime && runtime->IsLocalMode() && !pending.empty()) {
            try {
                runtime->Wait(pending, static_cast<int>(pending.size()), -1);
            } catch (const std::exception &e) {
                // `ray_shutdown` 是 extern "C" 且没有错误通道；排空失败时任务可能仍在运行，
                // 让运行时消失会导致悬垂访问，就地终止并打印原因。
                fprintf(stderr,
                        "ray_shutdown: waiting for submitted local-mode tasks failed: %s\n",
                        e.what());
                std::abort();
            } catch (...) {
                fprintf(stderr,
                        "ray_shutdown: waiting for submitted local-mode tasks failed: unknown exception\n");
                std::abort();
            }
        }
        {
            // 关闭完成之前等待所有在途本地同步 actor 创建/调用退出，再执行拆卸；
            // `ray_init` 也取这把锁，于是初始化与关闭互斥。
            std::unique_lock<std::recursive_mutex> lock(local_tasks().mutex);
            local_tasks().actors_drained.wait(
                lock, [] { return local_tasks().in_flight_actors == 0; });
            // 全部本地任务与在途本地 actor 调用均已排空，安全回收任何未消费的信封条目。
            clear_local_task_contexts();
            runtime.reset();
            // 冻结并排空任何在途注册后再检查或调用 `ray::Shutdown()`：
            // 防止冗余的第二次 `ray_shutdown()` 与下一次初始化前的合法注册并发读写非原子 SDK 状态。
            freeze_registrations_and_wait();
            if (ray::IsInitialized()) {
                try {
                    ray::Shutdown();
                } catch (const std::exception &e) {
                    fprintf(stderr, "ray_shutdown: ray::Shutdown() threw: %s\n", e.what());
                } catch (...) {
                    fprintf(stderr,
                            "ray_shutdown: ray::Shutdown() threw an unknown C++ exception\n");
                }
            }
            if (!ray::IsInitialized()) {
                active_context_hub()->runtime_mode.store(0, std::memory_order_release);
                unfreeze_registrations();
            }
            local_tasks().shutting_down = false;
        }
    } catch (const std::exception &e) {
        fprintf(stderr, "ray_shutdown: unexpected exception: %s\n", e.what());
        try {
            std::lock_guard<std::recursive_mutex> lock(local_tasks().mutex);
            local_tasks().shutting_down = false;
        } catch (...) {
        }
    } catch (...) {
        fprintf(stderr, "ray_shutdown: unexpected unknown exception\n");
        try {
            std::lock_guard<std::recursive_mutex> lock(local_tasks().mutex);
            local_tasks().shutting_down = false;
        } catch (...) {
        }
    }
}

// ─── Object Store ─────────────────────────────────────────────

/// 零长度结果：Ray 将该对象标记为失败，其错误类型不在 C++ SDK 翻译的七种之内且未附带错误文本。
///
/// 上游 `MakeErrorMetadataBuffer`（`src/ray/common/ray_object.cc:36-40`）将 `ErrorType`
/// 写成十进制元数据字符串；无 `RayErrorInfo` 的失败对象由
/// `RayObject::RayObject(rpc::ErrorType, const rpc::RayErrorInfo *)`
/// （`src/ray/common/ray_object.cc:97-106`，无载荷分支在 `:98-101`）构造，只有元数据、
/// 没有数据缓冲区。`NativeObjectStore::CheckException`
/// （`cpp/src/ray/runtime/object/native_object_store.cc:70-88`）只把 27 种 `ErrorType`
/// 中的七种翻译成 C++ 异常，其余不抛出异常；随后 `NativeObjectStore::GetRaw`
/// （同文件 `:90-134`，逐元素处理在 `:104-132`）把空数据缓冲区复制成长度为 0 的
/// `msgpack::sbuffer` 并丢弃元数据。公开运行时接口（`ray/api/ray_runtime.h:58-68`）的
/// `Get` 只返回 `msgpack::sbuffer`，没有读取对象元数据的入口。
/// 本 crate 写入对象存储的每个值都经过 msgpack 序列化，至少占一字节（`nil` 为 `0xc0`），
/// 因此 `Get` 成功返回零字节缓冲区只来自这类无错误文本的未翻译失败对象。
/// 携带 `RayErrorInfo` 的未翻译类型（如 `RUNTIME_ENV_SETUP_FAILED`、
/// `TASK_UNSCHEDULABLE_ERROR` 与 actor 任务取消，见 `ray_object.cc:103-105`、
/// `src/ray/core_worker/task_submission/normal_task_submitter.cc:371-386` 及
/// `src/ray/core_worker/task_submission/actor_task_submitter.cc:846-853`、`:982-990`）
/// 载荷为 `9 + N` 字节的 protobuf 帧，由 Rust 侧 `error_payload::extract` 在读取时
/// （解码之前）识别并转为 `RayError::Unclassified`，不进入零长度分支。
static const char *kUntranslatedObjectError =
    "the object carries no data and Ray raised no exception: Ray failed it with an "
    "error type the C++ SDK does not translate and that records no error text "
    "(TASK_CANCELLED of a task is the common case; the SDK translates seven of the 27 "
    "rpc::ErrorType values)";

ray_bytes_t ray_put(const char *data, size_t len) {
    ray_clear_error();
    try {
        // 零长度在进入 SDK 之前就被拒：`msgpack::sbuffer(0).data()` 是空指针，
        // `LocalMemoryBuffer` 对空指针 RAY_CHECK（`src/ray/common/buffer.h:77`），
        // 两种模式都会终止进程。读侧的「零长度只可能是未翻译失败对象」这条前提
        // 因此有了写侧保证。
        if (len == 0) {
            set_last_error("the object store cannot store a zero-length value: Ray's "
                           "LocalMemoryBuffer requires a non-null data pointer "
                           "(src/ray/common/buffer.h:77), and every serialized value is "
                           "at least one byte");
            return ray_bytes_t{nullptr, 0};
        }
        // `len > 0` 时 `data` 必须非空：`buffer->write` 直接 memcpy，空源指针是
        // 未定义行为。`ray_put_xlang` 对同一参数有同样的检查，两个 put 入口的
        // 契约必须一致，原始 C 驱动也会直接调这套 ABI。
        if (!data) {
            set_last_error("data pointer is null");
            return ray_bytes_t{nullptr, 0};
        }
        // 先持全进程共享 `RefCountTicket` 再读 `process_runtime()`：关闭一旦开始立即拒单，
        // 已获票的调用则阻塞 `close_runtime_gate()` 直到 `Put` 完成，绝不与 `ray::Shutdown()`
        // 竞争读全局 `shared_ptr`。
        RefCountTicket ticket;
        if (!ticket.entered) {
            ticket.set_refusal_error();
            return ray_bytes_t{nullptr, 0};
        }
        auto runtime = runtime_for_call();
        if (!runtime) return ray_bytes_t{nullptr, 0};

        // The data from Rust is already msgpack-serialized (by rmp-serde).
        // Write it directly into the sbuffer without wrapping in pack_bin,
        // because the C++ SDK stores the buffer as-is and returns it as-is
        // on Get. Wrapping would add an extra Bin8 marker that breaks
        // deserialization on the Rust side.
        auto buffer = std::make_shared<msgpack::sbuffer>(len);
        buffer->write(data, len);

        std::string id = runtime->Put(buffer);
        return dup_bytes(id);
    } RAY_CATCH
    return ray_bytes_t{nullptr, 0};
}

ray_bytes_t ray_put_xlang(const char *data, size_t len) {
    ray_clear_error();
    try {
        // 参数校验排在取运行时与关闭闸门之前：无运行时也可直接验证，且关闭期间遇到
        // 非法参数仍报参数错误，合法参数在关闭闸门报 RAY_ERROR_KIND_RUNTIME。
        if (len == 0) {
            set_last_error("the object store cannot store a zero-length value: Ray's "
                           "LocalMemoryBuffer requires a non-null data pointer "
                           "(src/ray/common/buffer.h:77), and every serialized value is "
                           "at least one byte");
            return ray_bytes_t{nullptr, 0};
        }
        if (!data) {
            set_last_error("data pointer is null");
            return ray_bytes_t{nullptr, 0};
        }
        if (len <= ray::internal::XLANG_HEADER_LEN) {
            set_last_error("XLANG payload must be larger than the 9-byte header");
            return ray_bytes_t{nullptr, 0};
        }
        bool valid_header = false;
        uint64_t declared_len = 0;
        try {
            msgpack::unpacked unpacked =
                msgpack::unpack(data, ray::internal::XLANG_HEADER_LEN);
            if (unpacked.get().type == msgpack::type::POSITIVE_INTEGER) {
                declared_len = unpacked.get().as<uint64_t>();
                valid_header = true;
            }
        } catch (const std::exception &) {
            valid_header = false;
        }
        const uint64_t body_len =
            static_cast<uint64_t>(len - ray::internal::XLANG_HEADER_LEN);
        if (!valid_header) {
            set_last_error(
                "ray_put_xlang requires a payload starting with a 9-byte XLANG header "
                "whose first msgpack value is a non-negative integer body length");
            return ray_bytes_t{nullptr, 0};
        }
        if (declared_len != body_len) {
            std::string msg =
                "ray_put_xlang requires the 9-byte XLANG header to declare a body "
                "length equal to len - 9 (" +
                std::to_string(body_len) + " bytes), got " +
                std::to_string(declared_len) + " bytes";
            set_last_error(msg.c_str());
            return ray_bytes_t{nullptr, 0};
        }

        // 在持有 `RefCountTicket` 之前完成冷符号解析，确保 ticket 存活期间绝不调 `dlsym()`
        // 争夺 `dl_load_lock`，断绝 `ray_shutdown() <-> ray_put_xlang() <-> ELF ctor` 死锁环。
        std::string sym_err;
        auto cw_is_init = rayrust_abi::resolve_core_worker_is_initialized(sym_err);
        auto cw_get = cw_is_init ? rayrust_abi::resolve_core_worker_get(sym_err) : nullptr;
        auto cw_put = cw_get ? rayrust_abi::resolve_core_worker_put(sym_err) : nullptr;
        auto st_dtor = cw_put ? rayrust_abi::resolve_status_dtor(sym_err) : nullptr;
        {
            std::string ignored_err;
            (void)rayrust_abi::resolve_status_to_string(ignored_err);
        }

        // 先持全进程共享 `RefCountTicket` 再读 `process_runtime()`。
        RefCountTicket ticket;
        if (!ticket.entered) {
            ticket.set_refusal_error();
            return ray_bytes_t{nullptr, 0};
        }
        auto runtime = runtime_for_call();
        if (!runtime) return ray_bytes_t{nullptr, 0};

        // 本地模式不启动 CoreWorkerProcess 与 Python 执行器，LocalModeObjectStore::PutRaw
        // （cpp/src/ray/runtime/object/local_mode_object_store.cc:34-38、:40-46）只能写入
        // 空 metadata，直接返回错误。
        if (runtime->IsLocalMode()) {
            set_last_error(
                "put_xlang is not supported in local mode: local mode starts no "
                "CoreWorkerProcess or Python executor and LocalModeObjectStore "
                "cannot attach XLANG metadata");
            return ray_bytes_t{nullptr, 0};
        }

        if (!cw_is_init || !cw_get || !cw_put || !st_dtor) {
            set_last_error(sym_err.c_str());
            return ray_bytes_t{nullptr, 0};
        }
        if (!cw_is_init()) {
            set_last_error(
                "put_xlang is not supported in local mode: local mode starts no "
                "CoreWorkerProcess or Python executor and LocalModeObjectStore "
                "cannot attach XLANG metadata");
            return ray_bytes_t{nullptr, 0};
        }

        auto data_buf = std::make_shared<rayrust_abi::OwnedRayBuffer>(
            reinterpret_cast<const uint8_t *>(data), len);
        auto meta_buf = std::make_shared<rayrust_abi::OwnedRayBuffer>(
            reinterpret_cast<const uint8_t *>(ray::internal::METADATA_STR_XLANG.data()),
            ray::internal::METADATA_STR_XLANG.size());
        ray::RayObject object(std::move(data_buf), std::move(meta_buf));
        ray::ObjectID object_id;
        ray::Status status = cw_put(&cw_get(), object, {}, &object_id);
        if (!status.ok()) {
            throw ray::internal::RayException("Put object error: " + status.ToString());
        }
        return dup_bytes(object_id.Binary());
    } RAY_CATCH
    return ray_bytes_t{nullptr, 0};
}

/// 将 `RayRuntime::Get` 返回的非空 `msgpack::sbuffer` 底层字节缓冲区移交给 `out`。
///
/// `NativeObjectStore::GetRaw`（`cpp/src/ray/runtime/object/native_object_store.cc:61-68, 90-134`）
/// 与 `LocalModeObjectStore::GetRaw`（`cpp/src/ray/runtime/object/local_mode_object_store.cc:48-55, 57-80`）
/// 每次调用均构造独立的 `std::make_shared<msgpack::sbuffer>`。`msgpack::sbuffer`
/// （`msgpack/v1/sbuffer.hpp:24-141`）在构造（`:26-36`，`:31`）与扩容（`:108-129`，`:122`）时使用
/// 全局 C 标准库 `::malloc` / `::realloc` 分配 `m_data`，析构（`:38-41`，`:40`）调用 `::free(m_data)`，
/// 与 `ray_free_bytes` / `ray_free_bytes_array` 的 `std::free` 属于同一分配器。当 `buffer`
/// 由当前调用独占（`use_count() == 1`）且 `data()` 非空时，通过 `sbuffer::release()`（`:93-100`）
/// 直接交出 `m_data` 并将 `sbuffer` 内部指针清零；共享缓冲区的防御分支退回 `std::malloc` + `std::memcpy`。
static bool take_sbuffer_bytes(std::shared_ptr<msgpack::sbuffer> &buffer,
                               ray_bytes_t &out) {
    const size_t size = buffer->size();
    if (buffer.use_count() == 1 && buffer->data() != nullptr) {
        char *data = buffer->release();
        out = ray_bytes_t{data, size};
        return true;
    }
    char *data = static_cast<char *>(std::malloc(size));
    if (!data) {
        out = ray_bytes_t{nullptr, 0};
        return false;
    }
    std::memcpy(data, buffer->data(), size);
    out = ray_bytes_t{data, size};
    return true;
}

ray_bytes_t ray_get(const char *id_data, size_t id_len, int timeout_ms) {
    ray_clear_error();
    try {
        // `-1` 表示永久等待，更小的值会让上游 memory_store.cc 的
        // RAY_CHECK(timeout_ms >= 0 || timeout_ms == -1) 终止进程。
        if (timeout_ms < -1) {
            set_last_error("timeout_ms must be -1 or non-negative");
            return ray_bytes_t{nullptr, 0};
        }
        if (check_object_id(id_data, id_len) != 0) return ray_bytes_t{nullptr, 0};
        // 短有界读取（0..=500ms，覆盖 ActorPool 后台分片拉取）计入 `RefCountTicket`，
        // 确保 `ray_shutdown()` 等待当前短切片返回后再拆 CoreWorkerProcess。
        std::optional<RefCountTicket> ticket;
        if (timeout_ms >= 0 && timeout_ms <= 500) {
            ticket.emplace();
            if (!ticket->entered) {
                ticket->set_refusal_error();
                return ray_bytes_t{nullptr, 0};
            }
        }
        auto runtime = runtime_for_call();
        if (!runtime) return ray_bytes_t{nullptr, 0};

        std::string id(id_data, id_len);
        auto buffer = runtime->Get(id, timeout_ms);
        if (!buffer) {
            set_last_error("the object store returned no buffer");
            return ray_bytes_t{nullptr, 0};
        }

        const size_t size = buffer->size();
        if (size == 0) {
            set_last_error_kind(kUntranslatedObjectError, RAY_ERROR_KIND_UNCLASSIFIED);
            return ray_bytes_t{nullptr, 0};
        }
        ray_bytes_t out{nullptr, 0};
        if (!take_sbuffer_bytes(buffer, out)) {
            set_last_error("out of memory copying the object");
            return ray_bytes_t{nullptr, 0};
        }
        return out;
    } RAY_CATCH
    return ray_bytes_t{nullptr, 0};
}

// ─── Reference Counting ──────────────────────────────────────

int ray_add_local_reference(const char *id_data, size_t id_len) {
    ray_clear_error();
    RefCountTicket ticket;
    if (!ticket.entered) return 0;  // 关闭已经开始：core worker 即将消失，无需计数
    try {
        if (check_object_id(id_data, id_len) != 0) return -1;
        auto runtime = process_runtime();
        if (!runtime) {
            set_last_error("Ray runtime is not initialized");
            return -1;
        }
        runtime->AddLocalReference(std::string(id_data, id_len));
        return 0;
    } RAY_CATCH
    return -1;
}

int ray_remove_local_reference(const char *id_data, size_t id_len) {
    ray_clear_error();
    RefCountTicket ticket;
    if (!ticket.entered) return 0;  // 关闭已经开始：core worker 即将消失，无需计数
    try {
        if (check_object_id(id_data, id_len) != 0) return -1;
        auto runtime = process_runtime();
        if (!runtime) {
            set_last_error("Ray runtime is not initialized");
            return -1;
        }
        runtime->RemoveLocalReference(std::string(id_data, id_len));
        return 0;
    } RAY_CATCH
    return -1;
}

bool *ray_wait(const ray_bytes_t *ids, size_t count, size_t num_objects, int timeout_ms) {
    ray_clear_error();
    try {
        if (timeout_ms < -1) {
            set_last_error("timeout_ms must be -1 or non-negative");
            return nullptr;
        }
        if (count > 0 && !ids) {
            set_last_error("object id array is null");
            return nullptr;
        }
        for (size_t i = 0; i < count; i++) {
            if (check_object_id(ids[i].data, ids[i].len) != 0) return nullptr;
        }
        // 数量与重复 id 这两条是 Ray 自己的规则（src/ray/core_worker/core_worker.cc:1475-1483）：
        // 集群模式的 core worker 不看对象是否就绪，两类参数一律拒绝；本地模式没有 core
        // worker，永远走不到那里，同一个输入在那里要么给出错误答案、要么终止进程。
        // 终止那一路要两条同时成立：数量大于去重后的集合大小，且去重后的 id 里还有没进
        // 本地存储的。本地模式把 id 收进 flat_hash_set 去重之后仍把原数量传给 memory_store
        // （local_mode_object_store.cc:82-97），这时 GetImpl 构造的 GetRequest 数量大于它
        // 持有的 id 个数，memory_store.cc:89 的 RAY_CHECK 终止整个进程，RAY_CATCH 抓不到；
        // 全部 id 都已经在本地存储里时 GetImpl 在构造 GetRequest 之前就返回 Status::OK，
        // 同一个输入得到的是 Ok。两种情形都要在碰 runtime 之前拒掉，才能与集群模式一致。
        //
        // 上界同时挡住超过 int 的值：SDK 的 `Wait` 只收 int，下面的 static_cast 因此安全。
        if (num_objects < 1 || num_objects > count ||
            num_objects > static_cast<size_t>(std::numeric_limits<int>::max())) {
            set_last_error(
                "Number of objects to wait for must be between 1 and the number of ids.");
            return nullptr;
        }
        // 28 字节的 id 没有额外信息，直接按字节比较。
        std::unordered_set<std::string> seen_ids;
        for (size_t i = 0; i < count; i++) {
            if (!seen_ids.emplace(ids[i].data, ids[i].len).second) {
                set_last_error("Duplicate object IDs not supported in wait.");
                return nullptr;
            }
        }
        // 短有界等待（0..=500ms，覆盖 ActorPool / get_async 的全部后台轮询切片）计入
        // `RefCountTicket`，确保 `ray_shutdown()` 最多等待一个短切片结束再拆 CoreWorkerProcess，
        // 杜绝后台 `Wait` 过闸后撞上集群 SDK 的 `QuickExit()`。
        std::optional<RefCountTicket> ticket;
        if (timeout_ms >= 0 && timeout_ms <= 500) {
            ticket.emplace();
            if (!ticket->entered) {
                ticket->set_refusal_error();
                return nullptr;
            }
        }
        auto runtime = runtime_for_call();
        if (!runtime) return nullptr;

        std::vector<std::string> id_vec;
        id_vec.reserve(count);
        for (size_t i = 0; i < count; i++) {
            id_vec.emplace_back(ids[i].data, ids[i].len);
        }

        auto results = runtime->Wait(id_vec, static_cast<int>(num_objects), timeout_ms);

        bool *out = static_cast<bool *>(std::malloc(count * sizeof(bool)));
        if (!out) {
            set_last_error("out of memory allocating the result array");
            return nullptr;
        }
        // `Wait` 的结果比 id 列表短时，尾部保持「未就绪」：把 malloc 来的未初始化
        // 堆内存交给 Rust，任何非零字节都会被读成 true。
        for (size_t i = 0; i < count; i++) {
            out[i] = i < results.size() && results[i];
        }
        return out;
    } RAY_CATCH
    return nullptr;
}

// ─── Task ─────────────────────────────────────────────────────

/// 引用参数的宽度检查：`is_ref[i]` 为真时 `args[i]` 必须是 28 字节的 ObjectID。
/// 宽度不符的 id 交给 Ray 会在 `ObjectID::FromBinary` 的 RAY_CHECK 终止进程
/// （src/ray/common/id.h:430-441）；本地模式更早一步用无期限的 `runtime->Get(id)`
/// 读值，0 字节在那里永久等待。所以每个引用参数都要在构造 TaskArg 之前拒掉，
/// 抛出的消息由入口的 RAY_CATCH 存进 ray_last_error_bytes()。
static void check_reference_arg_ids(const ray_bytes_t *args, size_t arg_count,
                                    const bool *is_ref, size_t is_ref_count) {
    if (arg_count > 0 && !args) {
        throw std::invalid_argument("argument array is null");
    }
    if (!is_ref) {
        if (is_ref_count != 0) {
            throw std::invalid_argument(
                "is_ref is null with non-zero is_ref_count (" +
                std::to_string(is_ref_count) + ")");
        }
        // 空的 is_ref 约定「全部是值参数」：循环里对值参数的两项检查同样要跑。
        // 跳过它们的话，`ray_actor_create_*`（默认 is_ref = nullptr）的每一个构造参数
        // 都完全未经校验，空源指针会走进 `memcpy`，零长度值会进 RAY_CHECK 终止进程。
        for (size_t i = 0; i < arg_count; i++) {
            if (args[i].len > 0 && !args[i].data) {
                throw std::invalid_argument(
                    "argument " + std::to_string(i) +
                    " has a null data pointer with non-zero length");
            }
            if (args[i].len == 0) {
                throw std::invalid_argument(
                    "argument " + std::to_string(i) +
                    " is a zero-length value argument; Ray wraps argument buffers in "
                    "LocalMemoryBuffer, which RAY_CHECKs a null data pointer and "
                    "terminates the process in both modes");
            }
        }
        return;
    }
    if (is_ref_count != arg_count) {
        throw std::invalid_argument(
            "is_ref_count (" + std::to_string(is_ref_count) +
            ") does not match arg_count (" + std::to_string(arg_count) + ")");
    }
    for (size_t i = 0; i < arg_count; i++) {
        // 值参数同样要检查：`build_task_args_cpp` 与 `build_task_args_python` 都会
        // 把非空长度的值直接写进缓冲区，空源指针是未定义行为。
        if (args[i].len > 0 && !args[i].data) {
            throw std::invalid_argument(
                "argument " + std::to_string(i) +
                " has a null data pointer with non-zero length");
        }
        if (!is_ref[i]) {
            // 值参数为零长度时，SDK 把参数包进 `ray::LocalMemoryBuffer(buf->data(),
            // buf->size())`，空 sbuffer 的 `data()` 是空指针，那个 RAY_CHECK 直接终止
            // 进程（`src/ray/common/buffer.h:77`），RAY_CATCH 拦不住。`ray_put` 对同样
            // 的情况也是拒绝的。
            if (args[i].len == 0) {
                throw std::invalid_argument(
                    "argument " + std::to_string(i) +
                    " is a zero-length value argument; Ray wraps argument buffers in "
                    "LocalMemoryBuffer, which RAY_CHECKs a null data pointer and terminates "
                    "the process in both modes");
            }
            continue;
        }
        if (!args[i].data) {
            throw std::invalid_argument(
                "argument " + std::to_string(i) +
                " is passed by reference, but its id is null");
        }
        if (args[i].len != ray::ObjectID::kLength) {
            throw std::invalid_argument(
                "argument " + std::to_string(i) +
                " is passed by reference, so its id must be " +
                std::to_string(ray::ObjectID::kLength) + " bytes, got " +
                std::to_string(args[i].len) + " bytes");
        }
    }
}

/// Helper: build TaskArg vector for CPP tasks.
/// `is_ref` array marks which args are ObjectRef references (pass by ID)
/// vs value args (pass by serialized msgpack). `is_ref == NULL` requires
/// `is_ref_count == 0`, and `is_ref != NULL` requires `is_ref_count == arg_count`.
///
/// In local mode there is no core worker to deliver the referenced object, so a
/// reference arg is read into a value before submission, the same thing the SDK
/// does in local mode (ray/api/arguments.h:43-52). That read has no deadline,
/// like `get()`: a two-step graph submits a reference whose task has not
/// finished yet, and waiting for it is the point of the feature. The `!buffer`
/// branch therefore only covers the case where Ray itself cannot produce a
/// value; ids coming from the type-checked `TaskArg` entries are rejected by the
/// Rust side before they reach this layer, but the raw entries
/// (`task_call_async` / `actor_call_async` with pre-split `data`/`is_ref`) skip
/// that validation, so an id of unknown origin can arrive here: local mode then
/// waits in `runtime->Get(id)` with no deadline. In cluster mode the id stays an
/// id and the core worker delivers the value to the worker.
static std::vector<ray::internal::TaskArg>
build_task_args_cpp(ray::internal::RayRuntime *runtime,
                    const ray_bytes_t *args, size_t arg_count,
                    const bool *is_ref = nullptr,
                    size_t is_ref_count = 0) {
    check_reference_arg_ids(args, arg_count, is_ref, is_ref_count);
    std::vector<ray::internal::TaskArg> task_args;
    task_args.reserve(arg_count);
    for (size_t i = 0; i < arg_count; i++) {
        ray::internal::TaskArg arg;
        if (is_ref && is_ref[i]) {
            // ObjectRef argument: pass by reference (object ID)
            std::string id(args[i].data, args[i].len);
            if (runtime->IsLocalMode()) {
                auto buffer = runtime->Get(id);
                if (!buffer) {
                    throw std::runtime_error(
                        "cannot read the object referenced by arg " + std::to_string(i));
                }
                arg.buf = std::move(*buffer);
            } else {
                arg.id = std::move(id);
            }
        } else {
            // Value argument: raw msgpack
            arg.buf = msgpack::sbuffer(args[i].len);
            arg.buf->write(args[i].data, args[i].len);
        }
        task_args.push_back(std::move(arg));
    }
    return task_args;
}

/// Helper: build TaskArg vector for Python tasks (xlang wrapped).
/// Args from Rust are ALREADY msgpack-serialized by rmp-serde.
/// We must NOT call Serializer::Serialize on them again — that would
/// wrap the data in pack_bin/bin8, which Python's msgpack.unpackb
/// cannot decode (expects the original msgpack type markers).
///
/// XLANG format per C++ SDK's Arguments::WrapArgsImpl:
///   [dummy_kwargs (RAW metadata)]  +  [xlang_header + raw_data (XLANG metadata)]
/// where xlang_header = [msgpack_int(data_len)] [zero_padding to XLANG_HEADER_LEN]
static std::vector<ray::internal::TaskArg>
build_task_args_python(const ray_bytes_t *args, size_t arg_count,
                       const bool *is_ref = nullptr,
                       size_t is_ref_count = 0) {
    check_reference_arg_ids(args, arg_count, is_ref, is_ref_count);
    std::vector<ray::internal::TaskArg> task_args;
    task_args.reserve(arg_count * 2);
    for (size_t i = 0; i < arg_count; i++) {
        // Check if this arg is an ObjectRef (pass by reference)
        if (is_ref && is_ref[i]) {
            // ObjectRef argument: pass by reference (object ID)
            // Ray's core will fetch the data from the store and deliver to Python.
            // We set meta_str = XLANG so Python knows to use xlang deserialization.
            // The stored data must have xlang header (use put_xlang() on Rust side).
            ray::internal::TaskArg dummy;
            dummy.buf = msgpack::sbuffer(ray::internal::METADATA_STR_DUMMY.size());
            dummy.buf->write(ray::internal::METADATA_STR_DUMMY.data(),
                             ray::internal::METADATA_STR_DUMMY.size());
            dummy.meta_str = ray::internal::METADATA_STR_RAW;
            task_args.push_back(std::move(dummy));

            ray::internal::TaskArg ref_arg;
            ref_arg.id = std::string(args[i].data, args[i].len);
            ref_arg.meta_str = ray::internal::METADATA_STR_XLANG;
            task_args.push_back(std::move(ref_arg));
            continue;
        }

        // Value argument: wrap with xlang header
        // 1. Dummy kwargs (for Python)
        ray::internal::TaskArg dummy;
        dummy.buf = msgpack::sbuffer(ray::internal::METADATA_STR_DUMMY.size());
        dummy.buf->write(ray::internal::METADATA_STR_DUMMY.data(),
                         ray::internal::METADATA_STR_DUMMY.size());
        dummy.meta_str = ray::internal::METADATA_STR_RAW;
        task_args.push_back(std::move(dummy));

        // 2. Data with xlang header
        //    data_len encoded as msgpack int, then zero-padded to XLANG_HEADER_LEN
        //    Then raw msgpack bytes (already serialized by Rust's rmp-serde)
        auto len_buf = ray::internal::Serializer::Serialize(args[i].len);

        ray::internal::TaskArg xlang_arg;
        xlang_arg.buf = msgpack::sbuffer(ray::internal::XLANG_HEADER_LEN + args[i].len);
        xlang_arg.buf->write(len_buf.data(), len_buf.size());
        for (size_t j = len_buf.size(); j < ray::internal::XLANG_HEADER_LEN; ++j) {
            xlang_arg.buf->write("", 1);
        }
        // Write raw msgpack bytes directly — no Serializer::Serialize wrapping
        xlang_arg.buf->write(args[i].data, args[i].len);
        xlang_arg.meta_str = ray::internal::METADATA_STR_XLANG;
        task_args.push_back(std::move(xlang_arg));
    }
    return task_args;
}

/// Call a remote task with full CallOptions.
/// `options_json` is a JSON object string; see ray_c.h for the field set.
ray_bytes_t ray_task_call_with_options(const char *func_name,
                                         const ray_bytes_t *args,
                                         size_t arg_count,
                                         const bool *is_ref,
                                         size_t is_ref_count,
                                         const char *options_json) {
    ray_clear_error();
    if (!func_name) {
        set_last_error("func_name is null");
        return ray_bytes_t{nullptr, 0};
    }
    if (is_reserved_internal_function_name(func_name)) {
        set_last_error("func_name is reserved for rayrust internal use");
        return ray_bytes_t{nullptr, 0};
    }
    try {
        std::string fn(func_name);
        ray::internal::RemoteFunctionHolder holder{std::move(fn)};
        // 引用参数先在这里查一次（`build_task_args_cpp` 内部还会再查，幂等），让引用参数
        // 错误优先于关闭错误，与 `ray_c.h` 的判定次序一致。
        check_reference_arg_ids(args, arg_count, is_ref, is_ref_count);

        auto runtime = runtime_for_call();
        if (!runtime) return ray_bytes_t{nullptr, 0};

        // 集群模式下在 `parse_call_options`（内含 `GetPlacementGroupById`）之前
        // 取得在途凭证，覆盖整个 options 解析与提交窗口，防止与 `ray_shutdown` 竞态。
        std::optional<RefCountTicket> ticket;
        if (!runtime->IsLocalMode()) {
            ticket.emplace();
            if (!ticket->entered) {
                set_last_error_kind(kRuntimeClosingMessage, RAY_ERROR_KIND_RUNTIME);
                return ray_bytes_t{nullptr, 0};
            }
        }

        auto task_args =
            build_task_args_cpp(runtime.get(), args, arg_count, is_ref, is_ref_count);

        // The SDK leaves bundle_index uninitialized in CallOptions; -1 means
        // "any bundle" and must be set before parse_call_options may leave it.
        ray::internal::CallOptions options;
        options.bundle_index = -1;
        parse_call_options(runtime.get(), options_json, options);
        apply_default_task_cpu(options);

        // 本地模式下若目标为已注册 Rust 函数且提交线程持有活跃 actor 锁或回调令牌，
        // 向参数尾追加 25 字节魔数信封，供 Ray 本地线程池上的 `invoke_rust_function` 恢复。
        uint64_t local_ctx_id = 0;
        if (runtime->IsLocalMode()) {
            local_ctx_id = append_local_task_context_envelope(holder.function_name_, task_args);
        }
        try {
            ray_bytes_t res = submit_task_and_record(*runtime, holder, task_args, options);
            if (local_ctx_id != 0 && res.data == nullptr) {
                discard_local_task_context(local_ctx_id);
            }
            return res;
        } catch (...) {
            if (local_ctx_id != 0) {
                discard_local_task_context(local_ctx_id);
            }
            throw;
        }
    } RAY_CATCH
    return ray_bytes_t{nullptr, 0};
}

/// 提交 Python 任务的共同实现：名字检查、本地模式判定、参数构造与提交都在这里，
/// 两个入口只差一个 options JSON。`options_json` 可以是 NULL 或空串（不设任何选项）。
static ray_bytes_t submit_python_task(const char *module_name,
                                      const char *function_name,
                                      const ray_bytes_t *args,
                                      size_t arg_count,
                                      const bool *is_ref,
                                      size_t is_ref_count,
                                      const char *options_json) {
    ray_clear_error();
    try {
        // 次序按参数次序：module 是第一个参数，它的两条检查先报。这两条检查都排在取
        // 运行时之前，被拒的调用不建运行时、不建 holder、不提交任务、不碰 SDK，也能在
        // 没有运行时的进程里测；它们还排在下面对本地模式的判定之前，所以本地模式 +
        // 空 module 名报名字错误，本地模式 + 注册过同名 Rust 函数的名字报的还是那条本地
        // 模式冲突错误。空 module 名永远跑不通：importlib 对空名字无条件抛 ValueError
        // （详见 ray_c.h），任务必然在 worker 里失败并且 worker 退出。function 名不在这里
        // 判定：空 function 名查到的是 module 对象本身，那个对象可以可调用，这种情况下
        // 任务真能跑，拒它就会拒掉能跑通的调用。只拦空指针（std::string(nullptr) 是未定义
        // 行为）。
        if (!module_name) {
            set_last_error("module_name is null");
            return ray_bytes_t{nullptr, 0};
        }
        if (module_name[0] == '\0') {
            set_last_error(
                "the module name is empty: the worker imports the module by name "
                "(python/ray/_private/function_manager.py:138, importlib.import_module) "
                "and importlib raises ValueError: Empty module name for an empty "
                "string, so the task fails inside the worker and the worker exits with "
                "SYSTEM_ERROR; the caller's first read gets a worker error whose "
                "message Rust extracts from the recorded error payload (or renders "
                "lossily as UTF-8). This entry "
                "refuses the name before submission instead.");
            return ray_bytes_t{nullptr, 0};
        }
        if (!function_name) {
            set_last_error("function_name is null");
            return ray_bytes_t{nullptr, 0};
        }
        if (is_reserved_internal_function_name(function_name)) {
            set_last_error("function_name is reserved for rayrust internal use");
            return ray_bytes_t{nullptr, 0};
        }
        // 引用参数先在这里查一次（`build_task_args_python` 内部还会再查，幂等），让引用
        // 参数错误优先于关闭错误，与 `ray_c.h` 的判定次序一致。
        check_reference_arg_ids(args, arg_count, is_ref, is_ref_count);
        auto runtime = runtime_for_call();
        if (!runtime) return ray_bytes_t{nullptr, 0};
        if (runtime->IsLocalMode()) {
            // 本地 submitter 丢掉 module 与语言，只按函数名建 C++ descriptor
            // （cpp/src/ray/runtime/task/local_mode_task_submitter.cc:39-40），任务规格的
            // 语言也写成 CPP（同文件 :52-56）。进程里注册过同名 Rust 函数时，这个「Python
            // 任务」执行的是那个 Rust 回调。
            bool name_conflict;
            {
                std::lock_guard<std::mutex> lock(rust_functions_mutex());
                name_conflict =
                    get_rust_functions().count(std::string(function_name)) != 0;
            }
            if (name_conflict) {
                set_last_error(
                    ("task_call_python cannot submit \"" + std::string(module_name) + "." +
                     std::string(function_name) +
                     "\" in local mode: the local submitter drops the module and the "
                     "language and resolves the function name in the registered Rust "
                     "function map "
                     "(cpp/src/ray/runtime/task/local_mode_task_submitter.cc:39-40), so the "
                     "Rust function registered under that name would run instead of the "
                     "Python function")
                        .c_str());
                return ray_bytes_t{nullptr, 0};
            }
        }

        ray::internal::RemoteFunctionHolder holder(
            std::string(module_name), std::string(function_name),
            "", ray::internal::LangType::PYTHON);

        // 集群模式下在 `parse_call_options`（内含 `GetPlacementGroupById`）之前
        // 取得在途凭证，覆盖整个 options 解析与提交窗口。
        std::optional<RefCountTicket> ticket;
        if (!runtime->IsLocalMode()) {
            ticket.emplace();
            if (!ticket->entered) {
                set_last_error_kind(kRuntimeClosingMessage, RAY_ERROR_KIND_RUNTIME);
                return ray_bytes_t{nullptr, 0};
            }
        }

        auto task_args = build_task_args_python(args, arg_count, is_ref, is_ref_count);

        // 与 ray_task_call_with_options 同一顺序：SDK 把 CallOptions 的 bundle_index
        // 留成未初始化，先置 -1（group 内任意 bundle）再解析 options。
        //
        // 调用方没写 CPU 时补 1.0，Python 的 `@ray.remote` 就是这个默认值
        // （来历与上游行号见 apply_default_task_cpu 的说明）；显式的 `"CPU":0` 经
        // emplace 保留 0，是退出这一默认的唯一方式。不收 options 的入口传 NULL，所以
        // 它提交的任务照样要 1 个 CPU。
        ray::internal::CallOptions options;
        options.bundle_index = -1;
        parse_call_options(runtime.get(), options_json, options);
        apply_default_task_cpu(options);
        return submit_task_and_record(*runtime, holder, task_args, options);
    } RAY_CATCH
    return ray_bytes_t{nullptr, 0};
}

/// Call a Python remote function.
/// `module_name` and `function_name` are null-terminated C strings.
/// `args` are msgpack-serialized arguments (will be wrapped with xlang header).
/// 这个入口不收 options，提交的任务保持默认的 1 个 CPU；要 options 用
/// ray_task_call_python_with_options。
ray_bytes_t ray_task_call_python(const char *module_name,
                                  const char *function_name,
                                  const ray_bytes_t *args,
                                  size_t arg_count,
                                  const bool *is_ref,
                                  size_t is_ref_count) {
    return submit_python_task(module_name, function_name, args, arg_count, is_ref,
                              is_ref_count, nullptr);
}

/// Call a Python remote function with full CallOptions.
/// `options_json` is a JSON object string; see ray_c.h for the field set.
ray_bytes_t ray_task_call_python_with_options(const char *module_name,
                                              const char *function_name,
                                              const ray_bytes_t *args,
                                              size_t arg_count,
                                              const bool *is_ref,
                                              size_t is_ref_count,
                                              const char *options_json) {
    return submit_python_task(module_name, function_name, args, arg_count, is_ref,
                              is_ref_count, options_json);
}

// ─── Actor ────────────────────────────────────────────────────

/// Create an actor with full ActorCreationOptions via options JSON.
///
/// 函数名的前置检查放在取运行时之前：参数错误先于状态错误，与同文件 `ray_get_actor`、
/// `wait` 的参数检查一致，被拒的调用不建运行时、不碰 SDK，而且不需要运行时就能测。
/// 空函数名必须在这里拒掉，它在两种模式下都交出一个跑不起来的 id。本地模式只构造驱动
/// （`cpp/src/ray/runtime/local_mode_ray_runtime.cc:30-34`），创建任务在调用线程里跑完了
/// `CreateActor` 才返回（`cpp/src/ray/runtime/task/local_mode_task_submitter.cc:115-121`、
/// `:143-151`），`TaskExecutionHandler` 在任何查找之前抛 `Task function name is empty`
/// （`cpp/src/ray/runtime/task/task_executor.cc:32-34`），`Invoke` 的 catch 把这段文本
/// 放进创建任务的返回值、跳过 actor context 登记（同文件 `:336-339`，`:327-331` 那条
/// 分支没有走到），第一次调用在 `actor_contexts_.at` 上抛裸的 `_Map_base::at`
/// （`local_mode_task_submitter.cc:110-112`）。集群模式在创建任务提交之后就返回，actor
/// worker 在自己的进程里解析这个名字：空名字在
/// `cpp/src/ray/util/function_helper.cc:163-168` 抛 `RayFunctionNotFound`，
/// `task_executor.cc:101-111` 把它转成 `Status::Invalid`，actor worker 停在
/// `src/ray/core_worker/core_worker_shutdown_executor.cc:40`，驱动第一次读值得到
/// `RAY_ERROR_KIND_ACTOR` 错误。
ray_bytes_t ray_actor_create_with_options(const char *func_name,
                                            const ray_bytes_t *args,
                                            size_t arg_count,
                                            const char *options_json) {
    ray_clear_error();
    if (!func_name) {
        set_last_error("func_name is null");
        return ray_bytes_t{nullptr, 0};
    }
    if (is_reserved_internal_function_name(func_name)) {
        set_last_error("func_name is reserved for rayrust internal use");
        return ray_bytes_t{nullptr, 0};
    }
    if (func_name[0] == '\0') {
        set_last_error(
            "the function name is empty: every name a #[rayrust::actor] type registers is "
            "non-empty (the constructor is __rayrust_actor_factory_<type>, a method is "
            "__rayrust_actor_factory_<type>::<method>), and an empty one can never run. "
            "Local mode runs the creation task in the calling thread before CreateActor "
            "returns (cpp/src/ray/runtime/task/local_mode_task_submitter.cc:115-121) and "
            "throws \"Task function name is empty\" before any lookup "
            "(cpp/src/ray/runtime/task/task_executor.cc:32-34); the error text goes into "
            "the creation task's return value and no actor context is registered (same "
            "file, :336-339, so the branch at :327-331 is skipped), and the first call "
            "throws a bare _Map_base::at from actor_contexts_.at "
            "(local_mode_task_submitter.cc:110-112). Cluster mode returns as soon as the "
            "creation task is submitted, and the worker fails it with RayFunctionNotFound "
            "(cpp/src/ray/util/function_helper.cc:163-168, caught at "
            "task_executor.cc:101-111): the actor worker stops at "
            "src/ray/core_worker/core_worker_shutdown_executor.cc:40 and the driver's "
            "first read fails with an actor error whose message Rust extracts from the "
            "recorded error payload (or renders lossily as UTF-8). A whitespace-only name is "
            "not trimmed and is submitted as it is, as ray_get_actor does; a "
            "non-empty name nobody registered keeps Ray's asynchronous semantics, "
            "because the driver has no way to learn which names are registered.");
        return ray_bytes_t{nullptr, 0};
    }
    try {
        auto runtime = runtime_for_call();
        if (!runtime) return ray_bytes_t{nullptr, 0};

        ray::internal::RemoteFunctionHolder holder("", std::string(func_name),
                                                   std::string(func_name),
                                                   ray::internal::LangType::CPP);

        auto task_args = build_task_args_cpp(runtime.get(), args, arg_count);

        // 集群模式的提交是短时操作，计入在途（与 `submit_task_and_record` 同一理由）；
        // 本地模式不碰凭证：本地的 actor 构造在调用线程里同步执行，可能长时间不返回，
        // 计入在途会让 `close_runtime_gate()` 无限等待。
        std::optional<RefCountTicket> ticket;
        if (!runtime->IsLocalMode()) {
            ticket.emplace();
            if (!ticket->entered) {
                set_last_error_kind(kRuntimeClosingMessage, RAY_ERROR_KIND_RUNTIME);
                return ray_bytes_t{nullptr, 0};
            }
        }

        // ActorCreationOptions::bundle_index 没有默认成员初始化器
        // （cpp/include/ray/api/task_options.h:111），GetBundleID
        // （cpp/src/ray/runtime/task/native_task_submitter.cc:57-65）在组非空时会读
        // 它。没有 options JSON 的路径也走这里，先置 -1（组内任意 bundle），
        // 不留未初始化的值。
        ray::internal::ActorCreationOptions options;
        options.bundle_index = -1;
        parse_actor_options(runtime.get(), options_json, options);
        apply_default_actor_cpu(options);
        std::string id;
        if (!runtime->IsLocalMode()) {
            id = runtime->CreateActor(holder, task_args, options);
        } else {
            // 本地模式构造在调用线程同步执行：登记在途凭证后在锁外运行，
            // 避免持有 `local_tasks().mutex` 时与构造体或池线程的任务提交互等。
            LocalActorTicket local_ticket(runtime.get());
            if (!local_ticket.entered) {
                set_last_error_kind(kRuntimeClosingMessage, RAY_ERROR_KIND_RUNTIME);
                return ray_bytes_t{nullptr, 0};
            }
            id = runtime->CreateActor(holder, task_args, options);
        }
        return dup_bytes(id);
    } RAY_CATCH
    return ray_bytes_t{nullptr, 0};
}

/// Create a Python actor with full ActorCreationOptions via options JSON.
///
/// 两个名字的前置检查放在取运行时之前：参数错误先于状态错误，与同文件的
/// `ray_actor_create_with_options`、`ray_get_actor`、`wait` 一致，被拒的调用不建运行时、
/// 不碰 SDK，而且不需要运行时就能测。集群模式下空 module 名与空 class 名都交出一个跑不
/// 起来的 actor（名字由 worker 的 Python 侧解析，见两条错误文本里的行号）；本地模式根本
/// 建不出 Python actor，这个入口在那里直接返回错误，所以那两条检查在本地模式只决定报哪
/// 一条错误。检查排在下面的本地模式拒绝之前，因此空名字在两种模式下报的都是名字错误。
ray_bytes_t ray_actor_create_python_with_options(const char *module_name,
                                                   const char *class_name,
                                                   const ray_bytes_t *args,
                                                   size_t arg_count,
                                                   const char *options_json) {
    ray_clear_error();
    if (!module_name) {
        set_last_error("module_name is null");
        return ray_bytes_t{nullptr, 0};
    }
    if (module_name[0] == '\0') {
        set_last_error(
            "the module name is empty: a Python actor is named by its module and its "
            "class, neither of which may be empty. The driver only submits the "
            "creation task, and the worker resolves the name in Python: "
            "python/ray/_private/function_manager.py:531 (load_actor_class) calls "
            ":589 (_load_actor_class_from_local), which calls :138 "
            "(load_function_or_class_from_local), where "
            "importlib.import_module(module_name) raises \"ValueError: Empty module "
            "name\"; the worker exits with SYSTEM_ERROR and the 16-byte id the caller "
            "already got fails on its first read with an actor error whose message "
            "Rust extracts from the recorded error payload (or renders lossily as "
            "UTF-8). Either empty name is refused here. Local mode refuses "
            "every Python actor creation, and these checks run before that refusal, "
            "so an empty name reports this error in both modes.");
        return ray_bytes_t{nullptr, 0};
    }
    if (!class_name) {
        set_last_error("class_name is null");
        return ray_bytes_t{nullptr, 0};
    }
    if (class_name[0] == '\0') {
        set_last_error(
            "the class name is empty: a Python actor is named by its module and its "
            "class, neither of which may be empty. With a module that imports, the "
            "empty class name reaches python/ray/_raylet.pyx:2253, which raises "
            "\"TypeError: module.__new__(X): X is not a type object (module)\" before "
            "load_actor_class is reached (the measured traceback holds only "
            "_raylet.pyx:2432 and :2253); the worker exits with SYSTEM_ERROR and the "
            "16-byte id the caller already got fails on its first read with an actor "
            "error whose message Rust extracts from the recorded error payload (or "
            "renders lossily as UTF-8). Either empty name is refused "
            "here. Local mode refuses every Python actor creation, and these checks "
            "run before that refusal, so an empty name reports this error in both "
            "modes.");
        return ray_bytes_t{nullptr, 0};
    }
    try {
        auto runtime = runtime_for_call();
        if (!runtime) return ray_bytes_t{nullptr, 0};
        if (runtime->IsLocalMode()) {
            // LocalModeTaskSubmitter::Submit 忽略语言与 module，只用函数名建 C++
            // descriptor（cpp/src/ray/runtime/task/local_mode_task_submitter.cc:39-40），
            // 任务规格的语言也写成 CPP（同文件 :52-56）。这个入口放进 holder 的函数名是
            // "__init__"，TaskExecutor 拿它在 C++ FunctionManager 里查，查不到就把
            // PackError("unknown function: __init__") 的结果当成 actor 状态存起来
            // （cpp/src/ray/runtime/task/task_executor.cc:44-52、:313-331），既不抛异常也不
            // 返回错误，调用方只看到 Ok。进程里恰好注册了同名函数时被执行的是那个函数，
            // Python 类的构造函数仍然没有跑过。本地模式也没有 Python 执行器，且带名字创建
            // 会把名字写进本地名字表（local_mode_task_submitter.cc:143-152），
            // ray_get_actor 从同一张表里读回来（同文件 :159-168）交出一个谁都调不到的
            // handle。因此这个入口在本地模式直接返回错误，不进入 CreateActor。
            set_last_error(
                "Python actors cannot be created in local mode: local mode never starts "
                "a core worker process and has no Python executor, and its task "
                "submitter builds every task as a C++ descriptor from the function "
                "name, so the constructor never runs");
            return ray_bytes_t{nullptr, 0};
        }

        ray::internal::RemoteFunctionHolder holder(
            std::string(module_name), "__init__",
            std::string(class_name), ray::internal::LangType::PYTHON);

        // 与 `ray_actor_create_with_options` 同一理由：本地模式已在上面拒掉，这里
        // 只剩集群模式的提交；计入在途，避免与 `ray::Shutdown()` 赛进
        // `QuickExit()/_Exit(1)`。
        RefCountTicket ticket;
        if (!ticket.entered) {
            set_last_error_kind(kRuntimeClosingMessage, RAY_ERROR_KIND_RUNTIME);
            return ray_bytes_t{nullptr, 0};
        }

        auto task_args = build_task_args_python(args, arg_count);

        // 与 ray_actor_create_with_options 同一理由：先给 bundle_index 一个确定值。
        ray::internal::ActorCreationOptions options;
        options.bundle_index = -1;
        parse_actor_options(runtime.get(), options_json, options);
        apply_default_actor_cpu(options);
        std::string id = runtime->CreateActor(holder, task_args, options);
        return dup_bytes(id);
    } RAY_CATCH
    return ray_bytes_t{nullptr, 0};
}

ray_bytes_t ray_actor_call(const char *actor_id_data, size_t actor_id_len,
                            const char *func_name,
                            const ray_bytes_t *args,
                            size_t arg_count,
                            const bool *is_ref,
                            size_t is_ref_count) {
    ray_clear_error();
    try {
        if (check_actor_id(actor_id_data, actor_id_len) != 0)
            return ray_bytes_t{nullptr, 0};
        if (!func_name) {
            set_last_error("func_name is null");
            return ray_bytes_t{nullptr, 0};
        }
        if (is_reserved_internal_function_name(func_name)) {
            set_last_error("func_name is reserved for rayrust internal use");
            return ray_bytes_t{nullptr, 0};
        }

        // For CPP actor calls, RemoteFunctionHolder should use single-argument
        // constructor (only function_name_, class_name_ stays empty).
        // This matches ActorHandle::Task() behavior in the SDK.
        // The function_name_ must match the registered member function name
        // (e.g. "__rayrust_actor_factory_counter::increment").
        std::string fn(func_name);
        ray::internal::RemoteFunctionHolder holder(fn);
        // 引用参数先在这里查一次（`build_task_args_cpp` 内部还会再查，幂等），让引用参数
        // 错误优先于关闭错误，与 `ray_c.h` 的判定次序一致。
        check_reference_arg_ids(args, arg_count, is_ref, is_ref_count);

        auto runtime = runtime_for_call();
        if (!runtime) return ray_bytes_t{nullptr, 0};

        // 集群模式的提交是短时操作，计入在途（与 `submit_task_and_record` 同一理由）；
        // 本地模式不碰这个凭证：本地的 actor 方法在调用线程里同步执行，可能长时间
        // 不返回（甚至不返回），计入在途会让 `close_runtime_gate()` 无限等待。
        // 本地模式改用 `local_tasks().mutex` 互斥（与 `submit_task_and_record` 的本地
        // 分支一致）：提交与 `ray_shutdown` 的快照/拆卸在同一把锁上串行，关闭开始
        // 之后提交的调用被拒，之前进入的提交由关闭的排空等待。
        std::optional<RefCountTicket> ticket;
        if (!runtime->IsLocalMode()) {
            ticket.emplace();
            if (!ticket->entered) {
                set_last_error_kind(kRuntimeClosingMessage, RAY_ERROR_KIND_RUNTIME);
                return ray_bytes_t{nullptr, 0};
            }
        }

        auto task_args =
            build_task_args_cpp(runtime.get(), args, arg_count, is_ref, is_ref_count);

        std::string actor_id(actor_id_data, actor_id_len);
        ray::internal::CallOptions options;
        // `CallOptions::bundle_index` 没有默认成员初始化器，而 `GetBundleID` 在组非空时
        // 会读它。其他四个提交入口都显式置 -1，这里保持一致。
        options.bundle_index = -1;
        std::string id;
        if (!runtime->IsLocalMode()) {
            id = runtime->CallActor(holder, actor_id, task_args, options);
        } else {
            // 本地模式 actor 方法在调用线程同步执行：登记在途凭证后在锁外运行，
            // 防止方法体内或线程池提交任务竞争 `local_tasks().mutex` 导致永久互等，
            // 同时保证 `ray_shutdown` 等待本次调用退出后再拆卸运行时。
            LocalActorTicket local_ticket(runtime.get());
            if (!local_ticket.entered) {
                set_last_error_kind(kRuntimeClosingMessage, RAY_ERROR_KIND_RUNTIME);
                return ray_bytes_t{nullptr, 0};
            }
            id = runtime->CallActor(holder, actor_id, task_args, options);
        }
        return dup_bytes(id);
    } RAY_CATCH
    return ray_bytes_t{nullptr, 0};
}

/// Call a method on a Python actor.
/// `method_name` is the Python method name (without `self`).
ray_bytes_t ray_actor_call_python(const char *actor_id_data, size_t actor_id_len,
                                    const char *method_name,
                                    const ray_bytes_t *args,
                                    size_t arg_count,
                                    const bool *is_ref,
                                    size_t is_ref_count) {
    ray_clear_error();
    try {
        // 次序按参数次序：actor id 是第一个参数，宽度检查先报；id 合法之后才轮到方法
        // 名。两条方法名检查都排在取运行时之前，被拒的调用不建运行时、不碰 SDK，也能
        // 在没有运行时的进程里测；它们还排在下面的本地模式拒绝之前，所以本地模式 +
        // 空方法名报名字错误，本地模式 + 合法方法名报的还是那条本地模式错误。
        if (check_actor_id(actor_id_data, actor_id_len) != 0)
            return ray_bytes_t{nullptr, 0};
        if (!method_name) {
            set_last_error("method_name is null");
            return ray_bytes_t{nullptr, 0};
        }
        if (method_name[0] == '\0') {
            set_last_error(
                "the method name is empty: this entry refuses it, although an empty "
                "name is not always fatal. A Python instance can carry an attribute "
                "named with the empty string (setattr(Class, \"\", method) puts one "
                "into the class namespace), and a cross-language call with that name "
                "reaches it: measured on Ray 2.51.1, that call read 42 and the actor "
                "kept answering. The driver cannot tell such an actor apart from one "
                "without that attribute, and there the call ends the actor's worker: "
                "it exits with SYSTEM_ERROR (\"Worker exits unexpectedly\"), the "
                "traceback holds python/ray/_raylet.pyx:2432 (task_execution_handler "
                "calls execute_task_with_cancellation_handler), :2291 (which calls "
                "execute_task) and :1873, where execute_task runs "
                "function_name = execution_info.function_name and raises "
                "\"AttributeError: 'dict' object has no attribute "
                "'function_name'\"; the caller's first read then fails with an actor "
                "error whose message Rust extracts from the recorded error payload (or "
                "renders lossily as UTF-8) and that actor cannot be "
                "called again. The C++ entry ray_actor_call refuses an empty name in "
                "the driver as well: its single-argument RemoteFunctionHolder "
                "constructor throws \"Function not found. Please use RAY_REMOTE to "
                "register this function.\" "
                "(cpp/include/ray/api/ray_runtime.h:41-45) before any task is "
                "submitted, so its actor keeps running. A non-empty method "
                "name the actor does not have is not refused here: the driver holds "
                "no method table and cannot tell a valid name from an invalid one, "
                "and measured on 2.51.1 such a name also ends the actor's worker with "
                "the same traceback, so callers must pass a method name that exists.");
            return ray_bytes_t{nullptr, 0};
        }
        // 引用参数先在这里查一次（`build_task_args_python` 内部还会再查，幂等），让引用
        // 参数错误优先于关闭错误，与 `ray_c.h` 的判定次序一致。
        check_reference_arg_ids(args, arg_count, is_ref, is_ref_count);
        auto runtime = runtime_for_call();
        if (!runtime) return ray_bytes_t{nullptr, 0};
        if (runtime->IsLocalMode()) {
            // AbstractRayRuntime::CallActor 的 PYTHON 分支在构造调用之前读取 actor handle
            // 上的 PythonFunctionDescriptor，把其中记录的 module 与 class 写入
            // ACTOR_TASK 的 RemoteFunctionHolder
            // （cpp/src/ray/runtime/abstract_ray_runtime.cc:202-211）。这份登记表只存在
            // 于 core worker 内，而读取它会调用 CoreWorkerProcess::GetCoreWorker()；本地模式
            // 从不启动 core worker 进程，那里的 EnsureInitialized 会执行 QuickExit()，最终
            // 调用 _Exit(1)（src/ray/core_worker/core_worker_process.cc:842-850、
            // src/ray/util/process.cc:845-848），RAY_CATCH 无法捕获 _Exit。即便外部传入
            // module 与 class 也走不通：LocalModeTaskSubmitter::Submit 固定用
            // CppFunctionDescriptor 构造每个任务（local_mode_task_submitter.cc:39-55），
            // 本地模式没有任何能执行 Python actor 方法的执行器，因此这个入口在本地模式
            // 直接返回错误，不进入 CallActor。
            set_last_error(
                "Python actors cannot be called in local mode: the SDK reads the actor's "
                "module and class from the core worker's actor handle, and local mode "
                "never starts a core worker process");
            return ray_bytes_t{nullptr, 0};
        }

        ray::internal::RemoteFunctionHolder holder(
            "", std::string(method_name), "",
            ray::internal::LangType::PYTHON);

        // 与 `submit_task_and_record` 同一理由：集群模式的提交是短时操作，计入在途。
        RefCountTicket ticket;
        if (!ticket.entered) {
            set_last_error_kind(kRuntimeClosingMessage, RAY_ERROR_KIND_RUNTIME);
            return ray_bytes_t{nullptr, 0};
        }

        auto task_args = build_task_args_python(args, arg_count, is_ref, is_ref_count);

        std::string actor_id(actor_id_data, actor_id_len);
        ray::internal::CallOptions options;
        options.bundle_index = -1;
        std::string id = runtime->CallActor(holder, actor_id, task_args, options);
        return dup_bytes(id);
    } RAY_CATCH
    return ray_bytes_t{nullptr, 0};
}

void ray_actor_kill(const char *actor_id_data, size_t actor_id_len, bool no_restart) {
    ray_clear_error();
    try {
        // 宽度检查排在本地模式分支之前，与 ray_cancel 的次序一致：本地模式 + 3 字节
        // actor id 报的是宽度错误。
        if (check_actor_id(actor_id_data, actor_id_len) != 0) return;
        RefCountTicket ticket;
        if (!ticket.entered) {
            ticket.set_refusal_error();
            return;
        }
        auto runtime = runtime_for_call();
        if (!runtime) return;
        if (runtime->IsLocalMode()) {
            // AbstractRayRuntime::KillActor 的第一句是
            // CoreWorkerProcess::GetCoreWorker()
            // （cpp/src/ray/runtime/abstract_ray_runtime.cc:265-266），本地模式从不
            // 启动 core worker 进程，那里的 EnsureInitialized 走 QuickExit()，最终
            // _Exit(1)（src/ray/core_worker/core_worker_process.cc:842-856、
            // src/ray/util/process.cc:845-848），RAY_CATCH 抓不到 _Exit。
            // LocalModeRayRuntime 没有覆盖 KillActor
            // （cpp/src/ray/runtime/local_mode_ray_runtime.h:24-36），本地 actor 活在
            // 本进程的 LocalModeTaskSubmitter::actor_contexts_ 里
            // （cpp/src/ray/runtime/task/local_mode_task_submitter.h:53），随进程结束。
            set_last_error(
                "actors cannot be killed in local mode: local mode never starts a "
                "core worker process, and a local actor lives in the calling process "
                "and ends with it");
            return;
        }
        std::string actor_id(actor_id_data, actor_id_len);
        runtime->KillActor(actor_id, no_restart);
    } RAY_CATCH
}

ray_bytes_t ray_actor_handle_serialize(const char *actor_id_data, size_t actor_id_len) {
    ray_clear_error();
    if (check_actor_id(actor_id_data, actor_id_len) != 0) return ray_bytes_t{nullptr, 0};
    try {
        RefCountTicket ticket;
        if (!ticket.entered) {
            ticket.set_refusal_error();
            return ray_bytes_t{nullptr, 0};
        }
        auto runtime = runtime_for_call();
        if (!runtime) return ray_bytes_t{nullptr, 0};
        if (runtime->IsLocalMode()) {
            // AbstractRayRuntime::SerializeActorHandle 的第一句就是
            // CoreWorkerProcess::GetCoreWorker()，本地模式从不启动 core worker 进程，
            // 那里直接 QuickExit()（_Exit(1)，src/ray/util/process.cc）。
            set_last_error(
                "actor handles cannot be serialized in local mode: local mode never "
                "starts a core worker process");
            return ray_bytes_t{nullptr, 0};
        }
        std::string serialized =
            runtime->SerializeActorHandle(std::string(actor_id_data, actor_id_len));
        if (serialized.empty()) {
            set_last_error("the core worker returned no serialized actor handle");
            return ray_bytes_t{nullptr, 0};
        }
        return dup_bytes(serialized);
    } RAY_CATCH
    return ray_bytes_t{nullptr, 0};
}

// ─── rpc::ActorHandle 载荷校验 ──────────────────────────────────
//
// `ray_actor_handle_deserialize` 收下的字节是一段 `rpc::ActorHandle` protobuf
// （src/ray/protobuf/core_worker.proto:27-79）。wheel 只带 `ray/api/*` 头文件，没有
// `core_worker.pb.h`（#19），所以这里按 protobuf 的 wire format 自己走一遍：已知字段
// 按 schema 校验内容（嵌套消息递归进去，proto3 的 `string` 校验 UTF-8），未知字段与
// wire type 与 schema 不符的字段按 wire type 跳过。
//
// 两个字段在上游都按固定尺寸读成 id，长度不对就 RAY_CHECK 终止进程：
// - 字段 1 `actor_id`：登记阶段 `ActorManager::RegisterActorHandle`
//   （src/ray/core_worker/actor_manager.cc:33）调 `ActorHandle::GetActorID`
//   （src/ray/core_worker/actor_handle.h:64）→ `ActorID::FromBinary`，要求 16 字节
//   （src/ray/common/id.h:124-142、:430-441）。
// - 字段 4 `creation_job_id`：第一次 `actor_call` 走 `CoreWorker::SubmitActorTask`
//   （src/ray/core_worker/core_worker.cc:2374）→ `ActorHandle::CreationJobID`
//   （actor_handle.h:72）→ `JobID::FromBinary`，要求 4 字节（src/ray/common/id.h:105）。
//   字段缺省时 `FromBinary("")` 给出 nil job id：任务带着 nil job id 发到 actor，
//   `WorkerContext::SetCurrentTask` 的 `RAY_CHECK(current_job_id_ == task_spec.JobId())`
//   （src/ray/core_worker/context.cc:295）终止 actor 的 worker 进程，调用方收到
//   `ActorError`（实测：一个进程建 detached actor 并写出载荷，另一个进程删掉字段 4 后
//   登记并调用，actor worker 在 `:295` 终止，调用立即失败）。actor id 不属于任何
//   actor 时则是另一种后果：订阅永远收不到 ALIVE，调用留在队列里到超时。
//
// 上游把 `ParseFromString` 的返回值丢弃了（src/ray/core_worker/actor_handle.cc:66），
// 被中止的解析还把已经写入的字段留在 `inner` 里，长度问题只能在进 SDK 之前发现。
// 所以只量顶层的长度不够：先放一个短的 `actor_id`，再用一段损坏的嵌套消息或非法
// UTF-8 的 `string` 让上游的解析在那里中止，登记的 `actor_id` 仍然是那个短值，登记
// 阶段照样在 `id.h:435` 终止进程；排在损坏字段之后的 `creation_job_id` 同样读不到，
// 登记出 nil job id 的 handle。这两类载荷由下面的递归校验拒掉。

/// `rpc::ActorHandle` 的字段号：`actor_id = 1`、`creation_job_id = 4`、
/// `actor_language = 5`、`actor_creation_task_function_descriptor = 6`
/// （src/ray/protobuf/core_worker.proto:29、:39、:42、:45）。
static constexpr uint64_t kActorHandleActorIdField = 1;
static constexpr uint64_t kActorHandleCreationJobIdField = 4;
static constexpr uint64_t kActorHandleActorLanguageField = 5;
static constexpr uint64_t kActorHandleCreationDescriptorField = 6;

/// `actor_language` 的取值来自 `ray::Language`（src/ray/protobuf/common.proto:26-30）。
/// proto3 省略等于默认值 0 的字段，所以载荷里没有字段 5 时读出来的也是 Python。
static constexpr int kLanguagePython = 0;
static constexpr int kLanguageCpp = 2;

/// 创建描述符的类型就是 `rpc.FunctionDescriptor` 那个 oneof 成员的字段号：java 1、
/// python 2、cpp 3，0 表示字段 6 缺席（`src/ray/protobuf/common.proto:158-164`）。
/// 本地模式建出来的就是 Cpp 描述符
/// （`cpp/src/ray/runtime/task/local_mode_task_submitter.cc:39-40`）。
static constexpr int kCreationDescriptorCpp = 3;

/// protobuf 的长度前缀是 int32（上游 `ReadVarintSizeAsInt` 的界限）。
static constexpr uint64_t kPayloadMaxLengthVarint = 0x7fffffff;

/// 允许的最深嵌套层数。真实载荷最多三层（`rpc.ActorHandle` →
/// `actor_creation_task_function_descriptor` → `python_function_descriptor`），更深
/// 的消息都是构造出来的。每层至少占两个字节，总长度因此仍受输入长度约束。
static constexpr size_t kPayloadMaxNestingDepth = 8;

/// varint 的读取结果。
enum class VarintResult { kOk, kTruncated, kTooLong, kNotMinimal, kAboveLimit };

/// 字段内容的校验方式。
enum class PayloadFieldKind {
    /// 定长 id 或任意字节：只看长度，内容交给上游。
    kBytes,
    /// proto3 的 `string`：内容必须是合法 UTF-8，上游的解析器同样校验。
    kString,
    /// 嵌套消息：内容按子 schema 递归校验。
    kMessage,
    /// varint 编码的标量：只看 varint 是否完整，取值不校验（proto3 不校验枚举值）。
    kVarint,
};

struct PayloadSchema;

/// schema 的一个字段：`number` 是 protobuf 字段号，`kind` 决定内容怎么校验，
/// `message` 指向嵌套消息的 schema（只有 `kMessage` 用它）。
struct PayloadField {
    uint64_t number;
    const char *name;
    PayloadFieldKind kind;
    const PayloadSchema *message;
};

/// 一条消息的字段表。wire type 由 `kind` 决定：`kVarint` 是 0，其余三种是 2。
struct PayloadSchema {
    const PayloadField *fields;
    size_t field_count;
};

/// 从字段数组造 schema，字段数由数组长度推出。
template <size_t N>
static constexpr PayloadSchema payload_schema(const PayloadField (&fields)[N]) {
    return PayloadSchema{fields, N};
}

// 字段表逐条抄自 Ray 2.51.1 的 proto：`rpc.ActorHandle` 在
// src/ray/protobuf/core_worker.proto:27-79，`rpc.Address` 与三个函数描述符在
// src/ray/protobuf/common.proto:126-164。

static const PayloadField kJavaFunctionDescriptorFields[] = {
    {1, "class_name", PayloadFieldKind::kString, nullptr},
    {2, "function_name", PayloadFieldKind::kString, nullptr},
    {3, "signature", PayloadFieldKind::kString, nullptr},
};
static const PayloadSchema kJavaFunctionDescriptorSchema =
    payload_schema(kJavaFunctionDescriptorFields);

static const PayloadField kPythonFunctionDescriptorFields[] = {
    {1, "module_name", PayloadFieldKind::kString, nullptr},
    {2, "class_name", PayloadFieldKind::kString, nullptr},
    {3, "function_name", PayloadFieldKind::kString, nullptr},
    {4, "function_hash", PayloadFieldKind::kString, nullptr},
};
static const PayloadSchema kPythonFunctionDescriptorSchema =
    payload_schema(kPythonFunctionDescriptorFields);

static const PayloadField kCppFunctionDescriptorFields[] = {
    {1, "function_name", PayloadFieldKind::kString, nullptr},
    {2, "caller", PayloadFieldKind::kString, nullptr},
    {3, "class_name", PayloadFieldKind::kString, nullptr},
};
static const PayloadSchema kCppFunctionDescriptorSchema =
    payload_schema(kCppFunctionDescriptorFields);

static const PayloadField kFunctionDescriptorFields[] = {
    {1, "java_function_descriptor", PayloadFieldKind::kMessage,
     &kJavaFunctionDescriptorSchema},
    {2, "python_function_descriptor", PayloadFieldKind::kMessage,
     &kPythonFunctionDescriptorSchema},
    {3, "cpp_function_descriptor", PayloadFieldKind::kMessage,
     &kCppFunctionDescriptorSchema},
};
static const PayloadSchema kFunctionDescriptorSchema =
    payload_schema(kFunctionDescriptorFields);

static const PayloadField kAddressFields[] = {
    {1, "node_id", PayloadFieldKind::kBytes, nullptr},
    {2, "ip_address", PayloadFieldKind::kString, nullptr},
    {3, "port", PayloadFieldKind::kVarint, nullptr},
    {4, "worker_id", PayloadFieldKind::kBytes, nullptr},
};
static const PayloadSchema kAddressSchema = payload_schema(kAddressFields);

/// `map<string, string> labels`（core_worker.proto:73-75）的每个 entry 都是一条
/// 这样的子消息。
static const PayloadField kActorHandleLabelsEntryFields[] = {
    {1, "key", PayloadFieldKind::kString, nullptr},
    {2, "value", PayloadFieldKind::kString, nullptr},
};
static const PayloadSchema kActorHandleLabelsEntrySchema =
    payload_schema(kActorHandleLabelsEntryFields);

static const PayloadField kActorHandleFields[] = {
    {1, "actor_id", PayloadFieldKind::kBytes, nullptr},
    {2, "owner_id", PayloadFieldKind::kBytes, nullptr},
    {3, "owner_address", PayloadFieldKind::kMessage, &kAddressSchema},
    {4, "creation_job_id", PayloadFieldKind::kBytes, nullptr},
    {5, "actor_language", PayloadFieldKind::kVarint, nullptr},
    {6, "actor_creation_task_function_descriptor", PayloadFieldKind::kMessage,
     &kFunctionDescriptorSchema},
    {7, "actor_cursor", PayloadFieldKind::kBytes, nullptr},
    {8, "extension_data", PayloadFieldKind::kBytes, nullptr},
    {9, "max_task_retries", PayloadFieldKind::kVarint, nullptr},
    {10, "name", PayloadFieldKind::kString, nullptr},
    {11, "ray_namespace", PayloadFieldKind::kString, nullptr},
    {12, "allow_out_of_order_execution", PayloadFieldKind::kVarint, nullptr},
    {13, "max_pending_calls", PayloadFieldKind::kVarint, nullptr},
    {14, "enable_task_events", PayloadFieldKind::kVarint, nullptr},
    {15, "labels", PayloadFieldKind::kMessage, &kActorHandleLabelsEntrySchema},
    {16, "enable_tensor_transport", PayloadFieldKind::kVarint, nullptr},
    {17, "is_detached", PayloadFieldKind::kVarint, nullptr},
};
static const PayloadSchema kActorHandlePayloadSchema = payload_schema(kActorHandleFields);

/// 顶层定长 id 字段、语言字段与创建描述符类型的最后一次出现（protobuf 合并同一
/// 字段时取最后一次；字段 6 里的 oneof 同理）。
struct ActorHandlePayloadFields {
    bool has_actor_id = false;
    size_t actor_id_len = 0;
    /// actor_id 字段的实际字节（`actor_id_len` 字节）。
    std::string actor_id_bytes;
    bool has_creation_job_id = false;
    size_t creation_job_id_len = 0;
    /// 字段 5 缺席时是 proto3 的默认值 `PYTHON = 0`，与上游解析出来的语言一致。
    int actor_language = kLanguagePython;
    /// 字段 6 里那个 oneof 成员的字段号，0 表示字段 6 缺席。
    int creation_descriptor = 0;
};

/// 从 `payload[pos]` 起读一个 protobuf varint，`end` 是本条消息的末尾。`limit` 是
/// 允许的最大值，`require_minimal` 要求最短编码。失败时 `pos` 已经前移，调用方
/// 只用来报错。
static VarintResult read_varint(const std::string &payload, size_t end, size_t &pos,
                               uint64_t limit, bool require_minimal, uint64_t &value) {
    size_t start = pos;
    uint64_t result = 0;
    size_t bytes = 0;
    bool complete = false;
    for (int shift = 0; shift <= 63; shift += 7) {
        if (pos >= end) return VarintResult::kTruncated;
        unsigned char byte = static_cast<unsigned char>(payload[pos]);
        ++pos;
        ++bytes;
        result |= static_cast<uint64_t>(byte & 0x7f) << shift;
        if ((byte & 0x80) == 0) {
            complete = true;
            break;
        }
    }
    if (!complete) return VarintResult::kTooLong;
    if (require_minimal) {
        size_t minimal = 1;
        for (uint64_t rest = result >> 7; rest != 0; rest >>= 7) ++minimal;
        if (bytes != minimal) {
            pos = start;
            return VarintResult::kNotMinimal;
        }
    }
    if (result > limit) {
        pos = start;
        return VarintResult::kAboveLimit;
    }
    value = result;
    return VarintResult::kOk;
}

/// `read_varint` 失败的共同说法。
static std::string varint_failure(VarintResult result, const std::string &subject,
                                  size_t offset) {
    const std::string at = subject + " at offset " + std::to_string(offset);
    switch (result) {
        case VarintResult::kTruncated:
            return at + " is truncated";
        case VarintResult::kTooLong:
            return at + " is longer than 10 bytes";
        case VarintResult::kNotMinimal:
            return at + " is not minimally encoded";
        case VarintResult::kAboveLimit:
            return at + " does not fit in 32 bits";
        case VarintResult::kOk:
            break;
    }
    return at + " is malformed";
}

/// proto3 的 `string` 内容校验：拒绝过长编码、代理区间（U+D800-U+DFFF）与超过
/// U+10FFFF 的码位，与上游 `ParseFromString` 的校验一致。
static bool is_valid_utf8(const char *data, size_t len) {
    size_t i = 0;
    while (i < len) {
        unsigned char lead = static_cast<unsigned char>(data[i]);
        if (lead < 0x80) {
            ++i;
            continue;
        }
        size_t extra = 0;
        uint32_t code_point = 0;
        if ((lead & 0xe0) == 0xc0) {
            extra = 1;
            code_point = lead & 0x1f;
        } else if ((lead & 0xf0) == 0xe0) {
            extra = 2;
            code_point = lead & 0x0f;
        } else if ((lead & 0xf8) == 0xf0) {
            extra = 3;
            code_point = lead & 0x07;
        } else {
            return false;
        }
        if (len - i - 1 < extra) return false;
        for (size_t k = 1; k <= extra; ++k) {
            unsigned char next = static_cast<unsigned char>(data[i + k]);
            if ((next & 0xc0) != 0x80) return false;
            code_point = (code_point << 6) | (next & 0x3f);
        }
        if (extra == 1 && code_point < 0x80) return false;
        if (extra == 2 && code_point < 0x800) return false;
        if (extra == 3 && code_point < 0x10000) return false;
        if (code_point > 0x10ffff) return false;
        if (code_point >= 0xd800 && code_point <= 0xdfff) return false;
        i += extra + 1;
    }
    return true;
}

/// 载荷校验的错误说法：统一的前缀，`where` 指出嵌套在哪条子消息里（顶层为空串）。
static void set_payload_error(const std::string &where, const std::string &detail) {
    set_last_error(("the serialized actor handle is not a well-formed rpc.ActorHandle "
                    "protobuf: " +
                    where + detail)
                       .c_str());
}

/// 按 `schema` 校验 `payload[pos, end)` 里的一条消息，嵌套消息递归进来。
/// `path` 是出错时指路的字段路径，顶层为空串；`fields` 只在顶层非空，用来记两个 id
/// 字段、语言字段与创建描述符类型的最后一次出现。`oneof_member` 只在顶层字段 6 的
/// 递归里非空：那条消息的 oneof 成员字段号就是创建描述符的类型。
static int check_payload_message(const std::string &payload, size_t &pos, size_t end,
                                 const PayloadSchema &schema, const std::string &path,
                                 size_t depth, ActorHandlePayloadFields *fields,
                                 int *oneof_member) {
    if (depth > kPayloadMaxNestingDepth) {
        set_payload_error(std::string(), path + " nests deeper than " +
                                              std::to_string(kPayloadMaxNestingDepth) +
                                              " levels");
        return -1;
    }
    const std::string where = path.empty() ? std::string() : path + ": ";
    while (pos < end) {
        size_t key_offset = pos;
        uint64_t key = 0;
        VarintResult key_result = read_varint(payload, end, pos, UINT32_MAX, true, key);
        if (key_result != VarintResult::kOk) {
            set_payload_error(where, varint_failure(key_result, "the field key", key_offset));
            return -1;
        }
        uint64_t field_number = key >> 3;
        uint64_t wire_type = key & 0x7;
        if (field_number == 0) {
            set_payload_error(where,
                              "field number 0 at offset " + std::to_string(key_offset));
            return -1;
        }
        const PayloadField *field = nullptr;
        for (size_t i = 0; i < schema.field_count; ++i) {
            if (schema.fields[i].number == field_number) {
                field = &schema.fields[i];
                break;
            }
        }
        // wire type 与 schema 不符的字段，protobuf 当作未知字段跳过，这里同样跳过。
        if (field != nullptr) {
            uint64_t schema_wire_type = field->kind == PayloadFieldKind::kVarint ? 0 : 2;
            if (wire_type != schema_wire_type) field = nullptr;
        }
        if (wire_type == 0) {
            uint64_t value = 0;
            size_t value_offset = pos;
            VarintResult value_result =
                read_varint(payload, end, pos, UINT64_MAX, false, value);
            if (value_result != VarintResult::kOk) {
                set_payload_error(where, varint_failure(value_result,
                    "the varint value of field " + std::to_string(field_number),
                    value_offset));
                return -1;
            }
            if (fields != nullptr && field_number == kActorHandleActorLanguageField) {
                // proto3 的 enum 字段是 int32：上游把取值读成 `Language` 的整数形式，
                // 未知取值照样保留。这里不拒绝未知码，由调用方按实际取值报错。
                fields->actor_language = static_cast<int>(value);
            }
            continue;
        }
        if (wire_type == 1) {
            if (end - pos < 8) {
                set_payload_error(where, "the 8-byte value of field " +
                    std::to_string(field_number) + " at offset " + std::to_string(pos) +
                    " is truncated, " + std::to_string(end - pos) + " bytes remain");
                return -1;
            }
            pos += 8;
            continue;
        }
        if (wire_type == 5) {
            if (end - pos < 4) {
                set_payload_error(where, "the 4-byte value of field " +
                    std::to_string(field_number) + " at offset " + std::to_string(pos) +
                    " is truncated, " + std::to_string(end - pos) + " bytes remain");
                return -1;
            }
            pos += 4;
            continue;
        }
        if (wire_type != 2) {
            set_payload_error(where, "wire type " + std::to_string(wire_type) +
                " of field " + std::to_string(field_number) + " at offset " +
                std::to_string(key_offset) + " is not a protobuf wire type");
            return -1;
        }
        size_t length_offset = pos;
        uint64_t length = 0;
        VarintResult length_result =
            read_varint(payload, end, pos, kPayloadMaxLengthVarint, true, length);
        if (length_result != VarintResult::kOk) {
            set_payload_error(where, varint_failure(length_result,
                "the length prefix of field " + std::to_string(field_number),
                length_offset));
            return -1;
        }
        if (length > end - pos) {
            set_payload_error(where, "the length prefix of field " +
                std::to_string(field_number) + " at offset " +
                std::to_string(length_offset) + " says " + std::to_string(length) +
                " bytes, only " + std::to_string(end - pos) + " remain");
            return -1;
        }
        size_t content_end = pos + static_cast<size_t>(length);
        if (field != nullptr) {
            const std::string label =
                path.empty() ? std::string(field->name) : path + "." + field->name;
            if (field->kind == PayloadFieldKind::kString) {
                if (!is_valid_utf8(payload.data() + pos, static_cast<size_t>(length))) {
                    set_payload_error(std::string(), label + " is not valid UTF-8");
                    return -1;
                }
            } else if (field->kind == PayloadFieldKind::kMessage) {
                int *nested_oneof = nullptr;
                if (fields != nullptr &&
                    field_number == kActorHandleCreationDescriptorField) {
                    nested_oneof = &fields->creation_descriptor;
                }
                if (oneof_member != nullptr) {
                    *oneof_member = static_cast<int>(field_number);
                }
                if (check_payload_message(payload, pos, content_end, *field->message, label,
                                          depth + 1, nullptr, nested_oneof) != 0) {
                    return -1;
                }
            } else if (fields != nullptr) {
                if (field_number == kActorHandleActorIdField) {
                    fields->has_actor_id = true;
                    // protobuf 对非 repeated 的 `bytes` 字段遇到多次出现时采用最后一次
                    // 覆盖语义（last-wins），与 `ray_c.h` 的约定及上游 `ParseFromString`
                    // 保持一致。
                    fields->actor_id_len = static_cast<size_t>(length);
                    fields->actor_id_bytes.assign(payload, pos, length);
                } else if (field_number == kActorHandleCreationJobIdField) {
                    fields->has_creation_job_id = true;
                    fields->creation_job_id_len = static_cast<size_t>(length);
                }
            }
        }
        pos = content_end;
    }
    return 0;
}

/// 校验载荷是结构良好的 `rpc::ActorHandle`，并且 `actor_id` 正好 16 字节、
/// `creation_job_id` 正好 4 字节，把顶层的 id 长度、语言字段与创建描述符类型从
/// `fields` 交出去。
/// 失败返回 -1 并设置错误：载荷畸形、缺字段、字段长度不对三种情形各有一句自己的
/// 说法，`fields` 不被写入。
///
/// 字段 key 与长度前缀要求最短编码且能放进 32 位：上游把 tag 读成 `uint32`，
/// 5 字节但超过 32 位的 key 会被截断成别的字段（实测 `0x10000000a` 被当成
/// `actor_id`，短内容直接终止进程），长度前缀超过 32 位时上游的 `ParseFromString`
/// 失败。这两类编码不会出现在 protobuf 自己的序列化结果里，直接当载荷畸形拒掉。
static int check_actor_handle_payload(const char *data, size_t len,
                                      ActorHandlePayloadFields *fields) {
    const std::string payload(data, len);
    ActorHandlePayloadFields parsed;
    size_t pos = 0;
    if (check_payload_message(payload, pos, payload.size(), kActorHandlePayloadSchema,
                              std::string(), 0, &parsed, nullptr) != 0) {
        return -1;
    }
    if (!parsed.has_actor_id) {
        set_last_error(
            "the serialized actor handle has no actor_id field (protobuf field 1 of "
            "rpc.ActorHandle): a handle without it registers as the nil actor");
        return -1;
    }
    if (parsed.actor_id_len != kActorIdLength) {
        set_last_error(("the actor_id field of the serialized actor handle is " +
                        std::to_string(parsed.actor_id_len) + " bytes, must be " +
                        std::to_string(kActorIdLength) +
                        " bytes (the Ray 2.51.1 ActorID length)")
                           .c_str());
        return -1;
    }
    if (!parsed.has_creation_job_id) {
        set_last_error(
            "the serialized actor handle has no creation_job_id field (protobuf field 4 "
            "of rpc.ActorHandle): the nil job id it decodes to ends the actor's worker at "
            "the job id check in WorkerContext::SetCurrentTask "
            "(src/ray/core_worker/context.cc:295) on the first call");
        return -1;
    }
    if (parsed.creation_job_id_len != kJobIdLength) {
        set_last_error(("the creation_job_id field of the serialized actor handle is " +
                        std::to_string(parsed.creation_job_id_len) + " bytes, must be " +
                        std::to_string(kJobIdLength) +
                        " bytes (the Ray 2.51.1 JobID length)")
                           .c_str());
        return -1;
    }
    *fields = parsed;
    return 0;
}

/// 从序列化字节里复原并登记一个 actor handle，同时交出它的语言与创建描述符类型。
///
/// `out_meta` 必须是调用方提供的非空指针：载荷校验通过、handle 真正登记成功之后写入
/// 语言与创建描述符类型。语言是 `rpc.ActorHandle.actor_language`
/// （`src/ray/protobuf/core_worker.proto:42`，字段 5），取值 `PYTHON = 0`、`JAVA = 1`、
/// `CPP = 2`（`src/ray/protobuf/common.proto:26-30`）；字段 5 缺席时写
/// `kLanguagePython`：proto3 省略等于默认值的字段，上游解析出来的也是 `PYTHON`。
/// 创建描述符类型是字段 6 里那个 oneof 成员的字段号（字段 6 缺席时是 0）。
ray_bytes_t ray_actor_handle_deserialize(const char *serialized_data,
                                         size_t serialized_len,
                                         ray_actor_handle_meta_t *out_meta) {
    ray_clear_error();
    if (!out_meta) {
        set_last_error("out_meta is null");
        return ray_bytes_t{nullptr, 0};
    }
    if (!serialized_data || serialized_len == 0) {
        set_last_error("the serialized actor handle is empty");
        return ray_bytes_t{nullptr, 0};
    }
    try {
        ActorHandlePayloadFields fields;
        if (check_actor_handle_payload(serialized_data, serialized_len, &fields) != 0) {
            return ray_bytes_t{nullptr, 0};
        }
        RefCountTicket ticket;
        if (!ticket.entered) {
            ticket.set_refusal_error();
            return ray_bytes_t{nullptr, 0};
        }
        auto runtime = runtime_for_call();
        if (!runtime) return ray_bytes_t{nullptr, 0};
        if (runtime->IsLocalMode()) {
            // 本地模式从不创建 core worker 进程：DeserializeAndRegisterActorHandle 走
            // CoreWorkerProcess::GetCoreWorker()，那里的 EnsureInitialized 直接
            // QuickExit()，也就是 _Exit(1)（src/ray/util/process.cc），Rust 侧没有
            // 任何捕获机会。
            set_last_error(
                "actor handles cannot be deserialized in local mode: local mode never "
                "starts a core worker process");
            return ray_bytes_t{nullptr, 0};
        }
        // nil/全零 actor id 的拒斥在登记之前做：`DeserializeAndRegisterActorHandle`
        // 会把句柄登进 core worker 的 ActorManager，事后才发现 id 无效的话，这份登记
        // 没有任何错误路径能清掉，反复传入坏载荷会永久累积孤儿登记。载荷里最后一次
        // 出现的 `actor_id` 字节与上游 protobuf 反序列化结果一致，在这里预判就不用
        // 先登记再回滚。
        const std::string &id_bytes = fields.actor_id_bytes;
        bool payload_all_ff = id_bytes.size() == kActorIdLength;
        bool payload_all_zero = id_bytes.size() == kActorIdLength;
        for (char byte : id_bytes) {
            if (byte != static_cast<char>(0xff)) payload_all_ff = false;
            if (byte != '\0') payload_all_zero = false;
        }
        if (payload_all_ff) {
            set_last_error(
                "the serialized actor handle registers an actor id of 16 bytes that is "
                "all 0xff, the nil id: such a handle never answers a call");
            return ray_bytes_t{nullptr, 0};
        }
        if (payload_all_zero) {
            set_last_error(
                "the serialized actor handle registers an actor id of 16 bytes that is "
                "all 0x00: no actor has that id, and a handle for it never answers a "
                "call");
            return ray_bytes_t{nullptr, 0};
        }
        std::string actor_id = runtime->DeserializeAndRegisterActorHandle(
            std::string(serialized_data, serialized_len));
        if (actor_id.size() != kActorIdLength) {
            set_last_error(
                ("the core worker returned a " + std::to_string(actor_id.size()) +
                 " byte actor id instead of " + std::to_string(kActorIdLength) + " bytes")
                    .c_str());
            return ray_bytes_t{nullptr, 0};
        }
        out_meta->language = fields.actor_language;
        out_meta->creation_descriptor = fields.creation_descriptor;
        return dup_bytes(actor_id);
    } RAY_CATCH
    return ray_bytes_t{nullptr, 0};
}

// ─── Placement Group ──────────────────────────────────────────

/// 保护本地模式 `LocalModeTaskSubmitter::placement_groups_` 的并发读写。
static std::mutex &local_placement_groups_mutex() {
    static std::mutex mutex;
    return mutex;
}

ray_bytes_t ray_placement_group_create_with_options(const char *name,
                                                     const char *bundles_json,
                                                     int strategy,
                                                     bool detached) {
    ray_clear_error();
    try {
        // `strategy` 是 ABI 送进来的裸 int，越界值进 `static_cast` 会变成非法枚举值，
        // 序列化进创建请求后只表现为一个莫名其妙的异步失败。校验排在取运行时之前，
        // 与文件里其他参数检查的次序一致。
        if (strategy < static_cast<int>(ray::PlacementStrategy::PACK) ||
            strategy > static_cast<int>(ray::PlacementStrategy::STRICT_SPREAD)) {
            set_last_error(
                "placement group strategy must be one of PACK (0), SPREAD (1), "
                "STRICT_PACK (2), STRICT_SPREAD (3)");
            return ray_bytes_t{nullptr, 0};
        }
#if RAYRUST_BUILD_RAY_CPP_PATCH_REV < 4
        if (detached) {
            set_last_error_kind(
                "detached placement groups require a patched Ray C++ SDK "
                "(PATCH_REV >= 4)",
                RAY_ERROR_KIND_UNSUPPORTED);
            return ray_bytes_t{nullptr, 0};
        }
#endif
        // 与 `submit_task_and_record` 同一理由：先持 `RefCountTicket` 再读 `process_runtime()`。
        RefCountTicket ticket;
        if (!ticket.entered) {
            ticket.set_refusal_error();
            return ray_bytes_t{nullptr, 0};
        }
        auto runtime = runtime_for_call();
        if (!runtime) return ray_bytes_t{nullptr, 0};

        ray::PlacementGroupCreationOptions options;
        if (name) options.name = name;
        options.strategy = static_cast<ray::PlacementStrategy>(strategy);
#if RAYRUST_BUILD_RAY_CPP_PATCH_REV >= 4
        options.is_detached = detached;
#else
        (void)detached;
#endif

        // Parse bundles from JSON: [{"CPU": 1}, {"GPU": 1}]
        if (bundles_json && bundles_json[0] != '\0') {
            using json = nlohmann::json;
            auto j = json::parse(std::string(bundles_json));
            if (!j.is_array()) {
                throw std::runtime_error(
                    "bundles_json must be a JSON array of bundle objects, got " +
                    j.dump());
            }
            for (auto &bundle : j) {
                if (!bundle.is_object()) {
                    throw std::runtime_error(
                        "each bundle must be a JSON object of resource name to "
                        "number, got " +
                        bundle.dump());
                }
                std::unordered_map<std::string, double> resources;
                for (auto it = bundle.begin(); it != bundle.end(); ++it) {
                    if (!it.value().is_number()) {
                        throw std::runtime_error("bundle resource " + it.key() +
                                                 " must be a JSON number, got " +
                                                 it.value().dump());
                    }
                    resources[it.key()] = it.value().get<double>();
                }
                options.bundles.push_back(resources);
            }
        }

        ray::PlacementGroup group;
        if (runtime->IsLocalMode()) {
            std::lock_guard<std::mutex> pg_lock(local_placement_groups_mutex());
            group = runtime->CreatePlacementGroup(options);
        } else {
            group = runtime->CreatePlacementGroup(options);
        }
        return dup_bytes(group.GetID());
    } RAY_CATCH
    return ray_bytes_t{nullptr, 0};
}

ray_bytes_t ray_placement_group_create(const char *name,
                                        const char *bundles_json,
                                        int strategy) {
    return ray_placement_group_create_with_options(name, bundles_json, strategy,
                                                   false);
}

int ray_placement_group_remove(const char *group_id_data, size_t group_id_len) {
    ray_clear_error();
    if (check_placement_group_id(group_id_data, group_id_len) != 0) return -1;
    try {
        // 先持 `RefCountTicket` 再读 `process_runtime()`。
        RefCountTicket ticket;
        if (!ticket.entered) {
            ticket.set_refusal_error();
            return -1;
        }
        auto runtime = runtime_for_call();
        if (!runtime) return -1;
        // 本地模式不拒绝这一个：`LocalModeTaskSubmitter::CreatePlacementGroup` 把组插进
        // 自己的 map（cpp/src/ray/runtime/task/local_mode_task_submitter.cc:170-180，id 是
        // `PlacementGroupID::Of(job_id)`，18 字节），`RemovePlacementGroup` 就从那个 map 里
        // `erase`（同文件 :182-184）。这个 map 在本地模式下没有读取方（三个查询都抛异常，
        // wait_ready 用接口默认实现，任务与 actor 丢掉组绑定），所以删不删外部看不到，
        // `Ok(())` 是唯一可观察结果。兄弟入口不同：wait_ready 拒绝本地模式是因为接口默认
        // 实现对任何 id 都答 ready，那是一个看得见的假答案
        // （cpp/src/ray/runtime/task/task_submitter.h:49-52）；三个查询拒绝是因为 GCS
        // accessor 在本地模式里是空指针（cpp/src/ray/runtime/abstract_ray_runtime.cc:342-372）。
        std::string group_id(group_id_data, group_id_len);
        if (runtime->IsLocalMode()) {
            std::lock_guard<std::mutex> pg_lock(local_placement_groups_mutex());
            runtime->RemovePlacementGroup(group_id);
        } else {
            runtime->RemovePlacementGroup(group_id);
        }
        return 0;
    } RAY_CATCH
    return -1;
}

/// 把一个组打包成 5 元数组 [id(bin), name(str), state(int), strategy(int), is_detached(bool|nil)]。
/// id 用 bin、name 用 str：id 是二进制、可能含 0 字节，name 是 UTF-8 文本；
/// 补丁 SDK 打包 `group.IsDetached()`，官方 SDK 打包 nil 表示该字段不可用。
static void pack_placement_group(msgpack::packer<msgpack::sbuffer> &packer,
                                 ray::PlacementGroup &group) {
    std::string id = group.GetID();
    std::string name = group.GetName();
    packer.pack_array(5);
    packer.pack_bin(id.size());
    packer.pack_bin_body(id.data(), id.size());
    packer.pack_str(name.size());
    packer.pack_str_body(name.data(), name.size());
    packer.pack_int(static_cast<int>(group.GetState()));
    packer.pack_int(static_cast<int>(group.GetStrategy()));
#if RAYRUST_BUILD_RAY_CPP_PATCH_REV >= 4
    packer.pack(group.IsDetached());
#else
    packer.pack_nil();
#endif
}

/// 把若干组打包成 msgpack 数组，复制到 C 堆上交给 Rust。
static ray_bytes_t dup_placement_groups(std::vector<ray::PlacementGroup> &groups) {
    msgpack::sbuffer buffer;
    msgpack::packer<msgpack::sbuffer> packer(&buffer);
    packer.pack_array(groups.size());
    for (auto &group : groups) {
        pack_placement_group(packer, group);
    }
    return dup_bytes(std::string(buffer.data(), buffer.size()));
}

int ray_placement_group_wait_ready(const char *group_id_data, size_t group_id_len,
                                   int timeout_seconds) {
    ray_clear_error();
    if (check_placement_group_id(group_id_data, group_id_len) != 0) return -1;
    try {
        auto runtime = runtime_for_call();
        if (!runtime) return -1;
        if (runtime->IsLocalMode()) {
            // 接口默认实现是 `return true`（task_submitter.h:49-52），本地模式没有
            // 覆盖它，报「ready」等于对任何 id 都说就绪。
            set_last_error(
                "placement groups are not supported in local mode: waiting would "
                "report every group as ready without waiting");
            return -1;
        }
        bool ready = runtime->WaitPlacementGroupReady(
            std::string(group_id_data, group_id_len),
            static_cast<int64_t>(timeout_seconds));
        return ready ? 1 : 0;
    } RAY_CATCH
    return -1;
}

ray_bytes_t ray_placement_group_get_all(void) {
    ray_clear_error();
    try {
        auto runtime = runtime_for_call();
        if (!runtime) return ray_bytes_t{nullptr, 0};
        if (runtime->IsLocalMode()) {
            set_last_error(
                "placement group queries are not supported in local mode: the GCS "
                "accessor they read is null there");
            return ray_bytes_t{nullptr, 0};
        }
        auto groups = runtime->GetAllPlacementGroups();
        return dup_placement_groups(groups);
    } RAY_CATCH
    return ray_bytes_t{nullptr, 0};
}

ray_bytes_t ray_placement_group_get_by_id(const char *group_id_data, size_t group_id_len) {
    ray_clear_error();
    if (check_placement_group_id(group_id_data, group_id_len) != 0) {
        return ray_bytes_t{nullptr, 0};
    }
    try {
        auto runtime = runtime_for_call();
        if (!runtime) return ray_bytes_t{nullptr, 0};
        if (runtime->IsLocalMode()) {
            set_last_error(
                "placement group queries are not supported in local mode: the GCS "
                "accessor they read is null there");
            return ray_bytes_t{nullptr, 0};
        }
        // 查不到时上游返回空组（`PlacementGroup::Empty()`），空数组让调用方把
        // 「查不到」与「查到了」分开。
        std::vector<ray::PlacementGroup> groups;
        auto group = runtime->GetPlacementGroupById(std::string(group_id_data, group_id_len));
        if (!group.Empty()) {
            groups.push_back(std::move(group));
        }
        return dup_placement_groups(groups);
    } RAY_CATCH
    return ray_bytes_t{nullptr, 0};
}

ray_bytes_t ray_placement_group_get_by_name(const char *name) {
    ray_clear_error();
    if (!name) {
        set_last_error("placement group name is null");
        return ray_bytes_t{nullptr, 0};
    }
    try {
        auto runtime = runtime_for_call();
        if (!runtime) return ray_bytes_t{nullptr, 0};
        if (runtime->IsLocalMode()) {
            set_last_error(
                "placement group queries are not supported in local mode: the GCS "
                "accessor they read is null there");
            return ray_bytes_t{nullptr, 0};
        }
        std::vector<ray::PlacementGroup> groups;
        auto group = runtime->GetPlacementGroup(std::string(name));
        if (!group.Empty()) {
            groups.push_back(std::move(group));
        }
        return dup_placement_groups(groups);
    } RAY_CATCH
    return ray_bytes_t{nullptr, 0};
}

// ─── Misc ─────────────────────────────────────────────────────

bool ray_was_current_actor_restarted(void) {
    ray_clear_error();
    try {
        auto runtime = runtime_for_call();
        if (!runtime) return false;
        return runtime->WasCurrentActorRestarted();
    } catch (const std::exception &e) {
        set_last_error_exception(e);
    } catch (...) {
        set_last_error("unknown exception");
    }
    return false;
}

bool ray_is_local_mode(void) {
    ProcessContextHub *hub = g_bound_context_hub.load(std::memory_order_acquire);
    if (hub == nullptr) {
        return false;
    }
    return hub->runtime_mode.load(std::memory_order_acquire) == 1;
}

ray_bytes_t ray_get_namespace(void) {
    ray_clear_error();
    try {
        RuntimeContextCall call(/*needs_worker_context=*/false);
        if (!call.runtime) return ray_bytes_t{nullptr, 0};
        if (call.runtime->IsLocalMode()) return dup_bytes(saved_init_namespace());
        return dup_bytes(call.runtime->GetNamespace());
    } catch (const std::exception &e) {
        set_last_error_exception(e);
    } catch (...) {
        set_last_error("unknown exception");
    }
    return ray_bytes_t{nullptr, 0};
}

/// 按名字查一个 actor，同时交出它的语言与创建描述符类型。
///
/// `out_meta` 必须是调用方提供的非空指针。查到 actor 时写这两项：集群模式从
/// `runtime->SerializeActorHandle(actor_id)` 拿回的 `rpc.ActorHandle` 里读
/// `actor_language`（`src/ray/protobuf/core_worker.proto:42`，字段 5，取值 `PYTHON = 0`、
/// `JAVA = 1`、`CPP = 2`，`src/ray/protobuf/common.proto:26-30`）与字段 6 里那个
/// oneof 成员的字段号（java 1、python 2、cpp 3，字段 6 缺席时是 0）；本地模式写
/// `kLanguageCpp` 与 `kCreationDescriptorCpp`。查不到时不写。语言只能从序列化字节里
/// 读：`GetActorId` 只给回 16 字节 id
/// （`cpp/src/ray/runtime/abstract_ray_runtime.cc:255-263`）。
ray_bytes_t ray_get_actor(const char *name, const char *ray_namespace,
                          ray_actor_handle_meta_t *out_meta) {
    ray_clear_error();
    if (!out_meta) {
        set_last_error("out_meta is null");
        return ray_bytes_t{nullptr, 0};
    }
    if (!name) {
        set_last_error("actor name is null");
        return ray_bytes_t{nullptr, 0};
    }
    if (name[0] == '\0') {
        // 集群模式把名字交给 `CoreWorker::GetNamedActorHandle`，它的第一句是
        // `RAY_CHECK(!name.empty())`（src/ray/core_worker/core_worker.cc:2594），
        // RAY_CATCH 拦不住，进程直接终止。只有空白字符的名字是合法的，不做 trim。
        set_last_error(
            "actor name is empty: the core worker requires a non-empty name "
            "(RAY_CHECK(!name.empty()) at src/ray/core_worker/core_worker.cc:2594) and "
            "stops the process on the empty one; a whitespace-only name "
            "is not trimmed and is looked up as it is");
        return ray_bytes_t{nullptr, 0};
    }
    try {
        // 先持 `RefCountTicket` 再读 `process_runtime()`。
        RefCountTicket ticket;
        if (!ticket.entered) {
            ticket.set_refusal_error();
            return ray_bytes_t{nullptr, 0};
        }
        auto runtime = runtime_for_call();
        if (!runtime) return ray_bytes_t{nullptr, 0};

        // namespace 允许为空：`NativeTaskSubmitter::GetActor` 在 namespace 为空时用
        // job config 的 namespace 顶替（cpp/src/ray/runtime/task/native_task_submitter.cc:181-186），
        // 空指针按空串处理（现状就是 `ray_namespace ? ... : ""`）。
        std::string ns_str = ray_namespace ? std::string(ray_namespace) : "";
        std::string actor_id = runtime->GetActorId(std::string(name), ns_str);
        // 「查不到」用非空零长缓冲表达，与 `ray_get_namespace` 的约定一致：
        // 调用方不该靠「线程局部错误通道此刻没被写过」来区分成功与查不到——
        // 那是 extern "C" 入口不该依赖的负向状态。
        if (actor_id.empty()) return dup_bytes(std::string());
        if (runtime->IsLocalMode()) {
            // 本地模式只建得出 C++ actor（`ray_actor_create_python_with_options` 在
            // 本地模式拒绝），submitter 也只执行注册过的 Rust 函数
            // （cpp/src/ray/runtime/task/local_mode_task_submitter.cc:39-40），所以名字
            // 表里给出的 handle 语言是 C++、创建描述符是 Cpp
            // （同文件 :52-56 把任务规格的语言写成 CPP）。
            out_meta->language = kLanguageCpp;
            out_meta->creation_descriptor = kCreationDescriptorCpp;
            return dup_bytes(actor_id);
        }
        // 集群模式：这个 id 刚刚由 `GetNamedActorHandle` 的 `AddNewActorHandle` 登记
        // 进 actor manager（src/ray/core_worker/actor_manager.cc:68-83），所以下面这句
        // 不会再走到「查不到 handle」的 RAY_CHECK。语言只能从序列化字节里读：
        // `AbstractRayRuntime` 只给回 16 字节 id。
        std::string serialized = runtime->SerializeActorHandle(actor_id);
        if (serialized.empty()) {
            set_last_error("the core worker returned no serialized actor handle");
            return ray_bytes_t{nullptr, 0};
        }
        ActorHandlePayloadFields fields;
        if (check_actor_handle_payload(serialized.data(), serialized.size(), &fields) != 0) {
            return ray_bytes_t{nullptr, 0};
        }
        out_meta->language = fields.actor_language;
        out_meta->creation_descriptor = fields.creation_descriptor;
        return dup_bytes(actor_id);
    } RAY_CATCH
    return ray_bytes_t{nullptr, 0};
}

int ray_cancel(const char *id_data, size_t id_len, bool force_kill, bool recursive) {
    ray_clear_error();
    try {
        if (!id_data) {
            set_last_error("object id is null");
            return -1;
        }
        if (id_len != ray::ObjectID::kLength) {
            std::string msg = "object id must be "
                + std::to_string(ray::ObjectID::kLength) + " bytes, got "
                + std::to_string(id_len) + " bytes";
            set_last_error(msg.c_str());
            return -1;
        }

        // 在持有 `RefCountTicket` 之前完成冷符号解析，确保 ticket 存活期间绝不调 `dlsym()`。
        std::string sym_err;
        auto cw_get = rayrust_abi::resolve_core_worker_get(sym_err);
        auto cw_cancel =
            cw_get ? rayrust_abi::resolve_core_worker_cancel_task(sym_err) : nullptr;
        auto st_dtor = cw_cancel ? rayrust_abi::resolve_status_dtor(sym_err) : nullptr;
        {
            std::string ignored_err;
            (void)rayrust_abi::resolve_status_to_string(ignored_err);
        }

        RefCountTicket ticket;
        if (!ticket.entered) {
            ticket.set_refusal_error();
            return -1;
        }
        auto runtime = runtime_for_call();
        if (!runtime) return -1;
        if (runtime->IsLocalMode()) {
            // 这个入口不经过 task_submitter_：C++ SDK 没有 AbstractRayRuntime::CancelTask，
            // CancelTask 只存在于 core worker 上，所以下面直接向 CoreWorkerProcess 要。本地模式
            // 从不启动 core worker 进程，那里的 EnsureInitialized 走 QuickExit()，最终 _Exit(1)
            // （src/ray/core_worker/core_worker_process.cc:842-850、
            // src/ray/util/process.cc:845-848），RAY_CATCH 抓不到 _Exit。本地也没有取消路径：
            // LocalModeTaskSubmitter 提交任务后不保留任何句柄：普通任务直接 post 给
            // boost::asio::thread_pool，actor 创建与 actor 方法任务在调用线程里同步跑完
            // （cpp/src/ray/runtime/task/local_mode_task_submitter.cc:115-135），
            // LocalModeRayRuntime 也没有覆盖任何取消接口
            // （cpp/src/ray/runtime/local_mode_ray_runtime.h:24-36）。
            set_last_error(
                "tasks cannot be cancelled in local mode: local mode never starts a core "
                "worker process, and the local submitter keeps no handle to withdraw a "
                "task once it is submitted");
            return -1;
        }

        if (!cw_get || !cw_cancel || !st_dtor) {
            set_last_error(sym_err.c_str());
            return -1;
        }

        ray::ObjectID object_id(id_data, id_len);
        ray::Status status = cw_cancel(&cw_get(), object_id, force_kill, recursive);
        if (!status.ok()) {
            std::string detail = status.ToString();
            set_last_error(("the core worker refused the cancellation: " + detail).c_str());
            return -1;
        }
        return 0;
    } RAY_CATCH
    return -1;
}

// ─── Runtime Context ──────────────────────────────────────────

namespace {

/// 本地模式与集群模式都要解析的 `WorkerContext` 成员函数符号集合。调用方在持有
/// `RefCountTicket` 之前调用，确保持有 ticket 期间绝不调用 `dlsym()`。
struct WorkerContextSymbols {
    rayrust_abi::WorkerContextGetWorkerTypeFn get_worker_type = nullptr;
    rayrust_abi::WorkerContextGetWorkerIDFn get_worker_id = nullptr;
    rayrust_abi::WorkerContextGetCurrentJobIDFn get_current_job_id = nullptr;
    rayrust_abi::WorkerContextGetCurrentTaskIDFn get_current_task_id = nullptr;
    rayrust_abi::WorkerContextGetCurrentActorIDFn get_current_actor_id = nullptr;
    rayrust_abi::WorkerContextGetCurrentPlacementGroupIdFn get_current_placement_group_id = nullptr;
    rayrust_abi::WorkerContextShouldCaptureChildTasksInPlacementGroupFn should_capture = nullptr;
    rayrust_abi::WorkerContextGetCurrentTaskFn get_current_task = nullptr;
    bool complete = false;
};

WorkerContextSymbols resolve_worker_context_symbols(std::string &err_out) {
    WorkerContextSymbols syms;
    syms.get_worker_type = rayrust_abi::resolve_worker_context_get_worker_type(err_out);
    if (!syms.get_worker_type) return syms;
    syms.get_worker_id = rayrust_abi::resolve_worker_context_get_worker_id(err_out);
    if (!syms.get_worker_id) return syms;
    syms.get_current_job_id = rayrust_abi::resolve_worker_context_get_current_job_id(err_out);
    if (!syms.get_current_job_id) return syms;
    syms.get_current_task_id = rayrust_abi::resolve_worker_context_get_current_task_id(err_out);
    if (!syms.get_current_task_id) return syms;
    syms.get_current_actor_id = rayrust_abi::resolve_worker_context_get_current_actor_id(err_out);
    if (!syms.get_current_actor_id) return syms;
    syms.get_current_placement_group_id =
        rayrust_abi::resolve_worker_context_get_current_placement_group_id(err_out);
    if (!syms.get_current_placement_group_id) return syms;
    syms.should_capture =
        rayrust_abi::resolve_worker_context_should_capture_child_tasks(err_out);
    if (!syms.should_capture) return syms;
    syms.get_current_task = rayrust_abi::resolve_worker_context_get_current_task(err_out);
    if (!syms.get_current_task) return syms;
    syms.complete = true;
    return syms;
}

/// 当前线程是否处于一个 worker 侧任务执行上下文内：集群模式、`WorkerType == WORKER`、且
/// `GetCurrentTask() != nullptr`。驱动线程、本地模式、以及 worker 内用户派生的后台线程都不满足，
/// 它们读 `GetThreadContext()` 只会拿到懒初始化的随机 `TaskID`。
bool in_worker_task_context(const ray::core::WorkerContext &ctx,
                            const WorkerContextSymbols &syms) {
    if (syms.get_worker_type(&ctx) != ray::core::WORKER) return false;
    auto task = syms.get_current_task(&ctx);
    return task != nullptr;
}

const char *const kNotInWorkerTaskMessage =
    "task cancellation can only be checked from a task running in a Ray worker: "
    "the current thread is not executing a worker task (this is the driver, local "
    "mode, or a thread spawned inside a worker)";

}  // namespace

ray_bytes_t ray_get_job_id(void) {
    ray_clear_error();
    try {
        std::string sym_err;
        auto get_ctx = rayrust_abi::resolve_worker_context_get_current_job_id(sym_err);
        if (!get_ctx) {
            set_last_error(sym_err.c_str());
            return ray_bytes_t{nullptr, 0};
        }
        RuntimeContextCall call;
        if (!call.runtime) return ray_bytes_t{nullptr, 0};
        auto *ctx = call.worker_context();
        if (!ctx) return ray_bytes_t{nullptr, 0};
        ray::JobID job_id = get_ctx(ctx);
        return dup_bytes(job_id.Binary());
    } RAY_CATCH
    return ray_bytes_t{nullptr, 0};
}

ray_bytes_t ray_get_worker_id(void) {
    ray_clear_error();
    try {
        std::string sym_err;
        auto get_ctx = rayrust_abi::resolve_worker_context_get_worker_id(sym_err);
        if (!get_ctx) {
            set_last_error(sym_err.c_str());
            return ray_bytes_t{nullptr, 0};
        }
        RuntimeContextCall call;
        if (!call.runtime) return ray_bytes_t{nullptr, 0};
        auto *ctx = call.worker_context();
        if (!ctx) return ray_bytes_t{nullptr, 0};
        return dup_bytes(get_ctx(ctx).Binary());
    } RAY_CATCH
    return ray_bytes_t{nullptr, 0};
}

ray_bytes_t ray_get_task_id(void) {
    ray_clear_error();
    try {
        std::string sym_err;
        auto syms = resolve_worker_context_symbols(sym_err);
        if (!syms.complete) {
            set_last_error(sym_err.c_str());
            return ray_bytes_t{nullptr, 0};
        }
        RuntimeContextCall call;
        if (!call.runtime) return ray_bytes_t{nullptr, 0};
        if (call.runtime->IsLocalMode()) return dup_bytes(std::string());
        auto *ctx = call.worker_context();
        if (!ctx) return ray_bytes_t{nullptr, 0};
        if (!in_worker_task_context(*ctx, syms)) return dup_bytes(std::string());
        const ray::TaskID &task_id = syms.get_current_task_id(ctx);
        if (task_id.IsNil()) return dup_bytes(std::string());
        return dup_bytes(task_id.Binary());
    } RAY_CATCH
    return ray_bytes_t{nullptr, 0};
}

ray_bytes_t ray_get_task_name(void) {
    ray_clear_error();
    try {
        std::string sym_err;
        auto syms = resolve_worker_context_symbols(sym_err);
        auto get_name = syms.complete ? rayrust_abi::resolve_task_spec_get_name(sym_err) : nullptr;
        if (!syms.complete || !get_name) {
            set_last_error(sym_err.c_str());
            return ray_bytes_t{nullptr, 0};
        }
        RuntimeContextCall call;
        if (!call.runtime) return ray_bytes_t{nullptr, 0};
        if (call.runtime->IsLocalMode()) return dup_bytes(std::string());
        auto *ctx = call.worker_context();
        if (!ctx) return ray_bytes_t{nullptr, 0};
        if (!in_worker_task_context(*ctx, syms)) return dup_bytes(std::string());
        std::shared_ptr<const ray::core::TaskSpecification> task = syms.get_current_task(ctx);
        return dup_bytes(get_name(task.get()));
    } RAY_CATCH
    return ray_bytes_t{nullptr, 0};
}

ray_bytes_t ray_get_actor_id(void) {
    ray_clear_error();
    try {
        std::string sym_err;
        auto get_ctx = rayrust_abi::resolve_worker_context_get_current_actor_id(sym_err);
        if (!get_ctx) {
            set_last_error(sym_err.c_str());
            return ray_bytes_t{nullptr, 0};
        }
        RuntimeContextCall call;
        if (!call.runtime) return ray_bytes_t{nullptr, 0};
        if (call.runtime->IsLocalMode()) return dup_bytes(std::string());
        auto *ctx = call.worker_context();
        if (!ctx) return ray_bytes_t{nullptr, 0};
        const ray::ActorID &actor_id = get_ctx(ctx);
        if (actor_id.IsNil()) return dup_bytes(std::string());
        return dup_bytes(actor_id.Binary());
    } RAY_CATCH
    return ray_bytes_t{nullptr, 0};
}

ray_bytes_t ray_get_actor_name(int *has_actor) {
    ray_clear_error();
    if (!has_actor) {
        set_last_error("has_actor is null");
        return ray_bytes_t{nullptr, 0};
    }
    *has_actor = 0;
    try {
        // 冷符号解析全部在持有 `RefCountTicket` 之前完成。
        std::string sym_err;
        auto syms = resolve_worker_context_symbols(sym_err);
        auto get_actor_name =
            syms.complete ? rayrust_abi::resolve_core_worker_get_actor_name(sym_err) : nullptr;
        auto cw_is_init =
            get_actor_name ? rayrust_abi::resolve_core_worker_is_initialized(sym_err) : nullptr;
        auto cw_get = cw_is_init ? rayrust_abi::resolve_core_worker_get(sym_err) : nullptr;
        if (!syms.complete || !get_actor_name || !cw_is_init || !cw_get) {
            set_last_error(sym_err.c_str());
            return ray_bytes_t{nullptr, 0};
        }
        RuntimeContextCall call;
        if (!call.runtime) return ray_bytes_t{nullptr, 0};
        if (call.runtime->IsLocalMode()) return dup_bytes(std::string());
        auto *ctx = call.worker_context();
        if (!ctx) return ray_bytes_t{nullptr, 0};
        // `CoreWorker::GetActorName()` 经 `ActorManager::GetActorHandle(actor_id_)` 取 handle，
        // 缺 handle 时 RAY_CHECK 终止进程（src/ray/core_worker/actor_manager.cc:52-59），
        // RAY_CATCH 拦不住。只有集群模式下、core worker 已初始化、进程是 WORKER 且
        // 当前 actor id 非 nil 四条同时成立时才调用。
        if (syms.get_worker_type(ctx) != ray::core::WORKER) return dup_bytes(std::string());
        const ray::ActorID &actor_id = syms.get_current_actor_id(ctx);
        if (actor_id.IsNil()) return dup_bytes(std::string());
        if (!cw_is_init()) return dup_bytes(std::string());
        *has_actor = 1;
        return dup_bytes(get_actor_name(&cw_get()));
    } RAY_CATCH
    return ray_bytes_t{nullptr, 0};
}

ray_bytes_t ray_get_placement_group_id(void) {
    ray_clear_error();
    try {
        std::string sym_err;
        auto get_ctx =
            rayrust_abi::resolve_worker_context_get_current_placement_group_id(sym_err);
        if (!get_ctx) {
            set_last_error(sym_err.c_str());
            return ray_bytes_t{nullptr, 0};
        }
        RuntimeContextCall call;
        if (!call.runtime) return ray_bytes_t{nullptr, 0};
        if (call.runtime->IsLocalMode()) return dup_bytes(std::string());
        auto *ctx = call.worker_context();
        if (!ctx) return ray_bytes_t{nullptr, 0};
        ray::PlacementGroupID pg_id = get_ctx(ctx);
        if (pg_id.IsNil()) return dup_bytes(std::string());
        return dup_bytes(pg_id.Binary());
    } RAY_CATCH
    return ray_bytes_t{nullptr, 0};
}

int ray_was_current_actor_restarted_checked(void) {
    ray_clear_error();
    try {
        std::string sym_err;
        auto worker_type = rayrust_abi::resolve_worker_context_get_worker_type(sym_err);
        auto actor_id = worker_type
                            ? rayrust_abi::resolve_worker_context_get_current_actor_id(sym_err)
                            : nullptr;
        if (!actor_id) {
            set_last_error(sym_err.c_str());
            return -1;
        }
        std::shared_ptr<ray::internal::RayRuntime> actor_runtime;
        {
            RuntimeContextCall call;
            if (!call.runtime) return -1;
            if (call.runtime->IsLocalMode()) return 0;
            auto *ctx = call.worker_context();
            if (!ctx) return -1;
            if (worker_type(ctx) != ray::core::WORKER || actor_id(ctx).IsNil()) return 0;
            actor_runtime = std::move(call.runtime);
        }
        // 只有 Ray 管理生命周期的 Actor worker 查询 GCS，驱动进程的关闭无需等待网络请求。
        return actor_runtime->WasCurrentActorRestarted() ? 1 : 0;
    } RAY_CATCH
    return -1;
}

int ray_should_capture_child_tasks_in_placement_group(void) {
    ray_clear_error();
    try {
        std::string sym_err;
        auto should_capture =
            rayrust_abi::resolve_worker_context_should_capture_child_tasks(sym_err);
        if (!should_capture) {
            set_last_error(sym_err.c_str());
            return -1;
        }
        RuntimeContextCall call;
        if (!call.runtime) return -1;
        auto *ctx = call.worker_context();
        if (!ctx) return -1;
        return should_capture(ctx) ? 1 : 0;
    } RAY_CATCH
    return -1;
}

int ray_is_current_task_canceled(void) {
    ray_clear_error();
    try {
        std::string sym_err;
        auto syms = resolve_worker_context_symbols(sym_err);
        auto is_canceled =
            syms.complete ? rayrust_abi::resolve_core_worker_is_task_canceled(sym_err) : nullptr;
        auto cw_is_init =
            is_canceled ? rayrust_abi::resolve_core_worker_is_initialized(sym_err) : nullptr;
        auto cw_get = cw_is_init ? rayrust_abi::resolve_core_worker_get(sym_err) : nullptr;
        if (!syms.complete || !is_canceled || !cw_is_init || !cw_get) {
            set_last_error(sym_err.c_str());
            return -1;
        }
        RuntimeContextCall call;
        if (!call.runtime) return -1;
        if (call.runtime->IsLocalMode()) {
            set_last_error_kind(kNotInWorkerTaskMessage, RAY_ERROR_KIND_RUNTIME);
            return -1;
        }
        auto *ctx = call.worker_context();
        if (!ctx) return -1;
        if (!in_worker_task_context(*ctx, syms) || !cw_is_init()) {
            set_last_error_kind(kNotInWorkerTaskMessage, RAY_ERROR_KIND_RUNTIME);
            return -1;
        }
        const ray::TaskID &task_id = syms.get_current_task_id(ctx);
        return is_canceled(&cw_get(), task_id) ? 1 : 0;
    } RAY_CATCH
    return -1;
}

ray_bytes_t ray_get_node_id(void) {
    ray_clear_error();
#if RAYRUST_BUILD_RAY_CPP_PATCH_REV >= 4
    try {
        RuntimeContextCall call(/*needs_worker_context=*/false);
        if (!call.runtime) return ray_bytes_t{nullptr, 0};
        return dup_bytes(call.runtime->GetCurrentNodeId());
    } RAY_CATCH
    return ray_bytes_t{nullptr, 0};
#else
    set_last_error_kind(
        "RuntimeContext::get_node_id requires a patched Ray C++ SDK "
        "(PATCH_REV >= 4)",
        RAY_ERROR_KIND_UNSUPPORTED);
    return ray_bytes_t{nullptr, 0};
#endif
}

ray_bytes_t ray_get_node_ip_address(void) {
    ray_clear_error();
#if RAYRUST_BUILD_RAY_CPP_PATCH_REV >= 4
    try {
        RuntimeContextCall call(/*needs_worker_context=*/false);
        if (!call.runtime) return ray_bytes_t{nullptr, 0};
        return dup_bytes(call.runtime->GetNodeIpAddress());
    } RAY_CATCH
    return ray_bytes_t{nullptr, 0};
#else
    set_last_error_kind(
        "RuntimeContext::get_node_ip_address requires a patched Ray C++ SDK "
        "(PATCH_REV >= 4)",
        RAY_ERROR_KIND_UNSUPPORTED);
    return ray_bytes_t{nullptr, 0};
#endif
}

ray_bytes_t ray_get_accelerator_ids(void) {
    ray_clear_error();
#if RAYRUST_BUILD_RAY_CPP_PATCH_REV >= 4
    try {
        RuntimeContextCall call(/*needs_worker_context=*/false);
        if (!call.runtime) return ray_bytes_t{nullptr, 0};
        auto accels = call.runtime->GetAcceleratorIds();
        msgpack::sbuffer buffer;
        msgpack::packer<msgpack::sbuffer> packer(&buffer);
        packer.pack_map(accels.size());
        for (const auto &entry : accels) {
            packer.pack_str(entry.first.size());
            packer.pack_str_body(entry.first.data(), entry.first.size());
            packer.pack_array(entry.second.size());
            for (const auto &id : entry.second) {
                packer.pack_str(id.size());
                packer.pack_str_body(id.data(), id.size());
            }
        }
        return dup_bytes(std::string(buffer.data(), buffer.size()));
    } RAY_CATCH
    return ray_bytes_t{nullptr, 0};
#else
    set_last_error_kind(
        "RuntimeContext::get_accelerator_ids requires a patched Ray C++ SDK "
        "(PATCH_REV >= 4)",
        RAY_ERROR_KIND_UNSUPPORTED);
    return ray_bytes_t{nullptr, 0};
#endif
}

/// 单调毫秒时钟，用于计算多元素批次里每个就绪元素的剩余期限。
static int64_t steady_clock_ms() {
    using namespace std::chrono;
    return duration_cast<milliseconds>(steady_clock::now().time_since_epoch()).count();
}

/// 读取单个已就绪对象并填入 `slot`；失败时把 `slot` 置空，且仅在整批首个失败元素上
/// 写入线程局部错误通道。
static void fetch_single_element(ray::internal::RayRuntime &runtime,
                                 const std::string &id,
                                 int timeout_ms,
                                 ray_bytes_t &slot,
                                 bool &failure_recorded) {
    slot = ray_bytes_t{nullptr, 0};
    try {
        auto buffer = runtime.Get(id, timeout_ms);
        if (!buffer) {
            if (!failure_recorded) {
                set_last_error(
                    "the object store returned no buffer for an object in the batch");
                failure_recorded = true;
            }
            return;
        }
        const size_t size = buffer->size();
        if (size == 0) {
            if (!failure_recorded) {
                set_last_error_kind(kUntranslatedObjectError,
                                    RAY_ERROR_KIND_UNCLASSIFIED);
                failure_recorded = true;
            }
            return;
        }
        if (!take_sbuffer_bytes(buffer, slot)) {
            if (!failure_recorded) {
                set_last_error("out of memory copying an object in the batch");
                failure_recorded = true;
            }
            return;
        }
    } catch (const std::exception &e) {
        if (!failure_recorded) {
            set_last_error_exception(e);
            failure_recorded = true;
        }
    }
}

/// 上游 C++ SDK 的批量 `Get` 在含有异常对象的混合批次下会留下空 `RayObject` 指针并触发
/// SIGSEGV：
/// - `CoreWorkerMemoryStore::GetImpl`
///   （`src/ray/core_worker/store_provider/memory_store/memory_store.cc:276-419`）在
///   `:308-333` 发现批次中已有异常对象（`IsException()` 为真且非 plasma 占位错误）时提前
///   返回 `Status::OK()`，其余尚未就绪的元素在 `results` 中保持 `nullptr`。
/// - `CoreWorker::GetObjects`（`src/ray/core_worker/core_worker.cc:1337-1426`）在
///   `:1375-1382` 把已转入 plasma 的元素从 `result_map` 移到 `plasma_object_ids`，`:1384`
///   的 `if (!got_exception && !plasma_object_ids.empty())` 在批次含有异常对象时跳过
///   plasma 取数；`:1404-1423` 让未取到的元素在 `results[i]` 保持 `nullptr`，且
///   `timeout_ms < 0 && will_throw_exception` 时跳过 `RAY_CHECK(!missing_result)`，返回
///   `Status::OK()` 与空指针。
/// - `NativeObjectStore::GetRaw`
///   （`cpp/src/ray/runtime/object/native_object_store.cc:90-134`）在 `:104-105` 未检查空
///   指针便直接执行 `results[i]->GetMetadata()`，进程收到 SIGSEGV 终止。
/// - `CoreWorker::Wait`（`src/ray/core_worker/core_worker.cc:1461-1566`）经
///   `CoreWorkerMemoryStore::Wait`（`memory_store.cc:450-481`，另见 `:315` 注释以及
///   `memory_store.cc:421-448` 的 `Get`）把 `abort_if_any_object_is_exception` 与
///   `at_most_num_objects` 均设为 `false`，仅返回就绪标志，不触发上述空指针路径；由于
///   `CoreWorker::Wait` 在 `:1475-1484` 拒绝重复 ID，非空批次先按 28 字节 ObjectID
///   去重后调用一次 `Wait` 确定截止时间，再按原顺序对每个就绪元素执行单对象 `Get`。
///   `Wait` 不因批次里的异常对象提前返回，因此多元素批次会等到全部就绪或期限到期。
ray_bytes_t *ray_get_many(const ray_bytes_t *ids, size_t count, int timeout_ms) {
    ray_clear_error();
    // catch(...) 里要释放已分配的槽位，这个指针要在 try 外可见。
    ray_bytes_t *out = nullptr;
    try {
        if (timeout_ms < -1) {
            set_last_error("timeout_ms must be -1 or non-negative");
            return nullptr;
        }
        if (count > 0 && !ids) {
            set_last_error("object id array is null");
            return nullptr;
        }
        // 上界在遍历 ID 与任何 reserve(count) 之前拒绝，避免与 count 成正比的工作；
        // SDK 的 `Wait` 只收 int，后面的 static_cast 因此安全。
        if (count > static_cast<size_t>(std::numeric_limits<int>::max())) {
            set_last_error("the batch holds more object ids than Ray's Wait accepts");
            return nullptr;
        }
        for (size_t i = 0; i < count; i++) {
            if (check_object_id(ids[i].data, ids[i].len) != 0) return nullptr;
        }
        auto runtime = runtime_for_call();
        if (!runtime) return nullptr;

        if (count == 0) {
            out = static_cast<ray_bytes_t *>(std::malloc(sizeof(ray_bytes_t)));
            if (!out) {
                set_last_error("out of memory allocating the result array");
                return nullptr;
            }
            return out;
        }

        std::vector<std::string> unique_ids;
        unique_ids.reserve(count);
        std::vector<size_t> unique_of_element;
        unique_of_element.reserve(count);
        std::unordered_map<std::string, size_t> index_by_id;
        index_by_id.reserve(count);
        for (size_t i = 0; i < count; i++) {
            std::string id(ids[i].data, ids[i].len);
            auto [it, inserted] = index_by_id.emplace(std::move(id), unique_ids.size());
            if (inserted) {
                unique_ids.push_back(it->first);
            }
            unique_of_element.push_back(it->second);
        }
        const int64_t start = steady_clock_ms();
        auto ready = runtime->Wait(
            unique_ids, static_cast<int>(unique_ids.size()), timeout_ms);

        // 零初始化：槽位由 `fetch_single_element` 懒填充，元素循环里任何一处抛出的
        // 异常（非 std 异常，或内层 catch 自己抛 `bad_alloc`）会让后面的槽还停留在
        // malloc 的未初始化垃圾上，清理路径的 `std::free(out[i].data)` 就会释放任意
        // 指针。`calloc` 之后每个槽都是合法的 `{nullptr, 0}`。
        auto *result = static_cast<ray_bytes_t *>(std::calloc(count, sizeof(ray_bytes_t)));
        if (!result) {
            set_last_error("out of memory allocating the result array");
            return nullptr;
        }
        out = result;

        bool failure_recorded = false;
        for (size_t i = 0; i < count; i++) {
            const size_t unique_idx = unique_of_element[i];
            if (unique_idx >= ready.size() || !ready[unique_idx]) {
                out[i] = ray_bytes_t{nullptr, 0};
                if (!failure_recorded) {
                    set_last_error_kind("Get timed out: some object(s) not ready.",
                                        RAY_ERROR_KIND_TIMEOUT);
                    failure_recorded = true;
                }
                continue;
            }
            int element_timeout = timeout_ms;
            if (timeout_ms >= 0) {
                element_timeout = static_cast<int>(
                    std::max<int64_t>(0, timeout_ms - (steady_clock_ms() - start)));
            }
            fetch_single_element(
                *runtime, unique_ids[unique_idx], element_timeout, out[i], failure_recorded);
        }
        return out;
    } catch (const std::exception &e) {
        if (out) {
            for (size_t i = 0; i < count; i++) {
                std::free(const_cast<char *>(out[i].data));
            }
            std::free(out);
        }
        set_last_error_exception(e);
        return nullptr;
    } catch (...) {
        // SDK 内部抛出的非 std 异常不能穿出 extern "C"：那里没有异常表，
        // std::terminate 之外还会漏掉整批已交付的缓冲区。这里把能释放的都释放掉
        // 再报错，让调用方走统一的错误通道。
        if (out) {
            for (size_t i = 0; i < count; i++) {
                std::free(const_cast<char *>(out[i].data));
            }
            std::free(out);
        }
        set_last_error("unknown exception while fetching a batch of objects");
        return nullptr;
    }
}

void ray_free_bytes_array(ray_bytes_t *array, size_t count) {
    if (!array) return;
    for (size_t i = 0; i < count; i++) {
        if (array[i].data) std::free(const_cast<char *>(array[i].data));
    }
    std::free(array);
}

// ─── Metrics ──────────────────────────────────────────────────

namespace {

enum class MetricKind {
    Gauge,
    Counter,
    Histogram,
    Sum,
};

const char *metric_kind_name(MetricKind kind) {
    switch (kind) {
        case MetricKind::Gauge:
            return "Gauge";
        case MetricKind::Counter:
            return "Counter";
        case MetricKind::Histogram:
            return "Histogram";
        case MetricKind::Sum:
            return "Sum";
    }
    return "Metric";
}

bool is_metric_name_start(unsigned char c) {
    return (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || c == '_' || c == ':';
}

bool is_metric_name_cont(unsigned char c) {
    return is_metric_name_start(c) || (c >= '0' && c <= '9');
}

/// 校验指标名称：匹配 `^[a-zA-Z_:][a-zA-Z0-9_:]*$`，与 `ray::stats::Metric::Metric`
/// （`src/ray/stats/metric.cc:86-109`）一致。上游在构造函数内执行
/// `RAY_CHECK_WITH_DISPLAY(std::regex_match(name, Metric::name_regex_), ...)`
/// （`:95-100`），失败会调用 `std::abort()` 终止进程，`try/catch` 无法拦截。
bool validate_metric_name(ray_bytes_t name, std::string &out) {
    if (name.len == 0 || name.data == nullptr) {
        set_last_error(
            "metric name must be non-empty (expected ^[a-zA-Z_:][a-zA-Z0-9_:]*$)");
        return false;
    }
    if (std::memchr(name.data, '\0', name.len) != nullptr) {
        set_last_error("metric name contains an interior NUL byte");
        return false;
    }
    const auto first = static_cast<unsigned char>(name.data[0]);
    if (!is_metric_name_start(first)) {
        set_last_error(
            "invalid metric name: first byte must be an ASCII letter, '_', or ':'");
        return false;
    }
    for (size_t i = 1; i < name.len; ++i) {
        const auto ch = static_cast<unsigned char>(name.data[i]);
        if (!is_metric_name_cont(ch)) {
            set_last_error(
                "invalid metric name: bytes must be ASCII letters, digits, '_', or ':'");
            return false;
        }
    }
    out.assign(name.data, name.len);
    return true;
}

bool validate_text_bytes(const char *field, ray_bytes_t bytes, std::string &out) {
    if (bytes.len > 0 && bytes.data == nullptr) {
        std::string msg = std::string(field) + " has null data pointer with non-zero length";
        set_last_error(msg.c_str());
        return false;
    }
    if (bytes.len > 0 && std::memchr(bytes.data, '\0', bytes.len) != nullptr) {
        std::string msg = std::string(field) + " contains an interior NUL byte";
        set_last_error(msg.c_str());
        return false;
    }
    if (bytes.len == 0) {
        out.clear();
    } else {
        out.assign(bytes.data, bytes.len);
    }
    return true;
}

bool validate_tag_keys(const ray_bytes_t *tag_keys,
                       size_t count,
                       std::vector<std::string> &out) {
    if (count > 0 && tag_keys == nullptr) {
        set_last_error("metric tag_keys pointer is null with non-zero count");
        return false;
    }
    out.clear();
    out.reserve(count);
    std::unordered_set<std::string> seen;
    seen.reserve(count);
    for (size_t i = 0; i < count; ++i) {
        const ray_bytes_t &raw = tag_keys[i];
        if (raw.len == 0 || raw.data == nullptr) {
            set_last_error("metric tag_key must be non-empty");
            return false;
        }
        if (std::memchr(raw.data, '\0', raw.len) != nullptr) {
            set_last_error("metric tag_key contains an interior NUL byte");
            return false;
        }
        std::string key(raw.data, raw.len);
        if (!seen.insert(key).second) {
            std::string msg = "duplicate metric tag_key: " + key;
            set_last_error(msg.c_str());
            return false;
        }
        out.push_back(std::move(key));
    }
    return true;
}

bool validate_boundaries(const double *boundaries,
                         size_t count,
                         std::vector<double> &out) {
    if (count == 0 || boundaries == nullptr) {
        set_last_error("histogram boundaries must be non-empty");
        return false;
    }
    out.clear();
    out.reserve(count);
    for (size_t i = 0; i < count; ++i) {
        const double b = boundaries[i];
        if (!std::isfinite(b)) {
            set_last_error("histogram boundary must be finite");
            return false;
        }
        if (i > 0 && !(boundaries[i - 1] < b)) {
            set_last_error("histogram boundaries must be strictly monotonically increasing");
            return false;
        }
        out.push_back(b);
    }
    return true;
}

bool validate_and_build_tags(const ray_metric_tag_t *tags,
                             size_t count,
                             std::unordered_map<std::string, std::string> &out) {
    if (count > 0 && tags == nullptr) {
        set_last_error("metric tags pointer is null with non-zero count");
        return false;
    }
    out.clear();
    out.reserve(count);
    for (size_t i = 0; i < count; ++i) {
        const ray_bytes_t &rk = tags[i].key;
        const ray_bytes_t &rv = tags[i].value;
        if (rk.len == 0 || rk.data == nullptr) {
            set_last_error("metric tag key must be non-empty");
            return false;
        }
        if (std::memchr(rk.data, '\0', rk.len) != nullptr) {
            set_last_error("metric tag key contains an interior NUL byte");
            return false;
        }
        if (rv.len > 0 && rv.data == nullptr) {
            set_last_error("metric tag value pointer is null with non-zero length");
            return false;
        }
        if (rv.len > 0 && std::memchr(rv.data, '\0', rv.len) != nullptr) {
            set_last_error("metric tag value contains an interior NUL byte");
            return false;
        }
        std::string k(rk.data, rk.len);
        std::string v = rv.len == 0 ? std::string() : std::string(rv.data, rv.len);
        out.insert_or_assign(std::move(k), std::move(v));
    }
    return true;
}

}  // namespace

struct ray_metric_s {
    MetricKind kind;
    std::unique_ptr<ray::Metric> inner;
};

ray_metric_t *ray_gauge_create(ray_bytes_t name,
                               ray_bytes_t description,
                               ray_bytes_t unit,
                               const ray_bytes_t *tag_keys,
                               size_t tag_key_count) {
    ray_clear_error();
    try {
        std::string name_s;
        std::string desc_s;
        std::string unit_s;
        std::vector<std::string> keys_v;
        if (!validate_metric_name(name, name_s)) return nullptr;
        if (!validate_text_bytes("metric description", description, desc_s)) return nullptr;
        if (!validate_text_bytes("metric unit", unit, unit_s)) return nullptr;
        if (!validate_tag_keys(tag_keys, tag_key_count, keys_v)) return nullptr;
        auto inner = std::make_unique<ray::Gauge>(name_s, desc_s, unit_s, keys_v);
        return new ray_metric_s{MetricKind::Gauge, std::move(inner)};
    } RAY_CATCH
    return nullptr;
}

ray_metric_t *ray_counter_create(ray_bytes_t name,
                                 ray_bytes_t description,
                                 ray_bytes_t unit,
                                 const ray_bytes_t *tag_keys,
                                 size_t tag_key_count) {
    ray_clear_error();
    try {
        std::string name_s;
        std::string desc_s;
        std::string unit_s;
        std::vector<std::string> keys_v;
        if (!validate_metric_name(name, name_s)) return nullptr;
        if (!validate_text_bytes("metric description", description, desc_s)) return nullptr;
        if (!validate_text_bytes("metric unit", unit, unit_s)) return nullptr;
        if (!validate_tag_keys(tag_keys, tag_key_count, keys_v)) return nullptr;
        auto inner = std::make_unique<ray::Counter>(name_s, desc_s, unit_s, keys_v);
        return new ray_metric_s{MetricKind::Counter, std::move(inner)};
    } RAY_CATCH
    return nullptr;
}

ray_metric_t *ray_histogram_create(ray_bytes_t name,
                                   ray_bytes_t description,
                                   ray_bytes_t unit,
                                   const double *boundaries,
                                   size_t boundary_count,
                                   const ray_bytes_t *tag_keys,
                                   size_t tag_key_count) {
    ray_clear_error();
    try {
        std::string name_s;
        std::string desc_s;
        std::string unit_s;
        std::vector<double> bounds_v;
        std::vector<std::string> keys_v;
        if (!validate_metric_name(name, name_s)) return nullptr;
        if (!validate_text_bytes("metric description", description, desc_s)) return nullptr;
        if (!validate_text_bytes("metric unit", unit, unit_s)) return nullptr;
        if (!validate_boundaries(boundaries, boundary_count, bounds_v)) return nullptr;
        if (!validate_tag_keys(tag_keys, tag_key_count, keys_v)) return nullptr;
        auto inner = std::make_unique<ray::Histogram>(
            name_s, desc_s, unit_s, std::move(bounds_v), keys_v);
        return new ray_metric_s{MetricKind::Histogram, std::move(inner)};
    } RAY_CATCH
    return nullptr;
}

ray_metric_t *ray_sum_create(ray_bytes_t name,
                             ray_bytes_t description,
                             ray_bytes_t unit,
                             const ray_bytes_t *tag_keys,
                             size_t tag_key_count) {
    ray_clear_error();
    try {
        std::string name_s;
        std::string desc_s;
        std::string unit_s;
        std::vector<std::string> keys_v;
        if (!validate_metric_name(name, name_s)) return nullptr;
        if (!validate_text_bytes("metric description", description, desc_s)) return nullptr;
        if (!validate_text_bytes("metric unit", unit, unit_s)) return nullptr;
        if (!validate_tag_keys(tag_keys, tag_key_count, keys_v)) return nullptr;
        auto inner = std::make_unique<ray::Sum>(name_s, desc_s, unit_s, keys_v);
        return new ray_metric_s{MetricKind::Sum, std::move(inner)};
    } RAY_CATCH
    return nullptr;
}

ray_bytes_t ray_metric_get_name(const ray_metric_t *metric) {
    ray_clear_error();
    try {
        if (!metric || !metric->inner) {
            set_last_error("metric handle is null");
            return ray_bytes_t{nullptr, 0};
        }
        std::string name = metric->inner->GetName();
        ray_bytes_t out = dup_bytes(name);
        if (!out.data) {
            set_last_error("out of memory copying metric name");
        }
        return out;
    } RAY_CATCH
    return ray_bytes_t{nullptr, 0};
}

void ray_metric_destroy(ray_metric_t *metric) {
    try {
        delete metric;
    } catch (...) {
    }
}

int ray_gauge_set(ray_metric_t *metric,
                  double value,
                  const ray_metric_tag_t *tags,
                  size_t tag_count) {
    ray_clear_error();
    try {
        if (!metric || !metric->inner) {
            set_last_error("metric handle is null");
            return -1;
        }
        if (metric->kind != MetricKind::Gauge) {
            std::string msg = std::string("ray_gauge_set requires a Gauge handle, got ") +
                              metric_kind_name(metric->kind);
            set_last_error(msg.c_str());
            return -1;
        }
        if (!std::isfinite(value)) {
            set_last_error("metric value must be finite");
            return -1;
        }
        std::unordered_map<std::string, std::string> tags_map;
        if (!validate_and_build_tags(tags, tag_count, tags_map)) return -1;
        auto runtime = runtime_for_call();
        if (!runtime) return -1;
        static_cast<ray::Gauge *>(metric->inner.get())->Set(value, tags_map);
        return 0;
    } RAY_CATCH
    return -1;
}

int ray_counter_inc(ray_metric_t *metric,
                    double value,
                    const ray_metric_tag_t *tags,
                    size_t tag_count) {
    ray_clear_error();
    try {
        if (!metric || !metric->inner) {
            set_last_error("metric handle is null");
            return -1;
        }
        if (metric->kind != MetricKind::Counter) {
            std::string msg =
                std::string("ray_counter_inc requires a Counter handle, got ") +
                metric_kind_name(metric->kind);
            set_last_error(msg.c_str());
            return -1;
        }
        if (!std::isfinite(value)) {
            set_last_error("metric value must be finite");
            return -1;
        }
        if (value < 0.0) {
            set_last_error("counter increment value must be non-negative");
            return -1;
        }
        std::unordered_map<std::string, std::string> tags_map;
        if (!validate_and_build_tags(tags, tag_count, tags_map)) return -1;
        auto runtime = runtime_for_call();
        if (!runtime) return -1;
        static_cast<ray::Counter *>(metric->inner.get())->Inc(value, tags_map);
        return 0;
    } RAY_CATCH
    return -1;
}

int ray_histogram_observe(ray_metric_t *metric,
                          double value,
                          const ray_metric_tag_t *tags,
                          size_t tag_count) {
    ray_clear_error();
    try {
        if (!metric || !metric->inner) {
            set_last_error("metric handle is null");
            return -1;
        }
        if (metric->kind != MetricKind::Histogram) {
            std::string msg =
                std::string("ray_histogram_observe requires a Histogram handle, got ") +
                metric_kind_name(metric->kind);
            set_last_error(msg.c_str());
            return -1;
        }
        if (!std::isfinite(value)) {
            set_last_error("metric value must be finite");
            return -1;
        }
        std::unordered_map<std::string, std::string> tags_map;
        if (!validate_and_build_tags(tags, tag_count, tags_map)) return -1;
        auto runtime = runtime_for_call();
        if (!runtime) return -1;
        static_cast<ray::Histogram *>(metric->inner.get())->Observe(value, tags_map);
        return 0;
    } RAY_CATCH
    return -1;
}

int ray_metric_record(ray_metric_t *metric,
                      double value,
                      const ray_metric_tag_t *tags,
                      size_t tag_count) {
    ray_clear_error();
    try {
        if (!metric || !metric->inner) {
            set_last_error("metric handle is null");
            return -1;
        }
        if (!std::isfinite(value)) {
            set_last_error("metric value must be finite");
            return -1;
        }
        if (metric->kind == MetricKind::Counter && value < 0.0) {
            set_last_error("counter increment value must be non-negative");
            return -1;
        }
        std::unordered_map<std::string, std::string> tags_map;
        if (!validate_and_build_tags(tags, tag_count, tags_map)) return -1;
        auto runtime = runtime_for_call();
        if (!runtime) return -1;
        metric->inner->Record(value, tags_map);
        return 0;
    } RAY_CATCH
    return -1;
}

// ─── Memory Management ────────────────────────────────────────

void ray_free_bytes(ray_bytes_t *ptr) {
    if (ptr && ptr->data) {
        std::free(const_cast<char *>(ptr->data));
        ptr->data = nullptr;
        ptr->len = 0;
    }
}

void ray_free_bools(bool *ptr) {
    if (ptr) std::free(ptr);
}

// ─── Error Handling ───────────────────────────────────────────

void ray_last_error_bytes(const char **data, size_t *len) {
    if (g_fallback_error.kind != RAY_ERROR_KIND_NONE) {
        if (data) *data = g_fallback_error.data;
        if (len) *len = g_fallback_error.len;
        return;
    }
    if (ThreadErrorSlot *slot = try_shared_error_slot(false)) {
        if (slot->kind != RAY_ERROR_KIND_NONE) {
            const char *ptr = (slot->len >= sizeof(slot->data) && slot->overflow_data != nullptr)
                                  ? slot->overflow_data
                                  : slot->data;
            if (data) *data = ptr;
            if (len) *len = slot->len;
            return;
        }
    }
    if (data) *data = nullptr;
    if (len) *len = 0;
}

int ray_last_error_kind(void) {
    if (g_fallback_error.kind != RAY_ERROR_KIND_NONE) {
        return g_fallback_error.kind;
    }
    if (ThreadErrorSlot *slot = try_shared_error_slot(false)) {
        return slot->kind;
    }
    return RAY_ERROR_KIND_NONE;
}

void ray_clear_error(void) {
    if (ThreadErrorSlot *slot = try_shared_error_slot(false)) {
        if (slot->overflow_data != nullptr) {
            std::free(slot->overflow_data);
            slot->overflow_data = nullptr;
            slot->overflow_cap = 0;
        }
        slot->len = 0;
        slot->kind = RAY_ERROR_KIND_NONE;
    }
    g_fallback_error.len = 0;
    g_fallback_error.kind = RAY_ERROR_KIND_NONE;
}
