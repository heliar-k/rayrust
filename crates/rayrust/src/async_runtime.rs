//! Persistent tokio runtime for `#[remote]` and `#[actor]` async callbacks.
//!
//! The `#[remote]` and `#[actor]` proc macros generate C-compatible callbacks that are invoked
//! by Ray's C++ worker threads (and inline in local mode). Cluster worker threads have no tokio
//! context, so we use a single global multi-threaded runtime created once via `OnceLock` instead
//! of creating a new runtime per call.
//!
//! ## Supported calling contexts
//!
//! - Outside any tokio context (all cluster worker threads and ordinary OS threads): polls the
//!   future on the calling thread via the persistent global multi-threaded runtime.
//! - Inside a multi-threaded tokio runtime: delegates to `tokio::task::block_in_place` with the
//!   ambient handle so `!Send` futures can run on the calling thread.
//! - Inside a `current_thread` tokio runtime: panics with an explicit message if called directly;
//!   macro-generated async callbacks automatically isolate `current_thread` invocations onto a
//!   clean scoped OS thread via [`crate::callback::invoke_callback`].
//! - The global `Runtime` is `Send + Sync`, so multiple C++ worker threads calling
//!   `block_on_async` concurrently is safe.

use std::cell::Cell;
use std::sync::OnceLock;
use tokio::runtime::Runtime;

static RUNTIME: OnceLock<Runtime> = OnceLock::new();
static ISOLATED_RUNTIME: OnceLock<Runtime> = OnceLock::new();
static INFRA_RUNTIME: OnceLock<Runtime> = OnceLock::new();

/// 进程级跨动态库共享的存活令牌 RAII 守卫：构造时在 `ProcessContextHub` 分配永不复用的
/// 非零 `u64` 令牌 ID，析构时自动注销使其在主程序及全部已加载 worker `.so` 中立即失效。
pub(crate) struct LiveToken(u64);

impl LiveToken {
    pub(crate) fn new() -> Self {
        Self(unsafe { rayrust_sys::ray_ctx_alloc_token() })
    }

    pub(crate) fn id(&self) -> u64 {
        self.0
    }
}

impl Drop for LiveToken {
    fn drop(&mut self) {
        if self.0 != 0 {
            unsafe {
                rayrust_sys::ray_ctx_release_token(self.0);
            }
        }
    }
}

thread_local! {
    /// 置位时表示当前线程位于从 Tokio 上下文隔离出的本地回调链中，`block_on_async` 应
    /// 使用独立的持久化 `ISOLATED_RUNTIME`，避免当主 `RUNTIME` 的 worker 线程阻塞在
    /// `join()` 上（例如 `TOKIO_WORKER_THREADS=1`）时与主 `RUNTIME` 互锁；同时由于
    /// `ISOLATED_RUNTIME` 持久化不析构，异步构造函数启动的后台任务和保留的 Tokio I/O 资源
    /// 都能长期存活。
    static USE_ISOLATED_LOCAL_RT: Cell<bool> = const { Cell::new(false) };
    /// 置位时表示当前线程正在作为 `block_on_async` 的外部驱动线程轮询回调 future（而非
    /// `RUNTIME` / `ISOLATED_RUNTIME` 的内部 worker 线程）。
    static IN_CALLBACK_BLOCK_ON: Cell<bool> = const { Cell::new(false) };
}

/// 查询当前线程是否处于隔离本地回调运行时上下文（用于跨嵌套异步提交传递）。
pub(crate) fn is_isolated_local_rt() -> bool {
    USE_ISOLATED_LOCAL_RT
        .try_with(|flag| flag.get())
        .unwrap_or(false)
}

/// 查询当前线程是否正在 `block_on_async` 的外部回调驱动线程上运行。
pub(crate) fn is_in_callback_block_on() -> bool {
    IN_CALLBACK_BLOCK_ON
        .try_with(|flag| flag.get())
        .unwrap_or(false)
}

/// 查询当前线程是否处于尚未返回的活跃回调上下文（跨主程序与所有已加载 worker `.so`
/// 共享，含经 `spawn_in_actor_context` 传播的子任务与线程退出许可期间）。
pub(crate) fn has_live_callback_token() -> bool {
    !crate::runtime::snapshot_effective_callback_tokens().is_empty()
}

/// 在当前线程上临时安装回调存活令牌（合并到跨动态库共享表），退出时恢复原集合。
pub(crate) fn with_callback_token<R>(token_id: u64, f: impl FnOnce() -> R) -> R {
    if token_id == 0 {
        return f();
    }
    crate::runtime::with_inherited_thread_tokens(vec![token_id], f)
}

/// 临时设置隔离本地回调运行时标志，退出时恢复原值。
pub(crate) fn with_isolated_local_rt_flag<R>(isolated: bool, f: impl FnOnce() -> R) -> R {
    struct Reset(bool);
    impl Drop for Reset {
        fn drop(&mut self) {
            let _ = USE_ISOLATED_LOCAL_RT.try_with(|flag| flag.set(self.0));
        }
    }
    let prev = USE_ISOLATED_LOCAL_RT
        .try_with(|flag| flag.replace(isolated))
        .unwrap_or(false);
    let _reset = Reset(prev);
    f()
}

/// 判断给定的 ambient `Handle` 是否属于 `rayrust` 任一内部持久化回调运行时（主 `RUNTIME`
/// 或 `ISOLATED_RUNTIME`）。
pub(crate) fn is_rayrust_runtime_handle(handle: &tokio::runtime::Handle) -> bool {
    let id = handle.id();
    RUNTIME.get().is_some_and(|rt| rt.handle().id() == id)
        || ISOLATED_RUNTIME
            .get()
            .is_some_and(|rt| rt.handle().id() == id)
}

/// Get the primary persistent global tokio runtime, creating it on first access.
pub(crate) fn runtime() -> &'static Runtime {
    RUNTIME.get_or_init(|| {
        tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .build()
            .expect("failed to create global tokio runtime for rayrust async remote fn")
    })
}

/// Get the secondary persistent multi-threaded tokio runtime used for isolated local-mode
/// callbacks so nested sync/async calls never contend with blocked workers of `RUNTIME` (even
/// when `TOKIO_WORKER_THREADS=1`) and resources created in `async fn new` remain valid.
pub(crate) fn isolated_runtime() -> &'static Runtime {
    ISOLATED_RUNTIME.get_or_init(|| {
        let workers = std::thread::available_parallelism()
            .map(|n| n.get())
            .unwrap_or(2)
            .max(2);
        tokio::runtime::Builder::new_multi_thread()
            .worker_threads(workers)
            .enable_all()
            .build()
            .expect("failed to create isolated persistent tokio runtime for rayrust local callbacks")
    })
}

/// Get the dedicated persistent internal infrastructure runtime used strictly for non-user
/// coordination tasks (detached local-mode submission drivers and `ActorPool` stale-wait
/// reprobe timers).
///
/// User callbacks, user `Deserialize`/`Drop` hooks, and user-spawned Tokio tasks never execute on
/// this runtime, so even when `TOKIO_WORKER_THREADS=1` and a user task blocks `RUNTIME`'s worker
/// on a sync actor mutex, internal submission coordination and timers continue making progress.
pub(crate) fn infra_runtime() -> &'static Runtime {
    INFRA_RUNTIME.get_or_init(|| {
        tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .thread_name("rayrust-infra")
            .enable_all()
            .build()
            .expect("failed to create dedicated infrastructure tokio runtime for rayrust")
    })
}

/// Block on a future using the persistent global runtime (or the secondary persistent isolated
/// runtime when invoked from an isolated local-mode callback chain, or the ambient multi-threaded
/// runtime via `block_in_place`).
///
/// Called by the `#[remote]` and `#[actor]` proc macros for `async fn` callbacks. Outside any
/// tokio context (all cluster worker threads and ordinary OS threads), polls on the persistent
/// primary runtime; on an isolated local-mode callback thread, polls on a separate persistent
/// multi-threaded runtime (`isolated_runtime`) so it cannot deadlock with a blocked caller worker
/// and never tears down background tasks or Tokio I/O resources retained by an `async fn new`
/// constructor.
///
/// # Panics
///
/// Panics when called directly on a `current_thread` tokio runtime thread or inside a
/// `tokio::task::LocalSet` on a multi-threaded runtime (Tokio forbids `block_in_place` in both
/// contexts). Macro-generated async callbacks avoid this path by isolating tokio invocations onto
/// a dedicated OS thread via [`crate::callback::invoke_callback`].
pub fn block_on_async<F>(future: F) -> F::Output
where
    F: std::future::Future,
{
    match tokio::runtime::Handle::try_current() {
        Err(_) => {
            struct ResetBlockOn(bool);
            impl Drop for ResetBlockOn {
                fn drop(&mut self) {
                    IN_CALLBACK_BLOCK_ON.with(|flag| flag.set(self.0));
                }
            }
            let prev = IN_CALLBACK_BLOCK_ON.with(|flag| flag.replace(true));
            let _reset = ResetBlockOn(prev);
            let run_future = || {
                // 驱动用户异步 future 期间暂停外部提交线程的阻塞许可标记，确保用户在
                // `tokio::join!(biased; ...)` 等并发分支内同步调用竞争锁时快速失败，
                // 绝不阻塞驱动该 future 的 `block_on` 线程。
                crate::callback::with_suspended_blocking_submission_context(|| {
                    if USE_ISOLATED_LOCAL_RT
                        .try_with(|flag| flag.get())
                        .unwrap_or(false)
                    {
                        isolated_runtime().block_on(future)
                    } else {
                        runtime().block_on(future)
                    }
                })
            };
            // 若外层 `run_callback_with` 已颁发覆盖到结果序列化与清理结束的长命令牌，本线程
            // 自动沿用该令牌；在回调外直接调用 `block_on_async` 时不伪造回调令牌，既不会让
            // 顶层本地 actor 调用误判为嵌套而绕过 `max_concurrency`，也不会在共享 hub 尚未就绪
            // 时提前触碰令牌分配。
            run_future()
        }
        Ok(handle) => match handle.runtime_flavor() {
            tokio::runtime::RuntimeFlavor::MultiThread => {
                crate::callback::with_suspended_blocking_submission_context(|| {
                    tokio::task::block_in_place(|| handle.block_on(future))
                })
            }
            _ => panic!(
                "rayrust::block_on_async cannot block directly on a current_thread tokio runtime; \
                 use a multi-threaded runtime or run the callback through rayrust::callback"
            ),
        },
    }
}
