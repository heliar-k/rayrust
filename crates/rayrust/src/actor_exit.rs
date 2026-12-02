//! `exit_actor()`: intentionally terminate the current actor.
//!
//! Ray implements intentional actor exit via an exception that must unwind out of task
//! execution: `AbstractRayRuntime::ExitActor` throws `RayIntentionalSystemExitException`
//! (`cpp/src/ray/runtime/abstract_ray_runtime.cc:275-281`), `GetExecuteResult` catches it
//! and turns it into `Status::IntentionalSystemExit`
//! (`cpp/src/ray/runtime/task/task_executor.cc:97-100`), and `ExecuteTask` returns that
//! status directly so CoreWorker stops the actor without applying `max_restarts`.
//!
//! Because a Rust frame cannot throw a C++ exception across the C ABI, [`exit_actor`] sets a
//! thread-local flag and returns. Macro callbacks inspect the flag through [`crate::callback`]
//! after user code returns and report `RAY_CALLBACK_INTENTIONAL_EXIT` or
//! `RAY_CALLBACK_EXIT_OUTSIDE_ACTOR`, letting the C trampoline throw the corresponding C++
//! exception once the Rust frame has exited. See `ray_callback_status_t` in
//! `crates/rayrust-sys/wrapper/ray_c.h`.
//!
//! ## Local mode
//!
//! Local mode ([`RayConfig::local`](crate::RayConfig::local)) has no CoreWorker and runs actor
//! methods directly inside the driver process, where `TaskExecutor::Invoke`'s generic
//! `catch (std::exception &)` would turn the exit exception into an ordinary error payload.
//! [`exit_actor`] therefore returns immediately as a documented no-op in local mode.

use std::cell::Cell;

thread_local! {
    /// 本次回调里调用过 [`exit_actor`]。线程局部：Ray 在一次方法调用里只用一个线程
    /// 执行用户代码，所以标志不会跨调用串台。
    static EXIT_REQUESTED: Cell<bool> = const { Cell::new(false) };
}

/// Intentionally terminate the currently executing actor.
///
/// In cluster mode, calling `exit_actor()` inside a `#[rayrust::actor]` method stops the actor
/// after the method returns without triggering `max_restarts` (Ray records
/// `Status::IntentionalSystemExit`). Calling it inside a `#[rayrust::remote]` task or an actor's
/// `new()` constructor fails that call with `RayException("exit_actor() can only be called from
/// inside an actor method")`; for a constructor, `actor_create` still returns a handle and the
/// first method call fails with [`RayError::Actor`](crate::RayError::Actor).
///
/// In local mode ([`RayConfig::local`](crate::RayConfig::local)), there is no CoreWorker to
/// handle intentional exit, so `exit_actor()` is a no-op across actor methods, remote tasks,
/// and actor constructors: methods return normally and the actor stays alive.
///
/// `exit_actor()` returns `()`: code following it inside the method still runs to completion,
/// and the method's return value is discarded on the cluster-mode exit path.
///
/// ## Thread restriction
///
/// The exit flag is thread-local and only takes effect when called on the thread running the
/// macro-generated callback. Calls made from spawned threads (`std::thread::spawn`) or from
/// tasks spawned onto the tokio pool (`tokio::spawn` / `spawn_blocking` inside an `async`
/// `#[remote]` function) are silently ignored.
///
/// # Example
///
/// ```no_run
/// struct Worker;
///
/// #[rayrust::actor]
/// impl Worker {
///     fn new() -> Self {
///         Worker
///     }
///     fn stop(&self) {
///         rayrust::exit_actor();
///     }
/// }
/// ```
pub fn exit_actor() {
    if crate::runtime::is_local_mode() {
        // 本地模式没有 actor 关闭路径，见模块文档的「本地模式」一节。
        return;
    }
    EXIT_REQUESTED.with(|flag| flag.set(true));
}

/// 清掉上一次回调留下的标志。宏生成的回调在调用用户代码之前调用它。
///
/// 这是回调机制的内部协议，不是公开 API：唯一调用方是 [`crate::callback::run_callback_with`]。
/// 标志只在回调结束时被读走，正常路径上本来就是 false；这里清一次是为了让「用户
/// 代码 panic 导致标志没被读走」这种情形不会把退出语义带进同一个线程上的下一次
/// 调用。
pub(crate) fn clear_exit_request() {
    EXIT_REQUESTED.with(|flag| flag.set(false));
}

/// 读走标志：返回 true 表示本次回调里调用过 [`exit_actor`]，同时把它清掉。
/// 宏生成的回调在用户代码返回之后调用它。内部协议，同 [`clear_exit_request`]。
pub(crate) fn take_exit_request() -> bool {
    EXIT_REQUESTED.with(|flag| flag.replace(false))
}
