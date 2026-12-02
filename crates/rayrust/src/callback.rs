//! Runtime support for Rust `extern "C"` callbacks: argument unpacking, deserialization,
//! actor state locking, and panic catching.
//!
//! This module centralizes the logic called by `#[remote]` and `#[actor]` generated callbacks:
//! - Return buffers are allocated with `libc::malloc` and paired with C's `std::free`,
//!   independent of Rust's `#[global_allocator]`.
//! - [`unpack_args`] and [`deserialize_arg`] turn null pointers, wrong argument counts, and
//!   decoding errors into `Err(String)`.
//! - [`into_actor_ptr`], [`with_actor_ref`], and [`with_actor_mut`] store default sync actor
//!   state in `Arc<std::sync::Mutex<T>>` (enforcing `T: Send + 'static`) under a non-reused
//!   runtime handle ID and serialize access.
//! - [`into_rw_actor_ptr`], [`with_actor_rw_read`], and [`with_actor_rw_write`] store concurrent
//!   sync actor state in `Arc<std::sync::RwLock<T>>` (enforcing `T: Send + Sync + 'static`).
//! - [`into_async_actor_ptr`], [`lock_async_actor`], [`with_async_actor_ref_sync`], and
//!   [`with_async_actor_mut_sync`] back exclusive async actors with `Arc<tokio::sync::Mutex<T>>`.
//! - [`into_async_rw_actor_ptr`], [`lock_async_actor_rw_read`], [`lock_async_actor_rw_write`],
//!   [`with_async_actor_rw_read_sync`], and [`with_async_actor_rw_write_sync`] back concurrent
//!   async actors with `Arc<tokio::sync::RwLock<T>>`.
//! - Every lookup validates the registered handle ID and its exact concrete state type via
//!   `Arc<dyn Any + Send + Sync>::downcast`, and holds an owning `Arc` for the duration of the
//!   callback so mismatched handles or concurrent shutdown teardown cannot trigger UB.
//! - [`invoke_callback`], [`run_task_callback`], [`run_factory_callback`],
//!   [`run_rw_factory_callback`], [`run_async_factory_callback`],
//!   [`run_async_rw_factory_callback`], and [`run_member_callback`] wrap execution and
//!   serialization in `catch_unwind` so panics never unwind across `extern "C"`, and isolate
//!   local-mode async callbacks away from ambient tokio executor threads.

use std::os::raw::{c_char, c_int};

use rayrust_sys::{RayBytes, RayCallbackResult};

/// 将字节切片拷入 C 标准库 `malloc` 分配的堆缓冲区，由 C 侧 `std::free` 释放。
///
/// 当 `bytes` 为空时直接返回 `(null, 0)`，不调用 `libc::malloc(0)`；分配失败时返回
/// `Err(())`，由调用方回退为无缓冲区的 `RAY_CALLBACK_ERROR`。
fn alloc_callback_bytes(bytes: &[u8]) -> Result<(*const c_char, usize), ()> {
    if bytes.is_empty() {
        return Ok((std::ptr::null(), 0));
    }
    let ptr = unsafe { libc::malloc(bytes.len()) as *mut u8 };
    if ptr.is_null() {
        return Err(());
    }
    unsafe {
        std::ptr::copy_nonoverlapping(bytes.as_ptr(), ptr, bytes.len());
    }
    Ok((ptr as *const c_char, bytes.len()))
}

fn ok_result(bytes: &[u8]) -> RayCallbackResult {
    match alloc_callback_bytes(bytes) {
        Ok((data, len)) => RayCallbackResult {
            status: rayrust_sys::RAY_CALLBACK_OK,
            data,
            len,
        },
        Err(()) => {
            // 分配失败时回调本身已经成功，但 C 侧只能看到「Rust callback failed
            // without an error message」，与「失败但消息为空」无法区分。先留一行
            // 可区分的诊断，不静默地改变语义。
            eprintln!(
                "[rayrust] callback result allocation failed ({} byte(s)); the callback \
                 itself succeeded, reporting RAY_CALLBACK_ERROR without a message",
                bytes.len()
            );
            RayCallbackResult {
                status: rayrust_sys::RAY_CALLBACK_ERROR,
                data: std::ptr::null(),
                len: 0,
            }
        }
    }
}

fn error_result(message: &str) -> RayCallbackResult {
    // 替换内部 NUL 字节，避免 C++ 侧 `std::exception::what()` 在首个 NUL 处截断。
    let sanitized = message.replace('\0', "\\0");
    match alloc_callback_bytes(sanitized.as_bytes()) {
        Ok((data, len)) => RayCallbackResult {
            status: rayrust_sys::RAY_CALLBACK_ERROR,
            data,
            len,
        },
        Err(()) => {
            // 错误文本自己分配失败时，至少把原文写到 stderr，不在 OOM 路径上丢掉它。
            eprintln!("[rayrust] {sanitized}");
            RayCallbackResult {
                status: rayrust_sys::RAY_CALLBACK_ERROR,
                data: std::ptr::null(),
                len: 0,
            }
        }
    }
}

/// Validate the argument array pointer, count, and element pointers, returning borrowed slices.
///
/// # Safety
///
/// When `arg_count > 0` and `args` is non-null, `args` must point to at least `arg_count` valid
/// `RayBytes` entries; every entry with `len > 0` and a non-null `data` pointer must point to at
/// least `len` readable bytes valid for `'a`.
pub unsafe fn unpack_args<'a>(
    args: *const RayBytes,
    arg_count: usize,
    expected: usize,
    context: &str,
) -> Result<Vec<&'a [u8]>, String> {
    if arg_count > 0 && args.is_null() {
        return Err(format!(
            "{context} received a null argument array pointer for {arg_count} argument(s)"
        ));
    }
    if arg_count != expected {
        return Err(format!(
            "{context} expected {expected} argument(s), got {arg_count}"
        ));
    }
    if arg_count == 0 {
        return Ok(Vec::new());
    }
    // 从裸指针构造引用要求对齐：调用方传进来的如果不是 `std::vector<ray_bytes_t>`
    // 的 data()（比如打包过的字节缓冲区），构造引用本身就是未定义行为。
    let align = std::mem::align_of::<RayBytes>();
    if (args as usize) % align != 0 {
        return Err(format!(
            "{context} received an argument array pointer {:#x} that is not aligned to {align} bytes",
            args as usize
        ));
    }
    let args_slice = std::slice::from_raw_parts(args, arg_count);
    let mut out = Vec::with_capacity(arg_count);
    for (i, entry) in args_slice.iter().enumerate() {
        if entry.len == 0 {
            out.push(&[][..]);
        } else if entry.data.is_null() {
            return Err(format!(
                "argument {i} of {context} has a null data pointer with length {}",
                entry.len
            ));
        } else {
            out.push(std::slice::from_raw_parts(
                entry.data as *const u8,
                entry.len,
            ));
        }
    }
    Ok(out)
}

/// Deserialize a single argument slice, attaching the argument index and call context on error.
pub fn deserialize_arg<T: serde::de::DeserializeOwned>(
    bytes: &[u8],
    index: usize,
    context: &str,
) -> Result<T, String> {
    crate::serialize::deserialize(bytes)
        .map_err(|e| format!("failed to deserialize argument {index} of {context}: {e}"))
}

type ErasedActorState = std::sync::Arc<dyn std::any::Any + Send + Sync>;

fn actor_states() -> &'static std::sync::Mutex<std::collections::HashMap<u64, ErasedActorState>> {
    static STATES: std::sync::OnceLock<
        std::sync::Mutex<std::collections::HashMap<u64, ErasedActorState>>,
    > = std::sync::OnceLock::new();
    STATES.get_or_init(|| std::sync::Mutex::new(std::collections::HashMap::new()))
}

/// 导出到 `cdylib` 动态符号表的进程内清理入口：由 `ray_run_actor_cleanup_hooks`
/// 通过 `dl_iterate_phdr` + `RTLD_NOLOAD` + `dlsym` 调用，脱离 Ray 任务派发通道。
#[doc(hidden)]
#[no_mangle]
pub extern "C" fn __rayrust_internal_release_all_actor_ptrs() {
    release_all_actor_ptrs();
}

/// 触发全进程所有已加载共享库（含 worker `.so`）以及当前主镜像的 actor 状态释放。
pub(crate) fn run_all_actor_cleanup_hooks() {
    unsafe {
        rayrust_sys::ray_run_actor_cleanup_hooks();
    }
    // 主可执行文件本身不在 `dl_iterate_phdr` 的非空共享库名中时，再保底清理一次本镜像（幂等）。
    release_all_actor_ptrs();
}

/// 将包装后的 actor 状态装入 `Arc<S>` 并分配全进程共享、单调递增、永不复用的非零 `u64` ID。
/// 分配器失败返回 0 或遇到已占用的 ID 时返回 `Err`，绝不覆盖存活状态。
fn try_register_actor_state<S: Send + Sync + 'static>(state: S) -> Result<u64, String> {
    let id = unsafe { rayrust_sys::ray_next_actor_state_id() };
    if id == 0 {
        return Err("failed to allocate a process-wide actor state ID".to_string());
    }
    let erased: ErasedActorState = std::sync::Arc::new(state);
    let mut map = actor_states()
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    match map.entry(id) {
        std::collections::hash_map::Entry::Vacant(slot) => {
            slot.insert(erased);
            Ok(id)
        }
        std::collections::hash_map::Entry::Occupied(_) => Err(format!(
            "allocated actor state ID {id:#x} is already occupied; refusing to overwrite live state"
        )),
    }
}

fn register_actor_state<S: Send + Sync + 'static>(state: S) -> u64 {
    try_register_actor_state(state).expect("failed to register actor state")
}

/// 按句柄 ID 与精确状态类型查找并克隆拥有所有权的 `Arc<S>`。
///
/// 句柄未登记、属于另一份链接的 worker `.so`、已释放或与期望锁/类型不匹配时均安全返回
/// `Err`，避免跨 actor 或跨动态库类型混淆与释放后复用（ABA）。
fn lookup_actor_state<S: Send + Sync + 'static>(
    actor_ptr: u64,
    context: &str,
) -> Result<std::sync::Arc<S>, String> {
    if actor_ptr == 0 {
        return Err(format!("actor handle is null (0) in {context}"));
    }
    let erased = {
        let map = actor_states()
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        map.get(&actor_ptr).cloned()
    };
    let Some(erased) = erased else {
        return Err(format!(
            "actor handle {actor_ptr:#x} is not registered or was already released in {context}"
        ));
    };
    erased.downcast::<S>().map_err(|_| {
        format!(
            "actor handle {actor_ptr:#x} has mismatched state type in {context}: \
             handle belongs to a different actor type or lock mode"
        )
    })
}

/// 将 actor 状态 `T` 包装在安全析构外壳中：无论最终是谁销毁最后一个强引用
/// （`release_actor_ptr`、`release_all_actor_ptrs`、还是回调 panic 展开期间的 `Arc`/
/// `Owned*Guard` 释放），`T::drop` 的 panic 及其载荷析构的二次 panic 都严格隔离在内部，
/// 彻底杜绝双重展开导致进程终止。
struct SafeDropActor<T>(Option<T>);

impl<T> SafeDropActor<T> {
    fn new(value: T) -> Self {
        Self(Some(value))
    }
}

impl<T> std::ops::Deref for SafeDropActor<T> {
    type Target = T;

    fn deref(&self) -> &Self::Target {
        self.0
            .as_ref()
            .expect("SafeDropActor accessed before drop")
    }
}

impl<T> std::ops::DerefMut for SafeDropActor<T> {
    fn deref_mut(&mut self) -> &mut Self::Target {
        self.0
            .as_mut()
            .expect("SafeDropActor accessed before drop")
    }
}

impl<T> Drop for SafeDropActor<T> {
    fn drop(&mut self) {
        let Some(inner) = self.0.take() else {
            return;
        };
        if let Err(payload) = std::panic::catch_unwind(std::panic::AssertUnwindSafe(move || {
            drop(inner);
        })) {
            // 先在二层 catch_unwind 中释放主 panic 载荷，防止其自身 Drop 再次 panic
            // 引发双重展开导致进程终止。
            if let Err(secondary) =
                std::panic::catch_unwind(std::panic::AssertUnwindSafe(move || {
                    drop(payload);
                }))
            {
                std::mem::forget(secondary);
            }
            if let Err(log_panic) =
                std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                    eprintln!(
                        "[rayrust] panic while dropping actor state; that actor's state \
                         may be only partially dropped"
                    );
                }))
            {
                std::mem::forget(log_panic);
            }
        }
    }
}

/// Store a newly constructed actor instance in `Arc<std::sync::Mutex<T>>` and return its
/// opaque non-reused `u64` state handle.
///
/// The `T: Send + 'static` bound rejects `!Send` types at compile time. The state is registered
/// so [`release_actor_ptr`] and [`release_all_actor_ptrs`] can remove it from the registry and
/// drop `T` once all in-flight callbacks finish.
pub fn into_actor_ptr<T: Send + 'static>(instance: T) -> u64 {
    register_actor_state(std::sync::Mutex::new(SafeDropActor::new(instance)))
}

/// Store a newly constructed concurrent sync actor instance in `Arc<std::sync::RwLock<T>>` and
/// return its opaque non-reused `u64` state handle.
///
/// The `T: Send + Sync + 'static` bound allows concurrent `&self` methods to run in parallel
/// under a shared read lock. The state is registered for cleanup by [`release_actor_ptr`] and
/// [`release_all_actor_ptrs`].
pub fn into_rw_actor_ptr<T: Send + Sync + 'static>(instance: T) -> u64 {
    register_actor_state(std::sync::RwLock::new(SafeDropActor::new(instance)))
}

/// Store a newly constructed async actor instance in `Arc<tokio::sync::Mutex<T>>` and return its
/// opaque non-reused `u64` state handle.
///
/// Used when an `#[rayrust::actor]` block defines at least one `async fn` instance method.
/// The state is registered for cleanup by [`release_actor_ptr`] and [`release_all_actor_ptrs`].
pub fn into_async_actor_ptr<T: Send + 'static>(instance: T) -> u64 {
    register_actor_state(tokio::sync::Mutex::new(SafeDropActor::new(instance)))
}

/// Store a newly constructed concurrent async actor instance in `Arc<tokio::sync::RwLock<T>>`
/// and return its opaque non-reused `u64` state handle.
///
/// Used when an `#[rayrust::actor(concurrent)]` block defines at least one `async fn` instance
/// method. The state is registered for cleanup by [`release_actor_ptr`] and
/// [`release_all_actor_ptrs`].
pub fn into_async_rw_actor_ptr<T: Send + Sync + 'static>(instance: T) -> u64 {
    register_actor_state(tokio::sync::RwLock::new(SafeDropActor::new(instance)))
}

/// 执行一个 actor 状态 `Arc` 的释放。
///
/// `T::drop` 里 panic 不能向外拍：`release_all_actor_ptrs` 在一个循环里跑，一次 panic
/// 会让剩下的 actor 状态永久泄漏（登记项已经被 drain 走了）。析构路径本身也不该
/// 把 panic 传给调用方。
fn drop_erased_actor_state(state: ErasedActorState, id: u64) {
    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(move || {
        drop(state);
    }));
    if let Err(payload) = result {
        // 先安全释放主 panic 载荷，防止其自身 Drop 再次 panic 触发双重展开导致进程终止。
        if let Err(secondary) = std::panic::catch_unwind(std::panic::AssertUnwindSafe(move || {
            drop(payload);
        })) {
            std::mem::forget(secondary);
        }
        // eprintln 在 stderr 写失败时自己 panic；诊断路径不能再引入一个能穿出
        // 析构路径的 panic，包一层并 forget 任何二次载荷。
        if let Err(log_panic) = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            eprintln!(
                "[rayrust] panic while dropping actor state handle {id:#x}; that actor's state \
                 may be only partially dropped"
            );
        })) {
            std::mem::forget(log_panic);
        }
    }
}

/// Remove an actor state handle created by [`into_actor_ptr`], [`into_rw_actor_ptr`],
/// [`into_async_actor_ptr`], or [`into_async_rw_actor_ptr`] from the registry, returning whether
/// an entry was removed.
///
/// Repeated calls are safe: the first call removes the registry entry and subsequent calls are
/// no-ops. If any callback is still executing with an owning `Arc` clone for this handle, `T`
/// stays alive until that callback finishes and drops its clone.
pub fn release_actor_ptr(actor_ptr: u64) -> bool {
    let removed = {
        let mut map = actor_states()
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        map.remove(&actor_ptr)
    };
    match removed {
        Some(state) => {
            drop_erased_actor_state(state, actor_ptr);
            true
        }
        None => false,
    }
}

/// Remove every actor state handle still registered in this process.
///
/// Invoked during `Ray` runtime shutdown so `T::drop` runs deterministically even when Ray does
/// not provide an actor destructor callback. Because callbacks hold owning `Arc` clones while
/// running, calling this concurrently with an in-flight callback cannot cause use-after-free:
/// live callbacks finish safely and drop `T` when their last reference is released.
pub fn release_all_actor_ptrs() {
    let entries: Vec<(u64, ErasedActorState)> = {
        let mut map = actor_states()
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        map.drain().collect()
    };
    for (id, state) in entries {
        drop_erased_actor_state(state, id);
    }
}

/// 携带每个持锁实例存活令牌的快照：每个条目存 `(actor_id, token_id)`（纯 POD `u64`，
/// 存储在跨主程序与所有 worker `.so` 共享的 `ProcessContextHub` 中）。当原 `HeldActor`
/// 释放锁后 `token_id` 立即在共享表中注销，延迟轮询的 future 不会被误判为重入。
pub(crate) type HeldActorSnapshot = Vec<(u64, u64)>;

fn unpack_held_actor_bytes(mut raw: rayrust_sys::RayBytes) -> HeldActorSnapshot {
    if raw.data.is_null() || raw.len == 0 {
        return Vec::new();
    }
    let entry_size = std::mem::size_of::<rayrust_sys::RayHeldActorEntry>();
    let count = raw.len / entry_size;
    let mut out = Vec::with_capacity(count);
    unsafe {
        let mut cursor = raw.data as *const u8;
        for _ in 0..count {
            let entry = std::ptr::read_unaligned(cursor as *const rayrust_sys::RayHeldActorEntry);
            out.push((entry.actor_id, entry.token_id));
            cursor = cursor.add(entry_size);
        }
        rayrust_sys::ray_free_bytes(&mut raw);
    }
    out
}

fn swap_held_actors_raw(snapshot: &[(u64, u64)], merge: bool) -> HeldActorSnapshot {
    let entries: Vec<rayrust_sys::RayHeldActorEntry> = snapshot
        .iter()
        .map(|&(actor_id, token_id)| rayrust_sys::RayHeldActorEntry { actor_id, token_id })
        .collect();
    let ptr = if entries.is_empty() {
        std::ptr::null()
    } else {
        entries.as_ptr()
    };
    let raw = unsafe { rayrust_sys::ray_ctx_held_actor_swap(ptr, entries.len(), merge) };
    unpack_held_actor_bytes(raw)
}

// `PhantomData<*const ()>` 让 `HeldActor` 及所有包含它的守卫类型自动满足 `!Send + !Sync`，
// 保证持锁条目一定在加锁的同一条 OS 线程上被移除。
struct HeldActor {
    actor_ptr: u64,
    token: crate::async_runtime::LiveToken,
    _not_send_sync: std::marker::PhantomData<*const ()>,
}

impl Drop for HeldActor {
    fn drop(&mut self) {
        unsafe {
            rayrust_sys::ray_ctx_held_actor_pop(self.actor_ptr, self.token.id());
        }
    }
}

fn hold_actor(actor_ptr: u64, context: &str) -> Result<HeldActor, String> {
    let token = crate::async_runtime::LiveToken::new();
    let reentered = unsafe { rayrust_sys::ray_ctx_held_actor_try_push(actor_ptr, token.id()) };
    if reentered {
        return Err(format!(
            "actor {actor_ptr:#x} is already being called on this thread in {context}: \
             actor methods are not reentrant (the state lock is non-reentrant and would \
             deadlock)"
        ));
    }
    Ok(HeldActor {
        actor_ptr,
        token,
        _not_send_sync: std::marker::PhantomData,
    })
}

/// 拍下当前 OS 线程上仍然存活的跨动态库共享 `HELD_ACTORS` 快照。
pub(crate) fn snapshot_held_actors() -> HeldActorSnapshot {
    let raw = unsafe { rayrust_sys::ray_ctx_held_actor_snapshot() };
    unpack_held_actor_bytes(raw)
}

/// 判定快照中是否仍存在尚未释放的活跃 actor 锁令牌。
pub(crate) fn has_live_held_actors(snapshot: &HeldActorSnapshot) -> bool {
    snapshot
        .iter()
        .any(|&(_, tok)| unsafe { rayrust_sys::ray_ctx_is_token_live(tok) })
}

/// 将 `extra` 中仍存活的锁令牌按 `(actor_id, token_id)` 在均摊 $O(|dst| + |extra|)$
/// 时间内去重合并进 `dst`，同时剔除已失效条目，避免多层嵌套调用链快照翻倍或二次方扫描。
pub(crate) fn merge_held_actors(dst: &mut HeldActorSnapshot, extra: HeldActorSnapshot) {
    let mut seen = std::collections::HashSet::with_capacity(dst.len() + extra.len());
    dst.retain(|&(id, tok)| {
        (unsafe { rayrust_sys::ray_ctx_is_token_live(tok) }) && seen.insert((id, tok))
    });
    for (id, tok) in extra {
        if unsafe { rayrust_sys::ray_ctx_is_token_live(tok) } && seen.insert((id, tok)) {
            dst.push((id, tok));
        }
    }
}

/// 在当前 OS 线程上临时合并安装调用方传来的 `HELD_ACTORS` 快照，退出时恢复原集合。
struct RestoredHeldActors {
    previous: HeldActorSnapshot,
}

impl RestoredHeldActors {
    fn install(snapshot: HeldActorSnapshot) -> Self {
        let previous = swap_held_actors_raw(&snapshot, true);
        RestoredHeldActors { previous }
    }
}

impl Drop for RestoredHeldActors {
    fn drop(&mut self) {
        let prev = std::mem::take(&mut self.previous);
        let _ = swap_held_actors_raw(&prev, false);
    }
}

/// 在跨动态库共享的 `ProcessContextHub` 中为当前 OS 线程置入阻塞上下文计数（离开时恢复），
/// 使 `rayrust::with_blocking_context` 与本地异步提交线程的阻塞许可在主程序与 worker `.so`
/// 之间完全共享。
pub(crate) fn with_blocking_submission_context<R>(f: impl FnOnce() -> R) -> R {
    struct Reset(u32);
    impl Drop for Reset {
        fn drop(&mut self) {
            unsafe {
                rayrust_sys::ray_ctx_blocking_depth_swap(self.0);
            }
        }
    }
    let cur = unsafe { rayrust_sys::ray_ctx_blocking_depth_get() };
    let prev = unsafe { rayrust_sys::ray_ctx_blocking_depth_swap(cur.saturating_add(1)) };
    let _reset = Reset(prev);
    f()
}

/// 在 `block_on_async` 驱动用户异步回调 future 期间临时暂停当前 OS 线程的阻塞上下文标记
/// （恢复为 0），防止异步回调体中 `tokio::join!(biased; ...)` 某分支因继承提交线程的阻塞
/// 标记而在竞争 actor 锁上阻塞驱动线程导致死锁；future 结束或 unwind 时恢复原深度。
pub(crate) fn with_suspended_blocking_submission_context<R>(f: impl FnOnce() -> R) -> R {
    struct Reset(u32);
    impl Drop for Reset {
        fn drop(&mut self) {
            unsafe {
                rayrust_sys::ray_ctx_blocking_depth_swap(self.0);
            }
        }
    }
    let prev = unsafe { rayrust_sys::ray_ctx_blocking_depth_swap(0) };
    let _reset = Reset(prev);
    f()
}

pub(crate) fn is_in_blocking_submission() -> bool {
    unsafe { rayrust_sys::ray_ctx_blocking_depth_get() > 0 }
}

/// 判断当前 OS 线程是否处于任一 Tokio 执行器线程（含驱动进程通过同步本地调用内联进入
/// worker `.so` 的跨动态库执行器线程）且未被标记为离线阻塞上下文。
pub(crate) fn is_on_tokio_executor_thread() -> bool {
    !is_in_blocking_submission()
        && (tokio::runtime::Handle::try_current().is_ok()
            || unsafe { rayrust_sys::ray_ctx_is_on_tokio_executor() })
}

/// Run a synchronous closure with an explicit blocking-thread marker so local-mode synchronous
/// actor calls made from `tokio::task::spawn_blocking` (or another thread off the Tokio executor
/// loop) may block waiting for unready `ObjectRef` arguments, actor concurrency permits, or
/// contended actor locks.
///
/// Tokio enters its runtime context on `spawn_blocking` worker threads, making them
/// indistinguishable from executor threads via `Handle::try_current()` alone. Wrap synchronous
/// `rayrust` calls inside `tokio::task::spawn_blocking` with `with_blocking_context`; never call
/// this on a Tokio executor worker thread (`current_thread`, `LocalSet`, or `multi_thread`
/// async task poll), as blocking an executor thread can prevent the task that would release the
/// wait from running.
pub fn with_blocking_context<R>(f: impl FnOnce() -> R) -> R {
    with_blocking_submission_context(f)
}

/// 在新建的专属 OS 线程启动之初安装继承的弱锁快照：存入由 `pthread_key_t` 清理的
/// 跨动态库共享线程表（在所有 C++/Rust 用户 TLS 析构器之后才释放），确保用户 TLS
/// 析构器内回调用祖先持锁 actor 仍被准确识别为重入；原守卫释放后令牌立即失效。
pub(crate) fn install_inherited_held_actors(snapshot: HeldActorSnapshot) {
    install_fallback_thread_exit_cleanup();
    if has_live_held_actors(&snapshot) {
        let _ = swap_held_actors_raw(&snapshot, true);
    }
}

/// 在目标线程（如 `spawn_blocking` 复用线程）上带着调用方的活跃 `HELD_ACTORS` 重入集合执行 `f`。
pub(crate) fn with_restored_held_actors<R>(
    snapshot: HeldActorSnapshot,
    f: impl FnOnce() -> R,
) -> R {
    if !has_live_held_actors(&snapshot) {
        return f();
    }
    let _guard = RestoredHeldActors::install(snapshot);
    f()
}

/// 包装子任务返回值：若调用方 detach 了句柄或在 `.await` 取值前丢弃句柄，Tokio 销毁
/// 返回值时仍在完整的继承 `held_actors` + `callback_tokens` 上下文内执行 `T::drop`，
/// 防止返回值的自定义析构器同步回调用已加锁的父 actor 发生死锁。
struct ContextGuardedOutput<T> {
    value: Option<T>,
    held_actors: HeldActorSnapshot,
    callback_tokens: crate::runtime::CallbackTokenSnapshot,
}

impl<T> ContextGuardedOutput<T> {
    fn into_inner(mut self) -> T {
        self.value
            .take()
            .expect("ContextGuardedOutput value already taken")
    }
}

impl<T> Drop for ContextGuardedOutput<T> {
    fn drop(&mut self) {
        let Some(val) = self.value.take() else {
            return;
        };
        let snapshot = std::mem::take(&mut self.held_actors);
        let cb_tokens = std::mem::take(&mut self.callback_tokens);
        crate::runtime::with_inherited_thread_tokens(cb_tokens, || {
            with_restored_held_actors(snapshot, move || {
                drop(val);
            })
        });
    }
}

/// Join handle returned by [`spawn_in_actor_context`].
///
/// Behaves like [`tokio::task::JoinHandle`]: awaiting it resolves to
/// `Result<T, tokio::task::JoinError>`, and detaching or dropping the handle ensures that even
/// when Tokio drops the completed task's return value `T`, `T::drop` still runs with the
/// inherited local-mode actor reentrancy and callback context restored.
pub struct ActorContextJoinHandle<T> {
    inner: tokio::task::JoinHandle<ContextGuardedOutput<T>>,
}

impl<T> std::fmt::Debug for ActorContextJoinHandle<T> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ActorContextJoinHandle")
            .field("id", &self.inner.id())
            .field("finished", &self.inner.is_finished())
            .finish()
    }
}

impl<T> ActorContextJoinHandle<T> {
    /// Abort the spawned task.
    pub fn abort(&self) {
        self.inner.abort();
    }

    /// Return `true` if the spawned task has finished.
    pub fn is_finished(&self) -> bool {
        self.inner.is_finished()
    }

    /// Return the underlying Tokio task ID.
    pub fn id(&self) -> tokio::task::Id {
        self.inner.id()
    }
}

impl<T> std::future::Future for ActorContextJoinHandle<T> {
    type Output = Result<T, tokio::task::JoinError>;

    fn poll(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Self::Output> {
        std::pin::Pin::new(&mut self.inner)
            .poll(cx)
            .map(|res| res.map(ContextGuardedOutput::into_inner))
    }
}

struct ActorContextFuture<F> {
    future: Option<std::pin::Pin<Box<F>>>,
    held_actors: HeldActorSnapshot,
    callback_tokens: crate::runtime::CallbackTokenSnapshot,
}

impl<F> Drop for ActorContextFuture<F> {
    fn drop(&mut self) {
        let Some(fut) = self.future.take() else {
            return;
        };
        // Tokio 在 abort/cancel 时可能在 `poll` 之外析构 future：在恢复同一份继承上下文
        // 内显式析构内层 future，保证其自定义 `Drop` 内的同步回调用同样能识别祖先锁与
        // 父回调令牌，避免与等待 abort 完成的父 actor 死锁。
        let snapshot = std::mem::take(&mut self.held_actors);
        let cb_tokens = std::mem::take(&mut self.callback_tokens);
        crate::runtime::with_inherited_thread_tokens(cb_tokens, || {
            with_restored_held_actors(snapshot, move || {
                drop(fut);
            })
        });
    }
}

impl<F: std::future::Future> std::future::Future for ActorContextFuture<F> {
    type Output = ContextGuardedOutput<F::Output>;

    fn poll(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Self::Output> {
        // 每次 poll 期间安装仍存活的祖先锁快照与全部父回调/许可存活令牌：前者用于检测
        // 子任务内构造的自调用重入，后者用于识别无 actor 锁的关联函数/远程任务/TLS 清理
        // 子任务的嵌套提交，两者均随原守卫或父回调结束自动失效。
        self.held_actors
            .retain(|&(_, tok)| unsafe { rayrust_sys::ray_ctx_is_token_live(tok) });
        self.callback_tokens
            .retain(|&tok| unsafe { rayrust_sys::ray_ctx_is_token_live(tok) });
        let snapshot = self.held_actors.clone();
        let cb_tokens = self.callback_tokens.clone();
        let fut = self
            .future
            .as_mut()
            .expect("ActorContextFuture polled after drop")
            .as_mut();
        match crate::runtime::with_inherited_thread_tokens(cb_tokens, || {
            with_restored_held_actors(snapshot, || fut.poll(cx))
        }) {
            std::task::Poll::Pending => std::task::Poll::Pending,
            std::task::Poll::Ready(out) => std::task::Poll::Ready(ContextGuardedOutput {
                value: Some(out),
                held_actors: self.held_actors.clone(),
                callback_tokens: self.callback_tokens.clone(),
            }),
        }
    }
}

/// Spawn a Tokio task that preserves the calling callback's live actor reentrancy and nested
/// submission context.
///
/// Inside an `async fn` `#[rayrust::actor]` method (or associated function / `#[rayrust::remote]`
/// task) running in local mode, spawning work with raw `tokio::spawn(async move { ... })` starts
/// the child task without the parent callback's thread-local context. Use
/// `spawn_in_actor_context` when a spawned subtask may construct and await generated calls:
/// live actor lock tokens and the parent callback liveness token are propagated across polls,
/// future cancellation/drop, and detached return-value destruction, and expire automatically as
/// soon as the parent guard or callback returns.
pub fn spawn_in_actor_context<F>(future: F) -> ActorContextJoinHandle<F::Output>
where
    F: std::future::Future + Send + 'static,
    F::Output: Send + 'static,
{
    let held_actors = snapshot_held_actors();
    let callback_tokens = crate::runtime::snapshot_effective_callback_tokens();
    ActorContextJoinHandle {
        inner: tokio::spawn(ActorContextFuture {
            future: Some(Box::pin(future)),
            held_actors,
            callback_tokens,
        }),
    }
}

/// 在非 tokio 线程或阻塞提交线程上同步持有 `Arc<tokio::sync::Mutex<T>>` 锁并执行 `f`；
/// 在任何 Tokio 执行器线程（`MultiThread`、`CurrentThread` 或 `LocalSet`）上只尝试非阻塞
/// `try_lock`，发生竞争时立即快速失败并引导改用生成的异步调用器，既不调用 `block_in_place`
/// （避免 `LocalSet` + `panic = "abort"` 中止进程），也不在满载阻塞池上阻塞执行器 worker。
fn with_tokio_mutex_sync<T: Send + 'static, R>(
    mutex: &std::sync::Arc<tokio::sync::Mutex<T>>,
    context: &str,
    f: impl FnOnce(&mut T) -> R,
) -> Result<R, String> {
    if is_on_tokio_executor_thread() {
        return match mutex.try_lock() {
            Ok(mut guard) => Ok(f(&mut *guard)),
            Err(_) => Err(format!(
                "synchronous actor method {context} on an async actor cannot block on a \
                 contended lock from a tokio executor thread; use the generated async \
                 method caller, or wrap calls made inside tokio::task::spawn_blocking with \
                 rayrust::with_blocking_context"
            )),
        };
    }
    match tokio::runtime::Handle::try_current() {
        Err(_) => {
            let mut guard = mutex.blocking_lock();
            Ok(f(&mut *guard))
        }
        Ok(_) => {
            if let Ok(mut guard) = mutex.try_lock() {
                return Ok(f(&mut *guard));
            }
            let m = std::sync::Arc::clone(mutex);
            let mut guard = std::thread::scope(|s| {
                let spawned = std::thread::Builder::new()
                    .spawn_scoped(s, move || m.blocking_lock_owned());
                match spawned {
                    Ok(jh) => jh.join().map_err(|_| {
                        format!("helper thread panicked acquiring lock for {context}")
                    }),
                    Err(io_err) => Err(format!(
                        "failed to spawn helper thread acquiring lock for {context}: {io_err}"
                    )),
                }
            })?;
            Ok(f(&mut *guard))
        }
    }
}

/// 在非 tokio 线程或阻塞提交线程上同步持有 `Arc<tokio::sync::RwLock<T>>` 读锁并执行 `f`；
/// 策略同 `with_tokio_mutex_sync`。
fn with_tokio_rw_read_sync<T: Send + Sync + 'static, R>(
    rwlock: &std::sync::Arc<tokio::sync::RwLock<T>>,
    context: &str,
    f: impl FnOnce(&T) -> R,
) -> Result<R, String> {
    if is_on_tokio_executor_thread() {
        return match rwlock.try_read() {
            Ok(guard) => Ok(f(&*guard)),
            Err(_) => Err(format!(
                "synchronous actor method {context} on an async actor cannot block on a \
                 contended read lock from a tokio executor thread; use the generated async \
                 method caller, or wrap calls made inside tokio::task::spawn_blocking with \
                 rayrust::with_blocking_context"
            )),
        };
    }
    match tokio::runtime::Handle::try_current() {
        Err(_) => {
            let guard = rwlock.blocking_read();
            Ok(f(&*guard))
        }
        Ok(_) => {
            if let Ok(guard) = rwlock.try_read() {
                return Ok(f(&*guard));
            }
            let rw = std::sync::Arc::clone(rwlock);
            let guard = std::thread::scope(|s| {
                let spawned = std::thread::Builder::new().spawn_scoped(s, move || {
                    let rt = tokio::runtime::Builder::new_current_thread()
                        .build()
                        .map_err(|e| {
                            format!(
                                "failed to create helper runtime for rwlock read in {context}: {e}"
                            )
                        })?;
                    Ok(rt.block_on(rw.read_owned()))
                });
                match spawned {
                    Ok(jh) => jh.join().map_err(|_| {
                        format!("helper thread panicked acquiring read lock for {context}")
                    })?,
                    Err(io_err) => Err(format!(
                        "failed to spawn helper thread acquiring read lock for {context}: {io_err}"
                    )),
                }
            })?;
            Ok(f(&*guard))
        }
    }
}

/// 在非 tokio 线程或阻塞提交线程上同步持有 `Arc<tokio::sync::RwLock<T>>` 写锁并执行 `f`；
/// 策略同 `with_tokio_mutex_sync`。
fn with_tokio_rw_write_sync<T: Send + Sync + 'static, R>(
    rwlock: &std::sync::Arc<tokio::sync::RwLock<T>>,
    context: &str,
    f: impl FnOnce(&mut T) -> R,
) -> Result<R, String> {
    if is_on_tokio_executor_thread() {
        return match rwlock.try_write() {
            Ok(mut guard) => Ok(f(&mut *guard)),
            Err(_) => Err(format!(
                "synchronous actor method {context} on an async actor cannot block on a \
                 contended write lock from a tokio executor thread; use the generated async \
                 method caller, or wrap calls made inside tokio::task::spawn_blocking with \
                 rayrust::with_blocking_context"
            )),
        };
    }
    match tokio::runtime::Handle::try_current() {
        Err(_) => {
            let mut guard = rwlock.blocking_write();
            Ok(f(&mut *guard))
        }
        Ok(_) => {
            if let Ok(mut guard) = rwlock.try_write() {
                return Ok(f(&mut *guard));
            }
            let rw = std::sync::Arc::clone(rwlock);
            let mut guard = std::thread::scope(|s| {
                let spawned = std::thread::Builder::new().spawn_scoped(s, move || {
                    let rt = tokio::runtime::Builder::new_current_thread()
                        .build()
                        .map_err(|e| {
                            format!(
                                "failed to create helper runtime for rwlock write in {context}: {e}"
                            )
                        })?;
                    Ok(rt.block_on(rw.write_owned()))
                });
                match spawned {
                    Ok(jh) => jh.join().map_err(|_| {
                        format!("helper thread panicked acquiring write lock for {context}")
                    })?,
                    Err(io_err) => Err(format!(
                        "failed to spawn helper thread acquiring write lock for {context}: {io_err}"
                    )),
                }
            })?;
            Ok(f(&mut *guard))
        }
    }
}

fn lock_std_mutex<'a, T>(
    mutex: &'a std::sync::Mutex<SafeDropActor<T>>,
    context: &str,
) -> Result<std::sync::MutexGuard<'a, SafeDropActor<T>>, String> {
    if is_on_tokio_executor_thread() {
        match mutex.try_lock() {
            Ok(guard) => Ok(guard),
            Err(std::sync::TryLockError::Poisoned(poisoned)) => {
                eprintln!(
                    "[rayrust] recovering actor state mutex poisoned by an earlier panic in {context}"
                );
                Ok(poisoned.into_inner())
            }
            Err(std::sync::TryLockError::WouldBlock) => Err(format!(
                "synchronous actor method {context} cannot block on a contended actor mutex from \
                 a tokio executor thread; use the generated async method caller, or wrap calls \
                 made inside tokio::task::spawn_blocking with rayrust::with_blocking_context"
            )),
        }
    } else {
        Ok(match mutex.lock() {
            Ok(guard) => guard,
            Err(poisoned) => {
                // 上一次调用在持锁期间 panic。`T` 可能处于不一致状态，但永久拒掉这个
                // actor 的每一次调用比恢复更糟：Ray 侧看到的是一个永远失败的 actor，
                // 而重启策略依赖「失败」这个信号。恢复锁并把这件事写出来。
                eprintln!(
                    "[rayrust] recovering actor state mutex poisoned by an earlier panic in {context}"
                );
                poisoned.into_inner()
            }
        })
    }
}

fn read_std_rwlock<'a, T>(
    rwlock: &'a std::sync::RwLock<SafeDropActor<T>>,
    context: &str,
) -> Result<std::sync::RwLockReadGuard<'a, SafeDropActor<T>>, String> {
    if is_on_tokio_executor_thread() {
        match rwlock.try_read() {
            Ok(guard) => Ok(guard),
            Err(std::sync::TryLockError::Poisoned(poisoned)) => {
                eprintln!(
                    "[rayrust] recovering actor state rwlock poisoned by an earlier panic in {context}"
                );
                Ok(poisoned.into_inner())
            }
            Err(std::sync::TryLockError::WouldBlock) => Err(format!(
                "synchronous actor method {context} cannot block on a contended actor read lock \
                 from a tokio executor thread; use the generated async method caller, or wrap \
                 calls made inside tokio::task::spawn_blocking with rayrust::with_blocking_context"
            )),
        }
    } else {
        Ok(match rwlock.read() {
            Ok(guard) => guard,
            Err(poisoned) => {
                eprintln!(
                    "[rayrust] recovering actor state rwlock poisoned by an earlier panic in {context}"
                );
                poisoned.into_inner()
            }
        })
    }
}

fn write_std_rwlock<'a, T>(
    rwlock: &'a std::sync::RwLock<SafeDropActor<T>>,
    context: &str,
) -> Result<std::sync::RwLockWriteGuard<'a, SafeDropActor<T>>, String> {
    if is_on_tokio_executor_thread() {
        match rwlock.try_write() {
            Ok(guard) => Ok(guard),
            Err(std::sync::TryLockError::Poisoned(poisoned)) => {
                eprintln!(
                    "[rayrust] recovering actor state rwlock poisoned by an earlier panic in {context}"
                );
                Ok(poisoned.into_inner())
            }
            Err(std::sync::TryLockError::WouldBlock) => Err(format!(
                "synchronous actor method {context} cannot block on a contended actor write lock \
                 from a tokio executor thread; use the generated async method caller, or wrap \
                 calls made inside tokio::task::spawn_blocking with rayrust::with_blocking_context"
            )),
        }
    } else {
        Ok(match rwlock.write() {
            Ok(guard) => guard,
            Err(poisoned) => {
                eprintln!(
                    "[rayrust] recovering actor state rwlock poisoned by an earlier panic in {context}"
                );
                poisoned.into_inner()
            }
        })
    }
}

/// Lock the actor mutex, borrow the instance as `&T`, and run `f`, releasing the lock as soon as
/// `f` returns.
///
/// Validates the registered state handle ID and concrete type `T` before locking. Re-entering
/// the same actor on the same thread returns `Err` instead of deadlocking (for example under
/// local-mode synchronous calls). Cross-thread cycles remain the caller's responsibility. A
/// mutex poisoned by an earlier panic is recovered via `into_inner()` with a diagnostic on
/// stderr so subsequent calls can proceed.
pub fn with_actor_ref<T: Send + 'static, R>(
    actor_ptr: u64,
    context: &str,
    f: impl FnOnce(&T) -> R,
) -> Result<R, String> {
    let mutex = lookup_actor_state::<std::sync::Mutex<SafeDropActor<T>>>(actor_ptr, context)?;
    let _held = hold_actor(actor_ptr, context)?;
    let guard = lock_std_mutex(&mutex, context)?;
    Ok(f(&**guard))
}

/// Lock the actor mutex, borrow the instance as `&mut T`, and run `f`, releasing the lock as
/// soon as `f` returns.
///
/// Handle/type validation, same-thread reentrancy rejection, and poisoned mutex recovery match
/// [`with_actor_ref`].
pub fn with_actor_mut<T: Send + 'static, R>(
    actor_ptr: u64,
    context: &str,
    f: impl FnOnce(&mut T) -> R,
) -> Result<R, String> {
    let mutex = lookup_actor_state::<std::sync::Mutex<SafeDropActor<T>>>(actor_ptr, context)?;
    let _held = hold_actor(actor_ptr, context)?;
    let mut guard = lock_std_mutex(&mutex, context)?;
    Ok(f(&mut **guard))
}

/// Acquire a shared read lock on a concurrent actor's `std::sync::RwLock<T>`, borrow the
/// instance as `&T`, and run `f`.
///
/// Validates the registered state handle ID and concrete type `T` before locking. Multiple
/// threads may execute `&self` methods simultaneously. Same-thread reentrancy returns `Err`,
/// and a lock poisoned by an earlier panic is recovered via `into_inner()` with a diagnostic on
/// stderr.
pub fn with_actor_rw_read<T: Send + Sync + 'static, R>(
    actor_ptr: u64,
    context: &str,
    f: impl FnOnce(&T) -> R,
) -> Result<R, String> {
    let rwlock = lookup_actor_state::<std::sync::RwLock<SafeDropActor<T>>>(actor_ptr, context)?;
    let _held = hold_actor(actor_ptr, context)?;
    let guard = read_std_rwlock(&rwlock, context)?;
    Ok(f(&**guard))
}

/// Acquire an exclusive write lock on a concurrent actor's `std::sync::RwLock<T>`, borrow the
/// instance as `&mut T`, and run `f`.
///
/// Handle/type validation, same-thread reentrancy rejection, and poisoned lock recovery match
/// [`with_actor_rw_read`].
pub fn with_actor_rw_write<T: Send + Sync + 'static, R>(
    actor_ptr: u64,
    context: &str,
    f: impl FnOnce(&mut T) -> R,
) -> Result<R, String> {
    let rwlock = lookup_actor_state::<std::sync::RwLock<SafeDropActor<T>>>(actor_ptr, context)?;
    let _held = hold_actor(actor_ptr, context)?;
    let mut guard = write_std_rwlock(&rwlock, context)?;
    Ok(f(&mut **guard))
}

/// Exclusive async lock guard for an actor backed by `Arc<tokio::sync::Mutex<T>>`.
///
/// Owns the underlying mutex guard (keeping the `Arc` alive even if the handle is removed from
/// the registry concurrently) and drops the guard before releasing the thread-local reentrancy
/// entry. Because this guard tracks thread-local reentrancy, it is `!Send` and `!Sync` and must
/// be dropped on the thread that acquired it.
pub struct AsyncActorGuard<T: 'static> {
    // 声明顺序保证先释放互斥锁与 Arc，再清除当前线程的重入标记。
    guard: tokio::sync::OwnedMutexGuard<SafeDropActor<T>>,
    _held: HeldActor,
}

impl<T: 'static> std::ops::Deref for AsyncActorGuard<T> {
    type Target = T;

    fn deref(&self) -> &Self::Target {
        &*self.guard
    }
}

impl<T: 'static> std::ops::DerefMut for AsyncActorGuard<T> {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut *self.guard
    }
}

/// 当外层 Tokio 执行器线程正在通过 `invoke_callback` 的 scoped OS 线程同步 `join()`
/// 等待本异步回调时返回 `true`（仅此时异步锁入口必须走非阻塞 `try_*_owned`，避免锁竞争
/// 卡死外层被 `join()` 阻塞的 `current_thread` / `LocalSet` 执行器）。
fn is_isolated_from_tokio_executor() -> bool {
    !is_in_blocking_submission() && unsafe { rayrust_sys::ray_ctx_is_on_tokio_executor() }
}

/// Asynchronously lock an actor's `tokio::sync::Mutex<T>` and return an [`AsyncActorGuard`].
///
/// Validates the registered state handle ID and concrete type `T`, rejects same-thread
/// reentrancy with `Err`, and holds an owning `Arc` guard across `.await` points.
pub async fn lock_async_actor<T: Send + 'static>(
    actor_ptr: u64,
    context: &str,
) -> Result<AsyncActorGuard<T>, String> {
    let mutex = lookup_actor_state::<tokio::sync::Mutex<SafeDropActor<T>>>(actor_ptr, context)?;
    let held = hold_actor(actor_ptr, context)?;
    let guard = if is_isolated_from_tokio_executor() {
        mutex.try_lock_owned().map_err(|_| {
            format!(
                "synchronous call to async actor method {context} cannot block on a contended \
                 actor lock from a tokio executor thread; use the generated async method caller, \
                 or wrap calls made inside tokio::task::spawn_blocking with \
                 rayrust::with_blocking_context"
            )
        })?
    } else {
        mutex.lock_owned().await
    };
    Ok(AsyncActorGuard { guard, _held: held })
}

/// Synchronously lock an async actor's `tokio::sync::Mutex<T>`, borrow the instance as `&T`,
/// and run `f`.
///
/// Used for sync `&self` methods declared alongside `async fn` methods in the same
/// `#[rayrust::actor]` block. Outside tokio or on rayrust's async submission blocking threads,
/// waits for the lock to become available. When called directly on a tokio executor thread
/// (`MultiThread`, `CurrentThread`, or `LocalSet`), uses `try_lock` and returns `Err` on
/// contention instead of blocking the executor thread (use the generated async method caller to
/// await contended calls from tokio). Also returns `Err` on invalid/mismatched handles or
/// same-thread reentrancy.
pub fn with_async_actor_ref_sync<T: Send + 'static, R>(
    actor_ptr: u64,
    context: &str,
    f: impl FnOnce(&T) -> R,
) -> Result<R, String> {
    let mutex = lookup_actor_state::<tokio::sync::Mutex<SafeDropActor<T>>>(actor_ptr, context)?;
    let _held = hold_actor(actor_ptr, context)?;
    with_tokio_mutex_sync(&mutex, context, |v| f(&**v))
}

/// Synchronously lock an async actor's `tokio::sync::Mutex<T>`, borrow the instance as `&mut T`,
/// and run `f`.
///
/// Used for sync `&mut self` methods declared alongside `async fn` methods in the same
/// `#[rayrust::actor]` block. Handle validation, tokio-context handling, and reentrancy behavior
/// match [`with_async_actor_ref_sync`].
pub fn with_async_actor_mut_sync<T: Send + 'static, R>(
    actor_ptr: u64,
    context: &str,
    f: impl FnOnce(&mut T) -> R,
) -> Result<R, String> {
    let mutex = lookup_actor_state::<tokio::sync::Mutex<SafeDropActor<T>>>(actor_ptr, context)?;
    let _held = hold_actor(actor_ptr, context)?;
    with_tokio_mutex_sync(&mutex, context, |v| f(&mut **v))
}

/// Shared async read lock guard for a concurrent actor backed by `Arc<tokio::sync::RwLock<T>>`.
///
/// Owns the underlying read guard (keeping the `Arc` alive even if the handle is removed from
/// the registry concurrently) and drops the guard before releasing the thread-local reentrancy
/// entry. Because this guard tracks thread-local reentrancy, it is `!Send` and `!Sync` and must
/// be dropped on the thread that acquired it.
pub struct AsyncActorReadGuard<T: 'static> {
    // 声明顺序保证先释放读锁与 Arc，再清除当前线程的重入标记。
    guard: tokio::sync::OwnedRwLockReadGuard<SafeDropActor<T>>,
    _held: HeldActor,
}

impl<T: 'static> std::ops::Deref for AsyncActorReadGuard<T> {
    type Target = T;

    fn deref(&self) -> &Self::Target {
        &*self.guard
    }
}

/// Exclusive async write lock guard for a concurrent actor backed by
/// `Arc<tokio::sync::RwLock<T>>`.
///
/// Owns the underlying write guard and drops it before releasing the thread-local reentrancy
/// entry. `!Send` and `!Sync`.
pub struct AsyncActorWriteGuard<T: 'static> {
    // 声明顺序保证先释放写锁与 Arc，再清除当前线程的重入标记。
    guard: tokio::sync::OwnedRwLockWriteGuard<SafeDropActor<T>>,
    _held: HeldActor,
}

impl<T: 'static> std::ops::Deref for AsyncActorWriteGuard<T> {
    type Target = T;

    fn deref(&self) -> &Self::Target {
        &*self.guard
    }
}

impl<T: 'static> std::ops::DerefMut for AsyncActorWriteGuard<T> {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut *self.guard
    }
}

/// Asynchronously acquire a shared read lock on a concurrent actor's `tokio::sync::RwLock<T>`
/// and return an [`AsyncActorReadGuard`].
///
/// Validates the registered state handle ID and concrete type `T`. Multiple threads may hold
/// read guards concurrently across `.await` points. Same-thread reentrancy returns `Err`.
pub async fn lock_async_actor_rw_read<T: Send + Sync + 'static>(
    actor_ptr: u64,
    context: &str,
) -> Result<AsyncActorReadGuard<T>, String> {
    let rwlock = lookup_actor_state::<tokio::sync::RwLock<SafeDropActor<T>>>(actor_ptr, context)?;
    let held = hold_actor(actor_ptr, context)?;
    let guard = if is_isolated_from_tokio_executor() {
        rwlock.try_read_owned().map_err(|_| {
            format!(
                "synchronous call to async actor method {context} cannot block on a contended \
                 actor read lock from a tokio executor thread; use the generated async method \
                 caller, or wrap calls made inside tokio::task::spawn_blocking with \
                 rayrust::with_blocking_context"
            )
        })?
    } else {
        rwlock.read_owned().await
    };
    Ok(AsyncActorReadGuard { guard, _held: held })
}

/// Asynchronously acquire an exclusive write lock on a concurrent actor's
/// `tokio::sync::RwLock<T>` and return an [`AsyncActorWriteGuard`].
///
/// Validates the registered state handle ID and concrete type `T`. Same-thread reentrancy
/// returns `Err`.
pub async fn lock_async_actor_rw_write<T: Send + Sync + 'static>(
    actor_ptr: u64,
    context: &str,
) -> Result<AsyncActorWriteGuard<T>, String> {
    let rwlock = lookup_actor_state::<tokio::sync::RwLock<SafeDropActor<T>>>(actor_ptr, context)?;
    let held = hold_actor(actor_ptr, context)?;
    let guard = if is_isolated_from_tokio_executor() {
        rwlock.try_write_owned().map_err(|_| {
            format!(
                "synchronous call to async actor method {context} cannot block on a contended \
                 actor write lock from a tokio executor thread; use the generated async method \
                 caller, or wrap calls made inside tokio::task::spawn_blocking with \
                 rayrust::with_blocking_context"
            )
        })?
    } else {
        rwlock.write_owned().await
    };
    Ok(AsyncActorWriteGuard { guard, _held: held })
}

/// Synchronously acquire a shared read lock on a concurrent async actor's
/// `tokio::sync::RwLock<T>`, borrow the instance as `&T`, and run `f`.
///
/// Used for sync `&self` methods declared alongside `async fn` methods in an
/// `#[rayrust::actor(concurrent)]` block. Outside tokio or on rayrust's async submission
/// blocking threads, waits for the read lock. When called directly on a tokio executor thread
/// (`MultiThread`, `CurrentThread`, or `LocalSet`), uses `try_read` and returns `Err` on
/// contention instead of blocking the executor thread (use the generated async method caller to
/// await contended calls from tokio). Also returns `Err` on invalid/mismatched handles or
/// same-thread reentrancy.
pub fn with_async_actor_rw_read_sync<T: Send + Sync + 'static, R>(
    actor_ptr: u64,
    context: &str,
    f: impl FnOnce(&T) -> R,
) -> Result<R, String> {
    let rwlock = lookup_actor_state::<tokio::sync::RwLock<SafeDropActor<T>>>(actor_ptr, context)?;
    let _held = hold_actor(actor_ptr, context)?;
    with_tokio_rw_read_sync(&rwlock, context, |v| f(&**v))
}

/// Synchronously acquire an exclusive write lock on a concurrent async actor's
/// `tokio::sync::RwLock<T>`, borrow the instance as `&mut T`, and run `f`.
///
/// Used for sync `&mut self` methods declared alongside `async fn` methods in an
/// `#[rayrust::actor(concurrent)]` block. Handle validation, tokio-context handling, and
/// reentrancy behavior match [`with_async_actor_rw_read_sync`].
pub fn with_async_actor_rw_write_sync<T: Send + Sync + 'static, R>(
    actor_ptr: u64,
    context: &str,
    f: impl FnOnce(&mut T) -> R,
) -> Result<R, String> {
    let rwlock = lookup_actor_state::<tokio::sync::RwLock<SafeDropActor<T>>>(actor_ptr, context)?;
    let _held = hold_actor(actor_ptr, context)?;
    with_tokio_rw_write_sync(&rwlock, context, |v| f(&mut **v))
}

/// 跨辅助 OS 线程传递 `RayCallbackResult`：`data` 由 `libc::malloc` 分配，归属权随结果转移。
struct SendCallbackResult(RayCallbackResult);

// SAFETY: `RayCallbackResult.data` 指向由 `libc::malloc` 分配的独立只读缓冲区（或为 null），
// 不含线程局部状态，移交到另一条线程后由 C 侧 `std::free` 释放。
unsafe impl Send for SendCallbackResult {}

/// 首槽 TLS 回退守卫：仅当宿主耗尽 pthread key 导致 `ProcessContextHub::cleanup_key`
/// 创建失败时启用；在全部用户 Rust TLS 析构器按 LIFO 顺序运行完毕后一次性清空当前线程在
/// `ProcessContextHub` 中的全部 4 张表项（执行器深度、阻塞深度、持锁快照、回调令牌），
/// 防止 `pthread_t` 复用后残留陈旧上下文。当 `cleanup_key` 正常可用时不启用本守卫，由
/// C 侧两阶段 `pthread_key_t` 析构器在全部用户 Rust/C++/pthread 析构器之后统一清理。
struct ThreadExitContextFallbackGuard;

impl Drop for ThreadExitContextFallbackGuard {
    fn drop(&mut self) {
        unsafe {
            rayrust_sys::ray_ctx_clear_current_thread();
        }
    }
}

thread_local! {
    static THREAD_EXIT_CONTEXT_FALLBACK: std::cell::RefCell<Option<ThreadExitContextFallbackGuard>> =
        const { std::cell::RefCell::new(None) };
}

/// 当进程级 `pthread_key_t` 清理器不可用时，为当前辅助 OS 线程安装首槽 TLS 回退清理守卫。
pub(crate) fn install_fallback_thread_exit_cleanup() {
    if !unsafe { rayrust_sys::ray_ctx_has_thread_cleanup_key() } {
        THREAD_EXIT_CONTEXT_FALLBACK.with(|slot| {
            let mut guard = slot.borrow_mut();
            if guard.is_none() {
                *guard = Some(ThreadExitContextFallbackGuard);
            }
        });
    }
}

/// 派生一条生命周期受共享 `scope_token` 监管的独立 OS 线程：
/// - 线程入口立即绑定 `scope_token`（覆盖全部 Rust/C++/原生 pthread 析构器，绝不向长命
///   父令牌的倒排索引累积历史线程 UID），并通过首槽 Rust TLS 在用户 Rust TLS 析构器全部
///   结束后通知异步回收器；
/// - 异步回收器在 `infra_runtime()` 上使用非阻塞 `pthread_tryjoin_np`（零阻塞池占用！），
///   即便大量线程正停留在慢速 Rust/原生 TLS 析构器中也不会堵死其他已退出线程的许可归还；
/// - `keep_until_joined`（如顶层本地提交的并发许可与对应的 `LiveToken`）与 `scope_token`
///   一直保活到 `pthread_tryjoin_np` 返回 `0`（线程彻底退出、全部原生析构器完毕）后才释放，
///   并立即 O(1) 回收该永不复用的 64 位线程 UID；
/// - 线程体内用 `catch_unwind` + `mem::forget(payload)` 隔离 panic，防止载荷二次 panic 干扰清理。
pub(crate) fn spawn_context_tracked_thread<K, F>(
    label: &'static str,
    keep_until_joined: K,
    f: F,
) -> Result<tokio::sync::oneshot::Receiver<()>, crate::RayError>
where
    K: Send + 'static,
    F: FnOnce() + Send + 'static,
{
    use std::os::unix::thread::JoinHandleExt;

    struct SignalOnTlsExit(Option<tokio::sync::oneshot::Sender<()>>);
    impl Drop for SignalOnTlsExit {
        fn drop(&mut self) {
            if let Some(tx) = self.0.take() {
                let _ = tx.send(());
            }
        }
    }
    thread_local! {
        static THREAD_DONE_SIGNAL: std::cell::RefCell<Option<SignalOnTlsExit>> =
            const { std::cell::RefCell::new(None) };
    }

    let scope_token = crate::async_runtime::LiveToken::new();
    let scope_token_id = scope_token.id();
    let helper_tid = std::sync::Arc::new(std::sync::atomic::AtomicU64::new(0));
    let helper_tid_for_child = std::sync::Arc::clone(&helper_tid);
    let (done_tx, done_rx) = tokio::sync::oneshot::channel::<()>();
    let (reaped_tx, reaped_rx) = tokio::sync::oneshot::channel::<()>();

    let join_handle = std::thread::Builder::new()
        .spawn(move || {
            let tid = unsafe { rayrust_sys::ray_ctx_bind_thread_scope(scope_token_id) };
            helper_tid_for_child.store(tid, std::sync::atomic::Ordering::Release);
            install_fallback_thread_exit_cleanup();
            // 首槽 Rust TLS：按 LIFO 顺序在全部用户 Rust TLS 析构器运行完毕后再通知回收器
            // 启动非阻塞 `pthread_tryjoin_np` 轮询，减少用户慢 Rust TLS 期间的无效唤醒。
            THREAD_DONE_SIGNAL.with(|slot| {
                *slot.borrow_mut() = Some(SignalOnTlsExit(Some(done_tx)));
            });
            if let Err(payload) = std::panic::catch_unwind(std::panic::AssertUnwindSafe(f)) {
                std::mem::forget(payload);
            }
        })
        .map_err(|e| crate::RayError::Runtime(format!("{label} thread spawn error: {e}")))?;

    let raw_pthread = join_handle.into_pthread_t();
    crate::async_runtime::infra_runtime().spawn(async move {
        struct PurgeOnDrop<T> {
            keep: Option<T>,
            token: Option<crate::async_runtime::LiveToken>,
            token_id: u64,
            tid: std::sync::Arc<std::sync::atomic::AtomicU64>,
            reaped: Option<tokio::sync::oneshot::Sender<()>>,
        }
        impl<T> Drop for PurgeOnDrop<T> {
            fn drop(&mut self) {
                let _ = self.keep.take();
                let _ = self.token.take();
                let tid = self.tid.load(std::sync::atomic::Ordering::Acquire);
                if tid != 0 {
                    unsafe {
                        rayrust_sys::ray_ctx_purge_thread_scope(tid, self.token_id);
                    }
                }
                if let Some(tx) = self.reaped.take() {
                    let _ = tx.send(());
                }
            }
        }
        let _purge = PurgeOnDrop {
            keep: Some(keep_until_joined),
            token: Some(scope_token),
            token_id: scope_token_id,
            tid: helper_tid,
            reaped: Some(reaped_tx),
        };
        let _ = done_rx.await;
        // 非阻塞回收 OS 线程（零阻塞池占用）：前几次先轻量让出以微秒级回收常规线程，
        // 仅在线程仍停留于慢速原生析构器时退避到 1ms 定时轮询；返回 0 时操作系统线程已
        // 100% 退出，全部 Rust/C++/多轮原生 pthread 析构器均已执行完毕。
        let mut spins = 0u8;
        loop {
            let rc = {
                let mut retval: *mut std::ffi::c_void = std::ptr::null_mut();
                unsafe { libc::pthread_tryjoin_np(raw_pthread, &mut retval) }
            };
            if rc == 0 || rc != libc::EBUSY {
                break;
            }
            if spins < 8 {
                spins += 1;
                tokio::task::yield_now().await;
            } else {
                tokio::time::sleep(std::time::Duration::from_millis(1)).await;
            }
        }
    });
    Ok(reaped_rx)
}

/// Unpack C callback arguments and execute an async-capable callback body, isolating execution
/// onto a fresh OS thread when invoked from inside an active tokio runtime.
///
/// Outside any tokio runtime (all cluster worker threads and ordinary OS threads), invokes `f`
/// inline without a thread hop or copying argument byte payloads. When invoked inside any tokio
/// runtime (including `#[tokio::main]`, `#[tokio::test]`, `LocalSet`, or `spawn_blocking`),
/// copies the raw argument bytes and the current thread's actor reentrancy set onto a scoped OS
/// thread whose [`crate::block_on_async`] runs on the persistent secondary multi-threaded
/// runtime (`isolated_runtime`, `>= 2` workers, never torn down so background tasks and Tokio
/// I/O resources created in `async fn new` remain alive). Never invokes `tokio::task::block_in_place`,
/// keeping `LocalSet` safe even under `panic = "abort"`. OS thread creation failures are
/// converted into `RAY_CALLBACK_ERROR` instead of unwinding across FFI.
///
/// # Safety
///
/// Same preconditions as [`unpack_args`] for `args` and `arg_count`.
pub unsafe fn invoke_callback(
    args: *const RayBytes,
    arg_count: usize,
    expected: usize,
    context: &str,
    f: impl FnOnce(&[&[u8]]) -> RayCallbackResult + Send,
) -> RayCallbackResult {
    let fallback_err = RayCallbackResult {
        status: rayrust_sys::RAY_CALLBACK_ERROR,
        data: std::ptr::null(),
        len: 0,
    };
    let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| -> RayCallbackResult {
        let raw_args = match unpack_args(args, arg_count, expected, context) {
            Ok(slices) => slices,
            Err(msg) => return error_result(&msg),
        };

        let ambient = tokio::runtime::Handle::try_current().ok();
        let cross_dylib_executor = unsafe { rayrust_sys::ray_ctx_is_on_tokio_executor() };
        if ambient.is_none() && !cross_dylib_executor {
            f(&raw_args)
        } else {
            // 如果调用方正运行在 rayrust 任一内部持久化回调运行时（主 `RUNTIME` 或
            // `ISOLATED_RUNTIME`）的 worker 线程上（而非 `block_on_async` 驱动线程或阻塞
            // 提交线程），直接同步 `join()` 辅助线程可能耗尽该运行时的 worker 池并与
            // 回调等待的后台任务互锁；立刻报错引导改用生成的异步调用器。
            if let Some(ref handle) = ambient {
                if crate::async_runtime::is_rayrust_runtime_handle(handle)
                    && !crate::async_runtime::is_in_callback_block_on()
                    && !is_in_blocking_submission()
                {
                    return error_result(&format!(
                        "synchronous call to async callback {context} cannot block on a \
                         rayrust callback worker thread; use the generated async caller instead"
                    ));
                }
            }

            // 始终留在持久化的 `ISOLATED_RUNTIME`（`>= 2` worker，不受 `TOKIO_WORKER_THREADS=1`
            // 缩容）并在独立的 scoped OS 线程上运行 `block_on`：不占 `ISOLATED_RUNTIME` 的
            // worker 线程，不切回可能被外层阻塞的主 `RUNTIME`，也不调用 `block_in_place`
            //（确保 `LocalSet` 在 `panic = "abort"` 下绝不中止进程）。
            let owned_args: Vec<Vec<u8>> = raw_args.into_iter().map(|s| s.to_vec()).collect();
            let held_snapshot = snapshot_held_actors();
            let parent_tokens = crate::runtime::snapshot_effective_callback_tokens();
            let caller_on_executor = is_on_tokio_executor_thread();
            // 在父线程栈上创建覆盖整段 `std::thread::scope`（含 `join_handle.join()` 返回前
            // 辅助线程上的全部 Rust/C++/原生 pthread 析构器任意轮次）的线程作用域令牌；
            // `Drop` 在 `std::thread::scope` 完整 join 辅助线程之后才释放令牌并立即回收该
            // `tid` 的表项，且即便在极端 pthread key 耗尽下也不会提前擦除或在新线程复用
            // `pthread_t` 后残留陈旧上下文。
            struct ScopedThreadCleanup {
                token: Option<crate::async_runtime::LiveToken>,
                token_id: u64,
                tid: std::sync::Arc<std::sync::atomic::AtomicU64>,
            }
            impl Drop for ScopedThreadCleanup {
                fn drop(&mut self) {
                    let _ = self.token.take();
                    let tid = self.tid.load(std::sync::atomic::Ordering::Acquire);
                    if tid != 0 {
                        unsafe {
                            rayrust_sys::ray_ctx_purge_thread_scope(tid, self.token_id);
                        }
                    }
                }
            }
            let scope_token = crate::async_runtime::LiveToken::new();
            let scope_token_id = scope_token.id();
            let helper_tid = std::sync::Arc::new(std::sync::atomic::AtomicU64::new(0));
            let helper_tid_for_child = std::sync::Arc::clone(&helper_tid);
            let _scope_cleanup = ScopedThreadCleanup {
                token: Some(scope_token),
                token_id: scope_token_id,
                tid: helper_tid,
            };
            std::thread::scope(|s| {
                let spawned = std::thread::Builder::new().spawn_scoped(s, move || {
                    // 先将本辅助线程的上下文生命周期绑定到父线程持有的 `scope_token`，
                    // 保证全部 Rust/C++/原生 pthread 析构器（含重武装多轮）期间上下文不丢失；
                    // 若宿主耗尽全部 pthread key 导致无永不复用的 64 位线程 ID，自动挂载回退守卫。
                    let tid = unsafe { rayrust_sys::ray_ctx_bind_thread_scope(scope_token_id) };
                    helper_tid_for_child.store(tid, std::sync::atomic::Ordering::Release);
                    install_fallback_thread_exit_cleanup();
                    if caller_on_executor {
                        unsafe {
                            rayrust_sys::ray_ctx_executor_enter();
                        }
                    }
                    crate::runtime::install_inherited_thread_tokens(parent_tokens);
                    install_inherited_held_actors(held_snapshot);
                    crate::async_runtime::with_isolated_local_rt_flag(true, || {
                        let slices: Vec<&[u8]> =
                            owned_args.iter().map(|v| v.as_slice()).collect();
                        SendCallbackResult(f(&slices))
                    })
                });
                match spawned {
                    Ok(join_handle) => match join_handle.join() {
                        Ok(wrapped) => wrapped.0,
                        Err(payload) => {
                            std::mem::forget(payload);
                            error_result(&format!(
                                "isolated callback thread panicked for {context}"
                            ))
                        }
                    },
                    Err(io_err) => error_result(&format!(
                        "failed to spawn callback isolation thread for {context}: {io_err}"
                    )),
                }
            })
        }
    }));
    match outcome {
        Ok(res) => res,
        Err(payload) => {
            // 显式 forget 二次 panic 载荷，防止载荷自身的 Drop 再次展开跨出 `extern "C"` 触发中止。
            std::mem::forget(payload);
            fallback_err
        }
    }
}

fn panic_payload_message(payload: &dyn std::any::Any) -> String {
    if let Some(s) = payload.downcast_ref::<&'static str>() {
        (*s).to_string()
    } else if let Some(s) = payload.downcast_ref::<String>() {
        s.clone()
    } else {
        "non-string panic payload".to_string()
    }
}

fn run_callback_with<T, R: serde::Serialize>(
    context: &str,
    exit_status: c_int,
    body: impl FnOnce() -> Result<T, String>,
    on_ok: impl FnOnce(T) -> Result<R, String>,
) -> RayCallbackResult {
    // 为整个回调生命周期（含 body、结果序列化、以及返回值与 panic 载荷析构清理）颁发
    // 存活回调令牌，防止自定义 Serialize / Drop 内发起的嵌套本地调用与顶层许可互锁。
    let live_cb = crate::async_runtime::LiveToken::new();
    crate::async_runtime::with_callback_token(live_cb.id(), || {
        let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(
            || -> Result<Option<Vec<u8>>, String> {
                crate::actor_exit::clear_exit_request();
                let value = body()?;
                if crate::actor_exit::take_exit_request() {
                    return Ok(None);
                }
                let mapped = on_ok(value)?;
                let bytes = crate::serialize::serialize(&mapped)
                    .map_err(|e| format!("failed to serialize result of {context}: {e}"))?;
                Ok(Some(bytes))
            },
        ));
        match outcome {
            Ok(Ok(None)) => RayCallbackResult {
                status: exit_status,
                data: std::ptr::null(),
                len: 0,
            },
            Ok(Ok(Some(bytes))) => {
                // 与两个 Err 分支对称：`ok_result` 的分配失败分支会 eprintln，stderr 写
                // 失败（fd 关闭、EPIPE、/dev/full）时 eprintln 自己 panic，这个 panic 不能
                // 穿出 `extern "C" 边界（那里直接 abort），包一层 catch_unwind。
                let safe = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                    ok_result(&bytes)
                }));
                match safe {
                    Ok(res) => res,
                    Err(_) => RayCallbackResult {
                        status: rayrust_sys::RAY_CALLBACK_ERROR,
                        data: std::ptr::null(),
                        len: 0,
                    },
                }
            }
            Ok(Err(msg)) => {
                let safe = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                    crate::actor_exit::clear_exit_request();
                    error_result(&msg)
                }));
                match safe {
                    Ok(res) => res,
                    Err(double_panic) => {
                        std::mem::forget(double_panic);
                        RayCallbackResult {
                            status: rayrust_sys::RAY_CALLBACK_ERROR,
                            data: std::ptr::null(),
                            len: 0,
                        }
                    }
                }
            }
            Err(payload) => {
                // 先把错误消息构造成结果，再释放 panic 载荷：载荷的 `Drop` 自己 panic 时
                // （`t_drop_panic` 覆盖的情形），已构造的 `RayCallbackResult` 不会跟着丢，
                // 原始 panic 文本得以送回 C 侧。载荷的释放单独包一层 `catch_unwind`，
                // 双重 panic 只打一行诊断，不穿出 FFI 边界。
                let safe = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                    crate::actor_exit::clear_exit_request();
                    let msg = format!(
                        "panic in {context}: {}",
                        panic_payload_message(&*payload)
                    );
                    error_result(&msg)
                }));
                let result = match safe {
                    Ok(res) => res,
                    Err(double_panic) => {
                        eprintln!(
                            "[rayrust] formatting a callback panic message itself panicked; \
                             reporting without the original text"
                        );
                        std::mem::forget(double_panic);
                        RayCallbackResult {
                            status: rayrust_sys::RAY_CALLBACK_ERROR,
                            data: std::ptr::null(),
                            len: 0,
                        }
                    }
                };
                if let Err(secondary) =
                    std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                        drop(payload);
                    }))
                {
                    std::mem::forget(secondary);
                    if let Err(log_panic) =
                        std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                            eprintln!(
                                "[rayrust] panic payload's Drop panicked; it may be partially dropped"
                            );
                        }))
                    {
                        std::mem::forget(log_panic);
                    }
                }
                result
            }
        }
    })
}

/// Execute a `#[remote]` task callback inside a `catch_unwind` boundary.
///
/// Returns `RAY_CALLBACK_EXIT_OUTSIDE_ACTOR` if the task body called [`crate::exit_actor`].
pub fn run_task_callback<R: serde::Serialize>(
    context: &str,
    body: impl FnOnce() -> Result<R, String>,
) -> RayCallbackResult {
    run_callback_with(
        context,
        rayrust_sys::RAY_CALLBACK_EXIT_OUTSIDE_ACTOR,
        body,
        Ok,
    )
}

/// Execute a `#[actor]` constructor callback inside a `catch_unwind` boundary.
///
/// If the constructor called [`crate::exit_actor`], the newly created instance is dropped
/// immediately and `RAY_CALLBACK_EXIT_OUTSIDE_ACTOR` is returned without registering a handle;
/// otherwise [`into_actor_ptr`] stores the instance and its opaque `u64` state handle is
/// serialized.
pub fn run_factory_callback<T: Send + 'static>(
    context: &str,
    body: impl FnOnce() -> Result<T, String>,
) -> RayCallbackResult {
    run_callback_with(
        context,
        rayrust_sys::RAY_CALLBACK_EXIT_OUTSIDE_ACTOR,
        body,
        |instance| try_register_actor_state(std::sync::Mutex::new(SafeDropActor::new(instance))),
    )
}

/// Execute a `#[actor(concurrent)]` sync constructor callback inside a `catch_unwind` boundary.
///
/// Behaves like [`run_factory_callback`], storing the constructed instance via
/// [`into_rw_actor_ptr`].
pub fn run_rw_factory_callback<T: Send + Sync + 'static>(
    context: &str,
    body: impl FnOnce() -> Result<T, String>,
) -> RayCallbackResult {
    run_callback_with(
        context,
        rayrust_sys::RAY_CALLBACK_EXIT_OUTSIDE_ACTOR,
        body,
        |instance| try_register_actor_state(std::sync::RwLock::new(SafeDropActor::new(instance))),
    )
}

/// Execute a `#[actor]` async constructor callback inside a `catch_unwind` boundary.
///
/// Behaves like [`run_factory_callback`], storing the constructed instance via
/// [`into_async_actor_ptr`].
pub fn run_async_factory_callback<T: Send + 'static>(
    context: &str,
    body: impl FnOnce() -> Result<T, String>,
) -> RayCallbackResult {
    run_callback_with(
        context,
        rayrust_sys::RAY_CALLBACK_EXIT_OUTSIDE_ACTOR,
        body,
        |instance| try_register_actor_state(tokio::sync::Mutex::new(SafeDropActor::new(instance))),
    )
}

/// Execute a `#[actor(concurrent)]` async constructor callback inside a `catch_unwind` boundary.
///
/// Behaves like [`run_factory_callback`], storing the constructed instance via
/// [`into_async_rw_actor_ptr`].
pub fn run_async_rw_factory_callback<T: Send + Sync + 'static>(
    context: &str,
    body: impl FnOnce() -> Result<T, String>,
) -> RayCallbackResult {
    run_callback_with(
        context,
        rayrust_sys::RAY_CALLBACK_EXIT_OUTSIDE_ACTOR,
        body,
        |instance| try_register_actor_state(tokio::sync::RwLock::new(SafeDropActor::new(instance))),
    )
}

/// Execute a `#[actor]` member method callback inside a `catch_unwind` boundary.
///
/// Returns `RAY_CALLBACK_INTENTIONAL_EXIT` if the method body called [`crate::exit_actor`].
pub fn run_member_callback<R: serde::Serialize>(
    context: &str,
    body: impl FnOnce() -> Result<R, String>,
) -> RayCallbackResult {
    run_callback_with(
        context,
        rayrust_sys::RAY_CALLBACK_INTENTIONAL_EXIT,
        body,
        Ok,
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicI64, Ordering};

    unsafe fn take_result(res: RayCallbackResult) -> (c_int, Vec<u8>) {
        let bytes = if res.data.is_null() || res.len == 0 {
            Vec::new()
        } else {
            std::slice::from_raw_parts(res.data as *const u8, res.len).to_vec()
        };
        if !res.data.is_null() {
            libc::free(res.data as *mut libc::c_void);
        }
        (res.status, bytes)
    }

    #[test]
    fn unpack_args_checks_pointers_counts_and_element_buffers() {
        let err = unsafe { unpack_args(std::ptr::null(), 1, 1, "fn_a") }.unwrap_err();
        assert!(err.contains("null argument array pointer"), "got: {err}");

        let empty_entry = RayBytes {
            data: std::ptr::null(),
            len: 0,
        };
        let err = unsafe { unpack_args(&empty_entry, 1, 2, "fn_a") }.unwrap_err();
        assert!(err.contains("expected 2 argument(s), got 1"), "got: {err}");

        let err = unsafe { unpack_args(std::ptr::null(), 0, 1, "fn_a") }.unwrap_err();
        assert!(err.contains("expected 1 argument(s), got 0"), "got: {err}");

        // 零长度且 data 为空指针的条目合法，产出空切片。
        let ok_empty = unsafe { unpack_args(&empty_entry, 1, 1, "fn_a") }.unwrap();
        assert_eq!(ok_empty, vec![&[][..]]);

        // 非零长度且 data 为空指针必须报错。
        let bad_entry = RayBytes {
            data: std::ptr::null(),
            len: 4,
        };
        let err = unsafe { unpack_args(&bad_entry, 1, 1, "fn_a") }.unwrap_err();
        assert!(
            err.contains("null data pointer with length 4"),
            "got: {err}"
        );
    }

    #[test]
    fn deserialize_arg_failure_keeps_actor_mutex_unpoisoned() {
        let ptr = into_actor_ptr(10i64);
        let bad_bytes = crate::serialize::serialize(&"not-an-i64").unwrap();
        let bad_arg = RayBytes {
            data: bad_bytes.as_ptr() as *const c_char,
            len: bad_bytes.len(),
        };
        let res = run_member_callback("Actor::add", || {
            let raw = unsafe { unpack_args(&bad_arg, 1, 1, "Actor::add")? };
            let delta: i64 = deserialize_arg(raw[0], 0, "Actor::add")?;
            with_actor_mut::<i64, i64>(ptr, "Actor::add", |v| {
                *v += delta;
                *v
            })
        });
        let (status, bytes) = unsafe { take_result(res) };
        assert_eq!(status, rayrust_sys::RAY_CALLBACK_ERROR);
        let msg = String::from_utf8(bytes).unwrap();
        assert!(msg.contains("argument 0 of Actor::add"), "got: {msg}");

        // 紧接着合法调用照常修改状态，互斥锁未中毒。
        let val = with_actor_mut::<i64, i64>(ptr, "Actor::add", |v| {
            *v += 5;
            *v
        })
        .unwrap();
        assert_eq!(val, 15);
        assert!(release_actor_ptr(ptr));
    }

    #[test]
    fn run_callbacks_catch_all_panic_payloads_and_sanitize_nul() {
        // &'static str panic
        let (st, bytes) = unsafe {
            take_result(run_task_callback::<i64>("t_str", || {
                panic!("static str boom");
            }))
        };
        assert_eq!(st, rayrust_sys::RAY_CALLBACK_ERROR);
        assert!(String::from_utf8(bytes)
            .unwrap()
            .contains("panic in t_str: static str boom"));

        // String panic
        let (st, bytes) = unsafe {
            take_result(run_member_callback::<i64>("m_string", || {
                let n = 7;
                panic!("owned boom {n}");
            }))
        };
        assert_eq!(st, rayrust_sys::RAY_CALLBACK_ERROR);
        assert!(String::from_utf8(bytes)
            .unwrap()
            .contains("panic in m_string: owned boom 7"));

        // non-string panic_any(42i32)
        let (st, bytes) = unsafe {
            take_result(run_task_callback::<i64>("t_any", || {
                std::panic::panic_any(42i32);
            }))
        };
        assert_eq!(st, rayrust_sys::RAY_CALLBACK_ERROR);
        assert!(String::from_utf8(bytes)
            .unwrap()
            .contains("non-string panic payload"));

        // interior NUL byte in panic message is escaped, preserving suffix
        let (st, bytes) = unsafe {
            take_result(run_task_callback::<i64>("t_nul", || {
                panic!("before\0after");
            }))
        };
        assert_eq!(st, rayrust_sys::RAY_CALLBACK_ERROR);
        assert!(!bytes.contains(&0));
        let msg = String::from_utf8(bytes).unwrap();
        assert!(msg.contains("before\\0after"), "got: {msg}");

        // 调用 exit_actor() 之后又发生 panic：返回错误且同线程 EXIT_REQUESTED 干净。
        let (st, _) = unsafe {
            take_result(run_member_callback::<i64>("m_exit_then_panic", || {
                crate::actor_exit::exit_actor();
                panic!("boom after exit");
            }))
        };
        assert_eq!(st, rayrust_sys::RAY_CALLBACK_ERROR);
        let (st2, bytes2) =
            unsafe { take_result(run_member_callback::<i64>("m_clean", || Ok(99i64))) };
        assert_eq!(st2, rayrust_sys::RAY_CALLBACK_OK);
        let back: i64 = crate::serialize::deserialize(&bytes2).unwrap();
        assert_eq!(back, 99);

        // 自定义 panic 载荷在 Drop 内再次抛出一个 Drop 也会 panic 的载荷：仍安全返回 RAY_CALLBACK_ERROR。
        struct TertiaryDropPanic;
        impl Drop for TertiaryDropPanic {
            fn drop(&mut self) {
                panic!("third panic inside secondary payload drop");
            }
        }
        struct DropPanic;
        impl Drop for DropPanic {
            fn drop(&mut self) {
                std::panic::panic_any(TertiaryDropPanic);
            }
        }
        let (st_drop_panic, _) = unsafe {
            take_result(run_task_callback::<i64>("t_drop_panic", || {
                std::panic::panic_any(DropPanic);
            }))
        };
        assert_eq!(st_drop_panic, rayrust_sys::RAY_CALLBACK_ERROR);
        let (st_member_drop_panic, _) = unsafe {
            take_result(run_member_callback::<i64>("m_drop_panic", || {
                std::panic::panic_any(DropPanic);
            }))
        };
        assert_eq!(st_member_drop_panic, rayrust_sys::RAY_CALLBACK_ERROR);

        // 调用 exit_actor() 后返回 Err("...")：错误优先于退出状态，且清除同线程退出标志。
        let (st_err, bytes_err) = unsafe {
            take_result(run_member_callback::<i64>("m_exit_then_err", || {
                crate::actor_exit::exit_actor();
                Err("explicit error after exit".to_string())
            }))
        };
        assert_eq!(st_err, rayrust_sys::RAY_CALLBACK_ERROR);
        assert!(String::from_utf8(bytes_err)
            .unwrap()
            .contains("explicit error after exit"));
        let (st_after_err, bytes_after_err) =
            unsafe { take_result(run_member_callback::<i64>("m_after_err", || Ok(77i64))) };
        assert_eq!(st_after_err, rayrust_sys::RAY_CALLBACK_OK);
        let val_after_err: i64 = crate::serialize::deserialize(&bytes_after_err).unwrap();
        assert_eq!(val_after_err, 77);
    }

    #[test]
    fn run_factory_callback_drops_instance_on_exit_request() {
        use std::sync::atomic::AtomicUsize;
        use std::sync::Arc;

        struct DropTracked {
            drops: Arc<AtomicUsize>,
        }
        impl Drop for DropTracked {
            fn drop(&mut self) {
                self.drops.fetch_add(1, Ordering::SeqCst);
            }
        }

        let drops = Arc::new(AtomicUsize::new(0));
        let drops_clone = Arc::clone(&drops);
        let (status, bytes) = unsafe {
            take_result(run_factory_callback("Factory::new_exit", || {
                crate::actor_exit::exit_actor();
                Ok(DropTracked { drops: drops_clone })
            }))
        };
        assert_eq!(status, rayrust_sys::RAY_CALLBACK_EXIT_OUTSIDE_ACTOR);
        assert!(bytes.is_empty());
        assert_eq!(drops.load(Ordering::SeqCst), 1);

        // 对照：未调用 exit_actor() 时返回 RAY_CALLBACK_OK，实例直到手动释放才析构。
        let drops_ok = Arc::new(AtomicUsize::new(0));
        let drops_ok_clone = Arc::clone(&drops_ok);
        let (status_ok, bytes_ok) = unsafe {
            take_result(run_factory_callback("Factory::new_ok", || {
                Ok(DropTracked {
                    drops: drops_ok_clone,
                })
            }))
        };
        assert_eq!(status_ok, rayrust_sys::RAY_CALLBACK_OK);
        assert_eq!(drops_ok.load(Ordering::SeqCst), 0);
        let actor_ptr: u64 = crate::serialize::deserialize(&bytes_ok).unwrap();
        assert!(release_actor_ptr(actor_ptr));
        assert_eq!(drops_ok.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn with_actor_ref_panic_is_recovered_instead_of_bricking_the_actor() {
        let ptr = into_actor_ptr(42i64);
        let panic_res = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            with_actor_ref::<i64, ()>(ptr, "read_boom", |_| {
                panic!("inside with_actor_ref");
            })
        }));
        assert!(panic_res.is_err());

        // 中毒的锁被就地恢复：后续调用照常成功，不会让这个 actor 永久失败。
        assert_eq!(
            with_actor_ref::<i64, i64>(ptr, "after_ref", |v| *v).unwrap(),
            42
        );
        assert_eq!(
            with_actor_mut::<i64, i64>(ptr, "after_mut", |v| *v).unwrap(),
            42
        );

        assert!(release_actor_ptr(ptr));
    }

    #[test]
    fn with_actor_serializes_concurrent_access_and_reports_poison_and_bad_ptrs() {
        struct ProbeState {
            count: i64,
            in_flight: AtomicI64,
            peak: AtomicI64,
        }

        let ptr = into_actor_ptr(ProbeState {
            count: 0,
            in_flight: AtomicI64::new(0),
            peak: AtomicI64::new(0),
        });

        std::thread::scope(|s| {
            for t in 0..8 {
                s.spawn(move || {
                    for i in 0..200 {
                        if (t + i) % 4 == 0 {
                            with_actor_ref::<ProbeState, _>(ptr, "read", |st| {
                                let cur = st.in_flight.fetch_add(1, Ordering::SeqCst) + 1;
                                st.peak.fetch_max(cur, Ordering::SeqCst);
                                std::hint::spin_loop();
                                st.in_flight.fetch_sub(1, Ordering::SeqCst);
                            })
                            .unwrap();
                        } else {
                            with_actor_mut::<ProbeState, _>(ptr, "inc", |st| {
                                let cur = st.in_flight.fetch_add(1, Ordering::SeqCst) + 1;
                                st.peak.fetch_max(cur, Ordering::SeqCst);
                                st.count += 1;
                                st.in_flight.fetch_sub(1, Ordering::SeqCst);
                            })
                            .unwrap();
                        }
                    }
                });
            }
        });

        let (final_count, peak) = with_actor_ref::<ProbeState, _>(ptr, "check", |st| {
            (st.count, st.peak.load(Ordering::SeqCst))
        })
        .unwrap();
        assert_eq!(peak, 1, "并发进入数超出 1");
        assert_eq!(final_count, 1200);

        // 锁内 panic 使互斥锁中毒，验证后续读/写能通过 into_inner() 恢复继续执行。
        let panic_res = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            with_actor_mut::<ProbeState, ()>(ptr, "boom", |_| {
                panic!("inside mutex");
            })
        }));
        assert!(panic_res.is_err());

        // 中毒被就地恢复：后续读/写照常成功。
        let count_after = with_actor_ref::<ProbeState, i64>(ptr, "after", |s| s.count).unwrap();
        assert_eq!(count_after, 1200);
        let mutated = with_actor_mut::<ProbeState, i64>(ptr, "after_mut", |s| {
            s.count += 1;
            s.count
        })
        .unwrap();
        assert_eq!(mutated, 1201);

        assert!(release_actor_ptr(ptr));

        // 空句柄与未登记句柄返回错误。
        let null_err = with_actor_ref::<i64, i64>(0, "null_ctx", |v| *v).unwrap_err();
        assert!(null_err.contains("null"), "got: {null_err}");
        let missing_err = with_actor_mut::<i64, i64>(u64::MAX, "missing_ctx", |v| *v).unwrap_err();
        assert!(missing_err.contains("not registered"), "got: {missing_err}");
    }

    #[test]
    fn alloc_callback_bytes_and_result_helpers_handle_empty_and_full_byte_range() {
        let (empty_ptr, empty_len) = alloc_callback_bytes(&[]).unwrap();
        assert!(empty_ptr.is_null());
        assert_eq!(empty_len, 0);

        let all_bytes: Vec<u8> = (0u8..=255).collect();
        let (ptr, len) = alloc_callback_bytes(&all_bytes).unwrap();
        assert!(!ptr.is_null());
        assert_eq!(len, 256);
        let copied = unsafe { std::slice::from_raw_parts(ptr as *const u8, len) };
        assert_eq!(copied, all_bytes.as_slice());
        unsafe { libc::free(ptr as *mut libc::c_void) };

        let (ok_status, ok_bytes) = unsafe { take_result(ok_result(&all_bytes)) };
        assert_eq!(ok_status, rayrust_sys::RAY_CALLBACK_OK);
        assert_eq!(ok_bytes, all_bytes);

        let empty_err = error_result("");
        assert_eq!(empty_err.status, rayrust_sys::RAY_CALLBACK_ERROR);
        assert!(empty_err.data.is_null());
        assert_eq!(empty_err.len, 0);
    }

    #[test]
    fn rw_actor_allows_concurrent_reads_serializes_writes_and_recovers_poison() {
        use std::sync::atomic::AtomicUsize;
        use std::sync::{Arc, Barrier};

        struct RwProbe {
            count: i64,
            active_readers: AtomicI64,
            peak_readers: AtomicI64,
            active_writers: AtomicI64,
            overlap_violations: AtomicI64,
            drops: Arc<AtomicUsize>,
        }
        impl Drop for RwProbe {
            fn drop(&mut self) {
                self.drops.fetch_add(1, Ordering::SeqCst);
            }
        }

        let drops = Arc::new(AtomicUsize::new(0));
        let (st_ok, bytes_ok) = unsafe {
            take_result(run_rw_factory_callback("RwProbe::new", || {
                Ok(RwProbe {
                    count: 10,
                    active_readers: AtomicI64::new(0),
                    peak_readers: AtomicI64::new(0),
                    active_writers: AtomicI64::new(0),
                    overlap_violations: AtomicI64::new(0),
                    drops: Arc::clone(&drops),
                })
            }))
        };
        assert_eq!(st_ok, rayrust_sys::RAY_CALLBACK_OK);
        let ptr: u64 = crate::serialize::deserialize(&bytes_ok).unwrap();

        // 4 条线程在屏障处同时持读锁，必须真正并行达到 peak_readers == 4。
        let barrier = Arc::new(Barrier::new(4));
        std::thread::scope(|s| {
            for _ in 0..4 {
                let b = Arc::clone(&barrier);
                s.spawn(move || {
                    with_actor_rw_read::<RwProbe, _>(ptr, "RwProbe::read", |st| {
                        if st.active_writers.load(Ordering::SeqCst) != 0 {
                            st.overlap_violations.fetch_add(1, Ordering::SeqCst);
                        }
                        let cur = st.active_readers.fetch_add(1, Ordering::SeqCst) + 1;
                        st.peak_readers.fetch_max(cur, Ordering::SeqCst);
                        b.wait();
                        st.active_readers.fetch_sub(1, Ordering::SeqCst);
                    })
                    .unwrap();
                });
            }
        });

        let peak = with_actor_rw_read::<RwProbe, _>(ptr, "RwProbe::peak", |st| {
            st.peak_readers.load(Ordering::SeqCst)
        })
        .unwrap();
        assert!(peak >= 2, "expected concurrent reads peak >= 2, got {peak}");

        // 混合并发读写，验证写锁独占且计数精确。
        std::thread::scope(|s| {
            for t in 0..6 {
                s.spawn(move || {
                    for i in 0..100 {
                        if (t + i) % 3 == 0 {
                            with_actor_rw_write::<RwProbe, _>(ptr, "RwProbe::write", |st| {
                                let w = st.active_writers.fetch_add(1, Ordering::SeqCst) + 1;
                                if w != 1 || st.active_readers.load(Ordering::SeqCst) != 0 {
                                    st.overlap_violations.fetch_add(1, Ordering::SeqCst);
                                }
                                st.count += 1;
                                std::hint::spin_loop();
                                st.active_writers.fetch_sub(1, Ordering::SeqCst);
                            })
                            .unwrap();
                        } else {
                            with_actor_rw_read::<RwProbe, _>(ptr, "RwProbe::read2", |st| {
                                let _r = st.active_readers.fetch_add(1, Ordering::SeqCst) + 1;
                                if st.active_writers.load(Ordering::SeqCst) != 0 {
                                    st.overlap_violations.fetch_add(1, Ordering::SeqCst);
                                }
                                let _ = st.count;
                                st.active_readers.fetch_sub(1, Ordering::SeqCst);
                            })
                            .unwrap();
                        }
                    }
                });
            }
        });

        let (count, violations) = with_actor_rw_read::<RwProbe, _>(ptr, "RwProbe::verify", |st| {
            (st.count, st.overlap_violations.load(Ordering::SeqCst))
        })
        .unwrap();
        assert_eq!(count, 10 + 200);
        assert_eq!(violations, 0);

        // 同线程重入返回 Err。
        let reenter_err = with_actor_rw_read::<RwProbe, _>(ptr, "outer_read", |_| {
            with_actor_rw_read::<RwProbe, _>(ptr, "inner_read", |_| ()).unwrap_err()
        })
        .unwrap();
        assert!(reenter_err.contains("not reentrant"), "got: {reenter_err}");

        // 写锁内 panic 导致 RwLock 中毒后，后续读/写自动恢复。
        let panic_res = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            with_actor_rw_write::<RwProbe, ()>(ptr, "RwProbe::boom", |_| {
                panic!("rw write panic");
            })
        }));
        assert!(panic_res.is_err());
        assert_eq!(
            with_actor_rw_read::<RwProbe, i64>(ptr, "after_poison_read", |s| s.count).unwrap(),
            210
        );
        assert_eq!(
            with_actor_rw_write::<RwProbe, i64>(ptr, "after_poison_write", |s| {
                s.count += 5;
                s.count
            })
            .unwrap(),
            215
        );

        // 空句柄与未登记句柄报错。
        assert!(with_actor_rw_read::<i64, i64>(0, "null_rw", |v| *v)
            .unwrap_err()
            .contains("null"));
        assert!(
            with_actor_rw_write::<i64, i64>(u64::MAX, "missing_rw", |v| *v)
                .unwrap_err()
                .contains("not registered")
        );

        assert_eq!(drops.load(Ordering::SeqCst), 0);
        assert!(release_actor_ptr(ptr));
        assert!(!release_actor_ptr(ptr));
        assert_eq!(drops.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn async_mutex_actor_serializes_across_await_supports_sync_mix_and_recovers_panic() {
        use std::sync::atomic::AtomicUsize;
        use std::sync::Arc;
        use std::time::Duration;

        struct AsyncProbe {
            count: i64,
            in_flight: AtomicI64,
            peak: AtomicI64,
            drops: Arc<AtomicUsize>,
        }
        impl Drop for AsyncProbe {
            fn drop(&mut self) {
                self.drops.fetch_add(1, Ordering::SeqCst);
            }
        }

        let drops = Arc::new(AtomicUsize::new(0));
        let (st_ok, bytes_ok) = unsafe {
            take_result(run_async_factory_callback("AsyncProbe::new", || {
                Ok(AsyncProbe {
                    count: 0,
                    in_flight: AtomicI64::new(0),
                    peak: AtomicI64::new(0),
                    drops: Arc::clone(&drops),
                })
            }))
        };
        assert_eq!(st_ok, rayrust_sys::RAY_CALLBACK_OK);
        let ptr: u64 = crate::serialize::deserialize(&bytes_ok).unwrap();

        // 多线程并发执行跨 .await 的异步调用以及同步调用，互斥锁保证 peak == 1。
        std::thread::scope(|s| {
            for t in 0..4 {
                s.spawn(move || {
                    for i in 0..10 {
                        if (t + i) % 3 == 0 {
                            with_async_actor_mut_sync::<AsyncProbe, _>(
                                ptr,
                                "AsyncProbe::sync_inc",
                                |st| {
                                    let cur = st.in_flight.fetch_add(1, Ordering::SeqCst) + 1;
                                    st.peak.fetch_max(cur, Ordering::SeqCst);
                                    st.count += 1;
                                    st.in_flight.fetch_sub(1, Ordering::SeqCst);
                                },
                            )
                            .unwrap();
                        } else {
                            crate::block_on_async(async {
                                let mut guard =
                                    lock_async_actor::<AsyncProbe>(ptr, "AsyncProbe::async_inc")
                                        .await
                                        .unwrap();
                                let cur = guard.in_flight.fetch_add(1, Ordering::SeqCst) + 1;
                                guard.peak.fetch_max(cur, Ordering::SeqCst);
                                tokio::time::sleep(Duration::from_millis(2)).await;
                                guard.count += 1;
                                guard.in_flight.fetch_sub(1, Ordering::SeqCst);
                            });
                        }
                    }
                });
            }
        });

        let (count, peak) =
            with_async_actor_ref_sync::<AsyncProbe, _>(ptr, "AsyncProbe::check", |st| {
                (st.count, st.peak.load(Ordering::SeqCst))
            })
            .unwrap();
        assert_eq!(count, 40);
        assert_eq!(peak, 1, "exclusive async actor peak exceeded 1: {peak}");

        // 在多线程与单线程 tokio 运行时上下文内调用同步桥接方法均正常完成。
        let in_mt = crate::block_on_async(async {
            with_async_actor_ref_sync::<AsyncProbe, i64>(ptr, "in_mt", |st| st.count).unwrap()
        });
        assert_eq!(in_mt, 40);
        let ct_rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let in_ct = ct_rt.block_on(async {
            with_async_actor_ref_sync::<AsyncProbe, i64>(ptr, "in_ct", |st| st.count).unwrap()
        });
        assert_eq!(in_ct, 40);

        // 无论单线程还是多线程 Tokio 执行器线程，锁被占用（竞争）时直接调用同步桥接必须快速失败
        // （引导改用生成的异步调用器，避免阻塞执行器 worker 或在饱和阻塞池下互锁）。
        let (locked_tx, locked_rx) = std::sync::mpsc::sync_channel(1);
        let (release_tx, release_rx) = std::sync::mpsc::sync_channel(1);
        std::thread::scope(|s| {
            s.spawn(move || {
                crate::block_on_async(async {
                    let _g = lock_async_actor::<AsyncProbe>(ptr, "hold_for_contention")
                        .await
                        .unwrap();
                    locked_tx.send(()).unwrap();
                    release_rx.recv().unwrap();
                });
            });
            locked_rx.recv().unwrap();
            let contended_err = ct_rt.block_on(async {
                with_async_actor_ref_sync::<AsyncProbe, i64>(ptr, "ct_contended", |st| st.count)
                    .unwrap_err()
            });
            assert!(
                contended_err.contains("contended lock from a tokio executor thread"),
                "got: {contended_err}"
            );
            let mt_contended_err = crate::block_on_async(async {
                with_async_actor_ref_sync::<AsyncProbe, i64>(ptr, "mt_contended", |st| st.count)
                    .unwrap_err()
            });
            assert!(
                mt_contended_err.contains("contended lock from a tokio executor thread"),
                "got: {mt_contended_err}"
            );
            release_tx.send(()).unwrap();
        });

        // 同一线程重入返回 Err。
        let reenter_err = crate::block_on_async(async {
            let _guard = lock_async_actor::<AsyncProbe>(ptr, "outer_async")
                .await
                .unwrap();
            lock_async_actor::<AsyncProbe>(ptr, "inner_async")
                .await
                .err()
                .expect("expected reentrancy error")
        });
        assert!(reenter_err.contains("not reentrant"), "got: {reenter_err}");

        // 异步方法持锁 panic 后，锁与线程局部标记都干净释放，后续调用正常执行。
        let panic_res = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            crate::block_on_async(async {
                let mut guard = lock_async_actor::<AsyncProbe>(ptr, "async_boom")
                    .await
                    .unwrap();
                guard.count += 100;
                tokio::time::sleep(Duration::from_millis(1)).await;
                panic!("async actor panic");
            });
        }));
        assert!(panic_res.is_err());

        let after_panic = crate::block_on_async(async {
            let guard = lock_async_actor::<AsyncProbe>(ptr, "after_async_panic")
                .await
                .unwrap();
            guard.count
        });
        assert_eq!(after_panic, 140);

        // 空句柄与未登记句柄报错。
        let null_err = crate::block_on_async(async {
            lock_async_actor::<i64>(0, "null_async")
                .await
                .err()
                .expect("expected null error")
        });
        assert!(null_err.contains("null"), "got: {null_err}");
        let missing_err = crate::block_on_async(async {
            lock_async_actor::<i64>(u64::MAX, "missing_async")
                .await
                .err()
                .expect("expected missing error")
        });
        assert!(missing_err.contains("not registered"), "got: {missing_err}");

        assert_eq!(drops.load(Ordering::SeqCst), 0);
        assert!(release_actor_ptr(ptr));
        assert_eq!(drops.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn async_rw_actor_allows_concurrent_async_reads_and_exclusive_writes() {
        use std::sync::atomic::AtomicUsize;
        use std::sync::Arc;
        use std::time::Duration;

        struct AsyncRwProbe {
            count: i64,
            active_readers: AtomicI64,
            peak_readers: AtomicI64,
            active_writers: AtomicI64,
            overlap_violations: AtomicI64,
            drops: Arc<AtomicUsize>,
        }
        impl Drop for AsyncRwProbe {
            fn drop(&mut self) {
                self.drops.fetch_add(1, Ordering::SeqCst);
            }
        }

        let drops = Arc::new(AtomicUsize::new(0));
        let (st_ok, bytes_ok) = unsafe {
            take_result(run_async_rw_factory_callback("AsyncRwProbe::new", || {
                Ok(AsyncRwProbe {
                    count: 5,
                    active_readers: AtomicI64::new(0),
                    peak_readers: AtomicI64::new(0),
                    active_writers: AtomicI64::new(0),
                    overlap_violations: AtomicI64::new(0),
                    drops: Arc::clone(&drops),
                })
            }))
        };
        assert_eq!(st_ok, rayrust_sys::RAY_CALLBACK_OK);
        let ptr: u64 = crate::serialize::deserialize(&bytes_ok).unwrap();

        // 4 条线程各自通过 block_on_async 持读锁并在异步屏障处汇合，验证跨 .await 真并行。
        let barrier = Arc::new(tokio::sync::Barrier::new(4));
        std::thread::scope(|s| {
            for _ in 0..4 {
                let b = Arc::clone(&barrier);
                s.spawn(move || {
                    crate::block_on_async(async {
                        let guard =
                            lock_async_actor_rw_read::<AsyncRwProbe>(ptr, "AsyncRwProbe::read")
                                .await
                                .unwrap();
                        if guard.active_writers.load(Ordering::SeqCst) != 0 {
                            guard.overlap_violations.fetch_add(1, Ordering::SeqCst);
                        }
                        let cur = guard.active_readers.fetch_add(1, Ordering::SeqCst) + 1;
                        guard.peak_readers.fetch_max(cur, Ordering::SeqCst);
                        tokio::time::timeout(Duration::from_secs(5), b.wait())
                            .await
                            .expect("concurrent async reads should pass barrier without deadlock");
                        guard.active_readers.fetch_sub(1, Ordering::SeqCst);
                    });
                });
            }
        });

        let peak =
            with_async_actor_rw_read_sync::<AsyncRwProbe, _>(ptr, "AsyncRwProbe::peak", |st| {
                st.peak_readers.load(Ordering::SeqCst)
            })
            .unwrap();
        assert!(
            peak >= 2,
            "expected concurrent async reads peak >= 2, got {peak}"
        );

        // 混合并发异步读写与同步读写，验证写锁独占。
        std::thread::scope(|s| {
            for t in 0..4 {
                s.spawn(move || {
                    for i in 0..8 {
                        match (t + i) % 4 {
                            0 => {
                                crate::block_on_async(async {
                                    let mut guard = lock_async_actor_rw_write::<AsyncRwProbe>(
                                        ptr,
                                        "AsyncRwProbe::async_write",
                                    )
                                    .await
                                    .unwrap();
                                    let w =
                                        guard.active_writers.fetch_add(1, Ordering::SeqCst) + 1;
                                    if w != 1 || guard.active_readers.load(Ordering::SeqCst) != 0 {
                                        guard.overlap_violations.fetch_add(1, Ordering::SeqCst);
                                    }
                                    tokio::time::sleep(Duration::from_millis(2)).await;
                                    guard.count += 1;
                                    guard.active_writers.fetch_sub(1, Ordering::SeqCst);
                                });
                            }
                            1 => {
                                with_async_actor_rw_write_sync::<AsyncRwProbe, _>(
                                    ptr,
                                    "AsyncRwProbe::sync_write",
                                    |st| {
                                        let w =
                                            st.active_writers.fetch_add(1, Ordering::SeqCst) + 1;
                                        if w != 1 || st.active_readers.load(Ordering::SeqCst) != 0
                                        {
                                            st.overlap_violations.fetch_add(1, Ordering::SeqCst);
                                        }
                                        st.count += 1;
                                        st.active_writers.fetch_sub(1, Ordering::SeqCst);
                                    },
                                )
                                .unwrap();
                            }
                            2 => {
                                crate::block_on_async(async {
                                    let guard = lock_async_actor_rw_read::<AsyncRwProbe>(
                                        ptr,
                                        "AsyncRwProbe::async_read",
                                    )
                                    .await
                                    .unwrap();
                                    guard.active_readers.fetch_add(1, Ordering::SeqCst);
                                    if guard.active_writers.load(Ordering::SeqCst) != 0 {
                                        guard.overlap_violations.fetch_add(1, Ordering::SeqCst);
                                    }
                                    tokio::time::sleep(Duration::from_millis(1)).await;
                                    guard.active_readers.fetch_sub(1, Ordering::SeqCst);
                                });
                            }
                            _ => {
                                with_async_actor_rw_read_sync::<AsyncRwProbe, _>(
                                    ptr,
                                    "AsyncRwProbe::sync_read",
                                    |st| {
                                        st.active_readers.fetch_add(1, Ordering::SeqCst);
                                        if st.active_writers.load(Ordering::SeqCst) != 0 {
                                            st.overlap_violations.fetch_add(1, Ordering::SeqCst);
                                        }
                                        st.active_readers.fetch_sub(1, Ordering::SeqCst);
                                    },
                                )
                                .unwrap();
                            }
                        }
                    }
                });
            }
        });

        let (count, violations) =
            with_async_actor_rw_read_sync::<AsyncRwProbe, _>(ptr, "AsyncRwProbe::verify", |st| {
                (st.count, st.overlap_violations.load(Ordering::SeqCst))
            })
            .unwrap();
        assert_eq!(count, 5 + 16);
        assert_eq!(violations, 0);

        // 在多线程与单线程 tokio 运行时上下文内调用同步写桥接均正常完成。
        let in_mt_w = crate::block_on_async(async {
            with_async_actor_rw_write_sync::<AsyncRwProbe, i64>(ptr, "in_mt_rw", |st| {
                st.count += 1;
                st.count
            })
            .unwrap()
        });
        assert_eq!(in_mt_w, 22);
        let ct_rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let in_ct_w = ct_rt.block_on(async {
            with_async_actor_rw_write_sync::<AsyncRwProbe, i64>(ptr, "in_ct_rw", |st| {
                st.count += 1;
                st.count
            })
            .unwrap()
        });
        assert_eq!(in_ct_w, 23);

        // 持异步写锁期间 panic 后，锁和重入表都干净恢复。
        let panic_res = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            crate::block_on_async(async {
                let mut guard = lock_async_actor_rw_write::<AsyncRwProbe>(ptr, "AsyncRwProbe::boom")
                    .await
                    .unwrap();
                guard.count += 10;
                tokio::time::sleep(Duration::from_millis(1)).await;
                panic!("async rw write panic");
            });
        }));
        assert!(panic_res.is_err());

        let after_panic = crate::block_on_async(async {
            let guard = lock_async_actor_rw_read::<AsyncRwProbe>(ptr, "AsyncRwProbe::after")
                .await
                .unwrap();
            guard.count
        });
        assert_eq!(after_panic, 33);

        // 同线程重入返回 Err。
        let reenter_err = crate::block_on_async(async {
            let _guard = lock_async_actor_rw_read::<AsyncRwProbe>(ptr, "outer_async_rw")
                .await
                .unwrap();
            lock_async_actor_rw_write::<AsyncRwProbe>(ptr, "inner_async_rw")
                .await
                .err()
                .expect("expected reentrancy error")
        });
        assert!(reenter_err.contains("not reentrant"), "got: {reenter_err}");

        assert_eq!(drops.load(Ordering::SeqCst), 0);
        assert!(release_actor_ptr(ptr));
        assert_eq!(drops.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn mismatched_actor_state_type_and_concurrent_release_are_safe() {
        use std::sync::atomic::AtomicUsize;
        use std::sync::Arc;

        struct DropCounter(Arc<AtomicUsize>);
        impl Drop for DropCounter {
            fn drop(&mut self) {
                self.0.fetch_add(1, Ordering::SeqCst);
            }
        }

        // 1. 跨 actor 类型与跨锁模式误用句柄全部安全返回 Err，绝不触发类型混淆。
        let mutex_id = into_actor_ptr(42i64);
        let rw_id = into_rw_actor_ptr(42i64);
        let async_id = into_async_actor_ptr(42i64);
        let async_rw_id = into_async_rw_actor_ptr(42i64);

        let err_wrong_t = with_actor_ref::<String, usize>(mutex_id, "wrong_t", |s| s.len())
            .unwrap_err();
        assert!(err_wrong_t.contains("mismatched state type"), "got: {err_wrong_t}");

        let err_wrong_lock =
            with_actor_rw_read::<i64, i64>(mutex_id, "mutex_as_rw", |v| *v).unwrap_err();
        assert!(
            err_wrong_lock.contains("mismatched state type"),
            "got: {err_wrong_lock}"
        );

        let err_rw_as_mutex =
            with_actor_mut::<i64, i64>(rw_id, "rw_as_mutex", |v| *v).unwrap_err();
        assert!(
            err_rw_as_mutex.contains("mismatched state type"),
            "got: {err_rw_as_mutex}"
        );

        let err_async_mismatch = crate::block_on_async(async {
            lock_async_actor::<i64>(async_rw_id, "async_rw_as_mutex")
                .await
                .err()
                .expect("expected mismatch")
        });
        assert!(
            err_async_mismatch.contains("mismatched state type"),
            "got: {err_async_mismatch}"
        );

        assert!(release_actor_ptr(mutex_id));
        assert!(release_actor_ptr(rw_id));
        assert!(release_actor_ptr(async_id));
        assert!(release_actor_ptr(async_rw_id));

        // 2. 在途异步守卫存活期间调用 release_actor_ptr 不会释放底层实例，直到守卫释放才析构。
        let drops = Arc::new(AtomicUsize::new(0));
        let live_id = into_async_actor_ptr(DropCounter(Arc::clone(&drops)));
        crate::block_on_async(async {
            let guard = lock_async_actor::<DropCounter>(live_id, "hold_across_release")
                .await
                .unwrap();
            assert!(release_actor_ptr(live_id));
            // 守卫仍持有 Arc 克隆，实例此时未析构。
            assert_eq!(drops.load(Ordering::SeqCst), 0);
            // 释放后新查找必须失败。
            assert!(
                with_async_actor_ref_sync::<DropCounter, ()>(live_id, "after_release", |_| ())
                    .is_err()
            );
            drop(guard);
            assert_eq!(drops.load(Ordering::SeqCst), 1);
        });

        // 3. 句柄 ID 单调递增永不复用（零 ABA）：释放 id1 后立即新建同类型状态必须分配不同 ID，
        //    重复 release_actor_ptr(id1) 返回 false 且不影响 id2。
        let id1 = into_actor_ptr(100i64);
        assert!(release_actor_ptr(id1));
        let id2 = into_actor_ptr(200i64);
        assert_ne!(id1, id2, "released actor state ID must never be reused");
        assert!(!release_actor_ptr(id1));
        assert_eq!(
            with_actor_ref::<i64, i64>(id2, "aba_check", |v| *v).unwrap(),
            200
        );
        assert!(release_actor_ptr(id2));
    }

    #[test]
    fn invoke_callback_isolates_current_thread_and_multi_thread_tokio_callers() {
        let run_once = || {
            let arg_bytes = crate::serialize::serialize(&21i64).unwrap();
            let raw_arg = RayBytes {
                data: arg_bytes.as_ptr() as *const c_char,
                len: arg_bytes.len(),
            };
            let res = unsafe {
                invoke_callback(&raw_arg, 1, 1, "test_async_cb", |slices| {
                    run_task_callback("test_async_cb", || {
                        let x: i64 = deserialize_arg(slices[0], 0, "test_async_cb")?;
                        Ok(crate::block_on_async(async move {
                            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
                            x * 2
                        }))
                    })
                })
            };
            let (st, bytes) = unsafe { take_result(res) };
            assert_eq!(st, rayrust_sys::RAY_CALLBACK_OK);
            crate::serialize::deserialize::<i64>(&bytes).unwrap()
        };

        // 1. 普通 OS 线程
        assert_eq!(run_once(), 42);

        // 2. current_thread tokio 运行时主线程 + spawn_blocking 线程
        let ct = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        assert_eq!(ct.block_on(async { run_once() }), 42);
        let ct_blocking = ct
            .block_on(async { tokio::task::spawn_blocking(run_once).await.unwrap() });
        assert_eq!(ct_blocking, 42);

        // 3. multi_thread tokio 运行时 worker 线程 + spawn_blocking 线程
        let mt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap();
        assert_eq!(mt.block_on(async { run_once() }), 42);
        let mt_blocking = mt
            .block_on(async { tokio::task::spawn_blocking(run_once).await.unwrap() });
        assert_eq!(mt_blocking, 42);
    }
}
