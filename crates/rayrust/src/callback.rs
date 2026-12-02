//! Runtime support for Rust `extern "C"` callbacks: argument unpacking, deserialization,
//! actor state locking, and panic catching.
//!
//! This module centralizes the logic called by `#[remote]` and `#[actor]` generated callbacks:
//! - Return buffers are allocated with `libc::malloc` and paired with C's `std::free`,
//!   independent of Rust's `#[global_allocator]`.
//! - [`unpack_args`] and [`deserialize_arg`] turn null pointers, wrong argument counts, and
//!   decoding errors into `Err(String)`.
//! - [`into_actor_ptr`], [`with_actor_ref`], and [`with_actor_mut`] store actor state in
//!   `Box<std::sync::Mutex<T>>` (enforcing `T: Send + 'static`) and serialize access.
//! - [`run_task_callback`], [`run_factory_callback`], and [`run_member_callback`] wrap execution
//!   and serialization in `catch_unwind` so panics never unwind across `extern "C"`.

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

/// actor 状态的类型无关析构函数。
type ActorDropper = unsafe fn(u64);

fn actor_droppers()
    -> &'static std::sync::Mutex<std::collections::HashMap<u64, ActorDropper>> {
    static DROPPERS: std::sync::OnceLock<
        std::sync::Mutex<std::collections::HashMap<u64, ActorDropper>>,
    > = std::sync::OnceLock::new();
    DROPPERS.get_or_init(|| std::sync::Mutex::new(std::collections::HashMap::new()))
}

unsafe fn drop_actor_box<T: Send + 'static>(actor_ptr: u64) {
    drop(Box::from_raw(actor_ptr as *mut std::sync::Mutex<T>));
}

/// Box a newly constructed actor instance in `Box<std::sync::Mutex<T>>` and return its raw
/// pointer as a `u64`.
///
/// The `T: Send + 'static` bound rejects `!Send` types at compile time. The pointer is recorded
/// alongside a type-erased dropper so [`release_actor_ptr`] and [`release_all_actor_ptrs`] can
/// reclaim the `Box` and run `T::drop`.
pub fn into_actor_ptr<T: Send + 'static>(instance: T) -> u64 {
    let ptr = Box::into_raw(Box::new(std::sync::Mutex::new(instance))) as u64;
    let mut map = actor_droppers()
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    let _ = map.insert(ptr, drop_actor_box::<T>);
    ptr
}

/// 执行一个 actor 状态的析构。
///
/// `T::drop` 里 panic 不能向外拍：`release_all_actor_ptrs` 在一个循环里跑，一次 panic
/// 会让剩下的 actor 状态永久泄漏（登记项已经被 drain 走了）。析构路径本身也不该
/// 把 panic 传给调用方。
fn run_actor_dropper(drop_fn: ActorDropper, ptr: u64) {
    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| unsafe {
        drop_fn(ptr)
    }));
    if result.is_err() {
        // eprintln 在 stderr 写失败时自己 panic；诊断路径不能再引入一个能穿出
        // 析构路径的 panic，包一层。
        let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            eprintln!(
                "[rayrust] panic while dropping actor state at {ptr:#x}; that actor's state may \
                 be only partially dropped"
            );
        }));
    }
}

/// Drop an actor state created by [`into_actor_ptr`], returning whether an entry was freed.
///
/// Repeated calls are safe: the first call removes the registry entry and subsequent calls are
/// no-ops.
///
/// Callers must ensure no callbacks for this actor are still in flight (runtime shutdown drains
/// callbacks before calling this).
pub fn release_actor_ptr(actor_ptr: u64) -> bool {
    let dropper = {
        let mut map = actor_droppers()
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        map.remove(&actor_ptr)
    };
    match dropper {
        Some(drop_fn) => {
            run_actor_dropper(drop_fn, actor_ptr);
            true
        }
        None => false,
    }
}

/// Drop every actor state still registered in this process.
///
/// Invoked during `Ray` runtime shutdown after in-flight callbacks have drained so `T::drop` runs
/// deterministically even when Ray does not provide an actor destructor callback.
///
/// Direct callers must ensure the same synchronization precondition as [`release_actor_ptr`]:
/// wait for all in-flight actor callbacks to finish and ensure no new callbacks start while
/// states are being dropped, or destruction will race with live mutex borrows.
pub fn release_all_actor_ptrs() {
    let entries: Vec<(u64, ActorDropper)> = {
        let mut map = actor_droppers()
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        map.drain().collect()
    };
    for (ptr, drop_fn) in entries {
        run_actor_dropper(drop_fn, ptr);
    }
}

// 当前线程已持锁的 actor 指针集合，用于把同一线程上的重入锁变成可报告的 `Err`
// 而不是永久死锁。
thread_local! {
    static HELD_ACTORS: std::cell::RefCell<std::collections::HashSet<u64>> =
        std::cell::RefCell::new(std::collections::HashSet::new());
}

struct HeldActor(u64);

impl Drop for HeldActor {
    fn drop(&mut self) {
        HELD_ACTORS.with(|held| {
            held.borrow_mut().remove(&self.0);
        });
    }
}

fn hold_actor(actor_ptr: u64, context: &str) -> Result<HeldActor, String> {
    let reentered = HELD_ACTORS.with(|held| !held.borrow_mut().insert(actor_ptr));
    if reentered {
        return Err(format!(
            "actor {actor_ptr:#x} is already being called on this thread in {context}: \
             actor methods are not reentrant (the state mutex is non-reentrant and would \
             deadlock)"
        ));
    }
    Ok(HeldActor(actor_ptr))
}

unsafe fn actor_mutex<'a, T: Send + 'static>(
    actor_ptr: u64,
    context: &str,
) -> Result<&'a std::sync::Mutex<T>, String> {
    if actor_ptr == 0 {
        return Err(format!("actor pointer is null in {context}"));
    }
    let ptr = actor_ptr as *const std::sync::Mutex<T>;
    let align = std::mem::align_of::<std::sync::Mutex<T>>();
    if (ptr as usize) % align != 0 {
        return Err(format!(
            "actor pointer {actor_ptr:#x} is not aligned to {align} bytes in {context}"
        ));
    }
    Ok(&*ptr)
}

/// Lock the actor mutex, borrow the instance as `&T`, and run `f`, releasing the lock as soon as
/// `f` returns.
///
/// Re-entering the same actor on the same thread returns `Err` instead of deadlocking (for
/// example under local-mode synchronous calls). Cross-thread cycles remain the caller's
/// responsibility. A mutex poisoned by an earlier panic is recovered via `into_inner()` with a
/// diagnostic on stderr so subsequent calls can proceed.
///
/// # Safety
///
/// When non-null and properly aligned, `actor_ptr` must be a live `Box<std::sync::Mutex<T>>`
/// pointer produced by [`into_actor_ptr::<T>`] with the **exact same type `T`**.
pub unsafe fn with_actor_ref<T: Send + 'static, R>(
    actor_ptr: u64,
    context: &str,
    f: impl FnOnce(&T) -> R,
) -> Result<R, String> {
    let _held = hold_actor(actor_ptr, context)?;
    let mutex = actor_mutex::<T>(actor_ptr, context)?;
    let guard = match mutex.lock() {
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
    };
    Ok(f(&*guard))
}

/// Lock the actor mutex, borrow the instance as `&mut T`, and run `f`, releasing the lock as
/// soon as `f` returns.
///
/// Same-thread reentrancy returns `Err` and poisoned mutexes are recovered, as in
/// [`with_actor_ref`].
///
/// # Safety
///
/// When non-null and properly aligned, `actor_ptr` must be a live `Box<std::sync::Mutex<T>>`
/// pointer produced by [`into_actor_ptr::<T>`] with the **exact same type `T`**.
pub unsafe fn with_actor_mut<T: Send + 'static, R>(
    actor_ptr: u64,
    context: &str,
    f: impl FnOnce(&mut T) -> R,
) -> Result<R, String> {
    let _held = hold_actor(actor_ptr, context)?;
    let mutex = actor_mutex::<T>(actor_ptr, context)?;
    let mut guard = match mutex.lock() {
        Ok(guard) => guard,
        Err(poisoned) => {
            eprintln!(
                "[rayrust] recovering actor state mutex poisoned by an earlier panic in {context}"
            );
            poisoned.into_inner()
        }
    };
    Ok(f(&mut *guard))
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
    on_ok: impl FnOnce(T) -> R,
) -> RayCallbackResult {
    let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(
        || -> Result<Option<Vec<u8>>, String> {
            crate::actor_exit::clear_exit_request();
            let value = body()?;
            if crate::actor_exit::take_exit_request() {
                return Ok(None);
            }
            let mapped = on_ok(value);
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
            let drop_safe = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                drop(payload);
            }));
            if drop_safe.is_err() {
                eprintln!("[rayrust] panic payload's Drop panicked; it may be partially dropped");
            }
            result
        }
    }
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
        |v| v,
    )
}

/// Execute a `#[actor]` constructor callback inside a `catch_unwind` boundary.
///
/// If the constructor called [`crate::exit_actor`], the newly created instance is dropped
/// immediately and `RAY_CALLBACK_EXIT_OUTSIDE_ACTOR` is returned without leaking a raw pointer;
/// otherwise [`into_actor_ptr`] stores the instance and its `u64` address is serialized.
pub fn run_factory_callback<T: Send + 'static>(
    context: &str,
    body: impl FnOnce() -> Result<T, String>,
) -> RayCallbackResult {
    run_callback_with(
        context,
        rayrust_sys::RAY_CALLBACK_EXIT_OUTSIDE_ACTOR,
        body,
        into_actor_ptr::<T>,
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
        |v| v,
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
            unsafe {
                with_actor_mut::<i64, i64>(ptr, "Actor::add", |v| {
                    *v += delta;
                    *v
                })
            }
        });
        let (status, bytes) = unsafe { take_result(res) };
        assert_eq!(status, rayrust_sys::RAY_CALLBACK_ERROR);
        let msg = String::from_utf8(bytes).unwrap();
        assert!(msg.contains("argument 0 of Actor::add"), "got: {msg}");

        // 紧接着合法调用照常修改状态，互斥锁未中毒。
        let val = unsafe {
            with_actor_mut::<i64, i64>(ptr, "Actor::add", |v| {
                *v += 5;
                *v
            })
        }
        .unwrap();
        assert_eq!(val, 15);
        unsafe { drop(Box::from_raw(ptr as *mut std::sync::Mutex<i64>)) };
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

        // 自定义 panic 载荷在 Drop 内再次 panic!：仍安全返回 RAY_CALLBACK_ERROR。
        struct DropPanic;
        impl Drop for DropPanic {
            fn drop(&mut self) {
                panic!("second panic inside payload drop");
            }
        }
        let (st_drop_panic, _) = unsafe {
            take_result(run_task_callback::<i64>("t_drop_panic", || {
                std::panic::panic_any(DropPanic);
            }))
        };
        assert_eq!(st_drop_panic, rayrust_sys::RAY_CALLBACK_ERROR);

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
        unsafe {
            drop(Box::from_raw(
                actor_ptr as *mut std::sync::Mutex<DropTracked>,
            ))
        };
        assert_eq!(drops_ok.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn with_actor_ref_panic_is_recovered_instead_of_bricking_the_actor() {
        let ptr = into_actor_ptr(42i64);
        let panic_res = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| unsafe {
            with_actor_ref::<i64, ()>(ptr, "read_boom", |_| {
                panic!("inside with_actor_ref");
            })
        }));
        assert!(panic_res.is_err());

        // 中毒的锁被就地恢复：后续调用照常成功，不会让这个 actor 永久失败。
        assert_eq!(
            unsafe { with_actor_ref::<i64, i64>(ptr, "after_ref", |v| *v) }.unwrap(),
            42
        );
        assert_eq!(
            unsafe { with_actor_mut::<i64, i64>(ptr, "after_mut", |v| *v) }.unwrap(),
            42
        );

        // 用登记表释放，而不是 `Box::from_raw`：后者会把这个指针留在 DROPPERS 里。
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
                            unsafe {
                                with_actor_ref::<ProbeState, _>(ptr, "read", |st| {
                                    let cur = st.in_flight.fetch_add(1, Ordering::SeqCst) + 1;
                                    st.peak.fetch_max(cur, Ordering::SeqCst);
                                    std::hint::spin_loop();
                                    st.in_flight.fetch_sub(1, Ordering::SeqCst);
                                })
                                .unwrap();
                            }
                        } else {
                            unsafe {
                                with_actor_mut::<ProbeState, _>(ptr, "inc", |st| {
                                    let cur = st.in_flight.fetch_add(1, Ordering::SeqCst) + 1;
                                    st.peak.fetch_max(cur, Ordering::SeqCst);
                                    st.count += 1;
                                    st.in_flight.fetch_sub(1, Ordering::SeqCst);
                                })
                                .unwrap();
                            }
                        }
                    }
                });
            }
        });

        let (final_count, peak) = unsafe {
            with_actor_ref::<ProbeState, _>(ptr, "check", |st| {
                (st.count, st.peak.load(Ordering::SeqCst))
            })
            .unwrap()
        };
        assert_eq!(peak, 1, "并发进入数超出 1");
        assert_eq!(final_count, 1200);

        // 锁内 panic 使互斥锁中毒，验证后续读/写能通过 into_inner() 恢复继续执行。
        let panic_res = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| unsafe {
            with_actor_mut::<ProbeState, ()>(ptr, "boom", |_| {
                panic!("inside mutex");
            })
        }));
        assert!(panic_res.is_err());

        // 中毒被就地恢复：后续读/写照常成功。
        let count_after =
            unsafe { with_actor_ref::<ProbeState, i64>(ptr, "after", |s| s.count) }.unwrap();
        assert_eq!(count_after, 1200);
        let mutated = unsafe {
            with_actor_mut::<ProbeState, i64>(ptr, "after_mut", |s| {
                s.count += 1;
                s.count
            })
        }
        .unwrap();
        assert_eq!(mutated, 1201);

        // 用登记表释放，而不是 `Box::from_raw`：后者会把指针留在 DROPPERS 里。
        assert!(release_actor_ptr(ptr));

        // 空指针与未对齐指针返回错误。
        let null_err = unsafe { with_actor_ref::<i64, i64>(0, "null_ctx", |v| *v) }.unwrap_err();
        assert!(null_err.contains("null"), "got: {null_err}");
        let unaligned_err =
            unsafe { with_actor_mut::<i64, i64>(1, "unaligned_ctx", |v| *v) }.unwrap_err();
        assert!(unaligned_err.contains("aligned"), "got: {unaligned_err}");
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
}
