//! Rust 侧 `extern "C"` 回调运行时支撑：参数解包、反序列化、Actor 状态互斥与异常捕获。
//!
//! 本模块把过程宏生成的回调逻辑收敛成普通 Rust 函数：
//! - 回调返回缓冲区通过 `libc::malloc` 分配并与 C 侧 `std::free` 配对，独立于 Rust 的
//!   `#[global_allocator]`；
//! - `unpack_args` 与 `deserialize_arg` 将空指针、参数个数不符与解码失败转为 `Err(String)`；
//! - `into_actor_ptr` / `with_actor_ref` / `with_actor_mut` 将 actor 状态包在
//!   `Box<std::sync::Mutex<T>>` 内，约束 `T: Send + 'static` 并串行借用；
//! - `run_task_callback`、`run_factory_callback` 与 `run_member_callback` 以 `catch_unwind`
//!   包裹整个执行与序列化过程，确保任何 `panic!` 都不会跨越 `extern "C"` 边界展开。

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

/// 校验参数数组指针、参数个数及各元素数据指针，返回借用自输入缓冲区的切片列表。
///
/// # Safety
///
/// 当 `arg_count > 0` 且 `args` 非空时，`args` 必须指向至少 `arg_count` 个有效的
/// `RayBytes` 元素；其中 `len > 0` 且 `data` 非空的元素必须指向至少 `len` 字节的可读内存，
/// 且生命周期覆盖返回的切片。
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

/// 反序列化单个参数字节切片，失败时返回带参数下标与调用上下文的错误文本。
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

/// 将新构造的 actor 实例包装进 `Box<std::sync::Mutex<T>>` 并返回裸指针整数值。
///
/// `T: Send + 'static` 在编译期阻止 `!Send` 类型跨线程共享。
/// 指针与类型无关的析构函数一起登记，供 [`release_actor_ptr`] 与
/// [`release_all_actor_ptrs`] 重建 `Box` 并执行 `T::drop`。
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

/// 释放一个由 [`into_actor_ptr`] 产生的 actor 状态，返回是否确实释放过。
///
/// 重复调用安全：第一次拿走了登记项，后续调用找不到就什么也不做。
///
/// 先决条件：此时不再有该 actor 的在途回调。运行时关闭路径在 `shutdown()` 排空后才
/// 调用本函数（见 `Drop for RayInner`），满足这个条件；绕过运行时直接调用的代码
/// 自己保证同步——释放与 `with_actor_ref`/`with_actor_mut` 持锁并发进行的话，
/// 析构会与还在运行的回调竞争同一块内存。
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

/// 释放本进程内所有仍登记的 actor 状态。
///
/// 由 `Ray` 运行时关闭时调用，是 actor 终止到不了这里时唯一能确定性运行 `T::drop` 的
/// 位置（Ray 的 actor 句柄没有销毁回调可挂）。
///
/// 同 [`release_actor_ptr`] 的先决条件：所有 actor 回调已经排空，调用方（运行时
/// 关闭流程）已经保证这一点。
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

/// 持互斥锁以共享引用借用 actor 实例并执行 `f`，锁在 `f` 返回后立即释放。
///
/// 同一线程上重入同一 actor 返回 `Err`：`std::sync::Mutex` 不可重入，std 文档把同线程
/// 二次 `lock()` 定义为未定义的（可能 panic，可能永久死锁），而本地模式的同步提交路径
/// 能真实地走到这种调用。
///
/// 跨线程的循环调用（A 持有 actor X 等待 Y，B 持有 Y 等待 X）只能靠调用方避免：
/// 记录是线程局部的，看不到别的线程持有什么。
///
/// 上一次调用在持锁期间 panic 时，锁中毒会被就地恢复（打一行诊断），不会让这个
/// actor 的后续调用永久失败。
///
/// # Safety
///
/// `actor_ptr` 若非空且满足对齐要求，必须是由 [`into_actor_ptr::<T>`] 产生且尚未释放的
/// `Box<std::sync::Mutex<T>>` 指针，且 `T` 必须与产生它时用的是**同一个类型**：指针以
/// `u64` 往返，类型信息不随指针传递，对不上的 `T` 会把同一块内存静默地错误解释。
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

/// 持互斥锁以独占引用借用 actor 实例并执行 `f`，锁在 `f` 返回后立即释放。
///
/// 同一线程上重入同一 actor 返回 `Err`，理由同 [`with_actor_ref`]。
///
/// # Safety
///
/// `actor_ptr` 若非空且满足对齐要求，必须是由 [`into_actor_ptr::<T>`] 产生且尚未释放的
/// `Box<std::sync::Mutex<T>>` 指针，且 `T` 必须与产生它时用的是**同一个类型**。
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

/// 在 `catch_unwind` 边界内执行 `#[remote]` 任务回调。
///
/// 若函数体内部调用了 [`crate::exit_actor`]，返回 `RAY_CALLBACK_EXIT_OUTSIDE_ACTOR`。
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

/// 在 `catch_unwind` 边界内执行 `#[actor]` 构造函数回调。
///
/// 在检测到 [`crate::exit_actor`] 时直接析构新构造的实例并返回
/// `RAY_CALLBACK_EXIT_OUTSIDE_ACTOR`，不会将其包装为裸指针而泄漏；仅在未请求退出时
/// 调用 [`into_actor_ptr`] 并序列化 `u64`。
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

/// 在 `catch_unwind` 边界内执行 `#[actor]` 成员方法回调。
///
/// 若方法体内部调用了 [`crate::exit_actor`]，返回 `RAY_CALLBACK_INTENTIONAL_EXIT`。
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
