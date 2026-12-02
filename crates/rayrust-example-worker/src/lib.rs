//! Example Rust cdylib worker for Ray cluster mode.
//!
//! This crate compiles to `librayrust_worker.so`.
//! When the Ray C++ worker process loads this .so via `boost::dll`:
//!   1. `#[ctor]` constructors auto-register each `#[remote]` function
//!   2. `boost::dll` resolves `TaskExecutionHandler` / `GetRemoteFunctions` /
//!      `InitRayRuntime` via `libray_api.so` (`DT_NEEDED`)
//!   3. `GetRemoteFunctions()` returns the registered functions
//!   4. Worker executes Rust remote tasks and actors, and callbacks inside
//!      this `.so` reach the worker runtime via `AbstractRayRuntime::GetInstance()`

use rayrust::remote;

/// Simple addition task.
#[remote]
pub fn add(a: i32, b: i32) -> i32 {
    a + b
}

/// Greeting task.
#[remote]
pub fn greet(name: String) -> String {
    format!("Hello, {} from Rust worker!", name)
}

/// Multiply task.
#[remote]
pub fn multiply(a: i64, b: i64) -> i64 {
    a * b
}

/// Non-commutative task: a wrong argument order gives a different result.
#[remote]
pub fn sub(a: i32, b: i32) -> i32 {
    a - b
}

/// CPU-intensive: sum of 0..n.
#[remote]
pub fn compute(n: i64) -> i64 {
    (0..n).sum()
}

/// Async task: simulates I/O with sleep, then returns sum.
#[remote]
pub async fn async_sum(a: i64, b: i64) -> i64 {
    tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    a + b
}

/// Return the received byte vector unchanged.
///
/// The returned bytes carry no nested-reference owner metadata: in cluster mode, reading a
/// returned object ID on the driver yields `ObjectUnknownOwner` when the driver's CoreWorker
/// has no owner entry for it (it still succeeds if the driver already holds the owner reference).
#[remote]
pub fn return_id_bytes(id: Vec<u8>) -> Vec<u8> {
    id
}

/// Read an environment variable in the worker process to verify task-level `runtime_env.env_vars`.
#[remote]
pub fn env_check(name: String) -> Option<String> {
    std::env::var(&name).ok()
}

/// Sleep for `seconds` to hold a CPU slot when testing placement group and resource scheduling.
#[remote]
pub fn sleep_for(seconds: f64) -> i64 {
    std::thread::sleep(std::time::Duration::from_secs_f64(seconds));
    0
}

/// Call `exit_actor()` from a regular task; this must fail in cluster mode because intentional
/// actor exit is only valid inside an actor method.
#[remote]
pub fn exit_from_task() -> i64 {
    rayrust::exit_actor();
    1
}

/// Exercise actor handle handoff inside a worker process.
///
/// Restores the serialized handle via `ActorHandle::from_serialized` and invokes `Counter::get`
/// via `ray_actor_call` using the raw actor ID, returning both inputs and both outcome strings.
#[remote]
pub fn handle_handoff(serialized: Vec<u8>, raw_id: Vec<u8>) -> (Vec<u8>, Vec<u8>, String, String) {
    let restored = match rayrust::ActorHandle::from_serialized(&serialized) {
        Ok(handle) => format!("Ok({}-byte id)", handle.id().len()),
        Err(error) => format!("Err({})", error),
    };
    let called = call_actor_by_raw_id(&raw_id);
    (serialized, raw_id, restored, called)
}

/// 用裸 actor id 提交一次方法调用：走 `Ray::actor_call` 用的同一个 C 入口。工人进程
/// 里没有 `Ray` 句柄可用，所以这里直接调 FFI。
fn call_actor_by_raw_id(actor_id: &[u8]) -> String {
    let method = rayrust::sys::to_cstring("__rayrust_actor_factory_counter::get")
        .expect("static method name");
    let mut out = unsafe {
        rayrust::sys::ray_actor_call(
            actor_id.as_ptr() as *const std::os::raw::c_char,
            actor_id.len(),
            method.as_ptr(),
            std::ptr::null(),
            0,
            std::ptr::null(),
            0,
        )
    };
    if out.data.is_null() {
        let message = rayrust::sys::last_error().unwrap_or_else(|| "no error recorded".to_string());
        return format!("Err({})", message);
    }
    let len = out.len;
    unsafe { rayrust::sys::ray_free_bytes(&mut out) };
    format!("Ok({}-byte object id)", len)
}

/// Read a driver-created object from inside a worker via `ObjectRef::from(id).get()`.
///
/// `_pinned` passes the same object by reference so Ray registers a borrowed owner address for
/// `id` on this worker before `get()` runs.
#[remote]
pub fn read_driver_object(_pinned: i64, id: Vec<u8>) -> Result<i64, String> {
    rayrust::ObjectRef::<i64>::from(id)
        .get()
        .map_err(|e| format!("{:?}", e))
}

/// Store an `i64` in the object store from inside a worker via `ray_put` and read it back.
#[remote]
pub fn put_in_worker(value: i64) -> Result<(Vec<u8>, i64), String> {
    let data = rayrust::serialize(&value).map_err(|e| format!("{:?}", e))?;
    rayrust::sys::clear_error();
    let raw =
        unsafe { rayrust::sys::ray_put(data.as_ptr() as *const std::os::raw::c_char, data.len()) };
    let guard = unsafe { rayrust::sys::CBytesGuard::from_owned_ffi(raw) }.ok_or_else(|| {
        let msg = rayrust::sys::last_error().unwrap_or_else(|| "unknown FFI error".to_string());
        format!("ray_put: {}", msg)
    })?;
    let id = guard.as_slice().to_vec();
    let read_back = rayrust::ObjectRef::<i64>::from(id.clone())
        .get()
        .map_err(|e| format!("{:?}", e))?;
    Ok((id, read_back))
}

/// Store an XLANG-framed `i64` from inside a worker via `ray_put_xlang` and decode it back.
#[remote]
pub fn put_xlang_in_worker(value: i64) -> Result<(Vec<u8>, i64), String> {
    let data = rayrust::serialize_xlang(&value).map_err(|e| format!("{:?}", e))?;
    rayrust::sys::clear_error();
    let raw = unsafe {
        rayrust::sys::ray_put_xlang(data.as_ptr() as *const std::os::raw::c_char, data.len())
    };
    let id_guard = unsafe { rayrust::sys::CBytesGuard::from_owned_ffi(raw) }.ok_or_else(|| {
        let msg = rayrust::sys::last_error().unwrap_or_else(|| "unknown FFI error".to_string());
        format!("ray_put_xlang: {}", msg)
    })?;
    let id = id_guard.as_slice().to_vec();
    rayrust::sys::clear_error();
    let got = unsafe {
        rayrust::sys::ray_get(id.as_ptr() as *const std::os::raw::c_char, id.len(), 10_000)
    };
    let val_guard = unsafe { rayrust::sys::CBytesGuard::from_owned_ffi(got) }.ok_or_else(|| {
        let msg = rayrust::sys::last_error().unwrap_or_else(|| "unknown FFI error".to_string());
        format!("ray_get: {}", msg)
    })?;
    let read_back =
        rayrust::deserialize_xlang::<i64>(val_guard.as_slice()).map_err(|e| format!("{:?}", e))?;
    Ok((id, read_back))
}

/// Submit a nested `multiply(value, 7)` task from inside a worker and return its object ID and value.
#[remote]
pub fn submit_nested(value: i64) -> Result<(Vec<u8>, i64), String> {
    let arg_a = rayrust::serialize(&value).map_err(|e| format!("{:?}", e))?;
    let arg_b = rayrust::serialize(&7i64).map_err(|e| format!("{:?}", e))?;
    let args = rayrust::sys::build_args_array(&[&arg_a, &arg_b]);
    let func_c = rayrust::sys::to_cstring("multiply").expect("static function name");
    rayrust::sys::clear_error();
    let raw = unsafe {
        rayrust::sys::ray_task_call_with_options(
            func_c.as_ptr(),
            args.as_ptr(),
            args.len(),
            std::ptr::null(),
            0,
            std::ptr::null(),
        )
    };
    let guard = unsafe { rayrust::sys::CBytesGuard::from_owned_ffi(raw) }.ok_or_else(|| {
        let msg = rayrust::sys::last_error().unwrap_or_else(|| "unknown FFI error".to_string());
        format!("ray_task_call_with_options: {}", msg)
    })?;
    let id = guard.as_slice().to_vec();
    let product = rayrust::ObjectRef::<i64>::from(id.clone())
        .get_timeout(10_000)
        .map_err(|e| format!("{:?}", e))?;
    Ok((id, product))
}

/// Restore a serialized `Counter` handle inside a worker, invoke `Counter::increment(n)`,
/// and return the result object ID and updated value.
#[remote]
pub fn call_actor_in_worker(serialized_handle: Vec<u8>, n: i64) -> Result<(Vec<u8>, i64), String> {
    let handle = rayrust::ActorHandle::from_serialized(&serialized_handle)
        .map_err(|e| format!("{:?}", e))?;
    let arg_n = rayrust::serialize(&n).map_err(|e| format!("{:?}", e))?;
    let args = rayrust::sys::build_args_array(&[&arg_n]);
    let method = rayrust::sys::to_cstring("__rayrust_actor_factory_counter::increment")
        .expect("static method name");
    rayrust::sys::clear_error();
    let raw = unsafe {
        rayrust::sys::ray_actor_call(
            handle.id().as_ptr() as *const std::os::raw::c_char,
            handle.id().len(),
            method.as_ptr(),
            args.as_ptr(),
            args.len(),
            std::ptr::null(),
            0,
        )
    };
    let guard = unsafe { rayrust::sys::CBytesGuard::from_owned_ffi(raw) }.ok_or_else(|| {
        let msg = rayrust::sys::last_error().unwrap_or_else(|| "unknown FFI error".to_string());
        format!("ray_actor_call: {}", msg)
    })?;
    let id = guard.as_slice().to_vec();
    let updated = rayrust::ObjectRef::<i64>::from(id.clone())
        .get_timeout(10_000)
        .map_err(|e| format!("{:?}", e))?;
    Ok((id, updated))
}

/// Verify that `Ray::local()`, `Ray::connect(...)`, and `ray_init` are all rejected inside a
/// Ray worker process without tearing down the worker runtime.
#[remote]
pub fn verify_worker_connect_refused() -> Result<String, String> {
    if unsafe { rayrust::sys::ray_runtime_is_borrowed() } == 0 {
        return Err("expected ray_runtime_is_borrowed() == 1 inside worker".to_string());
    }

    match rayrust::Ray::local() {
        Err(rayrust::RayError::Runtime(msg)) if msg.contains("worker process") => {}
        Ok(_) => return Err("Ray::local() unexpectedly succeeded inside worker".to_string()),
        Err(other) => {
            return Err(format!(
                "Ray::local() in worker returned unexpected error: {other:?}"
            ));
        }
    }

    match rayrust::Ray::connect(&rayrust::RayConfig::new("127.0.0.1:6379")) {
        Err(rayrust::RayError::Runtime(msg)) if msg.contains("worker process") => {}
        Ok(_) => return Err("Ray::connect() unexpectedly succeeded inside worker".to_string()),
        Err(other) => {
            return Err(format!(
                "Ray::connect() in worker returned unexpected error: {other:?}"
            ));
        }
    }

    rayrust::sys::clear_error();
    let rc = unsafe {
        rayrust::sys::ray_init(
            std::ptr::null(),
            1,
            std::ptr::null(),
            std::ptr::null(),
            std::ptr::null(),
            std::ptr::null(),
            0,
            std::ptr::null(),
        )
    };
    if rc == 0 {
        return Err("ray_init() unexpectedly succeeded inside worker".to_string());
    }
    if rayrust::sys::last_error_kind() != rayrust::sys::ErrorKind::Runtime {
        return Err(format!(
            "ray_init() error kind mismatch: {:?}, msg={:?}",
            rayrust::sys::last_error_kind(),
            rayrust::sys::last_error()
        ));
    }

    Ok("worker_connect_refused_ok".to_string())
}

/// Verify that `ActorHandle::from_serialized` followed by `ActorHandle::serialize` works
/// under a borrowed worker runtime.
#[remote]
pub fn verify_worker_actor_registry(serialized_handle: Vec<u8>) -> Result<Vec<u8>, String> {
    let handle = rayrust::ActorHandle::from_serialized(&serialized_handle)
        .map_err(|e| format!("from_serialized: {e:?}"))?;
    let reserialized = handle
        .serialize()
        .map_err(|e| format!("serialize after from_serialized: {e:?}"))?;
    if reserialized.is_empty() {
        return Err("reserialized actor handle is empty".to_string());
    }
    Ok(reserialized)
}

// ─── 健全性与回调错误通道测试用任务与 actor ──────────────────

/// Trigger a panic inside a sync `#[remote]` task to verify error propagation and worker survival.
#[remote]
pub fn soundness_panic_sync(msg: String) -> i64 {
    panic!("{}", msg);
}

/// Trigger a panic inside a sync `#[remote]` task returning `()`.
#[remote]
pub fn soundness_panic_unit(msg: String) {
    panic!("{}", msg);
}

/// Trigger a panic after an `.await` inside an `async` `#[remote]` task.
#[remote]
pub async fn soundness_panic_async(msg: String) -> i64 {
    tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    panic!("{}", msg);
}

/// Echo an `i32`; used to verify argument validation errors and worker liveness after failures.
#[remote]
pub fn soundness_echo_i32(x: i32) -> i32 {
    x
}

/// 并发互斥与错误/panic 恢复测试用 actor。
struct SoundnessActor {
    value: i64,
    in_flight: std::sync::atomic::AtomicI64,
    peak_in_flight: std::sync::atomic::AtomicI64,
}

#[rayrust::actor]
impl SoundnessActor {
    fn new(start: i64) -> Self {
        SoundnessActor {
            value: start,
            in_flight: std::sync::atomic::AtomicI64::new(0),
            peak_in_flight: std::sync::atomic::AtomicI64::new(0),
        }
    }

    fn sleep_and_add(&mut self, n: i64, sleep_ms: u64) -> (i64, i64) {
        use std::sync::atomic::Ordering;
        let cur = self.in_flight.fetch_add(1, Ordering::SeqCst) + 1;
        self.peak_in_flight.fetch_max(cur, Ordering::SeqCst);
        std::thread::sleep(std::time::Duration::from_millis(sleep_ms));
        self.value += n;
        let val = self.value;
        self.in_flight.fetch_sub(1, Ordering::SeqCst);
        (val, self.peak_in_flight.load(Ordering::SeqCst))
    }

    fn read_state(&self) -> (i64, i64) {
        use std::sync::atomic::Ordering;
        let cur = self.in_flight.fetch_add(1, Ordering::SeqCst) + 1;
        self.peak_in_flight.fetch_max(cur, Ordering::SeqCst);
        std::thread::sleep(std::time::Duration::from_millis(10));
        let res = (self.value, self.peak_in_flight.load(Ordering::SeqCst));
        self.in_flight.fetch_sub(1, Ordering::SeqCst);
        res
    }

    fn add_and_pid(&mut self, n: i64) -> (i64, u32) {
        self.value += n;
        (self.value, std::process::id())
    }

    fn get_value(&self) -> i64 {
        self.value
    }

    fn panic_method(&mut self, msg: String) -> i64 {
        panic!("{}", msg);
    }

    fn panic_unit_method(&mut self, msg: String) {
        panic!("{}", msg);
    }

    fn worker_pid() -> u32 {
        std::process::id()
    }
}

/// 构造函数必然 `panic!` 的 actor，用于测试构造失败时的异常传播与进程存活。
struct PanickingCtorActor {
    _unused: i64,
}

#[rayrust::actor]
impl PanickingCtorActor {
    fn new(msg: String) -> Self {
        panic!("{}", msg);
    }

    fn ping(&self) -> i64 {
        1
    }
}

// ─── Rust Actor: Counter (using #[rayrust::actor] macro) ───────

/// A simple counter actor.
struct Counter {
    value: i64,
}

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

    fn reset(&mut self) {
        self.value = 0;
    }
}

// ─── 读环境变量的 actor ─────────────────────────────────────

/// `read` 直接读工人进程自己的环境变量：actor 创建时带的 runtime_env 里的
/// `env_vars` 是否真的装到了工人进程，由它交回的值判定。这个 actor 没有状态，
/// 每个方法都在同一个进程里读同一份环境。
struct EnvReader;

#[rayrust::actor]
impl EnvReader {
    fn new() -> Self {
        EnvReader
    }

    fn read(&self, name: String) -> Option<String> {
        std::env::var(&name).ok()
    }
}

// ─── 能结束自己的 actor ──────────────────────────────────────

/// `exit()` 调用 `rayrust::exit_actor()` 结束自己；`get()` 是接管普通方法的对照组：
/// actor 退出之后它必须失败，并借此证明没有按 `max_restarts` 重启。
struct SelfExiting {
    value: i64,
}

#[rayrust::actor]
impl SelfExiting {
    fn new(start: i64) -> Self {
        SelfExiting { value: start }
    }

    fn get(&self) -> i64 {
        self.value
    }

    fn increment(&mut self, n: i64) -> i64 {
        self.value += n;
        self.value
    }

    fn exit(&self) {
        rayrust::exit_actor();
    }

    // 返回值的方法里调用 `exit_actor()`：本地模式用它验证「调用是空操作」这条，
    // 因为方法自己的返回值会被解出来（退出状态路径上那里得到的是 `Serialization` 错误）。
    fn increment_and_exit(&mut self, n: i64) -> i64 {
        self.value += n;
        rayrust::exit_actor();
        self.value
    }
}

// ─── 构造函数里退出 ─────────────────────────────────────────

/// 在 `new()` 里调用 `rayrust::exit_actor()` 的 actor。集群模式下创建任务因此失败，
/// 本地模式下那个调用是空操作、actor 正常创建。
struct CtorExiting {
    value: i64,
}

#[rayrust::actor]
impl CtorExiting {
    fn new(start: i64) -> Self {
        rayrust::exit_actor();
        CtorExiting { value: start }
    }

    fn get(&self) -> i64 {
        self.value
    }
}

// ─── Metrics 远程任务与 Actor 验证 ──────────────────────────

static WORKER_METRIC_COUNTER: std::sync::LazyLock<rayrust::Counter> =
    std::sync::LazyLock::new(|| {
        rayrust::Counter::new(
            "rayrust_worker_calls_total",
            "Remote metric task invocations",
            "calls",
            &["source"],
        )
        .expect("LazyLock Counter::new in worker")
    });

/// Verify metric validation and record all four metric types from inside a worker task.
#[remote]
pub fn record_worker_metrics(val: f64) -> String {
    match rayrust::Gauge::new("1invalid_worker_metric", "bad", "u", &[]) {
        Err(rayrust::RayError::Ffi(_)) => {}
        other => panic!(
            "expected invalid metric name to fail with Ffi, got {:?}",
            other
        ),
    }
    match WORKER_METRIC_COUNTER.inc(-1.0, &[("source", "remote_task")]) {
        Err(rayrust::RayError::Ffi(_)) => {}
        other => panic!(
            "expected negative counter inc to fail with Ffi, got {:?}",
            other
        ),
    }

    WORKER_METRIC_COUNTER
        .inc(1.0, &[("source", "remote_task")])
        .expect("worker LazyLock Counter::inc");

    let gauge = rayrust::Gauge::new(
        "rayrust_worker_gauge",
        "Worker instant value",
        "units",
        &["source"],
    )
    .expect("worker Gauge::new");
    let hist = rayrust::Histogram::new(
        "rayrust_worker_hist",
        "Worker value distribution",
        "ms",
        &[0.0, 10.0, 50.0, 100.0],
        &["source"],
    )
    .expect("worker Histogram::new");
    let sum = rayrust::Sum::new(
        "rayrust_worker_sum",
        "Worker cumulative delta",
        "units",
        &["source"],
    )
    .expect("worker Sum::new");

    let tags = &[("source", "remote_task")];
    gauge.set(val, tags).expect("worker Gauge::set");
    hist.observe(val, tags).expect("worker Histogram::observe");
    sum.record(val, tags).expect("worker Sum::record");

    format!("ok:{}:{:.2}", WORKER_METRIC_COUNTER.name(), val)
}

/// 字段直接持有四个指标类型的 actor，验证 `Box<Mutex<MetricActor>>` 下的 `Send + Sync` 与集群录制。
struct MetricActor {
    total: f64,
    gauge: rayrust::Gauge,
    counter: rayrust::Counter,
    histogram: rayrust::Histogram,
    sum: rayrust::Sum,
}

#[rayrust::actor]
impl MetricActor {
    fn new(prefix: String) -> Self {
        let gauge = rayrust::Gauge::new(
            &format!("{}_gauge", prefix),
            "Actor state gauge",
            "units",
            &["actor"],
        )
        .expect("MetricActor Gauge::new");
        let counter = rayrust::Counter::new(
            &format!("{}_steps_total", prefix),
            "Actor step counter",
            "steps",
            &["actor"],
        )
        .expect("MetricActor Counter::new");
        let histogram = rayrust::Histogram::new(
            &format!("{}_delta_hist", prefix),
            "Actor delta magnitude",
            "units",
            &[0.0, 1.0, 5.0, 20.0, 100.0],
            &["actor"],
        )
        .expect("MetricActor Histogram::new");
        let sum = rayrust::Sum::new(
            &format!("{}_delta_sum", prefix),
            "Actor cumulative delta",
            "units",
            &["actor"],
        )
        .expect("MetricActor Sum::new");
        MetricActor {
            total: 0.0,
            gauge,
            counter,
            histogram,
            sum,
        }
    }

    fn record_step(&mut self, delta: f64) -> f64 {
        let tags = &[("actor", "metric_actor")];
        self.gauge
            .set(self.total + delta, tags)
            .expect("MetricActor Gauge::set");
        self.counter
            .inc(1.0, tags)
            .expect("MetricActor Counter::inc");
        self.histogram
            .observe(delta.abs(), tags)
            .expect("MetricActor Histogram::observe");
        self.sum
            .record(delta, tags)
            .expect("MetricActor Sum::record");
        self.total += delta;
        self.total
    }

    fn try_counter_inc(&self, value: f64) -> Result<(), String> {
        self.counter
            .inc(value, &[("actor", "metric_actor")])
            .map_err(|e| e.to_string())
    }
}
