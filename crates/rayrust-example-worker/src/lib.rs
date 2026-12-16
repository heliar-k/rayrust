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

/// 字段直接持有四个指标类型的 actor，验证 `Arc<std::sync::Mutex<MetricActor>>` 下的 `Send + Sync` 与集群录制。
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

// ─── 并发读与异步 Actor 测试用定义 ───────────────────────────

/// 验证 `#[rayrust::actor(concurrent)]` 下同步 `&self` 可并行、`&mut self` 保持独占。
struct ConcurrentReaderActor {
    value: i64,
    in_flight: std::sync::atomic::AtomicI64,
    peak_in_flight: std::sync::atomic::AtomicI64,
    active_writers: std::sync::atomic::AtomicI64,
}

#[rayrust::actor(concurrent)]
impl ConcurrentReaderActor {
    fn new(start: i64) -> Self {
        ConcurrentReaderActor {
            value: start,
            in_flight: std::sync::atomic::AtomicI64::new(0),
            peak_in_flight: std::sync::atomic::AtomicI64::new(0),
            active_writers: std::sync::atomic::AtomicI64::new(0),
        }
    }

    fn read_delayed(&self, sleep_ms: u64) -> (i64, i64) {
        use std::sync::atomic::Ordering;
        assert_eq!(
            self.active_writers.load(Ordering::SeqCst),
            0,
            "reader observed active writer"
        );
        let cur = self.in_flight.fetch_add(1, Ordering::SeqCst) + 1;
        self.peak_in_flight.fetch_max(cur, Ordering::SeqCst);
        std::thread::sleep(std::time::Duration::from_millis(sleep_ms));
        assert_eq!(
            self.active_writers.load(Ordering::SeqCst),
            0,
            "reader observed active writer after sleep"
        );
        let res = (self.value, self.peak_in_flight.load(Ordering::SeqCst));
        self.in_flight.fetch_sub(1, Ordering::SeqCst);
        res
    }

    fn write_delayed(&mut self, delta: i64, sleep_ms: u64) -> i64 {
        use std::sync::atomic::Ordering;
        let w = self.active_writers.fetch_add(1, Ordering::SeqCst) + 1;
        assert_eq!(w, 1, "concurrent writers observed");
        assert_eq!(
            self.in_flight.load(Ordering::SeqCst),
            0,
            "writer observed active reader"
        );
        std::thread::sleep(std::time::Duration::from_millis(sleep_ms));
        self.value += delta;
        let val = self.value;
        assert_eq!(
            self.in_flight.load(Ordering::SeqCst),
            0,
            "writer observed active reader after sleep"
        );
        self.active_writers.fetch_sub(1, Ordering::SeqCst);
        val
    }

    fn get(&self) -> i64 {
        self.value
    }
}

/// 验证默认 `#[rayrust::actor]` 下的 `async fn new`、异步读写、同步混合方法、panic 恢复与 `exit_actor()`。
struct AsyncActor {
    value: i64,
    in_flight: std::sync::atomic::AtomicI64,
    peak_in_flight: std::sync::atomic::AtomicI64,
}

#[rayrust::actor]
impl AsyncActor {
    async fn new(start: i64) -> Self {
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        AsyncActor {
            value: start,
            in_flight: std::sync::atomic::AtomicI64::new(0),
            peak_in_flight: std::sync::atomic::AtomicI64::new(0),
        }
    }

    async fn add_delayed(&mut self, n: i64, delay_ms: u64) -> i64 {
        use std::sync::atomic::Ordering;
        let cur = self.in_flight.fetch_add(1, Ordering::SeqCst) + 1;
        self.peak_in_flight.fetch_max(cur, Ordering::SeqCst);
        assert_eq!(cur, 1, "exclusive AsyncActor observed overlap");
        tokio::time::sleep(std::time::Duration::from_millis(delay_ms)).await;
        self.value += n;
        let val = self.value;
        self.in_flight.fetch_sub(1, Ordering::SeqCst);
        val
    }

    async fn get_delayed(&self, delay_ms: u64) -> i64 {
        use std::sync::atomic::Ordering;
        let cur = self.in_flight.fetch_add(1, Ordering::SeqCst) + 1;
        self.peak_in_flight.fetch_max(cur, Ordering::SeqCst);
        assert_eq!(cur, 1, "exclusive AsyncActor observed overlap");
        tokio::time::sleep(std::time::Duration::from_millis(delay_ms)).await;
        let val = self.value;
        self.in_flight.fetch_sub(1, Ordering::SeqCst);
        val
    }

    fn get_sync(&self) -> i64 {
        self.value
    }

    async fn panic_async(&mut self, msg: String) -> i64 {
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        panic!("{}", msg);
    }

    async fn exit_async(&self) {
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        rayrust::exit_actor();
    }

    /// 跨动态库重入防死锁回归辅助方法：在 `spawn_in_actor_context` 派生的子任务中通过
    /// 原始 `ray_actor_call` 回调回宿主可执行文件里的已加锁 actor，返回解码文本（预期为
    /// 本地模式 PackError 包含 "not reentrant"）而不永久阻塞。
    async fn spawn_callback_to_actor(&self, actor_id: Vec<u8>, method_name: String) -> String {
        rayrust::spawn_in_actor_context(async move {
            let method_c = std::ffi::CString::new(method_name).expect("valid method name");
            let mut obj_bytes = unsafe {
                rayrust::sys::ray_actor_call(
                    actor_id.as_ptr() as *const std::os::raw::c_char,
                    actor_id.len(),
                    method_c.as_ptr(),
                    std::ptr::null(),
                    0,
                    std::ptr::null(),
                    0,
                )
            };
            assert!(
                !obj_bytes.data.is_null() && obj_bytes.len > 0,
                "expected local ray_actor_call to return packed result object id"
            );
            let obj_id = unsafe {
                std::slice::from_raw_parts(obj_bytes.data as *const u8, obj_bytes.len).to_vec()
            };
            unsafe {
                rayrust::sys::ray_free_bytes(&mut obj_bytes);
            }
            let mut payload = unsafe {
                rayrust::sys::ray_get(
                    obj_id.as_ptr() as *const std::os::raw::c_char,
                    obj_id.len(),
                    5_000,
                )
            };
            assert!(
                !payload.data.is_null() && payload.len > 0,
                "expected local ray_get to return packed callback error payload"
            );
            let text = unsafe {
                String::from_utf8_lossy(std::slice::from_raw_parts(
                    payload.data as *const u8,
                    payload.len,
                ))
                .into_owned()
            };
            unsafe {
                rayrust::sys::ray_free_bytes(&mut payload);
            }
            text
        })
        .await
        .expect("spawn_in_actor_context child join")
    }
}

/// 验证 `#[rayrust::actor(concurrent)]` 下 `async fn(&self)` 跨 `.await` 并行与 `async fn(&mut self)` 独占。
struct ConcurrentAsyncActor {
    value: i64,
    in_flight: std::sync::atomic::AtomicI64,
    peak_in_flight: std::sync::atomic::AtomicI64,
    active_writers: std::sync::atomic::AtomicI64,
}

#[rayrust::actor(concurrent)]
impl ConcurrentAsyncActor {
    async fn new(start: i64) -> Self {
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        ConcurrentAsyncActor {
            value: start,
            in_flight: std::sync::atomic::AtomicI64::new(0),
            peak_in_flight: std::sync::atomic::AtomicI64::new(0),
            active_writers: std::sync::atomic::AtomicI64::new(0),
        }
    }

    async fn read_delayed(&self, delay_ms: u64) -> (i64, i64) {
        use std::sync::atomic::Ordering;
        assert_eq!(
            self.active_writers.load(Ordering::SeqCst),
            0,
            "async reader observed active writer"
        );
        let cur = self.in_flight.fetch_add(1, Ordering::SeqCst) + 1;
        self.peak_in_flight.fetch_max(cur, Ordering::SeqCst);
        tokio::time::sleep(std::time::Duration::from_millis(delay_ms)).await;
        assert_eq!(
            self.active_writers.load(Ordering::SeqCst),
            0,
            "async reader observed active writer after await"
        );
        let res = (self.value, self.peak_in_flight.load(Ordering::SeqCst));
        self.in_flight.fetch_sub(1, Ordering::SeqCst);
        res
    }

    async fn write_delayed(&mut self, delta: i64, delay_ms: u64) -> i64 {
        use std::sync::atomic::Ordering;
        let w = self.active_writers.fetch_add(1, Ordering::SeqCst) + 1;
        assert_eq!(w, 1, "concurrent async writers observed");
        assert_eq!(
            self.in_flight.load(Ordering::SeqCst),
            0,
            "async writer observed active reader"
        );
        tokio::time::sleep(std::time::Duration::from_millis(delay_ms)).await;
        self.value += delta;
        let val = self.value;
        assert_eq!(
            self.in_flight.load(Ordering::SeqCst),
            0,
            "async writer observed active reader after await"
        );
        self.active_writers.fetch_sub(1, Ordering::SeqCst);
        val
    }

    fn snapshot(&self) -> i64 {
        self.value
    }
}

/// 确定性锁门控测试用 peer actor：供跨 `.so` 构造函数竞争测试使用，
/// `hold_write_until_released` 获取写锁后发送就绪信号并等待显式释放，消除固定 sleep 竞态。
static WORKER_CTOR_PEER_GATE: std::sync::Mutex<
    Option<(
        std::sync::mpsc::SyncSender<()>,
        std::sync::mpsc::Receiver<()>,
    )>,
> = std::sync::Mutex::new(None);
static WORKER_CTOR_PEER_RELEASE: std::sync::Mutex<Option<std::sync::mpsc::SyncSender<()>>> =
    std::sync::Mutex::new(None);
static WORKER_CTOR_PEER_LOCKED_RX: std::sync::Mutex<Option<std::sync::mpsc::Receiver<()>>> =
    std::sync::Mutex::new(None);

struct CtorContendedPeerActor {
    value: i64,
}

#[rayrust::actor(concurrent)]
impl CtorContendedPeerActor {
    fn new(start: i64) -> Self {
        let (locked_tx, locked_rx) = std::sync::mpsc::sync_channel(1);
        let (release_tx, release_rx) = std::sync::mpsc::sync_channel(1);
        *WORKER_CTOR_PEER_GATE.lock().unwrap() = Some((locked_tx, release_rx));
        *WORKER_CTOR_PEER_LOCKED_RX.lock().unwrap() = Some(locked_rx);
        *WORKER_CTOR_PEER_RELEASE.lock().unwrap() = Some(release_tx);
        Self { value: start }
    }

    fn hold_write_until_released(&mut self, delta: i64) -> i64 {
        let (locked_tx, release_rx) = WORKER_CTOR_PEER_GATE
            .lock()
            .unwrap()
            .take()
            .expect("WORKER_CTOR_PEER_GATE installed");
        let _ = locked_tx.send(());
        // 严格持锁直到驱动端显式调用 `release_write()`，不因短暂调度抖动提前释放。
        let _ = release_rx.recv();
        self.value += delta;
        self.value
    }

    fn wait_locked() {
        let rx = WORKER_CTOR_PEER_LOCKED_RX
            .lock()
            .unwrap()
            .take()
            .expect("WORKER_CTOR_PEER_LOCKED_RX installed");
        rx.recv_timeout(std::time::Duration::from_secs(5))
            .expect("writer must acquire write lock");
    }

    fn release_write() {
        if let Some(tx) = WORKER_CTOR_PEER_RELEASE.lock().unwrap().take() {
            let _ = tx.send(());
        }
    }

    fn get(&self) -> i64 {
        self.value
    }
}

/// 跨动态库构造函数执行器标记回归测试用 actor：
/// 构造函数内通过 C ABI 同步调用另一个正被竞争的 peer actor，验证驱动端 `current_thread`
/// Tokio 上执行 `actor_create` 时，执行器标记经 `ProcessContextHub` 透传进 worker `.so`，
/// peer 锁竞争立即返回非阻塞错误而非卡死驱动执行器。
struct CtorContendedCallerActor {
    probe_msg: String,
}

#[rayrust::actor]
impl CtorContendedCallerActor {
    fn new(peer_actor_id: Vec<u8>, peer_method: String) -> Self {
        let method_c = std::ffi::CString::new(peer_method).expect("valid peer method");
        let mut obj_bytes = unsafe {
            rayrust::sys::ray_actor_call(
                peer_actor_id.as_ptr() as *const std::os::raw::c_char,
                peer_actor_id.len(),
                method_c.as_ptr(),
                std::ptr::null(),
                0,
                std::ptr::null(),
                0,
            )
        };
        assert!(
            !obj_bytes.data.is_null() && obj_bytes.len > 0,
            "expected local ray_actor_call from worker ctor to return packed result object id"
        );
        let obj_id = unsafe {
            std::slice::from_raw_parts(obj_bytes.data as *const u8, obj_bytes.len).to_vec()
        };
        unsafe {
            rayrust::sys::ray_free_bytes(&mut obj_bytes);
        }
        let mut payload = unsafe {
            rayrust::sys::ray_get(
                obj_id.as_ptr() as *const std::os::raw::c_char,
                obj_id.len(),
                5_000,
            )
        };
        assert!(
            !payload.data.is_null() && payload.len > 0,
            "expected local ray_get from worker ctor to return packed payload"
        );
        let probe_msg = unsafe {
            String::from_utf8_lossy(std::slice::from_raw_parts(
                payload.data as *const u8,
                payload.len,
            ))
            .into_owned()
        };
        unsafe {
            rayrust::sys::ray_free_bytes(&mut payload);
        }
        Self { probe_msg }
    }

    fn probe_msg(&self) -> String {
        self.probe_msg.clone()
    }
}

unsafe extern "C" fn __rayrust_test_post_init_dummy_cb(
    _args: *const rayrust::sys::RayBytes,
    _num_args: usize,
) -> rayrust::sys::RayCallbackResult {
    rayrust::sys::RayCallbackResult {
        status: rayrust::sys::RAY_CALLBACK_OK,
        data: std::ptr::null(),
        len: 0,
    }
}

/// 跨动态库共享 hub 身份 + worker 率先提交回归测试辅助入口：
/// 断言主进程在 `dlopen` 之前分配的 `host_token` 在 worker `.so` 首次访问时即为存活，
/// 再由 worker `.so` 率先经自身 C ABI 提交本地任务。
#[no_mangle]
pub extern "C" fn __rayrust_test_late_worker_submit_first(host_token: u64) -> i64 {
    assert!(
        unsafe { rayrust::sys::ray_ctx_is_token_live(host_token) },
        "worker .so must observe host-allocated token on first access (same ProcessContextHub)"
    );
    let fn_c = std::ffi::CString::new("soundness_echo_i32").expect("valid fn name");
    let arg_bytes = rayrust::serialize(&123i32).expect("serialize 123");
    let args = [rayrust::sys::RayBytes {
        data: arg_bytes.as_ptr() as *const std::os::raw::c_char,
        len: arg_bytes.len(),
    }];
    let mut obj_bytes = unsafe {
        rayrust::sys::ray_task_call_with_options(
            fn_c.as_ptr(),
            args.as_ptr(),
            args.len(),
            std::ptr::null(),
            0,
            std::ptr::null(),
        )
    };
    assert!(
        !obj_bytes.data.is_null() && obj_bytes.len > 0,
        "late-loaded worker first local task submission failed"
    );
    let obj_id =
        unsafe { std::slice::from_raw_parts(obj_bytes.data as *const u8, obj_bytes.len).to_vec() };
    unsafe {
        rayrust::sys::ray_free_bytes(&mut obj_bytes);
    }
    let mut payload = unsafe {
        rayrust::sys::ray_get(
            obj_id.as_ptr() as *const std::os::raw::c_char,
            obj_id.len(),
            5_000,
        )
    };
    assert!(
        !payload.data.is_null() && payload.len > 0,
        "late-loaded worker first local task ray_get failed"
    );
    let bytes =
        unsafe { std::slice::from_raw_parts(payload.data as *const u8, payload.len).to_vec() };
    unsafe {
        rayrust::sys::ray_free_bytes(&mut payload);
    }
    i64::from(rayrust::deserialize::<i32>(&bytes).expect("deserialize echo_i32"))
}

static WORKER_DRAIN_TASK_DONE: std::sync::atomic::AtomicBool =
    std::sync::atomic::AtomicBool::new(false);

/// 跨镜像 `ray_shutdown` 排空回归测试任务：延迟 80ms 后置位 `WORKER_DRAIN_TASK_DONE`。
#[rayrust::remote]
pub fn worker_drain_sleep_task() -> i32 {
    std::thread::sleep(std::time::Duration::from_millis(80));
    WORKER_DRAIN_TASK_DONE.store(true, std::sync::atomic::Ordering::SeqCst);
    1
}

/// 由 worker `.so` 经自身 C ABI 异步提交一个未等待的本地任务（不调用 `ray_get`），
/// 用于验证宿主 `ray_shutdown()` 会排空跨镜像提交的在途本地任务。
#[no_mangle]
pub extern "C" fn __rayrust_test_worker_submit_unawaited() {
    WORKER_DRAIN_TASK_DONE.store(false, std::sync::atomic::Ordering::SeqCst);
    let fn_c = std::ffi::CString::new("worker_drain_sleep_task").expect("valid fn name");
    let mut obj_bytes = unsafe {
        rayrust::sys::ray_task_call_with_options(
            fn_c.as_ptr(),
            std::ptr::null(),
            0,
            std::ptr::null(),
            0,
            std::ptr::null(),
        )
    };
    assert!(
        !obj_bytes.data.is_null() && obj_bytes.len > 0,
        "worker unawaited local task submission failed"
    );
    unsafe {
        rayrust::sys::ray_free_bytes(&mut obj_bytes);
    }
}

/// 查询 `worker_drain_sleep_task` 是否已在 `ray_shutdown` 返回前完成执行。
#[no_mangle]
pub extern "C" fn __rayrust_test_worker_drain_done() -> bool {
    WORKER_DRAIN_TASK_DONE.load(std::sync::atomic::Ordering::SeqCst)
}

// ─── RuntimeContext 集群模式验证 ────────────────────────────

/// 一个普通任务在 worker 里看到的全部上下文，序列化后交回驱动逐项核对。
#[derive(serde::Serialize)]
pub struct WorkerContextSnapshot {
    /// `get_job_id()`，应与驱动一致。
    pub job_id: String,
    /// `get_worker_id()`，应与驱动不同。
    pub worker_id: String,
    /// `get_task_id()` 的第一次读数。
    pub task_id: Option<String>,
    /// `get_task_id()` 的第二次读数，应与第一次相同。
    pub task_id_again: Option<String>,
    /// `get_task_name()`。
    pub task_name: Option<String>,
    /// `get_actor_id()`。
    pub actor_id: Option<String>,
    /// `get_actor_name()`。
    pub actor_name: Option<String>,
    /// `get_placement_group_id()`。
    pub placement_group_id: Option<String>,
    /// `namespace()`，应与驱动一致。
    pub namespace: String,
    /// `was_current_actor_restarted()`。
    pub restarted: bool,
    /// `should_capture_child_tasks_in_placement_group()`。
    pub capture_children: bool,
    /// `is_canceled()` 的结果文本。
    pub canceled: Result<bool, String>,
    /// `std::thread::spawn` 内查询到的上下文。
    pub spawned: SpawnedContext,
    /// `tokio::spawn` 内查询到的上下文。
    pub tokio_spawned: SpawnedContext,
}

/// 派生线程观察到的运行时上下文。
#[derive(serde::Serialize)]
pub struct SpawnedContext {
    job_id: String,
    worker_id: String,
    actor_id: Option<String>,
    actor_name: Option<String>,
    namespace: String,
    task_id: Option<String>,
    task_name: Option<String>,
    canceled: Result<bool, String>,
}

fn ctx_err<E: std::fmt::Display>(e: E) -> String {
    format!("{e}")
}

fn spawned_context() -> SpawnedContext {
    let ctx = rayrust::get_runtime_context();
    SpawnedContext {
        job_id: ctx.get_job_id().expect("spawned job id"),
        worker_id: ctx.get_worker_id().expect("spawned worker id"),
        actor_id: ctx.get_actor_id().expect("spawned actor id"),
        actor_name: ctx.get_actor_name().expect("spawned actor name"),
        namespace: ctx.namespace().expect("spawned namespace"),
        task_id: ctx.get_task_id().expect("spawned task id"),
        task_name: ctx.get_task_name().expect("spawned task name"),
        canceled: ctx.is_canceled().map_err(ctx_err),
    }
}

/// 在 Ray 执行线程及两类派生线程上采集快照。
fn snapshot_in_worker() -> WorkerContextSnapshot {
    let ctx = rayrust::get_runtime_context();
    let spawned = std::thread::spawn(spawned_context)
        .join()
        .expect("spawned thread");
    WorkerContextSnapshot {
        job_id: ctx.get_job_id().expect("job id"),
        worker_id: ctx.get_worker_id().expect("worker id"),
        task_id: ctx.get_task_id().expect("task id"),
        task_id_again: ctx.get_task_id().expect("task id again"),
        task_name: ctx.get_task_name().expect("task name"),
        actor_id: ctx.get_actor_id().expect("actor id"),
        actor_name: ctx.get_actor_name().expect("actor name"),
        placement_group_id: ctx.get_placement_group_id().expect("pg id"),
        namespace: ctx.namespace().expect("namespace"),
        restarted: ctx.was_current_actor_restarted().expect("restarted"),
        capture_children: ctx
            .should_capture_child_tasks_in_placement_group()
            .expect("capture flag"),
        canceled: ctx.is_canceled().map_err(ctx_err),
        spawned,
        tokio_spawned: tokio_spawn_probe(),
    }
}

/// 独立的 Tokio runtime 让 `tokio::spawn` 在 Ray 执行线程之外查询。
fn tokio_spawn_probe() -> SpawnedContext {
    let ray_thread = std::thread::current().id();
    std::thread::spawn(move || {
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .enable_time()
            .build()
            .expect("tokio runtime");
        rt.block_on(async {
            tokio::spawn(async move {
                assert_ne!(std::thread::current().id(), ray_thread);
                spawned_context()
            })
            .await
            .expect("tokio task")
        })
    })
    .join()
    .expect("probe thread")
}

/// 普通同步任务内的上下文快照。
#[rayrust::remote]
pub fn runtime_context_snapshot() -> Result<WorkerContextSnapshot, String> {
    Ok(snapshot_in_worker())
}

/// `async fn` 任务内 `.await` 前后读到的上下文：两次读取的线程级字段必须一致。
#[rayrust::remote]
pub async fn runtime_context_async_snapshot() -> Result<WorkerContextSnapshot, String> {
    let before = snapshot_in_worker();
    tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    let ctx = rayrust::get_runtime_context();
    let after_task_id = ctx.get_task_id().map_err(ctx_err)?;
    let after_task_name = ctx.get_task_name().map_err(ctx_err)?;
    if before.task_id != after_task_id || before.task_name != after_task_name {
        return Err(format!(
            "task identity changed across .await: {:?}/{:?} -> {:?}/{:?}",
            before.task_id, before.task_name, after_task_id, after_task_name
        ));
    }
    Ok(before)
}

/// 通过 `Counter` 通知驱动任务已启动，然后在期限内等待取消。
#[rayrust::remote]
pub fn wait_for_cancellation(serialized_counter: Vec<u8>, max_polls: u32) -> Result<bool, String> {
    let ctx = rayrust::get_runtime_context();
    assert!(!ctx.is_canceled().map_err(ctx_err)?, "task starts uncancelled");
    let (_, started) = call_actor_in_worker(serialized_counter, 1)?;
    assert_eq!(started, 1, "cancellation task must signal exactly once");
    for _ in 0..max_polls {
        if ctx.is_canceled().map_err(ctx_err)? {
            return Ok(true);
        }
        std::thread::sleep(std::time::Duration::from_millis(20));
    }
    Ok(false)
}

/// 带自定义名称的任务，核对 `get_task_name` 读到的是 `TaskOptions::name`。
#[rayrust::remote]
pub fn runtime_context_named_task() -> Result<Option<String>, String> {
    rayrust::get_runtime_context().get_task_name().map_err(ctx_err)
}

/// 在 actor 构造函数里读到的 `actor_id` / `task_id`，供驱动与 handle 对照。
#[derive(serde::Serialize, Clone)]
pub struct CtorContext {
    /// 构造函数里的 `get_actor_id()`，应与驱动手里的 handle id 一致。
    pub actor_id: Option<String>,
    /// 构造函数里的 `get_task_id()`：actor 创建任务也是一个任务，应有 id。
    pub task_id: Option<String>,
    /// 构造函数里的 `get_task_name()`：命名 actor 的创建任务名是 `<actor_name>:<factory>`。
    pub task_name: Option<String>,
}

/// 上下文验证 actor：命名、同步方法。
struct ContextActor {
    ctor: CtorContext,
}

#[rayrust::actor]
impl ContextActor {
    fn new() -> Self {
        let ctx = rayrust::get_runtime_context();
        let ctor = CtorContext {
            actor_id: ctx.get_actor_id().expect("ctor actor id"),
            task_id: ctx.get_task_id().expect("ctor task id"),
            task_name: ctx.get_task_name().expect("ctor task name"),
        };
        ContextActor { ctor }
    }

    fn ctor_context(&self) -> Result<CtorContext, String> {
        Ok(CtorContext {
            actor_id: self.ctor.actor_id.clone(),
            task_id: self.ctor.task_id.clone(),
            task_name: self.ctor.task_name.clone(),
        })
    }

    fn snapshot(&self) -> Result<WorkerContextSnapshot, String> {
        Ok(snapshot_in_worker())
    }

    async fn snapshot_async(&self) -> Result<WorkerContextSnapshot, String> {
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        Ok(snapshot_in_worker())
    }
}

/// 匿名、`async fn new` 的 actor，用来核对匿名 actor 的 `get_actor_name` 是 `Some("")`。
struct AnonymousContextActor;

#[rayrust::actor]
impl AnonymousContextActor {
    async fn new() -> Self {
        AnonymousContextActor
    }

    async fn actor_name(&self) -> Result<Option<String>, String> {
        rayrust::get_runtime_context()
            .get_actor_name()
            .map_err(ctx_err)
    }
}

/// 并发 actor，用来核对 `concurrent` 模式下的上下文。
struct ConcurrentContextActor;

#[rayrust::actor(concurrent)]
impl ConcurrentContextActor {
    fn new() -> Self {
        ConcurrentContextActor
    }

    fn snapshot(&self) -> Result<WorkerContextSnapshot, String> {
        Ok(snapshot_in_worker())
    }
}

/// 可重启 actor：方法里 panic 使进程退出，`max_restarts > 0` 时重启后
/// `was_current_actor_restarted()` 应为 `true`。
struct RestartableContextActor {
    restarted: bool,
}

#[rayrust::actor]
impl RestartableContextActor {
    fn new() -> Self {
        let restarted = rayrust::get_runtime_context()
            .was_current_actor_restarted()
            .expect("restarted flag in ctor");
        RestartableContextActor { restarted }
    }

    fn restarted(&self) -> Result<bool, String> {
        let ctx = rayrust::get_runtime_context();
        let live = ctx.was_current_actor_restarted().map_err(ctx_err)?;
        if live != self.restarted {
            return Err(format!(
                "ctor saw restarted={} but method saw restarted={}",
                self.restarted, live
            ));
        }
        Ok(live)
    }

    fn panic_once(&self) -> i32 {
        42
    }
}

/// 补丁版 SDK 新增 `RuntimeContext` 查询结果的工人侧快照。
#[derive(serde::Serialize)]
pub struct PatchRuntimeInfo {
    /// 当前节点 ID（56 字符十六进制），本地模式为 `None`。
    pub node_id: Option<String>,
    /// 当前节点 IP 地址。
    pub node_ip: String,
    /// 当前上下文可见的加速器资源 ID 映射。
    pub accelerator_ids: std::collections::HashMap<String, Vec<String>>,
}

fn collect_patch_runtime_info() -> Result<PatchRuntimeInfo, String> {
    let ctx = rayrust::get_runtime_context();
    Ok(PatchRuntimeInfo {
        node_id: ctx.get_node_id().map_err(ctx_err)?,
        node_ip: ctx.get_node_ip_address().map_err(ctx_err)?,
        accelerator_ids: ctx.get_accelerator_ids().map_err(ctx_err)?,
    })
}

/// 在普通任务中采集节点 ID、节点 IP 与加速器 ID 映射（用于补丁 SDK 集群回归）。
#[remote]
pub fn patch_runtime_info() -> Result<PatchRuntimeInfo, String> {
    collect_patch_runtime_info()
}

/// 在 actor 中采集节点 ID、节点 IP 与加速器 ID 映射（用于补丁 SDK 节点亲和与上下文回归）。
struct PatchProbeActor;

#[rayrust::actor]
impl PatchProbeActor {
    fn new() -> Self {
        PatchProbeActor
    }

    fn info(&self) -> Result<PatchRuntimeInfo, String> {
        collect_patch_runtime_info()
    }
}

/// 在宿主 `ray_shutdown()` 关门之后从 worker `.so` 调用 `ray_put`，
/// 验证全进程共享 `RuntimeGate` 立即拒绝并返回关闭错误（而非“未初始化”）。
#[no_mangle]
pub extern "C" fn __rayrust_test_worker_put_while_closed() -> bool {
    let payload = rayrust::serialize(&42i32).expect("serialize 42");
    let res = unsafe {
        rayrust::sys::ray_put(
            payload.as_ptr() as *const std::os::raw::c_char,
            payload.len(),
        )
    };
    if !res.data.is_null() {
        let mut owned = res;
        unsafe {
            rayrust::sys::ray_free_bytes(&mut owned);
        }
        return false;
    }
    let kind = rayrust::sys::ErrorKind::from_raw(unsafe { rayrust::sys::ray_last_error_kind() });
    let mut ptr: *const std::os::raw::c_char = std::ptr::null();
    let mut len: usize = 0;
    unsafe {
        rayrust::sys::ray_last_error_bytes(&mut ptr, &mut len);
    }
    let msg = if !ptr.is_null() && len > 0 {
        String::from_utf8_lossy(unsafe { std::slice::from_raw_parts(ptr as *const u8, len) })
            .into_owned()
    } else {
        String::new()
    };
    kind == rayrust::sys::ErrorKind::Runtime && msg.contains("shutting down or has shut down")
}

/// 初始化后拒绝注册回归测试辅助入口：在 `Ray::local()` 之后从 worker `.so` 尝试注册新函数，
/// 应被守卫拒绝且不写入 `FunctionManager`。
#[no_mangle]
pub extern "C" fn __rayrust_test_post_init_register_rejected() {
    let rejected_fn = std::ffi::CString::new("__rayrust_post_init_rejected_worker_fn").unwrap();
    unsafe {
        rayrust::sys::ray_register_function(rejected_fn.as_ptr(), __rayrust_test_post_init_dummy_cb);
    }
}
