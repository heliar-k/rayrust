//! Ray runtime — init, shutdown, put, get, wait, task/actor operations.
//!
//! IMPORTANT: Ray object IDs are binary strings that may contain null bytes.
//! We store them as `Vec<u8>` internally, not as Rust `String`.

use std::os::raw::c_int;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Condvar, Mutex, Weak};

use rayrust_sys::{self, build_args_array, to_cstring, CBytesGuard, ErrorKind, RayBytes};

use crate::actor_registry::{self, ActorLanguage};
use crate::error::RayError;
use crate::object_ref::{check_epoch, ObjectRef};
use crate::runtime_context::{get_runtime_context, RuntimeContext};
use crate::serialize::serialize;
use crate::task_args::TaskArgs;

/// Result of `wait()`: (ready, unready) object references.
pub type WaitResult<T> = Result<(Vec<ObjectRef<T>>, Vec<ObjectRef<T>>), RayError>;

/// 调度器把资源量乘以这个数存成整数（`FractionalResourceQuantity::kResourceUnitScaling`，
/// 与 Python 层 `ray._raylet.RESOURCE_UNIT_SCALING` 同值）。
const RESOURCE_UNIT_SCALING: f64 = 10000.0;

/// Map the class Ray recorded for a failure onto a `RayError` variant.
fn error_from_kind(kind: ErrorKind, msg: String) -> RayError {
    match kind {
        ErrorKind::None | ErrorKind::Generic => RayError::Ffi(msg),
        ErrorKind::Ray => RayError::Ray(msg),
        ErrorKind::Actor => RayError::Actor(msg),
        ErrorKind::Task => RayError::Task(msg),
        ErrorKind::Worker => RayError::Worker(msg),
        ErrorKind::Unreconstructable => RayError::Unreconstructable(msg),
        ErrorKind::Timeout => RayError::Timeout(msg),
        ErrorKind::Runtime => RayError::Runtime(msg),
        ErrorKind::Unclassified => RayError::Unclassified(msg),
        ErrorKind::Unsupported => RayError::Unsupported(msg),
    }
}

/// Build an FFI error with the C-side last_error message if available.
pub(crate) fn ffi_error(context: &str) -> RayError {
    let msg = rayrust_sys::last_error().unwrap_or_else(|| "unknown FFI error".to_string());
    error_from_kind(
        rayrust_sys::last_error_kind(),
        format!("{}: {}", context, msg),
    )
}

/// Build an FFI error with context and a formatted detail string.
fn ffi_error_detail(context: &str, detail: impl std::fmt::Display) -> RayError {
    let msg = rayrust_sys::last_error().unwrap_or_else(|| "unknown FFI error".to_string());
    error_from_kind(
        rayrust_sys::last_error_kind(),
        format!("{} ({}): {}", context, detail, msg),
    )
}

fn check_no_nul(context: &str, field: &str, value: &str) -> Result<(), RayError> {
    if let Some(pos) = value.as_bytes().iter().position(|&b| b == 0) {
        return Err(RayError::Ffi(format!(
            "{}: {} contains an interior NUL byte at byte {} and cannot cross the C string FFI boundary",
            context, field, pos
        )));
    }
    Ok(())
}

/// 与 Ray Python 层同一套规则，分两处：
///
/// 1. 必须是有限数：`NaN` 会拼出 `{"CPU":NaN}` 这种非法 JSON，只在 C 入口里变成一条
///    没有字段名的 nlohmann 解析错误；无穷大与超大值会让调度器要求一个永远满足不了的
///    资源量。
/// 2. 不能为负。
/// 3. 非零小数的精度不能超过 0.0001：调度器内部把资源量乘以 10000 存成整数
///    （`FractionalResourceQuantity::kResourceUnitScaling`），更小的小数会被乘成 0
///    （`ray/_common/ray_option_utils.py` 的 `_validate_resource_quantity`）。
/// 4. 「单位实例」资源大于等于 1 时必须是整数（`python/ray/_raylet.pyx` 的
///    `prepare_resources`，按 Ray 配置项 `predefined_unit_instance_resources` 与
///    `custom_unit_instance_resources` 的默认值）：`GPU`、`neuron_cores`、`TPU`、`NPU`、
///    `HPU`、`RBLN`、`FURIOSA`。`0.5` 个这类资源是多个任务共享一个设备的写法，照常
///    接受。
/// 5. `TPU` 另外只接受 1、2、4、8（`TPUAcceleratorManager.validate_resource_request_quantity`）。
///
/// `CPU` 与自定义资源名只受前三条约束，`CPU: 0.5` 与 `CPU: 1.5` 都交给调度器。
///
/// 第 4 条的清单与上游 C++ SDK 的 `CheckTaskOptions`（`cpp/include/ray/api/task_options.h`）
/// 不同：那边对所有资源统一要求「大于 1 时必须是整数」；本绑定以 Python 层为准。
fn check_resource_value(context: &str, name: &str, value: f64) -> Result<(), RayError> {
    if !value.is_finite() {
        return Err(RayError::Ffi(format!(
            "{}: resource {:?} must be a finite number, got {}",
            context, name, value
        )));
    }
    if value < 0.0 {
        return Err(RayError::Ffi(format!(
            "{}: resource {:?} must be non-negative, got {}",
            context, name, value
        )));
    }
    if value != 0.0 && (value * RESOURCE_UNIT_SCALING).trunc() == 0.0 {
        return Err(RayError::Ffi(format!(
            "{}: the precision of the fractional quantity of resource {:?} cannot go beyond 0.0001, got {}",
            context, name, value
        )));
    }
    if matches!(name, "GPU" | "neuron_cores" | "TPU" | "NPU" | "HPU" | "RBLN" | "FURIOSA")
        && value >= 1.0
        && value.fract() != 0.0
    {
        return Err(RayError::Ffi(format!(
            "{}: resource {:?} quantities >1 must be whole numbers, got {}",
            context, name, value
        )));
    }
    if name == "TPU" && !matches!(value, 1.0 | 2.0 | 4.0 | 8.0) {
        return Err(RayError::Ffi(format!(
            "{}: resource {:?} must be one of 1, 2, 4, 8 (supported TPU chip counts), got {}",
            context, name, value
        )));
    }
    Ok(())
}

fn cstring_field(context: &str, field: &str, value: &str) -> Result<std::ffi::CString, RayError> {
    to_cstring(value).map_err(|err| {
        RayError::Ffi(format!(
            "{}: {} contains an interior NUL byte at byte {} and cannot cross the C string FFI boundary",
            context,
            field,
            err.nul_position()
        ))
    })
}

/// 载荷是 C++ SDK 未翻译的错误对象的帧（`9 + N` 的 protobuf）时，构造带 Ray 记录
/// 文本的 `RayError::Unclassified`；不是帧时返回 `None`。
///
/// 判定必须在解码之前完成：`9 + N` 的帧本身是合法 msgpack（跨语言路径剥掉 9 字节头
/// 后是 `bin`，非跨语言路径首值是正文长度），解码可能返回成功值，因此解码结果不能
/// 作为判据。
pub(crate) fn untranslated_error(context: &str, bytes: &[u8]) -> Option<RayError> {
    rayrust_sys::error_payload::extract(bytes).map(|text| {
        RayError::Unclassified(format!(
            "{}: the object carries an error the C++ SDK does not translate: {}",
            context, text
        ))
    })
}

// ─── Config ───────────────────────────────────────────────────

/// Actor lifetime determines whether an actor outlives the job that created it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
#[repr(i32)]
pub enum ActorLifetime {
    /// The actor is destroyed when the job that created it ends (default).
    #[default]
    NonDetached = 0,
    /// The actor outlives the job that created it; must be killed manually.
    Detached = 1,
}

/// Configuration for connecting to a Ray cluster.
///
/// Every string field (`address`, `node_ip`, each entry of `code_search_path`,
/// `runtime_env`, `log_dir`, and `namespace`) is validated at the FFI boundary
/// in both cluster and local modes: an interior NUL byte makes [`Ray::connect`]
/// return [`RayError::Ffi`] naming the field and the first NUL byte index before
/// entering the C++ SDK.
///
/// # Example
///
/// ```
/// use rayrust::{ActorLifetime, RayConfig};
///
/// let cfg = RayConfig::new("127.0.0.1:6379")
///     .namespace("prod")
///     .default_actor_lifetime(ActorLifetime::Detached)
///     .runtime_env(r#"{"env_vars":{"FOO":"bar"}}"#);
/// assert!(!cfg.local_mode);
/// assert_eq!(cfg.namespace, "prod");
/// assert_eq!(cfg.default_actor_lifetime, ActorLifetime::Detached);
///
/// let local = RayConfig::local();
/// assert!(local.local_mode);
/// ```
#[derive(Debug, Clone, Default, PartialEq)]
pub struct RayConfig {
    /// Address of the head node, e.g. "192.168.42.141:6379".
    ///
    /// The run mode comes from [`RayConfig::local_mode`] alone; an empty address
    /// does not select local mode.
    ///
    /// Local mode skips the `host:port` format check on this field and does not
    /// pass the address to the C++ SDK, while still rejecting an interior NUL
    /// byte at the FFI boundary and comparing the field in [`Ray::connect`], so
    /// two local-mode configs whose addresses differ are reported as different
    /// configs even though neither address was used.
    ///
    /// Cluster mode with a non-empty address requires `host:port`: a bracketed
    /// IPv6 host, a non-empty host, and a port of decimal digits in
    /// `0..=65535`. The port is read as the whole string, so a suffix the SDK
    /// would silently drop (`"host:6379\n"`) is refused too. Anything else makes
    /// the first [`Ray::connect`] return [`RayError::Ffi`] naming this field,
    /// before the SDK is entered.
    ///
    /// What upstream did with each shape this entry refuses, measured on Ray
    /// 2.51.1: a shape `ParseAddress` cannot split (no `:`, an IPv6 host without
    /// brackets) stopped the driver in `ConfigInternal::SetBootstrapAddress`
    /// (cpp/src/ray/config_internal.cc:255); an empty port, or one that does not
    /// start with decimal digits, stopped it at `:261`; a port above `65535`, and
    /// a port whose suffix `std::from_chars` drops, reached the GCS and stopped it
    /// about 35 seconds later (cpp/src/ray/util/process_helper.cc:110); a negative
    /// port stopped it in `GetNodeIpAddress` (cpp/src/ray/util/util.cc:42); an
    /// empty host made upstream take the bootstrap address as unset and start a
    /// head node instead (cpp/src/ray/util/process_helper.cc:84-92).
    ///
    /// Cluster mode with an empty address leaves the bootstrap address unset: the
    /// SDK reads `RAY_ADDRESS` (cpp/src/ray/config_internal.cc:207-215) and, when
    /// that is unset too, starts a head node itself
    /// (cpp/src/ray/util/process_helper.cc:80-92).
    pub address: String,
    /// Run in local mode (single process, no cluster).
    /// This is the field that decides the run mode; `address` is ignored while it
    /// is true.
    pub local_mode: bool,
    /// Code search path for dynamic libraries (worker side).
    pub code_search_path: Vec<String>,
    /// Namespace for this job.
    pub namespace: String,
    /// Node IP address to use when registering with the cluster.
    /// If empty, the C++ SDK auto-detects (may fail with multiple NICs).
    pub node_ip: String,
    /// Runtime environment JSON object string (e.g. `{"pip": ["pkg1", "pkg2"]}`
    /// or `{"env_vars": {"FOO": "bar"}}`). If empty, no `runtime_env` is set.
    ///
    /// Malformed JSON text or a valid JSON value that is not an object causes
    /// the initial [`Ray::connect`] to return `Err(RayError::Ffi(msg))` with
    /// `msg` containing `runtime_env JSON is invalid: ` before the SDK is
    /// entered, without terminating the process.
    pub runtime_env: String,
    /// Directory for Ray logs. If empty, uses default.
    pub log_dir: String,
    /// Default actor lifetime for actors created in this job.
    /// `Detached` actors outlive the job that created them.
    pub default_actor_lifetime: ActorLifetime,
}

impl RayConfig {
    /// Create a new config pointing to a remote cluster.
    ///
    /// `address` must be `host:port`; a malformed one is rejected by the first
    /// [`Ray::connect`] with [`RayError::Ffi`]. Use [`RayConfig::local`] for a
    /// single process.
    pub fn new(address: impl Into<String>) -> Self {
        RayConfig {
            address: address.into(),
            ..Default::default()
        }
    }

    /// Use local mode (no cluster, single process).
    pub fn local() -> Self {
        RayConfig {
            local_mode: true,
            ..Default::default()
        }
    }

    /// Set the node IP address.
    pub fn node_ip(mut self, ip: impl Into<String>) -> Self {
        self.node_ip = ip.into();
        self
    }

    /// Set the code search path (directories or `.so` files for the worker).
    ///
    /// This path is forwarded to Ray with tasks and actors; worker processes are spawned by the
    /// raylet on the executing node, so the library files must exist at the same path on that node.
    pub fn code_search_path(mut self, paths: Vec<String>) -> Self {
        self.code_search_path = paths;
        self
    }

    /// Set the runtime environment JSON object string.
    /// Example: `{"pip": ["numpy", "pandas"]}` or `{"env_vars": {"FOO": "bar"}}`.
    ///
    /// A malformed JSON string or a non-object JSON value makes the initial
    /// [`Ray::connect`] return `Err(RayError::Ffi(msg))` whose message includes
    /// `runtime_env JSON is invalid: `, leaving the process alive.
    pub fn runtime_env(mut self, json: impl Into<String>) -> Self {
        self.runtime_env = json.into();
        self
    }

    /// Set the log directory.
    pub fn log_dir(mut self, dir: impl Into<String>) -> Self {
        self.log_dir = dir.into();
        self
    }

    /// Set the default actor lifetime.
    /// Pass `ActorLifetime::Detached` so actors outlive the job.
    pub fn default_actor_lifetime(mut self, lifetime: ActorLifetime) -> Self {
        self.default_actor_lifetime = lifetime;
        self
    }

    /// Set the job-level namespace for named actors.
    /// Named actors are registered in this namespace by default.
    /// Use `ActorOptions::ray_namespace()` to override per-actor.
    ///
    /// Local mode accepts the value and reports it back ([`Ray::namespace`]), but
    /// its actor registration and lookup ignore it: the local runtime keeps one
    /// flat name table. The value local mode reports is stored only when a new
    /// runtime is initialized successfully: an initialization that is rejected,
    /// a call while Ray is already initialized, and a `ray::Init` that throws
    /// all leave the reported namespace as it was.
    pub fn namespace(mut self, ns: impl Into<String>) -> Self {
        self.namespace = ns.into();
        self
    }
}

// ─── Ray Context (RAII) ────────────────────────────────────────

/// Ray runtime context — owns the init→shutdown lifecycle.
///
/// Created via [`Ray::connect`] or [`Ray::local`]. All handles in a process
/// share one runtime: Ray is initialized once for as long as the runtime lives,
/// and it is shut down when the last handle is dropped; a `connect` after that
/// initializes a new runtime. A second `connect` with the same config returns
/// a handle to the live runtime without re-initializing it; a config that
/// differs returns [`RayError::Runtime`] naming the fields that differ.
///
/// `Ray` is `!Clone`: [`Ray::connect`] is the only way to obtain a handle, and
/// it is what checks the config against the live runtime. Share one handle by
/// passing `&Ray`.
///
/// # Local-mode shutdown
///
/// In local mode, dropping the last [`Ray`] handle waits for every task
/// submitted through the current runtime to finish (including its result
/// becoming ready in the local object store) before shutting Ray down. Cluster
/// mode does not wait for submitted tasks on drop. A local-mode task that never
/// returns causes dropping the last handle to wait indefinitely. The same applies
/// to dropping the last handle from inside a local-mode task body: the drain
/// waits for that task's own result, which cannot become ready while the task
/// is inside the drop. A Rust `panic!` inside a local-mode task crosses an
/// `extern "C"` callback boundary and aborts the process immediately, so it
/// does not leave shutdown waiting forever.
/// Skipping `Drop` (for example with `std::mem::forget` or
/// `std::process::exit` while a handle is still alive) bypasses this drain.
///
/// While the last handle is being dropped, which in local mode lasts until the
/// submitted tasks have finished, [`Ray::connect`] returns [`RayError::Runtime`]
/// instead of waiting for the shutdown to finish; a call from inside a task body
/// (for example `Ray::local()`) gets the same error. That is what lets the drain
/// make progress when a task tries to obtain a handle of its own.
///
/// # Example
/// ```no_run
/// use rayrust::prelude::*;
///
/// let ray = Ray::connect(&RayConfig::new("127.0.0.1:6379")).unwrap();
/// let obj = ray.put(&42i32).unwrap();
/// let val: i32 = obj.get().unwrap();
/// // drop(ray) → shutdown when this is the last handle
/// ```
pub struct Ray {
    // 只为在最后一个句柄 drop 时触发 `RayInner` 的析构而持有，没有读取方。
    #[allow(dead_code)]
    inner: Arc<RayInner>,
}

/// 句柄共享的运行时。最后一个 `Arc` 释放时关闭 Ray。
pub(crate) struct RayInner {
    /// 初始化时用的配置，第二次 `connect` 用它判断配置是否一致。
    config: RayConfig,
}

impl Drop for RayInner {
    fn drop(&mut self) {
        // 先置位，再动登记：`Ray::connect` 的第二道检查依赖这个顺序。
        SHUTTING_DOWN.store(true, Ordering::SeqCst);
        {
            let mut live = LIVE.lock().expect("live runtime registry poisoned");
            *live = LiveRuntime::Empty;
            // 早一点唤醒：正在等旧运行时消失的 `connect` 立即拿到「正在关闭」的错误，
            // 不再等待一个可能正在等它自己的排空。
            LIVE_CHANGED.notify_all();
        }
        // 关闭之前先撤掉活着的代次：从这一刻起这个运行时的引用全部过期。
        // C 包装层的关闭闸门（`crates/rayrust-sys/wrapper/ray_c.cc`）在 `ray_shutdown`
        // 一开始置位关闭标志：所有取运行时的入口遇到关闭标志都直接拒绝并返回
        // `RAY_ERROR_KIND_RUNTIME`，两个引用计数入口拒绝新调用并等待已进入的调用退出
        // （微秒级），所以关闭一定能推进。已经进入 Ray SDK 的调用不由关闭等待：阻塞
        // 调用可能没有期限（`Get` 的期限可以是 -1），另一个线程正在 `get`/`get_timeout`/
        // `get_async` 时，关闭里的 `CoreWorker::Disconnect()`
        // （`src/ray/core_worker/core_worker.cc:563-596`）先关掉与 raylet 的 IPC 连接，
        // 在途调用析构 `ipc::ScopedResponse`（`src/ray/raylet_ipc_client/raylet_ipc_client_interface.h:67-72`）
        // 时在 `:70` 对 `Broken pipe` 执行 `RAY_CHECK`，进程以退出码 1 终止；也可能
        // 返回错误（如 `Get object error: IOError: Broken pipe`）。关闭开始之后的新调用
        // 由代次（`check_epoch`）与关闭闸门挡成 `RayError::Runtime`。
        crate::object_ref::retract_live_epoch();
        // 登记表跟着运行时清空：旧运行时的 handle 在新运行时里查不到，几个调用入口
        // 会因此在进 SDK 之前把它们拒掉。
        actor_registry::clear();
        clear_local_actor_permits();
        // 本地模式下 `ray_shutdown` 在置位关闭闸门之后、`ray::Shutdown()` 之前等待
        // 本次运行时提交的所有任务就绪。排空可能在等一个任务，而本地模式的任务体在
        // 驱动进程里执行、任务体里可能调用 `Ray::local()`，所以这里不能持有 `LIVE`。
        shutdown();
        // Ray 的 actor 句柄没有销毁回调可挂，actor 自然终止到不了 Rust 侧；关闭之后
        // 不会再有任何回调进来，此时触发全进程清理钩子（覆盖主程序与所有已加载 worker .so）
        // 是唯一能确定性执行 `T::drop` 的位置。
        crate::callback::run_all_actor_cleanup_hooks();
        // 关闭完成之后重新拿锁：只清掉已经失效的登记，别把之后建出来的运行时抹掉。
        let mut live = LIVE.lock().expect("live runtime registry poisoned");
        if let LiveRuntime::Ready(handle) = &*live {
            if handle.upgrade().is_none() {
                *live = LiveRuntime::Empty;
            }
        }
        SHUTTING_DOWN.store(false, Ordering::SeqCst);
        LIVE_CHANGED.notify_all();
    }
}

/// `LIVE` 的状态。`Ready` 里存 `Weak`，登记表因此不延长运行时的存活期。
///
/// 分开记录「正在初始化」与「没有运行时」两种状态，才能把 `init_with_config` 放到锁外：
/// 初始化可能要几十秒（不响应的 GCS 地址、版本握手、无超时的 python3 探测），持着
/// 进程级的 `LIVE` 跑它会让同时发起的每一个 `connect` 一起卡住，且拿不到任何错误。
enum LiveRuntime {
    /// 没有运行时。
    Empty,
    /// 正在初始化：初始化线程已经放开 `LIVE`，其余 `connect` 在 `LIVE_CHANGED` 上等。
    Initializing,
    /// 已经初始化好的运行时。
    Ready(Weak<RayInner>),
}

static LIVE: Mutex<LiveRuntime> = Mutex::new(LiveRuntime::Empty);

/// 登记表清空时唤醒正在等它的 `connect`。
static LIVE_CHANGED: Condvar = Condvar::new();

/// 在持有 `LIVE` 锁的情况下检查运行时未初始化并向 C++ FunctionManager 注册成员函数。
///
/// 持有 `LIVE` 锁消除与 `Ray::connect` / `Ray::local` 处于 `Initializing` 状态时的
/// TOCTOU 窗口；C 侧 `ray_register_member_function` 只操作内部注册表互斥锁，不会回调
/// Rust 或重入 `LIVE`。
pub(crate) fn register_member_function_locked(
    name_c: &std::ffi::CString,
    callback: extern "C" fn(
        u64,
        *const rayrust_sys::RayBytes,
        usize,
    ) -> rayrust_sys::RayCallbackResult,
) -> Result<(), RayError> {
    let live = LIVE.lock().expect("live runtime registry poisoned");
    if !matches!(*live, LiveRuntime::Empty)
        || shutting_down()
        || is_initialized()
        || runtime_is_borrowed()
    {
        return Err(RayError::Runtime(
            "register_member_function must be called before Ray is initialized: \
             Ray's FunctionManager member map is read without locking by worker threads"
                .to_string(),
        ));
    }
    // SAFETY: `name_c` 是一个存活的 `CString`，调用期间不会被释放；C 侧把
    // `func_name` 复制成自有的 `std::string`（ray_c.cc 的 `std::string name(func_name)`），
    // 调用返回后不再持有这个指针。`callback` 是 `'static` 的函数指针，C 侧按值保存。
    unsafe {
        rayrust_sys::ray_register_member_function(name_c.as_ptr(), callback);
    }
    Ok(())
}

/// 最后一个句柄正在关闭。`Drop` 在碰 `LIVE` 之前置位，在 `shutdown()` 返回并重新
/// 拿到 `LIVE` 之后复位。`connect` 看到它就直接返回错误：关闭期间的排空可能在等
/// 一个任务，而任务体里可能调用 `Ray::local()`，让任务体去等 `LIVE` 会让两边互等。
static SHUTTING_DOWN: AtomicBool = AtomicBool::new(false);

pub(crate) fn shutting_down() -> bool {
    SHUTTING_DOWN.load(Ordering::SeqCst)
}

/// 关闭期间请求运行时统一用的错误。
fn shutting_down_error() -> RayError {
    RayError::Runtime(
        "the last Ray handle is being dropped; a new runtime cannot be initialized until the \
         shutdown finishes"
            .to_string(),
    )
}

impl Ray {
    /// Connect to a Ray cluster with the given config.
    ///
    /// A second call with the same config returns a handle to the runtime that
    /// is already live. A config that differs returns [`RayError::Runtime`]
    /// listing the fields that differ. While the last handle is being dropped,
    /// every call returns [`RayError::Runtime`] without waiting for the shutdown
    /// to finish, including a call made from inside a local-mode task.
    ///
    /// # Interior NUL validation
    ///
    /// Every string field on [`RayConfig`] (`address`, `node_ip`, each entry of
    /// `code_search_path`, `runtime_env`, `log_dir`, and `namespace`) is checked
    /// for interior NUL bytes in both cluster and local modes before calling
    /// into the C++ SDK. Any interior NUL returns [`RayError::Ffi`] naming the
    /// field (such as `code_search_path[1]`) and the byte index, leaving the
    /// runtime uninitialized, `LIVE` unchanged, and the local-mode namespace
    /// untouched. Local mode only skips the `host:port` format check below.
    ///
    /// # Address validation
    ///
    /// Cluster mode requires [`RayConfig::address`] to be `host:port` when it is
    /// non-empty, and `RAY_ADDRESS` to be `host:port` when the address is empty
    /// and the variable is set (an empty value counts as set, and is refused the
    /// same way). Either one that does not match returns [`RayError::Ffi`] naming
    /// which one, before Ray is initialized. An empty address with no
    /// `RAY_ADDRESS` is accepted: it means no bootstrap address is configured.
    ///
    /// A well-formed address that leads nowhere stays outside what this crate
    /// rejects, and it terminates the process. With `node_ip` unset and a host
    /// that does not resolve, it stops in `GetNodeIpAddress`
    /// (cpp/src/ray/util/util.cc:42, `RAY_LOG(FATAL)`); with `node_ip` set the
    /// resolution is skipped and the address joins a GCS that does not answer, so
    /// the driver stops about 35 seconds later at
    /// cpp/src/ray/util/process_helper.cc:110 (`RAY_CHECK_OK` on its
    /// `GetNodeToConnectForDriver`).
    ///
    /// # Runtime environment validation
    ///
    /// When [`RayConfig::runtime_env`] is non-empty, it must be a valid JSON
    /// object. Malformed JSON text or a non-object JSON value returns
    /// [`RayError::Ffi`] carrying `runtime_env JSON is invalid: ` before Ray is
    /// initialized, without terminating the process. A non-object value is
    /// reported by its JSON type name, so the message stays short whatever the
    /// input length.
    ///
    /// # Version and patch ABI handshake
    ///
    /// Before calling into the Ray C++ SDK, `connect` verifies two invariants on
    /// the loaded `libray_api.so`, returning [`RayError::Ffi`] on mismatch in
    /// both local and cluster modes:
    /// 1. The loaded library's `ray-cpp` patch revision (`ray_cpp_patch_rev()`)
    ///    matches [`Ray::sdk_patch_rev`] (`None` for an Official SDK, `Some(n)`
    ///    for a Patched SDK).
    /// 2. The loaded library's `kRayVersion` matches [`Ray::sdk_version`] (if
    ///    the loaded library has no readable `kRayVersion` symbol, this second
    ///    check is skipped).
    ///
    /// In cluster mode, `connect` also requires GCS internal KV
    /// `("cluster", "CLUSTER_METADATA")` to provide a valid `ray_version` string
    /// matching [`Ray::sdk_version`] and `>= 2.56.1`, returning [`RayError::Ffi`]
    /// if the metadata is missing, malformed, or mismatched; when an explicit
    /// `address` or `RAY_ADDRESS` is set, this GCS query runs before `ray::Init`
    /// so a failure leaves `ray_is_initialized()` as `false`.
    ///
    /// # Worker processes
    ///
    /// Calling `Ray::connect` or [`Ray::local`] inside a Ray worker process
    /// (loaded by `default_worker`, where the runtime is borrowed from the
    /// worker process) returns [`RayError::Runtime`] without calling
    /// `ray::Init`, preventing a duplicate core-worker initialization or
    /// shutting down the worker on drop.
    pub fn connect(config: &RayConfig) -> Result<Self, RayError> {
        // 取锁之前先看一眼：关闭线程在排空期间不持有 LIVE（见 `Drop for RayInner`），
        // 这一眼让任务体在绝大多数情况下连锁都不用碰。
        if shutting_down() {
            return Err(shutting_down_error());
        }
        if runtime_is_borrowed() {
            return Err(RayError::Runtime(
                "cannot call Ray::connect or Ray::local inside a Ray worker process: \
                 the runtime is owned by the worker process and dropping a Ray handle \
                 would shut down the worker"
                    .to_string(),
            ));
        }
        let mut live = LIVE.lock().expect("live runtime registry poisoned");
        // 拿到锁之后再确认一次：`Drop` 先置位再清空登记，所以看到「没有登记」时这一眼
        // 必然为真。
        if shutting_down() {
            return Err(shutting_down_error());
        }
        let existing = loop {
            match &*live {
                // 没有登记运行时，下面初始化。
                LiveRuntime::Empty => {
                    // 等到唤醒之后关闭可能已经开始（`Drop` 先置位、再清登记、再唤醒）。
                    if shutting_down() {
                        return Err(shutting_down_error());
                    }
                    break None;
                }
                // 另一个线程正在初始化：等它的结果，不重复初始化。
                LiveRuntime::Initializing => {
                    live = LIVE_CHANGED
                        .wait(live)
                        .expect("live runtime registry poisoned")
                }
                LiveRuntime::Ready(handle) => match handle.upgrade() {
                    Some(inner) => break Some(inner),
                    // 强引用计数归零时就升级不到，而那时 `Drop for RayInner`
                    // 可能还没拿到锁：等它把 C++ 侧关掉、清空登记表再初始化，
                    // 否则新运行时会随后被那个迟到的 `shutdown()` 关掉。
                    None => {
                        live = LIVE_CHANGED
                            .wait(live)
                            .expect("live runtime registry poisoned")
                    }
                },
            }
        };
        if let Some(inner) = existing {
            let live_config = inner.config.clone();
            // 先放锁：这里的 `Arc` 可能是最后一个，在锁内释放会让
            // `Drop for RayInner` 再来取同一把锁。
            drop(live);
            if live_config == *config {
                return Ok(Ray { inner });
            }
            return Err(RayError::Runtime(config_mismatch_message(
                &live_config,
                config,
            )));
        }
        // 标记自己正在初始化并放开锁：`init_with_config` 里的 `ray_init` 与
        // `check_cpp_sdk` 的 python3 子进程都可能长时间不返回，不能让它们挡住其他
        // `connect`（那样连关闭标志都看不到）。
        *live = LiveRuntime::Initializing;
        drop(live);
        // panic 也要把 `LIVE` 从 `Initializing` 里拉出来：否则整个进程的运行时登记
        // 表永久卡在这个状态，后面每一个 `connect` 都在 `LIVE_CHANGED` 上无限等待。
        let init_result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            init_with_config(config)
        }));
        let inner = match &init_result {
            Ok(Ok(())) => Some(Arc::new(RayInner {
                config: config.clone(),
            })),
            _ => None,
        };
        let mut live = LIVE.lock().expect("live runtime registry poisoned");
        *live = match &inner {
            Some(inner) => LiveRuntime::Ready(Arc::downgrade(inner)),
            None => LiveRuntime::Empty,
        };
        LIVE_CHANGED.notify_all();
        drop(live);
        match init_result {
            Ok(Ok(())) => {
                let ray = Ray {
                    inner: inner.expect("built together with a successful init"),
                };
                if !config.local_mode {
                    check_cpp_sdk();
                }
                Ok(ray)
            }
            Ok(Err(err)) => Err(err),
            Err(payload) => std::panic::resume_unwind(payload),
        }
    }

    /// Connect in local mode (no cluster, single process).
    ///
    /// Returns [`RayError::Runtime`] when called inside a Ray worker process;
    /// see [`Ray::connect`].
    pub fn local() -> Result<Self, RayError> {
        Self::connect(&RayConfig::local())
    }

    /// Return the Ray C++ SDK version embedded at build time.
    pub const fn sdk_version() -> &'static str {
        rayrust_sys::BUILD_RAY_VERSION
    }

    /// Return the `ray-cpp` patch revision embedded at build time, or `None`
    /// when built against an unmodified Official SDK.
    pub const fn sdk_patch_rev() -> Option<u32> {
        match rayrust_sys::BUILD_RAY_CPP_PATCH_REV {
            0 => None,
            rev => Some(rev),
        }
    }

    /// Return `kRayVersion` extracted from the `libray_api.so` loaded in the
    /// current process.
    pub fn loaded_sdk_version() -> Result<String, RayError> {
        rayrust_sys::clear_error();
        let raw = unsafe { rayrust_sys::ray_loaded_sdk_version() };
        let guard = unsafe { CBytesGuard::from_owned_ffi(raw) }.ok_or_else(|| ffi_error("ray_loaded_sdk_version"))?;
        std::str::from_utf8(guard.as_slice())
            .map(str::to_string)
            .map_err(|e| {
                RayError::Ffi(format!(
                    "ray_loaded_sdk_version returned invalid UTF-8: {e}"
                ))
            })
    }

    /// Return the `ray-cpp` patch revision of the `libray_api.so` loaded in the
    /// current process (`Ok(None)` for an Official SDK, `Ok(Some(rev))` for a
    /// Patched SDK).
    pub fn loaded_sdk_patch_rev() -> Result<Option<u32>, RayError> {
        rayrust_sys::clear_error();
        let mut rev: u32 = 0;
        let rc = unsafe { rayrust_sys::ray_loaded_sdk_patch_rev(&mut rev) };
        if rc != 0 {
            return Err(ffi_error("ray_loaded_sdk_patch_rev"));
        }
        Ok(if rev == 0 { None } else { Some(rev) })
    }

    // ── Object Store ──────────────────────────────────────────

    /// Put an object into the object store for Rust consumers.
    ///
    /// Writes bare msgpack bytes with empty metadata (`ObjectRef::is_xlang() == false`),
    /// supported in both local mode and cluster mode. The returned [`ObjectRef`]
    /// can be read in Rust and passed by reference to Rust `#[remote]` tasks and
    /// `#[actor]` methods. Passing its `.id()` by reference to a Python task or
    /// actor fails on the Python worker because Python requires object metadata;
    /// use [`Ray::put_xlang`] for cross-language reference arguments.
    pub fn put<T: serde::Serialize>(&self, value: &T) -> Result<ObjectRef<T>, RayError> {
        put(value)
    }

    /// Put a cross-language value into the object store with a 9-byte XLANG
    /// header and `"XLANG"` metadata (`ObjectRef::is_xlang() == true`).
    ///
    /// In cluster mode this writes the payload and `"XLANG"` metadata via
    /// `CoreWorker::Put` (`src/ray/core_worker/core_worker.cc:956-975`). The
    /// returned [`ObjectRef`] can be decoded on the Rust side (`get`,
    /// `get_value`, etc.) and its `.id()` can be passed by reference (`is_ref`
    /// entry `true`) to [`Ray::task_call_python`],
    /// [`Ray::task_call_python_with_options`], and [`Ray::actor_call_python`].
    /// Passing this handle to a Rust `#[remote]` task or `#[actor]` method via
    /// [`crate::TaskArg`] returns [`RayError::Serialization`] before submission.
    ///
    /// Local mode starts no `CoreWorkerProcess` or Python executor and
    /// `LocalModeObjectStore::PutRaw`
    /// (`cpp/src/ray/runtime/object/local_mode_object_store.cc:34-38`, `:40-46`)
    /// cannot attach `"XLANG"` metadata, so calling `put_xlang` in local mode
    /// returns [`RayError::Ffi`].
    pub fn put_xlang<T: serde::Serialize>(&self, value: &T) -> Result<ObjectRef<T>, RayError> {
        put_xlang(value)
    }

    /// Asynchronously put an object into the object store.
    pub async fn put_async<T>(&self, value: T) -> Result<ObjectRef<T>, RayError>
    where
        T: serde::Serialize + Send + 'static,
    {
        put_async(value).await
    }

    /// Get an object from the object store (blocks until ready).
    pub fn get<T: serde::de::DeserializeOwned>(
        &self,
        obj_ref: &ObjectRef<T>,
    ) -> Result<T, RayError> {
        obj_ref.get()
    }

    /// Asynchronously get an object from the object store.
    pub async fn get_async<T>(&self, obj_ref: &ObjectRef<T>) -> Result<T, RayError>
    where
        T: serde::de::DeserializeOwned + Send + 'static,
    {
        obj_ref.get_async().await
    }

    /// Wait for objects to be locally available.
    ///
    /// `timeout_ms` must be `-1` (wait forever) or a non-negative number of milliseconds; other
    /// negative values return `RayError::Ffi`. Every object ID must be exactly 28 bytes wide; any
    /// other length (including 0) returns `RayError::Ffi` without terminating the process.
    ///
    /// `num_objects` must be within `1..=object_refs.len()` and all IDs in `object_refs` must be
    /// unique. Violations return `RayError::Ffi` with the same message in both cluster and local
    /// modes before reaching the SDK.
    ///
    /// The returned `ready` list holds at most `num_objects` elements; additional ready references
    /// remain in `unready`.
    pub fn wait<T>(
        &self,
        object_refs: &[ObjectRef<T>],
        num_objects: usize,
        timeout_ms: i32,
    ) -> WaitResult<T> {
        wait(object_refs, num_objects, timeout_ms)
    }

    /// Asynchronously wait for objects to become locally available.
    ///
    /// Runs a single `ray_wait` on the tokio blocking pool so awaiting worker threads are not
    /// blocked. Enforces the same 28-byte ID width, `num_objects` bounds (`1..=object_refs.len()`),
    /// and uniqueness rules as [`Ray::wait`], returning `RayError::Ffi` on violation.
    pub async fn wait_async<T>(
        &self,
        object_refs: &[ObjectRef<T>],
        num_objects: usize,
        timeout: std::time::Duration,
    ) -> WaitResult<T>
    where
        T: Send + 'static,
    {
        let refs: Vec<ObjectRef<T>> = object_refs.to_vec();
        let timeout_ms = duration_to_ms(timeout);
        let held_actors = crate::callback::snapshot_held_actors();
        run_blocking_submission(held_actors, "wait", move || {
            wait(&refs, num_objects, timeout_ms)
        })
        .await
    }

    /// Get multiple objects from the object store (blocks until all ready).
    ///
    /// Every reference must carry a 28-byte object ID; any other length (including 0) returns
    /// `RayError::Ffi` without terminating the process.
    ///
    /// Every non-empty batch deduplicates IDs for one `Wait` call and then issues one
    /// single-object `Get` per ready element (at most one per input slot), because
    /// upstream's batch `Get` dereferences a null `RayObject` and crashes with
    /// SIGSEGV on mixed batches containing an exception object. The `Wait` runs
    /// with `abort_if_any_object_is_exception = false` and does not return early
    /// when the batch already holds a failed object, so this undeadlined entry
    /// blocks until every element is ready: a batch holding a ref that never
    /// resolves never returns. A deadline is what bounds that wait; use
    /// [`Ray::get_many_timeout`]. A single-element batch whose element is already
    /// failed returns that element's error at once.
    ///
    /// If any element's cross-language payload carries a pickle5 section, the
    /// whole batch returns [`RayError::Pickle5Section`]: the plain values already
    /// read from the same batch are dropped too, because
    /// `get_many_with_timeout` returns on the first error. An element that Ray
    /// failed with an untranslated error type (zero-length, or carrying an
    /// error frame, which is recognised before decoding) fails the batch with
    /// `RayError::Unclassified` carrying its index.
    pub fn get_many<T: serde::de::DeserializeOwned>(
        &self,
        refs: &[ObjectRef<T>],
    ) -> Result<Vec<T>, RayError> {
        get_many(refs)
    }

    /// Get multiple objects from the object store with a timeout in milliseconds.
    ///
    /// `timeout_ms` must be `-1` (wait forever) or non-negative; other negative values and
    /// non-28-byte IDs return `RayError::Ffi`. Non-empty batches run one deduplicated `Wait` for
    /// the whole deadline and then one single-object `Get` per ready element (avoiding upstream's
    /// mixed-batch SIGSEGV). If that batch-level `Wait` itself fails (for example, an unowned
    /// 28-byte ID triggers `ObjectUnknownOwner` during `Wait`), that error is returned immediately
    /// without an element index. Once `Wait` succeeds, `Wait` does not abort early on failed
    /// elements, so the batch waits until all elements are ready or the deadline expires, and the
    /// per-element fetch stage then reports the first error in input order without returning
    /// partial results: `RayError::Timeout`, `RayError::Unclassified`, and per-element Ray/FFI
    /// fetch errors carry the element index, while deserialization errors and
    /// [`RayError::Pickle5Section`] are propagated directly without an index.
    pub fn get_many_timeout<T: serde::de::DeserializeOwned>(
        &self,
        refs: &[ObjectRef<T>],
        timeout_ms: i32,
    ) -> Result<Vec<T>, RayError> {
        get_many_with_timeout(refs, timeout_ms)
    }

    /// Asynchronously get multiple objects from the object store (300-second default timeout).
    ///
    /// For a custom deadline, use [`Ray::get_many_timeout_async`]. Follows the same deduplicated
    /// `Wait` plus per-element `Get` behavior and error semantics as [`Ray::get_many_timeout`].
    pub async fn get_many_async<T>(&self, refs: &[ObjectRef<T>]) -> Result<Vec<T>, RayError>
    where
        T: serde::de::DeserializeOwned + Send + 'static,
    {
        self.get_many_timeout_async(refs, std::time::Duration::from_secs(300))
            .await
    }

    /// Asynchronously get multiple objects from the object store with a custom timeout.
    ///
    /// Runs the deduplicated `Wait` and per-element `Get` sequence on tokio's blocking pool; the
    /// deadline begins when a pool thread picks up the call (same as
    /// [`ObjectRef::get_timeout_async`]). Enforces 28-byte IDs (`RayError::Ffi`); if the
    /// batch-level `Wait` fails it returns that unindexed error immediately, and once `Wait`
    /// succeeds the per-element fetch stage reports the first error in input order with no partial
    /// results, following the same indexing and [`RayError::Pickle5Section`] /
    /// [`RayError::Unclassified`] rules as [`Ray::get_many_timeout`].
    pub async fn get_many_timeout_async<T>(
        &self,
        refs: &[ObjectRef<T>],
        timeout: std::time::Duration,
    ) -> Result<Vec<T>, RayError>
    where
        T: serde::de::DeserializeOwned + Send + 'static,
    {
        let refs: Vec<ObjectRef<T>> = refs.to_vec();
        let timeout_ms = duration_to_ms(timeout);
        let held_actors = crate::callback::snapshot_held_actors();
        run_blocking_submission(held_actors, "get_many", move || {
            get_many_with_timeout(&refs, timeout_ms)
        })
        .await
    }

    // ── Tasks ─────────────────────────────────────────────────

    /// Call a remote task by function name.
    ///
    /// `is_ref[i] = true` means `args[i]` is a binary ObjectRef ID (pass by
    /// reference). The id must be a reference this process holds and whose owner
    /// Ray knows (a handle returned by `put` or by a task/actor call); a 28-byte
    /// id of unknown origin makes Ray's `GetOwnerAddressOrDie` terminate the
    /// process, and local mode waits for it forever in `build_task_args_cpp`'s
    /// undeadlined read. Use
    /// [`TaskArg`](crate::TaskArg) with the macro-generated callers
    /// to get that check for free. A reference argument's id must also be exactly
    /// 28 bytes: any other length returns [`RayError::Ffi`] before submission,
    /// with the process still alive. Pass `&TaskOptions::new()` for no options;
    /// [`TaskOptions`] carries the task name, resource requirements, placement
    /// group binding and runtime env. No options means one CPU, Ray's default
    /// for a task, so in cluster mode `--num-cpus` limits how many tasks run at
    /// once (local mode drops resource requirements). An interior NUL byte in
    /// `func_name` or in any [`TaskOptions`] string field returns
    /// [`RayError::Ffi`] naming the field before submission.
    ///
    /// Returns an untyped [`ObjectRef<()>`]: call [`ObjectRef::cast`] with the
    /// actual return type before calling `get()`, or use [`ObjectRef::get_value`].
    /// Calling `ObjectRef::<()>::get()` on a non-unit result fails with
    /// [`RayError::MsgpackDecode`].
    pub fn task_call(
        &self,
        func_name: &str,
        args: &[&[u8]],
        is_ref: &[bool],
        opts: &TaskOptions,
    ) -> Result<ObjectRef<()>, RayError> {
        task_call_inner(func_name, args, is_ref, opts)
    }

    /// Asynchronously call a remote task.
    ///
    /// Returns a `'static` future — does not borrow `&self`.
    /// This allows the future to be spawned on `JoinSet` or similar.
    /// The future does not keep the runtime alive either: the epoch is taken
    /// when the future is created, and the blocking-pool closure checks it
    /// again right before the call to C++, so a future polled after the last
    /// `Ray` handle was dropped fails with `RayError::Runtime`.
    /// Pass `&TaskOptions::new()` for no options (see [`TaskOptions`]). No
    /// options means one CPU, Ray's default for a task (cluster mode; local mode
    /// drops resource requirements).
    ///
    /// `is_ref[i] = true` means `args[i]` is a binary ObjectRef ID (pass by
    /// reference). Such an id must be a reference this process currently holds
    /// and whose owner Ray knows (a handle returned by `put` or by a task/actor
    /// call). A 28-byte id of unknown origin makes Ray's `TransformArgs` →
    /// `GetOwnerAddressOrDie` terminate the driver process, and local mode waits
    /// for it forever. Its length must be exactly 28 bytes; any other length
    /// returns [`RayError::Ffi`] before submission, with the process still alive.
    ///
    /// This entry point bypasses [`crate::TaskArg::push_arg`] ownership and XLANG checks: callers
    /// must ensure every referenced ID is owned by this process, is non-XLANG, and stays alive
    /// until the FFI submission actually completes on the blocking-pool thread (first poll only
    /// schedules `spawn_blocking`, and dropping the future after first poll does not cancel that
    /// blocking submission; dropping the last reference before the FFI call finishes can abort in
    /// `GetOwnerAddressOrDie` in cluster mode or hang in local mode). If the future might be
    /// dropped before completion, or for automatic validation and reference keep-alive, use the
    /// macro-generated callers or [`Ray::task_call_async_with_args`] with [`TaskArgs`] and
    /// [`crate::TaskArg::push_arg`].
    ///
    /// Returns an untyped [`ObjectRef<()>`]: call [`ObjectRef::cast`] with the
    /// actual return type before calling `get()`, or use [`ObjectRef::get_value`].
    pub fn task_call_async(
        &self,
        func_name: &str,
        args: Vec<Vec<u8>>,
        is_ref: Vec<bool>,
        opts: &TaskOptions,
    ) -> impl std::future::Future<Output = Result<ObjectRef<()>, RayError>> + Send + 'static {
        submit_task_async(func_name, TaskArgs::from_raw(args, is_ref), opts)
    }

    /// Async task submission backed by a prepared [`TaskArgs`] (used by macro-generated callers).
    #[doc(hidden)]
    pub fn task_call_async_with_args(
        &self,
        func_name: &str,
        args: TaskArgs,
        opts: &TaskOptions,
    ) -> impl std::future::Future<Output = Result<ObjectRef<()>, RayError>> + Send + 'static {
        submit_task_async(func_name, args, opts)
    }

    /// Call a Python remote function.
    ///
    /// This entry point takes no [`TaskOptions`]: the task keeps Ray's default of
    /// one CPU and cannot be named, cannot request resources, cannot be bound to a
    /// placement group bundle and cannot be given a runtime env. Use
    /// [`Ray::task_call_python_with_options`] for any of those; this entry keeps the
    /// default one-CPU requirement. Local mode drops the requirement.
    ///
    /// `module` must be non-empty, and both `module` and `function` must be free of
    /// interior NUL bytes. An interior NUL byte in either parameter returns
    /// [`RayError::Ffi`] at the Rust FFI boundary naming `"module"` or `"function"`
    /// before entering C. An empty `module` returns [`RayError::Ffi`] before any
    /// task is submitted. Both checks come before the runtime lookup and before the
    /// local mode refusal below, so an invalid or empty module name reports the name
    /// error in both modes and without a runtime.
    /// An empty module name can never run. The worker imports the module by name
    /// (`python/ray/_private/function_manager.py:138`, `importlib.import_module`)
    /// and importlib raises `ValueError: Empty module name` for an empty string —
    /// it raises before any lookup, so a module planted in `sys.modules` under the
    /// empty name does not change that — and the worker exits with `SYSTEM_ERROR`.
    /// The first read returns [`RayError::Worker`] carrying the worker error
    /// message extracted from the payload (or the raw payload lossily decoded as
    /// UTF-8 if extraction fails), and the worker pool starts a replacement worker.
    /// An empty `function` (`""`) is accepted. The loader splits it on dots and
    /// throws the empty pieces away (`function_manager.py:139`), so an empty name
    /// resolves to the module object itself, which the loader registers as the
    /// task's function (`:391-395`). An ordinary module is not callable, so the task
    /// then fails with `TypeError: 'module' object is not callable`: an ordinary
    /// task failure, where the worker stays alive and the first read returns
    /// [`RayError::Task`] carrying the formatted Python traceback extracted from the
    /// payload (or the raw payload lossily decoded as UTF-8 if extraction fails). A
    /// module object can be callable, though — a `types.ModuleType` subclass with
    /// `__call__` assigned to the module's `__class__`, or any callable placed in
    /// `sys.modules` under that name — and then the task runs and returns that
    /// object's result (measured on 2.51.1: such a module returned 3 for a call with
    /// an empty function name). Refusing the empty name would reject that call, so
    /// the entry submits it.
    /// A non-empty name nobody registered keeps Ray's asynchronous semantics: the
    /// driver holds no function table, so the submission returns an `ObjectRef` and
    /// the first read waits until it times out. A whitespace-only name such as
    /// `" "` is not trimmed and is submitted as it is.
    ///
    /// `is_ref[i] = true` means `args[i]` is a binary ObjectRef ID (pass by
    /// reference). Three requirements apply to such an id:
    /// - it must be exactly 28 bytes; any other length returns [`RayError::Ffi`]
    ///   before submission, with the process still alive.
    /// - it must be a reference this process currently holds and whose owner Ray
    ///   knows. In cluster mode a 28-byte id of unknown origin makes Ray's
    ///   `TransformArgs` → `GetOwnerAddressOrDie` terminate the driver process;
    ///   local mode sends it without an owner lookup
    ///   (`cpp/src/ray/runtime/abstract_ray_runtime.cc:152-155` only asks a core
    ///   worker in cluster mode).
    /// - it must carry cross-language or Python metadata (written by
    ///   [`Ray::put_xlang`] or produced by a Python worker); objects written by
    ///   [`Ray::put`] carry no metadata and Python rejects them when they arrive
    ///   as an argument.
    ///
    /// Local mode returns [`RayError::Ffi`] instead of submitting when `function`
    /// is also the name a `#[rayrust::remote]` function registered in this
    /// process: `LocalModeTaskSubmitter::Submit` drops the module and the
    /// language and resolves the function name in the C++ remote function map
    /// (`cpp/src/ray/runtime/task/local_mode_task_submitter.cc:39-40`), so that
    /// Rust function would run in place of the Python one. A local submission
    /// under any other name — including a method of a `#[rayrust::actor]` type,
    /// which registers in the member function map — is submitted as a C++ task
    /// and fails at the C++ function lookup.
    ///
    /// Returns an untyped [`ObjectRef<()>`]: call [`ObjectRef::cast`] with the
    /// actual return type before calling `get()`, or use [`ObjectRef::get_value`].
    pub fn task_call_python(
        &self,
        module: &str,
        function: &str,
        args: &[&[u8]],
        is_ref: &[bool],
    ) -> Result<ObjectRef<()>, RayError> {
        let id = task_call_python_json_inner(module, function, args, is_ref, "")?;
        Ok(ObjectRef::from_call_xlang(id))
    }

    /// Call a Python remote function with full [`TaskOptions`].
    ///
    /// The four fields of [`TaskOptions`] mean the same here as in
    /// [`Ray::task_call`]: the task name, the resource requirements, the placement
    /// group binding and the runtime env. Without options the task keeps Ray's
    /// default of one CPU, the default Python's `@ray.remote` applies to every task
    /// (`ray/_common/ray_option_utils.py:179`, filled into `_num_cpus` at
    /// `ray/remote_function.py:125-126`). The C entry adds that 1.0 because the C++
    /// SDK's `CallOptions` has no such default, so in cluster mode `--num-cpus`
    /// limits how many tasks run at once. `.resource("CPU", 0.0)` is how a Python
    /// task asks for zero CPU, which [`Ray::task_call_python`] cannot express; that
    /// explicit 0 survives because the default is merged with `emplace`, which
    /// never overwrites an existing key. A list with other resources and no `CPU`
    /// key still gets 1.0 merged in, so naming `CPU` is the only way to opt out.
    ///
    /// Local mode drops the whole `CallOptions`: `LocalModeTaskSubmitter::SubmitTask`
    /// calls `Submit(invocation, {})`
    /// (`cpp/src/ray/runtime/task/local_mode_task_submitter.cc:138-140`), so the
    /// name, the resources and the runtime env have no effect there. A placement
    /// group id is refused with [`RayError::Ffi`] instead, because local mode has no
    /// group lookup.
    ///
    /// The name checks, the reference-argument requirements and the local mode
    /// refusal are the ones [`Ray::task_call_python`] documents: `module` must be
    /// non-empty, an empty `function` is submitted, an interior NUL byte in
    /// `module`, `function` or any [`TaskOptions`] string field returns
    /// [`RayError::Ffi`] naming the field, and in local mode a name that a
    /// `#[rayrust::remote]` function registered returns [`RayError::Ffi`] without
    /// running that Rust function in place of the Python one.
    ///
    /// Returns an untyped [`ObjectRef<()>`]: call [`ObjectRef::cast`] with the
    /// actual return type before calling `get()`, or use [`ObjectRef::get_value`].
    pub fn task_call_python_with_options(
        &self,
        module: &str,
        function: &str,
        args: &[&[u8]],
        is_ref: &[bool],
        opts: &TaskOptions,
    ) -> Result<ObjectRef<()>, RayError> {
        check_task_options(opts)?;
        let id = task_call_python_json_inner(module, function, args, is_ref, &opts.to_json())?;
        Ok(ObjectRef::from_call_xlang(id))
    }

    // ── Actors ────────────────────────────────────────────────

    /// Create an actor with full creation options.
    ///
    /// Pass `&ActorOptions::new()` for defaults (no name, no restarts, etc.).
    ///
    /// `func_name` is the name a `#[rayrust::actor]` type registered: the
    /// constructor as `__rayrust_actor_factory_<type>`, a method as
    /// `__rayrust_actor_factory_<type>::<method>`. Both are non-empty, and an empty
    /// name returns [`RayError::Ffi`] before any task is submitted, because it can
    /// never run. Local mode constructs only a driver
    /// (`cpp/src/ray/runtime/local_mode_ray_runtime.cc:30-34`), runs the creation task
    /// in the calling thread before `CreateActor` returns
    /// (`cpp/src/ray/runtime/task/local_mode_task_submitter.cc:115-121`, `:143-151`)
    /// and throws `Task function name is empty` before any lookup
    /// (`cpp/src/ray/runtime/task/task_executor.cc:32-34`); the error text goes into
    /// the creation task's return value and no actor context is registered (same
    /// file, `:336-339`, so the branch at `:327-331` is skipped), and the first call
    /// throws a bare `_Map_base::at` from `actor_contexts_.at`
    /// (`local_mode_task_submitter.cc:110-112`). Cluster mode returns as soon as the
    /// creation task is submitted, and the worker fails it with `RayFunctionNotFound`
    /// (`cpp/src/ray/util/function_helper.cc:163-168`, caught at
    /// `task_executor.cc:101-111`): the actor worker stops at
    /// `src/ray/core_worker/core_worker_shutdown_executor.cc:40` and the driver's
    /// first read returns [`RayError::Actor`] carrying the actor error message
    /// extracted from the payload (or the raw payload lossily decoded as UTF-8 if
    /// extraction fails). An interior NUL byte in `func_name` or in any
    /// [`ActorOptions`] string field returns [`RayError::Ffi`] at the Rust FFI
    /// boundary naming the field before entering C.
    ///
    /// A non-empty name that nobody registered keeps Ray's asynchronous semantics:
    /// the driver has no way to learn which names are registered, so the creation
    /// returns `Ok` and the failure surfaces on the first call or when its value is
    /// read. A whitespace-only name is not trimmed and is submitted as it is.
    pub fn actor_create(
        &self,
        func_name: &str,
        args: &[&[u8]],
        opts: &ActorOptions,
    ) -> Result<ActorHandle, RayError> {
        actor_create_with_options_inner(func_name, args, opts)
    }

    /// Create a Python actor with full creation options.
    ///
    /// Pass `&ActorOptions::new()` for defaults (no name, no restarts, etc.).
    ///
    /// `module` and `class` must be non-empty, and either one empty returns
    /// [`RayError::Ffi`] before any task is submitted. A Python actor is named by
    /// both and the worker resolves them in Python, so an empty name hands out an
    /// actor that never runs: the driver only submits the creation task and the
    /// caller gets `Ok` with a 16-byte id whose first read returns
    /// [`RayError::Actor`] carrying the actor error message extracted from the
    /// payload (or the raw payload lossily decoded as UTF-8 if extraction fails). An empty module name fails in
    /// `python/ray/_private/function_manager.py:531` (`load_actor_class`) → `:589`
    /// (`_load_actor_class_from_local`) → `:138`
    /// (`load_function_or_class_from_local`), where
    /// `importlib.import_module(module_name)` raises `ValueError: Empty module name`;
    /// an empty class name fails at `python/ray/_raylet.pyx:2253`, which raises
    /// `TypeError: module.__new__(X): X is not a type object (module)` before
    /// `load_actor_class` is reached (the measured traceback holds only
    /// `_raylet.pyx:2432` and `:2253`). In both cases the worker exits with
    /// `SYSTEM_ERROR`. An interior NUL byte in `module`, `class`, or any
    /// [`ActorOptions`] string field returns [`RayError::Ffi`] at the Rust FFI
    /// boundary naming the field before entering C.
    ///
    /// The two name checks run before the local mode refusal below, so an empty
    /// name reports the name error in local mode too.
    ///
    /// Cluster mode creates the actor as usual.
    ///
    /// Local mode returns [`RayError::Ffi`] when both names are non-empty. That
    /// refusal runs before the options and the arguments are looked at, so in local
    /// mode this entry rejects every call with non-empty names whatever the options
    /// and the arguments are. The reason is the local submitter:
    /// `LocalModeTaskSubmitter::Submit` ignores the language and the module and
    /// builds every task as a C++ descriptor from the function name alone
    /// (`cpp/src/ray/runtime/task/local_mode_task_submitter.cc:39-40`), and the
    /// creation function name this entry sends is `"__init__"`. Without the refusal
    /// such a task reaches `TaskExecutor`, which finds no C++ function of that name
    /// and stores `PackError("unknown function: __init__")` as the actor state
    /// (`task_executor.cc:44-52`, `:313-331`) without raising anything: the caller
    /// would get `Ok` with a 16-byte id for an actor whose constructor never ran and
    /// whose Python calls are all refused (see [`Ray::actor_call_python`]), plus a
    /// name, when one is given, that `LocalModeTaskSubmitter::CreateActor` registers
    /// (`:143-152`) for [`Ray::get_actor`] to hand back (`:159-168`) (#68). With the
    /// refusal nothing is submitted and nothing is registered, so after a refused
    /// call [`Ray::get_actor`] still answers whatever the name held before it, which
    /// is `Ok(None)` when the name was free.
    ///
    /// The refusal covers one more case: a process that registers
    /// `#[rayrust::remote] fn __init__`. Without it, that Rust function would run in
    /// place of the Python constructor and its serialized return value would become
    /// the actor state.
    ///
    /// [`ActorOptions`] combinations that [`RayError::Ffi`] rejects before the FFI
    /// call keep their message: an isolated `bundle_index` reports
    /// `bundle_index N requires placement_group_id` in local mode too. The option
    /// diagnostics produced on the C side (a placement group in local mode, a group
    /// id of the wrong length, a `bundle_index` below -1) do not appear on this entry
    /// in local mode, because the refusal comes first; [`Ray::actor_create`] keeps
    /// all of them.
    ///
    /// `args` hold msgpack-serialized values. There is no `is_ref` here: constructor
    /// arguments cannot be passed by reference.
    ///
    /// `module` and `class` are put into the holder in cluster mode only, because
    /// local mode refuses a non-empty pair before the holder is built; the name
    /// checks above read them in both modes.
    pub fn actor_create_python(
        &self,
        module: &str,
        class: &str,
        args: &[&[u8]],
        opts: &ActorOptions,
    ) -> Result<ActorHandle, RayError> {
        actor_create_python_with_options_inner(module, class, args, opts)
    }

    /// Call a method on an actor (sync).
    ///
    /// `actor_id` must be exactly 16 bytes (the Ray 2.51.1 ActorID length); any
    /// other length returns [`RayError::Ffi`] before submission, with the process
    /// still alive.
    ///
    /// Beyond its length, the id must be a handle this process registered:
    /// [`Ray::actor_create`], [`Ray::actor_create_python`], [`Ray::get_actor`] or
    /// [`ActorHandle::from_serialized`]. Any other 16 bytes — garbage, a handle
    /// left over from a runtime that was shut down, the nil id of 16 `0xff`
    /// bytes — return [`RayError::Ffi`] naming the id. The reason is the
    /// core worker: `ActorManager::GetActorHandle` RAY_CHECKs an id it holds no
    /// handle for (`src/ray/core_worker/actor_manager.cc:52-59`), and a RAY_CHECK
    /// ends the process, which `RAY_CATCH` cannot catch.
    ///
    /// An actor created through the raw C ABI
    /// (`rayrust::sys::ray_actor_create_with_options`) does not enter that
    /// registry, so the typed call entries refuse its id as unregistered. In
    /// cluster mode, take the bytes from `rayrust::sys::ray_actor_handle_serialize`
    /// and hand them to [`ActorHandle::from_serialized`] to register it here;
    /// local mode has no such path back, so such an actor can only be called
    /// through the C ABI.
    ///
    /// The call this entry submits is a C++ one, so in cluster mode the handle
    /// must be a C++ actor. A Python actor returns [`RayError::Ffi`] naming its
    /// language and pointing at [`Ray::actor_call_python`]; a Java actor returns
    /// one saying this crate can neither create nor call Java actors. Local mode
    /// requires a registered handle but skips the language decision: no Python
    /// actor can be created there ([`Ray::actor_create_python`] refuses local
    /// mode) and the local submitter runs the registered Rust functions
    /// (`cpp/src/ray/runtime/task/local_mode_task_submitter.cc:39-40`).
    ///
    /// `is_ref[i] = true` means `args[i]` is a binary ObjectRef ID
    /// (pass by reference); such an id must be exactly 28 bytes, and it must be a
    /// reference this process holds and whose owner Ray knows; see
    /// [`Ray::task_call`]. An interior NUL byte in `func_name` returns
    /// [`RayError::Ffi`] naming `"func_name"` before entering C.
    ///
    /// Returns an untyped [`ObjectRef<()>`]: call [`ObjectRef::cast`] with the
    /// actual return type before calling `get()`, or use [`ObjectRef::get_value`].
    pub fn actor_call(
        &self,
        actor_id: &[u8],
        func_name: &str,
        args: &[&[u8]],
        is_ref: &[bool],
    ) -> Result<ObjectRef<()>, RayError> {
        actor_call_inner(actor_id, func_name, args, is_ref)
    }

    /// Asynchronously call a method on an actor.
    ///
    /// Returns a `'static` future — does not borrow `&self`.
    /// This allows the future to be spawned on `JoinSet` or similar.
    /// The future does not keep the runtime alive either: the epoch is taken
    /// when the future is created, and the blocking-pool closure checks it
    /// again right before the call to C++, so a future polled after the last
    /// `Ray` handle was dropped fails with `RayError::Runtime`.
    ///
    /// `is_ref[i] = true` means `args[i]` is a binary ObjectRef ID (pass by
    /// reference). Such an id must be exactly 28 bytes, and it must be a
    /// reference this process currently holds and whose owner Ray knows (a handle
    /// returned by `put` or by a task/actor call). A 28-byte id of unknown origin
    /// makes Ray's `TransformArgs` → `GetOwnerAddressOrDie` terminate the driver
    /// process, and local mode waits for it forever.
    ///
    /// `actor_id` must be exactly 16 bytes; any other length returns
    /// [`RayError::Ffi`] before submission, with the process still alive.
    ///
    /// The handle and language requirements are the ones [`Ray::actor_call`]
    /// documents: a handle this process registered ([`Ray::actor_create`],
    /// [`Ray::actor_create_python`], [`Ray::get_actor`] or
    /// [`ActorHandle::from_serialized`]), and in cluster mode a C++ actor. A
    /// handle from a runtime that is gone is refused before the call reaches the
    /// core worker, which would end the process on it.
    ///
    /// Returns an untyped [`ObjectRef<()>`]: call [`ObjectRef::cast`] with the
    /// actual return type before calling `get()`, or use [`ObjectRef::get_value`].
    pub fn actor_call_async(
        &self,
        actor_id: &[u8],
        func_name: &str,
        args: Vec<Vec<u8>>,
        is_ref: Vec<bool>,
    ) -> impl std::future::Future<Output = Result<ObjectRef<()>, RayError>> + Send + 'static {
        submit_actor_call_async(actor_id, func_name, TaskArgs::from_raw(args, is_ref))
    }

    /// Async actor method submission backed by a prepared [`TaskArgs`] (used by macro-generated callers).
    #[doc(hidden)]
    pub fn actor_call_async_with_args(
        &self,
        actor_id: &[u8],
        func_name: &str,
        args: TaskArgs,
    ) -> impl std::future::Future<Output = Result<ObjectRef<()>, RayError>> + Send + 'static {
        submit_actor_call_async(actor_id, func_name, args)
    }

    /// Call a method on a Python actor.
    ///
    /// `actor_id` must be exactly 16 bytes; any other length returns
    /// [`RayError::Ffi`] before the call reaches the SDK, with the process still
    /// alive. That width check runs before the local mode rejection below, so
    /// local mode with a short actor id reports the width error.
    ///
    /// In cluster mode the id must also be a handle this process registered
    /// ([`Ray::actor_create`], [`Ray::actor_create_python`], [`Ray::get_actor`] or
    /// [`ActorHandle::from_serialized`]) whose language is Python. An unregistered
    /// id returns [`RayError::Ffi`] naming it, because the SDK reads the actor's
    /// module and class from the core worker's actor handle, and that lookup
    /// RAY_CHECKs an id it holds no handle for
    /// (`src/ray/core_worker/actor_manager.cc:52-59`). A C++ actor's id is refused
    /// by the language check too: the SDK would read its creation descriptor as a
    /// `PythonFunctionDescriptor`
    /// (`cpp/src/ray/runtime/abstract_ray_runtime.cc:202-211`), and the C++ worker
    /// it lands on ends at
    /// `RAY_CHECK(ray_function.GetLanguage() == ray::Language::CPP)`
    /// (`cpp/src/ray/runtime/task/task_executor.cc:145`). A Java actor's id is
    /// refused as well: this crate can neither create nor call Java actors.
    ///
    /// A Python actor's id is accepted only when its handle carries a Python
    /// creation descriptor (field 6 of the serialized `rpc.ActorHandle`,
    /// `src/ray/protobuf/common.proto:158-164`). An id this process registered
    /// through [`ActorHandle::from_serialized`] with a handle whose descriptor is
    /// absent or of another type returns [`RayError::Ffi`] before the SDK runs,
    /// because that path reads the descriptor as a `PythonFunctionDescriptor`
    /// whatever the handle holds.
    ///
    /// `method_name` must be a method the Python actor really has; an empty one is
    /// refused before submission and a non-empty unknown one still ends the actor's
    /// worker.
    ///
    /// An empty `method_name` returns [`RayError::Ffi`] with a message starting
    /// `the method name is empty`, before the runtime lookup and before the local
    /// mode rejection below, so local mode with an empty method name reports that
    /// error while local mode with a non-empty one still reports the local mode
    /// error. An empty name is not always fatal: a Python instance can carry an
    /// attribute named with the empty string (`setattr(Class, "", method)`), and a
    /// cross-language call with that name reaches it (measured on Ray 2.51.1: the
    /// call read 42 and the actor kept answering). This process cannot tell such an
    /// actor apart from one without that attribute, and there the call ends the
    /// actor's worker: it exits with `SYSTEM_ERROR` (`Worker exits unexpectedly`) and
    /// a traceback holding `python/ray/_raylet.pyx:2432` (`task_execution_handler`),
    /// `:2291` (which calls `execute_task`) and `:1873`, where `execute_task` runs
    /// `function_name = execution_info.function_name` and raises
    /// `AttributeError: 'dict' object has no attribute 'function_name'`; the first
    /// read returns [`RayError::Actor`] carrying the actor error message extracted
    /// from the payload (or the raw payload lossily decoded as UTF-8 if extraction
    /// fails) and that actor cannot be called again. The empty name is refused in both cases, including the one where
    /// the method exists. A `method_name` containing an interior NUL byte returns
    /// [`RayError::Ffi`] at the Rust FFI boundary naming `"method_name"` before
    /// entering C, leaving the actor running.
    ///
    /// A non-empty method name the actor does not have cannot be told apart from a
    /// valid one here: this process holds no method table for the actor. Measured on
    /// 2.51.1, such a name ends the actor's worker with the same traceback as an
    /// empty one, so a caller must pass a method name that exists.
    ///
    /// `is_ref[i] = true` means `args[i]` is a binary ObjectRef ID (pass by
    /// reference). Three requirements apply to such an id:
    /// - it must be exactly 28 bytes; any other length returns [`RayError::Ffi`]
    ///   before submission, with the process still alive.
    /// - it must be a reference this process currently holds and whose owner Ray
    ///   knows. A 28-byte id of unknown origin makes Ray's `TransformArgs` →
    ///   `GetOwnerAddressOrDie` terminate the driver process.
    /// - it must carry cross-language or Python metadata (written by
    ///   [`Ray::put_xlang`] or produced by a Python worker); objects written by
    ///   [`Ray::put`] carry no metadata and Python rejects them when they arrive
    ///   as an argument.
    ///
    /// Local mode returns [`RayError::Ffi`] before any of the reference
    /// requirements are looked at:
    /// the SDK reads the actor's module and class from the core worker's actor
    /// handle before it builds the call
    /// (`cpp/src/ray/runtime/abstract_ray_runtime.cc:202-211`), and local mode
    /// never starts a core worker process. This entry receives only the actor id
    /// and the method name, so there is nothing to build that descriptor from.
    ///
    /// Returns an untyped [`ObjectRef<()>`]: call [`ObjectRef::cast`] with the
    /// actual return type before calling `get()`, or use [`ObjectRef::get_value`].
    pub fn actor_call_python(
        &self,
        actor_id: &[u8],
        method_name: &str,
        args: &[&[u8]],
        is_ref: &[bool],
    ) -> Result<ObjectRef<()>, RayError> {
        let id = actor_call_python_inner(actor_id, method_name, args, is_ref)?;
        Ok(ObjectRef::from_call_xlang(id))
    }

    /// Kill an actor by its handle.
    ///
    /// Returns `Ok(())` on success, `Err` if the C++ side reports an error.
    ///
    /// The actor id width needs no check here: `&ActorHandle` always carries a
    /// 16-byte id. The width check sits at the C entry, which a C caller can reach
    /// with a shorter id.
    ///
    /// A handle this process did not register — one left over from a runtime that
    /// was shut down — returns [`RayError::Ffi`] naming the id, in both modes. The
    /// core worker's `AbstractRayRuntime::KillActor` reads the id as an `ActorID`
    /// and asks the core worker for it; a cluster core worker that holds no such
    /// handle cannot report the failure without ending the process.
    ///
    /// Local mode returns [`RayError::Ffi`]: `AbstractRayRuntime::KillActor`
    /// starts with `CoreWorkerProcess::GetCoreWorker()`, whose
    /// `EnsureInitialized` calls `QuickExit()` (`_Exit(1)`,
    /// `src/ray/util/process.cc:845-848`) because local mode never starts a core
    /// worker process. A local actor lives in the calling process and ends with
    /// it, so there is nothing to kill.
    pub fn kill_actor(&self, handle: &ActorHandle, no_restart: bool) -> Result<(), RayError> {
        check_registered_actor("ray_actor_kill", handle.id())?;
        rayrust_sys::clear_error();
        actor_kill_inner(handle.id(), no_restart);
        // `ray_actor_kill` 返回 void，通过线程局部错误通道报告本地模式拒绝与 C++ 异常；
        // 这里用 `last_error().is_some()` 判定成败，依赖「失败一定记录消息，且二进制
        // 或非 UTF-8 载荷仍经 `ray_last_error_bytes` 返回 `Some`，只有未记录错误时才是
        // `None`」。
        if rayrust_sys::last_error().is_some() {
            return Err(ffi_error("ray_actor_kill"));
        }
        Ok(())
    }

    // ── Placement Groups ──────────────────────────────────────

    /// Create a placement group.
    /// `bundles_json` is a JSON array like `[{"CPU":1},{"CPU":1}]`.
    /// `strategy` is 0=PACK, 1=SPREAD, 2=STRICT_PACK, 3=STRICT_SPREAD.
    /// An interior NUL byte in `name` or `bundles_json` returns [`RayError::Ffi`]
    /// naming the field before entering C.
    pub fn placement_group_create(
        &self,
        name: &str,
        bundles_json: &str,
        strategy: i32,
    ) -> Result<Vec<u8>, RayError> {
        placement_group_create_inner(name, bundles_json, strategy)
    }

    /// Create a detached placement group that outlives the job that created it.
    ///
    /// Parameters follow [`Ray::placement_group_create`]. Requires a patched Ray C++ SDK
    /// (`PATCH_REV >= 4`); returns [`RayError::Unsupported`] when built against an official
    /// PyPI SDK.
    pub fn placement_group_create_detached(
        &self,
        name: &str,
        bundles_json: &str,
        strategy: i32,
    ) -> Result<Vec<u8>, RayError> {
        placement_group_create_with_options_inner(name, bundles_json, strategy, true)
    }

    /// Remove a placement group.
    ///
    /// `group_id` must be the 18-byte binary ID returned by [`Ray::placement_group_create`]; any
    /// other length (including empty) returns [`RayError::Ffi`] without terminating the process.
    ///
    /// Removing a non-existent or already-removed group returns `Ok(())` in both cluster and local
    /// modes. On return in cluster mode, GCS has already removed the name mapping and marked the
    /// entry `REMOVED` (`state == 3`); the historical row stays visible in [`Ray::placement_groups`]
    /// and [`Ray::placement_group_by_id`], while reserved node resources are released asynchronously.
    /// Upstream GCS RPC failures and timeouts throw `RayException` and surface as [`RayError::Ray`],
    /// while invalid ID lengths return [`RayError::Ffi`].
    pub fn placement_group_remove(&self, group_id: &[u8]) -> Result<(), RayError> {
        placement_group_remove_inner(group_id)
    }

    /// Wait for a placement group to become ready.
    ///
    /// `group_id` must be an 18-byte binary ID returned by [`Ray::placement_group_create`]; any
    /// other length returns [`RayError::Ffi`].
    ///
    /// `timeout_seconds` is forwarded to GCS: positive values wait up to that duration and return
    /// `Ok(false)` on timeout, `0` uses an immediate deadline (observed to return `Ok(true)` in
    /// tests for an already-ready group when the RPC completes in time, though not guaranteed under
    /// load), and negative values expire immediately (returning `Ok(false)` even if the group is
    /// already ready). If GCS reports that the group has already been removed, this returns
    /// `Err(RayError::Ray(_))`.
    ///
    /// Returns [`RayError::Ffi`] in local mode because upstream's local-mode runtime does not
    /// implement placement group readiness checks.
    pub fn placement_group_wait_ready(
        &self,
        group_id: &[u8],
        timeout_seconds: i32,
    ) -> Result<bool, RayError> {
        placement_group_wait_ready_inner(group_id, timeout_seconds)
    }

    /// List all placement groups known to the cluster GCS.
    ///
    /// Returned entries include historical rows with `state == 3` (`REMOVED`); inspect
    /// [`PlacementGroupInfo::state`] to filter live groups. Returns [`RayError::Ffi`] in local
    /// mode (no GCS accessor is initialized).
    pub fn placement_groups(&self) -> Result<Vec<PlacementGroupInfo>, RayError> {
        placement_groups_inner()
    }

    /// Look up a placement group by its 18-byte binary ID.
    ///
    /// `group_id` must be exactly 18 bytes (any other length returns [`RayError::Ffi`]). In
    /// cluster mode, a valid 18-byte ID for a removed group is still returned with `state == 3`
    /// (`REMOVED`), whereas an ID that has never existed returns [`RayError::Ffi`]. Returns
    /// [`RayError::Ffi`] in local mode.
    pub fn placement_group_by_id(&self, group_id: &[u8]) -> Result<PlacementGroupInfo, RayError> {
        placement_group_by_id_inner(group_id)
    }

    /// Look up a placement group by name within the current job's namespace.
    ///
    /// Groups created in other namespaces are not visible here. Because GCS deletes the name
    /// mapping immediately on [`Ray::placement_group_remove`], lookups after removal return
    /// [`RayError::Ffi`] even though [`Ray::placement_group_by_id`] still returns the `REMOVED`
    /// entry. Interior NUL bytes in `name` and local-mode calls return [`RayError::Ffi`].
    pub fn placement_group_by_name(&self, name: &str) -> Result<PlacementGroupInfo, RayError> {
        placement_group_by_name_inner(name)
    }

    // ── Misc ──────────────────────────────────────────────────

    /// Get the namespace of this job.
    ///
    /// Cluster mode returns the job config's namespace, which for a job that
    /// configured none is the random value Ray generates. The namespace scopes
    /// named actors — registration ([`RayConfig::namespace`]'s default and
    /// [`ActorOptions::ray_namespace`]) and lookup ([`Ray::get_actor`]) — and
    /// named placement groups ([`Ray::placement_group_by_name`]).
    ///
    /// Local mode returns whatever `RayConfig::namespace` gave `ray_init`, and the
    /// empty string when that was none: local mode never starts a core worker, so
    /// there is no job config to ask. Ray does record a namespace for a driver job
    /// regardless of the run mode (`ConfigInternal::ray_namespace`, generated when
    /// the caller configured none), but nothing in local mode reads it, so the
    /// anonymous namespace a cluster would report is not observable here. Local
    /// mode also keeps one flat name table: `CreateActor` registers by name only
    /// (`cpp/src/ray/runtime/task/local_mode_task_submitter.cc:143-152`) and
    /// `GetActor` ignores its `ray_namespace` argument (same file, `:159-167`),
    /// and its placement group queries are rejected outright.
    pub fn namespace(&self) -> Result<String, RayError> {
        get_namespace()
    }

    /// Get a named actor by name and namespace.
    ///
    /// `name` must not be empty: an empty name returns [`RayError::Ffi`] without
    /// touching Ray, because the core worker's
    /// `CoreWorker::GetNamedActorHandle` starts with `RAY_CHECK(!name.empty())`
    /// (`src/ray/core_worker/core_worker.cc:2594`) and RAY_CHECK terminates the
    /// process. An interior NUL byte in `name` or `namespace` returns
    /// [`RayError::Ffi`] at the Rust FFI boundary naming `"name"` or `"namespace"`
    /// before entering C. A name of only
    /// whitespace characters is legal and is not trimmed, so it is looked up as
    /// it is. `namespace` may be empty: the C++ submitter falls back to the job
    /// config's namespace for an empty one
    /// (`cpp/src/ray/runtime/task/native_task_submitter.cc:181-186`).
    ///
    /// Returns `Ok(Some(handle))` when the name is found and `Ok(None)` when it is
    /// not. A found handle joins the actor registry this process keeps, with the
    /// language and creation descriptor type the core worker recorded for the
    /// actor (`rpc.ActorHandle.actor_language`, field 5, and the oneof member in
    /// `actor_creation_task_function_descriptor`, field 6, of
    /// `src/ray/protobuf/core_worker.proto:27-79`; local mode reports C++ with the
    /// cpp descriptor), because the core worker hands out only the 16-byte id.
    /// [`Ray::actor_call`], [`Ray::actor_call_python`], [`Ray::kill_actor`] and
    /// [`ActorHandle::serialize`] then accept it under the requirements each of
    /// them documents: an entry whose language differs from the actor's refuses
    /// it, and [`Ray::actor_call_python`] additionally needs the Python creation
    /// descriptor.
    ///
    /// Local mode ignores `namespace` and looks the name up in its flat table. The
    /// empty-name check runs before the mode decision, so local mode returns
    /// [`RayError::Ffi`] for an empty name as well; before the check it answered
    /// `Ok(None)` there.
    pub fn get_actor(&self, name: &str, namespace: &str) -> Result<Option<ActorHandle>, RayError> {
        get_actor(name, namespace)
    }

    /// Cancel a remote task by object ID.
    /// `obj_id` must be exactly 28 bytes (the Ray 2.51.1 ObjectID length).
    ///
    /// Local mode returns [`RayError::Ffi`]: `CancelTask` exists only on the core
    /// worker, which local mode never starts. Its submitter keeps no handle to
    /// withdraw a task once it is submitted, so there is nothing to cancel.
    pub fn cancel(&self, obj_id: &[u8], force_kill: bool, recursive: bool) -> Result<(), RayError> {
        cancel(obj_id, force_kill, recursive)
    }

    /// Returns true if the current actor was restarted.
    ///
    /// A `bool` has no error channel, so a failure reads as `false`. Local mode
    /// always reports `false`; it takes the SINGLE_PROCESS branch, which does not
    /// touch the core worker.
    pub fn was_current_actor_restarted(&self) -> bool {
        was_current_actor_restarted()
    }

    /// The runtime context of this process; see [`RuntimeContext`].
    ///
    /// Equivalent to [`get_runtime_context`]. Inside a worker process use
    /// [`get_runtime_context`] directly, since no `Ray` handle exists there.
    pub fn runtime_context(&self) -> RuntimeContext {
        get_runtime_context()
    }

    /// Check if Ray is initialized.
    pub fn is_initialized(&self) -> bool {
        is_initialized()
    }

    /// Return whether this process was initialized in local mode (`RayConfig::local_mode`).
    pub fn is_local_mode(&self) -> bool {
        is_local_mode()
    }
}

// ─── Lifecycle ────────────────────────────────────────────────

/// 避免巨型 `runtime_env` 或长 `code_search_path` 把配置冲突错误消息撑爆。
fn preview_config_text(text: &str) -> String {
    const MAX_PREVIEW_BYTES: usize = 200;
    if text.len() <= MAX_PREVIEW_BYTES {
        return text.to_string();
    }
    let mut end = MAX_PREVIEW_BYTES;
    while end > 0 && !text.is_char_boundary(end) {
        end -= 1;
    }
    format!("{}... ({} bytes total)", &text[..end], text.len())
}

/// 列出两份配置里不同的字段，用来说明第二次 `connect` 为什么被拒。
fn config_mismatch_message(live: &RayConfig, requested: &RayConfig) -> String {
    let mut differences: Vec<String> = Vec::new();
    if live.address != requested.address {
        differences.push(format!(
            "address: {} -> {}",
            live.address, requested.address
        ));
    }
    if live.local_mode != requested.local_mode {
        differences.push(format!(
            "local_mode: {} -> {}",
            live.local_mode, requested.local_mode
        ));
    }
    if live.node_ip != requested.node_ip {
        differences.push(format!(
            "node_ip: {} -> {}",
            live.node_ip, requested.node_ip
        ));
    }
    if live.namespace != requested.namespace {
        differences.push(format!(
            "namespace: {} -> {}",
            live.namespace, requested.namespace
        ));
    }
    if live.runtime_env != requested.runtime_env {
        differences.push(format!(
            "runtime_env: {} -> {}",
            preview_config_text(&live.runtime_env),
            preview_config_text(&requested.runtime_env)
        ));
    }
    if live.log_dir != requested.log_dir {
        differences.push(format!(
            "log_dir: {} -> {}",
            live.log_dir, requested.log_dir
        ));
    }
    if live.code_search_path != requested.code_search_path {
        let live_paths = format!("{:?}", live.code_search_path);
        let req_paths = format!("{:?}", requested.code_search_path);
        differences.push(format!(
            "code_search_path: {} -> {}",
            preview_config_text(&live_paths),
            preview_config_text(&req_paths)
        ));
    }
    if live.default_actor_lifetime != requested.default_actor_lifetime {
        differences.push(format!(
            "default_actor_lifetime: {:?} -> {:?}",
            live.default_actor_lifetime, requested.default_actor_lifetime
        ));
    }
    format!(
        "Ray is already initialized with a different config: {}",
        differences.join(", ")
    )
}

/// Initialize Ray runtime with full config.
///
/// 成功之后发布新的运行时代次：此前创建的 `ObjectRef` 全部属于已经关闭的运行时。
pub(crate) fn init_with_config(config: &RayConfig) -> Result<(), RayError> {
    let address_c = cstring_field("ray_init", "address", &config.address)?;
    let local_mode = if config.local_mode { 1 } else { 0 };
    let node_ip_c = cstring_field("ray_init", "node_ip", &config.node_ip)?;
    for (idx, entry) in config.code_search_path.iter().enumerate() {
        check_no_nul("ray_init", &format!("code_search_path[{}]", idx), entry)?;
    }
    let code_search_path_c = cstring_field(
        "ray_init",
        "code_search_path",
        &config.code_search_path.join(":"),
    )?;
    let runtime_env_c = cstring_field("ray_init", "runtime_env", &config.runtime_env)?;
    let log_dir_c = cstring_field("ray_init", "log_dir", &config.log_dir)?;

    let namespace_c = cstring_field("ray_init", "namespace", &config.namespace)?;

    let ret = unsafe {
        rayrust_sys::ray_init(
            address_c.as_ptr(),
            local_mode,
            node_ip_c.as_ptr(),
            code_search_path_c.as_ptr(),
            runtime_env_c.as_ptr(),
            log_dir_c.as_ptr(),
            config.default_actor_lifetime as i32,
            namespace_c.as_ptr(),
        )
    };
    if ret != 0 {
        return Err(ffi_error("ray_init"));
    }

    struct InitRollbackGuard {
        active: bool,
    }
    impl Drop for InitRollbackGuard {
        fn drop(&mut self) {
            if self.active {
                crate::object_ref::retract_live_epoch();
                actor_registry::clear();
                shutdown();
            }
        }
    }
    let mut rollback = InitRollbackGuard { active: true };
    crate::object_ref::publish_live_epoch();
    rollback.active = false;

    Ok(())
}

/// 检查本机候选 Ray C++ SDK 目录下是否存在 `default_worker`。
/// 找到或无法确定候选目录时静默返回；候选目录存在却缺少 `default_worker` 时打印一次警告。
/// 探测 `python3 -c "import ray"` 给出的 `ray/cpp` 目录，最多等 5 秒。
///
/// 子进程没有内置超时：`import ray` 在坏的安装、NFS 卡住时会一直不返回，而这条
/// 路径在 `Ray::connect` 里。超时就杀掉子进程当作探测失败。
fn ray_cpp_dir_from_python() -> Option<std::path::PathBuf> {
    use std::io::Read;
    use std::process::{Command, Stdio};
    use std::time::{Duration, Instant};

    const PROBE_TIMEOUT: Duration = Duration::from_secs(5);

    let mut child = Command::new("python3")
        .args(["-c", "import ray, os; print(os.path.dirname(ray.__file__))"])
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .ok()?;
    // 先起一个线程把 stdout 读空：等子进程退出之后才读，输出一多就会在管道上互等。
    // 不 join：孙进程（usercustomize / .pth 钩子起的子进程）可能继承 stdout 的写端，
    // 子进程死后写端仍开着，`read_to_string` 永不返回，join 会把 `check_cpp_sdk`
    // 连同 `Ray::connect` 永久挂住，5 秒探测超时形同虚设。用 channel 收结果并按
    // 期限等待；期限后读线程就地丢弃，JoinHandle 的 drop 即 detach。
    let mut stdout = child.stdout.take()?;
    let (tx, rx) = std::sync::mpsc::channel::<String>();
    let _reader = std::thread::spawn(move || {
        let mut buf = String::new();
        let _ = stdout.read_to_string(&mut buf);
        let _ = tx.send(buf);
    });

    let deadline = Instant::now() + PROBE_TIMEOUT;
    let success = loop {
        match child.try_wait() {
            Ok(Some(status)) => break status.success(),
            Ok(None) => {
                if Instant::now() >= deadline {
                    let _ = child.kill();
                    let _ = child.wait();
                    break false;
                }
                std::thread::sleep(Duration::from_millis(20));
            }
            Err(_) => {
                let _ = child.kill();
                let _ = child.wait();
                break false;
            }
        }
    };
    // 读结果按同一期限等待：孙进程持有写端时 EOF 不会到来，期限一到就放弃，
    // 探测按超时处理。
    let output = rx
        .recv_timeout(deadline.saturating_duration_since(Instant::now()))
        .ok()?;
    if !success {
        return None;
    }
    let dir = output.trim();
    if dir.is_empty() {
        return None;
    }
    Some(std::path::PathBuf::from(dir).join("cpp"))
}

fn check_cpp_sdk() {
    // 探测要起 `python3`（`import ray` 通常 0.5–3 秒），警告也只该出现一次：
    // 整个检查按进程缓存。`Drop` 之后重新 `connect` 不会再付一次这个代价，也不会
    // 再刷一遍同样的警告。
    static PROBED: std::sync::OnceLock<()> = std::sync::OnceLock::new();
    PROBED.get_or_init(|| {
        let candidates: Vec<std::path::PathBuf> = match std::env::var("RAY_CPP_DIR")
            .ok()
            .filter(|s| !s.is_empty())
        {
            Some(dir) => vec![std::path::PathBuf::from(dir)],
            None => ray_cpp_dir_from_python().into_iter().collect(),
        };

        if candidates.is_empty() {
            return;
        }

        if candidates
            .iter()
            .any(|dir| dir.join("default_worker").exists())
        {
            return;
        }

        let checked: Vec<String> = candidates
            .iter()
            .map(|dir| dir.join("default_worker").display().to_string())
            .collect();
        eprintln!(
            "WARNING: Ray C++ SDK worker binary not found on this node (checked: {}).",
            checked.join(", ")
        );
        eprintln!("  Install it on this node with 'pip install ray[cpp]'.");
        eprintln!(
            "  Without default_worker, actor_create() succeeds but actor_call() hangs (NODE_DIED)."
        );
        eprintln!("  Use local mode (RayConfig::local()) to run without ray[cpp].");
    });
}

/// Check if Ray is initialized.
pub(crate) fn is_initialized() -> bool {
    unsafe { rayrust_sys::ray_is_initialized() }
}

/// 运行时是不是由别的 DSO 建的：本 .so 内联的 `RayRuntimeHolder` 为空，而进程里已有
/// 别人建的运行时。工人进程满足这条，驱动（含直接调 `ray_init` 的原始 C 驱动）不满足。
pub(crate) fn runtime_is_borrowed() -> bool {
    unsafe { rayrust_sys::ray_runtime_is_borrowed() != 0 }
}

/// Shutdown Ray runtime.
pub(crate) fn shutdown() {
    unsafe { rayrust_sys::ray_shutdown() }
}

// ─── Object Store ─────────────────────────────────────────────

/// Put an object into the object store.
/// Returns an ObjectRef that can be retrieved with `get`.
pub(crate) fn put<T: serde::Serialize>(value: &T) -> Result<ObjectRef<T>, RayError> {
    let data = serialize(value)?;
    let id = put_raw(&data)?;
    Ok(ObjectRef::from_call_id(id))
}

/// Put a cross-language value into the object store with a 9-byte XLANG header
/// and `"XLANG"` metadata (`CoreWorker::Put` in cluster mode; returns
/// [`RayError::Ffi`] in local mode).
pub(crate) fn put_xlang<T: serde::Serialize>(value: &T) -> Result<ObjectRef<T>, RayError> {
    let data = crate::serialize::serialize_xlang(value)?;
    let id = put_xlang_raw(&data)?;
    Ok(ObjectRef::from_call_xlang(id))
}

/// Asynchronously put an object into the object store.
pub(crate) async fn put_async<T>(value: T) -> Result<ObjectRef<T>, RayError>
where
    T: serde::Serialize + Send + 'static,
{
    let held_actors = crate::callback::snapshot_held_actors();
    let bytes = run_blocking_submission(held_actors.clone(), "serialize", move || {
        serialize(&value)
    })
    .await?;
    let id = run_blocking_submission(held_actors, "put_raw", move || put_raw(&bytes)).await?;
    Ok(ObjectRef::from_call_id(id))
}

/// Ray 的 `Get` / `Wait` 只接受 `-1` 或非负的毫秒期限，其他负值会让内部的
/// `RAY_CHECK` 终止整个进程，必须在进入 FFI 之前拒绝。
fn validate_timeout(timeout_ms: i32) -> Result<(), RayError> {
    if timeout_ms < -1 {
        return Err(RayError::Ffi(format!(
            "timeout_ms must be -1 (wait forever) or non-negative, got {}",
            timeout_ms
        )));
    }
    Ok(())
}

/// Convert a duration to the millisecond timeout Ray's `Get` takes.
///
/// Capped at `i32::MAX` (about 24 days). A `Duration` is never negative, so the
/// result can never become Ray's -1, which means wait forever.
pub(crate) fn duration_to_ms(timeout: std::time::Duration) -> i32 {
    timeout.as_millis().min(i32::MAX as u128) as i32
}

/// Wait for objects to be locally available.
///
/// # Arguments
/// * `object_refs` - References to wait for. Their ids must be pairwise distinct.
/// * `num_objects` - Minimum number of objects to wait for. Must be in
///   `1..=object_refs.len()`: Ray's own `CoreWorker::Wait` requires it whether or
///   not the objects are ready (src/ray/core_worker/core_worker.cc:1475-1483). In
///   local mode the ids are deduplicated while the count is passed on unchanged, so
///   when the count is above the deduplicated set size and at least one deduplicated
///   id is not in the local store yet, the request built there hits the RAY_CHECK in
///   src/ray/core_worker/store_provider/memory_store/memory_store.cc:89 and ends the
///   process; with every id already there, the store returns OK before building that
///   request and the same input answers Ok. Either way the wrapper rejects it first,
///   matching the cluster mode rule.
/// * `timeout_ms` - Timeout in milliseconds. -1 for infinite, other negative
///   values are rejected with `RayError::Ffi`.
///
/// Both the count and the duplicate-id check happen in `ray_wait` before the
/// runtime is touched, so local mode and cluster mode report the same sentence
/// and the process survives.
///
/// # Returns
/// A tuple of (ready, unready) object references.
pub(crate) fn wait<T>(
    object_refs: &[ObjectRef<T>],
    num_objects: usize,
    timeout_ms: i32,
) -> WaitResult<T> {
    for obj_ref in object_refs {
        check_epoch(obj_ref.epoch)?;
    }
    validate_timeout(timeout_ms)?;

    let ids: Vec<RayBytes> = object_refs
        .iter()
        .map(|r| RayBytes {
            data: r.id.as_ptr() as *const std::os::raw::c_char,
            len: r.id.len(),
        })
        .collect();

    let result = unsafe { rayrust_sys::ray_wait(ids.as_ptr(), ids.len(), num_objects, timeout_ms) };

    if result.is_null() {
        return Err(ffi_error("ray_wait"));
    }

    let mut ready = Vec::new();
    let mut unready = Vec::new();
    for (i, obj) in object_refs.iter().enumerate() {
        let is_ready = unsafe { *result.add(i) };
        if is_ready {
            ready.push(obj.clone());
        } else {
            unready.push(obj.clone());
        }
    }
    unsafe { rayrust_sys::ray_free_bools(result) };

    Ok((ready, unready))
}

// ─── Raw object store operations ──────────────────────────────

/// Put raw bytes into the object store. Returns the binary object ID.
pub(crate) fn put_raw(data: &[u8]) -> Result<Vec<u8>, RayError> {
    let bytes =
        unsafe { rayrust_sys::ray_put(data.as_ptr() as *const std::os::raw::c_char, data.len()) };
    let guard = unsafe { CBytesGuard::from_owned_ffi(bytes) }.ok_or_else(|| ffi_error("ray_put"))?;
    Ok(guard.as_slice().to_vec())
}

/// Put cross-language bytes (9-byte XLANG header + msgpack body) into the
/// object store with `"XLANG"` metadata. Returns the binary object ID.
pub(crate) fn put_xlang_raw(data: &[u8]) -> Result<Vec<u8>, RayError> {
    let bytes = unsafe {
        rayrust_sys::ray_put_xlang(data.as_ptr() as *const std::os::raw::c_char, data.len())
    };
    let guard = unsafe { CBytesGuard::from_owned_ffi(bytes) }.ok_or_else(|| ffi_error("ray_put_xlang"))?;
    Ok(guard.as_slice().to_vec())
}

/// Get raw object bytes from the object store by binary ID. Blocks until ready.
///
/// 返回持有 C 缓冲区的 [`CBytesGuard`]，调用方可在其切片上原地解码并在作用域结束时释放。
pub(crate) fn get_raw(id: &[u8]) -> Result<CBytesGuard, RayError> {
    get_raw_timeout(id, -1)
}

/// Get raw object bytes from the object store by binary ID with timeout.
///
/// 返回持有 C 缓冲区的 [`CBytesGuard`]。收到零长度缓冲区（不带错误文本的未翻译失败对象）
/// 时由 C 侧记录并返回 `RayError::Unclassified`；携带未翻译错误帧的对象有非空载荷，这里
/// 原样返回缓冲区守卫，由上层读取入口在解码之前识别为 `RayError::Unclassified`。
pub(crate) fn get_raw_timeout(id: &[u8], timeout_ms: i32) -> Result<CBytesGuard, RayError> {
    validate_timeout(timeout_ms)?;

    // Clear first so the kind read below belongs to this call.
    rayrust_sys::clear_error();
    let bytes = unsafe {
        rayrust_sys::ray_get(
            id.as_ptr() as *const std::os::raw::c_char,
            id.len(),
            timeout_ms as c_int,
        )
    };
    let guard = unsafe { CBytesGuard::from_owned_ffi(bytes) }.ok_or_else(|| {
        if rayrust_sys::last_error_kind() == ErrorKind::None {
            RayError::Ffi(format!(
                "ray_get returned no data and recorded no error for a {} byte id",
                id.len()
            ))
        } else {
            ffi_error("ray_get")
        }
    })?;
    Ok(guard)
}

// ─── Task ─────────────────────────────────────────────────────

/// `task_call_async` 与 `task_call_async_with_args` 的共同主体。
///
/// 代次在创建 future 时取，参数准备失败时在这里返回、不提交任务。保活集合被移进
/// `spawn_blocking` 的闭包，活到 FFI 调用返回为止：future 在排队期间被丢弃时，
/// 参数引用仍然键在闭包里。
fn submit_task_async(
    func_name: &str,
    args: TaskArgs,
    opts: &TaskOptions,
) -> impl std::future::Future<Output = Result<ObjectRef<()>, RayError>> + Send + 'static {
    let func_name = func_name.to_string();
    let epoch = crate::object_ref::live_epoch();
    // 同时在构造时刻与首次轮询时刻拍下 `HELD_ACTORS` 与父回调存活令牌，兼顾「actor 内或
    // 关联函数内构造后 `tokio::spawn` 出去轮询」与「预先构造后传入回调内轮询」两种路径。
    let creation_held = crate::callback::snapshot_held_actors();
    let creation_cb = snapshot_effective_callback_tokens();
    // 校验与 options JSON 都在创建 future 之前算好：字段组合不合法时连 JSON 都
    // 不生成，错误在第一次轮询时返回，任务不会被提交（与 `into_parts` 的错误同一
    // 时机）。
    let options_json = check_task_options(opts).map(|()| opts.to_json());
    async move {
        let options_json = options_json?;
        let (args, is_ref, held) = args.into_parts()?;
        let mut held_actors = crate::callback::snapshot_held_actors();
        crate::callback::merge_held_actors(&mut held_actors, creation_held);
        task_call_inner_async(
            func_name,
            args,
            is_ref,
            held,
            epoch,
            options_json,
            held_actors,
            creation_cb,
        )
        .await
    }
}

/// `is_ref` 要么为空（所有参数都是值），要么与 `args` 一一对应。
///
/// 长度对不上时 C 侧会按 `arg_count` 越界读：读到的那一字节会让参数被静默地按错误
/// 形状解释，或者让一个短 buffer 被当成对象 id 而终止进程。错误文本与 C 入口
/// `check_reference_arg_ids` 一致，类别同为 `RAY_ERROR_KIND_GENERIC`。
fn check_is_ref_len(args_len: usize, is_ref: &[bool]) -> Result<(), RayError> {
    if is_ref.is_empty() || is_ref.len() == args_len {
        return Ok(());
    }
    Err(RayError::Ffi(format!(
        "is_ref_count ({}) does not match arg_count ({}); pass an empty slice to treat every argument as a value",
        is_ref.len(),
        args_len
    )))
}

/// Call a remote task by function name.
/// `is_ref[i] = true` means args[i] is a binary ObjectRef ID (pass by reference).
/// `is_ref` can be empty slice to treat all args as values.
pub(crate) fn task_call_inner(
    func_name: &str,
    args: &[&[u8]],
    is_ref: &[bool],
    opts: &TaskOptions,
) -> Result<ObjectRef<()>, RayError> {
    check_is_ref_len(args.len(), is_ref)?;
    check_task_options(opts)?;
    task_call_json_inner(func_name, args, is_ref, &opts.to_json())
}

/// `task_call_inner` 的主体，`options_json` 已由调用方算好（异步路径在闭包外算，
/// 随闭包 move 进来）。空字符串与 NULL 等价：不设任何选项。
pub(crate) fn task_call_json_inner(
    func_name: &str,
    args: &[&[u8]],
    is_ref: &[bool],
    options_json: &str,
) -> Result<ObjectRef<()>, RayError> {
    check_is_ref_len(args.len(), is_ref)?;
    let func_c = cstring_field("ray_task_call_with_options", "func_name", func_name)?;
    let options_json_c = cstring_field("ray_task_call_with_options", "options_json", options_json)?;
    let args_arr = build_args_array(args);
    let (is_ref_ptr, is_ref_count) = if is_ref.is_empty() {
        (std::ptr::null(), 0)
    } else {
        (is_ref.as_ptr(), is_ref.len())
    };

    let bytes = unsafe {
        rayrust_sys::ray_task_call_with_options(
            func_c.as_ptr(),
            args_arr.as_ptr(),
            args_arr.len(),
            is_ref_ptr,
            is_ref_count,
            if options_json_c.as_bytes().is_empty() {
                std::ptr::null()
            } else {
                options_json_c.as_ptr()
            },
        )
    };

    let guard = unsafe { CBytesGuard::from_owned_ffi(bytes) }
        .ok_or_else(|| ffi_error_detail("ray_task_call_with_options", func_name))?;
    Ok(ObjectRef::from_call_id(guard.as_slice().to_vec()))
}

/// 顶层本地远程任务异步提交的并发 OS 线程上限（与 actor 提交隔离，互不阻塞）。
static LOCAL_TOP_LEVEL_TASK_SUBMISSIONS: std::sync::LazyLock<
    std::sync::Arc<tokio::sync::Semaphore>,
> = std::sync::LazyLock::new(|| std::sync::Arc::new(tokio::sync::Semaphore::new(64)));

/// 每个本地 actor 独立的顶层并发槽位表与配置的 `max_concurrency`：
/// 信号量容量严格遵守该 actor 创建时的 `ActorOptions::max_concurrency`（未指定时默认 `1`，
/// 与集群模式一致），同时应用于本地模式下的顶层同步调用与顶层异步提交；嵌套/重入调用
/// 本地 actor 并发许可表：按已分配桶容量计数并在达到阈值后重建新 `HashMap`，
/// 彻底清除墓碑并把底层桶数收缩回 `O(live)`，保证突发峰值回落后后续小批次插入
/// 与查询仍严格摊还 O(1)。
struct LocalActorPermitTable {
    map: std::collections::HashMap<Vec<u8>, std::sync::Weak<tokio::sync::Semaphore>>,
    insertions_since_rebuild: usize,
    next_rebuild_at: usize,
}

impl LocalActorPermitTable {
    fn new() -> Self {
        Self {
            map: std::collections::HashMap::new(),
            insertions_since_rebuild: 0,
            next_rebuild_at: 64,
        }
    }

    fn clear(&mut self) {
        self.map = std::collections::HashMap::new();
        self.insertions_since_rebuild = 0;
        self.next_rebuild_at = 64;
    }
}

static LOCAL_ACTOR_PERMITS: std::sync::LazyLock<std::sync::Mutex<LocalActorPermitTable>> =
    std::sync::LazyLock::new(|| std::sync::Mutex::new(LocalActorPermitTable::new()));

static LOCAL_ACTOR_CONCURRENCY: std::sync::LazyLock<
    std::sync::Mutex<std::collections::HashMap<Vec<u8>, usize>>,
> = std::sync::LazyLock::new(|| std::sync::Mutex::new(std::collections::HashMap::new()));

fn record_local_actor_concurrency(actor_id: &[u8], max_concurrency: i32) {
    let slots = usize::try_from(max_concurrency).unwrap_or(1).max(1);
    let mut map = LOCAL_ACTOR_CONCURRENCY
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    map.insert(actor_id.to_vec(), slots);
}

fn local_actor_semaphore(actor_id: &[u8]) -> std::sync::Arc<tokio::sync::Semaphore> {
    let slots = {
        let cmap = LOCAL_ACTOR_CONCURRENCY
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        cmap.get(actor_id).copied().unwrap_or(1)
    };
    let mut table = LOCAL_ACTOR_PERMITS
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    if let Some(sem) = table.map.get(actor_id).and_then(|w| w.upgrade()) {
        return sem;
    }
    if table.insertions_since_rebuild >= table.next_rebuild_at {
        // 用全新 `HashMap` 重建以彻底消除 `retain` 遗留的墓碑与过大底层桶数组，
        // 并将下次重建阈值设在至少 `max(new_capacity, 64)` 次插入之后，确保严格摊还 O(1)。
        let mut live_entries = Vec::new();
        for (k, v) in table.map.drain() {
            if v.strong_count() > 0 {
                live_entries.push((k, v));
            }
        }
        let target_cap = live_entries.len().saturating_mul(2).max(64);
        let mut fresh = std::collections::HashMap::with_capacity(target_cap);
        for (k, v) in live_entries {
            fresh.insert(k, v);
        }
        let next_threshold = fresh.capacity().max(64);
        table.map = fresh;
        table.insertions_since_rebuild = 0;
        table.next_rebuild_at = next_threshold;
    }
    let sem = std::sync::Arc::new(tokio::sync::Semaphore::new(slots));
    table
        .map
        .insert(actor_id.to_vec(), std::sync::Arc::downgrade(&sem));
    table.insertions_since_rebuild = table.insertions_since_rebuild.saturating_add(1);
    sem
}

/// 为本地模式顶层同步 actor 调用获取 `max_concurrency` 并发许可：
/// - 无竞争时在所有线程上经 `try_acquire_owned` 立即拿到；
/// - 发生竞争时：普通 OS 线程及经 `with_blocking_context` 显式标记的离线阻塞线程阻塞等待
///   许可释放；未标记的 Tokio 执行器线程立即快速失败并引导改用生成的异步调用器或
///   `rayrust::with_blocking_context`。
fn acquire_local_sync_permit(
    sem: std::sync::Arc<tokio::sync::Semaphore>,
    label: &'static str,
) -> Result<tokio::sync::OwnedSemaphorePermit, RayError> {
    if let Ok(permit) = sem.clone().try_acquire_owned() {
        return Ok(permit);
    }
    if crate::callback::is_on_tokio_executor_thread() {
        return Err(RayError::Runtime(format!(
            "synchronous {label} cannot block on a contended actor concurrency limit from a \
             tokio executor thread; use the generated async method caller, or wrap calls made \
             inside tokio::task::spawn_blocking with rayrust::with_blocking_context"
        )));
    }
    let in_tokio = tokio::runtime::Handle::try_current().is_ok();
    let wait_permit = move || {
        crate::async_runtime::infra_runtime()
            .block_on(sem.acquire_owned())
            .map_err(|_| RayError::Runtime(format!("{label} semaphore closed")))
    };
    if !in_tokio {
        wait_permit()
    } else {
        // `spawn_blocking` 线程已进入调用方 Tokio 上下文，直接调用 `infra_runtime().block_on`
        // 会触发 Tokio 嵌套 runtime panic，因此经由 scoped 辅助线程等待信号量。
        std::thread::scope(|s| {
            let jh = std::thread::Builder::new()
                .spawn_scoped(s, wait_permit)
                .map_err(|e| RayError::Runtime(format!("{label} permit waiter spawn error: {e}")))?;
            jh.join()
                .map_err(|_| RayError::Runtime(format!("{label} permit waiter panicked")))?
        })
    }
}

/// 与 C 入口 `check_reference_arg_ids` 对齐的参数缓冲区前置校验（空 `is_ref` 按全值参数
/// 处理）：在等待引用参数或排队获取并发许可之前，直接以 `RayError::Ffi` 拒绝零长度值参数
/// 和非法引用 ID 宽度。
fn validate_arg_buffer_slices_pre_wait(
    label: &str,
    args: &[&[u8]],
    is_ref: &[bool],
) -> Result<(), RayError> {
    for (i, arg) in args.iter().enumerate() {
        let flag = is_ref.get(i).copied().unwrap_or(false);
        if flag {
            if arg.len() != crate::object_ref::OBJECT_ID_LEN {
                return Err(RayError::Ffi(format!(
                    "{label}: argument {i} is passed by reference, so its id must be {} bytes, got {} bytes",
                    crate::object_ref::OBJECT_ID_LEN,
                    arg.len()
                )));
            }
        } else if arg.is_empty() {
            return Err(RayError::Ffi(format!(
                "{label}: argument {i} is a zero-length value argument"
            )));
        }
    }
    Ok(())
}

/// 同步路径（含嵌套与顶层调用）在进入 C 侧 `Get` 或获取顶层本地 actor 并发许可前，
/// 先校验全部按引用传入 `ObjectRef` 参数就绪：
/// - 在 Tokio 执行器线程上遇未就绪引用立即返回错误，绝不阻塞执行器；
/// - 在普通 OS 线程上先不持许可等待引用就绪，避免未就绪引用占着 `max_concurrency` 槽位。
fn wait_local_sync_ref_args_before_permit(
    args: &[&[u8]],
    is_ref: &[bool],
) -> Result<(), RayError> {
    if !is_local_mode() || is_ref.is_empty() || is_ref.len() != args.len() {
        return Ok(());
    }
    let mut seen = std::collections::HashSet::new();
    let mut ref_objs: Vec<ObjectRef<()>> = Vec::new();
    for (arg, &flag) in args.iter().zip(is_ref.iter()) {
        if flag && arg.len() == crate::object_ref::OBJECT_ID_LEN && seen.insert(*arg) {
            ref_objs.push(ObjectRef::from(arg.to_vec()));
        }
    }
    if ref_objs.is_empty() {
        return Ok(());
    }
    let (_, remaining) = wait(&ref_objs, ref_objs.len(), 0)?;
    if remaining.is_empty() {
        return Ok(());
    }
    if crate::callback::is_on_tokio_executor_thread() {
        return Err(RayError::Runtime(
            "synchronous actor_call cannot block waiting for an unready ObjectRef argument from \
             a tokio executor thread; use the generated async method caller, or wrap calls made \
             inside tokio::task::spawn_blocking with rayrust::with_blocking_context"
                .to_string(),
        ));
    }
    let _ = wait(&remaining, remaining.len(), -1)?;
    Ok(())
}

fn clear_local_actor_permits() {
    LOCAL_ACTOR_PERMITS
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .clear();
    LOCAL_ACTOR_CONCURRENCY
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .clear();
    LOCAL_REF_WAITERS.wake_all();
}

/// 携带全部有效父回调/许可/继承存活令牌 ID 的跨动态库共享集合（纯 POD `u64`）。
pub(crate) type CallbackTokenSnapshot = Vec<u64>;

fn unpack_cb_token_bytes(mut raw: rayrust_sys::RayBytes) -> CallbackTokenSnapshot {
    if raw.data.is_null() || raw.len == 0 {
        return Vec::new();
    }
    let elem_size = std::mem::size_of::<u64>();
    let count = raw.len / elem_size;
    let mut out = Vec::with_capacity(count);
    unsafe {
        let mut cursor = raw.data as *const u8;
        for _ in 0..count {
            out.push(std::ptr::read_unaligned(cursor as *const u64));
            cursor = cursor.add(elem_size);
        }
        rayrust_sys::ray_free_bytes(&mut raw);
    }
    out
}

fn swap_cb_tokens_raw(tokens: &[u64], merge: bool) -> CallbackTokenSnapshot {
    let ptr = if tokens.is_empty() {
        std::ptr::null()
    } else {
        tokens.as_ptr()
    };
    let raw = unsafe { rayrust_sys::ray_ctx_cb_tokens_swap(ptr, tokens.len(), merge) };
    unpack_cb_token_bytes(raw)
}

/// 判定令牌集合中是否仍存在至少一个尚未失效的存活令牌。
pub(crate) fn has_live_callback_tokens(tokens: &[u64]) -> bool {
    tokens
        .iter()
        .any(|&tok| unsafe { rayrust_sys::ray_ctx_is_token_live(tok) })
}

/// 按 `token_id` 在均摊 $O(|dst| + |extra|)$ 时间内将 `extra` 中仍存活的令牌去重合并进 `dst`
/// 并剔除失效令牌，避免多层嵌套调用链快照翻倍或退化为二次方扫描。
pub(crate) fn merge_callback_tokens(
    dst: &mut CallbackTokenSnapshot,
    extra: CallbackTokenSnapshot,
) {
    let mut seen = std::collections::HashSet::with_capacity(dst.len() + extra.len());
    dst.retain(|&tok| unsafe { rayrust_sys::ray_ctx_is_token_live(tok) } && seen.insert(tok));
    for tok in extra {
        if unsafe { rayrust_sys::ray_ctx_is_token_live(tok) } && seen.insert(tok) {
            dst.push(tok);
        }
    }
}

/// 在辅助/嵌套 OS 线程启动之初安装继承自父线程的存活令牌集合（写入跨动态库共享线程表，
/// 由 `pthread_key_t` 析构器在所有用户 TLS 析构器之后清理）。
pub(crate) fn install_inherited_thread_tokens(tokens: CallbackTokenSnapshot) {
    crate::callback::install_fallback_thread_exit_cleanup();
    if has_live_callback_tokens(&tokens) {
        let _ = swap_cb_tokens_raw(&tokens, true);
    }
}

/// 在复用线程（如 `spawn_blocking` 或 Tokio worker 轮询）上临时合并安装继承的存活令牌集合，
/// 退出时恢复原集合。
pub(crate) fn with_inherited_thread_tokens<R>(
    tokens: CallbackTokenSnapshot,
    f: impl FnOnce() -> R,
) -> R {
    if !has_live_callback_tokens(&tokens) {
        return f();
    }
    struct Reset(CallbackTokenSnapshot);
    impl Drop for Reset {
        fn drop(&mut self) {
            let prev = std::mem::take(&mut self.0);
            let _ = swap_cb_tokens_raw(&prev, false);
        }
    }
    let prev = swap_cb_tokens_raw(&tokens, true);
    let _reset = Reset(prev);
    f()
}

/// 拍下当前 OS 线程全部有效的父回调、线程许可及继承存活令牌（跨主程序与所有已加载
/// worker `.so` 共享）。
pub(crate) fn snapshot_effective_callback_tokens() -> CallbackTokenSnapshot {
    let raw = unsafe { rayrust_sys::ray_ctx_cb_tokens_snapshot() };
    unpack_cb_token_bytes(raw)
}

/// 本地异步提交的并发归属分类：远程任务走全局任务信号量，actor 方法按目标 `actor_id`
/// 独立限流，非提交类操作（如 `get_async`/`wait_async`）在嵌套时走独立线程不限流。
pub(crate) enum LocalBlockingScope<'a> {
    None,
    Task,
    Actor(&'a [u8]),
}

/// 本地模式下所有按引用传参等待复用的单一后台就绪监控器：
/// 1. 进程内至多维护 1 个常驻监控线程，空闲时在 Condvar 上休眠，不随并发提交数增长 OS 线程；
/// 2. 多个同代次提交依赖同一 `ObjectRef` 时共享同一份 `wait` 条目；
/// 3. 按 `(epoch, id)` 隔离代次，持锁校验当前代次，任何旧代次条目在重启/关闭时立刻唤醒退出；
/// 4. 调用方 future 被 drop 后 `oneshot::Sender::is_closed()` 为真，下个 10ms 切片立即清理。
struct LocalRefWaiterState {
    waiters: std::collections::HashMap<(u64, Vec<u8>), Vec<tokio::sync::oneshot::Sender<()>>>,
    thread_started: bool,
}

struct LocalRefWaiterService {
    state: std::sync::Mutex<LocalRefWaiterState>,
    cv: std::sync::Condvar,
}

static LOCAL_REF_WAITERS: std::sync::LazyLock<LocalRefWaiterService> =
    std::sync::LazyLock::new(|| LocalRefWaiterService {
        state: std::sync::Mutex::new(LocalRefWaiterState {
            waiters: std::collections::HashMap::new(),
            thread_started: false,
        }),
        cv: std::sync::Condvar::new(),
    });

impl LocalRefWaiterService {
    fn register(
        &'static self,
        epoch: u64,
        ids: Vec<Vec<u8>>,
    ) -> Result<Vec<tokio::sync::oneshot::Receiver<()>>, RayError> {
        let mut guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
        // 在持有 waiter 表锁期间校验代次：即使 shutdown + restart 夹在 0ms 探测与登记之间，
        // 旧代次也不会被登记到新代次中无限等待。
        check_epoch(epoch)?;
        if !guard.thread_started {
            std::thread::Builder::new()
                .name("rayrust-local-ref-waiter".to_string())
                .spawn(move || self.run_loop())
                .map_err(|e| {
                    RayError::Runtime(format!("failed to spawn local ref waiter thread: {e}"))
                })?;
            guard.thread_started = true;
        }
        let mut rxs = Vec::with_capacity(ids.len());
        for id in ids {
            let (tx, rx) = tokio::sync::oneshot::channel();
            guard.waiters.entry((epoch, id)).or_default().push(tx);
            rxs.push(rx);
        }
        self.cv.notify_one();
        Ok(rxs)
    }

    fn wake_all(&self) {
        let drained: Vec<Vec<tokio::sync::oneshot::Sender<()>>> = {
            let mut guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
            guard.waiters.drain().map(|(_, v)| v).collect()
        };
        for list in drained {
            for tx in list {
                let _ = tx.send(());
            }
        }
    }

    fn wake_epoch(&self, target_epoch: u64) {
        let mut to_notify = Vec::new();
        {
            let mut guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
            guard.waiters.retain(|(entry_epoch, _), list| {
                if *entry_epoch == target_epoch {
                    to_notify.push(std::mem::take(list));
                    false
                } else {
                    true
                }
            });
        }
        for list in to_notify {
            for tx in list {
                let _ = tx.send(());
            }
        }
    }

    fn run_loop(&self) {
        loop {
            let (active_epoch, objs): (u64, Vec<ObjectRef<()>>) = {
                let mut guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
                loop {
                    let cur_epoch = crate::object_ref::live_epoch();
                    let mut stale_senders = Vec::new();
                    guard.waiters.retain(|(entry_epoch, _), list| {
                        list.retain(|tx| !tx.is_closed());
                        if list.is_empty() {
                            return false;
                        }
                        if cur_epoch == 0 || *entry_epoch != cur_epoch {
                            stale_senders.push(std::mem::take(list));
                            return false;
                        }
                        true
                    });
                    if !stale_senders.is_empty() {
                        drop(guard);
                        for list in stale_senders {
                            for tx in list {
                                let _ = tx.send(());
                            }
                        }
                        guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
                        continue;
                    }
                    if !guard.waiters.is_empty() {
                        let list = guard
                            .waiters
                            .keys()
                            .map(|(_, id)| ObjectRef::from(id.clone()))
                            .collect();
                        break (cur_epoch, list);
                    }
                    guard = self.cv.wait(guard).unwrap_or_else(|e| e.into_inner());
                }
            };
            match wait(&objs, 1, 10) {
                Ok((ready, _)) => {
                    if ready.is_empty() {
                        continue;
                    }
                    let mut to_notify = Vec::new();
                    {
                        let mut guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
                        for r in ready {
                            if let Some(list) =
                                guard.waiters.remove(&(active_epoch, r.id().to_vec()))
                            {
                                to_notify.push(list);
                            }
                        }
                    }
                    for list in to_notify {
                        for tx in list {
                            let _ = tx.send(());
                        }
                    }
                }
                Err(_) => {
                    // 仅唤醒本次轮询对应的 `active_epoch`，绝不误伤重启后新代次刚登记的等待者。
                    self.wake_epoch(active_epoch);
                }
            }
        }
    }
}

/// 与 C 入口 `check_reference_arg_ids` 对齐的参数缓冲区前置校验：在等待引用参数或排队获取
/// 顶层提交许可之前，直接以 `RayError::Ffi` 拒绝零长度值参数和非法引用 ID 宽度。
fn validate_arg_buffers_pre_wait(
    label: &str,
    args: &[Vec<u8>],
    is_ref: &[bool],
) -> Result<(), RayError> {
    for (i, arg) in args.iter().enumerate() {
        let flag = is_ref.get(i).copied().unwrap_or(false);
        if flag {
            if arg.len() != crate::object_ref::OBJECT_ID_LEN {
                return Err(RayError::Ffi(format!(
                    "{label}: argument {i} is passed by reference, so its id must be {} bytes, got {} bytes",
                    crate::object_ref::OBJECT_ID_LEN,
                    arg.len()
                )));
            }
        } else if arg.is_empty() {
            return Err(RayError::Ffi(format!(
                "{label}: argument {i} is a zero-length value argument"
            )));
        }
    }
    Ok(())
}

/// 与 `ray_c.cc` 保持一致的内部保留函数名（禁止作为普通任务或 actor 方法调用）。
const RESERVED_INTERNAL_STATE_ID_COUNTER_KEY: &str = "\x01__rayrust_internal_state_id_counter__";

/// 校验本地模式下按引用传入参数前的最小前置条件（与 `task_call_json_inner` 保持一致），
/// 避免非法函数名/保留内部名/选项/参数缓冲区在等待未就绪引用或排队获取许可时被推迟。
fn validate_task_call_pre_wait(
    func_name: &str,
    args: &[Vec<u8>],
    is_ref: &[bool],
    epoch: u64,
    options_json: &str,
) -> Result<(), RayError> {
    check_epoch(epoch)?;
    if func_name.is_empty() {
        return Err(RayError::Ffi(
            "ray_task_call_with_options: func_name cannot be empty".to_string(),
        ));
    }
    if func_name == RESERVED_INTERNAL_STATE_ID_COUNTER_KEY {
        return Err(RayError::Ffi(
            "ray_task_call_with_options: func_name is reserved for rayrust internal use".to_string(),
        ));
    }
    check_is_ref_len(args.len(), is_ref)?;
    let _ = cstring_field("ray_task_call_with_options", "func_name", func_name)?;
    let _ = cstring_field("ray_task_call_with_options", "options_json", options_json)?;
    validate_arg_buffers_pre_wait("ray_task_call_with_options", args, is_ref)?;
    Ok(())
}

/// 校验本地模式下按引用传入参数前的最小前置条件（与 `actor_call_inner` 保持一致），
/// 避免非法 actor ID / 未注册 actor / 空或保留或含 NUL 方法名 / 非法参数缓冲区被推迟。
fn validate_actor_call_pre_wait(
    actor_id: &[u8],
    func_name: &str,
    args: &[Vec<u8>],
    is_ref: &[bool],
    epoch: u64,
) -> Result<(), RayError> {
    check_epoch(epoch)?;
    let _ = check_registered_actor("ray_actor_call", actor_id)?;
    if func_name.is_empty() {
        return Err(RayError::Ffi(
            "ray_actor_call: func_name cannot be empty".to_string(),
        ));
    }
    if func_name == RESERVED_INTERNAL_STATE_ID_COUNTER_KEY {
        return Err(RayError::Ffi(
            "ray_actor_call: func_name is reserved for rayrust internal use".to_string(),
        ));
    }
    check_is_ref_len(args.len(), is_ref)?;
    let _ = cstring_field("ray_actor_call", "func_name", func_name)?;
    validate_arg_buffers_pre_wait("ray_actor_call", args, is_ref)?;
    Ok(())
}

/// 本地模式下在获取顶层提交许可之前，先等待全部按引用传入的 `ObjectRef` 参数就绪，
/// 避免未就绪的引用参数占满 actor 或任务并发许可槽位。
/// 每次唤醒后重新校验代次并做 0ms 非阻塞探测，确保不会带着未就绪的引用去抢占并发许可；
/// 代次已失效时直接返回 `Err` 终止提交。
async fn wait_local_ref_args_before_permit(
    args: &[Vec<u8>],
    is_ref: &[bool],
    epoch: u64,
) -> Result<(), RayError> {
    if !is_local_mode() || is_ref.len() != args.len() {
        return Ok(());
    }
    let mut seen = std::collections::HashSet::new();
    let mut ref_objs: Vec<ObjectRef<()>> = Vec::new();
    for (arg, &flag) in args.iter().zip(is_ref.iter()) {
        if flag && arg.len() == crate::object_ref::OBJECT_ID_LEN && seen.insert(arg.as_slice()) {
            ref_objs.push(ObjectRef::from(arg.clone()));
        }
    }
    if ref_objs.is_empty() {
        return Ok(());
    }
    loop {
        check_epoch(epoch)?;
        // 0ms 非阻塞探测：全部已就绪（如 ray.put）直接通过；探测本身失败时立刻返回错误，
        // 绝不带着未确认就绪的引用去抢占并发许可并进入无超时的 C++ Get。
        let (_, remaining) = wait(&ref_objs, ref_objs.len(), 0)?;
        if remaining.is_empty() {
            return Ok(());
        }
        let unready_ids: Vec<Vec<u8>> = remaining.into_iter().map(|r| r.id().to_vec()).collect();
        let rxs = LOCAL_REF_WAITERS.register(epoch, unready_ids)?;
        for rx in rxs {
            let _ = rx.await;
        }
    }
}

/// 在本地模式下若属于可能内联执行回调的任务/actor 提交，或调用方正持有活跃 actor 锁/
/// 处于活跃回调上下文内，改用独立 OS 线程执行，避免占满回调自身依赖的 Tokio blocking pool
/// 引发互锁；其余路径继续复用 `spawn_blocking`。
/// 顶层本地提交按 `scope` 限流（actor 之间按 ID 互相独立，绝不互相堵死），嵌套提交拥有
/// 独立不排队通道。
pub(crate) async fn run_blocking_work<R: Send + 'static>(
    held_actors: crate::callback::HeldActorSnapshot,
    creation_callback_tokens: CallbackTokenSnapshot,
    scope: LocalBlockingScope<'_>,
    label: &'static str,
    f: impl FnOnce() -> Result<R, RayError> + Send + 'static,
) -> Result<R, RayError> {
    let isolated = crate::async_runtime::is_isolated_local_rt();
    let mut effective_tokens = snapshot_effective_callback_tokens();
    merge_callback_tokens(&mut effective_tokens, creation_callback_tokens);
    let is_nested = crate::callback::has_live_held_actors(&held_actors)
        || has_live_callback_tokens(&effective_tokens);
    let bypass_blocking_pool_in_local = !matches!(scope, LocalBlockingScope::None);
    let use_dedicated_thread = is_local_mode() && (bypass_blocking_pool_in_local || is_nested);
    if use_dedicated_thread {
        let top_level_permit = if !is_nested {
            let sem = match scope {
                LocalBlockingScope::Actor(actor_id) => Some(local_actor_semaphore(actor_id)),
                LocalBlockingScope::Task => Some(std::sync::Arc::clone(&LOCAL_TOP_LEVEL_TASK_SUBMISSIONS)),
                LocalBlockingScope::None => None,
            };
            match sem {
                Some(s) => Some(
                    s.acquire_owned()
                        .await
                        .map_err(|_| RayError::Runtime(format!("{label} semaphore closed")))?,
                ),
                None => None,
            }
        } else {
            None
        };
        let (keep_until_joined, thread_tokens) = if let Some(permit) = top_level_permit {
            let token = crate::async_runtime::LiveToken::new();
            let tok_id = token.id();
            (Some((permit, token)), vec![tok_id])
        } else {
            (None, effective_tokens)
        };
        let (tx, rx) = tokio::sync::oneshot::channel();
        // `keep_until_joined` 由异步回收器持有直到 `join_handle.join()` 返回，确保许可与
        // 令牌覆盖本线程的全部 Rust TLS、C++ TLS 以及 glibc 全部轮次原生 pthread 析构器。
        let reaped_rx =
            crate::callback::spawn_context_tracked_thread(label, keep_until_joined, move || {
                install_inherited_thread_tokens(thread_tokens);
                crate::callback::install_inherited_held_actors(held_actors);
                let res = crate::async_runtime::with_isolated_local_rt_flag(isolated, || {
                    crate::callback::with_blocking_submission_context(f)
                });
                let _ = tx.send(res);
            })?;
        let res = rx
            .await
            .map_err(|_| RayError::Runtime(format!("{label} worker thread panicked")))?;
        // 等待回收器确认该 OS 线程彻底退出并归还并发许可后再返回，避免调用方紧接其后的
        // 同步调用与正在析构中的前一次提交许可竞态。
        let _ = reaped_rx.await;
        return res;
    }
    tokio::task::spawn_blocking(move || {
        crate::async_runtime::with_isolated_local_rt_flag(isolated, || {
            with_inherited_thread_tokens(effective_tokens, || {
                crate::callback::with_blocking_submission_context(|| {
                    crate::callback::with_restored_held_actors(held_actors, f)
                })
            })
        })
    })
    .await
    .map_err(|e| RayError::Runtime(format!("{label} join error: {e}")))?
}

pub(crate) async fn run_blocking_submission<R: Send + 'static>(
    held_actors: crate::callback::HeldActorSnapshot,
    label: &'static str,
    f: impl FnOnce() -> Result<R, RayError> + Send + 'static,
) -> Result<R, RayError> {
    run_blocking_work(held_actors, Vec::new(), LocalBlockingScope::None, label, f).await
}

/// 在内部持久化 Tokio 运行时上驱动本地模式异步提交（先等引用参数就绪、再按引用就绪后的
/// 实时父上下文存活状态决定是否获取并发许可、最后在独立 OS 线程执行 FFI 提交），使得外层
/// future 经过首次轮询之后即使被调用方丢弃，提交仍会在后台继续完成，严格维持
/// `task_call_async` / `actor_call_async` 公开文档语义；同时保留构造时刻与轮询时刻的全部
/// 弱令牌并在引用就绪后重新核验，父回调已结束的延迟提交重新受信号量限流。
async fn run_detached_local_submission<R: Send + 'static>(
    held_actors: crate::callback::HeldActorSnapshot,
    creation_callback_tokens: CallbackTokenSnapshot,
    scope: LocalBlockingScope<'_>,
    label: &'static str,
    args: Vec<Vec<u8>>,
    is_ref: Vec<bool>,
    epoch: u64,
    f: impl FnOnce(Vec<Vec<u8>>, Vec<bool>) -> Result<R, RayError> + Send + 'static,
) -> Result<R, RayError> {
    let isolated = crate::async_runtime::is_isolated_local_rt();
    let mut effective_tokens = snapshot_effective_callback_tokens();
    merge_callback_tokens(&mut effective_tokens, creation_callback_tokens);
    let sem = match scope {
        LocalBlockingScope::Actor(actor_id) => Some(local_actor_semaphore(actor_id)),
        LocalBlockingScope::Task => Some(std::sync::Arc::clone(&LOCAL_TOP_LEVEL_TASK_SUBMISSIONS)),
        LocalBlockingScope::None => None,
    };

    // 在专用的基础设施运行时（绝不执行用户回调或用户任务）上驱动提交协调，
    // 即使 `TOKIO_WORKER_THREADS=1` 且用户任务占用了主回调运行时的唯一 worker 线程也不会互锁。
    let jh = crate::async_runtime::infra_runtime().spawn(async move {
        wait_local_ref_args_before_permit(&args, &is_ref, epoch).await?;
        // 在等待引用就绪之后、准备创建工作线程之前重新评估构造时刻与轮询时刻的全部弱令牌：
        // 只要任一父回调/持锁守卫仍存活即免排队防止互锁；若均已返回则按顶层任务限流。
        let still_nested = crate::callback::has_live_held_actors(&held_actors)
            || has_live_callback_tokens(&effective_tokens);
        let top_level_permit = if !still_nested {
            match sem {
                Some(s) => Some(
                    s.acquire_owned()
                        .await
                        .map_err(|_| RayError::Runtime(format!("{label} semaphore closed")))?,
                ),
                None => None,
            }
        } else {
            None
        };
        let (keep_until_joined, thread_tokens) = if let Some(permit) = top_level_permit {
            let token = crate::async_runtime::LiveToken::new();
            let tok_id = token.id();
            (Some((permit, token)), vec![tok_id])
        } else {
            (None, effective_tokens)
        };
        let (tx, rx) = tokio::sync::oneshot::channel();
        let reaped_rx =
            crate::callback::spawn_context_tracked_thread(label, keep_until_joined, move || {
                install_inherited_thread_tokens(thread_tokens);
                crate::callback::install_inherited_held_actors(held_actors);
                let res = crate::async_runtime::with_isolated_local_rt_flag(isolated, || {
                    crate::callback::with_blocking_submission_context(|| f(args, is_ref))
                });
                let _ = tx.send(res);
            })?;
        let res = rx
            .await
            .map_err(|_| RayError::Runtime(format!("{label} worker thread panicked")))?;
        let _ = reaped_rx.await;
        res
    });
    jh.await
        .map_err(|e| RayError::Runtime(format!("{label} driver task join error: {e}")))?
}

/// Asynchronously call a remote task by function name.
///
/// `held` 是参数引用的保活集合：它被移进阻塞执行闭包，活到 FFI 调用返回为止，所以
/// 提交期间对象不会被释放。`options_json` 在闭包外算好：进入异步块之后只有
/// `&TaskOptions` 的借用，拿不到它了。
#[allow(clippy::too_many_arguments)]
pub(crate) async fn task_call_inner_async(
    func_name: String,
    args: Vec<Vec<u8>>,
    is_ref: Vec<bool>,
    held: Vec<ObjectRef<()>>,
    epoch: u64,
    options_json: String,
    held_actors: crate::callback::HeldActorSnapshot,
    creation_cb: CallbackTokenSnapshot,
) -> Result<ObjectRef<()>, RayError> {
    if is_local_mode() {
        validate_task_call_pre_wait(&func_name, &args, &is_ref, epoch, &options_json)?;
        return run_detached_local_submission(
            held_actors,
            creation_cb,
            LocalBlockingScope::Task,
            "task_call",
            args,
            is_ref,
            epoch,
            move |args, is_ref| {
                let _held = held;
                check_epoch(epoch)?;
                let args_ref: Vec<&[u8]> = args.iter().map(|v| v.as_slice()).collect();
                task_call_json_inner(&func_name, &args_ref, &is_ref, &options_json)
            },
        )
        .await;
    }
    run_blocking_work(
        held_actors,
        creation_cb,
        LocalBlockingScope::Task,
        "task_call",
        move || {
            let _held = held;
            check_epoch(epoch)?;
            let args_ref: Vec<&[u8]> = args.iter().map(|v| v.as_slice()).collect();
            task_call_json_inner(&func_name, &args_ref, &is_ref, &options_json)
        },
    )
    .await
}

/// 提交 Python 任务的主体：`module` 是 Python module 名，`function` 是函数名，
/// `is_ref[i] = true` 表示 `args[i]` 是二进制 ObjectRef id（按引用传参）。
/// `options_json` 已由调用方算好，空串与 NULL 等价：不设任何选项，任务取默认的
/// 1 个 CPU。返回的是 xlang 载荷的对象 id 字节。
pub(crate) fn task_call_python_json_inner(
    module: &str,
    function: &str,
    args: &[&[u8]],
    is_ref: &[bool],
    options_json: &str,
) -> Result<Vec<u8>, RayError> {
    check_is_ref_len(args.len(), is_ref)?;
    let module_c = cstring_field("ray_task_call_python", "module", module)?;
    let func_c = cstring_field("ray_task_call_python", "function", function)?;
    let options_c = cstring_field("ray_task_call_python", "options_json", options_json)?;
    let args_arr = build_args_array(args);
    let (is_ref_ptr, is_ref_count) = if is_ref.is_empty() {
        (std::ptr::null(), 0)
    } else {
        (is_ref.as_ptr(), is_ref.len())
    };

    let bytes = unsafe {
        rayrust_sys::ray_task_call_python_with_options(
            module_c.as_ptr(),
            func_c.as_ptr(),
            args_arr.as_ptr(),
            args_arr.len(),
            is_ref_ptr,
            is_ref_count,
            if options_c.as_bytes().is_empty() {
                std::ptr::null()
            } else {
                options_c.as_ptr()
            },
        )
    };

    let guard = unsafe { CBytesGuard::from_owned_ffi(bytes) }.ok_or_else(|| {
        ffi_error_detail("ray_task_call_python", format!("{}.{}", module, function))
    })?;
    Ok(guard.as_slice().to_vec())
}

// ─── Actor ────────────────────────────────────────────────────

/// A handle to a remote actor.
#[derive(Debug, Clone)]
pub struct ActorHandle {
    pub(crate) id: Vec<u8>,
}

impl ActorHandle {
    /// Get the actor's ID as raw bytes.
    pub fn id(&self) -> &[u8] {
        &self.id
    }

    /// Serialize this handle into bytes that can be passed to another process or worker.
    ///
    /// Produces CoreWorker's `rpc::ActorHandle` protobuf (actor ID, owner address, creation job
    /// ID, language, creation function descriptor, name, namespace, retry settings, etc.), which
    /// can be restored with [`ActorHandle::from_serialized`].
    ///
    /// Only handles registered in the current runtime (`actor_create`, `actor_create_python`,
    /// `get_actor`, or `from_serialized`) can be serialized; stale handles from a previous runtime
    /// session and local-mode calls return [`RayError::Ffi`] before reaching the SDK.
    pub fn serialize(&self) -> Result<Vec<u8>, RayError> {
        actor_handle_serialize_inner(&self.id)
    }

    /// Restore and register an actor handle from bytes produced by [`ActorHandle::serialize`].
    ///
    /// Validates the `rpc::ActorHandle` protobuf payload before entering the SDK in the following
    /// order:
    /// 1. In both cluster and local modes, rejects empty buffers, malformed protobuf framing,
    ///    invalid nested messages or non-UTF-8 strings, non-canonical field tag or length-prefix
    ///    varints, tags exceeding `u32::MAX` or length prefixes exceeding `i32::MAX`, missing or
    ///    wrong-width `actor_id` (must be 16 bytes), and missing or wrong-width `creation_job_id`
    ///    (must be 4 bytes), returning [`RayError::Ffi`].
    /// 2. Rejects local mode with [`RayError::Ffi`] (no CoreWorker is initialized).
    /// 3. In cluster mode, rejects both the all-`0xff` nil `actor_id` and the all-`0x00`
    ///    `actor_id` with [`RayError::Ffi`] before registering the handle. Passing structural
    ///    validation does not prove that the actor actually exists in the cluster (upstream does
    ///    not verify actor existence on registration).
    ///
    /// After the C registration call succeeds, records the handle's `actor_language` and creation
    /// `FunctionDescriptor` type in this crate's actor registry so subsequent calls are validated
    /// before crossing FFI: [`Ray::actor_call`] requires a C++/Rust actor language, and
    /// [`Ray::actor_call_python`] requires both `PYTHON` language and a Python creation
    /// `FunctionDescriptor` (a missing or non-Python creation descriptor is rejected before
    /// entering the SDK). Re-registering an already-known ID keeps the metadata from the first
    /// registration, matching CoreWorker's `ActorManager`.
    pub fn from_serialized(bytes: &[u8]) -> Result<ActorHandle, RayError> {
        actor_handle_from_serialized_inner(bytes)
    }
}

// ─── Actor Creation Options (builder) ─────────────────────────

/// Escape a string for safe inclusion as a JSON string value.
fn json_escape(s: &str) -> String {
    let mut out = String::with_capacity(s.len() + 2);
    for c in s.chars() {
        match c {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            c if (c as u32) < 0x20 => out.push_str(&format!("\\u{:04x}", c as u32)),
            c => out.push(c),
        }
    }
    out
}

/// Hex-encode raw bytes (for binary-safe transport inside JSON).
fn hex_encode(bytes: &[u8]) -> String {
    let mut out = String::with_capacity(bytes.len() * 2);
    for b in bytes {
        out.push_str(&format!("{:02x}", b));
    }
    out
}

/// Build a resources JSON string from (name, value) pairs.
///
/// 值由 [`check_resource_value`] 在进入这里之前校验过（有限、非负）。不再把整数值
/// 单独转成 `i64`：`*v as i64` 对 `1e300` 是饱和转换，会静默变成 `i64::MAX`；
/// `f64` 的 `Display` 本来就按 `2` 输出整数，不需要那个分支。
fn resources_to_json(resources: &[(String, f64)]) -> String {
    if resources.is_empty() {
        return String::new();
    }
    let parts: Vec<String> = resources
        .iter()
        .map(|(n, v)| format!("\"{}\":{}", json_escape(n), v))
        .collect();
    format!("{{{}}}", parts.join(","))
}

// ─── Node Affinity Scheduling Strategy ────────────────────────

/// Node affinity scheduling strategy for tasks and actors.
///
/// Requires a patched Ray C++ SDK (`PATCH_REV >= 4`); passing this strategy on an official
/// PyPI SDK returns [`RayError::Unsupported`]. Mutually exclusive with placement group binding.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NodeAffinitySchedulingStrategy {
    /// Target node ID as a 56-character hexadecimal string (matching
    /// [`RuntimeContext::get_node_id`]).
    pub node_id: String,
    /// When `false` (strict), scheduling fails if the target node is unavailable or lacks
    /// resources; when `true` (soft), Ray may fall back to another node.
    pub soft: bool,
}

impl NodeAffinitySchedulingStrategy {
    /// Create a new node affinity scheduling strategy.
    pub fn new(node_id: impl Into<String>, soft: bool) -> Self {
        Self {
            node_id: node_id.into(),
            soft,
        }
    }
}

/// 节点 ID 十六进制文本长度（28 字节 `NodeID` 对应 56 个十六进制字符）。
const NODE_ID_HEX_LEN: usize = 56;

/// 校验 `node_affinity`：检查 NUL、56 字符非 nil hex、与 `placement_group_id` 的互斥，以及
/// 补丁 SDK 能力要求。
fn check_node_affinity(
    context: &str,
    placement_group_id: &[u8],
    affinity: &Option<NodeAffinitySchedulingStrategy>,
) -> Result<(), RayError> {
    let Some(affinity) = affinity else {
        return Ok(());
    };
    check_no_nul(context, "node_affinity.node_id", &affinity.node_id)?;
    if affinity.node_id.len() != NODE_ID_HEX_LEN {
        return Err(RayError::Ffi(format!(
            "{context}: node_affinity.node_id must be {NODE_ID_HEX_LEN} hex chars (28 bytes), got {} chars",
            affinity.node_id.len()
        )));
    }
    if !affinity.node_id.bytes().all(|b| b.is_ascii_hexdigit()) {
        return Err(RayError::Ffi(format!(
            "{context}: node_affinity.node_id contains a non-hex character"
        )));
    }
    if affinity.node_id.bytes().all(|b| b == b'f' || b == b'F') {
        return Err(RayError::Ffi(format!(
            "{context}: node_affinity.node_id cannot be the nil NodeID (all 0xff)"
        )));
    }
    if !placement_group_id.is_empty() {
        return Err(RayError::Ffi(format!(
            "{context}: cannot specify both placement_group_id and node_affinity scheduling strategy"
        )));
    }
    if rayrust_sys::BUILD_RAY_CPP_PATCH_REV < 4 {
        return Err(RayError::Unsupported(format!(
            "{context}: NodeAffinitySchedulingStrategy requires a patched Ray C++ SDK (PATCH_REV >= 4)"
        )));
    }
    Ok(())
}

// ─── Task Options (builder) ────────────────────────────────────

/// Builder for Ray `CallOptions`, mirroring the fields of the C++ SDK's
/// `internal::CallOptions`:
/// - `name` — optional task name (empty = derived from function name).
/// - `resources` — resource requirements such as `[("CPU", 2.0), ("GPU", 0.5)]`. Empty applies
///   Ray's default of one CPU (matching Python `@ray.remote`). Request zero CPU explicitly with
///   `("CPU", 0.0)`; specifying other resources without `CPU` still merges in `CPU: 1.0`.
/// - `placement_group_id` — 18-byte binary placement group ID returned by
///   [`Ray::placement_group_create`], or empty for default scheduling.
/// - `bundle_index` — bundle index inside the placement group: `-1` (default) means any bundle,
///   otherwise non-negative. Setting `bundle_index >= 0` without `placement_group_id` returns
///   [`RayError::Ffi`].
/// - `runtime_env` — JSON object string matching Python's `ray.runtime_env.RuntimeEnv`
///   (for example `{"env_vars":{"FOO":"bar"}}`), or empty for none. Malformed JSON or non-object
///   JSON returns [`RayError::Ffi`].
/// - `node_affinity` — optional [`NodeAffinitySchedulingStrategy`] (mutually exclusive with
///   `placement_group_id`; requires patched Ray C++ SDK `PATCH_REV >= 4`).
///
/// In local mode ([`RayConfig::local`]), `name`, `resources`, and `runtime_env` are dropped by
/// upstream's `LocalModeTaskSubmitter`, setting `placement_group_id` returns [`RayError::Ffi`],
/// and setting `node_affinity` returns [`RayError::Ray`] (patched SDK) or
/// [`RayError::Unsupported`] (official SDK).
///
/// # Example
/// ```
/// use rayrust::TaskOptions;
///
/// let opts = TaskOptions::new()
///     .name("my_task")
///     .resource("CPU", 2.0)
///     .runtime_env(r#"{"env_vars":{"FOO":"bar"}}"#);
/// assert_eq!(opts.name, "my_task");
/// assert!(opts.has_resources());
/// assert_eq!(opts.bundle_index, -1);
/// ```
#[derive(Debug, Clone)]
pub struct TaskOptions {
    /// Task name. Empty = the default name derived from the function name.
    pub name: String,
    /// Resource requirements, e.g. `[("CPU", 2.0), ("GPU", 0.5)]`.
    /// Empty = Ray's default for a task, one CPU. A zero-CPU task must give
    /// `("CPU", 0.0)` explicitly; a list with other resources and no `CPU` gets
    /// CPU 1.0 merged in.
    pub resources: Vec<(String, f64)>,
    /// Binary placement group ID, exactly 18 bytes when non-empty.
    /// Empty = do not bind to a placement group.
    pub placement_group_id: Vec<u8>,
    /// Bundle index within the placement group: -1 (default) = any bundle in the
    /// group, otherwise non-negative. Only meaningful together with
    /// `placement_group_id`.
    pub bundle_index: i32,
    /// Runtime env object JSON, e.g. `{"env_vars":{"FOO":"bar"}}`. Empty = none.
    pub runtime_env: String,
    /// Optional node affinity scheduling strategy (requires patched Ray C++ SDK; mutually
    /// exclusive with `placement_group_id`).
    pub node_affinity: Option<NodeAffinitySchedulingStrategy>,
}

impl Default for TaskOptions {
    /// Initializes `bundle_index` to `-1` (any bundle in the group), matching [`TaskOptions::new`].
    fn default() -> Self {
        Self {
            name: String::new(),
            resources: Vec::new(),
            placement_group_id: Vec::new(),
            bundle_index: -1,
            runtime_env: String::new(),
            node_affinity: None,
        }
    }
}

impl TaskOptions {
    /// Create a new builder with no options (all defaults).
    ///
    /// The empty resource list means one CPU, the default Python's
    /// `@ray.remote` applies to every task.
    pub fn new() -> Self {
        Self::default()
    }

    /// Set the task name.
    pub fn name(mut self, name: impl Into<String>) -> Self {
        self.name = name.into();
        self
    }

    /// Add a resource requirement, e.g. `("CPU", 2.0)`.
    ///
    /// Adding another resource leaves the task at one CPU: the default is merged
    /// in at submission, so zero CPU needs an explicit `("CPU", 0.0)`.
    ///
    /// The value follows the Ray Python layer's resource rules and an invalid one
    /// returns [`RayError::Ffi`] at submission instead of being sent to the
    /// scheduler: it must be a finite non-negative number, a non-zero fraction
    /// cannot be finer than 0.0001, and `GPU`/`neuron_cores`/`TPU`/`NPU`/`HPU`/`RBLN`/`FURIOSA`
    /// take whole numbers from 1 upward (`("GPU", 0.5)` is the documented way to
    /// share a device; `TPU` additionally takes only 1, 2, 4 or 8). `CPU` and
    /// custom resource names accept any such value.
    pub fn resource(mut self, name: impl Into<String>, value: f64) -> Self {
        self.resources.push((name.into(), value));
        self
    }

    /// Set resource requirements as a slice of `(name, value)` pairs.
    ///
    /// The same default as [`TaskOptions::resource`]: no `CPU` key means one CPU.
    /// Values are validated by the rules on [`TaskOptions::resource`].
    pub fn resources(mut self, resources: Vec<(String, f64)>) -> Self {
        self.resources = resources;
        self
    }

    /// Bind the task to a placement group bundle.
    /// `group_id` is the binary ID returned by `placement_group_create`; it must
    /// be exactly 18 bytes and must name an existing group, otherwise the call
    /// fails with [`RayError::Ffi`] instead of running the task outside the
    /// group. `bundle_index` is the index of the bundle within the group: -1 for
    /// any bundle in the group, otherwise non-negative.
    pub fn placement_group(mut self, group_id: Vec<u8>, bundle_index: i32) -> Self {
        self.placement_group_id = group_id;
        self.bundle_index = bundle_index;
        self
    }

    /// Set the runtime env from its object JSON, e.g.
    /// `{"env_vars":{"FOO":"bar"}}`. The text must be a single JSON object;
    /// malformed JSON and non-objects fail the call with [`RayError::Ffi`].
    pub fn runtime_env(mut self, json: impl Into<String>) -> Self {
        self.runtime_env = json.into();
        self
    }

    /// Pin or prefer scheduling the task onto a specific Ray node.
    ///
    /// `node_id` must be a 56-character hex string (matching [`RuntimeContext::get_node_id`]).
    /// Mutually exclusive with [`TaskOptions::placement_group`]. Requires a patched Ray C++ SDK
    /// (`PATCH_REV >= 4`); returns [`RayError::Unsupported`] on an official PyPI SDK.
    pub fn node_affinity(mut self, node_id: impl Into<String>, soft: bool) -> Self {
        self.node_affinity = Some(NodeAffinitySchedulingStrategy::new(node_id, soft));
        self
    }

    /// Whether any resources are set.
    ///
    /// This reports the list that was written. The requirement that reaches the
    /// scheduler can differ: an empty list still means one CPU, and a list without
    /// `CPU` gets 1.0 merged in.
    pub fn has_resources(&self) -> bool {
        !self.resources.is_empty()
    }

    /// Serialize to a JSON string for the C ABI `options_json` parameter.
    /// Returns empty string if no options are set (all defaults).
    /// `runtime_env` is embedded as a JSON string value holding the object text,
    /// so a runtime env string can never splice keys into the outer document.
    fn to_json(&self) -> String {
        let mut parts: Vec<String> = Vec::new();

        if !self.name.is_empty() {
            parts.push(format!("\"name\":\"{}\"", json_escape(&self.name)));
        }
        if !self.resources.is_empty() {
            parts.push(format!(
                "\"resources\":{}",
                resources_to_json(&self.resources)
            ));
        }
        if !self.placement_group_id.is_empty() {
            parts.push(format!(
                "\"placement_group_id\":\"{}\",\"bundle_index\":{}",
                hex_encode(&self.placement_group_id),
                self.bundle_index
            ));
        }
        if !self.runtime_env.is_empty() {
            parts.push(format!(
                "\"runtime_env\":\"{}\"",
                json_escape(&self.runtime_env)
            ));
        }
        if let Some(ref affinity) = self.node_affinity {
            parts.push(format!(
                "\"node_affinity\":{{\"node_id\":\"{}\",\"soft\":{}}}",
                json_escape(&affinity.node_id),
                affinity.soft
            ));
        }

        if parts.is_empty() {
            String::new()
        } else {
            format!("{{{}}}", parts.join(","))
        }
    }
}

/// `TaskOptions` 里互相依赖的字段的构造期校验。
///
/// `to_json` 只在 `placement_group_id` 非空时输出 `bundle_index`，所以孤立的
/// `bundle_index`（没有 group）不会进 options JSON，C 侧的 `parse_call_options` 也就
/// 看不到它。那个组合在文档里承诺报错，必须在提交前拦下，否则字段被静默丢弃、任务
/// 以默认 options 执行。
fn check_task_options(opts: &TaskOptions) -> Result<(), RayError> {
    if opts.placement_group_id.is_empty() && opts.bundle_index != -1 {
        return Err(RayError::Ffi(format!(
            "bundle_index {} requires placement_group_id; without a placement group the field would be dropped",
            opts.bundle_index
        )));
    }
    if opts.bundle_index < -1 {
        return Err(RayError::Ffi(format!(
            "bundle_index {} is below -1; the value must be -1 (any bundle) or a non-negative bundle index",
            opts.bundle_index
        )));
    }
    if !opts.placement_group_id.is_empty() && opts.placement_group_id.len() != PLACEMENT_GROUP_ID_LEN {
        return Err(RayError::Ffi(format!(
            "placement_group_id must be {} bytes when non-empty, got {} bytes",
            PLACEMENT_GROUP_ID_LEN,
            opts.placement_group_id.len()
        )));
    }
    check_no_nul("TaskOptions", "name", &opts.name)?;
    for (idx, (res_name, res_value)) in opts.resources.iter().enumerate() {
        check_no_nul("TaskOptions", &format!("resources[{}].0", idx), res_name)?;
        check_resource_value("TaskOptions", res_name, *res_value)?;
    }
    check_no_nul("TaskOptions", "runtime_env", &opts.runtime_env)?;
    check_node_affinity("TaskOptions", &opts.placement_group_id, &opts.node_affinity)?;
    Ok(())
}

// ─── Actor Creation Options (builder) ─────────────────────────
///
/// Exposes all fields of the C++ SDK's `ActorCreationOptions`:
/// - `name` — named actor (looked up later via [`Ray::get_actor`])
/// - `ray_namespace` — namespace for named actor lookup
/// - `resources` — CPU/GPU requirements
/// - `max_restarts` — restart on failure (default 0 = no restart; must be `>= -1`, `-1` = unlimited)
/// - `max_concurrency` — max concurrent method calls (default 1; must be `>= 1`)
/// - `runtime_env` — user-shaped runtime env document, the same shape as
///   [`TaskOptions::runtime_env`]
/// - `placement_group` — bind actor to a placement group bundle
///
/// `resources` gets the same actor default Python's driver applies
/// (`ray/actor.py:1660-1672`, `ray/_private/ray_constants.py:175,179`): when it
/// names any resource other than `memory` and `object_store_memory` and does not
/// name `CPU`, 1 CPU is added for the actor's lifetime; naming only the memory
/// keys, or naming nothing, adds none, so such an actor holds no CPU. An explicit
/// `"CPU":0` opts out and `"CPU":2` stays 2, because the C entry only inserts the
/// key when it is absent. The memory keys are excluded because Python's driver can
/// only put them into this table through the `memory=` and `object_store_memory=`
/// options: it rejects them inside `resources=` (`ray/_common/utils.py:136-140`)
/// and fills them at `:157-160`. An actor whose table holds nothing besides
/// `memory` is therefore the only-memory case, and it keeps zero CPU. Local mode
/// builds the actor's task spec with an empty resource table
/// (`cpp/src/ray/runtime/task/local_mode_task_submitter.cc:42-43`, `:66-67`), so this
/// default has no effect there.
///
/// With no other resource named, Python assigns a 1 CPU requirement to each method
/// (`DEFAULT_ACTOR_METHOD_CPU_SIMPLE`) and reserves nothing for the actor's
/// lifetime. Measured in 2.51.1, a default Python actor's method still ran in
/// 0.01 s while a task held the only CPU for 20 s, so the per-method figure does
/// not make methods wait. The C++ SDK's `ActorCreationOptions` has no method-CPU
/// field (`cpp/include/ray/api/task_options.h:104-112`), so that half can only be
/// approximated by reserving nothing, which is what this builder does.
///
/// # Example
/// ```
/// use rayrust::ActorOptions;
///
/// let opts = ActorOptions::new()
///     .name("my_actor")
///     .ray_namespace("prod")
///     .max_restarts(3)
///     .max_concurrency(10)
///     .resource("CPU", 2.0);
/// assert_eq!(opts.name, "my_actor");
/// assert_eq!(opts.ray_namespace, "prod");
/// assert_eq!(opts.max_restarts, 3);
/// assert_eq!(opts.max_concurrency, 10);
/// assert_eq!(opts.bundle_index, -1);
/// ```
#[derive(Debug, Clone)]
pub struct ActorOptions {
    /// Named actor name. Empty = anonymous actor.
    pub name: String,
    /// Namespace for named actor lookup. Empty = current namespace.
    /// Ignored in local mode, where actors are registered and looked up by name
    /// only.
    pub ray_namespace: String,
    /// Resource requirements, e.g. `[("CPU", 1.0), ("GPU", 0.5)]`. Naming any
    /// resource other than `memory` and `object_store_memory` without naming `CPU`
    /// adds 1 CPU, and an explicit `("CPU", 0.0)` keeps the actor off the CPU
    /// entirely; see [`ActorOptions`] for the full rule.
    pub resources: Vec<(String, f64)>,
    /// Maximum number of restarts on failure. 0 = no restart (default), -1 =
    /// unlimited. Values below -1 return [`RayError::Ffi`] before entering the
    /// SDK.
    pub max_restarts: i32,
    /// Maximum number of concurrent method calls. 1 = serial (default). Values
    /// below 1 return [`RayError::Ffi`] before entering the SDK.
    ///
    /// For Rust actors generated by `#[rayrust::actor]`, instance state is
    /// wrapped in a mutex (`std::sync::Mutex<T>` or `tokio::sync::Mutex<T>` for
    /// actors with `async fn` methods), so methods taking `&self` or `&mut self`
    /// serialize on that mutex to maintain memory safety; associated functions
    /// without `self` can run concurrently up to this limit. For
    /// `#[rayrust::actor(concurrent)]`, instance state is wrapped in an `RwLock`,
    /// allowing `&self` methods to run concurrently up to this limit while
    /// `&mut self` methods take exclusive access.
    ///
    /// In local mode, admission control for `max_concurrency` is enforced on
    /// top-level calls; nested calls issued from inside an active local callback
    /// or actor method bypass the local semaphore to prevent reentrant deadlocks.
    pub max_concurrency: i32,
    /// User-shaped runtime env document, the same shape as
    /// [`TaskOptions::runtime_env`]: `{"env_vars":{"FOO":"bar"}}`,
    /// `{"pip":["requests"]}`. Empty = no runtime env. Text that is not JSON, a
    /// JSON array and a JSON scalar return [`RayError::Ffi`] before the actor is
    /// created, because the core worker parses the string it receives with
    /// `RAY_CHECK(JsonStringToMessage(...).ok())`
    /// (`src/ray/core_worker/core_worker.cc:1792-1796`) and would terminate the
    /// driver. The C entry converts the document with
    /// `ray::RuntimeEnv::Deserialize(...).SerializeToRuntimeEnvInfo()`
    /// (`cpp/src/ray/runtime/runtime_env.cc:57-76`), so the core worker always
    /// receives valid proto-JSON. `{}` is submitted as a document that exists and
    /// holds nothing, which is what [`TaskOptions::runtime_env`] does with it too.
    /// In local mode a C++ actor can still be created and the document is still
    /// validated (a malformed one returns [`RayError::Ffi`]), but it has no effect:
    /// `LocalModeTaskSubmitter::Submit` calls `SetCommonTaskSpec` without the
    /// optional `runtime_env_info` argument (`task_util.h:153`, `:184-186`), so the
    /// task spec carries no runtime env and the submitter never reads this field
    /// (`cpp/src/ray/runtime/task/local_mode_task_submitter.cc:52-72`); it does
    /// still read `name` (`CreateActor`, same file `:146-149`) and `max_restarts`
    /// and `max_concurrency` (`:81`, `:84`). The Python creation entry rejects local
    /// mode before options are parsed (#68).
    pub runtime_env: String,
    /// Binary placement group ID, exactly 18 bytes when non-empty.
    /// Empty = do not bind to a placement group.
    pub placement_group_id: Vec<u8>,
    /// Bundle index within the placement group: -1 (default) = any bundle in the
    /// group, otherwise non-negative; -1 is the smallest negative value. Only
    /// meaningful together with `placement_group_id`.
    pub bundle_index: i32,
    /// Optional node affinity scheduling strategy (requires patched Ray C++ SDK; mutually
    /// exclusive with `placement_group_id`).
    pub node_affinity: Option<NodeAffinitySchedulingStrategy>,
}

impl Default for ActorOptions {
    /// Same as [`ActorOptions::new`]: `bundle_index` is -1 (any bundle in the
    /// group). A derived `Default` would give 0, so
    /// `ActorOptions { placement_group_id, ..Default::default() }` would pin the
    /// actor to the first bundle. `max_concurrency` is 1, the documented and
    /// SDK-side default (#29); a derived 0 keeps running serially in 2.51.1 only
    /// because `NeedDefaultExecutor` returns false for 0
    /// (src/ray/core_worker/task_execution/thread_pool.h:37-39) and the queue then
    /// runs the method in place (`actor_scheduling_queue.cc:277-284`). The SDK's
    /// own `RAY_CHECK(max_concurrency > 0)` (`thread_pool.cc:32`) is why 0 is not
    /// a supported concurrency value.
    fn default() -> Self {
        Self {
            name: String::new(),
            ray_namespace: String::new(),
            resources: Vec::new(),
            max_restarts: 0,
            max_concurrency: 1,
            runtime_env: String::new(),
            placement_group_id: Vec::new(),
            bundle_index: -1,
            node_affinity: None,
        }
    }
}

impl ActorOptions {
    /// Create a new builder with all defaults.
    pub fn new() -> Self {
        Self::default()
    }

    /// Set the actor name (named actor).
    pub fn name(mut self, name: impl Into<String>) -> Self {
        self.name = name.into();
        self
    }

    /// Set the ray namespace for named actor lookup.
    pub fn ray_namespace(mut self, ns: impl Into<String>) -> Self {
        self.ray_namespace = ns.into();
        self
    }

    /// Add a resource requirement, e.g. `("CPU", 2.0)`.
    ///
    /// Values follow the same rules as [`TaskOptions::resource`]; an invalid one
    /// returns [`RayError::Ffi`] when the actor is created.
    pub fn resource(mut self, name: impl Into<String>, value: f64) -> Self {
        self.resources.push((name.into(), value));
        self
    }

    /// Set resource requirements as a slice of `(name, value)` pairs.
    ///
    /// Values follow the same rules as [`TaskOptions::resource`].
    pub fn resources(mut self, resources: Vec<(String, f64)>) -> Self {
        self.resources = resources;
        self
    }

    /// Set the maximum number of restarts on failure (`-1` = unlimited, `0` =
    /// no restart). Values below `-1` return [`RayError::Ffi`] at actor
    /// creation time.
    pub fn max_restarts(mut self, n: i32) -> Self {
        self.max_restarts = n;
        self
    }

    /// Set the maximum number of concurrent method calls (must be `>= 1`;
    /// values below `1` return [`RayError::Ffi`] at actor creation time).
    ///
    /// For `#[rayrust::actor]` types, `&self` and `&mut self` methods acquire
    /// the actor's `std::sync::Mutex<T>` and therefore execute serially;
    /// associated functions without `self` do not acquire the mutex and can
    /// execute concurrently.
    pub fn max_concurrency(mut self, n: i32) -> Self {
        self.max_concurrency = n;
        self
    }

    /// Set the user-shaped runtime env document, e.g.
    /// `{"env_vars":{"FOO":"bar"}}`. The accepted shape and the errors are
    /// described on the `runtime_env` field.
    pub fn runtime_env(mut self, json: impl Into<String>) -> Self {
        self.runtime_env = json.into();
        self
    }

    /// Bind the actor to a placement group bundle.
    /// `group_id` is the binary ID returned by `placement_group_create`. An empty
    /// id means "no placement group" (same as the field); a non-empty one must be
    /// exactly 18 bytes and must name an existing group, otherwise the call fails
    /// with [`RayError::Ffi`] instead of creating the actor outside the group.
    /// `bundle_index` is the index of the bundle within the group: -1 for any
    /// bundle in the group, otherwise non-negative. An index at or beyond the
    /// group's bundle count is not rejected here: Ray's
    /// `AddPlacementGroupConstraint` only checks that it is -1 or non-negative
    /// (`src/ray/common/bundle_spec.cc:167`), so the actor simply never gets a
    /// bundle to run in. [`TaskOptions::placement_group`] has the same limit.
    pub fn placement_group(mut self, group_id: Vec<u8>, bundle_index: i32) -> Self {
        self.placement_group_id = group_id;
        self.bundle_index = bundle_index;
        self
    }

    /// Pin or prefer scheduling the actor onto a specific Ray node.
    ///
    /// `node_id` must be a 56-character hex string (matching [`RuntimeContext::get_node_id`]).
    /// Mutually exclusive with [`ActorOptions::placement_group`]. Requires a patched Ray C++ SDK
    /// (`PATCH_REV >= 4`); returns [`RayError::Unsupported`] on an official PyPI SDK.
    pub fn node_affinity(mut self, node_id: impl Into<String>, soft: bool) -> Self {
        self.node_affinity = Some(NodeAffinitySchedulingStrategy::new(node_id, soft));
        self
    }

    /// Serialize to a JSON string for the C ABI `options_json` parameter.
    /// Returns empty string if no options are set (all defaults).
    /// `runtime_env` is embedded as a JSON string value holding the document text,
    /// so the document can never splice keys into the outer JSON.
    fn to_json(&self) -> String {
        let mut parts: Vec<String> = Vec::new();

        if !self.name.is_empty() {
            parts.push(format!("\"name\":\"{}\"", json_escape(&self.name)));
        }
        if !self.ray_namespace.is_empty() {
            parts.push(format!(
                "\"ray_namespace\":\"{}\"",
                json_escape(&self.ray_namespace)
            ));
        }
        if !self.resources.is_empty() {
            parts.push(format!(
                "\"resources\":{}",
                resources_to_json(&self.resources)
            ));
        }
        if self.max_restarts != 0 {
            parts.push(format!("\"max_restarts\":{}", self.max_restarts));
        }
        // max_concurrency default is 1; only include if different
        if self.max_concurrency != 1 {
            parts.push(format!("\"max_concurrency\":{}", self.max_concurrency));
        }
        if !self.runtime_env.is_empty() {
            parts.push(format!(
                "\"runtime_env\":\"{}\"",
                json_escape(&self.runtime_env)
            ));
        }
        if !self.placement_group_id.is_empty() {
            parts.push(format!(
                "\"placement_group_id\":\"{}\",\"bundle_index\":{}",
                hex_encode(&self.placement_group_id),
                self.bundle_index
            ));
        }
        if let Some(ref affinity) = self.node_affinity {
            parts.push(format!(
                "\"node_affinity\":{{\"node_id\":\"{}\",\"soft\":{}}}",
                json_escape(&affinity.node_id),
                affinity.soft
            ));
        }

        if parts.is_empty() {
            String::new()
        } else {
            format!("{{{}}}", parts.join(","))
        }
    }
}

/// `ActorOptions` 里互相依赖的字段的构造期校验。
///
/// `to_json` 只在 `placement_group_id` 非空时输出 `bundle_index`，所以孤立的
/// `bundle_index`（没有 group）不会进 options JSON，C 侧的 `parse_actor_options` 也就
/// 看不到它。那个组合在文档里承诺报错，必须在创建之前拦下，否则字段被静默丢弃、
/// actor 以默认 options 建出来。
fn check_actor_options(opts: &ActorOptions) -> Result<(), RayError> {
    if opts.max_restarts < -1 {
        return Err(RayError::Ffi(format!(
            "max_restarts {} is below -1; the value must be -1 (unlimited) or non-negative",
            opts.max_restarts
        )));
    }
    if opts.max_concurrency <= 0 {
        return Err(RayError::Ffi(format!(
            "max_concurrency {} must be at least 1",
            opts.max_concurrency
        )));
    }
    if opts.placement_group_id.is_empty() && opts.bundle_index != -1 {
        return Err(RayError::Ffi(format!(
            "bundle_index {} requires placement_group_id; without a placement group the field would be dropped",
            opts.bundle_index
        )));
    }
    if opts.bundle_index < -1 {
        return Err(RayError::Ffi(format!(
            "bundle_index {} is below -1; the value must be -1 (any bundle) or a non-negative bundle index",
            opts.bundle_index
        )));
    }
    if !opts.placement_group_id.is_empty() && opts.placement_group_id.len() != PLACEMENT_GROUP_ID_LEN {
        return Err(RayError::Ffi(format!(
            "placement_group_id must be {} bytes when non-empty, got {} bytes",
            PLACEMENT_GROUP_ID_LEN,
            opts.placement_group_id.len()
        )));
    }
    check_no_nul("ActorOptions", "name", &opts.name)?;
    check_no_nul("ActorOptions", "ray_namespace", &opts.ray_namespace)?;
    for (idx, (res_name, res_value)) in opts.resources.iter().enumerate() {
        check_no_nul("ActorOptions", &format!("resources[{}].0", idx), res_name)?;
        check_resource_value("ActorOptions", res_name, *res_value)?;
    }
    check_no_nul("ActorOptions", "runtime_env", &opts.runtime_env)?;
    check_node_affinity("ActorOptions", &opts.placement_group_id, &opts.node_affinity)?;
    Ok(())
}

/// 若当前在 Tokio 执行器线程（未显式处于阻塞上下文）上向本地模式同步内联派发 actor
/// 构造或成员调用，通过跨动态库共享的 `ProcessContextHub` 标记该 OS 线程处于执行器上下文，
/// 确保被内联调用的 worker `.so` 回调（其静态 Tokio TLS 与宿主独立）也能识别执行器上下文
/// 而不阻塞在竞争锁上。
struct CrossDylibExecutorGuard(bool);

impl Drop for CrossDylibExecutorGuard {
    fn drop(&mut self) {
        if self.0 {
            unsafe {
                rayrust_sys::ray_ctx_executor_leave();
            }
        }
    }
}

fn enter_local_executor_guard() -> CrossDylibExecutorGuard {
    let mark_executor = is_local_mode() && crate::callback::is_on_tokio_executor_thread();
    if mark_executor {
        unsafe {
            rayrust_sys::ray_ctx_executor_enter();
        }
    }
    CrossDylibExecutorGuard(mark_executor)
}

/// Create an actor with full creation options.
pub(crate) fn actor_create_with_options_inner(
    func_name: &str,
    args: &[&[u8]],
    options: &ActorOptions,
) -> Result<ActorHandle, RayError> {
    // 先校验再进 FFI：名字或字段组合不合法时连 options JSON 都不生成。
    let func_c = cstring_field("ray_actor_create_with_options", "func_name", func_name)?;
    check_actor_options(options)?;
    let args_arr = build_args_array(args);
    let options_json = cstring_field(
        "ray_actor_create_with_options",
        "options_json",
        &options.to_json(),
    )?;

    // 代次在 FFI 之前取：登记时校验「创建时的代次 == 当前代次」，关闭后重连的窗口里
    // 旧代次的结果会被拒，不会污染新运行时的登记表。
    let epoch = crate::object_ref::live_epoch();
    let _executor_guard = enter_local_executor_guard();
    let bytes = unsafe {
        rayrust_sys::ray_actor_create_with_options(
            func_c.as_ptr(),
            args_arr.as_ptr(),
            args_arr.len(),
            if options_json.as_bytes().is_empty() {
                std::ptr::null()
            } else {
                options_json.as_ptr()
            },
        )
    };

    let guard = unsafe { CBytesGuard::from_owned_ffi(bytes) }
        .ok_or_else(|| ffi_error_detail("ray_actor_create_with_options", func_name))?;
    actor_registry::record_codes_with_epoch(
        guard.as_slice(),
        ActorLanguage::Cpp.code(),
        actor_registry::CreationDescriptor::Cpp.code(),
        Some(epoch),
    );
    if is_local_mode() {
        record_local_actor_concurrency(guard.as_slice(), options.max_concurrency);
    }
    Ok(ActorHandle {
        id: guard.as_slice().to_vec(),
    })
}

/// Create a Python actor with full creation options.
pub(crate) fn actor_create_python_with_options_inner(
    module: &str,
    class: &str,
    args: &[&[u8]],
    options: &ActorOptions,
) -> Result<ActorHandle, RayError> {
    // 先校验再进 FFI：名字或字段组合不合法时连 options JSON 都不生成。
    let module_c = cstring_field("ray_actor_create_python_with_options", "module", module)?;
    let class_c = cstring_field("ray_actor_create_python_with_options", "class", class)?;
    check_actor_options(options)?;
    let args_arr = build_args_array(args);
    let options_json = cstring_field(
        "ray_actor_create_python_with_options",
        "options_json",
        &options.to_json(),
    )?;

    // 代次在 FFI 之前取：同 `actor_create_with_options_inner`。
    let epoch = crate::object_ref::live_epoch();
    let bytes = unsafe {
        rayrust_sys::ray_actor_create_python_with_options(
            module_c.as_ptr(),
            class_c.as_ptr(),
            args_arr.as_ptr(),
            args_arr.len(),
            if options_json.as_bytes().is_empty() {
                std::ptr::null()
            } else {
                options_json.as_ptr()
            },
        )
    };

    let guard = unsafe { CBytesGuard::from_owned_ffi(bytes) }.ok_or_else(|| {
        ffi_error_detail(
            "ray_actor_create_python_with_options",
            format!("{}.{}", module, class),
        )
    })?;
    actor_registry::record_codes_with_epoch(
        guard.as_slice(),
        ActorLanguage::Python.code(),
        actor_registry::CreationDescriptor::Python.code(),
        Some(epoch),
    );
    Ok(ActorHandle {
        id: guard.as_slice().to_vec(),
    })
}

/// actor id 的宽度与登记状态，返回登记项（语言码与创建描述符类型）。
///
/// 宽度最先查：`ActorID::FromBinary` 对长度不符的输入 RAY_CHECK 终止进程
/// （`src/ray/common/id.h:430-441`），0 字节的 id 还会变成 nil id。登记表排在宽度
/// 之后，短 id 因此永远先拿到宽度错误。
///
/// 登记表只认本 crate 发出的四类 handle，理由见 `crate::actor_registry`。
fn check_registered_actor(
    entry: &str,
    actor_id: &[u8],
) -> Result<actor_registry::Registration, RayError> {
    if actor_id.len() != actor_registry::ACTOR_ID_LEN {
        return Err(RayError::Ffi(format!(
            "{}: actor id must be {} bytes, got {} bytes",
            entry,
            actor_registry::ACTOR_ID_LEN,
            actor_id.len()
        )));
    }
    actor_registry::registration_of(actor_id).ok_or_else(|| {
        RayError::Ffi(format!(
            "{}: actor {} is not registered in this process; this crate only accepts the \
             handles it handed out (Ray::actor_create, Ray::actor_create_python, \
             Ray::get_actor or ActorHandle::from_serialized), because the core worker's \
             lookup of an id it does not hold ends the process \
             (src/ray/core_worker/actor_manager.cc:52-59)",
            entry,
            hex_encode(actor_id)
        ))
    })
}

/// 登记的语言与入口要求不符时的错误。
fn language_mismatch(entry: &str, actor_id: &[u8], actual: ActorLanguage, hint: &str) -> RayError {
    RayError::Ffi(format!(
        "{}: actor {} is a {} actor; {}",
        entry,
        hex_encode(actor_id),
        actual.name(),
        hint
    ))
}

/// 登记表里有这个 id，但上游给的语言码不是这个 crate 认识的三个。
fn unknown_language(entry: &str, actor_id: &[u8], code: i32) -> RayError {
    RayError::Ffi(format!(
        "{}: actor {} reports language code {}; this crate knows CPP (2), PYTHON (0) and \
         JAVA (1)",
        entry,
        hex_encode(actor_id),
        code
    ))
}

/// `actor_call` 要求的语言：C++ actor。
///
/// `registration` 是 `check_registered_actor` 交出的那一份登记：语言判定直接用
/// 它，不第二次查表。
fn check_cpp_actor_language(
    entry: &str,
    actor_id: &[u8],
    registration: actor_registry::Registration,
) -> Result<(), RayError> {
    match ActorLanguage::from_code(registration.language) {
        Some(ActorLanguage::Cpp) => Ok(()),
        Some(ActorLanguage::Python) => Err(language_mismatch(
            entry,
            actor_id,
            ActorLanguage::Python,
            "this entry submits a C++ method call, use Ray::actor_call_python for a Python \
             actor",
        )),
        Some(ActorLanguage::Java) => Err(language_mismatch(
            entry,
            actor_id,
            ActorLanguage::Java,
            "this crate can neither create nor call Java actors",
        )),
        None => Err(unknown_language(entry, actor_id, registration.language)),
    }
}

/// `actor_call_python` 要求的语言：Python actor，且 handle 带 Python 创建描述符。
///
/// `registration` 是 `check_registered_actor` 交出的那一份登记：语言判定直接用
/// 它，不第二次查表。
fn check_python_actor_language(
    entry: &str,
    actor_id: &[u8],
    registration: actor_registry::Registration,
) -> Result<(), RayError> {
    match ActorLanguage::from_code(registration.language) {
        Some(ActorLanguage::Python) => {
            // 语言对还不够：SDK 的 Python 分支把 handle 的创建描述符按
            // `PythonFunctionDescriptor` 读（cpp/src/ray/runtime/abstract_ray_runtime.cc:202-211，
            // `As` 是 reinterpret_cast），描述符缺席或是另一种类型时读越过对象末尾。
            if registration.creation_descriptor
                != actor_registry::CreationDescriptor::Python.code()
            {
                return Err(RayError::Ffi(format!(
                    "{}: actor {} is a Python actor whose handle carries no Python creation \
                     descriptor; the Python call path reads that descriptor from the handle \
                     (cpp/src/ray/runtime/abstract_ray_runtime.cc:202-211) and an empty or \
                     differently typed one makes the driver read past the end of the \
                     descriptor object",
                    entry,
                    hex_encode(actor_id)
                )));
            }
            Ok(())
        }
        Some(ActorLanguage::Cpp) => Err(language_mismatch(
            entry,
            actor_id,
            ActorLanguage::Cpp,
            "this entry submits a Python method call, use Ray::actor_call for a C++ actor",
        )),
        Some(ActorLanguage::Java) => Err(language_mismatch(
            entry,
            actor_id,
            ActorLanguage::Java,
            "this crate can neither create nor call Java actors",
        )),
        None => Err(unknown_language(entry, actor_id, registration.language)),
    }
}

/// Call a method on an actor by binary actor ID and function name.
/// `is_ref[i] = true` means args[i] is a binary ObjectRef ID (pass by reference).
pub(crate) fn actor_call_inner(
    actor_id: &[u8],
    func_name: &str,
    args: &[&[u8]],
    is_ref: &[bool],
) -> Result<ObjectRef<()>, RayError> {
    let registration = check_registered_actor("ray_actor_call", actor_id)?;
    // 本地模式没有 Python actor（`actor_create_python` 在那里被拒），本地 submitter 又只
    // 执行注册过的 Rust 函数（local_mode_task_submitter.cc:39-40），所以本地模式不做语言
    // 判定；登记照查，旧运行时的 handle 在那里一样是错的。
    if !is_local_mode() {
        check_cpp_actor_language("ray_actor_call", actor_id, registration)?;
    }
    check_is_ref_len(args.len(), is_ref)?;
    let func_c = cstring_field("ray_actor_call", "func_name", func_name)?;
    let args_arr = build_args_array(args);
    let (is_ref_ptr, is_ref_count) = if is_ref.is_empty() {
        (std::ptr::null(), 0)
    } else {
        (is_ref.as_ptr(), is_ref.len())
    };

    // 本地模式下对全部同步调用（含顶层与嵌套）先完成名称、参数缓冲区合法性以及按引用
    // 参数就绪检查（在 Tokio 执行器线程上遇未就绪引用立即拒绝，绝不阻塞执行器）；
    // 随后仅对顶层同步调用获取 `max_concurrency` 并发许可并登记 `LiveToken`，嵌套/重入调用
    // 跳过信号量以便重入路径立刻进入 `hold_actor` 报错且不与外层许可互锁。
    let _sync_local_permit: Option<(
        tokio::sync::OwnedSemaphorePermit,
        crate::async_runtime::LiveToken,
        CallbackTokenSnapshot,
    )> = if is_local_mode() {
        if func_name.is_empty() {
            return Err(RayError::Ffi(
                "ray_actor_call: func_name cannot be empty".to_string(),
            ));
        }
        if func_name == RESERVED_INTERNAL_STATE_ID_COUNTER_KEY {
            return Err(RayError::Ffi(
                "ray_actor_call: func_name is reserved for rayrust internal use".to_string(),
            ));
        }
        validate_arg_buffer_slices_pre_wait("ray_actor_call", args, is_ref)?;
        wait_local_sync_ref_args_before_permit(args, is_ref)?;
        let is_nested = !crate::callback::snapshot_held_actors().is_empty()
            || crate::async_runtime::has_live_callback_token();
        if is_nested {
            None
        } else {
            let sem = local_actor_semaphore(actor_id);
            let permit = acquire_local_sync_permit(sem, "actor_call")?;
            let token = crate::async_runtime::LiveToken::new();
            let prev = swap_cb_tokens_raw(&[token.id()], true);
            Some((permit, token, prev))
        }
    } else {
        None
    };
    struct RestoreSyncPermitTokens(Option<CallbackTokenSnapshot>);
    impl Drop for RestoreSyncPermitTokens {
        fn drop(&mut self) {
            if let Some(prev) = self.0.take() {
                let _ = swap_cb_tokens_raw(&prev, false);
            }
        }
    }
    let _restore_tokens = RestoreSyncPermitTokens(
        _sync_local_permit
            .as_ref()
            .map(|(_, _, prev)| prev.clone()),
    );

    let _executor_guard = enter_local_executor_guard();

    let bytes = unsafe {
        rayrust_sys::ray_actor_call(
            actor_id.as_ptr() as *const std::os::raw::c_char,
            actor_id.len(),
            func_c.as_ptr(),
            args_arr.as_ptr(),
            args_arr.len(),
            is_ref_ptr,
            is_ref_count,
        )
    };

    let guard =
        unsafe { CBytesGuard::from_owned_ffi(bytes) }.ok_or_else(|| ffi_error_detail("ray_actor_call", func_name))?;
    Ok(ObjectRef::from_call_id(guard.as_slice().to_vec()))
}

/// `actor_call_async` 与 `actor_call_async_with_args` 的共同主体。
///
/// 代次在创建 future 时取，参数准备失败时在这里返回，方法不会被调用。保活集合被
/// 移进 `spawn_blocking` 的闭包，活到 FFI 调用返回为止。
fn submit_actor_call_async(
    actor_id: &[u8],
    func_name: &str,
    args: TaskArgs,
) -> impl std::future::Future<Output = Result<ObjectRef<()>, RayError>> + Send + 'static {
    let actor_id = actor_id.to_vec();
    let func_name = func_name.to_string();
    let epoch = crate::object_ref::live_epoch();
    let creation_held = crate::callback::snapshot_held_actors();
    let creation_cb = snapshot_effective_callback_tokens();
    async move {
        let (args, is_ref, held) = args.into_parts()?;
        // 合并构造时刻与轮询时刻的 `HELD_ACTORS` 与父回调存活令牌，覆盖 `tokio::spawn`
        // 跨线程自调用、无锁关联函数嵌套调用、以及预先构造再在锁内 `.await` 等路径。
        let mut held_actors = crate::callback::snapshot_held_actors();
        crate::callback::merge_held_actors(&mut held_actors, creation_held);
        actor_call_inner_async(
            actor_id,
            func_name,
            args,
            is_ref,
            held,
            epoch,
            held_actors,
            creation_cb,
        )
        .await
    }
}

/// Asynchronously call a method on an actor.
///
/// `held` 是参数引用的保活集合：它被移进阻塞执行闭包，活到 FFI 调用返回为止。
/// `held_actors` 把调用方线程的重入集合传入，确保本地模式下异步 actor 方法 `.await`
/// 回调用同一 actor（含跨 `tokio::spawn`）时立刻报重入错误而非永久阻塞。
#[allow(clippy::too_many_arguments)]
pub(crate) async fn actor_call_inner_async(
    actor_id: Vec<u8>,
    func_name: String,
    args: Vec<Vec<u8>>,
    is_ref: Vec<bool>,
    held: Vec<ObjectRef<()>>,
    epoch: u64,
    held_actors: crate::callback::HeldActorSnapshot,
    creation_cb: CallbackTokenSnapshot,
) -> Result<ObjectRef<()>, RayError> {
    if is_local_mode() {
        validate_actor_call_pre_wait(&actor_id, &func_name, &args, &is_ref, epoch)?;
        let scope_id = actor_id.clone();
        return run_detached_local_submission(
            held_actors,
            creation_cb,
            LocalBlockingScope::Actor(&scope_id),
            "actor_call",
            args,
            is_ref,
            epoch,
            move |args, is_ref| {
                let _held = held;
                check_epoch(epoch)?;
                let args_ref: Vec<&[u8]> = args.iter().map(|v| v.as_slice()).collect();
                actor_call_inner(&actor_id, &func_name, &args_ref, &is_ref)
            },
        )
        .await;
    }
    let scope_id = actor_id.clone();
    run_blocking_work(
        held_actors,
        creation_cb,
        LocalBlockingScope::Actor(&scope_id),
        "actor_call",
        move || {
            let _held = held;
            check_epoch(epoch)?;
            let args_ref: Vec<&[u8]> = args.iter().map(|v| v.as_slice()).collect();
            actor_call_inner(&actor_id, &func_name, &args_ref, &is_ref)
        },
    )
    .await
}

/// Call a method on a Python actor.
/// `is_ref[i] = true` means args[i] is a binary ObjectRef ID (pass by reference).
pub(crate) fn actor_call_python_inner(
    actor_id: &[u8],
    method_name: &str,
    args: &[&[u8]],
    is_ref: &[bool],
) -> Result<Vec<u8>, RayError> {
    // 本地模式保持既有行为：C 入口在读 actor handle 之前就拒掉整个调用（见 ray_c.h），
    // 所以那里连宽度检查都不在 crate 侧。
    if !is_local_mode() {
        let registration = check_registered_actor("ray_actor_call_python", actor_id)?;
        check_python_actor_language("ray_actor_call_python", actor_id, registration)?;
    }
    check_is_ref_len(args.len(), is_ref)?;
    let method_c = cstring_field("ray_actor_call_python", "method_name", method_name)?;
    let args_arr = build_args_array(args);
    let (is_ref_ptr, is_ref_count) = if is_ref.is_empty() {
        (std::ptr::null(), 0)
    } else {
        (is_ref.as_ptr(), is_ref.len())
    };

    let bytes = unsafe {
        rayrust_sys::ray_actor_call_python(
            actor_id.as_ptr() as *const std::os::raw::c_char,
            actor_id.len(),
            method_c.as_ptr(),
            args_arr.as_ptr(),
            args_arr.len(),
            is_ref_ptr,
            is_ref_count,
        )
    };

    let guard = unsafe { CBytesGuard::from_owned_ffi(bytes) }
        .ok_or_else(|| ffi_error_detail("ray_actor_call_python", method_name))?;
    Ok(guard.as_slice().to_vec())
}

/// Kill an actor.
pub(crate) fn actor_kill_inner(actor_id: &[u8], no_restart: bool) {
    unsafe {
        rayrust_sys::ray_actor_kill(
            actor_id.as_ptr() as *const std::os::raw::c_char,
            actor_id.len(),
            no_restart,
        )
    };
}

/// 序列化一个已登记的 actor handle。
///
/// 登记表在进 SDK 之前查：`ActorManager::GetActorHandle` 对查不到的 id 是 RAY_CHECK，
/// `RAY_CATCH` 拦不住，所以陈旧 handle 只能在这里拒。宽度由 `&ActorHandle` 保证，C 入口
/// 另有一道给 C 调用方。
pub(crate) fn actor_handle_serialize_inner(actor_id: &[u8]) -> Result<Vec<u8>, RayError> {
    check_registered_actor("ray_actor_handle_serialize", actor_id)?;
    let bytes = unsafe {
        rayrust_sys::ray_actor_handle_serialize(
            actor_id.as_ptr() as *const std::os::raw::c_char,
            actor_id.len(),
        )
    };
    let guard = unsafe { CBytesGuard::from_owned_ffi(bytes) }
        .ok_or_else(|| ffi_error_detail("ray_actor_handle_serialize", hex_encode(actor_id)))?;
    Ok(guard.as_slice().to_vec())
}

/// 从 handle 字节复原并登记 handle，同时把它的语言与创建描述符类型记进登记表。
pub(crate) fn actor_handle_from_serialized_inner(bytes: &[u8]) -> Result<ActorHandle, RayError> {
    let mut meta = rayrust_sys::RayActorHandleMeta {
        language: 0,
        creation_descriptor: 0,
    };
    let epoch = crate::object_ref::live_epoch();
    let out = unsafe {
        rayrust_sys::ray_actor_handle_deserialize(
            bytes.as_ptr() as *const std::os::raw::c_char,
            bytes.len(),
            &mut meta,
        )
    };
    let guard = unsafe { CBytesGuard::from_owned_ffi(out) }.ok_or_else(|| ffi_error("ray_actor_handle_deserialize"))?;
    actor_registry::record_codes_with_epoch(
        guard.as_slice(),
        meta.language,
        meta.creation_descriptor,
        Some(epoch),
    );
    Ok(ActorHandle {
        id: guard.as_slice().to_vec(),
    })
}

// ─── Placement Group ──────────────────────────────────────────

/// `PlacementGroupID` 的长度：14 个唯一字节 + 4 字节 JobID
/// （`src/ray/common/id.h:300-306`）。`PlacementGroupID::FromBinary` 对非空且长度
/// 不符的输入 RAY_CHECK 终止进程，所以带 id 的三个入口在进 FFI 之前就按它检查。
const PLACEMENT_GROUP_ID_LEN: usize = 18;

/// Placement group metadata returned by cluster GCS queries.
///
/// `state` and `strategy` preserve upstream's integer encodings
/// (`cpp/include/ray/api/task_options.h:44-58`):
/// - `state`: `PENDING = 0`, `PREPARED = 1`, `CREATED = 2`, `REMOVED = 3`,
///   `RESCHEDULING = 4`, `UNRECOGNIZED = -1`.
/// - `strategy`: `PACK = 0`, `SPREAD = 1`, `STRICT_PACK = 2`, `STRICT_SPREAD = 3`.
///
/// Entries with `state == 3` (`REMOVED`) remain in [`Ray::placement_groups`] and
/// [`Ray::placement_group_by_id`] because GCS retains historical rows, whereas
/// [`Ray::placement_group_by_name`] returns an error once removed. Bundle specs are omitted
/// because upstream's `GeneratePlacementGroup` leaves `GetBundles()` empty.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PlacementGroupInfo {
    /// Binary placement group ID (18 bytes).
    pub id: Vec<u8>,
    /// Placement group name, or empty if unnamed.
    pub name: String,
    /// Upstream `PlacementGroupState` integer value.
    pub state: i32,
    /// Upstream `PlacementStrategy` integer value.
    pub strategy: i32,
    /// Whether the placement group is detached (outlives its creator job).
    ///
    /// Populated (`Some(bool)`) when built against a patched Ray C++ SDK (`PATCH_REV >= 4`),
    /// and `None` when built against an official PyPI SDK whose `PlacementGroup` does not expose
    /// `IsDetached()`.
    pub is_detached: Option<bool>,
}

/// 带 group id 的三个入口的共同前置检查。
fn check_placement_group_id(group_id: &[u8]) -> Result<(), RayError> {
    if group_id.len() != PLACEMENT_GROUP_ID_LEN {
        return Err(RayError::Ffi(format!(
            "placement group id must be {} bytes, got {} bytes",
            PLACEMENT_GROUP_ID_LEN,
            group_id.len()
        )));
    }
    Ok(())
}

/// 解一个组：5 元数组 [id(bin), name(str), state(int), strategy(int), is_detached(bool|nil)]，
/// 与 C 侧的 `pack_placement_group` 对应。
fn decode_placement_group(value: &rmpv::Value) -> Result<PlacementGroupInfo, RayError> {
    let fields = value.as_array().ok_or_else(|| {
        RayError::Serialization(format!(
            "a placement group must be a 5 element array, got {:?}",
            value
        ))
    })?;
    if fields.len() != 5 {
        return Err(RayError::Serialization(format!(
            "a placement group must have 5 fields, got {}",
            fields.len()
        )));
    }
    let id = match &fields[0] {
        rmpv::Value::Binary(bytes) => bytes.clone(),
        other => {
            return Err(RayError::Serialization(format!(
                "the placement group id must be msgpack bin, got {:?}",
                other
            )))
        }
    };
    let name = fields[1]
        .as_str()
        .ok_or_else(|| {
            RayError::Serialization(format!(
                "the placement group name must be a UTF-8 msgpack str, got {:?}",
                fields[1]
            ))
        })?
        .to_string();
    let is_detached = match &fields[4] {
        rmpv::Value::Boolean(b) => Some(*b),
        rmpv::Value::Nil => None,
        other => {
            return Err(RayError::Serialization(format!(
                "the placement group is_detached must be msgpack bool or nil, got {:?}",
                other
            )))
        }
    };
    Ok(PlacementGroupInfo {
        id,
        name,
        state: decode_placement_group_int(&fields[2], "state")?,
        strategy: decode_placement_group_int(&fields[3], "strategy")?,
        is_detached,
    })
}

/// 解一个整数字段，超出 i32 不截断。
fn decode_placement_group_int(value: &rmpv::Value, field: &str) -> Result<i32, RayError> {
    let number = value.as_i64().ok_or_else(|| {
        RayError::Serialization(format!(
            "the placement group {} must be a msgpack integer, got {:?}",
            field, value
        ))
    })?;
    i32::try_from(number).map_err(|_| {
        RayError::Serialization(format!(
            "the placement group {} is {} and does not fit in i32",
            field, number
        ))
    })
}

/// 解 C 侧返回的「组的数组」。
fn decode_placement_groups(bytes: &[u8]) -> Result<Vec<PlacementGroupInfo>, RayError> {
    let value = crate::serialize::deserialize_value(bytes)?;
    let items = value.as_array().ok_or_else(|| {
        RayError::Serialization(format!(
            "expected a msgpack array of placement groups, got {:?}",
            value
        ))
    })?;
    items.iter().map(decode_placement_group).collect()
}

/// Create a placement group with an explicit `detached` lifetime flag.
/// `bundles_json` is a JSON array like `[{"CPU":1},{"CPU":1}]`.
/// `strategy` is 0=PACK, 1=SPREAD, 2=STRICT_PACK, 3=STRICT_SPREAD.
pub(crate) fn placement_group_create_with_options_inner(
    name: &str,
    bundles_json: &str,
    strategy: i32,
    detached: bool,
) -> Result<Vec<u8>, RayError> {
    let entry = if detached {
        "ray_placement_group_create_with_options"
    } else {
        "ray_placement_group_create"
    };
    if !(0..=3).contains(&strategy) {
        return Err(RayError::Ffi(format!(
            "{entry}: strategy must be 0 (PACK), 1 (SPREAD), 2 \
             (STRICT_PACK) or 3 (STRICT_SPREAD), got {strategy}; other values would become an \
             invalid ray::PlacementStrategy enum value in the SDK"
        )));
    }
    let name_c = cstring_field(entry, "name", name)?;
    let json_c = cstring_field(entry, "bundles_json", bundles_json)?;
    let bytes = unsafe {
        rayrust_sys::ray_placement_group_create_with_options(
            name_c.as_ptr(),
            json_c.as_ptr(),
            strategy,
            detached,
        )
    };
    let guard = unsafe { CBytesGuard::from_owned_ffi(bytes) }.ok_or_else(|| ffi_error(entry))?;
    Ok(guard.as_slice().to_vec())
}

/// Create a non-detached placement group.
pub(crate) fn placement_group_create_inner(
    name: &str,
    bundles_json: &str,
    strategy: i32,
) -> Result<Vec<u8>, RayError> {
    placement_group_create_with_options_inner(name, bundles_json, strategy, false)
}

/// 移除一个 placement group。
pub(crate) fn placement_group_remove_inner(group_id: &[u8]) -> Result<(), RayError> {
    check_placement_group_id(group_id)?;
    let ret = unsafe {
        rayrust_sys::ray_placement_group_remove(
            group_id.as_ptr() as *const std::os::raw::c_char,
            group_id.len(),
        )
    };
    if ret != 0 {
        return Err(ffi_error_detail(
            "ray_placement_group_remove",
            hex_encode(group_id),
        ));
    }
    Ok(())
}

/// 等一个 placement group 就绪。
pub(crate) fn placement_group_wait_ready_inner(
    group_id: &[u8],
    timeout_seconds: i32,
) -> Result<bool, RayError> {
    check_placement_group_id(group_id)?;
    let ret = unsafe {
        rayrust_sys::ray_placement_group_wait_ready(
            group_id.as_ptr() as *const std::os::raw::c_char,
            group_id.len(),
            timeout_seconds as c_int,
        )
    };
    match ret {
        1 => Ok(true),
        0 => Ok(false),
        _ => Err(ffi_error_detail(
            "ray_placement_group_wait_ready",
            hex_encode(group_id),
        )),
    }
}

/// 列出集群里的全部 placement group。
pub(crate) fn placement_groups_inner() -> Result<Vec<PlacementGroupInfo>, RayError> {
    let bytes = unsafe { rayrust_sys::ray_placement_group_get_all() };
    let guard = unsafe { CBytesGuard::from_owned_ffi(bytes) }.ok_or_else(|| ffi_error("ray_placement_group_get_all"))?;
    decode_placement_groups(guard.as_slice())
}

/// 按二进制 id 查一个 placement group。
pub(crate) fn placement_group_by_id_inner(group_id: &[u8]) -> Result<PlacementGroupInfo, RayError> {
    check_placement_group_id(group_id)?;
    let bytes = unsafe {
        rayrust_sys::ray_placement_group_get_by_id(
            group_id.as_ptr() as *const std::os::raw::c_char,
            group_id.len(),
        )
    };
    let guard = unsafe { CBytesGuard::from_owned_ffi(bytes) }
        .ok_or_else(|| ffi_error_detail("ray_placement_group_get_by_id", hex_encode(group_id)))?;
    unwrap_single_group(decode_placement_groups(guard.as_slice())?, || {
        format!("placement group not found for id {}", hex_encode(group_id))
    })
}

/// 按名字查一个 placement group。
pub(crate) fn placement_group_by_name_inner(name: &str) -> Result<PlacementGroupInfo, RayError> {
    let name_c = cstring_field("ray_placement_group_get_by_name", "name", name)?;
    let bytes = unsafe { rayrust_sys::ray_placement_group_get_by_name(name_c.as_ptr()) };
    let guard = unsafe { CBytesGuard::from_owned_ffi(bytes) }
        .ok_or_else(|| ffi_error_detail("ray_placement_group_get_by_name", name))?;
    unwrap_single_group(decode_placement_groups(guard.as_slice())?, || {
        format!("placement group not found for name {:?}", name)
    })
}

/// 按 id/按名字的查询返回 0 或 1 个组：0 个就是查不到（上游返回空组，这里必须报错，
/// 静默成功就是丢信息）；多于 1 个是本仓库自己的打包出了错。
fn unwrap_single_group(
    mut groups: Vec<PlacementGroupInfo>,
    not_found: impl FnOnce() -> String,
) -> Result<PlacementGroupInfo, RayError> {
    match groups.len() {
        1 => Ok(groups.remove(0)),
        0 => Err(RayError::Ffi(not_found())),
        n => Err(RayError::Serialization(format!(
            "a placement group lookup returned {} groups instead of at most 1",
            n
        ))),
    }
}

// ─── Misc ─────────────────────────────────────────────────────

/// Returns true if the current actor was restarted.
pub(crate) fn was_current_actor_restarted() -> bool {
    unsafe { rayrust_sys::ray_was_current_actor_restarted() }
}

/// 这个进程是不是以本地模式初始化的。
pub(crate) fn is_local_mode() -> bool {
    unsafe { rayrust_sys::ray_is_local_mode() }
}

/// Get the namespace of this job.
pub(crate) fn get_namespace() -> Result<String, RayError> {
    if !is_initialized() {
        return Ok(String::new());
    }
    let bytes = unsafe { rayrust_sys::ray_get_namespace() };
    let guard = unsafe { CBytesGuard::from_owned_ffi(bytes) }.ok_or_else(|| ffi_error("ray_get_namespace"))?;
    String::from_utf8(guard.as_slice().to_vec())
        .map_err(|e| RayError::Ffi(format!("namespace not valid UTF-8: {}", e)))
}

/// Get a named actor by name.
/// `namespace` can be empty string for current namespace.
/// Returns Ok(Some(handle)) if found, Ok(None) if not found.
pub(crate) fn get_actor(name: &str, namespace: &str) -> Result<Option<ActorHandle>, RayError> {
    let name_c = cstring_field("ray_get_actor", "name", name)?;
    let ns_c = cstring_field("ray_get_actor", "namespace", namespace)?;
    rayrust_sys::clear_error();
    let mut meta = rayrust_sys::RayActorHandleMeta {
        language: 0,
        creation_descriptor: 0,
    };
    let epoch = crate::object_ref::live_epoch();
    let bytes = unsafe { rayrust_sys::ray_get_actor(name_c.as_ptr(), ns_c.as_ptr(), &mut meta) };
    let guard = unsafe { CBytesGuard::from_owned_ffi(bytes) };
    match guard {
        Some(g) => {
            let id = g.as_slice().to_vec();
            if id.is_empty() {
                Ok(None)
            } else {
                // 语言与创建描述符类型由 C 侧从 handle 的序列化字节里读出来
                // （本地模式是 C++ / cpp）。
                actor_registry::record_codes_with_epoch(
                    &id,
                    meta.language,
                    meta.creation_descriptor,
                    Some(epoch),
                );
                Ok(Some(ActorHandle { id }))
            }
        }
        None => {
            // 到这里只剩真正的失败（查不到时 C 侧现在返回非空零长缓冲，
            // 上面的 `id.is_empty()` 分支已处理为 `Ok(None)`）：空指针必配错误记录。
            return Err(ffi_error("ray_get_actor"));
        }
    }
}

/// Cancel a remote task by object ID.
/// `obj_id` must be exactly 28 bytes; the C side rejects any other length.
/// `force_kill` kills the worker process if true.
/// `recursive` cancels dependent tasks.
/// Local mode rejects with [`RayError::Ffi`]: there is no core worker to take the
/// `CancelTask` call, and no handle to withdraw a task once it is submitted.
pub(crate) fn cancel(obj_id: &[u8], force_kill: bool, recursive: bool) -> Result<(), RayError> {
    let ret = unsafe {
        rayrust_sys::ray_cancel(
            obj_id.as_ptr() as *const std::os::raw::c_char,
            obj_id.len(),
            force_kill,
            recursive,
        )
    };
    if ret != 0 {
        return Err(ffi_error("ray_cancel"));
    }
    Ok(())
}

/// `ray_get_many` 分配的 `ray_bytes_t` 数组的守卫。
///
/// C 侧先把数组与每个元素都填好才返回，因此数组与全部 buffer 必须一起释放，
/// 包括解码到一半失败的那条路径。
struct CBytesArrayGuard {
    array: *mut RayBytes,
    count: usize,
}

impl CBytesArrayGuard {
    fn from_raw(array: *mut RayBytes, count: usize) -> Result<Self, RayError> {
        if array.is_null() {
            Err(ffi_error("ray_get_many"))
        } else {
            Ok(CBytesArrayGuard { array, count })
        }
    }

    fn get(&self, index: usize) -> &RayBytes {
        debug_assert!(index < self.count, "index {} outside the array", index);
        unsafe { &*self.array.add(index) }
    }
}

impl Drop for CBytesArrayGuard {
    fn drop(&mut self) {
        unsafe { rayrust_sys::ray_free_bytes_array(self.array, self.count) }
    }
}

/// 批量取，超过 `timeout_ms` 毫秒就返回。
///
/// `timeout_ms` 是 `-1`（永久等待）或非负的毫秒数，其他值返回 `RayError::Ffi`。
/// 非空批次先经一次去重 `Wait` 确定截止时间，再对每个就绪元素执行一次单对象 `Get`
/// （最多每个输入槽位一次，因上游批量 `Get` 在含异常对象的混合批次上会触发 SIGSEGV）；
/// `Wait` 不会因为批次里已有失败对象而提前返回，期限到期仍不就绪的元素报带下标的
/// `RayError::Timeout`。
pub(crate) fn get_many_with_timeout<T: serde::de::DeserializeOwned>(
    refs: &[ObjectRef<T>],
    timeout_ms: i32,
) -> Result<Vec<T>, RayError> {
    for obj_ref in refs {
        check_epoch(obj_ref.epoch)?;
    }
    validate_timeout(timeout_ms)?;

    // 空 slice 的 as_ptr() 得到的是非空却不指向任何元素的指针，交给 C 侧做 0
    // 个元素的 malloc 没有意义。
    if refs.is_empty() {
        return Ok(Vec::new());
    }

    let ids: Vec<RayBytes> = refs
        .iter()
        .map(|r| RayBytes {
            data: r.id().as_ptr() as *const std::os::raw::c_char,
            len: r.id().len(),
        })
        .collect();

    let array = unsafe { rayrust_sys::ray_get_many(ids.as_ptr(), ids.len(), timeout_ms) };
    decode_batch_array(refs, array)
}

/// 解码 `ray_get_many` 返回的 `ray_bytes_t` 数组；元素为空指针时按错误通道加上下标报错
/// （涵盖 `Wait` 判定未就绪写入的 `RayError::Timeout`、单对象 `Get` 捕获的异常与零长度
/// 未翻译对象），元素载荷是未翻译错误帧时返回带下标的 `RayError::Unclassified`（判定在
/// 解码之前）。
fn decode_batch_array<T: serde::de::DeserializeOwned>(
    refs: &[ObjectRef<T>],
    array: *mut RayBytes,
) -> Result<Vec<T>, RayError> {
    let array = CBytesArrayGuard::from_raw(array, refs.len())?;

    let mut results = Vec::with_capacity(refs.len());
    for (i, obj_ref) in refs.iter().enumerate() {
        let bytes = array.get(i);
        if bytes.data.is_null() {
            return Err(ffi_error_detail("ray_get_many", i));
        }
        let slice = unsafe { std::slice::from_raw_parts(bytes.data as *const u8, bytes.len) };
        if let Some(err) = untranslated_error(&format!("ray_get_many ({})", i), slice) {
            return Err(err);
        }
        let val = if obj_ref.is_xlang {
            crate::serialize::deserialize_xlang(slice)?
        } else {
            crate::serialize::deserialize(slice)?
        };
        results.push(val);
    }
    Ok(results)
}

/// Get multiple objects from the object store.
/// Blocks until all objects are available: the single deduplicated `Wait` runs
/// undeadlined and does not return early on a failed element, so nothing bounds
/// the wait. Implemented as that `Wait` plus one single-object `Get` per element
/// because upstream's batch `Get` crashes with SIGSEGV on mixed batches.
pub(crate) fn get_many<T: serde::de::DeserializeOwned>(
    refs: &[ObjectRef<T>],
) -> Result<Vec<T>, RayError> {
    get_many_with_timeout(refs, -1)
}

#[cfg(test)]
mod tests {
/// 这些测试直接往 actor 登记表里写：`record_codes` 现在要求活着的运行时代次，
/// 测试里发布一个并在结束时撤回，锁防止并发测试互相看到对方的代次。
fn with_registry_epoch<T>(f: impl FnOnce() -> T) -> T {
    let _guard = crate::object_ref::EPOCH_TEST_LOCK
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    let _epoch = crate::object_ref::publish_live_epoch();
    let out = f();
    crate::object_ref::retract_live_epoch();
    out
}
    use super::*;

    /// `is_ref` 长度与参数个数对不上时必须拒绝，不进入 FFI。
    fn assert_len_rejected<T>(label: &str, result: Result<T, RayError>) {
        match result {
            Err(RayError::Ffi(msg)) => assert!(
                msg.contains("is_ref_count (1) does not match arg_count (2)"),
                "{} 的消息看不出长度对不上: {}",
                label,
                msg
            ),
            Err(other) => panic!("{} 返回了别的错误变体: {}", label, other),
            Ok(_) => panic!("{}：长度对不上却提交了", label),
        }
    }

    #[test]
    fn error_from_kind_maps_runtime_to_ray_error_runtime() {
        assert_eq!(ErrorKind::from_raw(8), ErrorKind::Runtime);
        let err = error_from_kind(ErrorKind::Runtime, "x".to_string());
        assert!(
            matches!(err, RayError::Runtime(ref msg) if msg == "x"),
            "预期 RayError::Runtime(\"x\"), 实际得到 {:?}",
            err
        );
    }

    /// `RAY_ERROR_KIND_RAY` 是 Ray 接口层的 `RayException` 基类，与 C 包装层自己的
    /// `GENERIC` 分属两个变体。
    #[test]
    fn error_from_kind_maps_ray_kind_to_ray_error_ray() {
        assert_eq!(ErrorKind::from_raw(2), ErrorKind::Ray);
        let err = error_from_kind(ErrorKind::Ray, "x".to_string());
        assert!(
            matches!(err, RayError::Ray(ref msg) if msg == "x"),
            "预期 RayError::Ray(\"x\"), 实际得到 {:?}",
            err
        );
        assert!(matches!(
            error_from_kind(ErrorKind::Generic, "x".to_string()),
            RayError::Ffi(_)
        ));
    }

    /// 与 Python 层 `_validate_resource_quantity` 同一套规则：非有限数、负数、精度超过
    /// 0.0001 的非零小数、以及按资源名区分的加速器整数要求。
    #[test]
    fn check_resource_value_follows_python_layer_rules() {
        let ok = |name: &str, value: f64| {
            assert!(
                check_resource_value("T", name, value).is_ok(),
                "resource {name} = {value} should be accepted"
            );
        };
        let rejected = |name: &str, value: f64, needle: &str| {
            match check_resource_value("T", name, value) {
                Err(RayError::Ffi(msg)) => assert!(
                    msg.contains(needle),
                    "resource {name} = {value}: message lacks {needle:?}: {msg}"
                ),
                other => panic!("resource {name} = {value} should be rejected, got {other:?}"),
            }
        };

        // 有限、非负、精度
        rejected("CPU", f64::NAN, "must be a finite number");
        rejected("CPU", f64::INFINITY, "must be a finite number");
        rejected("CPU", -1.0, "must be non-negative");
        rejected("CPU", 0.00001, "cannot go beyond 0.0001");
        rejected("Custom", 0.00009, "cannot go beyond 0.0001");
        ok("CPU", 0.0);
        ok("CPU", 0.0001);
        ok("CPU", 0.5);
        ok("CPU", 2.5);
        ok("Custom", 1.5);

        // 「单位实例」资源：>= 1 时必须是整数，0.5 是共享一个设备的写法
        for name in ["GPU", "HPU", "RBLN", "neuron_cores", "NPU", "FURIOSA"] {
            rejected(name, 1.5, "must be whole numbers");
            rejected(name, 2.5, "must be whole numbers");
            ok(name, 0.0);
            ok(name, 0.5);
            ok(name, 2.0);
        }

        // TPU 在整数要求之外只接受合法芯片数，0 也被拒绝（Python 层 TPU manager 对 0 同样报错）；
        // >= 1 的非整数 TPU 先被上一条整数规则拦下，< 1 的走到芯片数规则
        rejected("TPU", 1.5, "must be whole numbers");
        rejected("TPU", 0.5, "must be one of 1, 2, 4, 8");
        rejected("TPU", 3.0, "must be one of 1, 2, 4, 8");
        rejected("TPU", 0.0, "must be one of 1, 2, 4, 8");
        for v in [1.0, 2.0, 4.0, 8.0] {
            ok("TPU", v);
        }
    }

    #[test]
    fn error_from_kind_maps_unclassified_to_ray_error_unclassified() {
        assert_eq!(ErrorKind::from_raw(9), ErrorKind::Unclassified);
        let err = error_from_kind(ErrorKind::Unclassified, "x".to_string());
        assert!(
            matches!(err, RayError::Unclassified(ref msg) if msg == "x"),
            "预期 RayError::Unclassified(\"x\"), 得到 {:?}",
            err
        );
    }

    #[test]
    fn error_from_kind_maps_unsupported_to_ray_error_unsupported() {
        assert_eq!(ErrorKind::from_raw(10), ErrorKind::Unsupported);
        let err = error_from_kind(ErrorKind::Unsupported, "x".to_string());
        assert!(
            matches!(err, RayError::Unsupported(ref msg) if msg == "x"),
            "预期 RayError::Unsupported(\"x\"), 得到 {:?}",
            err
        );
    }

    #[test]
    fn untranslated_error_builds_from_frames_and_ignores_other_bytes() {
        let text = b"ValueError: Expected URI but received path /nonexistent\n";
        let mut pb = Vec::with_capacity(2 + text.len() + 2);
        pb.push((5 << 3) | 2);
        pb.push(text.len() as u8);
        pb.extend_from_slice(text);
        pb.push((11 << 3) | 0);
        pb.push(7);

        let mut body = vec![0xc4, pb.len() as u8];
        body.extend_from_slice(&pb);
        let mut frame = vec![body.len() as u8];
        frame.extend_from_slice(&[0u8; 8]);
        frame.extend_from_slice(&body);

        match untranslated_error("ray_get", &frame) {
            Some(RayError::Unclassified(msg)) => {
                assert!(
                    msg.starts_with(
                        "ray_get: the object carries an error the C++ SDK does not translate: "
                    ),
                    "前缀不符: {:?}",
                    msg
                );
                assert!(
                    msg.ends_with("ValueError: Expected URI but received path /nonexistent"),
                    "未提取出末尾去除空白后的错误文本: {:?}",
                    msg
                );
            }
            Some(other) => panic!("合法错误帧返回了 {:?}", other),
            None => panic!("合法错误帧没有被识别"),
        }

        for plain in [
            b"not an error frame".as_slice(),
            b"\xc0".as_slice(),
            b"\x2a".as_slice(),
            b"\x93\x01\x02\x03".as_slice(),
            b"".as_slice(),
        ] {
            assert!(
                untranslated_error("ray_get", plain).is_none(),
                "普通字节被当成错误帧: {:?}",
                String::from_utf8_lossy(plain)
            );
        }
    }

    /// `ray_put` 的零长度守卫：进入 SDK 之前就被拒，不会撞上
    /// `LocalMemoryBuffer` 的 `RAY_CHECK(data != nullptr)`
    /// （`src/ray/common/buffer.h:77`）。
    #[test]
    fn ray_put_rejects_a_zero_length_value() {
        rayrust_sys::clear_error();
        let byte = [0u8; 1];
        let out = unsafe { rayrust_sys::ray_put(byte.as_ptr() as *const std::os::raw::c_char, 0) };
        assert!(out.data.is_null(), "零长度写入没有返回空指针");
        assert_eq!(out.len, 0);
        let msg = rayrust_sys::last_error().unwrap_or_default();
        assert!(
            msg.contains("zero-length"),
            "错误消息没有说明零长度: {}",
            msg
        );
        assert_eq!(rayrust_sys::last_error_kind(), ErrorKind::Generic);
    }

    /// 引用参数 id 的宽度检查排在取运行时之前：没有运行时也报宽度那一条，对应四个入口
    /// 统一的「引用参数 id 先于关闭检查」次序。去掉入口那一次检查时，这里拿到的是
    /// `Ray runtime is not initialized`。
    #[test]
    fn python_task_entry_rejects_a_short_reference_arg_before_the_runtime_check() {
        assert!(
            !unsafe { rayrust_sys::ray_is_initialized() },
            "这个测试要求进程里没有 Ray runtime"
        );
        let arg = [0u8; 8];
        let args: [&[u8]; 1] = [&arg];
        match task_call_python_json_inner("m", "f", &args, &[true], "") {
            Err(RayError::Ffi(message)) => assert!(
                message.contains("is passed by reference, so its id must be 28 bytes"),
                "错误文本里没有引用参数那条: {}",
                message
            ),
            other => panic!("8 字节引用参数返回了 {:?}", other),
        }
    }

    /// 同一个次序在 Python actor 调用入口上：语言与创建描述符登记都通过之后，宽度
    /// 错误应该先于「运行时没有初始化」报出来。
    #[test]
    fn python_actor_call_entry_rejects_a_short_reference_arg_before_the_runtime_check() {
            with_registry_epoch(|| {
        assert!(
            !unsafe { rayrust_sys::ray_is_initialized() },
            "这个测试要求进程里没有 Ray runtime"
        );
        let python_actor = [0x27u8; 16];
        actor_registry::record(
            &python_actor,
            ActorLanguage::Python,
            actor_registry::CreationDescriptor::Python,
        );
        let arg = [0u8; 8];
        let args: [&[u8]; 1] = [&arg];
        match actor_call_python_inner(&python_actor, "increment", &args, &[true]) {
            Err(RayError::Ffi(message)) => assert!(
                message.contains("is passed by reference, so its id must be 28 bytes"),
                "错误文本里没有引用参数那条: {}",
                message
            ),
            other => panic!("8 字节引用参数返回了 {:?}", other),
        }
                })
    }

    #[test]
    fn every_entry_point_rejects_a_mismatched_is_ref() {
            with_registry_epoch(|| {
        let arg = [0u8; 4];
        let args: [&[u8]; 2] = [&arg, &arg];
        let flags = [true];
        // actor 入口的登记表与语言判定都排在 `is_ref` 长度检查之前，所以这里的 id 先用
        // 各自入口要求的语言登记（含 Python 创建描述符）：没登记的 id 会在长度检查之前
        // 被拒。
        let cpp_actor = [0x21u8; 16];
        let python_actor = [0x22u8; 16];
        actor_registry::record(
            &cpp_actor,
            ActorLanguage::Cpp,
            actor_registry::CreationDescriptor::Cpp,
        );
        actor_registry::record(
            &python_actor,
            ActorLanguage::Python,
            actor_registry::CreationDescriptor::Python,
        );

        assert_len_rejected(
            "task_call_inner",
            task_call_inner("add", &args, &flags, &TaskOptions::new()),
        );
        assert_len_rejected(
            "actor_call_inner",
            actor_call_inner(&cpp_actor, "counter::increment", &args, &flags),
        );
        assert_len_rejected(
            "task_call_python_json_inner",
            task_call_python_json_inner("m", "f", &args, &flags, ""),
        );
        assert_len_rejected(
            "actor_call_python_inner",
            actor_call_python_inner(&python_actor, "increment", &args, &flags),
        );
                })
    }

    /// 登记表里的语言码不是这个 crate 认识的三个时，两个入口都报出实际取值。
    #[test]
    fn an_unknown_language_code_is_reported_by_both_entries() {
            with_registry_epoch(|| {
        let actor = [0x23u8; 16];
        actor_registry::record_codes(
            &actor,
            7,
            actor_registry::CreationDescriptor::Python.code(),
        );
        let registration = actor_registry::registration_of(&actor).expect("the id was registered");
        for (entry, result) in [
            (
                "ray_actor_call",
                check_cpp_actor_language("ray_actor_call", &actor, registration),
            ),
            (
                "ray_actor_call_python",
                check_python_actor_language("ray_actor_call_python", &actor, registration),
            ),
        ] {
            match result {
                Err(RayError::Ffi(msg)) => assert!(
                    msg.contains("reports language code 7"),
                    "{} 的错误里没有实际语言码: {}",
                    entry,
                    msg
                ),
                Err(other) => panic!("{} 返回了别的错误变体: {}", entry, other),
                Ok(()) => panic!("{} 收下了语言码 7", entry),
            }
        }
                })
    }

    /// 同一个 id 重复登记时保留首次记录：一个语言字段说谎的载荷改变不了已经发出去的
    /// handle 被哪些入口接受（上游 `ActorManager::AddActorHandle` 的 `emplace` 同样如此）。
    #[test]
    fn a_second_registration_keeps_the_first_record() {
            with_registry_epoch(|| {
        let actor = [0x24u8; 16];
        actor_registry::record(
            &actor,
            ActorLanguage::Cpp,
            actor_registry::CreationDescriptor::Cpp,
        );
        actor_registry::record(
            &actor,
            ActorLanguage::Python,
            actor_registry::CreationDescriptor::Python,
        );
        let registration = actor_registry::registration_of(&actor).expect("the id was registered");
        assert_eq!(registration.language, ActorLanguage::Cpp.code());
        assert_eq!(
            registration.creation_descriptor,
            actor_registry::CreationDescriptor::Cpp.code()
        );
                })
    }

    /// Python 入口要求 handle 带 Python 创建描述符：字段 6 缺席的载荷按 PYTHON 登记，
    /// 那条路径会读越过描述符对象，所以在调用门前拒掉。
    #[test]
    fn actor_call_python_requires_a_python_creation_descriptor() {
            with_registry_epoch(|| {
        let actor = [0x25u8; 16];
        actor_registry::record(
            &actor,
            ActorLanguage::Python,
            actor_registry::CreationDescriptor::Absent,
        );
        let registration = actor_registry::registration_of(&actor).expect("the id was registered");
        match check_python_actor_language("ray_actor_call_python", &actor, registration) {
            Err(RayError::Ffi(msg)) => assert!(
                msg.contains("no Python creation descriptor"),
                "错误里没有说明缺描述符: {}",
                msg
            ),
            Err(other) => panic!("返回了别的错误变体: {}", other),
            Ok(()) => panic!("缺少 Python 创建描述符的 handle 被接受了"),
        }
                })
    }

    /// Java handle：两个入口都拒，消息里点名 Java。语言码 1 只可能来自 handle 的
    /// 序列化字节（[`ActorHandle::from_serialized`] 与 [`crate::Ray::get_actor`]），
    /// crate 自己建不出 Java actor。
    #[test]
    fn a_java_handle_is_refused_by_both_entries() {
            with_registry_epoch(|| {
        let actor = [0x26u8; 16];
        actor_registry::record_codes(&actor, 1, 1);
        let registration = actor_registry::registration_of(&actor).expect("the id was registered");
        for (entry, result) in [
            (
                "ray_actor_call",
                check_cpp_actor_language("ray_actor_call", &actor, registration),
            ),
            (
                "ray_actor_call_python",
                check_python_actor_language("ray_actor_call_python", &actor, registration),
            ),
        ] {
            match result {
                Err(RayError::Ffi(msg)) => {
                    assert!(
                        msg.contains("is a Java actor"),
                        "{} 的错误里没有点出 Java: {}",
                        entry,
                        msg
                    );
                    assert!(
                        msg.contains("can neither create nor call Java actors"),
                        "{} 的错误没有说明这个 crate 不支持 Java: {}",
                        entry,
                        msg
                    );
                }
                Err(other) => panic!("{} 返回了别的错误变体: {}", entry, other),
                Ok(()) => panic!("{} 收下了一个 Java handle", entry),
            }
        }
                })
    }

    #[test]
    fn task_options_to_json_empty_is_empty_string() {
        assert_eq!(TaskOptions::new().to_json(), "");
        assert_eq!(TaskOptions::default().to_json(), "");
    }

    #[test]
    fn task_options_to_json_name_only() {
        let opts = TaskOptions::new().name("my_task");
        assert_eq!(opts.to_json(), r#"{"name":"my_task"}"#);
    }

    #[test]
    fn task_options_to_json_resources_only() {
        let opts = TaskOptions::new().resource("CPU", 1.0).resource("GPU", 0.5);
        assert_eq!(opts.to_json(), r#"{"resources":{"CPU":1,"GPU":0.5}}"#);
    }

    #[test]
    fn task_options_to_json_placement_group_with_bundle_index() {
        let id = vec![0x0a, 0x1b, 0x2c];
        let opts = TaskOptions::new().placement_group(id.clone(), 1);
        assert_eq!(
            opts.to_json(),
            format!(
                "{{\"placement_group_id\":\"{}\",\"bundle_index\":1}}",
                hex_encode(&id)
            )
        );
    }

    #[test]
    fn task_options_to_json_placement_group_without_bundle_index() {
        // 两个构造入口的默认 bundle_index 都是 -1，未显式指定时照它输出。
        let id = vec![0xffu8; 4];
        let opts = TaskOptions::new().placement_group(id.clone(), -1);
        assert_eq!(
            opts.to_json(),
            format!(
                "{{\"placement_group_id\":\"{}\",\"bundle_index\":-1}}",
                hex_encode(&id)
            )
        );
    }

    #[test]
    fn task_options_default_carries_bundle_index_minus_one() {
        assert_eq!(TaskOptions::default().bundle_index, -1);
        assert_eq!(TaskOptions::new().bundle_index, -1);
        // 结构体更新语法不留缝：只给 group 时 bundle_index 也是 -1。
        let id = vec![0x07u8; 18];
        let opts = TaskOptions {
            placement_group_id: id.clone(),
            ..Default::default()
        };
        assert_eq!(opts.bundle_index, -1);
        assert_eq!(
            opts.to_json(),
            format!(
                "{{\"placement_group_id\":\"{}\",\"bundle_index\":-1}}",
                hex_encode(&id)
            )
        );
    }

    #[test]
    fn task_options_to_json_runtime_env_is_a_string_value() {
        let opts = TaskOptions::new().runtime_env(r#"{"env_vars":{"FOO":"bar"}}"#);
        assert_eq!(
            opts.to_json(),
            r#"{"runtime_env":"{\"env_vars\":{\"FOO\":\"bar\"}}"}"#
        );
    }

    #[test]
    fn task_options_to_json_escapes_runtime_env() {
        // 环境变量值里的引号、反斜杠与换行必须按 JSON 字符串转义，而不是把内容
        // 原样嵌进外层文档。
        let env = "line1\n\"q\" \\ end";
        let opts = TaskOptions::new().runtime_env(env);
        assert_eq!(
            opts.to_json(),
            "{\"runtime_env\":\"line1\\n\\\"q\\\" \\\\ end\"}"
        );
    }

    #[test]
    fn task_options_to_json_runtime_env_and_resources_without_a_group() {
        let opts = TaskOptions::new()
            .resource("CPU", 1.0)
            .runtime_env(r#"{"env_vars":{"FOO":"bar"}}"#);
        assert_eq!(
            opts.to_json(),
            r#"{"resources":{"CPU":1},"runtime_env":"{\"env_vars\":{\"FOO\":\"bar\"}}"}"#
        );
    }

    #[test]
    fn task_options_to_json_empty_strings_clear_set_fields() {
        let opts = TaskOptions::new().name("x").name("");
        assert_eq!(opts.to_json(), "");
        let opts = TaskOptions::new()
            .runtime_env(r#"{"env_vars":{"FOO":"bar"}}"#)
            .runtime_env("");
        assert_eq!(opts.to_json(), "");
    }

    #[test]
    fn task_options_to_json_keeps_runtime_env_inside_its_string() {
        // 注入串只能留在 runtime_env 的字符串值里，外层不会多出第二个 name 键。
        let opts = TaskOptions::new()
            .name("intended")
            .runtime_env(r#"{"env_vars":{}},"name":"hijack""#);
        assert_eq!(
            opts.to_json(),
            "{\"name\":\"intended\",\"runtime_env\":\"{\\\"env_vars\\\":{}},\\\"name\\\":\\\"hijack\\\"\"}"
        );
    }

    #[test]
    fn task_options_standalone_bundle_index_is_rejected() {
        let opts = TaskOptions {
            bundle_index: 0,
            ..Default::default()
        };
        match check_task_options(&opts) {
            Err(RayError::Ffi(msg)) => assert!(
                msg.contains("bundle_index") && msg.contains("placement_group_id"),
                "错误文本没有指出缺 placement_group_id: {}",
                msg
            ),
            Err(other) => panic!("孤立 bundle_index 返回了别的错误变体: {}", other),
            Ok(()) => panic!("孤立 bundle_index 通过了校验，字段会被静默丢掉"),
        }
    }

    #[test]
    fn task_options_default_bundle_index_without_group_is_accepted() {
        assert!(check_task_options(&TaskOptions::default()).is_ok());
        assert!(check_task_options(&TaskOptions::new()).is_ok());
    }

    #[test]
    fn task_options_bundle_index_with_group_is_accepted() {
        let opts = TaskOptions::new().placement_group(vec![0x01; 18], 0);
        assert!(check_task_options(&opts).is_ok());
        let opts = TaskOptions::new().placement_group(vec![0x01; 18], -1);
        assert!(check_task_options(&opts).is_ok());
    }

    #[test]
    fn task_options_to_json_combined_fields() {
        let id = vec![0x01, 0x02];
        let opts = TaskOptions::new()
            .name("combined")
            .resource("CPU", 2.0)
            .placement_group(id.clone(), 0)
            .runtime_env(r#"{"pip":["numpy"]}"#);
        assert_eq!(
            opts.to_json(),
            format!(
                "{{\"name\":\"combined\",\"resources\":{{\"CPU\":2}},\
                 \"placement_group_id\":\"{}\",\"bundle_index\":0,\
                 \"runtime_env\":\"{{\\\"pip\\\":[\\\"numpy\\\"]}}\"}}",
                hex_encode(&id)
            )
        );
    }

    #[test]
    fn task_options_to_json_escapes_name() {
        let opts = TaskOptions::new().name("quote\"back\\slash\n");
        assert_eq!(opts.to_json(), "{\"name\":\"quote\\\"back\\\\slash\\n\"}");
    }

    // ── ActorOptions ─────────────────────────────────────

    #[test]
    fn actor_options_default_carries_bundle_index_minus_one() {
        assert_eq!(ActorOptions::default().bundle_index, -1);
        assert_eq!(ActorOptions::new().bundle_index, -1);
        // max_concurrency 默认 1：派生实现给 0。0 在 2.51.1 里等价于 1，靠的是
        // NeedDefaultExecutor 在 0 时提前返回、队列就地串行执行；SDK 自己的
        // RAY_CHECK(max_concurrency > 0) 说明它不是受支持的并发值（#29）。
        assert_eq!(ActorOptions::default().max_concurrency, 1);
        assert_eq!(ActorOptions::new().max_concurrency, 1);
        // 结构体更新语法不留缝：只给 group 时 bundle_index 也是 -1。
        let opts = ActorOptions {
            placement_group_id: vec![0x07u8; 18],
            ..Default::default()
        };
        assert_eq!(opts.bundle_index, -1);
    }

    #[test]
    fn actor_options_standalone_bundle_index_is_rejected() {
        let opts = ActorOptions {
            bundle_index: 2,
            ..Default::default()
        };
        match check_actor_options(&opts) {
            Err(RayError::Ffi(msg)) => assert!(
                msg.contains("bundle_index")
                    && msg.contains("placement_group_id")
                    && msg.contains('2'),
                "错误文本没有指出字段与实际值: {}",
                msg
            ),
            Err(other) => panic!("孤立 bundle_index 返回了别的错误变体: {}", other),
            Ok(()) => panic!("孤立 bundle_index 通过了校验，字段会被静默丢掉"),
        }
    }

    #[test]
    fn actor_options_default_bundle_index_without_group_is_accepted() {
        assert!(check_actor_options(&ActorOptions::default()).is_ok());
        assert!(check_actor_options(&ActorOptions::new()).is_ok());
    }

    #[test]
    fn actor_options_bundle_index_with_group_is_accepted() {
        for bundle_index in [-1, 0, 2] {
            let opts = ActorOptions::new().placement_group(vec![0x01; 18], bundle_index);
            assert!(
                check_actor_options(&opts).is_ok(),
                "组 + bundle_index {} 被拒了",
                bundle_index
            );
        }
    }

    #[test]
    fn actor_options_to_json_empty_is_empty_string() {
        assert_eq!(ActorOptions::new().to_json(), "");
        assert_eq!(ActorOptions::default().to_json(), "");
    }

    #[test]
    fn actor_options_to_json_name_only() {
        let opts = ActorOptions::new().name("my_actor");
        assert_eq!(opts.to_json(), r#"{"name":"my_actor"}"#);
    }

    #[test]
    fn actor_options_to_json_placement_group_with_bundle_index() {
        let id = vec![0x0a, 0x1b, 0x2c];
        let opts = ActorOptions::new().placement_group(id.clone(), 2);
        assert_eq!(
            opts.to_json(),
            format!(
                "{{\"placement_group_id\":\"{}\",\"bundle_index\":2}}",
                hex_encode(&id)
            )
        );
    }

    #[test]
    fn actor_options_to_json_placement_group_with_default_bundle_index() {
        // 默认 bundle_index 是 -1，未显式指定时照它输出：两个键都在。
        let id = vec![0xffu8; 18];
        let opts = ActorOptions::new().placement_group(id.clone(), -1);
        assert_eq!(
            opts.to_json(),
            format!(
                "{{\"placement_group_id\":\"{}\",\"bundle_index\":-1}}",
                hex_encode(&id)
            )
        );
    }

    #[test]
    fn actor_options_to_json_skips_fields_at_their_defaults() {
        // max_restarts 默认 0、max_concurrency 默认 1，与默认值相同时不出现。
        let opts = ActorOptions::new().max_restarts(0).max_concurrency(1);
        assert_eq!(opts.to_json(), "");
        let opts = ActorOptions::new().max_restarts(3).max_concurrency(10);
        assert_eq!(opts.to_json(), r#"{"max_restarts":3,"max_concurrency":10}"#);
    }

    #[test]
    fn actor_options_to_json_runtime_env_is_a_string_value() {
        let opts = ActorOptions::new().runtime_env(r#"{"env_vars":{"FOO":"bar"}}"#);
        assert_eq!(
            opts.to_json(),
            r#"{"runtime_env":"{\"env_vars\":{\"FOO\":\"bar\"}}"}"#
        );
        // 注入串只能留在 runtime_env 的字符串值里，外层不会多出第二个 name 键。
        let opts = ActorOptions::new()
            .name("intended")
            .runtime_env(r#"{"env_vars":{}},"name":"hijack""#);
        assert_eq!(
            opts.to_json(),
            "{\"name\":\"intended\",\"runtime_env\":\"{\\\"env_vars\\\":{}},\\\"name\\\":\\\"hijack\\\"\"}"
        );
    }

    #[test]
    fn actor_options_runtime_env_builder_sets_the_field() {
        let opts = ActorOptions::new().runtime_env(r#"{"pip":["requests"]}"#);
        assert_eq!(opts.runtime_env, r#"{"pip":["requests"]}"#);
        assert_eq!(
            opts.to_json(),
            "{\"runtime_env\":\"{\\\"pip\\\":[\\\"requests\\\"]}\"}"
        );
        // 空串表示没有 runtime env：这个键不出现，整份 options 也就为空。
        assert_eq!(ActorOptions::new().runtime_env("").to_json(), "");
        assert_eq!(ActorOptions::default().to_json(), "");
    }

    // ── placement group 查询结果的解码 ───────────────────

    /// 构造一个与 C 侧 `pack_placement_group` 同形的 msgpack 组：
    /// [id(bin), name(str), state(int), strategy(int), is_detached(bool|nil)]。
    fn group_value(
        id: &[u8],
        name: &str,
        state: i64,
        strategy: i64,
        is_detached: Option<bool>,
    ) -> rmpv::Value {
        let detached_val = match is_detached {
            Some(b) => rmpv::Value::Boolean(b),
            None => rmpv::Value::Nil,
        };
        rmpv::Value::Array(vec![
            rmpv::Value::Binary(id.to_vec()),
            rmpv::Value::String(name.into()),
            rmpv::Value::Integer(state.into()),
            rmpv::Value::Integer(strategy.into()),
            detached_val,
        ])
    }

    fn decode(groups: Vec<rmpv::Value>) -> Result<Vec<PlacementGroupInfo>, RayError> {
        let bytes = crate::serialize::serialize(&rmpv::Value::Array(groups))?;
        decode_placement_groups(&bytes)
    }

    #[test]
    fn decode_placement_groups_reads_every_field() {
        let first_id = vec![0x01u8; 18];
        let second_id: Vec<u8> = (0..18u8).collect();
        let third_id = vec![0x03u8; 18];
        let groups = decode(vec![
            group_value(&first_id, "named", 2, 3, Some(true)),
            group_value(&second_id, "", 0, 0, Some(false)),
            group_value(&third_id, "official", 2, 0, None),
        ])
        .expect("三个组的数组");
        assert_eq!(groups.len(), 3);
        assert_eq!(
            groups[0],
            PlacementGroupInfo {
                id: first_id,
                name: "named".to_string(),
                state: 2,
                strategy: 3,
                is_detached: Some(true),
            }
        );
        // 建组时没给名字就是空串，与 C 侧的 pack_str(0) 对应。
        assert_eq!(
            groups[1],
            PlacementGroupInfo {
                id: second_id,
                name: String::new(),
                state: 0,
                strategy: 0,
                is_detached: Some(false),
            }
        );
        assert_eq!(
            groups[2],
            PlacementGroupInfo {
                id: third_id,
                name: "official".to_string(),
                state: 2,
                strategy: 0,
                is_detached: None,
            }
        );
    }

    #[test]
    fn decode_placement_groups_keeps_negative_state() {
        // UNRECOGNIZED 是 -1，不能当成解码失败。
        let groups = decode(vec![group_value(&[0x02u8; 18], "x", -1, -1, None)]).expect("一个组");
        assert_eq!((groups[0].state, groups[0].strategy, groups[0].is_detached), (-1, -1, None));
    }

    #[test]
    fn decode_placement_groups_rejects_a_short_array() {
        let value = rmpv::Value::Array(vec![
            rmpv::Value::Binary(vec![0u8; 18]),
            rmpv::Value::String("x".into()),
            rmpv::Value::Integer(2.into()),
            rmpv::Value::Integer(0.into()),
        ]);
        match decode(vec![value]) {
            Err(RayError::Serialization(message)) => assert!(
                message.contains("5 fields"),
                "错误文本没有指出字段数: {}",
                message
            ),
            other => panic!("四字段的组返回了 {:?}", other),
        }
    }

    #[test]
    fn decode_placement_groups_rejects_a_textual_id() {
        let mut value = group_value(&[0u8; 18], "x", 2, 0, Some(false));
        if let rmpv::Value::Array(fields) = &mut value {
            fields[0] = rmpv::Value::String("not a bin".into());
        }
        match decode(vec![value]) {
            Err(RayError::Serialization(message)) => assert!(
                message.contains("bin"),
                "错误文本没有指出 id 的 msgpack 类型: {}",
                message
            ),
            other => panic!("文本 id 的组返回了 {:?}", other),
        }
    }

    #[test]
    fn decode_placement_groups_rejects_non_bool_is_detached() {
        let mut value = group_value(&[0u8; 18], "x", 2, 0, Some(false));
        if let rmpv::Value::Array(fields) = &mut value {
            fields[4] = rmpv::Value::Integer(1.into());
        }
        match decode(vec![value]) {
            Err(RayError::Serialization(message)) => assert!(
                message.contains("is_detached"),
                "错误文本没有指出 is_detached 字段: {}",
                message
            ),
            other => panic!("整数 is_detached 返回了 {:?}", other),
        }
    }

    #[test]
    fn node_affinity_options_json_and_validation() {
        let valid_node_id = "0123456789abcdef0123456789abcdef0123456789abcdef01234567";
        let task_opts = TaskOptions::new().node_affinity(valid_node_id, true);
        assert_eq!(
            task_opts.to_json(),
            format!(
                "{{\"node_affinity\":{{\"node_id\":\"{valid_node_id}\",\"soft\":true}}}}"
            )
        );
        let actor_opts = ActorOptions::new().node_affinity(valid_node_id, false);
        assert_eq!(
            actor_opts.to_json(),
            format!(
                "{{\"node_affinity\":{{\"node_id\":\"{valid_node_id}\",\"soft\":false}}}}"
            )
        );

        // 根据当前构建 SDK 轨道校验：补丁 SDK 通过，官方 SDK 返回 Unsupported。
        if rayrust_sys::BUILD_RAY_CPP_PATCH_REV >= 4 {
            assert!(check_task_options(&task_opts).is_ok());
            assert!(check_actor_options(&actor_opts).is_ok());
        } else {
            assert!(matches!(
                check_task_options(&task_opts),
                Err(RayError::Unsupported(_))
            ));
            assert!(matches!(
                check_actor_options(&actor_opts),
                Err(RayError::Unsupported(_))
            ));
        }

        // 非法 node_id（长度不符、非 hex、全 0xff nil、互斥 placement_group_id）在双轨均报 Ffi。
        for bad_id in [
            "",
            "1234",
            "g123456789abcdef0123456789abcdef0123456789abcdef01234567",
            "ffffffffffffffffffffffffffffffffffffffffffffffffffffffff",
            "FFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFF",
        ] {
            let t = TaskOptions::new().node_affinity(bad_id, false);
            assert!(
                matches!(check_task_options(&t), Err(RayError::Ffi(_))),
                "bad node_id {bad_id:?} should return RayError::Ffi"
            );
            let a = ActorOptions::new().node_affinity(bad_id, true);
            assert!(
                matches!(check_actor_options(&a), Err(RayError::Ffi(_))),
                "bad actor node_id {bad_id:?} should return RayError::Ffi"
            );
        }

        // 同时指定 placement_group 与 node_affinity 互斥报错。
        let both_task = TaskOptions::new()
            .placement_group(vec![0x01u8; 18], 0)
            .node_affinity(valid_node_id, false);
        assert!(matches!(
            check_task_options(&both_task),
            Err(RayError::Ffi(ref m)) if m.contains("cannot specify both")
        ));
        let both_actor = ActorOptions::new()
            .placement_group(vec![0x01u8; 18], 0)
            .node_affinity(valid_node_id, true);
        assert!(matches!(
            check_actor_options(&both_actor),
            Err(RayError::Ffi(ref m)) if m.contains("cannot specify both")
        ));
    }

    #[test]
    fn decode_placement_groups_rejects_a_state_outside_i32() {
        let value = group_value(&[0u8; 18], "x", i64::from(i32::MAX) + 1, 0, Some(false));
        match decode(vec![value]) {
            Err(RayError::Serialization(message)) => assert!(
                message.contains("does not fit in i32"),
                "错误文本没有指出溢出: {}",
                message
            ),
            other => panic!("state 溢出的组返回了 {:?}", other),
        }
    }

    #[test]
    fn decode_placement_groups_rejects_a_non_array_payload() {
        let bytes = crate::serialize::serialize(&rmpv::Value::Nil).unwrap();
        match decode_placement_groups(&bytes) {
            Err(RayError::Serialization(message)) => assert!(
                message.contains("msgpack array"),
                "错误文本没有指出载荷形状: {}",
                message
            ),
            other => panic!("非数组载荷返回了 {:?}", other),
        }
    }

    #[test]
    fn unwrap_single_group_reports_a_missing_group() {
        let key = vec![0x0au8; 18];
        match unwrap_single_group(Vec::new(), || {
            format!("placement group not found for id {}", hex_encode(&key))
        }) {
            Err(RayError::Ffi(message)) => assert!(
                message.contains(&hex_encode(&key)),
                "错误文本没有带上查询键: {}",
                message
            ),
            other => panic!("空数组返回了 {:?}", other),
        }
        let two = decode(vec![
            group_value(&[0u8; 18], "a", 2, 0, Some(false)),
            group_value(&[1u8; 18], "b", 2, 0, Some(true)),
        ])
        .expect("两个组");
        match unwrap_single_group(two, || "not found".to_string()) {
            Err(RayError::Serialization(message)) => assert!(
                message.contains("2 groups"),
                "错误文本没有指出组数: {}",
                message
            ),
            other => panic!("两个组返回了 {:?}", other),
        }
    }

    #[test]
    fn check_placement_group_id_only_accepts_18_bytes() {
        assert!(check_placement_group_id(&[0u8; 18]).is_ok());
        for len in [0usize, 1, 17, 19, 28] {
            match check_placement_group_id(&vec![0u8; len]) {
                Err(RayError::Ffi(message)) => assert!(
                    message.contains("18 bytes") && message.contains(&len.to_string()),
                    "{} 字节的长度错误文本不对: {}",
                    len,
                    message
                ),
                other => panic!("{} 字节的 id 返回了 {:?}", len, other),
            }
        }
    }

    #[test]
    fn placement_group_remove_rejects_a_wrong_width_before_the_ffi_boundary() {
        for len in [0usize, 3, 17, 19] {
            match placement_group_remove_inner(&vec![0u8; len]) {
                // 这条文本来自 crate 内侧的检查，没有入口名前缀；进了 FFI 会拿到
                // C 入口的 `ray_placement_group_remove: ...`。
                Err(RayError::Ffi(message)) => assert_eq!(
                    message,
                    format!("placement group id must be 18 bytes, got {} bytes", len),
                    "{} 字节的 remove 错误文本不对",
                    len
                ),
                other => panic!("{} 字节的 id 返回了 {:?}", len, other),
            }
        }
    }

    #[test]
    fn placement_group_remove_reports_the_c_entry_error() {
        // 单元测试进程不 connect，所以进程里没有 Ray runtime：C 入口的
        // `process_runtime()` 交回空指针时返回 -1，错误经 Result 报出来，消息由 C 侧写入。
        assert!(
            !unsafe { rayrust_sys::ray_is_initialized() },
            "这个测试要求进程里没有 Ray runtime"
        );
        match placement_group_remove_inner(&[0u8; 18]) {
            Err(RayError::Ffi(message)) => assert!(
                message.contains("ray_placement_group_remove")
                    && message.contains("Ray runtime is not initialized"),
                "错误文本没有带上入口名与原因: {}",
                message
            ),
            other => panic!("没有 runtime 时返回了 {:?}", other),
        }
    }

    /// 手工拼 28 字节的 id 直接调 C 入口。这些用例不 connect，进程里没有 runtime，
    /// 所以只要前面几条参数检查放过去，错误就一定是 runtime 判空那条。
    fn wait_with_hand_built_ids(ids: &[[u8; 28]], num_objects: usize) -> String {
        let bytes: Vec<rayrust_sys::RayBytes> = ids
            .iter()
            .map(|id| rayrust_sys::RayBytes {
                data: id.as_ptr() as *const std::os::raw::c_char,
                len: id.len(),
            })
            .collect();
        rayrust_sys::clear_error();
        let result = unsafe { rayrust_sys::ray_wait(bytes.as_ptr(), bytes.len(), num_objects, 20) };
        assert!(
            result.is_null(),
            "{} 个 id、num_objects = {} 时 ray_wait 没有返回空指针",
            ids.len(),
            num_objects
        );
        rayrust_sys::last_error().expect("C 入口没有记录错误")
    }

    #[test]
    fn wait_rejects_a_count_above_the_id_count() {
        assert!(
            !unsafe { rayrust_sys::ray_is_initialized() },
            "这个测试要求进程里没有 Ray runtime"
        );
        let message = wait_with_hand_built_ids(&[[0x11u8; 28]], 2);
        assert!(
            message
                .contains("Number of objects to wait for must be between 1 and the number of ids."),
            "错误文本不是数量那一句: {}",
            message
        );
    }

    #[test]
    fn wait_rejects_a_zero_count() {
        let message = wait_with_hand_built_ids(&[[0x12u8; 28]], 0);
        assert!(
            message
                .contains("Number of objects to wait for must be between 1 and the number of ids."),
            "错误文本不是数量那一句: {}",
            message
        );
    }

    #[test]
    fn wait_rejects_duplicate_ids() {
        let id = [0x13u8; 28];
        let message = wait_with_hand_built_ids(&[id, id], 2);
        assert!(
            message.contains("Duplicate object IDs not supported in wait."),
            "错误文本不是重复 id 那一句: {}",
            message
        );
    }

    #[test]
    fn wait_lets_a_valid_count_and_distinct_ids_through_to_the_runtime_check() {
        // 对照：参数合法时前面几条不拦，错误来自 runtime 判空。
        assert!(
            !unsafe { rayrust_sys::ray_is_initialized() },
            "这个测试要求进程里没有 Ray runtime"
        );
        let message = wait_with_hand_built_ids(&[[0x14u8; 28], [0x15u8; 28]], 2);
        assert!(
            message.contains("Ray runtime is not initialized"),
            "参数合法时错误不是 runtime 判空那条: {}",
            message
        );
    }

    /// 直调 C 入口提交一个地址，其余字段全不传。被拒的调用在进 SDK 之前就返回，
    /// 进程里不会建出运行时。
    fn ray_init_with_address(address: &str, local_mode: bool) -> i32 {
        let address_c =
            std::ffi::CString::new(address).expect("test address contains no interior NUL");
        rayrust_sys::clear_error();
        unsafe {
            rayrust_sys::ray_init(
                address_c.as_ptr(),
                local_mode as i32,
                std::ptr::null(),
                std::ptr::null(),
                std::ptr::null(),
                std::ptr::null(),
                0,
                std::ptr::null(),
            )
        }
    }

    /// 集群模式下不合规的地址在进 SDK 之前被拒：返回 -1，消息点名 `address` 与该形态的
    /// 判别子串。这些形状在上游的结局不同：`ParseAddress` 解析不出来的停在
    /// `config_internal.cc:255`，端口为空或不是十进制数字的停在 `:261`，端口超出 65535
    /// 或带尾缀被 `from_chars` 截断的约 35 秒后停在 `process_helper.cc:110`，负端口停在
    /// `util.cc:42`，空 host 让上游把 bootstrap 地址当成没设置、转头去起 head 节点。
    #[test]
    fn ray_init_rejects_an_address_that_is_not_host_port() {
        assert!(
            !unsafe { rayrust_sys::ray_is_initialized() },
            "这个测试要求进程里没有 Ray runtime"
        );
        let cases: &[(&str, &str)] = &[
            ("local", "no ':' separator"),
            ("127.0.0.1", "no ':' separator"),
            ("::1", "an IPv6 host must be bracketed"),
            ("[::1", "an IPv6 host must be bracketed"),
            ("[::1]", "an IPv6 host must be bracketed"),
            ("[::1]junk:6379", "an IPv6 host must be bracketed"),
            (":6399", "the host is empty"),
            ("127.0.0.1:", "the port is empty"),
            ("127.0.0.1:abc", "the port must be decimal digits"),
            ("127.0.0.1:-1", "the port must be decimal digits"),
            ("127.0.0.1:+6379", "the port must be decimal digits"),
            ("127.0.0.1:6399abc", "the port must be decimal digits"),
            ("127.0.0.1:  6399", "the port must be decimal digits"),
            ("127.0.0.1:65536", "the port must be 0..=65535"),
            ("127.0.0.1:65536000", "the port must be 0..=65535"),
        ];
        for (address, sentence) in cases {
            let ret = ray_init_with_address(address, false);
            assert_eq!(ret, -1, "集群模式下的地址 {:?} 没有被拒", address);
            let message = rayrust_sys::last_error().expect("C 入口没有记录错误");
            assert!(
                message.contains("address \""),
                "地址 {:?} 的错误消息没有点名 address: {}",
                address,
                message
            );
            assert!(
                message.contains(sentence),
                "地址 {:?} 的错误消息不是那一句: {}",
                address,
                message
            );
        }
        assert!(
            !unsafe { rayrust_sys::ray_is_initialized() },
            "被拒的调用建出了运行时"
        );
    }

    #[test]
    fn config_mismatch_message_truncates_large_runtime_env_and_code_search_path() {
        let big_env = format!("{{\"k\":\"{}\"}}", "x".repeat(4096));
        let big_paths: Vec<String> = (0..64).map(|i| format!("/opt/ray/worker_{i:04}.so")).collect();
        let live = RayConfig::new("127.0.0.1:6379")
            .runtime_env(&big_env)
            .code_search_path(big_paths.clone());
        let requested = RayConfig::new("127.0.0.1:6379")
            .runtime_env("{}")
            .code_search_path(vec!["/opt/other.so".to_string()]);
        let msg = config_mismatch_message(&live, &requested);
        assert!(msg.contains("runtime_env:"), "got: {msg}");
        assert!(msg.contains("code_search_path:"), "got: {msg}");
        assert!(msg.contains("bytes total)"), "got: {msg}");
        assert!(msg.len() < 1024, "message should be bounded, got len={}", msg.len());
    }

    /// 空函数名在裸 C 入口被拒绝，进程里没有运行时也能验证：参数检查排在取运行时之前；
    /// 含内部 NUL 的函数名在 Rust FFI 边界被拒绝并点名 `func_name` 与字节下标。
    #[test]
    fn actor_create_rejects_an_empty_function_name() {
        assert!(
            !unsafe { rayrust_sys::ray_is_initialized() },
            "这个测试要求进程里没有 Ray runtime"
        );
        let empty = std::ffi::CString::new("").unwrap();
        let bytes = unsafe {
            rayrust_sys::ray_actor_create_with_options(
                empty.as_ptr(),
                std::ptr::null(),
                0,
                std::ptr::null(),
            )
        };
        assert!(
            bytes.data.is_null(),
            "空函数名被接受了（返回 {:#p}）",
            bytes.data
        );
        let message = rayrust_sys::last_error().expect("C 入口没有记录错误");
        assert!(
            message.contains("the function name is empty"),
            "空串的错误消息里没有空函数名说明: {}",
            message
        );

        match actor_create_with_options_inner("", &[], &ActorOptions::new()) {
            Err(RayError::Ffi(msg)) => assert!(
                msg.contains("the function name is empty"),
                "Rust 入口空函数名错误消息不符: {}",
                msg
            ),
            other => panic!("Rust 入口空函数名返回了 {:?}", other),
        }

        match actor_create_with_options_inner("a\0b", &[], &ActorOptions::new()) {
            Err(RayError::Ffi(msg)) => {
                assert!(
                    msg.contains("ray_actor_create_with_options: func_name")
                        && msg.contains("interior NUL byte at byte 1"),
                    "含内部 NUL 的 func_name 错误消息不符: {}",
                    msg
                );
            }
            other => panic!("含内部 NUL 的 func_name 返回了 {:?}", other),
        }

        assert!(
            !unsafe { rayrust_sys::ray_is_initialized() },
            "被拒绝之后创建了运行时"
        );
    }

    /// 非空函数名不被这条检查拦住：守卫排在运行时检查之前，所以这里停在「运行时没有
    /// 初始化」那一条。
    #[test]
    fn actor_create_lets_a_non_empty_function_name_through_to_the_runtime_check() {
        assert!(
            !unsafe { rayrust_sys::ray_is_initialized() },
            "这个测试要求进程里没有 Ray runtime"
        );
        let name = std::ffi::CString::new("no_such_function").unwrap();
        let bytes = unsafe {
            rayrust_sys::ray_actor_create_with_options(
                name.as_ptr(),
                std::ptr::null(),
                0,
                std::ptr::null(),
            )
        };
        assert!(bytes.data.is_null(), "没有运行时却交回了 id");
        let message = rayrust_sys::last_error().expect("C 入口没有记录错误");
        assert!(
            message.contains("Ray runtime is not initialized"),
            "非空函数名没有走到运行时检查: {}",
            message
        );
    }

    /// 空 module 名与空 class 名在裸 C 入口被拒绝，两条名字检查都排在取运行时之前；
    /// 含内部 NUL 的 module 名与 class 名在 Rust FFI 边界被拒绝并分别点名 `module` 与 `class`。
    #[test]
    fn actor_create_python_rejects_an_empty_module_or_class_name() {
        assert!(
            !unsafe { rayrust_sys::ray_is_initialized() },
            "这个测试要求进程里没有 Ray runtime"
        );
        let c_cases: [(&str, &str, &str, &str); 3] = [
            ("", "Counter", "the module name is empty", "空 module 名"),
            (
                "",
                "",
                "the module name is empty",
                "两个都空（module 先报）",
            ),
            ("rayrust_test", "", "the class name is empty", "空 class 名"),
        ];
        for (module, class, needle, label) in c_cases {
            let module_c = std::ffi::CString::new(module).unwrap();
            let class_c = std::ffi::CString::new(class).unwrap();
            let bytes = unsafe {
                rayrust_sys::ray_actor_create_python_with_options(
                    module_c.as_ptr(),
                    class_c.as_ptr(),
                    std::ptr::null(),
                    0,
                    std::ptr::null(),
                )
            };
            assert!(
                bytes.data.is_null(),
                "{} 被接受了（返回 {:#p}）",
                label,
                bytes.data
            );
            let message = rayrust_sys::last_error().expect("C 入口没有记录错误");
            assert!(
                message.contains(needle),
                "{} 的错误消息未包含 {:?}: {}",
                label,
                needle,
                message
            );
        }

        let nul_cases: [(&str, &str, &str, &str); 3] = [
            (
                "a\0b",
                "Counter",
                "ray_actor_create_python_with_options: module contains an interior NUL byte at byte 1",
                "含内部 NUL 的 module 名",
            ),
            (
                "rayrust_test",
                "a\0b",
                "ray_actor_create_python_with_options: class contains an interior NUL byte at byte 1",
                "含内部 NUL 的 class 名",
            ),
            (
                "a\0b",
                "c\0d",
                "ray_actor_create_python_with_options: module contains an interior NUL byte at byte 1",
                "module 与 class 均含内部 NUL（module 先报）",
            ),
        ];
        for (module, class, needle, label) in nul_cases {
            match actor_create_python_with_options_inner(module, class, &[], &ActorOptions::new()) {
                Err(RayError::Ffi(msg)) => assert!(
                    msg.contains(needle),
                    "{} 错误消息未包含 {:?}: {}",
                    label,
                    needle,
                    msg
                ),
                other => panic!("{} 返回了 {:?}", label, other),
            }
        }

        assert!(
            !unsafe { rayrust_sys::ray_is_initialized() },
            "被拒绝之后创建了运行时"
        );
    }

    /// 合法名字不被这两条检查拦住：守卫排在运行时检查之前，所以这里停在「运行时没有
    /// 初始化」那一条。
    #[test]
    fn actor_create_python_lets_valid_names_through_to_the_runtime_check() {
        assert!(
            !unsafe { rayrust_sys::ray_is_initialized() },
            "这个测试要求进程里没有 Ray runtime"
        );
        let module = std::ffi::CString::new("rayrust_test").unwrap();
        let class = std::ffi::CString::new("Counter").unwrap();
        let bytes = unsafe {
            rayrust_sys::ray_actor_create_python_with_options(
                module.as_ptr(),
                class.as_ptr(),
                std::ptr::null(),
                0,
                std::ptr::null(),
            )
        };
        assert!(bytes.data.is_null(), "没有运行时却交回了 id");
        let message = rayrust_sys::last_error().expect("C 入口没有记录错误");
        assert!(
            message.contains("Ray runtime is not initialized"),
            "合法名字没有走到运行时检查: {}",
            message
        );
    }

    /// 空方法名在裸 C 入口被拒绝，id 宽度检查排在方法名前面；含内部 NUL 的方法名在
    /// Rust FFI 边界被拒绝并点名 `method_name` 与字节下标。
    #[test]
    fn actor_call_python_rejects_an_empty_method_name() {
            with_registry_epoch(|| {
        assert!(
            !unsafe { rayrust_sys::ray_is_initialized() },
            "这个测试要求进程里没有 Ray runtime"
        );
        let full_id = [0x28u8; 16];
        let short_id = [0u8; 15];
        let cases: [(&[u8], &str, &str, &str); 2] = [
            (&full_id, "", "the method name is empty", "空方法名"),
            (
                &short_id,
                "",
                "actor id must be 16 bytes",
                "15 字节 id + 空方法名",
            ),
        ];
        for (id, method_name, needle, label) in cases {
            let method_c = std::ffi::CString::new(method_name).unwrap();
            let bytes = unsafe {
                rayrust_sys::ray_actor_call_python(
                    id.as_ptr() as *const std::os::raw::c_char,
                    id.len(),
                    method_c.as_ptr(),
                    std::ptr::null(),
                    0,
                    std::ptr::null(),
                    0,
                )
            };
            assert!(
                bytes.data.is_null(),
                "{} 被接受了（返回 {:#p}）",
                label,
                bytes.data
            );
            let message = rayrust_sys::last_error().expect("C 入口没有记录错误");
            assert!(
                message.contains(needle),
                "{} 的错误消息未包含 {:?}: {}",
                label,
                needle,
                message
            );
        }

        actor_registry::record(
            &full_id,
            ActorLanguage::Python,
            actor_registry::CreationDescriptor::Python,
        );
        match actor_call_python_inner(&full_id, "in\0crement", &[], &[]) {
            Err(RayError::Ffi(msg)) => assert!(
                msg.contains("ray_actor_call_python: method_name")
                    && msg.contains("interior NUL byte at byte 2"),
                "含内部 NUL 的 method_name 错误消息不符: {}",
                msg
            ),
            other => panic!("含内部 NUL 的 method_name 返回了 {:?}", other),
        }

        assert!(
            !unsafe { rayrust_sys::ray_is_initialized() },
            "被拒绝之后创建了运行时"
        );
                })
    }

    /// 非空方法名不被这两条检查拦住：守卫排在取运行时之前，所以这里停在「运行时没有
    /// 初始化」那一条。
    #[test]
    fn actor_call_python_lets_a_non_empty_method_name_through_to_the_runtime_check() {
        assert!(
            !unsafe { rayrust_sys::ray_is_initialized() },
            "这个测试要求进程里没有 Ray runtime"
        );
        let id = [0u8; 16];
        let method_c = std::ffi::CString::new("get").unwrap();
        let bytes = unsafe {
            rayrust_sys::ray_actor_call_python(
                id.as_ptr() as *const std::os::raw::c_char,
                id.len(),
                method_c.as_ptr(),
                std::ptr::null(),
                0,
                std::ptr::null(),
                0,
            )
        };
        assert!(bytes.data.is_null(), "没有运行时却交回了调用结果");
        let message = rayrust_sys::last_error().expect("C 入口没有记录错误");
        assert!(
            message.contains("Ray runtime is not initialized"),
            "非空方法名没有走到运行时检查: {}",
            message
        );
    }

    /// 空 module 名在 C 入口被拒绝；含内部 NUL 的 module 名在 Rust FFI 边界被拒绝并点名
    /// `module` 与字节下标。
    #[test]
    fn task_call_python_rejects_an_empty_module_name() {
        assert!(
            !unsafe { rayrust_sys::ray_is_initialized() },
            "这个测试要求进程里没有 Ray runtime"
        );
        match task_call_python_json_inner("", "add", &[], &[], "") {
            Err(RayError::Ffi(message)) => assert!(
                message.contains("the module name is empty"),
                "空 module 名的错误消息里没有 module 名说明: {}",
                message
            ),
            Err(other) => panic!("空 module 名返回了别的错误变体: {}", other),
            Ok(_) => panic!("空 module 名被接受了"),
        }

        match task_call_python_json_inner("a\0b", "add", &[], &[], "") {
            Err(RayError::Ffi(message)) => assert!(
                message.contains("ray_task_call_python: module")
                    && message.contains("interior NUL byte at byte 1"),
                "含内部 NUL 的 module 名错误消息不符: {}",
                message
            ),
            Err(other) => panic!("含内部 NUL 的 module 名返回了别的错误变体: {}", other),
            Ok(_) => panic!("含内部 NUL 的 module 名被接受了"),
        }

        // 两个名字都空时报的是 module 那条：function 空串合法。
        match task_call_python_json_inner("", "", &[], &[], "") {
            Err(RayError::Ffi(message)) => assert!(
                message.contains("the module name is empty"),
                "两个名字都空时没有报 module 名那条: {}",
                message
            ),
            Err(other) => panic!("两个名字都空时返回了别的错误变体: {}", other),
            Ok(_) => panic!("两个名字都空时被接受了"),
        }

        assert!(
            !unsafe { rayrust_sys::ray_is_initialized() },
            "被拒绝之后创建了运行时"
        );
    }

    /// 空 function 名允许穿过名字检查走到运行时判空（加载器将其解析为 module 对象本身，
    /// `function_manager.py:139`）；含内部 NUL 的 function 名在 Rust FFI 边界被拒绝并
    /// 点名 `function` 与字节下标。
    #[test]
    fn task_call_python_lets_an_empty_function_name_through_to_the_runtime_check() {
        assert!(
            !unsafe { rayrust_sys::ray_is_initialized() },
            "这个测试要求进程里没有 Ray runtime"
        );
        match task_call_python_json_inner("rayrust_test", "", &[], &[], "") {
            Err(RayError::Ffi(message)) => assert!(
                message.contains("Ray runtime is not initialized"),
                "空 function 名没有走到运行时检查: {}",
                message
            ),
            Err(other) => panic!("空 function 名返回了别的错误变体: {}", other),
            Ok(_) => panic!("空 function 名在没有运行时的进程里被提交了"),
        }

        match task_call_python_json_inner("rayrust_test", "a\0b", &[], &[], "") {
            Err(RayError::Ffi(message)) => assert!(
                message.contains("ray_task_call_python: function")
                    && message.contains("interior NUL byte at byte 1"),
                "含内部 NUL 的 function 名没有点名字段: {}",
                message
            ),
            Err(other) => panic!("含内部 NUL 的 function 名返回了别的错误变体: {}", other),
            Ok(_) => panic!("含内部 NUL 的 function 名被提交了"),
        }
    }

    /// 非空名字不被前置检查拦住：守卫排在取运行时之前，所以这里停在「运行时没有
    /// 初始化」那一条。只有空白字符的名字不 trim，同样走到运行时检查。
    #[test]
    fn task_call_python_lets_non_empty_names_through_to_the_runtime_check() {
        assert!(
            !unsafe { rayrust_sys::ray_is_initialized() },
            "这个测试要求进程里没有 Ray runtime"
        );
        let cases: [(&str, &str, &str); 2] = [
            ("rayrust_test", "add", "正常的 module 名与 function 名"),
            (" ", "add", "只有空白字符的 module 名 \" \""),
        ];
        for (module, function, label) in cases {
            match task_call_python_json_inner(module, function, &[], &[], "") {
                Err(RayError::Ffi(message)) => assert!(
                    message.contains("Ray runtime is not initialized"),
                    "{} 没有走到运行时检查: {}",
                    label,
                    message
                ),
                Err(other) => panic!("{} 返回了别的错误变体: {}", label, other),
                Ok(_) => panic!("{} 在没有运行时的进程里被提交了", label),
            }
        }
    }

    /// 分配一个供 `CBytesArrayGuard`（内部调 `std::free`）释放的 `RayBytes` 数组。
    fn alloc_batch_array(first: &[u8], second_is_null: bool) -> *mut RayBytes {
        let array = unsafe { libc::malloc(2 * std::mem::size_of::<RayBytes>()) as *mut RayBytes };
        assert!(!array.is_null(), "malloc RayBytes array failed");
        let first_buf = unsafe { libc::malloc(first.len().max(1)) as *mut u8 };
        assert!(!first_buf.is_null(), "malloc element buffer failed");
        unsafe {
            std::ptr::copy_nonoverlapping(first.as_ptr(), first_buf, first.len());
            *array.add(0) = RayBytes {
                data: first_buf as *const std::os::raw::c_char,
                len: first.len(),
            };
            *array.add(1) = if second_is_null {
                RayBytes {
                    data: std::ptr::null(),
                    len: 0,
                }
            } else {
                let second_buf = libc::malloc(first.len().max(1)) as *mut u8;
                assert!(!second_buf.is_null(), "malloc second buffer failed");
                std::ptr::copy_nonoverlapping(first.as_ptr(), second_buf, first.len());
                RayBytes {
                    data: second_buf as *const std::os::raw::c_char,
                    len: first.len(),
                }
            };
        }
        array
    }

    /// 批量取遇到空元素时通过 `ffi_error_detail("ray_get_many", i)` 读取当前线程的错误通道，
    /// 带上下标 `i`、错误类别与通道文本。
    #[test]
    fn batch_null_element_reads_the_error_channel() {
        assert!(
            !unsafe { rayrust_sys::ray_is_initialized() },
            "这个测试要求进程里没有 Ray runtime"
        );
        let refs: [ObjectRef<i32>; 2] = [
            ObjectRef::from(vec![0x31u8; 28]),
            ObjectRef::from(vec![0x32u8; 28]),
        ];
        let encoded = crate::serialize::serialize(&7i32).expect("serialize 7");

        // 对照：两个元素都非空时正常解出两个值。
        let ok_array = alloc_batch_array(&encoded, false);
        let values = decode_batch_array(&refs, ok_array).expect("两个有效元素");
        assert_eq!(values, vec![7, 7]);

        // 触发一次 C 侧错误记录（宽度检查在取运行时之前，写入 RAY_ERROR_KIND_GENERIC 与
        // 消息，进程存活）。
        let short_id = [0u8; 4];
        let _ = unsafe {
            rayrust_sys::ray_get(short_id.as_ptr() as *const std::os::raw::c_char, 0, -1)
        };
        let err_array = alloc_batch_array(&encoded, true);
        match decode_batch_array(&refs, err_array) {
            Err(RayError::Ffi(message)) => assert_eq!(
                message, "ray_get_many (1): object id must be 28 bytes, got 0 bytes",
                "空元素没有读到通道里的消息与下标"
            ),
            other => panic!("第 1 项为空指针时返回了 {:?}", other),
        }

        // 清空通道后，兜底消息仍是带下标的 Ffi 错误。
        rayrust_sys::clear_error();
        let cleared_array = alloc_batch_array(&encoded, true);
        match decode_batch_array(&refs, cleared_array) {
            Err(RayError::Ffi(message)) => assert_eq!(
                message, "ray_get_many (1): unknown FFI error",
                "清空通道后的兜底文本不符"
            ),
            other => panic!("清空通道后第 1 项为空指针返回了 {:?}", other),
        }
    }

    /// `timeout_ms < -1` 在三个 C 入口取运行时之前就被拒：上游
    /// `memory_store.cc:97` 的 `RAY_CHECK(timeout_ms >= 0 || timeout_ms == -1)` 会终止进程。
    #[test]
    fn c_entries_reject_timeout_below_minus_one() {
        assert!(
            !unsafe { rayrust_sys::ray_is_initialized() },
            "这个测试要求进程里没有 Ray runtime"
        );
        let id = [0x31u8; 28];
        let id_ptr = id.as_ptr() as *const std::os::raw::c_char;

        rayrust_sys::clear_error();
        let got = unsafe { rayrust_sys::ray_get(id_ptr, id.len(), -2) };
        assert!(
            got.data.is_null() && got.len == 0,
            "ray_get(timeout_ms = -2) 返回了非空缓冲区"
        );
        assert_eq!(
            rayrust_sys::last_error_kind(),
            rayrust_sys::ErrorKind::Generic,
            "ray_get 的期限拒绝没有写成 RAY_ERROR_KIND_GENERIC"
        );
        let message = rayrust_sys::last_error().unwrap_or_default();
        assert!(
            message.contains("timeout_ms"),
            "ray_get 的期限拒绝消息没有提到 timeout_ms: {:?}",
            message
        );

        let ids = [RayBytes {
            data: id_ptr,
            len: id.len(),
        }];
        rayrust_sys::clear_error();
        let waited = unsafe { rayrust_sys::ray_wait(ids.as_ptr(), 1, 1, -2) };
        assert!(waited.is_null(), "ray_wait(timeout_ms = -2) 返回了非空数组");
        assert_eq!(
            rayrust_sys::last_error_kind(),
            rayrust_sys::ErrorKind::Generic,
            "ray_wait 的期限拒绝没有写成 RAY_ERROR_KIND_GENERIC"
        );
        let message = rayrust_sys::last_error().unwrap_or_default();
        assert!(
            message.contains("timeout_ms"),
            "ray_wait 的期限拒绝消息没有提到 timeout_ms: {:?}",
            message
        );

        rayrust_sys::clear_error();
        let array = unsafe { rayrust_sys::ray_get_many(ids.as_ptr(), 1, -2) };
        assert!(
            array.is_null(),
            "ray_get_many(timeout_ms = -2) 返回了非空数组"
        );
        assert_eq!(
            rayrust_sys::last_error_kind(),
            rayrust_sys::ErrorKind::Generic,
            "ray_get_many 的期限拒绝没有写成 RAY_ERROR_KIND_GENERIC"
        );
        let message = rayrust_sys::last_error().unwrap_or_default();
        assert!(
            message.contains("timeout_ms"),
            "ray_get_many 的期限拒绝消息没有提到 timeout_ms: {:?}",
            message
        );
    }

    /// `count > INT_MAX` 在遍历 ID 与任何 `reserve(count)` 之前就被拒：数组只有 1 个元素，
    /// 若先遍历就会越界。
    #[test]
    fn batch_count_above_int_max_is_rejected_before_the_id_walk() {
        assert!(
            !unsafe { rayrust_sys::ray_is_initialized() },
            "这个测试要求进程里没有 Ray runtime"
        );
        let id = [0x31u8; 28];
        let ids = [RayBytes {
            data: id.as_ptr() as *const std::os::raw::c_char,
            len: id.len(),
        }];
        let too_many = usize::try_from(i32::MAX).unwrap() + 1;
        rayrust_sys::clear_error();
        let array = unsafe { rayrust_sys::ray_get_many(ids.as_ptr(), too_many, -1) };
        assert!(array.is_null(), "count 超过 INT_MAX 时返回了非空数组");
        assert_eq!(
            rayrust_sys::last_error_kind(),
            rayrust_sys::ErrorKind::Generic,
            "数量拒绝没有写成 RAY_ERROR_KIND_GENERIC"
        );
        let message = rayrust_sys::last_error().unwrap_or_default();
        assert!(
            message.contains("more object ids than Ray's Wait accepts"),
            "数量拒绝消息不符: {:?}",
            message
        );
    }

    /// 集群模式下畸形 `runtime_env` JSON 在连接前被 `ray_init` 内层 `try` 拦截，
    /// 返回 `Err(RayError::Ffi)` 且消息包含 `runtime_env JSON is invalid: `，进程保持存活。
    #[test]
    fn connect_cluster_rejects_malformed_runtime_env_json() {
        assert!(
            !unsafe { rayrust_sys::ray_is_initialized() },
            "这个测试要求进程里没有 Ray runtime"
        );
        let config = RayConfig::new("127.0.0.1:1").runtime_env("{");
        match Ray::connect(&config) {
            Err(RayError::Ffi(message)) => {
                assert!(
                    message.starts_with("ray_init: runtime_env JSON is invalid: "),
                    "集群模式畸形 runtime_env 错误前缀不符: {}",
                    message
                );
            }
            Err(other) => panic!("集群模式畸形 runtime_env 返回了其他错误变体: {}", other),
            Ok(_) => panic!("集群模式畸形 runtime_env 被接受了"),
        }
        assert_eq!(
            rayrust_sys::last_error_kind(),
            rayrust_sys::ErrorKind::Generic,
            "畸形 runtime_env 没有记录为 RAY_ERROR_KIND_GENERIC"
        );
        assert!(
            !unsafe { rayrust_sys::ray_is_initialized() },
            "被拒绝的调用创建了运行时"
        );
    }

    /// 集群模式下合法 JSON 数组或标量并非对象，`ray_init` 同样在进入 SDK 连接逻辑之前
    /// 返回 `Err(RayError::Ffi)`，消息点名 `runtime_env`。
    #[test]
    fn connect_cluster_rejects_non_object_runtime_env_json() {
        assert!(
            !unsafe { rayrust_sys::ray_is_initialized() },
            "这个测试要求进程里没有 Ray runtime"
        );
        for input in ["[1,2,3]", "123", "true", "null", "\"text\""] {
            let config = RayConfig::new("127.0.0.1:1").runtime_env(input);
            match Ray::connect(&config) {
                Err(RayError::Ffi(message)) => {
                    assert!(
                        message.starts_with("ray_init: runtime_env JSON is invalid: "),
                        "输入 {} 的错误前缀不符: {}",
                        input,
                        message
                    );
                    assert!(
                        message.contains("runtime_env must be a JSON object"),
                        "输入 {} 的错误消息没有说明需要 JSON 对象: {}",
                        input,
                        message
                    );
                }
                Err(other) => panic!("输入 {} 返回了其他错误变体: {}", input, other),
                Ok(_) => panic!("输入 {} 被接受了", input),
            }
        }
        assert!(
            !unsafe { rayrust_sys::ray_is_initialized() },
            "被拒绝的调用创建了运行时"
        );
    }

    /// `runtime_env` 校验失败之后，运行时登记与错误通道没有残留污染；后续连接正常进入
    /// 各自校验分支（完整初始化与正常关闭的端到端校验位于独立测试进程 `tests/actor_registry.rs`，
    /// 以免在本单元测试进程内激活全局运行时）。
    #[test]
    fn connect_after_rejected_runtime_env_is_unpolluted() {
        assert!(
            !unsafe { rayrust_sys::ray_is_initialized() },
            "这个测试要求进程里没有 Ray runtime"
        );
        let bad_syntax = RayConfig::new("127.0.0.1:1")
            .namespace("uncommitted_ns")
            .runtime_env("{");
        assert!(matches!(Ray::connect(&bad_syntax), Err(RayError::Ffi(_))));

        let bad_shape = RayConfig::new("127.0.0.1:1")
            .namespace("uncommitted_ns")
            .runtime_env("[1,2,3]");
        assert!(matches!(Ray::connect(&bad_shape), Err(RayError::Ffi(_))));

        assert!(!shutting_down(), "被拒绝的初始化遗留了关闭标志");
        // 并发跑的其他单元测试也在调 `connect`，`Initializing` 是它们正在初始化时的
        // 合法瞬时状态；这里要断言的是「没有就绪的运行时被登记」。
        assert!(
            !matches!(
                *LIVE.lock().expect("live runtime registry poisoned"),
                LiveRuntime::Ready(_)
            ),
            "被拒绝的初始化写入了 LIVE 登记表"
        );
        assert!(
            !unsafe { rayrust_sys::ray_is_initialized() },
            "被拒绝的初始化激活了 C++ 运行时"
        );

        match Ray::connect(&RayConfig::new("local")) {
            Err(RayError::Ffi(message)) => {
                assert!(
                    message.contains("address \"local\" is not host:port"),
                    "后续连接没有返回地址校验错误: {}",
                    message
                );
                assert!(
                    !message.contains("runtime_env"),
                    "后续连接残留了上一次的 runtime_env 错误: {}",
                    message
                );
            }
            Err(other) => panic!("后续坏地址连接返回了其他错误变体: {}", other),
            Ok(_) => panic!("坏地址 \"local\" 被接受了"),
        }
    }

    /// 本地模式下畸形 `runtime_env` 与非对象 JSON 同样返回 `Err(RayError::Ffi)`，
    /// 消息包含 `runtime_env JSON is invalid: `，进程保持存活。
    #[test]
    fn connect_local_rejects_malformed_and_non_object_runtime_env_json() {
        assert!(
            !unsafe { rayrust_sys::ray_is_initialized() },
            "这个测试要求进程里没有 Ray runtime"
        );
        for input in ["{", "[1,2,3]"] {
            let config = RayConfig::local().runtime_env(input);
            match Ray::connect(&config) {
                Err(RayError::Ffi(message)) => {
                    assert!(
                        message.starts_with("ray_init: runtime_env JSON is invalid: "),
                        "本地模式输入 {} 的错误消息前缀不符: {}",
                        input,
                        message
                    );
                }
                Err(other) => panic!("本地模式输入 {} 返回了其他错误变体: {}", input, other),
                Ok(_) => panic!("本地模式输入 {} 被接受了", input),
            }
            assert!(
                !unsafe { rayrust_sys::ray_is_initialized() },
                "本地模式输入 {} 被拒绝之后激活了运行时",
                input
            );
        }
    }

    /// 非对象 `runtime_env` 的错误消息只报告 JSON 类型名：1MB 的标量输入得到短消息，
    /// 消息里不会把输入原样拼进去。
    #[test]
    fn connect_reports_a_short_message_for_a_megabyte_non_object_runtime_env() {
        assert!(
            !unsafe { rayrust_sys::ray_is_initialized() },
            "这个测试要求进程里没有 Ray runtime"
        );
        let scalar = format!("\"{}\"", "a".repeat(1024 * 1024));
        assert!(scalar.len() >= 1024 * 1024, "构造的输入不足 1MB");
        let config = RayConfig::local().runtime_env(scalar);
        match Ray::connect(&config) {
            Err(RayError::Ffi(message)) => {
                assert!(
                    message.len() < 4096,
                    "1MB 标量输入的 错误消息长 {} 字节，超过 4096",
                    message.len()
                );
                assert!(
                    message.contains("runtime_env must be a JSON object"),
                    "消息没有说明需要 JSON 对象: {}",
                    message
                );
                assert!(
                    message.contains("type string"),
                    "消息没有报告 JSON 类型名: {}",
                    message
                );
            }
            Err(other) => panic!("1MB 标量输入返回了其他错误变体: {}", other),
            Ok(_) => panic!("1MB 标量输入被接受了"),
        }
        assert!(
            !unsafe { rayrust_sys::ray_is_initialized() },
            "1MB 标量输入被拒绝之后激活了运行时"
        );
    }

    /// 1MB 的畸形 JSON 同样得到短消息：形状校验在 `RuntimeEnv::Deserialize` 之前完成，
    /// `nlohmann::json::parse` 的异常文本只带出错位置，不带整段输入。
    #[test]
    fn connect_reports_a_short_message_for_a_megabyte_malformed_runtime_env() {
        assert!(
            !unsafe { rayrust_sys::ray_is_initialized() },
            "这个测试要求进程里没有 Ray runtime"
        );
        let malformed = "{".repeat(1024 * 1024);
        assert!(malformed.len() >= 1024 * 1024, "构造的输入不足 1MB");
        let config = RayConfig::local().runtime_env(malformed);
        match Ray::connect(&config) {
            Err(RayError::Ffi(message)) => assert!(
                message.len() < 4096,
                "1MB 畸形输入的 错误消息长 {} 字节，超过 4096",
                message.len()
            ),
            Err(other) => panic!("1MB 畸形输入返回了其他错误变体: {}", other),
            Ok(_) => panic!("1MB 畸形输入被接受了"),
        }
        assert!(
            !unsafe { rayrust_sys::ray_is_initialized() },
            "1MB 畸形输入被拒绝之后激活了运行时"
        );
    }

    /// `ray_put_xlang` 的前置参数守卫排在取运行时之前：零长度、空指针、长度不超过 9、
    /// 非 XLANG 头载荷、头部声明长度与正文长度不一致均直接返回空并记录参数错误；合法
    /// 跨语言载荷穿过参数守卫并停在「运行时未初始化」。
    #[test]
    fn ray_put_xlang_validates_payload_before_runtime_lookup() {
        assert!(
            !unsafe { rayrust_sys::ray_is_initialized() },
            "这个测试要求进程里没有 Ray runtime"
        );

        // 1. 零长度
        rayrust_sys::clear_error();
        let res = unsafe { rayrust_sys::ray_put_xlang(std::ptr::null(), 0) };
        assert!(res.data.is_null() && res.len == 0);
        assert_eq!(rayrust_sys::last_error_kind(), ErrorKind::Generic);
        assert!(
            rayrust_sys::last_error()
                .unwrap_or_default()
                .contains("zero-length"),
            "零长度错误文本不符: {:?}",
            rayrust_sys::last_error()
        );

        // 2. 空指针且非零长度
        rayrust_sys::clear_error();
        let res = unsafe { rayrust_sys::ray_put_xlang(std::ptr::null(), 10) };
        assert!(res.data.is_null() && res.len == 0);
        assert_eq!(rayrust_sys::last_error_kind(), ErrorKind::Generic);
        assert_eq!(
            rayrust_sys::last_error().as_deref(),
            Some("data pointer is null")
        );

        // 3. 长度 <= 9（1 字节与恰好 9 字节）
        for short_len in [1usize, 9usize] {
            let buf = [0u8; 9];
            rayrust_sys::clear_error();
            let res = unsafe {
                rayrust_sys::ray_put_xlang(buf.as_ptr() as *const std::os::raw::c_char, short_len)
            };
            assert!(res.data.is_null() && res.len == 0);
            assert_eq!(rayrust_sys::last_error_kind(), ErrorKind::Generic);
            assert!(
                rayrust_sys::last_error()
                    .unwrap_or_default()
                    .contains("larger than the 9-byte header"),
                "长度 {} 的错误文本不符: {:?}",
                short_len,
                rayrust_sys::last_error()
            );
        }

        // 4. 裸 msgpack（首字节 0x91 是 fixarray，非正整数头）与截断的 msgpack 字符串头
        let bare_array = [0x91u8, 0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08, 0x09];
        let truncated_str = [0xd9u8, 0x20, 0x61, 0x62, 0x63, 0x64, 0x65, 0x66, 0x67, 0x68];
        for (label, bad_header) in [
            ("裸 msgpack 数组", &bare_array[..]),
            ("截断的 str8 头", &truncated_str[..]),
        ] {
            rayrust_sys::clear_error();
            let res = unsafe {
                rayrust_sys::ray_put_xlang(
                    bad_header.as_ptr() as *const std::os::raw::c_char,
                    bad_header.len(),
                )
            };
            assert!(res.data.is_null() && res.len == 0, "{} 未被拒绝", label);
            assert_eq!(rayrust_sys::last_error_kind(), ErrorKind::Generic);
            assert!(
                rayrust_sys::last_error()
                    .unwrap_or_default()
                    .contains("9-byte XLANG header"),
                "{} 的错误文本不符: {:?}",
                label,
                rayrust_sys::last_error()
            );
        }

        // 5. 头部声明长度与 len - 9 不一致（声明过小与声明过大）
        let mut declared_too_small = [0u8; 11];
        declared_too_small[0] = 1; // 声明 1 字节，实际正文 11 - 9 = 2 字节
        declared_too_small[9] = 0x2a;
        declared_too_small[10] = 0x00;

        let mut declared_too_large = [0u8; 10];
        declared_too_large[0] = 5; // 声明 5 字节，实际正文 10 - 9 = 1 字节
        declared_too_large[9] = 0x2a;

        for (label, mismatched) in [
            ("声明长度小于正文", &declared_too_small[..]),
            ("声明长度大于正文", &declared_too_large[..]),
        ] {
            rayrust_sys::clear_error();
            let res = unsafe {
                rayrust_sys::ray_put_xlang(
                    mismatched.as_ptr() as *const std::os::raw::c_char,
                    mismatched.len(),
                )
            };
            assert!(res.data.is_null() && res.len == 0, "{} 未被拒绝", label);
            assert_eq!(rayrust_sys::last_error_kind(), ErrorKind::Generic);
            assert!(
                rayrust_sys::last_error()
                    .unwrap_or_default()
                    .contains("declare a body length equal to len - 9"),
                "{} 的错误文本不符: {:?}",
                label,
                rayrust_sys::last_error()
            );
        }

        // 6. 正向对照：合法 10 字节跨语言载荷通过参数守卫，停在运行时检查
        let valid = crate::serialize::serialize_xlang(&42i64).expect("serialize_xlang(42)");
        assert_eq!(valid.len(), 10);
        match put_xlang_raw(&valid) {
            Err(RayError::Ffi(msg)) => assert!(
                msg.contains("Ray runtime is not initialized"),
                "合法载荷未走到运行时检查: {}",
                msg
            ),
            other => panic!("无运行时下合法载荷返回了 {:?}", other),
        }
    }

    fn assert_nul_rejected<T>(
        label: &str,
        result: Result<T, RayError>,
        expected_context: &str,
        expected_field: &str,
        expected_pos: usize,
    ) {
        match result {
            Err(RayError::Ffi(msg)) => {
                let expected_prefix = format!(
                    "{}: {} contains an interior NUL byte at byte {}",
                    expected_context, expected_field, expected_pos
                );
                assert!(
                    msg.starts_with(&expected_prefix),
                    "{}: 错误消息 {:?} 未以 {:?} 开头",
                    label,
                    msg,
                    expected_prefix
                );
                assert!(
                    msg.contains("cannot cross the C string FFI boundary"),
                    "{}: 错误消息缺少 FFI 边界说明: {:?}",
                    label,
                    msg
                );
            }
            Err(other) => panic!("{}: 预期 Err(RayError::Ffi), 得到 {:?}", label, other),
            Ok(_) => panic!("{}: 含内部 NUL 的输入返回了 Ok", label),
        }
    }

    /// `RayConfig` 全部 6 个字符串字段在集群与本地配置下含内部 NUL 字节时，均在进入
    /// C++ SDK 前返回点名字段与字节下标的 `RayError::Ffi`，保持进程无运行时且不写入 `LIVE`。
    #[test]
    fn connect_rejects_interior_nul_in_every_ray_config_field() {
        assert!(
            !unsafe { rayrust_sys::ray_is_initialized() },
            "这个测试要求进程里没有 Ray runtime"
        );
        let cases: Vec<(&str, RayConfig, &str, usize)> = vec![
            (
                "cluster address",
                RayConfig::new("127.0.0.1:6379\0tail"),
                "address",
                14,
            ),
            (
                "local address",
                RayConfig {
                    address: "bad\0addr".to_string(),
                    local_mode: true,
                    ..Default::default()
                },
                "address",
                3,
            ),
            (
                "cluster node_ip",
                RayConfig::new("127.0.0.1:6379").node_ip("10.0.\0.1"),
                "node_ip",
                5,
            ),
            (
                "local node_ip",
                RayConfig::local().node_ip("\0127.0.0.1"),
                "node_ip",
                0,
            ),
            (
                "cluster code_search_path[1]",
                RayConfig::new("127.0.0.1:6379")
                    .code_search_path(vec!["/ok/a.so".to_string(), "/bad\0/b.so".to_string()]),
                "code_search_path[1]",
                4,
            ),
            (
                "local code_search_path[1]",
                RayConfig::local()
                    .code_search_path(vec!["/ok/a.so".to_string(), "lib\0worker.so".to_string()]),
                "code_search_path[1]",
                3,
            ),
            (
                "cluster runtime_env",
                RayConfig::new("127.0.0.1:6379").runtime_env("{\"env_vars\":{}}\0"),
                "runtime_env",
                15,
            ),
            (
                "local runtime_env",
                RayConfig::local().runtime_env("{\"a\":\"\0\"}"),
                "runtime_env",
                6,
            ),
            (
                "cluster log_dir",
                RayConfig::new("127.0.0.1:6379").log_dir("/var/log\0/ray"),
                "log_dir",
                8,
            ),
            (
                "local log_dir",
                RayConfig::local().log_dir("logs\0dir"),
                "log_dir",
                4,
            ),
            (
                "cluster namespace",
                RayConfig::new("127.0.0.1:6379").namespace("ns\0cluster"),
                "namespace",
                2,
            ),
            (
                "local namespace",
                RayConfig::local().namespace("ns\0local"),
                "namespace",
                2,
            ),
        ];

        for (label, cfg, field, pos) in cases {
            assert_nul_rejected(label, Ray::connect(&cfg), "ray_init", field, pos);
            assert!(!shutting_down(), "{} 被拒绝后遗留了关闭标志", label);
            assert!(
                !matches!(
                    *LIVE.lock().expect("live runtime registry poisoned"),
                    LiveRuntime::Ready(_)
                ),
                "{} 被拒绝后写入了 LIVE 登记表",
                label
            );
            assert!(
                !unsafe { rayrust_sys::ray_is_initialized() },
                "{} 被拒绝后激活了 C++ 运行时",
                label
            );
        }
    }

    /// `TaskOptions` 与 `ActorOptions` 字符串字段含内部 NUL 字节时，同步与异步入口均在
    /// 提交前拒绝并点名字段与字节下标。
    #[test]
    fn task_options_and_actor_options_reject_interior_nul_sync_and_async() {
        assert!(
            !unsafe { rayrust_sys::ray_is_initialized() },
            "这个测试要求进程里没有 Ray runtime"
        );
        let task_cases: Vec<(&str, TaskOptions, &str, usize)> = vec![
            (
                "TaskOptions::name",
                TaskOptions::new().name("job\0name"),
                "name",
                3,
            ),
            (
                "TaskOptions::resources[0].0",
                TaskOptions::new().resource("GP\0U", 1.0),
                "resources[0].0",
                2,
            ),
            (
                "TaskOptions::resources[1].0",
                TaskOptions::new()
                    .resource("CPU", 1.0)
                    .resource("custom\0res", 2.0),
                "resources[1].0",
                6,
            ),
            (
                "TaskOptions::runtime_env",
                TaskOptions::new().runtime_env("{\"env_vars\":{\"K\":\"\0\"}}"),
                "runtime_env",
                18,
            ),
        ];

        for (label, opts, field, pos) in &task_cases {
            assert_nul_rejected(label, check_task_options(opts), "TaskOptions", field, *pos);
            assert_nul_rejected(
                &format!("{} sync task_call_inner", label),
                task_call_inner("add", &[], &[], opts),
                "TaskOptions",
                field,
                *pos,
            );
            let fut = submit_task_async("add", TaskArgs::new(), opts);
            assert_nul_rejected(
                &format!("{} async submit_task_async", label),
                crate::async_runtime::block_on_async(fut),
                "TaskOptions",
                field,
                *pos,
            );
        }

        let actor_cases: Vec<(&str, ActorOptions, &str, usize)> = vec![
            (
                "ActorOptions::name",
                ActorOptions::new().name("act\0name"),
                "name",
                3,
            ),
            (
                "ActorOptions::ray_namespace",
                ActorOptions::new().ray_namespace("ns\0actor"),
                "ray_namespace",
                2,
            ),
            (
                "ActorOptions::resources[0].0",
                ActorOptions::new().resource("TP\0U", 1.0),
                "resources[0].0",
                2,
            ),
            (
                "ActorOptions::runtime_env",
                ActorOptions::new().runtime_env("{\"pip\":[]}\0"),
                "runtime_env",
                10,
            ),
        ];

        for (label, opts, field, pos) in &actor_cases {
            assert_nul_rejected(
                label,
                check_actor_options(opts),
                "ActorOptions",
                field,
                *pos,
            );
            assert_nul_rejected(
                &format!("{} actor_create_with_options_inner", label),
                actor_create_with_options_inner("factory", &[], opts),
                "ActorOptions",
                field,
                *pos,
            );
            assert_nul_rejected(
                &format!("{} actor_create_python_with_options_inner", label),
                actor_create_python_with_options_inner("mod", "Cls", &[], opts),
                "ActorOptions",
                field,
                *pos,
            );
        }

        assert!(
            !unsafe { rayrust_sys::ray_is_initialized() },
            "校验测试激活了 C++ 运行时"
        );
    }

    /// 各任务、Actor、Placement Group 与查询入口的字符串参数含内部 NUL 字节时，均在
    /// Rust FFI 边界拒绝并点名字段与字节下标。
    #[test]
    fn entry_points_reject_interior_nul_parameters_with_field_names() {
            with_registry_epoch(|| {
        assert!(
            !unsafe { rayrust_sys::ray_is_initialized() },
            "这个测试要求进程里没有 Ray runtime"
        );
        assert_nul_rejected(
            "task_call_inner func_name",
            task_call_inner("ad\0d", &[], &[], &TaskOptions::new()),
            "ray_task_call_with_options",
            "func_name",
            2,
        );
        assert_nul_rejected(
            "task_call_json_inner options_json",
            task_call_json_inner("add", &[], &[], "{\"name\":\"x\0\"}"),
            "ray_task_call_with_options",
            "options_json",
            10,
        );
        assert_nul_rejected(
            "task_call_python_json_inner options_json",
            task_call_python_json_inner("rayrust_test", "add", &[], &[], "{\"name\":\"x\0\"}"),
            "ray_task_call_python",
            "options_json",
            10,
        );
        assert_nul_rejected(
            "actor_create_with_options_inner func_name",
            actor_create_with_options_inner("fac\0tory", &[], &ActorOptions::new()),
            "ray_actor_create_with_options",
            "func_name",
            3,
        );
        assert_nul_rejected(
            "actor_create_python_with_options_inner module",
            actor_create_python_with_options_inner("mod\0ule", "Cls", &[], &ActorOptions::new()),
            "ray_actor_create_python_with_options",
            "module",
            3,
        );
        assert_nul_rejected(
            "actor_create_python_with_options_inner class",
            actor_create_python_with_options_inner("module", "Cl\0s", &[], &ActorOptions::new()),
            "ray_actor_create_python_with_options",
            "class",
            2,
        );

        let cpp_actor = [0x29u8; 16];
        actor_registry::record(
            &cpp_actor,
            ActorLanguage::Cpp,
            actor_registry::CreationDescriptor::Cpp,
        );
        assert_nul_rejected(
            "actor_call_inner func_name",
            actor_call_inner(&cpp_actor, "counter::in\0c", &[], &[]),
            "ray_actor_call",
            "func_name",
            11,
        );

        assert_nul_rejected(
            "placement_group_create_inner name",
            placement_group_create_inner("pg\0name", "[{\"CPU\":1}]", 0),
            "ray_placement_group_create",
            "name",
            2,
        );
        assert_nul_rejected(
            "placement_group_create_inner bundles_json",
            placement_group_create_inner("pg_name", "[{\"CPU\":1}]\0", 0),
            "ray_placement_group_create",
            "bundles_json",
            11,
        );
        assert_nul_rejected(
            "placement_group_by_name_inner name",
            placement_group_by_name_inner("pg\0lookup"),
            "ray_placement_group_get_by_name",
            "name",
            2,
        );
        assert_nul_rejected(
            "get_actor name",
            get_actor("act\0or", ""),
            "ray_get_actor",
            "name",
            3,
        );
        assert_nul_rejected(
            "get_actor namespace",
            get_actor("actor", "ns\0name"),
            "ray_get_actor",
            "namespace",
            2,
        );

        assert!(
            !unsafe { rayrust_sys::ray_is_initialized() },
            "入口校验测试激活了 C++ 运行时"
        );
                })
    }
}
