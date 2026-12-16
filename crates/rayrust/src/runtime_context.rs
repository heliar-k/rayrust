//! Runtime context queries: job, worker, task, actor and placement group identity of the
//! calling process and thread, available in the driver, in remote tasks and in actors.
//!
//! The queries go through `libray_api.so`'s `WorkerContext`, which every Ray process owns: the
//! driver reads its own `CoreWorker`'s context, a `default_worker` reads the one that belongs to
//! the task or actor it is executing. Unlike [`crate::Ray`], [`get_runtime_context`] needs no
//! handle, so remote functions and actors call it without a `&Ray`.
//!
//! Process-level fields (`job_id`, `worker_id`, `actor_id`, `actor_name`, `namespace`) are the
//! same on every thread of the process. Thread-level fields (`task_id`, `task_name`) and
//! [`RuntimeContext::is_canceled`] answer only on the thread Ray dispatched the task to; a
//! thread the user spawned inside a task or actor gets `Ok(None)` / [`RayError::Runtime`], never
//! the random task ID Ray lazily assigns to an unannounced thread.

use std::collections::HashMap;
use std::os::raw::c_int;

use rayrust_sys::CBytesGuard;

use crate::error::RayError;
use crate::runtime;

/// `ray_bytes_entry` 的 `data == NULL` 时 C 侧记录的错误：关闭期间是 `RAY_ERROR_KIND_RUNTIME`，
/// 从未初始化过运行时是 `RAY_ERROR_KIND_GENERIC` + `Ray runtime is not initialized`
/// （`ray_c.h` 的关闭闸门说明）。本模块承诺两种情形都是 [`RayError::Runtime`]。
fn context_error(entry: &str) -> RayError {
    let err = runtime::ffi_error(entry);
    match &err {
        RayError::Ffi(msg) if msg.contains("Ray runtime is not initialized") => {
            RayError::Runtime(msg.clone())
        }
        _ => err,
    }
}

/// Lowercase hex string of a raw Ray ID.
fn id_hex(id: &[u8]) -> String {
    id.iter().map(|b| format!("{:02x}", b)).collect()
}

/// Turn a `ray_bytes_t` into `None` (zero length), `Some(hex)` (non-empty) or an error (NULL).
fn optional_id(entry: &str, bytes: rayrust_sys::RayBytes) -> Result<Option<String>, RayError> {
    let guard = unsafe { CBytesGuard::from_owned_ffi(bytes) }.ok_or_else(|| context_error(entry))?;
    if guard.as_slice().is_empty() {
        return Ok(None);
    }
    Ok(Some(id_hex(guard.as_slice())))
}

/// Turn a `ray_bytes_t` that always carries a value into its hex string.
fn required_id(entry: &str, bytes: rayrust_sys::RayBytes) -> Result<String, RayError> {
    let guard = unsafe { CBytesGuard::from_owned_ffi(bytes) }.ok_or_else(|| context_error(entry))?;
    Ok(id_hex(guard.as_slice()))
}

/// UTF-8 text of an owned `ray_bytes_t` guard.
fn text_of(entry: &str, guard: &CBytesGuard) -> Result<String, RayError> {
    String::from_utf8(guard.as_slice().to_vec())
        .map_err(|e| RayError::Ffi(format!("{entry}: text is not valid UTF-8: {e}")))
}

/// Map a three-state `int` entry (`1` true, `0` false, `-1` error).
fn checked_bool(entry: &str, value: c_int) -> Result<bool, RayError> {
    match value {
        1 => Ok(true),
        0 => Ok(false),
        _ => Err(context_error(entry)),
    }
}

/// Runtime context of the calling process and thread.
///
/// A zero-sized, `Copy` value: every method performs its own FFI call and answers for the
/// moment it is called. Obtain it with [`get_runtime_context`] or [`crate::Ray::runtime_context`].
///
/// Every method returns [`RayError::Runtime`] when the runtime is not initialized or is shutting
/// down. In local mode the methods behave as the [`get_runtime_context`] docs describe.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RuntimeContext {
    _private: (),
}

impl RuntimeContext {
    /// The job's namespace, the same value [`crate::Ray::namespace`] returns once a runtime
    /// is live.
    pub fn namespace(&self) -> Result<String, RayError> {
        let bytes = unsafe { rayrust_sys::ray_get_namespace() };
        let guard =
            unsafe { CBytesGuard::from_owned_ffi(bytes) }.ok_or_else(|| context_error("ray_get_namespace"))?;
        text_of("ray_get_namespace", &guard)
    }

    /// Whether the current actor was restarted after a failure.
    ///
    /// `Ok(false)` in the driver, in plain tasks, and in local mode.
    pub fn was_current_actor_restarted(&self) -> Result<bool, RayError> {
        checked_bool(
            "ray_was_current_actor_restarted_checked",
            unsafe { rayrust_sys::ray_was_current_actor_restarted_checked() },
        )
    }

    /// The current job ID as an 8-character lowercase hex string, identical in the driver and in
    /// every task and actor of the job.
    pub fn get_job_id(&self) -> Result<String, RayError> {
        required_id("ray_get_job_id", unsafe { rayrust_sys::ray_get_job_id() })
    }

    /// The current worker process's ID as a 56-character lowercase hex string. The driver and
    /// each worker have distinct IDs.
    pub fn get_worker_id(&self) -> Result<String, RayError> {
        required_id("ray_get_worker_id", unsafe { rayrust_sys::ray_get_worker_id() })
    }

    /// The ID of the task the calling thread is executing, as a 48-character lowercase hex string.
    ///
    /// `Ok(None)` in the driver, in local mode, and on threads spawned inside a task or actor.
    pub fn get_task_id(&self) -> Result<Option<String>, RayError> {
        optional_id("ray_get_task_id", unsafe { rayrust_sys::ray_get_task_id() })
    }

    /// The name of the task the calling thread is executing: the function's registered name, or
    /// the name given through [`crate::TaskOptions::name`].
    ///
    /// `Ok(None)` in the driver, in local mode, and on threads spawned inside a task or actor.
    pub fn get_task_name(&self) -> Result<Option<String>, RayError> {
        let bytes = unsafe { rayrust_sys::ray_get_task_name() };
        let guard =
            unsafe { CBytesGuard::from_owned_ffi(bytes) }.ok_or_else(|| context_error("ray_get_task_name"))?;
        if guard.as_slice().is_empty() {
            return Ok(None);
        }
        text_of("ray_get_task_name", &guard).map(Some)
    }

    /// The ID of the actor this process is, as a 32-character lowercase hex string matching
    /// [`crate::ActorHandle::id`] of the handle the driver holds.
    ///
    /// `Ok(None)` in the driver, in plain tasks, and in local mode.
    pub fn get_actor_id(&self) -> Result<Option<String>, RayError> {
        optional_id("ray_get_actor_id", unsafe { rayrust_sys::ray_get_actor_id() })
    }

    /// The name of the actor this process is.
    ///
    /// `Ok(Some(name))` for a named actor, `Ok(Some(""))` for an anonymous actor, and `Ok(None)`
    /// in the driver, in plain tasks, and in local mode.
    pub fn get_actor_name(&self) -> Result<Option<String>, RayError> {
        let mut has_actor: c_int = 0;
        let bytes = unsafe { rayrust_sys::ray_get_actor_name(&mut has_actor) };
        let guard = unsafe { CBytesGuard::from_owned_ffi(bytes) }
            .ok_or_else(|| context_error("ray_get_actor_name"))?;
        if has_actor == 0 {
            return Ok(None);
        }
        text_of("ray_get_actor_name", &guard).map(Some)
    }

    /// The ID of the placement group the calling task or actor is bound to, as a 36-character
    /// lowercase hex string matching the ID returned when the group was created.
    ///
    /// `Ok(None)` when the task or actor is bound to no group, in the driver, and in local mode.
    pub fn get_placement_group_id(&self) -> Result<Option<String>, RayError> {
        optional_id(
            "ray_get_placement_group_id",
            unsafe { rayrust_sys::ray_get_placement_group_id() },
        )
    }

    /// Whether tasks and actors submitted from the current context are captured into the current
    /// placement group.
    pub fn should_capture_child_tasks_in_placement_group(&self) -> Result<bool, RayError> {
        checked_bool(
            "ray_should_capture_child_tasks_in_placement_group",
            unsafe { rayrust_sys::ray_should_capture_child_tasks_in_placement_group() },
        )
    }

    /// Whether [`crate::Ray::cancel`] was called on the task the calling thread is executing.
    ///
    /// Poll this in a long-running task to stop early. The answer is [`RayError::Runtime`] in the
    /// driver, in local mode, and on threads spawned inside a task or actor, because only a task
    /// running on a worker thread can be cancelled.
    pub fn is_canceled(&self) -> Result<bool, RayError> {
        checked_bool(
            "ray_is_current_task_canceled",
            unsafe { rayrust_sys::ray_is_current_task_canceled() },
        )
    }

    /// The ID of the Ray node hosting the current process, as a 56-character lowercase hex
    /// string.
    ///
    /// Returns `Ok(None)` in local mode. Requires a patched Ray C++ SDK (`PATCH_REV >= 4`);
    /// returns [`RayError::Unsupported`] when built against an official PyPI SDK.
    pub fn get_node_id(&self) -> Result<Option<String>, RayError> {
        optional_id("ray_get_node_id", unsafe { rayrust_sys::ray_get_node_id() })
    }

    /// The IP address of the Ray node hosting the current process.
    ///
    /// Returns a non-empty IP address string in both cluster mode and local mode. Requires a
    /// patched Ray C++ SDK (`PATCH_REV >= 4`); returns [`RayError::Unsupported`] when built
    /// against an official PyPI SDK.
    pub fn get_node_ip_address(&self) -> Result<String, RayError> {
        let bytes = unsafe { rayrust_sys::ray_get_node_ip_address() };
        let guard = unsafe { CBytesGuard::from_owned_ffi(bytes) }
            .ok_or_else(|| context_error("ray_get_node_ip_address"))?;
        text_of("ray_get_node_ip_address", &guard)
    }

    /// Map from accelerator resource name (such as `"GPU"`, `"TPU"`, `"neuron_cores"`, `"HPU"`,
    /// `"NPU"`, `"RBLN"`, `"FURIOSA"`) to the list of accelerator device IDs assigned to the
    /// current context.
    ///
    /// Returns an empty map in local mode. Requires a patched Ray C++ SDK (`PATCH_REV >= 4`);
    /// returns [`RayError::Unsupported`] when built against an official PyPI SDK.
    pub fn get_accelerator_ids(&self) -> Result<HashMap<String, Vec<String>>, RayError> {
        let bytes = unsafe { rayrust_sys::ray_get_accelerator_ids() };
        let guard = unsafe { CBytesGuard::from_owned_ffi(bytes) }
            .ok_or_else(|| context_error("ray_get_accelerator_ids"))?;
        crate::serialize::deserialize(guard.as_slice())
    }
}

/// The runtime context of the calling process and thread; see [`RuntimeContext`].
///
/// Before `ray_init` and after shutdown every method answers [`RayError::Runtime`].
pub fn get_runtime_context() -> RuntimeContext {
    RuntimeContext { _private: () }
}
