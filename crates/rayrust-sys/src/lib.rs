//! FFI bindings to the Ray C++ SDK via a C ABI wrapper.
//!
//! This crate provides raw `unsafe` bindings. The `rayrust` crate wraps
//! these in safe Rust APIs.
//!
//! IMPORTANT: Ray object IDs are binary strings that may contain null bytes.
//! All ID parameters use `ray_bytes_t` (ptr + len), not null-terminated strings.

use std::ffi::CString;
use std::os::raw::{c_char, c_int};

pub mod error_payload;

// ─── C struct definitions ─────────────────────────────────────

/// Binary-safe byte buffer passed across the C ABI (`wrapper/ray_c.h` `ray_bytes_t`).
#[repr(C)]
pub struct RayBytes {
    /// Pointer to byte buffer (`NULL` when absent or error).
    pub data: *const c_char,
    /// Byte length of the buffer.
    pub len: usize,
}

/// Language and creation descriptor metadata for an actor handle
/// (`wrapper/ray_c.h` `ray_actor_handle_meta_t`).
///
/// `creation_descriptor` is the protobuf oneof field number on `rpc.FunctionDescriptor`:
/// `0` = none, `1` = Java, `2` = Python, `3` = C++.
#[repr(C)]
pub struct RayActorHandleMeta {
    /// Actor language (`PYTHON = 0`, `JAVA = 1`, `CPP = 2`).
    pub language: c_int,
    /// Oneof field number of the creation `FunctionDescriptor` (`0` = none, `1` = Java, `2` = Python, `3` = C++).
    pub creation_descriptor: c_int,
}

/// Opaque C handle to a `ray::Metric` instance (`wrapper/ray_c.h` `ray_metric_t`).
#[repr(C)]
pub struct RayMetric {
    _private: [u8; 0],
}

/// Single `(key, value)` tag entry (`wrapper/ray_c.h` `ray_metric_tag_t`).
#[repr(C)]
pub struct RayMetricTag {
    /// Metric tag key bytes.
    pub key: RayBytes,
    /// Metric tag value bytes.
    pub value: RayBytes,
}

// ─── Rust 回调状态与结果结构体 ────────────────────────────────

/// Matches `ray_callback_status_t` and `ray_callback_result_t` in `wrapper/ray_c.h`.
///
/// On normal completion, `data`/`len` holds the msgpack-serialized return value; on failure,
/// it holds UTF-8 error text with no interior NUL bytes; for the two exit statuses,
/// `data = NULL, len = 0`. Every non-null `data` buffer is allocated via `libc::malloc`
/// (independent of `#[global_allocator]`) and freed on the C side with `free()`.
#[repr(C)]
pub struct RayCallbackResult {
    /// Callback status code (`RAY_CALLBACK_*`).
    pub status: c_int,
    /// `libc::malloc`-allocated payload or UTF-8 error text, or `NULL`.
    pub data: *const c_char,
    /// Byte length of `data`.
    pub len: usize,
}

/// Entry in the process-wide shared per-thread actor-lock reentrancy table.
#[repr(C)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RayHeldActorEntry {
    /// Registered actor state handle ID.
    pub actor_id: u64,
    /// Process-wide live token ID tied to the owning lock guard.
    pub token_id: u64,
}

/// Callback completed normally (`data`/`len` holds msgpack return bytes).
pub const RAY_CALLBACK_OK: c_int = 0;
/// Callback failed or panicked (`data`/`len` holds UTF-8 error text).
pub const RAY_CALLBACK_ERROR: c_int = 1;
/// Actor requested intentional termination via `exit_actor()`.
pub const RAY_CALLBACK_INTENTIONAL_EXIT: c_int = 2;
/// `exit_actor()` was invoked outside an actor method.
pub const RAY_CALLBACK_EXIT_OUTSIDE_ACTOR: c_int = 3;

/// Build-time Ray C++ SDK version embedded by `rayrust-sys/build.rs`.
pub const BUILD_RAY_VERSION: &str = env!("RAYRUST_BUILD_RAY_VERSION");

/// Build-time `_GLIBCXX_USE_CXX11_ABI` setting (`"0"` or `"1"`) probed from `libray_api.so`.
pub const BUILD_GLIBCXX_CXX11_ABI: &str = env!("RAYRUST_GLIBCXX_CXX11_ABI");

const fn parse_u32_decimal(s: &str) -> u32 {
    let bytes = s.as_bytes();
    assert!(!bytes.is_empty(), "RAYRUST_BUILD_RAY_CPP_PATCH_REV is empty");
    let mut acc: u64 = 0;
    let mut i = 0;
    while i < bytes.len() {
        let b = bytes[i];
        assert!(
            b >= b'0' && b <= b'9',
            "RAYRUST_BUILD_RAY_CPP_PATCH_REV must be an ASCII decimal integer"
        );
        acc = acc * 10 + (b - b'0') as u64;
        assert!(acc <= u32::MAX as u64, "RAYRUST_BUILD_RAY_CPP_PATCH_REV overflow");
        i += 1;
    }
    acc as u32
}

/// Build-time `ray-cpp` patch revision embedded by `rayrust-sys/build.rs`.
///
/// `0` indicates an unmodified Official SDK from PyPI; a positive integer (`>= 4`)
/// indicates a Patched SDK carrying `RAY_CPP_PATCH_REV` and `ray_cpp_patch_rev()`.
pub const BUILD_RAY_CPP_PATCH_REV: u32 =
    parse_u32_decimal(env!("RAYRUST_BUILD_RAY_CPP_PATCH_REV"));

// ─── extern "C" function declarations ─────────────────────────

extern "C" {
    // Lifecycle
    /// Initialize the Ray runtime (see `wrapper/ray_c.h` `ray_init`).
    pub fn ray_init(
        address: *const c_char,
        local_mode: c_int,
        node_ip: *const c_char,
        code_search_path: *const c_char,
        runtime_env_json: *const c_char,
        log_dir: *const c_char,
        actor_lifetime: c_int,
        namespace: *const c_char,
    ) -> c_int;
    /// Return whether the Ray runtime is currently initialized.
    pub fn ray_is_initialized() -> bool;
    /// Shut down the Ray runtime initialized by `ray_init`.
    pub fn ray_shutdown();

    // Object Store
    /// Store raw msgpack bytes in the object store and return its binary object ID.
    pub fn ray_put(data: *const c_char, len: usize) -> RayBytes;
    /// Store XLANG-framed bytes with `XLANG` metadata in the object store (cluster mode).
    pub fn ray_put_xlang(data: *const c_char, len: usize) -> RayBytes;
    /// Fetch a single object by binary ID with an optional timeout in milliseconds (`-1` = infinite).
    pub fn ray_get(id_data: *const c_char, id_len: usize, timeout_ms: c_int) -> RayBytes;
    /// Increment the Ray CoreWorker local reference count for an object ID.
    pub fn ray_add_local_reference(id_data: *const c_char, id_len: usize) -> c_int;
    /// Decrement the Ray CoreWorker local reference count for an object ID.
    pub fn ray_remove_local_reference(id_data: *const c_char, id_len: usize) -> c_int;
    /// Wait until `num_objects` of `ids` are ready or `timeout_ms` elapses; returns a `count`-element readiness bitmap.
    pub fn ray_wait(
        ids: *const RayBytes,
        count: usize,
        num_objects: usize,
        timeout_ms: c_int,
    ) -> *mut bool;

    // Task
    /// Submit a Rust/C++ remote task with JSON-encoded `TaskOptions` and return the result object ID.
    pub fn ray_task_call_with_options(
        func_name: *const c_char,
        args: *const RayBytes,
        arg_count: usize,
        is_ref: *const bool,
        is_ref_count: usize,
        options_json: *const c_char,
    ) -> RayBytes;
    /// Submit a cross-language Python remote task with default options.
    pub fn ray_task_call_python(
        module_name: *const c_char,
        function_name: *const c_char,
        args: *const RayBytes,
        arg_count: usize,
        is_ref: *const bool,
        is_ref_count: usize,
    ) -> RayBytes;
    /// Submit a cross-language Python remote task with JSON-encoded `TaskOptions`.
    pub fn ray_task_call_python_with_options(
        module_name: *const c_char,
        function_name: *const c_char,
        args: *const RayBytes,
        arg_count: usize,
        is_ref: *const bool,
        is_ref_count: usize,
        options_json: *const c_char,
    ) -> RayBytes;

    // Actor
    /// Create a Rust/C++ actor via factory function and JSON-encoded `ActorOptions`, returning its actor ID.
    pub fn ray_actor_create_with_options(
        func_name: *const c_char,
        args: *const RayBytes,
        arg_count: usize,
        options_json: *const c_char,
    ) -> RayBytes;
    /// Create a cross-language Python actor with JSON-encoded `ActorOptions`, returning its actor ID.
    pub fn ray_actor_create_python_with_options(
        module_name: *const c_char,
        class_name: *const c_char,
        args: *const RayBytes,
        arg_count: usize,
        options_json: *const c_char,
    ) -> RayBytes;
    /// Call a registered Rust/C++ actor member function and return the result object ID.
    pub fn ray_actor_call(
        actor_id_data: *const c_char,
        actor_id_len: usize,
        func_name: *const c_char,
        args: *const RayBytes,
        arg_count: usize,
        is_ref: *const bool,
        is_ref_count: usize,
    ) -> RayBytes;
    /// Call a cross-language Python actor method and return the result object ID.
    pub fn ray_actor_call_python(
        actor_id_data: *const c_char,
        actor_id_len: usize,
        method_name: *const c_char,
        args: *const RayBytes,
        arg_count: usize,
        is_ref: *const bool,
        is_ref_count: usize,
    ) -> RayBytes;
    /// Kill an actor by binary ID; records errors in the thread-local error channel.
    pub fn ray_actor_kill(actor_id_data: *const c_char, actor_id_len: usize, no_restart: bool);
    /// Serialize an actor handle to bytes for cross-process handoff (cluster mode).
    pub fn ray_actor_handle_serialize(
        actor_id_data: *const c_char,
        actor_id_len: usize,
    ) -> RayBytes;
    /// Deserialize an actor handle from bytes and populate `out_meta`, returning its actor ID.
    pub fn ray_actor_handle_deserialize(
        serialized_data: *const c_char,
        serialized_len: usize,
        out_meta: *mut RayActorHandleMeta,
    ) -> RayBytes;

    // Placement Group
    /// Create a placement group with JSON bundles and strategy enum, returning its binary group ID.
    pub fn ray_placement_group_create(
        name: *const c_char,
        bundles_json: *const c_char,
        strategy: c_int,
    ) -> RayBytes;
    /// Create a placement group with an explicit `detached` lifetime flag, returning its binary
    /// group ID (`detached == true` requires a patched Ray C++ SDK with `PATCH_REV >= 4`).
    pub fn ray_placement_group_create_with_options(
        name: *const c_char,
        bundles_json: *const c_char,
        strategy: c_int,
        detached: bool,
    ) -> RayBytes;
    /// Remove a placement group by binary ID (`0` on success, `-1` on error).
    pub fn ray_placement_group_remove(group_id_data: *const c_char, group_id_len: usize) -> c_int;
    /// Wait up to `timeout_seconds` for a placement group to become ready (`1` ready, `0` timeout, `-1` error).
    pub fn ray_placement_group_wait_ready(
        group_id_data: *const c_char,
        group_id_len: usize,
        timeout_seconds: c_int,
    ) -> c_int;
    /// Fetch all placement groups from GCS as JSON bytes.
    pub fn ray_placement_group_get_all() -> RayBytes;
    /// Fetch a single placement group by binary ID as JSON bytes.
    pub fn ray_placement_group_get_by_id(
        group_id_data: *const c_char,
        group_id_len: usize,
    ) -> RayBytes;
    /// Fetch a single placement group by name as JSON bytes.
    pub fn ray_placement_group_get_by_name(name: *const c_char) -> RayBytes;

    // Function Registration
    /// Register a free Rust remote task callback with Ray's `FunctionManager`.
    pub fn ray_register_function(
        func_name: *const c_char,
        callback: unsafe extern "C" fn(args: *const RayBytes, arg_count: usize) -> RayCallbackResult,
    );
    /// Register an actor member function callback with Ray's `FunctionManager`.
    pub fn ray_register_member_function(
        func_name: *const c_char,
        callback: unsafe extern "C" fn(
            actor_ptr: u64,
            args: *const RayBytes,
            arg_count: usize,
        ) -> RayCallbackResult,
    );
    /// Allocate a process-wide monotonically increasing, non-zero, never-reused actor state ID
    /// shared across the host binary and all `dlopen`-loaded Rust worker libraries.
    ///
    /// Returns `0` if startup initialization of the shared counter failed or allocation throws.
    pub fn ray_next_actor_state_id() -> u64;
    /// Invoke `__rayrust_internal_release_all_actor_ptrs` in every loaded shared library
    /// (such as `dlopen`-loaded Rust worker `.so` libraries) in the current process.
    pub fn ray_run_actor_cleanup_hooks();
    /// Allocate a process-wide live token ID (non-zero, never reused).
    pub fn ray_ctx_alloc_token() -> u64;
    /// Mark a previously allocated live token ID as expired.
    pub fn ray_ctx_release_token(token_id: u64);
    /// Return whether `token_id` is currently live in the shared process context.
    pub fn ray_ctx_is_token_live(token_id: u64) -> bool;
    /// Check reentrancy on the current OS thread and push `(actor_id, token_id)` if not held.
    pub fn ray_ctx_held_actor_try_push(actor_id: u64, token_id: u64) -> bool;
    /// Remove `(actor_id, token_id)` from the current OS thread's held-actor list.
    pub fn ray_ctx_held_actor_pop(actor_id: u64, token_id: u64);
    /// Snapshot the current OS thread's live held-actor entries as raw `RayHeldActorEntry` bytes.
    pub fn ray_ctx_held_actor_snapshot() -> RayBytes;
    /// Swap (or merge into) the current OS thread's held-actor list and return previous bytes.
    pub fn ray_ctx_held_actor_swap(
        entries: *const RayHeldActorEntry,
        count: usize,
        merge: bool,
    ) -> RayBytes;
    /// Snapshot the current OS thread's live callback/permit token IDs as raw `u64` bytes.
    pub fn ray_ctx_cb_tokens_snapshot() -> RayBytes;
    /// Swap (or merge into) the current OS thread's callback/permit token list and return previous bytes.
    pub fn ray_ctx_cb_tokens_swap(tokens: *const u64, count: usize, merge: bool) -> RayBytes;
    /// Increment the shared cross-dylib Tokio-executor depth for the current OS thread.
    pub fn ray_ctx_executor_enter();
    /// Decrement the shared cross-dylib Tokio-executor depth for the current OS thread.
    pub fn ray_ctx_executor_leave();
    /// Return whether the current OS thread is marked as running inline from a Tokio executor thread.
    pub fn ray_ctx_is_on_tokio_executor() -> bool;
    /// Replace the shared cross-dylib blocking-context depth for the current OS thread.
    pub fn ray_ctx_blocking_depth_swap(new_depth: u32) -> u32;
    /// Return the shared cross-dylib blocking-context depth for the current OS thread.
    pub fn ray_ctx_blocking_depth_get() -> u32;
    /// Return whether the current OS thread already has native-destructor-safe cleanup.
    pub fn ray_ctx_has_thread_cleanup_key() -> bool;
    /// Bind the current OS thread's context lifetime to a parent-owned `scope_token` and return its opaque thread key.
    pub fn ray_ctx_bind_thread_scope(scope_token: u64) -> u64;
    /// Purge all context entries for `tid` if still bound to `scope_token`.
    pub fn ray_ctx_purge_thread_scope(tid: u64, scope_token: u64);
    /// Finalize per-thread cross-dylib context cleanup for a detached OS thread
    /// (clearing depth/scope immediately and indexing any still-live parent tokens
    /// for O(1) amortized reaping upon token release).
    pub fn ray_ctx_clear_current_thread();

    // Misc
    /// Return whether the currently executing actor was restarted.
    pub fn ray_was_current_actor_restarted() -> bool;
    /// Return whether the active runtime is running in local mode.
    pub fn ray_is_local_mode() -> bool;
    /// Return whether the runtime was initialized by another DSO (`wrapper/ray_c.h` `ray_runtime_is_borrowed`).
    ///
    /// `1` means this DSO's inline holder is empty while another runtime instance is already active
    /// in the process (the Ray worker process case).
    pub fn ray_runtime_is_borrowed() -> c_int;
    /// Return the Ray SDK version string compiled into `ray_c.cc`.
    pub fn ray_build_sdk_version() -> RayBytes;
    /// Return the Ray version string resolved from the loaded `libray_api.so`.
    pub fn ray_loaded_sdk_version() -> RayBytes;
    /// Query the patch revision of the loaded `libray_api.so`.
    ///
    /// Returns `0` on success and writes the revision into `*out_rev` (`0` = Official SDK,
    /// `>= 4` = Patched SDK). Returns `-1` and sets the thread-local error when `out_rev`
    /// is null or the loaded library is a legacy/malformed patched SDK.
    pub fn ray_loaded_sdk_patch_rev(out_rev: *mut u32) -> c_int;
    /// Probe whether a mangled private symbol is resolvable via `dlsym` (`1` found, `0` absent).
    pub fn ray_check_private_symbol(mangled_name: *const c_char) -> c_int;
    /// Return the current Ray job namespace as UTF-8 bytes.
    pub fn ray_get_namespace() -> RayBytes;
    /// Look up a named actor in `ray_namespace`, populating `out_meta` and returning its binary actor ID.
    pub fn ray_get_actor(
        name: *const c_char,
        ray_namespace: *const c_char,
        out_meta: *mut RayActorHandleMeta,
    ) -> RayBytes;

    // Runtime Context
    /// Return the current job ID as 4 raw binary bytes.
    pub fn ray_get_job_id() -> RayBytes;
    /// Return the current worker ID as 28 raw binary bytes.
    pub fn ray_get_worker_id() -> RayBytes;
    /// Return the current thread's task ID as 24 raw binary bytes, or a non-null zero-length
    /// buffer when the thread is not executing a worker task.
    pub fn ray_get_task_id() -> RayBytes;
    /// Return the current thread's task name as UTF-8, or a non-null zero-length buffer when
    /// the thread is not executing a worker task.
    pub fn ray_get_task_name() -> RayBytes;
    /// Return the current actor ID as 16 raw binary bytes, or a non-null zero-length buffer
    /// when this process is not an actor.
    pub fn ray_get_actor_id() -> RayBytes;
    /// Return the current actor's name as UTF-8 and write `1` to `has_actor` when this process
    /// is an actor (`0` otherwise; an anonymous actor yields a zero-length buffer with `1`).
    pub fn ray_get_actor_name(has_actor: *mut c_int) -> RayBytes;
    /// Return the bound placement group ID as 18 raw binary bytes, or a non-null zero-length
    /// buffer when none is bound.
    pub fn ray_get_placement_group_id() -> RayBytes;
    /// Return whether the current actor was restarted (`1` yes, `0` no, `-1` error).
    pub fn ray_was_current_actor_restarted_checked() -> c_int;
    /// Return whether child tasks are captured into the placement group (`1` yes, `0` no, `-1` error).
    pub fn ray_should_capture_child_tasks_in_placement_group() -> c_int;
    /// Return whether the current worker task was cancelled (`1` yes, `0` no, `-1` error).
    pub fn ray_is_current_task_canceled() -> c_int;
    /// Return the current node ID as 28 raw binary bytes, or a non-null zero-length buffer in
    /// local mode (requires a patched Ray C++ SDK with `PATCH_REV >= 4`).
    pub fn ray_get_node_id() -> RayBytes;
    /// Return the current node IP address as UTF-8 bytes (requires a patched Ray C++ SDK with
    /// `PATCH_REV >= 4`).
    pub fn ray_get_node_ip_address() -> RayBytes;
    /// Return the visible accelerator IDs map encoded as msgpack `map<str, array<str>>` (requires
    /// a patched Ray C++ SDK with `PATCH_REV >= 4`).
    pub fn ray_get_accelerator_ids() -> RayBytes;
    /// Cancel a running or pending task by object ID (`0` on success, `-1` on error).
    pub fn ray_cancel(
        id_data: *const c_char,
        id_len: usize,
        force_kill: bool,
        recursive: bool,
    ) -> c_int;
    /// Fetch multiple objects in one C call; free the returned array with [`ray_free_bytes_array`].
    pub fn ray_get_many(ids: *const RayBytes, count: usize, timeout_ms: c_int) -> *mut RayBytes;
    /// Free an array of [`RayBytes`] buffers returned by [`ray_get_many`].
    pub fn ray_free_bytes_array(array: *mut RayBytes, count: usize);

    // Metrics
    /// Create a `Gauge` metric handle.
    pub fn ray_gauge_create(
        name: RayBytes,
        description: RayBytes,
        unit: RayBytes,
        tag_keys: *const RayBytes,
        tag_key_count: usize,
    ) -> *mut RayMetric;
    /// Create a `Counter` metric handle.
    pub fn ray_counter_create(
        name: RayBytes,
        description: RayBytes,
        unit: RayBytes,
        tag_keys: *const RayBytes,
        tag_key_count: usize,
    ) -> *mut RayMetric;
    /// Create a `Histogram` metric handle with strictly increasing bucket `boundaries`.
    pub fn ray_histogram_create(
        name: RayBytes,
        description: RayBytes,
        unit: RayBytes,
        boundaries: *const f64,
        boundary_count: usize,
        tag_keys: *const RayBytes,
        tag_key_count: usize,
    ) -> *mut RayMetric;
    /// Create a `Sum` metric handle.
    pub fn ray_sum_create(
        name: RayBytes,
        description: RayBytes,
        unit: RayBytes,
        tag_keys: *const RayBytes,
        tag_key_count: usize,
    ) -> *mut RayMetric;
    /// Return the name of a `RayMetric` handle as UTF-8 bytes.
    pub fn ray_metric_get_name(metric: *const RayMetric) -> RayBytes;
    /// Destroy a `RayMetric` handle created by `ray_*_create`.
    pub fn ray_metric_destroy(metric: *mut RayMetric);
    /// Set a `Gauge` value for the given tag set (`0` on success, `-1` on error).
    pub fn ray_gauge_set(
        metric: *mut RayMetric,
        value: f64,
        tags: *const RayMetricTag,
        tag_count: usize,
    ) -> c_int;
    /// Increment a `Counter` by a finite non-negative `value` (`0` on success, `-1` on error).
    pub fn ray_counter_inc(
        metric: *mut RayMetric,
        value: f64,
        tags: *const RayMetricTag,
        tag_count: usize,
    ) -> c_int;
    /// Observe a sample `value` on a `Histogram` (`0` on success, `-1` on error).
    pub fn ray_histogram_observe(
        metric: *mut RayMetric,
        value: f64,
        tags: *const RayMetricTag,
        tag_count: usize,
    ) -> c_int;
    /// Record a `value` on any `RayMetric` handle (`0` on success, `-1` on error).
    pub fn ray_metric_record(
        metric: *mut RayMetric,
        value: f64,
        tags: *const RayMetricTag,
        tag_count: usize,
    ) -> c_int;

    // Memory Management
    /// Free a single C-allocated `RayBytes` buffer.
    pub fn ray_free_bytes(ptr: *mut RayBytes);
    /// Free a boolean array returned by [`ray_wait`].
    pub fn ray_free_bools(ptr: *mut bool);

    // Error Handling
    /// Read the thread-local last error byte buffer pointer and length (`NULL`/`0` when unset).
    pub fn ray_last_error_bytes(data: *mut *const c_char, len: *mut usize);
    /// Return the thread-local last `ray_error_kind_t` discriminant.
    pub fn ray_last_error_kind() -> c_int;
    /// Clear the thread-local last error message and kind.
    pub fn ray_clear_error();
}

// ─── Error kinds ──────────────────────────────────────────────

/// Class of the last error, mirroring `ray_error_kind_t` in wrapper/ray_c.h.
#[repr(i32)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ErrorKind {
    /// No error recorded on this thread.
    None = 0,
    /// A plain `std::exception`, or a message set without an exception.
    Generic = 1,
    /// `RayException`, the base of Ray's exception hierarchy.
    Ray = 2,
    /// `RayActorException` — actor died, exited, or failed initialization.
    Actor = 3,
    /// `RayTaskException` — remote task failed during execution.
    Task = 4,
    /// `RayWorkerException` — worker process crashed or exited unexpectedly.
    Worker = 5,
    /// `UnreconstructableException` — object was lost and cannot be reconstructed.
    Unreconstructable = 6,
    /// `RayTimeoutException` — wait or get deadline expired.
    Timeout = 7,
    /// Runtime is shutting down: `ray_shutdown` has started or finished; wait for the next `ray_init`.
    Runtime = 8,
    /// Ray marked the object as failed with an error type outside the seven classes translated by
    /// the C++ SDK; recorded by `ray_get` and `ray_get_many` on a zero-length error buffer.
    Unclassified = 9,
    /// The linked Ray C++ SDK does not support the requested capability (for example invoking a
    /// Patched SDK feature when built against an Official PyPI SDK).
    Unsupported = 10,
}

impl ErrorKind {
    /// Map a `ray_error_kind_t` constant; `Generic` for a value this enum does
    /// not know, so the accompanying message keeps its class instead of being
    /// dropped.
    pub fn from_raw(raw: c_int) -> ErrorKind {
        match raw {
            0 => ErrorKind::None,
            2 => ErrorKind::Ray,
            3 => ErrorKind::Actor,
            4 => ErrorKind::Task,
            5 => ErrorKind::Worker,
            6 => ErrorKind::Unreconstructable,
            7 => ErrorKind::Timeout,
            8 => ErrorKind::Runtime,
            9 => ErrorKind::Unclassified,
            10 => ErrorKind::Unsupported,
            _ => ErrorKind::Generic,
        }
    }
}

// ─── Safe wrapper helpers ─────────────────────────────────────

/// RAII guard for a C-allocated single-value byte buffer (`ray_bytes_t`).
/// Frees the underlying memory on Drop through `ray_free_bytes`.
///
/// Only pair this with single-value FFI returns (`ray_put`, `ray_get`, `ray_get_namespace`,
/// actor and placement group lookups, `ray_metric_get_name`, etc.). Arrays returned by
/// `ray_get_many` and their elements are freed together by `ray_free_bytes_array`, and `ray_wait`
/// results are freed by `ray_free_bools`; wrapping an element copied out of such an array and
/// also freeing the array causes a double free.
///
/// Relies on the C-side guarantee that a null pointer always has `len == 0`.
pub struct CBytesGuard {
    inner: RayBytes,
}

impl CBytesGuard {
    /// Wrap an owned single-value `RayBytes` returned from a `ray_*` FFI function.
    ///
    /// # Safety
    ///
    /// `inner` must be an unfreed C-allocated buffer returned by a single-value `ray_*` function
    /// (`ray_put`, `ray_get`, `ray_get_namespace`, etc.). Because `RayBytes` fields are public,
    /// passing a pointer to stack or Rust-heap memory would cause `Drop` to pass a non-`malloc`
    /// pointer to `ray_free_bytes` (`std::free`), which is undefined behavior. Elements copied out
    /// of a `ray_get_many` array are owned by `ray_free_bytes_array` and must not be wrapped here.
    pub unsafe fn from_owned_ffi(inner: RayBytes) -> Option<Self> {
        if inner.data.is_null() {
            None
        } else {
            Some(Self { inner })
        }
    }

    /// Borrow the owned C byte buffer as a Rust slice.
    pub fn as_slice(&self) -> &[u8] {
        unsafe { std::slice::from_raw_parts(self.inner.data as *const u8, self.inner.len) }
    }
}

impl Drop for CBytesGuard {
    fn drop(&mut self) {
        unsafe { ray_free_bytes(&mut self.inner) }
    }
}

/// Convert a Rust string slice into a `CString`, returning `Err(NulError)`
/// if `s` contains an interior NUL byte.
///
/// # Example
///
/// ```no_run
/// use rayrust_sys::to_cstring;
///
/// assert_eq!(to_cstring("127.0.0.1:6379").unwrap().as_bytes(), b"127.0.0.1:6379");
/// assert!(to_cstring("bad\0str").is_err());
/// ```
pub fn to_cstring(s: &str) -> Result<CString, std::ffi::NulError> {
    CString::new(s)
}

/// Read the last error message recorded by the C wrapper on the current thread.
///
/// Returns extracted formatted exception text when the payload is a Ray serialized error buffer,
/// or lossy UTF-8 over the raw bytes otherwise. Returns `None` only when no error is recorded on
/// the current thread.
pub fn last_error() -> Option<String> {
    let mut data: *const c_char = std::ptr::null();
    let mut len: usize = 0;
    unsafe { ray_last_error_bytes(&mut data, &mut len) };
    if data.is_null() {
        return None;
    }
    let bytes = unsafe { std::slice::from_raw_parts(data as *const u8, len) };
    Some(error_payload::render(bytes))
}

/// Clear the last error message and its kind.
pub fn clear_error() {
    unsafe { ray_clear_error() }
}

/// Kind of the last error recorded by the C wrapper on this thread.
pub fn last_error_kind() -> ErrorKind {
    ErrorKind::from_raw(unsafe { ray_last_error_kind() })
}

/// Build a `Vec<RayBytes>` from a slice of byte slices.
///
/// The returned `Vec<RayBytes>` stores **raw pointers into the caller's input slices**; because
/// `RayBytes` carries no lifetime parameter, the compiler cannot enforce the borrow.
///
/// # Caller requirements
///
/// Every input buffer must remain alive until the FFI call completes. The following compiles but
/// hands a dangling pointer to C:
///
/// ```ignore
/// let args = build_args_array(&[&buf]);
/// drop(buf);
/// // pointers inside `args` are now dangling
/// ```
///
/// The returned `Vec<RayBytes>` itself must also remain alive for the duration of the FFI call.
pub fn build_args_array(args: &[&[u8]]) -> Vec<RayBytes> {
    args.iter()
        .map(|b| RayBytes {
            data: b.as_ptr() as *const c_char,
            len: b.len(),
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::to_cstring;

    #[test]
    fn to_cstring_accepts_empty_and_plain_strings() {
        for input in ["", "127.0.0.1:6379", "rayrust_test", " "] {
            let cstr = to_cstring(input).expect("valid string without interior NUL");
            assert_eq!(cstr.as_bytes(), input.as_bytes());
        }
    }

    #[test]
    fn to_cstring_rejects_interior_nul_with_exact_byte_position() {
        let cases: &[(&str, usize)] = &[("\0", 0), ("\0abc", 0), ("a\0b", 1), ("abc\0", 3)];
        for &(input, expected_pos) in cases {
            let err = to_cstring(input).expect_err("string with NUL must return Err");
            assert_eq!(err.nul_position(), expected_pos);
        }
    }
}
