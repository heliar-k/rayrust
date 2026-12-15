//! rayrust — Rust SDK for Ray distributed computing.
//!
//! This crate wraps the Ray C++ SDK via a C ABI layer, providing
//! idiomatic Rust APIs for Ray's core distributed primitives:
//! - Object store (put/get/wait) — sync and async
//! - Remote tasks — sync and async
//! - Cross-language calls (Python tasks + actors)
//! - Actors (`#[actor]` / `#[actor(concurrent)]`, sync and `async fn` methods)
//! - Actor pools (`ActorPool`)
//! - Placement groups
//! - Metrics (Gauge, Counter, Histogram, Sum)
//!
//! ## Quick start
//! ```no_run
//! use rayrust::prelude::*;
//!
//! let ray = Ray::connect(&RayConfig::new("127.0.0.1:6379"))?;
//! let obj = ray.put(&42i32)?;
//! let val: i32 = obj.get()?;
//! // drop(ray) → automatic shutdown
//! # Ok::<(), rayrust::RayError>(())
//! ```
//!
//! ## Actor compile-time constraints
//!
//! A `Send + 'static` struct with `&self`, `&mut self`, or static methods compiles:
//! ```no_run
//! struct SafeActor {
//!     count: i64,
//! }
//!
//! #[rayrust::actor]
//! impl SafeActor {
//!     fn new(start: i64) -> Self {
//!         SafeActor { count: start }
//!     }
//!     fn inc(&mut self, delta: i64) -> i64 {
//!         self.count += delta;
//!         self.count
//!     }
//!     fn get(&self) -> i64 {
//!         self.count
//!     }
//!     fn version() -> i64 {
//!         1
//!     }
//! }
//! fn main() {}
//! ```
//!
//! A struct containing a `!Send` field (such as `std::rc::Rc<i32>`) cannot be stored in `Arc<Mutex<T>>`:
//! ```compile_fail
//! use std::rc::Rc;
//!
//! struct NotSendActor {
//!     inner: Rc<i32>,
//! }
//!
//! #[rayrust::actor]
//! impl NotSendActor {
//!     fn new() -> Self {
//!         NotSendActor { inner: Rc::new(1) }
//!     }
//!     fn get(&self) -> i32 {
//!         *self.inner
//!     }
//! }
//! fn main() {}
//! ```
//!
//! Methods taking `self` by value cannot borrow through a mutex guard:
//! ```compile_fail
//! struct OwnedMethodActor {
//!     value: i32,
//! }
//!
//! #[rayrust::actor]
//! impl OwnedMethodActor {
//!     fn new() -> Self {
//!         OwnedMethodActor { value: 0 }
//!     }
//!     fn consume(self) -> i32 {
//!         self.value
//!     }
//! }
//! fn main() {}
//! ```
//!
//! `unsafe fn` is rejected by both `#[rayrust::remote]` and `#[rayrust::actor]`:
//! ```compile_fail
//! #[rayrust::remote]
//! unsafe fn dangerous(x: i32) -> i32 {
//!     x
//! }
//! fn main() {}
//! ```
//!
//! ```compile_fail
//! struct UnsafeActor;
//!
//! #[rayrust::actor]
//! impl UnsafeActor {
//!     fn new() -> Self {
//!         UnsafeActor
//!     }
//!     unsafe fn danger(&self) -> i32 {
//!         1
//!     }
//! }
//! fn main() {}
//! ```
//!
//! `#[rayrust::remote]` accepts no arguments, and `#[rayrust::actor]` rejects unknown arguments:
//! ```compile_fail
//! #[rayrust::remote(unknown = 1)]
//! fn bad_attr() {}
//! fn main() {}
//! ```
//!
//! ```compile_fail
//! struct BadAttrActor;
//!
//! #[rayrust::actor(name = "custom")]
//! impl BadAttrActor {
//!     fn new() -> Self {
//!         BadAttrActor
//!     }
//! }
//! fn main() {}
//! ```
//!
//! `#[rayrust::actor(concurrent)]` accepts a `Send + Sync + 'static` struct so `&self` methods
//! can execute concurrently:
//! ```no_run
//! struct ConcurrentSafeActor {
//!     count: i64,
//! }
//!
//! #[rayrust::actor(concurrent)]
//! impl ConcurrentSafeActor {
//!     fn new(start: i64) -> Self {
//!         ConcurrentSafeActor { count: start }
//!     }
//!     fn get(&self) -> i64 {
//!         self.count
//!     }
//!     fn inc(&mut self, delta: i64) -> i64 {
//!         self.count += delta;
//!         self.count
//!     }
//! }
//! fn main() {}
//! ```
//!
//! A `Send` but `!Sync` struct (such as one containing `std::cell::RefCell<i32>`) is rejected
//! by `#[rayrust::actor(concurrent)]`:
//! ```compile_fail
//! use std::cell::RefCell;
//!
//! struct NotSyncActor {
//!     inner: RefCell<i32>,
//! }
//!
//! #[rayrust::actor(concurrent)]
//! impl NotSyncActor {
//!     fn new() -> Self {
//!         NotSyncActor { inner: RefCell::new(0) }
//!     }
//!     fn get(&self) -> i32 {
//!         *self.inner.borrow()
//!     }
//! }
//! fn main() {}
//! ```
//!
//! Macro-expanded code (including `#[rayrust::actor]` and `#[rayrust::actor(concurrent)]` with
//! `async fn` constructors, instance methods, and associated functions) does not depend on the
//! `std` prelude and compiles under `#![no_implicit_prelude]`:
//! ```no_run
//! #![no_implicit_prelude]
//! extern crate rayrust;
//! extern crate std;
//!
//! #[rayrust::remote]
//! fn no_prelude_add(a: i32, b: i32) -> i32 {
//!     a + b
//! }
//!
//! struct NoPreludeActor(i32);
//!
//! #[rayrust::actor]
//! impl NoPreludeActor {
//!     fn new(v: i32) -> Self {
//!         Self(v)
//!     }
//!     fn read(self: &Self) -> i32 {
//!         self.0
//!     }
//! }
//!
//! struct NoPreludeAsyncActor(i32);
//!
//! #[rayrust::actor]
//! impl NoPreludeAsyncActor {
//!     async fn new(v: i32) -> Self {
//!         Self(v)
//!     }
//!     async fn add(&mut self, delta: i32) -> i32 {
//!         self.0 += delta;
//!         self.0
//!     }
//!     async fn read(&self) -> i32 {
//!         self.0
//!     }
//!     fn snapshot(&self) -> i32 {
//!         self.0
//!     }
//!     async fn version() -> i32 {
//!         1
//!     }
//! }
//!
//! struct NoPreludeConcurrentAsyncActor(i32);
//!
//! #[rayrust::actor(concurrent)]
//! impl NoPreludeConcurrentAsyncActor {
//!     async fn new(v: i32) -> Self {
//!         Self(v)
//!     }
//!     async fn read(&self) -> i32 {
//!         self.0
//!     }
//!     async fn write(&mut self, delta: i32) -> i32 {
//!         self.0 += delta;
//!         self.0
//!     }
//!     fn snapshot(&self) -> i32 {
//!         self.0
//!     }
//! }
//! fn main() {}
//! ```

pub mod actor_exit;
pub mod actor_pool;
pub(crate) mod actor_registry;
pub mod async_runtime;
pub mod callback;
pub mod error;
pub mod metric;
pub mod object_ref;
pub mod runtime;
pub mod runtime_context;
pub mod serialize;
pub mod task_args;

/// Re-export of the raw FFI crate for macro-generated code.
pub use rayrust_sys as sys;

/// Re-export ctor for macro-generated code.
pub use ctor;

pub use actor_pool::ActorPool;
pub use error::RayError;
pub use metric::{Counter, Gauge, Histogram, Sum};
pub use object_ref::ObjectRef;
pub use runtime::{
    ActorHandle, ActorLifetime, ActorOptions, NodeAffinitySchedulingStrategy, PlacementGroupInfo,
    Ray, RayConfig, TaskOptions,
};
pub use runtime_context::{get_runtime_context, RuntimeContext};
pub use task_args::{TaskArg, TaskArgs};

/// Terminate the currently executing actor intentionally from inside an actor method.
pub use actor_exit::exit_actor;

/// Re-export block_on_async for the `#[remote]` and `#[actor]` proc macros.
pub use async_runtime::block_on_async;

/// Spawn a Tokio task while propagating live local-mode actor reentrancy context, or mark an
/// off-executor blocking thread (`tokio::task::spawn_blocking`) as safe for synchronous waits.
pub use callback::{spawn_in_actor_context, with_blocking_context, ActorContextJoinHandle};

/// Re-export rmpv so users can use `rmpv::Value` for dynamic deserialization
/// without adding rmpv as their own dependency.
pub use rmpv;

/// Re-export the proc macros.
pub use rayrust_macros::{actor, remote};

// ── Serialization (pub — used by macro callbacks in worker process) ──

pub use serialize::{
    deserialize, deserialize_value, deserialize_xlang, deserialize_xlang_value, serialize,
    serialize_xlang,
};

/// Register a Rust actor member function with Ray's `FunctionManager`.
///
/// Intended for handwritten `extern "C"` callbacks and integration tests. Callbacks generated by
/// `#[rayrust::actor]` call [`sys::ray_register_member_function`] directly (using `to_cstring`
/// plus `expect`), so NUL-byte handling and error messages differ between the two paths.
///
/// Must be called before `Ray::connect` or `Ray::local`. Registration acquires the runtime state
/// lock so it cannot race with initialization or worker threads reading the member table.
///
/// # Errors
///
/// - Returns [`RayError::NullByte`] or [`RayError::Ffi`] if `func_name` contains an interior NUL
///   byte or is empty, before reaching C.
/// - Returns [`RayError::Runtime`] if the Ray runtime is already initialized, initializing,
///   shutting down, or running inside a worker process.
pub fn register_member_function(
    func_name: &str,
    callback: extern "C" fn(
        u64,
        *const rayrust_sys::RayBytes,
        usize,
    ) -> rayrust_sys::RayCallbackResult,
) -> Result<(), RayError> {
    if func_name.is_empty() {
        return Err(RayError::Ffi(
            "register_member_function: func_name must not be empty; nothing was registered"
                .to_string(),
        ));
    }
    let name_c = rayrust_sys::to_cstring(func_name)?;
    crate::runtime::register_member_function_locked(&name_c, callback)
}

/// Convenience module for common imports.
pub mod prelude {
    pub use crate::actor_pool::ActorPool;
    pub use crate::error::RayError;
    pub use crate::metric::{Counter, Gauge, Histogram, Sum};
    pub use crate::object_ref::ObjectRef;
    pub use crate::runtime::{
        ActorHandle, ActorLifetime, ActorOptions, NodeAffinitySchedulingStrategy,
        PlacementGroupInfo, Ray, RayConfig, TaskOptions,
    };
    pub use crate::runtime_context::{get_runtime_context, RuntimeContext};
    pub use crate::serialize::{
        deserialize, deserialize_value, deserialize_xlang, deserialize_xlang_value, serialize,
        serialize_xlang,
    };
    pub use crate::task_args::{TaskArg, TaskArgs};
    pub use crate::{
        exit_actor, register_member_function, rmpv, spawn_in_actor_context, with_blocking_context,
        ActorContextJoinHandle,
    };
    pub use rayrust_macros::{actor, remote};
}
