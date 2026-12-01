//! rayrust — Rust SDK for Ray distributed computing.
//!
//! This crate wraps the Ray C++ SDK via a C ABI layer, providing
//! idiomatic Rust APIs for Ray's core distributed primitives:
//! - Object store (put/get/wait) — sync and async
//! - Remote tasks — sync and async
//! - Cross-language calls (Python tasks + actors)
//! - Actors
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
//! ## Actor 约束（编译期检查）
//!
//! 正常的 `Send + 'static` 结构体与 `&self` / `&mut self` / 无 `self` 方法可通过编译：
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
//! 含 `!Send` 字段（如 `std::rc::Rc<i32>`）的结构体无法跨线程包装进 `Box<Mutex<T>>`：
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
//! 按值接收 `self` 的方法无法在锁守卫内借用：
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
//! `unsafe fn` 不能直接标注 `#[rayrust::remote]` 或放进 `#[rayrust::actor]`：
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
//! 属性宏不接受未知参数：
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
//! 宏展开代码不依赖 `std` prelude，在 `#![no_implicit_prelude]` 下可直接编译：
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
//! fn main() {}
//! ```

pub mod actor_exit;
pub(crate) mod actor_registry;
pub mod async_runtime;
pub mod callback;
pub mod error;
pub mod metric;
pub mod object_ref;
pub mod runtime;
pub mod serialize;
pub mod task_args;

/// Re-export of the raw FFI crate for macro-generated code.
pub use rayrust_sys as sys;

/// Re-export ctor for macro-generated code.
pub use ctor;

pub use error::RayError;
pub use metric::{Counter, Gauge, Histogram, Sum};
pub use object_ref::ObjectRef;
pub use runtime::{
    ActorHandle, ActorLifetime, ActorOptions, PlacementGroupInfo, Ray, RayConfig, TaskOptions,
};
pub use task_args::{TaskArg, TaskArgs};

/// 在当前 actor 的方法里结束它。
pub use actor_exit::exit_actor;

/// Re-export block_on_async for the `#[remote]` proc macro.
pub use async_runtime::block_on_async;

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

/// Register a Rust actor member function with Ray's FunctionManager.
///
/// 供手写 `extern "C"` 回调与集成测试使用；`#[rayrust::actor]` 宏生成的回调不经过
/// 这里，它直接调 [`sys::ray_register_member_function`]（`to_cstring` + `expect`），
/// 所以两者的 NUL 字节处理与错误信息不同。
///
/// 必须在 `Ray::connect` 或 `Ray::local` 之前调用。
///
/// 注册时持有运行时状态锁，与 `Ray::connect` / `Ray::local` 的初始化阶段互斥，
/// 并在运行时已经初始化、正在初始化、正在关闭或处于 worker 进程时返回
/// [`RayError::Runtime`]，避免与 worker 线程无锁读取 FunctionManager 成员表并发。
///
/// # Errors
///
/// - `func_name` 含内部 NUL 字节或为空时返回 [`RayError::NullByte`] /
///   [`RayError::Ffi`]，不进入 C 侧。
/// - Ray 运行时已经初始化（或当前处于 worker 进程）时返回 [`RayError::Runtime`]。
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
    pub use crate::error::RayError;
    pub use crate::metric::{Counter, Gauge, Histogram, Sum};
    pub use crate::object_ref::ObjectRef;
    pub use crate::runtime::{
        ActorHandle, ActorLifetime, ActorOptions, PlacementGroupInfo, Ray, RayConfig, TaskOptions,
    };
    pub use crate::serialize::{
        deserialize, deserialize_value, deserialize_xlang, deserialize_xlang_value, serialize,
        serialize_xlang,
    };
    pub use crate::task_args::{TaskArg, TaskArgs};
    pub use crate::{exit_actor, register_member_function, rmpv};
    pub use rayrust_macros::{actor, remote};
}
