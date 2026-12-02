//! Task and actor argument preparation: value arguments are serialized to msgpack bytes, and
//! reference arguments carry a 28-byte object ID together with a kept-alive handle.
//!
//! [`TaskArg`] describes the types accepted at a single parameter position: values implementing
//! `Serialize`, or references passed as `ObjectRef<T>` (ownership transfer) or `&ObjectRef<T>`
//! (cloned local reference). Macro-generated callers push each argument into [`TaskArgs`] and
//! extract three aligned components before submission: byte payloads, pass-by-reference flags,
//! and the kept-alive handle set.
//!
//! The kept-alive set holds those references until the submission FFI call returns. For sync
//! callers the reference only needs to live until submission returns; for `'static` async
//! callers, the kept-alive set travels inside the future so dropping the original handle before
//! polling cannot release the owner early. Serialization, ID length, and unowned-ID errors are
//! recorded lazily in [`TaskArgs`] so [`TaskArgs::into_parts`] returns the first recorded error
//! at submission time.
//!
//! ## Reference argument forms
//!
//! - `ObjectRef<T>` by value moves the handle and its local reference into the kept-alive set
//!   without changing the reference count.
//! - `&ObjectRef<T>` by borrow clones one local reference into the kept-alive set and releases it
//!   after submission, leaving the caller's handle intact.
//!
//! Both forms pass the same guard: the ID must be 28 bytes long, must be owned by this process
//! (`ObjectRef::counts_reference`), and must be a non-XLANG object (`!obj.is_xlang()`). Unowned
//! or reconstructed IDs are rejected with [`RayError::Runtime`] (handing them to Ray would abort
//! in `GetOwnerAddressOrDie` in cluster mode or hang in local mode). XLANG handles are rejected
//! with [`RayError::Serialization`] because C++ workers do not strip the 9-byte XLANG header for
//! C++/Rust callers.
//!
//! ## Unsupported shapes
//!
//! Declaring `ObjectRef<T>` as a parameter on the worker side is rejected at compile time:
//! workers receive the resolved value, and `ObjectRef` does not implement `Deserialize`.
//!
//! ```compile_fail
//! use rayrust::prelude::*;
//!
//! #[rayrust::remote]
//! fn takes_ref(r: ObjectRef<i32>) -> i32 {
//!     r.id().len() as i32
//! }
//! # fn main() {}
//! ```
//!
//! Passing a container of references (`Vec<ObjectRef<i32>>`) for a `Vec<i32>` parameter is also
//! rejected at the [`TaskArg`] boundary:
//!
//! ```compile_fail
//! use rayrust::prelude::*;
//!
//! #[rayrust::remote]
//! fn sum_list(numbers: Vec<i32>) -> i32 {
//!     numbers.iter().sum()
//! }
//!
//! fn main() -> Result<(), RayError> {
//!     let ray = Ray::connect(&RayConfig::new("127.0.0.1:6379"))?;
//!     let one = ray.put(&1i32)?;
//!     let list = vec![one];
//!     let _ = sum_list_remote(&ray, list)?;
//!     Ok(())
//! }
//! ```
//!
//! ## Passing an `ObjectRef` for a value parameter
//!
//! ```no_run
//! use rayrust::prelude::*;
//!
//! #[rayrust::remote]
//! fn add(a: i32, b: i32) -> i32 {
//!     a + b
//! }
//!
//! fn main() -> Result<(), RayError> {
//!     let ray = Ray::connect(&RayConfig::new("127.0.0.1:6379"))?;
//!     let b = ray.put(&40i32)?;
//!     // Borrow: caller keeps `b`; the caller clones one local reference until submission returns.
//!     let sum: ObjectRef<i32> = add_remote(&ray, 2, &b)?;
//!     println!("add(2, put(40)) = {}", sum.get()?);
//!
//!     // Move: transfers `b` into the kept-alive set for submission.
//!     let sum: ObjectRef<i32> = add_remote(&ray, 2, b)?;
//!     println!("add(2, b) = {}", sum.get()?);
//!     Ok(())
//! }
//! ```

use serde::Serialize;

use crate::error::RayError;
use crate::object_ref::{ObjectRef, OBJECT_ID_LEN};
use crate::serialize::serialize;

/// Prepared argument list for a single remote task or actor method call.
///
/// `data[i]` holds the bytes passed across C for argument `i`, `is_ref[i]` marks whether it is
/// an object ID, and `held` retains local references until submission completes. Serialization or
/// reference-guard errors are recorded lazily and [`TaskArgs::into_parts`] returns the first one.
#[derive(Debug, Default)]
pub struct TaskArgs {
    data: Vec<Vec<u8>>,
    is_ref: Vec<bool>,
    held: Vec<ObjectRef<()>>,
    error: Option<RayError>,
}

impl TaskArgs {
    /// Create an empty argument list.
    pub fn new() -> Self {
        TaskArgs::default()
    }

    /// Number of successfully prepared arguments.
    pub fn len(&self) -> usize {
        self.data.len()
    }

    /// Returns `true` if no arguments have been prepared yet.
    pub fn is_empty(&self) -> bool {
        self.data.is_empty()
    }

    /// Split into `(data, is_ref, held)` for submission, or return the first recorded error.
    ///
    /// Callers must keep the returned `held` vector alive until the submission FFI call returns.
    pub fn into_parts(mut self) -> Result<(Vec<Vec<u8>>, Vec<bool>, Vec<ObjectRef<()>>), RayError> {
        self.check_layout();
        match self.error {
            Some(error) => Err(error),
            None => Ok((self.data, self.is_ref, self.held)),
        }
    }

    /// 已经有 `data`/`is_ref` 两段的入口用：把现成的参数包成 `TaskArgs`。
    ///
    /// 这样的参数表没有保活集合，也不经过 `reference_arg_error` 的校验：调用方自己
    /// 保证每个标记为引用的 id 是本进程持有的句柄（不是来路不明的 28 字节）、不是
    /// XLANG 引用，并在提交的 FFI 调用返回前保活这些对象。两段长度对不上时记下
    /// 错误，`into_parts` 返回它。
    #[doc(hidden)]
    pub fn from_raw(data: Vec<Vec<u8>>, is_ref: Vec<bool>) -> Self {
        let mut args = TaskArgs {
            data,
            is_ref,
            held: Vec::new(),
            error: None,
        };
        args.check_layout();
        args
    }

    /// 记下第一个错误，后面的错误不再覆盖它。
    fn record(&mut self, error: RayError) {
        if self.error.is_none() {
            self.error = Some(error);
        }
    }

    /// `data` 与 `is_ref` 必须一一对应；对不上就是调用方拼错了参数表。
    /// 空的 `is_ref` 是例外：与同步入口 `check_is_ref_len` 的约定一致，它表示
    /// 「每个参数都按值传递」，FFI 层把空标志表映射成 (NULL, 0)。
    fn check_layout(&mut self) {
        if self.is_ref.is_empty() {
            self.is_ref.resize(self.data.len(), false);
            return;
        }
        if self.data.len() != self.is_ref.len() {
            self.record(RayError::Ffi(format!(
                "task args are inconsistent: {} value buffers but {} pass-by-reference flags",
                self.data.len(),
                self.is_ref.len()
            )));
        }
    }
}

/// Type accepted at a parameter position of type `T`: either a `Serialize` value or an
/// `ObjectRef<T>` / `&ObjectRef<T>`.
///
/// Reference arguments must satisfy three rules:
/// 1. The object ID must be exactly 28 bytes wide (otherwise [`RayError::Ffi`]).
/// 2. The handle must hold a live local reference in this process (`put`, task call, or actor
///    call); reconstructed, fabricated, or worker-returned 28-byte IDs are rejected with
///    [`RayError::Runtime`].
/// 3. The handle must not be an XLANG object (`!obj.is_xlang()`), because C++ workers do not
///    strip the 9-byte XLANG header for C++/Rust tasks (`RayError::Serialization`). To pass an
///    object reference to Python, pass `obj.id()` with `is_ref = true` to
///    `Ray::task_call_python` / `Ray::actor_call_python`.
///
/// Separately, returning raw ID bytes from a Rust task does not transfer nested-reference owner
/// metadata to the driver; see the [`crate::object_ref`] module documentation for details.
pub trait TaskArg<T> {
    /// Push `self` as an argument of type `T` into `args`.
    fn push_arg(self, args: &mut TaskArgs);
}

impl<T: Serialize> TaskArg<T> for T {
    fn push_arg(self, args: &mut TaskArgs) {
        match serialize(&self) {
            Ok(bytes) => {
                args.data.push(bytes);
                args.is_ref.push(false);
            }
            Err(error) => args.record(error),
        }
    }
}

impl<T> TaskArg<T> for ObjectRef<T> {
    fn push_arg(self, args: &mut TaskArgs) {
        if let Some(error) = reference_arg_error(&self) {
            args.record(error);
            // 句柄连同它的本地引用移入 held，随 into_parts 一并释放。
            args.held.push(self.cast());
            return;
        }
        args.data.push(self.id().to_vec());
        args.is_ref.push(true);
        // 句柄连同它的本地引用一起转移，不额外加减。
        args.held.push(self.cast());
    }
}

impl<'a, T> TaskArg<T> for &'a ObjectRef<T> {
    fn push_arg(self, args: &mut TaskArgs) {
        if let Some(error) = reference_arg_error(self) {
            args.record(error);
            return;
        }
        args.data.push(self.id().to_vec());
        args.is_ref.push(true);
        // 克隆加一个本地引用，随保活集合一起释放；调用方原句柄不动。
        args.held.push(self.clone().cast());
    }
}

/// 一个引用参数要先过的三道关：id 长度、本进程是否持有它、是否为非跨语言载荷。
fn reference_arg_error<T>(obj: &ObjectRef<T>) -> Option<RayError> {
    if obj.id().len() != OBJECT_ID_LEN {
        // 长度不对的 id 交给 C++ 侧会被 `ObjectID::FromBinary` 的 `RAY_CHECK`
        // 终止进程（`src/ray/common/id.h:430-440`），在这里先拦成错误。
        return Some(RayError::Ffi(format!(
            "object id must be {} bytes, got {} bytes",
            OBJECT_ID_LEN,
            obj.id().len()
        )));
    }
    if !obj.counts_reference() {
        return Some(RayError::Runtime(format!(
            "object id {} is not a reference this process holds; pass a handle returned by put or by a task/actor call",
            obj.id_hex()
        )));
    }
    if obj.is_xlang() {
        return Some(RayError::Serialization(format!(
            "object id {} carries a cross-language payload (XLANG header) and cannot be passed by reference to a Rust task or actor method: TaskExecutor::ExecuteTask does not strip the 9-byte XLANG header for C++ callers; pass a handle from Ray::put or pass this id to Python via task_call_python / actor_call_python",
            obj.id_hex()
        )));
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;

    /// 发布/撤掉代次是进程级状态，测试线程并行跑会互相踩：拿 object_ref 里那把锁
    /// 把自己串起来。
    fn epoch_guard() -> std::sync::MutexGuard<'static, ()> {
        crate::object_ref::EPOCH_TEST_LOCK
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    #[test]
    fn value_args_are_serialized_and_not_marked_as_refs() {
        let mut args = TaskArgs::new();
        TaskArg::<i32>::push_arg(7i32, &mut args);
        TaskArg::<String>::push_arg("hi".to_string(), &mut args);
        assert_eq!(args.len(), 2);
        let (data, is_ref, held) = args.into_parts().expect("两个值参数都序列化成功");
        assert_eq!(data.len(), 2);
        assert_eq!(is_ref, vec![false, false]);
        assert!(held.is_empty(), "值参数不进保活集合");
        assert_eq!(crate::serialize::deserialize::<i32>(&data[0]).unwrap(), 7);
        assert_eq!(
            crate::serialize::deserialize::<String>(&data[1]).unwrap(),
            "hi"
        );
    }

    /// 按值传的引用把句柄本身转移进保活集合：不额外加引用，所以不需要运行时也能跑。
    #[test]
    fn a_by_value_reference_is_held_in_the_slot() {
        let _guard = epoch_guard();
        let epoch = crate::object_ref::publish_live_epoch();
        let id = vec![3u8; OBJECT_ID_LEN];
        let obj: ObjectRef<i32> = ObjectRef::from_call_id(id.clone());
        let mut args = TaskArgs::new();
        TaskArg::<i32>::push_arg(obj, &mut args);
        let parts = args.into_parts();
        // 先撤代次：下面 drop 保活句柄时不再进入 Ray（测试进程没有运行时）。
        crate::object_ref::retract_live_epoch();
        assert!(epoch != 0, "代次表没有发布成功");
        let (data, is_ref, held) = parts.expect("本进程持有的 28 字节引用可以当引用参数");
        assert_eq!(data, vec![id.clone()]);
        assert_eq!(is_ref, vec![true]);
        assert_eq!(held.len(), 1);
        assert_eq!(held[0].id(), id.as_slice());
        drop(held);
    }

    /// 一个序列化一定失败的值：非 UTF-8 的路径，`Path` 的 `Serialize` 直接报错。
    fn unserializable_path() -> std::path::PathBuf {
        use std::os::unix::ffi::OsStrExt;
        std::path::PathBuf::from(std::ffi::OsStr::from_bytes(b"\xff"))
    }

    #[test]
    fn a_serialization_error_is_kept_until_into_parts() {
        let mut args = TaskArgs::new();
        TaskArg::<std::path::PathBuf>::push_arg(unserializable_path(), &mut args);
        assert!(args.is_empty(), "序列化失败时不该留下半个参数");
        match args.into_parts() {
            Err(RayError::MsgpackEncode(_)) => {}
            Err(other) => panic!("返回了别的错误变体: {}", other),
            Ok(_) => panic!("序列化失败却拿到了参数"),
        }
    }

    #[test]
    fn a_27_byte_id_is_rejected_as_a_ref_arg() {
        let obj: ObjectRef<i32> = ObjectRef::from(vec![0u8; OBJECT_ID_LEN - 1]);
        let mut by_ref = TaskArgs::new();
        TaskArg::<i32>::push_arg(&obj, &mut by_ref);
        let mut by_value = TaskArgs::new();
        TaskArg::<i32>::push_arg(obj, &mut by_value);
        for (label, args) in [("借用", by_ref), ("按值", by_value)] {
            match args.into_parts() {
                Err(RayError::Ffi(msg)) => assert_eq!(
                    msg, "object id must be 28 bytes, got 27 bytes",
                    "{} 的错误消息不对",
                    label
                ),
                Err(other) => panic!("{} 返回了别的错误变体: {}", label, other),
                Ok(_) => panic!("{}：27 字节的 id 被当成了引用参数", label),
            }
        }
    }

    #[test]
    fn a_rebuilt_28_byte_id_is_rejected_as_a_ref_arg() {
        let obj: ObjectRef<i32> = ObjectRef::from(vec![7u8; OBJECT_ID_LEN]);
        let mut by_ref = TaskArgs::new();
        TaskArg::<i32>::push_arg(&obj, &mut by_ref);
        let mut by_value = TaskArgs::new();
        TaskArg::<i32>::push_arg(obj, &mut by_value);
        for (label, args) in [("借用", by_ref), ("按值", by_value)] {
            match args.into_parts() {
                Err(RayError::Runtime(msg)) => {
                    assert!(
                        msg.contains("is not a reference this process holds"),
                        "{} 的消息看不出原因: {}",
                        label,
                        msg
                    )
                }
                Err(other) => panic!("{} 返回了别的错误变体: {}", label, other),
                Ok(_) => panic!("{}：来路不明的 28 字节 id 被当成了引用参数", label),
            }
        }
    }

    #[test]
    fn an_xlang_reference_is_rejected_by_value_and_by_borrow() {
        let _guard = epoch_guard();
        let epoch = crate::object_ref::publish_live_epoch();
        let id = vec![9u8; OBJECT_ID_LEN];
        let obj: ObjectRef<i32> = ObjectRef::from_call_xlang(id);
        let expected_hex = obj.id_hex();

        let mut by_ref = TaskArgs::new();
        TaskArg::<i32>::push_arg(&obj, &mut by_ref);
        let mut by_value = TaskArgs::new();
        TaskArg::<i32>::push_arg(obj, &mut by_value);

        crate::object_ref::retract_live_epoch();
        assert!(epoch != 0, "代次表没有发布成功");
        assert!(by_ref.is_empty(), "被拒的借用跨语言引用不该写入参数缓冲区");
        assert!(
            by_value.is_empty(),
            "被拒的按值跨语言引用不该写入参数缓冲区"
        );

        for (label, args) in [("借用", by_ref), ("按值", by_value)] {
            match args.into_parts() {
                Err(RayError::Serialization(msg)) => {
                    assert!(
                        msg.contains(&expected_hex),
                        "{} 的错误消息未包含对象 id: {}",
                        label,
                        msg
                    );
                    assert!(
                        msg.contains("carries a cross-language payload (XLANG header)"),
                        "{} 的错误消息未说明跨语言载荷原因: {}",
                        label,
                        msg
                    );
                }
                Err(other) => panic!("{} 返回了别的错误变体: {}", label, other),
                Ok(_) => panic!("{}：跨语言 ObjectRef 被放行给 Rust 任务", label),
            }
        }
    }

    #[test]
    fn the_first_error_wins() {
        let obj: ObjectRef<i32> = ObjectRef::from(vec![0u8; 27]);
        let mut args = TaskArgs::new();
        TaskArg::<i32>::push_arg(&obj, &mut args);
        TaskArg::<std::path::PathBuf>::push_arg(unserializable_path(), &mut args);
        match args.into_parts() {
            Err(RayError::Ffi(_)) => {}
            Err(other) => panic!("返回了别的错误变体: {}", other),
            Ok(_) => panic!("两个参数都坏了却拿到了参数"),
        }
    }

    #[test]
    fn from_raw_never_carries_an_error() {
        let args = TaskArgs::from_raw(vec![vec![1, 2, 3]], vec![true]);
        assert_eq!(args.len(), 1);
        assert!(!args.is_empty());
        let (data, is_ref, held) = args.into_parts().expect("from_raw 的两段长度一致");
        assert_eq!(data, vec![vec![1, 2, 3]]);
        assert_eq!(is_ref, vec![true]);
        assert!(held.is_empty(), "from_raw 不带保活集合");
    }

    #[test]
    fn from_raw_with_mismatched_lengths_is_rejected() {
        let args = TaskArgs::from_raw(vec![vec![1], vec![2]], vec![true]);
        match args.into_parts() {
            Err(RayError::Ffi(msg)) => assert!(
                msg.contains("2 value buffers but 1 pass-by-reference flags"),
                "消息看不出长度对不上: {}",
                msg
            ),
            Err(other) => panic!("返回了别的错误变体: {}", other),
            Ok(_) => panic!("两段长度不一致却分出了参数"),
        }
    }
}
