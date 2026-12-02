//! Error types for rayrust.

use std::ffi::NulError;
use std::str::Utf8Error;

use thiserror::Error;

/// Error type returned by `rayrust` operations.
#[derive(Error, Debug)]
#[non_exhaustive]
pub enum RayError {
    /// Ray runtime lifecycle or state error (for example uninitialized runtime,
    /// conflicting `RayConfig`, shutdown in progress, or calling `Ray::connect`
    /// inside a worker process).
    #[error("Ray runtime error: {0}")]
    Runtime(String),

    /// Payload or argument serialization/deserialization error (for example
    /// trailing bytes, invalid XLANG header, or passing an XLANG `ObjectRef`
    /// to a Rust task/actor).
    #[error("Serialization error: {0}")]
    Serialization(String),

    /// C ABI wrapper or input validation error (for example invalid ID length,
    /// malformed JSON options, out-of-range `ActorOptions`, or unsupported
    /// local-mode operation). Corresponds to `RAY_ERROR_KIND_GENERIC`.
    #[error("FFI error: {0}")]
    Ffi(String),

    /// Ray 自己抛出的 `RayException` 基类：C 包装层没有把它归入 Actor、Task、
    /// Worker、Unreconstructable、Timeout 这五种更具体的类别。对应 `RAY_ERROR_KIND_RAY`。
    ///
    /// 典型场景是空函数名：`task_call("", ...)` 与 `actor_call(.., "", ..)` 在 C 侧由
    /// `RemoteFunctionHolder` 的构造函数抛出 `RayException`，在任何运行时查询之前
    /// 拒绝。与 [`RayError::Ffi`] 的区别在于拒绝来自 Ray 的接口层，调用方可以据此把
    /// 「参数被 Ray 拒绝」与「参数在进入 Ray 之前就被 C 包装层拒绝」分开处理。
    #[error("Ray error: {0}")]
    Ray(String),

    /// Requested object could not be found in the object store.
    #[error("Object not found: {0}")]
    ObjectNotFound(String),

    /// Ray actor error (for example actor died, exited, or failed initialization).
    #[error("Actor error: {0}")]
    Actor(String),

    /// Remote task execution failed (carries the extracted exception message or
    /// Python traceback when available).
    #[error("Task error: {0}")]
    Task(String),

    /// Ray worker process failed or crashed while running a task.
    #[error("Worker error: {0}")]
    Worker(String),

    /// Object was evicted or lost and cannot be reconstructed by Ray.
    #[error("Unreconstructable object: {0}")]
    Unreconstructable(String),

    /// Ray failed the object with an error type the C++ SDK does not
    /// translate: either a zero-length object that records no error text, or an
    /// error frame whose recorded text is extracted before decoding.
    #[error("Unclassified error: {0}")]
    Unclassified(String),

    /// Ray 把值存在 pickle5 段里（Python 的 `_serialize_to_msgpack` 对 msgpack
    /// 表达不了的对象这样做）。这段字节 Rust 解不了，但原始字节仍然可读：用
    /// `ObjectRef::get_raw_bytes` 取回后自行反序列化。
    ///
    /// 单独一个变体，因为这是唯一可恢复的解码失败：调用方可以据此分支，而不必
    /// 去匹配错误文本。
    #[error(
        "Ray stored the value in a pickle5 section: {msgpack_len} msgpack bytes followed by \
         {pickle_len} bytes of pickle5; Rust cannot decode pickle5, read the raw bytes with \
         ObjectRef::get_raw_bytes"
    )]
    Pickle5Section {
        /// Length in bytes of the leading msgpack section.
        msgpack_len: usize,
        /// Length in bytes of the trailing pickle5 section that Rust cannot decode.
        pickle_len: usize,
    },

    /// Operation timed out waiting for objects or placement groups to become ready.
    #[error("Timed out: {0}")]
    Timeout(String),

    /// A string argument passed across the C ABI contained an interior NUL byte.
    #[error("Null byte in string: {0}")]
    NullByte(#[from] NulError),

    /// Byte data returned from Ray or FFI was not valid UTF-8.
    #[error("UTF-8 conversion error: {0}")]
    Utf8(#[from] Utf8Error),

    /// msgpack 编码失败。单独变体是为了保留底层错误的 `source()` 链：调用方可以
    /// `downcast` 到底层的 `std::io::Error`，而不是只拿到一段字符串。
    #[error("msgpack encode error: {0}")]
    MsgpackEncode(#[from] rmp_serde::encode::Error),

    /// msgpack 解码失败，同上。
    #[error("msgpack decode error: {0}")]
    MsgpackDecode(#[from] rmp_serde::decode::Error),
}
