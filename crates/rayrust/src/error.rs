//! Error types for rayrust.

use std::ffi::NulError;
use std::str::Utf8Error;

use thiserror::Error;

#[derive(Error, Debug)]
#[non_exhaustive]
pub enum RayError {
    #[error("Ray runtime error: {0}")]
    Runtime(String),

    #[error("Serialization error: {0}")]
    Serialization(String),

    #[error("FFI error: {0}")]
    Ffi(String),

    #[error("Object not found: {0}")]
    ObjectNotFound(String),

    #[error("Actor error: {0}")]
    Actor(String),

    #[error("Task error: {0}")]
    Task(String),

    #[error("Worker error: {0}")]
    Worker(String),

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
        msgpack_len: usize,
        pickle_len: usize,
    },

    #[error("Timed out: {0}")]
    Timeout(String),

    #[error("Null byte in string: {0}")]
    NullByte(#[from] NulError),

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
