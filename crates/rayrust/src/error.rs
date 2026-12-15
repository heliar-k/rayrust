//! Error types for `rayrust`.
//!
//! # Example
//!
//! ```
//! use rayrust::{deserialize, RayError};
//!
//! // Truncated msgpack int32 produces `MsgpackDecode` with the underlying error as `source()`.
//! let err = deserialize::<i32>(&[0xd2, 0x00]).unwrap_err();
//! assert!(matches!(err, RayError::MsgpackDecode(_)));
//! assert!(std::error::Error::source(&err).is_some());
//!
//! // Trailing bytes after a valid value produce `Serialization`.
//! let err = deserialize::<i32>(&[0x01, 0x02]).unwrap_err();
//! assert!(matches!(err, RayError::Serialization(_)));
//! ```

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

    /// Base `RayException` thrown by Ray itself when the C wrapper does not classify it into
    /// `Actor`, `Task`, `Worker`, `Unreconstructable`, or `Timeout`. Corresponds to
    /// `RAY_ERROR_KIND_RAY`.
    ///
    /// Typical triggers include an empty function name (`RemoteFunctionHolder` throws
    /// `RayException` before any runtime lookup) and `ObjectUnknownOwner` when reading an
    /// unowned object ID. Distinct from [`RayError::Ffi`], which represents refusals originating
    /// in the C wrapper before reaching Ray.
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

    /// Ray stored the value in a trailing pickle5 section (Python's `_serialize_to_msgpack`
    /// does this for objects that msgpack cannot represent).
    ///
    /// Rust cannot decode pickle5 directly, so this variant is separated out as a recoverable
    /// decode failure: callers can branch on it and fetch the raw bytes with
    /// [`ObjectRef::get_raw_bytes`](crate::ObjectRef::get_raw_bytes).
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

    /// Operation requires a capability not present in the linked Ray C++ SDK
    /// (for example calling a Patched SDK API when built against an Official PyPI SDK).
    #[error("Unsupported operation: {0}")]
    Unsupported(String),

    /// Operation timed out waiting for objects or placement groups to become ready.
    #[error("Timed out: {0}")]
    Timeout(String),

    /// A string argument passed across the C ABI contained an interior NUL byte.
    #[error("Null byte in string: {0}")]
    NullByte(#[from] NulError),

    /// Byte data returned from Ray or FFI was not valid UTF-8.
    #[error("UTF-8 conversion error: {0}")]
    Utf8(#[from] Utf8Error),

    /// Msgpack encoding failed; preserves the underlying `source()` chain for downcasting.
    #[error("msgpack encode error: {0}")]
    MsgpackEncode(#[from] rmp_serde::encode::Error),

    /// Msgpack decoding failed; preserves the underlying `source()` chain for downcasting.
    #[error("msgpack decode error: {0}")]
    MsgpackDecode(#[from] rmp_serde::decode::Error),
}
