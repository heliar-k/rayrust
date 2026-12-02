//! Serialization bridge between Rust and the Ray C++ SDK.
//!
//! The Ray C++ SDK uses msgpack for serialization; `rayrust` uses `rmp-serde` to produce
//! compatible msgpack bytes.
//!
//! ## Cross-language payloads
//!
//! Payloads carrying `XLANG` or `PYTHON` metadata start with a 9-byte header: the first value is
//! the msgpack section length encoded as a msgpack integer (1, 2, 3, or 5 bytes for positive
//! fixint / `0xcc` / `0xcd` / `0xce`, or all 9 bytes for `0xcf` when the msgpack section reaches
//! 4 GiB). Any remaining header bytes are uninitialized padding in Python-produced payloads
//! (Ray's `LocalMemoryBuffer`), whereas [`serialize_xlang`] zero-fills them.
//!
//! That declared length covers only the msgpack section. Python's `_serialize_to_msgpack`
//! places objects that msgpack cannot represent (including Python tuples, since Ray sets
//! `strict_types=True`) into a trailing pickle5 section and switches metadata to `PYTHON`, so the
//! declared length is smaller than `data.len() - 9`.
//!
//! `RAW` payloads (Python tasks returning `bytes`) carry no 9-byte header: `NativeObjectStore::GetRaw`
//! wraps the raw bytes in a msgpack `bin` frame (`0xc4` / `0xc5` / `0xc6`), which is decoded
//! directly through the headerless path.
//!
//! Because the public C++ SDK discards object metadata after exception checks, decoding inspects
//! payload shape:
//! - Declared length equals the remaining bytes: the payload is pure msgpack and must be consumed
//!   completely by a single value (trailing bytes return [`RayError::Serialization`]).
//! - Declared length is smaller than the remaining bytes: a trailing pickle5 section is present;
//!   [`deserialize_xlang`] and [`deserialize_xlang_value`] return [`RayError::Pickle5Section`]
//!   with both section lengths so callers can read raw bytes with
//!   [`ObjectRef::get_raw_bytes`](crate::ObjectRef::get_raw_bytes).
//! - Declared length exceeds the remaining bytes: returns [`RayError::Serialization`].
//!
//! All four public decoders ([`deserialize`], [`deserialize_value`], [`deserialize_xlang`], and
//! [`deserialize_xlang_value`]) require the msgpack section to be completely consumed by a single
//! value; any trailing bytes return [`RayError::Serialization`].
//!
//! Decoding object fetch entry points (`get`, `get_timeout`, `get_value*`, `get_*_async`, and
//! `get_many*`) check `rayrust_sys::error_payload::extract` before msgpack decoding: if the
//! buffer matches Ray's untranslated error frame (`9 + N` bytes wrapping a protobuf `RayException`
//! or `RayErrorInfo`), it is reported as [`RayError::Unclassified`] carrying the extracted text
//! rather than falling into the msgpack decoder. [`ObjectRef::get_raw_bytes`](crate::ObjectRef::get_raw_bytes)
//! returns non-empty raw payloads directly without running error-frame recognition.
//!
//! For dynamic deserialization when the exact Python return type is unknown at compile time, use
//! `rmpv::Value` (msgpack's equivalent of `serde_json::Value`).
//!
//! ## Example
//!
//! ```
//! use rayrust::{
//!     deserialize, deserialize_value, deserialize_xlang, serialize, serialize_xlang,
//! };
//!
//! let bytes = serialize(&vec![1i64, 2, 3])?;
//! assert_eq!(deserialize::<Vec<i64>>(&bytes)?, vec![1, 2, 3]);
//!
//! let xlang = serialize_xlang(&"hello".to_string())?;
//! assert_eq!(deserialize_xlang::<String>(&xlang)?, "hello");
//!
//! let dyn_val = deserialize_value(&bytes)?;
//! assert_eq!(dyn_val.as_array().map(|a| a.len()), Some(3));
//! # Ok::<(), rayrust::RayError>(())
//! ```

use serde::Serialize;

use crate::error::RayError;

/// XLANG 头长度，与 Ray 的 `kMessagePackOffset` / `XLANG_HEADER_LEN` 一致。
const XLANG_HEADER_LEN: usize = 9;

/// Serialize a value to msgpack bytes.
pub fn serialize<T: Serialize>(value: &T) -> Result<Vec<u8>, RayError> {
    let mut buf = Vec::new();
    value.serialize(&mut rmp_serde::Serializer::new(&mut buf))?;
    Ok(buf)
}

/// 探测 `rmp_serde::Deserializer` 是否已经到达输入切片末尾，不继续解析后续元素。
struct TrailingByteProbe;

impl<'de> serde::de::Visitor<'de> for TrailingByteProbe {
    type Value = ();

    fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("end of msgpack slice")
    }

    fn visit_none<E: serde::de::Error>(self) -> Result<Self::Value, E> {
        Ok(())
    }

    fn visit_some<D: serde::Deserializer<'de>>(
        self,
        _deserializer: D,
    ) -> Result<Self::Value, D::Error> {
        Ok(())
    }
}

fn check_depth(data: &[u8], context: &str) -> Result<(), RayError> {
    let depth = msgpack_nesting_depth(data).map_err(|_| {
        RayError::Serialization(format!(
            "{context}: payload contains a reserved msgpack marker"
        ))
    })?;
    if depth > MAX_MSGPACK_DEPTH {
        return Err(RayError::Serialization(format!(
            "{context}: msgpack nesting depth {depth} exceeds the limit {}",
            MAX_MSGPACK_DEPTH
        )));
    }
    Ok(())
}

/// msgpack 嵌套深度上限：`read_value_ref` 是无深度限制的递归下降解析器，几十 KB 的
/// 嵌套 array 标记就能把默认线程的 8 MB 栈耗尽；异步路径跑在 `spawn_blocking` 的
/// 更小栈上，门槛更低。远端对象的字节是外部输入（Python worker 或集群内其它节点），
/// 栈溢出是整个进程的 SIGSEGV，无法变成 `RayError`，所以解析前先做非递归的深度检查。
const MAX_MSGPACK_DEPTH: usize = 128;

/// 非递归地计算 `data` 首个 msgpack 值的最大嵌套深度。
///
/// 只看标记字节做深度检查，不在这一层校验载荷的完整性：截断的载荷在这层不报错，
/// 后续解码器自会报错。
fn msgpack_nesting_depth(data: &[u8]) -> Result<usize, ()> {
    // 栈里存的是「这个容器还剩多少个元素待消费」；元素计数本身不占深度。
    let mut stack: Vec<u64> = Vec::new();
    let mut max_depth = 0usize;
    let mut remaining = data;
    // 首个顶层值消费完后，剩下的字节是尾随数据：深度检查到此为止，
    // 尾长的报告交给真正的解码器。
    let mut first_value_done = false;
    loop {
        // 先弹掉已经消费完的容器。
        while let Some(&0) = stack.last() {
            stack.pop();
        }
        if stack.is_empty() && first_value_done {
            return Ok(max_depth);
        }
        let marker = match remaining.first() {
            Some(&m) => m,
            None => return Ok(max_depth),
        };
        // 消费掉一个待处理的元素槽。
        if let Some(last) = stack.last_mut() {
            *last -= 1;
        }
        remaining = &remaining[1..];
        if stack.is_empty() {
            first_value_done = true;
        }
        fn skip_fixed(n: usize, rest: &[u8]) -> &[u8] {
            if rest.len() < n {
                // 载荷截断：深度检查到此为止，剩下的交给真正的解码器。
                &[]
            } else {
                &rest[n..]
            }
        }
        fn read_len(len_len: usize, rest: &[u8]) -> Option<(u64, &[u8])> {
            if rest.len() < len_len {
                return None;
            }
            let (len_bytes, rest) = rest.split_at(len_len);
            let mut v = 0u64;
            for &b in len_bytes {
                v = (v << 8) | b as u64;
            }
            Some((v, rest))
        }
        match marker {
            0x00..=0x7f | 0xe0..=0xff => {}              // 正/负 fixint
            0xc0 | 0xc2 | 0xc3 => {}                     // nil/bool
            0xa0..=0xbf => {                             // fixstr：长度是低 5 位
                remaining = skip_fixed((marker & 0x1f) as usize, remaining);
            }
            0x80..=0x8f => {                             // fixmap：键与值各占一个元素槽
                stack.push(((marker & 0x0f) as u64) * 2);
                max_depth = max_depth.max(stack.len());
            }
            0x90..=0x9f => {                             // fixarray
                stack.push((marker & 0x0f) as u64);
                max_depth = max_depth.max(stack.len());
            }
            0xc4 | 0xc5 | 0xc6 => {                      // bin8/16/32
                let len_len = 1usize << (marker - 0xc4);
                if let Some((len, rest)) = read_len(len_len, remaining) {
                    remaining = skip_fixed(len as usize, rest);
                } else {
                    remaining = &[];
                }
            }
            0xc7 | 0xc8 | 0xc9 => {                      // ext8/16/32：[len 字段][1 字节类型][len 字节数据]
                let len_len = 1usize << (marker - 0xc7);
                if let Some((len, rest)) = read_len(len_len, remaining) {
                    // len 是数据字节数；另加 1 字节类型。len 超出 usize 或剩余输入时
                    // 由 skip_fixed 截断到输入末尾，深度扫描到此结束。
                    let skip = usize::try_from(len)
                        .unwrap_or(usize::MAX)
                        .saturating_add(1);
                    remaining = skip_fixed(skip, rest);
                } else {
                    remaining = &[];
                }
            }
            0xca | 0xcb | 0xcc | 0xcd | 0xce | 0xcf => {  // f32/f64/u8/u16/u32/u64
                let n = match marker {
                    0xca => 4,
                    0xcb => 8,
                    0xcc => 1,
                    0xcd => 2,
                    0xce => 4,
                    _ => 8,
                };
                remaining = skip_fixed(n, remaining);
            }
            0xd0 | 0xd1 | 0xd2 | 0xd3 => {               // i8/i16/i32/i64
                remaining = skip_fixed(1usize << (marker - 0xd0), remaining);
            }
            0xd4..=0xd8 => {                             // fixext1/2/4/8/16：类型字节 + 定长数据
                remaining = skip_fixed(1 + (1usize << (marker - 0xd4)), remaining);
            }
            0xd9 | 0xda | 0xdb => {                      // str8/16/32
                let len_len = 1usize << (marker - 0xd9);
                if let Some((len, rest)) = read_len(len_len, remaining) {
                    remaining = skip_fixed(len as usize, rest);
                } else {
                    remaining = &[];
                }
            }
            0xdc | 0xdd => {                             // array16/32（2/4 字节长度）
                let len_len = 2usize << (marker - 0xdc);
                if let Some((len, rest)) = read_len(len_len, remaining) {
                    stack.push(len);
                    max_depth = max_depth.max(stack.len());
                    remaining = rest;
                } else {
                    remaining = &[];
                }
            }
            0xde | 0xdf => {                             // map16/32（2/4 字节长度）
                let len_len = 2usize << (marker - 0xde);
                if let Some((len, rest)) = read_len(len_len, remaining) {
                    let elements = len.checked_mul(2).ok_or(())?;
                    stack.push(elements);
                    max_depth = max_depth.max(stack.len());
                    remaining = rest;
                } else {
                    remaining = &[];
                }
            }
            _ => return Err(()),                          // 0xc1 及保留标记
        }
    }
}

/// Deserialize a single value from msgpack bytes.
///
/// Reads directly from `data` via `Deserializer::from_read_ref` without allocating
/// an intermediate scratch buffer. The entire `data` slice must be consumed by
/// that single msgpack value; any trailing bytes after the first value return
/// [`RayError::Serialization`].
pub fn deserialize<T: serde::de::DeserializeOwned>(data: &[u8]) -> Result<T, RayError> {
    check_depth(data, "before deserializing an object value")?;
    let mut de = rmp_serde::Deserializer::from_read_ref(data);
    let value = T::deserialize(&mut de)?;
    match serde::Deserializer::deserialize_option(&mut de, TrailingByteProbe) {
        Err(rmp_serde::decode::Error::InvalidMarkerRead(ref io_err))
            if io_err.kind() == std::io::ErrorKind::UnexpectedEof =>
        {
            Ok(value)
        }
        Ok(()) | Err(_) => {
            // 用 `rmpv` 重解一次首个值，靠剩下的字节数报出尾长。`rmpv` 会校验 `str`
            // 的 UTF-8，而 `rmp_serde` 对面向字节的目标（如 `Vec<u8>`）不校验，两者
            // 对同一段字节能否解析不必一致；重解失败时如实说「长度未知」，不用一个
            // 写死的数字冒充。
            let mut cursor = data;
            let tail = match rmpv::decode::read_value_ref(&mut cursor) {
                Ok(_) if cursor.len() > 0 => {
                    format!("{} unconsumed byte(s)", cursor.len())
                }
                Ok(_) => "an unconsumed tail of unknown length".to_string(),
                Err(_) => "a trailing tail of unknown length (it does not re-parse as \
                            a msgpack value)"
                    .to_string(),
            };
            Err(RayError::Serialization(format!(
                "trailing bytes after msgpack value: {} out of {}",
                tail,
                data.len()
            )))
        }
    }
}

// ─── Cross-language (XLANG) support ────────────────────────────

/// Build the 9-byte XLANG header for the given payload length.
///
/// Format: [shortest msgpack unsigned int for `data_len`] [zero padding up to 9 bytes].
/// For `data_len >= 2^32` the `0xcf` (uint64) encoding is 1 marker byte plus 8 payload
/// bytes, which fills all 9 bytes and leaves no padding.
fn build_xlang_header(data_len: usize) -> [u8; XLANG_HEADER_LEN] {
    let mut header = [0u8; XLANG_HEADER_LEN];
    let len = data_len as u64;
    if len <= 0x7f {
        header[0] = len as u8; // positive fixint
    } else if len <= 0xff {
        header[0] = 0xcc; // uint8
        header[1] = len as u8;
    } else if len <= 0xffff {
        header[0] = 0xcd; // uint16
        header[1..3].copy_from_slice(&(len as u16).to_be_bytes());
    } else if len <= 0xffff_ffff {
        header[0] = 0xce; // uint32
        header[1..5].copy_from_slice(&(len as u32).to_be_bytes());
    } else {
        header[0] = 0xcf; // uint64
        header[1..9].copy_from_slice(&len.to_be_bytes());
    }
    header
}

/// Serialize a value and wrap it with the XLANG header.
///
/// Use this when Rust needs to produce data that Python will read via
/// Ray's cross-language deserialization path.
pub fn serialize_xlang<T: Serialize>(value: &T) -> Result<Vec<u8>, RayError> {
    let payload = serialize(value)?;
    let header = build_xlang_header(payload.len());
    let mut buf = Vec::with_capacity(XLANG_HEADER_LEN + payload.len());
    buf.extend_from_slice(&header);
    buf.extend_from_slice(&payload);
    Ok(buf)
}

/// 读出 XLANG 头里声明的 msgpack 段长度。
///
/// 判定沿用 C++ SDK 的 `Serializer::IsXLang`（`ray/api/serializer.h:78-82`）：载荷
/// 至少 9 字节，且开头是一个非负的 msgpack 整数，任何整数编码都算，包括 `0xcf`
/// 的 uint64 与 `0xd3` 的 int64。这里用 `rmpv` 真正解出第一个值来判断类型，不靠
/// 首字节的取值范围。
///
/// Ray 的写入方用 `msgpack.dumps(len(msgpack_data))`，总取最短编码，所以正常载荷
/// 的长度只占 1、2、3 或 5 字节（正 fixint、`0xcc`、`0xcd`、`0xce`），头里剩下的
/// 字节是 Ray 没有清零的填充、内容任意。msgpack 段达到 4 GiB 时长度写成 `0xcf`，
/// 这个编码占满 9 字节、没有填充。[`split_xlang`] 按声明长度切分：正常的 4 GiB
/// 载荷照旧切得对，声明长度超过载荷时被拒。
///
/// 这里只读第一个值。
fn xlang_declared_msgpack_len(data: &[u8]) -> Option<u64> {
    if data.len() < XLANG_HEADER_LEN {
        return None;
    }
    // 手写解析，不经 `rmpv`：头部是单个无符号整数（fixint/uint8/16/32/64），
    // 但 `read_value` 会按声明长度分配缓冲——`0xc6 0xff 0xff 0xff 0xff` 一类
    // 恶意/畸形头会先零填充 4 GiB 再在 `read_exact` 处失败。这里只读标记与
    // 长度位，不分配任何缓冲。
    let header = &data[..XLANG_HEADER_LEN];
    // header[0] 是标记，载荷紧跟其后（uint8 从 header[1] 起、uint16 从 header[1..3]、
    // 依此类推，与 build_xlang_header 的写入位置一致）。
    match header[0] {
        0x00..=0x7f => Some(header[0] as u64), // 正 fixint
        0xcc => Some(header[1] as u64),        // uint8
        0xcd => Some(u16::from_be_bytes([header[1], header[2]]) as u64), // uint16
        0xce => Some(u32::from_be_bytes([header[1], header[2], header[3], header[4]]) as u64),
        0xcf => {
            // uint64：9 字节窗口正好装下标记 + 8 字节载荷。
            let mut bytes = [0u8; 8];
            bytes.copy_from_slice(&header[1..9]);
            Some(u64::from_be_bytes(bytes))
        }
        // int 系列的非负值同样可能占满头窗口（历史兼容：`read_value` 对非负 int64
        // 的 `as_u64` 给出 Some）。负值不构成头。
        0xd0 => match header[1] as i8 {
            v if v >= 0 => Some(v as u64),
            _ => None,
        },
        0xd1 => match i16::from_be_bytes([header[1], header[2]]) {
            v if v >= 0 => Some(v as u64),
            _ => None,
        },
        0xd2 => match i32::from_be_bytes([header[1], header[2], header[3], header[4]]) {
            v if v >= 0 => Some(v as u64),
            _ => None,
        },
        0xd3 => {
            let mut bytes = [0u8; 8];
            bytes.copy_from_slice(&header[1..9]);
            match i64::from_be_bytes(bytes) {
                v if v >= 0 => Some(v as u64),
                _ => None,
            }
        }
        // 不是整数编码：这段载荷不按 XLANG 头解释。
        _ => None,
    }
}

/// 按载荷形状切出 msgpack 段。
///
/// `Ok(None)` 表示没有 XLANG 头（本地模式的值、Rust 自己写入的值），调用方
/// 从偏移 0 解码。`Ok(Some(..))` 返回 msgpack 段的切片与尾部字节数；尾部为 0
/// 时 msgpack 段就是整段，大于 0 时后面还有 pickle5 段。`Err` 表示头成立但声明
/// 的长度超过载荷。
fn split_xlang(data: &[u8]) -> Result<Option<(&[u8], usize)>, RayError> {
    let declared = match xlang_declared_msgpack_len(data) {
        Some(declared) => declared,
        None => return Ok(None),
    };
    let body = &data[XLANG_HEADER_LEN..];
    if declared > body.len() as u64 {
        return Err(RayError::Serialization(format!(
            "XLANG header declares {} msgpack bytes, but only {} bytes follow the {} byte header",
            declared,
            body.len(),
            XLANG_HEADER_LEN
        )));
    }
    // 上一步已确认声明长度不超过 body 的长度，所以转成 usize 不会截断。
    let declared = declared as usize;
    Ok(Some((&body[..declared], body.len() - declared)))
}

/// 取出要解码的 msgpack 段；带 pickle5 段的载荷在这里被拒。
fn xlang_msgpack_bytes(data: &[u8]) -> Result<&[u8], RayError> {
    match split_xlang(data)? {
        None => Ok(data),
        Some((msgpack, 0)) => Ok(msgpack),
        Some((msgpack, tail)) => Err(RayError::Pickle5Section {
            msgpack_len: msgpack.len(),
            pickle_len: tail,
        }),
    }
}

/// Deserialize a single value from cross-language (Python) result bytes.
///
/// Payloads carrying `XLANG` / `PYTHON` metadata start with a 9-byte header
/// whose integer field records only the length of the msgpack part. This
/// function strips the header and deserializes the msgpack part.
///
/// `RAW` payloads (a Python task returning `bytes`) arrive as a bare msgpack
/// bin with no header, so they take the no-header path below and decode to the
/// original bytes.
///
/// A payload that also carries a pickle5 section is rejected with
/// [`RayError::Pickle5Section`]: Rust cannot decode pickle5. Read those bytes
/// with `ObjectRef::get_raw_bytes` instead.
///
/// Data without an XLANG header (local mode, values Rust wrote itself) is
/// deserialized from offset 0.
///
/// In both the header and no-header paths, the msgpack byte slice must be
/// consumed in full by a single value; any trailing bytes return
/// [`RayError::Serialization`].
pub fn deserialize_xlang<T: serde::de::DeserializeOwned>(data: &[u8]) -> Result<T, RayError> {
    deserialize(xlang_msgpack_bytes(data)?)
}

/// Deserialize cross-language (Python) result into a generic msgpack Value.
///
/// This is useful when the caller does not know the exact type of the
/// Python return value at compile time. The returned `rmpv::Value` can
/// hold any msgpack type: nil, bool, int, float, str, bin, array, or map.
///
/// A payload that also carries a pickle5 section is rejected with
/// [`RayError::Pickle5Section`]; a payload that leaves any trailing bytes
/// unconsumed after the first msgpack value is rejected with
/// [`RayError::Serialization`]; see [`deserialize_xlang`].
///
/// # Example
/// ```ignore
/// let obj_ref = ray.task_call_python("mymod", "complex_func", &args, &[])?;
/// let val: rmpv::Value = obj_ref.get_value()?;
/// match val {
///     rmpv::Value::Array(items) => { /* Python returned a list */ }
///     rmpv::Value::Map(entries) => { /* Python returned a dict */ }
///     _ => {}
/// }
/// ```
pub fn deserialize_xlang_value(data: &[u8]) -> Result<rmpv::Value, RayError> {
    deserialize_value(xlang_msgpack_bytes(data)?)
}

/// Deserialize raw msgpack bytes into a generic msgpack Value (no XLANG header).
///
/// Scans `data` via `read_value_ref` before materializing owned buffers so each
/// string or binary payload allocates its exact target capacity once. The entire
/// `data` slice must be consumed by a single msgpack value; any trailing bytes
/// after the first value return [`RayError::Serialization`].
pub fn deserialize_value(data: &[u8]) -> Result<rmpv::Value, RayError> {
    check_depth(data, "before decoding a generic msgpack value")?;
    let mut reader = data;
    let value_ref = rmpv::decode::read_value_ref(&mut reader)
        .map_err(|e| RayError::Serialization(format!("msgpack value decode error: {}", e)))?;
    if !reader.is_empty() {
        return Err(RayError::Serialization(format!(
            "trailing bytes after msgpack value: {} unconsumed byte(s) out of {}",
            reader.len(),
            data.len()
        )));
    }
    Ok(value_ref.to_owned())
}

// ─── Tests ─────────────────────────────────────────────────────

#[cfg(test)]
mod tests {
    use super::*;
    use serde::Deserialize;

    #[test]
    fn deep_nesting_is_rejected_before_the_recursive_parser_runs() {
        // 200 层 fixarray：深度检查必须在 `read_value_ref` 之前拒绝，否则递归下降
        // 解析器自己会栈溢出。
        let mut deep = vec![0x91u8; 200];
        deep.push(0x00);
        let err = deserialize_value(&deep).unwrap_err();
        assert!(err.to_string().contains("nesting depth 200"), "got: {err}");

        // 127 层在限制内，正常解码。
        let mut ok_payload = vec![0x91u8; 127];
        ok_payload.push(0x00);
        let value = deserialize_value(&ok_payload).unwrap();
        assert!(matches!(value, rmpv::Value::Array(_)));

        // 保留标记 0xc1 拒绝。
        let reserved = vec![0xc1u8];
        assert!(deserialize_value(&reserved).is_err());

        // 截断的载荷不在这层报错：深度未知交给真正的解码器。
        let truncated = vec![0xc4u8, 0x05, 0x01];
        assert!(msgpack_nesting_depth(&truncated).is_ok());

        // 大 map 计数乘 2 不会溢出报错。
        let big_map = vec![0xdfu8, 0xff, 0xff, 0xff, 0xff, 0x01];
        assert!(msgpack_nesting_depth(&big_map).is_ok());

        // fixstr 长度取低 5 位：16..=31 字节的 fixstr 跳过的字节数必须与长度一致，
        // 否则字符串尾部会被误读为标记、或深嵌套藏在被漏掉的尾部里绕过深度上限。
        let mut s31 = vec![0xbfu8];
        s31.extend(std::iter::repeat(0x41u8).take(31));
        assert_eq!(msgpack_nesting_depth(&s31).unwrap(), 0);
        // fixstr(31) 之后再跟 200 层 fixarray：首层之外的尾随载荷不做深度扫描
        // （`first_value_done` 语义），这里把 fixstr 包进一层 fixarray，嵌套在首值
        // 内部，确保深度被数到。
        let mut str_then_deep = vec![0x92u8]; // fixarray(2)：fixstr + 深嵌套
        str_then_deep.extend(s31.clone());
        str_then_deep.extend(std::iter::repeat(0x91).take(200));
        str_then_deep.push(0x00);
        assert_eq!(msgpack_nesting_depth(&str_then_deep).unwrap(), 201);
        // ext8：[0xc7][len][type][len 字节]。len=4、type=0xff（时间戳）时，
        // 跳过的是 1 + 4 字节，不足就把后面误读为标记。
        let ext_ts = vec![0xc7u8, 0x04, 0xff, 1, 2, 3, 4];
        assert_eq!(msgpack_nesting_depth(&ext_ts).unwrap(), 0);
        // ext8(len=4) 之后跟深嵌套，同样包进 fixarray(2) 里数深度。
        let mut ext_then_deep = vec![0x92u8];
        ext_then_deep.extend(ext_ts.clone());
        ext_then_deep.extend(std::iter::repeat(0x91).take(200));
        ext_then_deep.push(0x00);
        assert_eq!(msgpack_nesting_depth(&ext_then_deep).unwrap(), 201);
    }
    use std::collections::HashMap;

    // ── Basic round-trip ──────────────────────────────────────

    #[test]
    fn test_serialize_deserialize_roundtrip() {
        let val: i64 = 42;
        let bytes = serialize(&val).unwrap();
        let back: i64 = deserialize(&bytes).unwrap();
        assert_eq!(val, back);
    }

    // ── XLANG 头：按载荷形状判定与切分 ─────────────────────

    #[test]
    fn test_serialize_xlang_header_format() {
        // 小载荷（长度 <= 0x7f）：首字节就是长度，正 fixint
        let header = build_xlang_header(5);
        assert_eq!(header[0], 5);
        assert_eq!(header[1..], [0u8; 8]);

        // 中等载荷（长度 <= 0xff）：uint8 编码
        let header = build_xlang_header(200);
        assert_eq!(header[0], 0xcc);
        assert_eq!(header[1], 200);
        assert_eq!(header[2..], [0u8; 7]);

        // 更大载荷（长度 <= 0xffff）：uint16 编码
        let header = build_xlang_header(1000);
        assert_eq!(header[0], 0xcd);
        assert_eq!(header[1..3], [0x03, 0xe8]);
    }

    /// 构造一个带 XLANG 头的载荷：声明长度用正 fixint 写，后面跟 `body`。
    fn xlang_payload(declared: usize, body: &[u8]) -> Vec<u8> {
        assert!(
            declared <= 0x7f,
            "these fixtures write the length as a positive fixint"
        );
        let mut data = vec![declared as u8];
        data.extend_from_slice(&[0u8; XLANG_HEADER_LEN - 1]);
        data.extend_from_slice(body);
        data
    }

    #[test]
    fn test_xlang_declared_len_all_encodings() {
        // 覆盖五档 msgpack 无符号整数编码边界（正 fixint、0xcc、0xcd、0xce、0xcf）
        let cases: &[(usize, u8)] = &[
            (0, 0x00),
            (1, 0x01),
            (0x7f, 0x7f),
            (0x80, 0xcc),
            (0xff, 0xcc),
            (0x100, 0xcd),
            (0xffff, 0xcd),
            (0x1_0000, 0xce),
            (0xffff_ffff, 0xce),
            (0x1_0000_0000usize, 0xcf),
        ];
        for &(len, expected_first_byte) in cases {
            let header = build_xlang_header(len);
            assert_eq!(
                header[0], expected_first_byte,
                "first header byte for length {}",
                len
            );
            assert_eq!(
                xlang_declared_msgpack_len(&header),
                Some(len as u64),
                "declared length of a {} byte msgpack part",
                len
            );
        }
    }

    #[test]
    fn test_split_xlang_plain_payload() {
        // 声明长度等于剩余字节：msgpack 段就是整段，没有尾部
        let payload = serialize(&vec![1i64, 2, 3]).unwrap();
        let data = xlang_payload(payload.len(), &payload);
        let (msgpack, tail) = split_xlang(&data).unwrap().expect("an XLANG header");
        assert_eq!(msgpack, payload.as_slice());
        assert_eq!(tail, 0);

        let back: Vec<i64> = deserialize_xlang(&data).unwrap();
        assert_eq!(back, vec![1, 2, 3]);
        let value = deserialize_xlang_value(&data).unwrap();
        assert_eq!(value.as_array().unwrap().len(), 3);
    }

    #[test]
    fn test_split_xlang_pickle5_tail() {
        // Python 侧的形状：msgpack 段只放占位对象，pickle5 段接在后面
        let msgpack = serialize(&0i64).unwrap();
        assert_eq!(msgpack, vec![0x00]);
        let mut data = xlang_payload(msgpack.len(), &msgpack);
        data.extend_from_slice(&[0xaa; 700]);

        let (part, tail) = split_xlang(&data).unwrap().expect("an XLANG header");
        assert_eq!(part, msgpack.as_slice());
        assert_eq!(tail, 700);
    }

    #[test]
    fn test_deserialize_xlang_rejects_pickle5_tail() {
        let msgpack = serialize(&0i64).unwrap();
        let mut data = xlang_payload(msgpack.len(), &msgpack);
        data.extend_from_slice(&[0xaa; 700]);

        match deserialize_xlang::<i64>(&data) {
            Err(RayError::Pickle5Section {
                msgpack_len,
                pickle_len,
            }) => {
                assert_eq!(msgpack_len, 1);
                assert_eq!(pickle_len, 700);
            }
            other => panic!("a payload with a pickle5 tail returned {:?}", other),
        }

        match deserialize_xlang_value(&data) {
            Err(RayError::Pickle5Section {
                msgpack_len,
                pickle_len,
            }) => {
                assert_eq!(msgpack_len, 1);
                assert_eq!(pickle_len, 700);
            }
            other => panic!("a payload with a pickle5 tail returned {:?}", other),
        }
    }

    #[test]
    fn test_deserialize_xlang_rejects_declared_len_beyond_payload() {
        let payload = serialize(&vec![1i64, 2, 3]).unwrap();
        assert_eq!(payload.len(), 4);
        let data = xlang_payload(payload.len() + 5, &payload);

        match deserialize_xlang::<Vec<i64>>(&data) {
            Err(RayError::Serialization(msg)) => {
                assert!(
                    msg.contains("declares 9 msgpack bytes"),
                    "message without the declared length: {}",
                    msg
                );
                assert!(
                    msg.contains("only 4 bytes"),
                    "message without the payload size: {}",
                    msg
                );
            }
            other => panic!("an over-long declared length returned {:?}", other),
        }

        assert!(matches!(
            deserialize_xlang_value(&data),
            Err(RayError::Serialization(_))
        ));
    }

    #[test]
    fn test_deserialize_xlang_without_header_decodes_from_offset_zero() {
        let payload = serialize(&vec![1i64, 2, 3, 4, 5]).unwrap();
        assert!(split_xlang(&payload).unwrap().is_none());

        let back: Vec<i64> = deserialize_xlang(&payload).unwrap();
        assert_eq!(back, vec![1, 2, 3, 4, 5]);
        let value = deserialize_xlang_value(&payload).unwrap();
        assert_eq!(value.as_array().unwrap().len(), 5);
    }

    #[test]
    fn test_short_positive_integer_payload_is_not_xlang() {
        // put(&42i32) 的 1 字节载荷：首字节是正 fixint，但总长不足 9 字节
        let raw = serialize(&42i32).unwrap();
        assert_eq!(raw, vec![42]);
        assert_eq!(xlang_declared_msgpack_len(&raw), None);
        assert!(split_xlang(&raw).unwrap().is_none());

        let back: i64 = deserialize_xlang(&raw).unwrap();
        assert_eq!(back, 42);
    }

    #[test]
    fn test_uint64_len_encoding_is_an_xlang_header() {
        // 9 字节的 uint64 载荷：0xcf 编码的非负整数，与 IsXLang 一样算头；
        // 声明长度 u64::MAX 远超后面的 0 字节，按越界拒绝
        let raw = serialize(&u64::MAX).unwrap();
        assert_eq!(raw.len(), XLANG_HEADER_LEN);
        assert_eq!(raw[0], 0xcf);
        assert_eq!(xlang_declared_msgpack_len(&raw), Some(u64::MAX));
        assert!(matches!(split_xlang(&raw), Err(RayError::Serialization(_))));
        assert!(matches!(
            deserialize_xlang::<u64>(&raw),
            Err(RayError::Serialization(_))
        ));
    }

    #[test]
    fn test_nine_zero_bytes_is_a_header_declaring_no_body() {
        // 恰好 9 字节全零：首值 0 是非负整数，总长够 9 字节，判成头；
        // 声明 0 字节的 msgpack 段，body 为空所以切分成功，但没有可解的值
        let data = [0u8; XLANG_HEADER_LEN];
        assert_eq!(xlang_declared_msgpack_len(&data), Some(0));
        assert_eq!(
            split_xlang(&data).unwrap(),
            Some((&data[XLANG_HEADER_LEN..], 0))
        );
        assert!(matches!(
            deserialize_xlang_value(&data),
            Err(RayError::Serialization(_))
        ));
    }

    #[test]
    fn test_int64_len_encoding_is_an_xlang_header() {
        // 0xd3 编码的 int64 +5 占满 9 字节头，与 IsXLang 一样算头；没有 body，
        // 声明 5 越界
        let mut data = vec![0xd3];
        data.extend_from_slice(&5i64.to_be_bytes());
        assert_eq!(data.len(), XLANG_HEADER_LEN);
        assert_eq!(xlang_declared_msgpack_len(&data), Some(5));
        assert!(matches!(
            split_xlang(&data),
            Err(RayError::Serialization(_))
        ));
        assert!(matches!(
            deserialize_xlang::<i64>(&data),
            Err(RayError::Serialization(_))
        ));

        // 同一个编码写负数则不是非负整数，按没有头处理
        let mut negative = vec![0xd3];
        negative.extend_from_slice(&(-5i64).to_be_bytes());
        assert_eq!(xlang_declared_msgpack_len(&negative), None);
        assert!(split_xlang(&negative).unwrap().is_none());
    }

    #[test]
    fn test_deserialize_xlang_non_zero_padding() {
        // 头部后 8 字节是 Ray 未初始化的填充，可能非零；只解第一个值
        let payload = serialize(&42i64).unwrap(); // 单字节 0x2a
        let mut data = vec![payload.len() as u8];
        data.extend_from_slice(&[0x81, 0x04, 0x64, 0x28, 0x7f, 0x00, 0x00, 0x40]);
        data.extend_from_slice(&payload);
        assert_eq!(data.len(), 10);

        let (msgpack, tail) = split_xlang(&data).unwrap().expect("an XLANG header");
        assert_eq!(msgpack, payload.as_slice());
        assert_eq!(tail, 0);
        let back: i64 = deserialize_xlang(&data).unwrap();
        assert_eq!(back, 42);
    }

    #[test]
    fn test_serialize_xlang_uint8_len_roundtrip() {
        // 载荷 128-255 字节：头部用 uint8 编码（0xcc + 1 字节）
        let payload_str = "x".repeat(200);
        let payload = serialize(&payload_str).unwrap();
        assert!(
            payload.len() > 127 && payload.len() <= 255,
            "payload len = {}, expected 128-255",
            payload.len()
        );
        let xlang = serialize_xlang(&payload_str).unwrap();
        let (msgpack, tail) = split_xlang(&xlang).unwrap().expect("an XLANG header");
        assert_eq!(msgpack.len(), payload.len());
        assert_eq!(tail, 0);
        let back: String = deserialize_xlang(&xlang).unwrap();
        assert_eq!(back.len(), 200);
    }

    #[test]
    fn test_serialize_xlang_uint16_len_roundtrip() {
        // 载荷超过 255 字节：头部用 uint16 编码（0xcd + 2 字节）
        let payload_str = "x".repeat(1000);
        let payload = serialize(&payload_str).unwrap();
        assert!(
            payload.len() > 255,
            "payload len = {}, expected > 255",
            payload.len()
        );
        let xlang = serialize_xlang(&payload_str).unwrap();
        let (msgpack, tail) = split_xlang(&xlang).unwrap().expect("an XLANG header");
        assert_eq!(msgpack.len(), payload.len());
        assert_eq!(tail, 0);
        let back: String = deserialize_xlang(&xlang).unwrap();
        assert_eq!(back.len(), 1000);
    }

    #[test]
    fn test_serialize_xlang_uint32_len_roundtrip() {
        // 载荷超过 65535 字节：头部用 uint32 编码（0xce + 4 字节）
        let big_string = "x".repeat(70000);
        let payload = serialize(&big_string).unwrap();
        assert!(payload.len() > 65535);
        let xlang = serialize_xlang(&big_string).unwrap();
        let (msgpack, tail) = split_xlang(&xlang).unwrap().expect("an XLANG header");
        assert_eq!(msgpack.len(), payload.len());
        assert_eq!(tail, 0);
        let back: String = deserialize_xlang(&xlang).unwrap();
        assert_eq!(back.len(), 70000);
    }

    // ── XLANG round-trip: all primitive types ──────────────────

    #[test]
    fn test_serialize_xlang_roundtrip() {
        let val = vec![1i64, 2, 3, 4, 5];
        let xlang_bytes = serialize_xlang(&val).unwrap();
        let payload_len = serialize(&val).unwrap().len();
        assert_eq!(xlang_bytes.len(), XLANG_HEADER_LEN + payload_len);
        let back: Vec<i64> = deserialize_xlang(&xlang_bytes).unwrap();
        assert_eq!(val, back);
    }

    #[test]
    fn test_serialize_xlang_string() {
        let val = "hello".to_string();
        let xlang_bytes = serialize_xlang(&val).unwrap();
        let back: String = deserialize_xlang(&xlang_bytes).unwrap();
        assert_eq!(val, back);
    }

    #[test]
    fn test_serialize_xlang_bool() {
        let xlang = serialize_xlang(&true).unwrap();
        let back: bool = deserialize_xlang(&xlang).unwrap();
        assert!(back);

        let xlang = serialize_xlang(&false).unwrap();
        let back: bool = deserialize_xlang(&xlang).unwrap();
        assert!(!back);
    }

    #[test]
    fn test_serialize_xlang_f64() {
        let val: f64 = std::f64::consts::PI;
        let xlang = serialize_xlang(&val).unwrap();
        let back: f64 = deserialize_xlang(&xlang).unwrap();
        assert_eq!(val, back);
    }

    #[test]
    fn test_serialize_xlang_none() {
        let val: Option<i64> = None;
        let xlang = serialize_xlang(&val).unwrap();
        let back: Option<i64> = deserialize_xlang(&xlang).unwrap();
        assert_eq!(val, back);
    }

    #[test]
    fn test_serialize_xlang_i32() {
        let val: i32 = -12345;
        let xlang = serialize_xlang(&val).unwrap();
        let back: i32 = deserialize_xlang(&xlang).unwrap();
        assert_eq!(val, back);
    }

    // ── XLANG round-trip: complex types ────────────────────────

    #[test]
    fn test_serialize_xlang_empty_list() {
        let val: Vec<i64> = vec![];
        let xlang = serialize_xlang(&val).unwrap();
        let back: Vec<i64> = deserialize_xlang(&xlang).unwrap();
        assert_eq!(val, back);
        assert!(back.is_empty());
    }

    #[test]
    fn test_serialize_xlang_empty_map() {
        let val: HashMap<String, i64> = HashMap::new();
        let xlang = serialize_xlang(&val).unwrap();
        let back: HashMap<String, i64> = deserialize_xlang(&xlang).unwrap();
        assert_eq!(val, back);
        assert!(back.is_empty());
    }

    #[test]
    fn test_serialize_xlang_nested_vec() {
        let val: Vec<Vec<i64>> = vec![vec![1, 2], vec![3, 4, 5], vec![]];
        let xlang = serialize_xlang(&val).unwrap();
        let back: Vec<Vec<i64>> = deserialize_xlang(&xlang).unwrap();
        assert_eq!(val, back);
    }

    #[test]
    fn test_serialize_xlang_tuple() {
        let val = (42i64, "hello".to_string(), true);
        let xlang = serialize_xlang(&val).unwrap();
        let back: (i64, String, bool) = deserialize_xlang(&xlang).unwrap();
        assert_eq!(val, back);
    }

    #[test]
    fn test_serialize_xlang_large_list() {
        let val: Vec<i64> = (0..10000).collect();
        let xlang = serialize_xlang(&val).unwrap();
        let back: Vec<i64> = deserialize_xlang(&xlang).unwrap();
        assert_eq!(val, back);
    }

    // ── Auto-detect: with and without header ──────────────────

    #[test]
    fn test_deserialize_xlang_auto_detect_no_header() {
        let val = vec![1i64, 2, 3, 4, 5];
        let raw_bytes = serialize(&val).unwrap();
        let back: Vec<i64> = deserialize_xlang(&raw_bytes).unwrap();
        assert_eq!(val, back);
    }

    #[test]
    fn test_deserialize_xlang_auto_detect_with_header() {
        let val = vec![1i64, 2, 3, 4, 5];
        let xlang_bytes = serialize_xlang(&val).unwrap();
        let back: Vec<i64> = deserialize_xlang(&xlang_bytes).unwrap();
        assert_eq!(val, back);
    }

    #[test]
    fn test_deserialize_xlang_auto_detect_non_zero_padding() {
        // Simulate Ray 2.51.1+ where header has metadata in padding
        let payload = serialize(&vec![1i64, 2, 3]).unwrap();
        let mut data = vec![payload.len() as u8];
        data.extend_from_slice(&[0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff]);
        data.extend_from_slice(&payload);
        let back: Vec<i64> = deserialize_xlang(&data).unwrap();
        assert_eq!(back, vec![1, 2, 3]);
    }

    // ── rmpv::Value deserialization ────────────────────────────

    #[test]
    fn test_deserialize_xlang_value_list() {
        let val = vec![10i64, 20, 30];
        let xlang_bytes = serialize_xlang(&val).unwrap();
        let value = deserialize_xlang_value(&xlang_bytes).unwrap();
        assert!(value.is_array());
        let arr = value.as_array().unwrap();
        assert_eq!(arr.len(), 3);
        assert_eq!(arr[0].as_i64().unwrap(), 10);
        assert_eq!(arr[1].as_i64().unwrap(), 20);
        assert_eq!(arr[2].as_i64().unwrap(), 30);
    }

    #[test]
    fn test_deserialize_xlang_value_dict() {
        let map_value = rmpv::Value::Map(vec![
            (
                rmpv::Value::String("name".into()),
                rmpv::Value::String("alice".into()),
            ),
            (
                rmpv::Value::String("age".into()),
                rmpv::Value::Integer(30.into()),
            ),
        ]);
        let xlang_bytes = serialize_xlang(&map_value).unwrap();
        let value = deserialize_xlang_value(&xlang_bytes).unwrap();
        assert!(value.is_map());

        let entries = value.as_map().unwrap();
        let name_val = entries
            .iter()
            .find(|(k, _)| k.as_str() == Some("name"))
            .map(|(_, v)| v)
            .unwrap();
        assert_eq!(name_val.as_str().unwrap(), "alice");

        let age_val = entries
            .iter()
            .find(|(k, _)| k.as_str() == Some("age"))
            .map(|(_, v)| v)
            .unwrap();
        assert_eq!(age_val.as_i64().unwrap(), 30);
    }

    #[test]
    fn test_deserialize_xlang_value_none() {
        let val: Option<i64> = None;
        let xlang_bytes = serialize_xlang(&val).unwrap();
        let value = deserialize_xlang_value(&xlang_bytes).unwrap();
        assert!(value.is_nil());
    }

    #[test]
    fn test_deserialize_xlang_value_nested() {
        let mut inner1 = HashMap::new();
        inner1.insert("id".to_string(), 1i64);
        let mut inner2 = HashMap::new();
        inner2.insert("id".to_string(), 2i64);
        let mut outer = HashMap::new();
        outer.insert("items".to_string(), vec![inner1, inner2]);

        let xlang_bytes = serialize_xlang(&outer).unwrap();
        let value = deserialize_xlang_value(&xlang_bytes).unwrap();
        assert!(value.is_map());

        let entries = value.as_map().unwrap();
        let items = entries
            .iter()
            .find(|(k, _)| k.as_str() == Some("items"))
            .map(|(_, v)| v)
            .unwrap();
        assert!(items.is_array());
        assert_eq!(items.as_array().unwrap().len(), 2);
    }

    #[test]
    fn test_deserialize_xlang_value_mixed_array() {
        // Simulate Python's [42, "hello", True, None, 3.14]
        let mixed = rmpv::Value::Array(vec![
            rmpv::Value::Integer(42.into()),
            rmpv::Value::String("hello".into()),
            rmpv::Value::Boolean(true),
            rmpv::Value::Nil,
            rmpv::Value::F32(3.15),
        ]);
        let xlang = serialize_xlang(&mixed).unwrap();
        let val = deserialize_xlang_value(&xlang).unwrap();
        assert!(val.is_array());
        let arr = val.as_array().unwrap();
        assert_eq!(arr.len(), 5);
        assert_eq!(arr[0].as_i64().unwrap(), 42);
        assert_eq!(arr[1].as_str().unwrap(), "hello");
        assert!(arr[2].as_bool().unwrap());
        assert!(arr[3].is_nil());
    }

    #[test]
    fn test_deserialize_xlang_value_empty_list() {
        let val: Vec<i64> = vec![];
        let xlang = serialize_xlang(&val).unwrap();
        let value = deserialize_xlang_value(&xlang).unwrap();
        assert!(value.is_array());
        assert_eq!(value.as_array().unwrap().len(), 0);
    }

    #[test]
    fn test_deserialize_value_string() {
        let val = "hello world".to_string();
        let bytes = serialize(&val).unwrap();
        let value = deserialize_value(&bytes).unwrap();
        assert_eq!(value.as_str().unwrap(), "hello world");
    }

    #[test]
    fn test_deserialize_value_bool() {
        let bytes = serialize(&true).unwrap();
        let value = deserialize_value(&bytes).unwrap();
        assert!(value.as_bool().unwrap());
    }

    // ── 误判防范：看起来像 XLANG 的普通 msgpack ─────────────────

    #[test]
    fn test_split_xlang_false_positive_guard() {
        // 1 字节的 fixint 0：总长不足 9 字节
        let raw = serialize(&0i64).unwrap();
        assert!(split_xlang(&raw).unwrap().is_none());

        // fixarray 9 个元素：首字节 0x99 是数组标记，不是整数
        let raw = serialize(&vec![1i64, 2, 3, 4, 5, 6, 7, 8, 9]).unwrap();
        assert_eq!(raw.len(), 10);
        assert_eq!(raw[0], 0x99);
        assert!(split_xlang(&raw).unwrap().is_none());
        let back: Vec<i64> = deserialize_xlang(&raw).unwrap();
        assert_eq!(back, vec![1, 2, 3, 4, 5, 6, 7, 8, 9]);

        // 空载荷与短载荷
        assert!(split_xlang(&[]).unwrap().is_none());
        assert!(split_xlang(&[0u8; 5]).unwrap().is_none());
    }

    #[test]
    fn test_serialize_xlang_then_serialize_again() {
        // 重复包一层头时，外层头声明的长度覆盖内层整段的 msgpack 编码，
        // 两次剥离各自正确
        let val = 42i64;
        let xlang1 = serialize_xlang(&val).unwrap();
        let xlang2 = serialize_xlang(&xlang1).unwrap();

        let (outer, tail) = split_xlang(&xlang2).unwrap().expect("an XLANG header");
        assert_eq!(tail, 0);
        let inner_from_outer: Vec<u8> = deserialize(outer).unwrap();
        assert_eq!(inner_from_outer, xlang1);

        let inner: Vec<u8> = deserialize_xlang(&xlang2).unwrap();
        assert_eq!(inner, xlang1);

        let (inner_part, inner_tail) = split_xlang(&inner).unwrap().expect("an XLANG header");
        assert_eq!(inner_tail, 0);
        assert_eq!(inner_part, &inner[XLANG_HEADER_LEN..]);

        let val_back: i64 = deserialize_xlang(&inner).unwrap();
        assert_eq!(val_back, 42);
    }

    // ── 尾随字节拒绝：四个公开解码入口均要求单值完整消费 ──────────

    #[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
    struct SampleRecord {
        id: i64,
        label: String,
    }

    #[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
    enum SampleEnum {
        Unit,
        Newtype(i64),
        Tuple(i64, String),
        Struct { ok: bool },
    }

    fn assert_trailing_error<T: std::fmt::Debug>(
        res: Result<T, RayError>,
        expected_unconsumed: usize,
        expected_total: usize,
        context: &str,
    ) {
        let expected_msg = format!(
            "trailing bytes after msgpack value: {} unconsumed byte(s) out of {}",
            expected_unconsumed, expected_total
        );
        match res {
            Err(RayError::Serialization(msg)) => {
                assert_eq!(msg, expected_msg, "unexpected message for {context}");
            }
            other => panic!("expected Err(RayError::Serialization({expected_msg:?})) for {context}, got {other:?}"),
        }
    }

    fn check_typed_trailing<T>(val: &T, label: &str)
    where
        T: Serialize + serde::de::DeserializeOwned + PartialEq + std::fmt::Debug,
    {
        let encoded = serialize(val).unwrap();
        let clean: T = deserialize(&encoded).unwrap();
        assert_eq!(&clean, val, "{label} clean round-trip");

        // 有效编码 + 1 个尾随字节（覆盖正 fixint 0x00、nil 0xc0、保留标记 0xc1、fixarray(1) 0x91）
        for &tail_byte in &[0x00u8, 0xc0, 0xc1, 0x91] {
            let mut with_one = encoded.clone();
            with_one.push(tail_byte);
            assert_trailing_error(
                deserialize::<T>(&with_one),
                1,
                with_one.len(),
                &format!("{label} + {tail_byte:#04x}"),
            );
        }

        // 有效编码 + 第二个完整编码值
        let extra = serialize(&("extra".to_string(), 99i64)).unwrap();
        let mut with_second = encoded.clone();
        with_second.extend_from_slice(&extra);
        assert_trailing_error(
            deserialize::<T>(&with_second),
            extra.len(),
            with_second.len(),
            &format!("{label} + second value"),
        );
    }

    #[test]
    fn test_deserialize_rejects_trailing_bytes_across_types() {
        check_typed_trailing(&(), "unit");
        check_typed_trailing(&None::<i64>, "Option::None");
        check_typed_trailing(&Some(7i64), "Option::Some(7)");
        check_typed_trailing(&true, "bool(true)");
        check_typed_trailing(&false, "bool(false)");
        check_typed_trailing(&(-42i64), "i64(-42)");
        check_typed_trailing(&42i64, "i64(42)");
        check_typed_trailing(&"hello".to_string(), "String");
        check_typed_trailing(&vec![1i64, 2, 3], "Vec<i64>");
        check_typed_trailing(
            &SampleRecord {
                id: 11,
                label: "item".to_string(),
            },
            "SampleRecord",
        );
        check_typed_trailing(&(9i64, "tuple".to_string(), true), "tuple");

        // 覆盖枚举单元变体与带数据变体，确认 Deserializer 的 marker 缓存路径不会吞掉 1 个尾随字节
        check_typed_trailing(&SampleEnum::Unit, "SampleEnum::Unit");
        check_typed_trailing(&SampleEnum::Newtype(99), "SampleEnum::Newtype");
        check_typed_trailing(
            &SampleEnum::Tuple(5, "tag".to_string()),
            "SampleEnum::Tuple",
        );
        check_typed_trailing(&SampleEnum::Struct { ok: true }, "SampleEnum::Struct");
    }

    #[test]
    fn test_local_mode_pack_error_rejected_by_all_decoders() {
        // 本地模式 PackError 形状：0xc0 (nil) 后跟 (3i32, "boom".to_string()) 的 msgpack 编码
        let mut pack_error = serialize(&()).unwrap();
        assert_eq!(pack_error, vec![0xc0]);
        let err_tuple = serialize(&(3i32, "boom".to_string())).unwrap();
        assert_eq!(&err_tuple[..2], &[0x92, 0x03]);
        pack_error.extend_from_slice(&err_tuple);
        assert_eq!(&pack_error[..3], &[0xc0, 0x92, 0x03]);
        assert!(split_xlang(&pack_error).unwrap().is_none());

        let unconsumed = err_tuple.len();
        let total = pack_error.len();

        assert_trailing_error(
            deserialize::<()>(&pack_error),
            unconsumed,
            total,
            "PackError as ()",
        );
        assert_trailing_error(
            deserialize::<Option<i64>>(&pack_error),
            unconsumed,
            total,
            "PackError as Option<i64>",
        );
        assert_trailing_error(
            deserialize_value(&pack_error),
            unconsumed,
            total,
            "PackError as rmpv::Value",
        );
        assert_trailing_error(
            deserialize_xlang::<()>(&pack_error),
            unconsumed,
            total,
            "PackError via deserialize_xlang::<()>",
        );
        assert_trailing_error(
            deserialize_xlang::<Option<i64>>(&pack_error),
            unconsumed,
            total,
            "PackError via deserialize_xlang::<Option<i64>>",
        );
        assert_trailing_error(
            deserialize_xlang_value(&pack_error),
            unconsumed,
            total,
            "PackError via deserialize_xlang_value",
        );
    }

    #[test]
    fn test_deserialize_value_rejects_trailing_bytes() {
        let fixtures: Vec<(&str, Vec<u8>)> = vec![
            ("Nil", serialize(&()).unwrap()),
            ("Integer", serialize(&42i64).unwrap()),
            ("String", serialize(&"abc".to_string()).unwrap()),
            ("Array", serialize(&vec![1i64, 2, 3]).unwrap()),
            (
                "Map",
                serialize(&rmpv::Value::Map(vec![(
                    rmpv::Value::String("k".into()),
                    rmpv::Value::Integer(1.into()),
                )]))
                .unwrap(),
            ),
        ];
        let second_val = serialize(&vec!["trailing".to_string()]).unwrap();

        for (name, encoded) in fixtures {
            assert!(deserialize_value(&encoded).is_ok(), "{name} clean decode");

            for &tail_byte in &[0x00u8, 0xc0, 0xc1, 0x91] {
                let mut with_one = encoded.clone();
                with_one.push(tail_byte);
                assert_trailing_error(
                    deserialize_value(&with_one),
                    1,
                    with_one.len(),
                    &format!("deserialize_value({name}) + {tail_byte:#04x}"),
                );
            }

            let mut with_second = encoded.clone();
            with_second.extend_from_slice(&second_val);
            assert_trailing_error(
                deserialize_value(&with_second),
                second_val.len(),
                with_second.len(),
                &format!("deserialize_value({name}) + second value"),
            );
        }
    }

    #[test]
    fn test_deserialize_xlang_rejects_trailing_bytes_inside_msgpack_and_fallback() {
        let payload = serialize(&vec![10i64, 20, 30]).unwrap();
        let second = serialize(&"extra-value".to_string()).unwrap();

        // 1. 有 XLANG 头且 tail == 0，声明的 msgpack 段内部在首个值之后跟 1 字节
        for &tail_byte in &[0x00u8, 0xc0, 0xc1, 0x91] {
            let mut body = payload.clone();
            body.push(tail_byte);
            let data = xlang_payload(body.len(), &body);
            let (part, tail) = split_xlang(&data).unwrap().expect("an XLANG header");
            assert_eq!(part.len(), body.len());
            assert_eq!(tail, 0);

            assert_trailing_error(
                deserialize_xlang::<Vec<i64>>(&data),
                1,
                body.len(),
                &format!("xlang msgpack section + {tail_byte:#04x}"),
            );
            assert_trailing_error(
                deserialize_xlang_value(&data),
                1,
                body.len(),
                &format!("xlang_value msgpack section + {tail_byte:#04x}"),
            );
        }

        // 2. 有 XLANG 头且 tail == 0，声明的 msgpack 段内部跟第二个完整值
        let mut body_two = payload.clone();
        body_two.extend_from_slice(&second);
        let data_two = xlang_payload(body_two.len(), &body_two);
        assert_trailing_error(
            deserialize_xlang::<Vec<i64>>(&data_two),
            second.len(),
            body_two.len(),
            "xlang msgpack section + second value",
        );
        assert_trailing_error(
            deserialize_xlang_value(&data_two),
            second.len(),
            body_two.len(),
            "xlang_value msgpack section + second value",
        );

        // 3. 无 XLANG 头的回退路径（短正整数载荷与非整数开头的长载荷）带有尾随字节
        let mut short_fallback = serialize(&42i32).unwrap();
        short_fallback.push(0x00);
        assert!(short_fallback.len() < XLANG_HEADER_LEN);
        assert!(split_xlang(&short_fallback).unwrap().is_none());
        assert_trailing_error(
            deserialize_xlang::<i32>(&short_fallback),
            1,
            short_fallback.len(),
            "short fallback + 0x00",
        );
        assert_trailing_error(
            deserialize_xlang_value(&short_fallback),
            1,
            short_fallback.len(),
            "short fallback value + 0x00",
        );

        let mut long_fallback = serialize(&"non-integer-prefix-payload".to_string()).unwrap();
        long_fallback.extend_from_slice(&second);
        assert!(long_fallback.len() >= XLANG_HEADER_LEN);
        assert!(split_xlang(&long_fallback).unwrap().is_none());
        assert_trailing_error(
            deserialize_xlang::<String>(&long_fallback),
            second.len(),
            long_fallback.len(),
            "long fallback + second value",
        );
        assert_trailing_error(
            deserialize_xlang_value(&long_fallback),
            second.len(),
            long_fallback.len(),
            "long fallback value + second value",
        );

        // 4. 对照：tail > 0（pickle5 段）仍返回专门的 pickle5 变体
        let mut with_pickle5 = xlang_payload(payload.len(), &payload);
        with_pickle5.extend_from_slice(&[0x80, 0x05, 0x95]);
        match deserialize_xlang::<Vec<i64>>(&with_pickle5) {
            Err(RayError::Pickle5Section {
                msgpack_len,
                pickle_len,
            }) => {
                assert_eq!(msgpack_len, payload.len());
                assert_eq!(pickle_len, 3);
            }
            other => panic!("expected a Pickle5Section error, got {other:?}"),
        }
        match deserialize_xlang_value(&with_pickle5) {
            Err(RayError::Pickle5Section {
                msgpack_len,
                pickle_len,
            }) => {
                assert_eq!(msgpack_len, payload.len());
                assert_eq!(pickle_len, 3);
            }
            other => panic!("expected a Pickle5Section error, got {other:?}"),
        }
    }

    #[test]
    fn vec_u8_array16_roundtrips_across_marker_byte_boundaries() {
        // 449 = 0x01c1（低字节为保留 marker 0xc1）、705 = 0x02c1、961 = 0x03c1
        for len in [193usize, 449, 512, 705, 961] {
            let input: Vec<u8> = (0..len).map(|i| (i & 0xff) as u8).collect();
            let bytes = serialize(&input).expect("serialize Vec<u8>");
            assert_eq!(bytes[0], 0xdc, "len {len} should encode as array16");
            let decoded: Vec<u8> = deserialize(&bytes)
                .unwrap_or_else(|e| panic!("deserialize Vec<u8> len {len} failed: {e}"));
            assert_eq!(decoded, input);
        }
    }

    #[test]
    fn depth_limit_applies_to_array16_array32_map16_and_map32() {
        let nesting = MAX_MSGPACK_DEPTH + 10;

        let mut array16 = Vec::with_capacity(nesting * 3 + 1);
        for _ in 0..nesting {
            array16.extend_from_slice(&[0xdc, 0x00, 0x01]);
        }
        array16.push(0x00);
        assert_eq!(msgpack_nesting_depth(&array16), Ok(nesting));
        let err = deserialize_value(&array16).unwrap_err();
        assert!(
            matches!(&err, RayError::Serialization(m) if m.contains("nesting depth")),
            "array16 deep payload expected depth error, got {err:?}"
        );

        let mut array32 = Vec::with_capacity(nesting * 5 + 1);
        for _ in 0..nesting {
            array32.extend_from_slice(&[0xdd, 0x00, 0x00, 0x00, 0x01]);
        }
        array32.push(0x00);
        assert_eq!(msgpack_nesting_depth(&array32), Ok(nesting));
        let err = deserialize_value(&array32).unwrap_err();
        assert!(
            matches!(&err, RayError::Serialization(m) if m.contains("nesting depth")),
            "array32 deep payload expected depth error, got {err:?}"
        );

        let mut map16 = Vec::with_capacity(nesting * 4 + 1);
        for _ in 0..nesting {
            map16.extend_from_slice(&[0xde, 0x00, 0x01, 0x00]);
        }
        map16.push(0x00);
        assert_eq!(msgpack_nesting_depth(&map16), Ok(nesting));
        let err = deserialize_value(&map16).unwrap_err();
        assert!(
            matches!(&err, RayError::Serialization(m) if m.contains("nesting depth")),
            "map16 deep payload expected depth error, got {err:?}"
        );

        let mut map32 = Vec::with_capacity(nesting * 6 + 1);
        for _ in 0..nesting {
            map32.extend_from_slice(&[0xdf, 0x00, 0x00, 0x00, 0x01, 0x00]);
        }
        map32.push(0x00);
        assert_eq!(msgpack_nesting_depth(&map32), Ok(nesting));
        let err = deserialize_value(&map32).unwrap_err();
        assert!(
            matches!(&err, RayError::Serialization(m) if m.contains("nesting depth")),
            "map32 deep payload expected depth error, got {err:?}"
        );
    }
}
