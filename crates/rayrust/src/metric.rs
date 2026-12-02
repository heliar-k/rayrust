//! Ray C++ SDK `<ray/api/metric.h>` metric wrappers: [`Gauge`], [`Counter`], [`Histogram`], and [`Sum`].
//!
//! Each type corresponds to the exported `ray::Gauge`, `ray::Counter`, `ray::Histogram`, and
//! `ray::Sum` classes in `libray_api.so` (`cpp/include/ray/api/metric.h:23-133`,
//! `cpp/src/ray/runtime/metric/metric.cc:22-91`). Handles can be constructed and recorded from
//! the driver, from `#[rayrust::remote]` tasks (including `std::sync::LazyLock` statics), and
//! from `#[rayrust::actor]` state structs.
//!
//! ## Backend aggregation semantics
//!
//! - [`Gauge`]: OpenCensus uses `Aggregation::LastValue()`; OpenTelemetry calls
//!   `RegisterGaugeMetric`. Retains the most recently recorded finite `f64`.
//! - [`Counter`]: OpenCensus uses `Aggregation::Count()` (counts invocations); OpenTelemetry calls
//!   `RegisterCounterMetric` (accumulates non-negative deltas). Values must be finite and `>= 0.0`.
//! - [`Histogram`]: OpenCensus uses `Aggregation::Distribution(BucketBoundaries::Explicit(boundaries))`;
//!   OpenTelemetry calls `RegisterHistogramMetric`. Buckets observations by strictly increasing
//!   boundaries.
//! - [`Sum`]: OpenCensus uses `Aggregation::Sum()` (sums `f64` values); OpenTelemetry calls
//!   `RegisterSumMetric` (`DoubleUpDownCounter`), accepting positive, zero, and negative values.
//!
//! ## Runtime mode, shutdown gate, and upstream port limitation
//!
//! - **Lifecycle-independent construction and drop**: `new`, `name()`, and `Drop` operate only on
//!   the `ray::Metric` object itself, so metrics can be created before [`crate::Ray::connect`] or
//!   [`crate::Ray::local`] and reused across runtime shutdown and re-initialization cycles.
//! - **Shutdown gate**: every recording method validates its arguments first and then checks the
//!   runtime shutdown gate, returning [`RayError::Ffi`] when uninitialized and [`RayError::Runtime`]
//!   when shutdown is in progress or complete.
//! - **Local mode**: local mode does not start `CoreWorkerProcess`, so
//!   `StatsConfig::instance().IsStatsDisabled()` remains `true` and recording calls return `Ok(())`
//!   as a no-op once validated.
//! - **Cluster-mode upstream port limitation**: upstream `ProcessHelper::RayStart` fixes
//!   `CoreWorkerOptions::metrics_agent_port` to `-1`, so OpenCensus and OpenTelemetry views
//!   register and aggregate in-process, while gRPC export to the node metrics agent cannot connect.
//!
//! ## Example
//!
//! ```
//! use rayrust::{Counter, Gauge, Histogram, RayError, Sum};
//!
//! let gauge = Gauge::new("queue_depth", "Pending items", "items", &["worker"])?;
//! let counter = Counter::new("requests_total", "Processed requests", "count", &["status"])?;
//! let hist = Histogram::new(
//!     "request_latency_ms",
//!     "Request latency",
//!     "ms",
//!     &[1.0, 5.0, 10.0, 50.0],
//!     &["route"],
//! )?;
//! let sum = Sum::new("bytes_transferred", "Net payload delta", "bytes", &[])?;
//!
//! assert_eq!(gauge.name(), "queue_depth");
//! assert_eq!(counter.name(), "requests_total");
//! assert_eq!(hist.name(), "request_latency_ms");
//! assert_eq!(sum.name(), "bytes_transferred");
//!
//! // Invalid metric names and non-monotonic histogram boundaries fail immediately.
//! assert!(matches!(Gauge::new("1bad", "", "", &[]), Err(RayError::Ffi(_))));
//! assert!(matches!(Histogram::new("h", "", "", &[5.0, 1.0], &[]), Err(RayError::Ffi(_))));
//! # Ok::<(), rayrust::RayError>(())
//! ```

use std::fmt;
use std::os::raw::c_char;
use std::ptr::NonNull;

use rayrust_sys::{self, RayBytes, RayMetric, RayMetricTag};

use crate::error::RayError;
use crate::runtime::ffi_error;

#[inline]
fn str_to_ray_bytes(s: &str) -> RayBytes {
    RayBytes {
        data: s.as_ptr() as *const c_char,
        len: s.len(),
    }
}

fn build_raw_tag_keys(tag_keys: &[&str]) -> Vec<RayBytes> {
    tag_keys.iter().map(|k| str_to_ray_bytes(k)).collect()
}

fn build_raw_tags(tags: &[(&str, &str)]) -> Vec<RayMetricTag> {
    tags.iter()
        .map(|(k, v)| RayMetricTag {
            key: str_to_ray_bytes(k),
            value: str_to_ray_bytes(v),
        })
        .collect()
}

/// 把标签编组后调用 `f`，保证 `raw_tags` 活到调用结束。
///
/// `RayMetricTag` 里的 `RayBytes` 指回借用的 `&str`，所以这个 vector 必须与 unsafe
/// 调用同寿。四处（`record`、`Gauge::set`、`Counter::inc`、`Histogram::observe`）复制
/// 同一段逻辑时，任何一处漂移都是与内存安全有关的错误。
fn with_raw_tags<T>(
    tags: &[(&str, &str)],
    f: impl FnOnce(*const RayMetricTag, usize) -> T,
) -> T {
    let raw_tags = build_raw_tags(tags);
    let tags_ptr = if raw_tags.is_empty() {
        std::ptr::null()
    } else {
        raw_tags.as_ptr()
    };
    f(tags_ptr, raw_tags.len())
}

struct MetricInner {
    ptr: NonNull<RayMetric>,
    name: String,
}

// 安全性说明：底层 `ray::stats::Metric::Record`（`src/ray/stats/metric.cc:111-162`）在
// OpenCensus 路径全程持有全局静态互斥锁 `registration_mutex_`（`src/ray/stats/metric.h:156`），
// 在 OpenTelemetry 路径经 `OpenTelemetryMetricRecorder::SetMetricValue`
// （`src/ray/observability/open_telemetry_metric_recorder.cc:227-237`）全程持有 `mutex_`，
// `TagKey::Register` 内部持有独立互斥锁；`name` 在构造后只读不变，析构仅在唯一所有者释放时执行一次。
//
// 记录路径不只 `Metric::Record` 一条：`Gauge::set`、`Counter::inc`、`Histogram::observe`
// 分别走 `ray::Gauge::Set`、`ray::Counter::Inc`、`ray::Histogram::Observe`
// （`cpp/src/ray/runtime/metric/metric.cc:22-91`），都取 `&self`，而模块文档明确承诺
// 「可以从远程任务与 actor 状态并发记录」。三条路径同样在
// `OpenTelemetryMetricRecorder::SetMetricValue` 的 `mutex_` 下写入，并且
// `TagKey::Register` 用自己的互斥锁保护标签注册；因此同一个 `ptr` 的所有并发入口都在
// 上游锁的保护下，没有一条是只读裸指针。
unsafe impl Send for MetricInner {}
unsafe impl Sync for MetricInner {}

impl Drop for MetricInner {
    fn drop(&mut self) {
        unsafe {
            rayrust_sys::ray_metric_destroy(self.ptr.as_ptr());
        }
    }
}

impl MetricInner {
    fn from_raw(raw: *mut RayMetric, name: &str, context: &str) -> Result<Self, RayError> {
        let ptr = NonNull::new(raw).ok_or_else(|| ffi_error(context))?;
        Ok(Self {
            ptr,
            name: name.to_string(),
        })
    }

    #[inline]
    fn name(&self) -> &str {
        &self.name
    }

    fn record(&self, value: f64, tags: &[(&str, &str)], context: &str) -> Result<(), RayError> {
        let rc = unsafe {
            with_raw_tags(tags, |tags_ptr, tags_len| {
                rayrust_sys::ray_metric_record(self.ptr.as_ptr(), value, tags_ptr, tags_len)
            })
        };
        if rc == 0 {
            Ok(())
        } else {
            Err(ffi_error(context))
        }
    }
}

impl fmt::Debug for MetricInner {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("MetricInner")
            .field("name", &self.name)
            .finish_non_exhaustive()
    }
}

/// Instantaneous value metric (wraps `ray::Gauge`), retaining the latest finite `f64`
/// (positive, zero, or negative).
pub struct Gauge {
    inner: MetricInner,
}

impl Gauge {
    /// Create a `Gauge` metric.
    ///
    /// `name` must match `^[a-zA-Z_:][a-zA-Z0-9_:]*$`; every key in `tag_keys` must be non-empty,
    /// free of interior NUL bytes, and unique.
    pub fn new(
        name: &str,
        description: &str,
        unit: &str,
        tag_keys: &[&str],
    ) -> Result<Self, RayError> {
        let raw_keys = build_raw_tag_keys(tag_keys);
        let keys_ptr = if raw_keys.is_empty() {
            std::ptr::null()
        } else {
            raw_keys.as_ptr()
        };
        let raw = unsafe {
            rayrust_sys::ray_gauge_create(
                str_to_ray_bytes(name),
                str_to_ray_bytes(description),
                str_to_ray_bytes(unit),
                keys_ptr,
                raw_keys.len(),
            )
        };
        let inner = MetricInner::from_raw(raw, name, "Gauge::new")?;
        Ok(Self { inner })
    }

    /// Return the metric name.
    pub fn name(&self) -> &str {
        self.inner.name()
    }

    /// Set the current `Gauge` value (must be a finite `f64`).
    pub fn set(&self, value: f64, tags: &[(&str, &str)]) -> Result<(), RayError> {
        let rc = unsafe {
            with_raw_tags(tags, |tags_ptr, tags_len| {
                rayrust_sys::ray_gauge_set(self.inner.ptr.as_ptr(), value, tags_ptr, tags_len)
            })
        };
        if rc == 0 {
            Ok(())
        } else {
            Err(ffi_error("Gauge::set"))
        }
    }

    /// Record `value` through the base `ray::Metric::Record` entry point (must be a finite `f64`).
    pub fn record(&self, value: f64, tags: &[(&str, &str)]) -> Result<(), RayError> {
        self.inner.record(value, tags, "Gauge::record")
    }
}

impl fmt::Debug for Gauge {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Gauge")
            .field("name", &self.inner.name)
            .finish()
    }
}

/// Monotonically increasing counter metric (wraps `ray::Counter`).
///
/// OpenCensus counts invocations via `Aggregation::Count()`; OpenTelemetry accumulates non-negative
/// deltas via `RegisterCounterMetric`. `value` must be finite and `>= 0.0`.
pub struct Counter {
    inner: MetricInner,
}

impl Counter {
    /// Create a `Counter` metric.
    ///
    /// `name` must match `^[a-zA-Z_:][a-zA-Z0-9_:]*$`; every key in `tag_keys` must be non-empty,
    /// free of interior NUL bytes, and unique.
    pub fn new(
        name: &str,
        description: &str,
        unit: &str,
        tag_keys: &[&str],
    ) -> Result<Self, RayError> {
        let raw_keys = build_raw_tag_keys(tag_keys);
        let keys_ptr = if raw_keys.is_empty() {
            std::ptr::null()
        } else {
            raw_keys.as_ptr()
        };
        let raw = unsafe {
            rayrust_sys::ray_counter_create(
                str_to_ray_bytes(name),
                str_to_ray_bytes(description),
                str_to_ray_bytes(unit),
                keys_ptr,
                raw_keys.len(),
            )
        };
        let inner = MetricInner::from_raw(raw, name, "Counter::new")?;
        Ok(Self { inner })
    }

    /// Return the metric name.
    pub fn name(&self) -> &str {
        self.inner.name()
    }

    /// Increment the counter by a finite non-negative `value` (`>= 0.0`).
    pub fn inc(&self, value: f64, tags: &[(&str, &str)]) -> Result<(), RayError> {
        let rc = unsafe {
            with_raw_tags(tags, |tags_ptr, tags_len| {
                rayrust_sys::ray_counter_inc(self.inner.ptr.as_ptr(), value, tags_ptr, tags_len)
            })
        };
        if rc == 0 {
            Ok(())
        } else {
            Err(ffi_error("Counter::inc"))
        }
    }

    /// Record a finite non-negative delta (`>= 0.0`) through `ray::Metric::Record`.
    pub fn record(&self, value: f64, tags: &[(&str, &str)]) -> Result<(), RayError> {
        self.inner.record(value, tags, "Counter::record")
    }
}

impl fmt::Debug for Counter {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Counter")
            .field("name", &self.inner.name)
            .finish()
    }
}

/// Bucketed distribution histogram metric (wraps `ray::Histogram`).
pub struct Histogram {
    inner: MetricInner,
}

impl Histogram {
    /// Create a `Histogram` metric.
    ///
    /// `name` must match `^[a-zA-Z_:][a-zA-Z0-9_:]*$`; `boundaries` must be non-empty, finite,
    /// and strictly increasing (`boundaries[i - 1] < boundaries[i]`); every key in `tag_keys` must
    /// be non-empty, free of interior NUL bytes, and unique.
    pub fn new(
        name: &str,
        description: &str,
        unit: &str,
        boundaries: &[f64],
        tag_keys: &[&str],
    ) -> Result<Self, RayError> {
        let raw_keys = build_raw_tag_keys(tag_keys);
        let keys_ptr = if raw_keys.is_empty() {
            std::ptr::null()
        } else {
            raw_keys.as_ptr()
        };
        let bounds_ptr = if boundaries.is_empty() {
            std::ptr::null()
        } else {
            boundaries.as_ptr()
        };
        let raw = unsafe {
            rayrust_sys::ray_histogram_create(
                str_to_ray_bytes(name),
                str_to_ray_bytes(description),
                str_to_ray_bytes(unit),
                bounds_ptr,
                boundaries.len(),
                keys_ptr,
                raw_keys.len(),
            )
        };
        let inner = MetricInner::from_raw(raw, name, "Histogram::new")?;
        Ok(Self { inner })
    }

    /// Return the metric name.
    pub fn name(&self) -> &str {
        self.inner.name()
    }

    /// Observe a finite `f64` sample value.
    pub fn observe(&self, value: f64, tags: &[(&str, &str)]) -> Result<(), RayError> {
        let rc = unsafe {
            with_raw_tags(tags, |tags_ptr, tags_len| {
                rayrust_sys::ray_histogram_observe(
                    self.inner.ptr.as_ptr(),
                    value,
                    tags_ptr,
                    tags_len,
                )
            })
        };
        if rc == 0 {
            Ok(())
        } else {
            Err(ffi_error("Histogram::observe"))
        }
    }

    /// Record a finite `f64` observation through `ray::Metric::Record`.
    pub fn record(&self, value: f64, tags: &[(&str, &str)]) -> Result<(), RayError> {
        self.inner.record(value, tags, "Histogram::record")
    }
}

impl fmt::Debug for Histogram {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Histogram")
            .field("name", &self.inner.name)
            .finish()
    }
}

/// Cumulative sum metric (wraps `ray::Sum`).
///
/// OpenCensus aggregates via `Aggregation::Sum()`; OpenTelemetry registers a
/// `DoubleUpDownCounter` via `RegisterSumMetric`, accepting positive, zero, and negative values.
pub struct Sum {
    inner: MetricInner,
}

impl Sum {
    /// Create a `Sum` metric.
    ///
    /// `name` must match `^[a-zA-Z_:][a-zA-Z0-9_:]*$`; every key in `tag_keys` must be non-empty,
    /// free of interior NUL bytes, and unique.
    pub fn new(
        name: &str,
        description: &str,
        unit: &str,
        tag_keys: &[&str],
    ) -> Result<Self, RayError> {
        let raw_keys = build_raw_tag_keys(tag_keys);
        let keys_ptr = if raw_keys.is_empty() {
            std::ptr::null()
        } else {
            raw_keys.as_ptr()
        };
        let raw = unsafe {
            rayrust_sys::ray_sum_create(
                str_to_ray_bytes(name),
                str_to_ray_bytes(description),
                str_to_ray_bytes(unit),
                keys_ptr,
                raw_keys.len(),
            )
        };
        let inner = MetricInner::from_raw(raw, name, "Sum::new")?;
        Ok(Self { inner })
    }

    /// Return the metric name.
    pub fn name(&self) -> &str {
        self.inner.name()
    }

    /// Record a finite `f64` delta.
    pub fn record(&self, value: f64, tags: &[(&str, &str)]) -> Result<(), RayError> {
        self.inner.record(value, tags, "Sum::record")
    }
}

impl fmt::Debug for Sum {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Sum")
            .field("name", &self.inner.name)
            .finish()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn assert_send_sync<T: Send + Sync>() {}

    #[test]
    fn metric_types_are_send_and_sync() {
        assert_send_sync::<Gauge>();
        assert_send_sync::<Counter>();
        assert_send_sync::<Histogram>();
        assert_send_sync::<Sum>();
    }

    #[test]
    fn construct_and_debug_without_runtime() {
        let g = Gauge::new("unit_gauge", "desc", "u", &["k1"]).expect("Gauge::new");
        let c = Counter::new("_unit:counter_1", "", "", &[]).expect("Counter::new");
        let h = Histogram::new(":unit_hist", "lat", "ms", &[-1.0, 0.0, 2.5], &["k"]).expect("Hist");
        let s = Sum::new("UnitSum_9", "sum", "bytes", &["a", "b"]).expect("Sum::new");

        assert_eq!(g.name(), "unit_gauge");
        assert_eq!(c.name(), "_unit:counter_1");
        assert_eq!(h.name(), ":unit_hist");
        assert_eq!(s.name(), "UnitSum_9");
        assert!(format!("{:?}", g).contains("unit_gauge"));
        assert!(format!("{:?}", c).contains("_unit:counter_1"));
        assert!(format!("{:?}", h).contains(":unit_hist"));
        assert!(format!("{:?}", s).contains("UnitSum_9"));
    }

    #[test]
    fn reject_invalid_names_and_boundaries_without_aborting() {
        for bad in ["", "1digit", "a-b", "a.b", "a b", "指标", "bad\0name"] {
            assert!(matches!(
                Gauge::new(bad, "d", "u", &[]),
                Err(RayError::Ffi(_))
            ));
            assert!(matches!(
                Counter::new(bad, "d", "u", &[]),
                Err(RayError::Ffi(_))
            ));
            assert!(matches!(
                Histogram::new(bad, "d", "u", &[1.0], &[]),
                Err(RayError::Ffi(_))
            ));
            assert!(matches!(
                Sum::new(bad, "d", "u", &[]),
                Err(RayError::Ffi(_))
            ));
        }

        for bad_bounds in [
            &[][..],
            &[f64::NAN][..],
            &[f64::INFINITY][..],
            &[f64::NEG_INFINITY][..],
            &[1.0, 1.0][..],
            &[5.0, 2.0][..],
        ] {
            assert!(matches!(
                Histogram::new("valid_hist", "d", "u", bad_bounds, &[]),
                Err(RayError::Ffi(_))
            ));
        }
    }
}
