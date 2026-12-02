//! Actor pool for distributing work across a set of Ray actors.
//!
//! [`ActorPool`] mirrors Python's `ray.util.ActorPool` with synchronous task
//! submission, synchronous and asynchronous result retrieval, and backpressured
//! `map` helpers:
//! - [`ActorPool::submit`] synchronously dispatches to an idle actor or queues
//!   the closure in FIFO order until an actor becomes free.
//! - [`ActorPool::get_next`] / [`ActorPool::get_next_async`] return results in
//!   exact submission order, even when tasks were queued or mixed with unordered
//!   reads.
//! - [`ActorPool::get_next_unordered`] / [`ActorPool::get_next_unordered_async`]
//!   return any ready result selected by `Ray::wait` (when multiple tasks are
//!   already ready, selection order is unspecified).
//! - [`ActorPool::map`], [`ActorPool::map_unordered`], [`ActorPool::map_async`],
//!   and [`ActorPool::map_unordered_async`] stream an iterator over the pool with
//!   bounded concurrency (at most one in-flight task per actor).
//!
//! ## Example
//!
//! ```no_run
//! use rayrust::prelude::*;
//!
//! let ray = Ray::local()?;
//! let actors = vec![
//!     ray.actor_create("my_factory", &[], &ActorOptions::new())?,
//!     ray.actor_create("my_factory", &[], &ActorOptions::new())?,
//! ];
//! let mut pool: ActorPool<'_, i64> = ActorPool::new(&ray, actors);
//! let results = pool.map(vec![1i64, 2, 3, 4], |actor, v| {
//!     let arg = serialize(&v)?;
//!     Ok(ray.actor_call(actor.id(), "my_factory::work", &[&arg], &[])?.cast())
//! })?;
//! # let _ = results;
//! # Ok::<(), RayError>(())
//! ```

use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::fmt;
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::{Duration, Instant};

use serde::de::DeserializeOwned;

use crate::error::RayError;
use crate::object_ref::{ObjectRef, OBJECT_ID_LEN};
use crate::runtime::{ActorHandle, Ray};

/// 排队等待空闲 actor 的提交闭包。
type PendingSubmit<'a, T> = Box<dyn FnOnce(&ActorHandle) -> Result<ObjectRef<T>, RayError> + 'a>;

/// 单次异步就绪等待的阻塞切片上限：既保持低轮询频率，又保证 `select!` 取消或集合变化后
/// 阻塞池线程能很快归还。
const ASYNC_WAIT_SLICE: Duration = Duration::from_millis(200);

/// 排干过时等待句柄时每步探测当前请求集合的间隔，确保新集合中刚就绪的对象能及时返回。
const OBSOLETE_DRAIN_PROBE_STEP: Duration = Duration::from_millis(5);

/// 可跨取消复用的阻塞任务句柄：普通路径复用 Tokio `spawn_blocking`，本地模式下在持有
/// actor 锁的嵌套调用中改为独立 OS 线程，避免阻塞池被等待外层锁的任务占满时互锁。
enum PoolBlockingHandle<R> {
    Tokio(tokio::task::JoinHandle<R>),
    Thread {
        rx: tokio::sync::oneshot::Receiver<R>,
        done: Arc<AtomicBool>,
    },
}

impl<R> PoolBlockingHandle<R> {
    fn is_finished(&self) -> bool {
        match self {
            PoolBlockingHandle::Tokio(jh) => jh.is_finished(),
            PoolBlockingHandle::Thread { done, .. } => done.load(Ordering::Acquire),
        }
    }

    fn poll_output(
        &mut self,
        cx: &mut Context<'_>,
        label: &'static str,
    ) -> Poll<Result<R, RayError>> {
        match self {
            PoolBlockingHandle::Tokio(jh) => Pin::new(jh).poll(cx).map(|res| {
                res.map_err(|e| RayError::Runtime(format!("{label} join error: {e}")))
            }),
            PoolBlockingHandle::Thread { rx, .. } => Pin::new(rx).poll(cx).map(|res| {
                res.map_err(|_| RayError::Runtime(format!("{label} worker thread panicked")))
            }),
        }
    }

    async fn await_output(&mut self, label: &'static str) -> Result<R, RayError> {
        std::future::poll_fn(|cx| self.poll_output(cx, label)).await
    }

    /// 非阻塞探测一次句柄是否已完成；通过 `tokio::task::unconstrained` 绕过 Tokio 协作预算，
    /// 即使调用方任务已耗尽当前轮询的 coop budget 也不会把已完成的句柄误判为 `Pending`。
    fn try_take_unconstrained(&mut self, label: &'static str) -> Option<Result<R, RayError>> {
        let mut fut = std::pin::pin!(tokio::task::unconstrained(std::future::poll_fn(|cx| {
            self.poll_output(cx, label)
        })));
        let waker = std::task::Waker::noop();
        let mut cx = Context::from_waker(waker);
        match fut.as_mut().poll(&mut cx) {
            Poll::Ready(res) => Some(res),
            Poll::Pending => None,
        }
    }

    /// 同步等待一条尚未消费的异步读取句柄完成（在同步 `get_next` / `get_next_unordered`
    /// 与超时后的异步读取混用时复用同一次解码，避免重复执行 `obj.get()` 造成二次反序列化）。
    /// 仅当调用方指定的 `timeout_ms` 到期时返回 `Err(RayError::Timeout)` 且不消费句柄，
    /// 其余任何终止结果（值或 join/worker 错误）均消费该句柄。
    fn wait_sync_with_timeout(
        &mut self,
        timeout_ms: i32,
        label: &'static str,
        timeout_msg: &'static str,
    ) -> Result<R, RayError> {
        if let Some(res) = self.try_take_unconstrained(label) {
            return res;
        }
        if timeout_ms == 0 {
            return Err(RayError::Timeout(timeout_msg.to_string()));
        }
        // 使用单调 OS 时钟截止时间 + unconstrained 非阻塞轮询，不依赖任何 Tokio runtime
        // 的定时器或 worker 线程：无论调用方是普通 OS 线程还是 Tokio 执行器，即使主 Tokio
        // 运行时唯一 worker 被阻塞，限时重试仍能按时返回并保留 `pending_fetch` 供下次复用。
        let deadline =
            (timeout_ms >= 0).then(|| Instant::now() + Duration::from_millis(timeout_ms as u64));
        loop {
            if let Some(res) = self.try_take_unconstrained(label) {
                return res;
            }
            if deadline.is_some_and(|dl| Instant::now() >= dl) {
                return Err(RayError::Timeout(timeout_msg.to_string()));
            }
            std::thread::sleep(Duration::from_millis(1));
        }
    }
}

fn spawn_pool_blocking<R: Send + 'static>(
    label: &'static str,
    f: impl FnOnce() -> R + Send + 'static,
) -> Result<PoolBlockingHandle<R>, RayError> {
    let held_actors = crate::callback::snapshot_held_actors();
    let cb_tokens = crate::runtime::snapshot_effective_callback_tokens();
    let isolated = crate::async_runtime::is_isolated_local_rt();
    let use_dedicated_thread = crate::runtime::is_local_mode()
        && (crate::callback::has_live_held_actors(&held_actors)
            || crate::async_runtime::is_in_callback_block_on()
            || crate::runtime::has_live_callback_tokens(&cb_tokens));
    if use_dedicated_thread {
        let (tx, rx) = tokio::sync::oneshot::channel();
        let done = Arc::new(AtomicBool::new(false));
        let done_clone = Arc::clone(&done);
        struct SetDoneOnDrop(Arc<AtomicBool>);
        impl Drop for SetDoneOnDrop {
            fn drop(&mut self) {
                self.0.store(true, Ordering::Release);
            }
        }
        let _reaped_rx = crate::callback::spawn_context_tracked_thread(label, (), move || {
            // 即使工作线程 panic 展开也通过 Drop 置位 `done`，确保 0ms 重试能立刻
            // 发现已关闭通道而不是持续返回 Timeout；首槽安装父回调/许可与祖先弱锁快照，
            // 覆盖自定义 `Deserialize` 及其用户 TLS 析构器的全部嵌套调用。
            crate::runtime::install_inherited_thread_tokens(cb_tokens);
            crate::callback::install_inherited_held_actors(held_actors);
            let _mark_done = SetDoneOnDrop(done_clone);
            let out = crate::async_runtime::with_isolated_local_rt_flag(isolated, || {
                crate::callback::with_blocking_submission_context(f)
            });
            let _ = tx.send(out);
        })?;
        return Ok(PoolBlockingHandle::Thread { rx, done });
    }
    // 在主持久化运行时 `RUNTIME` 的 blocking pool 上执行阻塞等待/解码：
    // 既与调用方 Tokio blocking pool 解耦（不受调用方 max_blocking_threads(1) 影响），
    // 又绝不把用户自定义 `Deserialize` / `Drop` 暴露到 `INFRA_RUNTIME` 上，保证 `INFRA_RUNTIME`
    // 永远只运行纯内部非用户协调任务。
    let jh = crate::async_runtime::runtime().spawn_blocking(move || {
        crate::async_runtime::with_isolated_local_rt_flag(isolated, || {
            crate::runtime::with_inherited_thread_tokens(cb_tokens, || {
                crate::callback::with_blocking_submission_context(|| {
                    crate::callback::with_restored_held_actors(held_actors, f)
                })
            })
        })
    });
    Ok(PoolBlockingHandle::Tokio(jh))
}

/// 在双重 `catch_unwind` 内执行一次对象读取与反序列化：将自定义 `Deserialize` 的 panic
/// 及其 payload 析构时的二次 panic 全部转为普通 `Err(RayError::Runtime)`，确保同步与异步
/// 读取路径均能正常退役条目并归还 actor 槽位。
fn run_fetch_catching_panic<T>(
    f: impl FnOnce() -> Result<T, RayError>,
) -> Result<T, RayError> {
    match std::panic::catch_unwind(std::panic::AssertUnwindSafe(f)) {
        Ok(res) => res,
        Err(payload) => {
            let msg = if let Some(s) = payload.downcast_ref::<&str>() {
                (*s).to_string()
            } else if let Some(s) = payload.downcast_ref::<String>() {
                s.clone()
            } else {
                "non-string panic payload".to_string()
            };
            // 将 payload 的析构同样包在 catch_unwind 中；若析构再次 panic，forget 二次
            // payload 防止其自身 Drop 递归展开。
            if let Err(secondary) =
                std::panic::catch_unwind(std::panic::AssertUnwindSafe(move || {
                    drop(payload);
                }))
            {
                std::mem::forget(secondary);
            }
            Err(RayError::Runtime(format!("ActorPool fetch panicked: {msg}")))
        }
    }
}

/// 启动一次有界分片（每片 500ms，总预算 300_000ms）的后台对象读取，使每片 `ray_get`
/// 均受 C 包装层 `RefCountTicket` 保护，避免池超时/取消后遗留的后台拉取撞上 `ray_shutdown`，
/// 同时共享 `run_fetch_catching_panic` 的 panic 隔离逻辑。
fn spawn_pool_fetch<T: DeserializeOwned + Send + 'static>(
    obj_owned: ObjectRef<T>,
) -> Result<PoolBlockingHandle<Result<T, RayError>>, RayError> {
    spawn_pool_blocking("ActorPool fetch", move || {
        run_fetch_catching_panic(move || {
            let deadline = Instant::now() + Duration::from_millis(300_000);
            loop {
                let remaining_ms = deadline
                    .saturating_duration_since(Instant::now())
                    .as_millis()
                    .min(500) as i32;
                let slice_ms = remaining_ms.max(1);
                match obj_owned.get_timeout(slice_ms) {
                    Err(RayError::Timeout(msg)) => {
                        if Instant::now() >= deadline {
                            return Err(RayError::Timeout(msg));
                        }
                    }
                    other => return other,
                }
            }
        })
    })
}

/// 池中一条已分配序号的条目：要么正在某个 actor 上执行，要么在排队自动派发时失败。
enum PoolEntry<T> {
    InFlight {
        obj: ObjectRef<T>,
        actor: ActorHandle,
        /// 跨取消复用的在途异步读取句柄，避免对象就绪后反复取消堆积重复 `Get`。
        pending_fetch: Option<PoolBlockingHandle<Result<T, RayError>>>,
    },
    DispatchFailed(RayError),
}

/// 跨取消复用的在途 `ray_wait` 阻塞句柄，避免反复 `tokio::select!` 取消堆积重复阻塞线程。
struct PendingAsyncWait {
    target_ids: Vec<Vec<u8>>,
    handle: PoolBlockingHandle<Result<Vec<Vec<u8>>, RayError>>,
}

/// A pool of Ray actors that dispatches tasks to idle actors and collects results.
///
/// Each distinct actor handle executes at most one submitted task at a time from
/// this pool. When all actors are busy, [`ActorPool::submit`] queues closures in
/// FIFO order and dispatches them as actors finish earlier work or new actors
/// are added via [`ActorPool::push`].
///
/// ## Threading and execution notes
///
/// - Submission closures passed to [`ActorPool::submit`] and `map*` (including
///   [`ActorPool::map_async`] and [`ActorPool::map_unordered_async`]) run
///   synchronously on the caller's thread. In local mode, synchronous actor
///   submission executes the actor method inline before returning.
/// - `ActorPool` is `!Send` because queued closures do not carry a `Send` bound,
///   even when the queue is currently empty.
/// - The pool is generic over the task result type `T` and borrows `&'a Ray` for
///   waiting on in-flight object references.
pub struct ActorPool<'a, T> {
    ray: &'a Ray,
    idle_actors: VecDeque<ActorHandle>,
    /// 本池持有的全部 actor ID（空闲与忙碌合计），防止同一 actor 占据多个槽位。
    known_actor_ids: HashSet<Vec<u8>>,
    /// 按提交序号保存正在执行或后台派发失败的任务，保证有序取回严格按提交顺序返回。
    entries: BTreeMap<u64, PoolEntry<T>>,
    /// 在途对象 ID 到提交序号的反向索引，用于去重校验与无序取回时的常数时间查找。
    in_flight_ids: HashMap<Vec<u8>, u64>,
    pending_submits: VecDeque<(u64, PendingSubmit<'a, T>)>,
    /// 复用中的异步 `ray_wait` 任务，防止重复取消在 tokio blocking pool 堆积等待线程。
    pending_wait: Option<PendingAsyncWait>,
    next_seq: u64,
}

impl<T> fmt::Debug for ActorPool<'_, T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ActorPool")
            .field("idle_count", &self.idle_actors.len())
            .field("in_flight_count", &self.in_flight_ids.len())
            .field("pending_count", &self.pending_submits.len())
            .field(
                "failed_dispatch_count",
                &(self.entries.len() - self.in_flight_ids.len()),
            )
            .finish()
    }
}

fn panic_payload_to_string(payload: &(dyn std::any::Any + Send)) -> String {
    if let Some(s) = payload.downcast_ref::<&'static str>() {
        (*s).to_string()
    } else if let Some(s) = payload.downcast_ref::<String>() {
        s.clone()
    } else {
        "non-string panic payload".to_string()
    }
}

/// 判定 `Ray::wait` 返回的错误是否属于单个对象的永久错误（如 `ObjectUnknownOwner`）。
/// 不包含泛化 `RayError::Ffi`（例如等待结果数组分配失败等与单个对象无关的临时错误）。
fn is_permanent_object_error(err: &RayError) -> bool {
    matches!(
        err,
        RayError::Ray(_) | RayError::Unreconstructable(_) | RayError::ObjectNotFound(_)
    )
}

impl<'a, T> ActorPool<'a, T> {
    /// Create a new actor pool from an iterator of actor handles.
    ///
    /// Duplicate actor handles (sharing the same binary actor ID) are
    /// deduplicated so a single actor never occupies more than one pool slot.
    /// An empty pool is valid: tasks submitted while empty are queued and
    /// dispatched once actors are added via [`ActorPool::push`].
    pub fn new(ray: &'a Ray, actors: impl IntoIterator<Item = ActorHandle>) -> Self {
        let mut idle_actors = VecDeque::new();
        let mut known_actor_ids = HashSet::new();
        for actor in actors {
            if known_actor_ids.insert(actor.id().to_vec()) {
                idle_actors.push_back(actor);
            }
        }
        ActorPool {
            ray,
            idle_actors,
            known_actor_ids,
            entries: BTreeMap::new(),
            in_flight_ids: HashMap::new(),
            pending_submits: VecDeque::new(),
            pending_wait: None,
            next_seq: 0,
        }
    }

    /// Add an actor to the pool.
    ///
    /// Returns [`RayError::Ffi`] if an actor with the same binary ID is already
    /// owned by this pool (whether idle or busy).
    ///
    /// If queued submissions are waiting for an actor, queued closures are
    /// dispatched immediately. If a queued closure fails or panics during
    /// dispatch, its error is recorded under that submission's sequence number
    /// and returned when that submission is read via `get_next*` /
    /// `get_next_unordered*`, while the actor remains available in the pool.
    pub fn push(&mut self, actor: ActorHandle) -> Result<(), RayError> {
        if !self.known_actor_ids.insert(actor.id().to_vec()) {
            return Err(RayError::Ffi(
                "ActorPool already contains an actor with this ID".to_string(),
            ));
        }
        self.idle_actors.push_back(actor);
        self.dispatch_pending_recorded();
        Ok(())
    }

    /// Remove and return an idle actor from the pool, if one is available.
    pub fn pop_idle(&mut self) -> Option<ActorHandle> {
        let actor = self.idle_actors.pop_front()?;
        self.known_actor_ids.remove(actor.id());
        Some(actor)
    }

    /// Return `true` if at least one actor in the pool is currently idle.
    pub fn has_free(&self) -> bool {
        !self.idle_actors.is_empty()
    }

    /// Return `true` if any tasks are in flight, queued, or hold an unread
    /// queued-dispatch error.
    pub fn has_next(&self) -> bool {
        !self.entries.is_empty() || !self.pending_submits.is_empty()
    }

    /// Number of idle actors currently available in the pool.
    pub fn idle_count(&self) -> usize {
        self.idle_actors.len()
    }

    /// Number of tasks currently running on actors in the pool.
    pub fn in_flight_count(&self) -> usize {
        self.in_flight_ids.len()
    }

    /// Number of submitted closures queued waiting for an idle actor.
    pub fn pending_count(&self) -> usize {
        self.pending_submits.len()
    }

    /// Total number of actors owned by the pool (idle plus busy).
    pub fn len(&self) -> usize {
        self.idle_actors.len() + self.in_flight_ids.len()
    }

    /// Return `true` if the pool currently owns no actors.
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Consume the pool and return all actors (both idle and busy).
    ///
    /// Any queued closures, unread dispatch errors, and in-flight tracking
    /// state are dropped; actors themselves are not killed.
    pub fn into_actors(self) -> Vec<ActorHandle> {
        let mut actors = Vec::with_capacity(self.idle_actors.len() + self.in_flight_ids.len());
        actors.extend(self.idle_actors);
        for entry in self.entries.into_values() {
            if let PoolEntry::InFlight { actor, .. } = entry {
                actors.push(actor);
            }
        }
        actors
    }

    /// Submit a task closure to the pool.
    ///
    /// When an actor is idle and no earlier submissions are queued, `f` runs
    /// synchronously on that actor right away:
    /// - If `f` returns an error, or produces an [`ObjectRef`] that is not 28
    ///   bytes wide, belongs to a stale runtime generation, or duplicates an
    ///   already in-flight object ID, the actor stays idle in the pool and the
    ///   error is returned immediately.
    /// - If `f` panics during this immediate dispatch, the panic propagates to
    ///   the caller while the actor remains intact in the idle queue.
    ///
    /// When all actors are busy (or earlier submissions are already queued), `f`
    /// is queued in FIFO order and executed once an actor becomes free. Any
    /// error or panic when a queued closure is later dispatched is caught and
    /// recorded under its own submission sequence and surfaced when that entry
    /// is read via `get_next*` or `get_next_unordered*`, never overwriting
    /// another submission's outcome.
    pub fn submit<F>(&mut self, f: F) -> Result<(), RayError>
    where
        F: FnOnce(&ActorHandle) -> Result<ObjectRef<T>, RayError> + 'a,
    {
        let seq = self.alloc_seq();
        if self.pending_submits.is_empty() && !self.idle_actors.is_empty() {
            self.dispatch_one(seq, f)
        } else {
            self.pending_submits.push_back((seq, Box::new(f)));
            self.dispatch_pending_recorded();
            Ok(())
        }
    }

    /// 分配单调递增的提交序号。
    fn alloc_seq(&mut self) -> u64 {
        let seq = self.next_seq;
        self.next_seq = self
            .next_seq
            .checked_add(1)
            .expect("ActorPool submission sequence overflow");
        seq
    }

    /// 借用队头空闲 actor 执行闭包，在闭包返回且 `ObjectRef` 校验全部通过后再出队，
    /// 确保闭包返回错误或触发 panic 展开时均不丢失 actor。
    fn dispatch_one<F>(&mut self, seq: u64, f: F) -> Result<(), RayError>
    where
        F: FnOnce(&ActorHandle) -> Result<ObjectRef<T>, RayError>,
    {
        let obj = {
            let actor = self
                .idle_actors
                .front()
                .expect("dispatch_one requires at least one idle actor");
            f(actor)?
        };
        if obj.id().len() != OBJECT_ID_LEN {
            return Err(RayError::Ffi(format!(
                "ActorPool::submit expected a {}-byte ObjectRef ID, got {} bytes",
                OBJECT_ID_LEN,
                obj.id().len()
            )));
        }
        crate::object_ref::check_epoch(obj.epoch)?;
        if self.in_flight_ids.contains_key(obj.id()) {
            return Err(RayError::Ffi(
                "ActorPool::submit received a duplicate in-flight ObjectRef ID".to_string(),
            ));
        }
        let actor = self
            .idle_actors
            .pop_front()
            .expect("idle_actors remained non-empty during dispatch_one");
        self.in_flight_ids.insert(obj.id().to_vec(), seq);
        self.entries.insert(
            seq,
            PoolEntry::InFlight {
                obj,
                actor,
                pending_fetch: None,
            },
        );
        Ok(())
    }

    /// 按 FIFO 顺序将排队闭包派发给空闲 actor；任何排队闭包的派发错误或 panic 都挂在
    /// 它自己的提交序号上，绝不覆盖先前已完成任务的结果或阻塞后续排队任务的派发。
    fn dispatch_pending_recorded(&mut self) {
        while !self.idle_actors.is_empty() && !self.pending_submits.is_empty() {
            let (seq, f) = self
                .pending_submits
                .pop_front()
                .expect("pending_submits checked non-empty");
            let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                self.dispatch_one(seq, f)
            }));
            match outcome {
                Ok(Ok(())) => {}
                Ok(Err(err)) => {
                    self.entries.insert(seq, PoolEntry::DispatchFailed(err));
                }
                Err(payload) => {
                    let msg = panic_payload_to_string(&*payload);
                    // 单独在 catch_unwind 内释放 panic 载荷；若析构再次 panic，显式 forget
                    // 二次载荷，防止二次载荷自身的 Drop 再次展开导致前一个已完成结果丢失。
                    if let Err(secondary) = std::panic::catch_unwind(
                        std::panic::AssertUnwindSafe(move || drop(payload)),
                    ) {
                        std::mem::forget(secondary);
                    }
                    self.entries.insert(
                        seq,
                        PoolEntry::DispatchFailed(RayError::Ffi(format!(
                            "ActorPool queued submission panicked: {msg}"
                        ))),
                    );
                }
            }
        }
    }

    /// 为 `map*` 提供的即时派发入口：要求外部已保证空闲且无排队闭包，不要求闭包满足 `'a`。
    fn dispatch_immediate<F>(&mut self, f: F) -> Result<(), RayError>
    where
        F: FnOnce(&ActorHandle) -> Result<ObjectRef<T>, RayError>,
    {
        debug_assert!(self.pending_submits.is_empty());
        let seq = self.alloc_seq();
        self.dispatch_one(seq, f)
    }

    /// 校验读取前置条件并在需要时尝试补发排队任务，确保 `entries` 至少含有一项。
    fn ensure_ready_entry(&mut self) -> Result<(), RayError> {
        if !self.has_next() {
            return Err(RayError::Ffi("ActorPool has no pending tasks".to_string()));
        }
        if self.entries.is_empty() {
            if self.idle_actors.is_empty() {
                return Err(RayError::Ffi(
                    "ActorPool has queued tasks but no actors".to_string(),
                ));
            }
            self.dispatch_pending_recorded();
            if self.entries.is_empty() {
                return Err(RayError::Ffi("ActorPool has no pending tasks".to_string()));
            }
        }
        Ok(())
    }

    /// 校验毫秒超时参数，`None` 映射为 `-1`（无限等待），其余小于 `-1` 的值返回 `RayError::Ffi`。
    fn validate_timeout_opt(timeout_ms: Option<i32>) -> Result<i32, RayError> {
        match timeout_ms {
            None => Ok(-1),
            Some(ms) if ms >= -1 => Ok(ms),
            Some(ms) => Err(RayError::Ffi(format!(
                "timeout_ms must be -1 (wait forever) or non-negative, got {}",
                ms
            ))),
        }
    }

    /// 从 `entries` 移除已完成或已退役的在途任务，将 actor 归还到空闲队列尾部并派发排队任务。
    /// 不丢弃 `pending_wait`：若存在先前取消的异步等待句柄，保留至其自然结束或被下一次异步
    /// 等待排干，防止同步与异步读取混用时脱管堆积阻塞等待线程。
    fn finish_in_flight(&mut self, seq: u64) {
        let removed = self
            .entries
            .remove(&seq)
            .expect("finished sequence must exist in entries");
        let PoolEntry::InFlight {
            obj,
            actor,
            pending_fetch: _,
        } = removed
        else {
            panic!("finish_in_flight called on non-InFlight entry");
        };
        self.in_flight_ids.remove(obj.id());
        self.idle_actors.push_back(actor);
        self.dispatch_pending_recorded();
    }

    /// 若 `entries` 中存在已经失败的后台排队派发项，弹出其中序号最早的一项返回。
    fn pop_first_dispatch_failure(&mut self) -> Option<RayError> {
        let failed_seq = self.entries.iter().find_map(|(&seq, entry)| match entry {
            PoolEntry::DispatchFailed(_) => Some(seq),
            PoolEntry::InFlight { .. } => None,
        })?;
        match self.entries.remove(&failed_seq) {
            Some(PoolEntry::DispatchFailed(err)) => Some(err),
            _ => unreachable!("selected sequence was DispatchFailed"),
        }
    }

    /// 批量 `Wait` 报对象级错误时，用 0ms 非阻塞探测定位首个永久损坏的在途条目，将其退役并
    /// 归还对应 actor，避免单个坏对象永久卡死同批健康任务。
    fn retire_first_broken_in_flight(&mut self) -> Option<RayError> {
        let candidates: Vec<(u64, ObjectRef<T>)> = self
            .entries
            .iter()
            .filter_map(|(&seq, entry)| match entry {
                PoolEntry::InFlight { obj, .. } => Some((seq, obj.clone())),
                PoolEntry::DispatchFailed(_) => None,
            })
            .collect();
        for (seq, obj) in candidates {
            if let Err(err) = self.ray.wait(&[obj], 1, 0) {
                if is_permanent_object_error(&err) {
                    self.finish_in_flight(seq);
                    return Some(err);
                }
            }
        }
        None
    }
}

impl<T: DeserializeOwned> ActorPool<'_, T> {
    /// 将一条已产出结果的 `pending_fetch` 收尾：总是先清除句柄避免二次轮询，
    /// 再按结果决定是否退役在途条目并归还 actor。
    fn finalize_consumed_pending_fetch(
        &mut self,
        seq: u64,
        res: Result<Result<T, RayError>, RayError>,
    ) -> Result<T, RayError> {
        if let Some(PoolEntry::InFlight { pending_fetch, .. }) = self.entries.get_mut(&seq) {
            *pending_fetch = None;
        }
        match res {
            Ok(Ok(val)) => {
                self.finish_in_flight(seq);
                Ok(val)
            }
            Ok(Err(RayError::Timeout(msg))) => {
                // 单次内部 `obj.get_timeout` 超时：已清空句柄，保留在途条目供后续继续读取。
                Err(RayError::Timeout(msg))
            }
            Ok(Err(err)) => {
                self.finish_in_flight(seq);
                Err(err)
            }
            Err(join_err) => {
                // 后台解码任务/线程 panic：清除已消费句柄并退役该条目，避免下次重试二次 panic。
                self.finish_in_flight(seq);
                Err(join_err)
            }
        }
    }

    /// 若该条目已有先前异步调用留下的 `pending_fetch`，同步等待并消费它（避免重复解码）；
    /// 返回 `Some(res)` 表示已处理完毕（含调用方超时，此时保留句柄），`None` 表示无挂起读取。
    fn try_consume_pending_fetch_sync(
        &mut self,
        seq: u64,
        timeout_ms: i32,
        timeout_msg: &'static str,
    ) -> Option<Result<T, RayError>> {
        let res = {
            let entry = self
                .entries
                .get_mut(&seq)
                .expect("seq must exist in entries");
            let PoolEntry::InFlight { pending_fetch, .. } = entry else {
                return None;
            };
            let handle = pending_fetch.as_mut()?;
            handle.wait_sync_with_timeout(timeout_ms, "ActorPool fetch", timeout_msg)
        };
        if let Err(RayError::Timeout(msg)) = res {
            // 调用方截止时间到达：句柄未被消费，保留供后续重试。
            return Some(Err(RayError::Timeout(msg)));
        }
        Some(self.finalize_consumed_pending_fetch(seq, res))
    }

    /// 非阻塞检查任意挂起的 `pending_fetch` 是否已完成；若完成则立即消费并收尾返回。
    fn try_pop_any_ready_pending_fetch_sync(&mut self) -> Option<Result<T, RayError>> {
        let mut ready: Option<(u64, Result<Result<T, RayError>, RayError>)> = None;
        for (&seq, entry) in self.entries.iter_mut() {
            if let PoolEntry::InFlight {
                pending_fetch: Some(handle),
                ..
            } = entry
            {
                if let Some(res) = handle.try_take_unconstrained("ActorPool fetch") {
                    ready = Some((seq, res));
                    break;
                }
            }
        }
        let (seq, res) = ready?;
        Some(self.finalize_consumed_pending_fetch(seq, res))
    }

    /// Block until the oldest submitted task finishes and return its result.
    ///
    /// Results are always returned in submission order, even if earlier tasks
    /// were queued in the pending backlog or later tasks were already consumed
    /// via [`ActorPool::get_next_unordered`].
    ///
    /// `timeout_ms` follows [`Ray::wait`]: `None` or `Some(-1)` waits forever,
    /// non-negative values bound the wait in milliseconds, and any other
    /// negative value returns [`RayError::Ffi`].
    ///
    /// On [`RayError::Timeout`], the task remains in flight and its actor stays
    /// busy so a later call can retrieve the result (this holds in both cluster
    /// and local mode). On any non-timeout outcome (value, task/actor/decode
    /// error, or permanent object wait error such as `ObjectUnknownOwner`), the
    /// entry is retired, the actor is returned to the idle queue, and the next
    /// queued submission is dispatched; any dispatch failure or panic for a
    /// later queued submission is recorded under that submission's own sequence
    /// and never overwrites this task's result.
    pub fn get_next(&mut self, timeout_ms: Option<i32>) -> Result<T, RayError> {
        let timeout = Self::validate_timeout_opt(timeout_ms)?;
        self.ensure_ready_entry()?;

        let seq = *self
            .entries
            .keys()
            .next()
            .expect("entries checked non-empty");
        if matches!(self.entries.get(&seq), Some(PoolEntry::DispatchFailed(_))) {
            let Some(PoolEntry::DispatchFailed(err)) = self.entries.remove(&seq) else {
                unreachable!();
            };
            return Err(err);
        }

        // 若该条目已有先前异步读取超时留下的 `pending_fetch`，直接同步等待并复用该解码结果。
        if let Some(fetch_res) =
            self.try_consume_pending_fetch_sync(seq, timeout, "ActorPool::get_next timed out")
        {
            return fetch_res;
        }

        let obj = match self.entries.get(&seq) {
            Some(PoolEntry::InFlight { obj, .. }) => obj.clone(),
            _ => unreachable!("checked InFlight"),
        };

        // 有限超时先用 `Ray::wait` 做就绪判定：Ray 2.56.1 本地模式的 `Get` 超时抛出通用
        // `RayException`（映射到 `RayError::Ray` 而非 `RayError::Timeout`），直接 `get_timeout`
        // 会误把未完成任务当成失败移出池。
        if timeout >= 0 {
            match self.ray.wait(&[obj.clone()], 1, timeout) {
                Ok((ready, _)) => {
                    if ready.is_empty() {
                        return Err(RayError::Timeout(
                            "ActorPool::get_next timed out".to_string(),
                        ));
                    }
                }
                Err(err) => {
                    if is_permanent_object_error(&err) {
                        self.finish_in_flight(seq);
                    }
                    return Err(err);
                }
            }
        }

        let result = run_fetch_catching_panic(|| obj.get());
        if let Err(RayError::Timeout(msg)) = result {
            return Err(RayError::Timeout(msg));
        }

        self.finish_in_flight(seq);
        result
    }

    /// Block until any in-flight task is ready (or an unread queued-dispatch
    /// error is available) and return its result.
    ///
    /// When multiple tasks are already ready, `Ray::wait` chooses one without
    /// guaranteeing historical completion order.
    ///
    /// `timeout_ms` follows [`Ray::wait`]: `None` or `Some(-1)` waits forever,
    /// non-negative values bound the wait in milliseconds, and any other
    /// negative value returns [`RayError::Ffi`].
    ///
    /// If no task becomes ready before the timeout expires, returns
    /// [`RayError::Timeout`] while keeping all tasks in flight. If a batch
    /// `Wait` fails due to a permanently broken object reference (for example
    /// `ObjectUnknownOwner`), that entry is identified, retired, and its actor
    /// returned so healthy in-flight tasks can still be retrieved on subsequent
    /// calls.
    pub fn get_next_unordered(&mut self, timeout_ms: Option<i32>) -> Result<T, RayError> {
        let timeout = Self::validate_timeout_opt(timeout_ms)?;
        self.ensure_ready_entry()?;

        if let Some(err) = self.pop_first_dispatch_failure() {
            return Err(err);
        }

        // 优先复用任何已完成的 `pending_fetch`（避免对同一就绪条目重复反序列化）。
        if let Some(res) = self.try_pop_any_ready_pending_fetch_sync() {
            return res;
        }

        let has_pending_fetch = self.entries.values().any(|entry| {
            matches!(
                entry,
                PoolEntry::InFlight {
                    pending_fetch: Some(_),
                    ..
                }
            )
        });
        let other_refs: Vec<ObjectRef<T>> = self
            .entries
            .values()
            .filter_map(|entry| match entry {
                PoolEntry::InFlight {
                    obj,
                    pending_fetch: None,
                    ..
                } => Some(obj.clone()),
                _ => None,
            })
            .collect();

        let ready_id: Vec<u8> = if !has_pending_fetch {
            // 无挂起异步读取时保持单次 `Ray::wait` 快速路径。
            let (ready, _) = match self.ray.wait(&other_refs, 1, timeout) {
                Ok(pair) => pair,
                Err(err) => {
                    if is_permanent_object_error(&err) {
                        if let Some(broken_err) = self.retire_first_broken_in_flight() {
                            return Err(broken_err);
                        }
                    }
                    return Err(err);
                }
            };
            if ready.is_empty() {
                return Err(RayError::Timeout(
                    "ActorPool::get_next_unordered timed out".to_string(),
                ));
            }
            ready[0].id().to_vec()
        } else {
            // 存在尚未完成的 `pending_fetch` 时，在统一截止时间内轮询所有 `pending_fetch`
            // 与 `other_refs`，确保任一边先完成即可立即返回，不被另一边挡住。
            let deadline = (timeout >= 0)
                .then(|| Instant::now() + Duration::from_millis(timeout as u64));
            loop {
                if let Some(res) = self.try_pop_any_ready_pending_fetch_sync() {
                    return res;
                }
                let remaining_ms = match deadline {
                    Some(dl) => {
                        let rem = dl.saturating_duration_since(Instant::now());
                        let ms = rem.as_millis().min(i32::MAX as u128) as i32;
                        if rem.is_zero() && timeout != 0 {
                            return Err(RayError::Timeout(
                                "ActorPool::get_next_unordered timed out".to_string(),
                            ));
                        }
                        Some(ms)
                    }
                    None => None,
                };
                if !other_refs.is_empty() {
                    let slice_ms = match remaining_ms {
                        Some(ms) => ms.min(10),
                        None => 10,
                    };
                    let (ready, _) = match self.ray.wait(&other_refs, 1, slice_ms) {
                        Ok(pair) => pair,
                        Err(err) => {
                            if is_permanent_object_error(&err) {
                                if let Some(broken_err) = self.retire_first_broken_in_flight() {
                                    return Err(broken_err);
                                }
                            }
                            return Err(err);
                        }
                    };
                    if !ready.is_empty() {
                        break ready[0].id().to_vec();
                    }
                    if timeout == 0
                        || deadline.is_some_and(|dl| Instant::now() >= dl)
                    {
                        if let Some(res) = self.try_pop_any_ready_pending_fetch_sync() {
                            return res;
                        }
                        return Err(RayError::Timeout(
                            "ActorPool::get_next_unordered timed out".to_string(),
                        ));
                    }
                } else {
                    if timeout == 0
                        || deadline.is_some_and(|dl| Instant::now() >= dl)
                    {
                        if let Some(res) = self.try_pop_any_ready_pending_fetch_sync() {
                            return res;
                        }
                        return Err(RayError::Timeout(
                            "ActorPool::get_next_unordered timed out".to_string(),
                        ));
                    }
                    let sleep_ms = remaining_ms.map_or(1, |ms| ms.clamp(1, 2));
                    std::thread::sleep(Duration::from_millis(sleep_ms as u64));
                }
            }
        };

        let seq = *self
            .in_flight_ids
            .get(ready_id.as_slice())
            .expect("ready object must be tracked in in_flight_ids");
        let obj = match self.entries.get(&seq) {
            Some(PoolEntry::InFlight { obj, .. }) => obj.clone(),
            _ => unreachable!("in_flight_ids always maps to InFlight"),
        };

        let result = run_fetch_catching_panic(|| obj.get());
        if let Err(RayError::Timeout(msg)) = result {
            return Err(RayError::Timeout(msg));
        }

        self.finish_in_flight(seq);
        result
    }

    /// Map a closure over an iterator of inputs using the pool, returning
    /// results in exact input order.
    ///
    /// Submissions are synchronous and backpressured so at most one task per
    /// actor is in flight at a time. Returns [`RayError::Ffi`] if the pool still
    /// has pending or in-flight tasks, or if `values` is non-empty and the pool
    /// has no actors. An empty iterator returns `Ok(Vec::new())` immediately.
    ///
    /// If a submission or task fails partway through, remaining iterator items
    /// are not submitted; any already-submitted tasks remain in flight in the
    /// pool and should be drained via `get_next*` or `get_next_unordered*`
    /// before starting another `map*` call.
    pub fn map<I, V, F>(&mut self, values: I, mut f: F) -> Result<Vec<T>, RayError>
    where
        I: IntoIterator<Item = V>,
        F: FnMut(&ActorHandle, V) -> Result<ObjectRef<T>, RayError>,
    {
        if self.has_next() {
            return Err(RayError::Ffi(
                "ActorPool::map requires no pending or in-flight tasks".to_string(),
            ));
        }
        let mut iter = values.into_iter().fuse().peekable();
        if iter.peek().is_none() {
            return Ok(Vec::new());
        }
        if self.is_empty() {
            return Err(RayError::Ffi("ActorPool has no actors".to_string()));
        }

        let mut results = Vec::new();
        while self.has_free() {
            let Some(val) = iter.next() else { break };
            self.dispatch_immediate(|actor| f(actor, val))?;
        }
        while self.has_next() {
            results.push(self.get_next(None)?);
            if let Some(val) = iter.next() {
                self.dispatch_immediate(|actor| f(actor, val))?;
            }
        }
        Ok(results)
    }

    /// Map a closure over an iterator of inputs using the pool, returning
    /// results in arbitrary ready order as selected by `Ray::wait`.
    ///
    /// Submissions are synchronous and backpressured so at most one task per
    /// actor is in flight at a time. Preconditions and partial-failure behavior
    /// match [`ActorPool::map`].
    pub fn map_unordered<I, V, F>(&mut self, values: I, mut f: F) -> Result<Vec<T>, RayError>
    where
        I: IntoIterator<Item = V>,
        F: FnMut(&ActorHandle, V) -> Result<ObjectRef<T>, RayError>,
    {
        if self.has_next() {
            return Err(RayError::Ffi(
                "ActorPool::map_unordered requires no pending or in-flight tasks".to_string(),
            ));
        }
        let mut iter = values.into_iter().fuse().peekable();
        if iter.peek().is_none() {
            return Ok(Vec::new());
        }
        if self.is_empty() {
            return Err(RayError::Ffi("ActorPool has no actors".to_string()));
        }

        let mut results = Vec::new();
        while self.has_free() {
            let Some(val) = iter.next() else { break };
            self.dispatch_immediate(|actor| f(actor, val))?;
        }
        while self.has_next() {
            results.push(self.get_next_unordered(None)?);
            if let Some(val) = iter.next() {
                self.dispatch_immediate(|actor| f(actor, val))?;
            }
        }
        Ok(results)
    }
}

impl<T: DeserializeOwned + Send + 'static> ActorPool<'_, T> {
    /// 以单槽可复用阻塞句柄等待 `refs` 中至少一个对象就绪：
    /// - 任意时刻每个 `ActorPool` 最多只有一个在途后台 `ray_wait` 阻塞任务（即便有序与无序
    ///   读取交替取消，或同步与异步读取混用导致目标集合变化，也会先等旧的短切片任务退出，
    ///   绝不堆积重叠等待线程）；
    /// - 对 `Duration::ZERO` 零超时探测，直接执行一次即时 0ms 非阻塞 `wait` 检查当前请求集合，
    ///   既不占用阻塞池线程，也不会因旧的有序等待而遗漏同批已就绪对象；
    /// - 使用 `timeout.saturating_sub(start.elapsed())` 计算剩余预算，避免 `Duration::MAX`
    ///   与 `Instant::now()` 相加溢出。
    async fn wait_for_ready_async(
        &mut self,
        refs: &[ObjectRef<T>],
        timeout: Option<Duration>,
        timeout_msg: &'static str,
    ) -> Result<Vec<Vec<u8>>, RayError> {
        let target_ids: Vec<Vec<u8>> = refs.iter().map(|r| r.id().to_vec()).collect();

        // 零超时探测：顺手清理已完成的旧背景句柄，然后对当前请求集合做一次新鲜的 0ms 非阻塞
        // `wait`，不启动新背景线程，也不漏掉其他已就绪对象。
        if timeout == Some(Duration::ZERO) {
            if self
                .pending_wait
                .as_ref()
                .is_some_and(|pw| pw.handle.is_finished())
            {
                let mut old = self.pending_wait.take().expect("checked Some");
                let _ = old.handle.await_output("ActorPool wait").await;
            }
            let (ready, _) = crate::runtime::wait(refs, 1, 0)?;
            if ready.is_empty() {
                return Err(RayError::Timeout(timeout_msg.to_string()));
            }
            return Ok(ready.into_iter().map(|r| r.id().to_vec()).collect());
        }

        let start = Instant::now();
        let remaining_budget = |start: Instant, timeout: Option<Duration>| -> Option<Duration> {
            timeout.map(|budget| budget.saturating_sub(start.elapsed()))
        };
        let timeout_or_ready_now = |refs: &[ObjectRef<T>]| -> Result<Vec<Vec<u8>>, RayError> {
            let (ready_now, _) = crate::runtime::wait(refs, 1, 0)?;
            if !ready_now.is_empty() {
                return Ok(ready_now.into_iter().map(|r| r.id().to_vec()).collect());
            }
            Err(RayError::Timeout(timeout_msg.to_string()))
        };

        loop {
            let reuse = self
                .pending_wait
                .as_ref()
                .is_some_and(|pw| pw.target_ids == target_ids);

            // 目标集合变化时：一边排干过时的短切片旧等待句柄（不新开第二个背景等待），
            // 一边每隔极短步进对当前请求集合做 0ms 非阻塞探测，避免在旧句柄退出前错过新集合中
            // 刚就绪的对象。
            while !reuse && self.pending_wait.is_some() {
                let (ready_now, _) = crate::runtime::wait(refs, 1, 0)?;
                if !ready_now.is_empty() {
                    if self
                        .pending_wait
                        .as_ref()
                        .is_some_and(|pw| pw.handle.is_finished())
                    {
                        let mut old = self.pending_wait.take().expect("checked Some");
                        let _ = old.handle.await_output("ActorPool wait").await;
                    }
                    return Ok(ready_now.into_iter().map(|r| r.id().to_vec()).collect());
                }

                let step = match remaining_budget(start, timeout) {
                    Some(rem) if rem.is_zero() => return timeout_or_ready_now(refs),
                    Some(rem) => rem.min(OBSOLETE_DRAIN_PROBE_STEP),
                    None => OBSOLETE_DRAIN_PROBE_STEP,
                };
                // 排空过期等待的定时探测挂在内部已启用 timer driver 的 `infra_runtime()` 上，
                // 避免 `get_next_async(None)` 在未开启 timer driver 的调用方运行时上调用
                // `tokio::time::timeout` 触发 panic。
                struct AbortOnDrop(tokio::task::JoinHandle<()>);
                impl Drop for AbortOnDrop {
                    fn drop(&mut self) {
                        self.0.abort();
                    }
                }
                let mut reprobe =
                    AbortOnDrop(crate::async_runtime::infra_runtime().spawn(async move {
                        tokio::time::sleep(step).await;
                    }));
                let handle = &mut self
                    .pending_wait
                    .as_mut()
                    .expect("checked Some")
                    .handle;
                let drained = std::future::poll_fn(|cx| {
                    if handle.poll_output(cx, "ActorPool wait").is_ready() {
                        return Poll::Ready(true);
                    }
                    if Pin::new(&mut reprobe.0).poll(cx).is_ready() {
                        return Poll::Ready(false);
                    }
                    Poll::Pending
                })
                .await;
                if drained {
                    self.pending_wait = None;
                }
            }

            if self.pending_wait.is_none() {
                // 在排队后台阻塞 `wait` 之前先做一次 0ms 非阻塞探测：如果对象已经就绪，
                // 立刻返回，避免阻塞池满载时白白排队导致正超时误判。
                let (ready_now, _) = crate::runtime::wait(refs, 1, 0)?;
                if !ready_now.is_empty() {
                    return Ok(ready_now.into_iter().map(|r| r.id().to_vec()).collect());
                }

                let slice_ms = if let Some(rem) = remaining_budget(start, timeout) {
                    if rem.is_zero() {
                        return timeout_or_ready_now(refs);
                    }
                    let slice = rem.min(ASYNC_WAIT_SLICE);
                    i32::try_from(slice.as_millis().max(1)).unwrap_or(i32::MAX)
                } else {
                    i32::try_from(ASYNC_WAIT_SLICE.as_millis()).unwrap_or(200)
                };

                let wait_refs: Vec<ObjectRef<T>> = refs.to_vec();
                let handle = spawn_pool_blocking("ActorPool wait", move || {
                    let (ready, _) = crate::runtime::wait(&wait_refs, 1, slice_ms)?;
                    Ok(ready.into_iter().map(|r| r.id().to_vec()).collect())
                })?;
                self.pending_wait = Some(PendingAsyncWait {
                    target_ids: target_ids.clone(),
                    handle,
                });
            }

            let wait_res = if let Some(rem) = remaining_budget(start, timeout) {
                if rem.is_zero() {
                    return timeout_or_ready_now(refs);
                }
                let handle = &mut self
                    .pending_wait
                    .as_mut()
                    .expect("pending_wait initialized")
                    .handle;
                match tokio::time::timeout(rem, handle.await_output("ActorPool wait")).await {
                    Ok(res) => {
                        self.pending_wait = None;
                        res
                    }
                    Err(_) => {
                        // 返回超时前再做一次 0ms 非阻塞探测，同时保留 `pending_wait` 供后续复用。
                        return timeout_or_ready_now(refs);
                    }
                }
            } else {
                let handle = &mut self
                    .pending_wait
                    .as_mut()
                    .expect("pending_wait initialized")
                    .handle;
                let res = handle.await_output("ActorPool wait").await;
                self.pending_wait = None;
                res
            };

            let ready_ids = wait_res??;
            if !ready_ids.is_empty() {
                return Ok(ready_ids);
            }
            if remaining_budget(start, timeout).is_some_and(|rem| rem.is_zero()) {
                return timeout_or_ready_now(refs);
            }
        }
    }

    /// 对已就绪的在途条目复用单条异步读取句柄，同时遵守调用方剩余超时预算：
    /// - 若工作线程未能启动（`spawn_pool_fetch` 报错），不修改句柄并保留条目供重试；
    /// - 若剩余超时到期而读取句柄尚未完成，保留 `pending_fetch` 供下次重试并返回
    ///   `Err(RayError::Timeout)`；当 `allow_launch_at_zero == false` 且剩余时间为零时，
    ///   绝不启动新的后台解码；
    /// - 句柄一旦消费完毕（含正常值、解码/Ray 错误或 join/worker 失败），均经由
    ///   `finalize_consumed_pending_fetch` 清空句柄并按规则退役条目、归还 actor。
    async fn fetch_in_flight_async(
        &mut self,
        seq: u64,
        remaining: Option<Duration>,
        allow_launch_at_zero: bool,
        timeout_msg: &'static str,
    ) -> Result<T, RayError> {
        let res = {
            let entry = self
                .entries
                .get_mut(&seq)
                .expect("seq must exist in entries");
            let PoolEntry::InFlight {
                obj, pending_fetch, ..
            } = entry
            else {
                panic!("fetch_in_flight_async called on non-InFlight entry");
            };

            if pending_fetch.is_none() {
                if !allow_launch_at_zero && remaining.is_some_and(|rem| rem.is_zero()) {
                    return Err(RayError::Timeout(timeout_msg.to_string()));
                }
                let handle = spawn_pool_fetch(obj.clone())?;
                *pending_fetch = Some(handle);
            }

            if let Some(rem) = remaining {
                if rem.is_zero() {
                    if let Some(out) = pending_fetch
                        .as_mut()
                        .expect("pending_fetch initialized")
                        .try_take_unconstrained("ActorPool fetch")
                    {
                        *pending_fetch = None;
                        out
                    } else {
                        return Err(RayError::Timeout(timeout_msg.to_string()));
                    }
                } else {
                    let handle = pending_fetch.as_mut().expect("pending_fetch initialized");
                    match tokio::time::timeout(rem, handle.await_output("ActorPool fetch")).await {
                        Ok(out) => {
                            *pending_fetch = None;
                            out
                        }
                        Err(_) => {
                            // 保留 `pending_fetch` 供后续重试，不重复启动 Get。
                            return Err(RayError::Timeout(timeout_msg.to_string()));
                        }
                    }
                }
            } else {
                // 保持句柄留在条目内直到 Poll::Ready 才清零，确保 tokio::select! 取消不会
                // 丢失正在进行的解码句柄导致二次反序列化。
                let out = pending_fetch
                    .as_mut()
                    .expect("pending_fetch initialized")
                    .await_output("ActorPool fetch")
                    .await;
                *pending_fetch = None;
                out
            }
        };
        self.finalize_consumed_pending_fetch(seq, res)
    }

    /// Asynchronously wait for the oldest submitted task and return its result.
    ///
    /// Waits for readiness using a reusable bounded-slice `Ray::wait` task
    /// (preserving timeout behavior in both local and cluster modes and
    /// preventing blocking-pool pileups under repeated `tokio::select!`
    /// cancellation), then fetches the ready object through a per-entry
    /// reusable retrieval handle bounded by the remaining timeout budget. When
    /// `timeout` is `None`, waits until the object becomes ready without a
    /// 300-second cutoff.
    ///
    /// Cancellation safety: dropping the returned future before completion
    /// leaves the entry in flight, keeps the actor busy, and retains the
    /// outstanding readiness wait or retrieval handle for reuse on the next
    /// call.
    ///
    /// Note: calling this method with a positive `timeout` uses
    /// `tokio::time::timeout` and requires a Tokio runtime with the timer
    /// driver enabled (`enable_time()` or `enable_all()`). Calling with
    /// `timeout = None` (including when draining a previously cancelled wait
    /// for a different target set) does not require the caller's timer driver.
    pub async fn get_next_async(&mut self, timeout: Option<Duration>) -> Result<T, RayError> {
        self.ensure_ready_entry()?;
        let start = Instant::now();
        let timeout_msg = "ActorPool::get_next_async timed out";

        let seq = *self
            .entries
            .keys()
            .next()
            .expect("entries checked non-empty");
        if matches!(self.entries.get(&seq), Some(PoolEntry::DispatchFailed(_))) {
            let Some(PoolEntry::DispatchFailed(err)) = self.entries.remove(&seq) else {
                unreachable!();
            };
            return Err(err);
        }

        let has_pending_fetch = matches!(
            self.entries.get(&seq),
            Some(PoolEntry::InFlight {
                pending_fetch: Some(_),
                ..
            })
        );
        if !has_pending_fetch {
            let obj = match self.entries.get(&seq) {
                Some(PoolEntry::InFlight { obj, .. }) => obj.clone(),
                _ => unreachable!("checked InFlight"),
            };
            if let Err(err) = self
                .wait_for_ready_async(std::slice::from_ref(&obj), timeout, timeout_msg)
                .await
            {
                if is_permanent_object_error(&err) {
                    self.finish_in_flight(seq);
                }
                return Err(err);
            }
        }

        let remaining = timeout.map(|budget| budget.saturating_sub(start.elapsed()));
        let allow_launch_at_zero = timeout == Some(Duration::ZERO);
        self.fetch_in_flight_async(seq, remaining, allow_launch_at_zero, timeout_msg)
            .await
    }

    /// Asynchronously wait for any in-flight task to become ready (or an unread
    /// queued-dispatch error to be available) and return its result.
    ///
    /// When multiple tasks are already ready, `Ray::wait` chooses one without
    /// guaranteeing historical completion order.
    ///
    /// Uses a reusable bounded-slice readiness wait and per-entry retrieval
    /// handle (both bounded by `timeout`) so repeated `tokio::select!`
    /// cancellation does not stack overlapping blocking waits or fetches on
    /// Tokio's blocking pool. If a batch wait fails due to a permanently broken
    /// object reference, that entry is retired and its actor returned so
    /// healthy results remain retrievable.
    ///
    /// Cancellation safety: the ready entry is not removed from the pool until
    /// retrieval finishes, so dropping this future mid-await never loses a
    /// ready result or leaks an actor.
    ///
    /// Note: calling this method with a positive `timeout` uses
    /// `tokio::time::timeout` and requires a Tokio runtime with the timer
    /// driver enabled (`enable_time()` or `enable_all()`). Calls with
    /// `timeout == None` or `Some(Duration::ZERO)` do not require the Tokio
    /// timer driver.
    pub async fn get_next_unordered_async(
        &mut self,
        timeout: Option<Duration>,
    ) -> Result<T, RayError> {
        self.ensure_ready_entry()?;
        let start = Instant::now();
        let deadline = timeout.and_then(|d| start.checked_add(d));
        let timeout_msg = "ActorPool::get_next_unordered_async timed out";

        if let Some(err) = self.pop_first_dispatch_failure() {
            return Err(err);
        }

        // 统一使用单个事件循环同时推进「全部已启动的 pending_fetch」与「其余未就绪条目的
        // 单槽 pending_wait」：
        // - 任意一个 pending_fetch 先完成（即便 A 更早提交但 B 先解码完）立刻返回；
        // - `timeout == None` 全程仅用 `poll_fn` 驱动，不调用 `tokio::time::timeout`，在未
        //   启用 Tokio timer driver 的运行时上也能正常工作；
        // - 正超时仅在外层套一次 `tokio::time::timeout(rem, ...)` 共享同一总预算。
        enum UnorderedEvent<U> {
            Fetched(u64, Result<Result<U, RayError>, RayError>),
            WaitDone(Result<Result<Vec<Vec<u8>>, RayError>, RayError>),
            Reprobe,
        }

        struct AbortOnDrop(tokio::task::JoinHandle<()>);
        impl Drop for AbortOnDrop {
            fn drop(&mut self) {
                self.0.abort();
            }
        }

        // 单次 `get_next_unordered_async` 调用最多启动 1 个新的后台读取句柄：
        // 避免池中多个结果同时就绪且解码较慢时一次性为整池排队解码或创建多条嵌套 OS 线程，
        // 同时仍与之前遗留的在途 `pending_fetch` 并发竞速，不饿死刚就绪的对象。
        let mut launched_fetch_this_call = false;

        loop {
            let mut other_refs: Vec<ObjectRef<T>> = self
                .entries
                .values()
                .filter_map(|entry| match entry {
                    PoolEntry::InFlight {
                        obj,
                        pending_fetch: None,
                        ..
                    } => Some(obj.clone()),
                    _ => None,
                })
                .collect();

            // 1. 先做非阻塞快速路径：任意已完成的 pending_fetch 或 0ms 探测即刻就绪的新对象。
            if let Some(seq) = self.entries.iter().find_map(|(&seq, entry)| match entry {
                PoolEntry::InFlight {
                    pending_fetch: Some(h),
                    ..
                } if h.is_finished() => Some(seq),
                _ => None,
            }) {
                let remaining = timeout.map(|budget| budget.saturating_sub(start.elapsed()));
                let allow_launch_at_zero = timeout == Some(Duration::ZERO);
                return self
                    .fetch_in_flight_async(seq, remaining, allow_launch_at_zero, timeout_msg)
                    .await;
            }

            if !other_refs.is_empty() && !launched_fetch_this_call {
                if deadline.is_some_and(|dl| Instant::now() >= dl) && timeout != Some(Duration::ZERO)
                {
                    return Err(RayError::Timeout(timeout_msg.to_string()));
                }
                match crate::runtime::wait(&other_refs, 1, 0) {
                    Ok((ready_now, _)) if !ready_now.is_empty() => {
                        let ready_id = ready_now[0].id().to_vec();
                        let ready_seq = *self
                            .in_flight_ids
                            .get(ready_id.as_slice())
                            .expect("ready object must be tracked in in_flight_ids");
                        if deadline.is_some_and(|dl| Instant::now() >= dl)
                            && timeout != Some(Duration::ZERO)
                        {
                            return Err(RayError::Timeout(timeout_msg.to_string()));
                        }
                        if let Some(PoolEntry::InFlight {
                            obj,
                            pending_fetch,
                            ..
                        }) = self.entries.get_mut(&ready_seq)
                        {
                            if pending_fetch.is_none() {
                                *pending_fetch = Some(spawn_pool_fetch(obj.clone())?);
                                launched_fetch_this_call = true;
                            }
                        }
                        other_refs.retain(|r| r.id() != ready_id.as_slice());
                        if matches!(
                            self.entries.get(&ready_seq),
                            Some(PoolEntry::InFlight {
                                pending_fetch: Some(h),
                                ..
                            }) if h.is_finished()
                        ) {
                            let remaining =
                                timeout.map(|budget| budget.saturating_sub(start.elapsed()));
                            let allow_launch_at_zero = timeout == Some(Duration::ZERO);
                            return self
                                .fetch_in_flight_async(
                                    ready_seq,
                                    remaining,
                                    allow_launch_at_zero,
                                    timeout_msg,
                                )
                                .await;
                        }
                        if timeout == Some(Duration::ZERO)
                            || deadline.is_some_and(|dl| Instant::now() >= dl)
                        {
                            return Err(RayError::Timeout(timeout_msg.to_string()));
                        }
                    }
                    Ok(_) => {}
                    Err(err) => {
                        if is_permanent_object_error(&err) {
                            if let Some(broken_err) = self.retire_first_broken_in_flight() {
                                return Err(broken_err);
                            }
                        }
                        return Err(err);
                    }
                }
            }

            // 零超时：上述快速路径未命中即直接超时，不新建阻塞任务。
            if timeout == Some(Duration::ZERO) {
                return Err(RayError::Timeout(timeout_msg.to_string()));
            }

            // 2. 若本轮尚未启动新读取、还有未进入读取的条目且尚无活跃背景等待，启动单槽短切片等待句柄；
            //    若已有残留的旧 `pending_wait`（如先前取消的有序等待只盯慢 A），标记 `stale_wait`
            //    并在 10ms 间隔内回到顶部探测 `other_refs`，避免漏掉刚就绪的 B。
            let other_ids: Vec<Vec<u8>> = other_refs.iter().map(|r| r.id().to_vec()).collect();
            if !launched_fetch_this_call && !other_refs.is_empty() && self.pending_wait.is_none() {
                let slice_ms = if let Some(budget) = timeout {
                    let rem = budget.saturating_sub(start.elapsed());
                    if rem.is_zero() {
                        return Err(RayError::Timeout(timeout_msg.to_string()));
                    }
                    let slice = rem.min(ASYNC_WAIT_SLICE);
                    i32::try_from(slice.as_millis().max(1)).unwrap_or(i32::MAX)
                } else {
                    i32::try_from(ASYNC_WAIT_SLICE.as_millis()).unwrap_or(200)
                };
                let wait_refs = other_refs.clone();
                let handle = spawn_pool_blocking("ActorPool wait", move || {
                    let (ready, _) = crate::runtime::wait(&wait_refs, 1, slice_ms)?;
                    Ok(ready.into_iter().map(|r| r.id().to_vec()).collect())
                })?;
                self.pending_wait = Some(PendingAsyncWait {
                    target_ids: other_ids.clone(),
                    handle,
                });
            }
            let stale_wait = self
                .pending_wait
                .as_ref()
                .is_some_and(|pw| pw.target_ids != other_ids);

            // 无超时但正在排空过期 `pending_wait` 时，在内部已启用 timer driver 的 Tokio
            // 运行时上派生一个 10ms 定时唤醒句柄：不依赖调用方 runtime 的 timer driver，
            // 又能每 10ms 回到顶部对当前 `other_refs` 做 0ms 探测；future 取消时自动 abort。
            let mut reprobe_handle = if !launched_fetch_this_call
                && stale_wait
                && !other_refs.is_empty()
                && timeout.is_none()
            {
                Some(AbortOnDrop(crate::async_runtime::infra_runtime().spawn(
                    async {
                        tokio::time::sleep(Duration::from_millis(10)).await;
                    },
                )))
            } else {
                None
            };

            // 3. 在单个 `poll_fn` 中同时轮询全部活跃的 `pending_fetch`、`pending_wait` 与
            //    无超时场景下的 `reprobe_handle`。
            let poll_any = std::future::poll_fn(|cx| {
                for (&seq, entry) in self.entries.iter_mut() {
                    if let PoolEntry::InFlight {
                        pending_fetch: Some(handle),
                        ..
                    } = entry
                    {
                        if let Poll::Ready(res) = handle.poll_output(cx, "ActorPool fetch") {
                            if let PoolEntry::InFlight { pending_fetch, .. } = entry {
                                *pending_fetch = None;
                            }
                            return Poll::Ready(UnorderedEvent::Fetched(seq, res));
                        }
                    }
                }
                if let Some(pw) = self.pending_wait.as_mut() {
                    if let Poll::Ready(res) = pw.handle.poll_output(cx, "ActorPool wait") {
                        self.pending_wait = None;
                        return Poll::Ready(UnorderedEvent::WaitDone(res));
                    }
                }
                if let Some(rh) = reprobe_handle.as_mut() {
                    if Pin::new(&mut rh.0).poll(cx).is_ready() {
                        return Poll::Ready(UnorderedEvent::Reprobe);
                    }
                }
                Poll::Pending
            });

            let event = if let Some(budget) = timeout {
                let rem = budget.saturating_sub(start.elapsed());
                if rem.is_zero() {
                    return Err(RayError::Timeout(timeout_msg.to_string()));
                }
                // 旧目标集排空期间每 10ms 回到顶部对当前 `other_refs` 做一次 0ms 探测，
                // 防止先前取消的慢 A 等待挡住刚就绪的 B。
                let wait_cap = if !launched_fetch_this_call && stale_wait && !other_refs.is_empty()
                {
                    rem.min(Duration::from_millis(10))
                } else {
                    rem
                };
                match tokio::time::timeout(wait_cap, poll_any).await {
                    Ok(ev) => ev,
                    Err(_) => {
                        if !budget.saturating_sub(start.elapsed()).is_zero() {
                            // 仅 10ms stale-wait 探测切片到期，总预算尚未耗尽：回到顶部探测 other_refs。
                            continue;
                        }
                        // 总超时到期：绝不启动新的 `pending_fetch`，仅检查是否有已完成的 fetch 可消费。
                        if let Some(res) = self.try_pop_any_ready_pending_fetch_sync() {
                            return res;
                        }
                        return Err(RayError::Timeout(timeout_msg.to_string()));
                    }
                }
            } else {
                poll_any.await
            };

            match event {
                UnorderedEvent::Reprobe => continue,
                UnorderedEvent::Fetched(seq, outer_res) => {
                    return self.finalize_consumed_pending_fetch(seq, outer_res);
                }
                UnorderedEvent::WaitDone(wait_outer) => {
                    // 若刚完成的背景等待属于先前取消留下的过期目标集（如已通过同步读取消费
                    // 并退役的旧条目 A），直接丢弃其结果与错误并回到顶部针对当前在途集合重试，
                    // 绝不向健康条目重放已消费条目的错误。
                    if stale_wait {
                        continue;
                    }
                    match wait_outer? {
                        Ok(ready_ids) => {
                            // 若总截止时间已经到期，绝不再启动新的 `pending_fetch`，留待下次读取。
                            if deadline.is_some_and(|dl| Instant::now() >= dl) {
                                if let Some(res) = self.try_pop_any_ready_pending_fetch_sync() {
                                    return res;
                                }
                                return Err(RayError::Timeout(timeout_msg.to_string()));
                            }
                            if !launched_fetch_this_call {
                                if let Some(ready_id) = ready_ids.first() {
                                    if let Some(&ready_seq) = self.in_flight_ids.get(ready_id) {
                                        if let Some(PoolEntry::InFlight {
                                            obj,
                                            pending_fetch,
                                            ..
                                        }) = self.entries.get_mut(&ready_seq)
                                        {
                                            if pending_fetch.is_none() {
                                                *pending_fetch =
                                                    Some(spawn_pool_fetch(obj.clone())?);
                                                launched_fetch_this_call = true;
                                            }
                                        }
                                    }
                                }
                            }
                        }
                        Err(err) => {
                            if is_permanent_object_error(&err) {
                                if let Some(broken_err) = self.retire_first_broken_in_flight() {
                                    return Err(broken_err);
                                }
                            }
                            return Err(err);
                        }
                    }
                }
            }
        }
    }

    /// Asynchronously map a closure over an iterator of inputs using the pool,
    /// returning results in exact input order.
    ///
    /// Submission closures `f` still run synchronously on the polling thread;
    /// result waiting uses [`ActorPool::get_next_async`] with `None`.
    /// Preconditions, backpressure, and partial-failure / cancellation draining
    /// notes match [`ActorPool::map`].
    pub async fn map_async<I, V, F>(&mut self, values: I, mut f: F) -> Result<Vec<T>, RayError>
    where
        I: IntoIterator<Item = V>,
        F: FnMut(&ActorHandle, V) -> Result<ObjectRef<T>, RayError>,
    {
        if self.has_next() {
            return Err(RayError::Ffi(
                "ActorPool::map_async requires no pending or in-flight tasks".to_string(),
            ));
        }
        let mut iter = values.into_iter().fuse().peekable();
        if iter.peek().is_none() {
            return Ok(Vec::new());
        }
        if self.is_empty() {
            return Err(RayError::Ffi("ActorPool has no actors".to_string()));
        }

        let mut results = Vec::new();
        while self.has_free() {
            let Some(val) = iter.next() else { break };
            self.dispatch_immediate(|actor| f(actor, val))?;
        }
        while self.has_next() {
            results.push(self.get_next_async(None).await?);
            if let Some(val) = iter.next() {
                self.dispatch_immediate(|actor| f(actor, val))?;
            }
        }
        Ok(results)
    }

    /// Asynchronously map a closure over an iterator of inputs using the pool,
    /// returning results in arbitrary ready order as selected by `Ray::wait`.
    ///
    /// Submission closures `f` still run synchronously on the polling thread;
    /// result waiting uses [`ActorPool::get_next_unordered_async`] with `None`.
    /// Preconditions, backpressure, and partial-failure / cancellation draining
    /// notes match [`ActorPool::map`].
    pub async fn map_unordered_async<I, V, F>(
        &mut self,
        values: I,
        mut f: F,
    ) -> Result<Vec<T>, RayError>
    where
        I: IntoIterator<Item = V>,
        F: FnMut(&ActorHandle, V) -> Result<ObjectRef<T>, RayError>,
    {
        if self.has_next() {
            return Err(RayError::Ffi(
                "ActorPool::map_unordered_async requires no pending or in-flight tasks".to_string(),
            ));
        }
        let mut iter = values.into_iter().fuse().peekable();
        if iter.peek().is_none() {
            return Ok(Vec::new());
        }
        if self.is_empty() {
            return Err(RayError::Ffi("ActorPool has no actors".to_string()));
        }

        let mut results = Vec::new();
        while self.has_free() {
            let Some(val) = iter.next() else { break };
            self.dispatch_immediate(|actor| f(actor, val))?;
        }
        while self.has_next() {
            results.push(self.get_next_unordered_async(None).await?);
            if let Some(val) = iter.next() {
                self.dispatch_immediate(|actor| f(actor, val))?;
            }
        }
        Ok(results)
    }
}
