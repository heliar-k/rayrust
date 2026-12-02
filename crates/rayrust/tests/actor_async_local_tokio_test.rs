//! Local-mode integration tests exercising macro-generated `async` / `concurrent` actors and
//! `async #[remote]` tasks directly from both `current_thread` and `multi_thread` Tokio runtimes,
//! `LocalSet`, cross-actor handle safety, reentrancy across `tokio::spawn` and prebuilt futures,
//! persistent callback runtimes, and worker-thread sync call guards.

use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use rayrust::prelude::*;

#[rayrust::remote]
async fn local_tokio_remote_async_add(a: i64, b: i64) -> i64 {
    tokio::time::sleep(Duration::from_millis(5)).await;
    a + b
}

static TLS_DTOR_TARGET: std::sync::Mutex<Option<(Arc<Ray>, ActorHandle)>> =
    std::sync::Mutex::new(None);
static TLS_DTOR_PENDING_REF: std::sync::Mutex<Option<ObjectRef<i64>>> =
    std::sync::Mutex::new(None);
static TLS_DTOR_RESULT: std::sync::Mutex<Option<(String, String)>> = std::sync::Mutex::new(None);
static PENDING_REF_RELEASE: std::sync::Mutex<Option<std::sync::mpsc::Receiver<()>>> =
    std::sync::Mutex::new(None);

#[rayrust::remote]
fn gated_pending_i64_task() -> i64 {
    if let Some(rx) = PENDING_REF_RELEASE.lock().unwrap().take() {
        let _ = rx.recv();
    }
    42
}

struct CallContendedActorOnDrop(bool);

impl Drop for CallContendedActorOnDrop {
    fn drop(&mut self) {
        if !self.0 {
            return;
        }
        if let Some((ray, target)) = TLS_DTOR_TARGET.lock().unwrap().clone() {
            // 1. 同步调用竞争中的 actor A，验证在辅助线程 TLS 析构器阶段仍保留执行器标记并快速失败。
            let contended_text = match contendedsyncactor_sync_add_sync(&ray, &target, 1) {
                Ok(obj) => {
                    let raw = obj.get_raw_bytes().expect("raw tls dtor bytes");
                    String::from_utf8_lossy(&raw).into_owned()
                }
                Err(err) => err.to_string(),
            };
            // 2. 携带未就绪的 ObjectRef 引用参数同步调用 actor，验证同样识别执行器标记快速失败。
            let pending_ref = TLS_DTOR_PENDING_REF
                .lock()
                .unwrap()
                .take()
                .expect("TLS_DTOR_PENDING_REF installed");
            let pending_text = match contendedsyncactor_sync_add_sync(&ray, &target, &pending_ref) {
                Ok(obj) => {
                    let raw = obj.get_raw_bytes().expect("raw pending ref bytes");
                    String::from_utf8_lossy(&raw).into_owned()
                }
                Err(err) => err.to_string(),
            };
            *TLS_DTOR_RESULT.lock().unwrap() = Some((contended_text, pending_text));
        }
    }
}

thread_local! {
    static HELPER_TLS_DTOR_GUARD: std::cell::RefCell<CallContendedActorOnDrop> =
        const { std::cell::RefCell::new(CallContendedActorOnDrop(false)) };
}

struct TlsDtorContendActor;

#[rayrust::actor]
impl TlsDtorContendActor {
    fn new() -> Self {
        Self
    }

    async fn install_tls_dtor(&self) -> i64 {
        tokio::time::sleep(Duration::from_millis(2)).await;
        HELPER_TLS_DTOR_GUARD.with(|slot| {
            slot.borrow_mut().0 = true;
        });
        // 在注册 Rust TLS 析构器之后触发一次本地模式 FFI 错误（初始化 C++ 错误缓冲区），
        // 验证线程退出期 C++ 错误缓冲区由 pthread_key_t 托管，晚于 Rust TLS 析构器释放，
        // 不会在析构器内发起下一次 Ray 调用时写已释放内存。
        if let Some((ray, target)) = TLS_DTOR_TARGET.lock().unwrap().clone() {
            let _ = ray.kill_actor(&target, false);
        }
        7
    }
}

static TLS_DTOR_PERMIT_TARGET: std::sync::Mutex<Option<(Arc<Ray>, ActorHandle)>> =
    std::sync::Mutex::new(None);
static TLS_DTOR_PERMIT_RESULT: std::sync::Mutex<Option<String>> = std::sync::Mutex::new(None);

struct CallContendedPermitOnDrop(bool);

impl Drop for CallContendedPermitOnDrop {
    fn drop(&mut self) {
        if !self.0 {
            return;
        }
        if let Some((ray, target)) = TLS_DTOR_PERMIT_TARGET.lock().unwrap().clone() {
            let text = match contendedsyncactor_sync_add_sync(&ray, &target, 1) {
                Ok(obj) => {
                    let raw = obj.get_raw_bytes().expect("raw permit dtor bytes");
                    String::from_utf8_lossy(&raw).into_owned()
                }
                Err(err) => err.to_string(),
            };
            *TLS_DTOR_PERMIT_RESULT.lock().unwrap() = Some(text);
        }
    }
}

thread_local! {
    static HELPER_CTOR_PERMIT_DTOR_GUARD: std::cell::RefCell<CallContendedPermitOnDrop> =
        const { std::cell::RefCell::new(CallContendedPermitOnDrop(false)) };
}

/// 异步构造函数本身不携带任何提交许可令牌：在 `current_thread` Tokio 上同步创建它时，
/// `invoke_callback` 的 scoped 辅助线程退出阶段执行用户 TLS 析构器，对已占满唯一许可的
/// `max_concurrency(1)` actor 发起顶层同步调用，精准覆盖并发许可守卫。
struct TlsDtorAsyncCtorActor;

#[rayrust::actor]
impl TlsDtorAsyncCtorActor {
    async fn new() -> Self {
        tokio::time::sleep(Duration::from_millis(2)).await;
        HELPER_CTOR_PERMIT_DTOR_GUARD.with(|slot| {
            slot.borrow_mut().0 = true;
        });
        Self
    }

    fn ping(&self) -> i64 {
        1
    }
}

static REMOTE_HOP_ACTOR: std::sync::Mutex<Option<(Arc<Ray>, ActorHandle)>> =
    std::sync::Mutex::new(None);

/// 供 `actor -> #[remote] task -> same actor` 重入传播回归测试使用的本地远程任务：
/// 在 Ray 本地线程池上运行，并同步回调回原持锁 actor。
#[rayrust::remote]
fn local_remote_task_call_back_actor() -> String {
    let (ray, handle) = REMOTE_HOP_ACTOR
        .lock()
        .unwrap()
        .clone()
        .expect("REMOTE_HOP_ACTOR installed");
    let obj = localasynccounter_get_sync_val_sync(&ray, &handle).expect("submit sync callback");
    let raw = obj.get_raw_bytes().expect("raw callback bytes");
    String::from_utf8_lossy(&raw).into_owned()
}

struct LocalAsyncCounter {
    value: i64,
}

#[rayrust::actor]
impl LocalAsyncCounter {
    async fn new(start: i64) -> Self {
        tokio::time::sleep(Duration::from_millis(5)).await;
        Self { value: start }
    }

    async fn add_async(&mut self, delta: i64) -> i64 {
        tokio::time::sleep(Duration::from_millis(5)).await;
        self.value += delta;
        self.value
    }

    async fn get_async_val(&self) -> i64 {
        tokio::time::sleep(Duration::from_millis(2)).await;
        self.value
    }

    fn get_sync_val(&self) -> i64 {
        self.value
    }

    fn add_sync(&mut self, delta: i64) -> i64 {
        self.value += delta;
        self.value
    }

    /// 持锁期间提交一个 `#[remote]` 本地任务并同步 `.get()` 等待结果，验证祖先锁上下文
    /// 经 Ray 本地线程池传播到 `#[remote]` 任务，其回调用本 actor 立即报重入错误而不死锁。
    async fn call_via_remote_task_sync_get(&mut self) -> String {
        let (ray, _) = REMOTE_HOP_ACTOR
            .lock()
            .unwrap()
            .clone()
            .expect("REMOTE_HOP_ACTOR installed");
        local_remote_task_call_back_actor_remote(&ray)
            .expect("submit local remote task")
            .get_timeout(5_000)
            .expect("get local remote task result")
    }
}

static WIDE_READ_BARRIER: std::sync::Mutex<Option<Arc<tokio::sync::Barrier>>> =
    std::sync::Mutex::new(None);

struct LocalConcurrentAsyncReader {
    value: i64,
    in_flight: AtomicI64,
    peak: AtomicI64,
}

#[rayrust::actor(concurrent)]
impl LocalConcurrentAsyncReader {
    async fn new(start: i64) -> Self {
        tokio::time::sleep(Duration::from_millis(2)).await;
        Self {
            value: start,
            in_flight: AtomicI64::new(0),
            peak: AtomicI64::new(0),
        }
    }

    async fn read_delayed(&self, delay_ms: u64) -> (i64, i64) {
        let cur = self.in_flight.fetch_add(1, Ordering::SeqCst) + 1;
        self.peak.fetch_max(cur, Ordering::SeqCst);
        tokio::time::sleep(Duration::from_millis(delay_ms)).await;
        let out = (self.value, self.peak.load(Ordering::SeqCst));
        self.in_flight.fetch_sub(1, Ordering::SeqCst);
        out
    }

    async fn read_barrier(&self) -> (i64, i64) {
        let cur = self.in_flight.fetch_add(1, Ordering::SeqCst) + 1;
        self.peak.fetch_max(cur, Ordering::SeqCst);
        let barrier = WIDE_READ_BARRIER
            .lock()
            .unwrap()
            .clone()
            .expect("WIDE_READ_BARRIER installed");
        tokio::time::timeout(Duration::from_secs(5), barrier.wait())
            .await
            .expect("all 6 readers must reach barrier simultaneously");
        let out = (self.value, self.peak.load(Ordering::SeqCst));
        self.in_flight.fetch_sub(1, Ordering::SeqCst);
        out
    }

    async fn set_async(&mut self, next: i64) -> i64 {
        tokio::time::sleep(Duration::from_millis(2)).await;
        self.value = next;
        self.value
    }

    fn snapshot_sync(&self) -> i64 {
        self.value
    }
}

static REENTRANT_GLOBAL: std::sync::Mutex<Option<(Arc<Ray>, ActorHandle)>> =
    std::sync::Mutex::new(None);

type PrebuiltCallFut =
    std::pin::Pin<Box<dyn std::future::Future<Output = Result<ObjectRef<i64>, RayError>> + Send>>;

static PREBUILT_FUTURE_SLOT: std::sync::Mutex<Option<PrebuiltCallFut>> =
    std::sync::Mutex::new(None);

struct ReentrantAsyncActor {
    value: i64,
}

#[rayrust::actor]
impl ReentrantAsyncActor {
    fn new(start: i64) -> Self {
        Self { value: start }
    }

    async fn call_self_async(&mut self) -> String {
        let (ray, handle) = REENTRANT_GLOBAL
            .lock()
            .unwrap()
            .clone()
            .expect("reentrant test context installed");
        let obj = reentrantasyncactor_ping_async(&ray, &handle)
            .await
            .expect("nested local submission");
        let raw = obj.get_raw_bytes().expect("raw nested error");
        String::from_utf8_lossy(&raw).into_owned()
    }

    async fn call_self_sync_via_async_caller(&mut self) -> String {
        let (ray, handle) = REENTRANT_GLOBAL
            .lock()
            .unwrap()
            .clone()
            .expect("reentrant test context installed");
        let obj = reentrantasyncactor_ping_sync(&ray, &handle)
            .await
            .expect("nested local submission");
        let raw = obj.get_raw_bytes().expect("raw nested error");
        String::from_utf8_lossy(&raw).into_owned()
    }

    async fn call_self_via_tokio_spawn(&mut self) -> String {
        let (ray, handle) = REENTRANT_GLOBAL
            .lock()
            .unwrap()
            .clone()
            .expect("reentrant test context installed");
        // 在持锁期间经 `spawn_in_actor_context` 启动子任务，在子任务内部才构造自调用 future，
        // 仍须携带活跃锁令牌立即检测重入而非互锁。
        let obj = rayrust::spawn_in_actor_context(async move {
            reentrantasyncactor_ping_async(&ray, &handle).await
        })
        .await
        .expect("spawned self-call join")
        .expect("spawned self-call submit");
        let raw = obj.get_raw_bytes().expect("raw spawned nested error");
        String::from_utf8_lossy(&raw).into_owned()
    }

    async fn stash_deferred_self_call(&mut self) {
        let (ray, handle) = REENTRANT_GLOBAL
            .lock()
            .unwrap()
            .clone()
            .expect("reentrant test context installed");
        // 在持锁期间构造 `'static` 自调用 future 并交由外部在方法返回释放锁后再轮询：
        // 对应 Weak 令牌随锁释放自动失效，绝不误报重入错误。
        let deferred: PrebuiltCallFut = Box::pin(reentrantasyncactor_ping_async(&ray, &handle));
        *PREBUILT_FUTURE_SLOT.lock().unwrap() = Some(deferred);
    }

    async fn await_prebuilt_self_call(&mut self) -> String {
        let fut = PREBUILT_FUTURE_SLOT
            .lock()
            .unwrap()
            .take()
            .expect("prebuilt future installed");
        let obj = fut.await.expect("prebuilt nested submission");
        let raw = obj.get_raw_bytes().expect("raw prebuilt nested error");
        String::from_utf8_lossy(&raw).into_owned()
    }

    async fn ping_async(&self) -> i64 {
        tokio::time::sleep(Duration::from_millis(1)).await;
        self.value
    }

    fn ping_sync(&self) -> i64 {
        self.value
    }
}

static SATURATED_PEER_CTX: std::sync::Mutex<Option<(Arc<Ray>, ActorHandle)>> =
    std::sync::Mutex::new(None);
static SATURATED_ENTERED: std::sync::Mutex<Option<std::sync::mpsc::SyncSender<()>>> =
    std::sync::Mutex::new(None);
static SATURATED_PROCEED: std::sync::Mutex<Option<tokio::sync::oneshot::Receiver<()>>> =
    std::sync::Mutex::new(None);

struct SaturatedCallerActor {
    base: i64,
}

#[rayrust::actor]
impl SaturatedCallerActor {
    fn new(base: i64) -> Self {
        Self { base }
    }

    async fn call_peer_after_signal(&mut self, delta: i64) -> i64 {
        if let Some(tx) = SATURATED_ENTERED.lock().unwrap().take() {
            let _ = tx.send(());
        }
        if let Some(rx) = SATURATED_PROCEED.lock().unwrap().take() {
            let _ = rx.await;
        }
        let (ray, peer) = SATURATED_PEER_CTX
            .lock()
            .unwrap()
            .clone()
            .expect("peer context set");
        let peer_val = localasynccounter_add_async(&ray, &peer, delta)
            .await
            .expect("nested submit under saturated pool")
            .get_async()
            .await
            .expect("nested get_async under saturated pool");
        let mut pool: ActorPool<'_, i64> = ActorPool::new(&ray, vec![peer]);
        pool.submit(|a| localasynccounter_add_sync_sync(&ray, a, 1))
            .expect("nested ActorPool submit under saturated pool");
        let pool_val = pool
            .get_next_async(Some(Duration::from_secs(5)))
            .await
            .expect("nested ActorPool::get_next_async under saturated pool");
        assert_eq!(pool_val, peer_val + 1);
        self.base += pool_val;
        self.base
    }

    async fn noop(&mut self) -> i64 {
        self.base
    }
}

struct BgCtorActor {
    signal_tx: Option<std::sync::mpsc::SyncSender<i64>>,
    result_rx: Option<tokio::sync::oneshot::Receiver<i64>>,
}

#[rayrust::actor]
impl BgCtorActor {
    async fn new(seed: i64) -> Self {
        let (sig_tx, sig_rx) = std::sync::mpsc::sync_channel::<i64>(1);
        let (res_tx, res_rx) = tokio::sync::oneshot::channel::<i64>();
        tokio::task::spawn_blocking(move || {
            if let Ok(delta) = sig_rx.recv() {
                let _ = res_tx.send(seed + delta);
            }
        });
        Self {
            signal_tx: Some(sig_tx),
            result_rx: Some(res_rx),
        }
    }

    async fn finish(&mut self, delta: i64) -> i64 {
        if let Some(tx) = self.signal_tx.take() {
            let _ = tx.send(delta);
        }
        self.result_rx
            .take()
            .expect("result_rx present")
            .await
            .expect("background worker sent result")
    }
}

struct SpawnedPeerActor {
    base: i64,
}

#[rayrust::actor]
impl SpawnedPeerActor {
    fn new(base: i64) -> Self {
        Self { base }
    }

    async fn spawn_compute(&self, delta: i64) -> i64 {
        let base = self.base;
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(5)).await;
            base + delta
        })
        .await
        .expect("nested tokio::spawn in B")
    }
}

static TWO_HOP_PEER: std::sync::Mutex<Option<(Arc<Ray>, ActorHandle)>> =
    std::sync::Mutex::new(None);

struct TwoHopCallerActor;

#[rayrust::actor]
impl TwoHopCallerActor {
    fn new() -> Self {
        Self
    }

    async fn forward(&mut self, delta: i64) -> i64 {
        let (ray, peer) = TWO_HOP_PEER
            .lock()
            .unwrap()
            .clone()
            .expect("two-hop peer set");
        spawnedpeeractor_spawn_compute(&ray, &peer, delta)
            .await
            .expect("two-hop submit to B")
            .get_async()
            .await
            .expect("two-hop get from B")
    }
}

static THREE_HOP_B: std::sync::Mutex<Option<(Arc<Ray>, ActorHandle)>> = std::sync::Mutex::new(None);
static THREE_HOP_C: std::sync::Mutex<Option<(Arc<Ray>, ActorHandle)>> = std::sync::Mutex::new(None);

struct ThreeHopActorA;

#[rayrust::actor]
impl ThreeHopActorA {
    fn new() -> Self {
        Self
    }

    async fn start_chain_direct(&mut self, delta: i64) -> i64 {
        let (ray, b_handle) = THREE_HOP_B
            .lock()
            .unwrap()
            .clone()
            .expect("three-hop B set");
        threehopactorb_middle_sync(&ray, &b_handle, delta)
            .expect("A direct sync call to B")
            .get()
            .expect("get B")
    }

    async fn spawned_sync_on_primary_rt(&mut self, delta: i64) -> String {
        let (ray, b_handle) = THREE_HOP_B
            .lock()
            .unwrap()
            .clone()
            .expect("three-hop B set");
        // 在主 RUNTIME 的 tokio::spawn worker 线程上直接发起同步回调必须快速失败。
        tokio::spawn(async move {
            let obj = threehopactorb_middle_sync(&ray, &b_handle, delta)
                .expect("local mode packs callback error");
            let raw = obj.get_raw_bytes().expect("raw error bytes");
            String::from_utf8_lossy(&raw).into_owned()
        })
        .await
        .expect("primary spawned task join")
    }
}

struct ThreeHopActorB;

#[rayrust::actor]
impl ThreeHopActorB {
    fn new() -> Self {
        Self
    }

    async fn middle(&mut self, delta: i64) -> i64 {
        let (ray, c_handle) = THREE_HOP_C
            .lock()
            .unwrap()
            .clone()
            .expect("three-hop C set");
        spawnedpeeractor_spawn_compute_sync(&ray, &c_handle, delta)
            .expect("B sync call to C")
            .get()
            .expect("get C")
    }

    async fn spawned_sync_call_to_c(&mut self, delta: i64) -> String {
        let (ray, c_handle) = THREE_HOP_C
            .lock()
            .unwrap()
            .clone()
            .expect("three-hop C set");
        // 在 ISOLATED_RUNTIME 的 tokio::spawn worker 线程上直接发起同步调用同样快速失败。
        tokio::spawn(async move {
            let obj = spawnedpeeractor_spawn_compute_sync(&ray, &c_handle, delta)
                .expect("local mode packs callback error");
            let raw = obj.get_raw_bytes().expect("raw error bytes");
            String::from_utf8_lossy(&raw).into_owned()
        })
        .await
        .expect("isolated spawned task join")
    }
}

static CT_CONTEND_ENTERED: std::sync::Mutex<Option<std::sync::mpsc::SyncSender<()>>> =
    std::sync::Mutex::new(None);
static CT_CONTEND_RELEASE: std::sync::Mutex<Option<tokio::sync::oneshot::Receiver<()>>> =
    std::sync::Mutex::new(None);

struct ContendedSyncActor {
    value: i64,
}

#[rayrust::actor]
impl ContendedSyncActor {
    fn new(start: i64) -> Self {
        Self { value: start }
    }

    async fn hold_lock(&mut self, delta: i64) -> i64 {
        if let Some(tx) = CT_CONTEND_ENTERED.lock().unwrap().take() {
            let _ = tx.send(());
        }
        if let Some(rx) = CT_CONTEND_RELEASE.lock().unwrap().take() {
            let _ = rx.await;
        }
        self.value += delta;
        self.value
    }

    fn sync_add(&mut self, delta: i64) -> i64 {
        self.value += delta;
        self.value
    }
}

struct OtherSyncActor {
    tag: String,
}

#[rayrust::actor]
impl OtherSyncActor {
    fn new(tag: String) -> Self {
        Self { tag }
    }

    fn tag(&self) -> String {
        self.tag.clone()
    }
}

async fn exercise_generated_callers(ray: &Arc<Ray>) {
    // 1. async #[remote] 从 Tokio 运行时里调用同步与异步调用器均须成功
    let r_sync = local_tokio_remote_async_add_remote(ray, 20, 22)
        .expect("remote sync caller inside tokio")
        .get_async()
        .await
        .expect("get remote sync");
    assert_eq!(r_sync, 42);

    let r_async = local_tokio_remote_async_add_remote_async(ray, 100, 23)
        .await
        .expect("remote async caller inside tokio")
        .get_async()
        .await
        .expect("get remote async");
    assert_eq!(r_async, 123);

    // 2. async #[actor]（含 async fn new）通过生成的同步与异步调用器调用
    let counter = localasynccounter_actor_create(ray, &ActorOptions::new(), 10)
        .expect("create async actor inside tokio");

    let v1 = localasynccounter_add_async(ray, &counter, 5)
        .await
        .expect("async caller on async method")
        .get_async()
        .await
        .expect("get v1");
    assert_eq!(v1, 15);

    let v2 = localasynccounter_add_async_sync(ray, &counter, 7)
        .expect("sync caller on async method")
        .get()
        .expect("get v2");
    assert_eq!(v2, 22);

    let v3 = localasynccounter_get_async_val(ray, &counter)
        .await
        .expect("async caller on &self async method")
        .get_async()
        .await
        .expect("get v3");
    assert_eq!(v3, 22);

    let v4 = localasynccounter_get_sync_val(ray, &counter)
        .await
        .expect("async caller on sync &self method of async actor")
        .get_async()
        .await
        .expect("get v4");
    assert_eq!(v4, 22);

    let v5 = localasynccounter_add_sync_sync(ray, &counter, 8)
        .expect("sync caller on sync &mut self method of async actor")
        .get()
        .expect("get v5");
    assert_eq!(v5, 30);

    // 3. concurrent async #[actor(concurrent)] 在 Tokio 内并发调用生成调用器
    let reader = localconcurrentasyncreader_actor_create(
        ray,
        &ActorOptions::new().max_concurrency(4),
        50,
    )
    .expect("create concurrent async actor inside tokio");
    let (r0, r1, r2, r3) = tokio::join!(
        localconcurrentasyncreader_read_delayed(ray, &reader, 50),
        localconcurrentasyncreader_read_delayed(ray, &reader, 50),
        localconcurrentasyncreader_read_delayed(ray, &reader, 50),
        localconcurrentasyncreader_read_delayed(ray, &reader, 50),
    );
    let mut peak = 0i64;
    for r in [r0, r1, r2, r3] {
        let (val, p) = r
            .expect("submit concurrent read")
            .get_async()
            .await
            .expect("get concurrent read");
        assert_eq!(val, 50);
        peak = peak.max(p);
    }
    assert!(peak >= 2, "expected concurrent async reads peak >= 2, got {peak}");

    let updated = localconcurrentasyncreader_set_async(ray, &reader, 99)
        .await
        .expect("set_async")
        .get_async()
        .await
        .expect("get set_async");
    assert_eq!(updated, 99);
    let snap = localconcurrentasyncreader_snapshot_sync_sync(ray, &reader)
        .expect("snapshot_sync_sync")
        .get()
        .expect("get snapshot_sync");
    assert_eq!(snap, 99);

    // 4. 跨类型 ActorHandle 错传：安全返回回调错误，不触发类型混淆或进程崩溃
    let other = othersyncactor_actor_create(ray, &ActorOptions::new(), "hello".to_string())
        .expect("create OtherSyncActor");
    let wrong_obj = localasynccounter_get_sync_val(ray, &other)
        .await
        .expect("local submission packs callback error into object");
    let raw = wrong_obj.get_raw_bytes().expect("raw error bytes");
    let text = String::from_utf8_lossy(&raw);
    assert!(
        text.contains("mismatched state type"),
        "expected mismatched state type diagnostic, got: {text:?}"
    );
    let tag = othersyncactor_tag(ray, &other)
        .await
        .expect("other tag")
        .get_async()
        .await
        .expect("get other tag");
    assert_eq!(tag, "hello");

    // 5. 本地模式下异步 actor 方法自调用重入检测（直接、同步目标、tokio::spawn 与预构造 future）
    let reentrant = reentrantasyncactor_actor_create(ray, &ActorOptions::new(), 77)
        .expect("create ReentrantAsyncActor");
    *REENTRANT_GLOBAL.lock().unwrap() = Some((Arc::clone(ray), reentrant.clone()));

    let reenter_async_msg = tokio::time::timeout(Duration::from_secs(5), async {
        reentrantasyncactor_call_self_async(ray, &reentrant)
            .await
            .expect("submit call_self_async")
            .get_async()
            .await
            .expect("get call_self_async")
    })
    .await
    .expect("call_self_async must detect reentrancy instead of deadlocking");
    assert!(
        reenter_async_msg.contains("not reentrant"),
        "expected not reentrant for async->async, got: {reenter_async_msg:?}"
    );

    let reenter_sync_msg = tokio::time::timeout(Duration::from_secs(5), async {
        reentrantasyncactor_call_self_sync_via_async_caller(ray, &reentrant)
            .await
            .expect("submit call_self_sync_via_async_caller")
            .get_async()
            .await
            .expect("get call_self_sync_via_async_caller")
    })
    .await
    .expect("call_self_sync_via_async_caller must detect reentrancy instead of deadlocking");
    assert!(
        reenter_sync_msg.contains("not reentrant"),
        "expected not reentrant for async->sync, got: {reenter_sync_msg:?}"
    );

    let reenter_spawn_msg = tokio::time::timeout(Duration::from_secs(5), async {
        reentrantasyncactor_call_self_via_tokio_spawn(ray, &reentrant)
            .await
            .expect("submit call_self_via_tokio_spawn")
            .get_async()
            .await
            .expect("get call_self_via_tokio_spawn")
    })
    .await
    .expect("call_self_via_tokio_spawn must detect reentrancy instead of deadlocking");
    assert!(
        reenter_spawn_msg.contains("not reentrant"),
        "expected not reentrant across spawn_in_actor_context, got: {reenter_spawn_msg:?}"
    );

    // 5b. 持锁期间构造并暂存的延迟自调用 future，在原方法返回释放锁后再轮询必须正常成功
    reentrantasyncactor_stash_deferred_self_call(ray, &reentrant)
        .await
        .expect("submit stash_deferred_self_call")
        .get_async()
        .await
        .expect("finish stash_deferred_self_call");
    let deferred_fut = PREBUILT_FUTURE_SLOT
        .lock()
        .unwrap()
        .take()
        .expect("deferred future stashed");
    let deferred_val = deferred_fut
        .await
        .expect("deferred self-call submit after lock release")
        .get_async()
        .await
        .expect("deferred self-call must succeed after parent lock released");
    assert_eq!(deferred_val, 77);

    *REENTRANT_GLOBAL.lock().unwrap() = None;

    let prebuilt_fut: PrebuiltCallFut = Box::pin(reentrantasyncactor_ping_async(ray, &reentrant));
    *PREBUILT_FUTURE_SLOT.lock().unwrap() = Some(prebuilt_fut);
    let prebuilt_msg = tokio::time::timeout(Duration::from_secs(5), async {
        reentrantasyncactor_await_prebuilt_self_call(ray, &reentrant)
            .await
            .expect("submit await_prebuilt_self_call")
            .get_async()
            .await
            .expect("get await_prebuilt_self_call")
    })
    .await
    .expect("prebuilt self-call future must detect reentrancy at poll time");
    assert!(
        prebuilt_msg.contains("not reentrant"),
        "expected not reentrant for prebuilt future, got: {prebuilt_msg:?}"
    );

    let alive = reentrantasyncactor_ping_sync(ray, &reentrant)
        .await
        .expect("ping_sync after reentrancy errors")
        .get_async()
        .await
        .expect("get ping_sync");
    assert_eq!(alive, 77);
}

fn run_helper_tls_dtor_subproc_case() {
    let ray = Arc::new(Ray::local().expect("Ray::local in helper TLS dtor subproc"));
    let ct = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("current_thread runtime in helper TLS dtor subproc");
    ct.block_on(async {
        let actor_a = contendedsyncactor_actor_create(
            &ray,
            &ActorOptions::new().max_concurrency(2),
            10,
        )
        .expect("create contended actor A");
        let actor_b = tlsdtorcontendactor_actor_create(&ray, &ActorOptions::new())
            .expect("create TlsDtorContendActor B");

        let (entered_tx, entered_rx) = std::sync::mpsc::sync_channel(1);
        let (release_tx, release_rx) = tokio::sync::oneshot::channel();
        let (pending_tx, pending_rx) = std::sync::mpsc::sync_channel::<()>(1);
        *CT_CONTEND_ENTERED.lock().unwrap() = Some(entered_tx);
        *CT_CONTEND_RELEASE.lock().unwrap() = Some(release_rx);
        *PENDING_REF_RELEASE.lock().unwrap() = Some(pending_rx);

        let pending_obj = gated_pending_i64_task_remote(&ray).expect("submit gated pending task");
        *TLS_DTOR_TARGET.lock().unwrap() = Some((Arc::clone(&ray), actor_a.clone()));
        *TLS_DTOR_PENDING_REF.lock().unwrap() = Some(pending_obj.clone());
        *TLS_DTOR_RESULT.lock().unwrap() = None;

        let hold_task = tokio::spawn(contendedsyncactor_hold_lock(&ray, &actor_a, 5));
        tokio::task::spawn_blocking(move || {
            entered_rx
                .recv_timeout(Duration::from_secs(5))
                .expect("actor A must acquire lock before calling actor B")
        })
        .await
        .expect("entered_rx join");

        let b_val = tlsdtorcontendactor_install_tls_dtor_sync(&ray, &actor_b)
            .expect("sync call to async actor B on current_thread")
            .get()
            .expect("get actor B result");
        assert_eq!(b_val, 7);

        let (contended_msg, pending_msg) = TLS_DTOR_RESULT
            .lock()
            .unwrap()
            .take()
            .expect("helper TLS destructor must have run before join() returned");
        assert!(
            contended_msg.contains("cannot block on a contended"),
            "expected helper TLS destructor contended call to fail fast, got {contended_msg:?}"
        );
        assert!(
            pending_msg.contains("cannot block waiting for an unready ObjectRef"),
            "expected helper TLS destructor unready ref call to fail fast, got {pending_msg:?}"
        );

        let _ = pending_tx.send(());
        release_tx.send(()).expect("release actor A lock");
        let a_val = hold_task
            .await
            .expect("hold_task join")
            .expect("hold_task submit")
            .get_async()
            .await
            .expect("hold_task get");
        assert_eq!(a_val, 15);
        assert_eq!(pending_obj.get_async().await.expect("pending obj get"), 42);
        *TLS_DTOR_TARGET.lock().unwrap() = None;

        // 9b. 专门验证无继承许可令牌的异步构造函数 scoped 辅助线程 TLS 析构器：
        //     actor_p 的唯一 max_concurrency(1) 许可已被占满，析构器内发起顶层同步调用
        //     必须精准命中并发许可守卫（"contended actor concurrency limit"）而非锁守卫。
        let actor_p = contendedsyncactor_actor_create(
            &ray,
            &ActorOptions::new().max_concurrency(1),
            20,
        )
        .expect("create max_concurrency(1) actor_p");
        let (p_entered_tx, p_entered_rx) = std::sync::mpsc::sync_channel(1);
        let (p_release_tx, p_release_rx) = tokio::sync::oneshot::channel();
        *CT_CONTEND_ENTERED.lock().unwrap() = Some(p_entered_tx);
        *CT_CONTEND_RELEASE.lock().unwrap() = Some(p_release_rx);
        *TLS_DTOR_PERMIT_TARGET.lock().unwrap() = Some((Arc::clone(&ray), actor_p.clone()));
        *TLS_DTOR_PERMIT_RESULT.lock().unwrap() = None;

        let p_hold_task = tokio::spawn(contendedsyncactor_hold_lock(&ray, &actor_p, 5));
        tokio::task::spawn_blocking(move || {
            p_entered_rx
                .recv_timeout(Duration::from_secs(5))
                .expect("actor_p must hold sole permit before creating TlsDtorAsyncCtorActor")
        })
        .await
        .expect("p_entered_rx join");

        let ctor_actor = tlsdtorasyncctoractor_actor_create(&ray, &ActorOptions::new())
            .expect("create TlsDtorAsyncCtorActor on current_thread");
        let permit_msg = TLS_DTOR_PERMIT_RESULT
            .lock()
            .unwrap()
            .take()
            .expect("async ctor helper TLS destructor must have run before actor_create returned");
        assert!(
            permit_msg.contains("contended actor concurrency limit"),
            "expected async ctor TLS destructor to hit permit guard, got {permit_msg:?}"
        );
        assert_eq!(
            tlsdtorasyncctoractor_ping_sync(&ray, &ctor_actor)
                .expect("ping ctor_actor")
                .get()
                .expect("get ping"),
            1
        );

        p_release_tx.send(()).expect("release actor_p");
        let p_val = p_hold_task
            .await
            .expect("p_hold_task join")
            .expect("p_hold_task submit")
            .get_async()
            .await
            .expect("p_hold_task get");
        assert_eq!(p_val, 25);
        *TLS_DTOR_PERMIT_TARGET.lock().unwrap() = None;
    });
}

#[test]
fn local_async_actors_work_from_both_current_thread_and_multi_thread_tokio() {
    if std::env::var_os("RAYRUST_HELPER_TLS_DTOR_SUBPROC").is_some() {
        run_helper_tls_dtor_subproc_case();
        return;
    }

    let ray = Arc::new(Ray::local().expect("Ray::local"));

    // 1. current_thread runtime (same flavor as #[tokio::test])
    let ct = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("current_thread runtime");
    ct.block_on(exercise_generated_callers(&ray));

    // 2. multi_thread runtime (same flavor as #[tokio::main])
    let mt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .expect("multi_thread runtime");
    mt.block_on(exercise_generated_callers(&ray));

    // 3. MultiThread + LocalSet: 异步方法与同步方法的同步调用器均不触发 block_in_place panic
    let local_set = tokio::task::LocalSet::new();
    mt.block_on(local_set.run_until(async {
        let c = localasynccounter_actor_create(&ray, &ActorOptions::new(), 100)
            .expect("create async actor in LocalSet");
        let v1 = localasynccounter_add_async_sync(&ray, &c, 23)
            .expect("sync caller on async method inside LocalSet")
            .get()
            .expect("get LocalSet async-method sync result");
        assert_eq!(v1, 123);
        let v2 = localasynccounter_add_sync_sync(&ray, &c, 7)
            .expect("sync caller on sync method of async actor inside LocalSet")
            .get()
            .expect("get LocalSet sync-method sync result");
        assert_eq!(v2, 130);
    }));

    // 3b. 单 worker 线程（worker_threads = 1）的外部 multi-thread runtime 上：
    //     - tokio::spawn 任务同步调用含 timer 的 async actor；
    //     - 异步构造器启动等待后续方法信号的 spawn_blocking 后台任务；
    //     - 两跳异步 actor 链 A -> B（B 内 tokio::spawn + sleep）。
    let one_worker_rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .enable_all()
        .build()
        .expect("1-worker runtime");
    one_worker_rt.block_on(async {
        let c = localasynccounter_actor_create(&ray, &ActorOptions::new(), 50)
            .expect("create async actor on 1-worker runtime");
        let v = tokio::time::timeout(Duration::from_secs(5), async {
            let r = Arc::clone(&ray);
            let c_clone = c.clone();
            tokio::spawn(async move {
                localasynccounter_add_async_sync(&r, &c_clone, 9)
                    .expect("sync call from 1-worker tokio::spawn")
                    .get()
                    .expect("get 1-worker result")
            })
            .await
            .expect("1-worker spawned task join")
        })
        .await
        .expect("1-worker runtime must not deadlock on sync call to async actor");
        assert_eq!(v, 59);

        // async fn new 内启动阻塞后台任务，通过 Arc<Ray> 独立线程超时保护验证构造器立即返回。
        let r_bg = Arc::clone(&ray);
        let (bg_tx, bg_rx) = std::sync::mpsc::sync_channel(1);
        std::thread::spawn(move || {
            let rt = tokio::runtime::Builder::new_multi_thread()
                .worker_threads(1)
                .enable_all()
                .build()
                .expect("bg ctor rt");
            let handle = rt.block_on(async {
                bgctoractor_actor_create(&r_bg, &ActorOptions::new(), 100)
                    .expect("create BgCtorActor inside tokio")
            });
            let _ = bg_tx.send(handle);
        });
        let bg = bg_rx
            .recv_timeout(Duration::from_secs(5))
            .expect("async constructor with background spawn_blocking must return immediately");
        let bg_res = tokio::time::timeout(Duration::from_secs(5), async {
            bgctoractor_finish(&ray, &bg, 23)
                .await
                .expect("submit bg finish")
                .get_async()
                .await
                .expect("get bg finish")
        })
        .await
        .expect("bg finish must wake background task");
        assert_eq!(bg_res, 123);

        // 两跳链式嵌套：1-worker spawned task 同步调 A，A 异步调 B，B 内 tokio::spawn + sleep。
        let actor_a = twohopcalleractor_actor_create(&ray, &ActorOptions::new())
            .expect("create TwoHopCallerActor");
        let actor_b = spawnedpeeractor_actor_create(&ray, &ActorOptions::new(), 200)
            .expect("create SpawnedPeerActor");
        *TWO_HOP_PEER.lock().unwrap() = Some((Arc::clone(&ray), actor_b));
        let hop_val = tokio::time::timeout(Duration::from_secs(5), async {
            let r = Arc::clone(&ray);
            let a_clone = actor_a.clone();
            tokio::spawn(async move {
                twohopcalleractor_forward_sync(&r, &a_clone, 34)
                    .expect("two-hop sync call from 1-worker tokio::spawn")
                    .get()
                    .expect("get two-hop result")
            })
            .await
            .expect("two-hop join")
        })
        .await
        .expect("two-hop A->B nested async call must not deadlock on 1-worker runtime");
        *TWO_HOP_PEER.lock().unwrap() = None;
        assert_eq!(hop_val, 234);
    });

    // 3b-2. 三跳直接同步链 A -> B -> C（回调驱动线程允许同步嵌套），以及主 RUNTIME 与
    //       ISOLATED_RUNTIME 各自 tokio::spawn worker 线程上同步调 *_sync 均快速失败。
    {
        let hop_a = threehopactora_actor_create(&ray, &ActorOptions::new()).expect("create A");
        let hop_b = threehopactorb_actor_create(&ray, &ActorOptions::new()).expect("create B");
        let hop_c =
            spawnedpeeractor_actor_create(&ray, &ActorOptions::new(), 300).expect("create C");
        *THREE_HOP_B.lock().unwrap() = Some((Arc::clone(&ray), hop_b));
        *THREE_HOP_C.lock().unwrap() = Some((Arc::clone(&ray), hop_c));

        let r_chain = Arc::clone(&ray);
        let hop_a_chain = hop_a.clone();
        let (tx, rx) = std::sync::mpsc::sync_channel(1);
        std::thread::spawn(move || {
            let out = threehopactora_start_chain_direct_sync(&r_chain, &hop_a_chain, 45)
                .expect("three-hop A->B->C submit")
                .get()
                .expect("three-hop A->B->C get");
            let _ = tx.send(out);
        });
        let three_hop_val = rx
            .recv_timeout(Duration::from_secs(5))
            .expect("three-hop A->B->C must not deadlock");
        assert_eq!(three_hop_val, 345);

        // 主 RUNTIME 的 worker 线程上同步调 async 回调 -> 快速失败
        let r_pri = Arc::clone(&ray);
        let (pri_tx, pri_rx) = std::sync::mpsc::sync_channel(1);
        std::thread::spawn(move || {
            let msg = threehopactora_spawned_sync_on_primary_rt_sync(&r_pri, &hop_a, 1)
                .expect("submit primary worker sync check")
                .get()
                .expect("get primary worker sync check");
            let _ = pri_tx.send(msg);
        });
        let primary_worker_err = pri_rx
            .recv_timeout(Duration::from_secs(5))
            .expect("primary worker sync rejection must return immediately");
        assert!(
            primary_worker_err.contains("rayrust callback worker thread"),
            "expected primary worker rejection, got: {primary_worker_err:?}"
        );

        // ISOLATED_RUNTIME 的 worker 线程上同步调 async 回调 -> 从外部 mt 直接同步进入
        // 保证确实命中 ISOLATED_RUNTIME，且立刻被 worker 守卫快速拒绝。
        let isolated_worker_err = mt.block_on(async {
            let hop_b2 = threehopactorb_actor_create(&ray, &ActorOptions::new()).expect("create B2");
            threehopactorb_spawned_sync_call_to_c_sync(&ray, &hop_b2, 1)
                .expect("submit spawned_sync_call_to_c_sync from external mt")
                .get()
                .expect("get spawned_sync_call_to_c_sync")
        });
        assert!(
            isolated_worker_err.contains("rayrust callback worker thread"),
            "expected isolated worker rejection, got: {isolated_worker_err:?}"
        );

        *THREE_HOP_B.lock().unwrap() = None;
        *THREE_HOP_C.lock().unwrap() = None;
    }

    // 3c. current_thread 运行时上，任务 1 确保持锁后，任务 2 经生成异步调用器调用同步方法
    //     （走独立提交线程）成功等待锁释放并完成。
    ct.block_on(async {
        let c = contendedsyncactor_actor_create(&ray, &ActorOptions::new().max_concurrency(2), 10)
            .expect("create ContendedSyncActor on current_thread");
        let (entered_tx, entered_rx) = std::sync::mpsc::sync_channel(1);
        let (release_tx, release_rx) = tokio::sync::oneshot::channel();
        *CT_CONTEND_ENTERED.lock().unwrap() = Some(entered_tx);
        *CT_CONTEND_RELEASE.lock().unwrap() = Some(release_rx);

        let hold_task = tokio::spawn(contendedsyncactor_hold_lock(&ray, &c, 5));
        tokio::task::spawn_blocking(move || entered_rx.recv().expect("hold_lock acquired lock"))
            .await
            .expect("entered_rx join");

        let sync_task = tokio::spawn(contendedsyncactor_sync_add(&ray, &c, 7));
        tokio::time::sleep(Duration::from_millis(20)).await;
        release_tx.send(()).expect("release hold_lock");

        let v1 = hold_task
            .await
            .expect("hold join")
            .expect("hold submit")
            .get_async()
            .await
            .expect("hold get");
        let v2 = sync_task
            .await
            .expect("sync join")
            .expect("contended sync submit via async caller on current_thread")
            .get_async()
            .await
            .expect("contended sync get");
        assert_eq!(v1, 15);
        assert_eq!(v2, 22);
    });

    // 4. 饱和 blocking pool 测试：先用 2 槽位阻塞池被占满，由持锁的 async actor 发起嵌套提交 +
    //    get_async + ActorPool::get_next_async，确认在超时内无死锁完成。
    let tiny_pool_rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .max_blocking_threads(2)
        .enable_all()
        .build()
        .expect("tiny blocking-pool runtime");
    tiny_pool_rt.block_on(async {
        let caller =
            saturatedcalleractor_actor_create(&ray, &ActorOptions::new().max_concurrency(2), 10)
                .expect("create SaturatedCallerActor");
        let peer = localasynccounter_actor_create(&ray, &ActorOptions::new(), 100)
            .expect("create peer LocalAsyncCounter");
        *SATURATED_PEER_CTX.lock().unwrap() = Some((Arc::clone(&ray), peer.clone()));
        let (entered_tx, entered_rx) = std::sync::mpsc::sync_channel(1);
        let (proceed_tx, proceed_rx) = tokio::sync::oneshot::channel();
        *SATURATED_ENTERED.lock().unwrap() = Some(entered_tx);
        *SATURATED_PROCEED.lock().unwrap() = Some(proceed_rx);

        let main_call = tokio::spawn(saturatedcalleractor_call_peer_after_signal(
            &ray, &caller, 5,
        ));
        entered_rx.recv().expect("caller entered actor lock");

        let blocker_call = tokio::spawn(saturatedcalleractor_noop(&ray, &caller));
        tokio::time::sleep(Duration::from_millis(30)).await;

        // 显式占满 `tiny_pool_rt` 的全部 2 个 blocking 线程并确认两者均已启动，验证在调用方
        // blocking pool 完全饱和时，带按引用参数的提交与嵌套回调+ActorPool 均不会互锁。
        let (started_tx, started_rx) = std::sync::mpsc::sync_channel(2);
        let (release_tx1, release_rx1) = std::sync::mpsc::sync_channel::<()>(1);
        let (release_tx2, release_rx2) = std::sync::mpsc::sync_channel::<()>(1);
        let s1 = started_tx.clone();
        let pool_hog1 = tokio::task::spawn_blocking(move || {
            let _ = s1.send(());
            let _ = release_rx1.recv();
        });
        let pool_hog2 = tokio::task::spawn_blocking(move || {
            let _ = started_tx.send(());
            let _ = release_rx2.recv();
        });
        started_rx.recv().expect("blocking hog 1 started");
        started_rx.recv().expect("blocking hog 2 started");

        // 带已就绪 ray.put 引用参数的异步 actor 提交，在 blocking pool 完全占满时仍应顺利提交完成。
        let ready_delta = ray.put(&1i64).expect("put ready ref arg");
        let ref_submit = tokio::time::timeout(
            Duration::from_secs(5),
            localasynccounter_add_async(&ray, &peer, &ready_delta),
        )
        .await
        .expect("ready-ref submit must not block on saturated caller blocking pool")
        .expect("ready-ref submit result");

        proceed_tx.send(()).expect("signal caller to proceed");

        // 本地模式下 actor 提交返回即代表回调体（含嵌套 submit + get_async + ActorPool）已全部执行完毕：
        // 在 `tiny_pool_rt` 的 2 个 blocking 线程仍完全被占满时，两者都必须在超时内完成。
        let main_ref = tokio::time::timeout(Duration::from_secs(5), main_call)
            .await
            .expect("nested submit+get_async+ActorPool must not deadlock when blocking pool is saturated")
            .expect("main_call join")
            .expect("main_call submit");
        let blocker_ref = tokio::time::timeout(Duration::from_secs(5), blocker_call)
            .await
            .expect("blocker_call must complete once caller releases lock")
            .expect("blocker_call join")
            .expect("blocker_call submit");

        let _ = release_tx1.send(());
        let _ = release_tx2.send(());
        pool_hog1.await.expect("pool_hog1 join");
        pool_hog2.await.expect("pool_hog2 join");

        let main_val = main_ref.get_async().await.expect("main_call get");
        assert_eq!(main_val, 117);
        let blocker_val = blocker_ref.get_async().await.expect("blocker_call get");
        assert_eq!(blocker_val, 117);
        let ref_val: i64 = ref_submit.get_async().await.expect("ready-ref get");
        assert_eq!(ref_val, 101);
        *SATURATED_PEER_CTX.lock().unwrap() = None;
    });

    // 5. 按 actor 独立限流校验：在忙碌 Actor A 上排队 80 个异步调用（远超每 actor 并发上限）
    //    时，驱动端对无关 Actor B 的异步调用仍立刻完成并发信号唤醒 A，绝不跨 actor 互锁。
    mt.block_on(async {
        let actor_a =
            contendedsyncactor_actor_create(&ray, &ActorOptions::new().max_concurrency(2), 0)
                .expect("create busy Actor A");
        let actor_b = localasynccounter_actor_create(&ray, &ActorOptions::new(), 100)
            .expect("create independent Actor B");
        let (entered_tx, entered_rx) = std::sync::mpsc::sync_channel(1);
        let (release_tx, release_rx) = tokio::sync::oneshot::channel();
        *CT_CONTEND_ENTERED.lock().unwrap() = Some(entered_tx);
        *CT_CONTEND_RELEASE.lock().unwrap() = Some(release_rx);

        let a_holder = tokio::spawn(contendedsyncactor_hold_lock(&ray, &actor_a, 1));
        tokio::task::spawn_blocking(move || entered_rx.recv().expect("Actor A acquired lock"))
            .await
            .expect("entered_rx join");

        // 再在 A 上排队 80 个异步调用（超过原全局 64 与每 actor 8 上限）
        let mut queued_a = Vec::with_capacity(80);
        for _ in 0..80 {
            queued_a.push(tokio::spawn(contendedsyncactor_sync_add(&ray, &actor_a, 1)));
        }
        tokio::time::sleep(Duration::from_millis(20)).await;

        // 无关 Actor B 必须立刻完成，不受 A 上排队调用影响
        let b_val = tokio::time::timeout(Duration::from_secs(5), async {
            localasynccounter_add_async(&ray, &actor_b, 23)
                .await
                .expect("submit to unrelated Actor B")
                .get_async()
                .await
                .expect("get from unrelated Actor B")
        })
        .await
        .expect("unrelated Actor B must not be blocked by calls queued on Actor A");
        assert_eq!(b_val, 123);

        // 唤醒 A，确认 A 上全部 1 + 80 个调用在超时内全部完成
        release_tx.send(()).expect("release Actor A");
        let _ = a_holder
            .await
            .expect("holder join")
            .expect("holder submit")
            .get_async()
            .await
            .expect("holder get");
        for task in queued_a {
            let _ = tokio::time::timeout(Duration::from_secs(5), async {
                task.await
                    .expect("queued A join")
                    .expect("queued A submit")
                    .get_async()
                    .await
                    .expect("queued A get")
            })
            .await
            .expect("queued calls on A must finish after release");
        }
        let final_a = contendedsyncactor_sync_add(&ray, &actor_a, 0)
            .await
            .expect("final A submit")
            .get_async()
            .await
            .expect("final A get");
        assert_eq!(final_a, 81);

        // 6. max_concurrency(6) 的并发异步 actor 通过 6 方屏障严格验证 6 路同时进入 &self
        let wide_reader = localconcurrentasyncreader_actor_create(
            &ray,
            &ActorOptions::new().max_concurrency(6),
            77,
        )
        .expect("create wide LocalConcurrentAsyncReader with max_concurrency(6)");
        *WIDE_READ_BARRIER.lock().unwrap() = Some(Arc::new(tokio::sync::Barrier::new(6)));
        let (w0, w1, w2, w3, w4, w5) = tokio::join!(
            localconcurrentasyncreader_read_barrier(&ray, &wide_reader),
            localconcurrentasyncreader_read_barrier(&ray, &wide_reader),
            localconcurrentasyncreader_read_barrier(&ray, &wide_reader),
            localconcurrentasyncreader_read_barrier(&ray, &wide_reader),
            localconcurrentasyncreader_read_barrier(&ray, &wide_reader),
            localconcurrentasyncreader_read_barrier(&ray, &wide_reader),
        );
        *WIDE_READ_BARRIER.lock().unwrap() = None;
        let mut wide_peak = 0i64;
        for r in [w0, w1, w2, w3, w4, w5] {
            let (val, p) = r
                .expect("submit wide barrier read")
                .get_async()
                .await
                .expect("get wide barrier read");
            assert_eq!(val, 77);
            wide_peak = wide_peak.max(p);
        }
        assert_eq!(
            wide_peak, 6,
            "expected max_concurrency(6) actor peak == 6, got {wide_peak}"
        );

        // 7. max_concurrency(1) 的 #[actor(concurrent)] 必须严格遵守单并发上限（peak == 1），
        //    对纯异步以及同步+异步混合调用均不得放行多路并发读。
        let serial_reader = localconcurrentasyncreader_actor_create(
            &ray,
            &ActorOptions::new().max_concurrency(1),
            88,
        )
        .expect("create serial LocalConcurrentAsyncReader with max_concurrency(1)");
        let (s0, s1, s2, s3) = tokio::join!(
            localconcurrentasyncreader_read_delayed(&ray, &serial_reader, 30),
            localconcurrentasyncreader_read_delayed(&ray, &serial_reader, 30),
            localconcurrentasyncreader_read_delayed(&ray, &serial_reader, 30),
            localconcurrentasyncreader_read_delayed(&ray, &serial_reader, 30),
        );
        let mut serial_peak = 0i64;
        for r in [s0, s1, s2, s3] {
            let (val, p) = r
                .expect("submit serial read")
                .get_async()
                .await
                .expect("get serial read");
            assert_eq!(val, 88);
            serial_peak = serial_peak.max(p);
        }
        assert_eq!(
            serial_peak, 1,
            "expected max_concurrency(1) concurrent actor peak == 1, got {serial_peak}"
        );

        // 7b. max_concurrency(1) 同步 + 异步混合调用同样严格遵守 peak == 1。
        let mixed_serial = localconcurrentasyncreader_actor_create(
            &ray,
            &ActorOptions::new().max_concurrency(1),
            89,
        )
        .expect("create mixed serial LocalConcurrentAsyncReader");
        let sync_t1 = {
            let r = Arc::clone(&ray);
            let h = mixed_serial.clone();
            std::thread::spawn(move || {
                localconcurrentasyncreader_read_delayed_sync(&r, &h, 30)
                    .expect("sync submit 1")
                    .get()
                    .expect("sync get 1")
            })
        };
        let sync_t2 = {
            let r = Arc::clone(&ray);
            let h = mixed_serial.clone();
            std::thread::spawn(move || {
                localconcurrentasyncreader_read_delayed_sync(&r, &h, 30)
                    .expect("sync submit 2")
                    .get()
                    .expect("sync get 2")
            })
        };
        let (ma0, ma1) = tokio::join!(
            localconcurrentasyncreader_read_delayed(&ray, &mixed_serial, 30),
            localconcurrentasyncreader_read_delayed(&ray, &mixed_serial, 30),
        );
        let mut mixed_peak = 0i64;
        for r in [ma0, ma1] {
            let (val, p) = r
                .expect("mixed async submit")
                .get_async()
                .await
                .expect("mixed async get");
            assert_eq!(val, 89);
            mixed_peak = mixed_peak.max(p);
        }
        let (sv1, sp1) = sync_t1.join().expect("sync_t1 join");
        let (sv2, sp2) = sync_t2.join().expect("sync_t2 join");
        assert_eq!(sv1, 89);
        assert_eq!(sv2, 89);
        mixed_peak = mixed_peak.max(sp1).max(sp2);
        assert_eq!(
            mixed_peak, 1,
            "expected max_concurrency(1) mixed sync/async peak == 1, got {mixed_peak}"
        );

        // 8. 本地 actor -> #[remote] task -> same actor 重入上下文传播回归测试。
        let hop_actor = localasynccounter_actor_create(&ray, &ActorOptions::new(), 55)
            .expect("create hop LocalAsyncCounter");
        *REMOTE_HOP_ACTOR.lock().unwrap() = Some((Arc::clone(&ray), hop_actor.clone()));
        let hop_msg = tokio::time::timeout(Duration::from_secs(5), async {
            localasynccounter_call_via_remote_task_sync_get(&ray, &hop_actor)
                .await
                .expect("submit actor->remote->actor")
                .get_async()
                .await
                .expect("get actor->remote->actor")
        })
        .await
        .expect("actor -> #[remote] task -> same actor must not deadlock");
        *REMOTE_HOP_ACTOR.lock().unwrap() = None;
        assert!(
            hop_msg.contains("not reentrant"),
            "expected actor -> remote task -> same actor to report not reentrant, got {hop_msg:?}"
        );
    });

    // 9. scoped 隔离辅助线程的用户 TLS 析构器回归测试（子进程隔离 + 父进程硬超时强杀）：
    //    同时验证：① 竞争 actor 锁快速失败、② 携带未就绪 ObjectRef 引用参数快速失败、
    //    ③ 析构前触发的 C++ 错误缓冲区在 Rust TLS 析构器阶段仍存活无 UAF。
    //    若发生死锁，父进程在 10 秒后强制 kill 子进程并令测试明确失败。
    let exe = std::env::current_exe().expect("current test binary path");
    let mut child = std::process::Command::new(exe)
        .arg("--exact")
        .arg("local_async_actors_work_from_both_current_thread_and_multi_thread_tokio")
        .arg("--nocapture")
        .env("RAYRUST_HELPER_TLS_DTOR_SUBPROC", "1")
        .spawn()
        .expect("spawn helper TLS destructor regression subprocess");
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    loop {
        if let Some(status) = child.try_wait().expect("try_wait subprocess") {
            assert!(
                status.success(),
                "helper TLS destructor regression subprocess failed with {status}"
            );
            break;
        }
        if std::time::Instant::now() >= deadline {
            let _ = child.kill();
            let _ = child.wait();
            panic!(
                "helper TLS destructor regression subprocess timed out after 10s (deadlock)"
            );
        }
        std::thread::sleep(Duration::from_millis(20));
    }
}
