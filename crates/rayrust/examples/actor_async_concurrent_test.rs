//! Example: 并发读 Actor (`#[rayrust::actor(concurrent)]`) 与异步 Actor (`async fn`) 端到端测试。
//!
//! 一次运行只跑一种模式：
//! ```text
//! ./target/debug/examples/actor_async_concurrent_test
//! ./target/debug/examples/actor_async_concurrent_test local
//! ```
//! 也可以通过 `RAY_LOCAL=1` 选择本地模式。
//! 集群模式环境变量：`RAY_ADDRESS`、`RAY_NODE_IP`、`RAY_WORKER_SO`。

use std::time::Duration;

use rayrust::prelude::*;

const GET_TIMEOUT_MS: i32 = 15_000;

const CONC_READER_FACTORY: &str = "__rayrust_actor_factory_concurrentreaderactor";
const CONC_READER_READ: &str = "__rayrust_actor_factory_concurrentreaderactor::read_delayed";
const CONC_READER_WRITE: &str = "__rayrust_actor_factory_concurrentreaderactor::write_delayed";
const CONC_READER_GET: &str = "__rayrust_actor_factory_concurrentreaderactor::get";

const ASYNC_FACTORY: &str = "__rayrust_actor_factory_asyncactor";
const ASYNC_ADD: &str = "__rayrust_actor_factory_asyncactor::add_delayed";
const ASYNC_GET: &str = "__rayrust_actor_factory_asyncactor::get_delayed";
const ASYNC_GET_SYNC: &str = "__rayrust_actor_factory_asyncactor::get_sync";
const ASYNC_PANIC: &str = "__rayrust_actor_factory_asyncactor::panic_async";
const ASYNC_EXIT: &str = "__rayrust_actor_factory_asyncactor::exit_async";

const CONC_ASYNC_FACTORY: &str = "__rayrust_actor_factory_concurrentasyncactor";
const CONC_ASYNC_READ: &str = "__rayrust_actor_factory_concurrentasyncactor::read_delayed";
const CONC_ASYNC_WRITE: &str = "__rayrust_actor_factory_concurrentasyncactor::write_delayed";
const CONC_ASYNC_SNAPSHOT: &str = "__rayrust_actor_factory_concurrentasyncactor::snapshot";

fn resolve_worker_so() -> String {
    let raw = std::env::var("RAY_WORKER_SO")
        .ok()
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| {
            concat!(
                env!("CARGO_MANIFEST_DIR"),
                "/../../target/debug/librayrust_worker.so"
            )
            .to_string()
        });
    assert!(
        std::path::Path::new(&raw).exists(),
        "worker library not found at {raw}; run `cargo build -p rayrust-example-worker` first"
    );
    std::fs::canonicalize(&raw)
        .expect("canonicalize worker library path")
        .to_str()
        .expect("worker library path is valid UTF-8")
        .to_string()
}

fn dlopen_worker(worker_so: &str) {
    let c_path = std::ffi::CString::new(worker_so).expect("worker_so path has interior NUL");
    let handle = unsafe { libc::dlopen(c_path.as_ptr(), libc::RTLD_NOW | libc::RTLD_GLOBAL) };
    assert!(!handle.is_null(), "dlopen failed for {worker_so}");
}

fn assert_local_pack_error(label: &str, bytes: &[u8], expected_substrings: &[&str]) {
    assert!(
        bytes.starts_with(&[0xc0, 0x92, 0x03]),
        "{label}: expected PackError prefix [0xc0, 0x92, 0x03], got {:?}",
        &bytes[..bytes.len().min(16)]
    );
    let text = String::from_utf8_lossy(&bytes[3..]);
    for needle in expected_substrings {
        assert!(
            text.contains(needle),
            "{label}: error payload does not contain {needle:?}; payload={text:?}"
        );
    }
    println!("  {label} -> PackError({text})");
}

async fn run_cluster(worker_so: String) {
    let address = std::env::var("RAY_ADDRESS").expect("RAY_ADDRESS");
    let node_ip = std::env::var("RAY_NODE_IP").expect("RAY_NODE_IP");
    let ray = Ray::connect(
        &RayConfig::new(&address)
            .node_ip(&node_ip)
            .code_search_path(vec![worker_so]),
    )
    .expect("Ray::connect cluster");
    println!("Connected to Ray cluster ({address})");

    let conc_opts = ActorOptions::new().max_concurrency(4);

    // 1. ConcurrentReaderActor: 并发 &self 读取与独占 &mut self 写入
    println!("\n--- 1. ConcurrentReaderActor (cluster, max_concurrency=4) ---");
    let start_10 = serialize(&10i64).unwrap();
    let reader_actor = ray
        .actor_create(CONC_READER_FACTORY, &[&start_10], &conc_opts)
        .expect("create ConcurrentReaderActor");

    let sleep_100 = serialize(&100u64).unwrap();
    let read_refs: Vec<_> = (0..4)
        .map(|_| {
            ray.actor_call(reader_actor.id(), CONC_READER_READ, &[&sleep_100], &[])
                .expect("submit read_delayed")
                .cast::<(i64, i64)>()
        })
        .collect();
    let mut reader_peak = 0i64;
    for r in read_refs {
        let (val, peak) = r.get_timeout(GET_TIMEOUT_MS).expect("get read_delayed");
        assert_eq!(val, 10);
        reader_peak = reader_peak.max(peak);
    }
    assert!(
        reader_peak >= 2,
        "expected ConcurrentReaderActor peak_in_flight >= 2, got {reader_peak}"
    );
    println!("  concurrent reads peak_in_flight={reader_peak}");

    let one = serialize(&1i64).unwrap();
    let sleep_20 = serialize(&20u64).unwrap();
    let mut write_refs = Vec::new();
    let mut mixed_read_refs = Vec::new();
    for _ in 0..4 {
        write_refs.push(
            ray.actor_call(
                reader_actor.id(),
                CONC_READER_WRITE,
                &[&one, &sleep_20],
                &[],
            )
            .expect("submit write_delayed")
            .cast::<i64>(),
        );
        mixed_read_refs.push(
            ray.actor_call(reader_actor.id(), CONC_READER_READ, &[&sleep_20], &[])
                .expect("submit mixed read_delayed")
                .cast::<(i64, i64)>(),
        );
    }
    for r in write_refs {
        let _ = r.get_timeout(GET_TIMEOUT_MS).expect("get write_delayed");
    }
    for r in mixed_read_refs {
        let _ = r
            .get_timeout(GET_TIMEOUT_MS)
            .expect("get mixed read_delayed");
    }
    let final_reader_val: i64 = ray
        .actor_call(reader_actor.id(), CONC_READER_GET, &[], &[])
        .expect("submit get")
        .cast::<i64>()
        .get_timeout(GET_TIMEOUT_MS)
        .expect("get final reader val");
    assert_eq!(final_reader_val, 14);
    println!("  mixed read/write final value={final_reader_val}");

    // 2. AsyncActor: async new, async &mut/&self, sync method, panic recovery, exit_actor()
    println!("\n--- 2. AsyncActor (cluster, max_concurrency=4) ---");
    let async_actor = ray
        .actor_create(ASYNC_FACTORY, &[&start_10], &conc_opts)
        .expect("create AsyncActor");

    let five = serialize(&5i64).unwrap();
    let delay_20 = serialize(&20u64).unwrap();
    let added: i64 = ray
        .actor_call(async_actor.id(), ASYNC_ADD, &[&five, &delay_20], &[])
        .expect("submit add_delayed")
        .cast::<i64>()
        .get_timeout(GET_TIMEOUT_MS)
        .expect("get add_delayed");
    assert_eq!(added, 15);

    let got_async: i64 = ray
        .actor_call(async_actor.id(), ASYNC_GET, &[&delay_20], &[])
        .expect("submit get_delayed")
        .cast::<i64>()
        .get_timeout(GET_TIMEOUT_MS)
        .expect("get get_delayed");
    assert_eq!(got_async, 15);

    let got_sync: i64 = ray
        .actor_call(async_actor.id(), ASYNC_GET_SYNC, &[], &[])
        .expect("submit get_sync")
        .cast::<i64>()
        .get_timeout(GET_TIMEOUT_MS)
        .expect("get get_sync");
    assert_eq!(got_sync, 15);

    let delay_15 = serialize(&15u64).unwrap();
    let add_refs: Vec<_> = (0..4)
        .map(|_| {
            ray.actor_call(async_actor.id(), ASYNC_ADD, &[&one, &delay_15], &[])
                .expect("submit concurrent add_delayed")
                .cast::<i64>()
        })
        .collect();
    for r in add_refs {
        let _ = r
            .get_timeout(GET_TIMEOUT_MS)
            .expect("get concurrent add_delayed");
    }
    let after_adds: i64 = ray
        .actor_call(async_actor.id(), ASYNC_GET_SYNC, &[], &[])
        .expect("submit get_sync after adds")
        .cast::<i64>()
        .get_timeout(GET_TIMEOUT_MS)
        .expect("get get_sync after adds");
    assert_eq!(after_adds, 19);

    let panic_msg = serialize(&"cluster-async-actor-panic".to_string()).unwrap();
    match ray
        .actor_call(async_actor.id(), ASYNC_PANIC, &[&panic_msg], &[])
        .expect("submit panic_async")
        .cast::<i64>()
        .get_timeout(GET_TIMEOUT_MS)
    {
        Err(RayError::Task(msg)) => {
            assert!(msg.contains("cluster-async-actor-panic"), "got: {msg}");
            println!("  panic_async -> Task({msg})");
        }
        other => panic!("expected RayError::Task, got {other:?}"),
    }

    let three = serialize(&3i64).unwrap();
    let delay_10 = serialize(&10u64).unwrap();
    let recovered: i64 = ray
        .actor_call(async_actor.id(), ASYNC_ADD, &[&three, &delay_10], &[])
        .expect("submit add_delayed after panic")
        .cast::<i64>()
        .get_timeout(GET_TIMEOUT_MS)
        .expect("get add_delayed after panic");
    assert_eq!(recovered, 22);
    println!("  recovered after async panic: value={recovered}");

    // exit_actor() inside async fn stops actor cleanly without restarting.
    let exit_opts = ActorOptions::new().max_restarts(2);
    let exiting_actor = ray
        .actor_create(ASYNC_FACTORY, &[&start_10], &exit_opts)
        .expect("create exiting AsyncActor");
    let exit_ref: ObjectRef<()> = ray
        .actor_call(exiting_actor.id(), ASYNC_EXIT, &[], &[])
        .expect("submit exit_async");
    match exit_ref.get_timeout(GET_TIMEOUT_MS) {
        Err(RayError::Actor(msg)) => {
            println!("  exit_async -> Actor({msg})");
        }
        other => panic!("expected RayError::Actor from exit_async, got {other:?}"),
    }
    match ray
        .actor_call(exiting_actor.id(), ASYNC_GET_SYNC, &[], &[])
        .expect("submit get_sync after exit_async")
        .cast::<i64>()
        .get_timeout(GET_TIMEOUT_MS)
    {
        Err(RayError::Actor(msg)) => {
            println!("  get_sync after exit_async -> Actor({msg}) (no restart)");
        }
        other => panic!("expected RayError::Actor after exit_async, got {other:?}"),
    }

    // 3. ConcurrentAsyncActor: 并发 async &self 读取与独占 async &mut self 写入
    println!("\n--- 3. ConcurrentAsyncActor (cluster, max_concurrency=4) ---");
    let start_100 = serialize(&100i64).unwrap();
    let conc_async_actor = ray
        .actor_create(CONC_ASYNC_FACTORY, &[&start_100], &conc_opts)
        .expect("create ConcurrentAsyncActor");

    let async_read_refs: Vec<_> = (0..4)
        .map(|_| {
            ray.actor_call(conc_async_actor.id(), CONC_ASYNC_READ, &[&sleep_100], &[])
                .expect("submit async read_delayed")
                .cast::<(i64, i64)>()
        })
        .collect();
    let mut async_peak = 0i64;
    for r in async_read_refs {
        let (val, peak) = r
            .get_timeout(GET_TIMEOUT_MS)
            .expect("get async read_delayed");
        assert_eq!(val, 100);
        async_peak = async_peak.max(peak);
    }
    assert!(
        async_peak >= 2,
        "expected ConcurrentAsyncActor peak_in_flight >= 2, got {async_peak}"
    );
    println!("  concurrent async reads peak_in_flight={async_peak}");

    let ten = serialize(&10i64).unwrap();
    let mut async_write_refs = Vec::new();
    let mut async_mixed_reads = Vec::new();
    for _ in 0..4 {
        async_write_refs.push(
            ray.actor_call(
                conc_async_actor.id(),
                CONC_ASYNC_WRITE,
                &[&ten, &delay_20],
                &[],
            )
            .expect("submit async write_delayed")
            .cast::<i64>(),
        );
        async_mixed_reads.push(
            ray.actor_call(conc_async_actor.id(), CONC_ASYNC_READ, &[&delay_20], &[])
                .expect("submit mixed async read_delayed")
                .cast::<(i64, i64)>(),
        );
    }
    for r in async_write_refs {
        let _ = r
            .get_timeout(GET_TIMEOUT_MS)
            .expect("get async write_delayed");
    }
    for r in async_mixed_reads {
        let _ = r
            .get_timeout(GET_TIMEOUT_MS)
            .expect("get mixed async read_delayed");
    }
    let snapshot: i64 = ray
        .actor_call(conc_async_actor.id(), CONC_ASYNC_SNAPSHOT, &[], &[])
        .expect("submit snapshot")
        .cast::<i64>()
        .get_timeout(GET_TIMEOUT_MS)
        .expect("get snapshot");
    assert_eq!(snapshot, 140);
    println!("  mixed async read/write snapshot={snapshot}");

    ray.kill_actor(&reader_actor, true)
        .expect("kill reader_actor");
    ray.kill_actor(&async_actor, true)
        .expect("kill async_actor");
    ray.kill_actor(&conc_async_actor, true)
        .expect("kill conc_async_actor");
    tokio::time::sleep(Duration::from_millis(100)).await;
    drop(ray);
}

fn run_local_ctor_contend_subproc(worker_so: String) {
    // 1. 主程序先于 `dlopen` 分配一个进程上下文令牌，并在 `Ray::local()` 之前按规范加载
    //    worker `.so`（避免在 Ray 初始化之后并发修改 FunctionManager）。
    // 2. 启动 `Ray::local()` 后，由 worker `.so` 率先执行 `__rayrust_test_late_worker_submit_first`：
    //    先校验该 host 令牌在 worker 首次访问时即为存活（实证共享同一个 `ProcessContextHub`），
    //    再由 worker 率先提交一次本地任务，随后跑 `current_thread` 构造函数竞争探测。
    let host_token = unsafe { rayrust::sys::ray_ctx_alloc_token() };
    assert_ne!(host_token, 0, "host token must be non-zero");
    let c_path = std::ffi::CString::new(worker_so.as_str()).expect("worker_so path");
    let handle = unsafe { libc::dlopen(c_path.as_ptr(), libc::RTLD_NOW | libc::RTLD_GLOBAL) };
    assert!(!handle.is_null(), "dlopen failed for {worker_so}");
    let ray = Ray::local().expect("Ray::local after worker dlopen in ctor contend subproc");
    let sym_name = std::ffi::CString::new("__rayrust_test_late_worker_submit_first").unwrap();
    let sym = unsafe { libc::dlsym(handle, sym_name.as_ptr()) };
    assert!(
        !sym.is_null(),
        "missing __rayrust_test_late_worker_submit_first symbol in worker .so"
    );
    let first_submit: extern "C" fn(u64) -> i64 = unsafe { std::mem::transmute(sym) };
    assert_eq!(
        first_submit(host_token),
        123,
        "worker first local C ABI submission must observe host hub and succeed"
    );
    unsafe {
        rayrust::sys::ray_ctx_release_token(host_token);
    }

    let ct = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("create current_thread runtime for cross-dylib ctor check");
    ct.block_on(async {
        let start_1 = serialize(&1i64).unwrap();
        let contended_peer = ray
            .actor_create(
                "__rayrust_actor_factory_ctorcontendedpeeractor",
                &[&start_1],
                &ActorOptions::new().max_concurrency(3),
            )
            .expect("create CtorContendedPeerActor");

        // 启动独立 OS 线程上的异步写锁持有者，并通过确定性 `wait_locked` 等待写锁
        // 真正拿到（消除固定 sleep 竞态）。
        let writer_fut = ray.actor_call_async_with_args(
            contended_peer.id(),
            "__rayrust_actor_factory_ctorcontendedpeeractor::hold_write_until_released",
            rayrust::TaskArgs::from_raw(vec![serialize(&5i64).unwrap()], vec![false]),
        );
        let writer_task = tokio::spawn(writer_fut);
        ray.actor_call_async_with_args(
            contended_peer.id(),
            "__rayrust_actor_factory_ctorcontendedpeeractor::wait_locked",
            rayrust::TaskArgs::new(),
        )
        .await
        .expect("wait_locked submit")
        .cast::<()>()
        .get_async()
        .await
        .expect("wait_locked get");

        // 在 current_thread 执行器线程上同步创建 worker .so actor，其构造函数直接同步
        // 调用正被写锁占用的 peer::get，必须立刻返回非阻塞竞争错误而不卡死执行器。
        let arg_peer_id = serialize(&contended_peer.id().to_vec()).unwrap();
        let arg_peer_method =
            serialize(&"__rayrust_actor_factory_ctorcontendedpeeractor::get".to_string()).unwrap();
        let ctor_actor = ray
            .actor_create(
                "__rayrust_actor_factory_ctorcontendedcalleractor",
                &[&arg_peer_id, &arg_peer_method],
                &ActorOptions::new(),
            )
            .expect("create CtorContendedCallerActor on current_thread");

        let probe_msg: String = ray
            .actor_call(
                ctor_actor.id(),
                "__rayrust_actor_factory_ctorcontendedcalleractor::probe_msg",
                &[],
                &[],
            )
            .expect("call probe_msg")
            .cast::<String>()
            .get_timeout(GET_TIMEOUT_MS)
            .expect("get probe_msg");
        assert!(
            probe_msg.contains("cannot block on a contended"),
            "expected worker .so ctor contended sync call to fail fast on executor, got {probe_msg:?}"
        );

        // 显式释放写锁并等待写任务完成。
        ray.actor_call_async_with_args(
            contended_peer.id(),
            "__rayrust_actor_factory_ctorcontendedpeeractor::release_write",
            rayrust::TaskArgs::new(),
        )
        .await
        .expect("release_write submit")
        .cast::<()>()
        .get_async()
        .await
        .expect("release_write get");

        let write_val: i64 = writer_task
            .await
            .expect("writer task join")
            .expect("writer submit")
            .cast::<i64>()
            .get_async()
            .await
            .expect("writer get");
        assert_eq!(write_val, 6);
    });

    // 验证跨镜像 `ray_shutdown()` 排空：由 worker `.so` 经自身 C ABI 提交一个 80ms 的未等待本地任务，
    // 宿主立刻 `drop(ray)`，返回时该 worker 任务必须已完整执行完毕。
    let submit_unawaited_sym =
        std::ffi::CString::new("__rayrust_test_worker_submit_unawaited").unwrap();
    let submit_unawaited_ptr = unsafe { libc::dlsym(handle, submit_unawaited_sym.as_ptr()) };
    assert!(
        !submit_unawaited_ptr.is_null(),
        "missing __rayrust_test_worker_submit_unawaited symbol in worker .so"
    );
    let submit_unawaited: extern "C" fn() = unsafe { std::mem::transmute(submit_unawaited_ptr) };
    let drain_done_sym = std::ffi::CString::new("__rayrust_test_worker_drain_done").unwrap();
    let drain_done_ptr = unsafe { libc::dlsym(handle, drain_done_sym.as_ptr()) };
    assert!(
        !drain_done_ptr.is_null(),
        "missing __rayrust_test_worker_drain_done symbol in worker .so"
    );
    let drain_done: extern "C" fn() -> bool = unsafe { std::mem::transmute(drain_done_ptr) };

    submit_unawaited();
    drop(ray);
    assert!(
        drain_done(),
        "host ray_shutdown must drain unawaited local tasks submitted through worker .so"
    );
    let put_closed_sym =
        std::ffi::CString::new("__rayrust_test_worker_put_while_closed").unwrap();
    let put_closed_ptr = unsafe { libc::dlsym(handle, put_closed_sym.as_ptr()) };
    assert!(
        !put_closed_ptr.is_null(),
        "missing __rayrust_test_worker_put_while_closed symbol in worker .so"
    );
    let put_while_closed: extern "C" fn() -> bool = unsafe { std::mem::transmute(put_closed_ptr) };
    assert!(
        put_while_closed(),
        "worker .so ray_put while host runtime gate is closed must fail with RAY_ERROR_KIND_RUNTIME shutdown message"
    );

    // 重新进入本地运行时，验证 `Ray::local()` 之后从 worker `.so` 尝试注册新函数会被守卫拒绝：
    // 1. 新名字不得进入 `FunctionManager`（调用时报 `unknown function`）；
    // 2. 延迟登记错误通道记录下 "after Ray runtime is already initialized"。
    let ray = Ray::local().expect("second Ray::local for post-init registration check");
    let post_init_sym =
        std::ffi::CString::new("__rayrust_test_post_init_register_rejected").unwrap();
    let post_init_ptr = unsafe { libc::dlsym(handle, post_init_sym.as_ptr()) };
    assert!(
        !post_init_ptr.is_null(),
        "missing __rayrust_test_post_init_register_rejected symbol in worker .so"
    );
    let post_init_register: extern "C" fn() = unsafe { std::mem::transmute(post_init_ptr) };
    post_init_register();

    let rejected_raw = ray
        .task_call(
            "__rayrust_post_init_rejected_worker_fn",
            &[],
            &[],
            &rayrust::TaskOptions::default(),
        )
        .expect("local task submission returns ref whose payload carries lookup error")
        .get_raw_bytes()
        .expect("raw error bytes for post-init rejected fn");
    assert_local_pack_error(
        "post-init rejected worker fn",
        &rejected_raw,
        &["unknown function"],
    );

    let echo_arg = serialize(&7i32).expect("serialize 7");
    let poisoned_raw = ray
        .task_call(
            "soundness_echo_i32",
            &[echo_arg.as_slice()],
            &[false],
            &rayrust::TaskOptions::default(),
        )
        .expect("local task submission for registration error check")
        .get_raw_bytes()
        .expect("raw error bytes for worker registration error check");
    assert_local_pack_error(
        "post-init registration error channel",
        &poisoned_raw,
        &["after Ray runtime is already initialized"],
    );
    drop(ray);
}

fn run_local(worker_so: String) {
    if std::env::var_os("RAYRUST_CTOR_CONTEND_SUBPROC").is_some() {
        run_local_ctor_contend_subproc(worker_so);
        return;
    }

    let worker_so_for_subproc = worker_so.clone();
    dlopen_worker(&worker_so);
    let ray = Ray::connect(&RayConfig::local().code_search_path(vec![worker_so]))
        .expect("Ray::connect local");
    println!("Connected to Ray (local mode)");

    // 0. 跨 driver 与 worker `.so` 首个 actor 对撞校验：两份链接副本各自创建的第 1 个 actor
    //    共享同一全进程计数器，句柄 ID 绝不碰撞，错传 worker 句柄给 driver 方法必须报错且
    //    不改写 driver 状态。
    println!("\n--- 0. Cross-dylib first-actor handle isolation (driver vs worker .so) ---");
    let first_driver_actor = driverlocalcounter_actor_create(&ray, &ActorOptions::new(), 500)
        .expect("create first DriverLocalCounter in driver binary");
    let first_worker_counter = ray
        .actor_create(
            "__rayrust_actor_factory_counter",
            &[&serialize(&10i64).unwrap()],
            &ActorOptions::new(),
        )
        .expect("create first Counter in loaded worker .so");

    let wrong_call = driverlocalcounter_bump_sync(&ray, &first_worker_counter, 999)
        .expect("local mode packs callback error");
    let wrong_raw = wrong_call.get_raw_bytes().expect("raw error bytes");
    assert_local_pack_error("cross-dylib wrong handle", &wrong_raw, &["not registered"]);

    let driver_val = driverlocalcounter_current_sync(&ray, &first_driver_actor)
        .expect("driver current")
        .get_timeout(GET_TIMEOUT_MS)
        .expect("get driver current");
    assert_eq!(driver_val, 500, "driver actor state must remain untouched");
    let worker_val: i64 = ray
        .actor_call(
            first_worker_counter.id(),
            "__rayrust_actor_factory_counter::get",
            &[],
            &[],
        )
        .expect("worker counter get")
        .cast::<i64>()
        .get_timeout(GET_TIMEOUT_MS)
        .expect("get worker counter");
    assert_eq!(worker_val, 10, "worker actor state must remain untouched");
    println!("  first driver_val={driver_val}, first worker_val={worker_val} (isolated across dylibs)");

    // 0b. 跨动态库重入上下文传播校验：host actor 持锁调用 worker `.so` 异步 actor，后者在
    //     `spawn_in_actor_context` 子任务中经 `ray_actor_call` 回调回 host actor，必须立刻
    //     识别为重入错误而不死锁。
    let worker_async_for_reenter = ray
        .actor_create(
            ASYNC_FACTORY,
            &[&serialize(&1i64).unwrap()],
            &ActorOptions::new().max_concurrency(2),
        )
        .expect("create worker AsyncActor for cross-dylib reentrancy test");
    let reenter_msg = driverlocalcounter_call_worker_spawn_back_sync(
        &ray,
        &first_driver_actor,
        worker_async_for_reenter.id().to_vec(),
        first_driver_actor.id().to_vec(),
    )
    .expect("submit cross-dylib reentrancy check")
    .get_timeout(GET_TIMEOUT_MS)
    .expect("get cross-dylib reentrancy check");
    assert!(
        reenter_msg.contains("not reentrant"),
        "expected cross-dylib callback via spawn_in_actor_context to report not reentrant, got {reenter_msg:?}"
    );
    println!("  cross-dylib host->worker->spawn_in_actor_context->host -> rejected as not reentrant");

    // 0c. 跨动态库构造函数执行器标记传播校验（子进程隔离 + 父进程 10s 硬超时强杀）：
    //     在 current_thread Tokio 上创建 worker `.so` 中的 `CtorContendedCallerActor`，
    //     其构造函数经 C ABI 同步调用正持有写锁的 peer `CtorContendedPeerActor::get`，
    //     必须立即识别执行器上下文快速失败而不阻塞驱动线程。
    {
        let exe = std::env::current_exe().expect("current example binary path");
        let mut child = std::process::Command::new(exe)
            .arg("local")
            .env("RAY_WORKER_SO", &worker_so_for_subproc)
            .env("RAYRUST_CTOR_CONTEND_SUBPROC", "1")
            .spawn()
            .expect("spawn cross-dylib ctor contention regression subprocess");
        let deadline = std::time::Instant::now() + Duration::from_secs(10);
        loop {
            if let Some(status) = child.try_wait().expect("try_wait ctor contend subproc") {
                assert!(
                    status.success(),
                    "cross-dylib ctor contention subprocess failed with {status}"
                );
                break;
            }
            if std::time::Instant::now() >= deadline {
                let _ = child.kill();
                let _ = child.wait();
                panic!(
                    "cross-dylib ctor contention subprocess timed out after 10s (deadlock)"
                );
            }
            std::thread::sleep(Duration::from_millis(20));
        }
        println!("  cross-dylib current_thread actor_create -> worker .so ctor contended call -> failed fast without blocking executor");
    }

    // 1. ConcurrentReaderActor: 多线程并发 &self 读取与独占 &mut self 写入
    println!("\n--- 1. ConcurrentReaderActor (local, multi-threaded) ---");
    let start_10 = serialize(&10i64).unwrap();
    let reader_actor = ray
        .actor_create(
            CONC_READER_FACTORY,
            &[&start_10],
            &ActorOptions::new().max_concurrency(4),
        )
        .expect("create local ConcurrentReaderActor");

    let sleep_80 = serialize(&80u64).unwrap();
    let reader_peak = std::thread::scope(|s| {
        let mut handles = Vec::with_capacity(4);
        for _ in 0..4 {
            let r = &ray;
            let h = &reader_actor;
            let arg = &sleep_80;
            handles.push(s.spawn(move || {
                r.actor_call(h.id(), CONC_READER_READ, &[arg], &[])
                    .expect("local read_delayed")
                    .cast::<(i64, i64)>()
                    .get_timeout(GET_TIMEOUT_MS)
                    .expect("get local read_delayed")
            }));
        }
        let mut max_peak = 0i64;
        for h in handles {
            let (val, peak) = h.join().expect("reader thread join");
            assert_eq!(val, 10);
            max_peak = max_peak.max(peak);
        }
        max_peak
    });
    assert!(
        reader_peak >= 2,
        "expected local ConcurrentReaderActor peak_in_flight >= 2, got {reader_peak}"
    );
    println!("  local concurrent reads peak_in_flight={reader_peak}");

    let one = serialize(&1i64).unwrap();
    let sleep_15 = serialize(&15u64).unwrap();
    std::thread::scope(|s| {
        for i in 0..8 {
            let r = &ray;
            let h = &reader_actor;
            let one_ref = &one;
            let sleep_ref = &sleep_15;
            s.spawn(move || {
                if i % 2 == 0 {
                    let _ = r
                        .actor_call(h.id(), CONC_READER_WRITE, &[one_ref, sleep_ref], &[])
                        .expect("local write_delayed")
                        .cast::<i64>()
                        .get_timeout(GET_TIMEOUT_MS)
                        .expect("get local write_delayed");
                } else {
                    let _ = r
                        .actor_call(h.id(), CONC_READER_READ, &[sleep_ref], &[])
                        .expect("local mixed read_delayed")
                        .cast::<(i64, i64)>()
                        .get_timeout(GET_TIMEOUT_MS)
                        .expect("get local mixed read_delayed");
                }
            });
        }
    });
    let final_reader_val: i64 = ray
        .actor_call(reader_actor.id(), CONC_READER_GET, &[], &[])
        .expect("local get")
        .cast::<i64>()
        .get_timeout(GET_TIMEOUT_MS)
        .expect("get local reader val");
    assert_eq!(final_reader_val, 14);
    println!("  local mixed read/write final value={final_reader_val}");

    // 2. AsyncActor: async new, async &mut/&self, sync method, panic recovery, exit no-op
    println!("\n--- 2. AsyncActor (local) ---");
    let async_actor = ray
        .actor_create(ASYNC_FACTORY, &[&start_10], &ActorOptions::new())
        .expect("create local AsyncActor");

    let five = serialize(&5i64).unwrap();
    let delay_20 = serialize(&20u64).unwrap();
    let added: i64 = ray
        .actor_call(async_actor.id(), ASYNC_ADD, &[&five, &delay_20], &[])
        .expect("local add_delayed")
        .cast::<i64>()
        .get_timeout(GET_TIMEOUT_MS)
        .expect("get local add_delayed");
    assert_eq!(added, 15);

    let got_async: i64 = ray
        .actor_call(async_actor.id(), ASYNC_GET, &[&delay_20], &[])
        .expect("local get_delayed")
        .cast::<i64>()
        .get_timeout(GET_TIMEOUT_MS)
        .expect("get local get_delayed");
    assert_eq!(got_async, 15);

    let got_sync: i64 = ray
        .actor_call(async_actor.id(), ASYNC_GET_SYNC, &[], &[])
        .expect("local get_sync")
        .cast::<i64>()
        .get_timeout(GET_TIMEOUT_MS)
        .expect("get local get_sync");
    assert_eq!(got_sync, 15);

    std::thread::scope(|s| {
        for _ in 0..4 {
            let r = &ray;
            let h = &async_actor;
            let one_ref = &one;
            let delay_ref = &sleep_15;
            s.spawn(move || {
                let _ = r
                    .actor_call(h.id(), ASYNC_ADD, &[one_ref, delay_ref], &[])
                    .expect("local concurrent add_delayed")
                    .cast::<i64>()
                    .get_timeout(GET_TIMEOUT_MS)
                    .expect("get local concurrent add_delayed");
            });
        }
    });
    let after_adds: i64 = ray
        .actor_call(async_actor.id(), ASYNC_GET_SYNC, &[], &[])
        .expect("local get_sync after adds")
        .cast::<i64>()
        .get_timeout(GET_TIMEOUT_MS)
        .expect("get local get_sync after adds");
    assert_eq!(after_adds, 19);

    let panic_msg = serialize(&"local-async-actor-panic".to_string()).unwrap();
    let panic_raw = ray
        .actor_call(async_actor.id(), ASYNC_PANIC, &[&panic_msg], &[])
        .expect("submit local panic_async")
        .get_raw_bytes()
        .expect("raw bytes for local panic_async");
    assert_local_pack_error(
        "local async actor panic_async",
        &panic_raw,
        &["local-async-actor-panic"],
    );

    let three = serialize(&3i64).unwrap();
    let delay_10 = serialize(&10u64).unwrap();
    let recovered: i64 = ray
        .actor_call(async_actor.id(), ASYNC_ADD, &[&three, &delay_10], &[])
        .expect("local add_delayed after panic")
        .cast::<i64>()
        .get_timeout(GET_TIMEOUT_MS)
        .expect("get local add_delayed after panic");
    assert_eq!(recovered, 22);

    ray.actor_call(async_actor.id(), ASYNC_EXIT, &[], &[])
        .expect("local exit_async")
        .cast::<()>()
        .get_timeout(GET_TIMEOUT_MS)
        .expect("local exit_async should be a no-op");
    let still_alive: i64 = ray
        .actor_call(async_actor.id(), ASYNC_GET_SYNC, &[], &[])
        .expect("local get_sync after exit_async")
        .cast::<i64>()
        .get_timeout(GET_TIMEOUT_MS)
        .expect("get local get_sync after exit_async");
    assert_eq!(still_alive, 22);
    println!("  local async actor recovered and stayed alive: value={still_alive}");

    // 3. ConcurrentAsyncActor: 多线程并发 async &self 读取与独占 async &mut self 写入
    println!("\n--- 3. ConcurrentAsyncActor (local, multi-threaded) ---");
    let start_100 = serialize(&100i64).unwrap();
    let conc_async_actor = ray
        .actor_create(
            CONC_ASYNC_FACTORY,
            &[&start_100],
            &ActorOptions::new().max_concurrency(4),
        )
        .expect("create local ConcurrentAsyncActor");

    let async_peak = std::thread::scope(|s| {
        let mut handles = Vec::with_capacity(4);
        for _ in 0..4 {
            let r = &ray;
            let h = &conc_async_actor;
            let delay_ref = &sleep_80;
            handles.push(s.spawn(move || {
                r.actor_call(h.id(), CONC_ASYNC_READ, &[delay_ref], &[])
                    .expect("local async read_delayed")
                    .cast::<(i64, i64)>()
                    .get_timeout(GET_TIMEOUT_MS)
                    .expect("get local async read_delayed")
            }));
        }
        let mut max_peak = 0i64;
        for h in handles {
            let (val, peak) = h.join().expect("async reader thread join");
            assert_eq!(val, 100);
            max_peak = max_peak.max(peak);
        }
        max_peak
    });
    assert!(
        async_peak >= 2,
        "expected local ConcurrentAsyncActor peak_in_flight >= 2, got {async_peak}"
    );
    println!("  local concurrent async reads peak_in_flight={async_peak}");

    let ten = serialize(&10i64).unwrap();
    std::thread::scope(|s| {
        for i in 0..8 {
            let r = &ray;
            let h = &conc_async_actor;
            let ten_ref = &ten;
            let delay_ref = &sleep_15;
            s.spawn(move || {
                if i % 2 == 0 {
                    let _ = r
                        .actor_call(h.id(), CONC_ASYNC_WRITE, &[ten_ref, delay_ref], &[])
                        .expect("local async write_delayed")
                        .cast::<i64>()
                        .get_timeout(GET_TIMEOUT_MS)
                        .expect("get local async write_delayed");
                } else {
                    let _ = r
                        .actor_call(h.id(), CONC_ASYNC_READ, &[delay_ref], &[])
                        .expect("local mixed async read_delayed")
                        .cast::<(i64, i64)>()
                        .get_timeout(GET_TIMEOUT_MS)
                        .expect("get local mixed async read_delayed");
                }
            });
        }
    });
    let snapshot: i64 = ray
        .actor_call(conc_async_actor.id(), CONC_ASYNC_SNAPSHOT, &[], &[])
        .expect("local snapshot")
        .cast::<i64>()
        .get_timeout(GET_TIMEOUT_MS)
        .expect("get local snapshot");
    assert_eq!(snapshot, 140);
    println!("  local mixed async read/write snapshot={snapshot}");

    drop(ray);
}

struct DriverLocalCounter {
    value: i64,
}

#[rayrust::actor]
impl DriverLocalCounter {
    fn new(start: i64) -> Self {
        Self { value: start }
    }

    fn bump(&mut self, delta: i64) -> i64 {
        self.value += delta;
        self.value
    }

    fn current(&self) -> i64 {
        self.value
    }

    /// 持锁调用 worker `.so` 的异步 actor，后者在 `spawn_in_actor_context` 子任务中回调回本
    /// actor 的 `current` 方法；通过跨 dylib 共享的进程上下文表识别重入而不死锁。
    fn call_worker_spawn_back(&mut self, worker_actor_id: Vec<u8>, self_actor_id: Vec<u8>) -> String {
        let arg0 = serialize(&self_actor_id).expect("serialize self_actor_id");
        let arg1 = serialize(&"__rayrust_actor_factory_driverlocalcounter::current".to_string())
            .expect("serialize method_name");
        let method_c = std::ffi::CString::new(
            "__rayrust_actor_factory_asyncactor::spawn_callback_to_actor",
        )
        .expect("valid method name");
        let args = [
            rayrust::sys::RayBytes {
                data: arg0.as_ptr() as *const std::os::raw::c_char,
                len: arg0.len(),
            },
            rayrust::sys::RayBytes {
                data: arg1.as_ptr() as *const std::os::raw::c_char,
                len: arg1.len(),
            },
        ];
        let mut obj_bytes = unsafe {
            rayrust::sys::ray_actor_call(
                worker_actor_id.as_ptr() as *const std::os::raw::c_char,
                worker_actor_id.len(),
                method_c.as_ptr(),
                args.as_ptr(),
                args.len(),
                std::ptr::null(),
                0,
            )
        };
        assert!(
            !obj_bytes.data.is_null() && obj_bytes.len > 0,
            "worker spawn_callback_to_actor call failed"
        );
        let obj_id = unsafe {
            std::slice::from_raw_parts(obj_bytes.data as *const u8, obj_bytes.len).to_vec()
        };
        unsafe {
            rayrust::sys::ray_free_bytes(&mut obj_bytes);
        }
        let mut payload = unsafe {
            rayrust::sys::ray_get(
                obj_id.as_ptr() as *const std::os::raw::c_char,
                obj_id.len(),
                10_000,
            )
        };
        assert!(
            !payload.data.is_null() && payload.len > 0,
            "worker spawn_callback_to_actor ray_get failed"
        );
        let bytes = unsafe {
            std::slice::from_raw_parts(payload.data as *const u8, payload.len).to_vec()
        };
        unsafe {
            rayrust::sys::ray_free_bytes(&mut payload);
        }
        rayrust::deserialize::<String>(&bytes).expect("deserialize cross-dylib error text")
    }
}

fn main() {
    let arg_local = std::env::args().nth(1).as_deref() == Some("local");
    let env_local = std::env::var("RAY_LOCAL").ok().as_deref() == Some("1");
    let is_local = arg_local || env_local;
    let worker_so = resolve_worker_so();

    println!(
        "=== Actor Concurrent & Async Test ({}) ===",
        if is_local { "local" } else { "cluster" }
    );
    if is_local {
        run_local(worker_so);
    } else {
        let rt = tokio::runtime::Runtime::new().expect("create tokio runtime for cluster mode");
        rt.block_on(run_cluster(worker_so));
    }
    println!("\nAll actor concurrent & async checks passed");
}
