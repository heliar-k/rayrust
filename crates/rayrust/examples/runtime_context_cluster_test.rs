//! 集群模式示例：`RuntimeContext` 在驱动进程、普通任务（同步与 `async fn`）、命名/匿名/并发/
//! 可重启 actor、Placement Group 绑定、任务取消协作检测以及派生线程边界上的行为。
//!
//! 用法：
//! ```text
//! ray start --head --num-cpus=4
//! RAY_ADDRESS=127.0.0.1:6379 RAY_WORKER_SO=target/debug/librayrust_worker.so \
//!   cargo run -p rayrust --example runtime_context_cluster_test
//! ray stop --force
//! ```

use std::time::{Duration, Instant};

use rayrust::prelude::*;

const TIMEOUT_MS: i32 = 20_000;
const COUNTER_FACTORY: &str = "__rayrust_actor_factory_counter";
const CONTEXT_ACTOR_FACTORY: &str = "__rayrust_actor_factory_contextactor";
const ANON_ACTOR_FACTORY: &str = "__rayrust_actor_factory_anonymouscontextactor";
const CONCURRENT_ACTOR_FACTORY: &str = "__rayrust_actor_factory_concurrentcontextactor";
const RESTARTABLE_ACTOR_FACTORY: &str = "__rayrust_actor_factory_restartablecontextactor";
const PG_STRATEGY_STRICT_PACK: i32 = 2;
const RESTART_POLL_TIMES: usize = 15;
const RESTART_POLL_INTERVAL_MS: u64 = 200;

/// 与 worker .so 的 `WorkerContextSnapshot` 同一字段集。
#[derive(serde::Deserialize, Debug)]
struct WorkerContextSnapshot {
    job_id: String,
    worker_id: String,
    task_id: Option<String>,
    task_id_again: Option<String>,
    task_name: Option<String>,
    actor_id: Option<String>,
    actor_name: Option<String>,
    placement_group_id: Option<String>,
    namespace: String,
    restarted: bool,
    capture_children: bool,
    canceled: Result<bool, String>,
    spawned: SpawnedContext,
    tokio_spawned: SpawnedContext,
}

#[derive(serde::Deserialize, Debug)]
struct SpawnedContext {
    job_id: String,
    worker_id: String,
    actor_id: Option<String>,
    actor_name: Option<String>,
    namespace: String,
    task_id: Option<String>,
    task_name: Option<String>,
    canceled: Result<bool, String>,
}

/// 与 worker .so 的 `CtorContext` 同一字段集。
#[derive(serde::Deserialize, Debug)]
struct CtorContext {
    actor_id: Option<String>,
    task_id: Option<String>,
    task_name: Option<String>,
}

fn hex_of(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{:02x}", b)).collect()
}

fn is_lower_hex(s: &str, expected_len: usize) -> bool {
    s.len() == expected_len && s.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
}

fn call_snapshot(ray: &Ray, func: &str) -> Result<WorkerContextSnapshot, String> {
    ray.task_call(func, &[], &[], &TaskOptions::new())
        .expect("submit snapshot task")
        .cast::<Result<WorkerContextSnapshot, String>>()
        .get_timeout(TIMEOUT_MS)
        .expect("read snapshot task")
}

/// 普通任务快照里与 driver 对照的共性断言。
fn check_task_snapshot(snapshot: &WorkerContextSnapshot, driver: &DriverFacts, label: &str) {
    assert_eq!(snapshot.job_id, driver.job_id, "{label}: job id differs from driver");
    assert_ne!(snapshot.worker_id, driver.worker_id, "{label}: worker id equals driver's");
    assert!(is_lower_hex(&snapshot.worker_id, 56), "{label}: worker id format");
    let task_id = snapshot.task_id.clone().expect("{label}: task id is None in a worker task");
    assert!(is_lower_hex(&task_id, 48), "{label}: task id format");
    assert_eq!(snapshot.task_id_again.as_deref(), Some(task_id.as_str()), "{label}: task id changed between two reads");
    assert!(snapshot.task_name.is_some(), "{label}: task name is None in a worker task");
    assert_eq!(snapshot.actor_id, None, "{label}: actor id in a plain task");
    assert_eq!(snapshot.actor_name, None, "{label}: actor name in a plain task");
    assert_eq!(snapshot.namespace, driver.namespace, "{label}: namespace differs from driver");
    assert!(!snapshot.restarted, "{label}: plain task reports restarted");
    assert!(!snapshot.capture_children, "{label}: capture flag outside a placement group");
    assert_eq!(snapshot.canceled, Ok(false), "{label}: is_canceled in a fresh task");
    assert_eq!(snapshot.placement_group_id, None, "{label}: pg id outside a placement group");
    check_spawned_threads(snapshot, label);
}

/// 派生线程边界：进程级字段一致，线程级字段为 `None`，`is_canceled` 为错误。
fn check_spawned_threads(snapshot: &WorkerContextSnapshot, label: &str) {
    for (thread, spawned) in [
        ("std::thread", &snapshot.spawned),
        ("tokio", &snapshot.tokio_spawned),
    ] {
        assert_eq!(spawned.task_id, None, "{label}: {thread} task id");
        assert_eq!(spawned.task_name, None, "{label}: {thread} task name");
        assert_eq!(spawned.job_id, snapshot.job_id, "{label}: {thread} job id");
        assert_eq!(spawned.worker_id, snapshot.worker_id, "{label}: {thread} worker id");
        assert_eq!(spawned.actor_id, snapshot.actor_id, "{label}: {thread} actor id");
        assert_eq!(spawned.actor_name, snapshot.actor_name, "{label}: {thread} actor name");
        assert_eq!(spawned.namespace, snapshot.namespace, "{label}: {thread} namespace");
        match &spawned.canceled {
            Err(msg) => assert!(msg.contains("Ray runtime error"), "{label}: {thread} is_canceled: {msg}"),
            Ok(v) => panic!("{label}: {thread} is_canceled returned Ok({v})"),
        }
    }
}

fn wait_for_cancellation_start(ray: &Ray, counter: &ActorHandle) {
    let method = format!("{COUNTER_FACTORY}::get");
    let deadline = Instant::now() + Duration::from_millis(TIMEOUT_MS as u64);
    loop {
        let started = ray
            .actor_call(counter.id(), &method, &[], &[])
            .expect("submit cancellation start check")
            .cast::<i64>()
            .get_timeout(TIMEOUT_MS)
            .expect("read cancellation counter");
        match started {
            1 => return,
            0 => assert!(Instant::now() < deadline, "cancellation task did not start"),
            other => panic!("unexpected cancellation counter: {other}"),
        }
        std::thread::sleep(Duration::from_millis(20));
    }
}

fn check_shutdown_queries(ray: Ray, namespace: &str) {
    let ctx = get_runtime_context();
    std::thread::scope(|scope| {
        let (ready_tx, ready_rx) = std::sync::mpsc::channel();
        let reader = scope.spawn(move || {
            assert_eq!(ctx.namespace().expect("namespace before shutdown"), namespace);
            assert!(!ctx.was_current_actor_restarted().expect("restart flag before shutdown"));
            ready_tx.send(()).expect("notify shutdown thread");
            let deadline = Instant::now() + Duration::from_millis(TIMEOUT_MS as u64);
            let (mut namespace_closed, mut restart_closed) = (false, false);
            while !namespace_closed || !restart_closed {
                match ctx.namespace() {
                    Ok(value) => assert_eq!(value, namespace),
                    Err(RayError::Runtime(_)) => namespace_closed = true,
                    Err(err) => panic!("namespace during shutdown: {err}"),
                }
                match ctx.was_current_actor_restarted() {
                    Ok(restarted) => assert!(!restarted),
                    Err(RayError::Runtime(_)) => restart_closed = true,
                    Err(err) => panic!("restart flag during shutdown: {err}"),
                }
                assert!(Instant::now() < deadline, "queries still accepted during shutdown");
            }
        });
        ready_rx.recv().expect("start concurrent queries");
        drop(ray);
        reader.join().expect("shutdown query thread");
    });
}

struct DriverFacts {
    job_id: String,
    worker_id: String,
    namespace: String,
}

fn main() {
    let address = std::env::var("RAY_ADDRESS").expect("RAY_ADDRESS must be set to host:port");
    let worker_so = std::env::var("RAY_WORKER_SO").expect("RAY_WORKER_SO must point at librayrust_worker.so");
    let config = RayConfig::new(&address)
        .code_search_path(vec![worker_so])
        .namespace("ctx-cluster-ns");
    let ray = Ray::connect(&config).expect("Ray::connect");

    println!("=== RuntimeContext cluster test ===");

    // 1. 驱动进程
    println!("\n--- 1. driver ---");
    let ctx = ray.runtime_context();
    let driver = DriverFacts {
        job_id: ctx.get_job_id().expect("driver job id"),
        worker_id: ctx.get_worker_id().expect("driver worker id"),
        namespace: ctx.namespace().expect("driver namespace"),
    };
    assert!(is_lower_hex(&driver.job_id, 8), "driver job id format: {}", driver.job_id);
    assert!(is_lower_hex(&driver.worker_id, 56), "driver worker id format");
    assert_eq!(driver.namespace, "ctx-cluster-ns");
    assert_eq!(ctx.get_task_id().expect("driver task id"), None);
    assert_eq!(ctx.get_task_name().expect("driver task name"), None);
    assert_eq!(ctx.get_actor_id().expect("driver actor id"), None);
    assert_eq!(ctx.get_actor_name().expect("driver actor name"), None);
    assert_eq!(ctx.get_placement_group_id().expect("driver pg id"), None);
    assert!(!ctx.was_current_actor_restarted().expect("driver restarted"));
    assert!(!ctx.should_capture_child_tasks_in_placement_group().expect("driver capture flag"));
    match ctx.is_canceled() {
        Err(RayError::Runtime(msg)) => println!("  driver is_canceled -> Runtime({msg})"),
        other => panic!("driver is_canceled returned {other:?}"),
    }
    println!("  job_id={} worker_id={} namespace={}", driver.job_id, driver.worker_id, driver.namespace);

    // 2. 普通同步任务
    println!("\n--- 2. sync task ---");
    let sync_snapshot = call_snapshot(&ray, "runtime_context_snapshot").expect("sync snapshot");
    check_task_snapshot(&sync_snapshot, &driver, "sync task");
    assert_eq!(sync_snapshot.task_name.as_deref(), Some("runtime_context_snapshot"));
    println!("  task_id={} task_name={:?}", sync_snapshot.task_id.unwrap(), sync_snapshot.task_name.unwrap());

    // 3. async fn 任务，跨 .await
    println!("\n--- 3. async task ---");
    let async_snapshot = call_snapshot(&ray, "runtime_context_async_snapshot").expect("async snapshot");
    check_task_snapshot(&async_snapshot, &driver, "async task");
    assert_eq!(async_snapshot.task_name.as_deref(), Some("runtime_context_async_snapshot"));
    println!("  task_id={} task_name={:?}", async_snapshot.task_id.unwrap(), async_snapshot.task_name.unwrap());

    // 4. 自定义任务名
    println!("\n--- 4. named task ---");
    let named: Option<String> = ray
        .task_call("runtime_context_named_task", &[], &[], &TaskOptions::new().name("ctx-custom-name"))
        .expect("submit named task")
        .cast::<Result<Option<String>, String>>()
        .get_timeout(TIMEOUT_MS)
        .expect("read named task")
        .expect("named task failed");
    assert_eq!(named.as_deref(), Some("ctx-custom-name"));
    println!("  task_name={named:?}");

    // 5. 命名 actor：构造函数与方法
    println!("\n--- 5. named actor ---");
    let actor_name = "ctx-named-actor";
    let actor = ray
        .actor_create(CONTEXT_ACTOR_FACTORY, &[], &ActorOptions::new().name(actor_name))
        .expect("create ContextActor");
    let actor_id_hex = hex_of(actor.id());
    let ctor: CtorContext = ray
        .actor_call(actor.id(), &format!("{CONTEXT_ACTOR_FACTORY}::ctor_context"), &[], &[])
        .expect("submit ctor_context")
        .cast::<Result<CtorContext, String>>()
        .get_timeout(TIMEOUT_MS)
        .expect("read ctor_context")
        .expect("ctor_context failed");
    assert_eq!(ctor.actor_id.as_deref(), Some(actor_id_hex.as_str()), "ctor actor id vs handle id");
    assert!(ctor.task_id.is_some(), "ctor task id");
    // actor 创建任务的名字是 `<actor_name>:<factory>`（命名 actor），匿名 actor 则只有 factory。
    assert!(
        ctor.task_name
            .as_deref()
            .is_some_and(|n| n.ends_with(CONTEXT_ACTOR_FACTORY)),
        "ctor task name: {:?}",
        ctor.task_name
    );
    println!("  ctor: actor_id={} task_id={:?}", actor_id_hex, ctor.task_id);

    let method_name = format!("{CONTEXT_ACTOR_FACTORY}::snapshot");
    let actor_snapshot = ray
        .actor_call(actor.id(), &method_name, &[], &[])
        .expect("submit actor snapshot")
        .cast::<Result<WorkerContextSnapshot, String>>()
        .get_timeout(TIMEOUT_MS)
        .expect("read actor snapshot")
        .expect("actor snapshot failed");
    assert_eq!(actor_snapshot.job_id, driver.job_id, "actor job id");
    assert_eq!(actor_snapshot.actor_id.as_deref(), Some(actor_id_hex.as_str()), "actor id vs handle id");
    assert_eq!(actor_snapshot.actor_name.as_deref(), Some(actor_name), "named actor name");
    assert_eq!(actor_snapshot.namespace, driver.namespace, "actor namespace");
    assert!(!actor_snapshot.restarted, "fresh actor restarted");
    assert_eq!(actor_snapshot.canceled, Ok(false), "actor method is_canceled before cancel");
    let method_task_id = actor_snapshot.task_id.clone().expect("actor method task id");
    assert!(is_lower_hex(&method_task_id, 48), "actor method task id format");
    assert_ne!(ctor.task_id.as_deref(), Some(method_task_id.as_str()), "ctor and method share a task id");
    assert_eq!(actor_snapshot.task_name.as_deref(), Some(method_name.as_str()), "actor method task name");
    check_spawned_threads(&actor_snapshot, "named actor");
    println!("  actor_name={actor_name:?} method task_id={method_task_id}");

    let async_snapshot = ray
        .actor_call(actor.id(), &format!("{CONTEXT_ACTOR_FACTORY}::snapshot_async"), &[], &[])
        .expect("submit actor async snapshot")
        .cast::<Result<WorkerContextSnapshot, String>>()
        .get_timeout(TIMEOUT_MS)
        .expect("read actor async snapshot")
        .expect("actor async snapshot failed");
    assert_eq!(async_snapshot.actor_id.as_deref(), Some(actor_id_hex.as_str()), "async actor id");
    let async_task_id = async_snapshot.task_id.clone().expect("async actor method task id");
    assert_ne!(async_task_id, method_task_id, "two method calls share a task id");
    assert!(
        async_snapshot.task_name.as_deref().is_some_and(|n| n.ends_with("::snapshot_async")),
        "async actor method task name: {:?}",
        async_snapshot.task_name
    );
    check_spawned_threads(&async_snapshot, "named actor async");
    println!("  async method task_id={async_task_id}");

    // 6. 匿名 actor：Some("")
    println!("\n--- 6. anonymous actor ---");
    let anon = ray
        .actor_create(ANON_ACTOR_FACTORY, &[], &ActorOptions::new())
        .expect("create AnonymousContextActor");
    let anon_name: Option<String> = ray
        .actor_call(anon.id(), &format!("{ANON_ACTOR_FACTORY}::actor_name"), &[], &[])
        .expect("submit actor_name")
        .cast::<Result<Option<String>, String>>()
        .get_timeout(TIMEOUT_MS)
        .expect("read actor_name")
        .expect("actor_name failed");
    assert_eq!(anon_name.as_deref(), Some(""), "anonymous actor name must be Some(\"\")");
    println!("  actor_name={anon_name:?}");

    // 7. 并发 actor
    println!("\n--- 7. concurrent actor ---");
    let concurrent = ray
        .actor_create(CONCURRENT_ACTOR_FACTORY, &[], &ActorOptions::new().max_concurrency(4))
        .expect("create ConcurrentContextActor");
    let concurrent_snapshot = ray
        .actor_call(concurrent.id(), &format!("{CONCURRENT_ACTOR_FACTORY}::snapshot"), &[], &[])
        .expect("submit concurrent snapshot")
        .cast::<Result<WorkerContextSnapshot, String>>()
        .get_timeout(TIMEOUT_MS)
        .expect("read concurrent snapshot")
        .expect("concurrent snapshot failed");
    assert_eq!(concurrent_snapshot.actor_id.as_deref(), Some(hex_of(concurrent.id()).as_str()));
    assert!(concurrent_snapshot.task_id.is_some());
    assert_eq!(concurrent_snapshot.actor_name.as_deref(), Some(""), "unnamed concurrent actor");
    check_spawned_threads(&concurrent_snapshot, "concurrent actor");
    println!("  task_id={:?}", concurrent_snapshot.task_id.unwrap());

    // 8. Placement Group 绑定
    println!("\n--- 8. placement group ---");
    let pg_name = format!("ctx_pg_{}", std::process::id());
    let pg_id = ray
        .placement_group_create(&pg_name, r#"[{"CPU":1},{"CPU":1}]"#, PG_STRATEGY_STRICT_PACK)
        .expect("placement_group_create");
    assert!(ray.placement_group_wait_ready(&pg_id, 10).expect("wait_ready"), "pg not ready");
    let pg_hex = hex_of(&pg_id);
    let pg_snapshot = ray
        .task_call("runtime_context_snapshot", &[], &[], &TaskOptions::new().placement_group(pg_id.clone(), 0))
        .expect("submit pg-bound task")
        .cast::<Result<WorkerContextSnapshot, String>>()
        .get_timeout(TIMEOUT_MS)
        .expect("read pg-bound task")
        .expect("pg-bound snapshot failed");
    assert_eq!(pg_snapshot.placement_group_id.as_deref(), Some(pg_hex.as_str()), "pg id in bound task");
    // `capture_child_tasks` 是 actor 专属选项（Python 的 `placement_group_capture_child_tasks`
    // 只在 `actor_options` 里），普通任务构建时恒为 false。
    assert!(!pg_snapshot.capture_children, "capture flag must be false in a pg-bound task");
    check_spawned_threads(&pg_snapshot, "pg-bound task");
    let pg_actor = ray
        .actor_create(CONTEXT_ACTOR_FACTORY, &[], &ActorOptions::new().placement_group(pg_id.clone(), 1))
        .expect("create pg-bound actor");
    let pg_actor_snapshot = ray
        .actor_call(pg_actor.id(), &method_name, &[], &[])
        .expect("submit pg actor snapshot")
        .cast::<Result<WorkerContextSnapshot, String>>()
        .get_timeout(TIMEOUT_MS)
        .expect("read pg actor snapshot")
        .expect("pg actor snapshot failed");
    assert_eq!(
        pg_actor_snapshot.placement_group_id.as_deref(),
        Some(pg_hex.as_str()),
        "pg id in bound actor"
    );
    // C++ SDK 的 `ActorCreationOptions` 没有 `capture_child_tasks` 字段（Python 的
    // `placement_group_capture_child_tasks` 是 Python 层选项），经 C++ SDK 创建的 actor
    // 的 task spec 里该 protobuf 字段恒为默认值 false，所以这里读到的是 false。
    assert!(
        !pg_actor_snapshot.capture_children,
        "capture flag must be false for an actor created through the C++ SDK"
    );
    check_spawned_threads(&pg_actor_snapshot, "pg-bound actor");
    println!("  pg_id={pg_hex} task and actor both bound, capture_children=false (C++ SDK sets no capture flag)");
    ray.kill_actor(&pg_actor, true).expect("kill pg actor");
    ray.placement_group_remove(&pg_id).expect("remove pg");

    // 9. 任务取消协作检测
    println!("\n--- 9. cancellation ---");
    let counter = ray
        .actor_create(COUNTER_FACTORY, &[&serialize(&0i64).expect("serialize zero")], &ActorOptions::new())
        .expect("create cancellation counter");
    let serialized_counter = serialize(&counter.serialize().expect("serialize counter handle"))
        .expect("encode counter handle argument");
    let max_polls = serialize(&1000u32).expect("serialize max_polls");
    let pending = ray
        .task_call("wait_for_cancellation", &[&serialized_counter, &max_polls], &[], &TaskOptions::new())
        .expect("submit wait_for_cancellation");
    wait_for_cancellation_start(&ray, &counter);
    ray.cancel(pending.id(), false, false).expect("cancel wait_for_cancellation");
    let observed = pending
        .cast::<Result<bool, String>>()
        .get_timeout(TIMEOUT_MS)
        .expect("read wait_for_cancellation");
    match observed {
        Ok(true) => println!("  task observed is_canceled() == true"),
        Ok(false) => panic!("task never observed cancellation"),
        Err(msg) => panic!("wait_for_cancellation failed: {msg}"),
    }
    ray.kill_actor(&counter, true).expect("kill cancellation counter");

    // 10. 可重启 actor：重启后 was_current_actor_restarted() 为 true
    println!("\n--- 10. restarted actor ---");
    let restartable = ray
        .actor_create(RESTARTABLE_ACTOR_FACTORY, &[], &ActorOptions::new().max_restarts(2))
        .expect("create RestartableContextActor");
    let restarted_method = format!("{RESTARTABLE_ACTOR_FACTORY}::restarted");
    let before: bool = ray
        .actor_call(restartable.id(), &restarted_method, &[], &[])
        .expect("submit restarted")
        .cast::<Result<bool, String>>()
        .get_timeout(TIMEOUT_MS)
        .expect("read restarted")
        .expect("restarted failed");
    assert!(!before, "fresh actor reports restarted");
    ray.kill_actor(&restartable, false).expect("kill_actor(no_restart = false)");
    let mut observed_restarted = false;
    for attempt in 0..RESTART_POLL_TIMES {
        if attempt > 0 {
            std::thread::sleep(std::time::Duration::from_millis(RESTART_POLL_INTERVAL_MS));
        }
        match ray
            .actor_call(restartable.id(), &restarted_method, &[], &[])
            .expect("submit restarted after kill")
            .cast::<Result<bool, String>>()
            .get_timeout(TIMEOUT_MS)
        {
            Ok(Ok(true)) => {
                println!("  poll {attempt}: restarted() -> true");
                observed_restarted = true;
                break;
            }
            Ok(Ok(false)) => println!("  poll {attempt}: restarted() -> false (old instance)"),
            Ok(Err(msg)) => println!("  poll {attempt}: {msg}"),
            Err(err) => println!("  poll {attempt}: {err}"),
        }
    }
    assert!(observed_restarted, "restarted actor never reported was_current_actor_restarted() == true");

    ray.kill_actor(&restartable, true).expect("kill restartable");
    ray.kill_actor(&concurrent, true).expect("kill concurrent");
    ray.kill_actor(&anon, true).expect("kill anon");
    ray.kill_actor(&actor, true).expect("kill actor");
    check_shutdown_queries(ray, &driver.namespace);
    println!("\nPASS: runtime_context_cluster_test all checks passed");
}
