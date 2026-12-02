//! Example: `ActorPool` 端到端测试（支持本地模式与集群模式）。
//!
//! 一次运行只跑一种模式：
//! ```text
//! ./target/release/examples/actor_pool_test
//! ./target/release/examples/actor_pool_test local
//! ```
//! 也可以通过 `RAY_LOCAL=1` 选择本地模式。
//! 集群模式环境变量：`RAY_ADDRESS`、`RAY_NODE_IP`（可选）、`RAY_WORKER_SO`。

use rayrust::prelude::*;

const COUNTER_FACTORY: &str = "__rayrust_actor_factory_counter";
const COUNTER_INCREMENT: &str = "__rayrust_actor_factory_counter::increment";
const COUNTER_GET: &str = "__rayrust_actor_factory_counter::get";

const SOUNDNESS_FACTORY: &str = "__rayrust_actor_factory_soundnessactor";
const SOUNDNESS_SLEEP_ADD: &str = "__rayrust_actor_factory_soundnessactor::sleep_and_add";
const SOUNDNESS_PANIC: &str = "__rayrust_actor_factory_soundnessactor::panic_method";
const SOUNDNESS_GET_VALUE: &str = "__rayrust_actor_factory_soundnessactor::get_value";

fn resolve_worker_so() -> String {
    let raw = std::env::var("RAY_WORKER_SO")
        .ok()
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| {
            concat!(
                env!("CARGO_MANIFEST_DIR"),
                "/../../target/release/librayrust_worker.so"
            )
            .to_string()
        });
    assert!(
        std::path::Path::new(&raw).exists(),
        "worker library not found at {raw}; run `cargo build --release -p rayrust-example-worker` first"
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

fn create_counters(ray: &Ray, starts: &[i64]) -> Vec<ActorHandle> {
    starts
        .iter()
        .map(|&start| {
            let arg = serialize(&start).expect("serialize start");
            ray.actor_create(COUNTER_FACTORY, &[&arg], &ActorOptions::new())
                .expect("create Counter")
        })
        .collect()
}

fn call_counter_increment(
    ray: &Ray,
    actor: &ActorHandle,
    delta: i64,
) -> Result<ObjectRef<i64>, RayError> {
    let arg = serialize(&delta)?;
    Ok(ray
        .actor_call(actor.id(), COUNTER_INCREMENT, &[&arg], &[])?
        .cast())
}

fn call_counter_get(ray: &Ray, actor: &ActorHandle) -> Result<ObjectRef<i64>, RayError> {
    Ok(ray.actor_call(actor.id(), COUNTER_GET, &[], &[])?.cast())
}

/// 在本地模式与集群模式中通用的 `Counter` 池测试：覆盖 `map*`、排队 `submit`、
/// `get_next`、`get_next_unordered`、`push` / `pop_idle` / `into_actors`。
async fn run_counter_pool_checks(ray: &Ray) -> Vec<ActorHandle> {
    println!("\n--- 1. Counter pool: map / map_unordered / map_async / map_unordered_async ---");
    let counters = create_counters(ray, &[0, 0, 0]);
    let mut pool: ActorPool<'_, i64> = ActorPool::new(ray, counters);
    assert_eq!(pool.len(), 3);

    let map_res = pool
        .map(vec![1i64; 9], |actor, delta| {
            call_counter_increment(ray, actor, delta)
        })
        .expect("pool.map");
    assert_eq!(map_res.len(), 9);
    println!("  map(9x +1 across 3 actors) -> {map_res:?}");

    let map_u_res = pool
        .map_unordered(vec![2i64; 6], |actor, delta| {
            call_counter_increment(ray, actor, delta)
        })
        .expect("pool.map_unordered");
    assert_eq!(map_u_res.len(), 6);
    println!("  map_unordered(6x +2) -> {map_u_res:?}");

    let map_a_res = pool
        .map_async(vec![3i64; 6], |actor, delta| {
            call_counter_increment(ray, actor, delta)
        })
        .await
        .expect("pool.map_async");
    assert_eq!(map_a_res.len(), 6);
    println!("  map_async(6x +3) -> {map_a_res:?}");

    let map_ua_res = pool
        .map_unordered_async(vec![4i64; 6], |actor, delta| {
            call_counter_increment(ray, actor, delta)
        })
        .await
        .expect("pool.map_unordered_async");
    assert_eq!(map_ua_res.len(), 6);
    println!("  map_unordered_async(6x +4) -> {map_ua_res:?}");

    // 校验 3 个计数器累加总和：9*1 + 6*2 + 6*3 + 6*4 = 63
    let totals = pool
        .map(0..3usize, |actor, _| call_counter_get(ray, actor))
        .expect("read counter totals");
    assert_eq!(totals.iter().sum::<i64>(), 63);
    println!("  counter totals = {totals:?} (sum = 63)");

    println!("\n--- 2. submit > actors + get_next (ordered) + get_next_unordered ---");
    // 先用已知起点的新 Counter 验证 get_next 的提交顺序
    let ordered_actors = create_counters(ray, &[100, 200, 300]);
    let mut ordered_pool: ActorPool<'_, i64> = ActorPool::new(ray, ordered_actors);
    for step in 1..=6i64 {
        ordered_pool
            .submit(move |actor| call_counter_increment(ray, actor, step))
            .expect("submit ordered increment");
    }
    assert_eq!(ordered_pool.in_flight_count(), 3);
    assert_eq!(ordered_pool.pending_count(), 3);

    let mut ordered_out = Vec::new();
    while ordered_pool.has_next() {
        ordered_out.push(ordered_pool.get_next(None).expect("get_next ordered"));
    }
    // FIFO 派发：前 3 个分别落在 100/200/300 -> 101, 202, 303；后 3 个依次落在 101/202/303 -> 105, 207, 309
    assert_eq!(ordered_out, vec![101, 202, 303, 105, 207, 309]);
    println!("  ordered submit+get_next -> {ordered_out:?}");

    for step in 1..=6i64 {
        ordered_pool
            .submit(move |actor| call_counter_increment(ray, actor, step))
            .expect("submit unordered increment");
    }
    let mut unordered_out = Vec::new();
    while ordered_pool.has_next() {
        unordered_out.push(
            ordered_pool
                .get_next_unordered(None)
                .expect("get_next_unordered"),
        );
    }
    assert_eq!(unordered_out.len(), 6);
    println!("  submit+get_next_unordered -> {unordered_out:?}");

    println!("\n--- 3. push / pop_idle / into_actors ---");
    let popped = pool.pop_idle().expect("pop_idle");
    assert_eq!(pool.len(), 2);
    pool.push(popped).expect("push back");
    assert_eq!(pool.len(), 3);

    let mut all_actors = pool.into_actors();
    all_actors.extend(ordered_pool.into_actors());
    assert_eq!(all_actors.len(), 6);
    all_actors
}

async fn run_local(worker_so: String) {
    dlopen_worker(&worker_so);
    let ray = Ray::connect(&RayConfig::local().code_search_path(vec![worker_so]))
        .expect("Ray::connect local");
    println!("Connected in local mode");

    let actors = run_counter_pool_checks(&ray).await;
    assert_eq!(actors.len(), 6);
    drop(ray);
}

async fn run_cluster(worker_so: String) {
    let address = std::env::var("RAY_ADDRESS").expect("RAY_ADDRESS");
    let node_ip = std::env::var("RAY_NODE_IP").unwrap_or_default();
    let ray = Ray::connect(
        &RayConfig::new(&address)
            .node_ip(&node_ip)
            .code_search_path(vec![worker_so]),
    )
    .expect("Ray::connect cluster");
    println!("Connected to Ray cluster ({address})");

    let mut actors_to_kill = run_counter_pool_checks(&ray).await;

    println!("\n--- 4. Cluster timeout keeps actor busy, subsequent get_next succeeds ---");
    let start_arg = serialize(&10i64).expect("serialize start");
    let slow_actor = ray
        .actor_create(SOUNDNESS_FACTORY, &[&start_arg], &ActorOptions::new())
        .expect("create SoundnessActor for timeout test");
    let mut tuple_pool: ActorPool<'_, (i64, i64)> = ActorPool::new(&ray, vec![slow_actor]);
    tuple_pool
        .submit(|actor| {
            let n = serialize(&5i64)?;
            let sleep_ms = serialize(&400u64)?;
            Ok(ray
                .actor_call(actor.id(), SOUNDNESS_SLEEP_ADD, &[&n, &sleep_ms], &[])?
                .cast())
        })
        .expect("submit slow sleep_and_add");

    match tuple_pool.get_next(Some(50)) {
        Err(RayError::Timeout(_)) => {
            assert_eq!(tuple_pool.in_flight_count(), 1);
            assert_eq!(tuple_pool.idle_count(), 0);
            println!("  get_next(Some(50)) timed out as expected; actor still busy");
        }
        other => panic!("expected RayError::Timeout, got {other:?}"),
    }

    let (val, peak) = tuple_pool
        .get_next(None)
        .expect("subsequent get_next(None) after timeout");
    assert_eq!(val, 15);
    assert_eq!(peak, 1);
    assert_eq!(tuple_pool.idle_count(), 1);
    println!("  subsequent get_next(None) -> value={val}, peak={peak}");
    actors_to_kill.extend(tuple_pool.into_actors());

    println!("\n--- 5. Cluster task error releases actor back to idle ---");
    let err_actor = ray
        .actor_create(SOUNDNESS_FACTORY, &[&start_arg], &ActorOptions::new())
        .expect("create SoundnessActor for error test");
    let mut err_pool: ActorPool<'_, i64> = ActorPool::new(&ray, vec![err_actor]);

    err_pool
        .submit(|actor| {
            let msg = serialize(&"actor-pool-panic-check".to_string())?;
            Ok(ray
                .actor_call(actor.id(), SOUNDNESS_PANIC, &[&msg], &[])?
                .cast())
        })
        .expect("submit panic_method");

    match err_pool.get_next(None) {
        Err(RayError::Task(msg)) => {
            assert!(msg.contains("actor-pool-panic-check"), "got: {msg}");
            assert_eq!(err_pool.idle_count(), 1);
            assert_eq!(err_pool.in_flight_count(), 0);
            println!("  panic_method -> Err(Task({msg})), actor released to idle");
        }
        other => panic!("expected Err(RayError::Task), got {other:?}"),
    }

    // 确认该 actor 归还后继续正常处理后续调用
    err_pool
        .submit(|actor| {
            Ok(ray
                .actor_call(actor.id(), SOUNDNESS_GET_VALUE, &[], &[])?
                .cast())
        })
        .expect("submit get_value after panic");
    let after_val = err_pool
        .get_next(None)
        .expect("get_value after panic succeeds");
    assert_eq!(after_val, 10);
    println!("  subsequent get_value -> {after_val}");
    actors_to_kill.extend(err_pool.into_actors());

    println!("\n--- 6. Cluster permanent Wait error retires broken entry without wedging healthy results ---");
    let broken_actors: Vec<ActorHandle> = (0..2)
        .map(|_| {
            ray.actor_create(SOUNDNESS_FACTORY, &[&start_arg], &ActorOptions::new())
                .expect("create SoundnessActor for broken-wait test")
        })
        .collect();
    let mut broken_pool: ActorPool<'_, (i64, i64)> = ActorPool::new(&ray, broken_actors);
    let unknown_owner_ref: ObjectRef<(i64, i64)> = ObjectRef::from(vec![0xab; 28]);
    broken_pool
        .submit(move |_| Ok(unknown_owner_ref))
        .expect("submit unknown-owner ref");
    broken_pool
        .submit(|actor| {
            let delta = serialize(&5i64)?;
            let sleep_ms = serialize(&300u64)?;
            Ok(ray
                .actor_call(actor.id(), SOUNDNESS_SLEEP_ADD, &[&delta, &sleep_ms], &[])?
                .cast())
        })
        .expect("submit delayed healthy task alongside broken ref");

    let mut saw_healthy = false;
    let mut saw_broken_err = false;
    for _ in 0..2 {
        match broken_pool.get_next_unordered(Some(5_000)) {
            Ok((val, _peak)) => {
                assert_eq!(val, 15);
                saw_healthy = true;
                println!("  unordered retrieved healthy result: value={val}");
            }
            Err(RayError::Ray(msg)) => {
                saw_broken_err = true;
                println!("  unordered retired broken entry with Ray({msg})");
            }
            other => panic!("unexpected result in broken-wait test: {other:?}"),
        }
    }
    assert!(saw_healthy && saw_broken_err);
    assert_eq!(broken_pool.idle_count(), 2);
    assert_eq!(broken_pool.in_flight_count(), 0);

    // 同步验证有序超时路径 `get_next(Some(5_000))` 在 unknown-owner 引用上也会退役该条目并归还 actor
    let unknown_owner_ordered: ObjectRef<(i64, i64)> = ObjectRef::from(vec![0xcd; 28]);
    broken_pool
        .submit(move |_| Ok(unknown_owner_ordered))
        .expect("submit unknown-owner ref for ordered get_next");
    match broken_pool.get_next(Some(5_000)) {
        Err(RayError::Ray(msg)) => {
            println!("  ordered get_next(Some) retired broken entry with Ray({msg})");
        }
        other => panic!("expected RayError::Ray from ordered get_next, got {other:?}"),
    }
    assert_eq!(broken_pool.idle_count(), 2);
    assert_eq!(broken_pool.in_flight_count(), 0);
    actors_to_kill.extend(broken_pool.into_actors());

    println!("\n--- 7. Cleanup actors via kill_actor ---");
    for actor in &actors_to_kill {
        ray.kill_actor(actor, true).expect("kill_actor");
    }
    println!("  killed {} actors", actors_to_kill.len());

    drop(ray);
}

#[tokio::main]
async fn main() {
    let arg_local = std::env::args().nth(1).as_deref() == Some("local");
    let env_local = std::env::var("RAY_LOCAL").ok().as_deref() == Some("1");
    let is_local = arg_local || env_local;
    let worker_so = resolve_worker_so();

    println!(
        "=== ActorPool End-to-End Test ({}) ===",
        if is_local { "local" } else { "cluster" }
    );
    if is_local {
        run_local(worker_so).await;
    } else {
        run_cluster(worker_so).await;
    }
    println!("\nAll ActorPool checks passed");
}
