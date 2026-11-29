//! Rust Actor e2e test using #[rayrust::actor] macro.
//!
//! Demonstrates the macro-generated convenience callers:
//! - `counter_actor_create(&ray, &opts, start)` — create actor
//! - `counter_increment(&ray, &handle, n)` — async method caller
//! - `counter_get(&ray, &handle)` — async method caller
//! - `counter_reset(&ray, &handle)` — async method caller
//! - `counter_get_sync(&ray, &handle)` — sync method caller
//!
//! Compare with the old approach that used raw magic strings:
//! ```no_run
//! // OLD (manual, error-prone)
//! ray.actor_create("__rayrust_actor_factory_counter", &args, &ActorOptions::new())?;
//! ray.actor_call_async(handle.id(), "__rayrust_actor_factory_counter::increment", vec![arg], vec![]).await?;
//!
//! // NEW (macro-generated, type-safe)
//! counter_actor_create(&ray, &ActorOptions::new(), 100)?;
//! counter_increment(&ray, &handle, 5).await?.get_async().await?; // 105
//! ```

use rayrust::prelude::*;

/// A simple counter actor.
struct Counter {
    value: i64,
}

#[rayrust::actor]
impl Counter {
    fn new(start: i64) -> Self {
        Counter { value: start }
    }

    fn increment(&mut self, n: i64) -> i64 {
        self.value += n;
        self.value
    }

    fn get(&self) -> i64 {
        self.value
    }

    fn reset(&mut self) {
        self.value = 0;
    }
}

#[tokio::main]
async fn main() {
    let address =
        std::env::var("RAY_ADDRESS").expect(
            "RAY_ADDRESS must be set to host:port of a reachable Ray cluster",
        );
    // 空串让 SDK 自己探测本节点地址；写死某个内网 IP 会让别的机器上的对象传输失败。
    let node_ip = std::env::var("RAY_NODE_IP").unwrap_or_default();
    let worker_so = std::env::var("RAY_WORKER_SO")
        .ok()
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| {
            concat!(
                env!("CARGO_MANIFEST_DIR"),
                "/../../target/release/librayrust_worker.so"
            )
            .to_string()
        });
    if !std::path::Path::new(&worker_so).exists() {
        eprintln!(
            "ERROR: worker library not found at {}. Build it first:",
            worker_so
        );
        eprintln!("  cargo build --release --all-targets");
        std::process::exit(1);
    }
    let worker_so = std::fs::canonicalize(&worker_so)
        .expect("canonicalize worker library path")
        .to_str()
        .expect("worker library path is valid UTF-8")
        .to_string();

    println!("=== Rust Actor E2E Test (macro-generated callers) ===\n");

    let local = std::env::var("RAY_LOCAL").unwrap_or_default();
    let config = if local == "1" || address.is_empty() || address == "local" {
        println!("Using LOCAL mode");
        unsafe {
            let c_path = std::ffi::CString::new(worker_so.as_str()).unwrap();
            let handle = libc::dlopen(c_path.as_ptr(), libc::RTLD_NOW | libc::RTLD_GLOBAL);
            if handle.is_null() {
                eprintln!("Failed to load worker .so: {}", worker_so);
                std::process::exit(1);
            }
            let _ = handle;
        }
        println!("Worker .so loaded: {}", worker_so);
        RayConfig::local().code_search_path(vec![worker_so.clone()])
    } else {
        RayConfig::new(&address)
            .node_ip(&node_ip)
            .code_search_path(vec![worker_so.clone()])
    };
    let ray = Ray::connect(&config).expect("init failed");
    println!("Ray initialized\n");

    // 1. Create actor via macro-generated caller
    println!("-- 1. Create actor --");
    let handle =
        counter_actor_create(&ray, &ActorOptions::new(), 100i64).expect("actor create failed");
    println!("   Counter created (id_len={})\n", handle.id().len());

    // 2. Call methods via macro-generated async callers
    println!("-- 2. Call methods (async) --");
    let r = counter_increment(&ray, &handle, 5)
        .await
        .expect("inc failed");
    let v: i64 = r.get_async().await.expect("get failed");
    println!("   increment(5) = {} (expect 105)", v);
    assert_eq!(v, 105);

    let r = counter_increment(&ray, &handle, 10)
        .await
        .expect("inc failed");
    let v: i64 = r.get_async().await.expect("get failed");
    println!("   increment(10) = {} (expect 115)", v);
    assert_eq!(v, 115);

    let r = counter_get(&ray, &handle).await.expect("get failed");
    let v: i64 = r.get_async().await.expect("get result failed");
    println!("   get() = {} (expect 115)", v);
    assert_eq!(v, 115);
    println!();

    // 3. Sync caller demonstration
    println!("-- 3. Sync caller --");
    // 同步 `get` 会阻塞当前线程直到对象就绪（无期限，见 `ObjectRef::get` 的文档），
    // 放到 blocking 池上执行，与 `get_async` 内部的做法一致；在 tokio worker 线程上
    // 直接调会把整个运行时钉住。
    let v: i64 = {
        let r = counter_get_sync(&ray, &handle).expect("sync get failed");
        tokio::task::spawn_blocking(move || r.get())
            .await
            .expect("sync get task failed")
            .expect("sync get failed")
    };
    println!("   get_sync() = {} (expect 115)", v);
    assert_eq!(v, 115);
    println!();

    // 4. State isolation
    println!("-- 4. State isolation --");
    let handle2 =
        counter_actor_create(&ray, &ActorOptions::new(), 0i64).expect("actor2 create failed");
    let r1 = counter_increment(&ray, &handle, 1)
        .await
        .expect("inc1 failed");
    let r2 = counter_increment(&ray, &handle2, 1)
        .await
        .expect("inc2 failed");
    let v1: i64 = r1.get_async().await.expect("get1 failed");
    let v2: i64 = r2.get_async().await.expect("get2 failed");
    println!("   actor1.increment(1) = {} (expect 116)", v1);
    println!("   actor2.increment(1) = {} (expect 1)", v2);
    assert_eq!(v1, 116);
    assert_eq!(v2, 1);
    println!("   State isolated\n");

    // 5. Concurrent calls
    println!("-- 5. Concurrent calls --");
    let handle3 =
        counter_actor_create(&ray, &ActorOptions::new(), 0i64).expect("actor3 create failed");
    let t0 = std::time::Instant::now();
    // 逐个 await 是串行：宏生成的调用器要到 future 第一次被 poll 时才提交 FFI 调用，
    // 第 N+1 次提交发生在第 N 次完成之后，actor 从未见到两个在途调用。把宏生成的
    // 调用器本身 spawn 进 JoinSet，提交阶段也并行化，真正的并发进入 actor；调用器
    // 返回的 future 是 `'static` 的，`&Ray`/`&ActorHandle` 只在提交阶段被借用。
    let mut submit_set = tokio::task::JoinSet::new();
    for _ in 0..50 {
        submit_set.spawn(counter_increment(&ray, &handle3, 1));
    }
    let mut refs = Vec::new();
    while let Some(res) = submit_set.join_next().await {
        // spawn 里的 panic 已经是 JoinSet 拦下来的 Err；FFI 层的错误保留在 Result 里，
        // 两层都要收进主流程的断言。
        refs.push(res.expect("inc submit task failed").expect("inc failed").cast::<i64>());
    }
    let mut set = tokio::task::JoinSet::new();
    for r in refs {
        set.spawn(async move { r.get_async().await.expect("get failed") });
    }
    let mut sum = 0i64;
    while let Some(res) = set.join_next().await {
        sum += res.unwrap();
    }
    println!(
        "   50 concurrent increments: sum={} in {:?}",
        sum,
        t0.elapsed()
    );
    // Fifty increments of one from zero return 1..=50, whose sum is 1275.
    assert_eq!(sum, (1..=50).sum::<i64>(), "50 concurrent increments of 1");
    println!();

    // 6. Reset
    println!("-- 6. Reset --");
    let r = counter_reset(&ray, &handle).await.expect("reset failed");
    let _: () = r.get_async().await.expect("get reset failed");
    let r = counter_get(&ray, &handle).await.expect("get failed");
    let v: i64 = r.get_async().await.expect("get result failed");
    println!("   After reset: get() = {} (expect 0)", v);
    assert_eq!(v, 0);
    println!();

    // 7. ActorOptions: resource scheduling + name
    println!("-- 7. ActorOptions (resource + name) --");
    let opts = ActorOptions::new().name("counter_gpu").resource("CPU", 1.0);
    let h = counter_actor_create(&ray, &opts, 42i64).expect("resource actor create failed");
    let r = counter_get(&ray, &h).await.expect("call failed");
    let v: i64 = r.get_async().await.expect("get failed");
    println!("   Named actor with CPU=1: get() = {} (expect 42)", v);
    assert_eq!(v, 42);

    // Look up by name (cross-namespace lookup demo)
    let found = ray
        .get_actor("counter_gpu", "")
        .expect("get_actor(\"counter_gpu\") failed")
        .expect("get_actor(\"counter_gpu\") did not find the named actor");
    println!(
        "   get_actor(\"counter_gpu\") found (id_len={})",
        found.id().len()
    );
    assert_eq!(found.id(), h.id(), "get_actor returns the named actor's id");

    let _ = ray.kill_actor(&h, true);
    println!("   Resource scheduling OK\n");

    let _ = ray.kill_actor(&handle, true);
    let _ = ray.kill_actor(&handle2, true);
    let _ = ray.kill_actor(&handle3, true);
    if ray.is_local_mode() {
        println!("-- Local mode: kill requests are rejected, actors end with this process --");
    } else {
        println!("-- All actors killed --");
    }
    println!("\n=== All Rust actor e2e tests passed ===");
    drop(ray);
}
