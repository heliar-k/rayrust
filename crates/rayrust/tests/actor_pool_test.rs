//! `ActorPool` 本地模式集成测试：覆盖提交排队、有序/无序同步与异步读取、背压 `map*`、
//! 池成员增删以及各类错误边界。

use std::time::Duration;

use rayrust::prelude::*;

/// 测试用计算 actor：记录初始偏移量与累计调用次数，方便验证分发顺序与归还状态。
struct PoolWorker {
    worker_id: i64,
    calls: i64,
}

#[rayrust::actor]
impl PoolWorker {
    fn new(worker_id: i64) -> Self {
        PoolWorker {
            worker_id,
            calls: 0,
        }
    }

    fn compute(&mut self, input: i64) -> i64 {
        self.calls += 1;
        input * 10 + self.worker_id
    }

    fn echo(&mut self, input: i64) -> i64 {
        self.calls += 1;
        input
    }

    fn call_count(&self) -> i64 {
        self.calls
    }
}

fn spawn_workers(ray: &Ray, count: i64) -> Vec<ActorHandle> {
    (1..=count)
        .map(|id| {
            poolworker_actor_create(ray, &ActorOptions::new(), id).expect("create PoolWorker")
        })
        .collect()
}

fn check_submit_and_ordering(ray: &Ray) {
    let actors = spawn_workers(ray, 2);
    let mut pool: ActorPool<'_, i64> = ActorPool::new(ray, actors);

    assert_eq!(pool.len(), 2);
    assert!(!pool.is_empty());
    assert_eq!(pool.idle_count(), 2);
    assert_eq!(pool.in_flight_count(), 0);
    assert_eq!(pool.pending_count(), 0);
    assert!(pool.has_free());
    assert!(!pool.has_next());

    // 提交 6 个任务超过 2 个 actor，前 2 个立即派发，后 4 个按 FIFO 排队。
    for v in 0..6i64 {
        pool.submit(move |actor| poolworker_echo_sync(ray, actor, v))
            .expect("submit echo");
    }
    assert_eq!(pool.idle_count(), 0);
    assert_eq!(pool.in_flight_count(), 2);
    assert_eq!(pool.pending_count(), 4);
    assert!(!pool.has_free());
    assert!(pool.has_next());

    let mut ordered = Vec::new();
    while pool.has_next() {
        ordered.push(pool.get_next(None).expect("get_next"));
    }
    assert_eq!(ordered, vec![0, 1, 2, 3, 4, 5]);
    assert_eq!(pool.idle_count(), 2);
    assert_eq!(pool.in_flight_count(), 0);
    assert_eq!(pool.pending_count(), 0);
    assert!(pool.has_free());
    assert!(!pool.has_next());

    // 混合调用 get_next_unordered 与 get_next：剩余任务按原始提交顺序返回。
    for v in 10..15i64 {
        pool.submit(move |actor| poolworker_echo_sync(ray, actor, v))
            .expect("submit mixed");
    }
    let first_any = pool
        .get_next_unordered(Some(5_000))
        .expect("get_next_unordered");
    assert!((10..15).contains(&first_any));

    let mut rest = Vec::new();
    while pool.has_next() {
        rest.push(pool.get_next(Some(-1)).expect("get_next after unordered"));
    }
    let mut expected_rest: Vec<i64> = (10..15).filter(|&x| x != first_any).collect();
    assert_eq!(rest, expected_rest);
    expected_rest.push(first_any);
    expected_rest.sort();
    assert_eq!(expected_rest, vec![10, 11, 12, 13, 14]);
}

fn check_unordered_sync(ray: &Ray) {
    let actors = spawn_workers(ray, 3);
    let mut pool: ActorPool<'_, i64> = ActorPool::new(ray, actors);

    for v in 0..8i64 {
        pool.submit(move |actor| poolworker_echo_sync(ray, actor, v * 3))
            .expect("submit unordered");
    }

    let mut got = Vec::new();
    while pool.has_next() {
        got.push(
            pool.get_next_unordered(None)
                .expect("get_next_unordered sync"),
        );
    }
    got.sort();
    let expected: Vec<i64> = (0..8i64).map(|v| v * 3).collect();
    assert_eq!(got, expected);
    assert_eq!(pool.idle_count(), 3);
}

async fn check_async_getters(ray: &Ray) {
    let actors = spawn_workers(ray, 2);
    let mut pool: ActorPool<'_, i64> = ActorPool::new(ray, actors);

    for v in 100..105i64 {
        pool.submit(move |actor| poolworker_echo_sync(ray, actor, v))
            .expect("submit for get_next_async");
    }

    let first = pool
        .get_next_async(Some(Duration::from_secs(5)))
        .await
        .expect("get_next_async with timeout");
    assert_eq!(first, 100);

    let mut rest = Vec::new();
    while pool.has_next() {
        rest.push(pool.get_next_async(None).await.expect("get_next_async"));
    }
    assert_eq!(rest, vec![101, 102, 103, 104]);

    for v in 200..206i64 {
        pool.submit(move |actor| poolworker_echo_sync(ray, actor, v))
            .expect("submit for get_next_unordered_async");
    }

    let mut unordered = Vec::new();
    unordered.push(
        pool.get_next_unordered_async(Some(Duration::from_secs(5)))
            .await
            .expect("get_next_unordered_async with timeout"),
    );
    while pool.has_next() {
        unordered.push(
            pool.get_next_unordered_async(None)
                .await
                .expect("get_next_unordered_async"),
        );
    }
    unordered.sort();
    assert_eq!(unordered, vec![200, 201, 202, 203, 204, 205]);
    assert_eq!(pool.idle_count(), 2);
}

async fn check_map_helpers(ray: &Ray) {
    let actors = spawn_workers(ray, 3);
    let mut pool: ActorPool<'_, i64> = ActorPool::new(ray, actors);

    // 空输入直接返回空列表
    let empty = pool
        .map(std::iter::empty::<i64>(), |actor, v| {
            poolworker_echo_sync(ray, actor, v)
        })
        .expect("map empty");
    assert!(empty.is_empty());

    let empty_u = pool
        .map_unordered(std::iter::empty::<i64>(), |actor, v| {
            poolworker_echo_sync(ray, actor, v)
        })
        .expect("map_unordered empty");
    assert!(empty_u.is_empty());

    let empty_a = pool
        .map_async(std::iter::empty::<i64>(), |actor, v| {
            poolworker_echo_sync(ray, actor, v)
        })
        .await
        .expect("map_async empty");
    assert!(empty_a.is_empty());

    let empty_ua = pool
        .map_unordered_async(std::iter::empty::<i64>(), |actor, v| {
            poolworker_echo_sync(ray, actor, v)
        })
        .await
        .expect("map_unordered_async empty");
    assert!(empty_ua.is_empty());

    // 任务数多于 actor 数
    let inputs: Vec<i64> = (1..=10).collect();
    let ordered = pool
        .map(inputs.clone(), |actor, v| {
            poolworker_echo_sync(ray, actor, v * 2)
        })
        .expect("map");
    assert_eq!(ordered, (1..=10i64).map(|v| v * 2).collect::<Vec<_>>());

    let mut unordered = pool
        .map_unordered(inputs.clone(), |actor, v| {
            poolworker_echo_sync(ray, actor, v * 3)
        })
        .expect("map_unordered");
    unordered.sort();
    assert_eq!(unordered, (1..=10i64).map(|v| v * 3).collect::<Vec<_>>());

    let ordered_async = pool
        .map_async(inputs.clone(), |actor, v| {
            poolworker_echo_sync(ray, actor, v * 4)
        })
        .await
        .expect("map_async");
    assert_eq!(
        ordered_async,
        (1..=10i64).map(|v| v * 4).collect::<Vec<_>>()
    );

    let mut unordered_async = pool
        .map_unordered_async(inputs, |actor, v| {
            poolworker_echo_sync(ray, actor, v * 5)
        })
        .await
        .expect("map_unordered_async");
    unordered_async.sort();
    assert_eq!(
        unordered_async,
        (1..=10i64).map(|v| v * 5).collect::<Vec<_>>()
    );

    // 存在未消费任务时，四个 map 入口必须拒绝
    pool.submit(|actor| poolworker_echo_sync(ray, actor, 999))
        .expect("submit pending before map");
    assert!(pool.has_next());
    assert!(matches!(
        pool.map(vec![1i64], |a, v| poolworker_echo_sync(ray, a, v)),
        Err(RayError::Ffi(_))
    ));
    assert!(matches!(
        pool.map_unordered(vec![1i64], |a, v| poolworker_echo_sync(ray, a, v)),
        Err(RayError::Ffi(_))
    ));
    assert!(matches!(
        pool.map_async(vec![1i64], |a, v| poolworker_echo_sync(ray, a, v))
            .await,
        Err(RayError::Ffi(_))
    ));
    assert!(matches!(
        pool.map_unordered_async(vec![1i64], |a, v| poolworker_echo_sync(ray, a, v))
            .await,
        Err(RayError::Ffi(_))
    ));
    assert_eq!(pool.get_next(None).expect("drain after rejected map"), 999);
}

fn check_pool_membership_and_into_actors(ray: &Ray) {
    let actors = spawn_workers(ray, 2);
    let mut pool: ActorPool<'_, i64> = ActorPool::new(ray, actors);
    assert_eq!(pool.len(), 2);

    let popped = pool.pop_idle().expect("pop_idle 1");
    assert_eq!(pool.len(), 1);
    assert_eq!(pool.idle_count(), 1);

    // 在仅剩 1 个 actor 时提交 2 个任务，1 个执行 1 个排队。
    pool.submit(|actor| poolworker_compute_sync(ray, actor, 5))
        .expect("submit 1");
    pool.submit(|actor| poolworker_compute_sync(ray, actor, 6))
        .expect("submit 2");
    assert_eq!(pool.in_flight_count(), 1);
    assert_eq!(pool.pending_count(), 1);
    assert!(pool.pop_idle().is_none());

    // 把先前弹出的 actor 推回，排队任务立即派发。
    pool.push(popped).expect("push back popped actor");
    assert_eq!(pool.len(), 2);
    assert_eq!(pool.in_flight_count(), 2);
    assert_eq!(pool.pending_count(), 0);

    let r1 = pool.get_next(None).expect("first compute");
    let r2 = pool.get_next(None).expect("second compute");
    assert_eq!(r1 / 10, 5);
    assert_eq!(r2 / 10, 6);

    // 确认两个 actor 均被实际使用，并且 into_actors 完整归还所有 actor。
    let all = pool.into_actors();
    assert_eq!(all.len(), 2);
    let counts: Vec<i64> = all
        .iter()
        .map(|a| {
            poolworker_call_count_sync(ray, a)
                .expect("call_count")
                .get()
                .expect("get call_count")
        })
        .collect();
    assert_eq!(counts.iter().sum::<i64>(), 2);
}

async fn check_error_cases(ray: &Ray) {
    // 1. 空池（无 actor、无任务）
    let mut empty_pool: ActorPool<'_, i64> = ActorPool::new(ray, std::iter::empty());
    assert!(empty_pool.is_empty());
    assert_eq!(empty_pool.len(), 0);
    assert!(!empty_pool.has_free());
    assert!(!empty_pool.has_next());
    assert!(matches!(empty_pool.get_next(None), Err(RayError::Ffi(_))));
    assert!(matches!(
        empty_pool.get_next_unordered(None),
        Err(RayError::Ffi(_))
    ));
    assert!(matches!(
        empty_pool.get_next_async(None).await,
        Err(RayError::Ffi(_))
    ));
    assert!(matches!(
        empty_pool.get_next_unordered_async(None).await,
        Err(RayError::Ffi(_))
    ));
    // 空池传空迭代器返回 Ok(vec![])，传非空迭代器返回 Err(Ffi)
    assert!(empty_pool
        .map(std::iter::empty::<i64>(), |a, v| {
            poolworker_echo_sync(ray, a, v)
        })
        .expect("empty pool empty map")
        .is_empty());
    assert!(matches!(
        empty_pool.map(vec![1i64], |a, v| poolworker_echo_sync(ray, a, v)),
        Err(RayError::Ffi(_))
    ));
    assert!(matches!(
        empty_pool.map_unordered(vec![1i64], |a, v| poolworker_echo_sync(ray, a, v)),
        Err(RayError::Ffi(_))
    ));
    assert!(matches!(
        empty_pool
            .map_async(vec![1i64], |a, v| poolworker_echo_sync(ray, a, v))
            .await,
        Err(RayError::Ffi(_))
    ));
    assert!(matches!(
        empty_pool
            .map_unordered_async(vec![1i64], |a, v| poolworker_echo_sync(ray, a, v))
            .await,
        Err(RayError::Ffi(_))
    ));

    // 2. 0 actor 时 submit 排队；get_next* 必须报错且不挂起；push actor 后按 FIFO 执行
    empty_pool
        .submit(|actor| poolworker_echo_sync(ray, actor, 41))
        .expect("queue first on empty pool");
    empty_pool
        .submit(|actor| poolworker_echo_sync(ray, actor, 42))
        .expect("queue second on empty pool");
    assert_eq!(empty_pool.pending_count(), 2);
    assert_eq!(empty_pool.in_flight_count(), 0);
    assert!(empty_pool.has_next());

    assert!(matches!(empty_pool.get_next(None), Err(RayError::Ffi(_))));
    assert!(matches!(
        empty_pool.get_next_unordered(None),
        Err(RayError::Ffi(_))
    ));
    assert!(matches!(
        empty_pool.get_next_async(None).await,
        Err(RayError::Ffi(_))
    ));
    assert!(matches!(
        empty_pool.get_next_unordered_async(None).await,
        Err(RayError::Ffi(_))
    ));

    let late_actor = spawn_workers(ray, 1).pop().expect("one worker");
    empty_pool.push(late_actor).expect("push triggers dispatch");
    assert_eq!(empty_pool.in_flight_count(), 1);
    assert_eq!(empty_pool.pending_count(), 1);
    assert_eq!(empty_pool.get_next(None).expect("first queued result"), 41);
    assert_eq!(empty_pool.get_next(None).expect("second queued result"), 42);
    assert!(!empty_pool.has_next());

    // 3. submit 闭包返回错误时，不丢失 actor
    let mut pool: ActorPool<'_, i64> = ActorPool::new(ray, spawn_workers(ray, 2));
    assert!(matches!(
        pool.submit(|_| Err(RayError::Ffi("intentional submit failure".to_string()))),
        Err(RayError::Ffi(_))
    ));
    assert_eq!(pool.len(), 2);
    assert_eq!(pool.idle_count(), 2);
    assert_eq!(pool.in_flight_count(), 0);

    // 4. 闭包返回非 28 字节 ObjectRef 时拒绝且不丢失 actor
    assert!(matches!(
        pool.submit(|_| Ok(ObjectRef::from(vec![0xaa; 10]))),
        Err(RayError::Ffi(_))
    ));
    assert_eq!(pool.len(), 2);
    assert_eq!(pool.idle_count(), 2);

    // 5. 闭包返回与在途任务重复的 ObjectRef 时拒绝且不丢失 actor
    let shared_ref: ObjectRef<i64> = ray.put(&777i64).expect("put 777");
    let shared_clone = shared_ref.clone();
    pool.submit(move |_| Ok(shared_ref))
        .expect("submit first shared ref");
    assert_eq!(pool.idle_count(), 1);
    assert_eq!(pool.in_flight_count(), 1);
    assert!(matches!(
        pool.submit(move |_| Ok(shared_clone)),
        Err(RayError::Ffi(_))
    ));
    assert_eq!(pool.len(), 2);
    assert_eq!(pool.idle_count(), 1);
    assert_eq!(pool.in_flight_count(), 1);

    // 6. 非法负数超时返回 RayError::Ffi 且不消费在途任务
    assert!(matches!(pool.get_next(Some(-2)), Err(RayError::Ffi(_))));
    assert!(matches!(
        pool.get_next(Some(i32::MIN)),
        Err(RayError::Ffi(_))
    ));
    assert!(matches!(
        pool.get_next_unordered(Some(-2)),
        Err(RayError::Ffi(_))
    ));
    assert_eq!(pool.in_flight_count(), 1);

    // 在途任务仍可正常取回
    assert_eq!(pool.get_next(None).expect("retrieve shared_ref"), 777);
    assert_eq!(pool.idle_count(), 2);

    // 7. 排队派发失败独立归账，不覆盖先前成功任务结果，也不错嫁给后续 submit
    let mut seq_pool: ActorPool<'_, i64> = ActorPool::new(ray, spawn_workers(ray, 1));
    seq_pool
        .submit(|actor| poolworker_echo_sync(ray, actor, 100))
        .expect("submit A");
    seq_pool
        .submit(|_| Err(RayError::Ffi("queued-dispatch-B-failed".to_string())))
        .expect("queue B");
    seq_pool
        .submit(|actor| poolworker_echo_sync(ray, actor, 300))
        .expect("queue C (must not inherit B's error)");
    // A 的结果必须完整返回，不被 B 的派发失败抹掉
    assert_eq!(seq_pool.get_next(None).expect("A must succeed"), 100);
    // B 的派发失败按其自身顺序返回
    match seq_pool.get_next(None) {
        Err(RayError::Ffi(msg)) => assert!(msg.contains("queued-dispatch-B-failed"), "got: {msg}"),
        other => panic!("expected B's dispatch error, got: {other:?}"),
    }
    // C 正常返回且 actor 仍归还为空闲
    assert_eq!(seq_pool.get_next(None).expect("C must succeed"), 300);
    assert!(!seq_pool.has_next());
    assert_eq!(seq_pool.idle_count(), 1);

    // 8. 重复 ActorHandle：new 去重、push 拒绝空闲/忙碌重复句柄、pop_idle 后允许重新 push
    let a1 = spawn_workers(ray, 1).pop().expect("a1");
    let a1_dup = a1.clone();
    let mut dedup_pool: ActorPool<'_, i64> = ActorPool::new(ray, vec![a1.clone(), a1_dup.clone()]);
    assert_eq!(dedup_pool.len(), 1);
    assert_eq!(dedup_pool.idle_count(), 1);
    // 空闲时重复 push 拒绝
    assert!(matches!(dedup_pool.push(a1_dup.clone()), Err(RayError::Ffi(_))));
    // 忙碌时重复 push 拒绝
    dedup_pool
        .submit(|actor| poolworker_echo_sync(ray, actor, 7))
        .expect("make a1 busy");
    assert_eq!(dedup_pool.in_flight_count(), 1);
    assert!(matches!(dedup_pool.push(a1_dup), Err(RayError::Ffi(_))));
    assert_eq!(dedup_pool.get_next(None).expect("drain a1"), 7);
    // pop_idle 后可以重新 push
    let popped = dedup_pool.pop_idle().expect("pop a1");
    assert_eq!(dedup_pool.len(), 0);
    dedup_pool.push(popped).expect("re-push popped actor");
    assert_eq!(dedup_pool.len(), 1);

    // 9. 提交闭包 panic 展开不丢失 actor
    let mut panic_pool: ActorPool<'_, i64> = ActorPool::new(ray, spawn_workers(ray, 1));
    let panicked = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let _ = panic_pool.submit(|_| panic!("submit closure boom"));
    }));
    assert!(panicked.is_err());
    assert_eq!(panic_pool.len(), 1);
    assert_eq!(panic_pool.idle_count(), 1);
    panic_pool
        .submit(|actor| poolworker_echo_sync(ray, actor, 88))
        .expect("actor still usable after panic");
    assert_eq!(panic_pool.get_next(None).expect("get 88"), 88);

    // 10. 本地模式未就绪对象的超时有序读取返回 RayError::Timeout 且保持任务在途（不误判为失败消耗）
    let mut timeout_pool: ActorPool<'_, i64> = ActorPool::new(ray, spawn_workers(ray, 1));
    let never_ready_ref: ObjectRef<i64> = ObjectRef::from(vec![0x5a; 28]);
    timeout_pool
        .submit(move |_| Ok(never_ready_ref))
        .expect("submit pending local ref");
    assert_eq!(timeout_pool.in_flight_count(), 1);
    assert_eq!(timeout_pool.idle_count(), 0);
    assert!(matches!(
        timeout_pool.get_next(Some(0)),
        Err(RayError::Timeout(_))
    ));
    assert_eq!(timeout_pool.in_flight_count(), 1);
    assert_eq!(timeout_pool.idle_count(), 0);
    assert!(matches!(
        timeout_pool
            .get_next_async(Some(Duration::from_millis(10)))
            .await,
        Err(RayError::Timeout(_))
    ));
    assert_eq!(timeout_pool.in_flight_count(), 1);
    assert_eq!(timeout_pool.idle_count(), 0);

    // 13. 排队闭包 panic 时被捕获记入自身序号，不丢弃前一个成功结果，也不丢失 actor
    let mut queued_panic_pool: ActorPool<'_, i64> = ActorPool::new(ray, spawn_workers(ray, 1));
    queued_panic_pool
        .submit(|actor| poolworker_echo_sync(ray, actor, 111))
        .expect("submit A before queued panic");
    queued_panic_pool
        .submit(|_| panic!("queued-closure-panic-B"))
        .expect("queue panicking B");
    queued_panic_pool
        .submit(|actor| poolworker_echo_sync(ray, actor, 333))
        .expect("queue healthy C");
    assert_eq!(queued_panic_pool.get_next(None).expect("A must not be lost"), 111);
    match queued_panic_pool.get_next(None) {
        Err(RayError::Ffi(msg)) => {
            assert!(msg.contains("queued-closure-panic-B"), "got: {msg}");
        }
        other => panic!("expected B panic captured as Ffi, got: {other:?}"),
    }
    assert_eq!(queued_panic_pool.get_next(None).expect("C must succeed"), 333);
    assert_eq!(queued_panic_pool.len(), 1);
    assert_eq!(queued_panic_pool.idle_count(), 1);

    // 13b. 排队闭包 panic 载荷在 Drop 中二次抛出另一个 Drop 也会 panic 的载荷，仍不逃逸且不丢 A
    struct TertiaryDropPanic;
    impl Drop for TertiaryDropPanic {
        fn drop(&mut self) {
            panic!("tertiary panic while dropping secondary payload");
        }
    }
    struct DoublePanicPayload;
    impl Drop for DoublePanicPayload {
        fn drop(&mut self) {
            std::panic::panic_any(TertiaryDropPanic);
        }
    }
    queued_panic_pool
        .submit(|actor| poolworker_echo_sync(ray, actor, 444))
        .expect("submit A before double-panic B");
    queued_panic_pool
        .submit(|_| std::panic::panic_any(DoublePanicPayload))
        .expect("queue double-panic B");
    assert_eq!(
        queued_panic_pool
            .get_next(None)
            .expect("A must survive double-panic payload drop"),
        444
    );
    assert!(matches!(
        queued_panic_pool.get_next(None),
        Err(RayError::Ffi(_))
    ));
    assert_eq!(queued_panic_pool.idle_count(), 1);

    // 13c. Duration::MAX 不触发 Instant + Duration 溢出 panic
    queued_panic_pool
        .submit(|actor| poolworker_echo_sync(ray, actor, 666))
        .expect("submit for Duration::MAX ordered");
    assert_eq!(
        queued_panic_pool
            .get_next_async(Some(Duration::MAX))
            .await
            .expect("get_next_async(Duration::MAX)"),
        666
    );
    queued_panic_pool
        .submit(|actor| poolworker_echo_sync(ray, actor, 777))
        .expect("submit for Duration::MAX unordered");
    assert_eq!(
        queued_panic_pool
            .get_next_unordered_async(Some(Duration::MAX))
            .await
            .expect("get_next_unordered_async(Duration::MAX)"),
        777
    );

    // 14. 非 fused 迭代器在首次 None 后不得被 map* 再次推进
    struct NonFused {
        step: usize,
    }
    impl Iterator for NonFused {
        type Item = i64;
        fn next(&mut self) -> Option<i64> {
            self.step += 1;
            match self.step {
                1 => Some(10),
                2 => None,
                3 => Some(20),
                _ => None,
            }
        }
    }
    let mut fuse_pool: ActorPool<'_, i64> = ActorPool::new(ray, spawn_workers(ray, 2));
    assert_eq!(
        fuse_pool
            .map(NonFused { step: 0 }, |a, v| poolworker_echo_sync(ray, a, v))
            .expect("fused map"),
        vec![10]
    );
    assert_eq!(
        fuse_pool
            .map_unordered(NonFused { step: 0 }, |a, v| poolworker_echo_sync(ray, a, v))
            .expect("fused map_unordered"),
        vec![10]
    );
    assert_eq!(
        fuse_pool
            .map_async(NonFused { step: 0 }, |a, v| poolworker_echo_sync(ray, a, v))
            .await
            .expect("fused map_async"),
        vec![10]
    );
    assert_eq!(
        fuse_pool
            .map_unordered_async(NonFused { step: 0 }, |a, v| poolworker_echo_sync(ray, a, v))
            .await
            .expect("fused map_unordered_async"),
        vec![10]
    );

    // 11. get_next_unordered_async 取消安全：在 Future 完成前被 drop 不会丢失结果
    let mut cancel_pool: ActorPool<'_, i64> = ActorPool::new(ray, spawn_workers(ray, 1));
    cancel_pool
        .submit(|actor| poolworker_echo_sync(ray, actor, 555))
        .expect("submit 555");
    {
        use std::future::Future;
        use std::pin::Pin;
        use std::task::{Context, Poll};

        let mut fut = Box::pin(cancel_pool.get_next_unordered_async(None));
        let waker = std::task::Waker::noop();
        let mut cx = Context::from_waker(waker);
        // 首次 poll 触发 wait_async 的 spawn_blocking（Pending），立刻 drop 取消它
        let first = Pin::as_mut(&mut fut).poll(&mut cx);
        if let Poll::Ready(Ok(val)) = first {
            // 若在极快调度下已同步就绪，结果也必须正确；否则取消后下一行必须仍能取回 555
            assert_eq!(val, 555);
            return;
        }
        drop(fut);
    }
    assert_eq!(
        cancel_pool
            .get_next_unordered_async(None)
            .await
            .expect("result must survive cancelled unordered async wait"),
        555
    );
}

/// 回归测试：自定义反序列化抛出一个在 Drop 时会再次抛出同类型载荷的 panic，
/// 验证 `ActorPool::get_next_async` 将其安全转为普通 `Err(RayError::Runtime)`、不会让
/// 调用方 panic，并且退役该条目将 actor 归还空闲队列供后续任务继续执行。
async fn check_recursive_drop_panic_deserializer_returns_actor(ray: &Ray) {
    struct RecursiveDropPayload;
    impl Drop for RecursiveDropPayload {
        fn drop(&mut self) {
            std::panic::panic_any(RecursiveDropPayload);
        }
    }

    #[derive(Debug)]
    struct MaybePanicValue(i64);
    impl<'de> serde::Deserialize<'de> for MaybePanicValue {
        fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
            let v = i64::deserialize(deserializer)?;
            if v < 0 {
                std::panic::panic_any(RecursiveDropPayload);
            }
            Ok(MaybePanicValue(v))
        }
    }

    let mut pool: ActorPool<'_, MaybePanicValue> = ActorPool::new(ray, spawn_workers(ray, 1));
    pool.submit(|actor| {
        let obj = poolworker_echo_sync(ray, actor, -1)?;
        Ok(obj.cast::<MaybePanicValue>())
    })
    .expect("submit panicking decode entry");
    pool.submit(|actor| {
        let obj = poolworker_echo_sync(ray, actor, 42)?;
        Ok(obj.cast::<MaybePanicValue>())
    })
    .expect("queue healthy follow-up entry");

    let err = pool
        .get_next_async(None)
        .await
        .expect_err("panicking deserializer must surface as RayError::Runtime");
    assert!(
        matches!(err, RayError::Runtime(ref msg) if msg.contains("panicked")),
        "expected Runtime panic error, got {err:?}"
    );
    // 损坏条目已退役且 actor 归还后自动派发了排队的后续任务，后续任务正常返回 42。
    let next = pool
        .get_next_async(None)
        .await
        .expect("actor slot must be returned and serve queued follow-up task");
    assert_eq!(next.0, 42);
    assert_eq!(pool.idle_count(), 1);
    assert_eq!(pool.in_flight_count(), 0);
}

/// 回归测试：自定义反序列化阻塞等待门控期间取消 `get_next_async(None)`，随后重试并放行门控，
/// 验证已启动的解码句柄保留在条目内复用，反序列化仅执行 1 次且正确返回结果。
async fn check_ordered_cancel_reuses_single_decode(ray: &Ray) {
    use std::future::Future;
    use std::pin::Pin;
    use std::sync::{
        atomic::{AtomicUsize, Ordering},
        Mutex,
    };
    use std::task::{Context, Poll};

    static DECODE_COUNT: AtomicUsize = AtomicUsize::new(0);
    static DECODE_ENTERED: Mutex<Option<std::sync::mpsc::SyncSender<()>>> = Mutex::new(None);
    static DECODE_RELEASE: Mutex<Option<std::sync::mpsc::Receiver<()>>> = Mutex::new(None);

    #[derive(Debug)]
    struct GatedValue(i64);
    impl<'de> serde::Deserialize<'de> for GatedValue {
        fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
            let v = i64::deserialize(deserializer)?;
            DECODE_COUNT.fetch_add(1, Ordering::SeqCst);
            if let Some(tx) = DECODE_ENTERED.lock().unwrap().take() {
                let _ = tx.send(());
            }
            if let Some(rx) = DECODE_RELEASE.lock().unwrap().take() {
                let _ = rx.recv();
            }
            Ok(GatedValue(v))
        }
    }

    DECODE_COUNT.store(0, Ordering::SeqCst);
    let (entered_tx, entered_rx) = std::sync::mpsc::sync_channel(1);
    let (release_tx, release_rx) = std::sync::mpsc::sync_channel(1);
    *DECODE_ENTERED.lock().unwrap() = Some(entered_tx);
    *DECODE_RELEASE.lock().unwrap() = Some(release_rx);

    let mut pool: ActorPool<'_, GatedValue> = ActorPool::new(ray, spawn_workers(ray, 1));
    pool.submit(|actor| {
        let obj = poolworker_echo_sync(ray, actor, 888)?;
        Ok(obj.cast::<GatedValue>())
    })
    .expect("submit gated decode");

    {
        let mut fut = Box::pin(pool.get_next_async(None));
        let waker = std::task::Waker::noop();
        let mut cx = Context::from_waker(waker);
        assert!(
            matches!(Pin::as_mut(&mut fut).poll(&mut cx), Poll::Pending),
            "gated decode must remain pending while blocked on release channel"
        );
        entered_rx
            .recv_timeout(Duration::from_secs(5))
            .expect("decoder must have started before cancellation");
        // 取消无超时有序读取 future：正在运行的解码句柄必须留在 pool 条目中。
        drop(fut);
    }

    release_tx.send(()).expect("release gated decoder");
    let got = pool
        .get_next_async(None)
        .await
        .expect("retry after untimed cancellation must succeed");
    assert_eq!(got.0, 888);
    assert_eq!(
        DECODE_COUNT.load(Ordering::SeqCst),
        1,
        "deserializer must run exactly once across cancellation and retry"
    );
}

#[tokio::test]
async fn actor_pool_local_mode_suite() {
    let ray = Ray::local().expect("Ray::local");

    check_submit_and_ordering(&ray);
    check_unordered_sync(&ray);
    check_async_getters(&ray).await;
    check_map_helpers(&ray).await;
    check_pool_membership_and_into_actors(&ray);
    check_error_cases(&ray).await;
    check_recursive_drop_panic_deserializer_returns_actor(&ray).await;
    check_ordered_cancel_reuses_single_decode(&ray).await;

    // 12. 跨运行时重启：旧运行时世代的 ObjectRef 必须被新运行时的 ActorPool::submit 拒绝
    let stale_ref: ObjectRef<i64> = ray.put(&999i64).expect("put stale ref");
    drop(ray);

    let ray2 = Ray::local().expect("Ray::local second session");
    let mut pool2: ActorPool<'_, i64> = ActorPool::new(&ray2, spawn_workers(&ray2, 1));
    assert!(matches!(
        pool2.submit(move |_| Ok(stale_ref)),
        Err(RayError::Runtime(_))
    ));
    assert_eq!(pool2.len(), 1);
    assert_eq!(pool2.idle_count(), 1);
    // 池未被毒化，后续正常任务照常通过无序读取返回
    pool2
        .submit(|actor| poolworker_echo_sync(&ray2, actor, 1234))
        .expect("submit valid after stale rejection");
    assert_eq!(
        pool2
            .get_next_unordered(None)
            .expect("unordered after stale rejection"),
        1234
    );
}
