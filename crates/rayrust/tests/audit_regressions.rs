//! 审查修复回归测试：覆盖本地模式 actor 同步调用不阻塞并发任务、本地模式 placement group
//! 并发互斥、`register_member_function` 初始化后拦截、宏路径/泛型/raw identifier/`self: &Self`
//! 接收者支持与 `ActorOptions` 范围校验。
//!
//! `ray_actor_handle_deserialize` 的载荷校验用例要求进程里从未建立过运行时，放在单独的
//! 测试二进制 `actor_handle_payload.rs` 里。

#![deny(missing_docs, clippy::too_many_arguments)]

use std::time::{Duration, Instant};

use rayrust::prelude::*;

#[rayrust::remote]
fn helper_add_ten(x: i32) -> i32 {
    x + 10
}

#[rayrust::remote]
fn r#type(x: i32) -> i32 {
    x * 3
}

#[rayrust::remote]
fn seven_arg_sum(a: i32, b: i32, c: i32, d: i32, e: i32, f: i32, g: i32) -> i32 {
    a + b + c + d + e + f + g
}

mod nested_mod {
    pub struct ScopedActor {
        pub base: i32,
    }
}

#[rayrust::actor]
impl nested_mod::ScopedActor {
    fn new(base: i32) -> Self {
        Self { base }
    }

    fn read(self: &Self) -> i32 {
        self.base
    }

    fn bump(self: &mut Self, delta: i32) -> i32 {
        self.base += delta;
        self.base
    }

    fn r#try(&self) -> i32 {
        self.base * 2
    }
}

struct GenericHolder<T> {
    value: T,
}

#[rayrust::actor]
impl GenericHolder<String> {
    fn new(value: String) -> Self {
        Self { value }
    }

    fn get(&self) -> String {
        self.value.clone()
    }
}

struct TaskSubmittingActor {
    offset: i32,
}

#[rayrust::actor]
impl TaskSubmittingActor {
    fn new(offset: i32) -> Self {
        Self { offset }
    }

    /// 在同步执行的本地 actor 方法内，从另一线程通过已有本地运行时提交任务并等待结果。
    /// 若 `CallActor` 全程持有 `local_tasks().mutex`，另一线程的 `submit_task_and_record`
    /// 将与当前线程互相永久等待。
    fn call_task_on_other_thread(&self, input: i32) -> i32 {
        let offset = self.offset;
        let handle = std::thread::spawn(move || {
            let ray = Ray::local().expect("connect existing local runtime from worker thread");
            helper_add_ten_remote(&ray, input)
                .expect("submit helper_add_ten")
                .get_timeout(3_000)
                .expect("get helper_add_ten")
        });
        handle.join().expect("thread join") + offset
    }
}

#[test]
fn local_mode_audit_regressions() {
    let ray = Ray::local().expect("Ray::local");

    // 1. H3：本地模式 actor 方法内跨线程提交任务不与 CallActor 互锁
    let actor = tasksubmittingactor_actor_create(&ray, &ActorOptions::new(), 5)
        .expect("create TaskSubmittingActor");
    let start = Instant::now();
    let res = tasksubmittingactor_call_task_on_other_thread_sync(&ray, &actor, 32)
        .expect("submit call_task_on_other_thread")
        .get_timeout(5_000)
        .expect("get call_task_on_other_thread");
    assert_eq!(res, 47);
    assert!(
        start.elapsed() < Duration::from_secs(3),
        "local actor call took too long: {:?}",
        start.elapsed()
    );

    // 2. M12 / M13 / L4：模块路径 self 类型、`self: &Self`、`self: &mut Self`、raw ident 方法
    let scoped = scopedactor_actor_create(&ray, &ActorOptions::new(), 20)
        .expect("create nested_mod::ScopedActor");
    assert_eq!(
        scopedactor_read_sync(&ray, &scoped)
            .expect("read")
            .get_timeout(5_000)
            .expect("get read"),
        20
    );
    assert_eq!(
        scopedactor_bump_sync(&ray, &scoped, 7)
            .expect("bump")
            .get_timeout(5_000)
            .expect("get bump"),
        27
    );
    assert_eq!(
        scopedactor_try_sync(&ray, &scoped)
            .expect("try")
            .get_timeout(5_000)
            .expect("get try"),
        54
    );

    // 3. M12：带具体泛型实参的 impl GenericHolder<String>
    let holder = genericholder_actor_create(&ray, &ActorOptions::new(), "hello".to_string())
        .expect("create GenericHolder<String>");
    assert_eq!(
        genericholder_get_sync(&ray, &holder)
            .expect("get")
            .get_timeout(5_000)
            .expect("get value"),
        "hello"
    );

    // 4. M14：#[remote] raw identifier `r#type` 注册键与导出符号一致
    let tripled = type_remote(&ray, 14)
        .expect("submit r#type")
        .get_timeout(5_000)
        .expect("get r#type");
    assert_eq!(tripled, 42);

    // 5. L4：7 参数 #[remote] 通过 clippy::too_many_arguments 校验并正常运行
    let sum = seven_arg_sum_remote(&ray, 1, 2, 3, 4, 5, 6, 7)
        .expect("submit seven_arg_sum")
        .get_timeout(5_000)
        .expect("get seven_arg_sum");
    assert_eq!(sum, 28);

    // 6. M8：运行时初始化后调用 register_member_function 返回 Err(RayError::Runtime)
    extern "C" fn dummy_member(
        _actor_ptr: u64,
        _args: *const rayrust::sys::RayBytes,
        _arg_count: usize,
    ) -> rayrust::sys::RayCallbackResult {
        rayrust::sys::RayCallbackResult {
            status: rayrust::sys::RAY_CALLBACK_OK,
            data: std::ptr::null(),
            len: 0,
        }
    }
    match register_member_function("late_member_fn", dummy_member) {
        Err(RayError::Runtime(msg)) => {
            assert!(
                msg.contains("before Ray is initialized"),
                "unexpected runtime error message: {msg}"
            );
        }
        other => panic!("expected RayError::Runtime after init, got {other:?}"),
    }

    // 7. L6：ActorOptions 范围校验拒绝 max_restarts < -1 与 max_concurrency <= 0
    for bad_opts in [
        ActorOptions::new().max_restarts(-2),
        ActorOptions::new().max_concurrency(0),
        ActorOptions::new().max_concurrency(-1),
    ] {
        let err = ray
            .actor_create("__rayrust_actor_factory_scopedactor", &[], &bad_opts)
            .unwrap_err();
        assert!(
            matches!(err, RayError::Ffi(_)),
            "expected RayError::Ffi for invalid actor options, got {err:?}"
        );
    }

    // 8. M7：多线程共享 &Ray 并发创建与移除本地 placement group 无数据竞争
    std::thread::scope(|s| {
        for t in 0..4 {
            let ray_ref = &ray;
            s.spawn(move || {
                for i in 0..20 {
                    let name = format!("pg-{t}-{i}");
                    let id = ray_ref
                        .placement_group_create(&name, r#"[{"CPU": 1}]"#, 0)
                        .expect("create local placement group");
                    ray_ref
                        .placement_group_remove(&id)
                        .expect("remove local placement group");
                }
            });
        }
    });

    drop(ray);
}
