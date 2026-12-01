//! 审查修复回归测试：覆盖 protobuf last-wins 校验、本地模式 actor 同步调用不阻塞并发任务、
//! 本地模式 placement group 并发互斥、`register_member_function` 初始化后拦截、宏路径/泛型/
//! raw identifier/`self: &Self` 接收者支持与 `ActorOptions` 范围校验。

#![deny(missing_docs, clippy::too_many_arguments)]

use std::sync::{Mutex, OnceLock};
use std::time::{Duration, Instant};

use rayrust::prelude::*;

fn test_lock() -> &'static Mutex<()> {
    static LOCK: OnceLock<Mutex<()>> = OnceLock::new();
    LOCK.get_or_init(|| Mutex::new(()))
}

fn push_len_delimited(buf: &mut Vec<u8>, field_number: u64, bytes: &[u8]) {
    buf.push(((field_number << 3) | 2) as u8);
    assert!(bytes.len() < 128);
    buf.push(bytes.len() as u8);
    buf.extend_from_slice(bytes);
}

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
fn actor_handle_deserialize_uses_protobuf_last_wins_for_repeated_singular_bytes() {
    let _guard = test_lock().lock().unwrap_or_else(|e| e.into_inner());
    assert!(
        !unsafe { rayrust::sys::ray_is_initialized() },
        "this test expects no active runtime"
    );

    let call_raw = |payload: &[u8]| -> String {
        let mut meta = rayrust::sys::RayActorHandleMeta {
            language: 0,
            creation_descriptor: 0,
        };
        rayrust::sys::clear_error();
        let out = unsafe {
            rayrust::sys::ray_actor_handle_deserialize(
                payload.as_ptr() as *const std::os::raw::c_char,
                payload.len(),
                &mut meta,
            )
        };
        assert!(out.data.is_null(), "expected failure without runtime");
        rayrust::sys::last_error().expect("expected error message")
    };

    // 1. 两次 8 字节 actor_id：last-wins 长度为 8，必须在载荷校验阶段拒绝，不得累加为 16
    let mut dup_8 = Vec::new();
    push_len_delimited(&mut dup_8, 1, &[0x11; 8]);
    push_len_delimited(&mut dup_8, 1, &[0x22; 8]);
    push_len_delimited(&mut dup_8, 4, &[0x33; 4]);
    let err = call_raw(&dup_8);
    assert!(
        err.contains("is 8 bytes, must be 16 bytes"),
        "expected 8-byte actor_id error, got: {err}"
    );

    // 2. 16 字节后跟 0 字节 actor_id：last-wins 长度为 0，必须拒绝
    let mut sixteen_then_zero = Vec::new();
    push_len_delimited(&mut sixteen_then_zero, 1, &[0x11; 16]);
    push_len_delimited(&mut sixteen_then_zero, 1, &[]);
    push_len_delimited(&mut sixteen_then_zero, 4, &[0x33; 4]);
    let err = call_raw(&sixteen_then_zero);
    assert!(
        err.contains("is 0 bytes, must be 16 bytes"),
        "expected 0-byte actor_id error, got: {err}"
    );

    // 3. 3 字节后跟 16 字节 actor_id：last-wins 长度为 16，应通过载荷校验并到达未初始化检查
    let mut three_then_sixteen = Vec::new();
    push_len_delimited(&mut three_then_sixteen, 1, &[0x11; 3]);
    push_len_delimited(&mut three_then_sixteen, 1, &[0x22; 16]);
    push_len_delimited(&mut three_then_sixteen, 4, &[0x33; 4]);
    let err = call_raw(&three_then_sixteen);
    assert!(
        err.contains("Ray runtime is not initialized"),
        "expected payload check to pass and reach runtime check, got: {err}"
    );

    // 4. 两次 2 字节 creation_job_id：last-wins 长度为 2，必须拒绝
    let mut dup_job_2 = Vec::new();
    push_len_delimited(&mut dup_job_2, 1, &[0x11; 16]);
    push_len_delimited(&mut dup_job_2, 4, &[0x44; 2]);
    push_len_delimited(&mut dup_job_2, 4, &[0x55; 2]);
    let err = call_raw(&dup_job_2);
    assert!(
        err.contains("is 2 bytes, must be 4 bytes"),
        "expected 2-byte creation_job_id error, got: {err}"
    );

    // 5. 1 字节后跟 4 字节 creation_job_id：last-wins 长度为 4，应通过载荷校验
    let mut one_then_four_job = Vec::new();
    push_len_delimited(&mut one_then_four_job, 1, &[0x11; 16]);
    push_len_delimited(&mut one_then_four_job, 4, &[0x44; 1]);
    push_len_delimited(&mut one_then_four_job, 4, &[0x55; 4]);
    let err = call_raw(&one_then_four_job);
    assert!(
        err.contains("Ray runtime is not initialized"),
        "expected payload check to pass and reach runtime check, got: {err}"
    );
}

#[test]
fn local_mode_audit_regressions() {
    let _guard = test_lock().lock().unwrap_or_else(|e| e.into_inner());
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
