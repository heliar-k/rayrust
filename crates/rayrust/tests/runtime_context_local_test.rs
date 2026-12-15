//! `RuntimeContext` 在本地模式与运行时生命周期边界上的公开行为。
//!
//! 运行时是进程级的，这里的检查串行执行；每个检查各自建立并释放运行时。

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Barrier, Mutex, MutexGuard};

use rayrust::prelude::*;

static RAY_TEST_LOCK: Mutex<()> = Mutex::new(());

fn lock_ray() -> MutexGuard<'static, ()> {
    RAY_TEST_LOCK.lock().expect("ray test lock poisoned")
}

/// 断言 `err` 是 `RayError::Runtime`。
fn assert_runtime_error(context: &str, err: RayError) {
    assert!(
        matches!(err, RayError::Runtime(_)),
        "{context}: expected RayError::Runtime, got {err:?}"
    );
}

/// 断言 `err` 是 `RayError::Unsupported`。
fn assert_unsupported_error(context: &str, err: RayError) {
    assert!(
        matches!(err, RayError::Unsupported(_)),
        "{context}: expected RayError::Unsupported, got {err:?}"
    );
}

/// 未初始化或已关闭时，全部方法都返回预期错误：
/// 基础方法返回 `RayError::Runtime`；补丁专属方法在补丁 SDK 上返回 `RayError::Runtime`，
/// 在官方 SDK 上返回 `RayError::Unsupported`。
fn assert_all_methods_refused(stage: &str) {
    let ctx = get_runtime_context();
    assert_runtime_error(&format!("{stage}: namespace"), ctx.namespace().unwrap_err());
    assert_runtime_error(
        &format!("{stage}: was_current_actor_restarted"),
        ctx.was_current_actor_restarted().unwrap_err(),
    );
    assert_runtime_error(&format!("{stage}: get_job_id"), ctx.get_job_id().unwrap_err());
    assert_runtime_error(&format!("{stage}: get_worker_id"), ctx.get_worker_id().unwrap_err());
    assert_runtime_error(&format!("{stage}: get_task_id"), ctx.get_task_id().unwrap_err());
    assert_runtime_error(&format!("{stage}: get_task_name"), ctx.get_task_name().unwrap_err());
    assert_runtime_error(&format!("{stage}: get_actor_id"), ctx.get_actor_id().unwrap_err());
    assert_runtime_error(&format!("{stage}: get_actor_name"), ctx.get_actor_name().unwrap_err());
    assert_runtime_error(
        &format!("{stage}: get_placement_group_id"),
        ctx.get_placement_group_id().unwrap_err(),
    );
    assert_runtime_error(
        &format!("{stage}: should_capture_child_tasks_in_placement_group"),
        ctx.should_capture_child_tasks_in_placement_group().unwrap_err(),
    );
    assert_runtime_error(&format!("{stage}: is_canceled"), ctx.is_canceled().unwrap_err());

    let check_patched_err = if Ray::sdk_patch_rev().is_some() {
        assert_runtime_error
    } else {
        assert_unsupported_error
    };
    check_patched_err(
        &format!("{stage}: get_node_id"),
        ctx.get_node_id().unwrap_err(),
    );
    check_patched_err(
        &format!("{stage}: get_node_ip_address"),
        ctx.get_node_ip_address().unwrap_err(),
    );
    check_patched_err(
        &format!("{stage}: get_accelerator_ids"),
        ctx.get_accelerator_ids().unwrap_err(),
    );
}

fn is_lower_hex(s: &str, expected_len: usize) -> bool {
    s.len() == expected_len
        && s.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
}

#[test]
fn local_mode_reports_process_fields_and_none_for_task_and_actor_fields() {
    let _lock = lock_ray();
    assert_all_methods_refused("before init");

    let ready = Barrier::new(2);
    let finished = AtomicBool::new(false);
    let ray = std::thread::scope(|scope| {
        let reader = scope.spawn(|| {
            let ctx = get_runtime_context();
            ready.wait();
            while !finished.load(Ordering::Acquire) {
                match ctx.namespace() {
                    Ok(namespace) => assert_eq!(namespace, "ctx-ns"),
                    Err(err) => assert_runtime_error("namespace during initialization", err),
                }
                match ctx.get_job_id() {
                    Ok(job_id) => assert!(is_lower_hex(&job_id, 8)),
                    Err(err) => assert_runtime_error("job id during initialization", err),
                }
            }
        });
        ready.wait();
        let ray = Ray::connect(&RayConfig::local().namespace("ctx-ns"));
        finished.store(true, Ordering::Release);
        reader.join().expect("initialization query thread");
        ray.expect("local Ray")
    });
    let ctx = ray.runtime_context();
    assert_eq!(ctx, get_runtime_context());

    let job_id = ctx.get_job_id().expect("job id");
    assert!(is_lower_hex(&job_id, 8), "job id must be 8 hex chars, got {job_id}");
    let worker_id = ctx.get_worker_id().expect("worker id");
    assert!(is_lower_hex(&worker_id, 56), "worker id must be 56 hex chars, got {worker_id}");
    assert_eq!(ctx.namespace().expect("namespace"), "ctx-ns");
    assert!(!ctx.was_current_actor_restarted().expect("restarted"));
    assert!(!ctx.should_capture_child_tasks_in_placement_group().expect("capture flag"));
    assert_eq!(ctx.get_task_id().expect("task id"), None);
    assert_eq!(ctx.get_task_name().expect("task name"), None);
    assert_eq!(ctx.get_actor_id().expect("actor id"), None);
    assert_eq!(ctx.get_actor_name().expect("actor name"), None);
    assert_eq!(ctx.get_placement_group_id().expect("placement group id"), None);
    assert_runtime_error("local mode: is_canceled", ctx.is_canceled().unwrap_err());

    // 同一个运行时里重复读取得到相同的进程级字段。
    let ctx_again = get_runtime_context();
    assert_eq!(ctx_again.get_job_id().expect("job id again"), job_id);
    assert_eq!(ctx_again.get_worker_id().expect("worker id again"), worker_id);

    // 补丁能力双轨断言：补丁 SDK 验证本地模式语义，官方 SDK 验证 RayError::Unsupported。
    let valid_node_id = "0123456789abcdef0123456789abcdef0123456789abcdef01234567";
    if Ray::sdk_patch_rev().is_some() {
        assert_eq!(ctx.get_node_id().expect("local get_node_id"), None);
        let ip = ctx.get_node_ip_address().expect("local get_node_ip_address");
        assert!(!ip.is_empty(), "local get_node_ip_address must be non-empty");
        assert!(
            ctx.get_accelerator_ids()
                .expect("local get_accelerator_ids")
                .is_empty(),
            "local get_accelerator_ids must be empty"
        );

        let detached_pg_id = ray
            .placement_group_create_detached("local-detached", r#"[{"CPU":1}]"#, 0)
            .expect("local detached placement group create");
        assert_eq!(detached_pg_id.len(), 18);
        ray.placement_group_remove(&detached_pg_id)
            .expect("local detached placement group remove");

        let task_err = ray
            .task_call(
                "local_node_affinity_dummy",
                &[],
                &[],
                &TaskOptions::new().node_affinity(valid_node_id, false),
            )
            .unwrap_err();
        assert!(
            matches!(task_err, RayError::Ray(ref msg) if msg.contains("local mode")),
            "local mode task node_affinity expected RayError::Ray mentioning local mode, got {task_err:?}"
        );

        let actor_err = ray
            .actor_create(
                "local_node_affinity_dummy_actor",
                &[],
                &ActorOptions::new().node_affinity(valid_node_id, false),
            )
            .unwrap_err();
        assert!(
            matches!(actor_err, RayError::Ray(ref msg) if msg.contains("local mode")),
            "local mode actor node_affinity expected RayError::Ray mentioning local mode, got {actor_err:?}"
        );
    } else {
        assert_unsupported_error("official: get_node_id", ctx.get_node_id().unwrap_err());
        assert_unsupported_error(
            "official: get_node_ip_address",
            ctx.get_node_ip_address().unwrap_err(),
        );
        assert_unsupported_error(
            "official: get_accelerator_ids",
            ctx.get_accelerator_ids().unwrap_err(),
        );
        assert_unsupported_error(
            "official: placement_group_create_detached",
            ray.placement_group_create_detached("local-detached", r#"[{"CPU":1}]"#, 0)
                .unwrap_err(),
        );
        assert_unsupported_error(
            "official: task node_affinity",
            ray.task_call(
                "local_node_affinity_dummy",
                &[],
                &[],
                &TaskOptions::new().node_affinity(valid_node_id, false),
            )
            .unwrap_err(),
        );
        assert_unsupported_error(
            "official: actor node_affinity",
            ray.actor_create(
                "local_node_affinity_dummy_actor",
                &[],
                &ActorOptions::new().node_affinity(valid_node_id, false),
            )
            .unwrap_err(),
        );

        // 直接绕过 Rust options 校验调用 C ABI，验证 C 侧同样返回 RAY_ERROR_KIND_UNSUPPORTED。
        let fn_name = rayrust::sys::to_cstring("local_node_affinity_dummy").unwrap();
        let raw_opts = rayrust::sys::to_cstring(&format!(
            "{{\"node_affinity\":{{\"node_id\":\"{valid_node_id}\",\"soft\":false}}}}"
        ))
        .unwrap();
        let raw_task = unsafe {
            rayrust::sys::ray_task_call_with_options(
                fn_name.as_ptr(),
                std::ptr::null(),
                0,
                std::ptr::null(),
                0,
                raw_opts.as_ptr(),
            )
        };
        assert!(raw_task.data.is_null(), "raw C task node_affinity must fail on official SDK");
        assert_eq!(
            rayrust::sys::ErrorKind::from_raw(unsafe { rayrust::sys::ray_last_error_kind() }),
            rayrust::sys::ErrorKind::Unsupported
        );

        let raw_actor = unsafe {
            rayrust::sys::ray_actor_create_with_options(
                fn_name.as_ptr(),
                std::ptr::null(),
                0,
                raw_opts.as_ptr(),
            )
        };
        assert!(raw_actor.data.is_null(), "raw C actor node_affinity must fail on official SDK");
        assert_eq!(
            rayrust::sys::ErrorKind::from_raw(unsafe { rayrust::sys::ray_last_error_kind() }),
            rayrust::sys::ErrorKind::Unsupported
        );
    }

    drop(ray);
    assert_all_methods_refused("after shutdown");
}
