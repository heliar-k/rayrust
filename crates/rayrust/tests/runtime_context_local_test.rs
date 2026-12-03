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

/// 未初始化或已关闭时，全部方法都返回 `RayError::Runtime`。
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

    drop(ray);
    assert_all_methods_refused("after shutdown");
}
