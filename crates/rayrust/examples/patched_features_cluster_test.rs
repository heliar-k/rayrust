//! 集群模式双轨 E2E 示例：验证 `ray-cpp` 补丁 0001 与 0002 引入的三组公开能力。
//!
//! - 在补丁版 SDK（`PATCH_REV >= 4`）下：
//!   1. `RuntimeContext::{get_node_id, get_node_ip_address, get_accelerator_ids}` 在驱动、普通任务与
//!      Actor 内均返回一致结果；
//!   2. `Ray::placement_group_create_detached` 与 `PlacementGroupInfo::is_detached`（含子进程退出后
//!      跨 job 存活验证）；
//!   3. `TaskOptions::node_affinity` 与 `ActorOptions::node_affinity`（strict 命中当前节点、soft 回退
//!      不存在节点、strict 不存在节点分别返回 `RayError::Task` / `RayError::Actor`、与 placement group 互斥）。
//! - 在官方 PyPI SDK 下：
//!   1. 补丁专属入口均返回 `RayError::Unsupported`；
//!   2. `PlacementGroupInfo::is_detached` 返回 `None`。
//!
//! 子进程辅助模式：`--create-detached-pg <name>` 创建一个 detached placement group，等待就绪后正常关闭退出。

use std::collections::HashMap;
use std::process::Command;

use rayrust::prelude::*;

const TIMEOUT_MS: i32 = 20_000;
const PATCH_PROBE_ACTOR_FACTORY: &str = "__rayrust_actor_factory_patchprobeactor";
const PG_STRATEGY_PACK: i32 = 0;

#[derive(serde::Deserialize, Debug)]
struct PatchRuntimeInfo {
    node_id: Option<String>,
    node_ip: String,
    accelerator_ids: HashMap<String, Vec<String>>,
}

fn is_lower_hex(s: &str, expected_len: usize) -> bool {
    s.len() == expected_len && s.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
}

fn make_other_node_id(live_node_id: &str) -> String {
    let candidate = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
    if live_node_id != candidate {
        candidate.to_string()
    } else {
        "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb".to_string()
    }
}

fn connect_cluster() -> (Ray, String) {
    let address = std::env::var("RAY_ADDRESS")
        .expect("RAY_ADDRESS must be set to host:port of a reachable Ray cluster");
    let node_ip = std::env::var("RAY_NODE_IP").unwrap_or_default();
    let worker_so =
        std::env::var("RAY_WORKER_SO").expect("RAY_WORKER_SO must point at librayrust_worker.so");
    let config = RayConfig::new(&address)
        .node_ip(&node_ip)
        .namespace("patched-features-e2e")
        .code_search_path(vec![worker_so]);
    let ray = Ray::connect(&config).expect("connect to Ray cluster");
    (ray, node_ip)
}

fn run_detached_pg_creator(pg_name: &str) {
    let (ray, _) = connect_cluster();
    let pg_id = ray
        .placement_group_create_detached(pg_name, r#"[{"CPU":1}]"#, PG_STRATEGY_PACK)
        .expect("child: placement_group_create_detached");
    assert_eq!(pg_id.len(), 18, "child: placement group id must be 18 bytes");
    let ready = ray
        .placement_group_wait_ready(&pg_id, 15)
        .expect("child: placement_group_wait_ready");
    assert!(ready, "child: detached placement group did not become ready");
    let info = ray
        .placement_group_by_id(&pg_id)
        .expect("child: placement_group_by_id");
    assert_eq!(info.is_detached, Some(true), "child: expected is_detached=Some(true)");
    drop(ray);
}

fn run_official_track_checks(ray: &Ray) {
    println!("[official SDK] verifying RayError::Unsupported and PlacementGroupInfo::is_detached == None");
    let ctx = ray.runtime_context();
    assert!(matches!(ctx.get_node_id(), Err(RayError::Unsupported(_))));
    assert!(matches!(
        ctx.get_node_ip_address(),
        Err(RayError::Unsupported(_))
    ));
    assert!(matches!(
        ctx.get_accelerator_ids(),
        Err(RayError::Unsupported(_))
    ));
    assert!(matches!(
        ray.placement_group_create_detached("official-detached-nope", r#"[{"CPU":1}]"#, 0),
        Err(RayError::Unsupported(_))
    ));

    let dummy_node = "0123456789abcdef0123456789abcdef0123456789abcdef01234567";
    assert!(matches!(
        ray.task_call(
            "add",
            &[],
            &[],
            &TaskOptions::new().node_affinity(dummy_node, false),
        ),
        Err(RayError::Unsupported(_))
    ));
    assert!(matches!(
        ray.actor_create(
            PATCH_PROBE_ACTOR_FACTORY,
            &[],
            &ActorOptions::new().node_affinity(dummy_node, false),
        ),
        Err(RayError::Unsupported(_))
    ));

    let pg_name = format!("official-pg-check-{}", std::process::id());
    let pg_id = ray
        .placement_group_create(&pg_name, r#"[{"CPU":1}]"#, PG_STRATEGY_PACK)
        .expect("official: placement_group_create");
    assert!(ray
        .placement_group_wait_ready(&pg_id, 15)
        .expect("official: placement_group_wait_ready"));
    let by_id = ray
        .placement_group_by_id(&pg_id)
        .expect("official: placement_group_by_id");
    assert_eq!(by_id.is_detached, None);
    let by_name = ray
        .placement_group_by_name(&pg_name)
        .expect("official: placement_group_by_name");
    assert_eq!(by_name.is_detached, None);
    let all = ray
        .placement_groups()
        .expect("official: placement_groups");
    let found = all
        .iter()
        .find(|g| g.id == pg_id)
        .expect("official: placement group missing from placement_groups()");
    assert_eq!(found.is_detached, None);
    ray.placement_group_remove(&pg_id)
        .expect("official: placement_group_remove");
    println!("[PASS] official SDK track checks");
}

fn run_patched_track_checks(ray: &Ray, expected_node_ip: &str) {
    let rev = Ray::sdk_patch_rev().expect("patched SDK must carry patch rev");
    println!("[patched SDK patch.{rev}] verifying RuntimeContext, detached PG, and NodeAffinity");

    // 1. Driver RuntimeContext
    let ctx = ray.runtime_context();
    let driver_node_id = ctx
        .get_node_id()
        .expect("driver get_node_id")
        .expect("cluster driver get_node_id must be Some");
    assert!(
        is_lower_hex(&driver_node_id, 56),
        "driver node_id must be 56 lower hex chars, got {driver_node_id}"
    );
    let driver_node_ip = ctx
        .get_node_ip_address()
        .expect("driver get_node_ip_address");
    assert!(
        !driver_node_ip.is_empty(),
        "driver node_ip must be non-empty"
    );
    if !expected_node_ip.is_empty() {
        assert_eq!(driver_node_ip, expected_node_ip);
    }
    let _driver_accels = ctx
        .get_accelerator_ids()
        .expect("driver get_accelerator_ids");

    // 2. Worker task & actor RuntimeContext + strict NodeAffinity hitting current node
    let task_info: PatchRuntimeInfo = ray
        .task_call(
            "patch_runtime_info",
            &[],
            &[],
            &TaskOptions::new().node_affinity(&driver_node_id, false),
        )
        .expect("submit strict node_affinity task")
        .cast::<Result<PatchRuntimeInfo, String>>()
        .get_timeout(TIMEOUT_MS)
        .expect("get strict node_affinity task")
        .expect("worker patch_runtime_info");
    assert_eq!(task_info.node_id.as_deref(), Some(driver_node_id.as_str()));
    assert_eq!(task_info.node_ip, driver_node_ip);

    let strict_actor = ray
        .actor_create(
            PATCH_PROBE_ACTOR_FACTORY,
            &[],
            &ActorOptions::new().node_affinity(&driver_node_id, false),
        )
        .expect("create strict node_affinity actor");
    let actor_info: PatchRuntimeInfo = ray
        .actor_call(
            strict_actor.id(),
            &format!("{PATCH_PROBE_ACTOR_FACTORY}::info"),
            &[],
            &[],
        )
        .expect("call strict actor info")
        .cast::<Result<PatchRuntimeInfo, String>>()
        .get_timeout(TIMEOUT_MS)
        .expect("get strict actor info")
        .expect("actor patch_runtime_info");
    assert_eq!(actor_info.node_id.as_deref(), Some(driver_node_id.as_str()));
    assert_eq!(actor_info.node_ip, driver_node_ip);
    ray.kill_actor(&strict_actor, false)
        .expect("kill strict actor");

    // Optional GPU accelerator check when cluster is launched with simulated GPUs.
    if let Ok(expected_gpus_csv) = std::env::var("RAY_EXPECTED_GPU_IDS") {
        let expected_set: std::collections::BTreeSet<String> = expected_gpus_csv
            .split(',')
            .filter(|s| !s.is_empty())
            .map(ToString::to_string)
            .collect();
        if !expected_set.is_empty() {
            let gpu_task_info: PatchRuntimeInfo = ray
                .task_call(
                    "patch_runtime_info",
                    &[],
                    &[],
                    &TaskOptions::new().resources(vec![
                        ("CPU".to_string(), 0.0),
                        ("GPU".to_string(), 1.0),
                    ]),
                )
                .expect("submit gpu task")
                .cast::<Result<PatchRuntimeInfo, String>>()
                .get_timeout(TIMEOUT_MS)
                .expect("get gpu task")
                .expect("gpu task patch_runtime_info");
            let gpu_ids = gpu_task_info
                .accelerator_ids
                .get("GPU")
                .expect("GPU key missing from get_accelerator_ids()");
            assert_eq!(gpu_ids.len(), 1, "expected 1 GPU ID, got {gpu_ids:?}");
            assert!(
                expected_set.contains(&gpu_ids[0]),
                "unexpected GPU ID {:?}, expected one of {expected_set:?}",
                gpu_ids[0]
            );
            println!("[PASS] GPU get_accelerator_ids check: {gpu_ids:?}");
        }
    }

    // 3. Soft NodeAffinity targeting a nonexistent node falls back to current node
    let missing_node_id = make_other_node_id(&driver_node_id);
    let soft_task_info: PatchRuntimeInfo = ray
        .task_call(
            "patch_runtime_info",
            &[],
            &[],
            &TaskOptions::new().node_affinity(&missing_node_id, true),
        )
        .expect("submit soft node_affinity task")
        .cast::<Result<PatchRuntimeInfo, String>>()
        .get_timeout(TIMEOUT_MS)
        .expect("get soft node_affinity task")
        .expect("soft task patch_runtime_info");
    assert_eq!(
        soft_task_info.node_id.as_deref(),
        Some(driver_node_id.as_str())
    );

    let soft_actor = ray
        .actor_create(
            PATCH_PROBE_ACTOR_FACTORY,
            &[],
            &ActorOptions::new().node_affinity(&missing_node_id, true),
        )
        .expect("create soft node_affinity actor");
    let soft_actor_info: PatchRuntimeInfo = ray
        .actor_call(
            soft_actor.id(),
            &format!("{PATCH_PROBE_ACTOR_FACTORY}::info"),
            &[],
            &[],
        )
        .expect("call soft actor info")
        .cast::<Result<PatchRuntimeInfo, String>>()
        .get_timeout(TIMEOUT_MS)
        .expect("get soft actor info")
        .expect("soft actor patch_runtime_info");
    assert_eq!(
        soft_actor_info.node_id.as_deref(),
        Some(driver_node_id.as_str())
    );
    ray.kill_actor(&soft_actor, false)
        .expect("kill soft actor");

    // 4. Strict NodeAffinity targeting a nonexistent node fails with Task / Actor unschedulable error
    let a = serialize(&1i32).expect("serialize a");
    let b = serialize(&2i32).expect("serialize b");
    let unsched_task_err = ray
        .task_call(
            "add",
            &[&a, &b],
            &[false, false],
            &TaskOptions::new().node_affinity(&missing_node_id, false),
        )
        .expect("submit strict unschedulable task")
        .cast::<i32>()
        .get_timeout(TIMEOUT_MS)
        .expect_err("strict unschedulable task must fail");
    assert!(
        matches!(unsched_task_err, RayError::Task(_)),
        "expected RayError::Task for strict unschedulable task, got {unsched_task_err:?}"
    );

    let unsched_actor = ray
        .actor_create(
            PATCH_PROBE_ACTOR_FACTORY,
            &[],
            &ActorOptions::new().node_affinity(&missing_node_id, false),
        )
        .expect("submit strict unschedulable actor creation");
    let unsched_actor_err = ray
        .actor_call(
            unsched_actor.id(),
            &format!("{PATCH_PROBE_ACTOR_FACTORY}::info"),
            &[],
            &[],
        )
        .expect("submit call on strict unschedulable actor")
        .cast::<Result<PatchRuntimeInfo, String>>()
        .get_timeout(TIMEOUT_MS)
        .expect_err("strict unschedulable actor call must fail");
    assert!(
        matches!(unsched_actor_err, RayError::Actor(_)),
        "expected RayError::Actor for strict unschedulable actor, got {unsched_actor_err:?}"
    );

    // 5. Regular PlacementGroup (is_detached = Some(false)) + mutual exclusion with node_affinity
    let reg_pg_name = format!("patched-regular-pg-{}", std::process::id());
    let reg_pg_id = ray
        .placement_group_create(&reg_pg_name, r#"[{"CPU":1}]"#, PG_STRATEGY_PACK)
        .expect("create regular placement group");
    assert!(ray
        .placement_group_wait_ready(&reg_pg_id, 15)
        .expect("wait regular placement group"));
    let reg_by_id = ray
        .placement_group_by_id(&reg_pg_id)
        .expect("regular placement_group_by_id");
    assert_eq!(reg_by_id.is_detached, Some(false));
    let reg_by_name = ray
        .placement_group_by_name(&reg_pg_name)
        .expect("regular placement_group_by_name");
    assert_eq!(reg_by_name.is_detached, Some(false));

    let conflict_err = ray
        .task_call(
            "patch_runtime_info",
            &[],
            &[],
            &TaskOptions::new()
                .placement_group(reg_pg_id.clone(), 0)
                .node_affinity(&driver_node_id, false),
        )
        .expect_err("placement_group + node_affinity must be rejected");
    assert!(
        matches!(conflict_err, RayError::Ffi(ref msg) if msg.contains("cannot specify both")),
        "unexpected conflict error: {conflict_err:?}"
    );

    ray.placement_group_remove(&reg_pg_id)
        .expect("remove regular placement group");

    // 6. Detached PlacementGroup created by a child driver survives after child exits
    let detached_pg_name = format!("patched-detached-pg-{}", std::process::id());
    let current_exe = std::env::current_exe().expect("resolve current_exe");
    let status = Command::new(current_exe)
        .args(["--create-detached-pg", &detached_pg_name])
        .status()
        .expect("spawn child process to create detached placement group");
    assert!(
        status.success(),
        "child detached PG creator failed with {status}"
    );

    // 等待 GCS 处理完子进程断开与非 detached 资源清理，再断言 detached PG 仍存活。
    std::thread::sleep(std::time::Duration::from_secs(2));

    let survived = ray
        .placement_group_by_name(&detached_pg_name)
        .expect("detached placement group must survive creator job exit");
    assert_eq!(
        survived.state, 2,
        "detached placement group expected state CREATED (2), got {}",
        survived.state
    );
    assert_eq!(
        survived.is_detached,
        Some(true),
        "detached placement group expected is_detached=Some(true)"
    );
    let survived_by_id = ray
        .placement_group_by_id(&survived.id)
        .expect("detached placement_group_by_id");
    assert_eq!(survived_by_id.is_detached, Some(true));
    let all_pgs = ray.placement_groups().expect("placement_groups");
    let listed = all_pgs
        .iter()
        .find(|g| g.id == survived.id)
        .expect("detached placement group missing from placement_groups()");
    assert_eq!(listed.is_detached, Some(true));

    ray.placement_group_remove(&survived.id)
        .expect("remove surviving detached placement group");

    println!("[PASS] patched SDK track checks");
}

fn main() {
    let args: Vec<String> = std::env::args().collect();
    if args.len() == 3 && args[1] == "--create-detached-pg" {
        run_detached_pg_creator(&args[2]);
        return;
    }

    let (ray, node_ip) = connect_cluster();
    if Ray::sdk_patch_rev().is_some() {
        run_patched_track_checks(&ray, &node_ip);
    } else {
        run_official_track_checks(&ray);
    }
    drop(ray);
}
