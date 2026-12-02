//! `ray_actor_handle_deserialize` 的 protobuf last-wins 载荷校验回归测试。
//!
//! 这个用例要求进程里从未建立过 Ray 运行时：`ray_shutdown()` 之后闸门保持关闭，
//! `runtime_for_call()` 报的是「shutting down or has shut down」而不是「not
//! initialized」，`Ray::local()` 与 `drop(ray)` 走一遍之后「载荷校验通过并走到运行时
//! 检查」就只能拿到另一句话。单独一个测试二进制保证了这个前提，断言不必放宽。

#![deny(missing_docs)]

fn push_len_delimited(buf: &mut Vec<u8>, field_number: u64, bytes: &[u8]) {
    buf.push(((field_number << 3) | 2) as u8);
    assert!(bytes.len() < 128);
    buf.push(bytes.len() as u8);
    buf.extend_from_slice(bytes);
}

#[test]
fn actor_handle_deserialize_uses_protobuf_last_wins_for_repeated_singular_bytes() {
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
