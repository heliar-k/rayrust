//! 独立进程测试：`address` 为空时 `RAY_ADDRESS` 环境变量的 `host:port` 校验。
//!
//! 单独放在集成测试二进制里，避免修改进程级环境变量 `RAY_ADDRESS` 时与同一进程内
//! 其他并行单元测试竞争。

use std::ffi::{CString, OsString};

struct EnvRestoreGuard {
    previous: Option<OsString>,
}

impl EnvRestoreGuard {
    fn capture() -> Self {
        Self {
            previous: std::env::var_os("RAY_ADDRESS"),
        }
    }
}

impl Drop for EnvRestoreGuard {
    fn drop(&mut self) {
        match self.previous.as_ref() {
            Some(prev) => std::env::set_var("RAY_ADDRESS", prev),
            None => std::env::remove_var("RAY_ADDRESS"),
        }
    }
}

fn ray_init_empty_address() -> i32 {
    let empty = CString::new("").unwrap();
    unsafe {
        rayrust::sys::ray_init(
            empty.as_ptr(),
            0,
            empty.as_ptr(),
            empty.as_ptr(),
            empty.as_ptr(),
            empty.as_ptr(),
            0,
            empty.as_ptr(),
        )
    }
}

/// 地址为空时 `RAY_ADDRESS` 被设置（包括空串）就按 `host:port` 校验，消息点名
/// `RAY_ADDRESS`。
#[test]
fn ray_init_rejects_an_invalid_ray_address_when_the_address_is_empty() {
    assert!(
        !unsafe { rayrust::sys::ray_is_initialized() },
        "这个测试要求进程里没有 Ray runtime"
    );
    let _guard = EnvRestoreGuard::capture();
    let cases: &[(&str, &str)] = &[
        ("local", "no ':' separator"),
        ("", "no ':' separator"),
        ("127.0.0.1", "no ':' separator"),
        ("127.0.0.1:abc", "the port must be decimal digits"),
        (":6379", "the host is empty"),
    ];
    for (env_value, sentence) in cases {
        std::env::set_var("RAY_ADDRESS", env_value);
        let ret = ray_init_empty_address();
        std::env::remove_var("RAY_ADDRESS");
        assert_eq!(ret, -1, "RAY_ADDRESS={:?} 没有被拒", env_value);
        let message = rayrust::sys::last_error().expect("C 入口没有记录错误");
        assert!(
            message.contains("RAY_ADDRESS \""),
            "RAY_ADDRESS={:?} 的错误消息没有点名这个变量: {}",
            env_value,
            message
        );
        assert!(
            message.contains(sentence),
            "RAY_ADDRESS={:?} 的错误消息不是那一句: {}",
            env_value,
            message
        );
    }
    assert!(
        std::env::var_os("RAY_ADDRESS").is_none(),
        "用例跑完 RAY_ADDRESS 还在环境里"
    );
    assert!(
        !unsafe { rayrust::sys::ray_is_initialized() },
        "被拒的调用建出了运行时"
    );
}
