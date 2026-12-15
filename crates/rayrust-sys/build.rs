use std::path::PathBuf;

fn symbol_matches_versioned(sym: &[u8], base: &[u8]) -> bool {
    sym.starts_with(base)
        && (sym.len() == base.len() || sym[base.len()] == b'@')
        && sym.iter().all(|&c| c.is_ascii_graphic())
}

fn contains_subslice(haystack: &[u8], needle: &[u8]) -> bool {
    haystack.windows(needle.len()).any(|w| w == needle)
}

fn main() {
    // 这套私有 ABI 探测直接读 ELF64 的字符串表（`so_bytes.split(0)`），库名也是
    // `libray_api.so`，链接选项按 GNU ld 写。其他平台没有对应实现；在这里报清楚，
    // 而不是让失败推迟到链接期。
    let target_os = std::env::var("CARGO_CFG_TARGET_OS").unwrap_or_default();
    if target_os != "linux" {
        panic!(
            "rayrust-sys 目前只支持 Linux 目标：私有 ABI 探测读取 ELF64 的 libray_api.so，\
             C 包装层与链接选项也按 GNU ld 编写（当前目标 OS：{target_os}）。\
             rayrust-build 能下载 macOS/Windows 的 SDK，但包装层尚未适配。"
        );
    }
    let sdk = rayrust_build::resolve_or_download();
    let lib_so = sdk.lib_dir().join("libray_api.so");

    let env_ray_cpp_dir_set = std::env::var_os("RAY_CPP_DIR").is_some_and(|v| !v.is_empty());
    let build_ray_version = match rayrust_build::probe_sdk_version(&sdk.cpp_dir) {
        Some(probed) => {
            if !env_ray_cpp_dir_set && probed != sdk.version {
                panic!(
                    "Ray C++ SDK version mismatch in {}: libray_api.so embeds Ray {probed}, expected Ray {}",
                    sdk.cpp_dir.display(),
                    sdk.version
                );
            }
            probed
        }
        None => {
            // 读不到 `kRayVersion` 时，`sdk.version` 是**请求的**版本号，不是库里的
            // 实际值；它会被当成 `RAYRUST_BUILD_RAY_VERSION`，而运行时的版本核验拿
            // 这个值去比对。必须如实说明这一点。
            println!(
                "cargo:warning=rayrust-sys: could not extract kRayVersion from {}; using the \
                 requested RAY_VERSION={} as the build-time version, so the runtime SDK \
                 version check compares against this requested value rather than the value \
                 embedded in the library",
                lib_so.display(),
                sdk.version
            );
            sdk.version.clone()
        }
    };
    rayrust_build::check_minimum_ray_version(&build_ray_version).unwrap_or_else(|e| panic!("{e}"));

    let so_bytes = std::fs::read(&lib_so)
        .unwrap_or_else(|e| panic!("failed to read {}: {}", lib_so.display(), e));

    // 探测 `libray_api.so` 中 `ray::RuntimeEnv::Deserialize` 的导出符号，
    // 确定 C++ 标准库 `std::string` 的 `_GLIBCXX_USE_CXX11_ABI` 取值。
    const DESERIALIZE_LEGACY: &[u8] = b"_ZN3ray10RuntimeEnv11DeserializeERKSs";
    const DESERIALIZE_CXX11: &[u8] =
        b"_ZN3ray10RuntimeEnv11DeserializeERKNSt7__cxx1112basic_stringIcSt11char_traitsIcESaIcEEE";
    let mut has_legacy_abi = false;
    let mut has_cxx11_abi = false;
    for sym in so_bytes.split(|&b| b == 0) {
        if symbol_matches_versioned(sym, DESERIALIZE_LEGACY) {
            has_legacy_abi = true;
        }
        if symbol_matches_versioned(sym, DESERIALIZE_CXX11) {
            has_cxx11_abi = true;
        }
    }
    let glibcxx_cxx11_abi = match (has_legacy_abi, has_cxx11_abi) {
        (true, false) => "0",
        (false, true) => "1",
        (false, false) => panic!(
            "failed to detect std::string ABI from {}: symbol ray::RuntimeEnv::Deserialize not found",
            lib_so.display()
        ),
        (true, true) => panic!(
            "ambiguous std::string ABI in {}: both legacy and cxx11 ray::RuntimeEnv::Deserialize symbols are present",
            lib_so.display()
        ),
    };

    // 校验 `libray_api.so` 中 `CoreWorker::CreateOwnedAndIncrementLocalRef` 的导出符号签名，
    // 确认 `src/ray/common/ray_object.h` 中 `ray::RayObject` 尾部包含 `std::optional<std::string>`（136 字节，Ray >= 2.56.1）。
    const SYMBOL_PREFIX: &[u8] = b"_ZN3ray4core10CoreWorker31CreateOwnedAndIncrementLocalRefE";
    const OPTIONAL_STR_LEGACY: &[u8] = b"St8optionalISsE";
    const OPTIONAL_STR_CXX11: &[u8] =
        b"St8optionalINSt7__cxx1112basic_stringIcSt11char_traitsIcESaIcEEEE";
    let matched_symbol = so_bytes
        .split(|&b| b == 0)
        .find(|sym| sym.starts_with(SYMBOL_PREFIX) && sym.iter().all(|&c| c.is_ascii_graphic()))
        .unwrap_or_else(|| {
            panic!(
                "failed to detect ray::RayObject layout from {}: symbol CoreWorker::CreateOwnedAndIncrementLocalRef not found",
                lib_so.display()
            )
        });
    let uses_optional_str = contains_subslice(matched_symbol, OPTIONAL_STR_LEGACY)
        || contains_subslice(matched_symbol, OPTIONAL_STR_CXX11);
    if !uses_optional_str {
        panic!(
            "unsupported ray::RayObject layout in {}: symbol CoreWorker::CreateOwnedAndIncrementLocalRef lacks optional<std::string> (rayrust requires Ray >= {})",
            lib_so.display(),
            rayrust_build::MIN_SUPPORTED_RAY_VERSION
        );
    }

    // 校验头文件与 libray_api.so 动态导出表（.dynsym）的补丁修订号一致性：
    // 官方 SDK 两者均缺失（记为 0）；补丁 SDK 必须同时在 patch_info.h 定义
    // RAY_CPP_PATCH_REV >= 4 且在 libray_api.so 动态导出表导出 ray_cpp_patch_rev；
    // 旧版无标识补丁包（PATCH_REV 1..3）在构建期即拒绝，防止选项结构体布局错位。
    let header_patch_rev = rayrust_build::probe_sdk_patch_rev(&sdk.cpp_dir)
        .unwrap_or_else(|e| panic!("{e}"));
    let dynsym_hits = rayrust_build::probe_elf64_exported_symbols(
        &lib_so,
        &["ray_cpp_patch_rev", "_ZN3ray17GetRuntimeContextEv"],
    )
    .unwrap_or_else(|e| panic!("failed to inspect dynamic symbol table of {}: {e}", lib_so.display()));
    let has_patch_rev_sym = dynsym_hits[0];
    let has_runtime_ctx_sym = dynsym_hits[1];
    let build_patch_rev: u32 = match (header_patch_rev, has_patch_rev_sym) {
        (Some(rev), true) => rev,
        (None, false) => {
            if has_runtime_ctx_sym {
                panic!(
                    "unsupported legacy patched libray_api.so at {}: found ray::GetRuntimeContext \
                     without ray_cpp_patch_rev symbol; upgrade ray-cpp to PATCH_REV >= {}",
                    lib_so.display(),
                    rayrust_build::MIN_SUPPORTED_PATCH_REV
                );
            }
            0
        }
        (Some(rev), false) => panic!(
            "Ray C++ SDK patch metadata mismatch in {}: headers declare RAY_CPP_PATCH_REV={rev} \
             but {} does not export ray_cpp_patch_rev",
            sdk.cpp_dir.display(),
            lib_so.display()
        ),
        (None, true) => panic!(
            "Ray C++ SDK patch metadata mismatch in {}: {} exports ray_cpp_patch_rev \
             but headers lack include/ray/api/patch_info.h",
            sdk.cpp_dir.display(),
            lib_so.display()
        ),
    };

    let wrapper_dir = PathBuf::from("wrapper");

    // ── Compile the C ABI wrapper (.cc) + worker export ────────
    let mut build = cc::Build::new();
    build
        .cpp(true)
        .std("c++17")
        .file(wrapper_dir.join("ray_c.cc"))
        .file(wrapper_dir.join("ray_worker_export.cc"))
        .include(&wrapper_dir)
        .include(sdk.include_dir());

    // Warnings are non-fatal
    build.warnings(false);

    build.define("_GLIBCXX_USE_CXX11_ABI", glibcxx_cxx11_abi);
    build.define("RAYRUST_GLIBCXX_CXX11_ABI", glibcxx_cxx11_abi);
    build.define(
        "RAYRUST_BUILD_RAY_VERSION",
        format!("\"{build_ray_version}\"").as_str(),
    );
    let build_patch_rev_str = build_patch_rev.to_string();
    let min_patch_rev_str = rayrust_build::MIN_SUPPORTED_PATCH_REV.to_string();
    build.define(
        "RAYRUST_BUILD_RAY_CPP_PATCH_REV",
        build_patch_rev_str.as_str(),
    );
    build.define(
        "RAYRUST_MIN_SUPPORTED_PATCH_REV",
        min_patch_rev_str.as_str(),
    );

    build.compile("ray_c");

    println!("cargo:rustc-env=RAYRUST_BUILD_RAY_VERSION={build_ray_version}");
    println!("cargo:rustc-env=RAYRUST_GLIBCXX_CXX11_ABI={glibcxx_cxx11_abi}");
    println!("cargo:rustc-env=RAYRUST_BUILD_RAY_CPP_PATCH_REV={build_patch_rev}");

    // ── Link against libray_api.so ─────────────────────────────
    println!("cargo:rustc-link-search=native={}", sdk.lib_dir().display());
    println!("cargo:rustc-link-lib=dylib=ray_api");

    // ── Tell cargo where to find the wrapper header ─────────────
    println!("cargo:rerun-if-changed={}", lib_so.display());
    let api_include_dir = sdk.include_dir().join("ray").join("api");
    println!("cargo:rerun-if-changed={}", api_include_dir.display());
    let patch_info_h = api_include_dir.join("patch_info.h");
    if patch_info_h.is_file() {
        println!("cargo:rerun-if-changed={}", patch_info_h.display());
    }
    println!("cargo:rerun-if-changed=wrapper/ray_c.h");
    println!("cargo:rerun-if-changed=wrapper/ray_private_abi.h");
    println!("cargo:rerun-if-changed=wrapper/ray_c.cc");
    println!("cargo:rerun-if-changed=wrapper/ray_worker_export.cc");
    println!("cargo:rerun-if-changed=build.rs");
    println!("cargo:rerun-if-env-changed=RAY_CPP_DIR");
    println!("cargo:rerun-if-env-changed=RAY_VERSION");
    println!("cargo:rerun-if-env-changed=RAYRUST_CACHE_DIR");
    println!("cargo:rerun-if-env-changed=RAYRUST_DOWNLOAD");
    println!("cargo:rerun-if-env-changed=HOME");
    println!("cargo:rerun-if-env-changed=PWD");
    println!("cargo:rerun-if-env-changed=PATH");
    println!("cargo:rerun-if-env-changed=PYTHONPATH");
}
