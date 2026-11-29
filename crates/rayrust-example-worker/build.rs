fn main() {
    let sdk = rayrust_build::resolve_or_download();
    let lib_dir = sdk.lib_dir();

    rayrust_build::emit_rerun_directives();

    println!("cargo:rerun-if-changed=build.rs");
    println!("cargo:rustc-link-search=native={}", lib_dir.display());

    // ── 链接参数 ────────────────────────────────────────────
    //
    // 这一整块都按 GNU ld 写：`-Wl,-rpath`、`-Wl,--disable-new-dtags`、
    // `-Wl,--no-as-needed` 在 macOS 的 ld64 与 MSVC 的 link.exe 上都不存在，
    // 放在门控外会让非 Linux 目标直接在链接期失败。
    let target_os = std::env::var("CARGO_CFG_TARGET_OS").unwrap_or_default();
    if target_os == "linux" {
        // Ray's default_worker dlopens librayrust_worker.so. The dynamic linker
        // resolves NEEDED libs using the loaded .so's RUNPATH.
        //
        // Two entries, searched in order:
        //   1. $ORIGIN — .so's own directory (deployment: copy libray_api.so alongside)
        //   2. absolute path to ray/cpp/lib (dev: same machine builds and runs)
        //
        // 用默认的 DT_RUNPATH（不加 `--disable-new-dtags`）：RUNPATH 排在
        // LD_LIBRARY_PATH 之后，用户仍然可以换掉 SDK；降级成 RPATH 会把它烘焙的
        // 路径放在用户环境变量前面。代价是开发机构建的产物里会带上那个绝对路径。
        println!("cargo:rustc-link-arg-cdylib=-Wl,-rpath,$ORIGIN");
        println!("cargo:rustc-link-arg=-Wl,-rpath,{}", lib_dir.display());

        // Force libray_api.so into NEEDED.
        // Without --no-as-needed, the linker may drop libray_api.so from
        // the NEEDED list because no Rust code directly references its symbols.
        println!("cargo:rustc-link-arg-cdylib=-Wl,--no-as-needed");
        println!("cargo:rustc-link-arg-cdylib=-lray_api");
        println!("cargo:rustc-link-arg-cdylib=-Wl,--as-needed");
    } else {
        println!(
            "cargo:warning=rayrust-example-worker: linking against libray_api is only \
             implemented for linux; the {target_os} cdylib will be built without it"
        );
    }
}
