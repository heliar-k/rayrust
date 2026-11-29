fn main() {
    let sdk = rayrust_build::resolve_or_download();
    rayrust_build::emit_rerun_directives();
    if std::env::var("CARGO_CFG_TARGET_OS").as_deref() == Ok("linux") {
        // 只用 RUNPATH（不加 `--disable-new-dtags`）：RUNPATH 会先查 LD_LIBRARY_PATH，
        // 用户仍然能换掉 SDK；降级成 RPATH 会让烘焙进去的路径优先于用户环境变量。
        println!(
            "cargo:rustc-link-arg=-Wl,-rpath,{}",
            sdk.lib_dir().display()
        );
    } else {
        println!(
            "cargo:warning=No RPATH set on this target OS; on macOS set DYLD_LIBRARY_PATH, \
             on Windows add the SDK directory to PATH"
        );
    }
}
