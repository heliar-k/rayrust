fn main() {
    let sdk = rayrust_build::resolve_or_download();
    rayrust_build::emit_rerun_directives();
    if std::env::var("CARGO_CFG_TARGET_OS").as_deref() == Ok("linux") {
        // 只用 RUNPATH（不加 `--disable-new-dtags`）：动态链接器先查 LD_LIBRARY_PATH 再查 RUNPATH，
        // 用户仍然能通过 LD_LIBRARY_PATH 换掉 SDK；降级成 RPATH 会让构建期写入的路径优先于环境变量。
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
