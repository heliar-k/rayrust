# Dual-Track Ray C++ SDK Compatibility and Patch ABI Handshake

`rayrust` supports both the unmodified PyPI `ray-cpp` SDK (`>= 2.56.1`) and the companion `ray-cpp` patched SDK through one unified Rust public API, while enforcing an exact build-time and runtime patch-revision handshake (`RAY_CPP_PATCH_REV` / `ray_cpp_patch_rev()`).

When built against the Official SDK (`Patch Revision = 0`), every Rust API symbol remains present and compilable; operations that depend on patched C++ SDK behavior return `RayError::Unsupported` at runtime, and callers can inspect `Ray::sdk_patch_rev()`. `rayrust-build` remains limited to public PyPI wheel downloads so private registry credentials stay outside the open-source build helper; CI and local deployments fetch and verify patched archives externally and supply them via `RAY_CPP_DIR` or by replacing the environment's `ray/cpp` directory. Because patch `0002` extends `PlacementGroupCreationOptions`, `CallOptions`, and `ActorCreationOptions` in place without changing C++ mangled symbol names, `rayrust-sys` rejects unversioned legacy patched SDKs (`PATCH_REV < 4`) at build time and refuses to start if the runtime `libray_api.so` patch revision differs from the build-time patch revision.

## Considered Options

- **Require the Patched SDK exclusively**: simpler wrapper code, but breaks open-source builds and GitHub Actions users who install `ray-cpp` from PyPI.
- **Gate patched APIs behind Cargo features or `#[cfg]`**: hides unavailable APIs at compile time, but fractures downstream call sites and documentation between Official SDK and Patched SDK builds.
- **Probe individual patch features without an explicit revision symbol**: avoids touching `ray-cpp`, but relies on unstripped `.symtab` local symbols for layout-changing patches and silently fails to guard future patches.
- **Add private GitLab package download logic into `rayrust-build`**: centralizes downloading, but couples the open-source crate to internal registry authentication and URL layouts.

## Consequences

- Every patched `ray-cpp` build consumed by `rayrust` must be `PATCH_REV >= 4` so `<ray/api/patch_info.h>` defines `RAY_CPP_PATCH_REV` and `libray_api.so` exports `ray_cpp_patch_rev@@VERSION_1.0`.
- Mixing a binary compiled against an Official SDK with a Patched `libray_api.so` (or vice versa, or across different patch revisions) fails deterministically during `ray_init` and worker callback entry even when `kRayVersion` is stripped from `.symtab`.
- GitLab CI maintains both Official SDK and Patched SDK build and cluster E2E jobs (fetching patched archives via `CI_JOB_TOKEN`), while GitHub Actions continues to verify the Official SDK track.
