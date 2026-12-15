# rayrust

Rust SDK for Ray distributed computing, wrapping the Ray C++ SDK through a C ABI layer.

## Language

**Official SDK**:
The unmodified Ray C++ SDK distributed via PyPI `ray-cpp` or `ray[cpp]` wheels (`>= 2.56.1`), carrying no custom **Patch Revision**.
_Avoid_: Vanilla SDK, stock SDK, upstream wheel

**Patched SDK**:
A Ray C++ SDK archive built from the companion `ray-cpp` repository with project patches applied and a positive **Patch Revision** embedded in both its headers and `libray_api.so`.
_Avoid_: Custom SDK, private wheel, forked SDK

**Patch Revision**:
A positive integer (`>= 4`) identifying the exact patch set built into a **Patched SDK**, verified between build-time headers and runtime `libray_api.so`. Absent (`None` / `0`) on an **Official SDK**.
_Avoid_: Patch level, ABI tag, patch version

**Dual-Track Compatibility**:
The build and runtime model in which `rayrust` compiles and runs against both the **Official SDK** and the **Patched SDK** while exposing one unified Rust API; operations that require a **Patched SDK** return an unsupported error when built against the **Official SDK**.
_Avoid_: Feature gating, optional build mode
