/// Private ABI declarations, build-time layout assertions, runtime `dlsym`
/// symbol resolution, and ELF `kRayVersion` verification for `rayrust-sys`
/// (targets Ray >= 2.56.1).
///
/// Public headers shipped in `ray-cpp` (`include/ray/api.h`, `include/ray/api/*.h`)
/// omit internal classes (`Buffer`, `ObjectID`, `Status`, `RayObject`,
/// `CoreWorker`, `GlobalStateAccessor`, `ProcessHelper`, `AbstractRayRuntime`)
/// and internal functions (`GetFunctionManager`, `CoreWorkerProcess`, etc.).
/// This header isolates every non-public declaration in one place:
/// - `_GLIBCXX_USE_CXX11_ABI` is probed from `libray_api.so` by `build.rs` and
///   verified here with `static_assert`.
/// - Minimal layout stand-ins carry compile-time `static_assert` checks.
/// - All 25 non-public `libray_api.so` symbols are resolved at runtime via
///   `dlsym`, leaving zero undefined private C++ symbols in `libray_c.a`.
/// - On Linux, `_ZL11kRayVersion` (`src/ray/common/constants.h:68`, referenced
///   at `src/ray/core_worker/core_worker_process.cc:780-785`) is read from the
///   loaded `libray_api.so` ELF64 `.symtab` section and compared against
///   `RAYRUST_BUILD_RAY_VERSION`.

#pragma once

#if !defined(RAYRUST_GLIBCXX_CXX11_ABI)
#error "RAYRUST_GLIBCXX_CXX11_ABI must be defined by build.rs"
#endif

#if !defined(RAYRUST_BUILD_RAY_VERSION)
#error "RAYRUST_BUILD_RAY_VERSION must be defined by build.rs"
#endif

#if !defined(RAYRUST_BUILD_RAY_CPP_PATCH_REV)
#error "RAYRUST_BUILD_RAY_CPP_PATCH_REV must be defined by build.rs"
#endif

#include <ray/api.h>

#if RAYRUST_BUILD_RAY_CPP_PATCH_REV > 0
#if !defined(RAY_CPP_PATCH_REV)
#error "RAYRUST_BUILD_RAY_CPP_PATCH_REV > 0 but <ray/api.h> did not define RAY_CPP_PATCH_REV"
#endif
static_assert(RAY_CPP_PATCH_REV == RAYRUST_BUILD_RAY_CPP_PATCH_REV,
              "RAY_CPP_PATCH_REV header macro does not match RAYRUST_BUILD_RAY_CPP_PATCH_REV");
#else
#if defined(RAY_CPP_PATCH_REV)
#error "RAYRUST_BUILD_RAY_CPP_PATCH_REV == 0 but <ray/api.h> defines RAY_CPP_PATCH_REV"
#endif
#endif
#include <ray/api/function_manager.h>
#include <ray/api/ray_exception.h>
#include <ray/api/ray_runtime.h>

#include <algorithm>
#include <atomic>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <cstring>
#include <dlfcn.h>
#include <fstream>
#include <functional>
#include <memory>
#include <mutex>
#include <new>
#include <optional>
#include <string>
#include <type_traits>
#include <vector>

#ifdef __linux__
#include <elf.h>
#endif

#ifdef __GLIBCXX__
static_assert(
    _GLIBCXX_USE_CXX11_ABI == RAYRUST_GLIBCXX_CXX11_ABI,
    "_GLIBCXX_USE_CXX11_ABI does not match RAYRUST_GLIBCXX_CXX11_ABI probed by build.rs");
#if INTPTR_MAX == INT64_MAX
#if RAYRUST_GLIBCXX_CXX11_ABI == 0
static_assert(sizeof(std::string) == sizeof(void *),
              "legacy libstdc++ std::string must be pointer-sized on 64-bit targets");
#elif RAYRUST_GLIBCXX_CXX11_ABI == 1
static_assert(sizeof(std::string) == 4 * sizeof(void *),
              "cxx11 libstdc++ std::string must be 32 bytes on 64-bit targets");
#else
#error "RAYRUST_GLIBCXX_CXX11_ABI must be 0 or 1"
#endif
#endif
#endif

// `RayIntentionalSystemExitException` 定义在 `cpp/src/ray/runtime/abstract_ray_runtime.h`，
// wheel 只带 `include/ray/api/*`，这里按上游定义声明：继承 `RayException`，无新增数据成员。
//
// libstdc++ 在两份 `type_info` 地址不同且 `__GXX_MERGED_TYPEINFO_NAMES == 0` 时按 mangled name
// `N3ray8internal33RayIntentionalSystemExitExceptionE` 匹配 `GetExecuteResult` 的
// `catch (RayIntentionalSystemExitException &)`（`cpp/src/ray/runtime/task/task_executor.cc:97-100`）；
// 下面的三条 `static_assert` 约束基类、大小与对齐。
namespace ray {
namespace internal {
class RayIntentionalSystemExitException : public RayException {
public:
    explicit RayIntentionalSystemExitException(const std::string &msg) : RayException(msg) {}
};

static_assert(std::is_base_of_v<RayException, RayIntentionalSystemExitException>,
              "RayIntentionalSystemExitException must derive from ray::internal::RayException");
static_assert(sizeof(RayIntentionalSystemExitException) == sizeof(RayException),
              "RayIntentionalSystemExitException must match sizeof(RayException)");
static_assert(alignof(RayIntentionalSystemExitException) == alignof(RayException),
              "RayIntentionalSystemExitException must match alignof(RayException)");
}  // namespace internal
}  // namespace ray

namespace ray {

/// Stand-in for `ray::Buffer` (`src/ray/common/buffer.h:30-57`): pure virtual
/// base with four const accessors and a virtual destructor.
class __attribute__((visibility("hidden"))) Buffer {
public:
    Buffer() = default;
    virtual uint8_t *Data() const = 0;
    virtual size_t Size() const = 0;
    virtual bool OwnsData() const = 0;
    virtual bool IsPlasmaBuffer() const = 0;
    virtual ~Buffer() = default;
    Buffer(const Buffer &) = delete;
    Buffer &operator=(const Buffer &) = delete;
};

static_assert(sizeof(ray::Buffer) == sizeof(void *),
              "ray::Buffer stand-in does not match the SDK layout");

#pragma pack(push, 1)
/// `ray::BaseID<T>`（`src/ray/common/id.h:85-112`）的替身：`#pragma pack(1)` 下偏移 0 是
/// `mutable size_t hash_`，偏移 `sizeof(size_t)` 是 `uint8_t id_[KLength]`。`JobID`（4 字节）、
/// `ActorID`（16 字节）、`PlacementGroupID`（18 字节）、`TaskID`（24 字节）、`WorkerID` 与
/// `ObjectID`（各 28 字节）只有 `kLength` 不同，布局完全一致。
template <typename Tag, size_t KLength>
class __attribute__((visibility("hidden"))) BaseID {
public:
    static constexpr size_t kLength = KLength;

    constexpr BaseID() noexcept : hash_(0), id_{} {}

    BaseID(const char *data, size_t len) noexcept : hash_(0), id_{} {
        // `id_` 是 packed（align 1）的 ABI 关键布局里的固定字节数组；`len` 超出会写穿到对象
        // 之外，且仍然满足下面每一条只检查类型的 static_assert。
        // 当前调用点都先经 `check_*_id` 的 `len == kLength`，这里是最后一道防线。
        if (data != nullptr && len <= kLength) {
            std::memcpy(id_, data, len);
        }
    }

    /// 与上游 `BaseID::IsNil()`（`src/ray/common/id.h:119-124`）同一判定：全部字节都是 `0xFF`。
    bool IsNil() const noexcept {
        for (size_t i = 0; i < kLength; ++i) {
            if (id_[i] != 0xFF) return false;
        }
        return true;
    }

    std::string Binary() const {
        return std::string(reinterpret_cast<const char *>(id_), kLength);
    }

    static constexpr bool verify_field_offsets() noexcept {
        return offsetof(BaseID, hash_) == 0 &&
               offsetof(BaseID, id_) == sizeof(size_t);
    }

private:
    mutable size_t hash_;
    uint8_t id_[kLength];
};

struct ObjectIDTag {};
struct JobIDTag {};
struct ActorIDTag {};
struct PlacementGroupIDTag {};
struct TaskIDTag {};
struct WorkerIDTag {};

using ObjectID = BaseID<ObjectIDTag, 28>;
using JobID = BaseID<JobIDTag, 4>;
using ActorID = BaseID<ActorIDTag, 16>;
using PlacementGroupID = BaseID<PlacementGroupIDTag, 18>;
using TaskID = BaseID<TaskIDTag, 24>;
using WorkerID = BaseID<WorkerIDTag, 28>;
#pragma pack(pop)

template <typename Tag, size_t KLength>
constexpr bool verify_base_id_layout() noexcept {
    return std::is_standard_layout_v<BaseID<Tag, KLength>> &&
           alignof(BaseID<Tag, KLength>) == 1 &&
           sizeof(BaseID<Tag, KLength>) == KLength + sizeof(size_t) &&
           BaseID<Tag, KLength>::verify_field_offsets();
}

static_assert(verify_base_id_layout<ObjectIDTag, 28>(),
              "ray::ObjectID stand-in must be standard-layout, 1-byte packed, 28 + sizeof(size_t) bytes, "
              "with hash_ at 0 and id_ at sizeof(size_t)");
static_assert(verify_base_id_layout<JobIDTag, 4>(),
              "ray::JobID stand-in must be standard-layout, 1-byte packed, 4 + sizeof(size_t) bytes, "
              "with hash_ at 0 and id_ at sizeof(size_t)");
static_assert(verify_base_id_layout<ActorIDTag, 16>(),
              "ray::ActorID stand-in must be standard-layout, 1-byte packed, 16 + sizeof(size_t) bytes, "
              "with hash_ at 0 and id_ at sizeof(size_t)");
static_assert(verify_base_id_layout<PlacementGroupIDTag, 18>(),
              "ray::PlacementGroupID stand-in must be standard-layout, 1-byte packed, 18 + sizeof(size_t) bytes, "
              "with hash_ at 0 and id_ at sizeof(size_t)");
static_assert(verify_base_id_layout<TaskIDTag, 24>(),
              "ray::TaskID stand-in must be standard-layout, 1-byte packed, 24 + sizeof(size_t) bytes, "
              "with hash_ at 0 and id_ at sizeof(size_t)");
static_assert(verify_base_id_layout<WorkerIDTag, 28>(),
              "ray::WorkerID stand-in must be standard-layout, 1-byte packed, 28 + sizeof(size_t) bytes, "
              "with hash_ at 0 and id_ at sizeof(size_t)");

static_assert(sizeof(ray::JobID) == 12, "ray::JobID must be 12 bytes (returned in %rax + %edx)");
static_assert(sizeof(ray::PlacementGroupID) == 26,
              "ray::PlacementGroupID must be 26 bytes (returned via sret)");

/// Stand-in for `ray::Status` (`src/ray/common/status.h:285-524`)。
///
/// 布局已对实际的 `libray_api.so` 验证（反汇编 `_ZN3ray6StatusC1ENS_10StatusCodeERKSsNS_14SourceLocationEi`
/// 与 `_ZN3ray6StatusD1Ev`，Ray 2.56.1 manylinux2014）：`Status` 只含指向堆上 `State` 的
/// 一个裸指针；`State` 是 0x30 字节的 `{code, std::string msg, SourceLocation, int}`，
/// 生命周期由 `CopyFrom`/`D1` 全局函数独占管理。Arrow 风格的 `std::shared_ptr<State>`
/// 成员在这里不成立。
///
/// 保留用户声明的非平凡析构函数维持 Itanium C++ ABI 的隐藏返回槽约定（`sret` 在
/// `%rdi`），`CoreWorker::Put` 与 `CoreWorker::CancelTask` 都需要它；`~Status()` 通过
/// dlsym 解析的 `_ZN3ray6StatusD1Ev` 释放 `state_`，不会产生未定义符号。
class __attribute__((visibility("hidden"))) Status {
public:
    Status() noexcept : state_(nullptr) {}
    inline ~Status();

    Status(const Status &) = delete;
    Status &operator=(const Status &) = delete;

    bool ok() const noexcept { return state_ == nullptr; }
    inline std::string ToString() const;

private:
    struct State;
    State *state_;
};

static_assert(sizeof(ray::Status) == sizeof(void *),
              "ray::Status stand-in does not match the SDK layout");
static_assert(!std::is_trivially_destructible_v<ray::Status>,
              "ray::Status must remain non-trivially destructible for Itanium sret ABI");

struct __attribute__((visibility("hidden"))) OpaqueObjectReference {};

/// Stand-in for `ray::RayObject` (`src/ray/common/ray_object.h`) on Ray >= 2.56.1
/// (136 bytes with `tensor_transport_` and `direct_transport_metadata_`).
class __attribute__((visibility("hidden"))) RayObject {
public:
    RayObject(std::shared_ptr<Buffer> data, std::shared_ptr<Buffer> metadata)
        : data_(std::move(data)), metadata_(std::move(metadata)) {}

    ~RayObject() = default;

    /// 成员偏移必须与上游一致：`ray_c.cc` 构造这个替身后按引用传给真正的
    /// `CoreWorker::Put`，后者按上游的偏移读字段。只断言总字节数不够——
    /// 同样凑出相同字节数的成员排列有多种，上游重排成员时总字节数不变、编译照样通过，
    /// 运行时却把每个 `put_xlang` 的字段读错位。
    ///
    /// 最后两个偏移依赖 `_GLIBCXX_USE_CXX11_ABI`：`std::optional<std::string>` 在旧
    /// ABI 下是 16 字节、cxx11 ABI 下是 40 字节，`sizeof` 分别是 136 与 184（实测）。
    static constexpr bool verify_field_offsets() noexcept {
        return offsetof(RayObject, data_) == 0 &&
               offsetof(RayObject, data_factory_) == 16 &&
               offsetof(RayObject, metadata_) == 48 &&
               offsetof(RayObject, nested_refs_) == 64 &&
               offsetof(RayObject, has_data_copy_) == 88 &&
               offsetof(RayObject, accessed_) == 89 &&
               offsetof(RayObject, creation_time_nanos_) == 96 &&
               offsetof(RayObject, tensor_transport_) == 104 &&
               offsetof(RayObject, direct_transport_metadata_) ==
                   (RAYRUST_GLIBCXX_CXX11_ABI ? 144 : 120);
    }

private:
    std::shared_ptr<Buffer> data_;
    std::function<const std::shared_ptr<Buffer>()> data_factory_ = nullptr;
    std::shared_ptr<Buffer> metadata_;
    std::vector<OpaqueObjectReference> nested_refs_;
    bool has_data_copy_ = false;
    bool accessed_ = false;
    int64_t creation_time_nanos_ = 0;
    std::optional<std::string> tensor_transport_;
    std::optional<std::string> direct_transport_metadata_;
};

static_assert(sizeof(ray::RayObject) == (RAYRUST_GLIBCXX_CXX11_ABI ? 184 : 136),
              "ray::RayObject stand-in size must match the SDK layout for this "
              "_GLIBCXX_USE_CXX11_ABI (136 with the legacy ABI, 184 with the cxx11 ABI)");
static_assert(ray::RayObject::verify_field_offsets(),
              "ray::RayObject stand-in field order must match the upstream layout "
              "(src/ray/common/ray_object.h)");

}  // namespace ray

namespace ray::core {
class CoreWorker;
class TaskSpecification;

/// `ray::core::WorkerType`（`src/ray/common/grpc_common.h`）。`GetWorkerType()` 返回这个枚举的
/// `int32_t` 值，这里只用到 `WORKER` 与 `DRIVER` 两个分支的判定。
enum WorkerType : int32_t {
    WORKER = 0,
    DRIVER = 1,
    SPILL_WORKER = 2,
    RESTORE_WORKER = 3,
};

/// `ray::core::WorkerContext`（`src/ray/core_worker/worker_context.h`）只做不完整类型声明：
/// 全部访问都经 `dlsym` 解析的成员函数完成，不依赖成员偏移。
class WorkerContext;
}  // namespace ray::core

namespace ray::internal {
class LocalModeRayRuntime;
class NativeRayRuntime;
}  // namespace ray::internal

namespace ray::gcs {
class GlobalStateAccessor;
}  // namespace ray::gcs

namespace ray::internal {
/// `ProcessHelper` (`cpp/src/ray/util/process_helper.h:28-52`) has no virtual
/// methods and no non-static data members.
class ProcessHelper {};

/// `AbstractRayRuntime` (`cpp/src/ray/runtime/abstract_ray_runtime.h:41-131`)
/// inherits publicly from `RayRuntime`.
class AbstractRayRuntime : public RayRuntime {};
}  // namespace ray::internal

namespace rayrust_abi {

/// Self-contained `ray::Buffer` backed by `std::vector<uint8_t>`.
class __attribute__((visibility("hidden"))) OwnedRayBuffer final : public ray::Buffer {
public:
    OwnedRayBuffer(const uint8_t *src, size_t len) : bytes_(src, src + len) {}

    uint8_t *Data() const override {
        return const_cast<uint8_t *>(bytes_.data());
    }
    size_t Size() const override { return bytes_.size(); }
    bool OwnsData() const override { return true; }
    bool IsPlasmaBuffer() const override { return false; }

private:
    std::vector<uint8_t> bytes_;
};

// ─── Private symbol table (25 symbols in libray_api.so) ───────

inline constexpr const char *kSymGetFunctionManager =
    "_ZN3ray8internal18GetFunctionManagerEv";
inline constexpr const char *kHumanGetFunctionManager =
    "ray::internal::GetFunctionManager()";

inline constexpr const char *kSymAbstractRayRuntimeGetInstance =
    "_ZN3ray8internal18AbstractRayRuntime11GetInstanceEv";
inline constexpr const char *kHumanAbstractRayRuntimeGetInstance =
    "ray::internal::AbstractRayRuntime::GetInstance()";

inline constexpr const char *kSymAbstractRayRuntimeGetGsa =
    "_ZN3ray8internal18AbstractRayRuntime22GetGlobalStateAccessorEv";
inline constexpr const char *kHumanAbstractRayRuntimeGetGsa =
    "ray::internal::AbstractRayRuntime::GetGlobalStateAccessor()";

#if RAYRUST_GLIBCXX_CXX11_ABI == 0
inline constexpr const char *kSymProcessHelperCreateGsa =
    "_ZN3ray8internal13ProcessHelper25CreateGlobalStateAccessorERKSsi";
inline constexpr const char *kSymGlobalStateAccessorGetInternalKV =
    "_ZN3ray3gcs19GlobalStateAccessor13GetInternalKVERKSsS3_";
inline constexpr const char *kSymStatusToString =
    "_ZNK3ray6Status8ToStringEv";
#else
inline constexpr const char *kSymProcessHelperCreateGsa =
    "_ZN3ray8internal13ProcessHelper25CreateGlobalStateAccessorERKNSt7__cxx1112basic_stringIcSt11char_traitsIcESaIcEEEi";
inline constexpr const char *kSymGlobalStateAccessorGetInternalKV =
    "_ZN3ray3gcs19GlobalStateAccessor13GetInternalKVERKNSt7__cxx1112basic_stringIcSt11char_traitsIcESaIcEEES9_";
inline constexpr const char *kSymStatusToString =
    "_ZNK3ray6Status8ToStringB5cxx11Ev";
#endif

inline constexpr const char *kHumanProcessHelperCreateGsa =
    "ray::internal::ProcessHelper::CreateGlobalStateAccessor(const std::string &, int)";
inline constexpr const char *kHumanGlobalStateAccessorGetInternalKV =
    "ray::gcs::GlobalStateAccessor::GetInternalKV(const std::string &, const std::string &)";

inline constexpr const char *kSymGlobalStateAccessorDtor =
    "_ZN3ray3gcs19GlobalStateAccessorD1Ev";
inline constexpr const char *kHumanGlobalStateAccessorDtor =
    "ray::gcs::GlobalStateAccessor::~GlobalStateAccessor()";

inline constexpr const char *kSymCoreWorkerProcessIsInitialized =
    "_ZN3ray4core17CoreWorkerProcess13IsInitializedEv";
inline constexpr const char *kHumanCoreWorkerProcessIsInitialized =
    "ray::core::CoreWorkerProcess::IsInitialized()";

inline constexpr const char *kSymCoreWorkerProcessGetCoreWorker =
    "_ZN3ray4core17CoreWorkerProcess13GetCoreWorkerEv";
inline constexpr const char *kHumanCoreWorkerProcessGetCoreWorker =
    "ray::core::CoreWorkerProcess::GetCoreWorker()";

inline constexpr const char *kSymCoreWorkerPut =
    "_ZN3ray4core10CoreWorker3PutERKNS_9RayObjectERKSt6vectorINS_8ObjectIDESaIS6_EEPS6_";
inline constexpr const char *kHumanCoreWorkerPut =
    "ray::core::CoreWorker::Put(const ray::RayObject &, const std::vector<ray::ObjectID> &, ray::ObjectID *)";

inline constexpr const char *kSymCoreWorkerCancelTask =
    "_ZN3ray4core10CoreWorker10CancelTaskERKNS_8ObjectIDEbb";
inline constexpr const char *kHumanCoreWorkerCancelTask =
    "ray::core::CoreWorker::CancelTask(const ray::ObjectID &, bool, bool)";

inline constexpr const char *kSymStatusDtor = "_ZN3ray6StatusD1Ev";
inline constexpr const char *kHumanStatusDtor = "ray::Status::~Status()";
inline constexpr const char *kHumanStatusToString = "ray::Status::ToString() const";

// 运行时上下文查询用到的私有符号。`GetWorkerContext()` 按 `runtime->IsLocalMode()` 二选一，
// 不经虚函数表槽位。
inline constexpr const char *kSymNativeRayRuntimeGetWorkerContext =
    "_ZN3ray8internal16NativeRayRuntime16GetWorkerContextEv";
inline constexpr const char *kHumanNativeRayRuntimeGetWorkerContext =
    "ray::internal::NativeRayRuntime::GetWorkerContext()";
inline constexpr const char *kSymLocalModeRayRuntimeGetWorkerContext =
    "_ZN3ray8internal19LocalModeRayRuntime16GetWorkerContextEv";
inline constexpr const char *kHumanLocalModeRayRuntimeGetWorkerContext =
    "ray::internal::LocalModeRayRuntime::GetWorkerContext()";
inline constexpr const char *kSymWorkerContextGetWorkerType =
    "_ZNK3ray4core13WorkerContext13GetWorkerTypeEv";
inline constexpr const char *kHumanWorkerContextGetWorkerType =
    "ray::core::WorkerContext::GetWorkerType() const";
inline constexpr const char *kSymWorkerContextGetWorkerID =
    "_ZNK3ray4core13WorkerContext11GetWorkerIDEv";
inline constexpr const char *kHumanWorkerContextGetWorkerID =
    "ray::core::WorkerContext::GetWorkerID() const";
inline constexpr const char *kSymWorkerContextGetCurrentJobID =
    "_ZNK3ray4core13WorkerContext15GetCurrentJobIDEv";
inline constexpr const char *kHumanWorkerContextGetCurrentJobID =
    "ray::core::WorkerContext::GetCurrentJobID() const";
inline constexpr const char *kSymWorkerContextGetCurrentTaskID =
    "_ZNK3ray4core13WorkerContext16GetCurrentTaskIDEv";
inline constexpr const char *kHumanWorkerContextGetCurrentTaskID =
    "ray::core::WorkerContext::GetCurrentTaskID() const";
inline constexpr const char *kSymWorkerContextGetCurrentActorID =
    "_ZNK3ray4core13WorkerContext17GetCurrentActorIDEv";
inline constexpr const char *kHumanWorkerContextGetCurrentActorID =
    "ray::core::WorkerContext::GetCurrentActorID() const";
inline constexpr const char *kSymWorkerContextGetCurrentPlacementGroupId =
    "_ZNK3ray4core13WorkerContext26GetCurrentPlacementGroupIdEv";
inline constexpr const char *kHumanWorkerContextGetCurrentPlacementGroupId =
    "ray::core::WorkerContext::GetCurrentPlacementGroupId() const";
inline constexpr const char *kSymWorkerContextShouldCaptureChildTasksInPlacementGroup =
    "_ZNK3ray4core13WorkerContext39ShouldCaptureChildTasksInPlacementGroupEv";
inline constexpr const char *kHumanWorkerContextShouldCaptureChildTasksInPlacementGroup =
    "ray::core::WorkerContext::ShouldCaptureChildTasksInPlacementGroup() const";
inline constexpr const char *kSymWorkerContextGetCurrentTask =
    "_ZNK3ray4core13WorkerContext14GetCurrentTaskEv";
inline constexpr const char *kHumanWorkerContextGetCurrentTask =
    "ray::core::WorkerContext::GetCurrentTask() const";
inline constexpr const char *kSymCoreWorkerIsTaskCanceled =
    "_ZNK3ray4core10CoreWorker14IsTaskCanceledERKNS_6TaskIDE";
inline constexpr const char *kHumanCoreWorkerIsTaskCanceled =
    "ray::core::CoreWorker::IsTaskCanceled(const ray::TaskID &) const";

#if RAYRUST_GLIBCXX_CXX11_ABI == 0
inline constexpr const char *kSymTaskSpecificationGetName =
    "_ZNK3ray17TaskSpecification7GetNameEv";
inline constexpr const char *kSymCoreWorkerGetActorName =
    "_ZNK3ray4core10CoreWorker12GetActorNameEv";
#else
inline constexpr const char *kSymTaskSpecificationGetName =
    "_ZNK3ray17TaskSpecification7GetNameB5cxx11Ev";
inline constexpr const char *kSymCoreWorkerGetActorName =
    "_ZNK3ray4core10CoreWorker12GetActorNameB5cxx11Ev";
#endif
inline constexpr const char *kHumanTaskSpecificationGetName =
    "ray::TaskSpecification::GetName() const";
inline constexpr const char *kHumanCoreWorkerGetActorName = "ray::core::CoreWorker::GetActorName() const";

struct PrivateSymbolDescriptor {
    const char *mangled;
    const char *human;
};

inline constexpr PrivateSymbolDescriptor kPrivateSymbols[25] = {
    {kSymGetFunctionManager, kHumanGetFunctionManager},
    {kSymAbstractRayRuntimeGetInstance, kHumanAbstractRayRuntimeGetInstance},
    {kSymAbstractRayRuntimeGetGsa, kHumanAbstractRayRuntimeGetGsa},
    {kSymProcessHelperCreateGsa, kHumanProcessHelperCreateGsa},
    {kSymGlobalStateAccessorGetInternalKV, kHumanGlobalStateAccessorGetInternalKV},
    {kSymGlobalStateAccessorDtor, kHumanGlobalStateAccessorDtor},
    {kSymCoreWorkerProcessIsInitialized, kHumanCoreWorkerProcessIsInitialized},
    {kSymCoreWorkerProcessGetCoreWorker, kHumanCoreWorkerProcessGetCoreWorker},
    {kSymCoreWorkerPut, kHumanCoreWorkerPut},
    {kSymCoreWorkerCancelTask, kHumanCoreWorkerCancelTask},
    {kSymStatusDtor, kHumanStatusDtor},
    {kSymStatusToString, kHumanStatusToString},
    {kSymNativeRayRuntimeGetWorkerContext, kHumanNativeRayRuntimeGetWorkerContext},
    {kSymLocalModeRayRuntimeGetWorkerContext, kHumanLocalModeRayRuntimeGetWorkerContext},
    {kSymWorkerContextGetWorkerType, kHumanWorkerContextGetWorkerType},
    {kSymWorkerContextGetWorkerID, kHumanWorkerContextGetWorkerID},
    {kSymWorkerContextGetCurrentJobID, kHumanWorkerContextGetCurrentJobID},
    {kSymWorkerContextGetCurrentTaskID, kHumanWorkerContextGetCurrentTaskID},
    {kSymWorkerContextGetCurrentActorID, kHumanWorkerContextGetCurrentActorID},
    {kSymWorkerContextGetCurrentPlacementGroupId, kHumanWorkerContextGetCurrentPlacementGroupId},
    {kSymWorkerContextShouldCaptureChildTasksInPlacementGroup,
     kHumanWorkerContextShouldCaptureChildTasksInPlacementGroup},
    {kSymWorkerContextGetCurrentTask, kHumanWorkerContextGetCurrentTask},
    {kSymCoreWorkerIsTaskCanceled, kHumanCoreWorkerIsTaskCanceled},
    {kSymTaskSpecificationGetName, kHumanTaskSpecificationGetName},
    {kSymCoreWorkerGetActorName, kHumanCoreWorkerGetActorName},
};

inline const char *human_name_for_symbol(const char *mangled_name) {
    for (const auto &entry : kPrivateSymbols) {
        if (std::strcmp(entry.mangled, mangled_name) == 0) {
            return entry.human;
        }
    }
    return mangled_name;
}

struct SdkLibraryInfo {
    void *handle = RTLD_DEFAULT;
    std::string path;
    bool has_file_path = false;
};

inline const SdkLibraryInfo &sdk_library() {
    static SdkLibraryInfo info = []() {
        SdkLibraryInfo out;
        Dl_info dl_info{};
        if (dladdr(reinterpret_cast<const void *>(&ray::IsInitialized), &dl_info) != 0 &&
            dl_info.dli_fname != nullptr && dl_info.dli_fname[0] != '\0') {
            out.path = dl_info.dli_fname;
            out.has_file_path = true;
            void *opened = dlopen(dl_info.dli_fname, RTLD_LAZY | RTLD_NOLOAD);
            if (opened != nullptr) {
                out.handle = opened;
            }
        } else {
            out.path = "<unknown libray_api.so>";
        }
        return out;
    }();
    return info;
}

inline void *resolve_private_symbol(const char *mangled_name,
                                    const char *human_name,
                                    std::string &err_out) {
    const auto &lib = sdk_library();
    void *sym = dlsym(lib.handle, mangled_name);
    if (sym == nullptr && lib.handle != RTLD_DEFAULT) {
        sym = dlsym(RTLD_DEFAULT, mangled_name);
    }
    if (sym == nullptr) {
        err_out = std::string("missing private Ray symbol ") + human_name + " (" +
                  mangled_name + ") in loaded SDK library " + lib.path +
                  " (built against Ray C++ SDK " RAYRUST_BUILD_RAY_VERSION ")";
        return nullptr;
    }
    return sym;
}

// ─── Typed function pointer resolvers (Itanium C++ ABI) ───────

using GetFunctionManagerFn = ray::internal::FunctionManager &(*)();
using AbstractRayRuntimeGetInstanceFn =
    std::shared_ptr<ray::internal::AbstractRayRuntime> (*)();
using AbstractRayRuntimeGetGsaFn =
    const std::unique_ptr<ray::gcs::GlobalStateAccessor> &(*)(
        ray::internal::AbstractRayRuntime *);
using GlobalStateAccessorGetInternalKVFn =
    std::unique_ptr<std::string> (*)(ray::gcs::GlobalStateAccessor *,
                                     const std::string &,
                                     const std::string &);
using GlobalStateAccessorDtorFn = void (*)(ray::gcs::GlobalStateAccessor *);
using CoreWorkerProcessIsInitializedFn = bool (*)();
using CoreWorkerProcessGetCoreWorkerFn = ray::core::CoreWorker &(*)();
using CoreWorkerPutFn = ray::Status (*)(ray::core::CoreWorker *,
                                        const ray::RayObject &,
                                        const std::vector<ray::ObjectID> &,
                                        ray::ObjectID *);
using CoreWorkerCancelTaskFn = ray::Status (*)(ray::core::CoreWorker *,
                                               const ray::ObjectID &,
                                               bool,
                                               bool);
using StatusDtorFn = void (*)(ray::Status *);
using StatusToStringFn = std::string (*)(const ray::Status *);

template <typename FnPtr>
struct CachedSymbol {
    // 0 = 未解析，1 = 命中（fn 有效），2 = 未命中（err 有效）
    std::atomic<uint8_t> state{0};
    std::atomic<FnPtr> fn{nullptr};
    std::mutex err_mutex;
    std::string err;
};

template <typename FnPtr>
inline FnPtr resolve_cached(CachedSymbol<FnPtr> &cache,
                            const char *mangled,
                            const char *human,
                            std::string &err_out) {
    uint8_t st = cache.state.load(std::memory_order_acquire);
    if (st == 1) {
        return cache.fn.load(std::memory_order_relaxed);
    }
    if (st == 2) {
        std::lock_guard<std::mutex> lock(cache.err_mutex);
        err_out = cache.err;
        return nullptr;
    }
    // 绝不持有任何互斥锁或 once_flag 调用 dlsym()，避免与持有 glibc dl_load_lock
    // 的 dlopen() 构造器形成循环等待。
    std::string local_err;
    void *raw = resolve_private_symbol(mangled, human, local_err);
    if (raw != nullptr) {
        FnPtr resolved = reinterpret_cast<FnPtr>(raw);
        cache.fn.store(resolved, std::memory_order_relaxed);
        cache.state.store(1, std::memory_order_release);
        return resolved;
    }
    {
        std::lock_guard<std::mutex> lock(cache.err_mutex);
        if (cache.err.empty()) {
            cache.err = local_err;
        }
        err_out = cache.err;
    }
    uint8_t expected = 0;
    cache.state.compare_exchange_strong(
        expected, 2, std::memory_order_release, std::memory_order_acquire);
    return nullptr;
}

inline GetFunctionManagerFn resolve_get_function_manager(std::string &err_out) {
    static CachedSymbol<GetFunctionManagerFn> cache;
    return resolve_cached(
        cache, kSymGetFunctionManager, kHumanGetFunctionManager, err_out);
}

inline AbstractRayRuntimeGetInstanceFn resolve_abstract_runtime_get_instance(
    std::string &err_out) {
    static CachedSymbol<AbstractRayRuntimeGetInstanceFn> cache;
    return resolve_cached(cache,
                          kSymAbstractRayRuntimeGetInstance,
                          kHumanAbstractRayRuntimeGetInstance,
                          err_out);
}

inline AbstractRayRuntimeGetGsaFn resolve_abstract_runtime_get_gsa(
    std::string &err_out) {
    static CachedSymbol<AbstractRayRuntimeGetGsaFn> cache;
    return resolve_cached(
        cache, kSymAbstractRayRuntimeGetGsa, kHumanAbstractRayRuntimeGetGsa, err_out);
}

inline GlobalStateAccessorGetInternalKVFn resolve_gsa_get_internal_kv(
    std::string &err_out) {
    static CachedSymbol<GlobalStateAccessorGetInternalKVFn> cache;
    return resolve_cached(cache,
                          kSymGlobalStateAccessorGetInternalKV,
                          kHumanGlobalStateAccessorGetInternalKV,
                          err_out);
}

inline GlobalStateAccessorDtorFn resolve_gsa_dtor(std::string &err_out) {
    static CachedSymbol<GlobalStateAccessorDtorFn> cache;
    return resolve_cached(cache,
                          kSymGlobalStateAccessorDtor,
                          kHumanGlobalStateAccessorDtor,
                          err_out);
}

inline CoreWorkerProcessIsInitializedFn resolve_core_worker_is_initialized(
    std::string &err_out) {
    static CachedSymbol<CoreWorkerProcessIsInitializedFn> cache;
    return resolve_cached(cache,
                          kSymCoreWorkerProcessIsInitialized,
                          kHumanCoreWorkerProcessIsInitialized,
                          err_out);
}

inline CoreWorkerProcessGetCoreWorkerFn resolve_core_worker_get(std::string &err_out) {
    static CachedSymbol<CoreWorkerProcessGetCoreWorkerFn> cache;
    return resolve_cached(cache,
                          kSymCoreWorkerProcessGetCoreWorker,
                          kHumanCoreWorkerProcessGetCoreWorker,
                          err_out);
}

inline CoreWorkerPutFn resolve_core_worker_put(std::string &err_out) {
    static CachedSymbol<CoreWorkerPutFn> cache;
    return resolve_cached(cache, kSymCoreWorkerPut, kHumanCoreWorkerPut, err_out);
}

inline CoreWorkerCancelTaskFn resolve_core_worker_cancel_task(std::string &err_out) {
    static CachedSymbol<CoreWorkerCancelTaskFn> cache;
    return resolve_cached(
        cache, kSymCoreWorkerCancelTask, kHumanCoreWorkerCancelTask, err_out);
}

inline StatusDtorFn resolve_status_dtor(std::string &err_out) {
    static CachedSymbol<StatusDtorFn> cache;
    return resolve_cached(cache, kSymStatusDtor, kHumanStatusDtor, err_out);
}

inline StatusToStringFn resolve_status_to_string(std::string &err_out) {
    static CachedSymbol<StatusToStringFn> cache;
    return resolve_cached(cache, kSymStatusToString, kHumanStatusToString, err_out);
}

// ─── Runtime context queries (WorkerContext / CoreWorker / TaskSpecification) ──

using NativeRayRuntimeGetWorkerContextFn = const ray::core::WorkerContext &(*)(
    ray::internal::NativeRayRuntime *);
using LocalModeRayRuntimeGetWorkerContextFn = const ray::core::WorkerContext &(*)(
    ray::internal::LocalModeRayRuntime *);
using WorkerContextGetWorkerTypeFn = int32_t (*)(const ray::core::WorkerContext *);
using WorkerContextGetWorkerIDFn = const ray::WorkerID &(*)(const ray::core::WorkerContext *);
using WorkerContextGetCurrentJobIDFn = ray::JobID (*)(const ray::core::WorkerContext *);
using WorkerContextGetCurrentTaskIDFn = const ray::TaskID &(*)(const ray::core::WorkerContext *);
using WorkerContextGetCurrentActorIDFn = const ray::ActorID &(*)(const ray::core::WorkerContext *);
using WorkerContextGetCurrentPlacementGroupIdFn = ray::PlacementGroupID (*)(
    const ray::core::WorkerContext *);
using WorkerContextShouldCaptureChildTasksInPlacementGroupFn = bool (*)(
    const ray::core::WorkerContext *);
using WorkerContextGetCurrentTaskFn = std::shared_ptr<const ray::core::TaskSpecification> (*)(
    const ray::core::WorkerContext *);
using CoreWorkerIsTaskCanceledFn = bool (*)(const ray::core::CoreWorker *, const ray::TaskID &);
using TaskSpecificationGetNameFn = std::string (*)(const ray::core::TaskSpecification *);
using CoreWorkerGetActorNameFn = std::string (*)(const ray::core::CoreWorker *);

inline NativeRayRuntimeGetWorkerContextFn resolve_native_get_worker_context(
    std::string &err_out) {
    static CachedSymbol<NativeRayRuntimeGetWorkerContextFn> cache;
    return resolve_cached(cache,
                          kSymNativeRayRuntimeGetWorkerContext,
                          kHumanNativeRayRuntimeGetWorkerContext,
                          err_out);
}

inline LocalModeRayRuntimeGetWorkerContextFn resolve_local_mode_get_worker_context(
    std::string &err_out) {
    static CachedSymbol<LocalModeRayRuntimeGetWorkerContextFn> cache;
    return resolve_cached(cache,
                          kSymLocalModeRayRuntimeGetWorkerContext,
                          kHumanLocalModeRayRuntimeGetWorkerContext,
                          err_out);
}

inline WorkerContextGetWorkerTypeFn resolve_worker_context_get_worker_type(
    std::string &err_out) {
    static CachedSymbol<WorkerContextGetWorkerTypeFn> cache;
    return resolve_cached(cache,
                          kSymWorkerContextGetWorkerType,
                          kHumanWorkerContextGetWorkerType,
                          err_out);
}

inline WorkerContextGetWorkerIDFn resolve_worker_context_get_worker_id(
    std::string &err_out) {
    static CachedSymbol<WorkerContextGetWorkerIDFn> cache;
    return resolve_cached(cache,
                          kSymWorkerContextGetWorkerID,
                          kHumanWorkerContextGetWorkerID,
                          err_out);
}

inline WorkerContextGetCurrentJobIDFn resolve_worker_context_get_current_job_id(
    std::string &err_out) {
    static CachedSymbol<WorkerContextGetCurrentJobIDFn> cache;
    return resolve_cached(cache,
                          kSymWorkerContextGetCurrentJobID,
                          kHumanWorkerContextGetCurrentJobID,
                          err_out);
}

inline WorkerContextGetCurrentTaskIDFn resolve_worker_context_get_current_task_id(
    std::string &err_out) {
    static CachedSymbol<WorkerContextGetCurrentTaskIDFn> cache;
    return resolve_cached(cache,
                          kSymWorkerContextGetCurrentTaskID,
                          kHumanWorkerContextGetCurrentTaskID,
                          err_out);
}

inline WorkerContextGetCurrentActorIDFn resolve_worker_context_get_current_actor_id(
    std::string &err_out) {
    static CachedSymbol<WorkerContextGetCurrentActorIDFn> cache;
    return resolve_cached(cache,
                          kSymWorkerContextGetCurrentActorID,
                          kHumanWorkerContextGetCurrentActorID,
                          err_out);
}

inline WorkerContextGetCurrentPlacementGroupIdFn
resolve_worker_context_get_current_placement_group_id(std::string &err_out) {
    static CachedSymbol<WorkerContextGetCurrentPlacementGroupIdFn> cache;
    return resolve_cached(cache,
                          kSymWorkerContextGetCurrentPlacementGroupId,
                          kHumanWorkerContextGetCurrentPlacementGroupId,
                          err_out);
}

inline WorkerContextShouldCaptureChildTasksInPlacementGroupFn
resolve_worker_context_should_capture_child_tasks(std::string &err_out) {
    static CachedSymbol<WorkerContextShouldCaptureChildTasksInPlacementGroupFn> cache;
    return resolve_cached(
        cache,
        kSymWorkerContextShouldCaptureChildTasksInPlacementGroup,
        kHumanWorkerContextShouldCaptureChildTasksInPlacementGroup,
        err_out);
}

inline WorkerContextGetCurrentTaskFn resolve_worker_context_get_current_task(
    std::string &err_out) {
    static CachedSymbol<WorkerContextGetCurrentTaskFn> cache;
    return resolve_cached(cache,
                          kSymWorkerContextGetCurrentTask,
                          kHumanWorkerContextGetCurrentTask,
                          err_out);
}

inline CoreWorkerIsTaskCanceledFn resolve_core_worker_is_task_canceled(std::string &err_out) {
    static CachedSymbol<CoreWorkerIsTaskCanceledFn> cache;
    return resolve_cached(cache,
                          kSymCoreWorkerIsTaskCanceled,
                          kHumanCoreWorkerIsTaskCanceled,
                          err_out);
}

inline TaskSpecificationGetNameFn resolve_task_spec_get_name(std::string &err_out) {
    static CachedSymbol<TaskSpecificationGetNameFn> cache;
    return resolve_cached(cache,
                          kSymTaskSpecificationGetName,
                          kHumanTaskSpecificationGetName,
                          err_out);
}

inline CoreWorkerGetActorNameFn resolve_core_worker_get_actor_name(std::string &err_out) {
    static CachedSymbol<CoreWorkerGetActorNameFn> cache;
    return resolve_cached(cache,
                          kSymCoreWorkerGetActorName,
                          kHumanCoreWorkerGetActorName,
                          err_out);
}

/// Empty deleter matching the layout and Itanium `sret` return convention of
/// `std::unique_ptr<ray::gcs::GlobalStateAccessor>` while keeping
/// `GlobalStateAccessor` an incomplete type in this translation unit.
struct __attribute__((visibility("hidden"))) GlobalStateAccessorDeleter {
    /// 析构不能抛，解析失败时把原因写到 stderr：静默跳过 `~GlobalStateAccessor`
    /// 会让它持有的 GCS 客户端/连接状态泄漏，而上游诊断（`err`）无人接收。
    /// 与 dlsym 得到的 `D1` 配对的无尺寸全局 `::operator delete` 只在「SDK 用普通
    /// `new` 从同一个进程级堆上分配」时成立，这是本替身负载着但未写在上游契约里的前提。
    void operator()(ray::gcs::GlobalStateAccessor *p) const noexcept {
        if (p != nullptr) {
            std::string err;
            if (auto dtor = resolve_gsa_dtor(err)) {
                dtor(p);
            } else {
                std::fprintf(stderr,
                             "rayrust: warning: %s; ~GlobalStateAccessor was skipped, "
                             "its GCS client state leaks\n",
                             err.c_str());
            }
            ::operator delete(static_cast<void *>(p));
        }
    }
};

using OwnedGlobalStateAccessor =
    std::unique_ptr<ray::gcs::GlobalStateAccessor, GlobalStateAccessorDeleter>;

static_assert(sizeof(OwnedGlobalStateAccessor) == sizeof(void *),
              "OwnedGlobalStateAccessor must match std::unique_ptr pointer size");
static_assert(alignof(OwnedGlobalStateAccessor) == alignof(void *),
              "OwnedGlobalStateAccessor must match std::unique_ptr alignment");
static_assert(!std::is_trivially_destructible_v<OwnedGlobalStateAccessor>,
              "OwnedGlobalStateAccessor must use Itanium sret return convention");

/// `ray::internal::ProcessHelper::CreateGlobalStateAccessor(const std::string &, int)`
/// 的**非静态成员函数**签名（`cpp/src/ray/util/process_helper.cc`，声明在
/// `process_helper.h`）。
///
/// 注意：mangled name 区分不了静态成员与非静态成员——两者同名同修饰。这个指针类型
/// 写死了非静态形式（隐式 `this` 在 rdi），而 `create_temp_global_state_accessor` 用
/// 一个空 `ProcessHelper{}` 当 `this`。上游哪天把它改成 `static`，参数寄存器整体平移
/// 一位，被调方把 1 字节的替身当成 `const std::string &`（垃圾 host）、把字符串地址
/// 当 int port——解析、链接和 `ray_check_private_symbol` 全部照常通过。集群模式连接
/// 路径（ray_c.cc 的 branch A）会真正执行这次调用，上游改声明时在那里暴露。
using ProcessHelperCreateGsaFn = OwnedGlobalStateAccessor (*)(
    ray::internal::ProcessHelper *, const std::string &, int);

inline ProcessHelperCreateGsaFn resolve_process_helper_create_gsa(
    std::string &err_out) {
    static CachedSymbol<ProcessHelperCreateGsaFn> cache;
    return resolve_cached(
        cache, kSymProcessHelperCreateGsa, kHumanProcessHelperCreateGsa, err_out);
}

inline bool create_temp_global_state_accessor(const std::string &gcs_host,
                                              int gcs_port,
                                              OwnedGlobalStateAccessor &out,
                                              std::string &err_out) {
    auto create_fn = resolve_process_helper_create_gsa(err_out);
    if (create_fn == nullptr) {
        return false;
    }
    if (resolve_gsa_dtor(err_out) == nullptr) {
        return false;
    }
    if (resolve_gsa_get_internal_kv(err_out) == nullptr) {
        return false;
    }
    ray::internal::ProcessHelper helper{};
    out = create_fn(&helper, gcs_host, gcs_port);
    return true;
}

// ─── Deferred #[ctor] registration error channel ─────────────

inline std::mutex &registration_error_mutex() {
    static std::mutex m;
    return m;
}

inline std::string &registration_error_slot() {
    static std::string err;
    return err;
}

inline void record_registration_error(const std::string &err) {
    std::lock_guard<std::mutex> lock(registration_error_mutex());
    if (registration_error_slot().empty()) {
        registration_error_slot() = err;
    }
}

inline std::string get_registration_error() {
    std::lock_guard<std::mutex> lock(registration_error_mutex());
    return registration_error_slot();
}

// ─── Runtime loaded libray_api.so kRayVersion probing ────────

struct LoadedSdkVersionState {
    std::string loaded_path;
    std::string loaded_version;
    std::string parse_error;
};

#ifdef __linux__
inline bool read_elf64_kray_version(const std::string &path,
                                    std::string &version_out,
                                    std::string &err_out) {
    static constexpr const char kTargetSym[] = "_ZL11kRayVersion";
    static constexpr size_t kTargetSymWithNul = sizeof(kTargetSym);  // 17 bytes

    std::ifstream file(path, std::ios::binary | std::ios::ate);
    if (!file.is_open()) {
        err_out = "failed to open loaded SDK library " + path;
        return false;
    }
    const std::streamoff end_pos = file.tellg();
    if (end_pos < static_cast<std::streamoff>(sizeof(Elf64_Ehdr))) {
        err_out = "loaded SDK library " + path + " is smaller than Elf64_Ehdr";
        return false;
    }
    const uint64_t file_size = static_cast<uint64_t>(end_pos);

    Elf64_Ehdr ehdr{};
    file.seekg(0, std::ios::beg);
    if (!file.read(reinterpret_cast<char *>(&ehdr), sizeof(ehdr))) {
        err_out = "failed to read ELF header from " + path;
        return false;
    }
    if (std::memcmp(ehdr.e_ident, ELFMAG, SELFMAG) != 0 ||
        ehdr.e_ident[EI_CLASS] != ELFCLASS64 ||
        ehdr.e_ident[EI_DATA] != ELFDATA2LSB) {
        err_out = "loaded SDK library " + path + " is not a 64-bit little-endian ELF";
        return false;
    }
    if (ehdr.e_shoff == 0 || ehdr.e_shentsize < sizeof(Elf64_Shdr) ||
        ehdr.e_shnum == 0) {
        err_out = "loaded SDK library " + path + " has no ELF section header table";
        return false;
    }

    const uint64_t sh_table_bytes =
        static_cast<uint64_t>(ehdr.e_shentsize) * static_cast<uint64_t>(ehdr.e_shnum);
    if (ehdr.e_shoff > file_size || sh_table_bytes > file_size - ehdr.e_shoff) {
        err_out = "ELF section header table in " + path + " exceeds file size";
        return false;
    }

    std::vector<uint8_t> sh_raw(static_cast<size_t>(sh_table_bytes));
    file.seekg(static_cast<std::streamoff>(ehdr.e_shoff), std::ios::beg);
    if (!file.read(reinterpret_cast<char *>(sh_raw.data()),
                   static_cast<std::streamsize>(sh_raw.size()))) {
        err_out = "failed to read ELF section headers from " + path;
        return false;
    }

    std::vector<Elf64_Shdr> sections(ehdr.e_shnum);
    for (uint16_t i = 0; i < ehdr.e_shnum; ++i) {
        std::memcpy(&sections[i],
                    sh_raw.data() + static_cast<size_t>(i) * ehdr.e_shentsize,
                    sizeof(Elf64_Shdr));
    }

    for (const auto &sec : sections) {
        if (sec.sh_type != SHT_SYMTAB) {
            continue;
        }
        if (sec.sh_entsize < sizeof(Elf64_Sym) || sec.sh_size < sec.sh_entsize) {
            continue;
        }
        if (sec.sh_offset > file_size || sec.sh_size > file_size - sec.sh_offset) {
            err_out = "ELF .symtab section in " + path + " exceeds file size";
            return false;
        }
        if (sec.sh_link >= sections.size()) {
            continue;
        }
        const Elf64_Shdr &str_sec = sections[sec.sh_link];
        if (str_sec.sh_type != SHT_STRTAB || str_sec.sh_size == 0) {
            continue;
        }
        if (str_sec.sh_offset > file_size ||
            str_sec.sh_size > file_size - str_sec.sh_offset) {
            err_out = "ELF .strtab section in " + path + " exceeds file size";
            return false;
        }

        std::vector<uint8_t> symtab(static_cast<size_t>(sec.sh_size));
        file.seekg(static_cast<std::streamoff>(sec.sh_offset), std::ios::beg);
        if (!file.read(reinterpret_cast<char *>(symtab.data()),
                       static_cast<std::streamsize>(symtab.size()))) {
            err_out = "failed to read ELF .symtab from " + path;
            return false;
        }

        std::vector<char> strtab(static_cast<size_t>(str_sec.sh_size));
        file.seekg(static_cast<std::streamoff>(str_sec.sh_offset), std::ios::beg);
        if (!file.read(strtab.data(),
                       static_cast<std::streamsize>(strtab.size()))) {
            err_out = "failed to read ELF .strtab from " + path;
            return false;
        }

        for (uint64_t pos = 0; pos + sec.sh_entsize <= sec.sh_size;
             pos += sec.sh_entsize) {
            Elf64_Sym sym{};
            std::memcpy(&sym, symtab.data() + static_cast<size_t>(pos), sizeof(Elf64_Sym));
            if (sym.st_name >= strtab.size() ||
                strtab.size() - sym.st_name < kTargetSymWithNul) {
                continue;
            }
            if (std::memcmp(strtab.data() + sym.st_name,
                            kTargetSym,
                            kTargetSymWithNul) != 0) {
                continue;
            }
            if (sym.st_shndx == SHN_UNDEF || sym.st_shndx >= sections.size()) {
                err_out = "_ZL11kRayVersion in " + path + " has invalid section index";
                return false;
            }
            const Elf64_Shdr &target_sec = sections[sym.st_shndx];
            if (target_sec.sh_type == SHT_NOBITS || sym.st_value < target_sec.sh_addr) {
                err_out = "_ZL11kRayVersion in " + path + " points outside valid data section";
                return false;
            }
            const uint64_t rel = sym.st_value - target_sec.sh_addr;
            if (rel >= target_sec.sh_size || target_sec.sh_offset > file_size ||
                target_sec.sh_size > file_size - target_sec.sh_offset) {
                err_out = "_ZL11kRayVersion in " + path + " points past section bounds";
                return false;
            }
            const uint64_t str_file_pos = target_sec.sh_offset + rel;
            const size_t read_len = static_cast<size_t>(
                std::min<uint64_t>(target_sec.sh_size - rel, 256));
            char raw_ver[256]{};
            file.seekg(static_cast<std::streamoff>(str_file_pos), std::ios::beg);
            if (!file.read(raw_ver, static_cast<std::streamsize>(read_len))) {
                err_out = "failed to read _ZL11kRayVersion bytes from " + path;
                return false;
            }
            const void *nul_ptr = std::memchr(raw_ver, '\0', read_len);
            if (nul_ptr == nullptr) {
                err_out = "_ZL11kRayVersion in " + path + " lacks a NUL terminator";
                return false;
            }
            const size_t ver_len =
                static_cast<size_t>(static_cast<const char *>(nul_ptr) - raw_ver);
            if (ver_len == 0) {
                err_out = "_ZL11kRayVersion in " + path + " is empty";
                return false;
            }
            for (size_t k = 0; k < ver_len; ++k) {
                const auto ch = static_cast<unsigned char>(raw_ver[k]);
                if (ch < 0x21 || ch > 0x7e) {
                    err_out = "_ZL11kRayVersion in " + path +
                              " contains non-printable ASCII bytes";
                    return false;
                }
            }
            version_out.assign(raw_ver, ver_len);
            return true;
        }
    }

    err_out = "symbol _ZL11kRayVersion was not found in ELF .symtab of " + path;
    return false;
}
#endif

inline const LoadedSdkVersionState &loaded_sdk_version_state() {
    static std::once_flag once;
    static LoadedSdkVersionState state;
    std::call_once(once, []() {
        const auto &lib = sdk_library();
        state.loaded_path = lib.path;
#ifdef __linux__
        if (!lib.has_file_path) {
            state.parse_error = "dladdr did not resolve a filesystem path for libray_api.so";
            return;
        }
        read_elf64_kray_version(lib.path, state.loaded_version, state.parse_error);
#else
        state.parse_error =
            "runtime ELF kRayVersion inspection is only available on Linux";
#endif
    });
    return state;
}

/// 支持的最低 Ray 版本。字符串由 `min_supported_ray_version()` 从下面这组数字生成，
/// 避免版本下限与错误信息里的声明各自漂移。
inline constexpr uint32_t kMinRayVersion[3] = {2, 56, 1};

inline std::string min_supported_ray_version() {
    return std::to_string(kMinRayVersion[0]) + "." +
           std::to_string(kMinRayVersion[1]) + "." +
           std::to_string(kMinRayVersion[2]);
}

inline bool parse_ray_version_tuple(const std::string &raw,
                                    uint32_t &major_out,
                                    uint32_t &minor_out,
                                    uint32_t &patch_out) {
    size_t start = 0;
    size_t end = raw.size();
    while (start < end && (raw[start] == ' ' || raw[start] == '\t' ||
                           raw[start] == '\r' || raw[start] == '\n')) {
        ++start;
    }
    while (end > start && (raw[end - 1] == ' ' || raw[end - 1] == '\t' ||
                           raw[end - 1] == '\r' || raw[end - 1] == '\n')) {
        --end;
    }
    if (start >= end) {
        return false;
    }
    const std::string s = raw.substr(start, end - start);
    const size_t dot1 = s.find('.');
    if (dot1 == std::string::npos) {
        return false;
    }
    const size_t dot2 = s.find('.', dot1 + 1);
    if (dot2 == std::string::npos) {
        return false;
    }

    auto parse_digits = [](const char *p, size_t len, uint32_t &out) -> bool {
        if (len == 0) {
            return false;
        }
        uint64_t acc = 0;
        for (size_t i = 0; i < len; ++i) {
            const char ch = p[i];
            if (ch < '0' || ch > '9') {
                return false;
            }
            acc = acc * 10 + static_cast<uint64_t>(ch - '0');
            if (acc > UINT32_MAX) {
                return false;
            }
        }
        out = static_cast<uint32_t>(acc);
        return true;
    };

    if (!parse_digits(s.data(), dot1, major_out)) {
        return false;
    }
    if (!parse_digits(s.data() + dot1 + 1, dot2 - (dot1 + 1), minor_out)) {
        return false;
    }
    const size_t patch_start = dot2 + 1;
    const size_t dot3 = s.find('.', patch_start);
    const size_t patch_seg_end = (dot3 == std::string::npos) ? s.size() : dot3;
    size_t patch_digits = 0;
    while (patch_start + patch_digits < patch_seg_end) {
        const char ch = s[patch_start + patch_digits];
        if (ch < '0' || ch > '9') {
            break;
        }
        ++patch_digits;
    }
    return parse_digits(s.data() + patch_start, patch_digits, patch_out);
}

inline bool is_below_minimum_ray_version(const std::string &ver) {
    uint32_t major = 0, minor = 0, patch = 0;
    if (!parse_ray_version_tuple(ver, major, minor, patch)) {
        return false;
    }
    if (major != kMinRayVersion[0]) {
        return major < kMinRayVersion[0];
    }
    if (minor != kMinRayVersion[1]) {
        return minor < kMinRayVersion[1];
    }
    return patch < kMinRayVersion[2];
}

struct LoadedSdkPatchRevState {
    uint32_t loaded_rev = 0;
    bool has_symbol = false;
    bool legacy_unversioned_patch = false;
};

#ifndef RAYRUST_MIN_SUPPORTED_PATCH_REV
#define RAYRUST_MIN_SUPPORTED_PATCH_REV 4
#endif

constexpr uint32_t kMinSupportedPatchRev =
    static_cast<uint32_t>(RAYRUST_MIN_SUPPORTED_PATCH_REV);

// 仅在目标 libray_api.so 句柄内查找补丁探测符号，避免被进程内其他 RTLD_GLOBAL 库污染。
inline void *lookup_sdk_symbol(const char *symbol_name) {
    const auto &lib = sdk_library();
    return dlsym(lib.handle, symbol_name);
}

inline const LoadedSdkPatchRevState &loaded_sdk_patch_rev_state() {
    static std::once_flag once;
    static LoadedSdkPatchRevState state;
    std::call_once(once, []() {
        using PatchRevFn = uint32_t (*)();
        if (void *sym = lookup_sdk_symbol("ray_cpp_patch_rev")) {
            state.has_symbol = true;
            auto fn = reinterpret_cast<PatchRevFn>(sym);
            state.loaded_rev = fn();
        } else if (lookup_sdk_symbol("_ZN3ray17GetRuntimeContextEv") != nullptr) {
            state.legacy_unversioned_patch = true;
        }
    });
    return state;
}

inline std::string format_patch_rev_label(uint32_t rev) {
    if (rev == 0) {
        return "official (patch_rev=0)";
    }
    return "patched (patch_rev=" + std::to_string(rev) + ")";
}

/// 校验已加载 libray_api.so 的补丁元数据本身是否合法（拒绝无标识旧补丁包与低于下限的修订号）。
inline bool validate_loaded_sdk_patch_rev_state(std::string &err_out) {
    const auto &lib = sdk_library();
    const auto &patch_state = loaded_sdk_patch_rev_state();
    if (patch_state.legacy_unversioned_patch) {
        err_out = "Ray SDK patch ABI mismatch: loaded libray_api.so (" + lib.path +
                  ") is a legacy unversioned patched SDK (found ray::GetRuntimeContext "
                  "without ray_cpp_patch_rev); upgrade ray-cpp to PATCH_REV >= " +
                  std::to_string(kMinSupportedPatchRev);
        return false;
    }
    if (patch_state.has_symbol && patch_state.loaded_rev < kMinSupportedPatchRev) {
        err_out = "Ray SDK patch ABI error: loaded libray_api.so (" + lib.path +
                  ") exports unsupported ray_cpp_patch_rev()=" +
                  std::to_string(patch_state.loaded_rev) + "; rayrust requires PATCH_REV >= " +
                  std::to_string(kMinSupportedPatchRev);
        return false;
    }
    return true;
}

/// 核验已加载的 libray_api.so 补丁修订号是否与构建期一致。
///
/// `ray_cpp_patch_rev` 属于动态导出符号表，不会被 strip 剔除，因此本项校验始终
/// 严格执行，防止官方 SDK 与补丁 SDK 或不同补丁修订号混用造成选项结构体布局错位。
inline bool verify_loaded_sdk_patch_rev(std::string &err_out) {
    const auto &lib = sdk_library();
    const auto &patch_state = loaded_sdk_patch_rev_state();
    constexpr uint32_t kBuildPatchRev = static_cast<uint32_t>(RAYRUST_BUILD_RAY_CPP_PATCH_REV);

    if (!validate_loaded_sdk_patch_rev_state(err_out)) {
        err_out += " (built against " + format_patch_rev_label(kBuildPatchRev) + ")";
        return false;
    }
    if (patch_state.loaded_rev != kBuildPatchRev) {
        err_out = "Ray SDK patch revision mismatch: loaded libray_api.so (" + lib.path +
                  ") is " + format_patch_rev_label(patch_state.loaded_rev) +
                  ", built against " + format_patch_rev_label(kBuildPatchRev);
        return false;
    }
    return true;
}

/// 核验已加载的 libray_api.so 版本。
///
/// 策略是**精确钉住**（`== RAYRUST_BUILD_RAY_VERSION`）：RayObject/ObjectID 的
/// stand-in 偏移是按构建时探测的这一个版本写死的，跨小版本不保证布局不变，
/// 低于下限与高于本版本都会拒绝。`min_supported_ray_version` 只用在错误文本里
/// 说明下限，不参与判定。
///
/// 读不到版本号时（release wheel 剔掉了 `.symtab`、`dladdr` 拿不到路径、
/// 非 Linux 平台）这项检查失败开放：`loaded_version` 为空就不比对，返回 true。
/// 这种情形如实写进 `err_out` 作为诊断（含 `parse_error` 的原因），由调用方决定
/// 是否可见，不再静默地当成核验通过。读得到与读不到在同名 SDK 上的判定差异是
/// 这个取舍的一部分，与集群侧版本（只查下限，见 `ray_c.cc` 的
/// `verify_cluster_version_from_gsa`）语义不同：集群只影响运行时行为，
/// 进程内布局出错会直接内存越界。
inline bool verify_loaded_sdk_version(std::string &err_out) {
    if (!verify_loaded_sdk_patch_rev(err_out)) {
        return false;
    }
    const auto &state = loaded_sdk_version_state();
    if (state.loaded_version.empty()) {
        err_out = "loaded libray_api.so version could not be determined; the version "
                  "check was skipped";
        if (!state.parse_error.empty()) {
            err_out += ": " + state.parse_error;
        }
        return true;
    }
    if (state.loaded_version != RAYRUST_BUILD_RAY_VERSION ||
        is_below_minimum_ray_version(state.loaded_version)) {
        err_out = "Ray SDK shared library version mismatch: loaded libray_api.so (" +
                  state.loaded_path + ") is Ray " + state.loaded_version +
                  ", built against Ray C++ SDK " RAYRUST_BUILD_RAY_VERSION;
        if (is_below_minimum_ray_version(state.loaded_version)) {
            err_out += std::string("; Ray ") + state.loaded_version +
                       " is unsupported; rayrust requires Ray >= " +
                       min_supported_ray_version();
        }
        return false;
    }
    return true;
}

}  // namespace rayrust_abi

namespace ray {

inline Status::~Status() {
    if (state_ != nullptr) {
        std::string err;
        if (auto fn = rayrust_abi::resolve_status_dtor(err)) {
            fn(this);
        } else {
            // 析构隐式 noexcept，抛不出去；写 stderr 才不会让引用计数的 state_ 泄漏得
            // 毫无痕迹。put/cancel 的调用点已预先解析过这个符号，这条路径几乎走不到。
            std::fprintf(stderr,
                         "rayrust: warning: %s; ~Status was skipped, its state leaks\n",
                         err.c_str());
        }
        state_ = nullptr;
    }
}

inline std::string Status::ToString() const {
    if (state_ == nullptr) {
        return "OK";
    }
    std::string err;
    if (auto fn = rayrust_abi::resolve_status_to_string(err)) {
        return fn(this);
    }
    return "<non-OK ray::Status (" + err + ")>";
}

}  // namespace ray
