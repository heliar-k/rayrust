// 让 rayrust-sys 的静态库持有一个对 libray_api.so 导出符号的未解析引用，
// 最终链接（含 cdylib worker）因此把 libray_api.so 写进 DT_NEEDED。
// ray_c.cc 自己的私有符号全部经 dlsym 解析，不产生未解析引用；没有这个锚点时，
// `--as-needed` 链接（用户 RUSTFLAGS 或发行版工具链默认）会把 libray_api.so 从
// 依赖里剔掉，dlsym(RTLD_DEFAULT, ...) 的解析路径随之失效。
//
// 引用选 `ray::Status::StringToCode(const std::string &)`：libray_api.so 必然导出
// （ray::Status 的实现所在），且与 wrapper 用到的符号表无交集。声明即可，不调用。
// 符号拼写跟随 `_GLIBCXX_USE_CXX11_ABI`（与 ray_private_abi.h 的其他符号一致，
// 由 build.rs 探测后传入 RAYRUST_GLIBCXX_CXX11_ABI），两种 ABI 下都可解析。
#if RAYRUST_GLIBCXX_CXX11_ABI == 0
extern "C" void _ZN3ray6Status12StringToCodeERKSs();
#define RAYRUST_STATUS_STRING_TO_CODE _ZN3ray6Status12StringToCodeERKSs
#else
extern "C" void
_ZN3ray6Status12StringToCodeERKNSt7__cxx1112basic_stringIcSt11char_traitsIcESaIcEEE();
#define RAYRUST_STATUS_STRING_TO_CODE     _ZN3ray6Status12StringToCodeERKNSt7__cxx1112basic_stringIcSt11char_traitsIcESaIcEEE
#endif

// C 链接名字让 ray_c.cc 能引用（见其对 rayrust_lib_anchor 的取地址）。
extern "C" __attribute__((used)) void (*const rayrust_lib_anchor)(void) =
    &RAYRUST_STATUS_STRING_TO_CODE;
