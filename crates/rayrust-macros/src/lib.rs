//! Proc macros for `rayrust`.
//!
//! ## `#[rayrust::remote]`
//!
//! Marks a function as a Ray remote task. Generates:
//! - A C-compatible callback returning `RayCallbackResult` that unpacks and
//!   deserializes args, runs the function inside `std::panic::catch_unwind`,
//!   and serializes the result (or returns `RAY_CALLBACK_ERROR` on failure/panic)
//! - A `register()` function that registers the callback with Ray's FunctionManager
//! - A `{name}_remote()` sync caller (returns `Result`)
//! - A `{name}_remote_with_options()` sync caller taking `&TaskOptions`
//! - A `{name}_remote_async()` async caller (returns `Result`)
//! - A `{name}_remote_async_with_options()` async caller taking `&TaskOptions`
//! - A `#[ctor]` auto-registration that runs when the .so is loaded by the Ray worker
//!
//! 四个调用器的参数都是泛型的：值参数按 `Serialize` 序列化，`ObjectRef<T>` 与
//! `&ObjectRef<T>` 按引用传（任务拿到的是那个引用的值）。调用器自己持有一份引用
//! 直到提交的 FFI 调用返回。序列化与提交错误都从返回的 `Result` 回到调用方。
//! 带 options 的两个入口把 `&TaskOptions` 放在 `ray` 之后、参数之前；不带
//! options 的两个是它们的薄封装，传 `&TaskOptions::new()`。
//!
//! ## `#[rayrust::actor]`
//!
//! Marks an `impl` block as a Ray actor. Generates:
//! - A factory callback returning `RayCallbackResult` that calls `new()` inside
//!   `catch_unwind` and stores `Box<std::sync::Mutex<T>>` (enforcing `T: Send + 'static`)
//! - Member function callbacks returning `RayCallbackResult` for each method
//!   (excluding `new`; by-value `self` methods are rejected at macro expansion time)
//! - `#[ctor]` auto-registration of all callbacks
//! - `{Type}_actor_create()` function to create instances (accepts `&ActorOptions`)
//! - `{Type}_{method}()` async caller to call methods
//! - `{Type}_{method}_sync()` sync caller to call methods
//!
//! 成员方法回调在获取互斥锁之前完成参数解包与反序列化，因此参数解码失败不会使
//! actor 互斥锁中毒；带 `&self` 或 `&mut self` 接收者的方法通过 `Mutex::lock()`
//! 串行借用状态并在方法返回后、返回值序列化前释放锁；无 `self` 接收者的关联函数
//! 不访问实例指针、不取锁。方法体内发生 `panic!` 时会被 `catch_unwind` 捕获并
//! 通过 `RAY_CALLBACK_ERROR` 传回；后续调用遇到中毒的互斥锁时会输出诊断信息并
//! 通过 `into_inner()` 恢复锁继续执行。
//!
//! ## 命名要求
//!
//! 宏生成的 `#[no_mangle]` 符号、FunctionManager 注册键与调用器名都来自未限定名：
//! `#[remote]` 用函数本身的标识符（`util::hash` 与 `crypto::hash` 都生成
//! `__rayrust_callback_hash`），`#[actor]` 用 self 类型的最后一段并转小写
//! （`a::Counter` 与 `b::Counter` 相撞）。两个不同项推导出同一个名字时，报错是链接期的
//! 「duplicate symbol」，不带源位置。**远程函数名与 actor 类型名必须在整个程序内
//! 唯一**（仅大小写不同的名字也算相撞），在同一个模块里用不同名字，或者给重名的
//! 项放在同名模块之外。
//!
//! 方法调用器的参数与 `#[remote]` 相同：值或 `ObjectRef<T>`/`&ObjectRef<T>`，错误
//! 都在 `Result` 里。构造参数只接受值。

use proc_macro::TokenStream;
use quote::{format_ident, quote};
use syn::ext::IdentExt;
use syn::{parse_macro_input, FnArg, ImplItem, ItemFn, ItemImpl, ReturnType, Type};

/// 调用器的泛型参数名：名字不可能与用户代码相撞，并且带宏卫生
/// （`mixed_site`），用户自己定义了同名类型也不会被它遮住。
fn generic_arg_ident(index: usize) -> syn::Ident {
    format_ident!(
        "__RayrustArg{}",
        index,
        span = proc_macro2::Span::mixed_site()
    )
}

/// Marks a free sync or `async` function as a Ray remote task.
///
/// Generates a `#[ctor]`-registered C ABI callback (catching deserialization
/// errors and panics as `RAY_CALLBACK_ERROR`) and four typed callers:
/// `{name}_remote`, `{name}_remote_with_options`, `{name}_remote_async`, and
/// `{name}_remote_async_with_options`. Each argument accepts either a value
/// (`Serialize`) or an `ObjectRef<T>` / `&ObjectRef<T>`.
///
/// Rejects `unsafe fn`, generic functions, methods with a `self` receiver, and
/// `Self` in argument or return types. Unqualified function names must be unique
/// across the program because they determine the exported callback symbol.
#[proc_macro_attribute]
pub fn remote(attr: TokenStream, item: TokenStream) -> TokenStream {
    if !attr.is_empty() {
        return syn::Error::new_spanned(
            proc_macro2::TokenStream::from(attr),
            "#[rayrust::remote] does not accept any arguments",
        )
        .to_compile_error()
        .into();
    }
    let input_fn = parse_macro_input!(item as ItemFn);

    if let Some(unsafety) = input_fn.sig.unsafety {
        return syn::Error::new_spanned(
            unsafety,
            "#[rayrust::remote] cannot be applied to an `unsafe fn`: generated remote callers \
             and C callbacks invoke the function with deserialized inputs without verifying \
             safety preconditions; wrap the unsafe operation inside a safe function",
        )
        .to_compile_error()
        .into();
    }

    // 与 `#[actor]` 同一套输入校验：生成的回调与调用器都是自由函数，泛型参数、`self`
    // 接收者与 `Self` 类型在那里都不存在，不拦就会把错误抬到展开处。
    if !input_fn.sig.generics.params.is_empty() {
        return syn::Error::new_spanned(
            &input_fn.sig.generics,
            "#[rayrust::remote] functions cannot have type parameters: the generated free \
             callback and caller cannot carry them",
        )
        .to_compile_error()
        .into();
    }
    for arg in input_fn.sig.inputs.iter() {
        if matches!(arg, FnArg::Receiver(_)) {
            return syn::Error::new_spanned(
                arg,
                "#[rayrust::remote] must be applied to a free function, not a method",
            )
            .to_compile_error()
            .into();
        }
        if let FnArg::Typed(pat_type) = arg {
            if mentions_self(&pat_type.ty) {
                return syn::Error::new_spanned(
                    &pat_type.ty,
                    "#[rayrust::remote] functions cannot mention `Self` in argument types: the \
                     generated free callback has no impl context",
                )
                .to_compile_error()
                .into();
            }
        }
    }
    if let ReturnType::Type(_, ty) = &input_fn.sig.output {
        if mentions_self(ty) {
            return syn::Error::new_spanned(
                ty,
                "#[rayrust::remote] functions cannot mention `Self` in the return type: the \
                 generated free callback has no impl context",
            )
            .to_compile_error()
            .into();
        }
    }

    let fn_name = &input_fn.sig.ident;
    let fn_name_str = fn_name.unraw().to_string();

    let remote_fn_name = format_ident!("{}_remote", fn_name_str);
    let remote_async_fn_name = format_ident!("{}_remote_async", fn_name_str);
    let remote_fn_name_with_options = format_ident!("{}_remote_with_options", fn_name_str);
    let remote_async_fn_name_with_options =
        format_ident!("{}_remote_async_with_options", fn_name_str);
    let register_fn_name = format_ident!("{}_register", fn_name_str);
    let callback_fn_name = format_ident!("__rayrust_callback_{}", fn_name_str);
    let ctor_name = format_ident!("__RAYRUST_CTOR_{}", fn_name_str);

    let sig = &input_fn.sig;
    let inputs = &sig.inputs;
    let output = &sig.output;

    // Detect if the function is async
    let is_async = sig.asyncness.is_some();

    // Extract argument types (ignore user pattern in call expression via hygienic locals)
    let arg_data: Vec<syn::Type> = inputs
        .iter()
        .filter_map(|arg| {
            if let FnArg::Typed(pat_type) = arg {
                Some(*pat_type.ty.clone())
            } else {
                None
            }
        })
        .collect();

    let expected_arg_count = arg_data.len();

    let cb_arg_idents: Vec<_> = (0..expected_arg_count)
        .map(|i| format_ident!("__rayrust_arg_{}", i))
        .collect();

    let arg_deserialize: Vec<_> = arg_data
        .iter()
        .enumerate()
        .map(|(i, ty)| {
            let local_ident = &cb_arg_idents[i];
            quote! {
                let #local_ident: #ty = ::rayrust::callback::deserialize_arg(
                    __rayrust_raw_args[#i],
                    #i,
                    #fn_name_str,
                )?;
            }
        })
        .collect();

    // 调用器的参数位置：值参数按 `Serialize`，引用参数（`ObjectRef<T>` 按值或
    // `&ObjectRef<T>` 借用）按引用。每个位置一个泛型参数 __RayrustArg0,
    // __RayrustArg1, ...，约束是对应类型的 `TaskArg`。
    //
    // 调用器的参数一律叫 `__arg0`, `__arg1`, ...，不沿用用户写的模式：用户很可能
    // 起一个叫 `ray` 的名字，解构参数（`(a, b): (i32, i32)`）也不能直接当泛型参数
    // 的类型标注。
    let arg_generic_bounds: Vec<_> = arg_data
        .iter()
        .enumerate()
        .map(|(i, ty)| {
            let generic = generic_arg_ident(i);
            quote! { #generic: ::rayrust::TaskArg<#ty> }
        })
        .collect();
    let arg_generic_list = if arg_generic_bounds.is_empty() {
        quote! {}
    } else {
        quote! { <#(#arg_generic_bounds),*> }
    };
    let caller_inputs: Vec<_> = arg_data
        .iter()
        .enumerate()
        .map(|(i, _)| {
            let generic = generic_arg_ident(i);
            let arg_name = format_ident!("__arg{}", i);
            quote! { #arg_name: #generic }
        })
        .collect();
    let arg_idents: Vec<_> = arg_data
        .iter()
        .enumerate()
        .map(|(i, _)| {
            let arg_name = format_ident!("__arg{}", i);
            quote! { #arg_name }
        })
        .collect();
    let arg_pushes: Vec<_> = arg_data
        .iter()
        .enumerate()
        .map(|(i, ty)| {
            let arg_name = format_ident!("__arg{}", i);
            quote! { ::rayrust::TaskArg::<#ty>::push_arg(#arg_name, &mut __rayrust_args); }
        })
        .collect();

    // The return type (strip `async` — the actual return type is the inner type of the Future)
    let return_type: proc_macro2::TokenStream = match output {
        ReturnType::Default => quote! { () },
        ReturnType::Type(_, ty) => quote! { #ty },
    };

    // The call expression: sync vs async
    let call_expr = if is_async {
        quote! {
            // Use the persistent global tokio runtime (created once, reused).
            // This avoids allocating a new runtime per call.
            ::rayrust::block_on_async(#fn_name(#(#cb_arg_idents),*))
        }
    } else {
        quote! {
            #fn_name(#(#cb_arg_idents),*)
        }
    };

    let expanded = quote! {
        // Keep the original function unchanged
        #input_fn

        /// C-compatible callback invoked by Ray's FunctionManager.
        #[no_mangle]
        #[allow(clippy::missing_safety_doc, clippy::not_unsafe_ptr_arg_deref)]
        pub extern "C" fn #callback_fn_name(
            __rayrust_args: *const ::rayrust::sys::RayBytes,
            __rayrust_arg_count: usize,
        ) -> ::rayrust::sys::RayCallbackResult {
            ::rayrust::callback::run_task_callback(#fn_name_str, || {
                let __rayrust_raw_args = unsafe {
                    ::rayrust::callback::unpack_args(
                        __rayrust_args,
                        __rayrust_arg_count,
                        #expected_arg_count,
                        #fn_name_str,
                    )?
                };
                #( #arg_deserialize )*
                ::std::result::Result::Ok(#call_expr)
            })
        }

        /// Register this function with Ray's FunctionManager.
        pub fn #register_fn_name() {
            let name_c = ::rayrust::sys::to_cstring(#fn_name_str)
                .expect("Rust identifier contains no interior NUL byte");
            unsafe {
                ::rayrust::sys::ray_register_function(name_c.as_ptr(), #callback_fn_name);
            }
        }

        /// Auto-registration via #[ctor].
        #[::rayrust::ctor::ctor]
        #[allow(non_snake_case)]
        fn #ctor_name() {
            #register_fn_name();
        }

        /// Submit this function as a remote task (sync).
        ///
        /// 值参数照原样的类型传入；引用参数按 `ObjectRef<T>` 或 `&ObjectRef<T>`
        /// 传入，任务拿到的是那个引用的值，驱动不必先 `get`。调用器自己持有一份
        /// 引用直到提交返回，调用方不需要保证句柄活到某个时刻。序列化与提交错误
        /// 都在返回的 `Result` 里。任务不设任何选项，等价于
        /// [`#remote_fn_name_with_options`] 传 `&TaskOptions::new()`。
        #[allow(clippy::too_many_arguments)]
        pub fn #remote_fn_name #arg_generic_list(
            ray: &::rayrust::Ray,
            #(#caller_inputs),*
        ) -> ::std::result::Result<::rayrust::ObjectRef<#return_type>, ::rayrust::RayError> {
            #remote_fn_name_with_options(ray, &::rayrust::TaskOptions::new(), #(#arg_idents),*)
        }

        /// [`#remote_fn_name`] 带 [`::rayrust::TaskOptions`] 的版本：任务名、
        /// 资源需求、placement group 绑定与 runtime env 都由 `opts` 给出，
        /// 位置在 `ray` 之后、参数之前。
        #[allow(clippy::too_many_arguments)]
        pub fn #remote_fn_name_with_options #arg_generic_list(
            ray: &::rayrust::Ray,
            opts: &::rayrust::TaskOptions,
            #(#caller_inputs),*
        ) -> ::std::result::Result<::rayrust::ObjectRef<#return_type>, ::rayrust::RayError> {
            let mut __rayrust_args = ::rayrust::TaskArgs::new();
            #(#arg_pushes)*
            let (__rayrust_data, __rayrust_is_ref, __rayrust_held) =
                __rayrust_args.into_parts()?;
            let __rayrust_refs: ::std::vec::Vec<&[u8]> =
                ::std::iter::Iterator::collect(::std::iter::Iterator::map(
                    __rayrust_data.iter(),
                    |v| v.as_slice(),
                ));
            let __rayrust_out = ray.task_call(
                #fn_name_str,
                &__rayrust_refs,
                &__rayrust_is_ref,
                opts,
            )?;
            ::std::mem::drop(__rayrust_held);
            ::std::result::Result::Ok(__rayrust_out.cast())
        }

        /// Submit this function as a remote task (async).
        ///
        /// 参数与同步入口相同。返回的 future 是 `'static` 的：`&Ray` 只用来提交，
        /// 轮询结果不再借用它；参数引用的保活随 future 一起走，调用方在轮询之前
        /// drop 掉自己的句柄也不会让对象在提交时失去 owner。任务不设任何选项，
        /// 等价于 [`#remote_async_fn_name_with_options`] 传 `&TaskOptions::new()`。
        #[allow(clippy::too_many_arguments)]
        pub fn #remote_async_fn_name #arg_generic_list(
            ray: &::rayrust::Ray,
            #(#caller_inputs),*
        ) -> impl ::std::future::Future<Output = ::std::result::Result<::rayrust::ObjectRef<#return_type>, ::rayrust::RayError>> + ::std::marker::Send + 'static {
            #remote_async_fn_name_with_options(ray, &::rayrust::TaskOptions::new(), #(#arg_idents),*)
        }

        /// [`#remote_async_fn_name`] 带 [`::rayrust::TaskOptions`] 的版本：`opts`
        /// 在 `ray` 之后、参数之前，语义与同步版相同。
        #[allow(clippy::too_many_arguments)]
        pub fn #remote_async_fn_name_with_options #arg_generic_list(
            ray: &::rayrust::Ray,
            opts: &::rayrust::TaskOptions,
            #(#caller_inputs),*
        ) -> impl ::std::future::Future<Output = ::std::result::Result<::rayrust::ObjectRef<#return_type>, ::rayrust::RayError>> + ::std::marker::Send + 'static {
            let mut __rayrust_args = ::rayrust::TaskArgs::new();
            #(#arg_pushes)*
            let __rayrust_options = ::std::clone::Clone::clone(opts);
            let __rayrust_fut = ray.task_call_async_with_args(
                #fn_name_str,
                __rayrust_args,
                &__rayrust_options,
            );
            async move {
                let __rayrust_out = __rayrust_fut.await?;
                ::std::result::Result::Ok(__rayrust_out.cast())
            }
        }
    };

    expanded.into()
}

// ─── Actor macro ────────────────────────────────────────────────

/// Helper to generate a unique callback function name for an actor method.
fn callback_name(type_name: &str, method_name: &str) -> String {
    format!(
        "__rayrust_member_{}_{}",
        type_name.to_lowercase(),
        method_name
    )
}

/// Helper to generate the factory callback name.
fn factory_name(type_name: &str) -> String {
    format!("__rayrust_actor_factory_{}", type_name.to_lowercase())
}

/// Marks a non-generic inherent `impl` block with a `new(...) -> Self`
/// constructor as a Ray actor.
///
/// Generates `#[ctor]`-registered factory and member callbacks storing the
/// instance in `Box<std::sync::Mutex<T>>` (enforcing `T: Send + 'static`), plus
/// typed convenience callers `{type}_actor_create`, `{type}_{method}` (async),
/// and `{type}_{method}_sync` (sync) where `{type}` is the lowercased type name.
///
/// Rejects generic `impl` blocks and methods taking `self` by value. Unqualified
/// lowercased type names must be unique across the program because they
/// determine the exported factory and member callback symbols.
#[proc_macro_attribute]
pub fn actor(attr: TokenStream, item: TokenStream) -> TokenStream {
    if !attr.is_empty() {
        return syn::Error::new_spanned(
            proc_macro2::TokenStream::from(attr),
            "#[rayrust::actor] does not accept any arguments",
        )
        .to_compile_error()
        .into();
    }
    let input = parse_macro_input!(item as ItemImpl);

    // 泛型 impl 块不支持：生成的自由回调与注册函数无法携带类型参数。
    if !input.generics.params.is_empty() {
        return syn::Error::new_spanned(
            &input.generics,
            "#[rayrust::actor] does not support generic impl blocks: the generated free \
             callbacks cannot carry impl-level generic parameters",
        )
        .to_compile_error()
        .into();
    }

    // 完整保留 `input.self_ty`（含模块路径与具体泛型实参，如 `model::Counter` 或
    // `Cache<String>`），同时取最后一段去掉 `r#` 前缀的名字用于派生符号和函数名。
    let self_ty = &input.self_ty;
    let type_name = match **self_ty {
        Type::Path(ref p) => match p.path.segments.last() {
            Some(s) => s.ident.unraw().to_string(),
            None => {
                return syn::Error::new_spanned(
                    self_ty,
                    "#[rayrust::actor] could not determine type name",
                )
                .to_compile_error()
                .into();
            }
        },
        _ => {
            return syn::Error::new_spanned(
                self_ty,
                "#[rayrust::actor] requires a named type",
            )
            .to_compile_error()
            .into();
        }
    };

    let type_name_lower = type_name.to_lowercase();
    let factory_str = factory_name(&type_name);
    let factory_ident = format_ident!("{}", factory_str);
    let register_ident = format_ident!("__register_{}_actor", type_name_lower);
    let ctor_ident = format_ident!("__RAYRUST_CTOR_ACTOR_{}", type_name_upper(&type_name));

    #[derive(Clone, Copy)]
    enum SelfKind {
        Mut,
        Ref,
        Static,
    }

    // Find `new` constructor and collect methods
    type MethodInfo = (syn::Ident, Vec<Type>, Type, SelfKind);
    let mut methods: Vec<MethodInfo> = Vec::new();
    let mut new_args: Vec<Type> = Vec::new();
    let mut has_new = false;

    for item in &input.items {
        if let ImplItem::Fn(method) = item {
            let method_name = method.sig.ident.unraw().to_string();
            if let Some(unsafety) = method.sig.unsafety {
                return syn::Error::new_spanned(
                    unsafety,
                    "#[rayrust::actor] methods cannot be `unsafe fn`: generated actor callbacks \
                     invoke the method with deserialized inputs without verifying safety \
                     preconditions; wrap the unsafe operation inside a safe method",
                )
                .to_compile_error()
                .into();
            }
            // `async` 方法在宏展开后会被直接调用，`R` 被推断成返回的 `Future`，
            // 在 `R: Serialize` 上才报错，离原因很远。`#[remote]` 路径用
            // `block_on_async` 包一层，actor 方法不支持这个写法。
            if let Some(asyncness) = method.sig.asyncness {
                return syn::Error::new_spanned(
                    asyncness,
                    "#[rayrust::actor] methods cannot be `async`: the generated member callback \
                     calls the method directly and its return value must be serializable; use a \
                     sync method or a #[rayrust::remote] task",
                )
                .to_compile_error()
                .into();
            }
            // 泛型方法：生成的回调是自由函数，方法自己的类型参数在那里不存在。
            if !method.sig.generics.params.is_empty() {
                return syn::Error::new_spanned(
                    &method.sig.generics,
                    "#[rayrust::actor] methods cannot have type parameters: the generated free \
                     callbacks cannot carry them",
                )
                .to_compile_error()
                .into();
            }
            // 参数与返回类型里的 `Self`：生成的回调与调用函数是自由函数，`Self` 在那里
            // 没有定义，报错会指向展开处。
            for arg in method.sig.inputs.iter() {
                if let FnArg::Typed(pat_type) = arg {
                    if mentions_self(&pat_type.ty) {
                        return syn::Error::new_spanned(
                            &pat_type.ty,
                            "#[rayrust::actor] methods cannot mention `Self` in argument types: \
                             the generated free callbacks have no impl context",
                        )
                        .to_compile_error()
                        .into();
                    }
                }
            }
            if let ReturnType::Type(_, ty) = &method.sig.output {
                // `new` 的 `-> Self` 是正常的写法，宏不重发它的签名；其他方法返回
                // `Self` 则不能展开成自由函数。
                if method_name != "new" && mentions_self(ty) {
                    return syn::Error::new_spanned(
                        ty,
                        "#[rayrust::actor] methods cannot mention `Self` in the return type: \
                         the generated free callbacks have no impl context",
                    )
                    .to_compile_error()
                    .into();
                }
                // 引用返回值满足不了 `with_actor_ref` 的 `FnOnce(&T) -> R`（`R` 是固定类型）。
                if method_name != "new" && matches!(**ty, Type::Reference(_)) {
                    return syn::Error::new_spanned(
                        ty,
                        "#[rayrust::actor] methods cannot return a reference: the generated \
                         callback serializes the return value, so it must be an owned type",
                    )
                    .to_compile_error()
                    .into();
                }
            }
            if method_name == "new" {
                if let Some(receiver) = method.sig.receiver() {
                    return syn::Error::new_spanned(
                        receiver,
                        "#[rayrust::actor] constructor `new` cannot take a `self` receiver",
                    )
                    .to_compile_error()
                    .into();
                }
                has_new = true;
                for arg in method.sig.inputs.iter() {
                    if let FnArg::Typed(pat_type) = arg {
                        new_args.push(*pat_type.ty.clone());
                    }
                }
            } else {
                let self_kind = match method.sig.receiver() {
                    Some(syn::Receiver {
                        reference: Some(_),
                        mutability: Some(_),
                        ..
                    }) => SelfKind::Mut,
                    Some(syn::Receiver {
                        reference: Some(_),
                        mutability: None,
                        ..
                    }) => SelfKind::Ref,
                    Some(receiver) if receiver.colon_token.is_some() => match &*receiver.ty {
                        Type::Reference(r) if is_self_type(&r.elem) => {
                            if r.mutability.is_some() {
                                SelfKind::Mut
                            } else {
                                SelfKind::Ref
                            }
                        }
                        _ => {
                            return syn::Error::new_spanned(
                                receiver,
                                "#[rayrust::actor] methods only support `&self`, `&mut self`, \
                                 `self: &Self`, `self: &mut Self`, or omitting `self`",
                            )
                            .to_compile_error()
                            .into();
                        }
                    },
                    Some(receiver) => {
                        return syn::Error::new_spanned(
                            receiver,
                            "#[rayrust::actor] methods cannot take `self` by value; use `&self`, \
                             `&mut self`, or omit `self`",
                        )
                        .to_compile_error()
                        .into();
                    }
                    None => SelfKind::Static,
                };

                // All non-new methods become actor methods (regardless of visibility)
                let m_args: Vec<Type> = method
                    .sig
                    .inputs
                    .iter()
                    .filter_map(|arg| {
                        if let FnArg::Typed(pat_type) = arg {
                            Some(*pat_type.ty.clone())
                        } else {
                            None // skip `self`
                        }
                    })
                    .collect();

                let ret_type = match &method.sig.output {
                    ReturnType::Default => Type::Verbatim(quote! { () }),
                    ReturnType::Type(_, ty) => (**ty).clone(),
                };

                methods.push((method.sig.ident.clone(), m_args, ret_type, self_kind));
            }
        }
    }

    if !has_new {
        return syn::Error::new_spanned(
            &input,
            "#[rayrust::actor] requires a `new` constructor method",
        )
        .to_compile_error()
        .into();
    }

    // Generate factory callback
    let new_expected_count = new_args.len();
    let new_cb_arg_idents: Vec<_> = (0..new_expected_count)
        .map(|i| format_ident!("__rayrust_arg_{}", i))
        .collect();
    let new_arg_deserialize: Vec<_> = new_args
        .iter()
        .enumerate()
        .map(|(i, ty)| {
            let local_ident = &new_cb_arg_idents[i];
            quote! {
                let #local_ident: #ty = ::rayrust::callback::deserialize_arg(
                    __rayrust_raw_args[#i],
                    #i,
                    #factory_str,
                )?;
            }
        })
        .collect();

    // Generate member callbacks
    let member_callbacks: Vec<_> = methods
        .iter()
        .map(|(method_ident, m_args, _ret_type, self_kind)| {
            let method_raw = method_ident.unraw().to_string();
            let cb_name = callback_name(&type_name, &method_raw);
            let cb_ident = format_ident!("{}", cb_name);
            let method_full_name = format!("{}::{}", factory_str, method_raw);
            let m_expected_count = m_args.len();
            let m_cb_arg_idents: Vec<_> = (0..m_expected_count)
                .map(|i| format_ident!("__rayrust_arg_{}", i))
                .collect();
            let m_arg_deserialize: Vec<_> = m_args
                .iter()
                .enumerate()
                .map(|(i, ty)| {
                    let local_ident = &m_cb_arg_idents[i];
                    quote! {
                        let #local_ident: #ty = ::rayrust::callback::deserialize_arg(
                            __rayrust_raw_args[#i],
                            #i,
                            #method_full_name,
                        )?;
                    }
                })
                .collect();

            let call_expr = match self_kind {
                SelfKind::Mut => quote! {
                    unsafe {
                        ::rayrust::callback::with_actor_mut::<#self_ty, _>(
                            __rayrust_actor_ptr,
                            #method_full_name,
                            |__rayrust_self| __rayrust_self.#method_ident(#(#m_cb_arg_idents),*),
                        )
                    }
                },
                SelfKind::Ref => quote! {
                    unsafe {
                        ::rayrust::callback::with_actor_ref::<#self_ty, _>(
                            __rayrust_actor_ptr,
                            #method_full_name,
                            |__rayrust_self| __rayrust_self.#method_ident(#(#m_cb_arg_idents),*),
                        )
                    }
                },
                SelfKind::Static => quote! {
                    ::std::result::Result::Ok(<#self_ty>::#method_ident(#(#m_cb_arg_idents),*))
                },
            };

            quote! {
                /// C-compatible member callback invoked by Ray's FunctionManager.
                #[no_mangle]
                #[allow(clippy::missing_safety_doc, clippy::not_unsafe_ptr_arg_deref)]
                pub extern "C" fn #cb_ident(
                    __rayrust_actor_ptr: u64,
                    __rayrust_args: *const ::rayrust::sys::RayBytes,
                    __rayrust_arg_count: usize,
                ) -> ::rayrust::sys::RayCallbackResult {
                    ::rayrust::callback::run_member_callback(#method_full_name, || {
                        let __rayrust_raw_args = unsafe {
                            ::rayrust::callback::unpack_args(
                                __rayrust_args,
                                __rayrust_arg_count,
                                #m_expected_count,
                                #method_full_name,
                            )?
                        };
                        #( #m_arg_deserialize )*
                        #call_expr
                    })
                }
            }
        })
        .collect();

    // Generate registration
    let reg_names: Vec<_> = methods
        .iter()
        .map(|(method_ident, _, _, _)| {
            let method_raw = method_ident.unraw().to_string();
            let name = format!("{}::{}", factory_str, method_raw);
            let cb_name = callback_name(&type_name, &method_raw);
            let cb_ident = format_ident!("{}", cb_name);
            quote! {
                let name_c = ::rayrust::sys::to_cstring(#name)
                    .expect("Rust identifier contains no interior NUL byte");
                unsafe {
                    ::rayrust::sys::ray_register_member_function(name_c.as_ptr(), #cb_ident);
                }
            }
        })
        .collect();

    // Generate caller functions
    //
    // 调用器的参数一律叫 `__arg0`, `__arg1`, ...，构造参数也是：否则用户参数叫
    // `ray`/`opts` 或写解构模式时生成的签名会撞名或不合法。
    let create_fn = format_ident!("{}_actor_create", type_name_lower);
    let create_inputs: Vec<_> = new_args
        .iter()
        .enumerate()
        .map(|(i, ty)| {
            let arg_name = format_ident!("__arg{}", i);
            quote! { #arg_name: #ty }
        })
        .collect();
    let create_arg_names: Vec<_> = new_args
        .iter()
        .enumerate()
        .map(|(i, _)| {
            let arg_name = format_ident!("__arg{}", i);
            quote! { #arg_name }
        })
        .collect();

    let method_callers: Vec<_> = methods
        .iter()
        .map(|(method_ident, m_args, ret_type, _)| {
            let method_raw = method_ident.unraw().to_string();
            let caller_name = format_ident!("{}_{}", type_name_lower, method_raw);
            let caller_sync_name = format_ident!("{}_{}_sync", type_name_lower, method_raw);
            let method_full_name = format!("{}::{}", factory_str, method_raw);

            // 方法调用器的参数位置：值参数按 `Serialize`，引用参数（`ObjectRef<T>`
            // 按值或 `&ObjectRef<T>` 借用）按引用，参数名同 `#[remote]`。
            let m_generic_bounds: Vec<_> = m_args
                .iter()
                .enumerate()
                .map(|(i, ty)| {
                    let generic = generic_arg_ident(i);
                    quote! { #generic: ::rayrust::TaskArg<#ty> }
                })
                .collect();
            let m_generic_list = if m_generic_bounds.is_empty() {
                quote! {}
            } else {
                quote! { <#(#m_generic_bounds),*> }
            };
            let m_caller_inputs: Vec<_> = m_args
                .iter()
                .enumerate()
                .map(|(i, _)| {
                    let generic = generic_arg_ident(i);
                    let arg_name = format_ident!("__arg{}", i);
                    quote! { #arg_name: #generic }
                })
                .collect();
            let m_arg_pushes: Vec<_> = m_args
                .iter()
                .enumerate()
                .map(|(i, ty)| {
                    let arg_name = format_ident!("__arg{}", i);
                    quote! { ::rayrust::TaskArg::<#ty>::push_arg(#arg_name, &mut __rayrust_args); }
                })
                .collect();

            quote! {
                /// Async actor method caller.
                ///
                /// 值参数照原样的类型传入；引用参数按 `ObjectRef<T>` 或
                /// `&ObjectRef<T>` 传入。返回的 future 是 `'static` 的：`&Ray` 只
                /// 用来提交，参数引用的保活随 future 一起走。
                #[allow(clippy::too_many_arguments)]
                pub fn #caller_name #m_generic_list(
                    ray: &::rayrust::Ray,
                    handle: &::rayrust::ActorHandle,
                    #(#m_caller_inputs),*
                ) -> impl ::std::future::Future<Output = ::std::result::Result<::rayrust::ObjectRef<#ret_type>, ::rayrust::RayError>> + ::std::marker::Send + 'static {
                    let mut __rayrust_args = ::rayrust::TaskArgs::new();
                    #(#m_arg_pushes)*
                    let __rayrust_fut =
                        ray.actor_call_async_with_args(handle.id(), #method_full_name, __rayrust_args);
                    async move {
                        let __rayrust_out = __rayrust_fut.await?;
                        ::std::result::Result::Ok(__rayrust_out.cast())
                    }
                }

                /// Sync actor method caller.
                ///
                /// 调用器自己持有一份引用直到提交返回；序列化与提交错误都在返回的
                /// `Result` 里。
                #[allow(clippy::too_many_arguments)]
                pub fn #caller_sync_name #m_generic_list(
                    ray: &::rayrust::Ray,
                    handle: &::rayrust::ActorHandle,
                    #(#m_caller_inputs),*
                ) -> ::std::result::Result<::rayrust::ObjectRef<#ret_type>, ::rayrust::RayError> {
                    let mut __rayrust_args = ::rayrust::TaskArgs::new();
                    #(#m_arg_pushes)*
                    let (__rayrust_data, __rayrust_is_ref, __rayrust_held) =
                        __rayrust_args.into_parts()?;
                    let __rayrust_refs: ::std::vec::Vec<&[u8]> =
                        ::std::iter::Iterator::collect(::std::iter::Iterator::map(
                            __rayrust_data.iter(),
                            |v| v.as_slice(),
                        ));
                    let __rayrust_out = ray.actor_call(
                        handle.id(),
                        #method_full_name,
                        &__rayrust_refs,
                        &__rayrust_is_ref,
                    )?;
                    ::std::mem::drop(__rayrust_held);
                    ::std::result::Result::Ok(__rayrust_out.cast())
                }
            }
        })
        .collect();

    let expanded = quote! {
        // Keep the original impl block unchanged
        #input

        /// C-compatible factory callback invoked by Ray's FunctionManager.
        #[no_mangle]
        #[allow(clippy::missing_safety_doc, clippy::not_unsafe_ptr_arg_deref)]
        pub extern "C" fn #factory_ident(
            __rayrust_args: *const ::rayrust::sys::RayBytes,
            __rayrust_arg_count: usize,
        ) -> ::rayrust::sys::RayCallbackResult {
            ::rayrust::callback::run_factory_callback::<#self_ty>(#factory_str, || {
                let __rayrust_raw_args = unsafe {
                    ::rayrust::callback::unpack_args(
                        __rayrust_args,
                        __rayrust_arg_count,
                        #new_expected_count,
                        #factory_str,
                    )?
                };
                #( #new_arg_deserialize )*
                ::std::result::Result::Ok(<#self_ty>::new(#(#new_cb_arg_idents),*))
            })
        }

        // Member callbacks
        #( #member_callbacks )*

        /// Register this actor's factory and member callbacks with Ray's FunctionManager.
        pub fn #register_ident() {
            // Register factory
            let name_c = ::rayrust::sys::to_cstring(#factory_str)
                .expect("Rust identifier contains no interior NUL byte");
            unsafe {
                ::rayrust::sys::ray_register_function(name_c.as_ptr(), #factory_ident);
            }
            // Register member functions
            #( #reg_names )*
        }

        // Auto-registration via #[ctor]
        #[::rayrust::ctor::ctor]
        #[allow(non_snake_case)]
        fn #ctor_ident() {
            #register_ident();
        }

        /// Create a new actor instance with the given [`::rayrust::ActorOptions`].
        #[allow(clippy::too_many_arguments)]
        pub fn #create_fn(
            ray: &::rayrust::Ray,
            opts: &::rayrust::ActorOptions,
            #(#create_inputs),*
        ) -> ::std::result::Result<::rayrust::ActorHandle, ::rayrust::RayError> {
            let __rayrust_data: ::std::vec::Vec<::std::vec::Vec<u8>> = ::std::vec![
                #( ::rayrust::serialize(&#create_arg_names)? ),*
            ];
            let __rayrust_refs: ::std::vec::Vec<&[u8]> =
                ::std::iter::Iterator::collect(::std::iter::Iterator::map(
                    __rayrust_data.iter(),
                    |v| v.as_slice(),
                ));
            ray.actor_create(#factory_str, &__rayrust_refs, opts)
        }

        // Caller: call methods
        #( #method_callers )*
    };

    expanded.into()
}

/// 判断类型是否为裸 `Self`（用于 `self: &Self` / `self: &mut Self` 接收者识别）。
fn is_self_type(ty: &Type) -> bool {
    match ty {
        Type::Path(p) => p.qself.is_none() && p.path.is_ident("Self"),
        Type::Group(g) => is_self_type(&g.elem),
        Type::Paren(p) => is_self_type(&p.elem),
        _ => false,
    }
}

/// 类型里是否出现 `Self`。
///
/// 宏把方法参数与返回类型原样重发到自由的 `#[no_mangle]` 回调与调用函数里，那里没有
/// impl 上下文，`Self` 无法解析。递归覆盖常见的位置；没命中的写法仍会由编译器报错，
/// 只是错误位置在展开处。
fn mentions_self(ty: &Type) -> bool {
    match ty {
        Type::Path(path) => path.path.segments.iter().any(|seg| {
            if seg.ident == "Self" {
                return true;
            }
            match &seg.arguments {
                syn::PathArguments::AngleBracketed(args) => {
                    args.args.iter().any(|arg| match arg {
                        syn::GenericArgument::Type(inner) => mentions_self(inner),
                        _ => false,
                    })
                }
                _ => false,
            }
        }),
        Type::Reference(r) => mentions_self(&r.elem),
        Type::Slice(s) => mentions_self(&s.elem),
        Type::Array(a) => mentions_self(&a.elem),
        Type::Tuple(t) => t.elems.iter().any(mentions_self),
        Type::Ptr(p) => mentions_self(&p.elem),
        Type::Paren(p) => mentions_self(&p.elem),
        Type::Group(g) => mentions_self(&g.elem),
        _ => false,
    }
}

fn type_name_upper(s: &str) -> String {
    s.chars()
        .map(|c| {
            if c.is_ascii_lowercase() {
                c.to_ascii_uppercase()
            } else {
                c
            }
        })
        .collect()
}
