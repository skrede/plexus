#ifndef HPP_GUARD_PLEXUS_DETAIL_COMPAT_H
#define HPP_GUARD_PLEXUS_DETAIL_COMPAT_H

#include <new>
#include <tuple>
#include <cstddef>
#include <utility>
#include <version>
#include <type_traits>

#if defined(__cpp_lib_move_only_function)
    #include <functional>
#endif

// MSVC accepts and ignores the standard attribute for ABI stability; only its own spelling elides an empty member.
#if defined(_MSC_VER)
    #define PLEXUS_NO_UNIQUE_ADDRESS [[msvc::no_unique_address]]
#else
    #define PLEXUS_NO_UNIQUE_ADDRESS [[no_unique_address]]
#endif

namespace plexus::detail {

// MEASURED: 136 bytes is the largest callable any seam in the codebase wraps, so
// every production seam closure lives inline with zero heap; larger callables spill.
inline constexpr std::size_t k_move_only_fn_sbo = 136;

// Used under every language level instead of std::move_only_function, so a C++20 library and a C++23 consumer
// agree on its layout.
template<typename Sig>
class move_only_function;

template<typename T>
inline constexpr bool is_move_only_function_v = false;
template<typename S>
inline constexpr bool is_move_only_function_v<move_only_function<S>> = true;

#if defined(__cpp_lib_move_only_function)
template<typename S>
inline constexpr bool is_move_only_function_v<std::move_only_function<S>> = true;
#endif

template<typename R, typename... Args>
class move_only_function<R(Args...)>
{
    // Inline when it fits the budget, is not over-aligned, and moves without throwing;
    // otherwise the buffer holds a single owning F*.
    template<typename F>
    static constexpr bool fits_inline = sizeof(F) <= k_move_only_fn_sbo && alignof(F) <= alignof(std::max_align_t) && std::is_nothrow_move_constructible_v<F>;

    // A manual vtable so an inline target needs no heap node and no virtual base.
    // relocate leaves the source empty of the target; a null m_ops is the empty state.
    struct ops_t
    {
        R (*invoke)(std::byte *buf, Args... args);
        void (*relocate)(std::byte *dst, std::byte *src) noexcept;
        void (*destroy)(std::byte *buf) noexcept;
    };

public:
    move_only_function(std::nullptr_t = nullptr) noexcept
            : m_ops(nullptr)
    {
    }

    // [func.wrap.move.ctor] (cppreference: std::move_only_function constructor): a null function pointer, a null
    // pointer to member or an empty move_only_function of any signature constructs an empty object.
    template<typename F, std::enable_if_t<!std::is_same_v<std::remove_cvref_t<F>, move_only_function> && std::is_invocable_r_v<R, F &, Args...>, int> = 0>
    move_only_function(F f)
            : m_ops(nullptr)
    {
        if(!is_null_target(f))
            emplace<std::decay_t<F>>(std::move(f));
    }

    move_only_function(move_only_function &&o) noexcept
            : m_ops(nullptr)
    {
        steal(o);
    }

    move_only_function &operator=(move_only_function &&o) noexcept
    {
        if(this != &o)
        {
            reset();
            steal(o);
        }
        return *this;
    }

    move_only_function(const move_only_function &)            = delete;
    move_only_function &operator=(const move_only_function &) = delete;

    ~move_only_function()
    {
        reset();
    }

    explicit operator bool() const noexcept
    {
        return m_ops != nullptr;
    }

    friend bool operator==(const move_only_function &f, std::nullptr_t) noexcept
    {
        return !f;
    }

    R operator()(Args... args)
    {
        return m_ops->invoke(m_buf, std::forward<Args>(args)...);
    }

private:
    // The buffer leads so the object is the budget plus one pointer, with no padding between them.
    alignas(std::max_align_t) std::byte m_buf[k_move_only_fn_sbo];
    const ops_t *m_ops;

    template<typename F>
    static F *as(std::byte *buf) noexcept
    {
        if constexpr(fits_inline<F>)
            return reinterpret_cast<F *>(buf);
        else
            return *reinterpret_cast<F **>(buf);
    }

    template<typename F>
    static bool is_null_target(const F &f) noexcept
    {
        if constexpr(std::is_pointer_v<F> || std::is_member_pointer_v<F> || is_move_only_function_v<F>)
            return f == nullptr;
        else
            return false;
    }

    // std::apply performs INVOKE, so a pointer to member is callable without pulling <functional> into every includer.
    template<typename F>
    static R call(std::byte *buf, Args... args)
    {
        if constexpr(std::is_void_v<R>)
            std::apply(*as<F>(buf), std::forward_as_tuple(std::forward<Args>(args)...));
        else
            return std::apply(*as<F>(buf), std::forward_as_tuple(std::forward<Args>(args)...));
    }

    template<typename F>
    static const ops_t *ops_for() noexcept
    {
        static constexpr ops_t ops{&call<F>,
                                   [](std::byte *dst, std::byte *src) noexcept
                                   {
                                       if constexpr(fits_inline<F>)
                                       {
                                           ::new(dst) F(std::move(*as<F>(src)));
                                           as<F>(src)->~F();
                                       }
                                       else
                                           *reinterpret_cast<F **>(dst) = *reinterpret_cast<F **>(src);
                                   },
                                   [](std::byte *buf) noexcept
                                   {
                                       if constexpr(fits_inline<F>)
                                           as<F>(buf)->~F();
                                       else
                                           delete as<F>(buf);
                                   }};
        return &ops;
    }

    void reset() noexcept
    {
        if(m_ops)
            m_ops->destroy(m_buf);
        m_ops = nullptr;
    }

    template<typename F>
    void emplace(F f)
    {
        if constexpr(fits_inline<F>)
            ::new(static_cast<void *>(m_buf)) F(std::move(f));
        else
            *reinterpret_cast<F **>(m_buf) = new F(std::move(f));
        m_ops = ops_for<F>();
    }

    void steal(move_only_function &o) noexcept
    {
        if(o.m_ops)
            o.m_ops->relocate(m_buf, o.m_buf);
        m_ops   = o.m_ops;
        o.m_ops = nullptr;
    }
};

}

#endif
