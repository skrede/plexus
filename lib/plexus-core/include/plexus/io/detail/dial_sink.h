#ifndef HPP_GUARD_PLEXUS_IO_DETAIL_DIAL_SINK_H
#define HPP_GUARD_PLEXUS_IO_DETAIL_DIAL_SINK_H

#include "plexus/io/dial_token.h"

#include "plexus/detail/compat.h"

#include <cstddef>
#include <utility>
#include <concepts>
#include <type_traits>

namespace plexus::io::detail {

template<typename F, typename... Args>
concept token_sink = std::is_invocable_r_v<void, F &, Args..., dial_token>;

template<typename F, typename... Args>
concept tokenless_sink = !token_sink<F, Args...> && std::is_invocable_r_v<void, F &, Args...>;

// A dial's completion sink, built from a callable that takes the dial's token last or from one that takes none.
template<typename... Args>
class dial_sink
{
public:
    dial_sink(std::nullptr_t = nullptr) noexcept
            : m_sink_cb()
    {
    }

    template<typename F>
        requires(!std::same_as<F, dial_sink> && token_sink<F, Args...>)
    dial_sink(F fn)
            : m_sink_cb(std::move(fn))
    {
    }

    template<typename F>
        requires(!std::same_as<F, dial_sink> && tokenless_sink<F, Args...>)
    dial_sink(F fn)
            : m_sink_cb(without_token(std::move(fn)))
    {
    }

    explicit operator bool() const noexcept
    {
        return static_cast<bool>(m_sink_cb);
    }

    void operator()(Args... args, dial_token token = {})
    {
        m_sink_cb(std::forward<Args>(args)..., token);
    }

private:
    using callable = plexus::detail::move_only_function<void(Args..., dial_token)>;

    callable m_sink_cb;

    template<typename F>
    static callable without_token(F fn)
    {
        if constexpr(plexus::detail::is_move_only_function_v<F> || std::is_pointer_v<F>)
            if(!fn)
                return nullptr;
        return [fn = std::move(fn)](Args... args, dial_token) mutable { fn(std::forward<Args>(args)...); };
    }
};

}

#endif
