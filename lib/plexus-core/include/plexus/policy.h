#ifndef HPP_GUARD_PLEXUS_POLICY_H
#define HPP_GUARD_PLEXUS_POLICY_H

#include "plexus/detail/compat.h"

#include "plexus/io/byte_channel.h"

#include <chrono>
#include <utility>
#include <concepts>
#include <system_error>

namespace plexus {

// A wait completes exactly once, and the completion may run inside the call that cancels or re-arms it or later. Its
// error code is no reliable sign of a stale wait, since a cancel can come too late to change a queued success: a caller
// compares generations.
// expires_after has no return constraint: a steady-timer backend may return the
// count of canceled waits.
template<typename T>
concept timer = requires(T &t, std::chrono::milliseconds dur, detail::move_only_function<void(std::error_code)> handler) {
    t.expires_after(dur);
    { t.async_wait(std::move(handler)) } -> std::same_as<void>;
    { t.cancel() } -> std::same_as<void>;
};

// A timer may name the clock it fires on; one that names none runs on the steady clock.
template<typename Timer>
struct timer_clock
{
    using type = std::chrono::steady_clock;
};

template<typename Timer>
    requires requires { typename Timer::clock_type; }
struct timer_clock<Timer>
{
    using type = typename Timer::clock_type;
};

template<typename Timer>
using timer_clock_t = typename timer_clock<Timer>::type;

// Channel construction is deliberately NOT a Policy constraint: it is transport-
// specific and owned by transport_backend; requiring executor-alone construction
// would force a sentinel/setter mutation on any channel needing more.
template<typename P>
concept Policy =
        requires {
            typename P::executor_type;
            typename P::byte_channel_type;
            typename P::timer_type;
            typename P::byte_owner;
        } && io::byte_channel<typename P::byte_channel_type> && timer<typename P::timer_type> && std::constructible_from<typename P::timer_type, typename P::executor_type> &&
        std::constructible_from<typename P::timer_type, typename P::executor_type, std::error_code &> && requires(typename P::executor_type ex, detail::move_only_function<void()> fn) {
            P::post(ex, std::move(fn));
            { P::post_from_thread(ex, std::move(fn)) } -> std::same_as<bool>;
            { P::running_in_this_thread(ex) } -> std::same_as<bool>;
            { P::inside_executor(ex) } -> std::same_as<bool>;
            P::release_driver(ex);
        };

}

#endif
