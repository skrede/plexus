#ifndef HPP_GUARD_PLEXUS_IO_DETAIL_SESSION_LIFECYCLE_H
#define HPP_GUARD_PLEXUS_IO_DETAIL_SESSION_LIFECYCLE_H

#include "plexus/io/detail/timed_wait.h"
#include "plexus/io/detail/pending_ops.h"
#include "plexus/io/detail/engine_internal.h"

#include "plexus/io/lifecycle_event.h"
#include "plexus/io/disconnect_cause.h"

#include "plexus/policy.h"

#include <chrono>
#include <cstdint>

namespace plexus::io::detail {

template<typename Policy>
class session_events;

// Public because the session's parts share it: the handshake and the subscribe retry arm their waits on the timer, and
// teardown and the intake read and reset the flags and epochs. The waits are declared before the timer that counts on them.
template<typename Policy>
struct session_lifecycle
{
    using clock_type = plexus::timer_clock_t<typename Policy::timer_type>;

    explicit session_lifecycle(typename Policy::executor_type executor)
            : torn_down(false)
            , waits()
            , quiet_teardown(false)
            , session_id(0)
            , forwarders_installed(false)
            , timer(executor, waits)
            , peer_session_id(0)
            , ready_latched_this_cycle(false)
            , closed_for_protocol_error(false)
            , disconnect_cause(io::disconnect_cause::unspecified)
            , last_admitted()
    {
    }

    session_lifecycle(const session_lifecycle &)            = delete;
    session_lifecycle &operator=(const session_lifecycle &) = delete;

    bool silent(std::chrono::nanoseconds window) const
    {
        return clock_type::now() - last_admitted > window;
    }

    bool silent(detail::engine_internal_t, std::chrono::nanoseconds window) const
    {
        return silent(window);
    }

    bool is_demoted(detail::engine_internal_t) const noexcept
    {
        return quiet_teardown;
    }

    void maybe_fire_ready(bool subscribes_idle, session_events<Policy> &events)
    {
        if(!forwarders_installed || !subscribes_idle || ready_latched_this_cycle)
            return;
        ready_latched_this_cycle = true;
        events.fire_lifecycle(lifecycle_edge::ready);
    }

    bool torn_down;
    pending_ops waits;
    bool quiet_teardown;
    std::uint64_t session_id;
    bool forwarders_installed;
    timed_wait<typename Policy::timer_type> timer;
    std::uint64_t peer_session_id;
    bool ready_latched_this_cycle;
    bool closed_for_protocol_error;
    io::disconnect_cause disconnect_cause;
    typename clock_type::time_point last_admitted;
};

}

#endif
