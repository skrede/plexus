#ifndef HPP_GUARD_PLEXUS_IO_DETAIL_SESSION_LIFECYCLE_H
#define HPP_GUARD_PLEXUS_IO_DETAIL_SESSION_LIFECYCLE_H

#include "plexus/io/detail/timed_wait.h"
#include "plexus/io/detail/pending_ops.h"
#include "plexus/io/detail/engine_internal.h"

#include "plexus/io/io_error.h"
#include "plexus/io/session_state.h"
#include "plexus/io/lifecycle_event.h"
#include "plexus/io/disconnect_cause.h"

#include "plexus/policy.h"

#include <chrono>
#include <cstdint>
#include <optional>

namespace plexus::io::detail {

template<typename Policy>
class session_events;

// Public because the session's parts share it: the handshake and the subscribe retry arm their waits on the timer, and
// teardown and the intake read and move the state and the epochs. The waits are declared before the timer that counts on them.
template<typename Policy>
struct session_lifecycle
{
    using clock_type = plexus::timer_clock_t<typename Policy::timer_type>;

    explicit session_lifecycle(typename Policy::executor_type executor)
            : dropped(false)
            , waits()
            , state(session_state::handshaking)
            , session_id(0)
            , timer(executor, waits)
            , peer_session_id(0)
            , transport_error()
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
        return state == session_state::demoted;
    }

    void record_end(io::disconnect_cause cause, std::optional<io_error> error = std::nullopt)
    {
        disconnect_cause = cause;
        transport_error  = error;
    }

    void maybe_fire_ready(bool subscribes_idle, session_events<Policy> &events)
    {
        if(!subscribes_idle || state != session_state::established)
            return;
        state = session_state::ready;
        events.fire_lifecycle(lifecycle_edge::ready);
    }

    // The channel broke. A dialed handshake outlives that until its window expires or its redial replaces it.
    bool dropped;
    pending_ops waits;
    session_state state;
    std::uint64_t session_id;
    timed_wait<typename Policy::timer_type> timer;
    std::uint64_t peer_session_id;
    std::optional<io_error> transport_error;
    io::disconnect_cause disconnect_cause;
    typename clock_type::time_point last_admitted;
};

}

#endif
