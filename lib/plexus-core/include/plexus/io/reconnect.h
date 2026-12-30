#ifndef HPP_GUARD_PLEXUS_IO_RECONNECT_H
#define HPP_GUARD_PLEXUS_IO_RECONNECT_H

#include "plexus/io/endpoint.h"
#include "plexus/io/io_error.h"
#include "plexus/io/dial_token.h"
#include "plexus/io/reconnect_options.h"

#include "plexus/io/detail/timed_wait.h"
#include "plexus/io/detail/pending_ops.h"
#include "plexus/io/detail/bounded_dial.h"
#include "plexus/io/detail/io_error_class.h"
#include "plexus/io/detail/redial_progress.h"
#include "plexus/io/detail/redial_schedule.h"

#include "plexus/policy.h"

#include "plexus/detail/compat.h"

#include <chrono>
#include <cstdint>
#include <utility>

namespace plexus::io {

template<typename Policy, typename Transport, typename Clock = std::chrono::steady_clock>
    requires plexus::Policy<Policy>
class reconnect : public io::detail::redial_progress
{
public:
    using timer_type = typename Policy::timer_type;

    reconnect(Transport &transport, typename Policy::executor_type executor, const reconnect_options &cfg, io::endpoint endpoint, std::uint64_t seed = 0,
              std::chrono::nanoseconds dial_timeout = {}, std::uint32_t slot = 0)
            : io::detail::redial_progress(slot)
            , m_ops()
            , m_timer(executor, m_ops)
            , m_outage(cfg, seed)
            , m_dial(transport, std::move(endpoint), dial_timeout, m_timer)
    {
    }

    void on_redial(plexus::detail::move_only_function<void()> cb)
    {
        m_on_redial_cb = std::move(cb);
    }

    void on_dead(plexus::detail::move_only_function<void()> cb)
    {
        m_on_dead_cb = std::move(cb);
    }

    // IDEMPOTENT while a dial is in flight, and an armed backoff is canceled: a second concurrent dial for the one slot
    // would let the later session build destroy the earlier channel while its handshake write is still queued — a
    // use-after-free on the write completion.
    void start()
    {
        if(dialing() || m_ops.closing())
            return;
        if(state() != redial_state::backing_off)
            m_outage.open();
        m_timer.cancel();
        dial();
    }

    // Without the dial's token an abort may be the end of a dial this driver canceled, so it counts for nothing.
    void notify_dial_failed(io_error e)
    {
        if(e != io_error::operation_aborted)
            fail_attempt(e);
    }

    // A dial loses its token before the driver cancels it, so an abort of the current, unanswered dial is the transport's own.
    void notify_dial_failed(io_error e, dial_token dialed)
    {
        const bool counts = e != io_error::operation_aborted || state() == redial_state::dialing;
        if(counts && dialed == token())
            fail_attempt(e);
    }

    void mark_dial_settled()
    {
        note_dial_answered();
        hand_over();
    }

    void note_dial_answered()
    {
        if(dialing())
            m_timer.cancel();
        answer_dial();
    }

    // A completed session ends the outage, so no backoff may outlive it: left armed it would tear the session down.
    void note_connected()
    {
        m_outage.reset();
        leave_dial_for(redial_state::connected);
    }

    // Forget means forget: awareness for this peer was withdrawn, so an armed backoff or a dial in flight is canceled
    // and any further redial is refused until a fresh start() re-authorizes it. A channel already dialed is denied at
    // the build seam, which consults redial_denied().
    void deny_redial()
    {
        leave_dial_for(redial_state::denied);
    }

    // Denies every redial for good; pending() settles once an armed wait has completed.
    void close()
    {
        leave_dial_for(redial_state::closed);
        m_ops.close();
    }

    io::detail::pending_ops &pending() noexcept
    {
        return m_ops;
    }

    // A transport drop of a dialed session, complete or still handshaking. A clean or intentional close must not route
    // here, so a self-defending close never amplifies into a redial.
    void on_channel_dropped()
    {
        mark_dial_settled();
        m_outage.note_drop();
        schedule_redial();
    }

    std::uint32_t attempt_count() const noexcept
    {
        return m_outage.attempt();
    }

private:
    io::detail::pending_ops m_ops;
    // The backoff of a scheduled redial, and the deadline of a dial in flight.
    io::detail::timed_wait<timer_type> m_timer;
    io::detail::redial_schedule<Clock> m_outage;
    io::detail::bounded_dial<Policy, Transport> m_dial;
    plexus::detail::move_only_function<void()> m_on_redial_cb;
    plexus::detail::move_only_function<void()> m_on_dead_cb;

    // A forget outranks a permanent error: a peer whose awareness was withdrawn gets no dead edge.
    void fail_attempt(io_error e)
    {
        mark_dial_settled();
        if(io::detail::is_permanent(e) && !redial_denied())
            return give_up(redial_state::refused);
        schedule_redial();
    }

    void schedule_redial()
    {
        if(redial_denied())
            return;
        const auto wait = m_outage.next_wait();
        if(!wait)
            return give_up(redial_state::surrendered);
        leave_for(redial_state::backing_off);
        m_timer.arm(*wait, [this] { dial(); });
    }

    void dial()
    {
        const auto minted = begin_dial();
        if(m_on_redial_cb)
            m_on_redial_cb();
        // Tearing the old session down can end in a forget, a close or a newer dial, which leaves nothing to dial here.
        if(dialing() && token() == minted)
            m_dial.issue(minted, [this] { notify_dial_failed(io_error::timed_out); });
    }

    void leave_dial_for(redial_state next)
    {
        const bool in_flight = dialing();
        leave_for(next);
        m_timer.cancel();
        if(in_flight)
            m_dial.cancel();
    }

    void give_up(redial_state end)
    {
        leave_dial_for(end);
        if(m_on_dead_cb)
            m_on_dead_cb();
    }
};

}

#endif
