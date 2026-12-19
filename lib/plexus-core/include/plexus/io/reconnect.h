#ifndef HPP_GUARD_PLEXUS_IO_RECONNECT_H
#define HPP_GUARD_PLEXUS_IO_RECONNECT_H

#include "plexus/io/endpoint.h"
#include "plexus/io/io_error.h"
#include "plexus/io/reconnect_backoff.h"
#include "plexus/io/reconnect_options.h"

#include "plexus/io/detail/pending_ops.h"
#include "plexus/io/detail/outage_record.h"
#include "plexus/io/detail/session_timer.h"
#include "plexus/io/detail/io_error_class.h"

#include "plexus/policy.h"

#include "plexus/detail/compat.h"

#include <chrono>
#include <random>
#include <cstdint>
#include <utility>

namespace plexus::io {

template<typename Policy, typename Transport, typename Clock = std::chrono::steady_clock>
    requires plexus::Policy<Policy>
class reconnect
{
public:
    using timer_type = typename Policy::timer_type;

    reconnect(Transport &transport, typename Policy::executor_type executor, const reconnect_options &cfg, io::endpoint endpoint, std::uint64_t seed = 0)
            : m_transport(transport)
            , m_cfg(cfg)
            , m_endpoint(std::move(endpoint))
            , m_ops()
            , m_backoff_timer(executor, m_ops)
            , m_rng(seed)
            , m_outage()
            , m_dialing(false)
            , m_denied(false)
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
        if(m_dialing || m_ops.closing())
            return;
        m_denied = false;
        m_outage.begin();
        m_backoff_timer.cancel();
        dial();
    }

    // A forget outranks a permanent error: a peer whose awareness was withdrawn gets no dead edge.
    void notify_dial_failed(io_error e)
    {
        m_dialing = false;
        if(io::detail::is_permanent(e) && !m_denied)
            return report_dead();
        schedule_redial();
    }

    void mark_dial_settled() noexcept
    {
        m_dialing = false;
    }

    // A completed session ends the outage, so no backoff may outlive it: left armed it would tear the session down.
    void note_connected()
    {
        m_outage.reset();
        m_backoff_timer.cancel();
    }

    // Forget means forget: awareness for this peer was withdrawn, so an armed backoff is canceled
    // and any further redial is refused until a fresh start() re-authorizes it. A dial already
    // issued to the transport is denied at the build seam, which consults redial_denied().
    void deny_redial()
    {
        m_denied  = true;
        m_dialing = false;
        m_backoff_timer.cancel();
    }

    bool redial_denied() const noexcept
    {
        return m_denied;
    }

    bool dialing() const noexcept
    {
        return m_dialing;
    }

    // Denies every redial for good; pending() settles once an armed backoff wait has completed.
    void close()
    {
        deny_redial();
        m_ops.close();
    }

    io::detail::pending_ops &pending() noexcept
    {
        return m_ops;
    }

    // A transport drop of a dialed session, complete or still handshaking. A clean or intentional close must not route
    // here, so a self-defending close never amplifies into a redial. With no failed attempt since the last completed
    // session, the drop starts the outage the surrender bounds measure.
    void on_channel_dropped()
    {
        m_dialing = false;
        if(m_outage.attempt() == 0)
            m_outage.begin();
        schedule_redial();
    }

    std::uint32_t attempt_count() const noexcept
    {
        return m_outage.attempt();
    }

    bool is_surrendered() const noexcept
    {
        return m_outage.is_surrendered();
    }

private:
    Transport &m_transport;
    reconnect_options m_cfg;
    io::endpoint m_endpoint;
    io::detail::pending_ops m_ops;
    io::detail::session_timer<Policy> m_backoff_timer;
    std::mt19937_64 m_rng;
    io::detail::outage_record<Clock> m_outage;
    bool m_dialing;
    bool m_denied;
    plexus::detail::move_only_function<void()> m_on_redial_cb;
    plexus::detail::move_only_function<void()> m_on_dead_cb;

    void schedule_redial()
    {
        if(m_denied)
            return;
        m_outage.next_attempt();
        if(m_outage.surrendered(m_cfg))
            return report_dead();
        m_backoff_timer.arm(compute_backoff(m_cfg, m_outage.attempt(), m_rng), [this] { dial(); });
    }

    void dial()
    {
        m_dialing = true;
        if(m_on_redial_cb)
            m_on_redial_cb();
        m_transport.dial(m_endpoint);
    }

    void report_dead()
    {
        m_outage.mark_surrendered();
        if(m_on_dead_cb)
            m_on_dead_cb();
    }
};

}

#endif
