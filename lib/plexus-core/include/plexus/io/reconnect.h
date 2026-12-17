#ifndef HPP_GUARD_PLEXUS_IO_RECONNECT_H
#define HPP_GUARD_PLEXUS_IO_RECONNECT_H

#include "plexus/io/endpoint.h"
#include "plexus/io/io_error.h"
#include "plexus/io/reconnect_backoff.h"
#include "plexus/io/reconnect_options.h"

#include "plexus/io/detail/pending_ops.h"
#include "plexus/io/detail/session_timer.h"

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
            , m_first_attempt()
            , m_attempt(0)
            , m_surrendered(false)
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
        m_denied        = false;
        m_first_attempt = Clock::now();
        m_backoff_timer.cancel();
        dial();
    }

    void notify_dial_failed()
    {
        m_dialing = false;
        schedule_redial();
    }

    void mark_dial_settled() noexcept
    {
        m_dialing = false;
    }

    // A completed session ends the outage, so no backoff may outlive it: left armed it would tear the session down.
    void note_connected()
    {
        m_attempt     = 0;
        m_surrendered = false;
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
        if(m_attempt == 0)
            m_first_attempt = Clock::now();
        schedule_redial();
    }

    std::uint32_t attempt_count() const noexcept
    {
        return m_attempt;
    }

    bool is_surrendered() const noexcept
    {
        return m_surrendered;
    }

private:
    Transport &m_transport;
    reconnect_options m_cfg;
    io::endpoint m_endpoint;
    io::detail::pending_ops m_ops;
    io::detail::session_timer<Policy> m_backoff_timer;
    std::mt19937_64 m_rng;
    typename Clock::time_point m_first_attempt;
    std::uint32_t m_attempt;
    bool m_surrendered;
    bool m_dialing;
    bool m_denied;
    plexus::detail::move_only_function<void()> m_on_redial_cb;
    plexus::detail::move_only_function<void()> m_on_dead_cb;

    void schedule_redial()
    {
        if(m_denied)
            return;
        ++m_attempt;
        if(surrendered())
            return report_dead();
        m_backoff_timer.arm(compute_backoff(m_cfg, m_attempt, m_rng), [this] { dial(); });
    }

    void dial()
    {
        m_dialing = true;
        if(m_on_redial_cb)
            m_on_redial_cb();
        m_transport.dial(m_endpoint);
    }

    bool surrendered() const noexcept
    {
        return surrender_reached(m_cfg, m_attempt, elapsed());
    }

    std::chrono::milliseconds elapsed() const noexcept
    {
        return std::chrono::duration_cast<std::chrono::milliseconds>(Clock::now() - m_first_attempt);
    }

    void report_dead()
    {
        m_surrendered = true;
        if(m_on_dead_cb)
            m_on_dead_cb();
    }
};

}

#endif
