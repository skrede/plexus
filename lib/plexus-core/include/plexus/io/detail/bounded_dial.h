#ifndef HPP_GUARD_PLEXUS_IO_DETAIL_BOUNDED_DIAL_H
#define HPP_GUARD_PLEXUS_IO_DETAIL_BOUNDED_DIAL_H

#include "plexus/io/detail/timed_wait.h"

#include "plexus/io/endpoint.h"

#include <chrono>
#include <utility>

namespace plexus::io::detail {

// One slot's dial at its transport. The timer belongs to the driver, which keeps it idle while a dial is in flight, so
// the dial's deadline runs on it.
template<typename Policy, typename Transport>
class bounded_dial
{
public:
    bounded_dial(Transport &transport, io::endpoint endpoint, std::chrono::nanoseconds timeout, timed_wait<typename Policy::timer_type> &timer)
            : m_in_flight(false)
            , m_transport(transport)
            , m_endpoint(std::move(endpoint))
            , m_timer(timer)
            , m_timeout(timeout)
    {
    }

    bounded_dial(const bounded_dial &)            = delete;
    bounded_dial &operator=(const bounded_dial &) = delete;

    bool in_flight() const noexcept
    {
        return m_in_flight;
    }

    // Holds the slot against a second dial while the caller prepares this one.
    void reserve() noexcept
    {
        m_in_flight = true;
    }

    // on_expired runs after the transport was told to cancel, whose own report of the dial is then operation_aborted.
    template<typename OnExpired>
    void issue(OnExpired on_expired)
    {
        if(m_timeout > std::chrono::nanoseconds::zero())
            m_timer.arm(m_timeout,
                        [this, on_expired = std::move(on_expired)]
                        {
                            m_transport.cancel_dial(m_endpoint);
                            on_expired();
                        });
        m_transport.dial(m_endpoint);
    }

    // An answered dial has met its deadline, but it stays in flight until its channel is installed.
    void answer()
    {
        if(m_in_flight)
            m_timer.cancel();
    }

    void settle()
    {
        answer();
        m_in_flight = false;
    }

    void cancel()
    {
        if(!m_in_flight)
            return;
        settle();
        m_transport.cancel_dial(m_endpoint);
    }

private:
    bool m_in_flight;
    Transport &m_transport;
    io::endpoint m_endpoint;
    timed_wait<typename Policy::timer_type> &m_timer;
    std::chrono::nanoseconds m_timeout;
};

}

#endif
