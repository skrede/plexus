#ifndef HPP_GUARD_PLEXUS_IO_DETAIL_SESSION_TIMER_H
#define HPP_GUARD_PLEXUS_IO_DETAIL_SESSION_TIMER_H

#include "plexus/io/detail/pending_ops.h"

#include <chrono>
#include <cstdint>
#include <utility>
#include <system_error>

namespace plexus::io::detail {

// A timer whose waits supersede one another. A steady timer's cancel() and expires_after() cannot recall a completion
// already queued with success, so each arm and cancel starts a new generation and a completion acts only for its own.
template<typename Policy>
class session_timer
{
public:
    session_timer(typename Policy::executor_type executor, pending_ops &waits)
            : m_waits(waits)
            , m_generation(0)
            , m_timer(executor)
    {
    }

    template<typename OnDue>
    void arm(std::chrono::nanoseconds wait, OnDue on_due)
    {
        const std::uint64_t generation = ++m_generation;
        m_timer.expires_after(std::chrono::duration_cast<std::chrono::milliseconds>(wait));
        m_waits.begin();
        m_timer.async_wait(
                [this, generation, on_due = std::move(on_due)](std::error_code ec)
                {
                    m_waits.end();
                    if(!ec && generation == m_generation)
                        on_due();
                });
    }

    void cancel()
    {
        ++m_generation;
        m_timer.cancel();
    }

private:
    pending_ops &m_waits;
    std::uint64_t m_generation;
    typename Policy::timer_type m_timer;
};

}

#endif
