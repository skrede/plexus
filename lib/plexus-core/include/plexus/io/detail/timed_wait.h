#ifndef HPP_GUARD_PLEXUS_IO_DETAIL_TIMED_WAIT_H
#define HPP_GUARD_PLEXUS_IO_DETAIL_TIMED_WAIT_H

#include "plexus/io/detail/pending_ops.h"

#include "plexus/policy.h"

#include <chrono>
#include <cstdint>
#include <utility>
#include <optional>
#include <algorithm>
#include <system_error>

namespace plexus::io::detail {

// One wait at a time over any timer. A timer cannot always recall a completion it has already queued with success, so
// each arm and cancel starts a new generation and a completion acts only for its own.
template<plexus::timer Timer>
class timed_wait
{
    using clock_type = plexus::timer_clock_t<Timer>;

public:
    template<typename Executor>
    timed_wait(Executor &&executor, pending_ops &waits)
            : m_waits(waits)
            , m_generation(0)
            , m_deadline(std::nullopt)
            , m_timer(std::forward<Executor>(executor))
    {
    }

    timed_wait(const timed_wait &)            = delete;
    timed_wait &operator=(const timed_wait &) = delete;

    // The new wait begins before the old one ends, which may be inside expires_after(), so a closing owner does not
    // settle in between.
    template<typename OnDue>
    void arm(std::chrono::nanoseconds wait, OnDue on_due)
    {
        const std::uint64_t generation = ++m_generation;
        m_deadline                     = deadline_after(wait);
        m_waits.begin();
        m_timer.expires_after(std::chrono::duration_cast<std::chrono::milliseconds>(wait));
        m_timer.async_wait(
                [this, generation, on_due = std::move(on_due)](std::error_code ec) mutable
                {
                    m_waits.end();
                    if(generation != m_generation)
                        return;
                    m_deadline.reset();
                    if(!ec)
                        on_due();
                });
    }

    void cancel()
    {
        ++m_generation;
        m_deadline.reset();
        m_timer.cancel();
    }

    bool armed() const noexcept
    {
        return m_deadline.has_value();
    }

    // Zero when nothing is armed, and when the wait is due but its handler has not run yet.
    std::chrono::nanoseconds remaining() const
    {
        if(!m_deadline)
            return std::chrono::nanoseconds::zero();
        const auto left = std::chrono::duration_cast<std::chrono::nanoseconds>(*m_deadline - clock_type::now());
        return std::max(left, std::chrono::nanoseconds::zero());
    }

private:
    pending_ops &m_waits;
    std::uint64_t m_generation;
    std::optional<typename clock_type::time_point> m_deadline;
    Timer m_timer;

    // Capped at the clock's last instant, so a wait that means "never" does not overflow.
    static typename clock_type::time_point deadline_after(std::chrono::nanoseconds wait)
    {
        using duration = typename clock_type::duration;
        const auto now = clock_type::now();
        return now + std::min(std::chrono::duration_cast<duration>(wait), duration(clock_type::time_point::max() - now));
    }
};

}

#endif
