#ifndef HPP_GUARD_PLEXUS_IO_DETAIL_OUTAGE_RECORD_H
#define HPP_GUARD_PLEXUS_IO_DETAIL_OUTAGE_RECORD_H

#include "plexus/io/reconnect_backoff.h"
#include "plexus/io/reconnect_options.h"

#include <chrono>
#include <cstdint>

namespace plexus::io::detail {

template<typename Clock>
class outage_record
{
public:
    outage_record()
            : m_surrendered(false)
            , m_attempt(0)
            , m_first_attempt()
    {
    }

    void begin() noexcept
    {
        m_first_attempt = Clock::now();
    }

    void next_attempt() noexcept
    {
        ++m_attempt;
    }

    void reset() noexcept
    {
        m_attempt     = 0;
        m_surrendered = false;
    }

    bool surrendered(const reconnect_options &cfg) const noexcept
    {
        return surrender_reached(cfg, m_attempt, elapsed());
    }

    std::uint32_t attempt() const noexcept
    {
        return m_attempt;
    }

    bool is_surrendered() const noexcept
    {
        return m_surrendered;
    }

    void mark_surrendered() noexcept
    {
        m_surrendered = true;
    }

private:
    bool m_surrendered;
    std::uint32_t m_attempt;
    typename Clock::time_point m_first_attempt;

    std::chrono::milliseconds elapsed() const noexcept
    {
        return std::chrono::duration_cast<std::chrono::milliseconds>(Clock::now() - m_first_attempt);
    }
};

}

#endif
