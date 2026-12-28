#ifndef HPP_GUARD_PLEXUS_IO_DETAIL_REDIAL_SCHEDULE_H
#define HPP_GUARD_PLEXUS_IO_DETAIL_REDIAL_SCHEDULE_H

#include "plexus/io/reconnect_backoff.h"
#include "plexus/io/reconnect_options.h"

#include <chrono>
#include <random>
#include <cstdint>
#include <optional>

namespace plexus::io::detail {

template<typename Clock>
class redial_schedule
{
public:
    redial_schedule(const reconnect_options &cfg, std::uint64_t seed)
            : m_surrendered(false)
            , m_attempt(0)
            , m_engine(seed)
            , m_options(cfg)
            , m_began()
    {
    }

    // Starts an outage of its own, whatever the last one spent.
    void open() noexcept
    {
        reset();
        begin();
    }

    void begin() noexcept
    {
        m_began = Clock::now();
    }

    // With no failed attempt since the last reset, the drop starts the outage the surrender bounds measure.
    void note_drop() noexcept
    {
        if(m_attempt == 0)
            begin();
    }

    void reset() noexcept
    {
        m_attempt     = 0;
        m_surrendered = false;
    }

    // Counts one failed attempt. Empty once that failure spends a bound, and then the engine is not drawn from.
    std::optional<std::chrono::milliseconds> next_wait()
    {
        ++m_attempt;
        if(surrender_reached(m_options, m_attempt, elapsed()))
            return std::nullopt;
        return compute_backoff(m_options, m_attempt, m_engine);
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
    std::mt19937_64 m_engine;
    reconnect_options m_options;
    typename Clock::time_point m_began;

    std::chrono::milliseconds elapsed() const noexcept
    {
        return std::chrono::duration_cast<std::chrono::milliseconds>(Clock::now() - m_began);
    }
};

}

#endif
