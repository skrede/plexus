#ifndef HPP_GUARD_EXAMPLES_MCU_ESP_IDF_LIVELINESS_BENCH_MAIN_SWEEP_CELL_H
#define HPP_GUARD_EXAMPLES_MCU_ESP_IDF_LIVELINESS_BENCH_MAIN_SWEEP_CELL_H

#include "plexus/io/peer_liveliness.h"
#include "plexus/io/liveliness_options.h"
#include "plexus/io/liveliness_peer_storage.h"

#include "plexus/node_id.h"

#include "freertos/FreeRTOS.h"
// task.h requires FreeRTOS.h to have been included before it.
#include "freertos/task.h"

#include "esp_timer.h"

#include <chrono>
#include <cstddef>
#include <cstdint>

namespace example {

inline constexpr int k_warmup_beats           = 3;
inline constexpr std::uint32_t k_eval_tick_ms = 10;

inline std::uint64_t now_ns()
{
    return static_cast<std::uint64_t>(esp_timer_get_time()) * 1000ull;
}

inline plexus::node_id peer_id(std::uint8_t tag)
{
    plexus::node_id id{};
    id[0] = static_cast<std::byte>(tag);
    return id;
}

using cell_arbiter = plexus::io::peer_liveliness<plexus::io::fixed_liveliness_peer_storage<8>>;

struct run_result
{
    std::int64_t latency_ms;
    int flaps;
};

// stamp() records the time of the evaluate about to run, so the first lost verdict carries the arbiter's
// own detection instant rather than a post-hoc read.
class verdict_tally
{
public:
    verdict_tally()
        : m_first_lost_ns(0)
        , m_eval_ns(0)
        , m_alive_count(0)
        , m_lost_count(0)
        , m_got_lost(false)
    {
    }

    void stamp(std::uint64_t eval_ns)
    {
        m_eval_ns = eval_ns;
    }

    void record(const plexus::io::peer_liveliness_event &ev)
    {
        if(ev.verdict == plexus::io::liveliness_verdict::alive)
        {
            ++m_alive_count;
            return;
        }
        ++m_lost_count;
        if(!m_got_lost)
        {
            m_got_lost      = true;
            m_first_lost_ns = m_eval_ns;
        }
    }

    bool lost() const
    {
        return m_got_lost;
    }

    run_result result(std::uint64_t last_hb_ns) const
    {
        const std::int64_t latency_ms = m_got_lost ? static_cast<std::int64_t>((m_first_lost_ns - last_hb_ns) / 1'000'000ull) : -1;
        const int flaps               = (m_alive_count > 0 ? m_alive_count - 1 : 0) + (m_lost_count > 0 ? m_lost_count - 1 : 0);
        return run_result{latency_ms, flaps};
    }

private:
    std::uint64_t m_first_lost_ns;
    std::uint64_t m_eval_ns;
    int m_alive_count;
    int m_lost_count;
    bool m_got_lost;
};

inline std::uint64_t beat_to_alive(cell_arbiter &arbiter, verdict_tally &tally, std::uint32_t interval_ms)
{
    const plexus::node_id id = peer_id(0x01);
    std::uint64_t last_hb_ns = 0;
    for(int i = 0; i < k_warmup_beats; ++i)
    {
        vTaskDelay(pdMS_TO_TICKS(interval_ms));
        last_hb_ns = now_ns();
        tally.stamp(last_hb_ns);
        arbiter.note_heartbeat(id, last_hb_ns);
        arbiter.evaluate(last_hb_ns);
    }
    return last_hb_ns;
}

inline void await_lost(cell_arbiter &arbiter, verdict_tally &tally, std::uint64_t deadline_ns)
{
    while(!tally.lost())
    {
        vTaskDelay(pdMS_TO_TICKS(k_eval_tick_ms));
        const std::uint64_t eval_ns = now_ns();
        tally.stamp(eval_ns);
        arbiter.evaluate(eval_ns);
        if(eval_ns > deadline_ns)
            break;
    }
}

inline run_result run_cell(std::uint32_t interval_ms, std::uint32_t miss_limit)
{
    plexus::io::liveliness_options opts;
    opts.heartbeat_interval   = std::chrono::milliseconds(interval_ms);
    opts.heartbeat_miss_limit = miss_limit;

    cell_arbiter arbiter{opts};
    verdict_tally tally;
    arbiter.on_verdict([&tally](const plexus::io::peer_liveliness_event &ev)
                       { tally.record(ev); });
    arbiter.add_subscriber();

    const std::uint64_t last_hb_ns = beat_to_alive(arbiter, tally, interval_ms);
    await_lost(arbiter, tally, last_hb_ns + static_cast<std::uint64_t>(miss_limit) * interval_ms * 4ull * 1'000'000ull);
    return tally.result(last_hb_ns);
}

}

#endif
