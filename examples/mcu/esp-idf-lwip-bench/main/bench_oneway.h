#ifndef HPP_GUARD_EXAMPLES_MCU_ESP_IDF_LWIP_BENCH_MAIN_BENCH_ONEWAY_H
#define HPP_GUARD_EXAMPLES_MCU_ESP_IDF_LWIP_BENCH_MAIN_BENCH_ONEWAY_H

#include "bench_workload.h"

#include "plexus/publisher.h"

#include "esp_timer.h"
#include "esp_heap_caps.h"

#include <span>
#include <array>
#include <cstdio>
#include <cstddef>
#include <cstdint>

namespace example {

// The per-tick offer is a byte budget of two default egress caps, not a message count: a fixed count either
// fails to fill the cap at small payloads or floods it at large ones and starves the drain. The offer stays
// sized to the default cap across cap variants so the cap is the sole variable under test, and the count is
// bounded so the smallest payload cannot burst pathologically. A settle interval after each window lets
// in-flight sheds drain, so they do not leak into the next tier's count.
inline constexpr std::size_t k_oneway_cap_bytes   = 8192;
inline constexpr std::uint32_t k_oneway_max_batch = 1024;
inline constexpr std::int64_t k_oneway_window_us  = 3000000;
inline constexpr std::int64_t k_oneway_settle_us  = 500000;

// The runner parses these key=value pairs; keep the format stable.
inline void emit_throughput(const char *policy, std::size_t tier, std::uint32_t msgs, std::uint64_t bytes, std::int64_t elapsed_us, std::uint32_t dropped)
{
    std::printf("BENCH throughput policy=%s tier=%u msgs=%u bytes=%llu elapsed_us=%lld dropped=%u\n",
                policy, static_cast<unsigned>(tier), static_cast<unsigned>(msgs), static_cast<unsigned long long>(bytes), static_cast<long long>(elapsed_us), static_cast<unsigned>(dropped));
}

// Each tick publishes a bounded batch and returns so the run loop drains egress between ticks; a tight
// publish() loop never yields the single-threaded cooperative executor and sends nothing.
struct oneway_driver
{
    plexus::publisher<void> &stream;
    std::size_t tier;
    std::array<std::byte, k_max_tier_bytes> buffer{};
    std::uint32_t offered{0};

    std::uint32_t batch() const
    {
        const std::uint32_t n = static_cast<std::uint32_t>(2 * k_oneway_cap_bytes / tier);
        if(n < 1)
            return 1;
        return n > k_oneway_max_batch ? k_oneway_max_batch : n;
    }

    void offer_batch()
    {
        const std::uint32_t n = batch();
        const std::span<const std::byte> msg{buffer.data(), tier};
        for(std::uint32_t i = 0; i < n; ++i)
            stream.publish(msg);
        offered += n;
    }
};

// Each tier offers for a fixed window, then settles so the pipeline drains before the counts are read.
struct oneway_runner
{
    const char *policy;
    oneway_driver &driver;
    std::size_t tier_index{0};
    std::uint32_t offered_base{0};
    std::uint32_t dropped_base{0};
    std::int64_t window_start{0};
    std::int64_t settle_start{0};
    bool offering{true};
    bool running{true};

    void start()
    {
        driver.tier  = k_payload_tiers[tier_index];
        window_start = esp_timer_get_time();
    }

    void tick(std::uint32_t dropped_total)
    {
        if(!running)
            return;
        const std::int64_t now = esp_timer_get_time();
        if(offering)
            return offer(now);
        if(now - settle_start < k_oneway_settle_us)
            return;
        close_tier(dropped_total);
    }

    void offer(std::int64_t now)
    {
        if(now - window_start < k_oneway_window_us)
            return driver.offer_batch();
        offering     = false;
        settle_start = now;
    }

    void close_tier(std::uint32_t dropped_total)
    {
        const std::uint32_t offered  = driver.offered - offered_base;
        const std::uint32_t dropped  = dropped_total - dropped_base;
        const std::uint32_t accepted = offered > dropped ? offered - dropped : 0;
        emit_throughput(policy, driver.tier, accepted, static_cast<std::uint64_t>(accepted) * driver.tier, k_oneway_window_us, dropped);
        if(++tier_index >= k_payload_tiers.size())
            return finish();
        offered_base = driver.offered;
        dropped_base = dropped_total;
        driver.tier  = k_payload_tiers[tier_index];
        offering     = true;
        window_start = esp_timer_get_time();
    }

    void finish()
    {
        running = false;
        // The free heap at sweep end proves the (possibly deep) egress cap fit beside the Wi-Fi stack;
        // rx_stack_bytes is 0 because the poll-drive one-way path runs no RX task.
        emit_resource(policy, 0, esp_get_free_heap_size());
    }
};

// One offer per run-loop tick, not a self-re-arming sub-park timer, so the loop always reaches its park and
// a saturating stream never starves the task watchdog the way a perpetually-overdue timer does.
template<typename Transport>
struct oneway_source
{
    oneway_runner &runner;
    Transport &transport;

    void poll()
    {
        runner.tick(transport.dropped());
    }
};

}

#endif
