#ifndef HPP_GUARD_PLEXUS_IO_DETAIL_PRIORITY_BAND_QUEUE_H
#define HPP_GUARD_PLEXUS_IO_DETAIL_PRIORITY_BAND_QUEUE_H

#include "plexus/io/detail/drop_event.h"
#include "plexus/io/detail/egress_band.h"

#include "plexus/io/priority.h"
#include "plexus/io/congestion.h"

#include "plexus/wire_bytes.h"

#include <array>
#include <cstddef>
#include <utility>
#include <algorithm>

namespace plexus::io::detail {

// The fixed number of egress priority bands one destination is split into; a small constant bounds the per-destination band cost.
constexpr std::size_t k_egress_bands = 4;

// Map a priority to a band index: realtime -> 0 (highest drain priority) ... background
// -> 3. Drain order is ascending band index = descending priority, so the inversion
// subtracts the enum value from the top band, clamped to the last band out-of-range.
inline std::size_t band_of(priority p) noexcept
{
    const std::size_t inverted = k_egress_bands - 1 - static_cast<std::size_t>(p);
    return std::min(inverted, k_egress_bands - 1);
}

// One destination's N priority bands of frame-owner handles.
class priority_band_queue
{
public:
    bool has_work() const noexcept
    {
        for(const auto &b : m_bands)
            if(!b.empty())
                return true;
        return false;
    }

    // Admit a framed-buffer owner into the given band under the per-message congestion mode
    // (addref, no byte copy). Returns false only when a full band refuses (block/drop_newest).
    bool enqueue(std::size_t band, io::congestion congestion, wire_bytes<> frame)
    {
        return m_bands[band].push(congestion, std::move(frame));
    }

    // As enqueue, but returns the admission's drop cause (none on a clean admit; drop_oldest
    // when a full band evicted to admit; drop_newest/blocked when a full band refused). The
    // per-(topic, band) drop counter is bumped from this verdict at the fan-out site.
    drop_cause enqueue_with_verdict(std::size_t band, io::congestion congestion, wire_bytes<> frame)
    {
        return m_bands[band].push_with_verdict(congestion, std::move(frame));
    }

    // The front owner of the highest non-empty band (lowest index), or nullptr when no band
    // holds work. The owner stays band-resident (pinning the bytes) until the caller hands it
    // to channel.send THEN calls pop_highest — the in-flight-safe ordering.
    const wire_bytes<> *front_highest() const
    {
        for(const auto &b : m_bands)
            if(!b.empty())
                return &b.front();
        return nullptr;
    }

    // Advance the FIFO tail of the highest non-empty band (the one front_highest returned).
    void pop_highest()
    {
        for(auto &b : m_bands)
            if(!b.empty())
                return b.pop();
    }

    std::size_t dropped_oldest_count(std::size_t band) const noexcept
    {
        return m_bands[band].dropped_oldest();
    }

    std::size_t dropped_newest_count(std::size_t band) const noexcept
    {
        return m_bands[band].dropped_newest();
    }

    std::size_t blocked_count(std::size_t band) const noexcept
    {
        return m_bands[band].blocked();
    }

private:
    std::array<egress_band, k_egress_bands> m_bands;
};

}

#endif
