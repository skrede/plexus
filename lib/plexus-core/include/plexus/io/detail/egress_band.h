#ifndef HPP_GUARD_PLEXUS_IO_DETAIL_EGRESS_BAND_H
#define HPP_GUARD_PLEXUS_IO_DETAIL_EGRESS_BAND_H

#include "plexus/io/detail/drop_event.h"

#include "plexus/io/congestion.h"

#include "plexus/wire_bytes.h"

#include <vector>
#include <cstddef>
#include <utility>

namespace plexus::io::detail {

// The fixed per-band message capacity (a setup-time bound); the per-destination memory ceiling is k_egress_bands * k_band_depth * max_payload.
constexpr std::size_t k_band_depth = 256;

// A fixed-depth FIFO ring of frame-owner handles whose slots are grown ONCE (history_ring
// grow-once / assign-into-slot pattern) and reused thereafter, so a steady enqueue/pop loop
// allocates nothing of its own. A slot holds a wire_bytes owner addref-shared from the
// forwarder's frame-once-fan-to-N buffer (one frame alloc per publish, shared across
// destinations — never a per-slot byte copy), and PINS that owner resident until drain
// hands it to channel.send. A band at capacity
// applies the per-message congestion policy: block and drop_newest REFUSE the new frame
// (resident set untouched, a counter bumped), drop_oldest EVICTS the oldest resident slot
// (advance the FIFO head, releasing that owner) and admits into the freed tail (so the
// resident count stays k_band_depth).
class egress_band
{
public:
    egress_band()
            : m_slots()
            , m_head(0)
            , m_count(0)
            , m_dropped_oldest(0)
            , m_dropped_newest(0)
            , m_blocked(0)
    {
    }

    bool empty() const noexcept
    {
        return m_count == 0;
    }

    // True iff the new frame was admitted (a refusing verdict — drop_newest/blocked —
    // is the only non-admit). Expressed over push_with_verdict so the two cannot diverge.
    bool push(io::congestion congestion, wire_bytes<> frame)
    {
        const drop_cause cause = push_with_verdict(congestion, std::move(frame));
        return cause != drop_cause::drop_newest && cause != drop_cause::blocked;
    }

    // The verdict-returning admission (see enqueue_with_verdict for the cause meanings).
    drop_cause push_with_verdict(io::congestion congestion, wire_bytes<> frame)
    {
        drop_cause cause = drop_cause::none;
        if(m_count == k_band_depth)
        {
            cause = evict_oldest_or_refuse_cause(congestion);
            if(cause == drop_cause::drop_newest || cause == drop_cause::blocked)
                return cause; // refused: the resident set is untouched
        }
        if(m_slots.size() != k_band_depth)
            m_slots.resize(k_band_depth);
        const std::size_t tail = (m_head + m_count) % k_band_depth;
        m_slots[tail]          = std::move(frame);
        ++m_count;
        return cause; // none on a clean admit, drop_oldest when an eviction made room
    }

    const wire_bytes<> &front() const
    {
        return m_slots[m_head];
    }

    // Advance the FIFO head and release the popped slot's owner (the bytes are now
    // pinned by the channel's send queue), so the band holds no stale reference.
    void pop() noexcept
    {
        m_slots[m_head] = wire_bytes<>{};
        m_head          = (m_head + 1) % k_band_depth;
        --m_count;
    }

    std::size_t dropped_oldest() const noexcept
    {
        return m_dropped_oldest;
    }

    std::size_t dropped_newest() const noexcept
    {
        return m_dropped_newest;
    }

    std::size_t blocked() const noexcept
    {
        return m_blocked;
    }

private:
    std::vector<wire_bytes<>> m_slots;
    std::size_t m_head;
    std::size_t m_count;
    std::size_t m_dropped_oldest;
    std::size_t m_dropped_newest;
    std::size_t m_blocked;

    // At a full band: block/drop_newest bump their counter and refuse; drop_oldest
    // recycles the oldest resident slot (pop() — never a free), bumps its counter and
    // returns drop_oldest so the caller admits into the freed tail.
    drop_cause evict_oldest_or_refuse_cause(io::congestion congestion)
    {
        switch(congestion)
        {
            case io::congestion::block:
                ++m_blocked;
                return drop_cause::blocked;
            case io::congestion::drop_newest:
                ++m_dropped_newest;
                return drop_cause::drop_newest;
            case io::congestion::drop_oldest:
                pop();
                ++m_dropped_oldest;
                return drop_cause::drop_oldest;
        }
        return drop_cause::blocked;
    }
};

}

#endif
