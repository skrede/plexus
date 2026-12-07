#ifndef HPP_GUARD_PLEXUS_IO_DETAIL_GRAPH_CHANGE_HUB_H
#define HPP_GUARD_PLEXUS_IO_DETAIL_GRAPH_CHANGE_HUB_H

#include "plexus/graph/graph_change.h"

#include "plexus/node_id.h"

#include <cstddef>
#include <cstdint>

namespace plexus::io::detail {

template<typename GraphChangeLog>
class graph_change_hub
{
public:
    graph_change_hub()
            : m_log()
            , m_wakeup_pending(false)
            , m_subscribers(0)
            , m_generation(0)
    {
    }

    graph_change_hub(const graph_change_hub &)            = delete;
    graph_change_hub &operator=(const graph_change_hub &) = delete;

    // Level-triggered coalescing: a flood collapses to one posted wakeup, the generation recording every change. The
    // fan-out is never synchronous from a mutator or a teardown frame (the DoS-amplifier and freed-slot_block guards),
    // so a true return asks the caller to post the wakeup.
    bool bump(bool changed, const node_id &who, graph::change_kind kind)
    {
        if(!changed)
            return false;
        ++m_generation;
        if(m_subscribers != 0)
            m_log.append(who, kind);
        if(m_wakeup_pending)
            return false;
        m_wakeup_pending = true;
        return true;
    }

    // The posted wakeup: fires the coarse edge once at the FINAL generation, then fans the deltas
    // appended up to that generation to the opt-in observers. The log is drained before any callback
    // runs, so a change a callback makes is never fanned here: its bump posts the next wakeup, which
    // carries it after its own generation's edge and lets other posted work run in between. It
    // re-reads known_peers/topic_table only, never slot_block, so a peer torn down before the drain
    // cannot be re-entered.
    template<typename Fanout>
    void fire_wakeup(Fanout &fanout)
    {
        m_wakeup_pending = false;
        fanout.fan_graph(m_generation, m_log.drain());
    }

    void add_subscriber() noexcept
    {
        ++m_subscribers;
    }

    void remove_subscriber() noexcept
    {
        --m_subscribers;
    }

    std::uint64_t generation() const noexcept
    {
        return m_generation;
    }

private:
    GraphChangeLog m_log;
    bool m_wakeup_pending;
    std::size_t m_subscribers;
    std::uint64_t m_generation;
};

}

#endif
