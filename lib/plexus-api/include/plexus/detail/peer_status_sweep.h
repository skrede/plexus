#ifndef HPP_GUARD_PLEXUS_DETAIL_PEER_STATUS_SWEEP_H
#define HPP_GUARD_PLEXUS_DETAIL_PEER_STATUS_SWEEP_H

#include "plexus/graph/participant_record.h"

#include "plexus/node_id.h"
#include "plexus/peer_status.h"

#include <span>
#include <cstddef>
#include <optional>

namespace plexus::detail {

template<typename Directory>
peer_status status_of(const Directory &directory, const plexus::node_id &id)
{
    return peer_status{id, directory.is_connected(id), directory.has_session(id), directory.is_dead(id), directory.attempt_count(id)};
}

// The known-peer table decides which peers exist; the session directory reports each one's slot.
template<typename Known, typename Directory>
std::optional<peer_status> lookup_peer_status(const Known &known, const Directory &directory, const plexus::node_id &id)
{
    if(!known.contains(id))
        return std::nullopt;
    return status_of(directory, id);
}

// A peer's route candidates arrive one after another, so skipping a repeat of the previous identity yields one record
// per peer. Fills out to capacity and reports overflow as a flag, with no lock and no allocation.
template<typename Known, typename Directory>
graph::snapshot_result sweep_peer_status(const Known &known, const Directory &directory, std::span<peer_status> out)
{
    std::size_t filled = 0;
    bool truncated     = false;
    std::optional<plexus::node_id> previous;
    known.for_each_candidate(
            [&](const plexus::node_id &id, const graph::route &, const graph::provenance &)
            {
                if(previous == id)
                    return;
                previous = id;
                if(filled == out.size())
                {
                    truncated = true;
                    return;
                }
                out[filled++] = status_of(directory, id);
            });
    return graph::snapshot_result{filled, truncated};
}

}

#endif
