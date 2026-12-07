#ifndef HPP_GUARD_PLEXUS_IO_DETAIL_ROUTING_GRAPH_CHANGE_H
#define HPP_GUARD_PLEXUS_IO_DETAIL_ROUTING_GRAPH_CHANGE_H

#include "plexus/io/detail/routing_reports.h"
#include "plexus/io/detail/routing_relay_emit.h"

#include "plexus/io/routing_engine.h"

#include "plexus/graph/graph_change.h"

#include "plexus/node_id.h"

#include <chrono>
#include <cstdint>

namespace plexus::io {

// Awareness-only removal on the existing tick: forgets a peer that stopped re-announcing and was
// not refreshed by a heartbeat. A reported origin ages out the same way — its topics retire with
// it (a live reporter is the only refresh). NEVER touches m_registry — an active session outlives
// its awareness entry.
template<typename Policy, typename Transport, typename Clock, typename Peers, typename Topics, typename Liveliness, typename GraphLog, typename Emitter, typename Splice>
    requires plexus::Policy<Policy> && transport_backend<Transport, Policy>
void routing_engine<Policy, Transport, Clock, Peers, Topics, Liveliness, GraphLog, Emitter, Splice>::sweep_aged_awareness()
{
    const std::uint64_t now      = now_for_aging();
    const std::uint64_t ttl      = static_cast<std::uint64_t>(std::chrono::duration_cast<std::chrono::nanoseconds>(m_liveliness.awareness_ttl).count());
    const std::uint64_t deadline = now > ttl ? now - ttl : 0;
    m_known_peers.expire_older_than(deadline,
                                    [this, now](const node_id &id)
                                    {
                                        detail::release_all_reporter_load(*this, id);
                                        m_messages.forward_dedup().reset_origin(id);
                                        detail::relay_withdraw(*this, id);
                                        if(m_reported.erase(id) != 0)
                                            m_topics.remove_node(id);
                                        bump_graph_generation(true, id, graph::change_kind::disappeared);
                                        // After the bump, so observers see the disappearance before the lost edge.
                                        m_peer_liveliness.withdraw_awareness(id, now);
                                    });
}

}

#endif
