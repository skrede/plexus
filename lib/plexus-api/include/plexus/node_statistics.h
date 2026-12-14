#ifndef HPP_GUARD_PLEXUS_NODE_STATISTICS_H
#define HPP_GUARD_PLEXUS_NODE_STATISTICS_H

#include "plexus/io/upgrade_channel.h"

#include <cstddef>
#include <cstdint>

namespace plexus {

// The node's counters, read together in one executor turn. Fields are only ever appended.
struct node_statistics
{
    // Topics whose type list is not the whole truth: a name clipped to its bound, or a distinct type past the
    // per-topic cap.
    std::size_t topic_truncations;
    // Topic edges refused outright for want of room.
    std::size_t topics_dropped;
    // How often a same-host lane was declined, demoted or lost, indexed by io::fallback_reason; a declined or lost
    // pair keeps the wire.
    io::fallback_counts same_host_fallbacks;
    // Object-lane deliveries dropped at the demux on a type-witness mismatch.
    std::size_t object_dispatch_mismatch;
    // Advances with every change to the participant and topic graph.
    std::uint64_t graph_generation;
    // Peer reports dropped at the flood bound: a per-reporter origin ceiling or a per-origin topic ceiling.
    std::size_t reported_dropped;
    // Forwarded request and response frames dropped for want of a route.
    std::size_t forward_rpc_dropped;
};

}

#endif
