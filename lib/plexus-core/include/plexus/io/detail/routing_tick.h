#ifndef HPP_GUARD_PLEXUS_IO_DETAIL_ROUTING_TICK_H
#define HPP_GUARD_PLEXUS_IO_DETAIL_ROUTING_TICK_H

#include "plexus/io/detail/engine_internal.h"
#include "plexus/io/detail/routing_relay_emit.h"

#include "plexus/io/routing_engine.h"
#include "plexus/io/disconnect_cause.h"

#include "plexus/node_id.h"

#include <chrono>
#include <vector>
#include <cstdint>

namespace plexus::io {

// The keys are gathered first and torn down after the walk, since a teardown fires callbacks that may change the slots.
template<typename Policy, typename Transport, typename Clock, typename Peers, typename Topics, typename Liveliness, typename GraphLog, typename Emitter, typename Splice>
    requires plexus::Policy<Policy> && transport_backend<Transport, Policy>
void routing_engine<Policy, Transport, Clock, Peers, Topics, Liveliness, GraphLog, Emitter, Splice>::sweep_stale_sessions(std::chrono::nanoseconds timeout)
{
    if(timeout.count() == 0)
        return;
    std::vector<node_id> stale;
    m_registry.for_each_connected(
            [&](const node_id &id, const session_type &s)
            {
                if(s.silent(detail::engine_internal_t{}, timeout))
                    stale.push_back(id);
            });
    for(const node_id &id : stale)
        m_registry.tear_down_stale(id, disconnect_cause::heartbeat_timeout);
}

// The single per-tick action, not a second timer. The verdicts settle last so a TTL expiry or a stale teardown
// lands in the same tick's evaluation.
template<typename Policy, typename Transport, typename Clock, typename Peers, typename Topics, typename Liveliness, typename GraphLog, typename Emitter, typename Splice>
    requires plexus::Policy<Policy> && transport_backend<Transport, Policy>
void routing_engine<Policy, Transport, Clock, Peers, Topics, Liveliness, GraphLog, Emitter, Splice>::engine_tick(std::uint64_t &last_emit_ns)
{
    const std::uint64_t now                = now_for_aging();
    const std::uint64_t interval           = static_cast<std::uint64_t>(std::chrono::duration_cast<std::chrono::nanoseconds>(m_liveliness.heartbeat_interval).count());
    const std::chrono::nanoseconds timeout = m_liveliness.session_teardown_timeout;
    // A tick whose own heartbeat is overdue by the teardown timeout ran late: the silence it would read is a local stall.
    const bool stalled = now - last_emit_ns >= static_cast<std::uint64_t>(timeout.count());
    if(now - last_emit_ns >= interval)
    {
        m_registry.for_each_connected([](const node_id &, session_type &s) { s.emit_heartbeat(); });
        detail::relay_reassert(*this);
        last_emit_ns = now;
    }
    sweep_aged_awareness();
    if(!stalled)
        sweep_stale_sessions(timeout);
    m_peer_liveliness.evaluate(now);
}

}

#endif
