#ifndef HPP_GUARD_PLEXUS_IO_DETAIL_ROUTING_LIFECYCLE_H
#define HPP_GUARD_PLEXUS_IO_DETAIL_ROUTING_LIFECYCLE_H

#include "plexus/io/detail/routing_session_scan.h"

#include "plexus/io/routing_engine.h"
#include "plexus/io/lifecycle_event.h"
#include "plexus/io/handshake_protocol.h"

#include "plexus/graph/graph_change.h"

#include "plexus/wire/topic_hash.h"

#include "plexus/node_id.h"

#include <string>
#include <string_view>

namespace plexus::io {

template<typename Policy, typename Transport, typename Clock, typename Peers, typename Topics, typename Liveliness, typename GraphLog, typename Emitter, typename Splice>
    requires plexus::Policy<Policy> && transport_backend<Transport, Policy>
bool routing_engine<Policy, Transport, Clock, Peers, Topics, Liveliness, GraphLog, Emitter, Splice>::is_session_live_edge(lifecycle_edge edge) noexcept
{
    return edge == lifecycle_edge::ready || edge == lifecycle_edge::connected || edge == lifecycle_edge::reconnected;
}

template<typename Policy, typename Transport, typename Clock, typename Peers, typename Topics, typename Liveliness, typename GraphLog, typename Emitter, typename Splice>
    requires plexus::Policy<Policy> && transport_backend<Transport, Policy>
void routing_engine<Policy, Transport, Clock, Peers, Topics, Liveliness, GraphLog, Emitter, Splice>::register_endpoint(const node_id &id, const std::string &node_name)
{
    for(const auto &demand : m_messages.remembered_topics(node_name))
        m_monitor.register_endpoint(id, wire::fqn_topic_hash(demand.fqn), demand.qos.requested_deadline_ns, demand.qos.requested_lease_ns);
}

// A down edge leaves the tables alone while another complete session for the identity survives.
template<typename Policy, typename Transport, typename Clock, typename Peers, typename Topics, typename Liveliness, typename GraphLog, typename Emitter, typename Splice>
    requires plexus::Policy<Policy> && transport_backend<Transport, Policy>
void routing_engine<Policy, Transport, Clock, Peers, Topics, Liveliness, GraphLog, Emitter, Splice>::note_identity_down(const lifecycle_event &ev)
{
    if(detail::any_session_for(m_registry, ev.id))
        return;
    m_monitor.deregister_endpoint(ev.id);
    m_coordinator.on_peer_dead(ev.node_name);
    m_peer_liveliness.note_session_down(ev.id, now_for_aging());
}

// A rejected handshake is an un-established session: tear_down's prior-complete guard suppresses
// the disconnected edge, so a dead/disconnected feed is NOT guaranteed to follow. Mapping rejected
// to session-down settles the peer as not-alive rather than leaving a stuck session state. An
// accepted session refused before it proved an identity names node_id{}, which no table tracks.
template<typename Policy, typename Transport, typename Clock, typename Peers, typename Topics, typename Liveliness, typename GraphLog, typename Emitter, typename Splice>
    requires plexus::Policy<Policy> && transport_backend<Transport, Policy>
void routing_engine<Policy, Transport, Clock, Peers, Topics, Liveliness, GraphLog, Emitter, Splice>::feed_liveliness_session(const lifecycle_event &ev)
{
    if(ev.id == node_id{})
        return;
    switch(ev.edge)
    {
        case lifecycle_edge::ready:
            register_endpoint(ev.id, ev.node_name);
            return m_peer_liveliness.note_session_up(ev.id);
        case lifecycle_edge::connected:
        case lifecycle_edge::reconnected:
            return m_peer_liveliness.note_session_up(ev.id);
        case lifecycle_edge::disconnected:
        case lifecycle_edge::dead:
            return note_identity_down(ev);
        case lifecycle_edge::rejected:
            if(!detail::any_session_for(m_registry, ev.id))
                m_peer_liveliness.note_session_down(ev.id, now_for_aging());
            return;
    }
}

// Topic knowledge is scoped to the sessions that carried it, so a peer's records leave with the
// last of them — mirroring how the registry drops its fan-out entries. Awareness is untouched:
// a peer that goes down stays discovered, it just stops asserting topics. The dedup windows of
// frames it relayed leave too, because a relay that returns restarts its splice sequence at 0.
template<typename Policy, typename Transport, typename Clock, typename Peers, typename Topics, typename Liveliness, typename GraphLog, typename Emitter, typename Splice>
    requires plexus::Policy<Policy> && transport_backend<Transport, Policy>
void routing_engine<Policy, Transport, Clock, Peers, Topics, Liveliness, GraphLog, Emitter, Splice>::forget_topics_on_teardown(const lifecycle_event &ev)
{
    if(ev.edge != lifecycle_edge::disconnected && ev.edge != lifecycle_edge::dead)
        return;
    session_type *torn = m_registry.session_for(ev.id);
    const node_id who  = torn != nullptr && torn->peer_identity() != node_id{} ? torn->peer_identity() : ev.id;
    if(!detail::any_session_for(m_registry, who))
    {
        m_relay.withdraw(who);
        m_relay.clear_decline(who);
        mark_reports_via_unreachable(who);
        m_messages.resume_relayed_from(who);
        m_messages.forward_dedup().reset_via(who);
        const bool changed = m_routes.topics().remove_node(who);
        bump_graph_generation(changed, who, graph::change_kind::disappeared);
    }
}

// A direct session to a currently-reported (relayed) origin just went live: retire its relayed
// delivery so the dual-homed consumer stops double-delivering. A dial by endpoint reports under the
// endpoint's id, so the proven identity is read off the session the way relay_role::on_ready does.
template<typename Policy, typename Transport, typename Clock, typename Peers, typename Topics, typename Liveliness, typename GraphLog, typename Emitter, typename Splice>
    requires plexus::Policy<Policy> && transport_backend<Transport, Policy>
void routing_engine<Policy, Transport, Clock, Peers, Topics, Liveliness, GraphLog, Emitter, Splice>::arm_relayed_suppression(const node_id &slot_id)
{
    session_type *s = detail::live_session_for(*this, slot_id);
    if(s == nullptr)
        return;
    const node_id proven = s->peer_identity();
    if(m_routes.is_reported(proven))
        m_messages.suppress_relayed_from(proven);
}

// The loser closes without an edge, so an id its survivor does not carry is announced down here.
template<typename Policy, typename Transport, typename Clock, typename Peers, typename Topics, typename Liveliness, typename GraphLog, typename Emitter, typename Splice>
    requires plexus::Policy<Policy> && transport_backend<Transport, Policy>
void routing_engine<Policy, Transport, Clock, Peers, Topics, Liveliness, GraphLog, Emitter, Splice>::retire_superseded(const node_id &id, std::string_view node_name,
                                                                                                                       std::string_view survivor_name)
{
    m_monitor.deregister_endpoint(id);
    m_coordinator.on_peer_dead(node_name);
    m_peer_liveliness.retire_session(id);
    if(node_name != survivor_name)
        m_announcer.release_identity(id, node_name);
}

template<typename Policy, typename Transport, typename Clock, typename Peers, typename Topics, typename Liveliness, typename GraphLog, typename Emitter, typename Splice>
    requires plexus::Policy<Policy> && transport_backend<Transport, Policy>
void routing_engine<Policy, Transport, Clock, Peers, Topics, Liveliness, GraphLog, Emitter, Splice>::dispatch_lifecycle(const lifecycle_event &ev)
{
    if(detail::is_misidentified_dial(ev))
        m_routes.peers().invalidate_binding(ev.id);
    feed_liveliness_session(ev);
    forget_topics_on_teardown(ev);
    if(ev.edge == lifecycle_edge::connected || ev.edge == lifecycle_edge::reconnected)
    {
        reset_windows_for_reporter(ev.id);
        m_relay.on_ready(*this, ev.id);
    }
    if(is_session_live_edge(ev.edge))
        arm_relayed_suppression(ev.id);
    m_announcer.post_identity_edge(ev, [this](std::string_view node_name) { return detail::carries_label(m_registry, node_name); });
}

}

#endif
