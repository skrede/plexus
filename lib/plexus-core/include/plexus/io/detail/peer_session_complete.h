#ifndef HPP_GUARD_PLEXUS_IO_DETAIL_PEER_SESSION_COMPLETE_H
#define HPP_GUARD_PLEXUS_IO_DETAIL_PEER_SESSION_COMPLETE_H

#include "plexus/io/node_name.h"
#include "plexus/io/peer_kind.h"
#include "plexus/io/security_event.h"
#include "plexus/io/lifecycle_event.h"
#include "plexus/io/disconnect_cause.h"
#include "plexus/io/handshake_protocol.h"

#include "plexus/wire/topic_declaration.h"

#include "plexus/node_id.h"

#include <string>

namespace plexus::io::detail {

// An accepted session's slot key is provisional until its identity is proven, so its rejected edge names the
// identity the handshake recorded instead, which is node_id{} for every refusal before completion.
template<typename Session>
void fire_lifecycle(Session &s, lifecycle_edge edge, handshake_outcome reason = handshake_outcome::none)
{
    if(!s.m_on_lifecycle_cb)
        return;
    const disconnect_cause cause = edge == lifecycle_edge::disconnected ? s.m_lifecycle.disconnect_cause : disconnect_cause::unspecified;
    if(edge != lifecycle_edge::rejected || s.m_handshake.kind() == peer_kind::dialed)
        return s.m_on_lifecycle_cb(lifecycle_event{edge, s.m_ctx.peer_id, s.m_ctx.node_name, s.m_handshake.kind(), reason, cause});
    const node_id &proven = s.peer_identity();
    s.m_on_lifecycle_cb(lifecycle_event{edge, proven, proven == node_id{} ? std::string{} : node_name_of(proven), peer_kind::accepted, reason, cause});
}

template<typename Session>
void fire_security(Session &s, security_kind kind, security_cause cause = security_cause::none)
{
    if(!s.m_on_security_cb)
        return;
    s.m_on_security_cb(security_event{kind, s.m_ctx.peer_id, cause});
}

// has_ever_connected survives teardown: read its prior value, then latch it true — the read
// MUST precede the set, so the first complete fires connected and later ones reconnected.
template<typename Session>
void fire_connect_edge(Session &s)
{
    const bool first           = !s.m_ctx.has_ever_connected;
    s.m_ctx.has_ever_connected = true;
    fire_lifecycle(s, first ? lifecycle_edge::connected : lifecycle_edge::reconnected);
}

// Re-emit each remembered subscribe through the counted subscribe(), so every 0->1 wire-emit
// increments the outstanding count and the demanded subscribes are outstanding when ready is
// evaluated (the first-publish-loss guard). Demand survives teardown; only unsubscribe forgets it.
template<typename Session>
void resubscribe_all(Session &s)
{
    for(const auto &demand : s.m_messages.remembered_topics(s.m_ctx.node_name))
        s.subscribe(demand.fqn, demand.qos, demand.type_id, demand.type_name);
}

// A declaration emitted before the session completes is lost, and a peer that reconnects has
// forgotten everything it was told: re-assert every local topic here, for the same reason the
// demand above replays. Declarations survive teardown; only a re-declare rewrites one.
template<typename Session>
void redeclare_all(Session &s)
{
    s.m_messages.for_each_local_declaration([&s](const wire::topic_declaration &td) { s.declare(td); });
}

// The dialer's heartbeat goes out first, so the responder's confirmation never waits for the heartbeat interval.
template<typename Session>
void establish_session(Session &s)
{
    if(s.m_negotiator.engaged() && s.m_handshake.kind() == peer_kind::dialed)
        s.emit_heartbeat();
    s.m_lifecycle.last_admitted        = Session::clock_type::now();
    s.m_lifecycle.forwarders_installed = true;
    fire_connect_edge(s);
    resubscribe_all(s);
    redeclare_all(s);
    s.maybe_fire_ready();
}

}

#endif
