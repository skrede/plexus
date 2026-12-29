#ifndef HPP_GUARD_PLEXUS_IO_DETAIL_SESSION_ESTABLISHMENT_H
#define HPP_GUARD_PLEXUS_IO_DETAIL_SESSION_ESTABLISHMENT_H

#include "plexus/io/detail/session_events.h"
#include "plexus/io/detail/engine_internal.h"
#include "plexus/io/detail/handshake_driver.h"
#include "plexus/io/detail/session_lifecycle.h"

#include "plexus/io/peer_kind.h"
#include "plexus/io/peer_context.h"
#include "plexus/io/session_state.h"
#include "plexus/io/lifecycle_event.h"
#include "plexus/io/attach_negotiator.h"
#include "plexus/io/message_forwarder.h"

#include "plexus/wire/topic_declaration.h"

#include "plexus/policy.h"

namespace plexus::io {

template<typename Policy>
    requires plexus::Policy<Policy>
class peer_session;

}

namespace plexus::io::detail {

template<typename Policy>
class session_establishment
{
    using session_type = peer_session<Policy>;
    using clock_type   = typename session_lifecycle<Policy>::clock_type;

public:
    session_establishment(session_type &session, session_lifecycle<Policy> &lifecycle, session_events<Policy> &events, handshake_driver<Policy> &handshake,
                          attach_negotiator<Policy> &negotiator, message_forwarder<Policy> &messages, peer_context<Policy> &ctx)
            : m_session(session)
            , m_ctx(ctx)
            , m_events(events)
            , m_handshake(handshake)
            , m_messages(messages)
            , m_lifecycle(lifecycle)
            , m_negotiator(negotiator)
    {
    }

    session_establishment(const session_establishment &)            = delete;
    session_establishment &operator=(const session_establishment &) = delete;

    // The dialer's heartbeat goes out first, so the responder's confirmation never waits for the heartbeat interval.
    // A send that fails, or the connect edge, may end the session; a subscribe replayed after that would block the next
    // session's. A connect edge over a channel that has dropped would cancel the redial.
    void establish(detail::engine_internal_t)
    {
        if(m_negotiator.engaged() && m_handshake.kind() == peer_kind::dialed)
            m_session.sender().emit_heartbeat();
        if(m_lifecycle.dropped || has_ended(m_lifecycle.state))
            return;
        m_lifecycle.last_admitted = clock_type::now();
        m_lifecycle.state         = session_state::established;
        fire_connect_edge();
        if(!m_session.status().is_complete())
            return;
        resubscribe_all();
        redeclare_all();
        m_lifecycle.maybe_fire_ready(m_session.subscribes().idle(), m_events);
    }

    // A declaration emitted before the session completes is lost, and a peer that reconnects has
    // forgotten everything it was told: re-assert every local topic here, for the same reason
    // resubscribe_all replays the demand. Declarations survive teardown; only a re-declare rewrites one.
    void redeclare_all()
    {
        m_messages.declarations().for_each(
                [this](const wire::topic_declaration &td)
                {
                    if(!has_ended(m_lifecycle.state))
                        m_session.declare(td);
                });
    }

private:
    session_type &m_session;
    peer_context<Policy> &m_ctx;
    session_events<Policy> &m_events;
    handshake_driver<Policy> &m_handshake;
    message_forwarder<Policy> &m_messages;
    session_lifecycle<Policy> &m_lifecycle;
    attach_negotiator<Policy> &m_negotiator;

    // has_ever_connected survives teardown: read its prior value, then latch it true — the read
    // MUST precede the set, so the first complete fires connected and later ones reconnected.
    void fire_connect_edge()
    {
        const bool first         = !m_ctx.has_ever_connected;
        m_ctx.has_ever_connected = true;
        m_events.fire_lifecycle(first ? lifecycle_edge::connected : lifecycle_edge::reconnected);
    }

    // Re-emit each remembered subscribe through the counted subscribe(), so every 0->1 wire-emit
    // increments the outstanding count and the demanded subscribes are outstanding when ready is
    // evaluated (the first-publish-loss guard). Demand survives teardown; only unsubscribe forgets it.
    void resubscribe_all()
    {
        for(const auto &demand : m_messages.demand().remembered_topics(m_ctx.node_name))
        {
            m_session.subscribe(demand.fqn, demand.qos, demand.type_id, demand.type_name);
            if(has_ended(m_lifecycle.state))
                return;
        }
    }
};

}

#endif
