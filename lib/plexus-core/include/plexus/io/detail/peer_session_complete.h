#ifndef HPP_GUARD_PLEXUS_IO_DETAIL_PEER_SESSION_COMPLETE_H
#define HPP_GUARD_PLEXUS_IO_DETAIL_PEER_SESSION_COMPLETE_H

#include "plexus/io/detail/peer_session_handshake.h"

#include "plexus/io/node_name.h"
#include "plexus/io/peer_kind.h"
#include "plexus/io/security_seam.h"
#include "plexus/io/security_event.h"
#include "plexus/io/lifecycle_event.h"
#include "plexus/io/disconnect_cause.h"
#include "plexus/io/host_fingerprint.h"
#include "plexus/io/sealable_channel.h"
#include "plexus/io/handshake_protocol.h"

#include "plexus/wire/frame.h"
#include "plexus/wire/close_cause.h"
#include "plexus/wire/topic_declaration.h"

#include "plexus/node_id.h"

#include <string>

namespace plexus::io::detail {

// Forward-declared: execute() calls it before its definition below.
template<typename Session>
void on_complete(Session &s);

template<typename Session>
void demote_loser(Session &s);

// Defined in peer_session_refusal.h, which builds on the event helpers below.
template<typename Session>
void refuse_posture(Session &s);

template<typename Session>
void refuse_degraded(Session &s);

template<typename Session>
peer_kind session_kind(const Session &s) noexcept
{
    return s.m_is_inbound_bootstrap ? peer_kind::accepted : peer_kind::dialed;
}

// An accepted session's slot key is provisional until its identity is proven, so its rejected edge names the
// identity the handshake recorded instead, which is node_id{} for every refusal before completion.
template<typename Session>
void fire_lifecycle(Session &s, lifecycle_edge edge, handshake_outcome reason = handshake_outcome::none)
{
    if(!s.m_on_lifecycle_cb)
        return;
    const disconnect_cause cause = edge == lifecycle_edge::disconnected ? s.m_disconnect_cause : disconnect_cause::unspecified;
    if(edge != lifecycle_edge::rejected || session_kind(s) == peer_kind::dialed)
        return s.m_on_lifecycle_cb(lifecycle_event{edge, s.m_ctx.peer_id, s.m_ctx.node_name, session_kind(s), reason, cause});
    const node_id &proven = s.peer_identity();
    s.m_on_lifecycle_cb(lifecycle_event{edge, proven, proven == node_id{} ? std::string{} : node_name_of(proven), peer_kind::accepted, reason, cause});
}

template<typename Session>
void adopt_peer_name(Session &s, const std::string &name)
{
    s.m_msg_peer.node_name = name;
    s.m_rpc_peer.node_name = name;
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

// A transport that already provides authenticated encryption; the AEAD decorator decorates
// only plaintext network channels.
template<typename Session>
bool channel_is_self_securing(const Session &s)
{
    return self_securing_scheme(s.m_channel.remote_endpoint().scheme);
}

// Fire rejected carrying the refusal reason BEFORE the close. An abort is an un-established
// session, so tear_down's prior-complete guard suppresses disconnected — only rejected fires.
template<typename Session>
void on_abort(Session &s, handshake_outcome reason)
{
    fire_lifecycle(s, lifecycle_edge::rejected, reason);
    if(reason == handshake_outcome::reject_unauthorized)
        fire_security(s, s.m_negotiator.classify_unauthorized());
    s.close_for_protocol_error(wire::close_cause::invalid_magic);
}

template<typename Session>
void on_identity_changed(Session &s)
{
    fire_security(s, security_kind::identity_changed);
    s.close_for_protocol_error(wire::close_cause::invalid_magic);
}

// An established session is closed, never rejected: it already announced connected, so its
// teardown fires disconnected and the proven identity stays readable until then.
template<typename Session>
void on_established_abort(Session &s, handshake_outcome reason)
{
    if(reason == handshake_outcome::reject_identity)
        return on_identity_changed(s);
    s.close_for_protocol_error(wire::close_cause::invalid_magic);
}

template<typename Session>
void execute(Session &s, const fsm_step_result &step)
{
    switch(step.action)
    {
        case fsm_action::send_request:
            if(!send_handshake_request(s))
                refuse_degraded(s);
            return;
        case fsm_action::send_response:
            if(!send_handshake_response(s, step.outcome))
                refuse_degraded(s);
            return;
        case fsm_action::complete:
            return on_complete(s);
        case fsm_action::retry:
            return s.m_logger.warn("plexus: peer_session retry_no_dialer");
        case fsm_action::abort:
            return s.is_complete() ? on_established_abort(s, step.outcome) : on_abort(s, step.outcome);
        case fsm_action::none:
            return;
    }
}

// A null/absent peer fingerprint is conservatively NOT same-host.
template<typename Session>
void record_same_host(Session &s) noexcept
{
    s.m_ctx.same_host = is_same_host(s.m_fsm.last_seen_peer_fingerprint(), s.m_fsm.local_fingerprint());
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

// Install-once: a second complete (the simultaneous-connect tail) no-ops. A bootstrap inbound
// still sends the accept response — that is how the dialer learns it was accepted and mints its
// own epoch.
template<typename Session>
void on_complete(Session &s)
{
    if(s.m_forwarders_installed)
        return;
    if(s.m_is_inbound_bootstrap && !send_handshake_response(s, handshake_outcome::accept_inbound))
        return refuse_degraded(s);
    s.m_session_timer.cancel();
    s.m_session_id = s.m_ctx.epochs.next();
    record_same_host(s);
    if(s.m_admit_complete_cb && !s.m_admit_complete_cb(s.peer_identity(), session_kind(s)))
        return demote_loser(s);
    if(const install_result result = s.m_negotiator.install_on_accept(channel_is_self_securing(s)); result != install_result::installed)
        return result == install_result::no_hook ? refuse_posture(s) : refuse_degraded(s);
    s.m_last_admitted        = Session::clock_type::now();
    s.m_forwarders_installed = true;
    fire_connect_edge(s);
    resubscribe_all(s);
    redeclare_all(s);
    s.maybe_fire_ready();
}

}

#endif
