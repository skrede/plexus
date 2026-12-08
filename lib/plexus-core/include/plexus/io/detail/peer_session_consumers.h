#ifndef HPP_GUARD_PLEXUS_IO_DETAIL_PEER_SESSION_CONSUMERS_H
#define HPP_GUARD_PLEXUS_IO_DETAIL_PEER_SESSION_CONSUMERS_H

#include "plexus/io/detail/peer_session_gate.h"
#include "plexus/io/detail/peer_session_control.h"
#include "plexus/io/detail/peer_session_deliver.h"
#include "plexus/io/detail/peer_session_refusal.h"
#include "plexus/io/detail/peer_session_complete.h"
#include "plexus/io/detail/peer_session_originate.h"

#include "plexus/io/frame_router.h"

#include "plexus/io/security/attach_facts.h"

#include "plexus/wire/frame.h"
#include "plexus/wire/handshake.h"
#include "plexus/wire/heartbeat.h"

#include <span>
#include <cstddef>

namespace plexus::io::detail {

template<typename Session>
void on_handshake_request_received(Session &s, std::span<const std::byte> inner)
{
    auto req = wire::decode_handshake_request(inner);
    if(!req)
        return report_malformed(s);
    s.m_negotiator.assemble(*req, security::attach_role::responder, req->id, s.m_fsm_cfg.self_id, s.m_fsm.attach_policy() != nullptr);
    s.m_negotiator.latch_peer_proof(*req);
    if(s.m_negotiator.posture_mismatched(*req))
        return refuse_posture(s);
    if(s.m_negotiator.crypto_degraded())
        return refuse_degraded(s);
    execute(s, s.m_fsm.on_request(*req, s.m_is_inbound_bootstrap, s.m_negotiator.facts()));
}

template<typename Session>
void on_handshake_response_received(Session &s, std::span<const std::byte> inner)
{
    auto resp = wire::decode_handshake_response(inner);
    if(!resp)
        return report_malformed(s);
    s.m_negotiator.assemble(*resp, security::attach_role::initiator, resp->id, s.m_fsm_cfg.self_id, s.m_fsm.attach_policy() != nullptr);
    s.m_negotiator.latch_peer_proof(*resp);
    if(s.m_negotiator.posture_mismatched(*resp))
        return refuse_posture(s);
    if(s.m_negotiator.crypto_degraded())
        return refuse_degraded(s);
    execute(s, s.m_fsm.on_response(*resp, s.m_negotiator.facts()));
}

template<typename Session>
void register_handshake_consumers(Session &s)
{
    s.m_router.on_handshake_req([&s](std::span<const std::byte> inner) { on_handshake_request_received(s, inner); });
    s.m_router.on_handshake_resp([&s](std::span<const std::byte> inner) { on_handshake_response_received(s, inner); });
}

// The plain unidirectional receive: deliver locally, then (relay-only) re-originate as a forwarded
// envelope so a directly-attached publisher's publish transits onward to remote subscribers.
template<typename Session>
void on_unidirectional_received(Session &s, const wire::frame_header &hdr, std::span<const std::byte> inner)
{
    const deliver_verdict verdict = deliver_session_data(s, hdr, inner);
    if(verdict == deliver_verdict::undecodable)
        return report_malformed(s);
    if(verdict == deliver_verdict::unsolicited || verdict == deliver_verdict::duplicate || !s.is_complete())
        return;
    originate_if_pubsub(s, hdr, inner);
}

template<typename Session, typename Procedures>
void on_rpc_request_received(Session &s, Procedures &procedures, std::span<const std::byte> inner)
{
    if(!procedures.deliver_request(s.rpc_peer(), inner, s.session_id()))
        report_malformed(s);
}

template<typename Session, typename Procedures>
void on_rpc_response_received(Session &s, Procedures &procedures, std::span<const std::byte> inner)
{
    if(!procedures.deliver_response(s.rpc_peer(), inner))
        report_malformed(s);
}

template<typename Session>
void on_heartbeat_received(Session &s, std::span<const std::byte> inner)
{
    const auto hb = wire::decode_heartbeat(inner);
    if(!hb)
        return report_malformed(s);
    if(s.m_on_stamp_seen_cb)
        s.m_on_stamp_seen_cb(s.m_ctx.peer_id);
    if(!s.is_complete())
        return;
    // The relay honor points key on the handshake-proven identity (m_reported, the broadcast
    // self-skip), not the provisional context id a dialed/accepted slot carries.
    if(s.m_on_decline_seen_cb)
        s.m_on_decline_seen_cb(s.peer_identity(), (hb->reserved & wire::k_heartbeat_relay_decline_flag) != 0);
}

template<typename Session, typename Procedures>
void register_data_consumers(Session &s, frame_router &router, Procedures &procedures)
{
    router.on_unidirectional([&s](const wire::frame_header &hdr, std::span<const std::byte> inner) { on_unidirectional_received(s, hdr, inner); });
    router.on_rpc_request([&s, &procedures](std::span<const std::byte> inner) { on_rpc_request_received(s, procedures, inner); });
    router.on_rpc_response([&s, &procedures](std::span<const std::byte> inner) { on_rpc_response_received(s, procedures, inner); });
}

template<typename Session>
void register_session_consumers(Session &s)
{
    register_handshake_consumers(s);
    register_control_consumers(s, s.m_router, s.m_messages);
    s.m_router.on_subscribe_response([&s](std::span<const std::byte> inner) { s.m_subscribes.on_response(inner); });
    register_data_consumers(s, s.m_router, s.m_procedures);
    // A heartbeat stamps this pinned peer's last-seen only — presence, never a topic deadline.
    s.m_router.on_heartbeat([&s](std::span<const std::byte> inner) { on_heartbeat_received(s, inner); });
}

}

#endif
