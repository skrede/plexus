#ifndef HPP_GUARD_PLEXUS_IO_DETAIL_PEER_SESSION_CONSUMERS_H
#define HPP_GUARD_PLEXUS_IO_DETAIL_PEER_SESSION_CONSUMERS_H

#include "plexus/io/detail/peer_session_gate.h"
#include "plexus/io/detail/peer_session_refusal.h"
#include "plexus/io/detail/peer_session_complete.h"

#include "plexus/io/security/attach_facts.h"

#include "plexus/wire/handshake.h"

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

}

#endif
