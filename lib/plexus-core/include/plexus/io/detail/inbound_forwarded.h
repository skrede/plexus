#ifndef HPP_GUARD_PLEXUS_IO_DETAIL_INBOUND_FORWARDED_H
#define HPP_GUARD_PLEXUS_IO_DETAIL_INBOUND_FORWARDED_H

#include "plexus/io/detail/drop_event.h"
#include "plexus/io/detail/forward_gate.h"
#include "plexus/io/detail/session_events.h"
#include "plexus/io/detail/inbound_delivery.h"

#include "plexus/io/message_forwarder.h"
#include "plexus/io/handshake_protocol.h"
#include "plexus/io/procedure_forwarder.h"

#include "plexus/wire/frame.h"
#include "plexus/wire/data_frame.h"
#include "plexus/wire/frame_codec.h"
#include "plexus/wire/shared_bytes.h"
#include "plexus/wire/forwarded_frame.h"

#include "plexus/policy.h"
#include "plexus/node_id.h"

#include <span>
#include <vector>
#include <cstddef>

namespace plexus::io {

template<typename Policy>
    requires plexus::Policy<Policy>
class peer_session;

}

namespace plexus::io::detail {

inline bool rpc_addressed_elsewhere(const wire::forwarded_frame &ff, const wire::frame_header &hdr, const node_id &self)
{
    const bool rpc = hdr.type == wire::msg_type::rpc_request || hdr.type == wire::msg_type::rpc_response;
    return rpc && ff.destination != node_id{} && ff.destination != self;
}

// Only a node with the engine's forward-rpc hook can re-resolve the frame onward; anywhere else it is unroutable.
template<typename Messages>
bool forward_rpc_onward(Messages &messages, const wire::forwarded_frame &ff)
{
    if(!messages.hooks().forward_rpc_installed())
        return false;
    messages.hooks().forward_rpc(ff.origin, ff.destination, ff.hop, std::span<const std::byte>{ff.inner});
    return true;
}

template<typename Policy>
class inbound_forwarded
{
    using session_type = peer_session<Policy>;
    using channel_type = typename Policy::byte_channel_type;

public:
    inbound_forwarded(session_type &session, session_events<Policy> &events, inbound_delivery<Policy> &delivery, message_forwarder<Policy> &messages,
                      procedure_forwarder<Policy> &procedures, const handshake_fsm_config &fsm_cfg, channel_type &channel)
            : m_channel(channel)
            , m_session(session)
            , m_events(events)
            , m_delivery(delivery)
            , m_fsm_cfg(fsm_cfg)
            , m_messages(messages)
            , m_procedures(procedures)
    {
    }

    inbound_forwarded(const inbound_forwarded &)            = delete;
    inbound_forwarded &operator=(const inbound_forwarded &) = delete;

    // The forwarded receive seam: decode off the untrusted session frame, run the pure admission gate
    // (self/loop, hop, (origin, arrival-relay) dedup) against the shared forwarder dedup state — attributing
    // the SENDING relay as the handshake-proven identity for bookkeeping, never the provisional slot key —
    // and deliver only on admit. A malformed or dropped frame delivers nothing.
    void deliver_forwarded_frame(const node_id &arrival_relay, std::span<const std::byte> inner)
    {
        auto ff = wire::decode_forwarded_frame(inner);
        if(!ff)
            return m_events.report_malformed();
        if(m_messages.intake().admit(*ff, m_fsm_cfg.self_id, arrival_relay) != forward_admission::admit)
            return;
        auto hdr = wire::decode_header(ff->inner);
        if(!hdr)
            return m_events.report_malformed();
        if(!dispatch_forwarded_inner(*ff, *hdr))
            return m_events.report_malformed();
        if(!m_session.status().is_complete())
            return;
        refan_if_pubsub(*ff, *hdr);
    }

    // Re-originate a directly-attached publisher's PLAIN unidirectional publish as a forwarded envelope so it
    // transits relay -> remote subscriber (the pub/sub analog of the call -> forward_call fallback). It
    // fires ONLY on the plain-receive path, never the forwarded (0x0F) path, so an already-forwarded frame is
    // never re-originated and a just-re-fanned frame cannot re-enter as a plain publish. The origin is the
    // HANDSHAKE-PROVEN peer identity (peer_identity() == last_seen_peer_id()), NEVER the provisional slot key
    // m_ctx.peer_id — so an accepted publisher session stamps the publisher's real gid. wants_refan() is
    // consulted BEFORE any header reconstruction, so a non-relay node does zero origination-path work.
    void originate_if_pubsub(const wire::frame_header &hdr, std::span<const std::byte> body)
    {
        if(!m_messages.hooks().wants_refan())
            return;
        const bool has_source_identity = (hdr.flags & wire::k_flag_source_identity) != 0;
        auto uni                       = wire::decode_unidirectional(body, has_source_identity);
        // This runs only after the forwarder decoded these same bytes, so this check is unreachable.
        if(!uni)
            return;
        const std::vector<std::byte> header_on_inner = wire::encode_frame(hdr, body);
        m_messages.hooks().originate_forwarded(uni->header.topic_hash, m_session.status().peer_identity(), header_on_inner, &m_channel);
    }

private:
    channel_type &m_channel;
    session_type &m_session;
    session_events<Policy> &m_events;
    inbound_delivery<Policy> &m_delivery;
    const handshake_fsm_config &m_fsm_cfg;
    message_forwarder<Policy> &m_messages;
    procedure_forwarder<Policy> &m_procedures;

    // Re-fan an admitted forwarded PUB/SUB frame onward to this relay's own subscribers. Only the data leg
    // transits the splice (rpc reply routing is its own path); a relay that installed no splice seam is a
    // pure local delivery and never decodes here. The outbound owner-carrying zero-copy is host-only: the
    // receive seam is capability-probed for an inbound frame owner, and the default pooled copy is taken
    // (owner nullptr) when the probe is absent, so the byte layout is identical without it.
    void refan_if_pubsub(const wire::forwarded_frame &ff, const wire::frame_header &hdr)
    {
        if(!m_messages.hooks().wants_refan() || hdr.type != wire::msg_type::unidirectional)
            return;
        const auto body = std::span<const std::byte>{ff.inner}.subspan(wire::header_size);
        auto uni        = wire::decode_unidirectional(body, (hdr.flags & wire::k_flag_source_identity) != 0);
        if(!uni)
            return m_events.report_malformed();
        const wire::shared_bytes *owner = nullptr;
        if constexpr(requires(channel_type &c) { c.last_frame_owner(); })
            owner = m_channel.last_frame_owner();
        m_messages.hooks().refan_forwarded(uni->header.topic_hash, ff.origin, ff.hop, std::span<const std::byte>{ff.inner}, &m_channel, owner);
    }

    // A frame addressed HERE (destination self or unset) delivers by its inner type: a unidirectional lands
    // with source = the trailer origin (never the relay session pin) only where this node demanded the topic
    // from the relay session; a request stages the requester origin as its reply route; a response completes
    // only a forwarded call, keyed by the responder ORIGIN rather than the arrival via, so a reply that
    // re-resolved through a different relay still matches.
    bool deliver_forwarded_here(const wire::forwarded_frame &ff, const wire::frame_header &hdr)
    {
        const auto body = std::span<const std::byte>{ff.inner}.subspan(wire::header_size);
        switch(hdr.type)
        {
            case wire::msg_type::unidirectional:
                // A relayed publish addressed here is consumed only when the node uses relayed routes AND no
                // live direct session to this origin supersedes the relayed one; either posture drops it after
                // admission so a re-fanning relay still sees a sequenced frame and re-arm stays gap-free.
                if(!m_messages.intake().consumes_from(ff.origin))
                    return true;
                return m_delivery.deliver_relayed(hdr, body, ff.origin);
            case wire::msg_type::rpc_request:
                return m_procedures.deliver_request(m_session.status().rpc_peer(), body, m_session.status().session_id(), &ff.origin);
            case wire::msg_type::rpc_response:
                return m_procedures.deliver_forwarded_response(ff.origin, body);
            default:
                return true;
        }
    }

    // Dispatch an admitted forwarded frame's header-on inner frame. A request/response addressed ELSEWHERE
    // (destination set and not self) re-resolves onward by its destination identity through route_select at
    // this hop, or is dropped as unroutable on a node that cannot forward — it is never served or completed
    // locally. Exactly one call per admitted frame.
    bool dispatch_forwarded_inner(const wire::forwarded_frame &ff, const wire::frame_header &hdr)
    {
        if(rpc_addressed_elsewhere(ff, hdr, m_fsm_cfg.self_id))
        {
            if(!forward_rpc_onward(m_messages, ff))
                m_events.report_drop(drop_cause::unroutable, 0);
            return true;
        }
        return deliver_forwarded_here(ff, hdr);
    }
};

}

#endif
