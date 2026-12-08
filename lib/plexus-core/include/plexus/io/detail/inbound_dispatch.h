#ifndef HPP_GUARD_PLEXUS_IO_DETAIL_INBOUND_DISPATCH_H
#define HPP_GUARD_PLEXUS_IO_DETAIL_INBOUND_DISPATCH_H

#include "plexus/io/detail/handshake_driver.h"
#include "plexus/io/detail/inbound_delivery.h"
#include "plexus/io/detail/forwarder_deliver.h"
#include "plexus/io/detail/peer_session_gate.h"
#include "plexus/io/detail/subscribe_tracker.h"
#include "plexus/io/detail/peer_session_control.h"
#include "plexus/io/detail/peer_session_originate.h"

#include "plexus/io/frame_router.h"
#include "plexus/io/peer_context.h"
#include "plexus/io/message_forwarder.h"

#include "plexus/log/logger.h"

#include "plexus/wire/frame.h"
#include "plexus/wire/heartbeat.h"

#include "plexus/policy.h"

#include <span>
#include <cstddef>

namespace plexus::io {

template<typename Policy>
    requires plexus::Policy<Policy>
class peer_session;

}

namespace plexus::io::detail {

template<typename Policy>
class inbound_dispatch
{
    using session_type = peer_session<Policy>;

public:
    inbound_dispatch(session_type &session, peer_context<Policy> &ctx, inbound_delivery<Policy> &delivery, subscribe_tracker<Policy> &subscribes, handshake_driver<Policy> &handshake,
                     message_forwarder<Policy> &messages, log::logger &logger)
            : m_router(logger)
            , m_session(session)
            , m_ctx(ctx)
            , m_delivery(delivery)
            , m_handshake(handshake)
            , m_messages(messages)
            , m_subscribes(subscribes)
    {
    }

    inbound_dispatch(const inbound_dispatch &)            = delete;
    inbound_dispatch &operator=(const inbound_dispatch &) = delete;

    void route(std::span<const std::byte> frame)
    {
        m_router.route(frame);
    }

    void register_session_consumers()
    {
        register_handshake_consumers();
        register_control_consumers(m_session, m_router, m_messages);
        m_router.on_subscribe_response([this](std::span<const std::byte> inner) { m_subscribes.on_response(inner); });
        register_data_consumers();
        // A heartbeat stamps this pinned peer's last-seen only — presence, never a topic deadline.
        m_router.on_heartbeat([this](std::span<const std::byte> inner) { on_heartbeat(inner); });
    }

private:
    frame_router m_router;
    session_type &m_session;
    peer_context<Policy> &m_ctx;
    inbound_delivery<Policy> &m_delivery;
    handshake_driver<Policy> &m_handshake;
    message_forwarder<Policy> &m_messages;
    subscribe_tracker<Policy> &m_subscribes;

    void register_handshake_consumers()
    {
        m_router.on_handshake_req([this](std::span<const std::byte> inner) { m_handshake.on_request(inner); });
        m_router.on_handshake_resp([this](std::span<const std::byte> inner) { m_handshake.on_response(inner); });
    }

    void register_data_consumers()
    {
        m_router.on_unidirectional([this](const wire::frame_header &hdr, std::span<const std::byte> inner) { on_unidirectional(hdr, inner); });
        m_router.on_rpc_request([this](std::span<const std::byte> inner) { m_delivery.deliver_request(inner); });
        m_router.on_rpc_response([this](std::span<const std::byte> inner) { m_delivery.deliver_response(inner); });
    }

    // The plain unidirectional receive: deliver locally, then (relay-only) re-originate as a forwarded
    // envelope so a directly-attached publisher's publish transits onward to remote subscribers.
    void on_unidirectional(const wire::frame_header &hdr, std::span<const std::byte> inner)
    {
        const deliver_verdict verdict = m_delivery.deliver_data(hdr, inner);
        if(verdict == deliver_verdict::undecodable)
            return report_malformed(m_session);
        if(verdict == deliver_verdict::unsolicited || verdict == deliver_verdict::duplicate || !m_session.is_complete())
            return;
        originate_if_pubsub(m_session, hdr, inner);
    }

    void on_heartbeat(std::span<const std::byte> inner)
    {
        const auto hb = wire::decode_heartbeat(inner);
        if(!hb)
            return report_malformed(m_session);
        m_session.fire_stamp_seen(m_ctx.peer_id);
        if(!m_session.is_complete())
            return;
        // The relay honor points key on the handshake-proven identity (m_reported, the broadcast
        // self-skip), not the provisional context id a dialed/accepted slot carries.
        m_session.fire_decline_seen(m_session.peer_identity(), (hb->reserved & wire::k_heartbeat_relay_decline_flag) != 0);
    }
};

}

#endif
