#ifndef HPP_GUARD_PLEXUS_IO_DETAIL_SESSION_INTAKE_H
#define HPP_GUARD_PLEXUS_IO_DETAIL_SESSION_INTAKE_H

#include "plexus/io/detail/drop_event.h"
#include "plexus/io/detail/session_hooks.h"
#include "plexus/io/detail/session_events.h"
#include "plexus/io/detail/engine_internal.h"
#include "plexus/io/detail/handshake_driver.h"
#include "plexus/io/detail/inbound_delivery.h"
#include "plexus/io/detail/inbound_dispatch.h"
#include "plexus/io/detail/session_teardown.h"
#include "plexus/io/detail/peer_session_gate.h"
#include "plexus/io/detail/session_lifecycle.h"
#include "plexus/io/detail/subscribe_tracker.h"

#include "plexus/io/io_error.h"
#include "plexus/io/session_state.h"
#include "plexus/io/object_carrier.h"
#include "plexus/io/disconnect_cause.h"
#include "plexus/io/attach_negotiator.h"

#include "plexus/wire/frame.h"
#include "plexus/wire/close_cause.h"
#include "plexus/wire/frame_codec.h"

#include "plexus/policy.h"

#include "plexus/detail/compat.h"

#include <span>
#include <cstddef>
#include <utility>

namespace plexus::io {

template<typename Policy>
    requires plexus::Policy<Policy>
class peer_session;

}

namespace plexus::io::detail {

template<typename Policy>
class session_intake
{
    using session_type = peer_session<Policy>;
    using channel_type = typename Policy::byte_channel_type;
    using clock_type   = typename session_lifecycle<Policy>::clock_type;

public:
    session_intake(session_type &session, session_hooks &hooks, session_lifecycle<Policy> &lifecycle, session_events<Policy> &events, session_teardown<Policy> &teardown,
                   handshake_driver<Policy> &handshake, subscribe_tracker<Policy> &subscribes, inbound_dispatch<Policy> &dispatch, inbound_delivery<Policy> &delivery,
                   attach_negotiator<Policy> &negotiator, channel_type &channel)
            : m_hooks(hooks)
            , m_channel(channel)
            , m_session(session)
            , m_events(events)
            , m_teardown(teardown)
            , m_dispatch(dispatch)
            , m_delivery(delivery)
            , m_handshake(handshake)
            , m_lifecycle(lifecycle)
            , m_subscribes(subscribes)
            , m_negotiator(negotiator)
    {
    }

    session_intake(const session_intake &)            = delete;
    session_intake &operator=(const session_intake &) = delete;

    void start()
    {
        m_delivery.forget_unsolicited();
        m_negotiator.prime(engine_internal_t{});
        wire_channel_seams();
        m_dispatch.register_session_consumers();
        m_handshake.start();
    }

    // Runs while the session still stands, so the slot that dialed it can ask what supersedes it, and must end it.
    void on_protocol_close(plexus::detail::move_only_function<void(disconnect_cause)> cb)
    {
        m_teardown.on_protocol_close(std::move(cb));
    }

    // The establishment gate runs first, so a refused frame can never latch an epoch. Confirming the key may tear the session down.
    void receive(std::span<const std::byte> frame)
    {
        if(has_ended(m_lifecycle.state))
            return m_events.report_drop(drop_cause::unestablished);
        auto hdr = wire::decode_header(frame);
        if(!hdr)
            return m_teardown.close_malformed();
        m_handshake.confirm_key();
        switch(has_ended(m_lifecycle.state) ? gate_verdict::unestablished : detail::classify(m_session.status().is_complete(), hdr->type))
        {
            case gate_verdict::unestablished:
                return m_events.report_drop(drop_cause::unestablished);
            case gate_verdict::malformed:
                return m_events.report_malformed();
            case gate_verdict::admit:
                break;
        }
        admit_frame(*hdr, frame);
    }

private:
    session_hooks &m_hooks;
    channel_type &m_channel;
    session_type &m_session;
    session_events<Policy> &m_events;
    session_teardown<Policy> &m_teardown;
    inbound_dispatch<Policy> &m_dispatch;
    inbound_delivery<Policy> &m_delivery;
    handshake_driver<Policy> &m_handshake;
    session_lifecycle<Policy> &m_lifecycle;
    subscribe_tracker<Policy> &m_subscribes;
    attach_negotiator<Policy> &m_negotiator;

    void wire_channel_seams()
    {
        m_channel.on_data([this](std::span<const std::byte> f) { receive(f); });
        m_channel.on_error(
                [this](io_error e)
                {
                    // Both are refused sends that leave the channel open; only a genuine channel break drives the
                    // transport-drop reconnect.
                    if(e == io_error::would_block || e == io_error::message_too_large)
                        return;
                    if(has_ended(m_lifecycle.state))
                        return;
                    m_lifecycle.dropped = true;
                    // The slot's teardown, which the hook leads to, reports both.
                    m_lifecycle.record_end(disconnect_cause::transport_error, e);
                    m_hooks.fire_transport_drop(e);
                });
        m_channel.on_protocol_close([this](wire::close_cause cause) { m_teardown.protocol_close(cause); });
        if constexpr(requires(channel_type &c) { c.on_object([](const object_carrier &) {}); })
            m_channel.on_object([this](const object_carrier &c) { m_delivery.deliver_object(c); });
    }

    // A frame whose non-zero session_id differs from the latched epoch is a previous-session straggler; it is dropped and
    // the session stays open. Noting the frame may send declarations, and one that fails to send may end the session.
    void admit_frame(const wire::frame_header &hdr, std::span<const std::byte> frame)
    {
        if(hdr.session_id != 0 && m_lifecycle.peer_session_id != 0 && hdr.session_id != m_lifecycle.peer_session_id)
            return m_events.report_drop(drop_cause::foreign_session);
        note_admitted(hdr);
        if(has_ended(m_lifecycle.state))
            return m_events.report_drop(drop_cause::unestablished);
        m_dispatch.route(frame);
    }

    void note_admitted(const wire::frame_header &hdr)
    {
        if(!m_session.status().is_complete())
            return;
        m_lifecycle.last_admitted = clock_type::now();
        if(hdr.session_id != 0 && m_lifecycle.peer_session_id == 0)
            m_lifecycle.peer_session_id = hdr.session_id;
        if(hdr.type != wire::msg_type::handshake_req && hdr.type != wire::msg_type::handshake_resp)
            m_subscribes.redeclare_once();
    }
};

}

#endif
