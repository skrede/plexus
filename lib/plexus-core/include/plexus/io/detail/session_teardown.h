#ifndef HPP_GUARD_PLEXUS_IO_DETAIL_SESSION_TEARDOWN_H
#define HPP_GUARD_PLEXUS_IO_DETAIL_SESSION_TEARDOWN_H

#include "plexus/io/detail/pending_ops.h"
#include "plexus/io/detail/session_events.h"
#include "plexus/io/detail/handshake_driver.h"
#include "plexus/io/detail/session_lifecycle.h"
#include "plexus/io/detail/subscribe_tracker.h"

#include "plexus/io/session_state.h"
#include "plexus/io/security_event.h"
#include "plexus/io/lifecycle_event.h"
#include "plexus/io/disconnect_cause.h"
#include "plexus/io/attach_negotiator.h"
#include "plexus/io/message_forwarder.h"
#include "plexus/io/procedure_forwarder.h"

#include "plexus/log/logger.h"

#include "plexus/wire/close_cause.h"

#include "plexus/policy.h"

#include "plexus/detail/compat.h"

#include <chrono>
#include <utility>

namespace plexus::io {

template<typename Policy>
    requires plexus::Policy<Policy>
class peer_session;

}

namespace plexus::io::detail {

template<typename Policy>
class session_teardown
{
    using session_type = peer_session<Policy>;
    using channel_type = typename Policy::byte_channel_type;

public:
    session_teardown(session_type &session, session_lifecycle<Policy> &lifecycle, session_events<Policy> &events, handshake_driver<Policy> &handshake,
                     subscribe_tracker<Policy> &subscribes, attach_negotiator<Policy> &negotiator, message_forwarder<Policy> &messages, procedure_forwarder<Policy> &procedures,
                     const std::chrono::nanoseconds &timeout, channel_type &channel, log::logger &logger)
            : m_logger(logger)
            , m_channel(channel)
            , m_session(session)
            , m_events(events)
            , m_handshake(handshake)
            , m_messages(messages)
            , m_lifecycle(lifecycle)
            , m_subscribes(subscribes)
            , m_negotiator(negotiator)
            , m_timeout(timeout)
            , m_procedures(procedures)
            , m_on_protocol_close_cb()
    {
    }

    session_teardown(const session_teardown &)            = delete;
    session_teardown &operator=(const session_teardown &) = delete;

    void tear_down()
    {
        end(is_established(m_lifecycle.state));
    }

    void tear_down_with_cause(disconnect_cause cause)
    {
        m_lifecycle.disconnect_cause = cause;
        tear_down();
    }

    void quiet_tear_down()
    {
        end(false);
    }

    // The close waits one handshake window, within which the remote demotes its own end, so it never crosses the remote's survivor completion.
    void demote_loser()
    {
        m_messages.detach_all(m_session.status().msg_peer());
        m_procedures.detach_all(m_session.status().rpc_peer());
        if(!has_ended(m_lifecycle.state))
            m_lifecycle.state = session_state::demoted;
        m_subscribes.reset();
        m_lifecycle.timer.arm(m_timeout, [this] { tear_down(); });
    }

    void on_protocol_close(plexus::detail::move_only_function<void(disconnect_cause)> cb)
    {
        m_on_protocol_close_cb = std::move(cb);
    }

    // A refusal by the handshake. The driver does not hear of it, so nothing redials.
    void close_for_protocol_error(wire::close_cause)
    {
        if(has_ended(m_lifecycle.state))
            return;
        m_logger.warn("plexus: peer_session protocol_close");
        tear_down();
    }

    // The hook ends the session, and a call that ends with it may release the session, so nothing follows the hook.
    void close_malformed()
    {
        if(has_ended(m_lifecycle.state))
            return;
        m_events.report_malformed();
        m_logger.warn("plexus: peer_session protocol_close");
        m_lifecycle.record_end(disconnect_cause::protocol_error);
        if(is_established(m_lifecycle.state) && m_on_protocol_close_cb)
            return m_on_protocol_close_cb(disconnect_cause::protocol_error);
        tear_down();
    }

    void protocol_close(wire::close_cause)
    {
        if(has_ended(m_lifecycle.state))
            return;
        if(m_negotiator.engaged() && is_established(m_lifecycle.state))
            m_events.fire_security(security_kind::stream_tamper_teardown, security_cause::tag_verify_failed);
        close_malformed();
    }

private:
    log::logger &m_logger;
    channel_type &m_channel;
    session_type &m_session;
    session_events<Policy> &m_events;
    handshake_driver<Policy> &m_handshake;
    message_forwarder<Policy> &m_messages;
    session_lifecycle<Policy> &m_lifecycle;
    subscribe_tracker<Policy> &m_subscribes;
    attach_negotiator<Policy> &m_negotiator;
    const std::chrono::nanoseconds &m_timeout;
    procedure_forwarder<Policy> &m_procedures;
    plexus::detail::move_only_function<void(disconnect_cause)> m_on_protocol_close_cb;

    // Closed first: the detach completes the outstanding calls, whose callbacks must find no session to use. One may reach
    // for the peer, which relabels the slot, so the edge is taken first, or hang it up: the ticket keeps this session.
    void end(bool announced)
    {
        const op_ticket ending(m_lifecycle.waits);
        const lifecycle_event edge = m_events.disconnected_edge();
        m_lifecycle.state          = session_state::closed;
        m_lifecycle.timer.cancel();
        m_lifecycle.waits.close();
        m_messages.detach_all(m_session.status().msg_peer());
        m_procedures.detach_all(m_session.status().rpc_peer());
        m_subscribes.reset();
        m_handshake.on_torn_down();
        m_channel.close();
        if(announced)
            m_events.fire_lifecycle(edge);
    }
};

}

#endif
