#ifndef HPP_GUARD_PLEXUS_IO_DETAIL_SESSION_TEARDOWN_H
#define HPP_GUARD_PLEXUS_IO_DETAIL_SESSION_TEARDOWN_H

#include "plexus/io/detail/session_events.h"
#include "plexus/io/detail/handshake_driver.h"
#include "plexus/io/detail/session_lifecycle.h"
#include "plexus/io/detail/subscribe_tracker.h"

#include "plexus/io/security_event.h"
#include "plexus/io/lifecycle_event.h"
#include "plexus/io/disconnect_cause.h"
#include "plexus/io/attach_negotiator.h"
#include "plexus/io/message_forwarder.h"
#include "plexus/io/procedure_forwarder.h"

#include "plexus/log/logger.h"

#include "plexus/wire/close_cause.h"

#include "plexus/policy.h"

#include <chrono>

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
    {
    }

    session_teardown(const session_teardown &)            = delete;
    session_teardown &operator=(const session_teardown &) = delete;

    void tear_down()
    {
        const bool was_complete = m_lifecycle.forwarders_installed;
        m_lifecycle.torn_down   = true;
        m_lifecycle.timer.cancel();
        m_lifecycle.waits.close();
        m_messages.detach_all(m_session.status().msg_peer());
        m_procedures.detach_all(m_session.status().rpc_peer());
        m_lifecycle.peer_session_id          = 0;
        m_lifecycle.forwarders_installed     = false;
        m_lifecycle.ready_latched_this_cycle = false;
        m_subscribes.reset();
        m_handshake.on_torn_down();
        m_channel.close();
        if(was_complete && !m_lifecycle.quiet_teardown)
            m_events.fire_lifecycle(lifecycle_edge::disconnected);
    }

    void tear_down_with_cause(disconnect_cause cause)
    {
        m_lifecycle.disconnect_cause = cause;
        tear_down();
    }

    void quiet_tear_down()
    {
        m_lifecycle.quiet_teardown = true;
        tear_down();
    }

    // The close waits one handshake window, within which the remote demotes its own end, so it never crosses the remote's survivor completion.
    void demote_loser()
    {
        m_messages.detach_all(m_session.status().msg_peer());
        m_procedures.detach_all(m_session.status().rpc_peer());
        m_lifecycle.forwarders_installed = false;
        m_lifecycle.quiet_teardown       = true;
        m_subscribes.reset();
        m_lifecycle.timer.arm(m_timeout,
                              [this]
                              {
                                  if(!m_lifecycle.torn_down)
                                      quiet_tear_down();
                              });
    }

    void close_for_protocol_error(wire::close_cause)
    {
        if(m_lifecycle.torn_down)
            return;
        m_lifecycle.closed_for_protocol_error = true;
        m_logger.warn("plexus: peer_session protocol_close");
        tear_down();
    }

    void protocol_close(wire::close_cause cause)
    {
        if(m_lifecycle.torn_down)
            return;
        if(m_negotiator.engaged() && m_lifecycle.forwarders_installed)
            m_events.fire_security(security_kind::stream_tamper_teardown, security_cause::tag_verify_failed);
        close_for_protocol_error(cause);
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
};

}

#endif
