#ifndef HPP_GUARD_PLEXUS_IO_IMPL_PEER_SESSION_H
#define HPP_GUARD_PLEXUS_IO_IMPL_PEER_SESSION_H

#include "plexus/wire/topic_hash.h"

#include <chrono>
#include <cstdint>
#include <optional>
#include <string_view>

namespace plexus::io {

template<typename Policy>
    requires plexus::Policy<Policy>
peer_session<Policy>::peer_session(peer_context<Policy> &ctx, executor_type executor, const handshake_fsm_config &fsm_cfg, std::chrono::nanoseconds handshake_timeout,
                                   message_forwarder<Policy> &messages, procedure_forwarder<Policy> &procedures, bool is_inbound_bootstrap, log::logger &logger)
        : m_hooks()
        , m_channel(*ctx.channel)
        , m_ctx(ctx)
        , m_fsm_cfg(fsm_cfg)
        , m_messages(messages)
        , m_sender(m_channel)
        , m_handshake_timeout(handshake_timeout)
        , m_lifecycle(executor)
        , m_events(*this, m_hooks, m_lifecycle, ctx, m_channel, logger)
        , m_delivery(*this, m_hooks, ctx, m_events, m_sender, messages, procedures, m_lifecycle.last_admitted, logger)
        , m_handshake(*this, m_hooks, is_inbound_bootstrap, m_negotiator, m_fsm_cfg, m_sender, m_events, m_lifecycle.timer, m_handshake_timeout, m_lifecycle.torn_down,
                      m_lifecycle.session_id, ctx, m_channel, logger)
        , m_establishment(*this, m_lifecycle, m_events, m_handshake, m_negotiator, messages, ctx)
        , m_subscribes(*this, m_hooks, m_events, m_establishment, m_lifecycle, messages, ctx, m_channel, logger)
        , m_dispatch(*this, m_hooks, ctx, m_events, m_delivery, m_subscribes, m_handshake, messages, procedures, m_fsm_cfg, m_channel, logger)
        , m_teardown(*this, m_lifecycle, m_events, m_handshake, m_subscribes, m_negotiator, messages, procedures, m_handshake_timeout, m_channel, logger)
        , m_intake(*this, m_hooks, m_lifecycle, m_events, m_teardown, m_handshake, m_subscribes, m_dispatch, m_delivery, m_negotiator, m_channel)
{
}

template<typename Policy>
    requires plexus::Policy<Policy>
void peer_session<Policy>::start()
{
    m_intake.start();
}

template<typename Policy>
    requires plexus::Policy<Policy>
void peer_session<Policy>::tear_down()
{
    m_teardown.tear_down();
}

template<typename Policy>
    requires plexus::Policy<Policy>
void peer_session<Policy>::on_channel_protocol_close(wire::close_cause cause)
{
    m_teardown.protocol_close(cause);
}

template<typename Policy>
    requires plexus::Policy<Policy>
void peer_session<Policy>::close_for_protocol_error(wire::close_cause cause)
{
    m_teardown.close_for_protocol_error(cause);
}

template<typename Policy>
    requires plexus::Policy<Policy>
void peer_session<Policy>::quiet_tear_down(detail::engine_internal_t)
{
    m_teardown.quiet_tear_down();
}

template<typename Policy>
    requires plexus::Policy<Policy>
void peer_session<Policy>::tear_down_with_cause(detail::engine_internal_t, disconnect_cause cause)
{
    m_teardown.tear_down_with_cause(cause);
}

template<typename Policy>
    requires plexus::Policy<Policy>
void peer_session<Policy>::demote_loser(detail::engine_internal_t)
{
    m_teardown.demote_loser();
}

template<typename Policy>
    requires plexus::Policy<Policy>
void peer_session<Policy>::subscribe(std::string_view fqn, const subscriber_qos &qos, std::optional<std::uint64_t> type_id, std::string_view type_name)
{
    if(!m_messages.attach(m_delivery.msg_peer(), fqn, qos, type_id, type_name))
        return;
    m_subscribes.sent(wire::fqn_topic_hash(fqn));
}

template<typename Policy>
    requires plexus::Policy<Policy>
void peer_session<Policy>::unsubscribe(std::string_view fqn)
{
    m_messages.demand().detach(m_delivery.msg_peer(), fqn);
}

template<typename Policy>
    requires plexus::Policy<Policy>
void peer_session<Policy>::declare(const wire::topic_declaration &td)
{
    m_messages.send_declare(m_channel, td);
}

}

#endif
