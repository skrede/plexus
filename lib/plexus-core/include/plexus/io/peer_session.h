#ifndef HPP_GUARD_PLEXUS_IO_PEER_SESSION_H
#define HPP_GUARD_PLEXUS_IO_PEER_SESSION_H

#include "plexus/io/peer_context.h"
#include "plexus/io/subscriber_qos.h"
#include "plexus/io/disconnect_cause.h"
#include "plexus/io/attach_negotiator.h"
#include "plexus/io/message_forwarder.h"
#include "plexus/io/handshake_protocol.h"
#include "plexus/io/procedure_forwarder.h"

#include "plexus/io/detail/pending_ops.h"
#include "plexus/io/detail/session_hooks.h"
#include "plexus/io/detail/control_sender.h"
#include "plexus/io/detail/session_events.h"
#include "plexus/io/detail/session_intake.h"
#include "plexus/io/detail/session_status.h"
#include "plexus/io/detail/engine_internal.h"
#include "plexus/io/detail/handshake_driver.h"
#include "plexus/io/detail/inbound_delivery.h"
#include "plexus/io/detail/inbound_dispatch.h"
#include "plexus/io/detail/session_teardown.h"
#include "plexus/io/detail/session_lifecycle.h"
#include "plexus/io/detail/subscribe_tracker.h"
#include "plexus/io/detail/session_establishment.h"

#include "plexus/policy.h"

#include "plexus/detail/inspection_key.h"

#include "plexus/log/logger.h"

#include "plexus/wire/close_cause.h"
#include "plexus/wire/topic_declaration.h"

#include <chrono>
#include <cstdint>
#include <optional>
#include <string_view>

namespace plexus::io {

template<typename Policy>
    requires plexus::Policy<Policy>
class peer_session
{
public:
    using channel_type  = typename Policy::byte_channel_type;
    using executor_type = typename Policy::executor_type;
    using timer_type    = typename Policy::timer_type;
    using clock_type    = plexus::timer_clock_t<timer_type>;

    peer_session(peer_context<Policy> &ctx, executor_type executor, const handshake_fsm_config &fsm_cfg, std::chrono::nanoseconds handshake_timeout, message_forwarder<Policy> &messages,
                 procedure_forwarder<Policy> &procedures, bool is_inbound_bootstrap, log::logger &logger);

    void start();

    void tear_down();

    void on_channel_protocol_close(wire::close_cause cause);

    void close_for_protocol_error(wire::close_cause cause);

    void quiet_tear_down(detail::engine_internal_t);

    void tear_down_with_cause(detail::engine_internal_t, disconnect_cause cause);

    void demote_loser(detail::engine_internal_t);

    void subscribe(std::string_view fqn, const subscriber_qos &qos = subscriber_qos{}, std::optional<std::uint64_t> type_id = std::nullopt, std::string_view type_name = {});

    void unsubscribe(std::string_view fqn);

    void declare(const wire::topic_declaration &td);

    io::detail::pending_ops &pending() noexcept
    {
        return m_lifecycle.waits;
    }

    detail::session_status<Policy> status() const noexcept
    {
        return detail::session_status<Policy>{m_lifecycle, m_handshake, m_delivery, m_ctx};
    }

    attach_negotiator<Policy> &negotiator() noexcept
    {
        return m_negotiator;
    }

    detail::control_sender<Policy> &sender() noexcept
    {
        return m_sender;
    }

    detail::session_intake<Policy> &intake() noexcept
    {
        return m_intake;
    }

    detail::subscribe_tracker<Policy> &subscribes() noexcept
    {
        return m_subscribes;
    }

    const detail::session_lifecycle<Policy> &lifecycle(detail::engine_internal_t) const noexcept
    {
        return m_lifecycle;
    }

    const detail::handshake_driver<Policy> &handshake(detail::engine_internal_t) const noexcept
    {
        return m_handshake;
    }

    detail::inbound_delivery<Policy> &delivery(detail::engine_internal_t) noexcept
    {
        return m_delivery;
    }

    detail::session_establishment<Policy> &establishment(detail::engine_internal_t) noexcept
    {
        return m_establishment;
    }

    detail::session_hooks &hooks(detail::engine_internal_t) noexcept
    {
        return m_hooks;
    }

    detail::session_lifecycle<Policy> &lifecycle(plexus::detail::inspection_key) noexcept
    {
        return m_lifecycle;
    }

    detail::inbound_delivery<Policy> &delivery(plexus::detail::inspection_key) noexcept
    {
        return m_delivery;
    }

    detail::handshake_driver<Policy> &handshake(plexus::detail::inspection_key) noexcept
    {
        return m_handshake;
    }

    detail::session_hooks &hooks(plexus::detail::inspection_key) noexcept
    {
        return m_hooks;
    }

private:
    detail::session_hooks m_hooks;
    channel_type &m_channel;
    peer_context<Policy> &m_ctx;
    handshake_fsm_config m_fsm_cfg;
    message_forwarder<Policy> &m_messages;
    attach_negotiator<Policy> m_negotiator;
    io::detail::control_sender<Policy> m_sender;
    std::chrono::nanoseconds m_handshake_timeout;
    io::detail::session_lifecycle<Policy> m_lifecycle;
    io::detail::session_events<Policy> m_events;
    io::detail::inbound_delivery<Policy> m_delivery;
    io::detail::handshake_driver<Policy> m_handshake;
    io::detail::session_establishment<Policy> m_establishment;
    io::detail::subscribe_tracker<Policy> m_subscribes;
    io::detail::inbound_dispatch<Policy> m_dispatch;
    io::detail::session_teardown<Policy> m_teardown;
    io::detail::session_intake<Policy> m_intake;
};

}

#include "plexus/io/impl/peer_session.h"

#endif
