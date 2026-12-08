#ifndef HPP_GUARD_PLEXUS_IO_PEER_SESSION_H
#define HPP_GUARD_PLEXUS_IO_PEER_SESSION_H

#include "plexus/io/io_error.h"
#include "plexus/io/peer_kind.h"
#include "plexus/io/peer_context.h"
#include "plexus/io/security_seam.h"
#include "plexus/io/security_event.h"
#include "plexus/io/lifecycle_event.h"
#include "plexus/io/disconnect_cause.h"
#include "plexus/io/attach_negotiator.h"
#include "plexus/io/message_forwarder.h"
#include "plexus/io/handshake_protocol.h"
#include "plexus/io/subscribe_qos_wire.h"
#include "plexus/io/procedure_forwarder.h"
#include "plexus/io/subscribe_retry_options.h"

#include "plexus/io/detail/pending_ops.h"
#include "plexus/io/detail/session_hooks.h"
#include "plexus/io/detail/control_sender.h"
#include "plexus/io/detail/session_events.h"
#include "plexus/io/detail/session_intake.h"
#include "plexus/io/detail/engine_internal.h"
#include "plexus/io/detail/handshake_driver.h"
#include "plexus/io/detail/inbound_delivery.h"
#include "plexus/io/detail/inbound_dispatch.h"
#include "plexus/io/detail/session_teardown.h"
#include "plexus/io/detail/session_lifecycle.h"
#include "plexus/io/detail/subscribe_tracker.h"
#include "plexus/io/detail/session_establishment.h"

#include "plexus/io/security/attach_policy.h"

#include "plexus/policy.h"

#include "plexus/detail/compat.h"
#include "plexus/detail/inspection_key.h"

#include "plexus/log/logger.h"

#include "plexus/wire/frame.h"
#include "plexus/wire/handshake.h"
#include "plexus/wire/heartbeat.h"
#include "plexus/wire/subscribe.h"
#include "plexus/wire/topic_hash.h"
#include "plexus/wire/close_cause.h"
#include "plexus/wire/topic_declaration.h"

#include <span>
#include <chrono>
#include <string>
#include <cstdint>
#include <utility>
#include <optional>
#include <string_view>

namespace plexus::io {

template<typename Policy>
    requires plexus::Policy<Policy>
class peer_session : public detail::session_hooks
{
public:
    using channel_type  = typename Policy::byte_channel_type;
    using executor_type = typename Policy::executor_type;
    using timer_type    = typename Policy::timer_type;
    using clock_type    = plexus::timer_clock_t<timer_type>;

    peer_session(peer_context<Policy> &ctx, executor_type executor, const handshake_fsm_config &fsm_cfg, std::chrono::nanoseconds handshake_timeout, message_forwarder<Policy> &messages,
                 procedure_forwarder<Policy> &procedures, bool is_inbound_bootstrap, log::logger &logger)
            : m_logger(logger)
            , m_channel(*ctx.channel)
            , m_ctx(ctx)
            , m_fsm_cfg(fsm_cfg)
            , m_messages(messages)
            , m_procedures(procedures)
            , m_sender(m_channel)
            , m_handshake_timeout(handshake_timeout)
            , m_lifecycle(executor)
            , m_events(*this, m_lifecycle, ctx, m_channel, logger, m_on_frame_dropped_cb, m_on_lifecycle_cb, m_on_security_cb)
            , m_delivery(*this, ctx, m_events, m_sender, messages, procedures, m_lifecycle.last_admitted, logger)
            , m_handshake(*this, is_inbound_bootstrap, m_negotiator, m_fsm_cfg, m_sender, m_events, m_lifecycle.timer, m_handshake_timeout, m_lifecycle.torn_down,
                          m_lifecycle.session_id, ctx, m_channel, logger)
            , m_establishment(*this, m_lifecycle, m_events, m_handshake, m_negotiator, messages, ctx)
            , m_subscribes(*this, m_events, m_establishment, m_lifecycle.torn_down, m_lifecycle.timer, messages, ctx, m_channel, logger)
            , m_dispatch(*this, ctx, m_events, m_delivery, m_subscribes, m_handshake, messages, procedures, m_fsm_cfg, m_channel, logger)
            , m_teardown(*this, m_lifecycle, m_events, m_handshake, m_subscribes, m_negotiator, messages, procedures, m_handshake_timeout, m_channel, logger)
            , m_intake(*this, m_lifecycle, m_events, m_teardown, m_handshake, m_subscribes, m_dispatch, m_delivery, m_negotiator, m_channel, m_on_drop_cb)
            , m_declines_relay(false)
    {
    }

    void start()
    {
        m_intake.start();
    }

    io::detail::pending_ops &pending() noexcept
    {
        return m_lifecycle.waits;
    }

    void set_declines_relay(bool declines) noexcept
    {
        m_declines_relay = declines;
    }

    void on_install_security(plexus::detail::move_only_function<bool(const security_negotiation &)> cb)
    {
        m_negotiator.on_install_security(std::move(cb));
    }

    void set_security_seam(const security_seam *seam) noexcept
    {
        m_negotiator.set_security_seam(seam);
    }

    void set_attach_entropy(security::rand_fn rand)
    {
        m_negotiator.set_attach_entropy(std::move(rand));
    }

    void set_attach_prover(security::attach_prover prover)
    {
        m_negotiator.set_attach_prover(std::move(prover));
    }

    std::optional<node_id> authenticated_host_identity() const noexcept
    {
        return m_negotiator.authenticated_host_identity();
    }

    void on_receive(std::span<const std::byte> frame)
    {
        m_intake.receive(frame);
    }

    void inject_receive(std::span<const std::byte> frame)
    {
        on_receive(frame);
    }

    void tear_down()
    {
        m_teardown.tear_down();
    }

    void on_channel_protocol_close(wire::close_cause cause)
    {
        m_teardown.protocol_close(cause);
    }

    void close_for_protocol_error(wire::close_cause cause)
    {
        m_teardown.close_for_protocol_error(cause);
    }

    // Set before start(): a subscribe already outstanding is untracked, so its response would be ignored.
    void set_subscribe_retry(const subscribe_retry_options &cfg)
    {
        m_subscribes.configure(cfg);
    }

    void subscribe(std::string_view fqn, const subscriber_qos &qos = subscriber_qos{}, std::optional<std::uint64_t> type_id = std::nullopt, std::string_view type_name = {})
    {
        if(!m_messages.attach(m_delivery.msg_peer(), fqn, qos, type_id, type_name))
            return;
        m_subscribes.sent(wire::fqn_topic_hash(fqn));
    }

    void unsubscribe(std::string_view fqn)
    {
        m_messages.detach(m_delivery.msg_peer(), fqn);
    }

    void declare(const wire::topic_declaration &td)
    {
        m_messages.send_declare(m_channel, td);
    }

    void emit_heartbeat()
    {
        wire::heartbeat hb;
        if(m_declines_relay)
            hb.reserved |= wire::k_heartbeat_relay_decline_flag;
        wire::encode_heartbeat_into(m_sender.payload(), hb);
        m_sender.send(wire::msg_type::heartbeat);
    }

    void maybe_fire_ready()
    {
        if(m_subscribes.idle() && !m_lifecycle.ready_latched_this_cycle)
        {
            m_lifecycle.ready_latched_this_cycle = true;
            m_events.fire_lifecycle(lifecycle_edge::ready);
        }
    }

    bool is_complete() const noexcept
    {
        return m_lifecycle.forwarders_installed;
    }

    // The identity the peer proved in the handshake. It differs from the slot's key on a dial by
    // endpoint, and on an accepted session until that session is filed under this identity.
    const node_id &peer_identity() const noexcept
    {
        return m_handshake.peer_identity();
    }

    bool same_host() const noexcept
    {
        return m_ctx.same_host;
    }

    std::uint64_t session_id() const noexcept
    {
        return m_lifecycle.session_id;
    }

    std::uint64_t peer_session_id() const noexcept
    {
        return m_lifecycle.peer_session_id;
    }

    const typename message_forwarder<Policy>::peer &msg_peer() const noexcept
    {
        return m_delivery.msg_peer();
    }

    const typename procedure_forwarder<Policy>::peer &rpc_peer() const noexcept
    {
        return m_delivery.rpc_peer();
    }

    detail::session_lifecycle<Policy> &lifecycle(plexus::detail::inspection_key) noexcept
    {
        return m_lifecycle;
    }

    const detail::session_lifecycle<Policy> &lifecycle(plexus::detail::inspection_key) const noexcept
    {
        return m_lifecycle;
    }

    detail::subscribe_tracker<Policy> &subscribes(plexus::detail::inspection_key) noexcept
    {
        return m_subscribes;
    }

    const detail::subscribe_tracker<Policy> &subscribes(plexus::detail::inspection_key) const noexcept
    {
        return m_subscribes;
    }

    detail::inbound_delivery<Policy> &delivery(plexus::detail::inspection_key) noexcept
    {
        return m_delivery;
    }

    const detail::inbound_delivery<Policy> &delivery(plexus::detail::inspection_key) const noexcept
    {
        return m_delivery;
    }

    detail::inbound_dispatch<Policy> &dispatch(plexus::detail::inspection_key) noexcept
    {
        return m_dispatch;
    }

    const detail::inbound_dispatch<Policy> &dispatch(plexus::detail::inspection_key) const noexcept
    {
        return m_dispatch;
    }

    detail::handshake_driver<Policy> &handshake(plexus::detail::inspection_key) noexcept
    {
        return m_handshake;
    }

    const detail::handshake_driver<Policy> &handshake(plexus::detail::inspection_key) const noexcept
    {
        return m_handshake;
    }

    detail::session_events<Policy> &events(plexus::detail::inspection_key) noexcept
    {
        return m_events;
    }

    const detail::session_events<Policy> &events(plexus::detail::inspection_key) const noexcept
    {
        return m_events;
    }

    detail::control_sender<Policy> &sender(plexus::detail::inspection_key) noexcept
    {
        return m_sender;
    }

    const detail::control_sender<Policy> &sender(plexus::detail::inspection_key) const noexcept
    {
        return m_sender;
    }

    peer_kind kind(detail::engine_internal_t) const noexcept
    {
        return m_handshake.kind();
    }

    void adopt_peer_name(detail::engine_internal_t, const std::string &name)
    {
        m_delivery.adopt_peer_name(name);
    }

    bool silent(detail::engine_internal_t, std::chrono::nanoseconds window) const
    {
        return m_lifecycle.silent(window);
    }

    bool is_demoted(detail::engine_internal_t) const noexcept
    {
        return m_lifecycle.quiet_teardown;
    }

    void quiet_tear_down(detail::engine_internal_t)
    {
        m_teardown.quiet_tear_down();
    }

    void tear_down_with_cause(detail::engine_internal_t, disconnect_cause cause)
    {
        m_teardown.tear_down_with_cause(cause);
    }

    void demote_loser(detail::engine_internal_t)
    {
        m_teardown.demote_loser();
    }

    void establish(detail::engine_internal_t)
    {
        m_establishment.establish();
    }

private:
    log::logger &m_logger;
    channel_type &m_channel;
    peer_context<Policy> &m_ctx;
    handshake_fsm_config m_fsm_cfg;
    message_forwarder<Policy> &m_messages;
    attach_negotiator<Policy> m_negotiator;
    procedure_forwarder<Policy> &m_procedures;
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
    bool m_declines_relay;
};

}

#endif
