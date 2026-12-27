#ifndef HPP_GUARD_PLEXUS_IO_DETAIL_HANDSHAKE_DRIVER_H
#define HPP_GUARD_PLEXUS_IO_DETAIL_HANDSHAKE_DRIVER_H

#include "plexus/io/detail/timed_wait.h"
#include "plexus/io/detail/session_hooks.h"
#include "plexus/io/detail/control_sender.h"
#include "plexus/io/detail/session_events.h"
#include "plexus/io/detail/engine_internal.h"
#include "plexus/io/detail/handshake_replies.h"
#include "plexus/io/detail/handshake_admission.h"

#include "plexus/io/endpoint.h"
#include "plexus/io/peer_kind.h"
#include "plexus/io/peer_context.h"
#include "plexus/io/handshake_fsm.h"
#include "plexus/io/attach_negotiator.h"
#include "plexus/io/handshake_protocol.h"

#include "plexus/io/security/attach_facts.h"

#include "plexus/log/logger.h"

#include "plexus/wire/handshake.h"

#include "plexus/policy.h"
#include "plexus/node_id.h"

#include <span>
#include <chrono>
#include <cstddef>
#include <cstdint>

namespace plexus::io {

template<typename Policy>
    requires plexus::Policy<Policy>
class peer_session;

}

namespace plexus::io::detail {

template<typename Policy>
class handshake_driver
{
    using session_type = peer_session<Policy>;
    using channel_type = typename Policy::byte_channel_type;

public:
    handshake_driver(session_type &session, session_hooks &hooks, bool is_inbound_bootstrap, attach_negotiator<Policy> &negotiator, const handshake_fsm_config &fsm_cfg,
                     control_sender<Policy> &sender, session_events<Policy> &events, timed_wait<typename Policy::timer_type> &timer, const std::chrono::nanoseconds &timeout,
                     const bool &torn_down, std::uint64_t &session_id, peer_context<Policy> &ctx, channel_type &channel, log::logger &logger)
            : m_fsm(fsm_cfg)
            , m_logger(logger)
            , m_torn_down(torn_down)
            , m_channel(channel)
            , m_session(session)
            , m_timer(timer)
            , m_events(events)
            , m_replies(session, negotiator, fsm_cfg, sender, events)
            , m_fsm_cfg(fsm_cfg)
            , m_negotiator(negotiator)
            , m_admission(session, hooks, is_inbound_bootstrap, m_fsm, m_replies, negotiator, timer, timeout, torn_down, session_id, ctx, channel, logger)
            , m_timeout(timeout)
    {
    }

    handshake_driver(const handshake_driver &)            = delete;
    handshake_driver &operator=(const handshake_driver &) = delete;

    peer_kind kind() const noexcept
    {
        return m_admission.kind();
    }

    peer_kind kind(detail::engine_internal_t) const noexcept
    {
        return kind();
    }

    const node_id &peer_identity() const noexcept
    {
        return m_fsm.last_seen_peer_id();
    }

    void confirm_key()
    {
        m_admission.confirm_key();
    }

    void on_torn_down() noexcept
    {
        m_admission.reset();
        m_fsm.on_torn_down();
    }

    void start()
    {
        arm_handshake_timer();
        if(kind() == peer_kind::dialed)
        {
            execute(m_fsm.on_dial_started());
            execute(m_fsm.on_outbound_connected());
        }
    }

    void on_request(std::span<const std::byte> inner)
    {
        auto req = wire::decode_handshake_request(inner);
        if(!req)
            return m_events.report_malformed();
        m_negotiator.assemble(engine_internal_t{}, *req, security::attach_role::responder, req->id, m_fsm_cfg.self_id, m_fsm.attach_policy() != nullptr);
        m_negotiator.latch_peer_proof(engine_internal_t{}, *req);
        if(m_negotiator.posture_mismatched(*req))
            return m_replies.refuse_posture();
        if(m_negotiator.crypto_degraded())
            return m_replies.refuse_degraded();
        execute(m_fsm.on_request(*req, kind() == peer_kind::accepted, m_negotiator.facts()));
    }

    void on_response(std::span<const std::byte> inner)
    {
        auto resp = wire::decode_handshake_response(inner);
        if(!resp)
            return m_events.report_malformed();
        m_negotiator.assemble(engine_internal_t{}, *resp, security::attach_role::initiator, resp->id, m_fsm_cfg.self_id, m_fsm.attach_policy() != nullptr);
        m_negotiator.latch_peer_proof(engine_internal_t{}, *resp);
        if(m_negotiator.posture_mismatched(*resp))
            return m_replies.refuse_posture();
        if(m_negotiator.crypto_degraded())
            return m_replies.refuse_degraded();
        execute(m_fsm.on_response(*resp, m_negotiator.facts()));
    }

private:
    handshake_fsm m_fsm;
    log::logger &m_logger;
    const bool &m_torn_down;
    channel_type &m_channel;
    session_type &m_session;
    timed_wait<typename Policy::timer_type> &m_timer;
    session_events<Policy> &m_events;
    handshake_replies<Policy> m_replies;
    const handshake_fsm_config &m_fsm_cfg;
    attach_negotiator<Policy> &m_negotiator;
    handshake_admission<Policy> m_admission;
    const std::chrono::nanoseconds &m_timeout;

    void execute(const fsm_step_result &step)
    {
        switch(step.action)
        {
            case fsm_action::send_request:
                if(!m_replies.send_request())
                    m_replies.refuse_degraded();
                return;
            case fsm_action::send_response:
                if(!m_replies.send_response(step.outcome))
                    m_replies.refuse_degraded();
                return;
            case fsm_action::complete:
                return m_admission.on_complete();
            case fsm_action::retry:
                return m_logger.warn("plexus: peer_session retry_no_dialer");
            case fsm_action::abort:
                return m_session.status().is_complete() ? m_replies.on_established_abort(step.outcome) : m_replies.on_abort(step.outcome);
            case fsm_action::none:
                return;
        }
    }

    void arm_handshake_timer()
    {
        m_timer.arm(m_timeout,
                    [this]
                    {
                        if(m_torn_down)
                            return;
                        const auto step = m_fsm.on_timeout();
                        // An accepted session still waiting for its request is aborted as an expired dial is, unless its link is
                        // point-to-point: that listen delivered the only channel, so it waits for its dialer.
                        if(step.action == fsm_action::none && kind() == peer_kind::accepted && !m_session.status().is_complete() &&
                           !point_to_point_scheme(m_channel.remote_endpoint().scheme))
                            return m_replies.on_abort(handshake_outcome::none);
                        execute(step);
                        // A bounded handshake re-send keeps the window open: re-arm here so a subsequent
                        // loss is also bounded. arm_handshake_timer stays the single source of the window.
                        if(step.action == fsm_action::send_request)
                            arm_handshake_timer();
                    });
    }
};

}

#endif
