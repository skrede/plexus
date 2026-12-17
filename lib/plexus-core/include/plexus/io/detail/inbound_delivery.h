#ifndef HPP_GUARD_PLEXUS_IO_DETAIL_INBOUND_DELIVERY_H
#define HPP_GUARD_PLEXUS_IO_DETAIL_INBOUND_DELIVERY_H

#include "plexus/io/detail/drop_event.h"
#include "plexus/io/detail/session_hooks.h"
#include "plexus/io/detail/control_sender.h"
#include "plexus/io/detail/session_events.h"
#include "plexus/io/detail/topic_delivery.h"
#include "plexus/io/detail/engine_internal.h"
#include "plexus/io/detail/peer_session_gate.h"
#include "plexus/io/detail/unsolicited_resend.h"

#include "plexus/io/locality.h"
#include "plexus/io/message_info.h"
#include "plexus/io/peer_context.h"
#include "plexus/io/object_carrier.h"
#include "plexus/io/message_forwarder.h"
#include "plexus/io/procedure_forwarder.h"

#include "plexus/log/logger.h"

#include "plexus/wire/frame.h"
#include "plexus/wire/subscribe.h"
#include "plexus/wire/frame_codec.h"

#include "plexus/policy.h"
#include "plexus/node_id.h"

#include <span>
#include <string>
#include <cstddef>
#include <cstdint>

namespace plexus::io {

template<typename Policy>
    requires plexus::Policy<Policy>
class peer_session;

}

namespace plexus::io::detail {

template<typename Policy>
class inbound_delivery
{
    using session_type  = peer_session<Policy>;
    using clock_type    = plexus::timer_clock_t<typename Policy::timer_type>;
    using time_point    = typename clock_type::time_point;
    using msg_peer_type = typename message_forwarder<Policy>::peer;
    using rpc_peer_type = typename procedure_forwarder<Policy>::peer;

public:
    inbound_delivery(session_type &session, session_hooks &hooks, peer_context<Policy> &ctx, session_events<Policy> &events, control_sender<Policy> &sender,
                     message_forwarder<Policy> &messages, procedure_forwarder<Policy> &procedures, time_point &last_admitted, log::logger &logger)
            : m_logger(logger)
            , m_hooks(hooks)
            , m_session(session)
            , m_msg_peer{*ctx.channel, ctx.node_name}
            , m_rpc_peer{*ctx.channel, ctx.node_name}
            , m_from_intra_process(tier_of(ctx.channel->remote_endpoint().scheme) == locality::process)
            , m_ctx(ctx)
            , m_last_admitted(last_admitted)
            , m_sender(sender)
            , m_events(events)
            , m_messages(messages)
            , m_procedures(procedures)
            , m_unsolicited()
    {
    }

    inbound_delivery(const inbound_delivery &)            = delete;
    inbound_delivery &operator=(const inbound_delivery &) = delete;

    const msg_peer_type &msg_peer() const noexcept
    {
        return m_msg_peer;
    }

    const rpc_peer_type &rpc_peer() const noexcept
    {
        return m_rpc_peer;
    }

    void adopt_peer_name(detail::engine_internal_t, const std::string &name)
    {
        m_msg_peer.node_name = name;
        m_rpc_peer.node_name = name;
    }

    void forget_unsolicited() noexcept
    {
        m_unsolicited.clear();
    }

    // The plain unidirectional path: pins the source to m_ctx.peer_id — the anti-spoofing invariant. An
    // ordinary frame's delivered source is always the session peer, never a node_id lifted from the frame.
    deliver_verdict deliver_data(const wire::frame_header &hdr, std::span<const std::byte> inner)
    {
        const bool has_source_identity = (hdr.flags & wire::k_flag_source_identity) != 0;
        const deliver_outcome outcome  = m_hooks.deliver_to_sink<deliver_outcome>(
                [&] { return stamp(hdr); }, [&](const message_info &info, auto &&sink)
                { return m_messages.delivery().deliver_checked(m_msg_peer.node_name, sequence_gating::gated, inner, info, m_ctx.peer_id, has_source_identity, sink); });
        if(outcome.verdict == deliver_verdict::unsolicited)
            note_unsolicited(outcome.topic_hash);
        if(outcome.verdict == deliver_verdict::duplicate)
            m_events.report_drop(drop_cause::replay, outcome.topic_hash);
        return outcome.verdict;
    }

    // Relayed data is gated on what this node demanded from the relay session (no demand is ever held against an origin
    // reached only through a relay) and attributes the passed source, never a node_id read from the frame body. It skips
    // the sequence gate: one relay session interleaves many origins' sequences, which the forward gate dedups per origin.
    bool deliver_relayed(const wire::frame_header &hdr, std::span<const std::byte> inner, const node_id &source)
    {
        const bool has_source_identity = (hdr.flags & wire::k_flag_source_identity) != 0;
        const deliver_outcome outcome  = m_hooks.deliver_to_sink<deliver_outcome>(
                [&] { return stamp(hdr); }, [&](const message_info &info, auto &&sink)
                { return m_messages.delivery().deliver_checked(m_msg_peer.node_name, sequence_gating::ungated, inner, info, source, has_source_identity, sink); });
        if(outcome.verdict == deliver_verdict::unsolicited)
            note_unsolicited(outcome.topic_hash);
        return outcome.verdict != deliver_verdict::undecodable;
    }

    void deliver_request(std::span<const std::byte> inner)
    {
        if(!m_procedures.deliver_request(m_rpc_peer, inner, m_session.status().session_id()))
            m_events.report_malformed();
    }

    void deliver_response(std::span<const std::byte> inner)
    {
        if(!m_procedures.deliver_response(m_rpc_peer, inner))
            m_events.report_malformed();
    }

    // Every path releases the carrier reference the channel delivered: an unresolvable hash is
    // warned and dropped but still released, never leaked.
    void deliver_object(const object_carrier &c)
    {
        if(detail::classify(m_session.status().is_complete(), wire::msg_type::unidirectional) != gate_verdict::admit)
        {
            m_events.report_drop(drop_cause::unestablished, c.topic_hash);
            return release(c);
        }
        m_last_admitted = clock_type::now();
        auto fqn        = m_messages.registry().fqn_for(c.topic_hash);
        if(fqn.empty())
        {
            m_logger.warn("plexus: peer_session object_topic_unknown");
            return release(c);
        }
        m_hooks.fire_object_route(fqn, c);
        release(c);
    }

private:
    log::logger &m_logger;
    session_hooks &m_hooks;
    session_type &m_session;
    msg_peer_type m_msg_peer;
    rpc_peer_type m_rpc_peer;
    bool m_from_intra_process;
    peer_context<Policy> &m_ctx;
    time_point &m_last_admitted;
    control_sender<Policy> &m_sender;
    session_events<Policy> &m_events;
    message_forwarder<Policy> &m_messages;
    procedure_forwarder<Policy> &m_procedures;
    unsolicited_resend<clock_type> m_unsolicited;

    // Stamped at the one point the decoded frame_header is still live alongside the data (the
    // router strips it before deliver). reception_timestamp uses the same clock the codec uses.
    message_info stamp(const wire::frame_header &hdr) const
    {
        message_info info{};
        info.source_timestamp    = hdr.timestamp_ns;
        info.reception_timestamp = wire::now_timestamp_ns();
        info.from_intra_process  = m_from_intra_process;
        return info;
    }

    // The unsubscribe goes out before the drop is reported, so a drop callback that tears the session down sends nothing after it.
    void note_unsolicited(std::uint64_t topic_hash)
    {
        if(m_unsolicited.due(topic_hash, clock_type::now()))
        {
            const auto req = wire::encode_unsubscribe_request({.topic_hash = topic_hash});
            m_sender.payload().assign(req.begin(), req.end());
            m_sender.send(engine_internal_t{}, wire::msg_type::unsubscribe);
        }
        m_events.report_drop(drop_cause::unsolicited, topic_hash);
    }
};

}

#endif
