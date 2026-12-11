#ifndef HPP_GUARD_PLEXUS_IO_DETAIL_FANOUT_ADMISSION_H
#define HPP_GUARD_PLEXUS_IO_DETAIL_FANOUT_ADMISSION_H

#include "plexus/io/detail/topic_egress.h"
#include "plexus/io/detail/latch_history.h"
#include "plexus/io/detail/subscription_events.h"
#include "plexus/io/detail/egress_channel_traits.h"

#include "plexus/io/qos_rxo.h"
#include "plexus/io/subscriber_qos.h"
#include "plexus/io/companion_event.h"
#include "plexus/io/demand_transition.h"
#include "plexus/io/observation_events.h"
#include "plexus/io/subscription_endpoint.h"

#include "plexus/topic_qos.h"

#include "plexus/wire/frame.h"
#include "plexus/wire/subscribe.h"
#include "plexus/wire/topic_hash.h"

#include <vector>
#include <cstddef>
#include <cstdint>
#include <optional>
#include <string_view>

namespace plexus::io::detail {

inline wire::subscribe_status status_of(io::rxo_verdict v)
{
    return v == io::rxo_verdict::source_identity_incompatible ? wire::subscribe_status::source_identity_incompatible : wire::subscribe_status::incompatible_qos;
}

// A degraded verdict admits but carries the degraded-field set, so the accept is non-silent.
inline std::vector<std::byte> accepted_response(std::uint64_t hash, const io::rxo_result &rxo, companion_event offer)
{
    if(rxo.verdict != io::rxo_verdict::degraded)
        return wire::encode_subscribe_response({.topic_hash = hash, .status = wire::subscribe_status::subscribed, .offer = offer_state_of(offer)});
    return wire::encode_subscribe_response(
            {.topic_hash = hash, .status = wire::subscribe_status::subscribed_degraded, .offer = offer_state_of(offer), .has_degraded = true, .degraded_flags = rxo.degraded_fields});
}

// type_mismatch is checked first: a declared-vs-declared mismatch is the more specific refusal.
inline std::optional<wire::subscribe_status> type_refusal(bool type_mismatch, bool type_undeclared) noexcept
{
    if(type_mismatch)
        return wire::subscribe_status::type_mismatch;
    if(type_undeclared)
        return wire::subscribe_status::type_undeclared;
    return std::nullopt;
}

template<typename Policy>
class fanout_admission
{
    using channel_type  = typename Policy::byte_channel_type;
    using endpoint_type = subscription_endpoint<channel_type>;
    using peer          = typename endpoint_type::peer;

public:
    fanout_admission(endpoint_type &endpoint, subscription_events &events, topic_egress<Policy> &egress, latch_history<Policy> &latch, std::size_t global_default)
            : m_endpoint(endpoint)
            , m_global_default(global_default)
            , m_events(events)
            , m_egress(egress)
            , m_latch(latch)
    {
    }

    fanout_admission(const fanout_admission &)            = delete;
    fanout_admission &operator=(const fanout_admission &) = delete;

    // Each refusal replies a status, registers no fan-out entry, and returns false — a per-topic
    // refusal, never a peer teardown.
    bool attach_for_fanout(const peer &p, std::string_view fqn, std::optional<std::uint64_t> subscriber_type_id = std::nullopt, const subscriber_qos &sub_qos = subscriber_qos{})
    {
        auto hash             = wire::fqn_topic_hash(fqn);
        const bool undeclared = sub_qos.posture == attach_posture::strict && subscriber_type_id && !m_endpoint.registry().producer_type_id(hash);
        if(auto refusal = type_refusal(type_id_mismatch(hash, subscriber_type_id), undeclared))
        {
            m_endpoint.send_control(p.channel, wire::msg_type::subscribe_response, wire::encode_subscribe_response({.topic_hash = hash, .status = *refusal}));
            return false;
        }
        const topic_qos offered = m_endpoint.registry().qos_for(hash);
        const bool offers_sid   = m_endpoint.registry().offers_source_identity(hash);
        const auto rxo          = io::rxo_check(offered, offers_sid, m_global_default, detail::channel_frame_ceiling(p.channel), sub_qos);
        if(rxo.verdict == io::rxo_verdict::incompatible_qos || rxo.verdict == io::rxo_verdict::source_identity_incompatible)
        {
            auto resp = wire::encode_subscribe_response({.topic_hash = hash, .status = status_of(rxo.verdict)});
            m_endpoint.send_control(p.channel, wire::msg_type::subscribe_response, resp);
            m_events.emit_qos_change(qos_edge::refused, hash, sub_qos, rxo.verdict, subscriber_type_id);
            return false;
        }
        if(m_endpoint.registry().has_subscriber(hash, p.channel))
        {
            m_endpoint.send_control(p.channel, wire::msg_type::subscribe_response, accepted_response(hash, rxo, m_egress.offer(p.node_name, fqn)));
            return true;
        }
        if(!m_endpoint.admit_gate(p.node_name, fqn))
            return false;
        m_endpoint.registry().add_subscriber(hash, fqn, p.channel, p.node_name, sub_qos, subscriber_type_id);
        m_events.emit_qos_change(rxo.verdict == io::rxo_verdict::degraded ? qos_edge::degraded : qos_edge::accepted, hash, sub_qos, rxo.verdict, subscriber_type_id);
        // The up-edge mints and stamps the ring before the response can tell the subscriber it exists.
        m_events.emit_demand_transition(p.node_name, fqn, demand_transition::up, demand_role::publisher);
        m_endpoint.send_control(p.channel, wire::msg_type::subscribe_response, accepted_response(hash, rxo, m_egress.offer(p.node_name, fqn)));
        m_latch.replay_if_latched(p, hash);
        return true;
    }

    // The publisher's half of a clean unsubscribe: the peer's fan-out entry and its lane leave with its demand.
    bool detach_for_fanout(const peer &p, std::string_view fqn)
    {
        if(fqn.empty() || !m_endpoint.release_gate(p.node_name, fqn))
            return false;
        m_endpoint.registry().remove_subscriber(wire::fqn_topic_hash(fqn), p.channel);
        m_events.emit_demand_transition(p.node_name, fqn, demand_transition::down, demand_role::publisher);
        return true;
    }

private:
    endpoint_type &m_endpoint;
    std::size_t m_global_default;
    subscription_events &m_events;
    topic_egress<Policy> &m_egress;
    latch_history<Policy> &m_latch;

    bool type_id_mismatch(std::uint64_t hash, std::optional<std::uint64_t> subscriber_type_id) const
    {
        const auto producer_type_id = m_endpoint.registry().producer_type_id(hash);
        if(!producer_type_id || !subscriber_type_id)
            return false;
        return *producer_type_id != *subscriber_type_id;
    }
};

}

#endif
