#ifndef HPP_GUARD_PLEXUS_IO_DETAIL_DEMAND_BOOK_H
#define HPP_GUARD_PLEXUS_IO_DETAIL_DEMAND_BOOK_H

#include "plexus/io/detail/engine_internal.h"
#include "plexus/io/detail/subscription_events.h"

#include "plexus/io/qos_rxo.h"
#include "plexus/io/subscriber_qos.h"
#include "plexus/io/demand_transition.h"
#include "plexus/io/remembered_demand.h"
#include "plexus/io/observation_events.h"
#include "plexus/io/subscribe_qos_wire.h"
#include "plexus/io/subscription_endpoint.h"

#include "plexus/wire/frame.h"
#include "plexus/wire/subscribe.h"
#include "plexus/wire/topic_hash.h"
#include "plexus/wire/topic_declaration.h"

#include <string>
#include <vector>
#include <cstdint>
#include <optional>
#include <string_view>
#include <unordered_map>

namespace plexus::io::detail {

// A named type is declared; an id with no name is a type declared without one; neither is no
// assertion at all. The wire's three states and the subscribe flag both read this one rule.
inline wire::type_state state_of(std::optional<std::uint64_t> type_id, std::string_view type_name)
{
    if(!type_name.empty())
        return wire::type_state::declared;
    return type_id ? wire::type_state::declared_empty : wire::type_state::undeclared;
}

template<typename Policy>
class demand_book
{
    using channel_type  = typename Policy::byte_channel_type;
    using endpoint_type = subscription_endpoint<channel_type>;
    using peer          = typename endpoint_type::peer;

public:
    demand_book(endpoint_type &endpoint, subscription_events &events)
            : m_endpoint(endpoint)
            , m_events(events)
            , m_empty()
            , m_remote_topics()
    {
    }

    demand_book(const demand_book &)            = delete;
    demand_book &operator=(const demand_book &) = delete;

    bool attach(const peer &p, std::string_view fqn, const subscriber_qos &qos, std::optional<std::uint64_t> type_id, std::string_view type_name)
    {
        if(!m_endpoint.subscribe_gate(p.node_name, fqn))
            return false;
        auto hash = wire::fqn_topic_hash(fqn);
        m_endpoint.registry().note_topic(hash, fqn);
        record(p.node_name, fqn, qos, type_id, type_name);
        m_events.emit_demand_transition(p.node_name, fqn, demand_transition::up, demand_role::subscriber);
        send_subscribe_request(p.channel, fqn, hash, type_id, qos, type_name);
        m_events.emit_qos_change(qos_edge::accepted, hash, qos, rxo_verdict::compatible, type_id);
        return true;
    }

    bool detach(const peer &p, std::string_view fqn)
    {
        if(!m_endpoint.unsubscribe_gate(p.node_name, fqn))
            return false;

        auto hash = wire::fqn_topic_hash(fqn);
        forget(p.node_name, fqn);

        auto req = wire::encode_unsubscribe_request({.topic_hash = hash});
        m_endpoint.send_control(p.channel, wire::msg_type::unsubscribe, req);
        m_events.emit_qos_change(qos_edge::unsubscribed, hash, subscriber_qos{}, rxo_verdict::compatible, std::nullopt);
        m_events.emit_demand_transition(p.node_name, fqn, demand_transition::down, demand_role::subscriber);
        return true;
    }

    void send_subscribe(detail::engine_internal_t, channel_type &channel, std::string_view fqn, std::uint64_t hash, std::optional<std::uint64_t> type_id, const subscriber_qos &qos,
                        std::string_view type_name)
    {
        send_subscribe_request(channel, fqn, hash, type_id, qos, type_name);
    }

    void record(const std::string &node_name, std::string_view fqn, const subscriber_qos &qos = subscriber_qos{}, std::optional<std::uint64_t> type_id = std::nullopt,
                std::string_view type_name = {})
    {
        auto &topics = m_remote_topics[node_name];
        // Idempotent: the first stored qos and type win over a repeated attach.
        for(const auto &existing : topics)
            if(existing.fqn == fqn)
                return;
        topics.emplace_back(remembered_demand{std::string{fqn}, qos, type_id, std::string{type_name}});
    }

    void forget(const std::string &node_name, std::string_view fqn)
    {
        auto it = m_remote_topics.find(node_name);
        if(it == m_remote_topics.end())
            return;
        std::erase_if(it->second, [&](const remembered_demand &d) { return d.fqn == fqn; });
        if(it->second.empty())
            m_remote_topics.erase(it);
    }

    void forget_everywhere(std::string_view fqn)
    {
        for(auto it = m_remote_topics.begin(); it != m_remote_topics.end();)
        {
            std::erase_if(it->second, [&](const remembered_demand &d) { return d.fqn == fqn; });
            if(it->second.empty())
                it = m_remote_topics.erase(it);
            else
                ++it;
        }
    }

    const std::vector<remembered_demand> &remembered_topics(const std::string &node_name) const
    {
        auto it = m_remote_topics.find(node_name);
        return it == m_remote_topics.end() ? m_empty : it->second;
    }

private:
    endpoint_type &m_endpoint;
    subscription_events &m_events;
    std::vector<remembered_demand> m_empty;
    std::unordered_map<std::string, std::vector<remembered_demand>> m_remote_topics;

    void send_subscribe_request(channel_type &channel, std::string_view fqn, std::uint64_t hash, std::optional<std::uint64_t> type_id, const subscriber_qos &sub_qos,
                                std::string_view type_name)
    {
        wire::subscribe_request req{.fqn           = std::string{fqn},
                                    .type_name     = std::string{type_name},
                                    .type_declared = state_of(type_id, type_name) != wire::type_state::undeclared,
                                    .topic_hash    = hash,
                                    .type_hash     = type_id.value_or(0), // 0 = undeclared
                                    .source        = wire::endpoint_source_type::publisher};

        if(!(sub_qos == subscriber_qos{}))
        {
            req.has_qos = true;
            req.qos     = to_wire_region(sub_qos);
        }
        m_endpoint.send_subscribe(channel, req);
    }
};

}

#endif
