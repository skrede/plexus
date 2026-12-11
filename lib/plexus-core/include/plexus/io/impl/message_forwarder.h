#ifndef HPP_GUARD_PLEXUS_IO_IMPL_MESSAGE_FORWARDER_H
#define HPP_GUARD_PLEXUS_IO_IMPL_MESSAGE_FORWARDER_H

#include "plexus/wire/topic_hash.h"

#include <span>
#include <cstddef>
#include <cstdint>
#include <utility>
#include <optional>
#include <string_view>

namespace plexus::io {

template<typename Policy>
    requires plexus::Policy<Policy>
message_forwarder<Policy>::message_forwarder(log::logger &logger, std::size_t global_default)
        : m_intake()
        , m_events()
        , m_demand(m_endpoint, m_events)
        , m_latch(m_endpoint)
        , m_egress(m_endpoint)
        , m_fan(m_endpoint, m_egress)
        , m_delivery(logger, m_endpoint)
        , m_publisher(m_endpoint, m_fan, m_latch)
        , m_admission(m_endpoint, m_events, m_egress, m_latch, global_default)
        , m_local_declarations()
        , m_hooks()
{
}

template<typename Policy>
    requires plexus::Policy<Policy>
void message_forwarder<Policy>::attach_local(std::string_view fqn, channel_type &channel, std::string_view self_name, const subscriber_qos &qos, std::optional<std::uint64_t> type_id)
{
    attach_local(fqn, channel, self_name, qos, type_id, [&channel](std::span<const std::byte> frame) { channel.send(frame); });
}

template<typename Policy>
    requires plexus::Policy<Policy>
template<typename Replay>
void message_forwarder<Policy>::attach_local(std::string_view fqn, channel_type &channel, std::string_view self_name, const subscriber_qos &qos, std::optional<std::uint64_t> type_id,
                                             Replay &&replay)
{
    const auto hash = wire::fqn_topic_hash(fqn);
    m_endpoint.registry().add_subscriber(hash, fqn, channel, self_name, qos, type_id);
    m_fan.attach_self_route(channel);
    m_latch.replay_latched(hash, channel, std::forward<Replay>(replay));
}

template<typename Policy>
    requires plexus::Policy<Policy>
void message_forwarder<Policy>::detach_local(std::string_view fqn, channel_type &channel)
{
    m_endpoint.registry().remove_subscriber(wire::fqn_topic_hash(fqn), channel);
    m_fan.detach_self_route(channel);
}

template<typename Policy>
    requires plexus::Policy<Policy>
void message_forwarder<Policy>::declare(std::string_view fqn, topic_qos qos, std::optional<std::uint64_t> producer_type_id, bool emit_source_identity,
                                        std::string_view producer_type_name, std::uint64_t schema_hint)
{
    const auto hash = wire::fqn_topic_hash(fqn);
    m_endpoint.registry().declare(hash, fqn, qos, producer_type_id, emit_source_identity, producer_type_name, schema_hint);
    m_hooks.announce_declaration(m_local_declarations.remember(fqn, hash, producer_type_id, producer_type_name));
}

template<typename Policy>
    requires plexus::Policy<Policy>
void message_forwarder<Policy>::latch(std::string_view fqn)
{
    declare(fqn, topic_qos{.latch = true, .depth = 1});
}

template<typename Policy>
    requires plexus::Policy<Policy>
void message_forwarder<Policy>::detach_all(const peer &p)
{
    m_endpoint.remove_peer(p);
    m_egress.remove(p.channel);
}

template<typename Policy>
    requires plexus::Policy<Policy>
void message_forwarder<Policy>::forget_channel(channel_type &channel)
{
    m_endpoint.registry().remove_peer(channel);
    m_fan.forget_self_route(channel);
    m_egress.remove(channel);
}

}

#endif
