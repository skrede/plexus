#ifndef HPP_GUARD_PLEXUS_IO_DETAIL_TOPIC_DELIVERY_H
#define HPP_GUARD_PLEXUS_IO_DETAIL_TOPIC_DELIVERY_H

#include "plexus/io/detail/demand_table.h"

#include "plexus/io/message_info.h"
#include "plexus/io/subscription_endpoint.h"

#include "plexus/node_id.h"
#include "plexus/publisher_gid.h"

#include "plexus/detail/compat.h"

#include "plexus/log/logger.h"

#include "plexus/wire/data_frame.h"

#include <span>
#include <cstddef>
#include <cstdint>
#include <utility>
#include <optional>
#include <string_view>

namespace plexus::io::detail {

enum class deliver_verdict : std::uint8_t
{
    decoded,
    undecodable,
    unsolicited,
    duplicate,
};

enum class sequence_gating : std::uint8_t
{
    ungated,
    gated,
};

struct deliver_outcome
{
    deliver_verdict verdict;
    std::uint64_t topic_hash;
};

// With demand_from set, data for a topic that peer was never asked for is refused before it is stamped or delivered, and
// a gated frame is refused when that peer's sequence gate for the topic has already admitted its sequence.
template<typename Endpoint>
deliver_verdict demand_verdict(Endpoint &endpoint, std::optional<std::string_view> demand_from, sequence_gating gating, std::string_view fqn, std::uint64_t sequence)
{
    if(!demand_from)
        return deliver_verdict::decoded;
    sequence_gate *gate = endpoint.demand_gate(*demand_from, fqn);
    if(!gate)
        return deliver_verdict::unsolicited;
    if(gating == sequence_gating::gated && !gate->admit(sequence))
        return deliver_verdict::duplicate;
    return deliver_verdict::decoded;
}

template<typename Policy>
class topic_delivery
{
    using channel_type  = typename Policy::byte_channel_type;
    using endpoint_type = subscription_endpoint<channel_type>;

public:
    topic_delivery(log::logger &logger, endpoint_type &endpoint)
            : m_logger(logger)
            , m_endpoint(endpoint)
            , m_on_data_stamp_cb()
    {
    }

    topic_delivery(const topic_delivery &)            = delete;
    topic_delivery &operator=(const topic_delivery &) = delete;

    template<typename OnMessage>
    deliver_outcome deliver_checked(std::optional<std::string_view> demand_from, sequence_gating gating, std::span<const std::byte> inner, message_info info,
                                    const node_id &source_node_id, bool has_source_identity, OnMessage &&on_message)
    {
        auto decoded = wire::decode_unidirectional(inner, has_source_identity);
        if(!decoded)
            return {deliver_verdict::undecodable, 0};
        const std::uint64_t hash = decoded->header.topic_hash;
        auto fqn                 = m_endpoint.registry().fqn_for(hash);
        if(fqn.empty())
        {
            drop("plexus: forwarder topic_unknown_for_data");
            return {deliver_verdict::decoded, hash};
        }
        if(const deliver_verdict verdict = demand_verdict(m_endpoint, demand_from, gating, fqn, decoded->header.sequence); verdict != deliver_verdict::decoded)
            return {verdict, hash};
        info.publication_sequence = decoded->header.sequence;
        if(decoded->endpoint_counter)
            info.source_identity = publisher_gid{source_node_id, *decoded->endpoint_counter};

        stamp_received(source_node_id, hash);
        on_message(fqn, decoded->data, info);
        return {deliver_verdict::decoded, hash};
    }

    template<typename OnMessage>
    bool deliver(std::span<const std::byte> inner, const node_id &source_node_id, bool has_source_identity, OnMessage &&on_message)
    {
        const auto sink               = [&on_message](std::string_view fqn, std::span<const std::byte> data, const message_info &) { on_message(fqn, data); };
        const deliver_outcome outcome = deliver_checked(std::nullopt, sequence_gating::ungated, inner, message_info{}, source_node_id, has_source_identity, sink);
        return outcome.verdict != deliver_verdict::undecodable;
    }

    template<typename OnMessage>
    bool deliver(std::span<const std::byte> inner, message_info info, const node_id &source_node_id, bool has_source_identity, OnMessage &&on_message)
    {
        return deliver_checked(std::nullopt, sequence_gating::ungated, inner, info, source_node_id, has_source_identity, on_message).verdict != deliver_verdict::undecodable;
    }

    void set_on_data_stamp(plexus::detail::move_only_function<void(const node_id &, std::uint64_t)> hook)
    {
        m_on_data_stamp_cb = std::move(hook);
    }

private:
    log::logger &m_logger;
    endpoint_type &m_endpoint;
    plexus::detail::move_only_function<void(const node_id &, std::uint64_t)> m_on_data_stamp_cb;

    void drop(std::string_view message)
    {
        m_logger.warn(message);
    }

    void stamp_received(const node_id &source_node_id, std::uint64_t topic_hash)
    {
        if(m_on_data_stamp_cb)
            m_on_data_stamp_cb(source_node_id, topic_hash);
    }
};

}

#endif
