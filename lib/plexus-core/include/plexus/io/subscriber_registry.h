#ifndef HPP_GUARD_PLEXUS_IO_SUBSCRIBER_REGISTRY_H
#define HPP_GUARD_PLEXUS_IO_SUBSCRIBER_REGISTRY_H

#include "plexus/io/locality.h"
#include "plexus/io/subscriber_qos.h"

#include "plexus/topic_qos.h"

#include "plexus/io/detail/drop_event.h"
#include "plexus/io/detail/priority_band_queue.h"
#include "plexus/io/detail/subscriber_dispatch.h"

#include <string>
#include <cstdint>
#include <utility>
#include <optional>
#include <algorithm>
#include <string_view>
#include <unordered_map>

namespace plexus::io {

// Subscribers are the peers subscribed to this node's topics plus same-node self-routes; this node's own subscriptions
// add only the topic record. Every structure grows at attach, and the fan-out loop only reads.
template<typename Channel>
class subscriber_registry
{
public:
    using subscriber         = detail::registry_subscriber<Channel>;
    using band_drop_counters = detail::band_drop_counters;
    using topic_entry        = detail::registry_topic_entry<Channel>;

    subscriber_registry()
            : m_last_fqn_hash(0)
            , m_last_fqn(nullptr)
            // Starts at 1 so 0 stays free as the unminted value; a gid is unique as node_id ‖ counter.
            , m_next_endpoint_counter(1)
    {
    }

    void note_topic(std::uint64_t topic_hash, std::string_view fqn)
    {
        auto &entry = m_topics[topic_hash];
        if(entry.fqn.empty())
            entry.fqn = std::string{fqn};
    }

    void add_subscriber(std::uint64_t topic_hash, std::string_view fqn, Channel &channel, std::string_view node_name, const subscriber_qos &qos = subscriber_qos{},
                        std::optional<std::uint64_t> type_id = std::nullopt)
    {
        detail::add_topic_subscriber(m_topics, topic_hash, fqn, channel, node_name, qos, type_id);
    }

    // An unknown pair reads as the default QoS, not as a refusal.
    subscriber_qos qos_for_subscriber(std::uint64_t topic_hash, const Channel &channel) const
    {
        auto it = m_topics.find(topic_hash);
        if(it == m_topics.end())
            return subscriber_qos{};
        for(const auto &sub : it->second.subscribers)
            if(&sub.channel.get() == &channel)
                return sub.sub_qos;
        return subscriber_qos{};
    }

    bool has_subscriber(std::uint64_t topic_hash, const Channel &channel) const
    {
        auto it = m_topics.find(topic_hash);
        return it != m_topics.end() && std::ranges::any_of(it->second.subscribers, [&channel](const subscriber &sub) { return &sub.channel.get() == &channel; });
    }

    // Runs before any subscriber attaches; a later add_subscriber keeps this qos and only fills an empty fqn. The
    // producer type id is the subscribe-time match authority.
    void declare(std::uint64_t topic_hash, std::string_view fqn, topic_qos qos, std::optional<std::uint64_t> producer_type_id = std::nullopt, bool emit_source_identity = false,
                 std::string_view producer_type_name = {}, std::uint64_t schema_hint = 0)
    {
        auto &entry = m_topics[topic_hash];
        if(entry.fqn.empty())
            entry.fqn = std::string{fqn};
        entry.qos                  = qos;
        entry.producer_type_id     = producer_type_id;
        entry.producer_type_name   = producer_type_name;
        entry.producer_schema_hint = schema_hint;
        entry.emit_source_identity = emit_source_identity;
        // Mint the endpoint counter once; a re-declare keeps it so the endpoint's gid is stable.
        if(emit_source_identity && !entry.endpoint_counter)
            entry.endpoint_counter = m_next_endpoint_counter++;
    }

    topic_qos qos_for(std::uint64_t topic_hash) const
    {
        auto it = m_topics.find(topic_hash);
        return it == m_topics.end() ? topic_qos{} : it->second.qos;
    }

    // std::nullopt (no declared type) is distinct from a zero type id and never refuses a subscriber.
    std::optional<std::uint64_t> producer_type_id(std::uint64_t topic_hash) const
    {
        auto it = m_topics.find(topic_hash);
        return it == m_topics.end() ? std::nullopt : it->second.producer_type_id;
    }

    // The offered half of the requested-versus-offered source-identity match.
    bool offers_source_identity(std::uint64_t topic_hash) const
    {
        auto it = m_topics.find(topic_hash);
        return it != m_topics.end() && it->second.emit_source_identity;
    }

    void remove_subscriber(std::uint64_t topic_hash, const Channel &channel)
    {
        detail::remove_topic_subscriber(m_topics, topic_hash, channel);
    }

    void remove_peer(const Channel &channel)
    {
        detail::remove_peer_subscribers(m_topics, channel);
    }

    // One lookup for the hot publish verbs, which would pay three to four hash finds per publish through the
    // per-field accessors.
    const topic_entry *entry_for(std::uint64_t topic_hash) const
    {
        auto it = m_topics.find(topic_hash);
        return it == m_topics.end() ? nullptr : &it->second;
    }

    // True for an unknown topic: stamping is the safe default.
    bool any_subscriber_wants_info(std::uint64_t topic_hash) const
    {
        auto it = m_topics.find(topic_hash);
        return it == m_topics.end() ? true : it->second.any_subscriber_wants_info;
    }

    // Find-only: minting an empty-fqn entry here would let fqn_for memoize an empty name, conflating unknown with
    // known-unnamed.
    void record_drop(std::uint64_t topic_hash, std::size_t band, detail::drop_cause cause)
    {
        if(cause == detail::drop_cause::none || band >= detail::k_egress_bands)
            return;
        auto it = m_topics.find(topic_hash);
        if(it == m_topics.end())
            return;
        detail::bump_band_drop(it->second.drops[band], cause);
    }

    std::size_t dropped(std::uint64_t topic_hash, std::size_t band, detail::drop_cause cause) const
    {
        auto it = m_topics.find(topic_hash);
        if(it == m_topics.end() || band >= detail::k_egress_bands)
            return 0;
        return detail::read_band_drop(it->second.drops[band], cause);
    }

    // The memoized pointer is safe only because m_topics entries are never erased and the node-based map keeps value
    // addresses stable; an erase added anywhere would have to reset the memo.
    std::string_view fqn_for(std::uint64_t topic_hash) const
    {
        if(m_last_fqn != nullptr && topic_hash == m_last_fqn_hash)
            return *m_last_fqn;
        auto it = m_topics.find(topic_hash);
        if(it == m_topics.end())
            return {};
        m_last_fqn_hash = topic_hash;
        m_last_fqn      = &it->second.fqn;
        return *m_last_fqn;
    }

private:
    std::unordered_map<std::uint64_t, topic_entry> m_topics;
    mutable std::uint64_t m_last_fqn_hash;
    mutable const std::string *m_last_fqn;
    std::uint64_t m_next_endpoint_counter;
};

}

#endif
