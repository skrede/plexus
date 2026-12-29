#ifndef HPP_GUARD_PLEXUS_IO_DETAIL_SUBSCRIBE_RETRY_H
#define HPP_GUARD_PLEXUS_IO_DETAIL_SUBSCRIBE_RETRY_H

#include "plexus/io/detail/engine_internal.h"

#include "plexus/io/peer_context.h"
#include "plexus/io/message_forwarder.h"
#include "plexus/io/remembered_demand.h"
#include "plexus/io/subscribe_retry_options.h"

#include "plexus/wire/topic_hash.h"

#include <chrono>
#include <vector>
#include <cstddef>
#include <cstdint>
#include <utility>
#include <optional>
#include <algorithm>

namespace plexus::io::detail {

struct unacked_subscribe
{
    std::uint8_t attempts;
    std::uint64_t topic_hash;
};

template<typename Policy>
class subscribe_retry
{
    using channel_type = typename Policy::byte_channel_type;

public:
    subscribe_retry(message_forwarder<Policy> &messages, peer_context<Policy> &ctx, channel_type &channel)
            : m_channel(channel)
            , m_ctx(ctx)
            , m_messages(messages)
            , m_unacked()
            , m_config()
    {
    }

    subscribe_retry(const subscribe_retry &)            = delete;
    subscribe_retry &operator=(const subscribe_retry &) = delete;

    void configure(const subscribe_retry_options &cfg)
    {
        m_config = cfg;
    }

    bool retries() const noexcept
    {
        return m_config && m_config->max_attempts > 0;
    }

    bool waiting() const noexcept
    {
        return !m_unacked.empty();
    }

    bool track(std::uint64_t topic_hash)
    {
        if(!retries())
            return false;
        m_unacked.push_back({.attempts = 0, .topic_hash = topic_hash});
        return true;
    }

    bool take(std::uint64_t topic_hash)
    {
        const auto it = std::ranges::find(m_unacked, topic_hash, &unacked_subscribe::topic_hash);
        if(it == m_unacked.end())
            return false;
        m_unacked.erase(it);
        return true;
    }

    void reset() noexcept
    {
        m_unacked.clear();
    }

    bool demanded(std::uint64_t topic_hash) const
    {
        return demand_for(topic_hash) != nullptr;
    }

    // The topics re-send together, so one wait serves them all: the one for the topic that has re-sent least.
    std::chrono::milliseconds next_wait() const
    {
        const std::uint8_t fewest      = std::ranges::min(m_unacked, {}, &unacked_subscribe::attempts).attempts;
        std::chrono::milliseconds wait = m_config->first_interval;
        for(std::uint8_t k = 0; k < fewest && wait < m_config->max_interval; ++k)
            wait *= 2;
        return std::min(wait, m_config->max_interval);
    }

    // Settling runs user callbacks, which may subscribe again or tear the session down, so the settled entries are
    // handed out as a copy and the kept ones re-sent first. A re-send that fails may end the session, which clears the
    // kept entries.
    std::vector<unacked_subscribe> take_due()
    {
        std::vector<unacked_subscribe> kept;
        std::vector<unacked_subscribe> settled;
        for(const auto &u : m_unacked)
            (is_settled(u) ? settled : kept).push_back(u);
        m_unacked = std::move(kept);
        for(auto &u : m_unacked)
            ++u.attempts;
        for(std::size_t i = 0; i < m_unacked.size(); ++i)
            resend(m_unacked[i].topic_hash);
        return settled;
    }

private:
    channel_type &m_channel;
    peer_context<Policy> &m_ctx;
    message_forwarder<Policy> &m_messages;
    std::vector<unacked_subscribe> m_unacked;
    std::optional<subscribe_retry_options> m_config;

    const remembered_demand *demand_for(std::uint64_t topic_hash) const
    {
        for(const auto &d : m_messages.demand().remembered_topics(m_ctx.node_name))
            if(wire::fqn_topic_hash(d.fqn) == topic_hash)
                return &d;
        return nullptr;
    }

    bool is_settled(const unacked_subscribe &entry) const
    {
        return entry.attempts >= m_config->max_attempts || demand_for(entry.topic_hash) == nullptr;
    }

    // The re-send bypasses attach(): its subscribe gate holds demand as a set, so a second attach emits nothing.
    void resend(std::uint64_t topic_hash)
    {
        if(const remembered_demand *d = demand_for(topic_hash))
            m_messages.demand().send_subscribe(engine_internal_t{}, m_channel, d->fqn, topic_hash, d->type_id, d->qos, d->type_name);
    }
};

}

#endif
