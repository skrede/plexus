#ifndef HPP_GUARD_PLEXUS_IO_DETAIL_LATCH_HISTORY_H
#define HPP_GUARD_PLEXUS_IO_DETAIL_LATCH_HISTORY_H

#include "plexus/io/detail/history_ring.h"

#include "plexus/io/history_limits.h"
#include "plexus/io/subscriber_qos.h"
#include "plexus/io/subscription_endpoint.h"

#include "plexus/topic_qos.h"
#include "plexus/wire_bytes.h"

#include <span>
#include <cstddef>
#include <cstdint>
#include <utility>
#include <algorithm>
#include <unordered_map>

namespace plexus::io::detail {

template<typename Send>
void replay_window(Send &send, const detail::history_ring &ring, std::size_t limit)
{
    const std::size_t count = ring.count();
    for(std::size_t i = count - limit; i < count; ++i)
        send(ring.oldest_to_newest(i));
}

template<typename Send>
void replay_durable(Send &send, const detail::history_ring &ring, const subscriber_qos &sub)
{
    switch(sub.durability_mode)
    {
        case durability::none:
            return;
        case durability::latest:
            send(ring.newest());
            return;
        case durability::all:
            {
                auto count = ring.count();
                auto limit = sub.replay_depth ? std::min<std::size_t>(count, sub.replay_depth) : count;
                replay_window(send, ring, limit);
            }
    }
}

template<typename Policy>
class latch_history
{
    using channel_type  = typename Policy::byte_channel_type;
    using endpoint_type = subscription_endpoint<channel_type>;
    using peer          = typename endpoint_type::peer;

public:
    explicit latch_history(endpoint_type &endpoint)
            : m_endpoint(endpoint)
            , m_retained()
    {
    }

    latch_history(const latch_history &)            = delete;
    latch_history &operator=(const latch_history &) = delete;

    void retain_if_latched(std::uint64_t hash, const topic_qos &qos, const wire_bytes<> &framed)
    {
        if(!qos.latch)
            return;

        auto &ring = m_retained[hash];
        ring.resize_to(std::clamp<std::size_t>(qos.depth, 1, k_history_depth_cap));
        ring.push(static_cast<std::span<const std::byte>>(framed));
    }

    // The replay the subscriber registered on channel asked for, handed to send.
    template<typename Send>
    void replay_latched(std::uint64_t hash, const channel_type &channel, Send &&send)
    {
        if(!m_endpoint.registry().qos_for(hash).latch)
            return;

        auto it = m_retained.find(hash);
        if(it == m_retained.end() || it->second.empty())
            return;

        replay_durable(send, it->second, m_endpoint.registry().qos_for_subscriber(hash, channel));
    }

    void replay_if_latched(const peer &p, std::uint64_t hash)
    {
        replay_latched(hash, p.channel, [&p](std::span<const std::byte> frame) { p.channel.send(frame); });
    }

    void fetch_latched(const peer &p, std::uint64_t topic_hash, std::uint32_t max_samples)
    {
        auto it = m_retained.find(topic_hash);
        if(it == m_retained.end() || it->second.empty())
            return;

        const auto limit = std::min<std::size_t>({static_cast<std::size_t>(max_samples), it->second.count(), k_fetch_cap});
        auto send        = [&p](std::span<const std::byte> frame) { p.channel.send(frame); };
        detail::replay_window(send, it->second, limit);
    }

private:
    endpoint_type &m_endpoint;
    std::unordered_map<std::uint64_t, detail::history_ring> m_retained;
};

}

#endif
