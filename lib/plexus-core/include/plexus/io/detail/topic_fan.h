#ifndef HPP_GUARD_PLEXUS_IO_DETAIL_TOPIC_FAN_H
#define HPP_GUARD_PLEXUS_IO_DETAIL_TOPIC_FAN_H

#include "plexus/io/detail/drop_event.h"
#include "plexus/io/detail/topic_egress.h"
#include "plexus/io/detail/priority_band_queue.h"
#include "plexus/io/detail/subscriber_dispatch.h"
#include "plexus/io/detail/egress_channel_traits.h"

#include "plexus/io/locality.h"
#include "plexus/io/message_info.h"
#include "plexus/io/object_carrier.h"
#include "plexus/io/observation_events.h"
#include "plexus/io/subscription_endpoint.h"

#include "plexus/topic_qos.h"
#include "plexus/wire_bytes.h"

#include "plexus/detail/compat.h"

#include <cstddef>
#include <cstdint>
#include <utility>
#include <string_view>
#include <unordered_map>

namespace plexus::io::detail {

template<typename Policy>
class topic_fan
{
    using channel_type  = typename Policy::byte_channel_type;
    using endpoint_type = subscription_endpoint<channel_type>;

public:
    topic_fan(endpoint_type &endpoint, topic_egress<Policy> &egress)
            : m_endpoint(endpoint)
            , m_egress(egress)
            , m_self_route_channels()
            , m_on_delivered_cb()
    {
    }

    topic_fan(const topic_fan &)            = delete;
    topic_fan &operator=(const topic_fan &) = delete;

    template<typename Subscribers>
    void fan_published(const Subscribers &subs, std::uint64_t hash, std::string_view fqn, const topic_qos &qos, const wire_bytes<> &framed, const message_view &bare,
                       const message_info &pub_info)
    {
        const std::size_t band = detail::band_of(qos.priority);
        lane_write<channel_type> once{m_egress.lane(fqn), pub_info.publication_sequence, false, drop_cause::none};
        for(subscriber_walk walk(subs); const auto at = walk.next();)
        {
            if(!any_set(qos.reach, at->tier))
                continue;
            const drop_cause cause = m_egress.enqueue_routed(once, at->sub, fqn, band, qos.congestion, framed);
            if(cause != drop_cause::none)
                m_egress.shed(hash, band, cause, at->tier);
            emit_delivered(hash, fqn, pub_info, bare);
        }
    }

    // framed is encoded on the first subscriber that needs bytes; encode_once fills it.
    template<typename Subscribers, typename EncodeOnce>
    void fan_object(const Subscribers &subs, std::uint64_t hash, std::string_view fqn, const topic_qos &qos, const object_carrier &carrier, const wire_bytes<> &framed,
                    const message_view &bare, const message_info &obj_info, EncodeOnce &encode_once)
    {
        const std::size_t band = detail::band_of(qos.priority);
        lane_write<channel_type> once{m_egress.lane(fqn), carrier.sequence, false, drop_cause::none};
        for(subscriber_walk walk(subs); const auto at = walk.next();)
        {
            if(!any_set(qos.reach, at->tier))
                continue;
            if(!sent_as_object(at->sub, carrier))
            {
                encode_once();
                const drop_cause cause = m_egress.enqueue_routed(once, at->sub, fqn, band, qos.congestion, framed);
                if(cause != drop_cause::none)
                    m_egress.shed(hash, band, cause, at->tier);
            }
            emit_delivered(hash, fqn, obj_info, bare);
        }
    }

    // The interest-scoped forwarding-send: fan a relay's pre-built outbound forwarded envelope to the
    // topic's actual subscribers, excluding the arrival session AND any same-node self-route (both loop
    // guards — a self-route would decode framed bytes as unidirectional), through the SAME per-destination
    // egress scheduler the publish path uses — one slow leg drops-with-count in its own band while an
    // unrelated destination drains unaffected (no head-of-line blocking). The envelope is built once on
    // the first eligible destination and addref-shared into every band (frame-once-fan-to-N); a build that
    // could not fit a slot (oversize) or found no free slot (exhaustion) drops-with-count per destination.
    template<typename BuildOnce>
    void fan_forwarded_buffer(std::uint64_t hash, const void *arrival, BuildOnce &&build_once)
    {
        const auto *topic = m_endpoint.registry().entry_for(hash);
        if(topic == nullptr || topic->subscribers.empty())
            return;
        const topic_qos qos    = topic->qos;
        const std::size_t band = detail::band_of(qos.priority);
        for(subscriber_walk walk(topic->subscribers); const auto at = walk.next();)
        {
            const void *ch = static_cast<const void *>(&at->sub.channel.get());
            if(ch == arrival || m_self_route_channels.contains(ch) || !any_set(qos.reach, at->tier))
                continue;
            const auto &built = build_once();
            // Oversize or pool exhaustion: count the affected destination and enqueue nothing.
            if(built.bytes.empty())
            {
                if(built.cause != detail::drop_cause::none)
                    m_egress.shed(hash, band, built.cause, at->tier);
                continue;
            }
            // Splice-time envelope gate: a frame past the outbound leg's ceiling drops-with-count here
            // rather than being sent and tearing the narrow session down (unprobed channel = unlimited).
            if(built.bytes.size() > detail::channel_frame_ceiling(at->sub.channel.get()))
            {
                m_egress.shed(hash, band, detail::drop_cause::splice_oversize, at->tier);
                continue;
            }
            const detail::drop_cause cause = m_egress.enqueue(at->sub.channel.get(), band, qos.congestion, built.bytes);
            if(cause != detail::drop_cause::none)
                m_egress.shed(hash, band, cause, at->tier);
        }
    }

    // True iff a subscriber for the topic exists whose channel is NEITHER the arrival session NOR a local
    // self-route: the non-local-demand gate the pub/sub origination fires on. A self-route is excluded by
    // the channel pointer recorded at attach_local time, so a purely-locally-demanded topic never
    // originates a 0x0F envelope onto its own self-channel (which decodes framed bytes as unidirectional).
    bool has_remote_demand(std::uint64_t hash, const void *arrival) const
    {
        const auto *topic = m_endpoint.registry().entry_for(hash);
        if(topic == nullptr)
            return false;
        for(const auto &sub : topic->subscribers)
        {
            const void *ch = static_cast<const void *>(&sub.channel.get());
            if(ch != arrival && !m_self_route_channels.contains(ch))
                return true;
        }
        return false;
    }

    // Record the self-route by its channel POINTER (a proven registration, not the spoofable
    // self_name tag) so the origination gate never wraps a 0x0F onto a same-node self-channel.
    void attach_self_route(channel_type &channel)
    {
        ++m_self_route_channels[static_cast<const void *>(&channel)];
    }

    void detach_self_route(channel_type &channel)
    {
        auto it = m_self_route_channels.find(static_cast<const void *>(&channel));
        if(it != m_self_route_channels.end() && --it->second == 0)
            m_self_route_channels.erase(it);
    }

    void forget_self_route(channel_type &channel)
    {
        m_self_route_channels.erase(static_cast<const void *>(&channel));
    }

    void on_delivered(plexus::detail::move_only_function<void(std::uint64_t, std::string_view, const message_info &, const message_view &)> hook)
    {
        m_on_delivered_cb = std::move(hook);
    }

private:
    endpoint_type &m_endpoint;
    topic_egress<Policy> &m_egress;
    // Self-route channel pointers recorded at attach_local, refcounted per fqn: the origination gate
    // excludes them from non-local demand so a same-node self-route never receives a forwarded envelope.
    std::unordered_map<const void *, std::size_t> m_self_route_channels;
    plexus::detail::move_only_function<void(std::uint64_t, std::string_view, const message_info &, const message_view &)> m_on_delivered_cb;

    void emit_delivered(std::uint64_t hash, std::string_view fqn, const message_info &info, const message_view &view)
    {
        if(m_on_delivered_cb)
            m_on_delivered_cb(hash, fqn, info, view);
    }
};

}

#endif
