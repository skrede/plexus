#ifndef HPP_GUARD_PLEXUS_IO_DETAIL_TOPIC_EGRESS_H
#define HPP_GUARD_PLEXUS_IO_DETAIL_TOPIC_EGRESS_H

#include "plexus/io/detail/drop_event.h"
#include "plexus/io/detail/egress_scheduler.h"
#include "plexus/io/detail/forwarder_companion.h"
#include "plexus/io/detail/subscriber_dispatch.h"

#include "plexus/io/locality.h"
#include "plexus/io/congestion.h"
#include "plexus/io/object_carrier.h"
#include "plexus/io/companion_event.h"
#include "plexus/io/upgrade_channel.h"
#include "plexus/io/subscription_endpoint.h"

#include "plexus/wire_bytes.h"

#include "plexus/detail/compat.h"

#include "plexus/wire/topic_hash.h"

#include <cstddef>
#include <cstdint>
#include <utility>
#include <string_view>

namespace plexus::io::detail {

// Every subscriber routed to a topic's lane reads the one ring behind it, so a publish writes the lane at most once and
// each of those subscribers sheds that one write's drop.
template<typename Channel>
struct lane_write
{
    Channel *lane;
    std::uint64_t sequence;
    bool written;
    drop_cause cause;
};

// A process-tier subscriber of the carrier's own type takes the object by address; every other one takes framed bytes.
template<typename Channel>
bool sent_as_object(const registry_subscriber<Channel> &sub, const object_carrier &carrier)
{
    if constexpr(requires(Channel &c) { c.send_object(carrier); })
    {
        if(sub.tier != locality::process || !sub.type_id || *sub.type_id != carrier.type_tag)
            return false;
        sub.channel.get().send_object(carrier);
        return true;
    }
    else
        return false;
}

template<typename Policy>
class topic_egress
{
    using channel_type  = typename Policy::byte_channel_type;
    using endpoint_type = subscription_endpoint<channel_type>;
    using peer          = typename endpoint_type::peer;

public:
    explicit topic_egress(endpoint_type &endpoint)
            : m_endpoint(endpoint)
            , m_companion_hooks()
            , m_scheduler()
            , m_on_drop_cb()
            , m_companion_route_cb()
    {
    }

    topic_egress(const topic_egress &)            = delete;
    topic_egress &operator=(const topic_egress &) = delete;

    // Gate on the FRAMED size, not the bare payload: the ring slot carries framed bytes, so a bare-size gate would route a
    // frame-overflowing message to shared memory only and drop it.
    drop_cause enqueue_routed(lane_write<channel_type> &once, const registry_subscriber<channel_type> &sub, std::string_view fqn, std::size_t band, io::congestion congestion,
                              const wire_bytes<> &framed)
    {
        channel_type *route = m_companion_route_cb ? subscriber_route(sub, fqn, framed.size(), once.sequence) : &sub.channel.get();
        if(route == nullptr)
            return drop_cause::none;
        if(route != once.lane)
            return m_scheduler.enqueue(*route, band, congestion, framed);
        if(!once.written)
        {
            once.cause   = m_scheduler.enqueue(*route, band, congestion, framed);
            once.written = true;
        }
        return once.cause;
    }

    drop_cause enqueue(channel_type &channel, std::size_t band, io::congestion congestion, const wire_bytes<> &frame)
    {
        return m_scheduler.enqueue(channel, band, congestion, frame);
    }

    void shed(std::uint64_t hash, std::size_t band, drop_cause cause, locality tier)
    {
        m_endpoint.registry().record_drop(hash, band, cause);
        if(m_on_drop_cb)
            m_on_drop_cb(drop_event{.cause = cause, .transport = tier, .band = static_cast<std::uint8_t>(band), .topic_hash = hash});
    }

    channel_type *lane(std::string_view fqn)
    {
        return lane_channel(m_companion_hooks, fqn);
    }

    companion_event offer(std::string_view node_name, std::string_view fqn)
    {
        return offer_of(m_companion_hooks, node_name, fqn);
    }

    void remove(channel_type &channel)
    {
        m_scheduler.remove(channel);
    }

    void note_companion(const peer &p, std::uint64_t topic_hash, companion_event event, reader_claim reader = k_no_reader)
    {
        if(m_companion_hooks.event_cb)
            m_companion_hooks.event_cb(p.node_name, m_endpoint.registry().fqn_for(topic_hash), event, reader);
    }

    void note_switch(const peer &p, std::uint64_t topic_hash, std::uint64_t first_sequence)
    {
        const std::string_view fqn = m_endpoint.registry().fqn_for(topic_hash);
        m_endpoint.arm_sequence_gate(p.node_name, fqn, first_sequence);
        if(m_companion_hooks.switch_cb)
            m_companion_hooks.switch_cb(p.node_name, fqn, first_sequence);
    }

    void on_drop(plexus::detail::move_only_function<void(const drop_event &)> hook)
    {
        m_on_drop_cb = std::move(hook);
    }

    void on_companion(companion_hooks<channel_type> &&hooks)
    {
        m_companion_hooks = std::move(hooks);
    }

    void on_companion_route(plexus::detail::move_only_function<lane_route<channel_type>(std::string_view, std::string_view, std::size_t)> hook)
    {
        m_companion_route_cb = std::move(hook);
    }

private:
    endpoint_type &m_endpoint;
    companion_hooks<channel_type> m_companion_hooks;
    egress_scheduler<channel_type, Policy> m_scheduler;
    plexus::detail::move_only_function<void(const drop_event &)> m_on_drop_cb;
    plexus::detail::move_only_function<lane_route<channel_type>(std::string_view, std::string_view, std::size_t)> m_companion_route_cb;

    // The marker's send may end the session, which takes the subscriber out of the registry and destroys a lane that no other
    // subscriber holds, so its message has nowhere left to go.
    bool switched(channel_type &channel, std::string_view fqn, std::uint64_t sequence)
    {
        send_switch(m_endpoint, channel, fqn, sequence);
        return m_endpoint.registry().has_subscriber(wire::fqn_topic_hash(fqn), channel);
    }

    // A subscriber switches to its lane on the first message that fits once nothing is queued toward its wire channel, so no
    // ring frame overtakes a wire frame still in the bands, and the marker it is sent on the wire first names that message.
    // The switch is one-way: moving the subscriber back for an over-cap message would put its next messages on the wire while
    // other readers' copies of them land in the ring it reads, so it rides the lane until the route offers no lane.
    channel_type *subscriber_route(const registry_subscriber<channel_type> &sub, std::string_view fqn, std::size_t bytes, std::uint64_t sequence)
    {
        const lane_route<channel_type> route = m_companion_route_cb(sub.node_name, fqn, bytes);
        if(route.lane == nullptr)
            sub.on_companion = false;
        else if(!sub.on_companion && route.fits && m_scheduler.idle(sub.channel.get()) && place_reader(m_companion_hooks, fqn, route.reader))
        {
            sub.on_companion = true;
            return switched(sub.channel.get(), fqn, sequence) ? route.lane : nullptr;
        }
        return sub.on_companion && route.fits ? route.lane : &sub.channel.get();
    }
};

}

#endif
