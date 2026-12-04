#ifndef HPP_GUARD_PLEXUS_IO_DETAIL_ROUTING_SINKS_H
#define HPP_GUARD_PLEXUS_IO_DETAIL_ROUTING_SINKS_H

#include "plexus/io/detail/drop_event.h"
#include "plexus/io/detail/routing_dispatch.h"

#include "plexus/io/observer.h"
#include "plexus/io/message_info.h"
#include "plexus/io/security_event.h"
#include "plexus/io/observation_events.h"

#include "plexus/policy.h"
#include "plexus/node_id.h"

#include "plexus/detail/compat.h"

#include <span>
#include <string>
#include <cstdint>
#include <string_view>

namespace plexus::io::detail {

// Each sink posts its observer fan-out on the borrowed executor, never firing from the site: a per-packet inline fire
// would make the observer the DoS. The data-path sinks consult the capture gate first, so an unobserved or unselected
// node pays one branch and allocates nothing.

template<typename Engine>
auto make_drop_sink(Engine &e)
{
    return [&e](const drop_event &ev) { post_drop(e, ev); };
}

// Posting keeps the recording ring single-writer. The peer bound at the channel-mint point and the decorator's
// per-direction sequence are the record's two cross-node loss-join keys.
template<typename Engine>
auto make_wire_sink(Engine &e, const node_id &peer)
{
    return [&e, peer](recording::wire_direction dir, std::uint64_t seq, std::span<const std::byte> bytes) { post_wire(e, dir, seq, peer, bytes); };
}

template<typename Engine>
auto make_security_sink(Engine &e, const node_id &peer)
{
    return [&e, peer](const security_event &ev) { post_security(e, security_event{.kind = ev.kind, .peer = peer, .cause = ev.cause}); };
}

template<typename Engine, typename Channel>
void wire_channel_drop(Engine &e, Channel &channel)
{
    if constexpr(requires { channel.on_drop(make_drop_sink(e)); })
        channel.on_drop(make_drop_sink(e));
}

// Both sinks stamp the peer bound at the channel-mint point, and both are bound again under the id a relabel learns.
template<typename Engine, typename Channel>
void wire_channel_peer_sinks(Engine &e, Channel &channel, const node_id &peer)
{
    if constexpr(requires { channel.on_wire(make_wire_sink(e, peer)); })
        channel.on_wire(make_wire_sink(e, peer));
    if constexpr(requires { channel.on_security(make_security_sink(e, peer)); })
        channel.on_security(make_security_sink(e, peer));
}

template<typename Engine>
auto make_publish_sink(Engine &e)
{
    return [&e](std::uint64_t hash, std::string_view fqn, const message_view &v)
    {
        if(!e.m_capture.should_emit(hash))
            return;
        post_counted(e, [fqn = std::string{fqn}, v](Engine &eng) { fan_out(eng, [&](observer &o) { o.on_message_published(fqn, v); }); });
    };
}

template<typename Engine>
auto make_deliver_sink(Engine &e)
{
    return [&e](std::uint64_t hash, std::string_view fqn, const message_info &info, const message_view &v)
    {
        if(!e.m_capture.should_emit(hash))
            return;
        post_counted(e, [fqn = std::string{fqn}, info, v](Engine &eng) { fan_out(eng, [&](observer &o) { o.on_message_delivered(fqn, info, v); }); });
    };
}

template<typename Engine>
auto make_qos_change_sink(Engine &e)
{
    return [&e](const qos_change_event &ev)
    {
        if(e.m_capture.observers_present() == 0)
            return;
        post_counted(e, [ev](Engine &eng) { fan_out(eng, [&](observer &o) { o.on_qos_change(ev); }); });
    };
}

template<typename Engine, typename Edge>
auto make_rpc_sink(Engine &e, Edge edge)
{
    return [&e, edge](std::string_view fqn, const auto &v)
    {
        if(e.m_capture.observers_present() == 0)
            return;
        post_counted(e, [edge, fqn = std::string{fqn}, v](Engine &eng) { fan_out(eng, [&](observer &o) { (o.*edge)(fqn, v); }); });
    };
}

}

#endif
