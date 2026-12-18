#ifndef HPP_GUARD_PLEXUS_TESTING_DETAIL_CONFORMANCE_CHANNEL_H
#define HPP_GUARD_PLEXUS_TESTING_DETAIL_CONFORMANCE_CHANNEL_H

#include "plexus/testing/detail/conformance_rig.h"
#include "plexus/testing/detail/conformance_dial.h"
#include "plexus/testing/detail/conformance_probe.h"
#include "plexus/testing/detail/conformance_rules.h"

#include "plexus/testing/conformance_adapter.h"

#include "plexus/wire/frame.h"
#include "plexus/wire/frame_codec.h"

#include <array>
#include <cstddef>
#include <cstdint>
#include <optional>

namespace plexus::testing::detail {

struct channel_pair
{
    std::int32_t local;
    std::int32_t peer;
};

template<conformance_adapter A>
std::optional<std::int32_t> kept_channel(scenario_rig<A> &rig, std::int32_t origin)
{
    const std::optional<std::int32_t> kept = rig.channels().kept_from(origin);
    if(!kept)
        rig.check({breach(rule_result, "the connection handed over no channel")});
    return kept;
}

template<conformance_adapter A>
void scenario_local_close(scenario_rig<A> &rig)
{
    if(!connect_served(rig))
        return;
    const std::optional<std::int32_t> local = kept_channel(rig, dialer_source);
    if(!local)
        return;
    rig.channels().close(*local);
    rig.await_closed(*local);
    rig.check(check_channel_order(rig.log(), *local, true));
}

template<conformance_adapter A>
std::optional<channel_pair> connected_pair(scenario_rig<A> &rig)
{
    if(!connect_served(rig))
        return std::nullopt;
    const std::optional<std::int32_t> local = kept_channel(rig, dialer_source);
    const std::optional<std::int32_t> peer  = kept_channel(rig, listener_source);
    if(!local || !peer)
        return std::nullopt;
    return channel_pair{*local, *peer};
}

template<conformance_adapter A>
void scenario_peer_close(scenario_rig<A> &rig)
{
    const std::optional<channel_pair> pair = connected_pair(rig);
    if(!pair)
        return;
    rig.channels().close(pair->peer);
    rig.await_closed(pair->local);
    rig.await_closed(pair->peer);
    rig.check(gather(check_channel_order(rig.log(), pair->local, false), check_channel_order(rig.log(), pair->peer, true)));
}

template<conformance_adapter A>
void scenario_send(scenario_rig<A> &rig)
{
    const std::optional<channel_pair> pair = connected_pair(rig);
    if(!pair)
        return;
    // A header-only frame, so a channel that delivers whole frames hands the peer exactly what was sent.
    const wire::frame_header heartbeat{.type = wire::msg_type::heartbeat, .flags = 0, .session_id = 0, .timestamp_ns = 0, .payload_len = 0};
    const std::array<std::byte, wire::header_size> frame = wire::encode_header(heartbeat);
    rig.channels().send(pair->local, frame);
    rig.await([&rig, &pair] { return count_of(rig.log(), pair->peer, event_kind::data) > 0; });
    if(count_of(rig.log(), pair->peer, event_kind::data) == 0)
        rig.check({breach(rule_result, "the peer received nothing")});
}

}

#endif
