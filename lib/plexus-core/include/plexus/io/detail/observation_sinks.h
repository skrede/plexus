#ifndef HPP_GUARD_PLEXUS_IO_DETAIL_OBSERVATION_SINKS_H
#define HPP_GUARD_PLEXUS_IO_DETAIL_OBSERVATION_SINKS_H

#include "plexus/io/detail/drop_event.h"
#include "plexus/io/detail/observer_fanout.h"

#include "plexus/io/observer.h"
#include "plexus/io/message_info.h"
#include "plexus/io/capture_policy.h"
#include "plexus/io/security_event.h"
#include "plexus/io/message_forwarder.h"
#include "plexus/io/observation_events.h"
#include "plexus/io/procedure_forwarder.h"
#include "plexus/io/session_build_context.h"

#include "plexus/io/recording/wire_record.h"

#include "plexus/wire/frame_codec.h"

#include "plexus/node_id.h"

#include <span>
#include <string>
#include <cstddef>
#include <cstdint>
#include <string_view>

namespace plexus::io::detail {

// Each sink posts its observer fan-out on the borrowed executor, never firing from the site: a per-packet inline fire
// would make the observer the DoS. The data-path sinks consult the capture gate first, so an unobserved or unselected
// node pays one branch and allocates nothing.
template<typename Policy>
class observation_sinks
{
    using channel_type = typename Policy::byte_channel_type;

public:
    observation_sinks(observer_fanout<Policy> &fanout, capture_policy &capture, session_build_context<Policy> &build)
            : m_capture(capture)
            , m_fanout(fanout)
    {
        build.on_frame_dropped = make_drop_sink();
        build.on_relabel       = [this](channel_type &ch, const node_id &id) { wire_channel_peer_sinks(ch, id); };
        wire_forwarder(build.messages);
        wire_procedures(build.procedures);
    }

    observation_sinks(const observation_sinks &)            = delete;
    observation_sinks &operator=(const observation_sinks &) = delete;

    auto make_drop_sink()
    {
        return [&fanout = m_fanout](const drop_event &ev) { fanout.post_drop(ev); };
    }

    // Posting keeps the recording ring single-writer. The peer bound at the channel-mint point and the decorator's
    // per-direction sequence are the record's two cross-node loss-join keys.
    auto make_wire_sink(const node_id &peer)
    {
        return [&fanout = m_fanout, peer](recording::wire_direction dir, std::uint64_t seq, std::span<const std::byte> bytes) { fanout.post_wire(dir, seq, peer, bytes); };
    }

    auto make_security_sink(const node_id &peer)
    {
        return [&fanout = m_fanout, peer](const security_event &ev) { fanout.post_security(security_event{.kind = ev.kind, .peer = peer, .cause = ev.cause}); };
    }

    auto make_publish_sink()
    {
        return [&fanout = m_fanout, &capture = m_capture](std::uint64_t hash, std::string_view fqn, const message_view &v)
        {
            if(!capture.should_emit(hash))
                return;
            fanout.post_counted([fqn = std::string{fqn}, v](auto &fan) { fan.fan_out([&](observer &o) { o.on_message_published(fqn, v); }); });
        };
    }

    auto make_deliver_sink()
    {
        return [&fanout = m_fanout, &capture = m_capture](std::uint64_t hash, std::string_view fqn, const message_info &info, const message_view &v)
        {
            if(!capture.should_emit(hash))
                return;
            fanout.post_counted([fqn = std::string{fqn}, info, v](auto &fan) { fan.fan_out([&](observer &o) { o.on_message_delivered(fqn, info, v); }); });
        };
    }

    auto make_qos_change_sink()
    {
        return [&fanout = m_fanout, &capture = m_capture](const qos_change_event &ev)
        {
            if(capture.observers_present() == 0)
                return;
            fanout.post_counted([ev](auto &fan) { fan.fan_out([&](observer &o) { o.on_qos_change(ev); }); });
        };
    }

    template<typename Edge>
    auto make_rpc_sink(Edge edge)
    {
        return [&fanout = m_fanout, &capture = m_capture, edge](std::string_view fqn, const auto &v)
        {
            if(capture.observers_present() == 0)
                return;
            fanout.post_counted([edge, fqn = std::string{fqn}, v](auto &fan) { fan.fan_out([&](observer &o) { (o.*edge)(fqn, v); }); });
        };
    }

    template<typename Channel>
    void wire_channel_drop(Channel &channel)
    {
        if constexpr(requires { channel.on_drop(make_drop_sink()); })
            channel.on_drop(make_drop_sink());
    }

    // Both sinks stamp the peer bound at the channel-mint point, and both are bound again under the id a relabel learns.
    template<typename Channel>
    void wire_channel_peer_sinks(Channel &channel, const node_id &peer)
    {
        if constexpr(requires { channel.on_wire(make_wire_sink(peer)); })
            channel.on_wire(make_wire_sink(peer));
        if constexpr(requires { channel.on_security(make_security_sink(peer)); })
            channel.on_security(make_security_sink(peer));
    }

private:
    capture_policy &m_capture;
    observer_fanout<Policy> &m_fanout;

    void wire_forwarder(message_forwarder<Policy> &messages)
    {
        messages.egress().on_drop(make_drop_sink());
        messages.publisher().on_published(make_publish_sink());
        messages.fan().on_delivered(make_deliver_sink());
        messages.events().on_qos_change(make_qos_change_sink());
        messages.publisher().set_capture_wants_payload([&capture = m_capture](std::uint64_t hash) { return capture.wants_payload(hash, wire::now_timestamp_ns()); });
    }

    void wire_procedures(procedure_forwarder<Policy> &procedures)
    {
        procedures.on_rpc_call(make_rpc_sink(&observer::on_rpc_call));
        procedures.on_rpc_serve(make_rpc_sink(&observer::on_rpc_serve));
        procedures.on_rpc_reply(make_rpc_sink(&observer::on_rpc_reply));
    }
};

}

#endif
