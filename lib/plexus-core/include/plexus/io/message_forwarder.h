#ifndef HPP_GUARD_PLEXUS_IO_MESSAGE_FORWARDER_H
#define HPP_GUARD_PLEXUS_IO_MESSAGE_FORWARDER_H

#include "plexus/io/message_info.h"
#include "plexus/io/fragmentation.h"
#include "plexus/io/object_carrier.h"
#include "plexus/io/subscriber_qos.h"
#include "plexus/io/forward_options.h"
#include "plexus/io/upgrade_channel.h"
#include "plexus/io/demand_transition.h"
#include "plexus/io/remembered_demand.h"
#include "plexus/io/observation_events.h"
#include "plexus/io/subscription_endpoint.h"

#include "plexus/io/detail/topic_fan.h"
#include "plexus/io/detail/drop_event.h"
#include "plexus/io/detail/demand_book.h"
#include "plexus/io/detail/forward_gate.h"
#include "plexus/io/detail/topic_egress.h"
#include "plexus/io/detail/latch_history.h"
#include "plexus/io/detail/forward_intake.h"
#include "plexus/io/detail/topic_delivery.h"
#include "plexus/io/detail/engine_internal.h"
#include "plexus/io/detail/forwarder_hooks.h"
#include "plexus/io/detail/topic_publisher.h"
#include "plexus/io/detail/fanout_admission.h"
#include "plexus/io/detail/local_declarations.h"
#include "plexus/io/detail/forwarder_companion.h"
#include "plexus/io/detail/subscription_events.h"

#include "plexus/policy.h"
#include "plexus/node_id.h"
#include "plexus/topic_qos.h"

#include "plexus/detail/compat.h"
#include "plexus/detail/inspection_key.h"

#include "plexus/graph/topic_record.h"

#include "plexus/log/logger.h"

#include "plexus/wire/topic_hash.h"
#include "plexus/wire/peer_report.h"
#include "plexus/wire/forwarded_frame.h"
#include "plexus/wire/topic_declaration.h"

#include <span>
#include <string>
#include <vector>
#include <cstddef>
#include <cstdint>
#include <utility>
#include <optional>
#include <string_view>

namespace plexus::io {

template<typename Policy>
    requires plexus::Policy<Policy>
class message_forwarder
{
public:
    using channel_type  = typename Policy::byte_channel_type;
    using endpoint_type = subscription_endpoint<channel_type>;
    using peer          = typename endpoint_type::peer;

    explicit message_forwarder(log::logger &logger, std::size_t global_default = io::global_default_max_message_bytes)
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

    bool attach(const peer &p, std::string_view fqn, const subscriber_qos &qos = subscriber_qos{}, std::optional<std::uint64_t> type_id = std::nullopt, std::string_view type_name = {})
    {
        return m_demand.attach(p, fqn, qos, type_id, type_name);
    }

    bool attach_for_fanout(const peer &p, std::string_view fqn, std::optional<std::uint64_t> subscriber_type_id = std::nullopt, const subscriber_qos &sub_qos = subscriber_qos{})
    {
        return m_admission.attach_for_fanout(p, fqn, subscriber_type_id, sub_qos);
    }

    bool detach_for_fanout(const peer &p, std::string_view fqn)
    {
        return m_admission.detach_for_fanout(p, fqn);
    }

    // A self-route is a registry subscriber only: the self-channel never dials, so it sends no subscribe and records no
    // demand. The registry's dedup by channel makes a repeat attach a no-op.
    void attach_local(std::string_view fqn, channel_type &channel, std::string_view self_name, const subscriber_qos &qos = subscriber_qos{},
                      std::optional<std::uint64_t> type_id = std::nullopt)
    {
        attach_local(fqn, channel, self_name, qos, type_id, [&channel](std::span<const std::byte> frame) { channel.send(frame); });
    }

    // A self-route over a channel other readers share takes its latched replay through replay, never the channel.
    template<typename Replay>
    void attach_local(std::string_view fqn, channel_type &channel, std::string_view self_name, const subscriber_qos &qos, std::optional<std::uint64_t> type_id, Replay &&replay)
    {
        const auto hash = wire::fqn_topic_hash(fqn);
        m_endpoint.registry().add_subscriber(hash, fqn, channel, self_name, qos, type_id);
        m_fan.attach_self_route(channel);
        m_latch.replay_latched(hash, channel, std::forward<Replay>(replay));
    }

    // The channel may still carry other topics or other readers, so its queued frames stay.
    void detach_local(std::string_view fqn, channel_type &channel)
    {
        m_endpoint.registry().remove_subscriber(wire::fqn_topic_hash(fqn), channel);
        m_fan.detach_self_route(channel);
    }

    void remember_demand(const std::string &node_name, std::string_view fqn, const subscriber_qos &qos = subscriber_qos{}, std::optional<std::uint64_t> type_id = std::nullopt,
                         std::string_view type_name = {})
    {
        m_demand.record(node_name, fqn, qos, type_id, type_name);
    }

    void forget_remembered_demand(const std::string &node_name, std::string_view fqn)
    {
        m_demand.forget(node_name, fqn);
    }

    void forget_remembered_demand(std::string_view fqn)
    {
        m_demand.forget_everywhere(fqn);
    }

    void declare(std::string_view fqn, topic_qos qos, std::optional<std::uint64_t> producer_type_id = std::nullopt, bool emit_source_identity = false,
                 std::string_view producer_type_name = {}, std::uint64_t schema_hint = 0)
    {
        const auto hash = wire::fqn_topic_hash(fqn);
        m_endpoint.registry().declare(hash, fqn, qos, producer_type_id, emit_source_identity, producer_type_name, schema_hint);
        m_hooks.announce_declaration(m_local_declarations.remember(fqn, hash, producer_type_id, producer_type_name));
    }

    template<typename Fn>
    void for_each_local_declaration(Fn fn) const
    {
        m_local_declarations.for_each(std::move(fn));
    }

    void send_declare(channel_type &channel, const wire::topic_declaration &td)
    {
        m_endpoint.send_declare(channel, td);
    }

    void send_peer_report(channel_type &channel, std::span<const std::byte> bytes)
    {
        m_endpoint.send_peer_report(channel, bytes);
    }

    template<typename BuildOnce>
    void fan_forwarded_buffer(std::uint64_t hash, const void *arrival, BuildOnce &&build_once)
    {
        m_fan.fan_forwarded_buffer(hash, arrival, std::forward<BuildOnce>(build_once));
    }

    void on_forward_refan(
            plexus::detail::move_only_function<void(std::uint64_t, const node_id &, std::uint8_t, std::span<const std::byte>, const channel_type *, const wire::shared_bytes *)> hook)
    {
        m_hooks.on_forward_refan(std::move(hook));
    }

    bool wants_refan() const noexcept
    {
        return m_hooks.wants_refan();
    }

    void refan_forwarded(std::uint64_t hash, const node_id &origin, std::uint8_t hop, std::span<const std::byte> inner, const channel_type *arrival, const wire::shared_bytes *owner)
    {
        m_hooks.refan_forwarded(hash, origin, hop, inner, arrival, owner);
    }

    bool has_remote_demand(std::uint64_t hash, const void *arrival) const
    {
        return m_fan.has_remote_demand(hash, arrival);
    }

    void on_originate(plexus::detail::move_only_function<void(std::uint64_t, const node_id &, std::span<const std::byte>, const channel_type *)> hook)
    {
        m_hooks.on_originate(std::move(hook));
    }

    void originate_forwarded(std::uint64_t hash, const node_id &origin, std::span<const std::byte> header_on_inner, const channel_type *arrival)
    {
        m_hooks.originate_forwarded(hash, origin, header_on_inner, arrival);
    }

    void on_forward_rpc(plexus::detail::move_only_function<bool(const node_id &, const node_id &, std::uint8_t, std::span<const std::byte>)> hook)
    {
        m_hooks.on_forward_rpc(std::move(hook));
    }

    bool forward_rpc_installed() const noexcept
    {
        return m_hooks.forward_rpc_installed();
    }

    bool forward_rpc(const node_id &origin, const node_id &destination, std::uint8_t hop, std::span<const std::byte> inner_frame)
    {
        return m_hooks.forward_rpc(origin, destination, hop, inner_frame);
    }

    void on_declaration(plexus::detail::move_only_function<void(const wire::topic_declaration &)> hook)
    {
        m_hooks.on_declaration(std::move(hook));
    }

    void latch(std::string_view fqn)
    {
        declare(fqn, topic_qos{.latch = true, .depth = 1});
    }

    void publish(std::string_view fqn, std::span<const std::byte> payload, std::uint64_t session_id = 0)
    {
        m_publisher.publish(fqn, payload, session_id);
    }

    template<typename EncodeFn>
    void publish_object(std::string_view fqn, object_carrier carrier, EncodeFn &&encode, std::uint64_t session_id = 0)
    {
        m_publisher.publish_object(fqn, carrier, std::forward<EncodeFn>(encode), session_id);
    }

    bool detach(const peer &p, std::string_view fqn)
    {
        return m_demand.detach(p, fqn);
    }

    void detach_all(const peer &p)
    {
        m_endpoint.remove_peer(p);
        m_egress.remove(p.channel);
    }

    // A channel about to be destroyed leaves every record of it, its queued frames included.
    void forget_channel(channel_type &channel)
    {
        m_endpoint.registry().remove_peer(channel);
        m_fan.forget_self_route(channel);
        m_egress.remove(channel);
    }

    const std::vector<remembered_demand> &remembered_topics(const std::string &node_name) const
    {
        return m_demand.remembered_topics(node_name);
    }

    template<typename OnMessage>
    bool deliver(const peer &, std::span<const std::byte> inner, const node_id &source_node_id, bool has_source_identity, OnMessage &&on_message)
    {
        return m_delivery.deliver(inner, source_node_id, has_source_identity, std::forward<OnMessage>(on_message));
    }

    template<typename OnMessage>
    bool deliver(const peer &, std::span<const std::byte> inner, message_info info, const node_id &source_node_id, bool has_source_identity, OnMessage &&on_message)
    {
        return m_delivery.deliver(inner, info, source_node_id, has_source_identity, std::forward<OnMessage>(on_message));
    }

    template<typename OnMessage>
    detail::deliver_outcome deliver_demanded(const peer &p, detail::sequence_gating gating, std::span<const std::byte> inner, message_info info, const node_id &source,
                                             bool has_source_identity, OnMessage &&on_message)
    {
        return m_delivery.deliver_checked(p.node_name, gating, inner, info, source, has_source_identity, std::forward<OnMessage>(on_message));
    }

    void set_on_data_stamp(plexus::detail::move_only_function<void(const node_id &, std::uint64_t)> hook)
    {
        m_delivery.set_on_data_stamp(std::move(hook));
    }

    void on_drop(plexus::detail::move_only_function<void(const detail::drop_event &)> hook)
    {
        m_egress.on_drop(std::move(hook));
    }

    void on_published(plexus::detail::move_only_function<void(std::uint64_t, std::string_view, const message_view &)> hook)
    {
        m_publisher.on_published(std::move(hook));
    }

    void on_delivered(plexus::detail::move_only_function<void(std::uint64_t, std::string_view, const message_info &, const message_view &)> hook)
    {
        m_fan.on_delivered(std::move(hook));
    }

    void on_qos_change(plexus::detail::move_only_function<void(const qos_change_event &)> hook)
    {
        m_events.on_qos_change(std::move(hook));
    }

    void set_capture_wants_payload(plexus::detail::move_only_function<bool(std::uint64_t)> hook)
    {
        m_publisher.set_capture_wants_payload(std::move(hook));
    }

    void on_companion_route(plexus::detail::move_only_function<lane_route<channel_type>(std::string_view, std::string_view, std::size_t)> hook)
    {
        m_egress.on_companion_route(std::move(hook));
    }

    void on_companion(detail::companion_hooks<channel_type> &&hooks)
    {
        m_egress.on_companion(std::move(hooks));
    }

    void note_companion(const peer &p, std::uint64_t topic_hash, companion_event event, reader_claim reader = k_no_reader)
    {
        m_egress.note_companion(p, topic_hash, event, reader);
    }

    void note_switch(const peer &p, std::uint64_t topic_hash, std::uint64_t first_sequence)
    {
        m_egress.note_switch(p, topic_hash, first_sequence);
    }

    void send_companion(const peer &p, std::string_view fqn, companion_event event, reader_claim reader)
    {
        detail::send_companion(m_endpoint, p.channel, fqn, event, reader);
    }

    void on_demand_transition(plexus::detail::move_only_function<void(std::string_view, std::string_view, demand_transition, demand_role)> hook)
    {
        m_events.on_demand_transition(std::move(hook));
    }

    void on_topic_edge(plexus::detail::move_only_function<void(const graph::topic_edge &)> hook)
    {
        m_hooks.on_topic_edge(std::move(hook));
    }

    void note_topic_edge(const graph::topic_edge &edge)
    {
        m_hooks.note_topic_edge(edge);
    }

    void on_peer_report(plexus::detail::move_only_function<void(const node_id &, const wire::peer_report &)> hook)
    {
        m_hooks.on_peer_report(std::move(hook));
    }

    void note_peer_report(const node_id &reporter, const wire::peer_report &pr)
    {
        m_hooks.note_peer_report(reporter, pr);
    }

    detail::forward_admission admit_forwarded(const wire::forwarded_frame &ff, const node_id &local_id, const node_id &arrival_relay)
    {
        return m_intake.admit(ff, local_id, arrival_relay);
    }

    void set_forward_options(const forward_options &opts)
    {
        m_intake.set_options(opts);
    }

    void set_consume_relayed(bool consume) noexcept
    {
        m_intake.set_consume(consume);
    }

    bool consumes_relayed() const noexcept
    {
        return m_intake.consumes();
    }

    void suppress_relayed_from(const node_id &origin)
    {
        m_intake.suppress(origin);
    }

    void resume_relayed_from(const node_id &origin)
    {
        m_intake.resume(origin);
    }

    detail::forward_dedup_table &forward_dedup() noexcept
    {
        return m_intake.dedup();
    }

    bool consumes_relayed_from(const node_id &origin) const noexcept
    {
        return m_intake.consumes_from(origin);
    }

    void fetch_latched(const peer &p, std::uint64_t topic_hash, std::uint32_t max_samples)
    {
        m_latch.fetch_latched(p, topic_hash, max_samples);
    }

    std::string_view fqn_for(std::uint64_t topic_hash) const
    {
        return m_endpoint.registry().fqn_for(topic_hash);
    }

    std::optional<std::uint64_t> producer_type_id(std::uint64_t topic_hash) const
    {
        return m_endpoint.registry().producer_type_id(topic_hash);
    }

    std::size_t dropped(std::string_view fqn, std::size_t band, detail::drop_cause cause) const
    {
        return m_endpoint.registry().dropped(wire::fqn_topic_hash(fqn), band, cause);
    }

    bool any_subscriber_wants_info(std::string_view fqn) const
    {
        return m_endpoint.registry().any_subscriber_wants_info(wire::fqn_topic_hash(fqn));
    }

    void send_subscribe(detail::engine_internal_t, channel_type &channel, std::string_view fqn, std::uint64_t hash, std::optional<std::uint64_t> type_id, const subscriber_qos &qos,
                        std::string_view type_name)
    {
        m_demand.send_subscribe(channel, fqn, hash, type_id, qos, type_name);
    }

    detail::demand_book<Policy> &demand(plexus::detail::inspection_key) noexcept
    {
        return m_demand;
    }

    const detail::demand_book<Policy> &demand(plexus::detail::inspection_key) const noexcept
    {
        return m_demand;
    }

    detail::latch_history<Policy> &latch(plexus::detail::inspection_key) noexcept
    {
        return m_latch;
    }

    const detail::latch_history<Policy> &latch(plexus::detail::inspection_key) const noexcept
    {
        return m_latch;
    }

    detail::topic_egress<Policy> &egress(plexus::detail::inspection_key) noexcept
    {
        return m_egress;
    }

    const detail::topic_egress<Policy> &egress(plexus::detail::inspection_key) const noexcept
    {
        return m_egress;
    }

    detail::topic_fan<Policy> &fan(plexus::detail::inspection_key) noexcept
    {
        return m_fan;
    }

    const detail::topic_fan<Policy> &fan(plexus::detail::inspection_key) const noexcept
    {
        return m_fan;
    }

    detail::forward_intake &intake(plexus::detail::inspection_key) noexcept
    {
        return m_intake;
    }

    const detail::forward_intake &intake(plexus::detail::inspection_key) const noexcept
    {
        return m_intake;
    }

private:
    detail::forward_intake m_intake;
    endpoint_type m_endpoint;
    detail::subscription_events m_events;
    detail::demand_book<Policy> m_demand;
    detail::latch_history<Policy> m_latch;
    detail::topic_egress<Policy> m_egress;
    detail::topic_fan<Policy> m_fan;
    detail::topic_delivery<Policy> m_delivery;
    detail::topic_publisher<Policy> m_publisher;
    detail::fanout_admission<Policy> m_admission;
    detail::local_declarations m_local_declarations;
    detail::forwarder_hooks<channel_type> m_hooks;
};

}

#endif
