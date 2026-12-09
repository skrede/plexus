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
#include "plexus/io/detail/topic_delivery.h"
#include "plexus/io/detail/engine_internal.h"
#include "plexus/io/detail/topic_publisher.h"
#include "plexus/io/detail/fanout_admission.h"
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

#include <set>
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
            : m_consume_relayed(true)
            , m_events()
            , m_demand(m_endpoint, m_events)
            , m_latch(m_endpoint)
            , m_egress(m_endpoint)
            , m_fan(m_endpoint, m_egress)
            , m_delivery(logger, m_endpoint)
            , m_publisher(m_endpoint, m_fan, m_latch)
            , m_admission(m_endpoint, m_events, m_egress, m_latch, global_default)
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

    // Register a same-node self-route as a first-class subscriber: registry add only — no wire
    // subscribe, no remembered demand, no demand transition (the self-channel never dials and a
    // local subscription creates no wire demand). Idempotent via the registry's dedup by channel.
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
        announce_declaration(remember_declaration(fqn, hash, producer_type_id, producer_type_name));
    }

    // Every topic this node declared, in the shape a peer is told about it. The replay a session
    // runs on connect reads this, not the registry: the registry's producer_type_name borrows the
    // publisher's option storage, and these copies outlive it.
    template<typename Fn>
    void for_each_local_declaration(Fn fn) const
    {
        for(const auto &declaration : m_local_declarations)
            fn(declaration);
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

    // Relay-installed only: the seam a completed forwarded receive fires so the relay twin re-fans the
    // frame. A non-relay node never installs it, so the forwarded receive path stays a pure local
    // delivery with no splice code reached.
    void on_forward_refan(
            plexus::detail::move_only_function<void(std::uint64_t, const node_id &, std::uint8_t, std::span<const std::byte>, const channel_type *, const wire::shared_bytes *)> hook)
    {
        m_on_forward_refan_cb = std::move(hook);
    }

    bool wants_refan() const noexcept
    {
        return static_cast<bool>(m_on_forward_refan_cb);
    }

    void refan_forwarded(std::uint64_t hash, const node_id &origin, std::uint8_t hop, std::span<const std::byte> inner, const channel_type *arrival, const wire::shared_bytes *owner)
    {
        if(m_on_forward_refan_cb)
            m_on_forward_refan_cb(hash, origin, hop, inner, arrival, owner);
    }

    bool has_remote_demand(std::uint64_t hash, const void *arrival) const
    {
        return m_fan.has_remote_demand(hash, arrival);
    }

    // Relay-installed only: the seam a plain-unidirectional receive fires so the relay re-originates a
    // directly-attached publisher's publish as a forwarded envelope (the pub/sub analog of the
    // call -> forward_call fallback). The engine installs the scope + non-local-demand gate; a non-relay
    // node installs nothing, so wants_refan() short-circuits the receive path before this is reached.
    void on_originate(plexus::detail::move_only_function<void(std::uint64_t, const node_id &, std::span<const std::byte>, const channel_type *)> hook)
    {
        m_on_originate_cb = std::move(hook);
    }

    void originate_forwarded(std::uint64_t hash, const node_id &origin, std::span<const std::byte> header_on_inner, const channel_type *arrival)
    {
        if(m_on_originate_cb)
            m_on_originate_cb(hash, origin, header_on_inner, arrival);
    }

    // The by-destination relay seam a transiting request/response inner frame re-resolves through: the
    // engine route_selects over the destination's candidates and re-wraps onto the chosen via-session,
    // holding no per-correlation state. Installed on every engine (a request/response leg is not
    // relay-profile-gated); a forwarder with no engine attached leaves it null and never re-forwards.
    void on_forward_rpc(plexus::detail::move_only_function<bool(const node_id &, const node_id &, std::uint8_t, std::span<const std::byte>)> hook)
    {
        m_on_forward_rpc_cb = std::move(hook);
    }

    bool forward_rpc_installed() const noexcept
    {
        return static_cast<bool>(m_on_forward_rpc_cb);
    }

    bool forward_rpc(const node_id &origin, const node_id &destination, std::uint8_t hop, std::span<const std::byte> inner_frame)
    {
        return m_on_forward_rpc_cb && m_on_forward_rpc_cb(origin, destination, hop, inner_frame);
    }

    void on_declaration(plexus::detail::move_only_function<void(const wire::topic_declaration &)> hook)
    {
        m_on_declaration_cb = std::move(hook);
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

    void on_companion(detail::companion_hooks<channel_type> hooks)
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
        m_on_topic_edge_cb = std::move(hook);
    }

    // What a peer told us about a topic. The views borrow the decoded frame, so the sink must copy
    // anything it keeps — the transport recycles that buffer the moment the fold returns.
    void note_topic_edge(const graph::topic_edge &edge)
    {
        if(m_on_topic_edge_cb)
            m_on_topic_edge_cb(edge);
    }

    void on_peer_report(plexus::detail::move_only_function<void(const node_id &, const wire::peer_report &)> hook)
    {
        m_on_peer_report_cb = std::move(hook);
    }

    // A relay's re-announcement of a THIRD-party origin, forwarded to the engine gate chain. The
    // report borrows the decoded frame, so the sink copies only what the owning route table keeps.
    void note_peer_report(const node_id &reporter, const wire::peer_report &pr)
    {
        if(m_on_peer_report_cb)
            m_on_peer_report_cb(reporter, pr);
    }

    // The node-wide forwarded-frame admission verdict, run against the shared per-(origin, arrival-relay)
    // dedup state so a duplicate never double-delivers regardless of which session carried it. Pure — the
    // gate mutates the dedup window only on an admit; the caller delivers only on admit.
    detail::forward_admission admit_forwarded(const wire::forwarded_frame &ff, const node_id &local_id, const node_id &arrival_relay)
    {
        return detail::forward_gate(ff, local_id, arrival_relay, m_forward_ctx.hop_budget, m_forward_ctx.dedup_depth, m_forward_dedup);
    }

    void set_forward_options(const forward_options &opts)
    {
        m_forward_ctx = make_forward_ctx(opts);
    }

    // Whether this node consumes a relayed publish addressed to it. A node that never uses relayed
    // routes still admits a forwarded frame through the shared dedup gate (so a relay re-fanning it
    // stays sequenced) but never delivers it to its own subscribers — the receive-side half of the
    // never posture, the send/reply half living at the forward_rpc and call-fallback selection sites.
    // The per-origin overload additionally retires relayed delivery for a single origin because a live
    // direct session to that origin supersedes the relayed one.
    void set_consume_relayed(bool consume) noexcept
    {
        m_consume_relayed = consume;
    }

    bool consumes_relayed() const noexcept
    {
        return m_consume_relayed;
    }

    // Cold path (direct-session lifecycle only): retire / restore relayed delivery for one origin whose
    // direct session supersedes / has lost the relayed path. A suppressed origin's frame is still admitted
    // through the shared dedup window and only dropped at local delivery, so the window stays sequenced and
    // resume delivers the next frame with no gap.
    void suppress_relayed_from(const node_id &origin)
    {
        m_relayed_suppressed.insert(origin);
    }

    void resume_relayed_from(const node_id &origin)
    {
        m_relayed_suppressed.erase(origin);
    }

    detail::forward_dedup_table &forward_dedup() noexcept
    {
        return m_forward_dedup;
    }

    bool consumes_relayed_from(const node_id &origin) const noexcept
    {
        return m_consume_relayed && m_relayed_suppressed.find(origin) == m_relayed_suppressed.end();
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

private:
    forward_ctx m_forward_ctx;
    bool m_consume_relayed;
    std::set<node_id> m_relayed_suppressed;
    detail::forward_dedup_table m_forward_dedup;
    endpoint_type m_endpoint;
    detail::subscription_events m_events;
    detail::demand_book<Policy> m_demand;
    detail::latch_history<Policy> m_latch;
    detail::topic_egress<Policy> m_egress;
    detail::topic_fan<Policy> m_fan;
    detail::topic_delivery<Policy> m_delivery;
    detail::topic_publisher<Policy> m_publisher;
    detail::fanout_admission<Policy> m_admission;
    std::vector<wire::topic_declaration> m_local_declarations;
    plexus::detail::move_only_function<void(std::uint64_t, const node_id &, std::uint8_t, std::span<const std::byte>, const channel_type *, const wire::shared_bytes *)>
            m_on_forward_refan_cb;
    plexus::detail::move_only_function<void(std::uint64_t, const node_id &, std::span<const std::byte>, const channel_type *)> m_on_originate_cb;
    plexus::detail::move_only_function<bool(const node_id &, const node_id &, std::uint8_t, std::span<const std::byte>)> m_on_forward_rpc_cb;
    plexus::detail::move_only_function<void(const graph::topic_edge &)> m_on_topic_edge_cb;
    plexus::detail::move_only_function<void(const node_id &, const wire::peer_report &)> m_on_peer_report_cb;
    plexus::detail::move_only_function<void(const wire::topic_declaration &)> m_on_declaration_cb;

    // Idempotent per topic: a re-declare replaces the stored assertion rather than stacking a
    // second one, so the replay emits one declaration per declared topic.
    const wire::topic_declaration &remember_declaration(std::string_view fqn, std::uint64_t hash, std::optional<std::uint64_t> type_id, std::string_view type_name)
    {
        wire::topic_declaration td{hash, type_id.value_or(0), std::string{fqn}, std::string{type_name}, detail::state_of(type_id, type_name)};
        for(auto &existing : m_local_declarations)
            if(existing.topic_hash == hash)
                return existing = std::move(td);
        return m_local_declarations.emplace_back(std::move(td));
    }

    void announce_declaration(const wire::topic_declaration &td)
    {
        if(m_on_declaration_cb)
            m_on_declaration_cb(td);
    }
};

}

#endif
