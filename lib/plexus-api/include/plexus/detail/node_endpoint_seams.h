#ifndef HPP_GUARD_PLEXUS_DETAIL_NODE_ENDPOINT_SEAMS_H
#define HPP_GUARD_PLEXUS_DETAIL_NODE_ENDPOINT_SEAMS_H

#include "plexus/detail/node_rpc.h"
#include "plexus/detail/affinity_check.h"
#include "plexus/detail/local_presence.h"
#include "plexus/detail/node_internals.h"
#include "plexus/detail/discovery_binding.h"
#include "plexus/detail/node_subscriptions.h"

#include "plexus/node_id.h"
#include "plexus/topic_qos.h"

#include "plexus/io/locality.h"
#include "plexus/io/endpoint_seam.h"
#include "plexus/io/fragmentation.h"
#include "plexus/io/capture_policy.h"
#include "plexus/io/object_carrier.h"
#include "plexus/io/subscriber_qos.h"
#include "plexus/io/observation_events.h"
#include "plexus/io/same_host_geometry.h"
#include "plexus/io/reliability_requirement.h"

#include "plexus/graph/topic_record.h"

#include "plexus/wire/topic_hash.h"

#include <span>
#include <chrono>
#include <string>
#include <cstddef>
#include <cstdint>
#include <utility>
#include <optional>
#include <string_view>

namespace plexus::detail {

template<typename Policy, typename Engine, typename SameHost, typename SelfDelivery, bool ShmCarrier>
class node_endpoint_seams
{
    using registration_id = subscription_table::registration_id;

public:
    using executor_type = typename Policy::executor_type;

    node_endpoint_seams(executor_type executor, Engine &engine, const plexus::node_id &id, subscription_table &subscriptions, local_presence<Engine> &presence,
                        SelfDelivery &self_delivery, SameHost &same_host, discovery_binding<Engine> &discovery, std::size_t max_message_bytes)
            : m_engine(engine)
            , m_same_host(same_host)
            , m_executor(executor)
            , m_self_delivery(self_delivery)
            , m_rpc(engine, executor, id)
            , m_max_message_bytes(max_message_bytes)
            , m_presence(presence)
            , m_subscriptions(subscriptions)
            , m_discovery(discovery)
    {
    }

    node_endpoint_seams(const node_endpoint_seams &)            = delete;
    node_endpoint_seams &operator=(const node_endpoint_seams &) = delete;

    // Captureless lambdas (plain function pointers, no allocation) that recover this owner through affine(), so the
    // concrete policy stays inside the seam bodies.
    io::endpoint_seam table() noexcept
    {
        io::endpoint_seam s{};
        s.ctx               = this;
        s.declare_publisher = [](void *ctx, std::string_view fqn, const topic_qos &qos, bool emit, std::optional<std::uint64_t> type_id, std::string_view type_name,
                                 std::uint64_t schema_hint, std::optional<io::same_host_geometry> geometry, std::optional<io::topic_capture_rule> capture)
        { affine(ctx, "declare_publisher").declare_publisher(fqn, qos, emit, type_id, type_name, schema_hint, geometry, capture); };
        s.publish        = [](void *ctx, std::string_view fqn, std::span<const std::byte> bytes) { affine(ctx, "publish").m_engine.messages().publisher().publish(fqn, bytes); };
        s.publish_object = [](void *ctx, std::string_view fqn, const io::object_carrier &carrier, io::encode_thunk encode)
        { affine(ctx, "publish_object").m_engine.messages().publisher().publish_object(fqn, carrier, [&] { return io::invoke(encode); }); };
        s.register_subscriber = [](void *ctx, std::string_view fqn, const io::subscriber_qos &qos, io::bytes_cb cb, std::optional<std::uint64_t> type_id, std::string_view type_name,
                                   const void *native_key, io::object_dispatch dispatch, std::optional<io::topic_capture_rule> capture) -> registration_id
        { return affine(ctx, "register_subscriber").register_subscriber(fqn, qos, std::move(cb), type_id, type_name, object_entry{native_key, std::move(dispatch)}, capture); };
        s.retire_subscriber = [](void *ctx, registration_id rid) { affine(ctx, "retire_subscriber").retire_subscriber(rid); };
        s.retire_publisher  = [](void *ctx, std::string_view fqn) { affine(ctx, "retire_publisher").retire_publisher(fqn); };
        s.serve_procedure   = [](void *ctx, std::string_view fqn, io::handler_fn handler) { affine(ctx, "serve_procedure").m_rpc.serve(fqn, std::move(handler)); };
        s.retire_procedure  = [](void *ctx, std::string_view fqn) { affine(ctx, "retire_procedure").m_rpc.retire(fqn); };
        s.call              = [](void *ctx, std::string_view fqn, std::span<const std::byte> param, io::on_reply_fn on_reply, std::optional<std::chrono::nanoseconds> deadline)
        {
            node_endpoint_seams &self = affine(ctx, "call");
            self.m_rpc.call(self.m_discovery, fqn, param, std::move(on_reply), deadline);
        };
        s.affine = [](void *ctx, const char *member) { affine(ctx, member); };
        return s;
    }

private:
    Engine &m_engine;
    SameHost &m_same_host;
    executor_type m_executor;
    SelfDelivery &m_self_delivery;
    node_rpc<Policy, Engine> m_rpc;
    std::size_t m_max_message_bytes;
    local_presence<Engine> &m_presence;
    subscription_table &m_subscriptions;
    discovery_binding<Engine> &m_discovery;

    static node_endpoint_seams &affine(void *ctx, const char *member) noexcept
    {
        node_endpoint_seams &self = *static_cast<node_endpoint_seams *>(ctx);
        check_affinity<Policy>(self.m_executor, member);
        return self;
    }

    registration_id register_subscriber(std::string_view fqn, const io::subscriber_qos &qos, io::bytes_cb cb, std::optional<std::uint64_t> type_id, std::string_view type_name,
                                        object_entry obj, std::optional<io::topic_capture_rule> capture)
    {
        const bool first_for_fqn  = !m_subscriptions.any_for(fqn);
        const registration_id rid = m_subscriptions.add(subscription{std::string{fqn}, qos, type_id, std::string{type_name}, std::move(cb), std::move(obj)});
        if(first_for_fqn)
        {
            m_self_delivery.attach(fqn, qos, type_id);
            m_engine.upgrade().coordinator().on_local_subscriber(fqn, true);
        }
        if(capture)
            m_engine.observation().capture().set_topic(wire::fqn_topic_hash(fqn), *capture);
        m_engine.upgrade().coordinator().set_topic_hint(fqn, qos.dispatch);
        m_same_host.provision_ring(fqn, subscriber_effective_bytes(qos), std::nullopt);
        m_engine.awareness().note_local_topic(fqn, type_name, type_id, graph::topic_role::subscriber);
        m_engine.observation().fanout().post_endpoint(fqn, {io::endpoint_edge::subscriber_registered, wire::fqn_topic_hash(fqn), type_id});
        m_discovery.for_each_demand_target([&](const plexus::node_id &peer)
                                           { m_engine.subscribe(peer, fqn, qos, io::locality::any, io::reliability_requirement::any, type_id, type_name); });
        return rid;
    }

    void retire_subscriber(registration_id rid)
    {
        if(const std::optional<std::string> fqn = m_subscriptions.remove(rid))
            retire_fqn_demand(*fqn);
    }

    // Reached only after the fqn's last subscriber is gone, so its one (participant, topic, subscriber) edge drops.
    void retire_fqn_demand(std::string_view fqn)
    {
        m_self_delivery.detach(fqn);
        m_engine.upgrade().coordinator().on_local_subscriber(fqn, false);
        m_engine.awareness().forget_local_topic(fqn, graph::topic_role::subscriber);
        m_engine.observation().fanout().post_endpoint(fqn, {io::endpoint_edge::subscriber_retired, wire::fqn_topic_hash(fqn), std::nullopt});
        m_discovery.for_each_demand_target([&](const plexus::node_id &peer) { m_engine.unsubscribe(peer, fqn); });
        // A peer whose session is down is no target, and its remembered demand would replay on its reconnect.
        m_engine.messages().demand().forget_everywhere(fqn);
    }

    // The declaration persists for the node's life (stable identity for subscriber correlation); the handle's lifetime
    // is distinct, so retire_publisher only posts the drop edge.
    void declare_publisher(std::string_view fqn, const topic_qos &qos, bool emit_source_identity, std::optional<std::uint64_t> type_id, std::string_view type_name,
                           std::uint64_t schema_hint, std::optional<io::same_host_geometry> geometry, std::optional<io::topic_capture_rule> capture)
    {
        m_engine.messages().declare(fqn, qos, type_id, emit_source_identity, type_name, schema_hint);
        m_engine.observation().capture().declare_topic(wire::fqn_topic_hash(fqn), capture);
        m_engine.observation().fanout().post_endpoint(fqn, {io::endpoint_edge::publisher_declared, wire::fqn_topic_hash(fqn), type_id, type_name, schema_hint});
        const std::size_t effective_bytes = io::effective_max(qos, m_max_message_bytes);
        m_same_host.provision_ring(fqn, effective_bytes, geometry);
        m_engine.upgrade().coordinator().set_topic_hint(fqn, qos.dispatch);
        m_presence.note_publisher(m_engine, fqn, type_name, type_id);
        if constexpr(ShmCarrier)
            m_self_delivery.sync_carrier(fqn);
    }

    void retire_publisher(std::string_view fqn)
    {
        m_presence.forget_publisher(m_engine, fqn);
        if constexpr(ShmCarrier)
            m_self_delivery.sync_carrier(fqn);
        m_engine.observation().fanout().post_endpoint(fqn, {io::endpoint_edge::publisher_dropped, wire::fqn_topic_hash(fqn), std::nullopt});
    }

    std::size_t subscriber_effective_bytes(const io::subscriber_qos &qos) const noexcept
    {
        return qos.requested_max_message_bytes != 0 ? static_cast<std::size_t>(qos.requested_max_message_bytes) : m_max_message_bytes;
    }
};

}

#endif
