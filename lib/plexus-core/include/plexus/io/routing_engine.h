#ifndef HPP_GUARD_PLEXUS_IO_ROUTING_ENGINE_H
#define HPP_GUARD_PLEXUS_IO_ROUTING_ENGINE_H

#include "plexus/io/endpoint.h"
#include "plexus/io/locality.h"
#include "plexus/io/peer_session.h"
#include "plexus/io/fragmentation.h"
#include "plexus/io/handshake_fsm.h"
#include "plexus/io/route_options.h"
#include "plexus/io/report_options.h"
#include "plexus/io/subscriber_qos.h"
#include "plexus/io/forward_options.h"
#include "plexus/io/peer_liveliness.h"
#include "plexus/io/message_forwarder.h"
#include "plexus/io/reconnect_options.h"
#include "plexus/io/transport_backend.h"
#include "plexus/io/liveliness_monitor.h"
#include "plexus/io/liveliness_options.h"
#include "plexus/io/procedure_forwarder.h"
#include "plexus/io/std_map_peer_storage.h"
#include "plexus/io/reliability_requirement.h"
#include "plexus/io/subscribe_retry_options.h"
#include "plexus/io/null_peer_report_emitter.h"

#include "plexus/policy.h"
#include "plexus/node_id.h"

#include "plexus/graph/std_map_topic_storage.h"
#include "plexus/graph/vector_graph_change_log.h"

#include "plexus/io/detail/peer_links.h"
#include "plexus/io/detail/pending_ops.h"
#include "plexus/io/detail/forward_splice.h"
#include "plexus/io/detail/peer_awareness.h"
#include "plexus/io/detail/upgrade_bridge.h"
#include "plexus/io/detail/awareness_sweep.h"
#include "plexus/io/detail/engine_sessions.h"
#include "plexus/io/detail/session_edge_fan.h"
#include "plexus/io/detail/engine_observation.h"

#include "plexus/log/logger.h"

#include <span>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <optional>
#include <string_view>

namespace plexus::io {

// The default liveliness storage selector: the monitor and arbiter tables both take the heap-backed
// std::map backends. A constrained-target build passes a selector aliasing the fixed-capacity twins.
struct default_liveliness_storage
{
    using monitor = std_map_liveness_storage;
    using arbiter = std_map_liveliness_peer_storage;
};

template<typename Policy, typename Transport, typename Clock = std::chrono::steady_clock, typename PeerStorage = std_map_peer_storage,
         typename TopicStorage = graph::std_map_topic_storage, typename LivelinessStorage = default_liveliness_storage, typename GraphChangeLog = graph::vector_graph_change_log,
         typename PeerReportEmitter = null_peer_report_emitter, typename ForwardSplice = null_forward_splice>
    requires plexus::Policy<Policy> && transport_backend<Transport, Policy>
class routing_engine
{
    using observation_type = detail::engine_observation<Policy, GraphChangeLog, typename LivelinessStorage::arbiter>;
    using sessions_type    = detail::engine_sessions<Policy, Transport, Clock>;
    using directory_type   = typename sessions_type::directory_type;
    using awareness_type   = detail::peer_awareness<Policy, Clock, PeerStorage, TopicStorage, typename sessions_type::registry_type, observation_type, PeerReportEmitter, ForwardSplice>;
    using routes_type      = typename awareness_type::routes_type;
    using links_type       = detail::peer_links<Policy, Transport, typename sessions_type::registry_type, routes_type>;
    using upgrade_type     = detail::upgrade_bridge<Policy, directory_type>;
    using graph_hub_type   = typename observation_type::graph_hub_type;
    using relay_type       = typename awareness_type::relay_type;
    using sweep_type       = detail::awareness_sweep<Policy, Clock, LivelinessStorage, typename sessions_type::registry_type, routes_type, graph_hub_type, relay_type>;
    using edges_type       = detail::session_edge_fan<Policy, Clock, LivelinessStorage, directory_type, routes_type, graph_hub_type, relay_type>;

public:
    using policy_type              = Policy;
    using peer_storage_type        = PeerStorage;
    using topic_storage_type       = TopicStorage;
    using peer_report_emitter_type = PeerReportEmitter;
    using forward_splice_type      = ForwardSplice;
    using session_type             = peer_session<Policy>;
    using executor_type            = typename Policy::executor_type;
    using channel_type             = typename Policy::byte_channel_type;
    using registry_type            = typename sessions_type::registry_type;

    routing_engine(Transport &transport, executor_type executor, const handshake_fsm_config &fsm_cfg, std::chrono::nanoseconds handshake_timeout, const reconnect_options &redial,
                   std::uint64_t redial_seed, log::logger &logger, bool dial_eagerly = false, std::size_t global_default = io::global_default_max_message_bytes,
                   io::liveliness_options live = {}, io::route_options routes = {}, const io::report_options &report = {}, const io::forward_options &forward = {},
                   const io::subscribe_retry_options &subscribe_retry = {}, std::chrono::nanoseconds dial_timeout = {});
    ~routing_engine();
    // Detaches from the transport, closes its timers and pending calls, then every slot and the transport without arming
    // a redial. pending() settles once the last of them, and every observation posted meanwhile, has completed.
    void close();
    void note_peer(const node_id &id, const endpoint &ep);
    void note_peer(const node_id &id, const endpoint &ep, std::uint64_t now);
    void forget(const node_id &id);
    void subscribe(const node_id &id, std::string_view fqn, locality reach_mask = locality::any, reliability_requirement require = reliability_requirement::any);
    void subscribe(const node_id &id, std::string_view fqn, const subscriber_qos &qos, locality reach_mask = locality::any,
                   reliability_requirement require = reliability_requirement::any, std::optional<std::uint64_t> type_id = std::nullopt, std::string_view type_name = {});
    void call(const node_id &id, std::string_view fqn, std::span<const std::byte> param, typename procedure_forwarder<Policy>::on_response_fn on_response,
              std::optional<std::chrono::nanoseconds> deadline = std::nullopt);
    void unsubscribe(const node_id &id, std::string_view fqn);
    // Re-points the route-usage knob at runtime: the local relayed-use gate and the decline posture every session stamps.
    void set_route_usage(route_usage usage);

    io::detail::pending_ops &pending() noexcept
    {
        return m_ops;
    }

    observation_type &observation() noexcept
    {
        return m_observation;
    }

    const observation_type &observation() const noexcept
    {
        return m_observation;
    }

    message_forwarder<Policy> &messages() noexcept
    {
        return m_messages;
    }

    procedure_forwarder<Policy> &procedures() noexcept
    {
        return m_procedures;
    }

    sessions_type &sessions() noexcept
    {
        return m_sessions;
    }

    const sessions_type &sessions() const noexcept
    {
        return m_sessions;
    }

    awareness_type &awareness() noexcept
    {
        return m_awareness;
    }

    const awareness_type &awareness() const noexcept
    {
        return m_awareness;
    }

    links_type &links() noexcept
    {
        return m_links;
    }

    upgrade_type &upgrade() noexcept
    {
        return m_upgrade;
    }

    const upgrade_type &upgrade() const noexcept
    {
        return m_upgrade;
    }

    sweep_type &sweep() noexcept
    {
        return m_sweep;
    }

private:
    io::detail::pending_ops m_ops;
    observation_type m_observation;
    message_forwarder<Policy> m_messages;
    procedure_forwarder<Policy> m_procedures;
    sessions_type m_sessions;
    awareness_type m_awareness;
    links_type m_links;
    upgrade_type m_upgrade;
    sweep_type m_sweep;
    edges_type m_edges;
};

}

#include "plexus/io/impl/routing_engine.h"

#endif
