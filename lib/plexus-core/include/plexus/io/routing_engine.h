#ifndef HPP_GUARD_PLEXUS_IO_ROUTING_ENGINE_H
#define HPP_GUARD_PLEXUS_IO_ROUTING_ENGINE_H

#include "plexus/io/locality.h"
#include "plexus/io/observer.h"
#include "plexus/io/node_name.h"
#include "plexus/io/known_peers.h"
#include "plexus/io/route_select.h"
#include "plexus/io/handshake_fsm.h"
#include "plexus/io/route_options.h"
#include "plexus/io/capture_policy.h"
#include "plexus/io/liveness_event.h"
#include "plexus/io/report_options.h"
#include "plexus/io/message_forwarder.h"
#include "plexus/io/reconnect_options.h"
#include "plexus/io/transport_backend.h"
#include "plexus/io/liveliness_monitor.h"
#include "plexus/io/liveliness_options.h"
#include "plexus/io/procedure_forwarder.h"
#include "plexus/io/upgrade_coordinator.h"
#include "plexus/io/peer_session_registry.h"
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

#include "plexus/wire/topic_hash.h"
#include "plexus/wire/frame_codec.h"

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
    using awareness_type   = detail::peer_awareness<Policy, Clock, PeerStorage, TopicStorage, typename sessions_type::registry_type, observation_type, PeerReportEmitter, ForwardSplice>;
    using graph_hub_type   = typename observation_type::graph_hub_type;
    using routes_type      = typename awareness_type::routes_type;
    using links_type       = detail::peer_links<Policy, Transport, typename sessions_type::registry_type, routes_type>;
    using relay_type       = typename awareness_type::relay_type;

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
                   const io::subscribe_retry_options &subscribe_retry = {})
            : m_ops()
            , m_observation(executor, m_ops, live)
            , m_messages(logger, global_default)
            , m_procedures(executor, handshake_timeout, logger)
            , m_sessions(transport, executor, fsm_cfg, handshake_timeout, m_messages, m_procedures, redial, redial_seed, logger, routes.usage == route_usage::never, subscribe_retry,
                         m_observation)
            , m_awareness(*this, routes, report, forward, m_messages, m_sessions, m_observation, m_ops)
            , m_links(transport, m_sessions.registry(), m_awareness.routes(), m_sessions.sinks(), m_messages, dial_eagerly)
            , m_monitor(executor)
            , m_coordinator(m_sessions.directory())
            , m_session_edge_fan(m_monitor, m_coordinator, m_observation.arbiter(), m_observation.announcer(), m_awareness.relay(), m_awareness.routes(), m_sessions.build(),
                                 m_sessions.directory(), m_awareness.report_intake(), m_observation.graph())
            , m_upgrade(executor, m_ops, m_coordinator, m_messages, m_sessions.directory(), m_awareness.relay())
            , m_awareness_sweep(m_sessions.registry(), m_awareness.relay(), m_awareness.routes(), m_observation.arbiter(), m_monitor, m_observation.graph(), live, m_sessions.build(),
                                m_observation.fanout())
    {
    }

    ~routing_engine()
    {
        // close() detached first, and the transport it closed may since carry another owner's sinks.
        if(!m_ops.closing())
            m_links.detach_transport();
    }

    void add_observer(observer &o)
    {
        m_observation.fanout().add(o);
    }

    void remove_observer(observer &o)
    {
        m_observation.fanout().remove(o);
    }

    void on_liveness(plexus::detail::move_only_function<void(const liveness_event &)> cb)
    {
        m_awareness_sweep.on_liveness(std::move(cb));
    }

    // Detaches from the transport, closes its timers and pending calls, then every slot and the transport without arming
    // a redial. pending() settles once the last of them, and every observation posted meanwhile, has completed.
    void close()
    {
        if(m_ops.closing())
            return;
        // The sequence is itself one operation, so nothing it completes synchronously settles the engine before it ends, and a
        // completion that closes again finds the engine closing. With its callbacks detached first, whatever the closing
        // transport still completes or fails reaches no slot: the transport retires it. The liveliness tick, the pending calls
        // and each slot count as one operation of the engine until they hold nothing.
        m_ops.begin();
        m_ops.close();
        m_links.detach_transport();
        detail::hold_until_settled(m_ops, m_monitor.pending());
        m_monitor.shutdown();
        detail::hold_until_settled(m_ops, m_procedures.pending());
        m_procedures.close();
        m_upgrade.cancel_retry();
        m_sessions.registry().close(m_ops);
        m_links.close_transport();
        m_ops.end();
    }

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

    void note_peer(const node_id &id, const endpoint &ep)
    {
        note_peer(id, ep, detail::aging_now<Clock>());
    }

    void note_peer(const node_id &id, const endpoint &ep, std::uint64_t now)
    {
        m_awareness.note_peer(id, ep, now);
        m_links.reach_if_eager(id);
    }

    void forget(const node_id &id)
    {
        m_awareness.forget(id, m_sessions.registry());
    }

    void subscribe(const node_id &id, std::string_view fqn, locality reach_mask = locality::any, reliability_requirement require = reliability_requirement::any)
    {
        subscribe(id, fqn, subscriber_qos{}, reach_mask, require);
    }

    void subscribe(const node_id &id, std::string_view fqn, const subscriber_qos &qos, locality reach_mask = locality::any,
                   reliability_requirement require = reliability_requirement::any, std::optional<std::uint64_t> type_id = std::nullopt, std::string_view type_name = {})
    {
        if(!m_awareness.admits(id, reach_mask, require))
            return;
        m_links.reach_peer(id);

        m_messages.demand().record(node_name_of(id), fqn, qos, type_id, type_name);
        auto *session = m_sessions.directory().live_session_for(id);
        if(session != nullptr)
            session->subscribe(fqn, qos, type_id, type_name);
    }

    void call(const node_id &id, std::string_view fqn, std::span<const std::byte> param, typename procedure_forwarder<Policy>::on_response_fn on_response,
              std::optional<std::chrono::nanoseconds> deadline = std::nullopt)
    {
        m_links.reach_peer(id);
        auto *session = m_sessions.directory().live_session_for(id);
        if(session != nullptr)
            m_procedures.call(session->status().rpc_peer(), fqn, param, std::move(on_response), deadline, session->status().session_id());
        else
            m_procedures.forward_call(id, fqn, param, std::move(on_response), deadline);
    }

    void unsubscribe(const node_id &id, std::string_view fqn)
    {
        m_messages.demand().forget(node_name_of(id), fqn);
        auto *session = m_sessions.directory().live_session_for(id);
        if(session != nullptr)
            session->unsubscribe(fqn);
    }

    // Re-points the route-usage knob at runtime: the local relayed-use gate and the decline posture every session stamps.
    void set_route_usage(route_usage usage)
    {
        m_awareness.set_usage(usage);
        m_sessions.set_declines_relay(usage == route_usage::never);
    }

    // How often a same-host lane was declined, demoted or lost, indexed by fallback_reason.
    fallback_counts same_host_fallbacks() const noexcept
    {
        return m_coordinator.fallbacks();
    }

    links_type &links() noexcept
    {
        return m_links;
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

    upgrade_coordinator<typename registry_type::directory_type, channel_type> &coordinator() noexcept
    {
        return m_coordinator;
    }

    void inject_upgrade_receive(std::string_view node_name, std::span<const std::byte> frame)
    {
        if(session_type *s = m_sessions.directory().session_for_name(node_name))
            s->intake().receive(frame);
    }

    capture_policy &capture() noexcept
    {
        return m_observation.capture();
    }

private:
    io::detail::pending_ops m_ops;
    observation_type m_observation;
    message_forwarder<Policy> m_messages;
    procedure_forwarder<Policy> m_procedures;
    sessions_type m_sessions;
    awareness_type m_awareness;
    links_type m_links;
    liveliness_monitor<Policy, Clock, typename LivelinessStorage::monitor> m_monitor;
    upgrade_coordinator<typename registry_type::directory_type, channel_type> m_coordinator;
    detail::session_edge_fan<Policy, Clock, LivelinessStorage, typename registry_type::directory_type, routes_type, graph_hub_type, relay_type> m_session_edge_fan;
    detail::upgrade_bridge<Policy, typename registry_type::directory_type> m_upgrade;
    detail::awareness_sweep<Policy, Clock, LivelinessStorage, registry_type, routes_type, graph_hub_type, relay_type> m_awareness_sweep;
};

}

#endif
