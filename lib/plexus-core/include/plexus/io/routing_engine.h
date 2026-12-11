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
#include "plexus/io/lifecycle_event.h"
#include "plexus/io/peer_liveliness.h"
#include "plexus/io/message_forwarder.h"
#include "plexus/io/reconnect_options.h"
#include "plexus/io/transport_backend.h"
#include "plexus/io/liveliness_monitor.h"
#include "plexus/io/liveliness_options.h"
#include "plexus/io/procedure_forwarder.h"
#include "plexus/io/upgrade_coordinator.h"
#include "plexus/io/peer_session_registry.h"
#include "plexus/io/session_build_context.h"
#include "plexus/io/reliability_requirement.h"
#include "plexus/io/subscribe_retry_options.h"
#include "plexus/io/null_peer_report_emitter.h"

#include "plexus/policy.h"
#include "plexus/node_id.h"

#include "plexus/detail/fail_closed.h"
#include "plexus/detail/inspection_key.h"

#include "plexus/graph/graph_change.h"
#include "plexus/graph/topic_record.h"
#include "plexus/graph/topic_type_table.h"
#include "plexus/graph/vector_graph_change_log.h"

#include "plexus/io/detail/peer_links.h"
#include "plexus/io/detail/relay_role.h"
#include "plexus/io/detail/pending_ops.h"
#include "plexus/io/detail/route_table.h"
#include "plexus/io/detail/forward_splice.h"
#include "plexus/io/detail/null_relay_role.h"
#include "plexus/io/detail/observer_fanout.h"
#include "plexus/io/detail/graph_change_hub.h"
#include "plexus/io/detail/forward_sequencer.h"
#include "plexus/io/detail/observation_sinks.h"
#include "plexus/io/detail/lifecycle_announcer.h"
#include "plexus/io/detail/peer_report_consumers.h"

#include "plexus/log/logger.h"

#include "plexus/wire/topic_hash.h"
#include "plexus/wire/frame_codec.h"

#include <span>
#include <chrono>
#include <string>
#include <cstddef>
#include <cstdint>
#include <optional>
#include <algorithm>
#include <string_view>
#include <type_traits>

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
    using fanout_type = detail::observer_fanout<Policy>;
    using relay_type  = std::conditional_t<
            std::is_same_v<PeerReportEmitter, null_peer_report_emitter> && std::is_same_v<ForwardSplice, null_forward_splice>, detail::null_relay_role,
            detail::relay_role<Policy, peer_session_registry<Policy, Transport, Clock>, detail::route_table<PeerStorage, TopicStorage>, PeerReportEmitter, ForwardSplice>>;

public:
    using policy_type              = Policy;
    using peer_storage_type        = PeerStorage;
    using topic_storage_type       = TopicStorage;
    using peer_report_emitter_type = PeerReportEmitter;
    using forward_splice_type      = ForwardSplice;
    using session_type             = peer_session<Policy>;
    using executor_type            = typename Policy::executor_type;
    using channel_type             = typename Policy::byte_channel_type;
    using registry_type            = peer_session_registry<Policy, Transport, Clock>;

    routing_engine(Transport &transport, executor_type executor, const handshake_fsm_config &fsm_cfg, std::chrono::nanoseconds handshake_timeout, const reconnect_options &redial,
                   std::uint64_t redial_seed, log::logger &logger, bool dial_eagerly = false, std::size_t global_default = io::global_default_max_message_bytes,
                   io::liveliness_options live = {}, io::route_options routes = {}, const io::report_options &report = {}, const io::forward_options &forward = {},
                   const io::subscribe_retry_options &subscribe_retry = {})
            : m_dial_eagerly(dial_eagerly)
            , m_liveliness(live)
            , m_route_options(routes)
            , m_report(io::make_report_ctx(report))
            , m_transport(transport)
            , m_executor(executor)
            , m_ops()
            , m_fanout(executor, m_ops)
            , m_sinks(m_fanout, m_capture)
            , m_announcer(m_fanout)
            , m_messages(logger, global_default)
            , m_procedures(executor, handshake_timeout, logger)
            , m_build{executor,
                      fsm_cfg,
                      handshake_timeout,
                      m_messages,
                      m_procedures,
                      redial,
                      redial_seed,
                      logger,
                      {},
                      {},
                      {},
                      {},
                      routes.usage == route_usage::never,
                      {},
                      m_fanout.security_observer(),
                      {},
                      {},
                      {},
                      {},
                      subscribe_retry}
            , m_registry(transport, m_build)
            , m_routes(m_report)
            , m_links(transport, m_registry, m_routes, m_sinks)
            , m_sequencer()
            , m_graph()
            , m_relay(m_messages, m_registry, m_routes, m_report, m_ops, m_build.fsm_cfg.self_id, io::make_forward_ctx(forward))
            , m_monitor(m_executor)
            , m_peer_liveliness(m_liveliness)
            , m_coordinator(m_registry.directory())
            , m_retry_timer(executor)
    {
        m_fanout.on_interest_changed([this](const observer &o, bool added) { note_interest(o, added); });
        m_messages.intake().set_options(forward);
        m_messages.intake().set_consume(routes.usage != route_usage::never);
        install_routing_sinks();
    }

    ~routing_engine()
    {
        // close() detached first, and the transport it closed may since carry another owner's sinks.
        if(!m_ops.closing())
            m_links.detach_transport();
    }

    void add_observer(observer &o)
    {
        m_fanout.add(o);
    }

    void remove_observer(observer &o)
    {
        m_fanout.remove(o);
    }

    auto drop_sink()
    {
        return m_sinks.make_drop_sink();
    }

    void on_liveness(plexus::detail::move_only_function<void(const liveness_event &)> cb)
    {
        m_on_liveness_cb = std::move(cb);
    }

    void on_message_route(plexus::detail::move_only_function<void(std::string_view, std::span<const std::byte>, const message_info &)> route)
    {
        m_build.on_message = std::move(route);
    }

    void on_object_route(plexus::detail::move_only_function<void(std::string_view, const object_carrier &)> route)
    {
        m_build.on_object = std::move(route);
    }

    // A slot builds and redials its sessions from the build context, so credentials arriving after one exists would leave
    // its sessions on a different posture. The credentials must outlive the engine.
    void set_security(const security::attach_credentials &creds)
    {
        if(m_registry.slot_count() != 0)
            plexus::detail::fail_closed("routing_engine: security credentials must be set before the first peer slot");
        detail::install_session_security(m_build, creds);
    }

    void listen(const endpoint &ep)
    {
        m_transport.listen(ep);
    }

    // For an endpoint discovery cannot advertise (a serial port, a pre-known socket): the slot runs under a stable id
    // minted from the endpoint and stays under it after the handshake names the real peer.
    void dial(const endpoint &ep)
    {
        m_links.dial_endpoint(ep);
    }

    void hang_up(const endpoint &ep)
    {
        m_links.hang_up_endpoint(ep);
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
        m_retry_timer.cancel();
        m_registry.close(m_ops);
        m_transport.close();
        m_ops.end();
    }

    bool closing() const noexcept
    {
        return m_ops.closing();
    }

    io::detail::pending_ops &pending() noexcept
    {
        return m_ops;
    }

    void note_peer(const node_id &id, const endpoint &ep)
    {
        note_peer(id, ep, now_for_aging());
    }

    void note_peer(const node_id &id, const endpoint &ep, std::uint64_t now)
    {
        const bool changed = m_routes.peers().note_peer(id, ep, now);
        // A refused card leaves no arbiter row: the table's expiry never sees it, so nothing would clear it.
        if(m_routes.peers().contains(id))
            m_peer_liveliness.note_awareness(id, now);
        bump_graph_generation(changed, id, graph::change_kind::appeared);
        if(m_dial_eagerly)
            reach(id);
    }

    // A goodbye withdraws the suggestion reach() gates on, so a reconnect the peer's teardown armed is canceled rather
    // than left to resurrect it. An established session ends on its own teardown; one awaiting its redial ends here.
    void forget(const node_id &id)
    {
        m_routes.release_all_reporter_load(id);
        const bool changed = m_routes.peers().forget(id);
        m_registry.deny_redial(id);
        m_messages.intake().dedup().reset_origin(id);
        m_relay.withdraw(id);
        m_relay.clear_decline(id);
        m_routes.forget_reported(id);
        bump_graph_generation(changed, id, graph::change_kind::disappeared);
        // After the bump, so observers see the disappearance before the lost edge, as an expiry orders them.
        m_peer_liveliness.withdraw_awareness(id, now_for_aging());
    }

    // Every gate runs before any awareness mutation; the reporter-is-origin guard keeps a self-report from installing
    // a transitive twin beside its direct row. A reported candidate is via-only: it never dials and never feeds the
    // direct-peer liveliness arbiter.
    void ingest_peer_report(const node_id &reporter, const wire::peer_report &pr)
    {
        if(!detail::report_universe_admits(m_report, pr))
            return;
        if(pr.origin == m_build.fsm_cfg.self_id || pr.origin == reporter)
            return;
        note_reported_candidate(reporter, pr);
    }

    void reach(const node_id &id)
    {
        m_links.reach_peer(id);
    }

    void subscribe(const node_id &id, std::string_view fqn, locality reach_mask = locality::any, reliability_requirement require = reliability_requirement::any)
    {
        subscribe(id, fqn, subscriber_qos{}, reach_mask, require);
    }

    void subscribe(const node_id &id, std::string_view fqn, const subscriber_qos &qos, locality reach_mask = locality::any,
                   reliability_requirement require = reliability_requirement::any, std::optional<std::uint64_t> type_id = std::nullopt, std::string_view type_name = {})
    {
        if(!demand_in_scope(id, reach_mask))
            return;
        if(!reliability_in_scope(id, require))
            return;
        reach(id);

        m_messages.remember_demand(node_name_of(id), fqn, qos, type_id, type_name);
        auto *session = m_registry.directory().live_session_for(id);
        if(session != nullptr)
            session->subscribe(fqn, qos, type_id, type_name);
    }

    void call(const node_id &id, std::string_view fqn, std::span<const std::byte> param, typename procedure_forwarder<Policy>::on_response_fn on_response,
              std::optional<std::chrono::nanoseconds> deadline = std::nullopt)
    {
        reach(id);
        auto *session = m_registry.directory().live_session_for(id);
        if(session != nullptr)
            m_procedures.call(session->rpc_peer(), fqn, param, std::move(on_response), deadline, session->session_id());
        else
            m_procedures.forward_call(id, fqn, param, std::move(on_response), deadline);
    }

    void unsubscribe(const node_id &id, std::string_view fqn)
    {
        m_messages.forget_remembered_demand(node_name_of(id), fqn);
        auto *session = m_registry.directory().live_session_for(id);
        if(session != nullptr)
            session->unsubscribe(fqn);
    }

    void publish(std::string_view fqn, std::span<const std::byte> payload)
    {
        m_messages.publisher().publish(fqn, payload);
    }

    // Under the identity the handshake asserts, so every count, enumeration and by-participant view, a polytype
    // disagreement included, answers for the whole graph. No wire verb rides this: peers learn it from declare/subscribe.
    void note_local_topic(std::string_view fqn, std::string_view type_name, std::optional<std::uint64_t> type_id, graph::topic_role role)
    {
        const bool changed = m_routes.topics().upsert(graph::topic_edge{m_build.fsm_cfg.self_id, fqn, type_name, type_id, role}).changed;
        bump_graph_generation(changed, m_build.fsm_cfg.self_id, graph::change_kind::appeared);
    }

    void forget_local_topic(std::string_view fqn, graph::topic_role role)
    {
        const bool changed = m_routes.topics().remove_edge(m_build.fsm_cfg.self_id, fqn, role);
        bump_graph_generation(changed, m_build.fsm_cfg.self_id, graph::change_kind::disappeared);
    }

    bool is_connected(const node_id &id) const
    {
        return m_registry.directory().is_connected(id);
    }

    bool is_dead(const node_id &id) const
    {
        return m_registry.directory().is_dead(id);
    }

    bool has_session(const node_id &id) const
    {
        return m_registry.directory().has_session(id);
    }

    std::uint32_t attempt_count(const node_id &id) const
    {
        return m_registry.directory().attempt_count(id);
    }

    session_type *session_for(const node_id &id)
    {
        return m_registry.directory().session_for(id);
    }

    const basic_known_peers<PeerStorage> &known() const noexcept
    {
        return m_routes.peers();
    }

    const graph::basic_topic_type_table<TopicStorage> &topic_table() const noexcept
    {
        return m_routes.topics();
    }

    io::route_options route_opts() const noexcept
    {
        return m_route_options;
    }

    // Re-point the node's route-usage knob at runtime: the single switch drives the local relayed-use
    // gate AND the cooperative decline posture stamped on every live session's next heartbeat, so an
    // un-decline restores lift and offer for free on the level carrier.
    void set_route_usage(route_usage usage)
    {
        m_route_options.usage  = usage;
        const bool declines    = usage == route_usage::never;
        m_build.declines_relay = declines;
        m_messages.intake().set_consume(!declines);
        m_registry.for_each_connected([declines](const node_id &, session_type &s) { s.set_declines_relay(declines); });
    }

    std::uint64_t graph_generation() const noexcept
    {
        return m_graph.generation();
    }

    std::size_t reported_origin_count() const noexcept
    {
        return m_relay.reported_count();
    }

    std::size_t reported_dropped_count() const noexcept
    {
        return m_routes.dropped();
    }

    bool reports_origin(const node_id &origin) const noexcept
    {
        return m_relay.reports(origin);
    }

    // Whether a peer has asserted its cooperative decline posture — the relay skips offering it any
    // relayed path. Always false on a non-relay node's null twin.
    bool peer_declines(const node_id &peer) const noexcept
    {
        return m_relay.declines(peer);
    }

    std::size_t forward_rpc_dropped_count() const noexcept
    {
        return m_sequencer.dropped();
    }

    // How often a same-host lane was declined, demoted or lost, indexed by fallback_reason.
    fallback_counts same_host_fallbacks() const noexcept
    {
        return m_coordinator.fallbacks();
    }

    io::host_fingerprint local_fingerprint() const noexcept
    {
        return m_build.fsm_cfg.local_fingerprint;
    }

    message_forwarder<Policy> &messages() noexcept
    {
        return m_messages;
    }

    procedure_forwarder<Policy> &procedures() noexcept
    {
        return m_procedures;
    }

    registry_type &registry() noexcept
    {
        return m_registry;
    }

    upgrade_coordinator<typename registry_type::directory_type, channel_type> &coordinator() noexcept
    {
        return m_coordinator;
    }

    void inject_upgrade_receive(std::string_view node_name, std::span<const std::byte> frame)
    {
        if(session_type *s = m_registry.directory().session_for_name(node_name))
            s->inject_receive(frame);
    }

    capture_policy &capture() noexcept
    {
        return m_capture;
    }

    detail::graph_change_hub<GraphChangeLog> &graph_hub(plexus::detail::inspection_key) noexcept
    {
        return m_graph;
    }

    const detail::graph_change_hub<GraphChangeLog> &graph_hub(plexus::detail::inspection_key) const noexcept
    {
        return m_graph;
    }

    fanout_type &observers(plexus::detail::inspection_key) noexcept
    {
        return m_fanout;
    }

    const fanout_type &observers(plexus::detail::inspection_key) const noexcept
    {
        return m_fanout;
    }

    detail::lifecycle_announcer<Policy> &announcer(plexus::detail::inspection_key) noexcept
    {
        return m_announcer;
    }

    const detail::lifecycle_announcer<Policy> &announcer(plexus::detail::inspection_key) const noexcept
    {
        return m_announcer;
    }

    detail::route_table<PeerStorage, TopicStorage> &routes(plexus::detail::inspection_key) noexcept
    {
        return m_routes;
    }

    const detail::route_table<PeerStorage, TopicStorage> &routes(plexus::detail::inspection_key) const noexcept
    {
        return m_routes;
    }

    detail::forward_sequencer &sequencer(plexus::detail::inspection_key) noexcept
    {
        return m_sequencer;
    }

    const detail::forward_sequencer &sequencer(plexus::detail::inspection_key) const noexcept
    {
        return m_sequencer;
    }

    relay_type &relay(plexus::detail::inspection_key) noexcept
    {
        return m_relay;
    }

    const relay_type &relay(plexus::detail::inspection_key) const noexcept
    {
        return m_relay;
    }

    void post_participant(const participant_event &ev)
    {
        m_fanout.post_participant(ev);
    }

    void post_endpoint(std::string_view fqn, const endpoint_event &ev)
    {
        m_fanout.post_endpoint(fqn, ev);
    }

    void post_participant_teardown(const participant_event &ev)
    {
        m_fanout.post_participant_teardown(ev);
    }

private:
    bool m_dial_eagerly;
    io::liveliness_options m_liveliness;
    io::route_options m_route_options;
    io::report_universe_ctx m_report;
    Transport &m_transport;
    executor_type m_executor;
    capture_policy m_capture;
    io::detail::pending_ops m_ops;
    fanout_type m_fanout;
    detail::observation_sinks<Policy> m_sinks;
    detail::lifecycle_announcer<Policy> m_announcer;
    message_forwarder<Policy> m_messages;
    procedure_forwarder<Policy> m_procedures;
    session_build_context<Policy> m_build;
    registry_type m_registry;
    detail::route_table<PeerStorage, TopicStorage> m_routes;
    detail::peer_links<Policy, Transport, registry_type, detail::route_table<PeerStorage, TopicStorage>> m_links;
    detail::forward_sequencer m_sequencer;
    detail::graph_change_hub<GraphChangeLog> m_graph;
    PLEXUS_NO_UNIQUE_ADDRESS relay_type m_relay;
    liveliness_monitor<Policy, Clock, typename LivelinessStorage::monitor> m_monitor;
    peer_liveliness<typename LivelinessStorage::arbiter> m_peer_liveliness;
    upgrade_coordinator<typename registry_type::directory_type, channel_type> m_coordinator;
    typename Policy::timer_type m_retry_timer;
    plexus::detail::move_only_function<void(const liveness_event &)> m_on_liveness_cb;

    bool demand_in_scope(const node_id &id, locality reach_mask) const
    {
        if(reach_mask == locality::any)
            return true;
        auto ep = m_routes.peers().lookup(id);
        if(!ep)
            return false;
        return any_set(reach_mask, tier_of(ep->scheme));
    }

    bool reliability_in_scope(const node_id &id, reliability_requirement require) const
    {
        if(require == reliability_requirement::any)
            return true;
        auto ep = m_routes.peers().lookup(id);
        if(!ep)
            return false;
        return scheme_is_reliable(ep->scheme);
    }

    std::uint64_t now_for_aging() const
    {
        return static_cast<std::uint64_t>(std::chrono::duration_cast<std::chrono::nanoseconds>(Clock::now().time_since_epoch()).count());
    }

    void bump_graph_generation(bool changed, const node_id &who, graph::change_kind kind)
    {
        if(m_graph.bump(changed, who, kind))
            m_fanout.post_counted([&graph = m_graph](fanout_type &fanout) { graph.fire_wakeup(fanout); });
    }

    void fan_liveness(const liveness_event &ev)
    {
        if(m_on_liveness_cb)
            m_on_liveness_cb(ev);
    }

    void note_interest(const observer &o, bool added)
    {
        if(o.observes_data_path())
            added ? m_capture.add_observer() : m_capture.remove_observer();
        if(o.observes_liveliness())
            added ? m_peer_liveliness.add_subscriber() : m_peer_liveliness.remove_subscriber();
        if(o.observes_graph())
            added ? m_graph.add_subscriber() : m_graph.remove_subscriber();
    }

    void install_upgrade_retry();
    void install_companion_sinks();
    void install_routing_sinks();
    void install_heartbeat_hooks();
    void register_endpoint(const node_id &id, const std::string &node_name);
    void note_identity_down(const lifecycle_event &ev);
    void feed_liveliness_session(const lifecycle_event &ev);
    void forget_topics_on_teardown(const lifecycle_event &ev);
    static bool is_session_live_edge(lifecycle_edge edge) noexcept;
    void arm_relayed_suppression(const node_id &slot_id);
    void retire_superseded(const node_id &id, std::string_view node_name, std::string_view survivor_name);
    void dispatch_lifecycle(const lifecycle_event &ev);
    void engine_tick(std::uint64_t &last_emit_ns);
    void sweep_aged_awareness();
    void sweep_stale_sessions(std::chrono::nanoseconds timeout);
    void recover_reachable_via(const node_id &origin, const node_id &via);
    void mark_reports_via_unreachable(const node_id &via);
    void fold_report_topics(const wire::peer_report &pr);
    void retire_reported_if_fresh(const node_id &origin, const node_id &via, std::uint16_t seq);
    void reset_windows_for_reporter(const node_id &id);
    void note_reported_candidate(const node_id &reporter, const wire::peer_report &pr);
};

}

#include "plexus/io/detail/routing_tick.h"
#include "plexus/io/detail/routing_reports.h"
#include "plexus/io/detail/routing_lifecycle.h"
#include "plexus/io/detail/routing_graph_change.h"
#include "plexus/io/detail/routing_sink_install.h"

#endif
