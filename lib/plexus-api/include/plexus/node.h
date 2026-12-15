#ifndef HPP_GUARD_PLEXUS_NODE_H
#define HPP_GUARD_PLEXUS_NODE_H

#include "plexus/policy.h"
#include "plexus/node_id.h"
#include "plexus/node_fwd.h"
#include "plexus/recorder.h"
#include "plexus/topic_qos.h"
#include "plexus/peer_status.h"
#include "plexus/node_options.h"
#include "plexus/relay_posture.h"
#include "plexus/target_profile.h"
#include "plexus/node_statistics.h"
#include "plexus/graph_change_handle.h"
#include "plexus/typed_publisher_options.h"

#include "plexus/io/endpoint.h"
#include "plexus/io/observer.h"
#include "plexus/io/node_name.h"
#include "plexus/io/null_logger.h"
#include "plexus/io/message_info.h"
#include "plexus/io/endpoint_seam.h"
#include "plexus/io/route_options.h"
#include "plexus/io/object_carrier.h"
#include "plexus/io/routing_engine.h"
#include "plexus/io/subscriber_qos.h"
#include "plexus/io/upgrade_channel.h"
#include "plexus/io/observation_events.h"
#include "plexus/io/same_host_geometry.h"
#include "plexus/io/transport_selector.h"
#include "plexus/io/null_peer_report_emitter.h"
#include "plexus/io/polymorphic_byte_channel.h"
#include "plexus/io/process_loopback_channel.h"

#include "plexus/io/detail/pending_ops.h"
#include "plexus/io/detail/close_notification.h"

#include "plexus/log/logger.h"

#include "plexus/discovery/discovery.h"
#include "plexus/discovery/contact_card.h"

#include "plexus/graph/topic_record.h"
#include "plexus/graph/participant_record.h"

#include "plexus/match/key_pattern.h"

#include "plexus/wire/frame_codec.h"

#include "plexus/detail/compat.h"
#include "plexus/detail/node_rpc.h"
#include "plexus/detail/self_route.h"
#include "plexus/detail/graph_sweep.h"
#include "plexus/detail/node_traits.h"
#include "plexus/detail/address_parse.h"
#include "plexus/detail/node_identity.h"
#include "plexus/detail/node_security.h"
#include "plexus/detail/affinity_check.h"
#include "plexus/detail/inspection_key.h"
#include "plexus/detail/local_presence.h"
#include "plexus/detail/node_internals.h"
#include "plexus/detail/node_same_host.h"
#include "plexus/detail/function_traits.h"
#include "plexus/detail/call_origination.h"
#include "plexus/detail/discovery_binding.h"
#include "plexus/detail/peer_status_sweep.h"
#include "plexus/detail/node_subscriptions.h"
#include "plexus/detail/node_upgrade_wiring.h"
#include "plexus/detail/node_options_resolve.h"

#include <span>
#include <tuple>
#include <memory>
#include <string>
#include <vector>
#include <cstddef>
#include <cstdint>
#include <utility>
#include <charconv>
#include <optional>
#include <algorithm>
#include <functional>
#include <string_view>
#include <type_traits>
#include <unordered_map>

namespace plexus {

// LIFETIME: the executor, discovery and transports are borrowed and must outlive the node, whose posts capture `this`.
// It may be destroyed inside or after its on_closed, or never closed only with its executor not run again; inside any
// other of its own callbacks that is undefined (PLEXUS_AFFINITY_CHECKS aborts it inside its subscription deliveries).
// THREADING: one thread drives the executor and makes every node and handle call but executor() and id(), construction
// and destruction exempt; others hand work in through plexus::post. The driver claims the executor on its first step or
// handler and holds it until plexus::release_driver; PLEXUS_AFFINITY_CHECKS (on in Debug) aborts a call from any other
// thread, a second driver included.
template<typename Profile, typename... Transports>
    requires detail::node_composition<Profile, Transports...>
class basic_node
{
    template<typename C>
    friend class publisher;
    template<typename C>
    friend class subscriber;
    template<typename C, typename Pr>
    friend class value_logger;
    template<typename S, template<typename> class Cq, template<typename> class Cs>
    friend class caller;
    template<typename S, template<typename> class Cq, template<typename> class Cs>
    friend class procedure;

    using engine_policy    = detail::node_engine_policy<typename detail::profile_traits<Profile>::policy, Transports...>;
    using engine_transport = detail::node_engine_transport<Transports...>;
    // Keyed on the engine policy, since a mux relay's engine channel is polymorphic_byte_channel; a non-relay profile
    // threads the null twin, which reaches no forwarding-send code.
    using engine_forward_splice = std::conditional_t<std::is_same_v<typename detail::profile_traits<Profile>::peer_report_emitter, io::null_peer_report_emitter>,
                                                     io::null_forward_splice, io::forward_splice<engine_policy>>;
    // Storage is threaded off the profile, never off engine_policy/muxify — muxify re-exports only
    // the mechanism members, so reading storage through it silently reverts to the heap twins.
    using engine_type =
            io::routing_engine<engine_policy, engine_transport, timer_clock_t<typename engine_policy::timer_type>, typename detail::profile_traits<Profile>::peer_storage,
                               typename detail::profile_traits<Profile>::topic_storage, typename detail::profile_traits<Profile>::liveliness_storage,
                               typename detail::profile_traits<Profile>::graph_change_log, typename detail::profile_traits<Profile>::peer_report_emitter, engine_forward_splice>;
    using engine_channel = typename engine_type::channel_type;

public:
    using policy_type     = typename detail::profile_traits<Profile>::policy;
    using executor_type   = typename policy_type::executor_type;
    using transport_tuple = std::tuple<Transports...>;

    // The node_id is taken verbatim: plexus compares the identity, never mints or interprets it.
    basic_node(executor_type executor, discovery::discovery &disc, const plexus::node_id &id, Transports &...transports, const node_options &opts)
            : m_id(id)
            , m_executor(executor)
            , m_logger(detail::resolve_logger(opts, m_default_logger))
            , m_relay_posture_warned(false)
            , m_service_name(opts.name.empty() ? io::node_name_of(id) : opts.name)
            , m_max_message_bytes(opts.max_message_bytes)
            , m_wire_crypto_position(opts.wire.position)
            , m_ops()
            , m_close_notification()
            // The leaves are borrowed, never consumed: resolve_hook captures them by reference and engine_leaf reads
            // them again, so the mux constructor must not move from them.
            , m_glue(transports..., io::transport_selector{}, detail::resolve_hook(transports...))
            , m_leaf(detail::engine_leaf(m_glue, transports...))
            , m_peer_watch(*this, m_discovery)
            , m_object_dispatch_mismatch()
            , m_presence()
            , m_self_route(executor, m_service_name)
            , m_security(detail::checked_security<engine_channel, Transports...>(opts))
            , m_engine(m_leaf, executor, detail::make_fsm_cfg(id, opts, m_security.gate()), opts.handshake_timeout, detail::checked_reconnect(opts),
                       detail::resolved_redial_seed(id, opts), m_logger, opts.dial_eagerly, opts.max_message_bytes, opts.liveliness, opts.routes, opts.report, io::forward_options{},
                       opts.subscribe_retry)
            , m_discovery(m_engine, disc, m_subscriptions, m_id, m_service_name, m_logger)
            , m_rpc(m_engine, executor, m_id)
    {
        (detail::apply_dial_timeout(transports, opts.dial_timeout), ...);
        (detail::apply_handshake_timeout(transports, opts.handshake_timeout), ...);
        // Set before listen: the routes are installed in the constructor's turn, before any session is built.
        m_engine.sessions().on_message_route([this](std::string_view fqn, std::span<const std::byte> bytes, const io::message_info &info) { dispatch_message(fqn, bytes, info); });
        m_engine.sessions().on_object_route([this](std::string_view fqn, const io::object_carrier &carrier) { dispatch_object(fqn, carrier); });
        m_engine.observation().fanout().add(m_peer_watch);
        m_security.install(m_engine, opts);
        m_discovery.start();
        install_upgrade_coordinator(opts.report.universe);
        install_self_loopback();
        m_engine.observation().capture().set_default(opts.capture.to_rule());
        m_engine.observation().fanout().post_participant({io::participant_edge::created, m_id});
    }

    basic_node(executor_type executor, discovery::discovery &disc, std::string_view name, Transports &...transports, const node_options &opts)
            : basic_node(executor, disc, detail::hash_node_id(name), transports..., opts)
    {
    }

    basic_node(const basic_node &)            = delete;
    basic_node &operator=(const basic_node &) = delete;
    basic_node(basic_node &&)                 = delete;
    basic_node &operator=(basic_node &&)      = delete;

    // A destructor must not throw, so the post is wrapped; a closed node posted its destroyed edge when it closed.
    ~basic_node()
    {
        detail::check_not_delivering(m_subscriptions.dispatching());
#if defined(__cpp_exceptions)
        try
        {
            if(!m_engine.pending().closing())
                post_destroyed_edge();
        }
        catch(...)
        {
        }
#else
        if(!m_engine.pending().closing())
            post_destroyed_edge();
#endif
        withdraw_fallback_counting();
    }

    // Withdraws the node from discovery and closes every session, channel, transport, timer and pending call it holds
    // without arming a redial. on_closed then fires once, posted, after the last of them has completed.
    void close()
    {
        affine("close");
        close_node();
    }

    // A handler installed after the node settled is posted when installed; a delivered notification never repeats.
    void on_closed(plexus::detail::move_only_function<void()> cb)
    {
        affine("on_closed");
        m_close_notification.install(std::move(cb));
        notify_node_closed();
    }

    // An advertised listen needs an explicit port: a port-0 listen binds but advertises none (no bound-port accessor).
    void listen(const io::endpoint &ep)
    {
        affine("listen");
        m_engine.links().listen(ep);
        m_discovery.note_listen(ep);
    }

    // A dialed endpoint is not advertised; the peer's id arrives in its handshake.
    void dial(const io::endpoint &ep)
    {
        affine("dial");
        m_engine.links().dial_endpoint(ep);
    }

    // Withdraws a dial made with dial(): the endpoint is never redialed and its session is retired. dial() again
    // re-adds it.
    void hang_up(const io::endpoint &ep)
    {
        affine("hang_up");
        m_engine.links().hang_up_endpoint(ep);
    }

    const plexus::node_id &id() const noexcept
    {
        return m_id;
    }

    void add_observer(io::observer &o)
    {
        affine("add_observer");
        m_engine.observation().fanout().add(o);
    }

    void remove_observer(io::observer &o)
    {
        affine("remove_observer");
        m_engine.observation().fanout().remove(o);
    }

    engine_type &engine(detail::inspection_key) noexcept
    {
        affine("engine");
        return m_engine;
    }

    const engine_type &engine(detail::inspection_key) const noexcept
    {
        affine("engine");
        return m_engine;
    }

    executor_type executor() const noexcept
    {
        return m_executor;
    }

    // No lock, no allocation: fills out to capacity and reports overflow as a count and a flag (reject-and-count).
    graph::snapshot_result participants(std::span<graph::participant_record> out) const
    {
        affine("participants");
        return detail::sweep_participants(m_engine.awareness().routes().peers(), out);
    }

    // One record per peer participants() lists, each field read in the same executor turn.
    graph::snapshot_result peers(std::span<peer_status> out) const
    {
        affine("peers");
        return detail::sweep_peer_status(m_engine.awareness().routes().peers(), m_engine.sessions().directory(), out);
    }

    std::optional<peer_status> peer(const plexus::node_id &id) const
    {
        affine("peer");
        return detail::lookup_peer_status(m_engine.awareness().routes().peers(), m_engine.sessions().directory(), id);
    }

    // Discloses the posture through the logger at least once, so relay involvement is never silent. offering_relay is
    // decided at compile time, so a node not spelled relay<> links no emitter-query symbol.
    relay_posture self_check() const
    {
        affine("self_check");
        const relay_posture posture = compute_relay_posture();
        disclose_relay_posture_once(posture);
        return posture;
    }

    // One record per (participant, topic, role) edge, so a topic with a publisher and a subscriber yields both; a
    // filter admits only the topics its keyset intersects.
    graph::snapshot_result topics(std::span<graph::topic_record> out, const std::optional<match::key_pattern> &filter = std::nullopt) const
    {
        affine("topics");
        return detail::sweep_topics(m_engine.awareness().routes().topics(), out, [&](const graph::topic_record &rec) { return detail::topic_in(rec.fqn, filter); });
    }

    // A callback taking graph::graph_change receives each {who, kind} delta (none on bounded<>), one taking the
    // std::uint64_t generation re-snapshots when it advanced. The handle deregisters on destruction and must be dropped
    // before the executor stops.
    template<typename Cb>
    graph_change_handle on_graph_change(Cb cb)
    {
        affine("on_graph_change");
        if constexpr(std::is_invocable_v<Cb &, const graph::graph_change &>)
            return graph_change_handle{m_engine, m_executor, {}, std::move(cb)};
        else
            return graph_change_handle{m_engine, m_executor, std::move(cb)};
    }

    std::size_t count_publishers(std::string_view fqn) const
    {
        affine("count_publishers");
        return detail::count_topic_role(m_engine.awareness().routes().topics(), fqn, graph::topic_role::publisher);
    }

    std::size_t count_subscribers(std::string_view fqn) const
    {
        affine("count_subscribers");
        return detail::count_topic_role(m_engine.awareness().routes().topics(), fqn, graph::topic_role::subscriber);
    }

    graph::snapshot_result topics_published_by(const plexus::node_id &node, std::span<graph::topic_record> out) const
    {
        affine("topics_published_by");
        return detail::topics_of(m_engine.awareness().routes().topics(), node, graph::topic_role::publisher, out);
    }

    graph::snapshot_result topics_subscribed_by(const plexus::node_id &node, std::span<graph::topic_record> out) const
    {
        affine("topics_subscribed_by");
        return detail::topics_of(m_engine.awareness().routes().topics(), node, graph::topic_role::subscriber, out);
    }

    node_statistics statistics() const noexcept
    {
        affine("statistics");
        const auto &awareness = m_engine.awareness();
        return node_statistics{.topic_truncations        = awareness.routes().topics().truncations(),
                               .topics_dropped           = awareness.routes().topics().dropped(),
                               .same_host_fallbacks      = m_engine.upgrade().coordinator().fallbacks(),
                               .object_dispatch_mismatch = m_object_dispatch_mismatch,
                               .graph_generation         = m_engine.observation().graph().generation(),
                               .reported_dropped         = awareness.routes().dropped(),
                               .forward_rpc_dropped      = awareness.sequencer().dropped()};
    }

    // Family is not defaulted, sidestepping the MSVC template-template default hazard; the signature is deduced.
    template<template<typename> class Family, typename Handler>
    procedure<detail::handler_signature_t<Handler>, Family> serve(std::string_view fqn, Handler handler)
    {
        affine("serve");
        static_assert(detail::deducible_handler<Handler>,
                      "plexus: spell Sig explicitly — a generic lambda or overloaded call "
                      "operator has no single deducible signature; name the signature on the "
                      "endpoint");
        using Sig = detail::handler_signature_t<Handler>;
        return procedure<Sig, Family>{*this, fqn, std::move(handler)};
    }

    template<typename Sig, template<typename> class Family>
    caller<Sig, Family> make_caller(std::string_view fqn)
    {
        affine("make_caller");
        return caller<Sig, Family>{*this, fqn};
    }

    template<template<typename> class Family, typename Cb>
    subscriber<Family<detail::subscriber_value_t<Cb>>> subscribe(std::string_view fqn, Cb cb)
    {
        affine("subscribe");
        static_assert(detail::deducible_handler<Cb>,
                      "plexus: spell the value type explicitly — a generic lambda or "
                      "overloaded call operator has no single deducible signature; name the "
                      "type on the endpoint");
        using T = detail::subscriber_value_t<Cb>;
        return subscriber<Family<T>>{*this, fqn, std::move(cb)};
    }

    template<typename Codec>
    publisher<Codec> advertise(std::string_view fqn, const typed_publisher_options &opts = {}, Codec codec = {})
    {
        affine("advertise");
        return publisher<Codec>{*this, fqn, opts, std::move(codec)};
    }

    template<typename Codec, typename Projection = no_projection>
    value_logger<Codec, Projection> log(std::string_view fqn, const value_logger_options &opts, Codec codec = {}, Projection projection = {})
    {
        affine("log");
        return value_logger<Codec, Projection>(*this, fqn, opts, std::move(codec), std::move(projection));
    }

    // The sink must outlive the handle; the drain rides this node's executor turns.
    recorder<engine_type, policy_type> record(io::recording::byte_sink &sink, recorder_options opts = {})
    {
        affine("record");
        return recorder<engine_type, policy_type>{m_engine, m_executor, m_id, sink, std::move(opts), m_wire_crypto_position};
    }

private:
    using object_entry = detail::object_entry;
    using subscription = detail::subscription;
    using peer_watch   = detail::peer_watch<basic_node, detail::discovery_binding<engine_type>>;

    static constexpr bool k_has_self_loopback = detail::pack_has_intra_node<policy_type, Transports...>;

    // A composed node's engine channel is the erased polymorphic_byte_channel, so its self channel is wrapped (bytes
    // lane only, no zero-copy self lane).
    static constexpr bool k_self_route_erased = k_has_self_loopback && !std::is_same_v<engine_channel, io::process_loopback_channel<policy_type>>;

    // Without an intra-node transport, an shm member self-delivers same-node publishes over a node-local self-ring.
    static constexpr bool k_has_shm_self_carrier = !k_has_self_loopback && detail::pack_has_shm_member<Transports...>;
    static_assert(!(k_has_self_loopback && k_has_shm_self_carrier), "a node installs at most one self-route carrier (intra-node OR shm self-ring), never both");
    static_assert(detail::shm_member_count<Transports...> <= 1, "a node composes at most one shared-memory member");

    using self_route_type = detail::self_route<policy_type, engine_type, k_self_route_erased, k_has_shm_self_carrier>;

    using registration_id = std::uint64_t;

    static constexpr std::size_t k_relay_routes_disclosure_threshold = 1;

    plexus::node_id m_id;
    executor_type m_executor;
    // Declared immediately ABOVE m_logger so it is fully constructed before resolve_logger binds
    // either reference in the init list when no logger is supplied.
    log::null_logger m_default_logger;
    log::logger &m_logger;
    mutable bool m_relay_posture_warned;
    std::string m_service_name;
    std::size_t m_max_message_bytes;
    wire_crypto_position m_wire_crypto_position;
    io::detail::pending_ops m_ops;
    io::detail::close_notification m_close_notification;

    // The non-movable mux is never a prvalue, so the empty single-transport glue keeps its
    // zero-size overlap as an empty member.
    PLEXUS_NO_UNIQUE_ADDRESS detail::node_mux_glue<Transports...> m_glue;

    engine_transport &m_leaf;

    // Declared BEFORE the engine (which captures &m_peer_watch and a `this`-bound route) so the
    // engine is destroyed FIRST, leaving no dangling observer/route reference during teardown.
    peer_watch m_peer_watch;
    detail::subscription_table m_subscriptions;
    std::size_t m_object_dispatch_mismatch;

    detail::local_presence<engine_type> m_presence;

    // Declared BEFORE m_engine so the self channel outlives the registry references that hold it.
    self_route_type m_self_route;

    // Declared before the engine, whose sessions hold a pointer to its attach gate.
    detail::node_security m_security;
    engine_type m_engine;
    detail::discovery_binding<engine_type> m_discovery;
    detail::node_rpc<policy_type, engine_type> m_rpc;

    void affine(const char *member) const noexcept
    {
        detail::check_affinity<policy_type>(m_executor, member);
    }

    static basic_node &affine(void *ctx, const char *member) noexcept
    {
        basic_node &self = *static_cast<basic_node *>(ctx);
        self.affine(member);
        return self;
    }

    registration_id register_subscriber_seam(std::string_view fqn, const io::subscriber_qos &qos,
                                             plexus::detail::move_only_function<void(std::span<const std::byte>, const io::message_info &)> cb,
                                             std::optional<std::uint64_t> type_id = std::nullopt, std::string_view type_name = {}, object_entry obj = {},
                                             std::optional<io::topic_capture_rule> capture = std::nullopt)
    {
        const bool first_for_fqn  = !m_subscriptions.any_for(fqn);
        const registration_id rid = m_subscriptions.add(subscription{std::string{fqn}, qos, type_id, std::string{type_name}, std::move(cb), std::move(obj)});
        if(first_for_fqn)
        {
            self_attach(fqn, qos, type_id);
            m_engine.upgrade().coordinator().on_local_subscriber(fqn, true);
        }
        if(capture)
            m_engine.observation().capture().set_topic(wire::fqn_topic_hash(fqn), *capture);
        m_engine.upgrade().coordinator().set_topic_hint(fqn, qos.dispatch);
        provision_same_host_ring(fqn, subscriber_effective_bytes(qos), std::nullopt);
        m_engine.awareness().note_local_topic(fqn, type_name, type_id, graph::topic_role::subscriber);
        m_engine.observation().fanout().post_endpoint(fqn, {io::endpoint_edge::subscriber_registered, wire::fqn_topic_hash(fqn), type_id});
        m_discovery.for_each_demand_target([&](const plexus::node_id &peer)
                                           { m_engine.subscribe(peer, fqn, qos, io::locality::any, io::reliability_requirement::any, type_id, type_name); });
        return rid;
    }

    void retire_subscriber_seam(registration_id rid)
    {
        if(const std::optional<std::string> fqn = m_subscriptions.remove(rid))
            retire_fqn_demand(*fqn);
    }

    // Reached only after the fqn's last subscriber is gone, so its one (participant, topic, subscriber) edge drops.
    void retire_fqn_demand(std::string_view fqn)
    {
        self_detach(fqn);
        m_engine.upgrade().coordinator().on_local_subscriber(fqn, false);
        m_engine.awareness().forget_local_topic(fqn, graph::topic_role::subscriber);
        m_engine.observation().fanout().post_endpoint(fqn, {io::endpoint_edge::subscriber_retired, wire::fqn_topic_hash(fqn), std::nullopt});
        m_discovery.for_each_demand_target([&](const plexus::node_id &peer) { m_engine.unsubscribe(peer, fqn); });
        // A peer whose session is down is no target, and its remembered demand would replay on its reconnect.
        m_engine.messages().demand().forget_everywhere(fqn);
    }

    // The declaration persists for the node's life (stable identity for subscriber correlation);
    // the handle's lifetime is distinct, so retire_publisher_seam only posts the drop edge.
    void declare_publisher_seam(std::string_view fqn, const topic_qos &qos, bool emit_source_identity, std::optional<std::uint64_t> type_id = std::nullopt,
                                std::string_view type_name = {}, std::uint64_t schema_hint = 0, std::optional<io::same_host_geometry> geometry = std::nullopt,
                                std::optional<io::topic_capture_rule> capture = std::nullopt)
    {
        m_engine.messages().declare(fqn, qos, type_id, emit_source_identity, type_name, schema_hint);
        m_engine.observation().capture().declare_topic(wire::fqn_topic_hash(fqn), capture);
        m_engine.observation().fanout().post_endpoint(fqn, {io::endpoint_edge::publisher_declared, wire::fqn_topic_hash(fqn), type_id, type_name, schema_hint});
        const std::size_t effective_bytes = io::effective_max(qos, m_max_message_bytes);
        provision_same_host_ring(fqn, effective_bytes, geometry);
        m_engine.upgrade().coordinator().set_topic_hint(fqn, qos.dispatch);
        m_presence.note_publisher(m_engine, fqn, type_name, type_id);
        if constexpr(k_has_shm_self_carrier)
            sync_self_carrier(fqn);
    }

    void retire_publisher_seam(std::string_view fqn)
    {
        m_presence.forget_publisher(m_engine, fqn);
        if constexpr(k_has_shm_self_carrier)
            sync_self_carrier(fqn);
        m_engine.observation().fanout().post_endpoint(fqn, {io::endpoint_edge::publisher_dropped, wire::fqn_topic_hash(fqn), std::nullopt});
    }

    void call_seam(std::string_view fqn, std::span<const std::byte> param, io::on_reply_fn on_reply, std::optional<std::chrono::nanoseconds> deadline)
    {
        m_rpc.call(m_discovery, fqn, param, std::move(on_reply), deadline);
    }

    std::size_t subscriber_effective_bytes(const io::subscriber_qos &qos) const noexcept
    {
        return qos.requested_max_message_bytes != 0 ? static_cast<std::size_t>(qos.requested_max_message_bytes) : m_max_message_bytes;
    }

    void dispatch_message(std::string_view fqn, std::span<const std::byte> bytes, const io::message_info &info)
    {
        detail::subscription_table::dispatch_guard guard{m_subscriptions};
        for(auto &[rid, sub] : m_subscriptions.entries())
            if(sub.fqn == fqn && !m_subscriptions.pending_removed(rid))
                sub.cb(bytes, info);
    }

    // The receive clock is read once, on first need, and shared across the fan; a subscriber wanting no info gets 0.
    static io::message_info object_info_for(const subscription &sub, const io::object_carrier &carrier, std::uint64_t &reception, bool &reception_read)
    {
        io::message_info info{};
        info.publication_sequence = carrier.sequence;
        info.from_intra_process   = true;
        if(sub.qos.wants_message_info)
        {
            if(!reception_read)
            {
                reception      = wire::now_timestamp_ns();
                reception_read = true;
            }
            info.source_timestamp    = carrier.source_timestamp;
            info.reception_timestamp = reception;
        }
        return info;
    }

    // A native_key MATCH dispatches the concrete T for the callback's duration only (the session
    // releases the slot right after); a MISMATCH is counted and warn-and-dropped, never a cast.
    void dispatch_object(std::string_view fqn, const io::object_carrier &carrier)
    {
        detail::subscription_table::dispatch_guard guard{m_subscriptions};

        std::uint64_t reception = 0;
        bool reception_read     = false;

        for(auto &[rid, sub] : m_subscriptions.entries())
        {
            if(sub.fqn != fqn || sub.obj.native_key == nullptr || m_subscriptions.pending_removed(rid))
                continue;
            if(sub.obj.native_key != carrier.native_key)
            {
                ++m_object_dispatch_mismatch;
                m_logger.warn("plexus: node object_native_key_mismatch");
                continue;
            }
            sub.obj.dispatch(carrier, object_info_for(sub, carrier, reception, reception_read));
        }
    }

    void install_self_loopback()
    {
        if constexpr(k_has_self_loopback)
            m_self_route.bind([this](const io::object_carrier &carrier) { loopback_object(carrier); }, [this](std::span<const std::byte> framed) { loopback_bytes(framed); });
    }

    // The carrier arrives addref'd by the channel's posted send_object and is released after this returns; a retired
    // subscriber is a safe no-op, since the dispatch re-scans the table.
    void loopback_object(const io::object_carrier &carrier)
    {
        const std::string_view fqn = m_engine.messages().registry().fqn_for(carrier.topic_hash);
        if(!fqn.empty())
            dispatch_object(fqn, carrier);
    }

    void loopback_bytes(std::span<const std::byte> framed)
    {
        if constexpr(k_has_self_loopback)
        {
            const auto hdr = wire::decode_header(framed);
            if(!hdr)
                return;
            const std::span<const std::byte> inner = framed.subspan(wire::header_size);
            const bool has_source_identity         = (hdr->flags & wire::k_flag_source_identity) != 0;
            io::message_info info{};
            info.from_intra_process = true;
            m_engine.messages().delivery().deliver(inner, info, m_id, has_source_identity,
                                                   [this](std::string_view fqn, std::span<const std::byte> data, const io::message_info &mi) { dispatch_message(fqn, data, mi); });
        }
    }

    // The intra-node attach is a free registry entry, so it engages on every first subscribe; the shm self-ring mints
    // an OS region, so it engages only when a same-node publisher and subscriber coexist.
    void self_attach(std::string_view fqn, const io::subscriber_qos &qos, std::optional<std::uint64_t> type_id)
    {
        if constexpr(k_has_self_loopback)
            m_engine.messages().attach_local(fqn, m_self_route.route(), m_service_name, qos, type_id);
        else if constexpr(k_has_shm_self_carrier)
            sync_self_carrier(fqn);
    }

    void self_detach(std::string_view fqn)
    {
        if constexpr(k_has_self_loopback)
            m_engine.messages().detach_local(fqn, m_self_route.route());
        else if constexpr(k_has_shm_self_carrier)
            sync_self_carrier(fqn);
    }

    void sync_self_carrier(std::string_view fqn)
    {
        m_self_route.sync(m_engine, m_presence, m_subscriptions, fqn, [this](const std::string &key) { install_shm_self_carrier(key); });
    }

    // The node's own subscriber reads its publisher's ring as one more consumer, so one write serves the node and every
    // co-host reader; its latched replay reaches the node alone, posted as one operation of the node.
    void install_shm_self_carrier(const std::string &fqn)
    {
        engine_channel *lane = m_engine.upgrade().coordinator().hold_self(fqn);
        if(lane == nullptr)
            return;
        std::shared_ptr<void> reader = mint_self_reader(fqn);
        if(!reader)
            return m_engine.upgrade().coordinator().release_self(fqn);
        m_self_route.add_carrier(fqn, std::move(reader));
        auto replay = [this, fqn](std::span<const std::byte> framed)
        {
            if(m_ops.settled())
                return;
            m_ops.begin();
            policy_type::post(m_executor,
                              [this, fqn, owned = std::vector<std::byte>(framed.begin(), framed.end())]
                              {
                                  m_ops.end();
                                  self_carrier_bytes(fqn, owned);
                              });
        };
        m_engine.messages().attach_local(fqn, *lane, m_service_name, m_subscriptions.qos_for(fqn), m_subscriptions.type_id_for(fqn), replay);
    }

    // Type-erased so the self-route holds one map value type, and resumed at its attach, since the node's own
    // subscriber receives no wire copy.
    std::shared_ptr<void> mint_self_reader(const std::string &fqn)
    {
        std::shared_ptr<void> reader;
        for_each_shm_member(
                [&](auto &m)
                {
                    auto held = m.mint_receive_companion(fqn, m.self_id(), [this, fqn] { m_self_route.teardown(m_engine, fqn); });
                    if(held)
                        held->resume([this, fqn](std::span<const std::byte> framed) { self_carrier_bytes(fqn, framed); });
                    reader = std::shared_ptr<void>{std::move(held)};
                });
        return reader;
    }

    // Bypasses the session-keyed intake (a node has no session to itself); the topic's lane is the deliver peer's
    // channel, never dereferenced.
    void self_carrier_bytes(std::string_view fqn, std::span<const std::byte> framed)
    {
        if constexpr(k_has_shm_self_carrier)
        {
            engine_channel *lane = m_engine.upgrade().coordinator().self_channel(fqn);
            const auto hdr       = wire::decode_header(framed);
            if(lane == nullptr || !hdr)
                return;
            const std::span<const std::byte> inner = framed.subspan(wire::header_size);
            const bool has_source_identity         = (hdr->flags & wire::k_flag_source_identity) != 0;
            io::message_info info{};
            info.from_intra_process = true;
            m_engine.messages().delivery().deliver(inner, info, m_id, has_source_identity,
                                                   [this](std::string_view fqn, std::span<const std::byte> data, const io::message_info &mi) { dispatch_message(fqn, data, mi); });
        }
    }

    template<typename F>
    void for_each_shm_member(F &&fn)
    {
        if constexpr(std::tuple_size_v<transport_tuple> == 1)
        {
            if constexpr(detail::member_has_shm_ring<engine_transport>)
                fn(m_leaf);
        }
        else
        {
            m_leaf.for_each_member(
                    [&](auto &m)
                    {
                        using M = std::remove_reference_t<decltype(m)>;
                        if constexpr(detail::member_has_shm_ring<M>)
                            fn(m);
                    });
        }
    }

    void provision_same_host_ring(std::string_view fqn, std::size_t effective_bytes, std::optional<io::same_host_geometry> geometry)
    {
        std::string key{fqn};
        for_each_shm_member([&](auto &m) { m.set_topic_geometry(key, effective_bytes, geometry.value_or(m.default_geometry())); });
    }

    // Each shm member learns the node's id and universe before any ring is minted.
    void install_upgrade_coordinator(std::uint32_t universe)
    {
        for_each_shm_member(
                [this, universe](auto &m)
                {
                    m.bind_node(m_id, universe);
                    m_engine.upgrade().coordinator().on_policy(m.upgrade_policy());
                    detail::install_same_host_upgrade(m_engine, m);
                });
    }

    // A member may outlive the node, so the node withdraws the counting its registry reports into before the engine goes.
    void withdraw_fallback_counting()
    {
        for_each_shm_member([](auto &m) { m.registry().on_fallback(nullptr); });
    }

    // Captureless lambdas (plain function pointers, no allocation) that recover the node through affine(), so the
    // concrete policy stays inside the seam bodies.
    io::endpoint_seam endpoint_seam_for() noexcept
    {
        io::endpoint_seam s{};
        s.ctx               = this;
        s.declare_publisher = [](void *ctx, std::string_view fqn, const topic_qos &qos, bool emit, std::optional<std::uint64_t> type_id, std::string_view type_name,
                                 std::uint64_t schema_hint, std::optional<io::same_host_geometry> geometry, std::optional<io::topic_capture_rule> capture)
        { affine(ctx, "declare_publisher").declare_publisher_seam(fqn, qos, emit, type_id, type_name, schema_hint, geometry, capture); };
        s.publish        = [](void *ctx, std::string_view fqn, std::span<const std::byte> bytes) { affine(ctx, "publish").m_engine.messages().publisher().publish(fqn, bytes); };
        s.publish_object = [](void *ctx, std::string_view fqn, const io::object_carrier &carrier, io::encode_thunk encode)
        { affine(ctx, "publish_object").m_engine.messages().publisher().publish_object(fqn, carrier, [&] { return io::invoke(encode); }); };
        s.register_subscriber = [](void *ctx, std::string_view fqn, const io::subscriber_qos &qos, io::bytes_cb cb, std::optional<std::uint64_t> type_id, std::string_view type_name,
                                   const void *native_key, io::object_dispatch dispatch, std::optional<io::topic_capture_rule> capture) -> registration_id
        { return affine(ctx, "register_subscriber").register_subscriber_seam(fqn, qos, std::move(cb), type_id, type_name, object_entry{native_key, std::move(dispatch)}, capture); };
        s.retire_subscriber = [](void *ctx, registration_id rid) { affine(ctx, "retire_subscriber").retire_subscriber_seam(rid); };
        s.retire_publisher  = [](void *ctx, std::string_view fqn) { affine(ctx, "retire_publisher").retire_publisher_seam(fqn); };
        s.serve_procedure   = [](void *ctx, std::string_view fqn, io::handler_fn handler) { affine(ctx, "serve_procedure").m_rpc.serve(fqn, std::move(handler)); };
        s.retire_procedure  = [](void *ctx, std::string_view fqn) { affine(ctx, "retire_procedure").m_rpc.retire(fqn); };
        s.call              = [](void *ctx, std::string_view fqn, std::span<const std::byte> param, io::on_reply_fn on_reply, std::optional<std::chrono::nanoseconds> deadline)
        { affine(ctx, "call").call_seam(fqn, param, std::move(on_reply), deadline); };
        s.affine = [](void *ctx, const char *member) { affine(ctx, member); };
        return s;
    }

    // The peer watcher is deregistered first, so the destroyed edge's observer snapshot (captured in place of the engine,
    // which may be destroyed before the executor runs the closure) holds only externally-owned observers.
    void post_destroyed_edge()
    {
        m_engine.observation().fanout().remove(m_peer_watch);
        m_engine.observation().fanout().post_participant_teardown({io::participant_edge::destroyed, m_id});
    }

    void notify_node_closed()
    {
        if(m_ops.settled())
            m_close_notification.notify([this](auto notify) { policy_type::post(m_executor, std::move(notify)); });
    }

    void close_self_route()
    {
        m_self_route.close(m_engine, m_ops);
    }

    // The sequence is itself one operation of the node, so the node settles only after it and after its engine and self
    // channel have; a callback that closes again finds the node closing.
    void close_node()
    {
        if(m_ops.closing())
            return;
        m_ops.begin();
        m_ops.close();
        m_ops.on_settled([this] { notify_node_closed(); });
        m_discovery.stop();
        post_destroyed_edge();
        close_self_route();
        io::detail::hold_until_settled(m_ops, m_engine.pending());
        m_engine.close();
        m_ops.end();
    }

    std::size_t count_routes_via_relays() const
    {
        std::size_t via = 0;
        m_engine.awareness().routes().peers().for_each_candidate(
                [&](const plexus::node_id &id, const graph::route &reach, const graph::provenance &)
                {
                    if(reach.via.has_value() && id != m_id)
                        ++via;
                });
        return via;
    }

    relay_posture compute_relay_posture() const
    {
        relay_posture posture{};
        if constexpr(!std::is_same_v<typename engine_type::peer_report_emitter_type, io::null_peer_report_emitter>)
        {
            posture.offering_relay   = true;
            posture.reported_origins = m_engine.awareness().relay().reported_count();
        }
        posture.routes_via_relays = count_routes_via_relays();
        posture.declining         = m_engine.awareness().route_options().usage == io::route_usage::never;
        return posture;
    }

    static std::string_view relay_posture_line(const relay_posture &posture) noexcept
    {
        if(posture.offering_relay)
            return "plexus: node offers a cooperative relay path for its reported origins (self_check)";
        if(posture.declining)
            return "plexus: node cooperatively declines relayed use — a request to peers, not a security boundary (self_check)";
        return "plexus: node reaches one or more destinations via a relay (self_check)";
    }

    void disclose_relay_posture_once(const relay_posture &posture) const
    {
        if(m_relay_posture_warned)
            return;
        if(!posture.offering_relay && posture.routes_via_relays < k_relay_routes_disclosure_threshold && !posture.declining)
            return;
        m_logger.warn(relay_posture_line(posture));
        m_relay_posture_warned = true;
    }
};

template<typename Policy, typename... Transports>
using node = basic_node<Policy, Transports...>;

}

#endif
