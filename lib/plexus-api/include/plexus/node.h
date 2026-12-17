#ifndef HPP_GUARD_PLEXUS_NODE_H
#define HPP_GUARD_PLEXUS_NODE_H

#include "plexus/policy.h"
#include "plexus/node_id.h"
#include "plexus/node_fwd.h"
#include "plexus/recorder.h"
#include "plexus/peer_status.h"
#include "plexus/node_options.h"
#include "plexus/relay_posture.h"
#include "plexus/target_profile.h"
#include "plexus/node_statistics.h"
#include "plexus/graph_change_handle.h"
#include "plexus/typed_publisher_options.h"

#include "plexus/io/endpoint.h"
#include "plexus/io/observer.h"
#include "plexus/io/null_logger.h"
#include "plexus/io/endpoint_seam.h"
#include "plexus/io/routing_engine.h"
#include "plexus/io/null_peer_report_emitter.h"

#include "plexus/log/logger.h"

#include "plexus/discovery/discovery.h"

#include "plexus/graph/topic_record.h"
#include "plexus/graph/participant_record.h"

#include "plexus/match/key_pattern.h"

#include "plexus/detail/compat.h"
#include "plexus/detail/graph_sweep.h"
#include "plexus/detail/node_traits.h"
#include "plexus/detail/node_security.h"
#include "plexus/detail/inspection_key.h"
#include "plexus/detail/local_presence.h"
#include "plexus/detail/node_internals.h"
#include "plexus/detail/node_same_host.h"
#include "plexus/detail/function_traits.h"
#include "plexus/detail/discovery_binding.h"
#include "plexus/detail/peer_status_sweep.h"
#include "plexus/detail/node_relay_posture.h"
#include "plexus/detail/node_self_delivery.h"
#include "plexus/detail/node_subscriptions.h"
#include "plexus/detail/node_close_sequence.h"
#include "plexus/detail/node_endpoint_seams.h"
#include "plexus/detail/node_object_dispatch.h"

#include <span>
#include <tuple>
#include <string>
#include <cstddef>
#include <utility>
#include <optional>
#include <string_view>
#include <type_traits>

namespace plexus {

// LIFETIME: the executor, discovery and transports are borrowed and must outlive the node, whose posts capture `this`.
// It may be destroyed inside or after its on_closed, or never closed only with its executor not run again (its
// destroyed edge alone would be safe to deliver: it captures none of the node); inside any other of its own callbacks
// that is undefined (PLEXUS_AFFINITY_CHECKS aborts it inside its subscription deliveries).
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
    basic_node(executor_type executor, discovery::discovery &disc, const plexus::node_id &id, Transports &...transports, const node_options &opts);

    basic_node(executor_type executor, discovery::discovery &disc, std::string_view name, Transports &...transports, const node_options &opts);

    basic_node(const basic_node &)            = delete;
    basic_node &operator=(const basic_node &) = delete;
    basic_node(basic_node &&)                 = delete;
    basic_node &operator=(basic_node &&)      = delete;

    ~basic_node();

    // Withdraws the node from discovery and closes every session, channel, transport, timer and pending call it holds
    // without arming a redial. on_closed then fires once, posted, after the last of them has completed. A throw from the
    // discovery's stop() is rethrown only after the rest of the close has run.
    void close()
    {
        affine("close");
        m_close_sequence.close(m_engine, m_peer_watch, m_discovery, m_self_delivery.route(), m_id);
    }

    // A handler installed after the node settled is posted when installed; a delivered notification never repeats.
    void on_closed(plexus::detail::move_only_function<void()> cb)
    {
        affine("on_closed");
        m_close_sequence.on_closed(std::move(cb));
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
        return m_relay_posture.check(m_engine, m_id, m_logger);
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
                               .object_dispatch_mismatch = m_dispatch.mismatches(),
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
    using peer_watch = detail::peer_watch<basic_node, detail::discovery_binding<engine_type>>;

    static constexpr bool k_has_self_loopback = detail::pack_has_intra_node<policy_type, Transports...>;

    // Without an intra-node transport, an shm member self-delivers same-node publishes over a node-local self-ring.
    static constexpr bool k_has_shm_self_carrier = !k_has_self_loopback && detail::pack_has_shm_member<Transports...>;
    static_assert(!(k_has_self_loopback && k_has_shm_self_carrier), "a node installs at most one self-route carrier (intra-node OR shm self-ring), never both");
    static_assert(detail::shm_member_count<Transports...> <= 1, "a node composes at most one shared-memory member");

    using same_host      = detail::node_same_host<engine_transport, (sizeof...(Transports) > 1)>;
    using self_delivery  = detail::node_self_delivery<policy_type, engine_type, same_host, k_has_self_loopback, k_has_shm_self_carrier>;
    using endpoint_seams = detail::node_endpoint_seams<policy_type, engine_type, same_host, self_delivery, k_has_shm_self_carrier>;

    plexus::node_id m_id;
    executor_type m_executor;
    // Declared immediately ABOVE m_logger so it is fully constructed before resolve_logger binds
    // either reference in the init list when no logger is supplied.
    log::null_logger m_default_logger;
    log::logger &m_logger;
    detail::node_relay_posture<engine_type> m_relay_posture;
    std::string m_service_name;
    wire_crypto_position m_wire_crypto_position;
    detail::node_close_sequence<policy_type, engine_type> m_close_sequence;

    // The non-movable mux is never a prvalue, so the empty single-transport glue keeps its
    // zero-size overlap as an empty member.
    PLEXUS_NO_UNIQUE_ADDRESS detail::node_mux_glue<Transports...> m_glue;

    same_host m_same_host;

    // The engine's fan-out holds this watch, which calls m_discovery; the close sequence removes it, on close or in the
    // destructor body, before any member is destroyed.
    peer_watch m_peer_watch;
    detail::subscription_table m_subscriptions;
    detail::node_object_dispatch m_dispatch;

    detail::local_presence<engine_type> m_presence;

    // Declared before m_engine so the self channel outlives the registry references that hold it; it binds the engine
    // before the engine is built and first reaches it from the constructor body.
    self_delivery m_self_delivery;

    // Declared before the engine, whose sessions hold a pointer to its attach gate.
    detail::node_security m_security;
    engine_type m_engine;
    detail::discovery_binding<engine_type> m_discovery;
    endpoint_seams m_seams;

    void affine(const char *member) const noexcept;

    io::endpoint_seam endpoint_seam_for() noexcept
    {
        return m_seams.table();
    }
};

template<typename Policy, typename... Transports>
using node = basic_node<Policy, Transports...>;

}

#include "plexus/impl/node.h"

#endif
