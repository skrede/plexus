#ifndef HPP_GUARD_PLEXUS_IMPL_NODE_H
#define HPP_GUARD_PLEXUS_IMPL_NODE_H

#include "plexus/io/node_name.h"
#include "plexus/io/forward_options.h"
#include "plexus/io/observation_events.h"
#include "plexus/io/transport_selector.h"

#include "plexus/detail/node_identity.h"
#include "plexus/detail/affinity_check.h"
#include "plexus/detail/node_upgrade_wiring.h"
#include "plexus/detail/node_options_resolve.h"

namespace plexus {

template<typename Profile, typename... Transports>
    requires detail::node_composition<Profile, Transports...>
basic_node<Profile, Transports...>::basic_node(executor_type executor, discovery::discovery &disc, const plexus::node_id &id, Transports &...transports, const node_options &opts)
        : m_id(id)
        , m_executor(executor)
        , m_logger(detail::resolve_logger(opts, m_default_logger))
        , m_relay_posture()
        , m_service_name(opts.name.empty() ? io::node_name_of(id) : opts.name)
        , m_wire_crypto_position(opts.wire.position)
        , m_close_sequence(executor)
        // The leaves are borrowed, never consumed: resolve_hook captures them by reference and engine_leaf reads
        // them again, so the mux constructor must not move from them.
        , m_glue([this](auto fn) { policy_type::post(m_executor, std::move(fn)); }, transports..., io::transport_selector{}, detail::resolve_hook(transports...))
        , m_same_host(detail::engine_leaf(m_glue, transports...))
        , m_peer_watch(*this, m_discovery)
        , m_dispatch(m_subscriptions)
        , m_presence()
        , m_self_delivery(executor, m_service_name, m_engine, m_same_host, m_id, m_logger, m_close_sequence.ops(), m_dispatch, m_presence, m_subscriptions)
        , m_security(detail::checked_security<engine_channel, Transports...>(opts))
        , m_engine(m_same_host.leaf(), executor, detail::make_fsm_cfg(id, opts, m_security.gate()), opts.handshake_timeout, detail::checked_reconnect(opts),
                   detail::resolved_redial_seed(id, opts), m_logger, opts.dial_eagerly, opts.max_message_bytes, opts.liveliness, opts.routes, opts.report, io::forward_options{},
                   opts.subscribe_retry, opts.dial_timeout)
        , m_discovery(m_engine, disc, m_subscriptions, m_id, m_service_name, m_logger)
        , m_seams(executor, m_engine, m_id, m_subscriptions, m_presence, m_self_delivery, m_same_host, m_discovery, opts.max_message_bytes)
{
    (detail::apply_dial_timeout(transports, opts.dial_timeout), ...);
    (detail::apply_accept_config(transports, io::accept_config{opts.handshake_timeout, opts.pending_accept_cap}), ...);
    m_dispatch.install(m_engine, m_logger);
    m_engine.observation().fanout().add(m_peer_watch);
    m_security.install(m_engine, opts);
    m_discovery.start();
    m_same_host.install_upgrade_coordinator(m_engine, m_id, opts.report.universe);
    m_self_delivery.install_loopback();
    m_engine.observation().capture().set_default(opts.capture.to_rule());
    m_engine.observation().fanout().post_participant({io::participant_edge::created, m_id});
}

template<typename Profile, typename... Transports>
    requires detail::node_composition<Profile, Transports...>
basic_node<Profile, Transports...>::basic_node(executor_type executor, discovery::discovery &disc, std::string_view name, Transports &...transports, const node_options &opts)
        : basic_node(executor, disc, detail::hash_node_id(name), transports..., opts)
{
}

template<typename Profile, typename... Transports>
    requires detail::node_composition<Profile, Transports...>
basic_node<Profile, Transports...>::~basic_node()
{
    detail::check_not_delivering(m_subscriptions.dispatching());
    m_close_sequence.withdraw_unclosed(m_engine, m_peer_watch, m_discovery, m_id);
    m_same_host.withdraw_fallback_counting();
}

template<typename Profile, typename... Transports>
    requires detail::node_composition<Profile, Transports...>
io::listen_result basic_node<Profile, Transports...>::listen(const io::endpoint &ep)
{
    affine("listen");
    io::listen_result result = m_engine.links().listen(ep);
    if(result)
        m_discovery.note_listen(*result);
    return result;
}

template<typename Profile, typename... Transports>
    requires detail::node_composition<Profile, Transports...>
void basic_node<Profile, Transports...>::affine(const char *member) const noexcept
{
    detail::check_affinity<policy_type>(m_executor, member);
}

}

#endif
