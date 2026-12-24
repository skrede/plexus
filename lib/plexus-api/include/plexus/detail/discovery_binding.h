#ifndef HPP_GUARD_PLEXUS_DETAIL_DISCOVERY_BINDING_H
#define HPP_GUARD_PLEXUS_DETAIL_DISCOVERY_BINDING_H

#include "plexus/detail/address_parse.h"
#include "plexus/detail/node_subscriptions.h"

#include "plexus/node_id.h"

#include "plexus/io/endpoint.h"
#include "plexus/io/locality.h"
#include "plexus/io/bound_endpoint.h"
#include "plexus/io/route_candidate.h"
#include "plexus/io/reliability_requirement.h"

#include "plexus/log/logger.h"

#include "plexus/discovery/discovery.h"
#include "plexus/discovery/contact_card.h"

#include <string>
#include <vector>
#include <algorithm>

namespace plexus::detail {

template<typename Engine>
class discovery_binding
{
public:
    discovery_binding(Engine &engine, discovery::discovery &disc, subscription_table &subscriptions, const plexus::node_id &id, const std::string &service_name, log::logger &logger)
            : m_engine(engine)
            , m_host()
            , m_logger(logger)
            , m_id(id)
            , m_disc(disc)
            , m_service_name(service_name)
            , m_subscriptions(subscriptions)
            , m_listens()
    {
    }

    discovery_binding(const discovery_binding &)            = delete;
    discovery_binding &operator=(const discovery_binding &) = delete;

    void start()
    {
        advertise_card();
        m_disc.browse([this](const discovery::service_info &peer) { note_from_card(peer); });
        m_disc.on_withdrawn([this](const discovery::service_info &peer) { forget_from_card(peer); });
    }

    void stop()
    {
        m_disc.stop();
    }

    // A wildcard bind names no address a peer could dial, so only a concrete one sets the host.
    void note_listen(const io::bound_endpoint &bound)
    {
        if(bound.port == 0)
            return;
        if(m_host.empty() && !bound.wildcard)
            m_host = plexus::detail::host_of(bound.local.address);
        m_listens.push_back({bound.local.scheme, bound.port});
        advertise_card();
    }

    // Direct awareness entries in the awareness table's order, then the keys of complete sessions that have no direct
    // entry, in the session table's order. Caller target resolution takes the first of these with a complete session. A
    // transitively reported origin is never a target.
    template<typename Fn>
    void for_each_demand_target(Fn &&fn) const
    {
        const auto &known = m_engine.awareness().routes().peers();
        known.for_each_candidate(
                [&](const plexus::node_id &id, const auto &reach, const auto &)
                {
                    if(!reach.via)
                        fn(id);
                });
        m_engine.sessions().registry().for_each_connected(
                [&](const plexus::node_id &id, const auto &)
                {
                    if(std::ranges::none_of(known.candidates(id), [](const io::route_candidate &c) { return c.is_direct(); }))
                        fn(id);
                });
    }

    // Idempotent per (peer, fqn).
    void fan_demands_to(const plexus::node_id &id)
    {
        for(const auto &[rid, sub] : m_subscriptions.entries())
            m_engine.subscribe(id, sub.fqn, sub.qos, io::locality::any, io::reliability_requirement::any, sub.type_id, sub.type_name);
    }

private:
    Engine &m_engine;
    std::string m_host;
    log::logger &m_logger;
    const plexus::node_id &m_id;
    discovery::discovery &m_disc;
    const std::string &m_service_name;
    subscription_table &m_subscriptions;
    std::vector<discovery::listening_transport> m_listens;

    // The host is empty until the first concrete listen. A real mDNS backend fills it from the resolved
    // record; over static_discovery the node supplies it.
    void advertise_card()
    {
        if(!m_disc.advertise({m_service_name, io::endpoint{"", m_host}, discovery::assemble_contact_card(m_id, m_listens)}))
            m_logger.warn("plexus: discovery card_not_advertised");
    }

    // The card is untrusted multicast input: a malformed/missing node_id, a self card, a host-less
    // address, or no usable port key each abort without a note_peer. The first valid port key wins.
    void note_from_card(const discovery::service_info &peer)
    {
        const auto peer_id = discovery::read_node_id(peer.metadata);
        if(!peer_id || *peer_id == m_id)
            return;
        const std::string host = plexus::detail::host_of(peer.endpoint.address);
        if(host.empty())
            return;
        if(const auto ep = plexus::detail::first_port_endpoint(peer.metadata, host))
        {
            m_engine.note_peer(*peer_id, *ep);
            fan_demands_to(*peer_id);
        }
    }

    // A goodbye removes awareness only, mirroring note_from_card's id/self guards; an unknown or self id is a harmless no-op.
    void forget_from_card(const discovery::service_info &peer)
    {
        const auto peer_id = discovery::read_node_id(peer.metadata);
        if(!peer_id || *peer_id == m_id)
            return;
        m_engine.forget(*peer_id);
    }
};

}

#endif
