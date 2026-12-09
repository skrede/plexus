#ifndef HPP_GUARD_PLEXUS_IO_DETAIL_PEER_LINKS_H
#define HPP_GUARD_PLEXUS_IO_DETAIL_PEER_LINKS_H

#include "plexus/io/detail/observation_sinks.h"
#include "plexus/io/detail/routing_session_scan.h"

#include "plexus/io/endpoint.h"
#include "plexus/io/io_error.h"
#include "plexus/io/node_name.h"
#include "plexus/io/endpoint_id.h"

#include "plexus/node_id.h"

#include <memory>
#include <utility>

namespace plexus::io::detail {

template<typename Policy, typename Transport, typename Registry, typename Routes>
class peer_links
{
    using channel_type = typename Policy::byte_channel_type;

public:
    peer_links(Transport &transport, Registry &registry, const Routes &routes, observation_sinks<Policy> &sinks)
            : m_registry(registry)
            , m_routes(routes)
            , m_transport(transport)
            , m_sinks(sinks)
    {
    }

    peer_links(const peer_links &)            = delete;
    peer_links &operator=(const peer_links &) = delete;

    void attach_transport()
    {
        m_transport.on_dialed([this](std::unique_ptr<channel_type> ch, const endpoint &ep) { on_dialed(std::move(ch), ep); });
        m_transport.on_accepted([this](std::unique_ptr<channel_type> ch) { on_accepted(std::move(ch)); });
        m_transport.on_dial_failed([this](const endpoint &ep, io_error) { m_registry.notify_dial_failed(ep); });
    }

    void detach_transport()
    {
        m_transport.on_accepted(nullptr);
        m_transport.on_dialed(nullptr);
        m_transport.on_dial_failed(nullptr);
    }

    void reach_peer(const node_id &id)
    {
        if(m_registry.is_connected(id) || detail::any_session_for(m_registry, id))
            return;
        auto ep = m_routes.peers().dial_target(id);
        if(!ep)
            return;
        if(!m_registry.ensure_slot(id, *ep, node_name_of(id)) || has_live_session(id))
            return;
        m_registry.driver_for(id).start();
    }

    void dial_endpoint(const endpoint &ep)
    {
        const auto id = endpoint_id(ep);
        if(m_registry.is_connected(id))
            return;
        if(!m_registry.ensure_slot(id, ep, node_name_of(id)) || has_live_session(id))
            return;
        m_registry.driver_for(id).start();
    }

    // Only the slot dial() keyed by the endpoint's own id answers, the one dial() itself consults, so an endpoint reached
    // through discovery or never dialed is left alone even when another slot shares it.
    void hang_up_endpoint(const endpoint &ep)
    {
        m_registry.hang_up(endpoint_id(ep));
    }

private:
    Registry &m_registry;
    const Routes &m_routes;
    Transport &m_transport;
    observation_sinks<Policy> &m_sinks;

    // A session not yet torn down owns the slot, so starting the driver would tear it down. A driver that will not redial
    // yields the slot to a fresh start; a forget reaches this only mid-handshake, since both callers stop first on a
    // complete session.
    bool has_live_session(const node_id &id)
    {
        auto *s       = m_registry.session_for(id);
        const auto &d = m_registry.driver_for(id);
        return s != nullptr && !s->pending().closing() && !d.redial_denied() && !d.is_surrendered();
    }

    void on_dialed(std::unique_ptr<channel_type> channel, const endpoint &dialed)
    {
        m_sinks.wire_channel_drop(*channel);
        m_sinks.wire_channel_peer_sinks(*channel, m_registry.id_for_endpoint(dialed).value_or(node_id{}));
        m_registry.build_session_for_endpoint(dialed, std::move(channel));
    }

    void on_accepted(std::unique_ptr<channel_type> channel)
    {
        m_sinks.wire_channel_drop(*channel);
        m_registry.accept_session(std::move(channel), [this](channel_type &ch, const node_id &peer) { m_sinks.wire_channel_peer_sinks(ch, peer); });
    }
};

}

#endif
