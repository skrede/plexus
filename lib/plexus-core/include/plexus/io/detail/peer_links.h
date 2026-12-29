#ifndef HPP_GUARD_PLEXUS_IO_DETAIL_PEER_LINKS_H
#define HPP_GUARD_PLEXUS_IO_DETAIL_PEER_LINKS_H

#include "plexus/io/detail/pending_ops.h"
#include "plexus/io/detail/observation_sinks.h"
#include "plexus/io/detail/peer_session_claim.h"

#include "plexus/io/endpoint.h"
#include "plexus/io/io_error.h"
#include "plexus/io/node_name.h"
#include "plexus/io/dial_token.h"
#include "plexus/io/endpoint_id.h"
#include "plexus/io/bound_endpoint.h"
#include "plexus/io/message_forwarder.h"

#include "plexus/wire/topic_declaration.h"

#include "plexus/node_id.h"

#include <memory>
#include <utility>

namespace plexus::io::detail {

template<typename Policy, typename Transport, typename Registry, typename Routes>
class peer_links
{
    using channel_type = typename Policy::byte_channel_type;
    using session_type = typename Registry::session_type;

public:
    peer_links(Transport &transport, Registry &registry, const Routes &routes, observation_sinks<Policy> &sinks, message_forwarder<Policy> &messages, bool dial_eagerly)
            : m_dial_eagerly(dial_eagerly)
            , m_transport_closing(false)
            , m_registry(registry)
            , m_routes(routes)
            , m_transport(transport)
            , m_sinks(sinks)
    {
        attach_transport();
        // A local declaration reaches every peer already listening; an incomplete session would lose the frame, so the ones
        // still handshaking are caught by the replay their completion runs.
        messages.hooks().on_declaration([&registry = m_registry](const wire::topic_declaration &td)
                                        { registry.for_each_connected([&td](const node_id &, session_type &s) { s.declare(td); }); });
    }

    peer_links(const peer_links &)            = delete;
    peer_links &operator=(const peer_links &) = delete;

    listen_result listen(const endpoint &ep)
    {
        return m_transport.listen(ep);
    }

    void close_transport(pending_ops &owner)
    {
        owner.begin();
        m_transport_closing = true;
        m_transport.on_closed(
                [this, &owner]
                {
                    m_transport_closing = false;
                    owner.end();
                });
        m_transport.close();
    }

    void detach_transport()
    {
        m_transport.on_accepted(nullptr);
        m_transport.on_dialed(nullptr);
        m_transport.on_dial_failed(nullptr);
        m_transport.on_closed(nullptr);
    }

    // Once the transport has reported its close, it may carry a later owner's handler.
    void withdraw_closed()
    {
        if(m_transport_closing)
            m_transport.on_closed(nullptr);
    }

    void reach_peer(const node_id &id)
    {
        if(m_registry.directory().is_connected(id) || m_registry.directory().any_session_for(id))
            return;
        auto ep = m_routes.peers().dial_target(id);
        if(!ep)
            return;
        if(m_registry.ensure_slot(id, *ep, node_name_of(id)) == slot_claim::endpoint_claimed || has_live_session(id))
            return;
        // A driver that gave up waits for a card or an explicit dial; wanting the peer is no news of it.
        if(auto &driver = m_registry.driver_for(id); !driver.is_surrendered())
            driver.start();
    }

    void note_card(const node_id &id)
    {
        if(const auto ep = m_routes.peers().dial_target(id))
            m_registry.directory().note_card(id, *ep);
    }

    void reach_if_eager(const node_id &id)
    {
        if(m_dial_eagerly)
            reach_peer(id);
    }

    // For an endpoint discovery cannot advertise (a serial port, a pre-known socket): the slot runs under a stable id
    // minted from the endpoint and stays under it after the handshake names the real peer.
    void dial_endpoint(const endpoint &ep)
    {
        const auto id = endpoint_id(ep);
        if(m_registry.directory().is_connected(id))
            return;
        if(m_registry.ensure_slot(id, ep, node_name_of(id)) == slot_claim::endpoint_claimed || has_live_session(id))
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
    bool m_dial_eagerly;
    bool m_transport_closing;
    Registry &m_registry;
    const Routes &m_routes;
    Transport &m_transport;
    observation_sinks<Policy> &m_sinks;

    void attach_transport()
    {
        m_transport.on_dialed([this](std::unique_ptr<channel_type> ch, const endpoint &ep, dial_token = {}) { on_dialed(std::move(ch), ep); });
        m_transport.on_accepted([this](std::unique_ptr<channel_type> ch) { on_accepted(std::move(ch)); });
        m_transport.on_dial_failed([this](const endpoint &ep, io_error e, dial_token = {}) { m_registry.notify_dial_failed(ep, e); });
    }

    // A session not yet torn down owns the slot, so starting the driver would tear it down. A driver that will not redial
    // yields the slot to a fresh start; a forget reaches this only mid-handshake, since both callers stop first on a
    // complete session.
    bool has_live_session(const node_id &id)
    {
        auto *s       = m_registry.directory().session_for(id);
        const auto &d = m_registry.driver_for(id);
        return s != nullptr && !s->pending().closing() && !d.redial_denied() && !d.is_surrendered();
    }

    void on_dialed(std::unique_ptr<channel_type> channel, const endpoint &dialed)
    {
        m_sinks.wire_channel_drop(*channel);
        m_sinks.wire_channel_peer_sinks(*channel, m_registry.directory().id_for_endpoint(dialed).value_or(node_id{}));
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
