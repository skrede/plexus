#ifndef HPP_GUARD_PLEXUS_IO_DETAIL_INBOUND_CONTROL_H
#define HPP_GUARD_PLEXUS_IO_DETAIL_INBOUND_CONTROL_H

#include "plexus/io/detail/session_events.h"
#include "plexus/io/detail/control_consumers.h"
#include "plexus/io/detail/inbound_forwarded.h"
#include "plexus/io/detail/peer_report_consumers.h"

#include "plexus/io/companion_event.h"
#include "plexus/io/upgrade_channel.h"
#include "plexus/io/message_forwarder.h"
#include "plexus/io/subscribe_qos_wire.h"

#include "plexus/graph/topic_record.h"

#include "plexus/wire/frame.h"
#include "plexus/wire/companion.h"
#include "plexus/wire/subscribe.h"
#include "plexus/wire/fetch_latched.h"
#include "plexus/wire/topic_declaration.h"

#include "plexus/policy.h"

#include <span>
#include <cstddef>
#include <cstdint>
#include <optional>
#include <string_view>

namespace plexus::io {

template<typename Policy>
    requires plexus::Policy<Policy>
class peer_session;

}

namespace plexus::io::detail {

// The three wire states collapse to the schema's reserved optional: no assertion is nullopt, and a
// declared type keeps its id whatever the name — an empty name is a type declared without one.
inline std::optional<std::uint64_t> declared_id(const wire::topic_declaration &td)
{
    return td.state == wire::type_state::undeclared ? std::nullopt : std::optional{td.type_id};
}

// The declared flag, not the id, gates the graph: the type assertion is independent of the numeric
// token the fan-out matches on.
inline std::optional<std::uint64_t> declared_id(const wire::subscribe_request &req)
{
    return req.type_declared ? std::optional{req.type_hash} : std::nullopt;
}

template<typename Policy>
class inbound_control
{
    using session_type = peer_session<Policy>;

public:
    inbound_control(session_type &session, session_events<Policy> &events, inbound_forwarded<Policy> &forwarded, message_forwarder<Policy> &messages)
            : m_session(session)
            , m_events(events)
            , m_messages(messages)
            , m_forwarded(forwarded)
    {
    }

    inbound_control(const inbound_control &)            = delete;
    inbound_control &operator=(const inbound_control &) = delete;

    void register_control_consumers(control_consumers &consumers)
    {
        consumers.on_subscribe([this](std::span<const std::byte> inner) { on_subscribe_received(inner); });
        consumers.on_declare([this](std::span<const std::byte> inner) { on_declare_received(inner); });
        consumers.on_peer_report([this](std::span<const std::byte> inner) { on_peer_report_received(inner); });
        consumers.on_forwarded([this](std::span<const std::byte> inner) { on_forwarded_received(inner); });
        consumers.on_fetch_latched([this](std::span<const std::byte> inner) { on_fetch_latched_received(inner); });
        register_companion_consumers(consumers);
    }

private:
    session_type &m_session;
    session_events<Policy> &m_events;
    message_forwarder<Policy> &m_messages;
    inbound_forwarded<Policy> &m_forwarded;

    // The edge is attributed to the identity the handshake proved, NOT to the slot's key: an accepted
    // session's slot carries a provisional id minted before the peer spoke, and a pair that both dials
    // and accepts holds two sessions. Keying on the proven identity collapses both onto the one
    // participant the awareness table also names, so an edge is never attributed to a peer that no
    // enumeration lists.
    void fold_topic_edge(std::string_view topic, std::string_view type_name, std::optional<std::uint64_t> type_id, graph::topic_role role)
    {
        m_messages.hooks().note_topic_edge(graph::topic_edge{m_session.status().peer_identity(), topic, type_name, type_id, role});
    }

    void on_subscribe_received(std::span<const std::byte> inner)
    {
        auto req = wire::decode_subscribe_request(inner);
        if(!req)
            return m_events.report_malformed();
        // type_hash == 0 is the undeclared-type sentinel: lift it to nullopt so an undeclared
        // subscriber is never refused.
        std::optional<std::uint64_t> subscriber_type_id;
        if(req->type_hash != 0)
            subscriber_type_id = req->type_hash;
        const subscriber_qos sub_qos = req->has_qos ? from_wire_region(req->qos) : subscriber_qos{};
        m_messages.admission().attach_for_fanout(m_session.status().msg_peer(), req->fqn, subscriber_type_id, sub_qos);
        // The response's send may have ended the session, whose topics left the graph with it.
        if(m_session.status().is_complete())
            fold_topic_edge(req->fqn, req->type_name, declared_id(*req), graph::topic_role::subscriber);
    }

    void on_declare_received(std::span<const std::byte> inner)
    {
        if(auto td = wire::decode_topic_declaration(inner))
            fold_topic_edge(td->fqn, td->type_name, declared_id(*td), graph::topic_role::publisher);
        else
            m_events.report_malformed();
    }

    // The reporter is the handshake-proven sender, distinct from the report's origin.
    void on_peer_report_received(std::span<const std::byte> inner)
    {
        if(!ingest_peer_report_frame(m_messages, m_session.status().peer_identity(), inner))
            m_events.report_malformed();
    }

    // The sending relay is the proven identity the admission gate keys on, distinct from the trailer
    // origin the inner frame is delivered as coming from.
    void on_forwarded_received(std::span<const std::byte> inner)
    {
        m_forwarded.deliver_forwarded_frame(m_session.status().peer_identity(), inner);
    }

    void on_fetch_latched_received(std::span<const std::byte> inner)
    {
        if(auto req = wire::decode_fetch_latched_request(inner))
            m_messages.latch().fetch_latched(m_session.status().msg_peer(), req->topic_hash, req->max_samples);
        else
            m_events.report_malformed();
    }

    // A late companion offer is heard the same way as the offer carried in the subscribe response.
    void on_companion_received(wire::msg_type type, std::span<const std::byte> inner)
    {
        if(type == wire::msg_type::companion_switch)
        {
            if(auto marker = wire::decode_companion_switch(inner))
                return m_messages.egress().note_switch(m_session.status().msg_peer(), marker->topic_hash, marker->first_sequence);
            return m_events.report_malformed();
        }
        if(type == wire::msg_type::companion_ready)
        {
            if(auto ready = wire::decode_companion_ready(inner))
                return m_messages.egress().note_companion(m_session.status().msg_peer(), ready->topic_hash, companion_event::ready, {ready->reader, ready->generation});
            return m_events.report_malformed();
        }
        const companion_event event = type == wire::msg_type::companion_offer ? companion_event::offered : companion_event::withdrawn;
        if(auto signal = wire::decode_companion(inner))
            m_messages.egress().note_companion(m_session.status().msg_peer(), signal->topic_hash, event, k_no_reader);
        else
            m_events.report_malformed();
    }

    void on_unsubscribe_received(std::span<const std::byte> inner)
    {
        if(auto req = wire::decode_unsubscribe_request(inner))
            m_messages.admission().detach_for_fanout(m_session.status().msg_peer(), m_messages.registry().fqn_for(req->topic_hash));
        else
            m_events.report_malformed();
    }

    void register_companion_consumers(control_consumers &consumers)
    {
        consumers.on_companion([this](wire::msg_type type, std::span<const std::byte> inner) { on_companion_received(type, inner); });
        consumers.on_unsubscribe([this](std::span<const std::byte> inner) { on_unsubscribe_received(inner); });
    }
};

}

#endif
