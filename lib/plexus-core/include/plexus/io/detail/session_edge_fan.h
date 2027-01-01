#ifndef HPP_GUARD_PLEXUS_IO_DETAIL_SESSION_EDGE_FAN_H
#define HPP_GUARD_PLEXUS_IO_DETAIL_SESSION_EDGE_FAN_H

#include "plexus/io/detail/report_intake.h"
#include "plexus/io/detail/lifecycle_announcer.h"

#include "plexus/io/known_peers.h"
#include "plexus/io/lifecycle_event.h"
#include "plexus/io/peer_liveliness.h"
#include "plexus/io/message_forwarder.h"
#include "plexus/io/liveliness_monitor.h"
#include "plexus/io/upgrade_coordinator.h"
#include "plexus/io/session_build_context.h"

#include "plexus/graph/graph_change.h"
#include "plexus/graph/topic_record.h"

#include "plexus/wire/topic_hash.h"

#include "plexus/node_id.h"

#include <string>
#include <string_view>

namespace plexus::io::detail {

template<typename Policy, typename Clock, typename LivelinessStorage, typename Directory, typename Routes, typename GraphHub, typename Relay>
class session_edge_fan
{
    using monitor_type     = liveliness_monitor<Policy, Clock, typename LivelinessStorage::monitor>;
    using arbiter_type     = peer_liveliness<typename LivelinessStorage::arbiter>;
    using coordinator_type = upgrade_coordinator<Directory, typename Policy::byte_channel_type>;
    using intake_type      = report_intake<Clock, Routes, Directory, GraphHub>;

public:
    session_edge_fan(monitor_type &monitor, coordinator_type &coordinator, arbiter_type &peer_liveliness, lifecycle_announcer<Policy> &announcer, Relay &relay, Routes &routes,
                     session_build_context<Policy> &build, Directory &directory, intake_type &report_intake, GraphHub &graph)
            : m_relay(relay)
            , m_routes(routes)
            , m_graph(graph)
            , m_directory(directory)
            , m_monitor(monitor)
            , m_report_intake(report_intake)
            , m_peer_liveliness(peer_liveliness)
            , m_coordinator(coordinator)
            , m_messages(build.messages)
            , m_announcer(announcer)
    {
        build.on_lifecycle          = [this](const lifecycle_event &ev) { dispatch_lifecycle(ev); };
        build.on_session_superseded = [this](const node_id &id, std::string_view name, std::string_view survivor) { retire_superseded(id, name, survivor); };
        m_messages.hooks().on_topic_edge([this](const graph::topic_edge &edge) { note_topic_edge(edge); });
    }

    session_edge_fan(const session_edge_fan &)            = delete;
    session_edge_fan &operator=(const session_edge_fan &) = delete;

    void dispatch_lifecycle(const lifecycle_event &ev)
    {
        // A card newer than the refused address still stands.
        if(is_misidentified_dial(ev) && !m_directory.relocating(ev.id))
            m_routes.peers().invalidate_binding(ev.id);
        feed_liveliness_session(ev);
        forget_topics_on_teardown(ev);
        if(ev.edge == lifecycle_edge::connected || ev.edge == lifecycle_edge::reconnected)
        {
            m_report_intake.reset_windows_for_reporter(ev.id);
            m_relay.on_ready(ev.id);
            // A send of the relay's replay ended the session, whose own down edge has already run, so the peer never came up.
            if(m_directory.live_session_for(ev.id) == nullptr)
                return;
        }
        if(is_session_live_edge(ev.edge))
            arm_relayed_suppression(ev.id);
        m_announcer.post_identity_edge(ev, [&directory = m_directory](std::string_view node_name) { return directory.carries_label(node_name); });
    }

    // The loser closes without an edge, so an id its survivor does not carry is announced down here.
    void retire_superseded(const node_id &id, std::string_view node_name, std::string_view survivor_name)
    {
        m_monitor.deregister_endpoint(id);
        m_coordinator.on_peer_dead(node_name);
        m_peer_liveliness.retire_session(id);
        if(node_name != survivor_name)
            m_announcer.release_identity(id, node_name);
    }

private:
    Relay &m_relay;
    Routes &m_routes;
    GraphHub &m_graph;
    Directory &m_directory;
    monitor_type &m_monitor;
    intake_type &m_report_intake;
    arbiter_type &m_peer_liveliness;
    coordinator_type &m_coordinator;
    message_forwarder<Policy> &m_messages;
    lifecycle_announcer<Policy> &m_announcer;

    static bool is_session_live_edge(lifecycle_edge edge) noexcept
    {
        return edge == lifecycle_edge::ready || edge == lifecycle_edge::connected || edge == lifecycle_edge::reconnected;
    }

    // The table copies the borrowed names in and reject-and-counts on overflow, so a peer flooding topics costs a counter,
    // never an eviction and never an abort.
    void note_topic_edge(const graph::topic_edge &edge)
    {
        m_graph.bump(m_routes.topics().upsert(edge).changed, edge.node, graph::change_kind::appeared);
        m_relay.maybe_refresh(edge.node);
    }

    void register_endpoint(const node_id &id, const std::string &node_name)
    {
        for(const auto &demand : m_messages.demand().remembered_topics(node_name))
            m_monitor.register_endpoint(id, wire::fqn_topic_hash(demand.fqn), demand.qos.requested_deadline_ns, demand.qos.requested_lease_ns);
    }

    // A down edge leaves the tables alone while another complete session for the identity survives.
    void note_identity_down(const lifecycle_event &ev)
    {
        if(m_directory.any_session_for(ev.id))
            return;
        m_monitor.deregister_endpoint(ev.id);
        m_coordinator.on_peer_dead(ev.node_name);
        m_peer_liveliness.note_session_down(ev.id, aging_now<Clock>());
    }

    // A rejected handshake is an un-established session that no disconnected edge is guaranteed to follow, so it settles
    // the peer as not alive here. A session refused before it proved an identity names node_id{}, which no table tracks.
    void feed_liveliness_session(const lifecycle_event &ev)
    {
        if(ev.id == node_id{})
            return;
        switch(ev.edge)
        {
            case lifecycle_edge::ready:
                register_endpoint(ev.id, ev.node_name);
                return m_peer_liveliness.note_session_up(ev.id);
            case lifecycle_edge::connected:
            case lifecycle_edge::reconnected:
                return m_peer_liveliness.note_session_up(ev.id);
            case lifecycle_edge::disconnected:
            case lifecycle_edge::dead:
                return note_identity_down(ev);
            case lifecycle_edge::rejected:
                if(!m_directory.any_session_for(ev.id))
                    m_peer_liveliness.note_session_down(ev.id, aging_now<Clock>());
                return;
        }
    }

    // Topic knowledge leaves with the last session that carried it, while awareness stays. The dedup windows of frames
    // the peer relayed leave too, because a relay that returns restarts its splice sequence at 0.
    void forget_topics_on_teardown(const lifecycle_event &ev)
    {
        if(ev.edge != lifecycle_edge::disconnected && ev.edge != lifecycle_edge::dead)
            return;
        typename Directory::session_type *torn = m_directory.session_for(ev.id);
        const node_id who                      = torn != nullptr && torn->status().peer_identity() != node_id{} ? torn->status().peer_identity() : ev.id;
        if(!m_directory.any_session_for(who))
        {
            m_relay.withdraw(who);
            m_relay.clear_decline(who);
            m_report_intake.mark_reports_via_unreachable(who);
            m_messages.intake().resume(who);
            m_messages.intake().dedup().reset_via(who);
            const bool changed = m_routes.topics().remove_node(who);
            m_graph.bump(changed, who, graph::change_kind::disappeared);
        }
    }

    // A direct session to a reported origin retires its relayed delivery, so a dual-homed consumer stops double-delivering.
    // A dial by endpoint reports under the endpoint's id, so the proven identity is read off the session.
    void arm_relayed_suppression(const node_id &slot_id)
    {
        typename Directory::session_type *s = m_directory.live_session_for(slot_id);
        if(s == nullptr)
            return;
        const node_id proven = s->status().peer_identity();
        if(m_routes.is_reported(proven))
            m_messages.intake().suppress(proven);
    }
};

}

#endif
