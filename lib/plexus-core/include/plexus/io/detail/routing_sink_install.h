#ifndef HPP_GUARD_PLEXUS_IO_DETAIL_ROUTING_SINK_INSTALL_H
#define HPP_GUARD_PLEXUS_IO_DETAIL_ROUTING_SINK_INSTALL_H

#include "plexus/io/locality.h"
#include "plexus/io/observer.h"
#include "plexus/io/liveness_event.h"
#include "plexus/io/routing_engine.h"
#include "plexus/io/companion_event.h"
#include "plexus/io/lifecycle_event.h"
#include "plexus/io/upgrade_channel.h"
#include "plexus/io/demand_transition.h"
#include "plexus/io/peer_liveliness_event.h"

#include "plexus/graph/graph_change.h"
#include "plexus/graph/topic_record.h"

#include "plexus/wire/topic_hash.h"
#include "plexus/wire/peer_report.h"
#include "plexus/wire/topic_declaration.h"

#include "plexus/policy.h"
#include "plexus/node_id.h"

#include <span>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <string_view>
#include <system_error>

namespace plexus::io {

// The coordinator's re-attempts share one engine timer whose every wait is one operation of the engine; a closing engine
// arms no wait, and a wait that completes once it is closing re-attempts nothing.
template<typename Policy, typename Transport, typename Clock, typename Peers, typename Topics, typename Liveliness, typename GraphLog, typename Emitter, typename Splice>
    requires plexus::Policy<Policy> && transport_backend<Transport, Policy>
void routing_engine<Policy, Transport, Clock, Peers, Topics, Liveliness, GraphLog, Emitter, Splice>::install_upgrade_retry()
{
    m_coordinator.set_retry_scheduler(
            [this](std::chrono::milliseconds delay)
            {
                if(m_ops.closing())
                    return;
                m_retry_timer.expires_after(delay);
                m_ops.begin();
                m_retry_timer.async_wait(
                        [this](std::error_code ec)
                        {
                            m_ops.end();
                            if(!ec && !m_ops.closing())
                                m_coordinator.on_retry_due();
                        });
            });
}

// A peer's word about a lane reaches the coordinator, and the coordinator's answers leave through that peer's session,
// which carries them only once complete. A lane's channel leaves the forwarder before the coordinator destroys it.
template<typename Policy, typename Transport, typename Clock, typename Peers, typename Topics, typename Liveliness, typename GraphLog, typename Emitter, typename Splice>
    requires plexus::Policy<Policy> && transport_backend<Transport, Policy>
void routing_engine<Policy, Transport, Clock, Peers, Topics, Liveliness, GraphLog, Emitter, Splice>::install_companion_sinks()
{
    m_messages.egress().on_companion({.event_cb = [this](std::string_view node_name, std::string_view fqn, companion_event event, reader_claim reader)
                                      { m_coordinator.on_companion(node_name, fqn, event, reader); },
                                      .switch_cb = [this](std::string_view node_name, std::string_view fqn, std::uint64_t first) { m_coordinator.on_switch(node_name, fqn, first); },
                                      .place_cb  = [this](std::string_view fqn, reader_claim reader) { return m_coordinator.place(fqn, reader); },
                                      .offer_cb  = [this](std::string_view node_name, std::string_view fqn) { return m_coordinator.offer_for(node_name, fqn); },
                                      .lane_cb   = [this](std::string_view fqn) { return m_coordinator.lane_for(fqn); }});
    m_messages.egress().on_companion_route([this](std::string_view node_name, std::string_view fqn, std::size_t bytes) { return m_coordinator.companion_for(node_name, fqn, bytes); });
    m_coordinator.on_lane_released([this](channel_type &channel) { m_messages.forget_channel(channel); });
    m_coordinator.on_companion_send(
            [this](std::string_view node_name, std::string_view fqn, companion_event event, reader_claim reader)
            {
                const auto *session = m_registry.directory().session_for_name(node_name);
                if(session != nullptr && session->is_complete())
                    m_messages.send_companion(session->msg_peer(), fqn, event, reader);
            });
}

template<typename Policy, typename Transport, typename Clock, typename Peers, typename Topics, typename Liveliness, typename GraphLog, typename Emitter, typename Splice>
    requires plexus::Policy<Policy> && transport_backend<Transport, Policy>
void routing_engine<Policy, Transport, Clock, Peers, Topics, Liveliness, GraphLog, Emitter, Splice>::install_heartbeat_hooks()
{
    // A received heartbeat asserts session presence AND refreshes the peer's discovery TTL, so an
    // actively-heartbeating peer never ages out of awareness even if its multicast announces lapse;
    // refresh is a no-op for a peer that is not currently known, inventing no awareness.
    m_build.on_stamp_seen = [this](const node_id &ep)
    {
        m_monitor.stamp_seen(ep);
        m_routes.peers().refresh(ep, detail::aging_now<Clock>());
        m_peer_liveliness.note_heartbeat(ep, detail::aging_now<Clock>());
    };
    // A peer's heartbeat also carries its cooperative decline posture; the engine honors the transition
    // (withdraw an emitted report / re-lift on un-decline), a no-op on a non-relay node's null twin.
    m_build.on_decline_seen = [this](const node_id &ep, bool declines) { m_relay.note_decline(ep, declines); };
    m_monitor.on_liveness([this](const liveness_event &ev) { m_fanout.post_counted([this, ev](auto &) { fan_liveness(ev); }); });
    m_peer_liveliness.on_verdict([this](const peer_liveliness_event &ev) { m_fanout.post_liveliness(ev); });
}

template<typename Policy, typename Transport, typename Clock, typename Peers, typename Topics, typename Liveliness, typename GraphLog, typename Emitter, typename Splice>
    requires plexus::Policy<Policy> && transport_backend<Transport, Policy>
void routing_engine<Policy, Transport, Clock, Peers, Topics, Liveliness, GraphLog, Emitter, Splice>::install_routing_sinks()
{
    m_links.attach_transport();
    m_build.on_lifecycle          = [&fan = m_session_edge_fan](const lifecycle_event &ev) { fan.dispatch_lifecycle(ev); };
    m_build.on_frame_dropped      = m_sinks.make_drop_sink();
    m_build.on_relabel            = [this](channel_type &ch, const node_id &id) { m_sinks.wire_channel_peer_sinks(ch, id); };
    m_build.on_session_superseded = [&fan = m_session_edge_fan](const node_id &id, std::string_view name, std::string_view survivor) { fan.retire_superseded(id, name, survivor); };
    m_messages.egress().on_drop(m_sinks.make_drop_sink());
    // The data-path observation sinks post a snapshot on the borrowed executor, never inline from
    // the per-publish loop (the DoS-amplifier guard).
    m_messages.publisher().on_published(m_sinks.make_publish_sink());
    m_messages.fan().on_delivered(m_sinks.make_deliver_sink());
    m_messages.events().on_qos_change(m_sinks.make_qos_change_sink());
    m_messages.events().on_demand_transition([this](std::string_view node_name, std::string_view fqn, demand_transition dir, demand_role role)
                                             { m_coordinator.on_edge(node_name, fqn, dir, role); });
    install_companion_sinks();
    m_messages.publisher().set_capture_wants_payload([this](std::uint64_t hash) { return m_capture.wants_payload(hash, wire::now_timestamp_ns()); });
    // The table copies the borrowed names in and reject-and-counts on overflow, so a peer flooding
    // topics costs a counter, never an eviction and never an abort.
    m_messages.hooks().on_topic_edge(
            [this](const graph::topic_edge &edge)
            {
                m_graph.bump(m_routes.topics().upsert(edge).changed, edge.node, graph::change_kind::appeared);
                m_relay.maybe_refresh(edge.node);
            });
    // The receive half of transitive propagation: a decoded peer_report about a third-party origin
    // enters the engine gate chain (origin-universe fail-closed, self-guard, hop budget, per-origin
    // dedup) before any awareness mutation.
    m_messages.hooks().on_peer_report([this](const node_id &reporter, const wire::peer_report &pr) { ingest_peer_report(reporter, pr); });
    // A local declaration reaches every peer already listening; an incomplete session would lose
    // the frame, so the ones still handshaking are caught by the replay their completion runs.
    m_messages.hooks().on_declaration([this](const wire::topic_declaration &td) { m_registry.for_each_connected([&td](const node_id &, session_type &s) { s.declare(td); }); });
    m_procedures.on_rpc_call(m_sinks.make_rpc_sink(&observer::on_rpc_call));
    m_procedures.on_rpc_serve(m_sinks.make_rpc_sink(&observer::on_rpc_serve));
    m_procedures.on_rpc_reply(m_sinks.make_rpc_sink(&observer::on_rpc_reply));
    // The by-destination rpc re-resolution seam, installed on EVERY engine (a request/response leg is
    // not relay-profile-gated): the caller's forwarded request and the responder's forwarded reply emit
    // as this node's identity through the procedure forwarder, while a transiting relay hop preserves the
    // frame's origin through the message forwarder — both re-resolving the destination via route_select.
    m_procedures.on_forward_rpc([this](const node_id &destination, std::span<const std::byte> frame)
                                { return m_sequencer.forward(*this, m_build.fsm_cfg.self_id, destination, 0, frame); });
    m_messages.hooks().on_forward_rpc([this](const node_id &origin, const node_id &destination, std::uint8_t hop, std::span<const std::byte> frame)
                                      { return m_sequencer.forward(*this, origin, destination, hop, frame); });
    m_messages.delivery().set_on_data_stamp([this](const node_id &ep, std::uint64_t topic_hash) { m_monitor.stamp_data(ep, topic_hash); });
    install_heartbeat_hooks();
    m_monitor.on_tick_action([this, last_emit_ns = std::uint64_t{0}]() mutable { engine_tick(last_emit_ns); });
    m_monitor.start();
    install_upgrade_retry();
    m_relay.install(m_coordinator);
}

}

#endif
