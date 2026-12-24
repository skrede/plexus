#ifndef HPP_GUARD_PLEXUS_IO_IMPL_ROUTING_ENGINE_H
#define HPP_GUARD_PLEXUS_IO_IMPL_ROUTING_ENGINE_H

#include "plexus/io/node_name.h"
#include "plexus/io/known_peers.h"

#include <utility>

namespace plexus::io {

template<typename Policy, typename Transport, typename Clock, typename PeerStorage, typename TopicStorage, typename LivelinessStorage, typename GraphChangeLog,
         typename PeerReportEmitter, typename ForwardSplice>
    requires plexus::Policy<Policy> && transport_backend<Transport, Policy>
routing_engine<Policy, Transport, Clock, PeerStorage, TopicStorage, LivelinessStorage, GraphChangeLog, PeerReportEmitter, ForwardSplice>::routing_engine(
        Transport &transport, executor_type executor, const handshake_fsm_config &fsm_cfg, std::chrono::nanoseconds handshake_timeout, const reconnect_options &redial,
        std::uint64_t redial_seed, log::logger &logger, bool dial_eagerly, std::size_t global_default, io::liveliness_options live, io::route_options routes,
        const io::report_options &report, const io::forward_options &forward, const io::subscribe_retry_options &subscribe_retry, std::chrono::nanoseconds dial_timeout)
        : m_ops()
        , m_observation(executor, m_ops, live)
        , m_messages(logger, global_default)
        , m_procedures(executor, handshake_timeout, logger)
        , m_sessions(transport, executor, fsm_cfg, handshake_timeout, m_messages, m_procedures, redial, redial_seed, logger, routes.usage == route_usage::never, subscribe_retry,
                     dial_timeout, m_observation)
        , m_awareness(*this, routes, report, forward, m_messages, m_sessions, m_observation, m_ops)
        , m_links(transport, m_sessions.registry(), m_awareness.routes(), m_sessions.sinks(), m_messages, dial_eagerly)
        , m_upgrade(executor, m_ops, m_messages, m_sessions.directory(), m_awareness.relay())
        , m_sweep(executor, m_sessions.registry(), m_awareness.relay(), m_awareness.routes(), m_observation.arbiter(), m_observation.graph(), live, m_sessions.build(),
                  m_observation.fanout())
        , m_edges(m_sweep.monitor(), m_upgrade.coordinator(), m_observation.arbiter(), m_observation.announcer(), m_awareness.relay(), m_awareness.routes(), m_sessions.build(),
                  m_sessions.directory(), m_awareness.report_intake(), m_observation.graph())
{
}

template<typename Policy, typename Transport, typename Clock, typename PeerStorage, typename TopicStorage, typename LivelinessStorage, typename GraphChangeLog,
         typename PeerReportEmitter, typename ForwardSplice>
    requires plexus::Policy<Policy> && transport_backend<Transport, Policy>
routing_engine<Policy, Transport, Clock, PeerStorage, TopicStorage, LivelinessStorage, GraphChangeLog, PeerReportEmitter, ForwardSplice>::~routing_engine()
{
    // close() detached first, and a transport that has reported its close may since carry another owner's sinks. One that
    // still owes the report holds the engine's handler, which is withdrawn.
    if(m_ops.closing())
        m_links.withdraw_closed();
    else
        m_links.detach_transport();
}

template<typename Policy, typename Transport, typename Clock, typename PeerStorage, typename TopicStorage, typename LivelinessStorage, typename GraphChangeLog,
         typename PeerReportEmitter, typename ForwardSplice>
    requires plexus::Policy<Policy> && transport_backend<Transport, Policy>
void routing_engine<Policy, Transport, Clock, PeerStorage, TopicStorage, LivelinessStorage, GraphChangeLog, PeerReportEmitter, ForwardSplice>::close()
{
    if(m_ops.closing())
        return;
    // The sequence is itself one operation, so nothing it completes synchronously settles the engine before it ends, and a
    // completion that closes again finds the engine closing. With its callbacks detached first, whatever the closing
    // transport still completes or fails reaches no slot: the transport retires it. The liveliness tick, the pending
    // calls, each slot and the transport's close count as one operation of the engine until they hold nothing.
    m_ops.begin();
    m_ops.close();
    m_links.detach_transport();
    detail::hold_until_settled(m_ops, m_sweep.monitor().pending());
    m_sweep.monitor().shutdown();
    detail::hold_until_settled(m_ops, m_procedures.pending());
    m_procedures.close();
    m_upgrade.cancel_retry();
    m_sessions.registry().close(m_ops);
    m_links.close_transport(m_ops);
    m_ops.end();
}

template<typename Policy, typename Transport, typename Clock, typename PeerStorage, typename TopicStorage, typename LivelinessStorage, typename GraphChangeLog,
         typename PeerReportEmitter, typename ForwardSplice>
    requires plexus::Policy<Policy> && transport_backend<Transport, Policy>
void routing_engine<Policy, Transport, Clock, PeerStorage, TopicStorage, LivelinessStorage, GraphChangeLog, PeerReportEmitter, ForwardSplice>::note_peer(const node_id &id,
                                                                                                                                                         const endpoint &ep)
{
    note_peer(id, ep, detail::aging_now<Clock>());
}

template<typename Policy, typename Transport, typename Clock, typename PeerStorage, typename TopicStorage, typename LivelinessStorage, typename GraphChangeLog,
         typename PeerReportEmitter, typename ForwardSplice>
    requires plexus::Policy<Policy> && transport_backend<Transport, Policy>
void routing_engine<Policy, Transport, Clock, PeerStorage, TopicStorage, LivelinessStorage, GraphChangeLog, PeerReportEmitter, ForwardSplice>::note_peer(const node_id &id,
                                                                                                                                                         const endpoint &ep,
                                                                                                                                                         std::uint64_t now)
{
    m_awareness.note_peer(id, ep, now);
    m_links.note_card(id);
    m_links.reach_if_eager(id);
}

template<typename Policy, typename Transport, typename Clock, typename PeerStorage, typename TopicStorage, typename LivelinessStorage, typename GraphChangeLog,
         typename PeerReportEmitter, typename ForwardSplice>
    requires plexus::Policy<Policy> && transport_backend<Transport, Policy>
void routing_engine<Policy, Transport, Clock, PeerStorage, TopicStorage, LivelinessStorage, GraphChangeLog, PeerReportEmitter, ForwardSplice>::forget(const node_id &id)
{
    m_awareness.forget(id, m_sessions.registry());
}

template<typename Policy, typename Transport, typename Clock, typename PeerStorage, typename TopicStorage, typename LivelinessStorage, typename GraphChangeLog,
         typename PeerReportEmitter, typename ForwardSplice>
    requires plexus::Policy<Policy> && transport_backend<Transport, Policy>
void routing_engine<Policy, Transport, Clock, PeerStorage, TopicStorage, LivelinessStorage, GraphChangeLog, PeerReportEmitter, ForwardSplice>::subscribe(const node_id &id,
                                                                                                                                                         std::string_view fqn,
                                                                                                                                                         locality reach_mask,
                                                                                                                                                         reliability_requirement require)
{
    subscribe(id, fqn, subscriber_qos{}, reach_mask, require);
}

template<typename Policy, typename Transport, typename Clock, typename PeerStorage, typename TopicStorage, typename LivelinessStorage, typename GraphChangeLog,
         typename PeerReportEmitter, typename ForwardSplice>
    requires plexus::Policy<Policy> && transport_backend<Transport, Policy>
void routing_engine<Policy, Transport, Clock, PeerStorage, TopicStorage, LivelinessStorage, GraphChangeLog, PeerReportEmitter, ForwardSplice>::subscribe(
        const node_id &id, std::string_view fqn, const subscriber_qos &qos, locality reach_mask, reliability_requirement require, std::optional<std::uint64_t> type_id,
        std::string_view type_name)
{
    if(!m_awareness.admits(id, reach_mask, require))
        return;
    m_links.reach_peer(id);

    m_messages.demand().record(node_name_of(id), fqn, qos, type_id, type_name);
    auto *session = m_sessions.directory().live_session_for(id);
    if(session != nullptr)
        session->subscribe(fqn, qos, type_id, type_name);
}

template<typename Policy, typename Transport, typename Clock, typename PeerStorage, typename TopicStorage, typename LivelinessStorage, typename GraphChangeLog,
         typename PeerReportEmitter, typename ForwardSplice>
    requires plexus::Policy<Policy> && transport_backend<Transport, Policy>
void routing_engine<Policy, Transport, Clock, PeerStorage, TopicStorage, LivelinessStorage, GraphChangeLog, PeerReportEmitter, ForwardSplice>::call(
        const node_id &id, std::string_view fqn, std::span<const std::byte> param, typename procedure_forwarder<Policy>::on_response_fn on_response,
        std::optional<std::chrono::nanoseconds> deadline)
{
    m_links.reach_peer(id);
    auto *session = m_sessions.directory().live_session_for(id);
    if(session != nullptr)
        m_procedures.call(session->status().rpc_peer(), fqn, param, std::move(on_response), deadline, session->status().session_id());
    else
        m_procedures.forward_call(id, fqn, param, std::move(on_response), deadline);
}

template<typename Policy, typename Transport, typename Clock, typename PeerStorage, typename TopicStorage, typename LivelinessStorage, typename GraphChangeLog,
         typename PeerReportEmitter, typename ForwardSplice>
    requires plexus::Policy<Policy> && transport_backend<Transport, Policy>
void routing_engine<Policy, Transport, Clock, PeerStorage, TopicStorage, LivelinessStorage, GraphChangeLog, PeerReportEmitter, ForwardSplice>::unsubscribe(const node_id &id,
                                                                                                                                                           std::string_view fqn)
{
    m_messages.demand().forget(node_name_of(id), fqn);
    auto *session = m_sessions.directory().live_session_for(id);
    if(session != nullptr)
        session->unsubscribe(fqn);
}

template<typename Policy, typename Transport, typename Clock, typename PeerStorage, typename TopicStorage, typename LivelinessStorage, typename GraphChangeLog,
         typename PeerReportEmitter, typename ForwardSplice>
    requires plexus::Policy<Policy> && transport_backend<Transport, Policy>
void routing_engine<Policy, Transport, Clock, PeerStorage, TopicStorage, LivelinessStorage, GraphChangeLog, PeerReportEmitter, ForwardSplice>::set_route_usage(route_usage usage)
{
    m_awareness.set_usage(usage);
    m_sessions.set_declines_relay(usage == route_usage::never);
}

}

#endif
