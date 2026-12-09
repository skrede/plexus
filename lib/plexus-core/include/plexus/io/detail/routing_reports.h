#ifndef HPP_GUARD_PLEXUS_IO_DETAIL_ROUTING_REPORTS_H
#define HPP_GUARD_PLEXUS_IO_DETAIL_ROUTING_REPORTS_H

#include "plexus/io/detail/route_admission.h"
#include "plexus/io/detail/routing_session_scan.h"

#include "plexus/io/routing_engine.h"

#include "plexus/graph/graph_change.h"
#include "plexus/graph/topic_record.h"

#include "plexus/wire/peer_report.h"
#include "plexus/wire/topic_declaration.h"

#include "plexus/node_id.h"

#include <vector>
#include <cstdint>
#include <optional>

namespace plexus::io {

// A seq-fresh re-report for an origin currently marked UNREACHABLE-NOT-DEAD (its relay returned) flips
// the row back to reachable under the SAME identity — a reachable delta, never appeared (a re-appear
// would churn the identity at the notification level). The flip is gated on note_reported's
// seq-freshness in note_reported_candidate, so a stale report from the dead incarnation is rejected
// before it reaches here and cannot resurrect the row; mark_reachable_via reports a change only on a
// real transition, so a steady-state refresh of an already-reachable row is silent. The data-plane dedup
// window is dropped in step because the revived relay's splice restarts its sequence at 0 — otherwise
// the first re-forwarded frame drops as too_old against the stale window and delivery stays wedged.
template<typename Policy, typename Transport, typename Clock, typename Peers, typename Topics, typename Liveliness, typename GraphLog, typename Emitter, typename Splice>
    requires plexus::Policy<Policy> && transport_backend<Transport, Policy>
void routing_engine<Policy, Transport, Clock, Peers, Topics, Liveliness, GraphLog, Emitter, Splice>::recover_reachable_via(const node_id &origin, const node_id &via)
{
    if(!m_routes.peers().mark_reachable_via(origin, via))
        return;
    m_messages.forward_dedup().reset(origin, via);
    bump_graph_generation(true, origin, graph::change_kind::reachable);
}

// The relay R is gone: its session died, so R can no longer withdraw the origins it reported. Rather
// than retire them — which would render a dead PATH byte-identical to a dead PEER (disappeared) — each
// origin reachable via R degrades to UNREACHABLE-NOT-DEAD in place: the identity, its via edge, and its
// topics are retained so the path recovers when R returns. Only this relay-death caller diverges;
// withdrawal (retire_reported_if_fresh) and aging (sweep_aged_awareness) keep retiring to disappeared
// through the untouched retire_reported funnel. Gather-then-mark so the update never mutates mid-scan.
template<typename Policy, typename Transport, typename Clock, typename Peers, typename Topics, typename Liveliness, typename GraphLog, typename Emitter, typename Splice>
    requires plexus::Policy<Policy> && transport_backend<Transport, Policy>
void routing_engine<Policy, Transport, Clock, Peers, Topics, Liveliness, GraphLog, Emitter, Splice>::mark_reports_via_unreachable(const node_id &via)
{
    std::vector<node_id> origins;
    m_routes.peers().for_each_origin_via(via, [&](const node_id &o) { origins.push_back(o); });
    for(const node_id &o : origins)
        if(m_routes.peers().mark_unreachable_via(o, via))
            bump_graph_generation(true, o, graph::change_kind::unreachable);
}

// A reported origin has no session, so its topic edges must be folded here and retired on
// withdrawal/aging or they outlive the reachability that carried them. The origin's wire
// declarations fold under its own id as publisher edges.
template<typename Policy, typename Transport, typename Clock, typename Peers, typename Topics, typename Liveliness, typename GraphLog, typename Emitter, typename Splice>
    requires plexus::Policy<Policy> && transport_backend<Transport, Policy>
void routing_engine<Policy, Transport, Clock, Peers, Topics, Liveliness, GraphLog, Emitter, Splice>::fold_report_topics(const wire::peer_report &pr)
{
    for(const wire::topic_declaration &td : pr.topics)
    {
        const std::optional<std::uint64_t> tid = td.state == wire::type_state::undeclared ? std::nullopt : std::optional{td.type_id};
        const bool changed                     = m_routes.topics().upsert(graph::topic_edge{pr.origin, td.fqn, td.type_name, tid, graph::topic_role::publisher}).changed;
        bump_graph_generation(changed, pr.origin, graph::change_kind::appeared);
    }
}

// A withdrawal retires the origin's row via `via` only when its seq is fresh against that row's
// dedup window: a reordered or replayed stale withdrawal (a hostile relay alternating
// assert/withdraw, or a UDP-backed reorder) is dropped, so it cannot retire a re-asserted live row.
template<typename Policy, typename Transport, typename Clock, typename Peers, typename Topics, typename Liveliness, typename GraphLog, typename Emitter, typename Splice>
    requires plexus::Policy<Policy> && transport_backend<Transport, Policy>
void routing_engine<Policy, Transport, Clock, Peers, Topics, Liveliness, GraphLog, Emitter, Splice>::retire_reported_if_fresh(const node_id &origin, const node_id &via,
                                                                                                                              std::uint16_t seq)
{
    if(!m_routes.peers().withdraw_seq_fresh(origin, via, seq))
        return;
    if(m_routes.retire_reported(origin, via))
        bump_graph_generation(true, origin, graph::change_kind::disappeared);
}

// A reporter's session (re)completed: re-arm the dedup windows of the rows it feeds so its next
// report re-anchors on its current (possibly restarted-from-0) seq counter instead of deduping
// against a stale high-water mark from the prior incarnation.
template<typename Policy, typename Transport, typename Clock, typename Peers, typename Topics, typename Liveliness, typename GraphLog, typename Emitter, typename Splice>
    requires plexus::Policy<Policy> && transport_backend<Transport, Policy>
void routing_engine<Policy, Transport, Clock, Peers, Topics, Liveliness, GraphLog, Emitter, Splice>::reset_windows_for_reporter(const node_id &id)
{
    if(session_type *s = detail::live_session_for(*this, id))
        m_routes.peers().reset_reported_windows(s->peer_identity());
}

// The reported-candidate note path (hop budget + per-origin dedup, then write). A withdrawal-
// flagged report retires instead — a removal is never rate-limited. Only a first sighting bumps
// the graph appeared; a fresh re-report refreshes silently, a duplicate/over-budget report is a
// no-op. No dial and no direct-liveliness note: a reported identity is via-only.
template<typename Policy, typename Transport, typename Clock, typename Peers, typename Topics, typename Liveliness, typename GraphLog, typename Emitter, typename Splice>
    requires plexus::Policy<Policy> && transport_backend<Transport, Policy>
void routing_engine<Policy, Transport, Clock, Peers, Topics, Liveliness, GraphLog, Emitter, Splice>::note_reported_candidate(const node_id &reporter, const wire::peer_report &pr)
{
    if(pr.flags & wire::k_peer_report_withdrawal_flag)
        return retire_reported_if_fresh(pr.origin, reporter, pr.seq);
    if(pr.hop > m_report.hop_budget)
        return;
    if(pr.topics.size() > m_report.max_report_topics || m_routes.reporter_at_capacity(reporter, pr.origin))
        return m_routes.count_dropped();
    const auto oc = m_routes.peers().note_reported(pr.origin, m_routes.reported_candidate(reporter, pr), pr.seq, now_for_aging(), m_route_options);
    if(oc != detail::report_admit::noted_new && oc != detail::report_admit::refreshed)
        return;
    fold_report_topics(pr);
    if(oc == detail::report_admit::noted_new)
    {
        m_routes.record_origin(reporter, pr.origin);
        if(detail::any_session_for(m_registry, pr.origin))
            m_messages.suppress_relayed_from(pr.origin);
        bump_graph_generation(true, pr.origin, graph::change_kind::appeared);
    }
    else
        recover_reachable_via(pr.origin, reporter);
}

}

#endif
