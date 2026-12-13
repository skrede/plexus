#ifndef HPP_GUARD_PLEXUS_IO_DETAIL_REPORT_INTAKE_H
#define HPP_GUARD_PLEXUS_IO_DETAIL_REPORT_INTAKE_H

#include "plexus/io/detail/forward_intake.h"
#include "plexus/io/detail/reported_routes.h"
#include "plexus/io/detail/peer_report_consumers.h"

#include "plexus/io/known_peers.h"
#include "plexus/io/route_options.h"
#include "plexus/io/report_options.h"

#include "plexus/graph/graph_change.h"
#include "plexus/graph/topic_record.h"

#include "plexus/wire/peer_report.h"
#include "plexus/wire/topic_declaration.h"

#include "plexus/node_id.h"

#include <vector>
#include <cstdint>
#include <optional>

namespace plexus::io::detail {

template<typename Clock, typename Routes, typename Directory, typename GraphHub>
class report_intake
{
public:
    template<typename Messages>
    report_intake(Routes &routes, Messages &messages, Directory &directory, GraphHub &graph, const report_universe_ctx &report, const route_options &route_options, const node_id &self)
            : m_routes(routes)
            , m_graph(graph)
            , m_directory(directory)
            , m_intake(messages.intake())
            , m_report(report)
            , m_route_options(route_options)
    {
        messages.hooks().on_peer_report([this, &self](const node_id &reporter, const wire::peer_report &pr) { ingest(self, reporter, pr); });
    }

    report_intake(const report_intake &)            = delete;
    report_intake &operator=(const report_intake &) = delete;

    // Every gate runs before any awareness mutation; the reporter-is-origin guard keeps a self-report from installing
    // a transitive twin beside its direct row.
    void ingest(const node_id &self, const node_id &reporter, const wire::peer_report &pr)
    {
        if(!report_universe_admits(m_report, pr))
            return;
        if(pr.origin == self || pr.origin == reporter)
            return;
        note_reported_candidate(reporter, pr);
    }

    // A dead relay can no longer withdraw what it reported, so each origin reachable via it degrades in place to
    // unreachable, keeping its identity, via edge and topics for the relay's return. Gathered first, then marked.
    void mark_reports_via_unreachable(const node_id &via)
    {
        std::vector<node_id> origins;
        m_routes.peers().for_each_origin_via(via, [&](const node_id &o) { origins.push_back(o); });
        for(const node_id &o : origins)
            if(m_routes.peers().mark_unreachable_via(o, via))
                m_graph.bump(true, o, graph::change_kind::unreachable);
    }

    // A reporter whose session (re)completed may have restarted its seq counter from 0, so the rows it feeds re-arm
    // their windows and its next report re-anchors.
    void reset_windows_for_reporter(const node_id &id)
    {
        if(typename Directory::session_type *s = m_directory.live_session_for(id))
            m_routes.peers().reset_reported_windows(s->status().peer_identity());
    }

private:
    Routes &m_routes;
    GraphHub &m_graph;
    Directory &m_directory;
    forward_intake &m_intake;
    const report_universe_ctx &m_report;
    const route_options &m_route_options;

    // A withdrawal is never rate-limited. Only a first sighting bumps appeared, and a reported identity is via-only:
    // nothing here dials or notes direct liveliness.
    void note_reported_candidate(const node_id &reporter, const wire::peer_report &pr)
    {
        if(pr.flags & wire::k_peer_report_withdrawal_flag)
            return retire_reported_if_fresh(pr.origin, reporter, pr.seq);
        if(pr.hop > m_report.hop_budget)
            return;
        if(pr.topics.size() > m_report.max_report_topics || m_routes.reporter_at_capacity(reporter, pr.origin))
            return m_routes.count_dropped();
        const auto oc = m_routes.peers().note_reported(pr.origin, m_routes.reported_candidate(reporter, pr), pr.seq, aging_now<Clock>(), m_route_options);
        if(oc != report_admit::noted_new && oc != report_admit::refreshed)
            return;
        fold_report_topics(pr);
        if(oc == report_admit::noted_new)
        {
            m_routes.record_origin(reporter, pr.origin);
            if(m_directory.any_session_for(pr.origin))
                m_intake.suppress(pr.origin);
            m_graph.bump(true, pr.origin, graph::change_kind::appeared);
        }
        else
            recover_reachable_via(pr.origin, reporter);
    }

    // A seq-fresh re-report flips an unreachable origin back under the same identity, a reachable delta and never an
    // appearance. The dedup window resets with it, because the revived relay's splice restarts its sequence at 0.
    void recover_reachable_via(const node_id &origin, const node_id &via)
    {
        if(!m_routes.peers().mark_reachable_via(origin, via))
            return;
        m_intake.dedup().reset(origin, via);
        m_graph.bump(true, origin, graph::change_kind::reachable);
    }

    // A reported origin has no session, so its declarations fold here under its own id as publisher edges and retire
    // with the reachability that carried them.
    void fold_report_topics(const wire::peer_report &pr)
    {
        for(const wire::topic_declaration &td : pr.topics)
        {
            const std::optional<std::uint64_t> tid = td.state == wire::type_state::undeclared ? std::nullopt : std::optional{td.type_id};
            const bool changed                     = m_routes.topics().upsert(graph::topic_edge{pr.origin, td.fqn, td.type_name, tid, graph::topic_role::publisher}).changed;
            m_graph.bump(changed, pr.origin, graph::change_kind::appeared);
        }
    }

    // Only a withdrawal whose seq is fresh against the row's window retires it, so a replayed or reordered stale one
    // cannot retire a re-asserted live row.
    void retire_reported_if_fresh(const node_id &origin, const node_id &via, std::uint16_t seq)
    {
        if(!m_routes.peers().withdraw_seq_fresh(origin, via, seq))
            return;
        if(m_routes.retire_reported(origin, via))
            m_graph.bump(true, origin, graph::change_kind::disappeared);
    }
};

}

#endif
