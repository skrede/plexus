#ifndef HPP_GUARD_PLEXUS_IO_DETAIL_ROUTE_TABLE_H
#define HPP_GUARD_PLEXUS_IO_DETAIL_ROUTE_TABLE_H

#include "plexus/io/endpoint.h"
#include "plexus/io/known_peers.h"
#include "plexus/io/report_options.h"
#include "plexus/io/route_candidate.h"

#include "plexus/graph/topic_record.h"
#include "plexus/graph/topic_type_table.h"
#include "plexus/graph/participant_record.h"

#include "plexus/wire/peer_report.h"
#include "plexus/wire/udp_dedup_window.h"

#include "plexus/node_id.h"

#include <map>
#include <set>
#include <cstddef>
#include <algorithm>
#include <string_view>

namespace plexus::io::detail {

template<typename PeerStorage, typename TopicStorage>
class route_table
{
public:
    explicit route_table(const report_universe_ctx &report)
            : m_dropped(0)
            , m_reported()
            , m_report(report)
            , m_peers()
            , m_reporter_load()
            , m_topics()
    {
    }

    route_table(const route_table &)            = delete;
    route_table &operator=(const route_table &) = delete;

    basic_known_peers<PeerStorage> &peers() noexcept
    {
        return m_peers;
    }

    const basic_known_peers<PeerStorage> &peers() const noexcept
    {
        return m_peers;
    }

    graph::basic_topic_type_table<TopicStorage> &topics() noexcept
    {
        return m_topics;
    }

    const graph::basic_topic_type_table<TopicStorage> &topics() const noexcept
    {
        return m_topics;
    }

    // A reporter may install at most max_reported_origins DISTINCT origins: a report that would add a
    // NEW (origin, via=reporter) row past the ceiling is rejected and counted, never evicting a held
    // row and never touching a direct peer. A refresh of an origin the reporter already reaches passes.
    bool reporter_at_capacity(const node_id &reporter, const node_id &origin) const
    {
        auto it = m_reporter_load.find(reporter);
        if(it == m_reporter_load.end() || it->second < m_report.max_reported_origins)
            return false;
        return !has_row_via(origin, reporter);
    }

    // Release the per-reporter load of every transitive row a record holds, before the whole record
    // is removed (a TTL sweep or a forget) rather than retired one via at a time.
    void release_all_reporter_load(const node_id &origin)
    {
        for(const route_candidate &c : m_peers.candidates(origin))
            if(!c.is_direct() && c.reach.via)
                dec_reporter_load(*c.reach.via);
    }

    route_candidate reported_candidate(const node_id &reporter, const wire::peer_report &pr) const
    {
        route_candidate cand{};
        // A via-only row carries a default-constructed (empty-scheme) endpoint as reach.transport: it
        // is reachability hearsay, never a dial target. The engine resolves dials through the DIRECT
        // endpoint only (route_admission::direct_endpoint), so this row is structurally non-dialable.
        cand.reach      = graph::route{endpoint{}, reporter};
        cand.origin     = graph::provenance{graph::observation::reported, reporter};
        cand.hop        = pr.hop;
        cand.seq_window = wire::udp_dedup_window{m_report.dedup_depth};
        return cand;
    }

    void record_origin(const node_id &reporter, const node_id &origin)
    {
        ++m_reporter_load[reporter];
        m_reported.insert(origin);
    }

    bool is_reported(const node_id &origin) const
    {
        return m_reported.count(origin) != 0;
    }

    void forget_reported(const node_id &id)
    {
        if(m_reported.erase(id) != 0)
            m_topics.remove_node(id);
    }

    // Retires a reported origin's transitive row and, once no reachability remains, its topic edges —
    // WITHOUT churning the identity (only reachability rows retire). A row still held by a direct
    // session keeps both the id and its topics.
    bool retire_reported(const node_id &origin, const node_id &via)
    {
        if(!m_peers.remove_transitive(origin, via))
            return false;
        dec_reporter_load(via);
        if(m_peers.contains(origin))
            return false;
        m_reported.erase(origin);
        m_topics.remove_node(origin);
        return true;
    }

    bool publishes(const node_id &node, std::string_view fqn) const
    {
        bool found = false;
        m_topics.for_each(
                [&](const graph::topic_record &r)
                {
                    if(!found && r.node == node && r.role == graph::topic_role::publisher && r.fqn == fqn)
                        found = true;
                });
        return found;
    }

    void count_dropped() noexcept
    {
        ++m_dropped;
    }

    // Reports dropped at the receiver's flood bound (a per-reporter origin ceiling or a per-origin
    // topic ceiling) — the honest drop accounting a bounded ingress keeps against a hostile relay.
    std::size_t dropped() const noexcept
    {
        return m_dropped;
    }

private:
    std::size_t m_dropped;
    std::set<node_id> m_reported;
    const report_universe_ctx &m_report;
    basic_known_peers<PeerStorage> m_peers;
    std::map<node_id, std::size_t> m_reporter_load;
    graph::basic_topic_type_table<TopicStorage> m_topics;

    bool has_row_via(const node_id &origin, const node_id &via) const
    {
        return std::ranges::any_of(m_peers.candidates(origin), [&](const route_candidate &c) { return !c.is_direct() && c.reach.via == via; });
    }

    void dec_reporter_load(const node_id &reporter)
    {
        auto it = m_reporter_load.find(reporter);
        if(it != m_reporter_load.end() && --it->second == 0)
            m_reporter_load.erase(it);
    }
};

}

#endif
