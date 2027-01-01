#ifndef HPP_GUARD_PLEXUS_IO_PEER_REPORT_EMITTER_H
#define HPP_GUARD_PLEXUS_IO_PEER_REPORT_EMITTER_H

#include "plexus/io/report_options.h"

#include "plexus/io/detail/peer_report_consumers.h"

#include "plexus/graph/topic_record.h"

#include "plexus/wire/topic_hash.h"
#include "plexus/wire/peer_report.h"
#include "plexus/wire/topic_declaration.h"

#include "plexus/node_id.h"

#include <map>
#include <set>
#include <vector>
#include <cstddef>
#include <cstdint>
#include <optional>
#include <algorithm>

namespace plexus::io {

// The relay twin. The origin universe is stamped from host config, since the handshake carries none,
// and an origin whose universe the relay's own does not admit is never bridged.
class peer_report_emitter
{
public:
    template<typename Table, typename Sink>
    void note_origin(const report_universe_ctx &local, const node_id &origin, std::uint32_t origin_universe, const Table &table, Sink &&send)
    {
        if(declines(origin))
            return;
        auto report = build_assert(local, origin, origin_universe, table);
        if(!report)
            return;
        m_reported[origin] = *report;
        send(*report);
    }

    template<typename Sink>
    void withdraw(const node_id &origin, Sink &&send)
    {
        auto it = m_reported.find(origin);
        if(it == m_reported.end())
            return;
        const wire::peer_report retire = withdrawal_of(it->second);
        m_reported.erase(it);
        send(retire);
    }

    template<typename Sink>
    void replay(const node_id &skip, Sink &&send) const
    {
        for_each_row(m_reported,
                     [&](const node_id &origin, const wire::peer_report &report)
                     {
                         if(origin != skip && !declines(origin))
                             send(report);
                     });
    }

    // Refreshes an idle origin's downstream row before awareness_ttl; driven on the heartbeat cadence.
    template<typename Sink>
    void reassert(Sink &&send)
    {
        for_each_row(m_reported,
                     [&](const node_id &origin, wire::peer_report &report)
                     {
                         if(declines(origin))
                             return;
                         report.seq = next_seq(origin);
                         send(report);
                     });
    }

    // True only on a transition, so the caller withdraws or re-lifts once per edge: the heartbeat
    // carries the bit as a level, and a repeated assert is a no-op.
    bool mark_decline(const node_id &origin, bool declining)
    {
        if(declining)
            return m_declined.insert(origin).second;
        return m_declined.erase(origin) != 0;
    }

    // A lifecycle prune that bounds the set, not a cooperative un-decline: it reports no transition
    // and never re-lifts the origin.
    void clear_decline(const node_id &origin)
    {
        m_declined.erase(origin);
    }

    bool declines(const node_id &origin) const noexcept
    {
        return m_declined.find(origin) != m_declined.end();
    }

    std::size_t reported_count() const noexcept
    {
        return m_reported.size();
    }

    bool reports(const node_id &origin) const
    {
        return m_reported.find(origin) != m_reported.end();
    }

private:
    std::map<node_id, wire::peer_report> m_reported;
    // Kept across a withdraw, so a later report about the same origin still carries a rising seq.
    std::map<node_id, std::uint16_t> m_seq;
    std::set<node_id> m_declined;

    // A send may end sessions, whose withdrawals erase their rows, also the visited one, so the walk goes on by key.
    template<typename Rows, typename Visit>
    static void for_each_row(Rows &rows, Visit visit)
    {
        for(auto it = rows.begin(); it != rows.end();)
        {
            const node_id origin = it->first;
            visit(origin, it->second);
            it = rows.upper_bound(origin);
        }
    }

    template<typename Table>
    std::optional<wire::peer_report> build_assert(const report_universe_ctx &local, const node_id &origin, std::uint32_t origin_universe, const Table &table)
    {
        wire::peer_report pr;
        pr.origin          = origin;
        pr.origin_universe = origin_universe;
        pr.hop             = 1;
        // A pattern-universe relay carries its pattern so the admission check here and at the receiver
        // matches on it, instead of refusing every origin against an empty pattern.
        if(local.pattern)
        {
            pr.flags |= wire::k_peer_report_universe_pattern_flag;
            pr.origin_universe_pattern = local.universe_pattern;
        }
        if(!detail::report_universe_admits(local, pr))
            return std::nullopt;
        pr.flags |= wire::k_peer_report_consent_flag | wire::k_peer_report_topics_flag;
        pr.topics = lift_topics(table, origin, local.max_report_topics);
        pr.seq    = next_seq(origin);
        return pr;
    }

    wire::peer_report withdrawal_of(const wire::peer_report &held)
    {
        wire::peer_report retire;
        retire.origin          = held.origin;
        retire.origin_universe = held.origin_universe;
        retire.hop             = held.hop;
        retire.flags           = wire::k_peer_report_withdrawal_flag;
        retire.seq             = next_seq(held.origin);
        return retire;
    }

    // Clamp the lifted set to `cap` (never above the decoder's ceiling) so the encoder's u16 count cannot wrap.
    template<typename Table>
    static std::vector<wire::topic_declaration> lift_topics(const Table &table, const node_id &origin, std::size_t cap)
    {
        const std::size_t ceiling = std::min(cap, wire::detail::k_peer_report_max_topics);
        std::vector<wire::topic_declaration> topics;
        table.for_each(
                [&](const graph::topic_record &rec)
                {
                    if(rec.node != origin || rec.role != graph::topic_role::publisher || topics.size() >= ceiling)
                        return;
                    topics.push_back(one_topic(rec));
                });
        return topics;
    }

    static wire::topic_declaration one_topic(const graph::topic_record &rec)
    {
        wire::topic_declaration td;
        td.topic_hash = wire::fqn_topic_hash(rec.fqn);
        td.type_id    = 0;
        td.fqn        = std::string{rec.fqn};
        td.state      = rec.types.count == 0 ? wire::type_state::undeclared : wire::type_state::declared;
        td.type_name  = rec.types.count == 0 ? std::string{} : std::string{rec.types.names[0]};
        return td;
    }

    std::uint16_t next_seq(const node_id &origin)
    {
        return m_seq[origin]++;
    }
};

}

#endif
