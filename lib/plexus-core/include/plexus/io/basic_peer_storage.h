#ifndef HPP_GUARD_PLEXUS_IO_BASIC_PEER_STORAGE_H
#define HPP_GUARD_PLEXUS_IO_BASIC_PEER_STORAGE_H

#include "plexus/io/endpoint.h"
#include "plexus/io/route_options.h"
#include "plexus/io/route_candidate.h"

#include "plexus/io/detail/reported_routes.h"
#include "plexus/io/detail/route_admission.h"

#include "plexus/node_id.h"

#include <span>
#include <cstddef>
#include <cstdint>
#include <optional>
#include <algorithm>

namespace plexus::io {

// The table policy supplies find, claim (the identity's entry, a newly claimed one, or nullptr when none is free), erase,
// for_each and erase_if, over entries that each hold a bounded inline candidate list.
template<typename Table>
class basic_peer_storage
{
    using entry_type = typename Table::entry_type;

public:
    basic_peer_storage()
            : m_table{}
            , m_dropped{0}
    {
    }

    bool put(const node_id &id, const endpoint &ep)
    {
        return put(id, ep, 0);
    }

    // A same-(id, endpoint) re-store refreshes the tick but reports no change: the idempotent re-announce must not bump
    // the graph observer's generation. A fresh direct endpoint overwrites the single direct row in place.
    bool put(const node_id &id, const endpoint &ep, std::uint64_t now)
    {
        return admit(id, direct_candidate(ep), now, route_options{});
    }

    bool admit(const node_id &id, const route_candidate &cand, std::uint64_t now, const route_options &opts)
    {
        entry_type *e = m_table.claim(id);
        if(e == nullptr)
            return (++m_dropped, false);
        e->last_refreshed = now;
        const auto r      = detail::admit_candidate(e->candidates.data(), e->count, e->candidates.size(), cand, now, opts);
        m_dropped += static_cast<std::size_t>(r.dropped);
        return r.changed;
    }

    detail::report_admit note_reported(const node_id &id, const route_candidate &cand, std::uint16_t seq, std::uint64_t now, const route_options &opts)
    {
        entry_type *e = m_table.claim(id);
        if(e == nullptr)
            return (++m_dropped, detail::report_admit::dropped);
        const auto r = detail::note_reported_row(e->candidates.data(), e->count, e->candidates.size(), e->last_refreshed, cand, seq, now, opts);
        m_dropped += static_cast<std::size_t>(r == detail::report_admit::dropped);
        return r;
    }

    bool remove_transitive(const node_id &id, const node_id &via)
    {
        entry_type *e = m_table.find(id);
        if(e == nullptr || !detail::remove_transitive_row(e->candidates.data(), e->count, via))
            return false;
        if(e->count == 0)
            m_table.erase(id);
        return true;
    }

    bool mark_unreachable_via(const node_id &id, const node_id &via)
    {
        entry_type *e = m_table.find(id);
        return e != nullptr && detail::mark_reachability_via(e->candidates.data(), e->count, via, graph::reachability::unreachable) != 0;
    }

    bool mark_reachable_via(const node_id &id, const node_id &via)
    {
        entry_type *e = m_table.find(id);
        return e != nullptr && detail::mark_reachability_via(e->candidates.data(), e->count, via, graph::reachability::reachable) != 0;
    }

    std::size_t reset_reported_windows(const node_id &via)
    {
        std::size_t n = 0;
        m_table.for_each([&](const node_id &, entry_type &e) { n += detail::reset_windows_via(e.candidates.data(), e.count, via); });
        return n;
    }

    bool withdraw_seq_fresh(const node_id &id, const node_id &via, std::uint16_t seq)
    {
        entry_type *e = m_table.find(id);
        return e != nullptr && detail::admit_via_seq(e->candidates.data(), e->count, via, seq);
    }

    template<typename Fn>
    void for_each_origin_via(const node_id &via, Fn fn) const
    {
        m_table.for_each(
                [&](const node_id &id, const entry_type &e)
                {
                    if(std::ranges::any_of(std::span{e.candidates.data(), e.count}, [&](const route_candidate &c) { return !c.is_direct() && c.reach.via == via; }))
                        fn(id);
                });
    }

    void refresh(const node_id &id, std::uint64_t now)
    {
        if(entry_type *e = m_table.find(id))
            e->last_refreshed = now;
    }

    void set_binding_invalid(const node_id &id, bool invalid)
    {
        if(entry_type *e = m_table.find(id))
            e->binding_invalid = invalid;
    }

    bool binding_invalid(const node_id &id) const
    {
        const entry_type *e = m_table.find(id);
        return e != nullptr && e->binding_invalid;
    }

    std::optional<endpoint> get(const node_id &id) const
    {
        if(const entry_type *e = m_table.find(id))
            return detail::direct_endpoint(e->candidates.data(), e->count);
        return std::nullopt;
    }

    bool has(const node_id &id) const
    {
        return m_table.find(id) != nullptr;
    }

    std::span<const route_candidate> candidates(const node_id &id) const
    {
        if(const entry_type *e = m_table.find(id))
            return {e->candidates.data(), e->count};
        return {};
    }

    bool remove(const node_id &id)
    {
        return m_table.erase(id);
    }

    // Candidates refused for want of a free identity entry or a non-reserved row.
    std::size_t dropped() const noexcept
    {
        return m_dropped;
    }

    template<typename Report>
    void expire_older_than(std::uint64_t deadline, Report report)
    {
        m_table.erase_if([&](const node_id &id, const entry_type &e) { return e.last_refreshed < deadline && (static_cast<void>(report(id)), true); });
    }

    template<typename Fn>
    void for_each(Fn fn) const
    {
        m_table.for_each(
                [&](const node_id &id, const entry_type &e)
                {
                    if(auto ep = detail::direct_endpoint(e.candidates.data(), e.count))
                        fn(id, *ep);
                });
    }

    template<typename Fn>
    void for_each_candidate(Fn fn) const
    {
        m_table.for_each(
                [&](const node_id &id, const entry_type &e)
                {
                    for(std::size_t i = 0; i < e.count; ++i)
                        fn(id, e.candidates[i].reach, e.candidates[i].origin);
                });
    }

private:
    Table m_table;
    std::size_t m_dropped;
};

}

#endif
