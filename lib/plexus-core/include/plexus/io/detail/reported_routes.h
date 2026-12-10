#ifndef HPP_GUARD_PLEXUS_IO_DETAIL_REPORTED_ROUTES_H
#define HPP_GUARD_PLEXUS_IO_DETAIL_REPORTED_ROUTES_H

#include "plexus/io/detail/route_admission.h"

#include "plexus/io/endpoint.h"
#include "plexus/io/route_options.h"
#include "plexus/io/route_candidate.h"

#include "plexus/wire/udp_dedup_window.h"

#include "plexus/node_id.h"

#include <cstddef>
#include <cstdint>
#include <optional>

namespace plexus::io::detail {

enum class report_admit : std::uint8_t
{
    noted_new,
    refreshed,
    duplicate,
    dropped
};

// A reported candidate is keyed per (origin, via) row. An existing row admits the seq against its embedded dedup
// window, so a duplicate or too_old seq neither refreshes the row nor bumps the graph; a first sighting seeds the
// window and takes a non-reserved row.
inline report_admit admit_reported(route_candidate *slots, std::size_t &count, std::size_t cap, const route_candidate &cand, std::uint16_t seq, std::uint64_t now,
                                   const route_options &opts)
{
    for(std::size_t i = 0; i < count; ++i)
        if(same_candidate(slots[i], cand))
        {
            if(slots[i].seq_window.admit(seq) != wire::udp_dedup_window::outcome::fresh)
                return report_admit::duplicate;
            slots[i].last_refreshed = now;
            return report_admit::refreshed;
        }
    if(!transitive_has_room(slots, count, cap, opts))
        return report_admit::dropped;
    route_candidate seeded = cand;
    seeded.seq_window.anchor(seq);
    place(slots[count++], seeded, now);
    return report_admit::noted_new;
}

// Re-arms each window back to its first-sighting state, so a restarted reporter's next report re-anchors on its new
// seq counter rather than being measured against a stale high-water.
inline std::size_t reset_windows_via(route_candidate *slots, std::size_t count, const node_id &via)
{
    std::size_t reset = 0;
    for(std::size_t i = 0; i < count; ++i)
        if(!slots[i].is_direct() && slots[i].reach.via == via)
        {
            slots[i].seq_window.reset();
            ++reset;
        }
    return reset;
}

inline report_admit note_reported_row(route_candidate *slots, std::size_t &count, std::size_t cap, std::uint64_t &last_refreshed, const route_candidate &cand, std::uint16_t seq,
                                      std::uint64_t now, const route_options &opts)
{
    const auto r = admit_reported(slots, count, cap, cand, seq, now, opts);
    if(r == report_admit::noted_new || r == report_admit::refreshed)
        last_refreshed = now;
    return r;
}

// Seq-validates a withdrawal without removing the row, so a replayed or reordered stale withdrawal cannot retire a
// live row. A missing row is not fresh.
inline bool admit_via_seq(route_candidate *slots, std::size_t count, const node_id &via, std::uint16_t seq)
{
    for(std::size_t i = 0; i < count; ++i)
        if(!slots[i].is_direct() && slots[i].reach.via == via)
            return slots[i].seq_window.admit(seq) == wire::udp_dedup_window::outcome::fresh;
    return false;
}

inline bool remove_transitive_row(route_candidate *slots, std::size_t &count, const node_id &via)
{
    for(std::size_t i = 0; i < count; ++i)
        if(!slots[i].is_direct() && slots[i].reach.via == via)
        {
            slots[i]       = slots[count - 1];
            slots[--count] = route_candidate{};
            return true;
        }
    return false;
}

// Marks in place rather than removing, so a returning relay recovers the row instead of re-minting it. Only a row
// that actually transitions is counted, so an idempotent re-mark reports no change.
inline std::size_t mark_reachability_via(route_candidate *slots, std::size_t count, const node_id &via, graph::reachability status)
{
    std::size_t changed = 0;
    for(std::size_t i = 0; i < count; ++i)
        if(!slots[i].is_direct() && slots[i].reach.via == via && slots[i].origin.reach_status != status)
        {
            slots[i].origin.reach_status = status;
            ++changed;
        }
    return changed;
}

// Dial and scoping paths see the direct row only, never a via-only candidate.
inline std::optional<endpoint> direct_endpoint(const route_candidate *slots, std::size_t count)
{
    for(std::size_t i = 0; i < count; ++i)
        if(slots[i].is_direct())
            return slots[i].reach.transport;
    return std::nullopt;
}

}

#endif
