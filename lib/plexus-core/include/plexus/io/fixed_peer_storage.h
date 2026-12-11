#ifndef HPP_GUARD_PLEXUS_IO_FIXED_PEER_STORAGE_H
#define HPP_GUARD_PLEXUS_IO_FIXED_PEER_STORAGE_H

#include "plexus/io/route_candidate.h"
#include "plexus/io/basic_peer_storage.h"

#include "plexus/node_id.h"

#include <array>
#include <cstddef>
#include <cstdint>

namespace plexus::io {
namespace detail {

template<std::size_t Candidates>
struct fixed_peer_slot
{
    node_id id{};
    std::array<route_candidate, Candidates> candidates{};
    std::size_t count{0};
    std::uint64_t last_refreshed{0};
    bool occupied{false};
    bool binding_invalid{false};
};

// The constrained-target (MCU) table: a dep-free flat array scanned linearly. Identity slots are first-come-first-
// served with no direct-peer reservation: the (N+1)-th distinct identity, direct ones included, is refused and counted,
// never an out-of-bounds write, an eviction or an abort, so a reporter that fills the table denies reachability to
// later peers until its rows age out.
template<std::size_t N, std::size_t Candidates>
class fixed_peer_table
{
public:
    using entry_type = fixed_peer_slot<Candidates>;

    fixed_peer_table()
            : m_slots{}
    {
    }

    entry_type *find(const node_id &id)
    {
        for(entry_type &e : m_slots)
            if(e.occupied && e.id == id)
                return &e;
        return nullptr;
    }

    const entry_type *find(const node_id &id) const
    {
        for(const entry_type &e : m_slots)
            if(e.occupied && e.id == id)
                return &e;
        return nullptr;
    }

    entry_type *claim(const node_id &id)
    {
        if(entry_type *e = find(id))
            return e;
        for(entry_type &e : m_slots)
            if(!e.occupied)
            {
                e.occupied        = true;
                e.id              = id;
                e.count           = 0;
                e.binding_invalid = false;
                return &e;
            }
        return nullptr;
    }

    bool erase(const node_id &id)
    {
        entry_type *e = find(id);
        if(e != nullptr)
            e->occupied = false;
        return e != nullptr;
    }

    template<typename Fn>
    void for_each(Fn fn)
    {
        for(entry_type &e : m_slots)
            if(e.occupied)
                fn(e.id, e);
    }

    template<typename Fn>
    void for_each(Fn fn) const
    {
        for(const entry_type &e : m_slots)
            if(e.occupied)
                fn(e.id, e);
    }

    template<typename Pred>
    void erase_if(Pred pred)
    {
        for(entry_type &e : m_slots)
            if(e.occupied && pred(e.id, e))
                e.occupied = false;
    }

private:
    std::array<entry_type, N> m_slots;
};

}

template<std::size_t N, std::size_t Candidates = 4>
using fixed_peer_storage = basic_peer_storage<detail::fixed_peer_table<N, Candidates>>;

}

#endif
