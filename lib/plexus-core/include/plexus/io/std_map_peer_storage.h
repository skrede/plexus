#ifndef HPP_GUARD_PLEXUS_IO_STD_MAP_PEER_STORAGE_H
#define HPP_GUARD_PLEXUS_IO_STD_MAP_PEER_STORAGE_H

#include "plexus/io/route_candidate.h"
#include "plexus/io/basic_peer_storage.h"

#include "plexus/node_id.h"

#include <map>
#include <array>
#include <cstddef>
#include <cstdint>

namespace plexus::io {
namespace detail {

struct std_map_peer_record
{
    std::array<route_candidate, 4> candidates{};
    std::size_t count{0};
    std::uint64_t last_refreshed{0};
    bool binding_invalid{false};
};

// The default (PC) table: an unbounded std::map, where only a first admission of a new identity allocates (the map
// node). The last_refreshed tick stays inert on the static-discovery PC path, where nothing refreshes or expires.
class std_map_peer_table
{
public:
    using entry_type = std_map_peer_record;

    std_map_peer_table()
            : m_map{}
    {
    }

    entry_type *find(const node_id &id)
    {
        auto it = m_map.find(id);
        return it == m_map.end() ? nullptr : &it->second;
    }

    const entry_type *find(const node_id &id) const
    {
        auto it = m_map.find(id);
        return it == m_map.end() ? nullptr : &it->second;
    }

    entry_type *claim(const node_id &id)
    {
        return &m_map[id];
    }

    bool erase(const node_id &id)
    {
        return m_map.erase(id) != 0;
    }

    template<typename Fn>
    void for_each(Fn fn)
    {
        for(auto &[id, rec] : m_map)
            fn(id, rec);
    }

    template<typename Fn>
    void for_each(Fn fn) const
    {
        for(const auto &[id, rec] : m_map)
            fn(id, rec);
    }

    template<typename Pred>
    void erase_if(Pred pred)
    {
        std::erase_if(m_map, [&](const auto &kv) { return pred(kv.first, kv.second); });
    }

private:
    std::map<node_id, entry_type> m_map;
};

}

using std_map_peer_storage = basic_peer_storage<detail::std_map_peer_table>;

}

#endif
