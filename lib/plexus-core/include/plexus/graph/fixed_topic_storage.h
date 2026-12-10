#ifndef HPP_GUARD_PLEXUS_GRAPH_FIXED_TOPIC_STORAGE_H
#define HPP_GUARD_PLEXUS_GRAPH_FIXED_TOPIC_STORAGE_H

#include "plexus/graph/topic_record.h"

#include "plexus/graph/detail/topic_slot.h"

#include "plexus/node_id.h"

#include <array>
#include <cstddef>
#include <optional>
#include <string_view>

namespace plexus::graph {

// The constrained-target topic backend: a flat array of Topics slots, scanned linearly. Both bounds
// reject and count: the (Topics+1)-th topic and a topic's (Edges+1)-th participant are refused, never
// given room by evicting a live peer.
template<std::size_t Topics, std::size_t Edges = 8>
class fixed_topic_storage
{
    using slot_type = detail::topic_slot<Edges>;

public:
    fixed_topic_storage()
            : m_slots{}
    {
    }

    upsert_result upsert(const topic_edge &edge, bool clipped)
    {
        slot_type *slot = find(edge.fqn);
        if(slot == nullptr)
            slot = claim(edge.fqn);
        if(slot == nullptr)
            return upsert_result{upsert_outcome::dropped, false};
        return slot->upsert(edge, clipped);
    }

    template<typename Fn>
    void for_each(Fn fn) const
    {
        for(const slot_type &s : m_slots)
            if(s.occupied())
                s.for_each(fn);
    }

    bool remove_node(const plexus::node_id &node)
    {
        bool erased = false;
        for(slot_type &s : m_slots)
            erased = s.drop(node, std::nullopt) || erased;
        return erased;
    }

    bool remove_edge(const plexus::node_id &node, std::string_view topic, topic_role role)
    {
        slot_type *slot = find(topic);
        return slot != nullptr && slot->drop(node, role);
    }

private:
    std::array<slot_type, Topics> m_slots;

    slot_type *find(std::string_view topic)
    {
        for(slot_type &s : m_slots)
            if(s.holds(topic))
                return &s;
        return nullptr;
    }

    slot_type *claim(std::string_view topic)
    {
        for(slot_type &s : m_slots)
        {
            if(s.occupied())
                continue;
            s.claim(topic);
            return &s;
        }
        return nullptr;
    }
};

}

#endif
