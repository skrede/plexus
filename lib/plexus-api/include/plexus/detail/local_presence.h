#ifndef HPP_GUARD_PLEXUS_DETAIL_LOCAL_PRESENCE_H
#define HPP_GUARD_PLEXUS_DETAIL_LOCAL_PRESENCE_H

#include "plexus/graph/topic_record.h"

#include <string>
#include <cstddef>
#include <cstdint>
#include <optional>
#include <string_view>
#include <unordered_map>

namespace plexus::detail {

template<typename Engine>
class local_presence
{
public:
    local_presence()
            : m_publishers()
    {
    }

    local_presence(const local_presence &)            = delete;
    local_presence &operator=(const local_presence &) = delete;

    void note_publisher(Engine &engine, std::string_view fqn, std::string_view type_name, std::optional<std::uint64_t> type_id)
    {
        if(++m_publishers[std::string{fqn}] == 1)
            engine.upgrade().coordinator().on_local_publisher(fqn, true);
        engine.awareness().note_local_topic(fqn, type_name, type_id, graph::topic_role::publisher);
    }

    // The graph edge is one per (participant, topic, role), so it outlives every publisher handle but the last: the count
    // is what tells a retired second handle from a retired topic.
    void forget_publisher(Engine &engine, std::string_view fqn)
    {
        auto it = m_publishers.find(std::string{fqn});
        if(it != m_publishers.end() && --it->second == 0)
        {
            m_publishers.erase(it);
            engine.awareness().forget_local_topic(fqn, graph::topic_role::publisher);
            engine.upgrade().coordinator().on_local_publisher(fqn, false);
        }
    }

    bool publishes(const std::string &fqn) const
    {
        return m_publishers.contains(fqn);
    }

private:
    // Live local-publisher count per fqn. It settles two questions: the node's own publisher edge
    // retires on the last handle rather than the first, and the shm self-ring mints only when a
    // same-node publisher and subscriber coexist (so a node that only talks remote mints no region).
    std::unordered_map<std::string, std::size_t> m_publishers;
};

}

#endif
