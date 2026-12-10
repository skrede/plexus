#ifndef HPP_GUARD_PLEXUS_GRAPH_DETAIL_TOPIC_SLOT_H
#define HPP_GUARD_PLEXUS_GRAPH_DETAIL_TOPIC_SLOT_H

#include "plexus/graph/topic_record.h"

#include "plexus/node_id.h"

#include "plexus/wire/subscribe.h"

#include <array>
#include <cstddef>
#include <cstdint>
#include <optional>
#include <algorithm>
#include <string_view>

namespace plexus::graph::detail {

// One topic of fixed_topic_storage. It copies the topic and type names inline, because a decoded
// declare's names live in a buffer the transport recycles, and holds at most Edges participants.
template<std::size_t Edges>
class topic_slot
{
    struct type_slot
    {
        std::array<char, wire::detail::k_max_type_name> name;
        std::size_t len;
        std::uint64_t id;
    };

    struct edge_slot
    {
        plexus::node_id node;
        topic_role role;
    };

public:
    topic_slot()
            : m_occupied{false}
            , m_truncated{false}
            , m_topic_len{0}
            , m_type_count{0}
            , m_edge_count{0}
            , m_edges{}
            , m_topic{}
            , m_types{}
    {
    }

    bool occupied() const noexcept
    {
        return m_occupied;
    }

    bool holds(std::string_view topic) const noexcept
    {
        return m_occupied && view(m_topic, m_topic_len) == topic;
    }

    void claim(std::string_view topic)
    {
        m_occupied  = true;
        m_topic_len = copy_bounded(m_topic, topic);
    }

    upsert_result upsert(const topic_edge &edge, bool clipped)
    {
        m_truncated   = m_truncated || clipped;
        bool new_edge = false;
        if(!note_edge(edge, new_edge))
            return upsert_result{upsert_outcome::dropped, false};
        const upsert_result t = note_type(edge);
        return upsert_result{t.outcome, new_edge || t.changed};
    }

    // An absent role means every role: the whole participant leaves. A slot left without edges is
    // freed. Returns whether any edge was dropped.
    bool drop(const plexus::node_id &node, std::optional<topic_role> role)
    {
        std::size_t kept = 0;
        for(std::size_t i = 0; i < m_edge_count; ++i)
            if(m_edges[i].node != node || (role && m_edges[i].role != *role))
                m_edges[kept++] = m_edges[i];
        const bool erased = kept != m_edge_count;
        m_edge_count      = kept;
        if(m_edge_count == 0)
            release();
        return erased;
    }

    template<typename Fn>
    void for_each(Fn &fn) const
    {
        for(std::size_t i = 0; i < m_edge_count; ++i)
            fn(record(m_edges[i]));
    }

private:
    bool m_occupied;
    bool m_truncated;
    std::size_t m_topic_len;
    std::size_t m_type_count;
    std::size_t m_edge_count;
    std::array<edge_slot, Edges> m_edges;
    std::array<char, wire::detail::k_max_fqn> m_topic;
    std::array<type_slot, k_topic_type_list_cap> m_types;

    // Clears the counts only: no byte past a count is ever read, and assigning a fresh slot would put
    // a slot-sized temporary on the stack.
    void release() noexcept
    {
        m_occupied   = false;
        m_truncated  = false;
        m_topic_len  = 0;
        m_type_count = 0;
    }

    template<std::size_t N>
    static std::string_view view(const std::array<char, N> &src, std::size_t len)
    {
        return std::string_view{src.data(), len};
    }

    template<std::size_t N>
    static std::size_t copy_bounded(std::array<char, N> &dst, std::string_view src)
    {
        const std::size_t len = std::min(src.size(), N);
        std::copy_n(src.begin(), len, dst.begin());
        return len;
    }

    // Returns false only when there is no room for a new edge; is_new reports whether one was pushed
    // rather than an existing edge declared again.
    bool note_edge(const topic_edge &edge, bool &is_new)
    {
        for(std::size_t i = 0; i < m_edge_count; ++i)
            if(m_edges[i].node == edge.node && m_edges[i].role == edge.role)
                return true;
        if(m_edge_count == Edges)
            return false;
        m_edges[m_edge_count++] = edge_slot{edge.node, edge.role};
        is_new                  = true;
        return true;
    }

    // Distinctness is settled on the numeric id, never on a string compare: the id is what the
    // declaration carries to tell two types apart, the names are what enumeration displays.
    upsert_result note_type(const topic_edge &edge)
    {
        if(!edge.type_id)
            return upsert_result{upsert_outcome::stored, false};
        for(std::size_t i = 0; i < m_type_count; ++i)
            if(m_types[i].id == *edge.type_id)
                return upsert_result{upsert_outcome::stored, false};
        if(m_type_count == k_topic_type_list_cap)
        {
            m_truncated = true;
            return upsert_result{upsert_outcome::truncated, false};
        }
        type_slot &slot = m_types[m_type_count++];
        slot.id         = *edge.type_id;
        slot.len        = copy_bounded(slot.name, edge.type_name);
        return upsert_result{upsert_outcome::stored, true};
    }

    topic_record record(const edge_slot &edge) const
    {
        type_name_list types{};
        types.count = m_type_count;
        for(std::size_t i = 0; i < m_type_count; ++i)
            types.names[i] = view(m_types[i].name, m_types[i].len);
        return topic_record{edge.node, view(m_topic, m_topic_len), types, edge.role, m_truncated};
    }
};

}

#endif
