#ifndef HPP_GUARD_PLEXUS_TESTING_DETAIL_NODE_VIEW_H
#define HPP_GUARD_PLEXUS_TESTING_DETAIL_NODE_VIEW_H

#include "plexus/detail/inspection_key.h"

#include <utility>
#include <type_traits>

namespace plexus::testing::detail {

template<typename Node>
class node_view
{
public:
    using engine_type = std::remove_reference_t<decltype(std::declval<Node &>().engine(std::declval<plexus::detail::inspection_key>()))>;

    node_view(Node &node, plexus::detail::inspection_key key) noexcept
            : m_node(node)
            , m_key(key)
    {
    }

    engine_type &engine() const noexcept
    {
        return m_node.engine(m_key);
    }

private:
    Node &m_node;
    plexus::detail::inspection_key m_key;
};

}

#endif
