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
    using engine_type     = std::conditional_t<std::is_const_v<Node>, const typename std::remove_const_t<Node>::engine_type, typename std::remove_const_t<Node>::engine_type>;
    using discovery_type  = decltype(std::declval<Node &>().discovery(std::declval<plexus::detail::inspection_key>()));
    using rpc_type        = decltype(std::declval<Node &>().rpc(std::declval<plexus::detail::inspection_key>()));
    using presence_type   = decltype(std::declval<Node &>().presence(std::declval<plexus::detail::inspection_key>()));
    using self_route_type = decltype(std::declval<Node &>().self_route(std::declval<plexus::detail::inspection_key>()));

    node_view(Node &node, plexus::detail::inspection_key key) noexcept
            : m_node(node)
            , m_key(key)
    {
    }

    engine_type &engine() const noexcept
    {
        return m_node.engine(m_key);
    }

    discovery_type discovery() const noexcept
    {
        return m_node.discovery(m_key);
    }

    rpc_type rpc() const noexcept
    {
        return m_node.rpc(m_key);
    }

    presence_type presence() const noexcept
    {
        return m_node.presence(m_key);
    }

    self_route_type self_route() const noexcept
    {
        return m_node.self_route(m_key);
    }

private:
    Node &m_node;
    plexus::detail::inspection_key m_key;
};

}

#endif
