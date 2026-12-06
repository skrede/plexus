#ifndef HPP_GUARD_PLEXUS_TESTING_INSPECT_H
#define HPP_GUARD_PLEXUS_TESTING_INSPECT_H

#include "plexus/detail/inspection_key.h"

#include <functional>
#include <type_traits>

namespace plexus::testing {

struct inspection_access
{
    static plexus::detail::inspection_key key() noexcept
    {
        return plexus::detail::inspection_key{};
    }
};

template<typename Node>
class node_view
{
public:
    using engine_type = std::conditional_t<std::is_const_v<Node>, const typename std::remove_const_t<Node>::engine_type, typename std::remove_const_t<Node>::engine_type>;

    explicit node_view(Node &node) noexcept
            : m_node(node)
    {
    }

    engine_type &engine() const noexcept
    {
        return m_node.get().engine(inspection_access::key());
    }

private:
    std::reference_wrapper<Node> m_node;
};

template<typename Node>
node_view<Node> inspect(Node &node) noexcept
{
    return node_view<Node>{node};
}

}

#endif
