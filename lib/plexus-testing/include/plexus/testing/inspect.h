#ifndef HPP_GUARD_PLEXUS_TESTING_INSPECT_H
#define HPP_GUARD_PLEXUS_TESTING_INSPECT_H

#include "plexus/testing/detail/node_view.h"
#include "plexus/testing/detail/session_view.h"

#include "plexus/detail/inspection_key.h"

namespace plexus::testing {

template<typename Node>
using engine_t = typename detail::node_view<Node>::engine_type;

struct inspection_access
{
    static plexus::detail::inspection_key key() noexcept
    {
        return plexus::detail::inspection_key{};
    }
};

template<typename Node>
detail::node_view<Node> inspect(Node &node) noexcept
{
    return detail::node_view<Node>{node, inspection_access::key()};
}

template<typename Session>
    requires requires(Session &session) { session.lifecycle(inspection_access::key()); }
detail::session_view<Session> inspect(Session &session) noexcept
{
    return detail::session_view<Session>{session, inspection_access::key()};
}

}

#endif
