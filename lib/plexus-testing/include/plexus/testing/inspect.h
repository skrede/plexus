#ifndef HPP_GUARD_PLEXUS_TESTING_INSPECT_H
#define HPP_GUARD_PLEXUS_TESTING_INSPECT_H

#include "plexus/testing/detail/node_view.h"
#include "plexus/testing/detail/engine_view.h"
#include "plexus/testing/detail/session_view.h"
#include "plexus/testing/detail/forwarder_view.h"

#include "plexus/detail/inspection_key.h"

namespace plexus::testing {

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

template<typename Engine>
    requires requires { typename Engine::registry_type; }
detail::engine_view<Engine> inspect(Engine &engine) noexcept
{
    return detail::engine_view<Engine>{engine, inspection_access::key()};
}

template<typename Session>
    requires requires(Session &session) { session.subscribes(inspection_access::key()); }
detail::session_view<Session> inspect(Session &session) noexcept
{
    return detail::session_view<Session>{session, inspection_access::key()};
}

template<typename Forwarder>
    requires requires(Forwarder &forwarder) { forwarder.demand(inspection_access::key()); }
detail::forwarder_view<Forwarder> inspect(Forwarder &forwarder) noexcept
{
    return detail::forwarder_view<Forwarder>{forwarder, inspection_access::key()};
}

}

#endif
