#ifndef HPP_GUARD_PLEXUS_TESTING_INSPECT_H
#define HPP_GUARD_PLEXUS_TESTING_INSPECT_H

#include "plexus/detail/inspection_key.h"

#include <utility>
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
    using engine_type     = std::conditional_t<std::is_const_v<Node>, const typename std::remove_const_t<Node>::engine_type, typename std::remove_const_t<Node>::engine_type>;
    using discovery_type  = decltype(std::declval<Node &>().discovery(inspection_access::key()));
    using rpc_type        = decltype(std::declval<Node &>().rpc(inspection_access::key()));
    using presence_type   = decltype(std::declval<Node &>().presence(inspection_access::key()));
    using self_route_type = decltype(std::declval<Node &>().self_route(inspection_access::key()));

    explicit node_view(Node &node) noexcept
            : m_node(node)
    {
    }

    engine_type &engine() const noexcept
    {
        return m_node.engine(inspection_access::key());
    }

    discovery_type discovery() const noexcept
    {
        return m_node.discovery(inspection_access::key());
    }

    rpc_type rpc() const noexcept
    {
        return m_node.rpc(inspection_access::key());
    }

    presence_type presence() const noexcept
    {
        return m_node.presence(inspection_access::key());
    }

    self_route_type self_route() const noexcept
    {
        return m_node.self_route(inspection_access::key());
    }

private:
    Node &m_node;
};

template<typename Engine>
class engine_view
{
public:
    using graph_hub_type = decltype(std::declval<Engine &>().graph_hub(inspection_access::key()));
    using observers_type = decltype(std::declval<Engine &>().observers(inspection_access::key()));
    using announcer_type = decltype(std::declval<Engine &>().announcer(inspection_access::key()));

    explicit engine_view(Engine &engine) noexcept
            : m_engine(engine)
    {
    }

    graph_hub_type graph_hub() const noexcept
    {
        return m_engine.graph_hub(inspection_access::key());
    }

    observers_type observers() const noexcept
    {
        return m_engine.observers(inspection_access::key());
    }

    announcer_type announcer() const noexcept
    {
        return m_engine.announcer(inspection_access::key());
    }

private:
    Engine &m_engine;
};

template<typename Session>
class session_view
{
public:
    using subscribes_type = decltype(std::declval<Session &>().subscribes(inspection_access::key()));
    using delivery_type   = decltype(std::declval<Session &>().delivery(inspection_access::key()));
    using dispatch_type   = decltype(std::declval<Session &>().dispatch(inspection_access::key()));
    using handshake_type  = decltype(std::declval<Session &>().handshake(inspection_access::key()));
    using lifecycle_type  = decltype(std::declval<Session &>().lifecycle(inspection_access::key()));
    using events_type     = decltype(std::declval<Session &>().events(inspection_access::key()));
    using sender_type     = decltype(std::declval<Session &>().sender(inspection_access::key()));

    explicit session_view(Session &session) noexcept
            : m_session(session)
    {
    }

    subscribes_type subscribes() const noexcept
    {
        return m_session.subscribes(inspection_access::key());
    }

    delivery_type delivery() const noexcept
    {
        return m_session.delivery(inspection_access::key());
    }

    dispatch_type dispatch() const noexcept
    {
        return m_session.dispatch(inspection_access::key());
    }

    handshake_type handshake() const noexcept
    {
        return m_session.handshake(inspection_access::key());
    }

    lifecycle_type lifecycle() const noexcept
    {
        return m_session.lifecycle(inspection_access::key());
    }

    events_type events() const noexcept
    {
        return m_session.events(inspection_access::key());
    }

    sender_type sender() const noexcept
    {
        return m_session.sender(inspection_access::key());
    }

private:
    Session &m_session;
};

template<typename Node>
node_view<Node> inspect(Node &node) noexcept
{
    return node_view<Node>{node};
}

template<typename Engine>
    requires requires { typename Engine::registry_type; }
engine_view<Engine> inspect(Engine &engine) noexcept
{
    return engine_view<Engine>{engine};
}

template<typename Session>
    requires requires(Session &session) { session.subscribes(inspection_access::key()); }
session_view<Session> inspect(Session &session) noexcept
{
    return session_view<Session>{session};
}

}

#endif
