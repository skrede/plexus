#ifndef HPP_GUARD_PLEXUS_TESTING_DETAIL_SESSION_VIEW_H
#define HPP_GUARD_PLEXUS_TESTING_DETAIL_SESSION_VIEW_H

#include "plexus/detail/inspection_key.h"

#include <utility>

namespace plexus::testing::detail {

template<typename Session>
class session_view
{
public:
    using subscribes_type = decltype(std::declval<Session &>().subscribes(std::declval<plexus::detail::inspection_key>()));
    using delivery_type   = decltype(std::declval<Session &>().delivery(std::declval<plexus::detail::inspection_key>()));
    using dispatch_type   = decltype(std::declval<Session &>().dispatch(std::declval<plexus::detail::inspection_key>()));
    using handshake_type  = decltype(std::declval<Session &>().handshake(std::declval<plexus::detail::inspection_key>()));
    using lifecycle_type  = decltype(std::declval<Session &>().lifecycle(std::declval<plexus::detail::inspection_key>()));
    using events_type     = decltype(std::declval<Session &>().events(std::declval<plexus::detail::inspection_key>()));
    using sender_type     = decltype(std::declval<Session &>().sender(std::declval<plexus::detail::inspection_key>()));

    session_view(Session &session, plexus::detail::inspection_key key) noexcept
            : m_session(session)
            , m_key(key)
    {
    }

    subscribes_type subscribes() const noexcept
    {
        return m_session.subscribes(m_key);
    }

    delivery_type delivery() const noexcept
    {
        return m_session.delivery(m_key);
    }

    dispatch_type dispatch() const noexcept
    {
        return m_session.dispatch(m_key);
    }

    handshake_type handshake() const noexcept
    {
        return m_session.handshake(m_key);
    }

    lifecycle_type lifecycle() const noexcept
    {
        return m_session.lifecycle(m_key);
    }

    events_type events() const noexcept
    {
        return m_session.events(m_key);
    }

    sender_type sender() const noexcept
    {
        return m_session.sender(m_key);
    }

private:
    Session &m_session;
    plexus::detail::inspection_key m_key;
};

}

#endif
