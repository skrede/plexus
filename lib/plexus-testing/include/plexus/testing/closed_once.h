#ifndef HPP_GUARD_PLEXUS_TESTING_CLOSED_ONCE_H
#define HPP_GUARD_PLEXUS_TESTING_CLOSED_ONCE_H

#include "plexus/detail/compat.h"

#include <utility>

namespace plexus::testing {

// Runs a transport double's on_closed handler on the caller's stack, where a real transport posts it. The handler may
// destroy the double, so the double's close() fires it last.
class closed_once
{
public:
    closed_once() noexcept
            : m_on_closed_cb()
    {
    }

    void install(plexus::detail::move_only_function<void()> cb)
    {
        m_on_closed_cb = std::move(cb);
    }

    void fire()
    {
        if(auto cb = std::exchange(m_on_closed_cb, nullptr))
            cb();
    }

private:
    plexus::detail::move_only_function<void()> m_on_closed_cb;
};

}

#endif
