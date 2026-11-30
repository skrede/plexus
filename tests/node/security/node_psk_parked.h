#ifndef HPP_GUARD_TESTS_NODE_SECURITY_NODE_PSK_PARKED_H
#define HPP_GUARD_TESTS_NODE_SECURITY_NODE_PSK_PARKED_H

#include "plexus/inproc/inproc_timer.h"
#include "plexus/inproc/inproc_policy.h"
#include "plexus/inproc/inproc_executor.h"

#include "plexus/detail/compat.h"

#include "plexus/policy.h"

#include <chrono>
#include <vector>
#include <cstddef>
#include <utility>
#include <system_error>

namespace node_psk_fixture {

// While parking, an expiry's success completion is held instead of run; release() posts the held ones in order. A
// completion queued with success outlives a later cancel or re-arm, as an asio steady_timer's does.
class expiry_lot
{
public:
    expiry_lot()
            : m_parking(false)
            , m_held()
    {
    }

    void park()
    {
        m_parking = true;
    }

    bool parking() const noexcept
    {
        return m_parking;
    }

    void hold(plexus::detail::move_only_function<void()> completion)
    {
        m_held.push_back(std::move(completion));
    }

    std::size_t held() const noexcept
    {
        return m_held.size();
    }

    void release(plexus::inproc::inproc_executor<> &ex)
    {
        m_parking = false;
        for(auto &completion : std::exchange(m_held, {}))
            ex.post(std::move(completion));
    }

private:
    bool m_parking;
    std::vector<plexus::detail::move_only_function<void()>> m_held;
};

inline expiry_lot &expiries()
{
    static expiry_lot lot;
    return lot;
}

class parked_timer
{
public:
    explicit parked_timer(plexus::inproc::inproc_executor<> &ex)
            : m_inner(ex)
    {
    }

    parked_timer(plexus::inproc::inproc_executor<> &ex, std::error_code &)
            : parked_timer(ex)
    {
    }

    void expires_after(std::chrono::milliseconds d)
    {
        m_inner.expires_after(d);
    }

    void async_wait(plexus::detail::move_only_function<void(std::error_code)> handler)
    {
        m_inner.async_wait(
                [handler = std::move(handler)](std::error_code ec) mutable
                {
                    if(ec || !expiries().parking())
                        return handler(ec);
                    expiries().hold([handler = std::move(handler)]() mutable { handler(std::error_code{}); });
                });
    }

    void cancel()
    {
        m_inner.cancel();
    }

private:
    plexus::inproc::inproc_timer<> m_inner;
};

struct parked_policy : plexus::inproc::inproc_policy
{
    using timer_type = parked_timer;
};

static_assert(plexus::Policy<parked_policy>);

}

#endif
