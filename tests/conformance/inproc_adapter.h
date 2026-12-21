#ifndef HPP_GUARD_TESTS_CONFORMANCE_INPROC_ADAPTER_H
#define HPP_GUARD_TESTS_CONFORMANCE_INPROC_ADAPTER_H

#include "plexus/inproc/inproc_bus.h"
#include "plexus/inproc/inproc_channel.h"
#include "plexus/inproc/inproc_executor.h"
#include "plexus/inproc/inproc_transport.h"

#include "plexus/io/endpoint.h"

#include "plexus/testing/test_clock.h"
#include "plexus/testing/conformance_adapter.h"

#include <cstdint>
#include <string_view>

namespace conformance_inproc {

using clock_type = plexus::testing::test_clock;

// The listener registers the served name inside each scenario; the refused name is never registered. A dial is
// never held pending, and neither the scheme nor the address is checked, so the pending, unserved and malformed
// endpoints are never read.
struct inproc_adapter
{
    using channel_type   = plexus::inproc::inproc_channel<clock_type>;
    using transport_type = plexus::inproc::inproc_transport<clock_type>;

    static constexpr std::string_view name    = "inproc";
    static constexpr std::int32_t pump_budget = 64;
    static constexpr plexus::testing::conformance_config config{.delivers_accepts = true, .reports_listen_conflict = true};

    inproc_adapter()
            : m_bus()
            , m_ex(m_bus)
            , m_dialer(m_ex, m_bus)
            , m_listener(m_ex, m_bus)
    {
        clock_type::reset();
    }

    inproc_adapter(const inproc_adapter &)            = delete;
    inproc_adapter &operator=(const inproc_adapter &) = delete;

    transport_type &listener() noexcept
    {
        return m_listener;
    }

    transport_type &dialer() noexcept
    {
        return m_dialer;
    }

    bool pump()
    {
        return m_ex.step();
    }

    plexus::io::endpoint served_endpoint() const
    {
        return {"inproc", "served"};
    }

    plexus::io::endpoint refused_endpoint() const
    {
        return {"inproc", "refused"};
    }

    plexus::io::endpoint pending_endpoint() const
    {
        return {"inproc", "pending"};
    }

    plexus::io::endpoint unserved_endpoint() const
    {
        return {"unserved", "nowhere"};
    }

    plexus::io::endpoint malformed_endpoint() const
    {
        return {"inproc", ""};
    }

private:
    plexus::inproc::inproc_bus<clock_type> m_bus;
    plexus::inproc::inproc_executor<clock_type> m_ex;
    transport_type m_dialer;
    transport_type m_listener;
};

static_assert(plexus::testing::conformance_adapter<inproc_adapter>);

}

#endif
