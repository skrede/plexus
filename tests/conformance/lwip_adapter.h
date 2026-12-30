#ifndef HPP_GUARD_TESTS_CONFORMANCE_LWIP_ADAPTER_H
#define HPP_GUARD_TESTS_CONFORMANCE_LWIP_ADAPTER_H

#include "lwip_loopback.h"

#include "seam/host_tcp_listener.h"

#include "plexus/freertos/lwip_transport.h"
#include "plexus/freertos/freertos_executor.h"

#include "plexus/io/endpoint.h"

#include "plexus/testing/conformance_adapter.h"

#include <chrono>
#include <thread>
#include <cstdint>
#include <string_view>

namespace conformance_lwip {

// The transport's poll() does not say whether it delivered anything, so a turn polls until the executor runs a unit
// of work or turn_bound has passed.
class lwip_adapter
{
public:
    using transport_type = plexus::freertos::lwip_transport<loopback_socket, loopback_acceptor, 2>;
    using channel_type   = transport_type::channel_type;

    static constexpr std::string_view name = "lwip";
    static constexpr plexus::testing::conformance_config config{.holds_pending_dial = true, .delivers_accepts = true, .reports_listen_conflict = true};
    static constexpr std::chrono::milliseconds turn_bound{50};
    static constexpr std::int32_t pump_budget = 200;

    lwip_adapter()
            : m_ex()
            , m_refused()
            , m_dialer(m_ex)
            , m_listener(m_ex)
    {
    }

    lwip_adapter(const lwip_adapter &)            = delete;
    lwip_adapter &operator=(const lwip_adapter &) = delete;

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
        const auto deadline = std::chrono::steady_clock::now() + turn_bound;
        while(std::chrono::steady_clock::now() < deadline)
        {
            m_dialer.poll();
            m_listener.poll();
            if(m_ex.pump())
                return true;
            std::this_thread::sleep_for(std::chrono::milliseconds{1});
        }
        return false;
    }

    // listen() returns the endpoint it was given, so the port must be known before the listen.
    plexus::io::endpoint served_endpoint() const
    {
        plexus::test::host_tcp_listener probe;
        (void)probe.bind_and_listen({"tcp", "127.0.0.1:0"});
        return probe.local_endpoint();
    }

    plexus::io::endpoint refused_endpoint() const
    {
        return m_refused.endpoint();
    }

    plexus::io::endpoint pending_endpoint() const
    {
        return k_unanswered;
    }

    plexus::io::endpoint unserved_endpoint() const
    {
        return {"unserved", "nowhere"};
    }

    plexus::io::endpoint malformed_endpoint() const
    {
        return {"tcp", "not-an-address"};
    }

private:
    plexus::freertos::freertos_executor m_ex;
    refusing_port m_refused;
    transport_type m_dialer;
    transport_type m_listener;
};

static_assert(plexus::testing::conformance_adapter<lwip_adapter>);

}

#endif
