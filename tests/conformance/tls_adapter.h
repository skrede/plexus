#ifndef HPP_GUARD_TESTS_CONFORMANCE_TLS_ADAPTER_H
#define HPP_GUARD_TESTS_CONFORMANCE_TLS_ADAPTER_H

#include "integration/common/tls_retire_drain_common.h"

#include "plexus/tls/tls_channel.h"
#include "plexus/tls/tls_transport.h"

#include "plexus/io/endpoint.h"

#include "plexus/testing/conformance_adapter.h"

#include <asio/ip/tcp.hpp>
#include <asio/ip/address.hpp>

#include <asio/io_context.hpp>

#include <chrono>
#include <string>
#include <cstdint>
#include <string_view>

namespace conformance_tls {

// The handshake completes on kernel I/O, so pump() waits at most turn_bound for one completion, as the stream adapters'
// does. The credentials are declared first, so they outlive the transports built on them. The refused port is bound and
// never listened on, so a connect to it is refused and no other socket can take it.
class tls_adapter
{
public:
    using channel_type   = plexus::tls::tls_channel;
    using transport_type = plexus::tls::tls_transport;

    static constexpr std::string_view name = "tls";
    static constexpr plexus::testing::conformance_config config{.delivers_accepts = true, .reports_listen_conflict = true, .parses_addresses = true};
    static constexpr std::chrono::milliseconds turn_bound{50};
    static constexpr std::int32_t pump_budget = 200;

    tls_adapter()
            : m_credentials()
            , m_io()
            , m_dialer(m_io, m_credentials.client)
            , m_listener(m_io, m_credentials.server)
            , m_refused(m_io, ::asio::ip::tcp::endpoint{::asio::ip::make_address("127.0.0.1"), 0})
    {
    }

    tls_adapter(const tls_adapter &)            = delete;
    tls_adapter &operator=(const tls_adapter &) = delete;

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
        m_io.restart();
        return m_io.run_one_for(turn_bound) > 0;
    }

    plexus::io::endpoint served_endpoint() const
    {
        return {"tls", "127.0.0.1:0"};
    }

    plexus::io::endpoint refused_endpoint() const
    {
        return {"tls", "127.0.0.1:" + std::to_string(m_refused.local_endpoint().port())};
    }

    plexus::io::endpoint pending_endpoint() const
    {
        return {"tls", "192.0.2.1:9"};
    }

    plexus::io::endpoint unserved_endpoint() const
    {
        return {"unserved", "nowhere"};
    }

    plexus::io::endpoint malformed_endpoint() const
    {
        return {"tls", "not-an-address"};
    }

private:
    tls_retire_drain::mutual_credentials m_credentials;
    ::asio::io_context m_io;
    transport_type m_dialer;
    transport_type m_listener;
    ::asio::ip::tcp::socket m_refused;
};

static_assert(plexus::testing::conformance_adapter<tls_adapter>);

}

#endif
