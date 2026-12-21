#ifndef HPP_GUARD_TESTS_CONFORMANCE_STREAM_ADAPTERS_H
#define HPP_GUARD_TESTS_CONFORMANCE_STREAM_ADAPTERS_H

#include "plexus/asio/asio_channel.h"
#include "plexus/asio/asio_transport.h"

#if !defined(_WIN32)
    #include "plexus/asio/unix_channel.h"
    #include "plexus/asio/unix_transport.h"
#endif

#include "plexus/io/endpoint.h"

#include "plexus/testing/conformance_adapter.h"

#include <asio/ip/tcp.hpp>
#include <asio/ip/address.hpp>

#include <asio/io_context.hpp>

#include <chrono>
#include <string>
#include <cstdint>
#include <cstdlib>
#include <filesystem>
#include <string_view>
#include <system_error>

namespace conformance_stream {

// A completion comes from the kernel, so pump() waits at most turn_bound for one: pump_budget turns give a wait ten
// seconds before it gives up, where a healthy loopback completes in a few turns.
template<typename Transport>
class stream_pair
{
public:
    using channel_type   = typename Transport::channel_type;
    using transport_type = Transport;

    static constexpr std::chrono::milliseconds turn_bound{50};
    static constexpr std::int32_t pump_budget = 200;

    stream_pair()
            : m_io()
            , m_dialer(m_io)
            , m_listener(m_io)
    {
    }

    stream_pair(const stream_pair &)            = delete;
    stream_pair &operator=(const stream_pair &) = delete;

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

protected:
    ::asio::io_context &io() noexcept
    {
        return m_io;
    }

private:
    ::asio::io_context m_io;
    Transport m_dialer;
    Transport m_listener;
};

// The served endpoint is the port-0 request, which the scenarios replace with the bound endpoint listen returns. The
// refused port is bound and never listened on, so a connect to it is refused and no other socket can take it.
class tcp_adapter : public stream_pair<plexus::asio::asio_transport>
{
public:
    static constexpr std::string_view name = "tcp";
    static constexpr plexus::testing::conformance_config config{.delivers_accepts = true, .reports_listen_conflict = true, .parses_addresses = true};

    tcp_adapter()
            : m_refused(io(), ::asio::ip::tcp::endpoint{::asio::ip::make_address("127.0.0.1"), 0})
    {
    }

    plexus::io::endpoint served_endpoint() const
    {
        return {"tcp", "127.0.0.1:0"};
    }

    plexus::io::endpoint refused_endpoint() const
    {
        return {"tcp", "127.0.0.1:" + std::to_string(m_refused.local_endpoint().port())};
    }

    plexus::io::endpoint pending_endpoint() const
    {
        return {"tcp", "192.0.2.1:9"};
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
    ::asio::ip::tcp::socket m_refused;
};

static_assert(plexus::testing::conformance_adapter<tcp_adapter>);

#if !defined(_WIN32)
// A short directory under /tmp keeps the private bind path inside sun_path on every POSIX host. It is a base of the
// adapter, so it outlives the transports, whose listener unlinks its socket on destruction.
class socket_dir
{
public:
    socket_dir()
            : m_dir(make_dir())
    {
    }

    ~socket_dir()
    {
        std::error_code ec;
        std::filesystem::remove_all(m_dir, ec);
    }

    socket_dir(const socket_dir &)            = delete;
    socket_dir &operator=(const socket_dir &) = delete;

    plexus::io::endpoint at(const std::string &name) const
    {
        return {"unix", m_dir + "/" + name};
    }

private:
    std::string m_dir;

    static std::string make_dir()
    {
        char pattern[]   = "/tmp/pxconf-XXXXXX";
        const char *made = ::mkdtemp(pattern);
        return made ? made : "";
    }
};

class unix_adapter : private socket_dir, public stream_pair<plexus::asio::unix_transport>
{
public:
    static constexpr std::string_view name = "unix";
    static constexpr plexus::testing::conformance_config config{.delivers_accepts = true, .reports_listen_conflict = true, .parses_addresses = true};

    plexus::io::endpoint served_endpoint() const
    {
        return at("served");
    }

    plexus::io::endpoint refused_endpoint() const
    {
        return at("refused");
    }

    plexus::io::endpoint pending_endpoint() const
    {
        return at("pending");
    }

    plexus::io::endpoint unserved_endpoint() const
    {
        return {"unserved", "nowhere"};
    }

    plexus::io::endpoint malformed_endpoint() const
    {
        return {"unix", ""};
    }
};

static_assert(plexus::testing::conformance_adapter<unix_adapter>);
#endif

}

#endif
