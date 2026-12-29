#include "host_tcp_socket.h"
#include "host_tcp_listener.h"
#include "host_loopback_pair.h"
#include "scripted_dial_socket.h"

#include "plexus/freertos/lwip_transport.h"
#include "plexus/freertos/freertos_executor.h"

#include "plexus/io/endpoint.h"
#include "plexus/io/io_error.h"
#include "plexus/io/bound_endpoint.h"

#include <catch2/catch_test_macros.hpp>

#include <memory>
#include <string>
#include <vector>
#include <cstdint>
#include <utility>

using plexus::test::g_dial_script;
using plexus::test::host_tcp_socket;
using plexus::test::host_tcp_listener;
using plexus::test::scripted_dial_socket;

namespace {

using listen_transport = plexus::freertos::lwip_transport<host_tcp_socket, host_tcp_listener>;
using dial_transport   = plexus::freertos::lwip_transport<scripted_dial_socket>;

const plexus::io::endpoint k_any_port{"tcp", "127.0.0.1:0"};

plexus::io::endpoint loopback(std::uint16_t port)
{
    return {"tcp", "127.0.0.1:" + std::to_string(port)};
}

bool accepts_a_client(listen_transport &transport, std::uint16_t port)
{
    std::unique_ptr<listen_transport::channel_type> accepted;
    transport.on_accepted([&accepted](std::unique_ptr<listen_transport::channel_type> ch) { accepted = std::move(ch); });
    host_tcp_socket client;
    if(client.connect(loopback(port)))
        return false;
    return plexus::test::poll_until([&transport] { transport.poll(); }, [&accepted] { return accepted != nullptr; });
}

}

TEST_CASE("lwip listen: a port 0 listen returns the bound port and is a wildcard whatever its host", "[seam][lwip_listen]")
{
    plexus::freertos::freertos_executor ex;
    listen_transport transport{ex};

    const plexus::io::listen_result bound = transport.listen(k_any_port);

    REQUIRE(bound.has_value());
    CHECK(bound->port != 0);
    CHECK(bound->wildcard);
    CHECK(accepts_a_client(transport, bound->port));
}

TEST_CASE("lwip listen: a listen on a bound port returns address_in_use and raises no on_error", "[seam][lwip_listen]")
{
    plexus::freertos::freertos_executor ex;
    listen_transport first{ex};
    listen_transport second{ex};
    std::uint32_t errors = 0;
    second.on_error([&errors](plexus::io::io_error) { ++errors; });
    const plexus::io::listen_result bound = first.listen(k_any_port);
    REQUIRE(bound.has_value());

    const plexus::io::listen_result refused = second.listen(loopback(bound->port));
    second.poll();
    ex.drain();

    REQUIRE_FALSE(refused.has_value());
    CHECK(refused.error() == plexus::io::io_error::address_in_use);
    CHECK(errors == 0);
}

TEST_CASE("lwip listen: a failed listen leaves the transport's earlier listener accepting", "[seam][lwip_listen]")
{
    plexus::freertos::freertos_executor ex;
    listen_transport transport{ex};
    const plexus::io::listen_result bound = transport.listen(k_any_port);
    REQUIRE(bound.has_value());

    const plexus::io::listen_result refused = transport.listen(loopback(bound->port));

    REQUIRE_FALSE(refused.has_value());
    CHECK(refused.error() == plexus::io::io_error::address_in_use);
    CHECK(accepts_a_client(transport, bound->port));
}

TEST_CASE("lwip listen: closing the transport posts one on_closed after the aborted dial's failure", "[seam][lwip_listen]")
{
    g_dial_script = plexus::test::dial_script{};
    plexus::freertos::freertos_executor ex;
    dial_transport transport{ex};
    std::vector<std::string> events;
    transport.on_dial_failed([&events](const plexus::io::endpoint &, plexus::io::io_error, plexus::io::dial_token) { events.emplace_back("dial_failed"); });
    transport.on_closed([&events] { events.emplace_back("closed"); });

    transport.dial(loopback(7000));
    transport.close();
    transport.close();
    CHECK(events.empty());

    transport.poll();
    ex.drain();
    CHECK(events == std::vector<std::string>{"dial_failed", "closed"});
}
