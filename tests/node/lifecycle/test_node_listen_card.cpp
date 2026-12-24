#if defined(PLEXUS_HAVE_CRYPTO)
    #include "tls_retire_drain_common.h"
#endif
#include "test_node_discovery_common.h"
#include "test_node_native_discovery_common.h"

#include "plexus/node.h"

#include "plexus/io/endpoint.h"
#include "plexus/io/node_name.h"
#include "plexus/io/bound_endpoint.h"

#include "plexus/asio/asio_policy.h"
#include "plexus/asio/udp_transport.h"
#include "plexus/asio/asio_transport.h"
#include "plexus/asio/unix_transport.h"

#if defined(PLEXUS_HAVE_CRYPTO)
    #include "plexus/tls/tls_transport.h"
#endif

#include "plexus/discovery/contact_card.h"
#include "plexus/discovery/static_discovery.h"

#include "plexus/testing/pump.h"
#include "plexus/testing/inspect.h"
#include "plexus/testing/platform.h"

#include <catch2/catch_test_macros.hpp>

#include <asio/io_context.hpp>

#include <asio/ip/tcp.hpp>

#include <string>
#include <vector>
#include <cstdint>
#include <algorithm>
#include <filesystem>
#include <system_error>

using namespace node_discovery_fixture;

namespace {

namespace pio    = plexus::io;
namespace pasio  = plexus::asio;
namespace native = node_native_discovery_fixture;

using bound_list = std::vector<pio::bound_endpoint>;

// One node over its own transports, every endpoint it bound, and the card a browser of its discovery last saw.
template<typename... Transports>
struct listening_node
{
    static_discovery disc;
    recording_browser browser;
    plexus::node_id id;
    plexus::node<pasio::asio_policy, Transports...> node;
    bound_list bound;

    explicit listening_node(::asio::io_context &io, Transports &...transports)
            : disc({})
            , browser()
            , id(make_id(0x2A))
            , node(io, disc, id, transports..., make_opts())
            , bound()
    {
        browser.attach(disc);
    }

    const pio::bound_endpoint &listen(const pio::endpoint &ep)
    {
        const pio::listen_result result = node.listen(ep);
        REQUIRE(result.has_value());
        bound.push_back(*result);
        return bound.back();
    }

    const service_info &card() const
    {
        const service_info *found = browser.latest_for(pio::node_name_of(id));
        REQUIRE(found != nullptr);
        return *found;
    }
};

// The card's port keys are the bound ports, one key per listen that has a port, and nothing else.
void check_card_is_what_was_bound(const service_info &card, const bound_list &bound)
{
    std::ptrdiff_t with_port = 0;
    for(const pio::bound_endpoint &b : bound)
    {
        if(b.port == 0)
            continue;
        ++with_port;
        CHECK(plexus::discovery::read_transport_port(card.metadata, b.local.scheme) == b.port);
    }
    CHECK(std::ranges::count_if(card.metadata, [](const auto &kv) { return kv.first.ends_with("/port"); }) == with_port);
}

bool host_has_ipv6(::asio::io_context &io)
{
    std::error_code ec;
    ::asio::ip::tcp::acceptor probe(io);
    probe.open(::asio::ip::tcp::v6(), ec);
    if(!ec)
        probe.bind({::asio::ip::address_v6::loopback(), 0}, ec);
    return !ec;
}

}

TEST_CASE("node listen card carries an explicit port as itself", "[node][listen]")
{
    ::asio::io_context io;
    pasio::asio_transport tcp{io};
    listening_node host{io, tcp};

    CHECK(host.listen({"tcp", "127.0.0.1:18831"}).port == 18831);
    check_card_is_what_was_bound(host.card(), host.bound);
    CHECK(host.card().endpoint.address == "127.0.0.1");
}

TEST_CASE("node listen card carries the port the OS chose for port 0", "[node][listen]")
{
    ::asio::io_context io;
    pasio::asio_transport tcp{io};
    listening_node host{io, tcp};

    CHECK(host.listen({"tcp", "127.0.0.1:0"}).port != 0);
    check_card_is_what_was_bound(host.card(), host.bound);
    CHECK(plexus::discovery::read_transport_port(host.card().metadata, "tcp") == tcp.port());
}

#if !defined(_WIN32)
TEST_CASE("node listen card carries neither port nor host for a unix listen", "[node][listen]")
{
    const std::filesystem::path dir = plexus::testing::make_temp_dir("pxlc-");
    {
        ::asio::io_context io;
        pasio::unix_transport local{io};
        pasio::asio_transport tcp{io};
        listening_node host{io, local, tcp};

        CHECK(host.listen({"unix", (dir / "s").string()}).port == 0);
        check_card_is_what_was_bound(host.card(), host.bound);
        CHECK(host.card().endpoint.address.empty());
    }
    std::error_code ec;
    std::filesystem::remove_all(dir, ec);
}
#endif

#if defined(PLEXUS_HAVE_CRYPTO)
TEST_CASE("node listen card carries the port each of two port-0 listens bound, under its own scheme", "[node][listen][tls]")
{
    const tls_retire_drain::mutual_credentials creds;
    ::asio::io_context io;
    pasio::asio_transport tcp{io};
    plexus::tls::tls_transport tls{io, creds.server};
    listening_node host{io, tcp, tls};

    const std::uint16_t tcp_port = host.listen({"tcp", "127.0.0.1:0"}).port;
    const std::uint16_t tls_port = host.listen({"tls", "127.0.0.1:0"}).port;
    CHECK(tcp_port != 0);
    CHECK(tls_port != 0);
    CHECK(tcp_port != tls_port);
    check_card_is_what_was_bound(host.card(), host.bound);
}
#endif

TEST_CASE("node listen card carries no host for an IPv4 wildcard listen", "[node][listen]")
{
    ::asio::io_context io;
    pasio::asio_transport tcp{io};
    listening_node host{io, tcp};

    CHECK(host.listen({"tcp", "0.0.0.0:0"}).wildcard);
    check_card_is_what_was_bound(host.card(), host.bound);
    CHECK(host.card().endpoint.address.empty());
}

TEST_CASE("node listen card carries no host for an IPv6 wildcard listen", "[node][listen]")
{
    ::asio::io_context io;
    if(!host_has_ipv6(io))
        SKIP("the host has no IPv6");
    pasio::asio_transport tcp{io};
    listening_node host{io, tcp};

    CHECK(host.listen({"tcp", ":::0"}).wildcard);
    check_card_is_what_was_bound(host.card(), host.bound);
    CHECK(host.card().endpoint.address.empty());
}

TEST_CASE("node listen card takes its host from the concrete listen, whichever side of a wildcard listen it is on", "[node][listen]")
{
    ::asio::io_context io;
    pasio::asio_transport tcp{io};
    pasio::udp_transport udp{io};
    listening_node host{io, tcp, udp};

    SECTION("wildcard first")
    {
        CHECK(host.listen({"tcp", "0.0.0.0:0"}).wildcard);
        CHECK(host.card().endpoint.address.empty());
        CHECK_FALSE(host.listen({"udp", "127.0.0.1:0"}).wildcard);
    }
    SECTION("concrete first")
    {
        CHECK_FALSE(host.listen({"tcp", "127.0.0.1:0"}).wildcard);
        CHECK(host.listen({"udp", "0.0.0.0:0"}).wildcard);
    }
    CHECK(host.card().endpoint.address == "127.0.0.1");
    check_card_is_what_was_bound(host.card(), host.bound);
}

TEST_CASE("node listen card of a wildcard listen leaves a static-discovery peer without the endpoint", "[node][listen]")
{
    ::asio::io_context io;
    pasio::asio_transport tcp{io};
    pasio::asio_transport peer_tcp{io};
    listening_node host{io, tcp};
    plexus::node<pasio::asio_policy, pasio::asio_transport> peer{io, host.disc, make_id(0x2B), peer_tcp, make_opts()};

    host.listen({"tcp", "0.0.0.0:0"});
    io.poll();
    CHECK_FALSE(plexus::testing::inspect(peer).engine().awareness().routes().peers().contains(host.id));
}

TEST_CASE("node listen card of a wildcard listen reaches a multicast peer as the datagram's source and the bound port", "[node][listen]")
{
    using wired_discovery = plexus::discovery::multicast_discovery<native::wiring_datagram_socket, pasio::asio_policy>;

    ::asio::io_context io;
    native::wiring_datagram_socket socket_a{io, "127.0.1.1"};
    native::wiring_datagram_socket socket_b{io, "127.0.1.2"};
    socket_a.pair_with(socket_b);
    socket_b.pair_with(socket_a);
    wired_discovery disc_a{io, socket_a};
    wired_discovery disc_b{io, socket_b};
    pasio::asio_transport tcp_a{io};
    pasio::asio_transport tcp_b{io};
    const plexus::node_id id_a = make_id(0x2C);
    native::asio_node a{io, disc_a, id_a, tcp_a, native::make_opts()};
    native::asio_node b{io, disc_b, make_id(0x2D), tcp_b, native::make_opts()};

    const pio::listen_result bound = a.listen({"tcp", "0.0.0.0:0"});
    REQUIRE(bound.has_value());
    const auto &known = plexus::testing::inspect(b).engine().awareness().routes().peers();
    REQUIRE(plexus::testing::pump_until(io, [&] { return known.contains(id_a); }, native::k_pump_bound));
    const auto seen = known.lookup(id_a);
    REQUIRE(seen.has_value());
    CHECK(seen->address == "127.0.1.1:" + std::to_string(bound->port));
}
