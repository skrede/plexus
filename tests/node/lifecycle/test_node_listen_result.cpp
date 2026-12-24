#include "test_node_discovery_common.h"

#include "plexus/node.h"

#include "plexus/io/endpoint.h"
#include "plexus/io/io_error.h"
#include "plexus/io/node_name.h"
#include "plexus/io/bound_endpoint.h"

#include "plexus/asio/asio_policy.h"
#include "plexus/asio/udp_transport.h"
#include "plexus/asio/asio_transport.h"

#include "plexus/discovery/static_discovery.h"

#include <catch2/catch_test_macros.hpp>

#include <asio/io_context.hpp>

#include <cstddef>
#include <cstdint>

using namespace node_discovery_fixture;

namespace {

namespace pio   = plexus::io;
namespace pasio = plexus::asio;

using tcp_node = plexus::node<pasio::asio_policy, pasio::asio_transport>;
using mux_node = plexus::node<pasio::asio_policy, pasio::asio_transport, pasio::udp_transport>;

struct watched_discovery
{
    static_discovery disc;
    recording_browser browser;

    watched_discovery()
            : disc({})
            , browser()
    {
        browser.attach(disc);
    }
};

struct tcp_host
{
    watched_discovery cards;
    plexus::node_id id;
    pasio::asio_transport transport;
    tcp_node node;

    tcp_host(::asio::io_context &io, std::uint8_t seed)
            : cards()
            , id(make_id(seed))
            , transport(io)
            , node(io, cards.disc, id, transport, make_opts())
    {
    }

    const service_info &card() const
    {
        const service_info *found = cards.browser.latest_for(pio::node_name_of(id));
        REQUIRE(found != nullptr);
        return *found;
    }
};

}

TEST_CASE("node listen result is the bound endpoint, and a second node on that port gets address_in_use and advertises no port", "[node][listen]")
{
    ::asio::io_context io;
    tcp_host first{io, 0x1A};
    tcp_host second{io, 0x1B};

    const pio::listen_result bound = first.node.listen({"tcp", "127.0.0.1:0"});
    REQUIRE(bound.has_value());
    CHECK(bound->port != 0);
    CHECK(bound->port == first.transport.port());

    const std::size_t cards_before    = second.cards.browser.seen.size();
    const pio::listen_result conflict = second.node.listen(bound->local);
    REQUIRE_FALSE(conflict.has_value());
    CHECK(conflict.error() == pio::io_error::address_in_use);
    CHECK(second.cards.browser.seen.size() == cards_before);
    CHECK_FALSE(has_port_key(second.card()));
    CHECK(plexus::discovery::read_transport_port(first.card().metadata, "tcp") == bound->port);
}

TEST_CASE("node listen result is invalid_endpoint for an address that does not parse, and nothing is advertised", "[node][listen]")
{
    ::asio::io_context io;
    tcp_host host{io, 0x1C};
    const std::size_t cards_before = host.cards.browser.seen.size();

    const pio::listen_result unparsed = host.node.listen({"tcp", "not-an-address:18841"});
    REQUIRE_FALSE(unparsed.has_value());
    CHECK(unparsed.error() == pio::io_error::invalid_endpoint);
    CHECK(host.cards.browser.seen.size() == cards_before);
    CHECK_FALSE(has_port_key(host.card()));
    CHECK(host.card().endpoint.address.empty());
}

TEST_CASE("node listen result is unsupported for a scheme no transport of the node serves, and nothing is advertised", "[node][listen]")
{
    ::asio::io_context io;
    watched_discovery cards;
    pasio::asio_transport tcp{io};
    pasio::udp_transport udp{io};
    mux_node node{io, cards.disc, make_id(0x1D), tcp, udp, make_opts()};
    const std::size_t cards_before = cards.browser.seen.size();

    const pio::listen_result unserved = node.listen({"tls", "127.0.0.1:18842"});
    REQUIRE_FALSE(unserved.has_value());
    CHECK(unserved.error() == pio::io_error::unsupported);
    CHECK(cards.browser.seen.size() == cards_before);
}
