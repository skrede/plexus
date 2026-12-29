#include "plexus/asio/asio_channel.h"
#include "plexus/asio/asio_transport.h"

#include "plexus/io/endpoint.h"
#include "plexus/io/io_error.h"
#include "plexus/io/bound_endpoint.h"

#include <catch2/catch_test_macros.hpp>

#include <asio/ip/tcp.hpp>

#include <asio/io_context.hpp>

#include <memory>
#include <string>
#include <vector>
#include <cstdint>
#include <system_error>

namespace pasio = plexus::asio;
namespace pio   = plexus::io;

namespace {

// Records every error and dial failure the transport reports, so a case can assert that a listen raised none.
struct reports
{
    std::vector<pio::io_error> errors;
    std::vector<pio::io_error> dial_failures;

    explicit reports(pasio::asio_transport &t)
            : errors()
            , dial_failures()
    {
        t.on_error([this](pio::io_error e) { errors.push_back(e); });
        t.on_dial_failed([this](const pio::endpoint &, pio::io_error e, pio::dial_token) { dial_failures.push_back(e); });
        t.on_accepted([](std::unique_ptr<pasio::asio_channel>) {});
    }
};

bool ends_with_port(const std::string &address, std::uint16_t port)
{
    const std::string suffix = ":" + std::to_string(port);
    return address.size() > suffix.size() && address.compare(address.size() - suffix.size(), suffix.size(), suffix) == 0;
}

bool host_has_ipv6(::asio::io_context &io)
{
    std::error_code ec;
    ::asio::ip::tcp::acceptor probe(io);
    probe.open(::asio::ip::tcp::v6(), ec);
    return !ec;
}

}

TEST_CASE("stream listen on port 0 returns the port the OS bound, read from the socket", "[integration][asio][listen]")
{
    ::asio::io_context io;
    pasio::asio_transport t{io};
    reports seen{t};

    const pio::listen_result bound = t.listen({"tcp", "127.0.0.1:0"});
    REQUIRE(bound.has_value());
    CHECK(bound->port != 0);
    CHECK(bound->port == t.port());
    CHECK(bound->local.scheme == "tcp");
    CHECK(ends_with_port(bound->local.address, bound->port));
    CHECK_FALSE(bound->wildcard);
    CHECK(seen.errors.empty());
}

TEST_CASE("stream listen on the IPv4 wildcard reports a wildcard bind", "[integration][asio][listen]")
{
    ::asio::io_context io;
    pasio::asio_transport t{io};
    reports seen{t};

    const pio::listen_result bound = t.listen({"tcp", "0.0.0.0:0"});
    REQUIRE(bound.has_value());
    CHECK(bound->wildcard);
    CHECK(bound->port != 0);
    CHECK(ends_with_port(bound->local.address, bound->port));
    CHECK(seen.errors.empty());
}

TEST_CASE("stream listen on the IPv6 wildcard reports a wildcard bind", "[integration][asio][listen]")
{
    ::asio::io_context io;
    if(!host_has_ipv6(io))
        SKIP("the host has no IPv6");
    pasio::asio_transport t{io};
    reports seen{t};

    const pio::listen_result bound = t.listen({"tcp", ":::0"});
    REQUIRE(bound.has_value());
    CHECK(bound->wildcard);
    CHECK(bound->port != 0);
    CHECK(ends_with_port(bound->local.address, bound->port));
    CHECK(seen.errors.empty());
}

TEST_CASE("stream listen on an address that does not parse returns invalid_endpoint and raises no error", "[integration][asio][listen]")
{
    ::asio::io_context io;
    pasio::asio_transport t{io};
    reports seen{t};

    const pio::listen_result unparsed = t.listen({"tcp", "not-an-address"});
    REQUIRE_FALSE(unparsed.has_value());
    CHECK(unparsed.error() == pio::io_error::invalid_endpoint);
    const pio::listen_result portless = t.listen({"tcp", "127.0.0.1"});
    REQUIRE_FALSE(portless.has_value());
    CHECK(portless.error() == pio::io_error::invalid_endpoint);
    io.poll();
    CHECK(seen.errors.empty());
}

TEST_CASE("stream listen and dial: a dial of an address that does not parse posts one invalid_endpoint failure", "[integration][asio][listen]")
{
    ::asio::io_context io;
    pasio::asio_transport t{io};
    reports seen{t};

    t.dial({"tcp", "not-an-address"});
    CHECK(seen.dial_failures.empty());
    io.poll();
    CHECK(seen.dial_failures == std::vector<pio::io_error>{pio::io_error::invalid_endpoint});
}

TEST_CASE("stream listen on a port another transport is bound to returns address_in_use", "[integration][asio][listen]")
{
    ::asio::io_context io;
    pasio::asio_transport first{io};
    pasio::asio_transport second{io};
    reports first_seen{first};
    reports second_seen{second};

    const pio::listen_result bound = first.listen({"tcp", "127.0.0.1:0"});
    REQUIRE(bound.has_value());
    const pio::listen_result conflict = second.listen(bound->local);
    REQUIRE_FALSE(conflict.has_value());
    CHECK(conflict.error() == pio::io_error::address_in_use);
    io.poll();
    CHECK(first_seen.errors.empty());
    CHECK(second_seen.errors.empty());

    CHECK(second.listen({"tcp", "127.0.0.1:0"}).has_value());
}
