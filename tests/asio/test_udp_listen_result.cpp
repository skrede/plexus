#include "support/fd_exhaustion.h"

#include "plexus/asio/udp_channel.h"
#include "plexus/asio/udp_transport.h"

#include "plexus/io/endpoint.h"
#include "plexus/io/io_error.h"
#include "plexus/io/bound_endpoint.h"

#include "plexus/testing/pump.h"

#include <catch2/catch_test_macros.hpp>

#include <asio/io_context.hpp>

#include <asio/ip/udp.hpp>

#include <chrono>
#include <memory>
#include <string>
#include <vector>
#include <cstdint>

namespace pasio = plexus::asio;
namespace pio   = plexus::io;

namespace {

using namespace std::chrono_literals;

struct member
{
    pasio::udp_transport transport;
    std::vector<pio::io_error> errors;
    std::vector<pio::io_error> dial_failures;
    std::vector<std::unique_ptr<pasio::udp_channel>> dialed;
    std::int32_t closed;

    explicit member(::asio::io_context &io)
            : transport(io)
            , errors()
            , dial_failures()
            , dialed()
            , closed(0)
    {
        transport.on_error([this](pio::io_error e) { errors.push_back(e); });
        transport.on_dial_failed([this](const pio::endpoint &, pio::io_error e, pio::dial_token) { dial_failures.push_back(e); });
        transport.on_dialed([this](std::unique_ptr<pasio::udp_channel> ch, const pio::endpoint &, pio::dial_token) { dialed.push_back(std::move(ch)); });
        transport.on_closed([this] { ++closed; });
    }
};

// A bound socket that never answers, so a dial to it stays in its handshake.
struct silent_peer
{
    ::asio::ip::udp::socket sock;

    explicit silent_peer(::asio::io_context &io)
            : sock(io, ::asio::ip::udp::endpoint(::asio::ip::make_address("127.0.0.1"), 0))
    {
    }

    pio::endpoint endpoint() const
    {
        return {"udp", "127.0.0.1:" + std::to_string(sock.local_endpoint().port())};
    }
};

}

TEST_CASE("udp listen on port 0 returns the port the OS bound, read from the socket", "[udp][listen]")
{
    ::asio::io_context io;
    member server(io);

    const pio::listen_result bound = server.transport.listen({"udpr", "127.0.0.1:0"});
    REQUIRE(bound.has_value());
    CHECK(bound->port != 0);
    CHECK(bound->port == server.transport.port());
    CHECK(bound->local == pio::endpoint{"udpr", "127.0.0.1:" + std::to_string(bound->port)});
    CHECK_FALSE(bound->wildcard);
    CHECK(server.errors.empty());
}

TEST_CASE("udp listen on the IPv4 wildcard reports a wildcard bind", "[udp][listen]")
{
    ::asio::io_context io;
    member server(io);

    const pio::listen_result bound = server.transport.listen({"udp", "0.0.0.0:0"});
    REQUIRE(bound.has_value());
    CHECK(bound->wildcard);
    CHECK(bound->port != 0);
}

TEST_CASE("udp listen on an address that does not parse returns invalid_endpoint and raises no error", "[udp][listen]")
{
    ::asio::io_context io;
    member server(io);

    for(const std::string address : {"not-an-address", "127.0.0.1", "127.0.0.1:70000"})
    {
        const pio::listen_result unparsed = server.transport.listen({"udp", address});
        REQUIRE_FALSE(unparsed.has_value());
        CHECK(unparsed.error() == pio::io_error::invalid_endpoint);
    }
    io.poll();
    CHECK(server.errors.empty());
}

TEST_CASE("udp listen on a bound port returns address_in_use, raises no error, and leaves the transport able to listen", "[udp][listen]")
{
    ::asio::io_context io;
    member first(io);
    member second(io);
    const pio::listen_result bound = first.transport.listen({"udp", "127.0.0.1:0"});
    REQUIRE(bound.has_value());

    const pio::listen_result conflict = second.transport.listen(bound->local);
    REQUIRE_FALSE(conflict.has_value());
    CHECK(conflict.error() == pio::io_error::address_in_use);
    io.poll();
    CHECK(first.errors.empty());
    CHECK(second.errors.empty());

    CHECK(second.transport.listen({"udp", "127.0.0.1:0"}).has_value());
}

TEST_CASE("udp listen and dial: a dial of an address that does not parse posts one invalid_endpoint failure", "[udp][listen]")
{
    ::asio::io_context io;
    member client(io);

    client.transport.dial({"udp", "127.0.0.1:not-a-port"});
    CHECK(client.dial_failures.empty());
    io.poll();
    CHECK(client.dial_failures == std::vector<pio::io_error>{pio::io_error::invalid_endpoint});
}

TEST_CASE("udp listen and dial: a canceled dial reports operation_aborted once, and its silent handshake reports nothing more", "[udp][listen]")
{
    ::asio::io_context io;
    silent_peer peer(io);
    member client(io);

    client.transport.dial(peer.endpoint());
    client.transport.cancel_dial({"udp", "127.0.0.1:1"});
    client.transport.cancel_dial(peer.endpoint());
    client.transport.cancel_dial(peer.endpoint());
    CHECK(client.dial_failures.empty());
    REQUIRE(plexus::testing::pump_until(io, [&] { return !client.dial_failures.empty(); }, 5s));
    io.poll();

    CHECK(client.dial_failures == std::vector<pio::io_error>{pio::io_error::operation_aborted});
    CHECK(client.dialed.empty());
}

TEST_CASE("udp listen and close: close posts one on_closed beside the aborted dial it retires", "[udp][listen]")
{
    ::asio::io_context io;
    silent_peer peer(io);
    member client(io);
    client.transport.dial(peer.endpoint());

    client.transport.close();
    client.transport.close();
    CHECK(client.closed == 0);
    REQUIRE(plexus::testing::pump_until(io, [&] { return client.closed != 0 && !client.dial_failures.empty(); }, 5s));
    io.poll();

    CHECK(client.closed == 1);
    CHECK(client.dial_failures == std::vector<pio::io_error>{pio::io_error::operation_aborted});
}

#if !defined(_WIN32)
TEST_CASE("udp listen and dial: a dial whose ephemeral bind fails posts one failure, and a later dial binds", "[udp][listen]")
{
    ::asio::io_context io;
    silent_peer peer(io);
    member client(io);
    plexus::testing::fd_exhaustion table;
    REQUIRE(table.full());

    client.transport.dial(peer.endpoint());
    CHECK(client.dial_failures.empty());
    io.poll();
    CHECK(client.dial_failures == std::vector<pio::io_error>{pio::io_error::unknown});

    table.release();
    client.transport.dial(peer.endpoint());
    CHECK(plexus::testing::pump_until(io, [&] { return peer.sock.available() != 0; }, 5s));
}
#endif
