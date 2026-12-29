#include "dtls_silent_peer.h"
#include "dtls_identity_fixture.h"

#include "support/fd_exhaustion.h"

#include "plexus/tls/dtls_channel.h"
#include "plexus/tls/dtls_transport.h"
#include "plexus/tls/tls_credential.h"

#include "plexus/io/endpoint.h"
#include "plexus/io/io_error.h"
#include "plexus/io/bound_endpoint.h"

#include "plexus/testing/pump.h"

#include <catch2/catch_test_macros.hpp>

#include <asio/io_context.hpp>

#include <chrono>
#include <string>
#include <vector>
#include <cstdint>

namespace pdt  = plexus::dtls_test;
namespace ptls = plexus::tls;
namespace pio  = plexus::io;

namespace {

using namespace std::chrono_literals;

constexpr std::chrono::milliseconds k_window{300};

struct member
{
    pdt::identity_fixture id;
    ptls::tls_credential cred;
    ptls::dtls_transport transport;
    std::vector<pio::io_error> errors;
    std::vector<pio::io_error> dial_failures;
    std::int32_t closed;

    explicit member(::asio::io_context &io)
            : id("tv")
            , cred(pdt::pin_one(id, id.digest))
            , transport(io, cred)
            , errors()
            , dial_failures()
            , closed(0)
    {
        transport.on_error([this](pio::io_error e) { errors.push_back(e); });
        transport.on_dial_failed([this](const pio::endpoint &, pio::io_error e, pio::dial_token) { dial_failures.push_back(e); });
        transport.on_closed([this] { ++closed; });
    }
};

}

TEST_CASE("dtls transport verbs: listen returns the bound port or the bind's own error, and raises no error", "[dtls][listen]")
{
    ::asio::io_context io;
    member first(io);
    member second(io);

    const pio::listen_result bound = first.transport.listen({"dtls", "127.0.0.1:0"});
    REQUIRE(bound.has_value());
    CHECK(bound->port != 0);
    CHECK(bound->port == first.transport.port());
    CHECK(bound->local == pio::endpoint{"dtls", "127.0.0.1:" + std::to_string(bound->port)});
    CHECK_FALSE(bound->wildcard);

    const pio::listen_result unparsed = second.transport.listen({"dtls", "not-an-address"});
    REQUIRE_FALSE(unparsed.has_value());
    CHECK(unparsed.error() == pio::io_error::invalid_endpoint);
    const pio::listen_result conflict = second.transport.listen(bound->local);
    REQUIRE_FALSE(conflict.has_value());
    CHECK(conflict.error() == pio::io_error::address_in_use);
    io.poll();
    CHECK(first.errors.empty());
    CHECK(second.errors.empty());
}

TEST_CASE("dtls transport verbs: a dial of an address that does not parse posts one invalid_endpoint failure", "[dtls][dial]")
{
    ::asio::io_context io;
    member dialer(io);

    dialer.transport.dial({"dtls", "127.0.0.1:not-a-port"});
    CHECK(dialer.dial_failures.empty());
    io.poll();
    CHECK(dialer.dial_failures == std::vector<pio::io_error>{pio::io_error::invalid_endpoint});
}

TEST_CASE("dtls transport verbs: close posts one on_closed after the aborted dial it retires", "[dtls][close]")
{
    ::asio::io_context io;
    pdt::silent_socket peer(io);
    member dialer(io);
    dialer.transport.dial(peer.endpoint());

    dialer.transport.close();
    dialer.transport.close();
    CHECK(dialer.closed == 0);
    REQUIRE(plexus::testing::pump_until(io, [&] { return dialer.closed != 0 && !dialer.dial_failures.empty(); }, 5s));
    io.poll();

    CHECK(dialer.closed == 1);
    CHECK(dialer.dial_failures == std::vector<pio::io_error>{pio::io_error::operation_aborted});
}

TEST_CASE("dtls transport verbs: the accept config's handshake timeout retires a source silent after its cookie", "[dtls][accept]")
{
    ::asio::io_context io;
    member server(io);
    server.transport.set_accept_config({.handshake_timeout = k_window});
    REQUIRE(server.transport.listen({"dtls", "127.0.0.1:0"}).has_value());
    pdt::cookie_client source(io, server.id, server.id, server.transport.port());

    source.exchange_cookie();
    CHECK(server.transport.association_count() == 1);

    CHECK(plexus::testing::pump_until(io, [&] { return server.transport.association_count() == 0; }, 5s));
}

#if !defined(_WIN32)
TEST_CASE("dtls transport verbs: a dial whose ephemeral bind fails posts one failure, and a later dial binds", "[dtls][dial]")
{
    ::asio::io_context io;
    pdt::silent_socket peer(io);
    member dialer(io);
    plexus::testing::fd_exhaustion table;
    REQUIRE(table.full());

    dialer.transport.dial(peer.endpoint());
    CHECK(dialer.dial_failures.empty());
    io.poll();
    CHECK(dialer.dial_failures == std::vector<pio::io_error>{pio::io_error::unknown});
    CHECK(dialer.transport.association_count() == 0);

    table.release();
    dialer.transport.dial(peer.endpoint());
    CHECK(dialer.transport.association_count() == 1);
    CHECK(plexus::testing::pump_until(io, [&] { return peer.sock.available() != 0; }, 5s));
}
#endif
