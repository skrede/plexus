#include "dtls_pumps.h"
#include "dtls_silent_peer.h"
#include "dtls_identity_fixture.h"

#include "plexus/tls/dtls_channel.h"
#include "plexus/tls/dtls_transport.h"
#include "plexus/tls/tls_credential.h"

#include "plexus/io/endpoint.h"
#include "plexus/io/io_error.h"

#include "plexus/testing/pump.h"

#include <catch2/catch_test_macros.hpp>

#include <asio/io_context.hpp>

#include <chrono>
#include <memory>
#include <string>
#include <vector>

namespace pdt  = plexus::dtls_test;
namespace ptls = plexus::tls;
namespace pio  = plexus::io;

namespace {

using namespace std::chrono_literals;

struct failure
{
    pio::endpoint target;
    pio::io_error error;

    bool operator==(const failure &) const = default;
};

struct dialer
{
    ptls::dtls_transport transport;
    std::vector<failure> failures;
    std::vector<std::unique_ptr<ptls::dtls_channel>> dialed;

    dialer(::asio::io_context &io, const ptls::tls_credential &cred)
            : transport(io, cred)
            , failures()
            , dialed()
    {
        transport.on_dialed([this](std::unique_ptr<ptls::dtls_channel> ch, const pio::endpoint &, pio::dial_token) { dialed.push_back(std::move(ch)); });
        transport.on_dial_failed([this](const pio::endpoint &ep, pio::io_error e, pio::dial_token) { failures.push_back({ep, e}); });
    }
};

struct identity_pair
{
    pdt::identity_fixture srv;
    pdt::identity_fixture cli;
    ptls::tls_credential server_cred;
    ptls::tls_credential client_cred;

    identity_pair()
            : srv("cd_srv")
            , cli("cd_cli")
            , server_cred(pdt::pin_one(srv, cli.digest))
            , client_cred(pdt::pin_one(cli, srv.digest))
    {
    }
};

}

TEST_CASE("dtls cancel_dial: a canceled dial to a silent peer reports operation_aborted once and leaves the association table", "[dtls][dial]")
{
    identity_pair ids;
    ::asio::io_context io;
    pdt::silent_socket peer(io);
    dialer client(io, ids.client_cred);

    client.transport.dial(peer.endpoint());
    REQUIRE(client.transport.association_count() == 1);
    client.transport.cancel_dial(peer.endpoint());
    client.transport.cancel_dial(peer.endpoint());

    CHECK(client.failures.empty());
    CHECK(client.transport.association_count() == 0);
    REQUIRE(plexus::testing::pump_until(io, [&] { return !client.failures.empty(); }, 5s));
    pdt::settle(io);
    CHECK(client.failures == std::vector<failure>{{peer.endpoint(), pio::io_error::operation_aborted}});
    CHECK(client.dialed.empty());
}

TEST_CASE("dtls cancel_dial: canceling one of two dials that share a destination keeps the other's association", "[dtls][dial]")
{
    identity_pair ids;
    ::asio::io_context io;
    pdt::silent_socket peer(io);
    dialer client(io, ids.client_cred);
    const pio::endpoint first{"dtls", peer.endpoint().address};
    const pio::endpoint second{"dtls-second", peer.endpoint().address};

    client.transport.dial(first);
    client.transport.dial(second);
    client.transport.cancel_dial(first);
    CHECK(client.transport.association_count() == 1);
    REQUIRE(plexus::testing::pump_until(io, [&] { return !client.failures.empty(); }, 5s));
    pdt::settle(io);

    CHECK(client.failures == std::vector<failure>{{first, pio::io_error::operation_aborted}});
    CHECK(client.transport.association_count() == 1);
    client.transport.cancel_dial(second);
    CHECK(client.transport.association_count() == 0);
}

TEST_CASE("dtls cancel_dial: a cancel on one transport leaves another transport's dial to the same destination", "[dtls][dial]")
{
    identity_pair ids;
    ::asio::io_context io;
    pdt::silent_socket peer(io);
    dialer canceled(io, ids.client_cred);
    dialer kept(io, ids.client_cred);

    canceled.transport.dial(peer.endpoint());
    kept.transport.dial(peer.endpoint());
    canceled.transport.cancel_dial(peer.endpoint());
    REQUIRE(plexus::testing::pump_until(io, [&] { return !canceled.failures.empty(); }, 5s));
    pdt::settle(io);

    CHECK(canceled.transport.association_count() == 0);
    CHECK(kept.transport.association_count() == 1);
    CHECK(kept.failures.empty());
}

TEST_CASE("dtls cancel_dial: a redial made before the canceled channel is destroyed completes its handshake", "[dtls][dial]")
{
    identity_pair ids;
    ::asio::io_context io;
    ptls::dtls_transport server{io, ids.server_cred};
    std::unique_ptr<ptls::dtls_channel> accepted;
    server.on_accepted([&accepted](std::unique_ptr<ptls::dtls_channel> ch) { accepted = std::move(ch); });
    REQUIRE(server.listen({"dtls", "127.0.0.1:0"}).has_value());
    dialer client(io, ids.client_cred);
    const pio::endpoint target{"dtls", "127.0.0.1:" + std::to_string(server.port())};

    client.transport.dial(target);
    client.transport.cancel_dial(target);
    client.transport.dial(target);

    REQUIRE(plexus::testing::pump_until(io, [&] { return accepted != nullptr && client.dialed.size() == 1; }, 5s));
    CHECK(client.failures == std::vector<failure>{{target, pio::io_error::operation_aborted}});
    CHECK(client.transport.association_count() == 1);
}

TEST_CASE("dtls cancel_dial: a cancel after the dial was delivered reports nothing and leaves its channel open", "[dtls][dial]")
{
    identity_pair ids;
    ::asio::io_context io;
    ptls::dtls_transport server{io, ids.server_cred};
    std::unique_ptr<ptls::dtls_channel> accepted;
    server.on_accepted([&accepted](std::unique_ptr<ptls::dtls_channel> ch) { accepted = std::move(ch); });
    REQUIRE(server.listen({"dtls", "127.0.0.1:0"}).has_value());
    dialer client(io, ids.client_cred);
    const pio::endpoint target{"dtls", "127.0.0.1:" + std::to_string(server.port())};
    client.transport.dial(target);
    REQUIRE(plexus::testing::pump_until(io, [&] { return accepted != nullptr && client.dialed.size() == 1; }, 5s));

    client.transport.cancel_dial(target);
    pdt::settle(io);

    CHECK(client.failures.empty());
    CHECK(client.dialed.front()->is_open());
    CHECK(client.transport.association_count() == 1);
}
