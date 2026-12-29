#include "tls_retire_drain_common.h"
#include "transport_dial_token_common.h"

#include "plexus/tls/tls_channel.h"
#include "plexus/tls/tls_transport.h"
#include "plexus/tls/tls_credential.h"

#include "plexus/io/endpoint.h"
#include "plexus/io/io_error.h"
#include "plexus/io/bound_endpoint.h"

#include "plexus/testing/pump.h"

#include <catch2/catch_test_macros.hpp>

#include <asio/ip/tcp.hpp>

#include <asio/io_context.hpp>

#include <string>

namespace ptls = plexus::tls;
namespace pio  = plexus::io;

using namespace transport_dial_token;
using tcp = ::asio::ip::tcp;

namespace {

const pio::endpoint k_any_port{"tls", "127.0.0.1:0"};

struct tls_ends
{
    tls_ends()
            : creds()
            , io()
            , listener(io, creds.server)
            , dialer(io, creds.client)
    {
    }

    tls_retire_drain::mutual_credentials creds;
    ::asio::io_context io;
    ptls::tls_transport listener;
    ptls::tls_transport dialer;
};

pio::endpoint tls_endpoint(const tcp::acceptor &at)
{
    return {"tls", "127.0.0.1:" + std::to_string(at.local_endpoint().port())};
}

}

TEST_CASE("transport dial token: a canceled TLS dial leaves a sibling to the same endpoint to connect", "[integration][transport][tls][dial_token]")
{
    tls_ends p;
    check_sibling_survives<ptls::tls_channel>(p.io, p.listener, p.dialer, k_any_port);
}

TEST_CASE("transport dial token: a TLS dial canceled in its handshake leaves a sibling in its own", "[integration][transport][tls][dial_token]")
{
    tls_ends p;
    transport_dial_cancel::silent_tcp_peer peer{p.io};
    tcp::socket other{p.io};
    peer.acceptor.async_accept(other, [](std::error_code) {});
    const auto both_heard = [&]
    {
        std::error_code ec;
        return peer.heard() && other.available(ec) > 0 && !ec;
    };
    token_outcome<ptls::tls_channel> seen;
    seen.record(p.dialer);
    const pio::endpoint ep = tls_endpoint(peer.acceptor);

    p.dialer.dial(ep, k_first);
    p.dialer.dial(ep, k_second);
    REQUIRE(plexus::testing::pump_until(p.io, both_heard));
    REQUIRE(seen.ended() == 0);
    p.dialer.cancel_dial(ep, k_first);
    run_to_end(p.io, seen, 1);
    CHECK(seen.failed == failures{{io_error::operation_aborted, k_first}});

    peer.accepted.close();
    other.close();
    run_to_end(p.io, seen, 2);
    REQUIRE(seen.failed.size() == 2);
    CHECK(seen.failed.back().token == k_second);
    CHECK(seen.connected.empty());
}

TEST_CASE("transport dial token: a TLS dial that is refused or names no address fails with its token", "[integration][transport][tls][dial_token]")
{
    tls_ends p;
    // Bound without listening, so the port refuses every connect and no other process can take it.
    tcp::acceptor closed_port{p.io, tcp::v4()};
    closed_port.bind({::asio::ip::make_address("127.0.0.1"), 0});

    check_failure_named<ptls::tls_channel>(p.io, p.dialer, tls_endpoint(closed_port), io_error::connection_refused);
    check_failure_named<ptls::tls_channel>(p.io, p.dialer, {"tls", "no address"}, io_error::invalid_endpoint);
}

TEST_CASE("transport dial token: a TLS dial to a server whose certificate is not pinned fails with its token", "[integration][transport][tls][dial_token]")
{
    tls_ends p;
    const ptls::tls_credential pins_itself = p.creds.client_id.credential(p.creds.client_id.digest);
    ptls::tls_transport dialer{p.io, pins_itself};
    token_outcome<ptls::tls_channel> served;
    token_outcome<ptls::tls_channel> seen;
    served.record(p.listener);
    seen.record(dialer);
    const pio::listen_result bound = p.listener.listen(k_any_port);
    REQUIRE(bound);

    dialer.dial(bound->local, k_first);
    run_to_end(p.io, seen, 1);

    REQUIRE(seen.failed.size() == 1);
    CHECK(seen.failed.front().token == k_first);
    CHECK(seen.connected.empty());
}

TEST_CASE("transport dial token: a TLS transport that closes aborts its pending dial with that dial's token", "[integration][transport][tls][dial_token]")
{
    tls_ends p;
    check_close_names_dials<ptls::tls_channel>(p.io, p.listener, p.dialer, k_any_port);
}
