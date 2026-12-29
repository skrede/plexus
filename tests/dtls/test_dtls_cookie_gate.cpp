#include "dtls_relay.h"
#include "dtls_silent_peer.h"
#include "dtls_identity_fixture.h"

#include "plexus/tls/dtls_channel.h"
#include "plexus/tls/dtls_transport.h"
#include "plexus/tls/tls_credential.h"

#include "plexus/asio/detail/asio_inbound_demux.h"

#include "plexus/io/endpoint.h"
#include "plexus/io/io_error.h"
#include "plexus/io/fragmentation.h"

#include "plexus/io/detail/drop_event.h"

#include "plexus/testing/pump.h"

#include <catch2/catch_test_macros.hpp>

#include <asio/buffer.hpp>
#include <asio/io_context.hpp>

#include <asio/ip/udp.hpp>

#include <openssl/ssl.h>

#include <chrono>
#include <memory>
#include <string>
#include <vector>
#include <cstddef>
#include <cstdint>

namespace pdt  = plexus::dtls_test;
namespace ptls = plexus::tls;
namespace pio  = plexus::io;

namespace {

using namespace std::chrono_literals;

constexpr std::size_t k_default_peers = plexus::asio::detail::basic_inbound_demux<ptls::dtls_channel>::default_max_peers;

// A server transport with a sized peer table and a client transport that dials it, the refusals counted off the drop
// seam.
struct gate_pair
{
    pdt::identity_fixture srv;
    pdt::identity_fixture cli;
    ptls::tls_credential server_cred;
    ptls::tls_credential client_cred;
    ptls::dtls_transport server;
    ptls::dtls_transport client;
    std::unique_ptr<ptls::dtls_channel> accepted;
    std::unique_ptr<ptls::dtls_channel> dialed;
    std::int32_t refused;
    bool dial_failed;

    gate_pair(::asio::io_context &io, std::size_t max_peers)
            : srv("cg_srv")
            , cli("cg_cli")
            , server_cred(pdt::pin_one(srv, cli.digest))
            , client_cred(pdt::pin_one(cli, srv.digest))
            , server(io, server_cred, ptls::dtls_channel::default_max_payload, pio::global_default_max_message_bytes, pio::reassembly_memory_budget,
                     ptls::dtls_channel::default_retransmit_ceiling, max_peers)
            , client(io, client_cred)
            , accepted()
            , dialed()
            , refused(0)
            , dial_failed(false)
    {
        server.on_accepted([this](std::unique_ptr<ptls::dtls_channel> ch) { accepted = std::move(ch); });
        server.on_drop([this](const pio::detail::drop_event &ev) { refused += ev.cause == pio::detail::drop_cause::demux_refused ? 1 : 0; });
        client.on_dialed([this](std::unique_ptr<ptls::dtls_channel> ch, const pio::endpoint &, pio::dial_token) { dialed = std::move(ch); });
        client.on_dial_failed([this](const pio::endpoint &, pio::io_error, pio::dial_token) { dial_failed = true; });
        server.listen({"dtls", "127.0.0.1:0"});
    }

    void dial(std::uint16_t port)
    {
        client.dial({"dtls", "127.0.0.1:" + std::to_string(port)});
    }

    bool settled() const noexcept
    {
        return (accepted && dialed) || dial_failed || refused > 0;
    }
};

bool verified(::asio::io_context &io, ::asio::ip::udp::socket &sock, const gate_pair &pair)
{
    bool answered   = false;
    const auto scan = [&]
    {
        for(const auto &datagram : pdt::drain(sock))
            answered = answered || pdt::leads_with(datagram, pdt::k_hello_verify_request);
        return answered || pair.refused > 0;
    };
    plexus::testing::pump_until(io, scan, 2s);
    return answered;
}

// The client sends its first ClientHello and never answers the HelloVerifyRequest.
std::vector<std::byte> send_first_hello(pdt::cookie_client &client)
{
    (void)SSL_do_handshake(client.ssl.get());
    return client.send_flight();
}

void complete(::asio::io_context &io, gate_pair &pair, std::uint16_t port)
{
    pair.dial(port);
    plexus::testing::pump_until(io, [&] { return pair.settled(); }, 5s);
    CHECK(pair.refused == 0);
    CHECK_FALSE(pair.dial_failed);
    CHECK(pair.accepted != nullptr);
    CHECK(pair.dialed != nullptr);
}

}

TEST_CASE("dtls.cookie_gate: a source that stops at the cookie gate takes no peer slot, so a legitimate client still completes", "[dtls][cookie]")
{
    ::asio::io_context io;
    gate_pair pair{io, 1};
    pdt::cookie_client source(io, pair.cli, pair.srv, pair.server.port());

    send_first_hello(source);
    REQUIRE(verified(io, source.sock, pair));
    complete(io, pair, pair.server.port());
}

TEST_CASE("dtls.cookie_gate: a flood of sources that stop at the cookie gate refuses nothing and leaves room for a legitimate client", "[dtls][cookie]")
{
    constexpr std::int32_t k_sources = 64;
    ::asio::io_context io;
    gate_pair pair{io, 4};
    pdt::cookie_client first(io, pair.cli, pair.srv, pair.server.port());
    const std::vector<std::byte> hello = send_first_hello(first);
    std::int32_t answers               = verified(io, first.sock, pair) ? 1 : 0;
    const ::asio::ip::udp::endpoint server(::asio::ip::make_address("127.0.0.1"), pair.server.port());
    std::vector<::asio::ip::udp::socket> flood;

    for(std::int32_t i = 1; i < k_sources && pair.refused == 0; ++i)
    {
        auto &sock = flood.emplace_back(io, ::asio::ip::udp::endpoint(::asio::ip::make_address("127.0.0.1"), 0));
        sock.send_to(::asio::buffer(hello), server);
        answers += verified(io, sock, pair) ? 1 : 0;
    }
    CHECK(pair.refused == 0);
    REQUIRE(answers == k_sources);
    complete(io, pair, pair.server.port());
}

TEST_CASE("dtls.cookie_gate: a client that echoes its cookie completes its handshake through the stateless gate", "[dtls][cookie]")
{
    ::asio::io_context io;
    gate_pair pair{io, k_default_peers};
    pdt::relay link(io, pair.server.port());

    complete(io, pair, link.port());
    REQUIRE(link.datagrams.size() >= 2);
    CHECK(pdt::leads_with(link.datagrams[1], pdt::k_hello_verify_request));
    CHECK(link.datagrams[1].size() < 128);
}
