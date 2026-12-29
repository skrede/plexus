#include "dtls_silent_peer.h"
#include "dtls_identity_fixture.h"

#include "plexus/tls/dtls_channel.h"
#include "plexus/tls/dtls_transport.h"
#include "plexus/tls/tls_credential.h"

#include "plexus/io/endpoint.h"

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
#include <system_error>

namespace pdt  = plexus::dtls_test;
namespace ptls = plexus::tls;
namespace pio  = plexus::io;

namespace {

using namespace std::chrono_literals;

constexpr std::int32_t k_sources           = 100;
constexpr std::int32_t k_hellos_per_source = 100;

struct flooded_server
{
    ptls::dtls_transport transport;
    std::vector<std::unique_ptr<ptls::dtls_channel>> accepted;
    std::int32_t refused;

    flooded_server(::asio::io_context &io, const ptls::tls_credential &cred)
            : transport(io, cred)
            , accepted()
            , refused(0)
    {
        transport.on_accepted([this](std::unique_ptr<ptls::dtls_channel> ch) { accepted.push_back(std::move(ch)); });
        transport.on_drop([this](const pio::detail::drop_event &) { ++refused; });
        REQUIRE(transport.listen({"dtls", "127.0.0.1:0"}).has_value());
    }
};

// A ClientHello with an empty cookie, which every source replays and none follows up.
std::vector<std::byte> cookieless_hello(::asio::io_context &io, const pdt::identity_fixture &cli, const pdt::identity_fixture &srv, std::uint16_t port)
{
    pdt::cookie_client client(io, cli, srv, port);
    (void)SSL_do_handshake(client.ssl.get());
    return client.send_flight();
}

// Each round is served before the next is sent, so the gate sees the flood rather than a full socket buffer. A host may
// still drop datagrams, so the answers are counted and never required one for one.
std::int32_t flood(::asio::io_context &io, std::vector<::asio::ip::udp::socket> &sources, const std::vector<std::byte> &hello, const ::asio::ip::udp::endpoint &server)
{
    std::int32_t answers = 0;
    for(std::int32_t round = 0; round < k_hellos_per_source; ++round)
    {
        std::int32_t served = 0;
        std::error_code dropped;
        for(auto &source : sources)
            (void)source.send_to(::asio::buffer(hello), server, 0, dropped);
        const auto collect = [&]
        {
            for(auto &source : sources)
                for(const auto &datagram : pdt::drain(source))
                    served += pdt::leads_with(datagram, pdt::k_hello_verify_request) ? 1 : 0;
            return served >= k_sources;
        };
        plexus::testing::pump_until(io, collect, 100ms);
        answers += served;
    }
    return answers;
}

}

TEST_CASE("dtls.cookie_flood: 10 000 hellos without a cookie from 100 sources take no association, and a legitimate client still completes", "[dtls][cookie]")
{
    pdt::identity_fixture srv("cf_srv");
    pdt::identity_fixture cli("cf_cli");
    ::asio::io_context io;
    const ptls::tls_credential server_cred = pdt::pin_one(srv, cli.digest);
    const ptls::tls_credential client_cred = pdt::pin_one(cli, srv.digest);
    flooded_server server(io, server_cred);
    const ::asio::ip::udp::endpoint target(::asio::ip::make_address("127.0.0.1"), server.transport.port());
    const std::vector<std::byte> hello = cookieless_hello(io, cli, srv, target.port());
    std::vector<::asio::ip::udp::socket> sources;
    for(std::int32_t i = 0; i < k_sources; ++i)
        sources.emplace_back(io, ::asio::ip::udp::endpoint(::asio::ip::make_address("127.0.0.1"), 0));
    const std::size_t before = server.transport.association_count();

    const std::int32_t answers = flood(io, sources, hello, target);

    CHECK(answers > k_sources);
    CHECK(server.refused == 0);
    CHECK(server.accepted.empty());
    REQUIRE(server.transport.association_count() == before);

    ptls::dtls_transport client{io, client_cred};
    std::unique_ptr<ptls::dtls_channel> dialed;
    client.on_dialed([&dialed](std::unique_ptr<ptls::dtls_channel> ch, const pio::endpoint &, pio::dial_token) { dialed = std::move(ch); });
    client.dial({"dtls", "127.0.0.1:" + std::to_string(target.port())});
    REQUIRE(plexus::testing::pump_until(io, [&] { return dialed != nullptr && server.accepted.size() == 1; }, 5s));
    CHECK(server.transport.association_count() == before + 1);
}
