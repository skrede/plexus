#include "test_udp_send_burst_common.h"

#include <catch2/catch_test_macros.hpp>

using namespace udp_send_burst_fixture;

namespace {

void record_dialed(pasio::udp_transport &client, std::unique_ptr<pasio::udp_channel> &dialed, std::vector<std::string> &seen)
{
    client.on_dialed(
            [&dialed, &seen](std::unique_ptr<pasio::udp_channel> ch, const pio::endpoint &, pio::dial_token)
            {
                dialed = std::move(ch);
                dialed->on_data([&seen](std::span<const std::byte> b) { seen.push_back(str_of(b)); });
            });
}

// One listening server, TWO dialing clients (each its own transport/server), so two DISTINCT
// accepted channels share the listening server's ONE outbound socket for their handshake
// responses and any sends. The interest is the listening server's send path: it must keep each
// in-flight datagram alive.
struct two_dialers
{
    two_dialers()
            : io{}
            , server{io}
            , client_a{io, pasio::udp_channel::default_max_payload, fast_hs}
            , client_b{io, pasio::udp_channel::default_max_payload, fast_hs}
            , accepted{}
            , dia_a{}
            , dia_b{}
            , dialer_seen{}
    {
        server.on_accepted([this](std::unique_ptr<pasio::udp_channel> ch) { accepted.push_back(std::move(ch)); });
        server.listen({"udp", "127.0.0.1:0"});
        plexus::testing::pump_until(io, [this] { return server.port() != 0; });

        const std::string ep = "udp", host = "127.0.0.1:" + std::to_string(server.port());
        record_dialed(client_a, dia_a, dialer_seen);
        record_dialed(client_b, dia_b, dialer_seen);
        client_a.dial({ep, host});
        client_b.dial({ep, host});
        plexus::testing::pump_until(io, [this] { return accepted.size() == 2 && dia_a && dia_b; });
    }

    ::asio::io_context io;
    pasio::udp_transport server;
    pasio::udp_transport client_a;
    pasio::udp_transport client_b;
    std::vector<std::unique_ptr<pasio::udp_channel>> accepted;
    std::unique_ptr<pasio::udp_channel> dia_a;
    std::unique_ptr<pasio::udp_channel> dia_b;
    std::vector<std::string> dialer_seen; // every payload the two dialers receive
};

}

TEST_CASE("udp burst: N best_effort datagrams queued in one turn each arrive intact, in order", "[udp][burst][reproducibility]")
{
    constexpr int k_iterations = 100;
    constexpr int k_burst      = 8;
    int proven                 = 0;
    for(int iter = 0; iter < k_iterations; ++iter)
    {
        pair_fixture h;
        REQUIRE(h.dialed != nullptr);
        REQUIRE(h.accepted != nullptr);

        // Issue the whole burst in ONE turn: NO io.poll() between sends, so every
        // datagram's bytes are still queued when the next send overwrites the channel's
        // send scratch. Distinct, size-varying payloads so a reused-scratch sink would
        // transmit the LAST payload (or torn bytes / a reallocated buffer) for the earlier
        // legs — the receiver would then NOT see each distinct payload exactly once.
        std::vector<std::string> sent;
        for(int i = 0; i < k_burst; ++i)
        {
            std::string p = "burst-" + std::to_string(iter) + "-" + std::to_string(i) + std::string(static_cast<std::size_t>(i) * 7, 'x'); // size varies per leg
            sent.push_back(p);
            h.dialed->send(bytes_of(p)); // queued; the scratch is reused on the next iteration
        }

        plexus::testing::pump_until(h.io, [&] { return h.received.size() == sent.size(); });
        REQUIRE(h.received == sent); // each distinct payload, intact, in publish order
        ++proven;
    }
    REQUIRE(proven == k_iterations);
}

// The two accepted channels (sharing the listening server's ONE outbound socket) each send to
// their OWN dialer in the same turn, so the server's outbound queue holds two distinct in-flight
// datagrams at once. Distinct, size-varying payloads: a reused scratch would cross them or
// transmit torn bytes for the earlier leg.
TEST_CASE("udp burst: two channels over one server each send in the same turn without overlap", "[udp][burst][reproducibility]")
{
    constexpr int k_iterations = 100;
    int proven                 = 0;
    for(int iter = 0; iter < k_iterations; ++iter)
    {
        two_dialers h;
        REQUIRE(h.accepted.size() == 2);

        const std::string pa = "to-peer-a-" + std::to_string(iter);
        const std::string pb = "to-peer-b-" + std::to_string(iter) + "-longer-tail";
        h.accepted[0]->send(bytes_of(pa));
        h.accepted[1]->send(bytes_of(pb));

        plexus::testing::pump_until(h.io, [&] { return h.dialer_seen.size() == 2; });
        // Both payloads arrive intact across the two dialers — neither overwritten by the
        // other's in-flight datagram (order across peers is not guaranteed; the SET is).
        std::sort(h.dialer_seen.begin(), h.dialer_seen.end());
        std::vector<std::string> expect{pa, pb};
        std::sort(expect.begin(), expect.end());
        REQUIRE(h.dialer_seen == expect);
        ++proven;
    }
    REQUIRE(proven == k_iterations);
}
