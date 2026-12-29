#include "udp_loopback_common.h"
#include "test_udp_send_burst_common.h"

#include <catch2/catch_test_macros.hpp>

using namespace udp_send_burst_fixture;

using udp_loopback::action;
using udp_loopback::relay;

TEST_CASE("udp burst: a reliable retransmit interleaved with fresh sends delivers in order", "[udp][burst][reliable][reproducibility]")
{
    constexpr int k_iterations = 100;
    int proven                 = 0;
    for(int iter = 0; iter < k_iterations; ++iter)
    {
        ::asio::io_context io;
        pasio::udp_transport server{io, pasio::udp_channel::default_max_payload, pasio::udp_transport::arq_type::default_ladder, fast_arq()};
        pasio::udp_transport client{io, pasio::udp_channel::default_max_payload, fast_hs, fast_arq()};

        std::unique_ptr<pasio::udp_channel> accepted, dialed;
        std::vector<std::string> delivered;
        plexus::testing::accept_on_loopback(io, server, accepted, [&](std::span<const std::byte> b) { delivered.push_back(str_of(b)); });

        relay link{io, server.port()};
        client.on_dialed([&](std::unique_ptr<pasio::udp_channel> ch, const pio::endpoint &, pio::dial_token) { dialed = std::move(ch); });
        client.dial({"udpr", "127.0.0.1:" + std::to_string(link.port())});
        plexus::testing::pump_until(io, [&] { return dialed && accepted; });
        REQUIRE(dialed != nullptr);

        // Drop the 1st segment once: its RTO-driven retransmit then races the fresh sends
        // of the later segments, so a retransmit's on_transmit shares the send path with a
        // fresh submit's on_transmit in overlapping turns — the exact send-buffer aliasing
        // the owned outbound queue defends against.
        link.data_script = {action::drop};

        std::vector<std::string> sent;
        for(int i = 0; i < 6; ++i)
        {
            const std::string p = "rtx-" + std::to_string(iter) + "-" + std::to_string(i);
            sent.push_back(p);
            dialed->send(bytes_of(p)); // reliable mode: a burst of submits in one turn
        }
        plexus::testing::pump_until(io, [&] { return delivered.size() == sent.size(); });
        REQUIRE(delivered == sent); // in order, complete, retransmit-interleaved
        ++proven;
    }
    REQUIRE(proven == k_iterations);
}
