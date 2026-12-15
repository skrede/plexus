#include "test_outofbox_message_ceiling_common.h"

#include "plexus/testing/platform.h"

#include <catch2/catch_test_macros.hpp>

using namespace outofbox_ceiling_fixture;

namespace {

template<typename Pair>
void require_ceiling_round_trip(::asio::io_context &io, Pair &p, const std::vector<std::byte> &frame)
{
    plexus::testing::pump_until(io, [&] { return p.accepted && p.dialed; }, ms{8000});
    REQUIRE(p.accepted != nullptr);
    REQUIRE(p.dialed != nullptr);

    p.dialed->send(std::span<const std::byte>{frame});
    plexus::testing::pump_until(io, [&] { return p.got.size() == frame.size(); }, k_pump_bound);
    REQUIRE(p.got.size() == frame.size());
    REQUIRE(equal_bytes(p.got, frame)); // byte-equal at the shipped ceiling, default caps
}

}

TEST_CASE("outofbox: an 8 MiB message round-trips over TCP at shipped defaults, looped", "[outofbox][envelope8]")
{
    const auto body  = ramp_payload(k_shipped_ceiling);
    const auto frame = ceiling_frame(body);

    constexpr int iterations = 2;
    int proven               = 0;
    for(int iter = 0; iter < iterations; ++iter)
    {
        ::asio::io_context io;
        stream_pair<pasio::asio_transport, pasio::asio_channel> p{io}; // NO size/back-pressure knobs — full defaults

        p.server.listen({"tcp", "127.0.0.1:0"});
        p.client.dial({"tcp", "127.0.0.1:" + std::to_string(p.server.port())});
        require_ceiling_round_trip(io, p, frame);
        ++proven;
    }
    REQUIRE(proven == iterations);
}

TEST_CASE("outofbox: an 8 MiB message round-trips over AF_UNIX at shipped defaults, looped", "[outofbox][envelope8]")
{
    const auto body  = ramp_payload(k_shipped_ceiling);
    const auto frame = ceiling_frame(body);

    constexpr int iterations = 2;
    int proven               = 0;
    for(int iter = 0; iter < iterations; ++iter)
    {
        const std::filesystem::path dir = plexus::testing::make_temp_dir("pxo-");
        const std::string path          = (dir / "s").string();

        ::asio::io_context io;
        stream_pair<pasio::unix_transport, pasio::unix_channel> p{io}; // full defaults

        p.server.listen({"unix", path});
        p.client.dial({"unix", path});
        require_ceiling_round_trip(io, p, frame);
        ++proven;

        plexus::testing::remove_socket_path(path);
        std::filesystem::remove(dir);
    }
    REQUIRE(proven == iterations);
}
