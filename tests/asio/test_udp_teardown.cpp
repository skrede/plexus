// The transport shares one bound socket and demuxes inbound datagrams to a non-owning udp_channel ref while the
// engine owns the channel. A channel the engine retires mid-session (any normal session teardown) before
// transport::close() leaves the demux when it closes, so the next datagram from that source is a clean miss rather
// than a freed-pointer deref in on_datagram -> lookup -> deliver_inbound (a heap-use-after-free under asan).

#include "udp_loopback.h"

#include "support/retire_drain.h"

#include "plexus/asio/udp_policy.h"
#include "plexus/asio/udp_server.h"
#include "plexus/asio/udp_channel.h"
#include "plexus/asio/udp_transport.h"

#include "plexus/io/byte_channel.h"
#include "plexus/io/transport_backend.h"

#include "plexus/testing/pump.h"

#include <catch2/catch_test_macros.hpp>

#include <asio/io_context.hpp>

#include <asio/ip/udp.hpp>

#include <span>
#include <chrono>
#include <memory>
#include <string>
#include <vector>
#include <cstddef>
#include <cstdint>
#include <optional>

namespace pasio = plexus::asio;
namespace pio   = plexus::io;

using plexus::testing::loopback;
using plexus::testing::retire_and_drain;

namespace {

static_assert(pio::byte_channel<pasio::udp_channel>);
static_assert(pio::transport_backend<pasio::udp_transport, pasio::udp_policy>);

std::vector<std::byte> bytes_of(const std::string &s)
{
    std::vector<std::byte> out(s.size());
    for(std::size_t i = 0; i < s.size(); ++i)
        out[i] = static_cast<std::byte>(s[i]);
    return out;
}

void drain(::asio::io_context &io)
{
    for(std::int32_t i = 0; i < 256; ++i)
    {
        io.poll();
        if(io.stopped())
            io.restart();
    }
}

// Dials the server from `dialer` and pumps until the dial and the server's first accept have both landed.
void dial_first_accept(::asio::io_context &io, pasio::udp_transport &dialer, std::unique_ptr<pasio::udp_channel> &dialed, std::uint16_t port,
                       const std::vector<std::unique_ptr<pasio::udp_channel>> &accepted)
{
    dialer.on_dialed([&dialed](std::unique_ptr<pasio::udp_channel> ch, const pio::endpoint &, pio::dial_token) { dialed = std::move(ch); });
    dialer.dial({"udp", "127.0.0.1:" + std::to_string(port)});
    plexus::testing::pump_until(io, [&] { return dialed != nullptr && accepted.size() == 1; }, std::chrono::seconds(5));
}

}

TEST_CASE("udp.teardown: an inbound datagram after the engine retires a completed accepted "
          "channel is safe, looped",
          "[udp][teardown]")
{
    constexpr int k_iterations = 50;
    int survived               = 0;
    for(int i = 0; i < k_iterations; ++i)
    {
        loopback h;
        REQUIRE(h.dialed != nullptr);
        REQUIRE(h.accepted != nullptr);

        // Engine teardown: retire the completed accepted channel while the dialer (and
        // the demux entry keyed on the dialer's source endpoint) are still live.
        REQUIRE(retire_and_drain(h.accepted, [&] { h.drain(); }).erased == 1);

        // The dialer sends another frame: it arrives at the server from the SAME source
        // endpoint the demux is keyed on. The torn-down entry must be gone (a clean MISS),
        // never a freed-pointer deref.
        auto frame = bytes_of("after-teardown-" + std::to_string(i));
        h.dialed->send(frame);
        h.drain();

        ++survived; // reaching here without an asan UAF abort is the proof
    }
    REQUIRE(survived == k_iterations);
}

TEST_CASE("udp.teardown: the transport stays healthy for a NEW peer after a completed channel "
          "tears down",
          "[udp][teardown]")
{
    // After an engine teardown erases the torn-down entry, a genuinely new dialer must
    // still accept cleanly — the teardown erase must not corrupt the demux or the
    // transport's accept path.
    ::asio::io_context io;
    pasio::udp_transport server{io};

    std::vector<std::unique_ptr<pasio::udp_channel>> accepted;
    server.on_accepted([&](std::unique_ptr<pasio::udp_channel> ch) { accepted.push_back(std::move(ch)); });
    server.listen({"udp", "127.0.0.1:0"});

    plexus::testing::pump_until(io, [&] { return server.port() != 0; }, std::chrono::seconds(5));

    pasio::udp_transport first{io};
    std::unique_ptr<pasio::udp_channel> first_dialed;
    dial_first_accept(io, first, first_dialed, server.port(), accepted);
    REQUIRE(accepted.size() == 1);

    // Retire the first accepted channel, then bring up a fresh dialer.
    REQUIRE(retire_and_drain(accepted.front(), [&io] { drain(io); }).erased == 1);
    accepted.clear();

    pasio::udp_transport second{io};
    std::unique_ptr<pasio::udp_channel> second_dialed;
    dial_first_accept(io, second, second_dialed, server.port(), accepted);

    REQUIRE(second_dialed != nullptr);
    REQUIRE(accepted.size() == 1); // the new peer accepted cleanly post-teardown
}
