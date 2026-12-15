#include "floored_tcp.h"
#include "test_stream_channel_asio_common.h"

#include "support/retire_drain.h"

#include <catch2/catch_test_macros.hpp>

using namespace stream_channel_asio_fixture;
using plexus::testing::retire_and_drain;

namespace {

// Drives one handler at a time until the flag is set, for at most five seconds.
void poll_one_until(::asio::io_context &io, const bool &flag)
{
    auto bound = std::chrono::steady_clock::now() + std::chrono::seconds(5);
    while(!flag && std::chrono::steady_clock::now() < bound)
        io.poll_one();
}

void drain_io(::asio::io_context &io)
{
    io.restart();
    io.poll();
    io.run_for(std::chrono::milliseconds(50));
}

}

TEST_CASE("asio stream channel: retiring a channel after a read-EOF fail with a stalled write in "
          "flight is teardown-clean and the fail closed the socket",
          "[integration][asio][hardening][teardown]")
{
    // A stalled write is in flight when the peer half-closes, the read hits EOF and the fail runs, and the channel
    // is then retired with the aborted write completion still queued: it is erased only after that completion ran.
    constexpr std::int32_t k_iterations = 8;
    for(std::int32_t iter = 0; iter < k_iterations; ++iter)
    {
        floored_tcp::stalled_pair h;

        constexpr std::size_t cap = 1u * 1024u * 1024u;
        auto ch = std::make_unique<pasio::asio_channel>(h.io, std::move(h.client), stream::stream_inbound_options{}, pio::congestion::block, pio::egress_capacity::of_bytes(cap));

        bool errored = false;
        ch->on_error([&](pio::io_error) { errored = true; });

        // Stall a write: more bytes than the floored kernel buffers can absorb, so async_write
        // stays pending (the peer never drains it).
        std::vector<std::byte> big(256u * 1024u, std::byte{0x5A});
        ch->send(big);
        // The poll issues the async_write; a read and the stalled write then stay in flight.
        h.io.poll();
        REQUIRE(ch->outstanding_ops() > 0);

        // Peer half-closes its send side: the channel reads EOF -> stream_fail. The write stays
        // stalled (the peer receive side is still open but never drained).
        h.peer.shutdown(::asio::ip::tcp::socket::shutdown_send);

        poll_one_until(h.io, errored);
        REQUIRE(errored);
        // stream_fail closed the socket, so the stalled write cannot survive.
        REQUIRE(!ch->socket().is_open());

        const auto outcome = retire_and_drain(ch, [&] { drain_io(h.io); });
        REQUIRE(outcome.erased == 1);
        REQUIRE(outcome.empty);
    }
}

TEST_CASE("asio stream channel: on_closed is posted (never inline) and fires exactly once on the "
          "close() path",
          "[integration][asio][hardening][teardown]")
{
    tcp_loopback h;

    pasio::asio_channel ch{h.io, std::move(h.client), stream::stream_inbound_options{}, pio::congestion::block};

    int closed          = 0;
    bool later_turn     = false;
    bool observed_later = false;
    ch.on_closed(
            [&]
            {
                ++closed;
                observed_later = later_turn;
            });

    // close() posts on_closed, so later_turn flips before the posted handler runs in io.poll().
    ch.close();
    later_turn = true;
    h.io.poll();

    REQUIRE(closed == 1);
    REQUIRE(observed_later);

    // A second close must not re-fire: the socket is closed and the fire-once latch is set.
    ch.close();
    h.io.poll();
    REQUIRE(closed == 1);
}

TEST_CASE("asio stream channel: on_closed is posted (never inline) and fires exactly once on the "
          "stream_fail path",
          "[integration][asio][hardening][teardown]")
{
    tcp_loopback h;

    pasio::asio_channel ch{h.io, std::move(h.client), stream::stream_inbound_options{}, pio::congestion::block};

    int closed   = 0;
    bool errored = false;
    ch.on_error([&](pio::io_error) { errored = true; });
    ch.on_closed([&] { ++closed; });

    h.peer.close();

    // Drive one handler at a time: the single ready handler is the read completion, which runs
    // stream_fail synchronously (setting errored and POSTING on_closed). Were on_closed fired
    // inline, closed would already be 1 the instant that completion returns; posted means it is
    // still 0 until the next turn.
    poll_one_until(h.io, errored);
    REQUIRE(errored);
    REQUIRE(closed == 0);

    h.io.poll();
    REQUIRE(closed == 1);
}

TEST_CASE("asio stream channel: retiring the channel between a stream_fail and the next poll erases it once", "[integration][asio][hardening][teardown]")
{
    tcp_loopback h;

    auto ch      = std::make_unique<pasio::asio_channel>(h.io, std::move(h.client), stream::stream_inbound_options{}, pio::congestion::block);
    bool errored = false;
    ch->on_error([&](pio::io_error) { errored = true; });

    h.peer.close();
    poll_one_until(h.io, errored);
    REQUIRE(errored);

    const auto outcome = retire_and_drain(ch, [&] { drain_io(h.io); });
    REQUIRE(outcome.erased == 1);
    REQUIRE(outcome.empty);
}
