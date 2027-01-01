// A dialer whose peer breaks the framing of an established TCP stream ends that session and dials again.

#include "test_routing_engine_asio_common.h"

#include "plexus/stream/stream_inbound.h"

#include "plexus/io/observer.h"
#include "plexus/io/congestion.h"
#include "plexus/io/egress_capacity.h"
#include "plexus/io/lifecycle_event.h"
#include "plexus/io/disconnect_cause.h"

#include "plexus/io/detail/drop_event.h"

#include "plexus/wire/frame.h"
#include "plexus/wire/frame_codec.h"
#include "plexus/wire/frame_reassembler.h"

#include "plexus/testing/pump.h"

#include <catch2/catch_test_macros.hpp>

#include <asio/io_context.hpp>

#include <span>
#include <chrono>
#include <vector>
#include <cstddef>
#include <algorithm>

using namespace routing_asio_fixture;
namespace wire = plexus::wire;
using pio::lifecycle_edge;
using pio::lifecycle_event;
using pio::disconnect_cause;
using pio::detail::drop_cause;

namespace {

constexpr std::size_t k_max_payload = 2048;
constexpr std::size_t k_buffer_cap  = k_max_payload + wire::header_size;
constexpr std::chrono::milliseconds k_stall_floor{250};

struct close_log final : pio::observer
{
    void on_peer_lifecycle(const lifecycle_event &ev) override
    {
        seen.push_back(ev);
    }

    void on_drop(const pio::detail::drop_event &ev) override
    {
        drops.push_back(ev.cause);
    }

    bool saw(lifecycle_edge edge) const
    {
        return std::ranges::any_of(seen, [edge](const lifecycle_event &ev) { return ev.edge == edge; });
    }

    std::vector<lifecycle_event> seen;
    std::vector<drop_cause> drops;
};

// A dials B over a stream that holds small frames only and gives a frame a quarter of a second to complete.
struct strict_dialer
{
    strict_dialer()
            : io()
            , transport(io, {.no_progress_floor = k_stall_floor}, true, pio::congestion::block, pio::egress_capacity::bounded_default(), {}, k_max_payload, k_buffer_cap)
            , sink()
            , a(transport, io, make_cfg(0xA1), k_long_timeout, forever_cfg(), k_seed, sink, false)
            , b(io, 0xB2, false)
            , log()
    {
        a.observation().fanout().add(log);
        a.note_peer(make_id(0xB2), b.listen_ep());
        a.links().reach_peer(make_id(0xB2));
        pump([this] { return log.saw(lifecycle_edge::ready) && b.eng.sessions().directory().is_connected(make_id(0xA1)); });
        log.seen.clear();
    }

    ~strict_dialer()
    {
        a.observation().fanout().remove(log);
    }

    template<typename Done>
    void pump(Done done)
    {
        plexus::testing::pump_until(io, done, k_pump_bound);
        REQUIRE(done());
    }

    // B's end of the connection writes the bytes as they are.
    void check_ends_and_redials(std::span<const std::byte> bytes)
    {
        require_session(b.eng, make_id(0xA1)).status().msg_peer().channel.send(bytes);
        pump([this] { return log.saw(lifecycle_edge::disconnected); });
        CHECK(log.seen.front().cause == disconnect_cause::protocol_error);
        CHECK_FALSE(log.seen.front().error.has_value());
        CHECK(log.drops == std::vector{drop_cause::malformed});

        pump([this] { return log.saw(lifecycle_edge::ready) && b.eng.sessions().directory().is_connected(make_id(0xA1)); });
        CHECK(std::ranges::count(log.seen, lifecycle_edge::disconnected, &lifecycle_event::edge) == 1);
        CHECK(std::ranges::count(log.seen, lifecycle_edge::reconnected, &lifecycle_event::edge) == 1);
        CHECK(log.drops.size() == 1);
    }

    ::asio::io_context io;
    pasio::asio_transport transport;
    plexus::log::null_logger sink;
    engine a;
    asio_node b;
    close_log log;
};

std::vector<std::byte> header_declaring(std::size_t payload_len)
{
    const auto header = wire::encode_header({.type = wire::msg_type::unidirectional, .flags = 0, .session_id = 0, .timestamp_ns = 0, .payload_len = payload_len});
    return {header.begin(), header.end()};
}

// What the dialer's parser says of the bytes, so that each case breaks the framing in its own way.
wire::feed_error verdict(std::span<const std::byte> bytes)
{
    return wire::frame_reassembler{k_max_payload, k_buffer_cap}.feed(bytes).error;
}

}

TEST_CASE("protocol close: a dialer redials over TCP after an unknown magic", "[integration][protocol_close][asio]")
{
    const std::vector<std::byte> garbage(wire::header_size + 4, std::byte{0xFF});
    REQUIRE(verdict(garbage) == wire::feed_error::invalid_magic);
    strict_dialer net;
    net.check_ends_and_redials(garbage);
}

TEST_CASE("protocol close: a dialer redials over TCP after a payload over the limit", "[integration][protocol_close][asio]")
{
    const std::vector<std::byte> oversized = header_declaring(k_max_payload + 1);
    REQUIRE(verdict(oversized) == wire::feed_error::payload_too_large);
    strict_dialer net;
    net.check_ends_and_redials(oversized);
}

TEST_CASE("protocol close: a dialer redials over TCP after a read that overflows its buffer", "[integration][protocol_close][asio]")
{
    std::vector<std::byte> burst = header_declaring(k_max_payload);
    burst.resize(2 * k_buffer_cap);
    REQUIRE(verdict(burst) == wire::feed_error::buffer_overflow);
    strict_dialer net;
    net.check_ends_and_redials(burst);
}

TEST_CASE("protocol close: a dialer redials over TCP after a frame that stalls", "[integration][protocol_close][asio]")
{
    const std::vector<std::byte> started = header_declaring(k_max_payload);
    REQUIRE(verdict(started) == wire::feed_error::none);
    strict_dialer net;
    net.check_ends_and_redials(started);
}
