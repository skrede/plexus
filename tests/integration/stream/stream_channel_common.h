#ifndef HPP_GUARD_TESTS_INTEGRATION_STREAM_STREAM_CHANNEL_COMMON_H
#define HPP_GUARD_TESTS_INTEGRATION_STREAM_STREAM_CHANNEL_COMMON_H

#include "plexus/io/io_error.h"
#include "plexus/io/congestion.h"

#include "plexus/wire/frame.h"
#include "plexus/wire/frame_codec.h"

#include "plexus/stream/stream_inbound.h"

#include <catch2/catch_test_macros.hpp>

#include <asio/io_context.hpp>

#include <span>
#include <chrono>
#include <vector>
#include <cstddef>
#include <optional>
#include <algorithm>

// Checks the TCP and the AF_UNIX stream channel share, so both transports pin the same edge.
namespace stream_channel_checks {

inline std::vector<std::byte> ramp_payload(std::size_t n)
{
    std::vector<std::byte> out(n);
    for(std::size_t i = 0; i < n; ++i)
        out[i] = static_cast<std::byte>((i * 31u + (i >> 8)) & 0xFFu);
    return out;
}

inline plexus::stream::stream_inbound_options large_frame_cfg(std::size_t ceiling)
{
    plexus::stream::stream_inbound_options cfg{};
    cfg.max_payload_size   = ceiling;
    cfg.buffered_bytes_cap = ceiling + plexus::wire::header_size;
    return cfg;
}

// on_data delivers the complete frame (header || body): the reassembled bytes equal the framed buffer, and the body
// past the fixed header equals the sent body. Both ends are closed before the recording locals go out of scope.
template<typename Channel>
void require_frame_round_trip(::asio::io_context &io, Channel &server, Channel &client, const std::vector<std::byte> &body)
{
    std::vector<std::byte> got;
    std::optional<plexus::wire::close_cause> closed;
    server.on_data([&](std::span<const std::byte> d) { got.assign(d.begin(), d.end()); });
    server.on_protocol_close([&](plexus::wire::close_cause c) { closed = c; });

    plexus::wire::frame_header hdr{};
    hdr.type         = plexus::wire::msg_type::unidirectional;
    hdr.payload_len  = body.size();
    const auto frame = plexus::wire::encode_frame(hdr, std::span<const std::byte>{body});
    client.send(std::span<const std::byte>{frame});

    auto bound = std::chrono::steady_clock::now() + std::chrono::seconds(20);
    while(got.size() < frame.size() && !closed && std::chrono::steady_clock::now() < bound)
        io.poll();

    REQUIRE_FALSE(closed.has_value()); // the receive ceiling admitted the 16 MB frame
    REQUIRE(got.size() == frame.size());
    REQUIRE(got == frame); // byte-equal reassembly, no reorder/corruption
    const auto delivered_body = std::span<const std::byte>{got}.subspan(plexus::wire::header_size);
    REQUIRE(std::equal(delivered_body.begin(), delivered_body.end(), body.begin()));

    client.close();
    server.close();
    io.poll();
}

// Sends 1 KiB frames to a peer that never reads until the byte cap engages. With floored buffers the stall arrives in
// the first handful of frames; the loop bound is a generous safety ceiling, not a timing dependency.
template<typename Channel>
void fill_outbox(::asio::io_context &io, Channel &ch, plexus::io::congestion mode, std::size_t cap, const std::optional<plexus::io::io_error> &err)
{
    std::vector<std::byte> kib(1024, std::byte{0x5A});
    for(int i = 0; i < 4096; ++i)
    {
        ch.send(kib);
        io.poll();                          // let async_write make what progress it can
        REQUIRE(ch.backpressured() <= cap); // NEVER grows past the cap
        if(mode == plexus::io::congestion::drop_newest && ch.dropped_count() > 0)
            break;
        if(mode == plexus::io::congestion::block && err.has_value())
            break;
    }
}

template<typename Channel>
void require_congestion_edge(Channel &ch, plexus::io::congestion mode, std::size_t cap, const std::optional<plexus::io::io_error> &err)
{
    if(mode == plexus::io::congestion::drop_newest)
    {
        REQUIRE(ch.dropped_count() > 0); // the overrun was shed at the publisher
    }
    else
    {
        REQUIRE(err.has_value());
        REQUIRE(*err == plexus::io::io_error::would_block); // block stalls, never grows
        REQUIRE(ch.dropped_count() == 0);                   // block sheds nothing
    }
    REQUIRE(ch.backpressured() <= cap);
}

}

#endif
