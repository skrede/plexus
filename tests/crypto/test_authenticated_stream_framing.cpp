#include "test_authenticated_channel_common.h"

#include "plexus/wire/frame_codec.h"
#include "plexus/wire/frame_reassembler.h"

#include <catch2/catch_test_macros.hpp>

#include <span>
#include <array>
#include <string>
#include <vector>
#include <cstddef>
#include <cstdint>

using namespace authenticated_channel_fixture;

namespace {

constexpr std::size_t k_sealed_overhead = 1 + plexus::crypto::k_aead_tag_len;

std::uint64_t payload_len_of(std::span<const std::byte> frame)
{
    const auto header = plexus::wire::decode_header(frame);
    REQUIRE(header.has_value());
    return header->payload_len;
}

struct receive_outcome
{
    bool delivered;
    bool protocol_closed;
    bool lower_closed;
};

receive_outcome feed_fresh_receiver(std::span<const std::byte> sealed)
{
    wire_lower recv_wire;
    authenticated_channel<wire_lower> receiver(recv_wire, aead_cipher_id::chacha20_poly1305, swapped(fixed_keys()));
    receive_outcome outcome{.delivered = false, .protocol_closed = false, .lower_closed = false};
    receiver.on_data([&](std::span<const std::byte>) { outcome.delivered = true; });
    receiver.on_protocol_close([&](plexus::wire::close_cause) { outcome.protocol_closed = true; });
    recv_wire.feed(sealed);
    outcome.lower_closed = recv_wire.m_closed;
    return outcome;
}

}

TEST_CASE("crypto.authenticated_stream_framing sealed frames cross the stream framer and open on the peer", "[crypto][framing]")
{
    const auto keys = fixed_keys();
    wire_lower send_wire;
    wire_lower recv_wire;
    authenticated_channel<wire_lower> sender(send_wire, aead_cipher_id::chacha20_poly1305, keys);
    authenticated_channel<wire_lower> receiver(recv_wire, aead_cipher_id::chacha20_poly1305, swapped(keys));

    std::vector<std::byte> stream;
    send_wire.m_sink = [&](std::span<const std::byte> b) { stream.insert(stream.end(), b.begin(), b.end()); };
    std::vector<std::vector<std::byte>> delivered;
    receiver.on_data([&](std::span<const std::byte> f) { delivered.emplace_back(f.begin(), f.end()); });

    const std::vector<std::vector<std::byte>> frames{make_frame(1, "a"), make_frame(2, "a longer second frame"), make_frame(3, std::string(300, 'z'))};
    for(const auto &frame : frames)
        sender.send(frame);

    plexus::wire::frame_reassembler framer;
    const auto fed = framer.feed(stream);
    REQUIRE(fed.error == plexus::wire::feed_error::none);
    REQUIRE(fed.frames.size() == frames.size());
    REQUIRE(framer.buffered_bytes() == 0u);
    for(const auto &complete : fed.frames)
        recv_wire.feed(complete.payload);
    REQUIRE(delivered == frames);
}

TEST_CASE("crypto.authenticated_stream_framing a sealed header carries the sealed payload length and the peer restores the plaintext length", "[crypto][framing]")
{
    const auto keys = fixed_keys();
    wire_lower send_wire;
    wire_lower recv_wire;
    authenticated_channel<wire_lower> sender(send_wire, aead_cipher_id::chacha20_poly1305, keys);
    authenticated_channel<wire_lower> receiver(recv_wire, aead_cipher_id::chacha20_poly1305, swapped(keys));

    std::vector<std::byte> delivered;
    receiver.on_data([&](std::span<const std::byte> f) { delivered.assign(f.begin(), f.end()); });

    const auto frame                  = make_frame(7, "restore my length");
    const std::uint64_t plaintext_len = frame.size() - plexus::wire::header_size;
    sender.send(frame);

    REQUIRE(payload_len_of(send_wire.m_last) == plaintext_len + k_sealed_overhead);
    REQUIRE(send_wire.m_last.size() == plexus::wire::header_size + plaintext_len + k_sealed_overhead);
    recv_wire.feed(send_wire.m_last);
    REQUIRE(payload_len_of(delivered) == plaintext_len);
    REQUIRE(delivered == frame);
}

TEST_CASE("crypto.authenticated_stream_framing a tampered payload length fails the tag and closes the stream", "[crypto][framing]")
{
    wire_lower send_wire;
    authenticated_channel<wire_lower> sender(send_wire, aead_cipher_id::chacha20_poly1305, fixed_keys());
    sender.send(make_frame(7, "tamper my length"));

    auto disagreeing = send_wire.m_last;
    // payload_len is big-endian in header bytes [20, 28), so bit 0 of the last header byte moves it by one.
    disagreeing[plexus::wire::header_size - 1] ^= std::byte{0x01};
    auto agreeing = disagreeing;
    agreeing.resize(plexus::wire::header_size + payload_len_of(agreeing));

    const std::array<std::span<const std::byte>, 2> tampered{disagreeing, agreeing};
    for(const auto sealed : tampered)
    {
        const auto outcome = feed_fresh_receiver(sealed);
        CHECK(outcome.protocol_closed);
        CHECK_FALSE(outcome.delivered);
        CHECK(outcome.lower_closed);
    }
}
