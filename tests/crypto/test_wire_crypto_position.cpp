// Wire capture sits above the AEAD seal by default and records the cleartext frame; composed under an
// authenticated_channel it records the sealed `header || epoch || ciphertext || tag` bytes instead.

#include "plexus/crypto/aead_cipher.h"
#include "plexus/crypto/key_schedule.h"
#include "plexus/crypto/authenticated_channel.h"

#include "plexus/io/byte_channel.h"
#include "plexus/io/recording_channel.h"

#include "plexus/wire/frame.h"
#include "plexus/wire/frame_codec.h"

#include <catch2/catch_test_macros.hpp>

#include <span>
#include <array>
#include <memory>
#include <string>
#include <vector>
#include <cstddef>
#include <cstdint>
#include <utility>
#include <algorithm>
#include <functional>

using plexus::crypto::aead_cipher_id;
using plexus::crypto::authenticated_channel;
using plexus::crypto::derived_keys;
using plexus::crypto::derive_keys;
using plexus::io::recording_channel;
using plexus::io::recording::wire_direction;

namespace {

class plaintext_lower
{
public:
    void send(std::span<const std::byte> data)
    {
        m_sent.assign(data.begin(), data.end());
        if(m_sink)
            m_sink(std::span<const std::byte>{m_sent});
    }

    void close()
    {
    }

    plexus::io::endpoint remote_endpoint() const
    {
        return {"wire", ""};
    }

    void on_data(plexus::detail::move_only_function<void(std::span<const std::byte>)> cb)
    {
        m_on_data = std::move(cb);
    }

    void on_closed(plexus::detail::move_only_function<void()> cb)
    {
        m_on_closed = std::move(cb);
    }

    void on_error(plexus::detail::move_only_function<void(plexus::io::io_error)> cb)
    {
        m_on_error = std::move(cb);
    }

    void on_protocol_close(plexus::detail::move_only_function<void(plexus::wire::close_cause)> cb)
    {
        m_on_protocol_close = std::move(cb);
    }

    std::size_t backpressured() const
    {
        return 0;
    }

    std::vector<std::byte> m_sent;
    std::function<void(std::span<const std::byte>)> m_sink;
    plexus::detail::move_only_function<void(std::span<const std::byte>)> m_on_data;
    plexus::detail::move_only_function<void()> m_on_closed;
    plexus::detail::move_only_function<void(plexus::io::io_error)> m_on_error;
    plexus::detail::move_only_function<void(plexus::wire::close_cause)> m_on_protocol_close;
};

static_assert(plexus::io::byte_channel<plaintext_lower>, "plaintext_lower must satisfy byte_channel");

derived_keys fixed_keys()
{
    std::vector<std::byte> psk;
    for(char c : std::string{"a-shared-pre-shared-key-of-decent-length"})
        psk.push_back(static_cast<std::byte>(static_cast<unsigned char>(c)));
    std::array<std::byte, 16> in_nonce{};
    std::array<std::byte, 16> rs_nonce{};
    std::array<std::byte, 32> transcript{};
    for(std::size_t i = 0; i < 16; ++i)
    {
        in_nonce[i] = static_cast<std::byte>(0x10 + i);
        rs_nonce[i] = static_cast<std::byte>(0xa0 + i);
    }
    for(std::size_t i = 0; i < 32; ++i)
        transcript[i] = static_cast<std::byte>(0x40 + i);
    derived_keys k{};
    REQUIRE(derive_keys(psk, in_nonce, rs_nonce, transcript, k));
    return k;
}

std::vector<std::byte> make_frame(std::uint64_t session_id, std::string_view payload)
{
    plexus::wire::frame_header hdr{};
    hdr.type         = plexus::wire::msg_type::unidirectional;
    hdr.flags        = 0;
    hdr.session_id   = session_id;
    hdr.timestamp_ns = 123456;
    hdr.payload_len  = payload.size();
    std::vector<std::byte> pt;
    for(char c : payload)
        pt.push_back(static_cast<std::byte>(static_cast<unsigned char>(c)));
    return plexus::wire::encode_frame(hdr, pt);
}

}

TEST_CASE("crypto.wire_crypto_position cleartext-above captures the plaintext frame (live)", "[crypto][wire][wire_crypto_position]")
{
    auto owned  = std::make_unique<plaintext_lower>();
    auto &lower = *owned;
    recording_channel<plaintext_lower> dec{std::move(owned)};

    std::vector<std::byte> captured;
    dec.on_wire(
            [&](wire_direction dir, std::uint64_t, std::span<const std::byte> b)
            {
                if(dir == wire_direction::out)
                    captured.assign(b.begin(), b.end());
            });

    const auto frame = make_frame(7, "application-debuggable plaintext");
    dec.send(std::span<const std::byte>{frame});

    REQUIRE(captured == frame);
    REQUIRE(lower.m_sent == frame);
}

TEST_CASE("crypto.wire_crypto_position ciphertext-below captures the sealed bytes (unit)", "[crypto][wire][wire_crypto_position]")
{
    const auto keys = fixed_keys();

    auto owned  = std::make_unique<plaintext_lower>();
    auto &lower = *owned;
    recording_channel<plaintext_lower> dec{std::move(owned)};
    authenticated_channel<recording_channel<plaintext_lower>> auth{dec, aead_cipher_id::chacha20_poly1305, keys};

    std::vector<std::byte> captured;
    dec.on_wire(
            [&](wire_direction dir, std::uint64_t, std::span<const std::byte> b)
            {
                if(dir == wire_direction::out)
                    captured.assign(b.begin(), b.end());
            });

    const auto frame = make_frame(7, "sealed below the decorator");
    auth.send(std::span<const std::byte>{frame});

    REQUIRE_FALSE(captured.empty());
    REQUIRE(captured != frame);
    REQUIRE(captured.size() == frame.size() + 1u + plexus::crypto::k_aead_tag_len);
    REQUIRE(static_cast<std::uint8_t>(captured[plexus::wire::header_size]) == 0u);
    auto sealed_header        = plexus::wire::decode_header(frame).value();
    sealed_header.payload_len = frame.size() - plexus::wire::header_size + 1u + plexus::crypto::k_aead_tag_len;
    REQUIRE(std::ranges::equal(std::span<const std::byte>{captured}.first(plexus::wire::header_size), plexus::wire::encode_header(sealed_header)));
    REQUIRE(lower.m_sent == captured);
}
