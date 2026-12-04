#include "test_sealing_channel_common.h"

#include "plexus/tls/tls_channel.h"
#include "plexus/tls/dtls_channel.h"

#include "plexus/io/security_event.h"
#include "plexus/io/sealable_channel.h"
#include "plexus/io/recording_channel.h"

#include "plexus/wire/handshake.h"

#include "plexus/crypto/key_schedule.h"

#include <catch2/catch_test_macros.hpp>

#include <span>
#include <string>
#include <cstddef>
#include <cstdint>

using namespace sealing_channel_fixture;

static_assert(plexus::io::self_securing_channel<plexus::tls::tls_channel>);
static_assert(plexus::io::self_securing_channel<plexus::tls::dtls_channel>);
static_assert(!plexus::io::self_securing_channel<sealing_channel<scheme_inner>>);
static_assert(plexus::io::self_securing_channel<plexus::io::recording_channel<plexus::tls::tls_channel>>);
static_assert(plexus::io::self_securing_channel<plexus::io::recording_channel<plexus::tls::dtls_channel>>);
static_assert(!plexus::io::self_securing_channel<plexus::io::recording_channel<scheme_inner>>);

TEST_CASE("crypto.sealing_channel engaged from inside its inner channel's delivery opens the sealed frames that follow", "[crypto][sealing_channel]")
{
    sealed_rig rig("tcp");
    wire_lower peer_wire;
    authenticated_channel<wire_lower> peer(peer_wire, aead_cipher_id::chacha20_poly1305, fixed_keys());
    const frames plain{make_frame(1, "accept"), make_frame(2, "first sealed"), make_frame(3, "second sealed")};
    frames read{plain[0]};
    for(std::size_t i = 1; i < plain.size(); ++i)
    {
        peer.send(plain[i]);
        read.push_back(peer_wire.m_last);
    }

    bool engaged = false;
    rig.m_channel.on_data(
            [&](std::span<const std::byte> f)
            {
                rig.m_delivered.emplace_back(f.begin(), f.end());
                engaged = engaged || rig.m_channel.engage(keys_of(swapped(fixed_keys())));
            });
    rig.m_inner.feed(read);
    CHECK(engaged);
    CHECK(rig.m_inner.m_registrations == 1);
    CHECK(rig.m_delivered == plain);
}

TEST_CASE("crypto.sealing_channel refuses to engage over a datagram or self-securing scheme", "[crypto][sealing_channel]")
{
    for(const std::string scheme : {"udp", "udpr", "tls", "dtls"})
    {
        sealed_rig rig(scheme);
        CHECK_FALSE(rig.m_channel.engage(keys_of(fixed_keys())));
        const auto frame = make_frame(1, scheme);
        rig.m_channel.send(frame);
        CHECK(rig.m_inner.m_last == frame);
    }
}

TEST_CASE("crypto.sealing_channel refuses a second engage", "[crypto][sealing_channel]")
{
    sealed_rig rig("inproc");
    REQUIRE(rig.m_channel.engage(keys_of(fixed_keys())));
    CHECK_FALSE(rig.m_channel.engage(keys_of(swapped(fixed_keys()))));

    wire_lower peer_wire;
    authenticated_channel<wire_lower> peer(peer_wire, aead_cipher_id::chacha20_poly1305, swapped(fixed_keys()));
    frames at_peer;
    peer.on_data([&](std::span<const std::byte> f) { at_peer.emplace_back(f.begin(), f.end()); });
    const auto frame = make_frame(1, "sealed under the first keys");
    rig.m_channel.send(frame);
    peer_wire.feed(rig.m_inner.m_last);
    CHECK(at_peer == frames{frame});
}

TEST_CASE("crypto.sealing_channel refuses a cipher other than ChaCha20-Poly1305", "[crypto][sealing_channel]")
{
    sealed_rig rig("tcp");
    CHECK_FALSE(rig.m_channel.engage(keys_of(fixed_keys(), plexus::wire::cipher_offer_bits::aes_256_gcm)));
    const auto frame = make_frame(1, "still plain");
    rig.m_channel.send(frame);
    CHECK(rig.m_inner.m_last == frame);
    CHECK(rig.m_channel.engage(keys_of(fixed_keys())));
}

TEST_CASE("crypto.sealing_channel forwards its sealed channel's rekey event, bound before or after it engaged", "[crypto][sealing_channel]")
{
    using plexus::crypto::k_rekey_message_threshold;
    using plexus::io::security_kind;
    sealed_rig rig("inproc");
    std::int32_t first  = 0;
    std::int32_t second = 0;
    rig.m_channel.on_security([&](const plexus::io::security_event &ev) { first += ev.kind == security_kind::rekey ? 1 : 0; });
    REQUIRE(rig.m_channel.engage(keys_of(fixed_keys())));

    const auto frame = make_frame(1, "");
    for(std::uint64_t i = 0; i <= k_rekey_message_threshold; ++i)
        rig.m_channel.send(frame);
    REQUIRE(first == 1);

    rig.m_channel.on_security([&](const plexus::io::security_event &ev) { second += ev.kind == security_kind::rekey ? 1 : 0; });
    for(std::uint64_t i = 0; i < k_rekey_message_threshold; ++i)
        rig.m_channel.send(frame);
    REQUIRE(second == 1);
    REQUIRE(first == 1);
}
