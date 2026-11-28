#include "plexus/crypto/psk_credentials.h"

#include "plexus/io/security/attach_facts.h"
#include "plexus/io/security/session_keys.h"
#include "plexus/io/security/attach_policy.h"

#include "plexus/io/security_seam.h"

#include "plexus/wire/handshake.h"

#include <catch2/catch_test_macros.hpp>

#include <array>
#include <vector>
#include <cstddef>
#include <cstdint>
#include <stdexcept>

using plexus::crypto::psk_credentials;
using plexus::io::security_negotiation;
using plexus::io::security::attach_facts;
using plexus::io::security::attach_role;
using plexus::io::security::keyed_psk;
using plexus::io::security::session_keys;

namespace {

keyed_psk key_of(std::uint8_t seed, std::size_t material_len = 32)
{
    keyed_psk key{};
    key.key_id.fill(std::byte{seed});
    for(std::size_t i = 0; i < material_len; ++i)
        key.material.push_back(static_cast<std::byte>(seed + i));
    return key;
}

const keyed_psk dialer_key    = key_of(0x0A);
const keyed_psk responder_key = key_of(0x0B);

std::vector<keyed_psk> keystore()
{
    return {dialer_key, responder_key};
}

struct negotiation_pair
{
    security_negotiation initiator;
    security_negotiation responder;
};

negotiation_pair one_handshake(std::uint8_t cipher = plexus::wire::cipher_offer_bits::chacha20_poly1305)
{
    security_negotiation shared{};
    shared.initiator_nonce.fill(std::byte{0x11});
    shared.responder_nonce.fill(std::byte{0x22});
    shared.transcript_digest.fill(std::byte{0x33});
    shared.chosen_cipher = cipher;

    negotiation_pair pair{.initiator = shared, .responder = shared};
    pair.initiator.role   = attach_role::initiator;
    pair.initiator.key_id = responder_key.key_id;
    pair.responder.role   = attach_role::responder;
    pair.responder.key_id = dialer_key.key_id;
    return pair;
}

bool is_zero(const std::array<std::byte, 32> &key)
{
    return key == std::array<std::byte, 32>{};
}

}

TEST_CASE("crypto.psk_credentials derives matching session keys on both roles, the responder's swapped", "[crypto][psk_credentials]")
{
    const psk_credentials dialer{keystore(), dialer_key.key_id};
    const psk_credentials responder{keystore(), responder_key.key_id};
    const negotiation_pair handshake = one_handshake();

    session_keys on_dialer;
    session_keys on_responder;
    REQUIRE(dialer.derive(handshake.initiator, on_dialer));
    REQUIRE(responder.derive(handshake.responder, on_responder));

    REQUIRE(on_dialer.send == on_responder.recv);
    REQUIRE(on_dialer.recv == on_responder.send);
    REQUIRE_FALSE(is_zero(on_dialer.send));
    REQUIRE_FALSE(is_zero(on_dialer.recv));
    REQUIRE(on_dialer.send != on_dialer.recv);
    REQUIRE(on_dialer.cipher == plexus::wire::cipher_offer_bits::chacha20_poly1305);
    REQUIRE(on_responder.cipher == plexus::wire::cipher_offer_bits::chacha20_poly1305);
}

TEST_CASE("crypto.psk_credentials proves under its own key and the peer's verifier admits the proof", "[crypto][psk_credentials]")
{
    const psk_credentials dialer{keystore(), dialer_key.key_id};
    const psk_credentials responder{keystore(), responder_key.key_id};
    const auto prover = responder.make_prover();
    REQUIRE(prover.engaged());
    REQUIRE(prover.key_id() == responder_key.key_id);

    attach_facts dialer_view{};
    dialer_view.key_id = responder_key.key_id;
    dialer_view.initiator_id.fill(std::byte{0x01});
    dialer_view.responder_id.fill(std::byte{0x02});
    dialer_view.peer_nonce.fill(std::byte{0x22});
    dialer_view.own_nonce.fill(std::byte{0x11});
    dialer_view.role = attach_role::initiator;
    std::array<std::byte, 32> proof{};
    REQUIRE(prover.prove(dialer_view, proof));
    dialer_view.proof = proof;
    REQUIRE(dialer.verifier().decide(dialer_view));

    dialer_view.key_id = dialer_key.key_id;
    REQUIRE_FALSE(dialer.verifier().decide(dialer_view));
}

TEST_CASE("crypto.psk_credentials refuses to derive for a cipher other than ChaCha20-Poly1305", "[crypto][psk_credentials]")
{
    const psk_credentials dialer{keystore(), dialer_key.key_id};
    const psk_credentials responder{keystore(), responder_key.key_id};
    const negotiation_pair handshake = one_handshake(plexus::wire::cipher_offer_bits::aes_256_gcm);

    session_keys keys;
    REQUIRE_FALSE(dialer.derive(handshake.initiator, keys));
    REQUIRE_FALSE(responder.derive(handshake.responder, keys));
}

TEST_CASE("crypto.psk_credentials refuses to derive under a key id its keystore does not hold", "[crypto][psk_credentials]")
{
    const psk_credentials dialer{{dialer_key}, dialer_key.key_id};
    const negotiation_pair handshake = one_handshake();

    session_keys keys;
    REQUIRE_FALSE(dialer.derive(handshake.initiator, keys));
}

TEST_CASE("crypto.psk_credentials draws fresh entropy on every call", "[crypto][psk_credentials]")
{
    const psk_credentials credentials{keystore(), dialer_key.key_id};
    auto entropy = credentials.make_entropy();

    std::array<std::byte, 16> first{};
    std::array<std::byte, 16> second{};
    REQUIRE(entropy(first));
    REQUIRE(entropy(second));
    REQUIRE(first != second);
}

TEST_CASE("crypto.psk_credentials hashes the transcript with SHA-256", "[crypto][psk_credentials]")
{
    const psk_credentials credentials{keystore(), dialer_key.key_id};
    const plexus::io::security_seam seam = credentials.make_transcript();
    REQUIRE(seam.engaged());

    // FIPS 180-4 example: SHA-256("abc").
    const std::array<std::byte, 3> abc{std::byte{'a'}, std::byte{'b'}, std::byte{'c'}};
    const std::array<std::uint8_t, 32> expected{0xba, 0x78, 0x16, 0xbf, 0x8f, 0x01, 0xcf, 0xea, 0x41, 0x41, 0x40, 0xde, 0x5d, 0xae, 0x22, 0x23,
                                                0xb0, 0x03, 0x61, 0xa3, 0x96, 0x17, 0x7a, 0x9c, 0xb4, 0x10, 0xff, 0x61, 0xf2, 0x00, 0x15, 0xad};
    std::array<std::byte, 32> digest{};
    REQUIRE(seam.compute(abc, digest));
    for(std::size_t i = 0; i < digest.size(); ++i)
        REQUIRE(std::to_integer<std::uint8_t>(digest[i]) == expected[i]);
}

TEST_CASE("crypto.psk_credentials refuses an empty keystore, an own key it does not hold and short key material at construction", "[crypto][psk_credentials]")
{
    REQUIRE_THROWS_AS(psk_credentials({}, dialer_key.key_id), std::runtime_error);
    REQUIRE_THROWS_AS(psk_credentials({responder_key}, dialer_key.key_id), std::runtime_error);
    REQUIRE_THROWS_AS(psk_credentials({key_of(0x0A, 15)}, dialer_key.key_id), std::runtime_error);
}
