// A downstream C++23 consumer may open with a crypto header, so this translation unit does.
#include "plexus/crypto/psk_credentials.h"

#include "plexus/io/security/attach_facts.h"
#include "plexus/io/security/session_keys.h"
#include "plexus/io/security/attach_policy.h"

#include "plexus/io/security_seam.h"

#include "plexus/wire/handshake.h"

#include "plexus/detail/expected.h"

#include <catch2/catch_test_macros.hpp>

#include <array>
#include <vector>
#include <cstddef>
#include <cstdint>

using plexus::crypto::psk_credentials;
using plexus::io::security_negotiation;
using plexus::io::security::attach_facts;
using plexus::io::security::attach_role;
using plexus::io::security::keyed_psk;
using plexus::io::security::session_keys;

namespace {

enum class derive_failure : std::uint8_t
{
    refused
};

using derived = plexus::detail::expected<session_keys, derive_failure>;

keyed_psk key_of(std::uint8_t seed)
{
    keyed_psk key{};
    key.key_id.fill(std::byte{seed});
    key.material.assign(32, std::byte{seed});
    return key;
}

const keyed_psk dialer_key    = key_of(0x0A);
const keyed_psk responder_key = key_of(0x0B);

std::vector<keyed_psk> keystore()
{
    return {dialer_key, responder_key};
}

security_negotiation negotiation(attach_role role, std::uint8_t cipher)
{
    security_negotiation shared{};
    shared.initiator_nonce.fill(std::byte{0x11});
    shared.responder_nonce.fill(std::byte{0x22});
    shared.transcript_digest.fill(std::byte{0x33});
    shared.chosen_cipher = cipher;
    shared.role          = role;
    shared.key_id        = role == attach_role::initiator ? responder_key.key_id : dialer_key.key_id;
    return shared;
}

derived derive_keys(const psk_credentials &credentials, const security_negotiation &shared)
{
    session_keys keys;
    if(!credentials.derive(shared, keys))
        return plexus::detail::unexpected{derive_failure::refused};
    return keys;
}

}

TEST_CASE("vocabulary crypto consumer carries keys derived in a C++20 object in expected", "[vocabulary][crypto]")
{
    const psk_credentials dialer{keystore(), dialer_key.key_id};
    const psk_credentials responder{keystore(), responder_key.key_id};

    derived on_dialer = derive_keys(dialer, negotiation(attach_role::initiator, plexus::wire::cipher_offer_bits::aes_256_gcm));
    REQUIRE(!on_dialer.has_value());
    REQUIRE(on_dialer.error() == derive_failure::refused);

    on_dialer                  = derive_keys(dialer, negotiation(attach_role::initiator, plexus::wire::cipher_offer_bits::chacha20_poly1305));
    const derived on_responder = derive_keys(responder, negotiation(attach_role::responder, plexus::wire::cipher_offer_bits::chacha20_poly1305));
    REQUIRE((on_dialer.has_value() && on_responder.has_value()));
    REQUIRE(on_dialer->send == on_responder->recv);
    REQUIRE(on_dialer->recv == on_responder->send);
}

TEST_CASE("vocabulary crypto consumer invokes and destroys an entropy seam a C++20 object built", "[vocabulary][crypto]")
{
    const psk_credentials credentials{keystore(), dialer_key.key_id};
    auto entropy = credentials.make_entropy();
    REQUIRE(entropy != nullptr);

    std::array<std::byte, 32> first{};
    std::array<std::byte, 32> second{};
    REQUIRE(entropy(first));
    REQUIRE(entropy(second));
    REQUIRE(first != second);
}

TEST_CASE("vocabulary crypto consumer proves through an hmac seam a C++20 object built", "[vocabulary][crypto]")
{
    const psk_credentials dialer{keystore(), dialer_key.key_id};
    const psk_credentials responder{keystore(), responder_key.key_id};
    const auto prover = responder.make_prover();
    REQUIRE(prover.engaged());

    attach_facts facts{};
    facts.key_id = responder_key.key_id;
    facts.initiator_id.fill(std::byte{0x01});
    facts.responder_id.fill(std::byte{0x02});
    facts.peer_nonce.fill(std::byte{0x22});
    facts.own_nonce.fill(std::byte{0x11});
    facts.role = attach_role::initiator;
    std::array<std::byte, 32> proof{};
    REQUIRE(prover.prove(facts, proof));

    facts.proof = proof;
    REQUIRE(dialer.verifier().decide(facts));
}
