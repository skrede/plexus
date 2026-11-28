#include "test_attach_policy_common.h"

#include "plexus/io/security/psk_role_policy.h"

#include <array>
#include <cstddef>
#include <stdexcept>

using namespace attach_policy_fixture;
using plexus::io::security::psk_role_policy;

TEST_CASE("io.psk_role_policy verifies the responder's proof on the dialer's leg", "[io][psk_role_policy]")
{
    const auto material = material_of(0xA0);
    psk_role_policy policy{{{key_id_of(0x01), material}}, fake_hmac()};

    auto facts       = facts_for(0x01, attach_role::initiator);
    const auto proof = proof_for(material, facts);
    facts.proof      = proof;

    REQUIRE(policy.decide(facts));
}

TEST_CASE("io.psk_role_policy refuses a wrong proof on the dialer's leg", "[io][psk_role_policy]")
{
    const auto material = material_of(0xA0);
    psk_role_policy policy{{{key_id_of(0x01), material}}, fake_hmac()};

    auto facts = facts_for(0x01, attach_role::initiator);
    auto proof = proof_for(material, facts);
    proof[0] ^= std::byte{0xff};
    facts.proof = proof;

    REQUIRE_FALSE(policy.decide(facts));

    std::array<std::byte, 32> zero_proof{};
    facts.proof = zero_proof;
    REQUIRE_FALSE(policy.decide(facts));
}

TEST_CASE("io.psk_role_policy admits a held key id on the responder's leg, whose request carries no proof", "[io][psk_role_policy]")
{
    psk_role_policy policy{{{key_id_of(0x01), material_of(0xA0)}, {key_id_of(0x02), material_of(0xB0)}}, fake_hmac()};

    REQUIRE(policy.decide(facts_for(0x01, attach_role::responder)));
    REQUIRE(policy.decide(facts_for(0x02, attach_role::responder)));
}

TEST_CASE("io.psk_role_policy refuses a key id it does not hold on the responder's leg", "[io][psk_role_policy]")
{
    psk_role_policy policy{{{key_id_of(0x01), material_of(0xA0)}}, fake_hmac()};
    psk_role_policy empty{{}, fake_hmac()};

    REQUIRE_FALSE(policy.decide(facts_for(0x09, attach_role::responder)));
    REQUIRE_FALSE(empty.decide(facts_for(0x01, attach_role::responder)));
}

TEST_CASE("io.psk_role_policy refuses short key material at construction", "[io][psk_role_policy]")
{
    const auto make_policy = [](std::size_t material_len) { return psk_role_policy{{{key_id_of(0x01), material_of(0xA0, material_len)}}, fake_hmac()}; };

    REQUIRE_THROWS_AS(make_policy(15), std::runtime_error);
    REQUIRE_NOTHROW(make_policy(16));
}
