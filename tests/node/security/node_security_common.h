#ifndef HPP_GUARD_TESTS_NODE_SECURITY_NODE_SECURITY_COMMON_H
#define HPP_GUARD_TESTS_NODE_SECURITY_NODE_SECURITY_COMMON_H

#include "test_seal_channel.h"

#include "plexus/node.h"
#include "plexus/node_id.h"
#include "plexus/node_options.h"

#include "plexus/io/security_seam.h"
#include "plexus/io/reconnect_options.h"
#include "plexus/io/decorating_transport.h"

#include "plexus/io/security/session_keys.h"
#include "plexus/io/security/attach_policy.h"
#include "plexus/io/security/cookie_secret.h"
#include "plexus/io/security/psk_role_policy.h"
#include "plexus/io/security/attach_credentials.h"

#include "plexus/inproc/inproc_policy.h"
#include "plexus/inproc/inproc_channel.h"
#include "plexus/inproc/inproc_transport.h"

#include <span>
#include <array>
#include <chrono>
#include <memory>
#include <vector>
#include <cstddef>
#include <cstdint>
#include <utility>
#include <optional>
#include <algorithm>

namespace node_security_fixture {

using plexus::io::security_seam;
using plexus::io::security_negotiation;
using plexus::io::security::rand_fn;
using plexus::io::security::keyed_psk;
using plexus::io::security::attach_role;
using plexus::io::security::session_keys;
using plexus::io::security::attach_policy;
using plexus::io::security::attach_prover;
using plexus::io::security::psk_role_policy;
using plexus::io::security::attach_credentials;

using seal_channel   = test_seal_channel<plexus::inproc::inproc_channel<>>;
using seal_policy    = plexus::io::decorating_policy<plexus::inproc::inproc_policy, test_seal_channel>;
using seal_transport = plexus::io::decorating_transport<plexus::inproc::inproc_transport<>, plexus::inproc::inproc_policy, test_seal_channel>;
using seal_node      = plexus::node<seal_policy, seal_transport>;

inline plexus::node_id make_id(std::uint8_t seed)
{
    plexus::node_id id{};
    id[0] = std::byte{seed};
    return id;
}

inline keyed_psk make_key(std::uint8_t seed)
{
    keyed_psk key{};
    key.key_id[0] = std::byte{seed};
    key.material.assign(32, std::byte{seed});
    return key;
}

inline plexus::node_options make_opts()
{
    plexus::node_options opts;
    opts.reconnect   = plexus::io::reconnect_options{std::chrono::milliseconds(50), std::chrono::milliseconds(2000), std::nullopt, std::nullopt};
    opts.redial_seed = 0xC0FFEEu;
    return opts;
}

inline plexus::node_options secured_opts(const attach_credentials &creds, bool eager, const attach_policy *policy)
{
    plexus::node_options opts = make_opts();
    opts.security             = &creds;
    opts.dial_eagerly         = eager;
    opts.attach_policy        = policy;
    return opts;
}

// A keyed mixing function in which every key and message bit feeds every output byte, so a wrong key changes the MAC.
inline bool keyed_mix(std::span<const std::byte> key, std::span<const std::byte> msg, std::span<std::byte> out)
{
    if(out.size() != 32)
        return false;
    for(std::size_t i = 0; i < out.size(); ++i)
    {
        std::uint32_t acc = 0x811c9dc5u + static_cast<std::uint32_t>(i);
        for(std::size_t k = 0; k < key.size(); ++k)
            acc = (acc ^ std::to_integer<std::uint32_t>(key[k])) * 0x01000193u + static_cast<std::uint32_t>(k);
        for(std::size_t m = 0; m < msg.size(); ++m)
            acc = (acc ^ std::to_integer<std::uint32_t>(msg[m])) * 0x01000193u + static_cast<std::uint32_t>(m + i);
        out[i] = static_cast<std::byte>(acc & 0xffu);
    }
    return true;
}

inline rand_fn counter_entropy(std::uint8_t seed)
{
    auto counter = std::make_shared<std::uint8_t>(std::uint8_t{0});
    return [seed, counter](std::span<std::byte> out)
    {
        for(std::byte &b : out)
            b = static_cast<std::byte>((seed << 4) ^ (*counter)++);
        return true;
    };
}

struct credential_tally
{
    std::int32_t provers;
    std::int32_t entropies;
    std::int32_t derives;
    session_keys last_keys;
};

// Deterministic stand-ins for the crypto bundle: the role-split verifier over the keyed mix, a prover over the own key,
// and per-direction keys mixed from the responder's key, swapped by role as the real bundle swaps them.
class fake_credentials final : public attach_credentials
{
public:
    fake_credentials(std::vector<keyed_psk> keys, keyed_psk own)
            : m_keys(keys)
            , m_own(std::move(own))
            , m_verifier(std::move(keys), &keyed_mix)
            , m_tally{0, 0, 0, {}}
    {
    }

    const attach_policy &verifier() const noexcept override
    {
        return m_verifier;
    }

    attach_prover make_prover() const override
    {
        ++m_tally.provers;
        return attach_prover{m_own, &keyed_mix};
    }

    rand_fn make_entropy() const override
    {
        ++m_tally.entropies;
        return counter_entropy(static_cast<std::uint8_t>(std::to_integer<std::int32_t>(m_own.key_id[0]) + m_tally.entropies));
    }

    security_seam make_transcript() const override
    {
        security_seam seam;
        seam.transcript = [](std::span<const std::byte> in, std::span<std::byte, 32> out) { return keyed_mix({}, in, out); };
        return seam;
    }

    bool derive(const security_negotiation &negotiation, session_keys &out) const override
    {
        ++m_tally.derives;
        const bool initiator = negotiation.role == attach_role::initiator;
        const auto held      = std::ranges::find(m_keys, negotiation.key_id, &keyed_psk::key_id);
        if(initiator && held == m_keys.end())
            return false;
        const keyed_psk &key = initiator ? *held : m_own;
        std::array<std::byte, 32> forward{};
        std::array<std::byte, 32> backward{};
        mix_direction(key, negotiation, std::byte{1}, forward);
        mix_direction(key, negotiation, std::byte{2}, backward);
        out               = session_keys{.cipher = negotiation.chosen_cipher, .send = initiator ? forward : backward, .recv = initiator ? backward : forward};
        m_tally.last_keys = out;
        return true;
    }

    const credential_tally &tally() const noexcept
    {
        return m_tally;
    }

private:
    std::vector<keyed_psk> m_keys;
    keyed_psk m_own;
    psk_role_policy m_verifier;
    mutable credential_tally m_tally;

    static void mix_direction(const keyed_psk &key, const security_negotiation &negotiation, std::byte direction, std::span<std::byte> out)
    {
        std::array<std::byte, 16 + 16 + 32 + 1> input{};
        std::ranges::copy(negotiation.initiator_nonce, input.begin());
        std::ranges::copy(negotiation.responder_nonce, input.begin() + 16);
        std::ranges::copy(negotiation.transcript_digest, input.begin() + 32);
        input.back() = direction;
        keyed_mix(key.material, input, out);
    }
};

}

#endif
