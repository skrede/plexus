#ifndef HPP_GUARD_PLEXUS_IO_DETAIL_ATTACH_MATERIAL_H
#define HPP_GUARD_PLEXUS_IO_DETAIL_ATTACH_MATERIAL_H

#include "plexus/io/detail/attach_resolve.h"
#include "plexus/io/detail/engine_internal.h"

#include "plexus/io/security/attach_facts.h"
#include "plexus/io/security/attach_policy.h"
#include "plexus/io/security/cookie_secret.h"

#include "plexus/wire/handshake.h"

#include <array>
#include <cstddef>
#include <utility>
#include <optional>

namespace plexus::io::detail {

class attach_material
{
public:
    attach_material() noexcept
            : m_own_nonce()
            , m_key_id()
            , m_peer_proof()
    {
    }

    void set_entropy(security::rand_fn rand)
    {
        m_rand = std::move(rand);
    }

    void set_prover(security::attach_prover prover)
    {
        m_prover = std::move(prover);
    }

    bool draw_nonce() noexcept
    {
        return !m_rand || m_rand(m_own_nonce);
    }

    void refresh_key_id() noexcept
    {
        if(m_prover.engaged())
            m_key_id = m_prover.key_id();
    }

    const std::array<std::byte, wire::k_handshake_proof_len> &latch_proof(const std::array<std::byte, wire::k_handshake_proof_len> &proof) noexcept
    {
        m_peer_proof = proof;
        return m_peer_proof;
    }

    const std::array<std::byte, 16> &own_nonce() const noexcept
    {
        return m_own_nonce;
    }

    const std::array<std::byte, wire::k_handshake_key_id_len> &key_id() const noexcept
    {
        return m_key_id;
    }

    bool prover_engaged() const noexcept
    {
        return m_prover.engaged();
    }

    std::optional<std::array<std::byte, wire::k_handshake_proof_len>> response_proof(engine_internal_t, const security::attach_facts &facts) const
    {
        return detail::response_proof(m_prover, facts);
    }

private:
    security::rand_fn m_rand;
    security::attach_prover m_prover;
    std::array<std::byte, 16> m_own_nonce;
    std::array<std::byte, wire::k_handshake_key_id_len> m_key_id;
    std::array<std::byte, wire::k_handshake_proof_len> m_peer_proof;
};

}

#endif
