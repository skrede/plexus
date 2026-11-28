#ifndef HPP_GUARD_PLEXUS_CRYPTO_PSK_CREDENTIALS_H
#define HPP_GUARD_PLEXUS_CRYPTO_PSK_CREDENTIALS_H

#include "plexus/io/security/attach_facts.h"
#include "plexus/io/security/session_keys.h"
#include "plexus/io/security/attach_policy.h"
#include "plexus/io/security/cookie_secret.h"
#include "plexus/io/security/psk_role_policy.h"
#include "plexus/io/security/attach_credentials.h"

#include "plexus/io/security_seam.h"

#include <array>
#include <vector>
#include <cstddef>

namespace plexus::crypto {

// Each node proves under its one own key and admits any key of its keystore. The AEAD keys derive from the responder's
// key on both ends: the dialer looks up the key id the response carried, the responder uses its own.
class psk_credentials final : public io::security::attach_credentials
{
public:
    psk_credentials(std::vector<io::security::keyed_psk> keys, const std::array<std::byte, io::security::k_key_id_len> &own_key_id);

    // Neither copyable nor movable: verifier() hands out a reference the node keeps.
    psk_credentials(const psk_credentials &)            = delete;
    psk_credentials &operator=(const psk_credentials &) = delete;

    const io::security::attach_policy &verifier() const noexcept override;

    io::security::attach_prover make_prover() const override;

    io::security::rand_fn make_entropy() const override;

    io::security_seam make_transcript() const override;

    bool derive(const io::security_negotiation &negotiation, io::security::session_keys &out) const override;

private:
    std::vector<io::security::keyed_psk> m_keys;
    io::security::keyed_psk m_own_key;
    io::security::psk_role_policy m_verifier;
};

}

#endif
