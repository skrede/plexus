#ifndef HPP_GUARD_PLEXUS_IO_SECURITY_PSK_ROLE_POLICY_H
#define HPP_GUARD_PLEXUS_IO_SECURITY_PSK_ROLE_POLICY_H

#include "plexus/io/security/attach_facts.h"
#include "plexus/io/security/attach_policy.h"
#include "plexus/io/security/cookie_secret.h"

#include <array>
#include <vector>
#include <cstddef>
#include <utility>
#include <algorithm>

namespace plexus::io::security {

// The 1-RTT request carries no proof, so the responder's leg admits a held key id and only the dialer authenticates its
// peer, by the responder's proof: the handshake authenticates one way until a third message proves the dialer.
class psk_role_policy final : public attach_policy
{
public:
    psk_role_policy(std::vector<keyed_psk> keys, hmac_fn hmac)
            : m_key_ids(key_ids_of(keys))
            , m_keystore(std::move(keys), std::move(hmac))
    {
    }

    bool decide(const attach_facts &facts) const noexcept override
    {
        if(facts.role == attach_role::initiator)
            return m_keystore.decide(facts);
        return std::ranges::find(m_key_ids, facts.key_id) != m_key_ids.end();
    }

private:
    std::vector<std::array<std::byte, k_key_id_len>> m_key_ids;
    psk_keystore_policy m_keystore;

    static std::vector<std::array<std::byte, k_key_id_len>> key_ids_of(const std::vector<keyed_psk> &keys)
    {
        std::vector<std::array<std::byte, k_key_id_len>> ids;
        ids.reserve(keys.size());
        for(const keyed_psk &k : keys)
            ids.push_back(k.key_id);
        return ids;
    }
};

}

#endif
