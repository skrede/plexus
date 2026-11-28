#include "plexus/crypto/key_schedule.h"
#include "plexus/crypto/psk_credentials.h"

#include "plexus/wire/handshake.h"

#include "plexus/detail/fail_closed.h"

#include <openssl/evp.h>
#include <openssl/hmac.h>
#include <openssl/rand.h>

#include <span>
#include <array>
#include <vector>
#include <cstddef>
#include <utility>

namespace plexus::crypto {

namespace {

using key_id = std::array<std::byte, io::security::k_key_id_len>;

const unsigned char *as_uc(const std::byte *p) noexcept
{
    return reinterpret_cast<const unsigned char *>(p);
}

unsigned char *as_uc_mut(std::byte *p) noexcept
{
    return reinterpret_cast<unsigned char *>(p);
}

// One-shot HMAC() writes the full 32-byte digest before reporting its length, so the output size is checked first.
io::security::hmac_fn make_hmac()
{
    return [](std::span<const std::byte> key, std::span<const std::byte> msg, std::span<std::byte> out)
    {
        if(out.size() != 32)
            return false;
        unsigned int n = 0;
        return HMAC(EVP_sha256(), key.data(), static_cast<int>(key.size()), as_uc(msg.data()), msg.size(), as_uc_mut(out.data()), &n) != nullptr && n == 32;
    };
}

bool sha256_transcript(std::span<const std::byte> transcript, std::span<std::byte, 32> out)
{
    unsigned int n = 0;
    return EVP_Digest(transcript.data(), transcript.size(), as_uc_mut(out.data()), &n, EVP_sha256(), nullptr) == 1 && n == 32;
}

const io::security::keyed_psk *find_key(const std::vector<io::security::keyed_psk> &keys, const key_id &id) noexcept
{
    for(const io::security::keyed_psk &k : keys)
        if(k.key_id == id)
            return &k;
    return nullptr;
}

io::security::keyed_psk own_key_of(const std::vector<io::security::keyed_psk> &keys, const key_id &own_key_id)
{
    if(keys.empty())
        plexus::detail::fail_closed("psk_credentials: empty keystore");
    const io::security::keyed_psk *own = find_key(keys, own_key_id);
    if(own == nullptr)
        plexus::detail::fail_closed("psk_credentials: own key id not in the keystore");
    return *own;
}

}

psk_credentials::psk_credentials(std::vector<io::security::keyed_psk> keys, const key_id &own_key_id)
        : m_keys(std::move(keys))
        , m_own_key(own_key_of(m_keys, own_key_id))
        , m_verifier(m_keys, make_hmac())
{
}

const io::security::attach_policy &psk_credentials::verifier() const noexcept
{
    return m_verifier;
}

io::security::attach_prover psk_credentials::make_prover() const
{
    return io::security::attach_prover{m_own_key, make_hmac()};
}

io::security::rand_fn psk_credentials::make_entropy() const
{
    return [](std::span<std::byte> out) { return RAND_bytes(as_uc_mut(out.data()), static_cast<int>(out.size())) == 1; };
}

io::security_seam psk_credentials::make_transcript() const
{
    return io::security_seam{.transcript = sha256_transcript};
}

bool psk_credentials::derive(const io::security_negotiation &negotiation, io::security::session_keys &out) const
{
    if(negotiation.chosen_cipher != wire::cipher_offer_bits::chacha20_poly1305)
        return false;
    const bool initiator               = negotiation.role == io::security::attach_role::initiator;
    const io::security::keyed_psk *key = initiator ? find_key(m_keys, negotiation.key_id) : &m_own_key;
    if(key == nullptr)
        return false;

    derived_keys keys;
    if(!derive_keys(key->material, negotiation.initiator_nonce, negotiation.responder_nonce, negotiation.transcript_digest, keys))
        return false;
    // derive_keys hands both ends the same pair, named from the initiator's side, so the responder swaps it.
    out.cipher = negotiation.chosen_cipher;
    out.send   = initiator ? keys.k_send : keys.k_recv;
    out.recv   = initiator ? keys.k_recv : keys.k_send;
    return true;
}

}
