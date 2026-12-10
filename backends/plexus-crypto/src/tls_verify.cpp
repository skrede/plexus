#include "plexus/tls/detail/tls_verify.h"
#include "plexus/tls/detail/openssl_handles.h"

#include "plexus/tls/dtls_cookie.h"
#include "plexus/tls/tls_credential.h"

#include "plexus/io/security/cert_facts.h"

#include <openssl/evp.h>
#include <openssl/ssl.h>
#include <openssl/x509.h>
#include <openssl/crypto.h>
#include <openssl/x509v3.h>

#include <ctime>
#include <mutex>
#include <chrono>
#include <string>
#include <vector>

namespace plexus::tls::detail {

std::optional<std::array<std::byte, 32>> digest_of(X509 *leaf) noexcept
{
    evp_key_ptr pubkey(X509_get_pubkey(leaf), &free_evp_pkey);
    if(!pubkey)
        return std::nullopt;

    X509_PUBKEY *raw = nullptr;
    if(X509_PUBKEY_set(&raw, pubkey.get()) != 1 || !raw)
        return std::nullopt;
    x509_pub_ptr pub(raw, &free_x509_pubkey);

    unsigned char *der = nullptr;
    const int der_len  = i2d_X509_PUBKEY(pub.get(), &der);
    if(der_len <= 0 || !der)
        return std::nullopt;

    std::array<std::byte, 32> out{};
    unsigned int dlen = 0;
    const int ok      = EVP_Digest(der, static_cast<std::size_t>(der_len), reinterpret_cast<unsigned char *>(out.data()), &dlen, EVP_sha256(), nullptr);
    OPENSSL_cleanse(der, static_cast<std::size_t>(der_len));
    OPENSSL_free(der);
    if(ok != 1 || dlen != out.size())
        return std::nullopt;
    return out;
}

namespace {

std::string subject_of(X509 *leaf)
{
    X509_NAME *name = X509_get_subject_name(leaf);
    if(!name)
        return {};
    char cn[256];
    const int n = X509_NAME_get_text_by_NID(name, NID_commonName, cn, sizeof(cn));
    if(n > 0)
        return std::string(cn, static_cast<std::size_t>(n));
    char *line      = X509_NAME_oneline(name, nullptr, 0);
    std::string out = line ? line : "";
    OPENSSL_free(line);
    return out;
}

std::vector<std::string> san_of(X509 *leaf)
{
    std::vector<std::string> out;
    auto *names = static_cast<GENERAL_NAMES *>(X509_get_ext_d2i(leaf, NID_subject_alt_name, nullptr, nullptr));
    if(!names)
        return out;
    const int count = sk_GENERAL_NAME_num(names);
    for(int i = 0; i < count; ++i)
    {
        const GENERAL_NAME *gn = sk_GENERAL_NAME_value(names, i);
        if(!gn)
            continue;
        if(gn->type == GEN_DNS || gn->type == GEN_URI)
        {
            const unsigned char *data = ASN1_STRING_get0_data(gn->d.ia5);
            const int len             = ASN1_STRING_length(gn->d.ia5);
            if(data && len > 0)
                out.emplace_back(reinterpret_cast<const char *>(data), static_cast<std::size_t>(len));
        }
    }
    GENERAL_NAMES_free(names);
    return out;
}

// A parse failure yields the epoch, which a policy reasoning about validity reads as outside it: fail-closed.
std::chrono::system_clock::time_point time_of(const ASN1_TIME *t)
{
    if(!t)
        return {};
    std::tm tm{};
    if(ASN1_TIME_to_tm(t, &tm) != 1)
        return {};
    const std::chrono::sys_days date = std::chrono::year{tm.tm_year + 1900} / (tm.tm_mon + 1) / tm.tm_mday;
    return date + std::chrono::hours{tm.tm_hour} + std::chrono::minutes{tm.tm_min} + std::chrono::seconds{tm.tm_sec};
}

bool extract_cert_facts(X509 *peer, int depth, bool preverify_ok, io::security::cert_facts &facts) noexcept
{
    const auto digest = digest_of(peer);
    if(!digest)
        return false;
    facts.spki_sha256  = *digest;
    facts.subject      = subject_of(peer);
    facts.san          = san_of(peer);
    facts.not_before   = time_of(X509_get0_notBefore(peer));
    facts.not_after    = time_of(X509_get0_notAfter(peer));
    facts.chain_depth  = depth;
    facts.preverify_ok = preverify_ok;
    return true;
}

int reject(X509_STORE_CTX *ctx) noexcept
{
    X509_STORE_CTX_set_error(ctx, X509_V_ERR_APPLICATION_VERIFICATION);
    return 0;
}

const io::security::verify_policy *policy_of(const SSL &ssl) noexcept
{
    SSL_CTX *sslctx = SSL_get_SSL_CTX(&ssl);
    if(!sslctx)
        return nullptr;
    const auto *cred = static_cast<const tls_credential *>(SSL_CTX_get_ex_data(sslctx, tls_credential::ex_data_index()));
    return cred ? cred->policy().get() : nullptr;
}

int leaf_verdict(X509_STORE_CTX *ctx, const SSL &ssl, const io::security::verify_policy &policy, int preverify_ok)
{
    X509 *peer = X509_STORE_CTX_get_current_cert(ctx);
    if(!peer)
        return reject(ctx);

    io::security::cert_facts facts;
    if(!extract_cert_facts(peer, 0, preverify_ok != 0, facts))
        return reject(ctx);
    if(!policy.decide(facts))
    {
        X509_STORE_CTX_set_error(ctx, X509_V_ERR_CERT_REJECTED);
        return 0;
    }
    // A DTLS channel publishes its peer-facts slot before the handshake, so its completion edge derives the peer
    // identity from this one extraction, with no second SPKI digest; a TLS channel publishes none.
    if(auto *slot = static_cast<io::security::cert_facts *>(SSL_get_ex_data(&ssl, dtls_peer_facts_ex_index())))
        *slot = facts;
    // The policy's accept is the verdict: clear any error OpenSSL set ahead of this callback (a self-signed pinned leaf
    // leaves X509_V_ERR_DEPTH_ZERO_SELF_SIGNED_CERT) so SSL_get_verify_result, which the DTLS completion edge checks, reflects it.
    X509_STORE_CTX_set_error(ctx, X509_V_OK);
    return 1;
}

}

// The slot holds a non-owning pointer to the credential, which owns the SSL_CTX, so it registers no free function.
int allocate_ex_data_index() noexcept
{
    static std::once_flag once;
    static int index = -1;
    std::call_once(once, [] { index = SSL_CTX_get_ex_new_index(0, nullptr, nullptr, nullptr, nullptr); });
    return index;
}

extern "C" int plexus_tls_verify_callback(int preverify_ok, X509_STORE_CTX *ctx)
{
    auto *ssl                                 = static_cast<SSL *>(X509_STORE_CTX_get_ex_data(ctx, SSL_get_ex_data_X509_STORE_CTX_idx()));
    const io::security::verify_policy *policy = ssl ? policy_of(*ssl) : nullptr;
    if(!policy)
        return reject(ctx);

    // RFC 7671 section 5.1 (DANE-EE): a leaf-anchored policy, such as an SPKI pin, authenticates the leaf key alone,
    // so chain errors above the leaf are ignored and depth 0 decides; under a chain-anchored policy they stand.
    if(X509_STORE_CTX_get_error_depth(ctx) != 0)
    {
        if(policy->anchor() == io::security::trust_anchor::chain)
            return preverify_ok;
        X509_STORE_CTX_set_error(ctx, X509_V_OK);
        return 1;
    }
    return leaf_verdict(ctx, *ssl, *policy, preverify_ok);
}

}
