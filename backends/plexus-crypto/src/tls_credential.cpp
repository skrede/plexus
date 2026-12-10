#include "plexus/tls/tls_credential.h"
#include "plexus/tls/spki_fingerprint.h"

#include "plexus/tls/detail/tls_verify.h"
#include "plexus/tls/detail/openssl_handles.h"
#include "plexus/tls/detail/tls_context_build.h"

#include <openssl/ssl.h>
#include <openssl/x509.h>

#include <string>
#include <utility>
#include <filesystem>

namespace plexus::tls {

std::optional<std::array<std::byte, 32>> spki_fingerprint(const x509_st &leaf) noexcept
{
    return detail::digest_of(const_cast<X509 *>(&leaf));
}

int tls_credential::ex_data_index() noexcept
{
    return detail::allocate_ex_data_index();
}

void tls_credential::stitch() noexcept
{
    if(m_ssl_ctx)
        SSL_CTX_set_ex_data(m_ssl_ctx.get(), ex_data_index(), this);
}

tls_credential::tls_credential(std::unique_ptr<ssl_ctx_st, void (*)(ssl_ctx_st *)> ctx, std::shared_ptr<const io::security::verify_policy> policy) noexcept
        : m_ssl_ctx(std::move(ctx))
        , m_policy(std::move(policy))
{
    stitch();
}

tls_credential::tls_credential(tls_credential &&other) noexcept
        : m_ssl_ctx(std::move(other.m_ssl_ctx))
        , m_policy(std::move(other.m_policy))
{
    stitch();
}

tls_credential &tls_credential::operator=(tls_credential &&other) noexcept
{
    if(this != &other)
    {
        m_ssl_ctx = std::move(other.m_ssl_ctx);
        m_policy  = std::move(other.m_policy);
        stitch();
    }
    return *this;
}

tls_credential::~tls_credential() = default;

tls_credential load_credential(const std::string &cert_path, const std::string &key_path, std::shared_ptr<const io::security::verify_policy> policy, tls_version min_version)
{
    if(!policy)
        detail::fail("tls: a credential requires a verify policy (no fail-open default)");
    if(!std::filesystem::exists(cert_path))
        detail::fail("tls cert: file not found: " + cert_path);
    if(!std::filesystem::exists(key_path))
        detail::fail("tls key: file not found: " + key_path);
    detail::check_key_perms(key_path);

    detail::x509_ptr cert   = detail::load_cert(cert_path);
    detail::evp_key_ptr key = detail::load_key(key_path);
    detail::ssl_ctx_ptr ctx = detail::build_ctx(cert.get(), key.get(), min_version);
    return tls_credential{std::move(ctx), std::move(policy)};
}

tls_credential load_dtls_credential(const std::string &cert_path, const std::string &key_path, std::shared_ptr<const io::security::verify_policy> policy)
{
    if(!policy)
        detail::fail("dtls: a credential requires a verify policy (no fail-open default)");
    if(!std::filesystem::exists(cert_path))
        detail::fail("dtls cert: file not found: " + cert_path);
    if(!std::filesystem::exists(key_path))
        detail::fail("dtls key: file not found: " + key_path);
    detail::check_key_perms(key_path);

    detail::x509_ptr cert   = detail::load_cert(cert_path);
    detail::evp_key_ptr key = detail::load_key(key_path);
    detail::ssl_ctx_ptr ctx = detail::build_dtls_ctx(cert.get(), key.get());
    return tls_credential{std::move(ctx), std::move(policy)};
}

}
