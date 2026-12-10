#include "plexus/tls/detail/tls_verify.h"
#include "plexus/tls/detail/tls_context_build.h"

#include "plexus/tls/dtls_cookie.h"

#include <openssl/pem.h>
#include <openssl/ssl.h>

#include <stdexcept>
#include <filesystem>
#include <system_error>

namespace plexus::tls::detail {

namespace {

// The ALPN protocol_name_list the client offers: one length-prefixed name, the in-handshake protocol-version token.
constexpr unsigned char k_alpn_protos[] = {8, 'p', 'l', 'e', 'x', 'u', 's', '/', '1'};

}

void fail(const std::string &msg)
{
    throw std::runtime_error(msg);
}

void check_key_perms(const std::string &key_path)
{
    std::error_code ec;
    auto status = std::filesystem::status(key_path, ec);
    if(ec)
        fail("tls key: stat failed: " + key_path);
    using fp                = std::filesystem::perms;
    constexpr fp disallowed = fp::group_read | fp::group_write | fp::group_exec | fp::others_read | fp::others_write | fp::others_exec;
    if((status.permissions() & disallowed) != fp::none)
        fail("tls key: permissions too open (must be 0600 or stricter): " + key_path);
}

x509_ptr load_cert(const std::string &path)
{
    bio_ptr bio(BIO_new_file(path.c_str(), "r"), &free_bio);
    if(!bio)
        fail("tls cert: open failed: " + path);
    x509_ptr cert(PEM_read_bio_X509(bio.get(), nullptr, nullptr, nullptr), &free_x509);
    if(!cert)
        fail("tls cert: PEM parse failed: " + path);
    return cert;
}

evp_key_ptr load_key(const std::string &path)
{
    bio_ptr bio(BIO_new_file(path.c_str(), "r"), &free_bio);
    if(!bio)
        fail("tls key: open failed: " + path);
    evp_key_ptr key(PEM_read_bio_PrivateKey(bio.get(), nullptr, nullptr, nullptr), &free_evp_pkey);
    if(!key)
        fail("tls key: PEM parse failed: " + path);
    return key;
}

ssl_ctx_ptr build_ctx(X509 *cert, EVP_PKEY *key, tls_version min_version)
{
    ssl_ctx_ptr ctx(SSL_CTX_new(TLS_method()), &free_ssl_ctx);
    if(!ctx)
        fail("tls: SSL_CTX_new failed");
    const int floor = min_version == tls_version::v1_3 ? TLS1_3_VERSION : TLS1_2_VERSION;
    if(SSL_CTX_set_min_proto_version(ctx.get(), floor) != 1)
        fail("tls: SSL_CTX_set_min_proto_version failed");
    if(SSL_CTX_use_certificate(ctx.get(), cert) != 1)
        fail("tls cert: SSL_CTX_use_certificate failed");
    if(SSL_CTX_use_PrivateKey(ctx.get(), key) != 1)
        fail("tls: cert/key mismatch (SSL_CTX_use_PrivateKey failed)");
    if(SSL_CTX_check_private_key(ctx.get()) != 1)
        fail("tls: cert/key mismatch (SSL_CTX_check_private_key failed)");
    SSL_CTX_set_verify(ctx.get(), SSL_VERIFY_PEER | SSL_VERIFY_FAIL_IF_NO_PEER_CERT, &plexus_tls_verify_callback);
    return ctx;
}

ssl_ctx_ptr build_dtls_ctx(X509 *cert, EVP_PKEY *key)
{
    ssl_ctx_ptr ctx(SSL_CTX_new(DTLS_method()), &free_ssl_ctx);
    if(!ctx)
        fail("dtls: SSL_CTX_new failed");
    if(SSL_CTX_set_min_proto_version(ctx.get(), DTLS1_2_VERSION) != 1)
        fail("dtls: SSL_CTX_set_min_proto_version failed");
    if(SSL_CTX_set_max_proto_version(ctx.get(), DTLS1_2_VERSION) != 1)
        fail("dtls: SSL_CTX_set_max_proto_version failed");
    if(SSL_CTX_use_certificate(ctx.get(), cert) != 1)
        fail("dtls cert: SSL_CTX_use_certificate failed");
    if(SSL_CTX_use_PrivateKey(ctx.get(), key) != 1)
        fail("dtls: cert/key mismatch (SSL_CTX_use_PrivateKey failed)");
    if(SSL_CTX_check_private_key(ctx.get()) != 1)
        fail("dtls: cert/key mismatch (SSL_CTX_check_private_key failed)");
    SSL_CTX_set_verify(ctx.get(), SSL_VERIFY_PEER | SSL_VERIFY_FAIL_IF_NO_PEER_CERT, &plexus_tls_verify_callback);
    SSL_CTX_set_cookie_generate_cb(ctx.get(), &dtls_cookie_generate_cb);
    SSL_CTX_set_cookie_verify_cb(ctx.get(), &dtls_cookie_verify_cb);
    SSL_CTX_set_options(ctx.get(), SSL_OP_COOKIE_EXCHANGE);
    if(SSL_CTX_set_alpn_protos(ctx.get(), k_alpn_protos, sizeof(k_alpn_protos)) != 0)
        fail("dtls: SSL_CTX_set_alpn_protos failed");
    SSL_CTX_set_alpn_select_cb(ctx.get(), &plexus_alpn_select, nullptr);
    return ctx;
}

}
