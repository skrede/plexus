#ifndef HPP_GUARD_PLEXUS_TLS_DETAIL_OPENSSL_HANDLES_H
#define HPP_GUARD_PLEXUS_TLS_DETAIL_OPENSSL_HANDLES_H

#include <openssl/bio.h>
#include <openssl/evp.h>
#include <openssl/ssl.h>
#include <openssl/x509.h>

#include <memory>

namespace plexus::tls::detail {

using bio_ptr      = std::unique_ptr<BIO, void (*)(BIO *)>;
using x509_ptr     = std::unique_ptr<X509, void (*)(X509 *)>;
using evp_key_ptr  = std::unique_ptr<EVP_PKEY, void (*)(EVP_PKEY *)>;
using x509_pub_ptr = std::unique_ptr<X509_PUBKEY, void (*)(X509_PUBKEY *)>;
using ssl_ctx_ptr  = std::unique_ptr<ssl_ctx_st, void (*)(ssl_ctx_st *)>;

inline void free_bio(BIO *b)
{
    if(b)
        BIO_free(b);
}

inline void free_x509(X509 *x)
{
    if(x)
        X509_free(x);
}

inline void free_evp_pkey(EVP_PKEY *k)
{
    if(k)
        EVP_PKEY_free(k);
}

inline void free_x509_pubkey(X509_PUBKEY *p)
{
    if(p)
        X509_PUBKEY_free(p);
}

inline void free_ssl_ctx(ssl_ctx_st *c)
{
    if(c)
        SSL_CTX_free(c);
}

}

#endif
