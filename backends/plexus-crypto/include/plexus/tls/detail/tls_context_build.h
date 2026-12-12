#ifndef HPP_GUARD_PLEXUS_TLS_DETAIL_TLS_CONTEXT_BUILD_H
#define HPP_GUARD_PLEXUS_TLS_DETAIL_TLS_CONTEXT_BUILD_H

#include "plexus/tls/detail/openssl_handles.h"

#include "plexus/tls/tls_credential.h"

#include <string>

namespace plexus::tls::detail {

[[noreturn]] void fail(const std::string &msg);

// Refuses a key file looser than 0600, an information-disclosure boundary. On Windows the group and other bits do not
// surface, so the check passes there.
void check_key_perms(const std::string &key_path);

x509_ptr load_cert(const std::string &path);
evp_key_ptr load_key(const std::string &path);

ssl_ctx_ptr build_ctx(X509 *cert, EVP_PKEY *key, tls_version min_version);
ssl_ctx_ptr build_dtls_ctx(X509 *cert, EVP_PKEY *key);

}

#endif
