#ifndef HPP_GUARD_PLEXUS_TLS_DETAIL_TLS_VERIFY_H
#define HPP_GUARD_PLEXUS_TLS_DETAIL_TLS_VERIFY_H

#include <openssl/x509.h>

#include <array>
#include <cstddef>
#include <optional>

namespace plexus::tls::detail {

// The SHA-256 of the leaf's DER-encoded SubjectPublicKeyInfo, the digest spki_fingerprint returns.
std::optional<std::array<std::byte, 32>> digest_of(X509 *leaf) noexcept;

int allocate_ex_data_index() noexcept;

extern "C" int plexus_tls_verify_callback(int preverify_ok, X509_STORE_CTX *ctx);

}

#endif
