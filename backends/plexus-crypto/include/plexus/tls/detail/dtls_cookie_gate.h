#ifndef HPP_GUARD_PLEXUS_TLS_DETAIL_DTLS_COOKIE_GATE_H
#define HPP_GUARD_PLEXUS_TLS_DETAIL_DTLS_COOKIE_GATE_H

#include "plexus/tls/detail/dtls_context.h"

#include "plexus/tls/tls_credential.h"

#include "plexus/io/io_error.h"

#include "plexus/io/security/cookie_secret.h"

#include "plexus/detail/compat.h"

#include <asio/ip/udp.hpp>

#include <span>
#include <memory>
#include <vector>
#include <cstddef>
#include <optional>

struct ssl_st;
struct bio_st;

namespace plexus::tls::detail {

struct ssl_deleter
{
    void operator()(ssl_st *ssl) const noexcept;
};

struct bio_deleter
{
    void operator()(bio_st *bio) const noexcept;
};

using ssl_handle = std::unique_ptr<ssl_st, ssl_deleter>;
using bio_handle = std::unique_ptr<bio_st, bio_deleter>;

// A server SSL and the external half of its BIO pair, freed together unless a channel adopts them.
struct dtls_admitted
{
    ssl_handle ssl;
    bio_handle external;
};

// RFC 6347 section 4.2.1: one listening SSL answers every never-seen source through DTLSv1_listen(3), so nothing is
// kept for a source before it echoes a valid cookie; DTLSv1_listen admits only a ClientHello that fits one datagram.
class dtls_cookie_gate
{
public:
    // An empty credential leaves the gate with no listening SSL, so it admits nothing, as a transport needs whose DTLS
    // member is never used.
    dtls_cookie_gate(const tls_credential &cred, io::security::cookie_secret &cookie, std::size_t record_mtu, plexus::detail::move_only_function<void(io::io_error)> on_failed);

    dtls_cookie_gate(const dtls_cookie_gate &)            = delete;
    dtls_cookie_gate &operator=(const dtls_cookie_gate &) = delete;

    // A failed rebuild after an admission closes the gate: that admission and every later one are refused, and
    // on_failed fires once.
    std::optional<dtls_admitted> admit(const ::asio::ip::udp::endpoint &from, std::span<const std::byte> datagram, std::vector<std::byte> &reply);

private:
    ssl_handle m_ssl;
    shared_ssl_ctx m_ctx;
    bio_handle m_external;
    std::size_t m_record_mtu;
    io::security::cookie_secret &m_cookie;
    std::vector<unsigned char> m_peer_addr;
    plexus::detail::move_only_function<void(io::io_error)> m_on_failed_cb;

    bool build();
    std::optional<dtls_admitted> hand_over();
    void take_reply(std::vector<std::byte> &reply);
    void discard_residue(std::vector<std::byte> &reply);
};

}

#endif
