#include "plexus/tls/detail/dtls_identity.h"
#include "plexus/tls/detail/dtls_cookie_gate.h"

#include "plexus/tls/dtls_cookie.h"

#include <openssl/bio.h>
#include <openssl/err.h>
#include <openssl/ssl.h>

#include <memory>
#include <cstdint>
#include <utility>
#include <stdexcept>

namespace plexus::tls::detail {

namespace {

std::int32_t to_int(std::size_t v) noexcept
{
    return static_cast<std::int32_t>(v);
}

}

void ssl_deleter::operator()(ssl_st *ssl) const noexcept
{
    ::SSL_free(ssl);
}

void bio_deleter::operator()(bio_st *bio) const noexcept
{
    ::BIO_free(bio);
}

dtls_cookie_gate::dtls_cookie_gate(const tls_credential &cred, io::security::cookie_secret &cookie, std::size_t record_mtu,
                                   plexus::detail::move_only_function<void(io::io_error)> on_failed)
        : m_ssl()
        , m_ctx(cred.valid() ? share_dtls_context(cred) : shared_ssl_ctx(nullptr, nullptr))
        , m_external()
        , m_record_mtu(record_mtu)
        , m_cookie(cookie)
        , m_peer_addr()
        , m_on_failed_cb(std::move(on_failed))
{
    if(m_ctx && !build())
        throw std::runtime_error("dtls_cookie_gate: the listening SSL could not be built");
}

std::optional<dtls_admitted> dtls_cookie_gate::admit(const ::asio::ip::udp::endpoint &from, std::span<const std::byte> datagram, std::vector<std::byte> &reply)
{
    reply.clear();
    if(!m_ssl || datagram.empty())
        return std::nullopt;
    const std::unique_ptr<BIO_ADDR, decltype(&BIO_ADDR_free)> peer(::BIO_ADDR_new(), &BIO_ADDR_free);
    if(!peer)
        return std::nullopt;
    m_peer_addr = pack_peer_addr(from);
    ::SSL_set_ex_data(m_ssl.get(), dtls_peer_addr_ex_index(), m_peer_addr.data());
    (void)::BIO_write(m_external.get(), datagram.data(), to_int(datagram.size()));
    // Every SSL on the thread shares its error queue, so the queue is emptied before a listen and after a failed one.
    ::ERR_clear_error();
    const std::int32_t verdict = ::DTLSv1_listen(m_ssl.get(), peer.get());
    take_reply(reply);
    if(verdict < 0)
        discard_residue(reply);
    if(verdict <= 0)
        return std::nullopt;
    return hand_over();
}

bool dtls_cookie_gate::build()
{
    BIO *internal = nullptr;
    BIO *external = nullptr;
    if(::BIO_new_bio_pair(&internal, 0, &external, 0) != 1)
        return false;
    m_external.reset(external);
    m_ssl.reset(::SSL_new(m_ctx.get()));
    if(!m_ssl)
    {
        ::BIO_free(internal);
        m_external.reset();
        return false;
    }
    ::SSL_set_bio(m_ssl.get(), internal, internal);
    ::SSL_set_mtu(m_ssl.get(), static_cast<long>(m_record_mtu));
    ::SSL_set_ex_data(m_ssl.get(), dtls_cookie_secret_ex_index(), &m_cookie);
    ::SSL_set_accept_state(m_ssl.get());
    return true;
}

std::optional<dtls_admitted> dtls_cookie_gate::hand_over()
{
    dtls_admitted admitted{std::move(m_ssl), std::move(m_external)};
    if(build())
        return admitted;
    if(m_on_failed_cb)
        m_on_failed_cb(io::io_error::unknown);
    return std::nullopt;
}

void dtls_cookie_gate::take_reply(std::vector<std::byte> &reply)
{
    reply.resize(::BIO_ctrl_pending(m_external.get()));
    if(!reply.empty())
        (void)::BIO_read(m_external.get(), reply.data(), to_int(reply.size()));
}

// On a BIO pair, BIO_reset discards what was written into that half and not yet read from the other.
void dtls_cookie_gate::discard_residue(std::vector<std::byte> &reply)
{
    ::ERR_clear_error();
    (void)BIO_reset(m_external.get());
    (void)BIO_reset(::SSL_get_wbio(m_ssl.get()));
    reply.clear();
}

}
