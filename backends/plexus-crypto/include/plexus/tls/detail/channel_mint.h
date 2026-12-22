#ifndef HPP_GUARD_PLEXUS_TLS_DETAIL_CHANNEL_MINT_H
#define HPP_GUARD_PLEXUS_TLS_DETAIL_CHANNEL_MINT_H

#include "plexus/tls/tls_channel.h"
#include "plexus/tls/tls_credential.h"

#include "plexus/stream/stream_inbound.h"

#include "plexus/io/congestion.h"
#include "plexus/io/egress_capacity.h"

#include "plexus/io/detail/transport_congestion.h"

#include <asio/io_context.hpp>

#include <asio/ip/tcp.hpp>

#include <memory>
#include <utility>
#include <system_error>

namespace plexus::tls::detail {

// The settings every channel a TLS transport or listener makes is built with, and the Nagle choice for its socket.
class channel_mint
{
public:
    channel_mint(::asio::io_context &io, const tls_credential &cred, stream::stream_inbound_options cfg, bool no_delay, io::congestion congestion, io::egress_capacity egress,
                 plexus::asio::stream_socket_options socket_options)
            : m_io(io)
            , m_cred(cred)
            , m_cfg(cfg)
            , m_no_delay(no_delay)
            , m_congestion(io::detail::checked_transport_congestion(congestion))
            , m_egress_capacity(egress)
            , m_socket_options(socket_options)
    {
    }

    channel_mint(const channel_mint &)            = delete;
    channel_mint &operator=(const channel_mint &) = delete;

    std::unique_ptr<tls_channel> dialing() const
    {
        return std::make_unique<tls_channel>(m_io, m_cred, m_cfg, m_congestion, m_egress_capacity, m_socket_options);
    }

    std::unique_ptr<tls_channel> accepted(::asio::ip::tcp::socket peer) const
    {
        apply_no_delay(peer);
        return std::make_unique<tls_channel>(m_io, std::move(peer), m_cred, m_cfg, m_congestion, m_egress_capacity, m_socket_options);
    }

    template<typename Socket>
    void apply_no_delay(Socket &socket) const
    {
        if(!m_no_delay)
            return;
        std::error_code ec;
        (void)socket.set_option(::asio::ip::tcp::no_delay(true), ec);
    }

private:
    ::asio::io_context &m_io;
    const tls_credential &m_cred;
    stream::stream_inbound_options m_cfg;
    bool m_no_delay;
    io::congestion m_congestion;
    io::egress_capacity m_egress_capacity;
    plexus::asio::stream_socket_options m_socket_options;
};

}

#endif
