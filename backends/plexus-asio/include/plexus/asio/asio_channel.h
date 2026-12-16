#ifndef HPP_GUARD_PLEXUS_ASIO_ASIO_CHANNEL_H
#define HPP_GUARD_PLEXUS_ASIO_ASIO_CHANNEL_H

#include "plexus/asio/stream_channel.h"

#include "plexus/asio/detail/plaintext_bootstrap.h"

#include "plexus/io/endpoint.h"
#include "plexus/io/congestion.h"
#include "plexus/io/byte_channel.h"
#include "plexus/io/egress_capacity.h"

#include <asio/io_context.hpp>
#include <asio/socket_base.hpp>
#include <asio/basic_socket.hpp>

#include <asio/ip/tcp.hpp>

#include <string>
#include <cstddef>
#include <utility>
#include <system_error>

#if defined(__linux__) || defined(__APPLE__)
    #include <netinet/in.h>
    #include <netinet/tcp.h>
#elif defined(_WIN32)
    #include <winsock2.h>
    // mstcpip.h requires winsock2.h to have been included before it.
    #include <mstcpip.h>
#endif

namespace plexus::asio {

struct tcp_traits
{
    static io::endpoint format_endpoint(const ::asio::ip::tcp::socket &sock)
    {
        std::error_code ec;
        auto ep = sock.remote_endpoint(ec);
        if(ec)
            return {"tcp", ""};
        return {"tcp", ep.address().to_string() + ":" + std::to_string(ep.port())};
    }

    static void shutdown(::asio::ip::tcp::socket &sock, std::error_code &ec)
    {
        (void)sock.shutdown(::asio::ip::tcp::socket::shutdown_both, ec);
    }

    static ::asio::ip::tcp::socket &lowest_layer(::asio::ip::tcp::socket &s) noexcept
    {
        return s;
    }

    static const ::asio::ip::tcp::socket &lowest_layer(const ::asio::ip::tcp::socket &s) noexcept
    {
        return s;
    }

    // The socket is taken as the lowest-layer basic_socket so the TLS channel routes its TCP
    // lowest layer through this same hook (its lowest_layer_type is basic_socket<tcp>, not
    // tcp::socket). The granular keepalive intervals have no portable asio option, so they go
    // through the native handle behind a per-platform guard; every set is best-effort.
    static void apply_socket_options(::asio::basic_socket<::asio::ip::tcp> &sock, const stream_socket_options &opts, std::error_code &ec)
    {
        if(opts.so_sndbuf != 0)
            (void)sock.set_option(::asio::socket_base::send_buffer_size(static_cast<int>(opts.so_sndbuf)), ec);
        if(opts.so_rcvbuf != 0)
            (void)sock.set_option(::asio::socket_base::receive_buffer_size(static_cast<int>(opts.so_rcvbuf)), ec);
        if(!opts.keepalive)
            return;
        (void)sock.set_option(::asio::socket_base::keep_alive(true), ec);
        apply_keepalive_intervals(sock.native_handle(), opts);
    }

private:
    static void apply_keepalive_intervals(::asio::basic_socket<::asio::ip::tcp>::native_handle_type fd, const stream_socket_options &opts) noexcept
    {
#if defined(__linux__)
        set_keepalive_secs(fd, IPPROTO_TCP, TCP_KEEPIDLE, opts.keepalive_idle_secs);
        set_keepalive_secs(fd, IPPROTO_TCP, TCP_KEEPINTVL, opts.keepalive_interval_secs);
        set_keepalive_secs(fd, IPPROTO_TCP, TCP_KEEPCNT, opts.keepalive_count);
#elif defined(__APPLE__)
        set_keepalive_secs(fd, IPPROTO_TCP, TCP_KEEPALIVE, opts.keepalive_idle_secs);
        set_keepalive_secs(fd, IPPROTO_TCP, TCP_KEEPINTVL, opts.keepalive_interval_secs);
        set_keepalive_secs(fd, IPPROTO_TCP, TCP_KEEPCNT, opts.keepalive_count);
#elif defined(_WIN32)
        if(opts.keepalive_idle_secs == 0 && opts.keepalive_interval_secs == 0)
            return;
        ::tcp_keepalive vals{};
        vals.onoff             = 1;
        vals.keepalivetime     = opts.keepalive_idle_secs * 1000u;
        vals.keepaliveinterval = opts.keepalive_interval_secs * 1000u; // SIO_KEEPALIVE_VALS carries no count
        DWORD written          = 0;
        (void)::WSAIoctl(fd, SIO_KEEPALIVE_VALS, &vals, sizeof(vals), nullptr, 0, &written, nullptr, nullptr);
#else
        (void)fd;
        (void)opts;
#endif
    }

#if defined(__linux__) || defined(__APPLE__)
    static void set_keepalive_secs(::asio::basic_socket<::asio::ip::tcp>::native_handle_type fd, int level, int name, std::uint32_t secs) noexcept
    {
        if(secs == 0)
            return;
        const int value = static_cast<int>(secs);
        (void)::setsockopt(fd, level, name, &value, sizeof(value));
    }
#endif
};

class asio_channel : public stream_channel<::asio::ip::tcp::socket, tcp_traits, detail::plaintext_bootstrap<::asio::ip::tcp::socket>>
{
    using base = stream_channel<::asio::ip::tcp::socket, tcp_traits, detail::plaintext_bootstrap<::asio::ip::tcp::socket>>;

public:
    explicit asio_channel(::asio::io_context &io, stream::stream_inbound_options cfg = {}, io::congestion congestion = io::congestion::block,
                          io::egress_capacity egress = io::egress_capacity::bounded_default(), stream_socket_options opts = {},
                          std::size_t read_buffer_bytes = k_stream_read_buffer_bytes)
            : base(io, cfg, congestion, egress, opts, read_buffer_bytes)
    {
    }

    asio_channel(::asio::io_context &io, ::asio::ip::tcp::socket connected, stream::stream_inbound_options cfg = {}, io::congestion congestion = io::congestion::block,
                 io::egress_capacity egress = io::egress_capacity::bounded_default(), stream_socket_options opts = {}, std::size_t read_buffer_bytes = k_stream_read_buffer_bytes)
            : base(io, std::move(connected), cfg, congestion, egress, opts, read_buffer_bytes)
    {
    }
};

}

static_assert(plexus::io::byte_channel<plexus::asio::asio_channel>, "asio_channel must satisfy byte_channel — check the seven verbs");

#endif
