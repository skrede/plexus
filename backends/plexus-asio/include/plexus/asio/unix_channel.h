#ifndef HPP_GUARD_PLEXUS_ASIO_UNIX_CHANNEL_H
#define HPP_GUARD_PLEXUS_ASIO_UNIX_CHANNEL_H

#include "plexus/asio/stream_channel.h"

#include "plexus/asio/detail/plaintext_bootstrap.h"

#include "plexus/io/endpoint.h"
#include "plexus/io/congestion.h"
#include "plexus/io/byte_channel.h"
#include "plexus/io/egress_capacity.h"

#include <asio/io_context.hpp>

#include <asio/local/stream_protocol.hpp>

#include <cstddef>
#include <utility>
#include <system_error>

namespace plexus::asio {

struct unix_traits
{
    static io::endpoint format_endpoint(const ::asio::local::stream_protocol::socket &sock)
    {
        std::error_code ec;
        auto ep = sock.remote_endpoint(ec);
        if(ec)
            return {"unix", ""};
        return {"unix", ep.path()};
    }

    static void shutdown(::asio::local::stream_protocol::socket &sock, std::error_code &ec)
    {
        (void)sock.shutdown(::asio::local::stream_protocol::socket::shutdown_both, ec);
    }

    static ::asio::local::stream_protocol::socket &lowest_layer(::asio::local::stream_protocol::socket &s) noexcept
    {
        return s;
    }

    static const ::asio::local::stream_protocol::socket &lowest_layer(const ::asio::local::stream_protocol::socket &s) noexcept
    {
        return s;
    }

    // A no-op: an AF_UNIX socket has no TCP keepalive, and SO_SNDBUF/SO_RCVBUF are non-diagnostic
    // on a local socket.
    static void apply_socket_options(::asio::local::stream_protocol::socket &, const stream_socket_options &, std::error_code &) noexcept
    {
    }
};

class unix_channel : public stream_channel<::asio::local::stream_protocol::socket, unix_traits, detail::plaintext_bootstrap<::asio::local::stream_protocol::socket>>
{
    using base = stream_channel<::asio::local::stream_protocol::socket, unix_traits, detail::plaintext_bootstrap<::asio::local::stream_protocol::socket>>;

public:
    explicit unix_channel(::asio::io_context &io, stream::stream_inbound_options cfg = {}, io::congestion congestion = io::congestion::block,
                          io::egress_capacity egress = io::egress_capacity::bounded_default(), stream_socket_options opts = {},
                          std::size_t read_buffer_bytes = k_stream_read_buffer_bytes)
            : base(io, cfg, congestion, egress, opts, read_buffer_bytes)
    {
    }

    unix_channel(::asio::io_context &io, ::asio::local::stream_protocol::socket connected, stream::stream_inbound_options cfg = {}, io::congestion congestion = io::congestion::block,
                 io::egress_capacity egress = io::egress_capacity::bounded_default(), stream_socket_options opts = {}, std::size_t read_buffer_bytes = k_stream_read_buffer_bytes)
            : base(io, std::move(connected), cfg, congestion, egress, opts, read_buffer_bytes)
    {
    }
};

}

static_assert(plexus::io::byte_channel<plexus::asio::unix_channel>, "unix_channel must satisfy byte_channel — check the seven verbs");

#endif
