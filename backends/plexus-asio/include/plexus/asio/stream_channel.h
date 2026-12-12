#ifndef HPP_GUARD_PLEXUS_ASIO_STREAM_CHANNEL_H
#define HPP_GUARD_PLEXUS_ASIO_STREAM_CHANNEL_H

#include "plexus/asio/asio_timer.h"
#include "plexus/asio/stream_socket_options.h"

#include "plexus/asio/detail/stream_egress.h"
#include "plexus/asio/detail/stream_lifecycle.h"
#include "plexus/asio/detail/stream_consumer_hooks.h"

#include "plexus/stream/stream_inbound.h"

#include "plexus/wire_bytes.h"

#include "plexus/io/endpoint.h"
#include "plexus/io/congestion.h"
#include "plexus/io/egress_capacity.h"

#include "plexus/detail/compat.h"

#include <asio/io_context.hpp>

#include <span>
#include <vector>
#include <cstddef>
#include <cstdint>
#include <utility>
#include <system_error>

namespace plexus::asio {

// A byte_channel over an asio stream (a bare socket or an ssl::stream) whose Bootstrap supplies the open path. A framing
// violation or a no-progress stall raises on_protocol_close, never on_error, so the session tells a misbehaving peer (no
// re-dial) from a dropped network (re-dial).
template<typename Stream, typename Traits, typename Bootstrap>
class stream_channel : protected detail::stream_consumer_hooks
{
public:
    using detail::stream_consumer_hooks::on_data;
    using detail::stream_consumer_hooks::on_error;
    using detail::stream_consumer_hooks::on_protocol_close;

    // Unconnected and not reading: the transport arms the open path (start_read for plaintext, the handshake for TLS).
    template<typename... BootstrapArgs>
    explicit stream_channel(::asio::io_context &io, stream::stream_inbound_options cfg, io::congestion congestion, io::egress_capacity egress, stream_socket_options socket_options,
                            std::size_t read_buffer_bytes = k_stream_read_buffer_bytes, BootstrapArgs &&...bargs);

    // Adopts a connected socket. Plaintext starts reading at once; TLS defers the read loop to its server handshake.
    template<typename Connected, typename... BootstrapArgs>
    stream_channel(::asio::io_context &io, Connected connected, stream::stream_inbound_options cfg, io::congestion congestion, io::egress_capacity egress,
                   stream_socket_options socket_options, std::size_t read_buffer_bytes = k_stream_read_buffer_bytes, BootstrapArgs &&...bargs);

    ~stream_channel();

    stream_channel(const stream_channel &)            = delete;
    stream_channel &operator=(const stream_channel &) = delete;
    stream_channel(stream_channel &&)                 = delete;
    stream_channel &operator=(stream_channel &&)      = delete;

    void send(std::span<const std::byte> bytes);

    void send(wire_bytes<> data);

    void close()
    {
        m_lifecycle.close();
    }

    io::endpoint remote_endpoint() const
    {
        return Traits::format_endpoint(m_stream);
    }

    void on_closed(plexus::detail::move_only_function<void()> cb)
    {
        m_lifecycle.on_closed(std::move(cb));
    }

    decltype(auto) socket() noexcept
    {
        return Traits::lowest_layer(m_stream);
    }

    decltype(auto) socket() const noexcept
    {
        return Traits::lowest_layer(m_stream);
    }

    void start_read();

    // Unique per object, so a reconnect at a reused heap address cannot bleed a stale band entry into the egress
    // scheduler's band map.
    std::uint64_t scheduler_key() const noexcept
    {
        return m_scheduler_key;
    }

    io::congestion congestion_mode() const noexcept
    {
        return m_egress.congestion();
    }

    std::size_t dropped_count() const noexcept
    {
        return m_egress.dropped();
    }

    std::size_t backpressured() const noexcept
    {
        return m_egress.queued_bytes();
    }

    std::size_t write_queue_capacity() const noexcept
    {
        return m_egress.capacity();
    }

    std::size_t outstanding_ops() const noexcept
    {
        return m_lifecycle.outstanding();
    }

    void enqueue_egress(std::span<const std::byte> bytes);

    void enqueue_egress_owned(wire_bytes<> bytes);

    void enqueue_egress_unit(std::span<wire_bytes<>> nodes);

    void start_read_loop();

    void mark_open() noexcept
    {
        m_lifecycle.mark_open();
    }

    Stream &stream() noexcept
    {
        return m_stream;
    }

    void fail(const std::error_code &ec)
    {
        m_lifecycle.fail(ec);
    }

    void begin_op() noexcept
    {
        m_lifecycle.begin_op();
    }

    void end_op()
    {
        m_lifecycle.end_op();
    }

protected:
    // The single read-arm latch for the channel's lifetime: serial_channel arms its own read loop with it, so the
    // socket shutdown clears the guard for both.
    bool m_reading;

    Bootstrap &bootstrap() noexcept
    {
        return m_bootstrap;
    }

    std::vector<std::byte> &read_buffer() noexcept
    {
        return m_read_buf;
    }

private:
    ::asio::io_context &m_io;
    Bootstrap m_bootstrap;
    Stream m_stream;
    stream::stream_inbound<asio_timer, ::asio::io_context &> m_inbound;
    std::vector<std::byte> m_read_buf;
    detail::stream_egress<stream_channel> m_egress;
    stream_socket_options m_socket_options;
    std::uint64_t m_scheduler_key;
    detail::stream_lifecycle<Traits, Stream, Bootstrap, detail::stream_egress<stream_channel>> m_lifecycle;

    template<typename MakeStream, typename... BootstrapArgs>
    stream_channel(MakeStream make_stream, ::asio::io_context &io, stream::stream_inbound_options cfg, io::congestion congestion, io::egress_capacity egress,
                   stream_socket_options socket_options, std::size_t read_buffer_bytes, BootstrapArgs &&...bargs);

    void bind_bootstrap();

    void post_frame(const wire::complete_frame &frame);

    void do_read();

    void apply_socket_options();
};

}

#include "plexus/asio/impl/stream_channel.h"

#endif
