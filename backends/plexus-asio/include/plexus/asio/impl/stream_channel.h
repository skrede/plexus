#ifndef HPP_GUARD_PLEXUS_ASIO_IMPL_STREAM_CHANNEL_H
#define HPP_GUARD_PLEXUS_ASIO_IMPL_STREAM_CHANNEL_H

#include "plexus/wire/frame.h"

#include "plexus/wire_bytes.h"

#include "plexus/io/detail/scheduler_key.h"
#include "plexus/io/detail/transport_congestion.h"

#include <asio/post.hpp>
#include <asio/buffer.hpp>

#include <span>
#include <cstddef>
#include <utility>
#include <system_error>

namespace plexus::asio {

template<typename Stream, typename Traits, typename Bootstrap>
template<typename... BootstrapArgs>
stream_channel<Stream, Traits, Bootstrap>::stream_channel(::asio::io_context &io, stream::stream_inbound_options cfg, io::congestion congestion, io::egress_capacity egress,
                                                          stream_socket_options socket_options, std::size_t read_buffer_bytes, BootstrapArgs &&...bargs)
        : stream_channel([&io](Bootstrap &b) { return b.make_stream(io); }, io, cfg, congestion, egress, socket_options, read_buffer_bytes, std::forward<BootstrapArgs>(bargs)...)
{
}

template<typename Stream, typename Traits, typename Bootstrap>
template<typename Connected, typename... BootstrapArgs>
stream_channel<Stream, Traits, Bootstrap>::stream_channel(::asio::io_context &io, Connected connected, stream::stream_inbound_options cfg, io::congestion congestion,
                                                          io::egress_capacity egress, stream_socket_options socket_options, std::size_t read_buffer_bytes, BootstrapArgs &&...bargs)
        : stream_channel([&io, &connected](Bootstrap &b) { return b.make_stream(io, std::move(connected)); }, io, cfg, congestion, egress, socket_options, read_buffer_bytes,
                         std::forward<BootstrapArgs>(bargs)...)
{
    m_bootstrap.arm_on_accept(*this);
    apply_socket_options();
}

template<typename Stream, typename Traits, typename Bootstrap>
template<typename MakeStream, typename... BootstrapArgs>
stream_channel<Stream, Traits, Bootstrap>::stream_channel(MakeStream make_stream, ::asio::io_context &io, stream::stream_inbound_options cfg, io::congestion congestion,
                                                          io::egress_capacity egress, stream_socket_options socket_options, std::size_t read_buffer_bytes, BootstrapArgs &&...bargs)
        : m_reading(false)
        , m_io(io)
        , m_bootstrap(std::forward<BootstrapArgs>(bargs)...)
        , m_stream(make_stream(m_bootstrap))
        , m_inbound(io, cfg)
        , m_read_buf(stream_read_buffer_size(read_buffer_bytes))
        , m_egress(*this, *this, io::detail::checked_transport_congestion(congestion), egress.bytes)
        , m_socket_options(socket_options)
        , m_scheduler_key(io::detail::next_scheduler_key())
        , m_lifecycle(io, m_stream, m_inbound, m_bootstrap, m_egress, *this, m_reading)
{
    bind_bootstrap();
    m_inbound.on_frame([this](const wire::complete_frame &frame) { post_frame(frame); });
}

template<typename Stream, typename Traits, typename Bootstrap>
stream_channel<Stream, Traits, Bootstrap>::~stream_channel()
{
    m_lifecycle.teardown();
}

template<typename Stream, typename Traits, typename Bootstrap>
void stream_channel<Stream, Traits, Bootstrap>::send(std::span<const std::byte> bytes)
{
    if(!m_lifecycle.is_open())
        return;
    m_bootstrap.submit(*this, bytes);
}

// The owner rides the async write, so the plaintext egress writes its view without a copy.
template<typename Stream, typename Traits, typename Bootstrap>
void stream_channel<Stream, Traits, Bootstrap>::send(wire_bytes<> data)
{
    if(!m_lifecycle.is_open())
        return;
    m_bootstrap.submit(*this, std::move(data));
}

// Idempotent: a later call re-opens and re-applies the socket options but never issues a second async_read_some into
// the shared buffer, since two concurrent reads into one buffer race and lose frames.
template<typename Stream, typename Traits, typename Bootstrap>
void stream_channel<Stream, Traits, Bootstrap>::start_read()
{
    if(m_lifecycle.closing())
        return;
    m_lifecycle.open();
    apply_socket_options();
    if(m_reading)
        return;
    m_reading = true;
    do_read();
}

template<typename Stream, typename Traits, typename Bootstrap>
void stream_channel<Stream, Traits, Bootstrap>::enqueue_egress(std::span<const std::byte> bytes)
{
    m_egress.enqueue(bytes);
}

template<typename Stream, typename Traits, typename Bootstrap>
void stream_channel<Stream, Traits, Bootstrap>::enqueue_egress_owned(wire_bytes<> bytes)
{
    m_egress.enqueue(std::move(bytes));
}

template<typename Stream, typename Traits, typename Bootstrap>
void stream_channel<Stream, Traits, Bootstrap>::enqueue_egress_unit(std::span<wire_bytes<>> nodes)
{
    m_egress.enqueue_unit(nodes);
}

template<typename Stream, typename Traits, typename Bootstrap>
void stream_channel<Stream, Traits, Bootstrap>::start_read_loop()
{
    if(m_reading || m_lifecycle.closing())
        return;
    m_reading = true;
    do_read();
}

template<typename Stream, typename Traits, typename Bootstrap>
void stream_channel<Stream, Traits, Bootstrap>::bind_bootstrap()
{
    if constexpr(requires(Bootstrap &b) { b.bind_drain([](std::span<const std::byte>) {}); })
        m_bootstrap.bind_drain([&egress = m_egress](std::span<const std::byte> b) { egress.enqueue(b); });
}

template<typename Stream, typename Traits, typename Bootstrap>
void stream_channel<Stream, Traits, Bootstrap>::post_frame(const wire::complete_frame &frame)
{
    if(m_lifecycle.closing())
        return;
    m_lifecycle.begin_op();
    ::asio::post(m_io,
                 [this, owned = wire_bytes<>{frame.payload}]
                 {
                     m_lifecycle.end_op();
                     deliver(owned);
                 });
}

template<typename Stream, typename Traits, typename Bootstrap>
void stream_channel<Stream, Traits, Bootstrap>::do_read()
{
    m_lifecycle.begin_op();
    m_stream.async_read_some(::asio::buffer(m_read_buf),
                             [this](std::error_code ec, std::size_t n)
                             {
                                 m_lifecycle.end_op();
                                 if(ec)
                                     return m_lifecycle.fail(ec);
                                 if(!m_lifecycle.is_open())
                                     return;
                                 m_inbound.feed(std::span<const std::byte>{m_read_buf.data(), n});
                                 // A protocol close raised by the feed closes the channel.
                                 if(m_lifecycle.is_open())
                                     do_read();
                             });
}

// Guarded on an open socket so a not-yet-open TLS accept defers to its own start_read; best-effort, since a clamped or
// rejected size keeps the socket usable.
template<typename Stream, typename Traits, typename Bootstrap>
void stream_channel<Stream, Traits, Bootstrap>::apply_socket_options()
{
    if(!socket().is_open())
        return;
    std::error_code ec;
    Traits::apply_socket_options(socket(), m_socket_options, ec);
}

}

#endif
