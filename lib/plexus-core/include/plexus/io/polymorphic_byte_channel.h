#ifndef HPP_GUARD_PLEXUS_IO_POLYMORPHIC_BYTE_CHANNEL_H
#define HPP_GUARD_PLEXUS_IO_POLYMORPHIC_BYTE_CHANNEL_H

#include "plexus/io/endpoint.h"
#include "plexus/io/io_error.h"
#include "plexus/io/byte_channel.h"
#include "plexus/io/channel_adapter.h"

#include "plexus/io/detail/drop_event.h"

#include "plexus/wire/close_cause.h"

#include "plexus/detail/compat.h"

#include <span>
#include <memory>
#include <cstddef>
#include <cstdint>
#include <utility>

namespace plexus::io {

class polymorphic_byte_channel
{
public:
    explicit polymorphic_byte_channel(std::unique_ptr<concrete_channel_base> impl)
            : m_impl(std::move(impl))
    {
    }

    polymorphic_byte_channel(const polymorphic_byte_channel &)            = delete;
    polymorphic_byte_channel &operator=(const polymorphic_byte_channel &) = delete;
    polymorphic_byte_channel(polymorphic_byte_channel &&)                 = default;
    polymorphic_byte_channel &operator=(polymorphic_byte_channel &&)      = default;

    void send(std::span<const std::byte> bytes)
    {
        m_impl->send(bytes);
    }

    void close()
    {
        m_impl->close();
    }

    endpoint remote_endpoint() const
    {
        return m_impl->remote_endpoint();
    }

    void on_data(plexus::detail::move_only_function<void(std::span<const std::byte>)> cb)
    {
        m_impl->on_data(std::move(cb));
    }

    void on_closed(plexus::detail::move_only_function<void()> cb)
    {
        m_impl->on_closed(std::move(cb));
    }

    void on_error(plexus::detail::move_only_function<void(io_error)> cb)
    {
        m_impl->on_error(std::move(cb));
    }

    void on_protocol_close(plexus::detail::move_only_function<void(wire::close_cause)> cb)
    {
        m_impl->on_protocol_close(std::move(cb));
    }

    std::size_t backpressured() const
    {
        return m_impl->backpressured();
    }

    std::uint64_t scheduler_key() const
    {
        return m_impl->scheduler_key();
    }

    std::size_t max_frame_bytes() const
    {
        return m_impl->max_frame_bytes();
    }

    void on_drop(plexus::detail::move_only_function<void(const detail::drop_event &)> cb)
    {
        m_impl->on_drop(std::move(cb));
    }

private:
    std::unique_ptr<concrete_channel_base> m_impl;
};

}

static_assert(plexus::io::byte_channel<plexus::io::polymorphic_byte_channel>, "polymorphic_byte_channel must satisfy byte_channel — check the seven erased verbs");

#endif
