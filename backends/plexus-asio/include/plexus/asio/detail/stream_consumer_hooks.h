#ifndef HPP_GUARD_PLEXUS_ASIO_DETAIL_STREAM_CONSUMER_HOOKS_H
#define HPP_GUARD_PLEXUS_ASIO_DETAIL_STREAM_CONSUMER_HOOKS_H

#include "plexus/wire/close_cause.h"

#include "plexus/io/io_error.h"

#include "plexus/detail/compat.h"

#include <span>
#include <cstddef>
#include <utility>

namespace plexus::asio::detail {

// The consumer's three callbacks. A stream channel inherits this protected and re-exports the setters, so the
// delivery verbs stay reachable only by the channel and the owners it hands this base to.
class stream_consumer_hooks
{
public:
    void on_data(plexus::detail::move_only_function<void(std::span<const std::byte>)> cb)
    {
        m_on_data_cb = std::move(cb);
    }

    void on_error(plexus::detail::move_only_function<void(io::io_error)> cb)
    {
        m_on_error_cb = std::move(cb);
    }

    void on_protocol_close(plexus::detail::move_only_function<void(wire::close_cause)> cb)
    {
        m_on_protocol_close_cb = std::move(cb);
    }

    void deliver(std::span<const std::byte> bytes)
    {
        if(m_on_data_cb)
            m_on_data_cb(bytes);
    }

    void raise(io::io_error error)
    {
        if(m_on_error_cb)
            m_on_error_cb(error);
    }

    plexus::detail::move_only_function<void(io::io_error)> take_on_error()
    {
        return std::exchange(m_on_error_cb, nullptr);
    }

    plexus::detail::move_only_function<void(wire::close_cause)> take_on_protocol_close()
    {
        return std::exchange(m_on_protocol_close_cb, nullptr);
    }

    void clear()
    {
        m_on_data_cb           = nullptr;
        m_on_error_cb          = nullptr;
        m_on_protocol_close_cb = nullptr;
    }

protected:
    plexus::detail::move_only_function<void(io::io_error)> m_on_error_cb;
    plexus::detail::move_only_function<void(wire::close_cause)> m_on_protocol_close_cb;
    plexus::detail::move_only_function<void(std::span<const std::byte>)> m_on_data_cb;

    stream_consumer_hooks()
            : m_on_error_cb()
            , m_on_protocol_close_cb()
            , m_on_data_cb()
    {
    }
};

}

#endif
