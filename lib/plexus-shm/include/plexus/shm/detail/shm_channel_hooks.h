#ifndef HPP_GUARD_PLEXUS_SHM_DETAIL_SHM_CHANNEL_HOOKS_H
#define HPP_GUARD_PLEXUS_SHM_DETAIL_SHM_CHANNEL_HOOKS_H

#include "plexus/io/io_error.h"
#include "plexus/io/locality.h"

#include "plexus/io/detail/drop_event.h"

#include "plexus/wire/close_cause.h"

#include "plexus/detail/compat.h"

#include <span>
#include <cstddef>
#include <utility>

namespace plexus::shm::detail {

class shm_channel_hooks
{
public:
    void on_error(plexus::detail::move_only_function<void(io::io_error)> cb)
    {
        m_on_error_cb = std::move(cb);
    }

    void on_drop(plexus::detail::move_only_function<void(const io::detail::drop_event &)> cb)
    {
        m_on_drop_cb = std::move(cb);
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

    // The engine binds m_on_drop_cb to its posted drop_sink, so the emit reaches the fan-out POSTED.
    void refuse(io::io_error error)
    {
        if(m_on_error_cb)
            m_on_error_cb(error);
        if(m_on_drop_cb)
            m_on_drop_cb(io::detail::drop_event{.cause = io::detail::drop_cause::blocked, .transport = io::locality::local});
    }

    void clear()
    {
        m_on_data_cb           = nullptr;
        m_on_error_cb          = nullptr;
        m_on_drop_cb           = nullptr;
        m_on_protocol_close_cb = nullptr;
    }

protected:
    plexus::detail::move_only_function<void(io::io_error)> m_on_error_cb;
    plexus::detail::move_only_function<void(std::span<const std::byte>)> m_on_data_cb;
    plexus::detail::move_only_function<void(wire::close_cause)> m_on_protocol_close_cb;
    plexus::detail::move_only_function<void(const io::detail::drop_event &)> m_on_drop_cb;

    shm_channel_hooks()
            : m_on_error_cb()
            , m_on_data_cb()
            , m_on_protocol_close_cb()
            , m_on_drop_cb()
    {
    }
};

}

#endif
