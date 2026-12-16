#ifndef HPP_GUARD_PLEXUS_IO_DETAIL_CONTROL_CONSUMERS_H
#define HPP_GUARD_PLEXUS_IO_DETAIL_CONTROL_CONSUMERS_H

#include "plexus/detail/compat.h"

#include "plexus/log/logger.h"

#include "plexus/wire/frame.h"

#include <span>
#include <cstddef>
#include <utility>
#include <string_view>

namespace plexus::io::detail {

class control_consumers
{
public:
    using consumer           = plexus::detail::move_only_function<void(std::span<const std::byte>)>;
    using companion_consumer = plexus::detail::move_only_function<void(wire::msg_type, std::span<const std::byte>)>;

    explicit control_consumers(log::logger &logger) noexcept
            : m_logger(logger)
            , m_declare_cb()
            , m_forwarded_cb()
            , m_subscribe_cb()
            , m_peer_report_cb()
            , m_unsubscribe_cb()
            , m_fetch_latched_cb()
            , m_subscribe_response_cb()
            , m_companion_cb()
    {
    }

    control_consumers(const control_consumers &)            = delete;
    control_consumers &operator=(const control_consumers &) = delete;

    void on_subscribe(consumer c)
    {
        m_subscribe_cb = std::move(c);
    }

    void on_fetch_latched(consumer c)
    {
        m_fetch_latched_cb = std::move(c);
    }

    void on_unsubscribe(consumer c)
    {
        m_unsubscribe_cb = std::move(c);
    }

    void on_subscribe_response(consumer c)
    {
        m_subscribe_response_cb = std::move(c);
    }

    void on_declare(consumer c)
    {
        m_declare_cb = std::move(c);
    }

    void on_peer_report(consumer c)
    {
        m_peer_report_cb = std::move(c);
    }

    void on_forwarded(consumer c)
    {
        m_forwarded_cb = std::move(c);
    }

    // Every companion verb reaches one consumer, which tells them apart by type.
    void on_companion(companion_consumer c)
    {
        m_companion_cb = std::move(c);
    }

    // Reached through the router's dispatch default, so an unknown type is dropped here.
    void dispatch(wire::msg_type type, std::span<const std::byte> inner)
    {
        switch(type)
        {
            case wire::msg_type::subscribe:
                return fire(m_subscribe_cb, inner);
            case wire::msg_type::fetch_latched:
                return fire(m_fetch_latched_cb, inner);
            case wire::msg_type::unsubscribe:
                return fire(m_unsubscribe_cb, inner);
            case wire::msg_type::subscribe_response:
                return fire(m_subscribe_response_cb, inner);
            case wire::msg_type::declare:
                return fire(m_declare_cb, inner);
            case wire::msg_type::peer_report:
                return fire(m_peer_report_cb, inner);
            case wire::msg_type::forwarded:
                return fire(m_forwarded_cb, inner);
            default:
                return drop("plexus: router unknown_frame_type");
        }
    }

    void fire_companion(wire::msg_type type, std::span<const std::byte> inner)
    {
        if(!m_companion_cb)
            return drop("plexus: router no_consumer_for_type");
        m_companion_cb(type, inner);
    }

private:
    log::logger &m_logger;
    consumer m_declare_cb;
    consumer m_forwarded_cb;
    consumer m_subscribe_cb;
    consumer m_peer_report_cb;
    consumer m_unsubscribe_cb;
    consumer m_fetch_latched_cb;
    consumer m_subscribe_response_cb;
    companion_consumer m_companion_cb;

    void fire(consumer &c, std::span<const std::byte> inner)
    {
        if(!c)
            return drop("plexus: router no_consumer_for_type");
        c(inner);
    }

    void drop(std::string_view message)
    {
        m_logger.warn(message);
    }
};

}

#endif
