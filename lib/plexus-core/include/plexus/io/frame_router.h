#ifndef HPP_GUARD_PLEXUS_IO_FRAME_ROUTER_H
#define HPP_GUARD_PLEXUS_IO_FRAME_ROUTER_H

#include "plexus/io/null_logger.h"

#include "plexus/io/detail/control_consumers.h"

#include "plexus/detail/compat.h"

#include "plexus/log/logger.h"

#include "plexus/wire/frame.h"
#include "plexus/wire/frame_codec.h"

#include <span>
#include <cstddef>
#include <utility>
#include <string_view>

namespace plexus::io {

class frame_router
{
public:
    using consumer      = detail::control_consumers::consumer;
    using data_consumer = plexus::detail::move_only_function<void(const wire::frame_header &, std::span<const std::byte>)>;

    explicit frame_router(log::logger &logger) noexcept
            : m_logger(logger)
            , m_control(logger)
    {
    }

    detail::control_consumers &control() noexcept
    {
        return m_control;
    }

    void on_unidirectional(data_consumer c)
    {
        m_unidirectional_cb = std::move(c);
    }

    void on_rpc_request(consumer c)
    {
        m_rpc_request_cb = std::move(c);
    }

    void on_rpc_response(consumer c)
    {
        m_rpc_response_cb = std::move(c);
    }

    void on_handshake_req(consumer c)
    {
        m_handshake_req_cb = std::move(c);
    }

    void on_handshake_resp(consumer c)
    {
        m_handshake_resp_cb = std::move(c);
    }

    void on_heartbeat(consumer c)
    {
        m_heartbeat_cb = std::move(c);
    }

    // Decode the header, switch on its type, hand the inner payload to the registered consumer.
    // A short/bad-magic frame or an unknown/unregistered type is warn-and-dropped.
    void route(std::span<const std::byte> frame)
    {
        auto hdr = wire::decode_header(frame);
        if(!hdr)
            return drop("plexus: router frame_decode_failed");

        auto inner = frame.subspan(wire::header_size);
        dispatch(*hdr, inner);
    }

private:
    log::logger &m_logger;
    data_consumer m_unidirectional_cb;
    consumer m_rpc_request_cb;
    consumer m_rpc_response_cb;
    consumer m_handshake_req_cb;
    consumer m_handshake_resp_cb;
    consumer m_heartbeat_cb;
    detail::control_consumers m_control;

    void dispatch(const wire::frame_header &hdr, std::span<const std::byte> inner)
    {
        switch(hdr.type)
        {
            case wire::msg_type::unidirectional:
                return fire_data(hdr, inner);
            case wire::msg_type::rpc_request:
                return fire(m_rpc_request_cb, inner);
            case wire::msg_type::rpc_response:
                return fire(m_rpc_response_cb, inner);
            case wire::msg_type::handshake_req:
                return fire(m_handshake_req_cb, inner);
            case wire::msg_type::handshake_resp:
                return fire(m_handshake_resp_cb, inner);
            case wire::msg_type::heartbeat:
                return fire(m_heartbeat_cb, inner);
            case wire::msg_type::companion_ready:
            case wire::msg_type::companion_withdrawn:
            case wire::msg_type::companion_switch:
            case wire::msg_type::companion_offer:
                return m_control.fire_companion(hdr.type, inner);
            default:
                return m_control.dispatch(hdr.type, inner);
        }
    }

    void fire(consumer &c, std::span<const std::byte> inner)
    {
        if(!c)
            return drop("plexus: router no_consumer_for_type");
        c(inner);
    }

    void fire_data(const wire::frame_header &hdr, std::span<const std::byte> inner)
    {
        if(!m_unidirectional_cb)
            return drop("plexus: router no_consumer_for_type");
        m_unidirectional_cb(hdr, inner);
    }

    void drop(std::string_view message)
    {
        m_logger.warn(message);
    }
};

}

#endif
