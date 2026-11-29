#ifndef HPP_GUARD_PLEXUS_ASIO_DETAIL_SERIAL_PORT_OPEN_H
#define HPP_GUARD_PLEXUS_ASIO_DETAIL_SERIAL_PORT_OPEN_H

#include "plexus/asio/detail/asio_serial_endpoint_parse.h"

#include "plexus/asio/serial_channel.h"

#include "plexus/io/endpoint.h"

#include <asio/io_context.hpp>
#include <asio/serial_port.hpp>

#include <memory>
#include <cstdint>
#include <utility>
#include <system_error>

namespace plexus::asio::detail {

inline void apply_line_discipline(::asio::serial_port &port, std::uint32_t baud, std::error_code &ec)
{
    using base = ::asio::serial_port_base;
    port.set_option(base::baud_rate(baud), ec);
    if(ec)
        return;
    port.set_option(base::character_size(8), ec);
    if(ec)
        return;
    port.set_option(base::flow_control(base::flow_control::none), ec);
    if(ec)
        return;
    port.set_option(base::parity(base::parity::none), ec);
    if(ec)
        return;
    port.set_option(base::stop_bits(base::stop_bits::one), ec);
}

// The line discipline is applied HERE (on the open port, before adoption) rather than through
// the channel's socket-options hook, so serial_traits::apply_socket_options stays a no-op.
inline std::unique_ptr<serial_channel> open_serial_channel(::asio::io_context &io, const io::endpoint &ep, const serial_channel_options &opts, std::error_code &ec)
{
    const auto parsed = parse_serial(ep.address, ec);
    if(ec)
        return nullptr;
    ::asio::serial_port port{io};
    port.open(parsed.device, ec);
    if(ec)
        return nullptr;
    apply_line_discipline(port, parsed.baud, ec);
    if(ec)
        return nullptr;
    auto ch = std::make_unique<serial_channel>(io, std::move(port), opts);
    ch->start_read();
    return ch;
}

}

#endif
