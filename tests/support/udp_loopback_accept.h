#ifndef HPP_GUARD_TESTS_SUPPORT_UDP_LOOPBACK_ACCEPT_H
#define HPP_GUARD_TESTS_SUPPORT_UDP_LOOPBACK_ACCEPT_H

#include "plexus/asio/udp_channel.h"
#include "plexus/asio/udp_transport.h"

#include "plexus/testing/pump.h"

#include <asio/io_context.hpp>

#include <chrono>
#include <memory>
#include <utility>

namespace plexus::testing {

template<typename OnData>
void accept_on_loopback(::asio::io_context &io, plexus::asio::udp_transport &server, std::unique_ptr<plexus::asio::udp_channel> &accepted, OnData on_data,
                        std::chrono::milliseconds bound = k_default_pump_bound)
{
    server.on_accepted(
            [&accepted, on_data](std::unique_ptr<plexus::asio::udp_channel> ch)
            {
                accepted = std::move(ch);
                accepted->on_data(on_data);
            });
    server.listen({"udp", "127.0.0.1:0"});
    plexus::testing::pump_until(io, [&server] { return server.port() != 0; }, bound);
}

}

#endif
