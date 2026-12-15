#ifndef HPP_GUARD_TESTS_INTEGRATION_DATAGRAM_UDP_LOOPBACK_COMMON_H
#define HPP_GUARD_TESTS_INTEGRATION_DATAGRAM_UDP_LOOPBACK_COMMON_H

#include "plexus/asio/udp_channel.h"
#include "plexus/asio/udp_transport.h"

#include "plexus/wire/udp_ack.h"
#include "plexus/wire/udp_envelope.h"

#include "plexus/testing/pump.h"

#include <asio/buffer.hpp>
#include <asio/io_context.hpp>

#include <asio/ip/udp.hpp>

#include <span>
#include <array>
#include <deque>
#include <chrono>
#include <memory>
#include <vector>
#include <cstddef>
#include <cstdint>
#include <system_error>

namespace udp_loopback {

// Listens on an ephemeral loopback port and hands every accepted channel's datagrams to on_data.
template<typename OnData>
void accept_on_loopback(::asio::io_context &io, plexus::asio::udp_transport &server, std::unique_ptr<plexus::asio::udp_channel> &accepted, OnData on_data,
                        std::chrono::milliseconds bound = plexus::testing::k_default_pump_bound)
{
    server.on_accepted(
            [&accepted, on_data](std::unique_ptr<plexus::asio::udp_channel> ch)
            {
                accepted = std::move(ch);
                accepted->on_data(on_data);
            });
    server.listen({"udp", "127.0.0.1:0"});
    plexus::testing::pump_until(io, [&] { return server.port() != 0; }, bound);
}

enum class action
{
    pass,
    drop
};

// A drop-scripting relay: acks and handshake always pass, and each scripted data segment is dropped once, so the
// sender retransmits it.
struct relay
{
    relay(::asio::io_context &ctx, std::uint16_t server_port)
            : io(ctx)
            , front(io, ::asio::ip::udp::endpoint(::asio::ip::udp::v4(), 0))
            , back(io, ::asio::ip::udp::endpoint(::asio::ip::udp::v4(), 0))
            , server_ep(::asio::ip::make_address("127.0.0.1"), server_port)
            , client_ep()
            , from()
            , front_buf()
            , back_buf()
            , data_script()
    {
        recv_front();
        recv_back();
    }

    std::uint16_t port() const
    {
        return front.local_endpoint().port();
    }

    static bool is_data(std::span<const std::byte> dg)
    {
        auto dec = plexus::wire::unwrap_udp(dg);
        return dec && dec->kind == plexus::wire::udp_envelope_kind::reliable_arq && plexus::wire::peek_udp_arq_kind(dec->frame) == plexus::wire::udp_arq_kind::segment;
    }

    void to_server(std::span<const std::byte> dg)
    {
        std::vector<std::byte> copy(dg.begin(), dg.end());
        back.send_to(::asio::buffer(copy.data(), copy.size()), server_ep);
    }

    void recv_front()
    {
        front.async_receive_from(::asio::buffer(front_buf), from,
                                 [this](std::error_code ec, std::size_t n)
                                 {
                                     if(ec)
                                         return;
                                     client_ep = from;
                                     std::span<const std::byte> dg{front_buf.data(), n};
                                     if(is_data(dg))
                                     {
                                         action a = action::pass;
                                         if(!data_script.empty())
                                         {
                                             a = data_script.front();
                                             data_script.pop_front();
                                         }
                                         if(a == action::pass)
                                             to_server(dg);
                                     }
                                     else
                                         to_server(dg);
                                     recv_front();
                                 });
    }

    void recv_back()
    {
        back.async_receive_from(::asio::buffer(back_buf), from,
                                [this](std::error_code ec, std::size_t n)
                                {
                                    if(ec)
                                        return;
                                    if(client_ep.port() != 0)
                                        front.send_to(::asio::buffer(back_buf.data(), n), client_ep);
                                    recv_back();
                                });
    }

    ::asio::io_context &io;
    ::asio::ip::udp::socket front;
    ::asio::ip::udp::socket back;
    ::asio::ip::udp::endpoint server_ep;
    ::asio::ip::udp::endpoint client_ep;
    ::asio::ip::udp::endpoint from;
    std::array<std::byte, 2048> front_buf;
    std::array<std::byte, 2048> back_buf;
    std::deque<action> data_script;
};

}

#endif
