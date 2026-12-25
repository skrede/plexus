#ifndef HPP_GUARD_TESTS_CONFORMANCE_REFUSING_PORT_H
#define HPP_GUARD_TESTS_CONFORMANCE_REFUSING_PORT_H

#include <asio/ip/tcp.hpp>
#include <asio/ip/address_v4.hpp>

#include <asio/io_context.hpp>

#include <string>

namespace conformance_stream {

// The local port of a connected socket: every host refuses a connect to it at once, and no other socket can take it.
// A port that is only bound will not do, because macOS leaves a connect to it unanswered.
class refusing_port
{
public:
    explicit refusing_port(::asio::io_context &io)
            : m_acceptor(io, ::asio::ip::tcp::endpoint{::asio::ip::address_v4::loopback(), 0})
            , m_holder(io)
    {
        m_holder.connect(m_acceptor.local_endpoint());
    }

    std::string address() const
    {
        return "127.0.0.1:" + std::to_string(m_holder.local_endpoint().port());
    }

private:
    ::asio::ip::tcp::acceptor m_acceptor;
    ::asio::ip::tcp::socket m_holder;
};

}

#endif
