#ifndef HPP_GUARD_TESTS_CONFORMANCE_LWIP_LOOPBACK_H
#define HPP_GUARD_TESTS_CONFORMANCE_LWIP_LOOPBACK_H

#include "seam/host_tcp_socket.h"
#include "seam/host_tcp_listener.h"

#include "plexus/io/endpoint.h"

#include <unistd.h>

#include <arpa/inet.h>

#include <netinet/in.h>

#include <sys/socket.h>

#include <string>
#include <utility>
#include <optional>
#include <system_error>

namespace conformance_lwip {

// The documentation address of RFC 5737, which this socket never reports connected or failed.
inline const plexus::io::endpoint k_unanswered{"tcp", "192.0.2.1:9"};

// A loopback socket whose dial to k_unanswered stays pending on every host, because no loopback peer can be made to
// leave a connect unanswered on demand.
class loopback_socket : public plexus::test::host_tcp_socket
{
public:
    loopback_socket()
            : m_unanswered(false)
    {
    }

    explicit loopback_socket(plexus::test::host_tcp_socket &&accepted)
            : host_tcp_socket(std::move(accepted))
            , m_unanswered(false)
    {
    }

    std::error_code connect(endpoint_type ep)
    {
        m_unanswered = ep == k_unanswered;
        return m_unanswered ? std::error_code{} : host_tcp_socket::connect(std::move(ep));
    }

    std::optional<std::error_code> connect_outcome()
    {
        return m_unanswered ? std::nullopt : host_tcp_socket::connect_outcome();
    }

private:
    bool m_unanswered;
};

class loopback_acceptor : public plexus::test::host_tcp_listener
{
public:
    std::optional<loopback_socket> accept_one()
    {
        std::optional<plexus::test::host_tcp_socket> accepted = host_tcp_listener::accept_one();
        if(!accepted)
            return std::nullopt;
        return loopback_socket{std::move(*accepted)};
    }
};

// The local port of a connected socket: every host refuses a connect to it at once, and no other socket can take it.
// A port that is only bound will not do, because macOS leaves a connect to it unanswered.
class refusing_port
{
public:
    refusing_port()
            : m_listener(::socket(AF_INET, SOCK_STREAM, 0))
            , m_holder(::socket(AF_INET, SOCK_STREAM, 0))
            , m_endpoint(hold_port(m_listener, m_holder))
    {
    }

    ~refusing_port()
    {
        ::close(m_holder);
        ::close(m_listener);
    }

    refusing_port(const refusing_port &)            = delete;
    refusing_port &operator=(const refusing_port &) = delete;

    const plexus::io::endpoint &endpoint() const noexcept
    {
        return m_endpoint;
    }

private:
    int m_listener;
    int m_holder;
    plexus::io::endpoint m_endpoint;

    static plexus::io::endpoint hold_port(int listener, int holder)
    {
        sockaddr_in addr{};
        addr.sin_family      = AF_INET;
        addr.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
        socklen_t len        = sizeof(addr);
        (void)::bind(listener, reinterpret_cast<sockaddr *>(&addr), len);
        (void)::listen(listener, 1);
        (void)::getsockname(listener, reinterpret_cast<sockaddr *>(&addr), &len);
        (void)::connect(holder, reinterpret_cast<sockaddr *>(&addr), len);
        (void)::getsockname(holder, reinterpret_cast<sockaddr *>(&addr), &len);
        return {"tcp", "127.0.0.1:" + std::to_string(ntohs(addr.sin_port))};
    }
};

}

#endif
