#ifndef HPP_GUARD_TESTS_CONFORMANCE_SERIAL_ADAPTER_H
#define HPP_GUARD_TESTS_CONFORMANCE_SERIAL_ADAPTER_H

#include "integration/common/openpty_compat.h"

#include "plexus/asio/serial_channel.h"
#include "plexus/asio/serial_transport.h"

#include "plexus/io/endpoint.h"

#include "plexus/testing/conformance_adapter.h"

#include <asio/io_context.hpp>

#include <unistd.h>
#include <termios.h>

#include <chrono>
#include <string>
#include <cstdint>
#include <string_view>

namespace conformance_serial {

// A raw pseudo-terminal stands in for the cable, and its slave is the device both transports open. A failed openpty
// leaves the path empty, so the served listen fails and the kit reports it.
class pty_device
{
public:
    pty_device()
            : m_master(-1)
            , m_slave(-1)
            , m_path()
    {
        if(::openpty(&m_master, &m_slave, nullptr, nullptr, nullptr) != 0)
            return;
        make_raw(m_master);
        make_raw(m_slave);
        m_path = ::ttyname(m_slave);
    }

    ~pty_device()
    {
        if(m_master >= 0)
            ::close(m_master);
        if(m_slave >= 0)
            ::close(m_slave);
    }

    pty_device(const pty_device &)            = delete;
    pty_device &operator=(const pty_device &) = delete;

    const std::string &path() const noexcept
    {
        return m_path;
    }

private:
    int m_master;
    int m_slave;
    std::string m_path;

    static void make_raw(int fd)
    {
        ::termios tio{};
        if(::tcgetattr(fd, &tio) != 0)
            return;
        ::cfmakeraw(&tio);
        (void)::tcsetattr(fd, TCSANOW, &tio);
    }
};

// A serial listen opens its device at once rather than taking a peer's dial, so no accept answers the dialer. The
// device opens on kernel I/O, so pump() waits at most turn_bound for one completion. The pseudo-terminal is declared
// first, so it outlives the transports and every channel opened on it.
class serial_adapter
{
public:
    using channel_type   = plexus::asio::serial_channel;
    using transport_type = plexus::asio::serial_transport;

    static constexpr std::string_view name = "serial";
    static constexpr plexus::testing::conformance_config config{.delivers_accepts = false};
    static constexpr std::chrono::milliseconds turn_bound{50};
    static constexpr std::int32_t pump_budget = 200;

    serial_adapter()
            : m_device()
            , m_io()
            , m_dialer(m_io)
            , m_listener(m_io)
    {
    }

    serial_adapter(const serial_adapter &)            = delete;
    serial_adapter &operator=(const serial_adapter &) = delete;

    transport_type &listener() noexcept
    {
        return m_listener;
    }

    transport_type &dialer() noexcept
    {
        return m_dialer;
    }

    bool pump()
    {
        m_io.restart();
        return m_io.run_one_for(turn_bound) > 0;
    }

    plexus::io::endpoint served_endpoint() const
    {
        return {"serial", m_device.path() + "@115200"};
    }

    plexus::io::endpoint refused_endpoint() const
    {
        return {"serial", "/nonexistent/plexus-conformance-serial@115200"};
    }

    plexus::io::endpoint pending_endpoint() const
    {
        return refused_endpoint();
    }

    plexus::io::endpoint unserved_endpoint() const
    {
        return {"unserved", "nowhere"};
    }

    plexus::io::endpoint malformed_endpoint() const
    {
        return {"serial", "no-baud"};
    }

private:
    pty_device m_device;
    ::asio::io_context m_io;
    transport_type m_dialer;
    transport_type m_listener;
};

static_assert(plexus::testing::conformance_adapter<serial_adapter>);

}

#endif
