#ifndef HPP_GUARD_PLEXUS_ASIO_ASIO_LISTENER_H
#define HPP_GUARD_PLEXUS_ASIO_ASIO_LISTENER_H

#include "plexus/asio/asio_channel.h"

#include "plexus/asio/detail/accept_retry.h"
#include "plexus/asio/detail/asio_error_map.h"
#include "plexus/asio/detail/asio_endpoint_parse.h"
#include "plexus/asio/detail/listen_address_option.h"

#include "plexus/stream/stream_inbound.h"

#include "plexus/io/endpoint.h"
#include "plexus/io/io_error.h"
#include "plexus/io/congestion.h"
#include "plexus/io/bound_endpoint.h"
#include "plexus/io/egress_capacity.h"

#include "plexus/io/detail/pending_ops.h"
#include "plexus/io/detail/retiring_table.h"
#include "plexus/io/detail/transport_congestion.h"

#include "plexus/detail/compat.h"
#include "plexus/detail/expected.h"

#include <asio/io_context.hpp>

#include <asio/ip/tcp.hpp>

#include <memory>
#include <string>
#include <cstddef>
#include <cstdint>
#include <utility>
#include <system_error>

namespace plexus::asio {

class asio_listener
{
public:
    explicit asio_listener(::asio::io_context &io, stream::stream_inbound_options cfg = {}, bool no_delay = true, io::congestion congestion = io::congestion::block,
                           io::egress_capacity egress = io::egress_capacity::bounded_default(), stream_socket_options socket_options = {})
            : m_io(io)
            , m_ops()
            , m_retiring()
            , m_acceptor(io)
            , m_backoff(io)
            , m_cfg(cfg)
            , m_no_delay(no_delay)
            , m_congestion(io::detail::checked_transport_congestion(congestion))
            , m_egress_capacity(egress)
            , m_socket_options(socket_options)
            , m_running(false)
    {
    }

    asio_listener(const asio_listener &)            = delete;
    asio_listener &operator=(const asio_listener &) = delete;

    void on_accepted(plexus::detail::move_only_function<void(std::unique_ptr<asio_channel>)> cb)
    {
        m_on_accepted_cb = std::move(cb);
    }

    void on_error(plexus::detail::move_only_function<void(io::io_error)> cb)
    {
        m_on_error_cb = std::move(cb);
    }

    // Every failure is the returned error alone; on_error carries only the accept loop's errors.
    io::listen_result start(const io::endpoint &bind_ep)
    {
        std::error_code ec;
        auto ep = detail::parse(bind_ep.address, ec);
        if(ec)
            return plexus::detail::unexpected(io::io_error::invalid_endpoint);
        m_acceptor.open(ep.protocol(), ec);
        if(ec)
            return plexus::detail::unexpected(detail::map_error(ec));
        detail::set_listen_address_option(m_acceptor, ec);
        m_acceptor.bind(ep, ec);
        if(ec)
            return plexus::detail::unexpected(abort_start(ec));
        m_acceptor.listen(::asio::socket_base::max_listen_connections, ec);
        if(ec)
            return plexus::detail::unexpected(abort_start(ec));
        io::listen_result result = bound(bind_ep.scheme);
        m_running                = result.has_value();
        if(m_running)
            do_accept();
        return result;
    }

    void stop()
    {
        m_running = false;
        m_backoff.cancel();
        std::error_code ec;
        (void)m_acceptor.cancel(ec);
        (void)m_acceptor.close(ec);
        m_backoff.hold(m_ops);
        m_ops.close();
    }

    // The owner counts one operation until this listener is stopped and its accept and backoff waits have completed.
    void hold(io::detail::pending_ops &owner)
    {
        io::detail::hold_until_settled(owner, m_ops);
    }

    std::uint16_t port() const
    {
        std::error_code ec;
        auto ep = m_acceptor.local_endpoint(ec);
        return ec ? 0u : ep.port();
    }

private:
    ::asio::io_context &m_io;
    io::detail::pending_ops m_ops;
    io::detail::retiring_table<asio_channel> m_retiring;
    ::asio::ip::tcp::acceptor m_acceptor;
    detail::accept_backoff m_backoff;
    stream::stream_inbound_options m_cfg;
    bool m_no_delay;
    io::congestion m_congestion;
    io::egress_capacity m_egress_capacity;
    stream_socket_options m_socket_options;
    plexus::detail::move_only_function<void(std::unique_ptr<asio_channel>)> m_on_accepted_cb;
    plexus::detail::move_only_function<void(io::io_error)> m_on_error_cb;
    bool m_running;

    // The closure captures the listener, which its owner stops and drains before destroying, so a success queued before
    // stop() finds it alive and stopped and drops the socket. A retry queued before stop() never reaches it: stop()
    // cancels the backoff, whose generation then drops the retry.
    void do_accept()
    {
        m_ops.begin();
        m_acceptor.async_accept(
                [this](std::error_code ec, ::asio::ip::tcp::socket peer)
                {
                    m_ops.end();
                    if(ec)
                        return detail::handle_accept_error(m_backoff, ec, m_running, [this](const std::error_code &e) { report(e); }, [this] { rearm(); });
                    m_backoff.reset();
                    if(!m_running)
                        return;
                    if(m_no_delay)
                    {
                        // Disable Nagle BEFORE the channel adopts the socket — the accept ctor
                        // starts reading immediately.
                        std::error_code nec;
                        (void)peer.set_option(::asio::ip::tcp::no_delay(true), nec);
                    }
                    m_retiring.deliver_or_retire(m_on_accepted_cb, std::make_unique<asio_channel>(m_io, std::move(peer), m_cfg, m_congestion, m_egress_capacity, m_socket_options));
                    if(m_running)
                        do_accept();
                });
    }

    void rearm()
    {
        if(m_running)
            do_accept();
    }

    void report(const std::error_code &ec)
    {
        if(m_on_error_cb)
            m_on_error_cb(detail::map_error(ec));
    }

    // An acceptor left open would refuse every later start.
    io::io_error abort_start(const std::error_code &ec)
    {
        std::error_code ignore;
        (void)m_acceptor.close(ignore);
        return detail::map_error(ec);
    }

    // Read from the bound socket, so a port-0 request reports the port the OS chose.
    io::listen_result bound(const std::string &scheme)
    {
        std::error_code ec;
        const ::asio::ip::tcp::endpoint local = m_acceptor.local_endpoint(ec);
        if(ec)
            return plexus::detail::unexpected(abort_start(ec));
        const std::string address = local.address().to_string() + ":" + std::to_string(local.port());
        return io::bound_endpoint{{scheme, address}, local.port(), local.address().is_unspecified()};
    }
};

}

#endif
