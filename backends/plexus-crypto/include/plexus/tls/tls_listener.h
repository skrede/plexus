#ifndef HPP_GUARD_PLEXUS_TLS_TLS_LISTENER_H
#define HPP_GUARD_PLEXUS_TLS_TLS_LISTENER_H

#include "plexus/tls/tls_channel.h"
#include "plexus/tls/tls_credential.h"

#include "plexus/asio/detail/accept_retry.h"
#include "plexus/asio/detail/dial_deadline.h"
#include "plexus/asio/detail/asio_error_map.h"
#include "plexus/asio/detail/asio_endpoint_parse.h"

#include "plexus/stream/stream_inbound.h"

#include "plexus/io/endpoint.h"
#include "plexus/io/io_error.h"
#include "plexus/io/congestion.h"
#include "plexus/io/egress_capacity.h"
#include "plexus/io/pending_dial_registry.h"

#include "plexus/io/detail/transport_congestion.h"

#include "plexus/detail/compat.h"

#include <asio/io_context.hpp>

#include <asio/ip/tcp.hpp>

#include <chrono>
#include <memory>
#include <string>
#include <cstddef>
#include <cstdint>
#include <utility>
#include <system_error>

namespace plexus::tls {

class tls_listener
{
public:
    // no_delay disables Nagle on every accepted peer's lowest (TCP) layer (required-WITH-
    // default true — the latency-MW default), set BEFORE the channel adopts the socket.
    tls_listener(::asio::io_context &io, const tls_credential &cred, stream::stream_inbound_options cfg = {}, bool no_delay = true, io::congestion congestion = io::congestion::block,
                 io::egress_capacity egress = io::egress_capacity::bounded_default(), plexus::asio::stream_socket_options socket_options = {})
            : m_io(io)
            , m_acceptor(io)
            , m_backoff(io)
            , m_cred(cred)
            , m_cfg(cfg)
            , m_no_delay(no_delay)
            , m_congestion(io::detail::checked_transport_congestion(congestion))
            , m_egress_capacity(egress)
            , m_socket_options(socket_options)
            , m_accepting()
            , m_handshake_timeout(0)
            , m_handshake_deadline(io)
            , m_running(false)
    {
    }

    tls_listener(const tls_listener &)            = delete;
    tls_listener &operator=(const tls_listener &) = delete;

    void on_accepted(plexus::detail::move_only_function<void(std::unique_ptr<tls_channel>)> cb)
    {
        m_on_accepted_cb = std::move(cb);
    }

    void on_error(plexus::detail::move_only_function<void(io::io_error)> cb)
    {
        m_on_error_cb = std::move(cb);
    }

    void set_handshake_timeout(std::chrono::nanoseconds timeout) noexcept
    {
        m_handshake_timeout = timeout;
    }

    void start(const io::endpoint &bind_ep)
    {
        std::error_code ec;
        auto ep = plexus::asio::detail::parse(bind_ep.address, ec);
        if(ec)
            return report(ec);
        m_acceptor.open(ep.protocol(), ec);
        if(ec)
            return report(ec);
        (void)m_acceptor.set_option(::asio::socket_base::reuse_address(true), ec);
        m_acceptor.bind(ep, ec);
        if(ec)
            return report(ec);
        m_acceptor.listen(::asio::socket_base::max_listen_connections, ec);
        if(ec)
            return report(ec);
        m_running = true;
        do_accept();
    }

    void stop()
    {
        m_running = false;
        m_backoff.cancel();
        std::error_code ec;
        (void)m_acceptor.cancel(ec);
        (void)m_acceptor.close(ec);
        m_handshake_deadline.cancel_all();
        m_accepting.retire_accepted();
    }

    uint16_t port() const
    {
        std::error_code ec;
        auto ep = m_acceptor.local_endpoint(ec);
        return ec ? 0u : ep.port();
    }

private:
    ::asio::io_context &m_io;
    ::asio::ip::tcp::acceptor m_acceptor;
    plexus::asio::detail::accept_backoff m_backoff;
    const tls_credential &m_cred;
    stream::stream_inbound_options m_cfg;
    bool m_no_delay;
    io::congestion m_congestion;
    io::egress_capacity m_egress_capacity;
    plexus::asio::stream_socket_options m_socket_options;
    io::pending_dial_registry<tls_channel> m_accepting; // accepted-table owner
    std::chrono::nanoseconds m_handshake_timeout;
    plexus::asio::detail::dial_deadline<tls_channel> m_handshake_deadline;
    plexus::detail::move_only_function<void(std::unique_ptr<tls_channel>)> m_on_accepted_cb;
    plexus::detail::move_only_function<void(io::io_error)> m_on_error_cb;
    bool m_running;

    // The closure captures the listener, which its owner stops and drains before destroying, so a success queued before
    // stop() finds it alive and stopped and drops the socket. A retry queued before stop() never reaches it: stop()
    // cancels the backoff, whose generation then drops the retry.
    void do_accept()
    {
        m_acceptor.async_accept(
                [this](std::error_code ec, ::asio::ip::tcp::socket peer)
                {
                    if(ec)
                        return plexus::asio::detail::handle_accept_error(m_backoff, ec, m_running, [this](const std::error_code &e) { report(e); }, [this] { rearm(); });
                    m_backoff.reset();
                    if(!m_running)
                        return;
                    if(m_no_delay)
                    {
                        std::error_code nec;
                        (void)peer.set_option(::asio::ip::tcp::no_delay(true), nec);
                    }
                    run_server_handshake(std::make_unique<tls_channel>(m_io, std::move(peer), m_cred, m_cfg, m_congestion, m_egress_capacity, m_socket_options));
                    if(m_running)
                        do_accept();
                });
    }

    // The accepted channel stays in the registry across the server handshake, so a verify reject never reaches the
    // consumer (fail-closed, symmetric with the dial side's post-handshake delivery).
    void run_server_handshake(std::unique_ptr<tls_channel> ch)
    {
        auto *raw = ch.get();
        m_accepting.insert_accepted(raw, std::move(ch));
        m_handshake_deadline.arm(raw, m_handshake_timeout, [this, raw] { drop_accept(raw); });
        raw->on_error([this, raw](io::io_error) { drop_accept(raw); });
        raw->start_server_handshake([this, raw]() mutable { resolve_accept(raw); });
    }

    void resolve_accept(tls_channel *raw)
    {
        m_handshake_deadline.disarm(raw);
        m_accepting.deliver_or_retire(m_on_accepted_cb, m_accepting.adopt_accepted(raw));
    }

    void drop_accept(tls_channel *raw)
    {
        m_handshake_deadline.disarm(raw);
        m_accepting.fail_accepted(raw);
    }

    void rearm()
    {
        if(m_running)
            do_accept();
    }

    void report(const std::error_code &ec)
    {
        if(m_on_error_cb)
            m_on_error_cb(plexus::asio::detail::map_error(ec));
    }
};

}

#endif
