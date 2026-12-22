#ifndef HPP_GUARD_PLEXUS_TLS_TLS_TRANSPORT_H
#define HPP_GUARD_PLEXUS_TLS_TLS_TRANSPORT_H

#include "plexus/tls/tls_policy.h"
#include "plexus/tls/tls_channel.h"
#include "plexus/tls/tls_listener.h"
#include "plexus/tls/tls_credential.h"

#include "plexus/tls/detail/tls_context.h"
#include "plexus/tls/detail/channel_mint.h"
#include "plexus/tls/detail/tls_transport_accept.h"

#include "plexus/asio/detail/dial_deadline.h"
#include "plexus/asio/detail/asio_error_map.h"
#include "plexus/asio/detail/asio_endpoint_parse.h"

#include "plexus/stream/stream_inbound.h"

#include "plexus/io/endpoint.h"
#include "plexus/io/io_error.h"
#include "plexus/io/congestion.h"
#include "plexus/io/accept_config.h"
#include "plexus/io/fragmentation.h"
#include "plexus/io/bound_endpoint.h"
#include "plexus/io/egress_capacity.h"
#include "plexus/io/transport_backend.h"
#include "plexus/io/transport_selector.h"
#include "plexus/io/pending_dial_registry.h"

#include "plexus/io/detail/pending_ops.h"
#include "plexus/io/detail/transport_sinks.h"

#include "plexus/detail/compat.h"

#include <asio/post.hpp>
#include <asio/io_context.hpp>

#include <array>
#include <chrono>
#include <memory>
#include <cstddef>
#include <cstdint>
#include <utility>
#include <string_view>
#include <system_error>

namespace plexus::tls {

// The TLS connector: a protocol-type swap of the plaintext transport with a handshake hop. It wraps tls_listener for
// listen + accept and adds an async-connect-then-client-handshake dial over the ssl::stream, handing the channel to
// on_dialed only after the handshake (a verify-rejected peer never yields a live channel — fail-closed). The
// credential is REQUIRED (non-defaultable, first after io); the dialed endpoint rides the async closure so on_dialed /
// on_dial_failed carry it back for the engine's by-endpoint correlation. Each closure the transport or its listener
// queues is one of its operations, so on_closed, posted once the last has run after close(), tells the owner it may
// destroy the transport.
class tls_transport : protected io::detail::transport_sinks<tls_channel>
{
    using sinks_type = io::detail::transport_sinks<tls_channel>;

public:
    // no_delay disables Nagle on every dialed + accepted TCP lowest layer (required-WITH-default
    // true). global_default is the per-MESSAGE receive ceiling and reassembly_budget the aggregate
    // reassembly-memory cap (the two operator-facing message-size node options, stamped onto every
    // minted channel's inbound config). All required-WITH-default.
    tls_transport(::asio::io_context &io, const tls_credential &cred, stream::stream_inbound_options cfg = {}, bool no_delay = true, io::congestion congestion = io::congestion::block,
                  io::egress_capacity egress = io::egress_capacity::bounded_default(), plexus::asio::stream_socket_options socket_options = {},
                  std::size_t global_default = io::global_default_max_message_bytes, std::size_t reassembly_budget = io::reassembly_memory_budget)
            : sinks_type([&io](plexus::detail::move_only_function<void()> fn) { ::asio::post(io, std::move(fn)); })
            , m_ops()
            , m_listener(io, cred, stream::with_message_limits(cfg, global_default, reassembly_budget), no_delay, congestion, egress, socket_options)
            , m_mint(io, cred, stream::with_message_limits(cfg, global_default, reassembly_budget), no_delay, congestion, egress, socket_options)
            , m_pending()
            , m_dial_timeout(0)
            , m_deadline(io)
            , m_counted_dial_failed_cb([this](const io::endpoint &ep, io::io_error e) { counted_dial_failed(ep, e); })
    {
        m_ops.on_settled([this] { this->notify_closed(); });
        m_listener.on_accepted([this](std::unique_ptr<tls_channel> ch) { m_pending.deliver_or_retire(this->accepted_sink(), std::move(ch)); });
        m_listener.on_error([this](io::io_error e) { this->report_error(e); });
    }

    tls_transport(const tls_transport &)            = delete;
    tls_transport &operator=(const tls_transport &) = delete;

    // The concrete channel + routing identity: TLS-over-TCP is a remote member serving the "tls"
    // scheme (a network path, so locality confinement excludes it). Read at compile time to route.
    using channel_type = tls_channel;
    static constexpr std::array<std::string_view, 1> mux_schemes{"tls"};
    static constexpr io::transport_kind mux_tier = io::transport_kind::remote;

    using sinks_type::on_accepted;
    using sinks_type::on_closed;
    using sinks_type::on_dial_failed;
    using sinks_type::on_dialed;
    using sinks_type::on_error;

    io::listen_result listen(const io::endpoint &ep)
    {
        io::listen_result bound = m_listener.start(ep);
        if(bound)
            m_listener.hold(m_ops);
        return bound;
    }

    uint16_t port() const
    {
        return m_listener.port();
    }

    // Applies to later dials and covers the TCP connect and the client handshake; zero leaves a dial unbounded.
    void set_dial_timeout(std::chrono::nanoseconds timeout) noexcept
    {
        m_dial_timeout = timeout;
    }

    // Applies to later accepts and covers the server handshake; zero leaves an accept unbounded.
    void set_handshake_timeout(std::chrono::nanoseconds timeout) noexcept
    {
        m_listener.set_handshake_timeout(timeout);
    }

    void set_accept_config(const io::accept_config &cfg) noexcept
    {
        m_listener.set_accept_config(cfg);
    }

    void dial(const io::endpoint &ep)
    {
        std::error_code pec;
        auto target = plexus::asio::detail::parse(ep.address, pec);
        if(pec)
        {
            m_ops.begin();
            return this->post([this, ep] { m_counted_dial_failed_cb(ep, io::io_error::invalid_endpoint); });
        }
        auto ch   = m_mint.dialing();
        auto *raw = ch.get();
        m_pending.insert(raw, std::move(ch), ep);
        m_deadline.arm(raw, m_dial_timeout, [this, ep, raw] { detail::tls_fail_dial(*this, ep, raw, io::io_error::timed_out); });
        raw->begin_op();
        m_ops.begin();
        raw->socket().async_connect(target, [this, ep, raw](std::error_code ec) { detail::tls_finish_connect(*this, ep, raw, ec); });
    }

    void cancel_dial(const io::endpoint &ep)
    {
        m_pending.cancel(ep, m_counted_dial_failed_cb,
                         [this](tls_channel *raw)
                         {
                             m_deadline.disarm(raw);
                             m_ops.begin();
                         });
    }

    void close()
    {
        m_deadline.cancel_all();
        for(std::size_t n = m_pending.pending_size(); n > 0; --n)
            m_ops.begin();
        m_pending.retire_all(m_counted_dial_failed_cb);
        m_listener.stop();
        m_deadline.hold(m_ops);
        m_ops.close();
    }

private:
    template<typename U>
    friend void detail::tls_resolve_dial(U &, const io::endpoint &, tls_channel *);
    template<typename U>
    friend void detail::tls_fail_dial(U &, const io::endpoint &, tls_channel *, io::io_error);
    template<typename U>
    friend void detail::tls_run_handshake(U &, tls_channel *, const io::endpoint &);
    template<typename U>
    friend void detail::tls_finish_connect(U &, const io::endpoint &, tls_channel *, std::error_code);

    // Declared before the listener and the dial table, whose destruction can end its operations.
    io::detail::pending_ops m_ops;
    tls_listener m_listener;
    detail::channel_mint m_mint;
    io::pending_dial_registry<tls_channel> m_pending;
    std::chrono::nanoseconds m_dial_timeout;
    plexus::asio::detail::dial_deadline<tls_channel> m_deadline;
    plexus::detail::move_only_function<void(const io::endpoint &, io::io_error)> m_counted_dial_failed_cb;

    // A posted refusal, or a retired dial the registry reports in its channel's close notification, ends its operation.
    void counted_dial_failed(const io::endpoint &ep, io::io_error e)
    {
        m_ops.end();
        this->report_dial_failed(ep, e);
    }
};

}

static_assert(plexus::io::transport_backend<plexus::tls::tls_transport, plexus::tls::tls_policy>, "tls_transport must satisfy transport_backend — check the listen/dial/on_* surface");

#endif
