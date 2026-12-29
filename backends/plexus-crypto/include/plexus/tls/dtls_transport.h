#ifndef HPP_GUARD_PLEXUS_TLS_DTLS_TRANSPORT_H
#define HPP_GUARD_PLEXUS_TLS_DTLS_TRANSPORT_H

#include "plexus/tls/dtls_cookie.h"
#include "plexus/tls/dtls_policy.h"
#include "plexus/tls/dtls_channel.h"
#include "plexus/tls/tls_credential.h"

#include "plexus/tls/detail/dtls_retransmit.h"
#include "plexus/tls/detail/dtls_cookie_gate.h"
#include "plexus/tls/detail/dtls_transport_accept.h"

#include "plexus/asio/udp_server.h"

#include "plexus/asio/detail/asio_error_map.h"
#include "plexus/asio/detail/accept_deadline.h"
#include "plexus/asio/detail/asio_inbound_demux.h"
#include "plexus/asio/detail/asio_udp_endpoint_parse.h"

#include "plexus/io/endpoint.h"
#include "plexus/io/io_error.h"
#include "plexus/io/dial_token.h"
#include "plexus/io/accept_config.h"
#include "plexus/io/fragmentation.h"
#include "plexus/io/bound_endpoint.h"
#include "plexus/io/transport_backend.h"
#include "plexus/io/transport_selector.h"
#include "plexus/io/pending_dial_registry.h"

#include "plexus/io/detail/drop_event.h"
#include "plexus/io/detail/transport_sinks.h"

#include "plexus/detail/compat.h"
#include "plexus/detail/expected.h"

#include <asio/post.hpp>
#include <asio/io_context.hpp>

#include <asio/ip/udp.hpp>

#include <span>
#include <array>
#include <chrono>
#include <memory>
#include <string>
#include <cstddef>
#include <utility>
#include <string_view>
#include <system_error>

namespace plexus::tls {

// DTLS records ride raw, since DTLS owns RFC 6347's anti-replay and handshake retransmit. A never-seen source is answered
// by the stateless cookie gate, and only a source that echoes a valid cookie gets a channel and a peer slot. A dial fires
// on_dialed on the channel's external completion, because the DTLS handshake is the plexus handshake.
class dtls_transport : protected io::detail::transport_sinks<dtls_channel>
{
    using sinks_type = io::detail::transport_sinks<dtls_channel>;

public:
    using endpoint_type = ::asio::ip::udp::endpoint;

    // max_payload is the per-record logical budget, distinct from the message ceiling.
    // retransmit_ceiling caps the handshake retransmit interval of every channel the transport
    // mints; a ceiling under dtls_channel::min_retransmit_ceiling is refused at construction.
    explicit dtls_transport(::asio::io_context &io, const tls_credential &cred, std::size_t max_payload = dtls_channel::default_max_payload,
                            std::size_t global_default = io::global_default_max_message_bytes, std::size_t reassembly_budget = io::reassembly_memory_budget,
                            std::chrono::microseconds retransmit_ceiling = dtls_channel::default_retransmit_ceiling,
                            std::size_t max_peers                        = plexus::asio::detail::basic_inbound_demux<dtls_channel>::default_max_peers)
            : sinks_type([&io](plexus::detail::move_only_function<void()> fn) { ::asio::post(io, std::move(fn)); })
            , m_io(io)
            , m_server(io)
            , m_cred(cred)
            , m_cookie(make_cookie_secret())
            , m_cookie_gate(cred, m_cookie, dtls_channel::default_record_mtu, [this](io::io_error e) { report_error(e); })
            , m_max_payload(max_payload)
            , m_max_message_bytes(global_default)
            , m_reassembly_budget(reassembly_budget)
            , m_retransmit_ceiling(detail::checked_retransmit_ceiling(retransmit_ceiling))
            , m_max_peers(max_peers)
            , m_demux(max_peers)
            , m_registry()
            , m_handshake_timeout(0)
            , m_accept_deadline(io)
            , m_dial_failed_cb([this](const io::endpoint &ep, io::io_error e, io::dial_token token) { report_dial_failed(ep, e, token); })
    {
        m_server.on_datagram([this](const endpoint_type &from, std::span<const std::byte> bytes) { detail::on_datagram(*this, from, bytes); });
        m_server.on_error([this](io::io_error e) { report_error(e); });
    }

    dtls_transport(const dtls_transport &)            = delete;
    dtls_transport &operator=(const dtls_transport &) = delete;

    using channel_type = dtls_channel;
    static constexpr std::array<std::string_view, 1> mux_schemes{"dtls"};
    static constexpr io::transport_kind mux_tier = io::transport_kind::remote;

    using sinks_type::on_accepted;
    using sinks_type::on_closed;
    using sinks_type::on_dial_failed;
    using sinks_type::on_dialed;
    using sinks_type::on_error;

    // The sink POSTS, so a flood's refusals never fire inline.
    void on_drop(plexus::detail::move_only_function<void(const io::detail::drop_event &)> cb)
    {
        m_on_drop_cb = std::move(cb);
    }

    io::listen_result listen(const io::endpoint &ep)
    {
        std::error_code pec;
        auto bind_ep = plexus::asio::detail::parse_udp(ep.address, pec);
        if(pec)
            return plexus::detail::unexpected(io::io_error::invalid_endpoint);
        return plexus::asio::detail::start_listening(m_server, ep.scheme, bind_ep);
    }

    void dial(const io::endpoint &ep, io::dial_token token = {})
    {
        std::error_code pec;
        auto dest = plexus::asio::detail::parse_udp(ep.address, pec);
        if(pec)
            return post_dial_failed(ep, io::io_error::invalid_endpoint, token);
        if(auto ec = detail::ensure_bound(*this, dest.protocol()))
            return post_dial_failed(ep, plexus::asio::detail::map_error(ec), token);

        auto ch   = std::make_unique<dtls_channel>(m_io, m_server, dest, m_cred, m_cookie, dtls_channel::role::client, m_max_payload, dtls_channel::default_record_mtu,
                                                   m_max_message_bytes, m_reassembly_budget, dtls_channel::reassembler_type::config{}.per_message_timeout, m_retransmit_ceiling);
        auto *raw = ch.get();
        if(!m_demux.insert(dest, raw))
            return post_dial_failed(ep, io::io_error::address_in_use, token);
        detail::wire_teardown(*this, *raw, dest);

        raw->on_external_complete([this, ep, raw] { detail::resolve_dial(*this, ep, raw); });
        raw->on_error([this, ep, raw](io::io_error e) { detail::fail_dial(*this, ep, raw, e); });

        m_registry.insert(raw, std::move(ch), ep, token);
        raw->start_handshake();
    }

    void cancel_dial(const io::endpoint &ep, io::dial_token token = {})
    {
        m_registry.cancel(ep, token, m_dial_failed_cb, [](channel_type *) {});
    }

    // Applies to later accepts. The timeout covers the server handshake; zero arms no deadline, so the retransmit budget alone bounds an accept.
    void set_accept_config(const io::accept_config &cfg) noexcept
    {
        m_handshake_timeout = cfg.handshake_timeout;
    }

    void close()
    {
        m_accept_deadline.cancel_all();
        m_registry.retire_all(m_dial_failed_cb);
        m_demux = plexus::asio::detail::basic_inbound_demux<dtls_channel>{m_max_peers};
        m_server.close();
        notify_closed();
    }

    std::uint16_t port() const
    {
        return m_server.port();
    }

    std::size_t association_count() const noexcept
    {
        return m_demux.size();
    }

private:
    using dial_registry = io::pending_dial_registry<dtls_channel>;

    template<typename U>
    friend std::error_code detail::ensure_bound(U &, const ::asio::ip::udp &);
    template<typename U>
    friend void detail::wire_teardown(U &, dtls_channel &, const typename U::endpoint_type &);
    template<typename U>
    friend void detail::resolve_accept(U &, dtls_channel *);
    template<typename U>
    friend void detail::drop_accept(U &, dtls_channel *);
    template<typename U>
    friend void detail::accept_new_peer(U &, const typename U::endpoint_type &, std::span<const std::byte>);
    template<typename U>
    friend void detail::on_datagram(U &, const typename U::endpoint_type &, std::span<const std::byte>);
    template<typename U>
    friend void detail::resolve_dial(U &, const io::endpoint &, dtls_channel *);
    template<typename U>
    friend void detail::fail_dial(U &, const io::endpoint &, dtls_channel *, io::io_error);

    ::asio::io_context &m_io;
    plexus::asio::udp_server m_server;
    const tls_credential &m_cred;
    io::security::cookie_secret m_cookie; // the node's single cookie secret
    detail::dtls_cookie_gate m_cookie_gate;
    std::size_t m_max_payload;
    std::size_t m_max_message_bytes; // per-message ceiling threaded to each channel
    std::size_t m_reassembly_budget; // always-on aggregate reassembly-memory DoS cap
    std::chrono::microseconds m_retransmit_ceiling;
    std::size_t m_max_peers;
    plexus::asio::detail::basic_inbound_demux<dtls_channel> m_demux;
    dial_registry m_registry; // the half-open dial table + the accepted table
    std::chrono::nanoseconds m_handshake_timeout;
    plexus::asio::detail::accept_deadline<dtls_channel> m_accept_deadline;
    plexus::detail::move_only_function<void(const io::endpoint &, io::io_error, io::dial_token)> m_dial_failed_cb;
    plexus::detail::move_only_function<void(const io::detail::drop_event &)> m_on_drop_cb;

    void post_dial_failed(const io::endpoint &ep, io::io_error e, io::dial_token token)
    {
        post([this, ep, e, token] { report_dial_failed(ep, e, token); });
    }
};

}

static_assert(plexus::io::transport_backend<plexus::tls::dtls_transport, plexus::tls::dtls_policy>,
              "dtls_transport must satisfy transport_backend — check the listen/dial/on_* surface");

#endif
