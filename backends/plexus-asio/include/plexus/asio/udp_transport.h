#ifndef HPP_GUARD_PLEXUS_ASIO_UDP_TRANSPORT_H
#define HPP_GUARD_PLEXUS_ASIO_UDP_TRANSPORT_H

#include "plexus/asio/udp_policy.h"
#include "plexus/asio/udp_server.h"
#include "plexus/asio/udp_channel.h"

#include "plexus/asio/detail/asio_error_map.h"
#include "plexus/asio/detail/udp_channel_io.h"
#include "plexus/asio/detail/asio_inbound_demux.h"
#include "plexus/asio/detail/udp_transport_setup.h"
#include "plexus/asio/detail/asio_udp_endpoint_parse.h"

#include "plexus/io/endpoint.h"
#include "plexus/io/io_error.h"
#include "plexus/io/congestion.h"
#include "plexus/io/dial_token.h"
#include "plexus/io/accept_config.h"
#include "plexus/io/bound_endpoint.h"
#include "plexus/io/transport_backend.h"
#include "plexus/io/transport_selector.h"
#include "plexus/io/pending_dial_registry.h"

#include "plexus/io/detail/transport_sinks.h"
#include "plexus/io/detail/transport_congestion.h"

#include "plexus/datagram/mtu_budget.h"

#include "plexus/datagram/detail/udp_handshake_frame.h"

#include "plexus/detail/compat.h"
#include "plexus/detail/expected.h"

#include <asio/post.hpp>
#include <asio/io_context.hpp>

#include <asio/ip/udp.hpp>

#include <span>
#include <array>
#include <chrono>
#include <memory>
#include <random>
#include <string>
#include <vector>
#include <cstddef>
#include <cstdint>
#include <utility>
#include <optional>
#include <string_view>
#include <system_error>

namespace plexus::asio {

// A MISS from a never-seen source synthesizes an accept ONLY from a handshake request — the source endpoint is not
// trusted as identity. close() retires every held channel before it drops the demux and closes the shared socket; the
// destructor notifies nothing.
class udp_transport : protected io::detail::transport_sinks<udp_channel>
{
    using sinks_type = io::detail::transport_sinks<udp_channel>;

public:
    using endpoint_type = ::asio::ip::udp::endpoint;
    using arq_type      = udp_channel::handshake_type;
    using hs_type       = datagram::detail::udp_hs_type;

    explicit udp_transport(::asio::io_context &io, std::size_t max_payload = udp_channel::default_max_payload, arq_type::schedule hs_ladder = arq_type::default_ladder,
                           datagram::detail::udp_arq_options arq_cfg = {}, io::congestion congestion = io::congestion::block,
                           std::size_t max_peers = detail::udp_inbound_demux::default_max_peers, std::size_t so_sndbuf = udp_server::default_so_sndbuf,
                           std::size_t so_rcvbuf = udp_server::default_so_rcvbuf, std::size_t send_queue_bytes = udp_server::default_send_queue_bytes,
                           std::size_t global_default = io::global_default_max_message_bytes, std::size_t reassembly_budget = io::reassembly_memory_budget,
                           std::size_t backpressure_bytes               = udp_channel::default_backpressure_bytes,
                           std::chrono::milliseconds reassembly_timeout = udp_channel::reassembler_type::config{}.per_message_timeout)
            : sinks_type([&io](plexus::detail::move_only_function<void()> fn) { ::asio::post(io, std::move(fn)); })
            , m_io(io)
            , m_server(io, congestion, send_queue_bytes, so_sndbuf, so_rcvbuf)
            , m_max_peers(max_peers)
            , m_demux(max_peers)
            , m_max_payload(detail::checked_fragment_budget(max_payload))
            , m_global_default(global_default)
            , m_reassembly_budget(reassembly_budget)
            , m_backpressure_bytes(backpressure_bytes)
            , m_reassembly_timeout(reassembly_timeout)
            , m_hs_ladder(hs_ladder)
            , m_arq_cfg(arq_cfg)
            , m_congestion(io::detail::checked_transport_congestion(congestion))
            , m_dials()
            , m_dial_failed_cb([this](const io::endpoint &ep, io::io_error e, io::dial_token token) { report_dial_failed(ep, e, token); })
    {
        wire_server_sinks();
    }

    udp_transport(const udp_transport &)            = delete;
    udp_transport &operator=(const udp_transport &) = delete;

    // The ONE datagram member serves BOTH "udp" (best_effort) and "udpr" (reliable-datagram, the
    // ARQ engaged): the channel's mode differs by scheme, the member is the same.
    using channel_type = udp_channel;
    static constexpr std::array<std::string_view, 2> mux_schemes{"udp", "udpr"};
    static constexpr io::transport_kind mux_tier = io::transport_kind::remote;

    using sinks_type::on_accepted;
    using sinks_type::on_closed;
    using sinks_type::on_dial_failed;
    using sinks_type::on_dialed;
    using sinks_type::on_error;

    // An inbound flood refused by the per-peer demux cap emits demux_refused here. The sink POSTS,
    // so the spoof-flood refusal site never fires the observer synchronously.
    void on_drop(plexus::detail::move_only_function<void(const io::detail::drop_event &)> cb)
    {
        m_on_drop_cb = std::move(cb);
    }

    io::listen_result listen(const io::endpoint &ep)
    {
        std::error_code pec;
        auto bind_ep = detail::parse_udp(ep.address, pec);
        if(pec)
            return plexus::detail::unexpected(io::io_error::invalid_endpoint);
        return detail::start_listening(m_server, ep.scheme, bind_ep);
    }

    void dial(const io::endpoint &ep, io::dial_token token = {})
    {
        std::error_code pec;
        auto dest = detail::parse_udp(ep.address, pec);
        if(pec)
            return post_dial_failed(ep, io::io_error::invalid_endpoint, token);
        if(auto ec = detail::ensure_bound(*this, dest.protocol()))
            return post_dial_failed(ep, detail::map_error(ec), token);

        const auto mode         = mode_of_scheme(ep.scheme);
        const std::uint16_t isn = next_isn();
        auto ch                 = make_channel(dest, mode, isn);
        auto *raw               = ch.get();
        m_demux.insert(dest, raw);
        detail::wire_teardown(*this, *raw, dest);

        auto &arq = detail::udp_arm_handshake(*raw, m_hs_ladder);
        arq.on_transmit([this, dest, mode, isn] { detail::send_handshake(*this, dest, hs_type::request, mode, isn); });
        arq.on_established([this, ep, raw] { detail::resolve_dial(*this, ep, raw); });
        arq.on_timeout([this, ep, raw] { detail::fail_dial(*this, ep, raw); });

        m_dials.insert(raw, std::move(ch), ep, token);
        arq.start();
    }

    void cancel_dial(const io::endpoint &ep, io::dial_token token = {})
    {
        m_dials.cancel(ep, token, m_dial_failed_cb, [](channel_type *) {});
    }

    void set_accept_config(const io::accept_config &)
    {
    }

    void close()
    {
        m_dials.retire_all(m_dial_failed_cb);
        m_demux = detail::udp_inbound_demux{m_max_peers};
        m_server.close();
        notify_closed();
    }

    std::uint16_t port() const
    {
        return m_server.port();
    }

private:
    using dial_registry = io::pending_dial_registry<udp_channel>;

    ::asio::io_context &m_io;
    udp_server m_server;
    std::size_t m_max_peers;
    detail::udp_inbound_demux m_demux;
    std::size_t m_max_payload;                      // per-FRAGMENT MTU budget (NOT the message ceiling)
    std::size_t m_global_default;                   // node-level per-MESSAGE size ceiling
    std::size_t m_reassembly_budget;                // aggregate reassembly-memory cap (always-on)
    std::size_t m_backpressure_bytes;               // per-channel bounded send queue for windowed fragments
    std::chrono::milliseconds m_reassembly_timeout; // per-message reassembly reclaim window
    arq_type::schedule m_hs_ladder;
    datagram::detail::udp_arq_options m_arq_cfg;
    io::congestion m_congestion;
    std::random_device m_isn_rng;
    std::vector<std::byte> m_hs_scratch;
    dial_registry m_dials; // the half-open dial table + the accepted table
    plexus::detail::move_only_function<void(const io::endpoint &, io::io_error, io::dial_token)> m_dial_failed_cb;
    plexus::detail::move_only_function<void(const io::detail::drop_event &)> m_on_drop_cb;

    void post_dial_failed(const io::endpoint &ep, io::io_error e, io::dial_token token)
    {
        post([this, ep, e, token] { report_dial_failed(ep, e, token); });
    }

    static datagram::detail::udp_channel_mode mode_of_scheme(const std::string &scheme) noexcept
    {
        return scheme == "udpr" ? datagram::detail::udp_channel_mode::reliable_datagram : datagram::detail::udp_channel_mode::best_effort;
    }

    std::unique_ptr<udp_channel> make_channel(const endpoint_type &dest, datagram::detail::udp_channel_mode mode, std::uint16_t initial_seq)
    {
        return std::make_unique<udp_channel>(m_io, m_server, dest, m_max_payload, m_arq_cfg, m_congestion, m_backpressure_bytes, mode, initial_seq, m_global_default,
                                             m_reassembly_budget, m_reassembly_timeout);
    }

    void wire_server_sinks()
    {
        m_server.on_datagram([this](const endpoint_type &from, std::span<const std::byte> bytes) { detail::on_datagram(*this, from, bytes); });
        m_server.on_error([this](io::io_error e) { report_error(e); });
    }

    // Draw a per-session ISN (RFC 6528 lineage) DIRECTLY from std::random_device, the OS CSPRNG: a shared
    // std::mt19937 stream is reconstructible from ISNs echoed in cleartext handshakes, letting an
    // attacker predict CONCURRENT sessions' ISNs; a per-session OS-entropy draw stores no
    // reconstructible state. The range omits 0 because 0 is the "no ISN negotiated" value.
    std::uint16_t next_isn()
    {
        // The modulo bias across a 16-bit window of a >=32-bit draw is negligible for an
        // unpredictability (not uniformity) requirement.
        return static_cast<std::uint16_t>(m_isn_rng() % 0xFFFFu) + 1u;
    }

    template<typename U>
    friend std::error_code detail::ensure_bound(U &, const ::asio::ip::udp &);
    template<typename U>
    friend void detail::send_handshake(U &, const typename U::endpoint_type &, typename U::hs_type, datagram::detail::udp_channel_mode, std::uint16_t);
    template<typename U>
    friend void detail::wire_teardown(U &, udp_channel &, const typename U::endpoint_type &);
    template<typename U>
    friend void detail::resolve_dial(U &, const io::endpoint &, udp_channel *);
    template<typename U>
    friend void detail::fail_dial(U &, const io::endpoint &, udp_channel *);
    template<typename U>
    friend void detail::accept_new_peer(U &, const typename U::endpoint_type &, std::span<const std::byte>);
    template<typename U>
    friend void detail::route_to_peer(U &, const typename U::endpoint_type &, udp_channel *, std::span<const std::byte>);
    template<typename U>
    friend void detail::on_datagram(U &, const typename U::endpoint_type &, std::span<const std::byte>);
};

}

static_assert(plexus::io::transport_backend<plexus::asio::udp_transport, plexus::asio::udp_policy>, "udp_transport must satisfy transport_backend — check the listen/dial/on_* surface");

#endif
