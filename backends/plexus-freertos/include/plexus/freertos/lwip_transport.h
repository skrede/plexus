#ifndef HPP_GUARD_PLEXUS_FREERTOS_LWIP_TRANSPORT_H
#define HPP_GUARD_PLEXUS_FREERTOS_LWIP_TRANSPORT_H

#include "plexus/freertos/lwip_policy.h"
#include "plexus/freertos/lwip_channel.h"
#include "plexus/freertos/lwip_rx_task.h"
#include "plexus/freertos/freertos_executor.h"

#include "plexus/freertos/detail/lwip_dialer.h"
#include "plexus/freertos/detail/lwip_errors.h"
#include "plexus/freertos/detail/null_acceptor.h"
#include "plexus/freertos/detail/lwip_channel_views.h"
#include "plexus/freertos/detail/lwip_transport_adopt.h"
#include "plexus/freertos/detail/lwip_channel_settings.h"

#include "plexus/io/endpoint.h"
#include "plexus/io/io_error.h"
#include "plexus/io/congestion.h"
#include "plexus/io/dial_token.h"
#include "plexus/io/accept_config.h"
#include "plexus/io/bound_endpoint.h"
#include "plexus/io/transport_backend.h"

#include "plexus/io/detail/transport_sinks.h"
#include "plexus/io/detail/transport_congestion.h"

#include "plexus/detail/compat.h"
#include "plexus/detail/expected.h"

#include <array>
#include <memory>
#include <cstddef>
#include <utility>
#include <optional>
#include <string_view>
#include <system_error>

namespace plexus::freertos {

// MaxClients is the compile-time channel cap dialed and accepted channels share (default 1, the typical MCU client):
// poll() is poll-all over a bounded, no-heap set of non-owning channel views, and a connection over the cap is refused.
// The Socket and Acceptor are the injection seams: lwip_socket/lwip_acceptor on hardware, the host's POSIX
// socket/listener under test. The default null_acceptor never listens.
template<plexus::stream::stream_socket Socket, typename Acceptor = detail::null_acceptor<Socket>, std::size_t MaxClients = 1>
class lwip_transport : protected plexus::io::detail::transport_sinks<lwip_channel<Socket>>
{
    using sinks_type = plexus::io::detail::transport_sinks<lwip_channel<Socket>>;

public:
    using channel_type = lwip_channel<Socket>;

    explicit lwip_transport(freertos_executor &ex, std::size_t read_buffer = lwip_channel_limits::read_buffer_bytes, std::size_t max_message = lwip_channel_limits::max_message_bytes,
                            std::size_t reassembly_budget = lwip_channel_limits::reassembly_bytes, std::size_t egress_cap = lwip_channel_limits::egress_cap_bytes,
                            plexus::io::congestion congestion = plexus::io::congestion::block)
            : sinks_type([&ex](plexus::detail::move_only_function<void()> fn) { ex.post(std::move(fn)); })
            , m_executor(ex)
            , m_acceptor()
            , m_views()
            , m_dialer(ex)
            , m_rx_task(std::nullopt)
            , m_listening(false)
            , m_channel_settings{read_buffer, max_message, reassembly_budget, egress_cap, plexus::io::detail::checked_transport_congestion(congestion)}
    {
        m_dialer.on_failed([this](const plexus::io::endpoint &ep, plexus::io::io_error e, plexus::io::dial_token token) { this->report_dial_failed(ep, e, token); });
    }

    lwip_transport(const lwip_transport &)            = delete;
    lwip_transport &operator=(const lwip_transport &) = delete;

    static constexpr std::array<std::string_view, 1> mux_schemes{"tcp"};

    using sinks_type::on_accepted;
    using sinks_type::on_closed;
    using sinks_type::on_dial_failed;
    using sinks_type::on_dialed;
    using sinks_type::on_error;

    // Applies to channels adopted after the call. The task receives while the executor sends on the same socket, which
    // needs lwIP's LWIP_NETCONN_FULLDUPLEX (ESP-IDF enables it). A channel's close then completes when its task exits, so
    // an owner pumps the executor until on_closed has run (for a node, the node's on_closed) before destroying it.
    void use_rx_task(rx_task_options opts)
    {
        detail::receive_timeout_ticks(opts.recv_timeout);
        m_rx_task = opts;
    }

    // lwIP's acceptor binds every interface whatever host ep names, so a bind is always reported as a wildcard.
    plexus::io::listen_result listen(const plexus::io::endpoint &ep)
    {
        if(const std::error_code ec = m_acceptor.bind_and_listen(ep); ec)
            return plexus::detail::unexpected(detail::map_error(ec));
        m_listening = true;
        return plexus::io::bound_endpoint{ep, m_acceptor.bound_port(), true};
    }

    void set_accept_config(const plexus::io::accept_config &)
    {
    }

    // A dial while the view set is full is refused off the call without opening a socket. Otherwise the dial completes or
    // fails from poll(), at the latest when lwIP gives up its SYN retransmissions.
    void dial(const plexus::io::endpoint &ep, plexus::io::dial_token token = {})
    {
        if(m_views.full())
            return m_dialer.refuse(ep, plexus::io::io_error::would_block, token);
        m_dialer.dial(ep, token);
    }

    void cancel_dial(const plexus::io::endpoint &ep, plexus::io::dial_token token = {})
    {
        m_dialer.cancel(ep, token);
    }

    // The views are non-owning and cleared on close, so poll-all never touches a dangling one. Every view is polled under
    // both policies, and a channel its receive task serves only retries its stalled send there.
    void poll()
    {
        if(m_listening)
            detail::accept_pending(*this);
        m_dialer.complete_each([this](Socket socket, const plexus::io::endpoint &ep, plexus::io::dial_token token) { deliver_dialed(std::move(socket), ep, token); });
        m_views.poll_each([](channel_type &ch) { ch.poll(); });
    }

    // The shed total folded over the LIVE views only (a closed channel drops out of the set).
    std::size_t dropped()
    {
        std::size_t total = 0;
        m_views.poll_each([&total](channel_type &ch) { total += ch.dropped(); });
        return total;
    }

    // on_closed is posted behind every dial failure already posted, so it is the transport's last event.
    void close()
    {
        m_dialer.abort_all();
        m_acceptor.close();
        m_listening = false;
        this->notify_closed();
    }

private:
    freertos_executor &m_executor;
    Acceptor m_acceptor;
    detail::lwip_channel_views<channel_type, MaxClients> m_views;
    detail::lwip_dialer<Socket, MaxClients> m_dialer;
    std::optional<rx_task_options> m_rx_task;
    bool m_listening;
    detail::lwip_channel_settings m_channel_settings;

    // The set can still fill while a connect is pending (an accept can fill it). A dialed channel past a full set
    // would never be polled, so the dial fails and its socket closes, as it does when adopt cannot set the channel up.
    void deliver_dialed(Socket socket, const plexus::io::endpoint &ep, plexus::io::dial_token token)
    {
        if(m_views.full())
            return m_dialer.report(ep, plexus::io::io_error::would_block, token);
        if(!this->dialed_sink())
            return;
        auto ch = detail::adopt(*this, std::move(socket), ep);
        if(!ch)
            return m_dialer.report(ep, plexus::io::io_error::unknown, token);
        this->dialed_sink()(std::move(ch), ep, token);
    }

    template<typename T>
    friend void detail::accept_pending(T &);
    template<typename T, typename S>
    friend std::unique_ptr<typename T::channel_type> detail::adopt(T &, S, const plexus::io::endpoint &);
};

}

static_assert(plexus::io::transport_backend<plexus::freertos::lwip_transport<plexus::freertos::detail::null_stream_socket>,
                                            plexus::freertos::lwip_policy<plexus::freertos::detail::null_stream_socket>>,
              "lwip_transport must satisfy transport_backend — check the listen/dial/on_* surface");

#endif
