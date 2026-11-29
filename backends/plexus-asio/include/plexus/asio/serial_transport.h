#ifndef HPP_GUARD_PLEXUS_ASIO_SERIAL_TRANSPORT_H
#define HPP_GUARD_PLEXUS_ASIO_SERIAL_TRANSPORT_H

#include "plexus/asio/serial_policy.h"
#include "plexus/asio/serial_channel.h"

#include "plexus/asio/detail/accept_retry.h"
#include "plexus/asio/detail/asio_error_map.h"
#include "plexus/asio/detail/serial_port_open.h"

#include "plexus/io/endpoint.h"
#include "plexus/io/io_error.h"
#include "plexus/io/transport_backend.h"
#include "plexus/io/transport_selector.h"

#include "plexus/io/detail/retiring_table.h"

#include "plexus/detail/compat.h"

#include <asio/io_context.hpp>

#include <list>
#include <array>
#include <memory>
#include <utility>
#include <string_view>
#include <system_error>

namespace plexus::asio {

// The host serial connector. A UART is point-to-point with no acceptor and serial_port has no async_connect, so
// serial_transport implements transport_backend DIRECTLY and both verbs open the port and deliver a channel: a dial
// once via on_dialed carrying the endpoint, a listen via on_accepted and again, through the acceptor's backoff, each
// time that channel closes. close() stops the re-opening, and each delivered channel owns its open port.
class serial_transport
{
    struct listen_arm
    {
        listen_arm(::asio::io_context &io, const io::endpoint &ep)
                : endpoint(ep)
                , backoff(io)
        {
        }

        io::endpoint endpoint;
        detail::accept_backoff backoff;
    };

public:
    explicit serial_transport(::asio::io_context &io, serial_channel_options opts = {})
            : m_io(io)
            , m_retiring()
            , m_opts(opts)
            , m_listens()
            , m_listening(false)
    {
    }

    serial_transport(const serial_transport &)            = delete;
    serial_transport &operator=(const serial_transport &) = delete;

    void on_accepted(plexus::detail::move_only_function<void(std::unique_ptr<serial_channel>)> cb)
    {
        m_on_accepted_cb = std::move(cb);
    }
    void on_dialed(plexus::detail::move_only_function<void(std::unique_ptr<serial_channel>, const io::endpoint &)> cb)
    {
        m_on_dialed_cb = std::move(cb);
    }
    void on_dial_failed(plexus::detail::move_only_function<void(const io::endpoint &, io::io_error)> cb)
    {
        m_on_dial_failed_cb = std::move(cb);
    }
    void on_error(plexus::detail::move_only_function<void(io::io_error)> cb)
    {
        m_on_error_cb = std::move(cb);
    }

    // An open failure surfaces on_error (a listen carries no endpoint to correlate a failure to).
    void listen(const io::endpoint &ep)
    {
        std::error_code ec;
        auto ch = detail::open_serial_channel(m_io, ep, m_opts, ec);
        if(ec)
            return report_error(detail::map_error(ec));
        m_listening = true;
        deliver_listened(m_listens.emplace_back(m_io, ep), std::move(ch));
    }

    // The dialed endpoint rides back through on_dialed / on_dial_failed so the engine correlates
    // the completion to its slot by endpoint.
    void dial(const io::endpoint &ep)
    {
        std::error_code ec;
        auto ch = detail::open_serial_channel(m_io, ep, m_opts, ec);
        if(ec)
            return report_dial_fail(ep, detail::map_error(ec));
        m_retiring.deliver_or_retire(m_on_dialed_cb, std::move(ch), ep);
    }

    void close()
    {
        m_listening = false;
        for(auto &arm : m_listens)
            arm.backoff.cancel();
    }

    using channel_type = serial_channel;
    static constexpr std::array<std::string_view, 1> mux_schemes{"serial"};
    // A cabled UART crosses the host boundary, so the scheme is remote — the classification
    // transport_selector::select and io::tier_of both assign "serial" (fail-closed on the
    // unrecognized scheme), which is what the multiplexer matches a serial candidate against.
    static constexpr io::transport_kind mux_tier = io::transport_kind::remote;

private:
    ::asio::io_context &m_io;
    io::detail::retiring_table<serial_channel> m_retiring;
    serial_channel_options m_opts;
    // A delivered channel's hook holds its arm by reference, so the arms never move.
    std::list<listen_arm> m_listens;
    bool m_listening;
    plexus::detail::move_only_function<void(std::unique_ptr<serial_channel>)> m_on_accepted_cb;
    plexus::detail::move_only_function<void(std::unique_ptr<serial_channel>, const io::endpoint &)> m_on_dialed_cb;
    plexus::detail::move_only_function<void(const io::endpoint &, io::io_error)> m_on_dial_failed_cb;
    plexus::detail::move_only_function<void(io::io_error)> m_on_error_cb;

    // The hook runs inside the channel's close, so the re-open waits on the backoff and never re-enters the owner's teardown.
    void deliver_listened(listen_arm &arm, std::unique_ptr<serial_channel> ch)
    {
        if(!m_on_accepted_cb)
            return m_retiring.retire(std::move(ch));
        ch->on_shutdown([this, &arm] { rearm(arm); });
        m_on_accepted_cb(std::move(ch));
    }

    void rearm(listen_arm &arm)
    {
        if(m_listening)
            arm.backoff.wait([this, &arm] { reopen(arm); });
    }

    // A device that will not re-open is reported and retried, as an acceptor keeps accepting through errors.
    void reopen(listen_arm &arm)
    {
        if(!m_listening)
            return;
        std::error_code ec;
        auto ch = detail::open_serial_channel(m_io, arm.endpoint, m_opts, ec);
        if(ec)
        {
            report_error(detail::map_error(ec));
            return rearm(arm);
        }
        arm.backoff.reset();
        deliver_listened(arm, std::move(ch));
    }

    void report_dial_fail(const io::endpoint &ep, io::io_error e)
    {
        if(m_on_dial_failed_cb)
            m_on_dial_failed_cb(ep, e);
    }

    void report_error(io::io_error e)
    {
        if(m_on_error_cb)
            m_on_error_cb(e);
    }
};

}

static_assert(plexus::io::transport_backend<plexus::asio::serial_transport, plexus::asio::serial_policy>,
              "serial_transport must satisfy transport_backend — check the listen/dial/on_* surface");

#endif
