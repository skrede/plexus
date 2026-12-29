#ifndef HPP_GUARD_PLEXUS_ASIO_SERIAL_TRANSPORT_H
#define HPP_GUARD_PLEXUS_ASIO_SERIAL_TRANSPORT_H

#include "plexus/asio/serial_policy.h"
#include "plexus/asio/serial_channel.h"

#include "plexus/asio/detail/asio_error_map.h"
#include "plexus/asio/detail/serial_port_open.h"
#include "plexus/asio/detail/serial_listen_arms.h"

#include "plexus/io/endpoint.h"
#include "plexus/io/io_error.h"
#include "plexus/io/dial_token.h"
#include "plexus/io/accept_config.h"
#include "plexus/io/bound_endpoint.h"
#include "plexus/io/transport_backend.h"
#include "plexus/io/transport_selector.h"

#include "plexus/io/detail/pending_ops.h"
#include "plexus/io/detail/retiring_table.h"
#include "plexus/io/detail/transport_sinks.h"

#include "plexus/detail/compat.h"
#include "plexus/detail/expected.h"

#include <asio/post.hpp>
#include <asio/io_context.hpp>

#include <array>
#include <memory>
#include <vector>
#include <cstddef>
#include <cstdint>
#include <utility>
#include <string_view>
#include <system_error>

namespace plexus::asio {

// A UART is point-to-point with no acceptor and serial_port has no async_connect, so both verbs open the port and deliver
// a channel: a dial once via on_dialed, a listen via on_accepted and again, through the acceptor's backoff, each time that
// channel closes. close() stops the re-opening, and each delivered channel owns its open port. on_closed is posted once
// every closure the transport queued has run after close(), so the owner may then destroy the transport.
class serial_transport : protected io::detail::transport_sinks<serial_channel>
{
    using sinks_type = io::detail::transport_sinks<serial_channel>;

    struct pending_dial
    {
        std::uint64_t id;
        io::endpoint target;
        io::dial_token token;
    };

public:
    explicit serial_transport(::asio::io_context &io, serial_channel_options opts = {})
            : sinks_type([&io](plexus::detail::move_only_function<void()> fn) { ::asio::post(io, std::move(fn)); })
            , m_io(io)
            , m_next_dial(1)
            , m_ops()
            , m_opts(opts)
            , m_arms(io, m_opts, [this] { return static_cast<bool>(this->accepted_sink()); })
            , m_pending()
            , m_retiring()
    {
        m_ops.on_settled([this] { this->notify_closed(); });
        m_arms.on_accepted([this](std::unique_ptr<serial_channel> ch) { deliver_or_retire(this->accepted_sink(), std::move(ch)); });
        m_arms.on_error([this](io::io_error e) { this->report_error(e); });
    }

    serial_transport(const serial_transport &)            = delete;
    serial_transport &operator=(const serial_transport &) = delete;

    ~serial_transport()
    {
        m_arms.close();
    }

    using channel_type = serial_channel;
    static constexpr std::array<std::string_view, 1> mux_schemes{"serial"};
    static constexpr io::transport_kind mux_tier = io::transport_kind::remote;

    using sinks_type::on_accepted;
    using sinks_type::on_closed;
    using sinks_type::on_dial_failed;
    using sinks_type::on_dialed;
    using sinks_type::on_error;

    io::listen_result listen(const io::endpoint &ep)
    {
        std::error_code ec;
        auto ch = detail::open_serial_channel(m_io, ep, m_opts, ec);
        if(ec)
            return plexus::detail::unexpected(detail::map_error(ec));
        m_ops.begin();
        this->post([this, id = m_arms.add(ep).id, ch = std::move(ch)]() mutable { deliver_listened(id, std::move(ch)); });
        return io::bound_endpoint{ep, 0, false};
    }

    void dial(const io::endpoint &ep, io::dial_token token = {})
    {
        m_pending.push_back(pending_dial{m_next_dial++, ep, token});
        post_counted([this, dialed = m_pending.back()] { complete_dial(dialed); });
    }

    void cancel_dial(const io::endpoint &ep, io::dial_token token = {})
    {
        settle_pending([&ep, token](const pending_dial &d) { return d.target == ep && d.token == token; });
    }

    void close()
    {
        m_arms.close();
        settle_pending([](const pending_dial &) { return true; });
        m_ops.close();
    }

    void set_accept_config(const io::accept_config &)
    {
    }

    std::size_t listen_arm_count() const noexcept
    {
        return m_arms.size();
    }

private:
    ::asio::io_context &m_io;
    std::uint64_t m_next_dial;
    io::detail::pending_ops m_ops;
    serial_channel_options m_opts;
    detail::serial_listen_arms m_arms;
    std::vector<pending_dial> m_pending;
    io::detail::retiring_table<serial_channel> m_retiring;

    // The count ends before the work runs, because a sink the work reaches may destroy the transport.
    void post_counted(plexus::detail::move_only_function<void()> work)
    {
        m_ops.begin();
        this->post(
                [this, work = std::move(work)]() mutable
                {
                    m_ops.end();
                    work();
                });
    }

    // A listen closed before its channel arrived retires the channel before ending its count, so on_closed follows it.
    void deliver_listened(std::uint64_t id, std::unique_ptr<serial_channel> ch)
    {
        if(detail::serial_listen_arms::listen_arm *arm = m_arms.find(id))
        {
            m_ops.end();
            return m_arms.deliver(*arm, std::move(ch));
        }
        retire(std::move(ch));
        m_ops.end();
    }

    template<typename Sink, typename... Args>
    void deliver_or_retire(Sink &sink, std::unique_ptr<serial_channel> ch, const Args &...args)
    {
        if(!sink)
            return retire(std::move(ch));
        sink(std::move(ch), args...);
    }

    void complete_dial(const pending_dial &dialed)
    {
        if(std::erase_if(m_pending, [&dialed](const pending_dial &d) { return d.id == dialed.id; }) == 0)
            return;
        std::error_code ec;
        auto ch = detail::open_serial_channel(m_io, dialed.target, m_opts, ec);
        if(ec)
            return this->report_dial_failed(dialed.target, detail::map_error(ec), dialed.token);
        deliver_or_retire(this->dialed_sink(), std::move(ch), dialed.target, dialed.token);
    }

    template<typename Match>
    void settle_pending(Match match)
    {
        for(const pending_dial &d : m_pending)
            if(match(d))
                post_counted([this, ended = d] { this->report_dial_failed(ended.target, io::io_error::operation_aborted, ended.token); });
        std::erase_if(m_pending, match);
    }

    void retire(std::unique_ptr<serial_channel> ch)
    {
        m_ops.begin();
        m_retiring.retire(std::move(ch), [this] { m_ops.end(); });
    }
};

}

static_assert(plexus::io::transport_backend<plexus::asio::serial_transport, plexus::asio::serial_policy>,
              "serial_transport must satisfy transport_backend; check the listen/dial/on_* surface");

#endif
