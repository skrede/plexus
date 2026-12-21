#ifndef HPP_GUARD_PLEXUS_ASIO_STREAM_TRANSPORT_H
#define HPP_GUARD_PLEXUS_ASIO_STREAM_TRANSPORT_H

#include "plexus/asio/stream_channel.h"

#include "plexus/asio/detail/dial_deadline.h"
#include "plexus/asio/detail/asio_error_map.h"

#include "plexus/stream/stream_inbound.h"

#include "plexus/io/endpoint.h"
#include "plexus/io/io_error.h"
#include "plexus/io/congestion.h"
#include "plexus/io/accept_config.h"
#include "plexus/io/bound_endpoint.h"
#include "plexus/io/egress_capacity.h"
#include "plexus/io/pending_dial_registry.h"

#include "plexus/io/detail/pending_ops.h"
#include "plexus/io/detail/transport_sinks.h"
#include "plexus/io/detail/transport_congestion.h"

#include "plexus/detail/compat.h"

#include <asio/post.hpp>
#include <asio/io_context.hpp>

#include <chrono>
#include <memory>
#include <cstddef>
#include <utility>
#include <system_error>

namespace plexus::asio {

// The shared connector core for the plaintext stream backends (TCP, AF_UNIX): a Listener for listen + accept plus an
// async-connect dial. A dial sits in the pending table from before its connect, which it counts as an operation of the
// channel, so close() retires a dial still connecting. Each closure the transport or its listener queues is one of its
// operations, so on_closed, posted once the last has run after close(), tells the owner it may destroy the transport.
template<typename Channel, typename Listener, typename Traits>
class stream_transport : protected io::detail::transport_sinks<Channel>
{
    using sinks_type = io::detail::transport_sinks<Channel>;

public:
    using channel_type = Channel;

    stream_transport(const stream_transport &)            = delete;
    stream_transport &operator=(const stream_transport &) = delete;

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

    // Applies to later dials; zero leaves a dial to the OS connect timeout.
    void set_dial_timeout(std::chrono::nanoseconds timeout) noexcept
    {
        m_dial_timeout = timeout;
    }

    void set_accept_config(const io::accept_config &)
    {
    }

    void dial(const io::endpoint &ep)
    {
        std::error_code pec;
        auto target = Traits::parse(ep.address, pec);
        if(pec)
        {
            m_ops.begin();
            return this->post([this, ep] { m_counted_dial_failed_cb(ep, io::io_error::invalid_endpoint); });
        }
        auto ch   = std::make_unique<Channel>(m_io, m_cfg, m_congestion, m_egress_capacity, m_socket_options);
        auto *raw = ch.get();
        m_pending.insert(raw, std::move(ch), ep);
        m_deadline.arm(raw, m_dial_timeout,
                       [this, ep, raw]
                       {
                           if(!m_pending.is_pending(raw))
                               return;
                           m_pending.fail(raw);
                           this->report_dial_failed(ep, io::io_error::timed_out);
                       });
        raw->begin_op();
        m_ops.begin();
        raw->socket().async_connect(target, [this, ep, raw](std::error_code ec) { finish_dial(ep, raw, ec); });
    }

    void cancel_dial(const io::endpoint &ep)
    {
        m_pending.cancel(ep, m_counted_dial_failed_cb,
                         [this](Channel *raw)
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
    ::asio::io_context &m_io;
    // Declared before the listener, whose destruction can end one of its operations.
    io::detail::pending_ops m_ops;
    Listener m_listener;
    stream::stream_inbound_options m_cfg;
    bool m_no_delay;
    io::congestion m_congestion;
    io::egress_capacity m_egress_capacity;
    stream_socket_options m_socket_options;
    io::pending_dial_registry<Channel> m_pending;
    std::chrono::nanoseconds m_dial_timeout;
    detail::dial_deadline<Channel> m_deadline;
    plexus::detail::move_only_function<void(const io::endpoint &, io::io_error)> m_counted_dial_failed_cb;

protected:
    template<typename... ListenerArgs>
    stream_transport(::asio::io_context &io, stream::stream_inbound_options cfg, bool no_delay, io::congestion congestion, io::egress_capacity egress,
                     stream_socket_options socket_options, ListenerArgs &&...largs)
            : sinks_type([&io](plexus::detail::move_only_function<void()> fn) { ::asio::post(io, std::move(fn)); })
            , m_io(io)
            , m_ops()
            , m_listener(std::forward<ListenerArgs>(largs)...)
            , m_cfg(cfg)
            , m_no_delay(no_delay)
            , m_congestion(io::detail::checked_transport_congestion(congestion))
            , m_egress_capacity(egress)
            , m_socket_options(socket_options)
            , m_pending()
            , m_dial_timeout(0)
            , m_deadline(io)
            , m_counted_dial_failed_cb([this](const io::endpoint &ep, io::io_error e) { counted_dial_failed(ep, e); })
    {
        m_ops.on_settled([this] { this->notify_closed(); });
        m_listener.on_accepted([this](std::unique_ptr<Channel> ch) { m_pending.deliver_or_retire(this->accepted_sink(), std::move(ch)); });
        m_listener.on_error([this](io::io_error e) { this->report_error(e); });
    }

    Listener &listener() noexcept
    {
        return m_listener;
    }

    const Listener &listener() const noexcept
    {
        return m_listener;
    }

private:
    // A dial close(), cancel_dial() or its deadline already retired is reported by that path, so its own completion
    // stays silent. The count ends after the channel's, so a retired channel's notification queues ahead of on_closed.
    void finish_dial(const io::endpoint &ep, Channel *raw, std::error_code ec)
    {
        m_deadline.disarm(raw);
        raw->end_op();
        m_ops.end();
        if(!m_pending.is_pending(raw))
            return;
        if(ec)
        {
            m_pending.fail(raw);
            return this->report_dial_failed(ep, detail::map_error(ec));
        }
        auto ch = m_pending.resolve(raw);
        Traits::after_connect(*ch, m_no_delay);
        ch->start_read();
        m_pending.deliver_or_retire(this->dialed_sink(), std::move(ch), ep);
    }

    // A posted refusal, or a retired dial the registry reports in its channel's close notification, ends its operation.
    void counted_dial_failed(const io::endpoint &ep, io::io_error e)
    {
        m_ops.end();
        this->report_dial_failed(ep, e);
    }
};

}

#endif
