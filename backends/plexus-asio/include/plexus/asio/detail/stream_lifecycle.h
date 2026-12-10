#ifndef HPP_GUARD_PLEXUS_ASIO_DETAIL_STREAM_LIFECYCLE_H
#define HPP_GUARD_PLEXUS_ASIO_DETAIL_STREAM_LIFECYCLE_H

#include "plexus/asio/detail/asio_error_map.h"
#include "plexus/asio/detail/stream_consumer_hooks.h"

#include "plexus/asio/asio_timer.h"

#include "plexus/stream/stream_inbound.h"

#include "plexus/wire/close_cause.h"

#include "plexus/io/detail/pending_ops.h"
#include "plexus/io/detail/close_notification.h"

#include "plexus/detail/compat.h"

#include <asio/post.hpp>
#include <asio/error.hpp>
#include <asio/io_context.hpp>

#include <cstddef>
#include <utility>
#include <system_error>

namespace plexus::asio::detail {

// Closing runs once and nothing begins after it. The count closes first, holding the inbound as one operation until
// its own waits settle, so on_closed is posted by whichever aborted completion of the teardown drains it last.
template<typename Traits, typename Stream, typename Bootstrap, typename Egress>
class stream_lifecycle
{
    using inbound_type = stream::stream_inbound<asio_timer, ::asio::io_context &>;

public:
    stream_lifecycle(::asio::io_context &io, Stream &stream, inbound_type &inbound, Bootstrap &bootstrap, Egress &egress, stream_consumer_hooks &hooks, bool &reading)
            : m_open(false)
            , m_reading(reading)
            , m_egress(egress)
            , m_stream(stream)
            , m_bootstrap(bootstrap)
            , m_inbound(inbound)
            , m_io(io)
            , m_ops()
            , m_hooks(hooks)
            , m_closed()
    {
        m_ops.on_settled([this] { notify_closed(); });
        m_inbound.on_protocol_close([this](wire::close_cause cause) { protocol_close(cause); });
    }

    stream_lifecycle(const stream_lifecycle &)            = delete;
    stream_lifecycle &operator=(const stream_lifecycle &) = delete;

    void begin_op() noexcept
    {
        m_ops.begin();
    }

    void end_op()
    {
        m_ops.end();
    }

    std::size_t outstanding() const noexcept
    {
        return m_ops.count();
    }

    bool closing() const noexcept
    {
        return m_ops.closing();
    }

    bool is_open() const noexcept
    {
        return m_open;
    }

    void open() noexcept
    {
        m_open = true;
    }

    void mark_open() noexcept
    {
        m_open = !m_ops.closing();
    }

    void on_closed(plexus::detail::move_only_function<void()> cb)
    {
        m_closed.install(std::move(cb));
        notify_closed();
    }

    void fail(const std::error_code &ec)
    {
        if(ec == ::asio::error::operation_aborted || !m_open)
            return;
        close_with(
                [this, mapped = map_error(ec)]
                {
                    if(auto on_error = m_hooks.take_on_error())
                        on_error(mapped);
                    m_egress.close();
                });
    }

    void close()
    {
        close_with([this] { m_egress.abandon(); });
    }

    void teardown()
    {
        m_ops.on_settled({});
        m_inbound.shutdown();
        shutdown_socket();
        m_bootstrap.reset();
    }

private:
    bool m_open;
    bool &m_reading;
    Egress &m_egress;
    Stream &m_stream;
    Bootstrap &m_bootstrap;
    inbound_type &m_inbound;
    ::asio::io_context &m_io;
    io::detail::pending_ops m_ops;
    stream_consumer_hooks &m_hooks;
    io::detail::close_notification m_closed;

    // A wire protocol violation fires the protocol-close seam and closes (on_closed only), never on_error.
    void protocol_close(wire::close_cause cause)
    {
        if(auto on_protocol_close = m_hooks.take_on_protocol_close())
            on_protocol_close(cause);
        close();
    }

    void notify_closed()
    {
        if(m_ops.settled())
            m_closed.notify([&io = m_io](auto closure) { ::asio::post(io, std::move(closure)); });
    }

    void shutdown_socket()
    {
        auto &sock = Traits::lowest_layer(m_stream);
        if(!sock.is_open())
            return;
        std::error_code ec;
        Traits::shutdown(sock, ec);
        (void)sock.close(ec);
        m_open    = false;
        m_reading = false;
    }

    template<typename BeforeTeardown>
    void close_with(BeforeTeardown before_teardown)
    {
        if(m_ops.closing())
            return;
        m_open = false;
        m_ops.begin();
        m_ops.close();
        before_teardown();
        m_inbound.pending().on_settled([&ops = m_ops] { ops.end(); });
        m_inbound.shutdown();
        shutdown_socket();
        // A transport that must hear the close rides the bootstrap, because on_closed belongs to the channel's owner.
        if constexpr(requires { m_bootstrap.shut_down(); })
            m_bootstrap.shut_down();
        m_hooks.clear();
    }
};

}

#endif
