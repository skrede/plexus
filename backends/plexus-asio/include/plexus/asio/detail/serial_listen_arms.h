#ifndef HPP_GUARD_PLEXUS_ASIO_DETAIL_SERIAL_LISTEN_ARMS_H
#define HPP_GUARD_PLEXUS_ASIO_DETAIL_SERIAL_LISTEN_ARMS_H

#include "plexus/asio/detail/accept_retry.h"
#include "plexus/asio/detail/asio_error_map.h"
#include "plexus/asio/detail/serial_port_open.h"

#include "plexus/asio/serial_channel.h"

#include "plexus/io/endpoint.h"
#include "plexus/io/io_error.h"

#include "plexus/detail/compat.h"

#include <asio/io_context.hpp>

#include <list>
#include <memory>
#include <cstddef>
#include <cstdint>
#include <utility>
#include <algorithm>
#include <system_error>

namespace plexus::asio::detail {

// A serial transport's listens. Each arm re-opens its device through its backoff whenever the channel it delivered
// closes. Each arm's handle is cleared by its channel's end and the channel's hooks by close(), so neither side reaches
// the other after it ends.
class serial_listen_arms
{
public:
    struct listen_arm
    {
        listen_arm(::asio::io_context &io, std::uint64_t arm_id, const io::endpoint &ep)
                : id(arm_id)
                , endpoint(ep)
                , backoff(io)
                , delivered(nullptr)
        {
        }

        std::uint64_t id;
        io::endpoint endpoint;
        accept_backoff backoff;
        serial_channel *delivered;
    };

    // claimed is asked before each re-open: a device whose channel nobody would take stays closed.
    serial_listen_arms(::asio::io_context &io, const serial_channel_options &opts, plexus::detail::move_only_function<bool()> claimed)
            : m_io(io)
            , m_next_id(1)
            , m_opts(opts)
            , m_arms()
            , m_claimed_cb(std::move(claimed))
            , m_on_error_cb()
            , m_on_accepted_cb()
    {
    }

    serial_listen_arms(const serial_listen_arms &)            = delete;
    serial_listen_arms &operator=(const serial_listen_arms &) = delete;

    void on_accepted(plexus::detail::move_only_function<void(std::unique_ptr<serial_channel>)> cb)
    {
        m_on_accepted_cb = std::move(cb);
    }

    void on_error(plexus::detail::move_only_function<void(io::io_error)> cb)
    {
        m_on_error_cb = std::move(cb);
    }

    listen_arm &add(const io::endpoint &ep)
    {
        return m_arms.emplace_back(m_io, m_next_id++, ep);
    }

    listen_arm *find(std::uint64_t id) noexcept
    {
        auto it = std::ranges::find(m_arms, id, &listen_arm::id);
        return it == m_arms.end() ? nullptr : std::addressof(*it);
    }

    // The hooks go on first, so a channel retired for want of a sink re-arms like any closed one.
    void deliver(listen_arm &arm, std::unique_ptr<serial_channel> ch)
    {
        link(arm, *ch);
        m_on_accepted_cb(std::move(ch));
    }

    static void unlink(listen_arm &arm) noexcept
    {
        arm.delivered = nullptr;
    }

    void close() noexcept
    {
        for(listen_arm &arm : m_arms)
        {
            if(!arm.delivered)
                continue;
            arm.delivered->on_shutdown(nullptr);
            arm.delivered->on_release(nullptr);
        }
        m_arms.clear();
    }

    std::size_t size() const noexcept
    {
        return m_arms.size();
    }

private:
    ::asio::io_context &m_io;
    std::uint64_t m_next_id;
    const serial_channel_options &m_opts;
    std::list<listen_arm> m_arms;
    plexus::detail::move_only_function<bool()> m_claimed_cb;
    plexus::detail::move_only_function<void(io::io_error)> m_on_error_cb;
    plexus::detail::move_only_function<void(std::unique_ptr<serial_channel>)> m_on_accepted_cb;

    // The shutdown hook runs inside the channel's close and the release hook from the destructor of a channel never
    // closed; whichever runs first drops the other, so the arm is unlinked exactly once.
    void link(listen_arm &arm, serial_channel &ch)
    {
        arm.delivered = std::addressof(ch);
        ch.on_release([&arm] { unlink(arm); });
        ch.on_shutdown(
                [this, &arm]
                {
                    unlink(arm);
                    rearm(arm);
                });
    }

    // The hook runs inside the channel's close, so the re-open waits on the backoff and never re-enters the owner's teardown.
    void rearm(listen_arm &arm)
    {
        arm.backoff.wait([this, &arm] { reopen(arm); });
    }

    // A device that will not re-open is reported and retried, as an acceptor keeps accepting through errors. The retry
    // is armed first, so an on_error that closes the transport cancels it.
    void reopen(listen_arm &arm)
    {
        if(!m_claimed_cb())
            return rearm(arm);
        std::error_code ec;
        auto ch = open_serial_channel(m_io, arm.endpoint, m_opts, ec);
        if(ec)
        {
            rearm(arm);
            return report_error(map_error(ec));
        }
        arm.backoff.reset();
        deliver(arm, std::move(ch));
    }

    void report_error(io::io_error e)
    {
        if(m_on_error_cb)
            m_on_error_cb(e);
    }
};

}

#endif
