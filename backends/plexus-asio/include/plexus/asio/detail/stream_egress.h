#ifndef HPP_GUARD_PLEXUS_ASIO_DETAIL_STREAM_EGRESS_H
#define HPP_GUARD_PLEXUS_ASIO_DETAIL_STREAM_EGRESS_H

#include "plexus/asio/detail/stream_consumer_hooks.h"

#include "plexus/wire_bytes.h"

#include "plexus/io/io_error.h"
#include "plexus/io/congestion.h"

#include "plexus/stream/detail/send_queue.h"

#include <asio/write.hpp>
#include <asio/buffer.hpp>

#include <span>
#include <vector>
#include <cstddef>
#include <utility>
#include <system_error>

namespace plexus::asio::detail {

// A write error fails the channel through its public fail(), the verb its bootstrap uses too.
template<typename Channel>
class stream_egress
{
    using send_queue = stream::detail::send_queue;

public:
    stream_egress(Channel &channel, stream_consumer_hooks &hooks, io::congestion congestion, std::size_t capacity)
            : m_queue(make_send_sink(), capacity)
            , m_channel(channel)
            , m_dropped(0)
            , m_congestion(congestion)
            , m_hooks(hooks)
            , m_gather()
    {
    }

    stream_egress(const stream_egress &)            = delete;
    stream_egress &operator=(const stream_egress &) = delete;

    void enqueue(std::span<const std::byte> bytes)
    {
        if(!m_queue.enqueue(bytes))
            on_queue_full();
    }

    void enqueue(wire_bytes<> bytes)
    {
        if(!m_queue.enqueue(std::move(bytes)))
            on_queue_full();
    }

    void enqueue_unit(std::span<wire_bytes<>> nodes)
    {
        if(!m_queue.enqueue_unit(nodes))
            on_queue_full();
    }

    void close()
    {
        m_queue.close();
    }

    // The unsent backlog is abandoned rather than flushed, so its residual counts as dropped, like a shed frame.
    void abandon() noexcept
    {
        m_dropped += m_queue.close_and_drain();
    }

    io::congestion congestion() const noexcept
    {
        return m_congestion;
    }

    std::size_t dropped() const noexcept
    {
        return m_dropped;
    }

    std::size_t queued_bytes() const noexcept
    {
        return m_queue.queued_bytes();
    }

    std::size_t capacity() const noexcept
    {
        return m_queue.capacity();
    }

private:
    send_queue m_queue;
    Channel &m_channel;
    std::size_t m_dropped;
    io::congestion m_congestion;
    stream_consumer_hooks &m_hooks;
    std::vector<::asio::const_buffer> m_gather;

    void on_queue_full()
    {
        if(m_congestion == io::congestion::drop_newest)
        {
            ++m_dropped;
            return;
        }
        m_hooks.raise(io::io_error::would_block);
    }

    // One async_write over the gathered node views, which asio lowers to a single writev/WSASend.
    send_queue::send_sink make_send_sink()
    {
        return [this](send_queue::buffer_sequence views, send_queue::completion done)
        {
            m_gather.clear();
            m_gather.reserve(views.size());
            for(const auto &v : views)
                m_gather.emplace_back(v.data(), v.size());
            m_channel.begin_op();
            ::asio::async_write(m_channel.stream(), m_gather,
                                [this, done = std::move(done)](std::error_code ec, std::size_t) mutable
                                {
                                    m_channel.end_op();
                                    if(ec)
                                        m_channel.fail(ec);
                                    done(!ec);
                                });
        };
    }
};

}

#endif
