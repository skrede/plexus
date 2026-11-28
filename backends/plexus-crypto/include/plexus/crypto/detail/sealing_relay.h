#ifndef HPP_GUARD_PLEXUS_CRYPTO_DETAIL_SEALING_RELAY_H
#define HPP_GUARD_PLEXUS_CRYPTO_DETAIL_SEALING_RELAY_H

#include "plexus/io/endpoint.h"
#include "plexus/io/io_error.h"

#include "plexus/detail/compat.h"

#include <span>
#include <cstddef>
#include <cstdint>
#include <utility>

namespace plexus::crypto::detail {

// The lower an authenticated_channel runs over: it sends through the borrowed inner channel, but its owner feeds it
// deliveries through deliver(), so constructing the authenticated_channel never registers on the inner.
template<typename Inner>
class sealing_relay
{
public:
    explicit sealing_relay(Inner &inner)
            : m_inner(inner)
            , m_on_data_cb()
    {
    }

    void send(std::span<const std::byte> bytes)
    {
        m_inner.send(bytes);
    }

    void close()
    {
        m_inner.close();
    }

    io::endpoint remote_endpoint() const
    {
        return m_inner.remote_endpoint();
    }

    void on_data(plexus::detail::move_only_function<void(std::span<const std::byte>)> cb)
    {
        m_on_data_cb = std::move(cb);
    }

    void deliver(std::span<const std::byte> bytes)
    {
        if(m_on_data_cb)
            m_on_data_cb(bytes);
    }

    void on_closed(plexus::detail::move_only_function<void()> cb)
    {
        m_inner.on_closed(std::move(cb));
    }

    void on_error(plexus::detail::move_only_function<void(io::io_error)> cb)
    {
        m_inner.on_error(std::move(cb));
    }

    std::size_t backpressured() const
        requires requires(const Inner &i) { i.backpressured(); }
    {
        return m_inner.backpressured();
    }

    std::uint64_t scheduler_key() const
        requires requires(const Inner &i) { i.scheduler_key(); }
    {
        return m_inner.scheduler_key();
    }

private:
    Inner &m_inner;
    plexus::detail::move_only_function<void(std::span<const std::byte>)> m_on_data_cb;
};

}

#endif
