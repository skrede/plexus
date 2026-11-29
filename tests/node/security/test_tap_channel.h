#ifndef HPP_GUARD_TESTS_NODE_SECURITY_TEST_TAP_CHANNEL_H
#define HPP_GUARD_TESTS_NODE_SECURITY_TEST_TAP_CHANNEL_H

#include "plexus/node.h"

#include "plexus/crypto/sealing_transport.h"

#include "plexus/io/endpoint.h"
#include "plexus/io/io_error.h"
#include "plexus/io/sealable_channel.h"
#include "plexus/io/decorating_transport.h"

#include "plexus/inproc/inproc_policy.h"
#include "plexus/inproc/inproc_transport.h"

#include "plexus/wire/close_cause.h"

#include "plexus/detail/compat.h"

#include <span>
#include <memory>
#include <vector>
#include <cstddef>
#include <cstdint>
#include <utility>
#include <algorithm>

namespace node_psk_fixture {

inline std::vector<std::vector<std::byte>> &tapped()
{
    static std::vector<std::vector<std::byte>> sends;
    return sends;
}

inline bool tapped_contains(std::span<const std::byte> needle)
{
    return std::ranges::any_of(tapped(), [needle](const std::vector<std::byte> &sent) { return !std::ranges::search(sent, needle).empty(); });
}

// Copies every send into tapped() and forwards the rest. It exposes no object lane, which would carry a message past
// the tap, as a sealing channel exposes none.
template<typename Inner>
class tap_channel
{
public:
    static constexpr bool self_securing = plexus::io::self_securing_channel<Inner>;

    explicit tap_channel(std::unique_ptr<Inner> inner)
            : m_inner(std::move(inner))
    {
    }

    tap_channel(const tap_channel &)            = delete;
    tap_channel &operator=(const tap_channel &) = delete;

    void send(std::span<const std::byte> bytes)
    {
        tapped().emplace_back(bytes.begin(), bytes.end());
        m_inner->send(bytes);
    }

    void close()
    {
        m_inner->close();
    }

    plexus::io::endpoint remote_endpoint() const
    {
        return m_inner->remote_endpoint();
    }

    void on_data(plexus::detail::move_only_function<void(std::span<const std::byte>)> cb)
    {
        m_inner->on_data(std::move(cb));
    }

    void on_closed(plexus::detail::move_only_function<void()> cb)
    {
        m_inner->on_closed(std::move(cb));
    }

    void on_error(plexus::detail::move_only_function<void(plexus::io::io_error)> cb)
    {
        m_inner->on_error(std::move(cb));
    }

    void on_protocol_close(plexus::detail::move_only_function<void(plexus::wire::close_cause)> cb)
    {
        m_inner->on_protocol_close(std::move(cb));
    }

    std::size_t backpressured() const
        requires requires(const Inner &i) { i.backpressured(); }
    {
        return m_inner->backpressured();
    }

    std::uint64_t scheduler_key() const
        requires requires(const Inner &i) { i.scheduler_key(); }
    {
        return m_inner->scheduler_key();
    }

    std::size_t write_queue_capacity() const
        requires requires(const Inner &i) { i.write_queue_capacity(); }
    {
        return m_inner->write_queue_capacity();
    }

    std::size_t max_frame_bytes() const
        requires requires(const Inner &i) { i.max_frame_bytes(); }
    {
        return m_inner->max_frame_bytes();
    }

    template<typename Cb>
    void on_drop(Cb cb)
        requires requires(Inner &i, Cb c) { i.on_drop(std::move(c)); }
    {
        m_inner->on_drop(std::move(cb));
    }

    template<typename Cb>
    void on_wire(Cb cb)
        requires requires(Inner &i, Cb c) { i.on_wire(std::move(c)); }
    {
        m_inner->on_wire(std::move(cb));
    }

private:
    std::unique_ptr<Inner> m_inner;
};

template<typename P>
using tap_policy = plexus::io::decorating_policy<P, tap_channel>;

template<typename T, typename P>
using tap_transport = plexus::io::decorating_transport<T, P, tap_channel>;

// The tap sits under the seal, where it reads what a network observer would.
template<typename T, typename P>
struct sealed_layer
{
    using transport_type = plexus::crypto::sealing_transport<tap_transport<T, P>, tap_policy<P>>;
    using node_type      = plexus::node<plexus::crypto::sealing_policy<tap_policy<P>>, transport_type>;

    tap_transport<T, P> tap;
    transport_type outer;

    explicit sealed_layer(T &inner)
            : tap(inner)
            , outer(tap)
    {
    }
};

template<typename T, typename P>
struct tapped_layer
{
    using node_type = plexus::node<tap_policy<P>, tap_transport<T, P>>;

    tap_transport<T, P> outer;

    explicit tapped_layer(T &inner)
            : outer(inner)
    {
    }
};

using sealed_inproc = sealed_layer<plexus::inproc::inproc_transport<>, plexus::inproc::inproc_policy>;
using tapped_inproc = tapped_layer<plexus::inproc::inproc_transport<>, plexus::inproc::inproc_policy>;

}

#endif
