#ifndef HPP_GUARD_TESTS_NODE_SELF_ROUTE_TEST_SELF_LOOPBACK_MIXED_MEMBER_H
#define HPP_GUARD_TESTS_NODE_SELF_ROUTE_TEST_SELF_LOOPBACK_MIXED_MEMBER_H

#include "plexus/io/endpoint.h"
#include "plexus/io/io_error.h"
#include "plexus/io/dial_token.h"
#include "plexus/io/accept_config.h"
#include "plexus/io/bound_endpoint.h"
#include "plexus/io/transport_selector.h"

#include "plexus/inproc/inproc_bus.h"
#include "plexus/inproc/inproc_channel.h"
#include "plexus/inproc/inproc_executor.h"
#include "plexus/inproc/inproc_transport.h"

#include "plexus/detail/compat.h"

#include "plexus/testing/closed_once.h"

#include <span>
#include <array>
#include <memory>
#include <utility>
#include <string_view>

namespace plexus_test_mixed {

using plexus::inproc::inproc_bus;
using plexus::inproc::inproc_channel;
using plexus::inproc::inproc_executor;
using plexus::inproc::inproc_transport;

// A mux member presenting the remote (network) tier over the deterministic inproc bus: it serves a
// DISTINCT scheme ("tcp") from intra_node's "inproc", so the two compose with no scheme collision.
// It forwards every transport verb to an inner inproc_transport; the bus keys listeners on the full
// endpoint, scheme-agnostic, so a "tcp"-scheme dial rendezvous with a "tcp"-scheme listen.
class remote_bus_member
{
public:
    using channel_type = inproc_channel<>;

    static constexpr std::array<std::string_view, 1> k_schemes{"tcp"};
    static constexpr std::span<const std::string_view> mux_schemes{k_schemes};
    static constexpr plexus::io::transport_kind mux_tier = plexus::io::transport_kind::remote;

    remote_bus_member(inproc_executor<> &exec, inproc_bus<> &bus)
            : m_inner(exec, bus)
            , m_closed()
    {
    }

    plexus::io::listen_result listen(const plexus::io::endpoint &ep)
    {
        return m_inner.listen(ep);
    }

    void dial(const plexus::io::endpoint &ep, plexus::io::dial_token token = {})
    {
        m_inner.dial(ep, token);
    }

    void cancel_dial(const plexus::io::endpoint &ep, plexus::io::dial_token token = {})
    {
        m_inner.cancel_dial(ep, token);
    }

    void close()
    {
        m_inner.close();
        m_closed.fire();
    }

    void set_accept_config(const plexus::io::accept_config &cfg)
    {
        m_inner.set_accept_config(cfg);
    }

    void on_closed(plexus::detail::move_only_function<void()> cb)
    {
        m_closed.install(std::move(cb));
    }

    void on_accepted(plexus::detail::move_only_function<void(std::unique_ptr<channel_type>)> cb)
    {
        m_inner.on_accepted(std::move(cb));
    }

    void on_dialed(plexus::detail::move_only_function<void(std::unique_ptr<channel_type>, const plexus::io::endpoint &, plexus::io::dial_token)> cb)
    {
        m_inner.on_dialed(std::move(cb));
    }

    void on_dial_failed(plexus::detail::move_only_function<void(const plexus::io::endpoint &, plexus::io::io_error, plexus::io::dial_token)> cb)
    {
        m_inner.on_dial_failed(std::move(cb));
    }

    void on_error(plexus::detail::move_only_function<void(plexus::io::io_error)> cb)
    {
        m_inner.on_error(std::move(cb));
    }

private:
    inproc_transport<> m_inner;
    plexus::testing::closed_once m_closed;
};

}

#endif
