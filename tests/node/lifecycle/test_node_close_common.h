#ifndef HPP_GUARD_TESTS_NODE_LIFECYCLE_TEST_NODE_CLOSE_COMMON_H
#define HPP_GUARD_TESTS_NODE_LIFECYCLE_TEST_NODE_CLOSE_COMMON_H

#include "test_node_close_transports.h"

#include "plexus/node.h"
#include "plexus/node_options.h"

#include "plexus/io/endpoint.h"
#include "plexus/io/endpoint_id.h"
#include "plexus/io/intra_node_transport.h"

#include "plexus/inproc/inproc_bus.h"
#include "plexus/inproc/inproc_policy.h"
#include "plexus/inproc/inproc_channel.h"
#include "plexus/inproc/inproc_executor.h"
#include "plexus/inproc/inproc_transport.h"

#include "plexus/discovery/discovery.h"
#include "plexus/discovery/static_discovery.h"

#include "plexus/testing/inspect.h"

#include <catch2/catch_test_macros.hpp>

#include <chrono>
#include <string>
#include <cstddef>
#include <cstdint>
#include <stdexcept>

namespace node_close_fixture {

using plexus::io::endpoint;
using plexus::inproc::inproc_bus;
using plexus::inproc::inproc_policy;
using plexus::inproc::inproc_channel;
using plexus::inproc::inproc_executor;
using plexus::inproc::inproc_transport;

class counting_discovery final : public plexus::discovery::discovery
{
public:
    explicit counting_discovery(bool throws_on_stop = false)
            : m_throws(throws_on_stop)
            , m_stops(0)
            , m_deliveries(0)
            , m_inner({})
    {
    }

    bool advertise(const plexus::discovery::service_info &service) override
    {
        return m_inner.advertise(service);
    }

    void browse(const resolved_callback &on_resolved) override
    {
        m_inner.browse(
                [this, on_resolved](const plexus::discovery::service_info &service)
                {
                    ++m_deliveries;
                    on_resolved(service);
                });
    }

    void stop() override
    {
        ++m_stops;
        m_inner.stop();
        if(m_throws)
            throw std::runtime_error("discovery stop failed");
    }

    std::int32_t stops() const noexcept
    {
        return m_stops;
    }

    std::int32_t deliveries() const noexcept
    {
        return m_deliveries;
    }

private:
    bool m_throws;
    std::int32_t m_stops;
    std::int32_t m_deliveries;
    plexus::discovery::static_discovery m_inner;
};

using dialer_node   = plexus::node<inproc_policy, deferred_dial_transport>;
using listener_node = plexus::node<inproc_policy, inproc_transport<>>;
using composed_node = plexus::node<inproc_policy, plexus::io::intra_node_transport<inproc_policy>, recording_member>;

inline constexpr std::chrono::milliseconds k_backoff{2};

inline plexus::node_id make_id(std::uint8_t seed)
{
    plexus::node_id id{};
    id[0] = std::byte{seed};
    return id;
}

inline plexus::node_options make_opts()
{
    plexus::node_options opts;
    opts.reconnect   = plexus::io::reconnect_options{k_backoff, k_backoff * 2, std::nullopt, std::nullopt};
    opts.redial_seed = 0xC0FFEEu;
    return opts;
}

template<typename Node>
void close_or_fail(Node &node)
{
    if constexpr(requires { node.close(); })
        node.close();
    else
        FAIL("the node has no close()");
}

// A dials B's listen endpoint; neither discovers the other, so the dialed slot is the only route between them.
struct close_net
{
    inproc_bus<> bus;
    inproc_executor<> ex;
    deferred_dial_transport ta;
    inproc_transport<> tb;
    counting_discovery disc_a;
    counting_discovery disc_b;
    endpoint ep_a;
    endpoint ep_b;
    plexus::node_id dialed_slot;
    dialer_node a;
    listener_node b;

    close_net()
            : ex{bus}
            , ta(ex, bus)
            , tb{ex, bus}
            , ep_a{"inproc", "host-a:5000"}
            , ep_b{"inproc", "host-b:6000"}
            , dialed_slot{plexus::io::endpoint_id(ep_b)}
            , a{ex, disc_a, make_id(0x0A), ta, make_opts()}
            , b{ex, disc_b, make_id(0x0B), tb, make_opts()}
    {
        a.listen(ep_a);
        b.listen(ep_b);
    }

    void connect()
    {
        a.dial(ep_b);
        ex.drain();
        REQUIRE(plexus::testing::inspect(a).engine().sessions().directory().is_connected(dialed_slot));
        REQUIRE(b_sessions() == 1);
    }

    std::size_t b_sessions()
    {
        std::size_t n = 0;
        plexus::testing::inspect(b).engine().sessions().registry().for_each_connected([&n](const plexus::node_id &, auto &) { ++n; });
        return n;
    }

    std::size_t live_channels() const
    {
        std::size_t n = 0;
        for(std::uint32_t key = 0; key < 256; ++key)
            n += bus.key_for({"inproc", std::to_string(key)}) != 0 ? 1 : 0;
        return n;
    }

    // The key the bus mints next: two calls one apart mean no channel was minted between them.
    std::uint64_t mint_key()
    {
        inproc_channel<> probe{ex};
        return std::stoull(probe.local_endpoint().address);
    }

    void run_for(std::chrono::milliseconds span)
    {
        const auto until = std::chrono::steady_clock::now() + span;
        while(std::chrono::steady_clock::now() < until)
            ex.step();
    }
};

}

#endif
