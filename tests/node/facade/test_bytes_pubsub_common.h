// End-to-end bytes pub/sub over the node facade, two nodes on a shared inproc bus +
// static_discovery (eager-dialing). It proves byte-identical delivery from a
// publisher.publish to a subscriber callback, the 3-arg message_info path, and the
// standing fan to a peer discovered after the subscriber registers.
#ifndef HPP_GUARD_TESTS_NODE_FACADE_TEST_BYTES_PUBSUB_COMMON_H
#define HPP_GUARD_TESTS_NODE_FACADE_TEST_BYTES_PUBSUB_COMMON_H

#include "plexus/node.h"
#include "plexus/publisher.h"
#include "plexus/subscriber.h"
#include "plexus/node_options.h"

#include "plexus/inproc/inproc_bus.h"
#include "plexus/inproc/inproc_policy.h"
#include "plexus/inproc/inproc_executor.h"
#include "plexus/inproc/inproc_transport.h"

#include "plexus/discovery/static_discovery.h"

#include "plexus/io/message_info.h"

#include "plexus/testing/inspect.h"

#include <catch2/catch_test_macros.hpp>

#include <span>
#include <string>
#include <vector>
#include <cstddef>
#include <cstdint>
#include <optional>

namespace bytes_pubsub_fixture {

using plexus::inproc::inproc_bus;
using plexus::inproc::inproc_policy;
using plexus::inproc::inproc_executor;
using plexus::inproc::inproc_transport;
using plexus::discovery::static_discovery;
using plexus::io::message_info;

using inproc_node       = plexus::node<inproc_policy, inproc_transport<>>;
using inproc_publisher  = plexus::publisher<>;
using inproc_subscriber = plexus::subscriber<>;

inline plexus::node_id make_id(std::uint8_t seed)
{
    plexus::node_id id{};
    id[0] = std::byte{seed};
    return id;
}

// Only the SUBSCRIBER node (A) dials eagerly; the publisher node (B) stays lazy and
// accepts. Both nodes eager over a shared bus would mutually dial into TWO sessions per
// peer (simultaneous connect), double-delivering each publish — single-dialer keeps one.
inline plexus::node_options make_opts(bool eager)
{
    plexus::node_options opts;
    opts.reconnect    = plexus::io::reconnect_options{std::chrono::milliseconds(50), std::chrono::milliseconds(2000), std::nullopt, std::nullopt};
    opts.redial_seed  = 0xC0FFEEu;
    opts.dial_eagerly = eager;
    return opts;
}

inline std::span<const std::byte> as_bytes(const std::string &s)
{
    return {reinterpret_cast<const std::byte *>(s.data()), s.size()};
}

inline std::string to_string(std::span<const std::byte> b)
{
    return std::string{reinterpret_cast<const char *>(b.data()), b.size()};
}

struct net
{
    inproc_bus<> bus;
    inproc_executor<> ex{bus};
    inproc_transport<> ta{ex, bus};
    inproc_transport<> tb{ex, bus};
    static_discovery disc{{}};

    plexus::node_id id_a{make_id(0x0A)};
    plexus::node_id id_b{make_id(0x0B)};

    inproc_node a{ex, disc, id_a, ta, make_opts(/*eager=*/true)};
    inproc_node b{ex, disc, id_b, tb, make_opts(/*eager=*/false)};

    void drive()
    {
        ex.drain();
    }

    // Both nodes listen and discover each other; A's eager dial converges the single
    // connection (B is lazy — it accepts A's dial as an inbound session, which is not
    // keyed under A's id the way is_connected's dialed-slot check reads, so only the
    // dialer's direction is asserted here; delivery over the inbound channel is the
    // real proof).
    void connect()
    {
        a.listen({"inproc", "host-a:5000"});
        b.listen({"inproc", "host-b:6000"});
        drive();
        REQUIRE(plexus::testing::inspect(a).engine().sessions().directory().is_connected(id_b));
    }
};

}

#endif
