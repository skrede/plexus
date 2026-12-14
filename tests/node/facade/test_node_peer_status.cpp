#include "support/alloc_counter.h"

#include "plexus/node.h"
#include "plexus/peer_status.h"
#include "plexus/node_options.h"

#include "plexus/inproc/inproc_bus.h"
#include "plexus/inproc/inproc_policy.h"
#include "plexus/inproc/inproc_executor.h"
#include "plexus/inproc/inproc_transport.h"

#include "plexus/discovery/static_discovery.h"

#include "plexus/testing/inspect.h"

#include <catch2/catch_test_macros.hpp>

#include <span>
#include <array>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <optional>
#include <algorithm>

namespace {

using plexus::inproc::inproc_bus;
using plexus::inproc::inproc_executor;
using plexus::inproc::inproc_policy;
using plexus::inproc::inproc_transport;

using inproc_node = plexus::node<inproc_policy, inproc_transport<>>;

plexus::node_id make_id(std::uint8_t seed)
{
    plexus::node_id id{};
    id[0] = std::byte{seed};
    return id;
}

// Only node a dials, so the pair converges on one session.
plexus::node_options make_opts(bool eager)
{
    plexus::node_options opts;
    opts.reconnect    = plexus::io::reconnect_options{std::chrono::milliseconds(50), std::chrono::milliseconds(2000), std::nullopt, std::nullopt};
    opts.redial_seed  = 0xC0FFEEu;
    opts.dial_eagerly = eager;
    return opts;
}

struct node_pair
{
    inproc_bus<> bus;
    inproc_executor<> ex{bus};
    inproc_transport<> ta{ex, bus};
    inproc_transport<> tb{ex, bus};
    plexus::discovery::static_discovery disc{{}};

    plexus::node_id id_a{make_id(0x0A)};
    plexus::node_id id_b{make_id(0x0B)};
    plexus::node_id id_c{make_id(0x0C)};

    inproc_node a{ex, disc, id_a, ta, make_opts(true)};
    inproc_node b{ex, disc, id_b, tb, make_opts(false)};

    void connect()
    {
        a.listen({"inproc", "host-a:5000"});
        b.listen({"inproc", "host-b:6000"});
        ex.drain();
    }

    // A peer b knows of but never dials, since b does not dial eagerly.
    void seed_unconnected_peer()
    {
        plexus::testing::inspect(b).engine().note_peer(id_c, {"inproc", "host-c:7000"});
    }
};

// The dialer sees an accepting peer's close only when a timer fires, and draining stops before a timer is due.
template<typename Pred>
bool step_until(inproc_executor<> &ex, Pred done)
{
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(5);
    while(!done() && std::chrono::steady_clock::now() < deadline)
        ex.step();
    return done();
}

const plexus::peer_status *status_for(std::span<const plexus::peer_status> filled, const plexus::node_id &id)
{
    const auto it = std::ranges::find_if(filled, [&](const plexus::peer_status &s) { return s.id == id; });
    return it == filled.end() ? nullptr : &*it;
}

}

TEST_CASE("peer_status: a connected peer reads connected, with a session and not dead", "[node][peer_status]")
{
    node_pair net;
    net.connect();

    const std::optional<plexus::peer_status> status = net.a.peer(net.id_b);
    REQUIRE(status.has_value());
    REQUIRE(status->id == net.id_b);
    REQUIRE(status->connected);
    REQUIRE(status->has_session);
    REQUIRE_FALSE(status->dead);
}

TEST_CASE("peer_status: the accepting side reads the dialer as connected", "[node][peer_status]")
{
    node_pair net;
    net.connect();

    const std::optional<plexus::peer_status> status = net.b.peer(net.id_a);
    REQUIRE(status.has_value());
    REQUIRE(status->connected);
    REQUIRE(status->has_session);
}

TEST_CASE("peer_status: an id the node does not know has no record", "[node][peer_status]")
{
    node_pair net;
    net.connect();

    REQUIRE_FALSE(net.a.peer(make_id(0x77)).has_value());
}

TEST_CASE("peer_status: a known peer that was never dialed has no session", "[node][peer_status]")
{
    node_pair net;
    net.connect();
    net.seed_unconnected_peer();

    const std::optional<plexus::peer_status> status = net.b.peer(net.id_c);
    REQUIRE(status.has_value());
    REQUIRE_FALSE(status->connected);
    REQUIRE_FALSE(status->has_session);
    REQUIRE_FALSE(status->dead);
    REQUIRE(status->attempt_count == 0);
}

TEST_CASE("peer_status: a peer that closed stays known but is no longer connected", "[node][peer_status]")
{
    node_pair net;
    net.connect();
    REQUIRE(net.a.peer(net.id_b)->connected);

    net.b.close();
    REQUIRE(step_until(net.ex,
                       [&]
                       {
                           const std::optional<plexus::peer_status> s = net.a.peer(net.id_b);
                           return !s || !s->connected;
                       }));

    const std::optional<plexus::peer_status> status = net.a.peer(net.id_b);
    REQUIRE(status.has_value());
    REQUIRE_FALSE(status->dead);
}

TEST_CASE("peer_status: a dialer that closed leaves the accepting side without a session", "[node][peer_status]")
{
    node_pair net;
    net.connect();

    net.a.close();
    net.ex.drain();

    const std::optional<plexus::peer_status> status = net.b.peer(net.id_a);
    REQUIRE(status.has_value());
    REQUIRE_FALSE(status->connected);
    REQUIRE_FALSE(status->has_session);
    REQUIRE_FALSE(status->dead);
    REQUIRE(status->attempt_count == 0);
}

TEST_CASE("peer_status: peers fills one record per known peer and reports no truncation", "[node][peer_status]")
{
    node_pair net;
    net.connect();
    net.seed_unconnected_peer();

    std::array<plexus::peer_status, 4> buffer{};
    const plexus::graph::snapshot_result result = net.b.peers(buffer);
    REQUIRE(result.count == 2);
    REQUIRE_FALSE(result.truncated);

    const std::span<const plexus::peer_status> filled{buffer.data(), result.count};
    REQUIRE(status_for(filled, net.id_a) != nullptr);
    REQUIRE(status_for(filled, net.id_a)->connected);
    REQUIRE(status_for(filled, net.id_c) != nullptr);
    REQUIRE_FALSE(status_for(filled, net.id_c)->connected);
}

TEST_CASE("peer_status: peers fills to capacity and flags truncation without allocating", "[node][peer_status]")
{
    node_pair net;
    net.connect();
    net.seed_unconnected_peer();

    std::array<plexus::peer_status, 1> buffer{};
    const std::size_t before                    = plexus::testing::alloc_count();
    const plexus::graph::snapshot_result result = net.b.peers(buffer);
    const std::optional<plexus::peer_status> c  = net.b.peer(net.id_c);
    const std::size_t after                     = plexus::testing::alloc_count();

    REQUIRE(result.count == 1);
    REQUIRE(result.truncated);
    REQUIRE(c.has_value());
    REQUIRE(after - before == 0);
}
