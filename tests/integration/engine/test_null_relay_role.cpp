#include "test_routing_engine_inproc_common.h"

#include "plexus/io/route_options.h"

#include "plexus/io/detail/null_relay_role.h"

#include "plexus/testing/inspect.h"

#include <catch2/catch_test_macros.hpp>

#include <chrono>
#include <utility>
#include <type_traits>

using namespace routing_inproc_fixture;

// null_relay_symbol_guard.cmake reads this binary, so it must instantiate leaf engines only.
static_assert(std::is_same_v<decltype(std::declval<engine &>().awareness().relay()), plexus::io::detail::null_relay_role &>);

TEST_CASE("leaf engine: connects, ticks and forgets a declining peer while holding no relay state", "[integration][routing][inproc][relay]")
{
    manual_clock::reset();
    two_node net;
    net.discovery.announce(net.a, net.id_b, net.ep_b);
    net.discovery.announce(net.b, net.id_a, net.ep_a);
    net.a.links().reach_peer(net.id_b);
    net.drive();
    REQUIRE(net.a.sessions().directory().is_connected(net.id_b));

    net.b.set_route_usage(plexus::io::route_usage::never);
    net.advance(std::chrono::milliseconds(250));
    REQUIRE(net.a.sessions().directory().is_connected(net.id_b));
    REQUIRE_FALSE(net.a.awareness().relay().declines(net.id_b));
    REQUIRE_FALSE(net.a.awareness().relay().reports(net.id_b));
    REQUIRE(net.a.awareness().relay().reported_count() == 0);

    net.a.forget(net.id_b);
    net.drive();
    REQUIRE_FALSE(net.a.awareness().routes().peers().contains(net.id_b));
    REQUIRE(net.a.awareness().relay().reported_count() == 0);
}
