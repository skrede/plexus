#include "support/alloc_counter.h"

#include "plexus/node.h"
#include "plexus/node_options.h"
#include "plexus/node_statistics.h"

#include "plexus/inproc/inproc_bus.h"
#include "plexus/inproc/inproc_policy.h"
#include "plexus/inproc/inproc_executor.h"
#include "plexus/inproc/inproc_transport.h"

#include "plexus/discovery/static_discovery.h"

#include "plexus/graph/topic_record.h"

#include "plexus/wire/subscribe.h"

#include "plexus/testing/inspect.h"

#include <catch2/catch_test_macros.hpp>

#include <string>
#include <cstddef>
#include <cstdint>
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

struct single_node
{
    inproc_bus<> bus;
    inproc_executor<> ex{bus};
    inproc_transport<> transport{ex, bus};
    plexus::discovery::static_discovery disc{{}};
    inproc_node node{ex, disc, make_id(0x01), transport, plexus::node_options{}};
};

bool all_zero(const plexus::io::fallback_counts &counts)
{
    return std::ranges::all_of(counts, [](std::uint64_t n) { return n == 0; });
}

}

TEST_CASE("statistics: a fresh node reports every counter at zero", "[node][statistics]")
{
    single_node n;

    const plexus::node_statistics stats = n.node.statistics();
    REQUIRE(stats.topic_truncations == 0);
    REQUIRE(stats.topics_dropped == 0);
    REQUIRE(all_zero(stats.same_host_fallbacks));
    REQUIRE(stats.object_dispatch_mismatch == 0);
    REQUIRE(stats.graph_generation == 0);
    REQUIRE(stats.reported_dropped == 0);
    REQUIRE(stats.forward_rpc_dropped == 0);
}

TEST_CASE("statistics: a clipped type name counts one truncation and advances the graph generation", "[node][statistics]")
{
    single_node n;
    const std::uint64_t before = n.node.statistics().graph_generation;

    const std::string name(plexus::wire::detail::k_max_type_name + 1, 'x');
    plexus::testing::inspect(n.node).engine().awareness().note_local_topic("sensor/imu", name, 7, plexus::graph::topic_role::publisher);

    const plexus::node_statistics stats = n.node.statistics();
    REQUIRE(stats.topic_truncations == 1);
    REQUIRE(stats.topics_dropped == 0);
    REQUIRE(stats.graph_generation > before);
}

TEST_CASE("statistics: reading the aggregate allocates nothing", "[node][statistics]")
{
    single_node n;

    const std::size_t before            = plexus::testing::alloc_count();
    const plexus::node_statistics stats = n.node.statistics();
    const std::size_t after             = plexus::testing::alloc_count();

    REQUIRE(stats.topic_truncations == 0);
    REQUIRE(after - before == 0);
}
