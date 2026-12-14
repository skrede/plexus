#include "plexus/testing/inspect.h"

#include "plexus/node.h"
#include "plexus/node_options.h"

#include "plexus/inproc/inproc_bus.h"
#include "plexus/inproc/inproc_policy.h"
#include "plexus/inproc/inproc_executor.h"
#include "plexus/inproc/inproc_transport.h"

#include "plexus/discovery/static_discovery.h"

#include <catch2/catch_test_macros.hpp>

#include <cstddef>
#include <cstdint>
#include <utility>
#include <type_traits>

namespace {

using plexus::inproc::inproc_bus;
using plexus::inproc::inproc_policy;
using plexus::inproc::inproc_executor;
using plexus::inproc::inproc_transport;

using inproc_node = plexus::node<inproc_policy, inproc_transport<>>;
using engine_type = plexus::testing::engine_t<inproc_node>;

struct host
{
    inproc_bus<> bus;
    inproc_executor<> ex{bus};
    inproc_transport<> transport{ex, bus};
    plexus::discovery::static_discovery disc{{}};
};

plexus::node_id make_id(std::uint8_t seed)
{
    plexus::node_id id{};
    id[0] = std::byte{seed};
    return id;
}

std::uint32_t known_count(const engine_type &engine)
{
    std::uint32_t count = 0;
    engine.awareness().routes().peers().for_each([&](const plexus::node_id &, const plexus::io::endpoint &) { ++count; });
    return count;
}

}

static_assert(!std::is_default_constructible_v<plexus::detail::inspection_key>);
static_assert(std::is_same_v<decltype(plexus::testing::inspect(std::declval<inproc_node &>()).engine()), engine_type &>);
static_assert(std::is_same_v<decltype(plexus::testing::inspect(std::declval<const inproc_node &>()).engine()), const engine_type &>);

TEST_CASE("inspect reaches a node's engine, empty before any peer", "[testing][inspect]")
{
    host h;
    inproc_node n{h.ex, h.disc, make_id(0xA1), h.transport, plexus::node_options{}};

    REQUIRE(known_count(plexus::testing::inspect(n).engine()) == 0);
}

TEST_CASE("inspect of a const node reaches the same engine", "[testing][inspect]")
{
    host h;
    inproc_node n{h.ex, h.disc, make_id(0xB2), h.transport, plexus::node_options{}};

    REQUIRE(&plexus::testing::inspect(std::as_const(n)).engine() == &plexus::testing::inspect(n).engine());
}
