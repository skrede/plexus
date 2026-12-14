#include "test_known_peer_pruning_common.h"

#include "plexus/publisher.h"
#include "plexus/subscriber.h"

#include "plexus/testing/inspect.h"

#include <catch2/catch_test_macros.hpp>

#include <span>
#include <array>
#include <cstddef>
#include <optional>

using namespace known_peer_pruning_fixture;

TEST_CASE("known peers: a peer that dialed in with no card still receives a later subscriber's demand", "[node][known_peers]")
{
    host h;
    inproc_node b{h.ex, h.db, h.id_b, h.tb, make_opts()};
    h.a.listen({"inproc", "host-a:5000"});
    plexus::publisher<> p{b, "pruning/dialed"};
    b.dial({"inproc", "host-a:5000"});
    REQUIRE(run_until(h.ex, [&] { return h.a_sees_b(); }, 2s));
    REQUIRE_FALSE(plexus::testing::inspect(h.a).engine().awareness().routes().peers().contains(h.id_b));

    std::size_t delivered = 0;
    plexus::subscriber<> s{h.a, "pruning/dialed", [&](std::span<const std::byte>) { ++delivered; }};
    h.ex.drain();
    REQUIRE(remembers(h.a, h.id_b, "pruning/dialed"));

    const std::array<std::byte, 1> payload{std::byte{0x2A}};
    p.publish(payload);
    h.ex.drain();
    REQUIRE(delivered == 1);
}

TEST_CASE("known peers: retiring a subscriber after a dialed-in peer left leaves no demand to replay", "[node][known_peers]")
{
    host h;
    std::optional<plexus::subscriber<>> s;
    {
        inproc_node b{h.ex, h.db, h.id_b, h.tb, make_opts()};
        h.a.listen({"inproc", "host-a:5000"});
        b.dial({"inproc", "host-a:5000"});
        REQUIRE(run_until(h.ex, [&] { return h.a_sees_b(); }, 2s));
        s.emplace(h.a, "pruning/left", [](std::span<const std::byte>) {});
        h.ex.drain();
        REQUIRE(remembers(h.a, h.id_b, "pruning/left"));
        b.close();
        REQUIRE(run_until(h.ex, [&] { return !h.a_sees_b(); }, 2s));
    }

    s.reset();
    h.ex.drain();
    REQUIRE_FALSE(remembers(h.a, h.id_b, "pruning/left"));
}
