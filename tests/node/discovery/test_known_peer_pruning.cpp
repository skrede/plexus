#include "test_known_peer_pruning_common.h"

#include "plexus/subscriber.h"

#include "plexus/testing/inspect.h"

#include <catch2/catch_test_macros.hpp>

#include <span>
#include <cstddef>

using namespace known_peer_pruning_fixture;

TEST_CASE("known peers: a peer whose awareness aged out gets no demand from a later subscriber", "[node][known_peers]")
{
    host h;
    h.da.announce(card_of(h.id_b));
    REQUIRE(plexus::testing::inspect(h.a).engine().awareness().routes().peers().contains(h.id_b));
    REQUIRE(run_until(h.ex, [&] { return !plexus::testing::inspect(h.a).engine().awareness().routes().peers().contains(h.id_b); }, 5s));

    plexus::subscriber<> s{h.a, "pruning/aged", [](std::span<const std::byte>) {}};
    h.ex.drain();
    REQUIRE_FALSE(h.a_sees_b());
    REQUIRE_FALSE(remembers(h.a, h.id_b, "pruning/aged"));
}

TEST_CASE("known peers: a goodbye removes the peer from the demand targets", "[node][known_peers]")
{
    host h;
    h.da.announce(card_of(h.id_b));
    h.da.goodbye(card_of(h.id_b));
    REQUIRE_FALSE(plexus::testing::inspect(h.a).engine().awareness().routes().peers().contains(h.id_b));

    plexus::subscriber<> s{h.a, "pruning/goodbye", [](std::span<const std::byte>) {}};
    h.ex.drain();
    REQUIRE_FALSE(remembers(h.a, h.id_b, "pruning/goodbye"));
}
