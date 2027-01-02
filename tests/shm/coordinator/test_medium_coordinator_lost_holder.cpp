#include "coordinator_lanes.h"

#include "plexus/io/companion_event.h"
#include "plexus/io/upgrade_channel.h"
#include "plexus/io/demand_transition.h"

#include <catch2/catch_test_macros.hpp>

#include <catch2/generators/catch_generators.hpp>

#include <string>
#include <vector>
#include <cstdint>
#include <string_view>

namespace {

using plexus::io::demand_role;
using plexus::io::companion_event;
using plexus::io::demand_transition;
using plexus::testing::lane_end;

// The send of the late offer to one peer ends the sessions of the lost ones.
struct lossy_end : lane_end
{
    lossy_end(std::uint32_t declines, std::string breaking, std::vector<std::string> lost)
            : lane_end(declines)
            , offers()
    {
        c.on_companion_send(
                [this, breaking, lost](std::string_view node_name, std::string_view, companion_event, plexus::io::reader_claim)
                {
                    offers.emplace_back(node_name);
                    if(node_name == breaking)
                        for(const std::string &peer : lost)
                            c.on_peer_dead(peer);
                });
    }

    bool offered(std::string_view peer) const
    {
        return c.offer_for(peer, "alpha") == companion_event::offered;
    }

    void leave(std::string_view peer)
    {
        c.on_edge(peer, "alpha", demand_transition::down, demand_role::publisher);
    }

    std::vector<std::string> offers;
};

}

TEST_CASE("medium_coordinator_lost_holder a peer lost to its own late offer leaves the lane to the others", "[shm][medium_coordinator_lost_holder]")
{
    const std::string lost = GENERATE("a", "b");
    const std::string kept = lost == "a" ? "b" : "a";
    lossy_end p{2, lost, {lost}};
    p.offer("a");
    p.offer("b");
    p.c.on_retry_due();

    CHECK(p.mints == 3);
    CHECK(p.released == 0);
    CHECK(p.offers == std::vector<std::string>{"a", "b"});
    CHECK(p.offered(kept));
    CHECK_FALSE(p.offered(lost));

    p.leave(kept);
    CHECK(p.live == 0);
}

TEST_CASE("medium_coordinator_lost_holder a peer lost to another's late offer is offered nothing and holds nothing", "[shm][medium_coordinator_lost_holder]")
{
    lossy_end p{2, "a", {"b"}};
    p.offer("a");
    p.offer("b");
    p.c.on_retry_due();

    CHECK(p.offers == std::vector<std::string>{"a"});
    CHECK(p.offered("a"));
    CHECK_FALSE(p.offered("b"));

    p.leave("a");
    CHECK(p.live == 0);
}

TEST_CASE("medium_coordinator_lost_holder every peer lost to the first late offer leaves no lane", "[shm][medium_coordinator_lost_holder]")
{
    lossy_end p{2, "a", {"a", "b"}};
    p.offer("a");
    p.offer("b");
    p.c.on_retry_due();

    CHECK(p.mints == 3);
    CHECK(p.released == 1);
    CHECK(p.live == 0);
}

TEST_CASE("medium_coordinator_lost_holder a peer whose subscribe mints the lane keeps it when a waiting peer is lost", "[shm][medium_coordinator_lost_holder]")
{
    lossy_end p{1, "a", {"a"}};
    p.offer("a");
    p.offer("b");

    CHECK(p.offers == std::vector<std::string>{"a"});
    CHECK(p.mints == 2);
    CHECK(p.released == 0);
    CHECK(p.offered("b"));

    p.leave("b");
    CHECK(p.live == 0);
}

TEST_CASE("medium_coordinator_lost_holder the node's own subscriber keeps the lane it mints when a waiting peer is lost", "[shm][medium_coordinator_lost_holder]")
{
    lossy_end p{1, "a", {"a"}};
    p.offer("a");

    CHECK(p.c.hold_self("alpha") != nullptr);
    CHECK(p.c.self_channel("alpha") != nullptr);
    CHECK(p.released == 0);

    p.c.release_self("alpha");
    CHECK(p.live == 0);
}
