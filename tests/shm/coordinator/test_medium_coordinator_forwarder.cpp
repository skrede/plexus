#include "plexus/io/demand_transition.h"
#include "plexus/io/message_forwarder.h"

#include "plexus/inproc/inproc_bus.h"
#include "plexus/inproc/inproc_policy.h"
#include "plexus/inproc/inproc_channel.h"
#include "plexus/inproc/inproc_executor.h"

#include "plexus/log/logger.h"

#include <catch2/catch_test_macros.hpp>

#include <string>
#include <vector>
#include <string_view>

using plexus::io::demand_transition;
using plexus::io::demand_role;

namespace {

using forwarder = plexus::io::message_forwarder<plexus::inproc::inproc_policy>;

struct edge
{
    std::string fqn;
    demand_transition dir;
    demand_role role;
};

// The forwarder's real emit seam over a connected inproc pair; a test drives attach/detach edges and records the
// transitions.
struct forwarder_edges
{
    plexus::inproc::inproc_bus<> bus;
    plexus::inproc::inproc_executor<> ex;
    plexus::inproc::inproc_channel<> ch;
    plexus::inproc::inproc_channel<> sink;
    forwarder::peer peer;
    std::vector<edge> edges;

    forwarder_edges()
            : bus()
            , ex(bus)
            , ch(ex)
            , sink(ex)
            , peer{ch, "node-a"}
            , edges()
    {
        ch.connect_to(sink.local_endpoint());
    }
};

}

TEST_CASE_METHOD(forwarder_edges,
                 "shm.coordinator the forwarder emits the demand 0->1/1->0 exactly once per boundary; "
                 "absent = no-op",
                 "[shm][coordinator][forwarder]")
{
    SECTION("with a hook installed, only the boundary crossings fire, carrying the subscriber role")
    {
        plexus::log::null_logger log_sink;
        forwarder fwd{log_sink};
        fwd.events().on_demand_transition([this](std::string_view, std::string_view fqn, demand_transition d, demand_role r) { edges.push_back({std::string{fqn}, d, r}); });

        REQUIRE(fwd.attach(peer, "alpha"));                // 0->1: up
        REQUIRE_FALSE(fwd.attach(peer, "alpha"));          // already held: no emit
        REQUIRE(fwd.demand().detach(peer, "alpha"));       // 1->0: down
        REQUIRE_FALSE(fwd.demand().detach(peer, "alpha")); // nothing held: no emit
        ex.drain();

        REQUIRE(edges.size() == 2);
        REQUIRE(edges[0].dir == demand_transition::up);
        REQUIRE(edges[1].dir == demand_transition::down);
        // attach/detach are the SUBSCRIBER side of the pair (the local node subscribed).
        REQUIRE(edges[0].role == demand_role::subscriber);
        REQUIRE(edges[1].role == demand_role::subscriber);
    }

    SECTION("with NO hook installed, both edges are a no-op (no crash, no emit)")
    {
        plexus::log::null_logger log_sink;
        forwarder fwd{log_sink};
        REQUIRE(fwd.attach(peer, "alpha"));
        REQUIRE(fwd.demand().detach(peer, "alpha"));
        ex.drain();
        REQUIRE(edges.empty());
    }
}
