#include "test_history_ring_common.h"

using namespace history_ring_fixture;

TEST_CASE("durability=all with replay_depth caps to the most-recent replay_depth frames", "[history_ring][forwarder]")
{
    for(int iter = 0; iter < 50; ++iter)
    {
        ring_rig rig;
        rig.latch_five();

        subscriber_qos q;
        q.durability_mode = durability::all;
        q.replay_depth    = 2;
        REQUIRE(rig.fwd.admission().attach_for_fanout(rig.peer, "topic", std::nullopt, q));
        rig.ex.drain();

        auto bodies = data_bodies(rig.cap);
        REQUIRE(bodies.size() == 2);                             // min(count=5, replay_depth=2)
        REQUIRE(bodies == std::vector<std::string>{"v3", "v4"}); // the newest 2, oldest->newest
    }
}

TEST_CASE("a depth-1 ring stays byte-identical to last-writer-wins (all/latest/none)", "[history_ring][forwarder]")
{
    auto replay = [](durability mode)
    {
        ring_rig rig;
        rig.fwd.latch("topic"); // depth-1 convenience
        rig.fwd.publisher().publish("topic", as_bytes(std::string{"v1"}));
        rig.fwd.publisher().publish("topic", as_bytes(std::string{"v2"}));
        rig.ex.drain();

        subscriber_qos q;
        q.durability_mode = mode;
        REQUIRE(rig.fwd.admission().attach_for_fanout(rig.peer, "topic", std::nullopt, q));
        rig.ex.drain();
        return data_bodies(rig.cap);
    };

    SECTION("all -> exactly the single newest (last-writer-wins)")
    {
        auto bodies = replay(durability::all);
        REQUIRE(bodies.size() == 1);
        REQUIRE(bodies[0] == "v2");
    }
    SECTION("latest -> exactly the single newest")
    {
        auto bodies = replay(durability::latest);
        REQUIRE(bodies.size() == 1);
        REQUIRE(bodies[0] == "v2");
    }
    SECTION("none -> zero")
    {
        REQUIRE(replay(durability::none).empty());
    }
}
