#include "test_history_ring_common.h"

using namespace history_ring_fixture;
using plexus::io::delivery;

TEST_CASE("a none+pull subscriber gets 0 on subscribe, then fetch_latched caps at min(max,count)", "[fetch_latched][forwarder]")
{
    // Reproducibility: the PULL delivery effects are proven over repeated runs.
    for(int iter = 0; iter < 50; ++iter)
    {
        ring_rig rig;
        // The topic_hash the wire fetch_latched_request would carry.
        const auto hash = plexus::wire::fqn_topic_hash("topic");
        rig.latch_five();

        // none + pull: durability=none gates the push, so the subscribe replays nothing.
        subscriber_qos q;
        q.durability_mode = durability::none;
        q.delivery_mode   = delivery::pull;
        REQUIRE(rig.fwd.admission().attach_for_fanout(rig.peer, "topic", std::nullopt, q));
        rig.ex.drain();
        REQUIRE(data_bodies(rig.cap).empty());

        // fetch(3) -> the newest 3, oldest->newest.
        rig.cap.frames.clear();
        rig.fwd.latch().fetch_latched(rig.peer, hash, 3);
        rig.ex.drain();
        REQUIRE(data_bodies(rig.cap) == std::vector<std::string>{"v2", "v3", "v4"});

        // fetch(10) -> capped at count (5), oldest->newest.
        rig.cap.frames.clear();
        rig.fwd.latch().fetch_latched(rig.peer, hash, 10);
        rig.ex.drain();
        REQUIRE(data_bodies(rig.cap) == std::vector<std::string>{"v0", "v1", "v2", "v3", "v4"});
    }
}

TEST_CASE("fetch_latched against a never-declared topic replays zero frames (no crash)", "[fetch_latched][forwarder]")
{
    ring_rig rig;
    rig.fwd.latch().fetch_latched(rig.peer, plexus::wire::fqn_topic_hash("nope"), 5);
    rig.ex.drain();
    REQUIRE(data_bodies(rig.cap).empty());
}
