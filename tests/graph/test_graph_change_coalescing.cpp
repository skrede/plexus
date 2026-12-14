// The coalescing / idempotency oracle for the coarse graph-change observer. A recording graph
// observer on a real inproc engine drives the graph mutation seams; every assertion is made after
// drain(). The suite pins the level-triggered single-wakeup coalescing (a burst of real changes
// collapses to ONE fire at the final generation, the 1->2->1 case losing no transition), the
// idempotent no-fire (a re-announce / duplicate declare neither fires nor bumps the generation), and
// each coalescing edge class firing the coarse signal once.

#include "support/graph_change_inproc.h"

#include <catch2/catch_test_macros.hpp>

#include <vector>
#include <cstdint>
#include <optional>

using namespace plexus::testing::graph_change_fixture;
using plexus::graph::topic_role;

// Declares a second topic from inside its first on_graph_delta, so the engine appends a delta while
// the wakeup is still fanning the batch that caused it. emitted_at is the delta count at that moment.
struct nesting_graph_observer final : public plexus::io::observer
{
    explicit nesting_graph_observer(engine &eng)
            : eng(eng)
            , emitted_at(-1)
            , deltas()
    {
    }

    void on_graph_delta(const plexus::graph::graph_change &change) override
    {
        deltas.push_back(change);
        if(emitted_at >= 0)
            return;
        emitted_at = static_cast<std::int32_t>(deltas.size());
        eng.awareness().note_local_topic("topic/nested", "", std::nullopt, topic_role::publisher);
    }

    bool observes_graph() const override
    {
        return true;
    }

    engine &eng;
    std::int32_t emitted_at;
    std::vector<plexus::graph::graph_change> deltas;
};

TEST_CASE("graph change coalescing: a burst of distinct mutations before one drain fires the coarse "
          "signal exactly once at the final generation",
          "[graph][change][coalescing]")
{
    one_node net;
    recording_graph_observer rec;
    net.eng.observation().fanout().add(rec);

    const auto before = net.eng.observation().graph().generation();
    net.eng.note_peer(make_id(0xB2), ep_for("node-b"));
    net.eng.note_peer(make_id(0xC3), ep_for("node-c"));
    net.eng.awareness().note_local_topic("topic/a", "", std::nullopt, topic_role::publisher);
    net.eng.awareness().note_local_topic("topic/b", "", std::nullopt, topic_role::publisher);
    net.drain();

    REQUIRE(rec.changed_fires == 1);
    REQUIRE(rec.last_generation == net.eng.observation().graph().generation());
    REQUIRE(net.eng.observation().graph().generation() > before);
}

TEST_CASE("graph change coalescing: two rapid changes before one drain collapse to a single wakeup at "
          "the final generation (no lost 1->2->1 transition)",
          "[graph][change][coalescing]")
{
    one_node net;
    recording_graph_observer rec;
    net.eng.observation().fanout().add(rec);

    // Appear B, appear C, then disappear B — three transitions before one drain. The consumer must
    // see ONE wakeup carrying the final generation and re-snapshot to truth, never a lost edge.
    net.eng.note_peer(make_id(0xB2), ep_for("node-b"));
    net.eng.note_peer(make_id(0xC3), ep_for("node-c"));
    net.eng.forget(make_id(0xB2));
    net.drain();

    REQUIRE(rec.changed_fires == 1);
    REQUIRE(rec.last_generation == net.eng.observation().graph().generation());
}

TEST_CASE("graph change coalescing: an idempotent re-announce and duplicate declare neither fire nor "
          "bump the generation",
          "[graph][change][coalescing]")
{
    one_node net;
    recording_graph_observer rec;
    net.eng.observation().fanout().add(rec);

    net.eng.note_peer(make_id(0xB2), ep_for("node-b"));
    net.eng.awareness().note_local_topic("topic/a", "pkg/T", 1u, topic_role::publisher);
    net.drain();
    REQUIRE(rec.changed_fires == 1);
    const auto settled = net.eng.observation().graph().generation();

    // Re-announce the SAME (id, endpoint) and re-declare the SAME (topic, role, type): nothing
    // changes, so no coarse edge fires and the generation does not move (the idempotent no-fire case).
    net.eng.note_peer(make_id(0xB2), ep_for("node-b"));
    net.eng.awareness().note_local_topic("topic/a", "pkg/T", 1u, topic_role::publisher);
    net.drain();
    REQUIRE(rec.changed_fires == 1);
    REQUIRE(net.eng.observation().graph().generation() == settled);
}

TEST_CASE("graph change coalescing: each coalescing edge class fires the coarse signal once and bumps the "
          "generation",
          "[graph][change][coalescing]")
{
    one_node net;
    recording_graph_observer rec;
    net.eng.observation().fanout().add(rec);

    int expected = 0;
    auto step    = [&](auto mutate)
    {
        const auto before = net.eng.observation().graph().generation();
        mutate();
        net.drain();
        REQUIRE(rec.changed_fires == ++expected);
        REQUIRE(net.eng.observation().graph().generation() > before);
    };

    step([&] { net.eng.note_peer(make_id(0xB2), ep_for("node-b")); });                                        // participant add
    step([&] { net.eng.awareness().note_local_topic("topic/a", "", std::nullopt, topic_role::publisher); });  // topic add
    step([&] { net.eng.awareness().note_local_topic("topic/a", "", std::nullopt, topic_role::subscriber); }); // pub/sub count change
    step([&] { net.eng.awareness().note_local_topic("topic/a", "pkg/T", 1u, topic_role::publisher); });       // type absent->known
    step([&] { net.eng.note_peer(make_id(0xB2), ep_for("node-b2")); });                                       // reachability change
    step([&] { net.eng.awareness().forget_local_topic("topic/a", topic_role::subscriber); });                 // topic remove
    step([&] { net.eng.forget(make_id(0xB2)); });                                                             // participant remove
}

TEST_CASE("graph change coalescing: a delta emitted from inside on_graph_delta is delivered in the same "
          "drain, after the batch that caused it",
          "[graph][change][coalescing]")
{
    one_node net;
    nesting_graph_observer rec{net.eng};
    net.eng.observation().fanout().add(rec);

    net.eng.awareness().note_local_topic("topic/a", "", std::nullopt, topic_role::publisher);
    net.drain();

    REQUIRE(rec.emitted_at == 1);
    REQUIRE(rec.deltas.size() == 2);
    REQUIRE(rec.deltas.back().who == net.self);
    REQUIRE(rec.deltas.back().kind == plexus::graph::change_kind::appeared);

    net.drain();
    REQUIRE(rec.deltas.size() == 2);
}
