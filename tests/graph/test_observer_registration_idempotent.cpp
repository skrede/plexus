#include "support/graph_change_inproc.h"

#include "plexus/io/detail/pending_ops.h"
#include "plexus/io/detail/observer_fanout.h"

#include "plexus/io/observer.h"

#include "plexus/inproc/inproc_bus.h"
#include "plexus/inproc/inproc_executor.h"

#include <catch2/catch_test_macros.hpp>

#include <cstdint>

using namespace plexus::testing::graph_change_fixture;

namespace {

struct interested_observer final : public plexus::io::observer
{
    bool observes_data_path() const override
    {
        return true;
    }

    bool observes_graph() const override
    {
        return true;
    }
};

}

TEST_CASE("observer registration: a second add of the same observer raises no interest and one remove lowers it", "[graph][observer][registration]")
{
    plexus::inproc::inproc_bus<manual_clock> bus;
    plexus::inproc::inproc_executor<manual_clock> ex{bus};
    plexus::io::detail::pending_ops ops;
    plexus::io::detail::observer_fanout<manual_policy> fanout(ex, ops);
    std::uint32_t raised  = 0;
    std::uint32_t lowered = 0;
    fanout.on_interest_changed([&](const plexus::io::observer &, bool added) { ++(added ? raised : lowered); });

    interested_observer obs;
    fanout.add(obs);
    fanout.add(obs);
    fanout.remove(obs);

    REQUIRE(raised == 1);
    REQUIRE(lowered == 1);
}

TEST_CASE("observer registration: an observer registered twice receives each graph edge once", "[graph][observer][registration]")
{
    one_node net;
    recording_graph_observer rec;
    rec.graph_opt_in = true;
    net.eng.observation().fanout().add(rec);
    net.eng.observation().fanout().add(rec);

    net.eng.note_peer(make_id(0xB2), ep_for("node-b"));
    net.drain();

    REQUIRE(rec.changed_fires == 1);
    REQUIRE(rec.deltas.size() == 1);
}

TEST_CASE("observer registration: two adds and one remove leave no capture or graph interest raised", "[graph][observer][registration]")
{
    one_node net;
    interested_observer twice;
    net.eng.observation().fanout().add(twice);
    net.eng.observation().fanout().add(twice);
    net.eng.observation().fanout().remove(twice);

    REQUIRE(net.eng.observation().capture().observers_present() == 0);

    // The hub appends to its delta log only while it counts a graph subscriber, so a change made with none counted
    // never reaches an observer that registers before the wakeup runs.
    net.eng.note_peer(make_id(0xB2), ep_for("node-b"));
    recording_graph_observer late;
    late.graph_opt_in = true;
    net.eng.observation().fanout().add(late);
    net.drain();

    REQUIRE(late.changed_fires == 1);
    REQUIRE(late.deltas.empty());
}
