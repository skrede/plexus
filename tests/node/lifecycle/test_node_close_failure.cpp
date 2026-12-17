#include "test_node_close_common.h"

#include "plexus/io/observer.h"
#include "plexus/io/observation_events.h"

#include <catch2/catch_test_macros.hpp>

#include <cstdint>
#include <stdexcept>

using namespace node_close_fixture;

namespace {

class destroyed_edges final : public plexus::io::observer
{
public:
    destroyed_edges()
            : m_count(0)
    {
    }

    void on_participant(const plexus::io::participant_event &ev) override
    {
        if(ev.edge == plexus::io::participant_edge::destroyed)
            ++m_count;
    }

    std::int32_t count() const noexcept
    {
        return m_count;
    }

private:
    std::int32_t m_count;
};

}

TEST_CASE("node_close a throwing discovery stop still closes the node and is rethrown after", "[node][node_close]")
{
    inproc_bus<> bus;
    inproc_executor<> ex{bus};
    inproc_transport<> transport{ex, bus};
    counting_discovery disc{true};
    destroyed_edges edges;
    bool closed = false;
    {
        listener_node node{ex, disc, make_id(0x10), transport, make_opts()};
        node.add_observer(edges);
        node.on_closed([&closed] { closed = true; });
        ex.drain();

        REQUIRE_THROWS_AS(close_or_fail(node), std::runtime_error);
        ex.drain();
        REQUIRE(closed);
        REQUIRE(edges.count() == 1);
        REQUIRE_NOTHROW(close_or_fail(node));
    }
    ex.drain();
    REQUIRE(disc.stops() == 1);
    REQUIRE(edges.count() == 1);
}

TEST_CASE("node_close a throwing discovery stop in a never-closed node's destruction escapes nothing and posts the destroyed edge", "[node][node_close]")
{
    inproc_bus<> bus;
    inproc_executor<> ex{bus};
    inproc_transport<> transport{ex, bus};
    counting_discovery disc{true};
    destroyed_edges edges;
    {
        listener_node node{ex, disc, make_id(0x11), transport, make_opts()};
        node.add_observer(edges);
        ex.drain();
    }
    // Draining after the destruction is sound here only because inproc timers drop their handler when destroyed; the
    // destroyed edge is then the one post left, and it captures none of the node.
    ex.drain();
    REQUIRE(disc.stops() == 1);
    REQUIRE(edges.count() == 1);
}
