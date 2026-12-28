#include "session_wait_fixture.h"

#include "plexus/io/peer_kind.h"
#include "plexus/io/lifecycle_event.h"

#include "plexus/node_id.h"
#include "plexus/topic_qos.h"

#include "plexus/testing/inspect.h"

#include <catch2/catch_test_macros.hpp>

#include <vector>
#include <cstdint>

using plexus::io::lifecycle_edge;
using plexus::testing::accepted_session;

TEST_CASE("session_wait a handshake expiry queued before the key confirmation wait leaves the held newcomer to that wait", "[io][session_wait]")
{
    accepted_session a{true, true};
    a.queue_expiry();
    a.claim(true);
    REQUIRE(a.asked == 0);
    REQUIRE_FALSE(a.session->status().is_complete());
    a.run();

    CHECK_FALSE(a.saw(lifecycle_edge::rejected));
    CHECK(a.edges.empty());
    CHECK_FALSE(a.probe.closed);

    a.queue_expiry();
    a.run();

    CHECK(a.edges.empty());
    CHECK(a.probe.closed);
    CHECK(a.logger.lines == 1);
}

TEST_CASE("session_wait a handshake expiry queued before a crossed dial loser's demotion leaves the loser to its own window", "[io][session_wait]")
{
    accepted_session a{false, false};
    a.queue_expiry();
    a.claim(false);
    REQUIRE(a.asked == 1);
    a.run();

    CHECK_FALSE(a.saw(lifecycle_edge::rejected));
    CHECK(a.edges.empty());
    CHECK_FALSE(a.probe.closed);

    a.queue_expiry();
    a.run();

    CHECK(a.edges.empty());
    CHECK(a.probe.closed);
}

TEST_CASE("session_wait a current handshake expiry aborts an accepted session that sent no request", "[io][session_wait]")
{
    accepted_session a{false, true};
    a.queue_expiry();
    a.run();

    CHECK(a.saw(lifecycle_edge::rejected));
    CHECK(a.probe.closed);
}

TEST_CASE("session_wait a current key confirmation wait closes the held newcomer quietly", "[io][session_wait]")
{
    accepted_session a{true, true};
    a.claim(true);
    REQUIRE(a.asked == 0);
    REQUIRE_FALSE(a.session->status().is_complete());
    a.queue_expiry();
    a.run();

    CHECK(a.edges.empty());
    CHECK(a.probe.closed);
    CHECK(a.logger.lines == 1);
}

TEST_CASE("session_wait a current subscribe retry wait resends the unacknowledged subscribe", "[io][session_wait]")
{
    accepted_session a{false, true};
    a.claim(false);
    REQUIRE(a.session->status().is_complete());
    a.session->subscribe("wait/topic");
    const std::int32_t sent = a.probe.sends;
    a.queue_expiry();
    a.run();

    CHECK(a.probe.sends == sent + 1);
    CHECK_FALSE(a.probe.closed);
}

TEST_CASE("session_wait a session torn down in the connected edge of its key confirmation sends nothing more and starts no wait", "[io][session_wait]")
{
    accepted_session a{true, true};
    a.messages.demand().record(a.ctx.node_name, "wait/topic");
    a.messages.declare("wait/topic", plexus::topic_qos{});
    plexus::testing::inspect(*a.session)
            .hooks()
            .on_lifecycle(
                    [&a](const plexus::io::lifecycle_event &e)
                    {
                        a.edges.push_back(e.edge);
                        if(e.edge == lifecycle_edge::connected)
                            a.session->tear_down();
                    });
    a.claim(true);
    REQUIRE(a.edges.empty());
    const std::int32_t sent = a.probe.sends;
    a.claim(true);

    CHECK(a.edges == std::vector{lifecycle_edge::connected, lifecycle_edge::disconnected});
    CHECK(a.probe.sends == sent);
    CHECK(a.session->pending().count() == 0);
}

TEST_CASE("session_wait a session torn down by its admission hook as its key confirms fires nothing sends nothing more and starts no wait", "[io][session_wait]")
{
    accepted_session a{true, true};
    a.messages.demand().record(a.ctx.node_name, "wait/topic");
    plexus::testing::inspect(*a.session)
            .hooks()
            .on_admit_complete(
                    [&a](const plexus::node_id &, plexus::io::peer_kind)
                    {
                        ++a.asked;
                        a.session->tear_down();
                        return true;
                    });
    a.claim(true);
    const std::int32_t sent = a.probe.sends;
    REQUIRE(a.asked == 0);
    a.claim(true);

    CHECK(a.asked == 1);
    CHECK(a.edges.empty());
    CHECK_FALSE(a.session->status().is_complete());
    CHECK(a.probe.sends == sent);
    CHECK(a.session->pending().count() == 0);
}
