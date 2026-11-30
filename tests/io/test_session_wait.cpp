#include "session_wait_fixture.h"

#include "plexus/io/lifecycle_event.h"

#include <catch2/catch_test_macros.hpp>

#include <cstdint>

using plexus::io::lifecycle_edge;
using plexus::testing::admission;
using plexus::testing::accepted_session;

TEST_CASE("session_wait a handshake expiry queued before the key confirmation wait leaves the held newcomer to that wait", "[io][session_wait]")
{
    accepted_session a{true, admission::confirm_first};
    a.queue_expiry();
    a.claim(true);
    REQUIRE(a.asked == 1);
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
    accepted_session a{false, admission::lose};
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
    accepted_session a{false, admission::admit};
    a.queue_expiry();
    a.run();

    CHECK(a.saw(lifecycle_edge::rejected));
    CHECK(a.probe.closed);
}

TEST_CASE("session_wait a current key confirmation wait closes the held newcomer quietly", "[io][session_wait]")
{
    accepted_session a{true, admission::confirm_first};
    a.claim(true);
    REQUIRE(a.asked == 1);
    a.queue_expiry();
    a.run();

    CHECK(a.edges.empty());
    CHECK(a.probe.closed);
    CHECK(a.logger.lines == 1);
}

TEST_CASE("session_wait a current subscribe retry wait resends the unacknowledged subscribe", "[io][session_wait]")
{
    accepted_session a{false, admission::admit};
    a.claim(false);
    REQUIRE(a.session->is_complete());
    a.session->subscribe("wait/topic");
    const std::int32_t sent = a.probe.sends;
    a.queue_expiry();
    a.run();

    CHECK(a.probe.sends == sent + 1);
    CHECK_FALSE(a.probe.closed);
}
