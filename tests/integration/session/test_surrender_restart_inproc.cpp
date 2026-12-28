// What lets a node dial a peer again after it gave up on it: news of the peer or the user's own dial, and nothing else.

#include "test_moved_card_common.h"

#include "plexus/io/endpoint.h"
#include "plexus/io/io_error.h"
#include "plexus/io/endpoint_id.h"

#include "plexus/node_id.h"

#include <catch2/catch_test_macros.hpp>

#include <span>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <optional>

using namespace moved_card_fixture;
using plexus::io::io_error;
using plexus::io::endpoint_id;

namespace {

constexpr std::uint32_t k_bound = 3;

// No backoff of an outage this short is longer, and the whole outage ends well within the life of a card.
constexpr std::chrono::milliseconds k_wait{1000};

reconnect_options three_attempts()
{
    return reconnect_options{std::chrono::milliseconds(100), std::chrono::milliseconds(10000), k_bound, std::nullopt};
}

// B is announced at an address where nobody listens.
struct unreachable_peer : moving_peer
{
    explicit unreachable_peer(bool eager = false)
            : moving_peer(eager, three_attempts())
    {
    }

    bool dead(const plexus::node_id &id)
    {
        return a.sessions().directory().is_dead(id);
    }

    // Longer than a whole outage, so a dial that was coming has come.
    void wait_out()
    {
        for(std::uint32_t i = 0; i < k_bound + 2; ++i)
            advance(k_wait);
    }

    void surrender()
    {
        reach(nowhere);
        ex.drain();
        wait_out();
        REQUIRE(dead(id_b));
        REQUIRE(dialed().size() == k_bound);
        REQUIRE(edges().dead == 1);
    }

    void want()
    {
        a.links().reach_peer(id_b);
        a.subscribe(id_b, "wanted");
        a.call(id_b, "wanted", std::span<const std::byte>{}, [](auto &&...) {});
        ex.drain();
    }

    void require_whole_outage(const plexus::node_id &id)
    {
        CHECK(dialed().size() == k_bound + 1);
        CHECK(a.sessions().directory().attempt_count(id) == 1);
        CHECK_FALSE(dead(id));
        CHECK(rec.for_peer(id).dead == 1);
        wait_out();
        CHECK(dialed().size() == 2 * k_bound);
        CHECK(dead(id));
        CHECK(rec.for_peer(id).dead == 2);
    }
};

}

TEST_CASE("surrender restart: wanting a surrendered peer dials nothing until a card arrives", "[integration][surrender_restart]")
{
    unreachable_peer net;
    net.surrender();
    net.want();
    net.wait_out();
    CHECK(net.dialed().size() == k_bound);
    CHECK(net.dead(net.id_b));
    CHECK(net.edges().dead == 1);

    net.card(net.nowhere);
    net.wait_out();
    CHECK(net.dialed().size() == k_bound);
    net.a.links().reach_peer(net.id_b);
    net.ex.drain();
    net.require_whole_outage(net.id_b);
}

TEST_CASE("surrender restart: wanting a peer whose address was refused dials nothing until a card arrives", "[integration][surrender_restart]")
{
    unreachable_peer net;
    net.transport_a.held = {net.nowhere};
    net.reach(net.nowhere);
    net.transport_a.fail(net.nowhere, io_error::unsupported);
    REQUIRE(net.dead(net.id_b));
    net.want();
    net.wait_out();
    CHECK(net.dialed().size() == 1);

    net.reach(net.nowhere);
    CHECK(net.dialed().size() == 2);
    CHECK_FALSE(net.dead(net.id_b));
    CHECK(net.edges().dead == 1);
}

TEST_CASE("surrender restart: an eager node gives a surrendered peer that announces itself again a whole outage", "[integration][surrender_restart]")
{
    unreachable_peer net(true);
    net.surrender();
    net.card(net.nowhere);
    net.ex.drain();
    net.require_whole_outage(net.id_b);
}

TEST_CASE("surrender restart: an explicit dial gives a surrendered endpoint a whole outage", "[integration][surrender_restart]")
{
    unreachable_peer net;
    const plexus::node_id key = endpoint_id(net.nowhere);
    net.a.links().dial_endpoint(net.nowhere);
    net.ex.drain();
    net.wait_out();
    REQUIRE(net.dead(key));
    REQUIRE(net.rec.for_peer(key).dead == 1);

    net.a.links().dial_endpoint(net.nowhere);
    net.ex.drain();
    net.require_whole_outage(key);
}

TEST_CASE("surrender restart: a peer that comes back during the outage a card opened is connected by a redial", "[integration][surrender_restart]")
{
    unreachable_peer net;
    net.surrender();
    net.reach(net.nowhere);
    net.ex.drain();
    REQUIRE_FALSE(net.connected());

    net.b.links().listen(net.nowhere);
    net.advance(k_wait);
    CHECK(net.connected());
    CHECK(net.attempts() == 0);
    CHECK(net.edges().dead == 1);
}

TEST_CASE("surrender restart: a card for a peer that is dialed, connected or backing off changes nothing", "[integration][surrender_restart]")
{
    unreachable_peer net;

    SECTION("while its dial is in flight")
    {
        net.transport_a.held = {net.first};
        net.reach(net.first);
        net.reach(net.first);
        CHECK(net.dialed().size() == 1);
        CHECK(net.transport_a.canceled.empty());
    }
    SECTION("while its session is up")
    {
        net.connect(net.first);
        const auto epoch = net.a.sessions().directory().session_for(net.id_b)->status().session_id();
        net.reach(net.first);
        net.wait_out();
        CHECK(net.dialed().size() == 1);
        CHECK(net.a.sessions().directory().session_for(net.id_b)->status().session_id() == epoch);
    }
    SECTION("while it waits out a backoff, which a reach still ends within the same outage")
    {
        net.reach(net.nowhere);
        net.ex.drain();
        REQUIRE(net.attempts() == 1);
        net.card(net.nowhere);
        net.ex.drain();
        CHECK(net.dialed().size() == 1);
        CHECK(net.attempts() == 1);

        net.a.links().reach_peer(net.id_b);
        CHECK(net.dialed().size() == 2);
        CHECK(net.attempts() == 1);
        net.wait_out();
        CHECK(net.dialed().size() == k_bound);
        CHECK(net.edges().dead == 1);
    }
}
