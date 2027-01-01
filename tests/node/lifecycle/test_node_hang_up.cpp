#include "test_node_close_common.h"

#include "plexus/caller.h"
#include "plexus/procedure.h"

#include "plexus/io/endpoint.h"
#include "plexus/io/observer.h"
#include "plexus/io/peer_kind.h"
#include "plexus/io/disconnect_cause.h"

#include "plexus/testing/inspect.h"

#include <catch2/catch_test_macros.hpp>

#include <catch2/generators/catch_generators.hpp>

#include <span>
#include <cstddef>
#include <cstdint>
#include <string_view>

using namespace node_close_fixture;

namespace {

template<typename Node>
void hang_up_or_fail(Node &node, const endpoint &ep)
{
    if constexpr(requires { node.hang_up(ep); })
        node.hang_up(ep);
    else
        FAIL("the node has no hang_up()");
}

struct edge_counts final : plexus::io::observer
{
    edge_counts()
            : up(0)
            , down(0)
    {
    }

    void on_peer_connected(const plexus::node_id &, std::string_view, plexus::io::peer_kind) override
    {
        ++up;
    }

    void on_peer_reconnected(const plexus::node_id &, std::string_view, plexus::io::peer_kind) override
    {
        ++up;
    }

    void on_peer_disconnected(const plexus::node_id &, std::string_view, plexus::io::peer_kind) override
    {
        ++down;
    }

    std::int32_t up;
    std::int32_t down;
};

// A calls B, which never answers, so the call ends with the session.
struct calling_net : close_net
{
    calling_net()
            : edges()
            , ended(0)
            , held(b, "held", [](std::span<const std::byte>, plexus::procedure<>::reply_fn &) {})
            , call(a, "held")
    {
        connect();
        ex.drain();
        a.add_observer(edges);
    }

    template<typename OnEnded>
    void call_until_ended(OnEnded on_ended)
    {
        call.call({},
                  [this, on_ended](const auto &answer)
                  {
                      CHECK_FALSE(answer);
                      ++ended;
                      on_ended();
                  });
        ex.drain();
        REQUIRE(ended == 0);
    }

    // The peer's own end, the node's silence verdict or the node's hang-up.
    void end_session(std::int32_t way)
    {
        if(way == 0)
            b.close();
        else if(way == 1)
            plexus::testing::inspect(a).engine().sessions().registry().tear_down_stale(dialed_slot, plexus::io::disconnect_cause::heartbeat_timeout);
        else
            a.hang_up(ep_b);
        ex.drain();
    }

    edge_counts edges;
    std::int32_t ended;
    plexus::procedure<> held;
    plexus::caller<> call;
};

}

TEST_CASE("hang_up a hung-up endpoint's session drops at its peer and is never redialed", "[node][hang_up]")
{
    close_net net;
    net.connect();
    const std::uint32_t attempts = plexus::testing::inspect(net.a).engine().sessions().directory().attempt_count(net.dialed_slot);

    hang_up_or_fail(net.a, net.ep_b);
    net.ex.drain();
    REQUIRE(net.b_sessions() == 0);
    REQUIRE_FALSE(plexus::testing::inspect(net.a).engine().sessions().directory().has_session(net.dialed_slot));
    REQUIRE(net.live_channels() == 0);

    const std::uint64_t before = net.mint_key();
    net.run_for(k_backoff * 20);
    REQUIRE(net.mint_key() == before + 1);
    REQUIRE(plexus::testing::inspect(net.a).engine().sessions().directory().attempt_count(net.dialed_slot) == attempts);
}

TEST_CASE("hang_up a dial after a hang-up dials again and the session comes back", "[node][hang_up]")
{
    close_net net;
    net.connect();

    hang_up_or_fail(net.a, net.ep_b);
    net.ex.drain();
    REQUIRE(net.b_sessions() == 0);

    net.a.dial(net.ep_b);
    net.ex.drain();
    REQUIRE(plexus::testing::inspect(net.a).engine().sessions().directory().is_connected(net.dialed_slot));
    REQUIRE(net.b_sessions() == 1);
}

TEST_CASE("hang_up of an endpoint the node never dialed leaves the session accepted from that peer", "[node][hang_up]")
{
    close_net net;
    net.connect();

    hang_up_or_fail(net.b, net.ep_a);
    net.ex.drain();
    REQUIRE(net.b_sessions() == 1);
    REQUIRE(plexus::testing::inspect(net.a).engine().sessions().directory().is_connected(net.dialed_slot));
}

TEST_CASE("hang_up of a dial still in flight retires its late channel and builds no session", "[node][hang_up]")
{
    close_net net;
    net.a.dial(net.ep_b);

    hang_up_or_fail(net.a, net.ep_b);
    net.ex.drain();
    REQUIRE_FALSE(plexus::testing::inspect(net.a).engine().sessions().directory().has_session(net.dialed_slot));
    REQUIRE(net.b_sessions() == 0);
    REQUIRE(net.live_channels() == 0);
}

TEST_CASE("hang_up from a call that ends with the session reports the disconnect once and retires the session", "[node][hang_up]")
{
    const std::int32_t way = GENERATE(0, 1, 2);
    CAPTURE(way);
    calling_net net;
    net.call_until_ended([&net] { net.a.hang_up(net.ep_b); });

    net.end_session(way);
    CHECK(net.ended == 1);
    CHECK(net.edges.down == 1);
    CHECK_FALSE(plexus::testing::inspect(net.a).engine().sessions().directory().has_session(net.dialed_slot));
    CHECK(net.b_sessions() == 0);

    net.run_for(k_backoff * 20);
    CHECK(net.edges.up == 0);
    CHECK(net.edges.down == 1);
}

TEST_CASE("hang_up and a new dial from a call that ends with the session bring the session back once", "[node][hang_up]")
{
    const std::int32_t way = GENERATE(1, 2);
    CAPTURE(way);
    calling_net net;
    net.call_until_ended(
            [&net]
            {
                net.a.hang_up(net.ep_b);
                net.a.dial(net.ep_b);
            });

    net.end_session(way);
    net.run_for(k_backoff * 20);
    CHECK(net.ended == 1);
    CHECK(net.edges.down == 1);
    CHECK(net.edges.up == 1);
    CHECK(plexus::testing::inspect(net.a).engine().sessions().directory().is_connected(net.dialed_slot));
    CHECK(net.b_sessions() == 1);
}

TEST_CASE("node_close from a call that ends with the session reports the disconnect once and settles the node once", "[node][node_close]")
{
    const std::int32_t way = GENERATE(0, 1, 2);
    CAPTURE(way);
    calling_net net;
    std::int32_t closed = 0;
    net.a.on_closed([&closed] { ++closed; });
    net.call_until_ended([&net] { net.a.close(); });

    net.end_session(way);
    net.run_for(k_backoff * 20);
    CHECK(net.ended == 1);
    CHECK(net.edges.down == 1);
    CHECK(closed == 1);
}
