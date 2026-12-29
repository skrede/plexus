#include "test_call_family_common.h"

#include "plexus/call_error.h"
#include "plexus/subscriber.h"

#include "plexus/io/observer.h"
#include "plexus/io/disconnect_cause.h"

#include <catch2/catch_test_macros.hpp>

#include <span>
#include <string>
#include <vector>
#include <cstddef>
#include <cstdint>
#include <optional>
#include <string_view>
#include <system_error>

using namespace call_family_fixture;

namespace {

using inproc_subscriber = plexus::subscriber<>;
using result_t          = plexus::expected<reply_t, std::error_code>;

std::optional<std::error_code> error_of(const result_t &r)
{
    return r ? std::nullopt : std::optional{r.error()};
}

struct edge_log final : plexus::io::observer
{
    explicit edge_log(const plexus::node_id &peer)
            : seen()
            , m_peer(peer)
    {
    }

    void on_peer_connected(const plexus::node_id &id, std::string_view, plexus::io::peer_kind) override
    {
        note(id, "connected");
    }

    void on_peer_reconnected(const plexus::node_id &id, std::string_view, plexus::io::peer_kind) override
    {
        note(id, "reconnected");
    }

    void on_peer_disconnected(const plexus::node_id &id, std::string_view, plexus::io::peer_kind) override
    {
        note(id, "disconnected");
    }

    std::vector<std::string> seen;

private:
    plexus::node_id m_peer;

    void note(const plexus::node_id &id, const char *edge)
    {
        if(id == m_peer)
            seen.emplace_back(edge);
    }
};

// The accepting node calls the dialer, because an accepted session is torn down as soon as its peer goes away.
struct lost_provider
{
    lost_provider()
            : n()
            , held()
            , calls(0)
    {
        n.connect();
    }

    template<typename OnLost>
    void lose_during_call(OnLost on_lost)
    {
        inproc_procedure proc{n.a, "rpc", [this](std::span<const std::byte>, inproc_procedure::reply_fn &) { ++calls; }};
        inproc_caller call{n.b, "rpc"};
        n.drive();
        call.call(as_bytes("x"),
                  [&](const result_t &r)
                  {
                      held = error_of(r);
                      on_lost(call);
                  });
        n.drive();
        REQUIRE(calls == 1);
        REQUIRE_FALSE(held.has_value());

        n.a.close();
        n.drive();
        REQUIRE(held == plexus::make_error_code(plexus::call_errc::peer_disconnected));
    }

    net n;
    std::optional<std::error_code> held;
    std::int32_t calls;
};

}

TEST_CASE("call family: a call that ends because its peer is gone reads that peer as not connected", "[node][call]")
{
    lost_provider f;
    std::optional<bool> connected;

    f.lose_during_call(
            [&](inproc_caller &)
            {
                const auto peer = f.n.b.peer(f.n.id_a);
                REQUIRE(peer.has_value());
                connected = peer->connected;
            });

    REQUIRE(connected.has_value());
    CHECK_FALSE(*connected);
}

TEST_CASE("call family: a call made as another ends because its peer is gone finds no provider at once", "[node][call]")
{
    lost_provider f;
    std::optional<std::error_code> second;

    f.lose_during_call([&](inproc_caller &call) { call.call(as_bytes("y"), [&](const result_t &r) { second = error_of(r); }); });

    REQUIRE(second.has_value());
    CHECK(*second == plexus::make_error_code(plexus::call_errc::no_provider));
}

TEST_CASE("call family: a subscribe made as a call ends because its peer is gone reports the loss and reaches the peer again", "[node][call]")
{
    net n;
    n.connect();
    edge_log edges{n.id_a};
    n.b.add_observer(edges);
    std::optional<inproc_subscriber> sub;
    inproc_procedure proc{n.a, "rpc", [](std::span<const std::byte>, inproc_procedure::reply_fn &) {}};
    inproc_caller call{n.b, "rpc"};
    n.drive();
    call.call(as_bytes("x"), [&](const result_t &) { sub.emplace(n.b, "topic", [](std::span<const std::byte>) {}); });
    n.drive();
    edges.seen.clear();

    plexus::testing::inspect(n.a).engine().sessions().directory().session_for(n.id_b)->tear_down();
    n.drive();

    REQUIRE(sub.has_value());
    CHECK(edges.seen == std::vector<std::string>{"disconnected", "connected"});
    CHECK(plexus::testing::inspect(n.b).engine().sessions().directory().is_connected(n.id_a));
}

TEST_CASE("call family: a subscribe made as a call ends because its peer fell silent leaves one dial running", "[node][call]")
{
    net n;
    n.connect();
    std::optional<inproc_subscriber> sub;
    inproc_procedure proc{n.b, "rpc", [](std::span<const std::byte>, inproc_procedure::reply_fn &) {}};
    inproc_caller call{n.a, "rpc"};
    n.drive();
    call.call(as_bytes("x"), [&](const result_t &) { sub.emplace(n.a, "topic", [](std::span<const std::byte>) {}); });
    n.drive();

    auto &registry = plexus::testing::inspect(n.a).engine().sessions().registry();
    registry.tear_down_stale(n.id_b, plexus::io::disconnect_cause::heartbeat_timeout);
    REQUIRE(sub.has_value());
    CHECK(registry.driver_for(n.id_b).dialing());
    CHECK(registry.driver_for(n.id_b).attempt_count() == 0);

    n.drive();
    CHECK(plexus::testing::inspect(n.a).engine().sessions().directory().is_connected(n.id_b));
}
