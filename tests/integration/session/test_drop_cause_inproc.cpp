// A session ends in the turn its transport drops, and its observers hear why.

#include "test_moved_card_common.h"
#include "test_dial_expiry_common.h"

#include "plexus/io/io_error.h"
#include "plexus/io/observer.h"
#include "plexus/io/peer_kind.h"
#include "plexus/io/redial_state.h"
#include "plexus/io/lifecycle_event.h"
#include "plexus/io/disconnect_cause.h"

#include "plexus/wire/rpc_status.h"

#include "plexus/node_id.h"

#include <catch2/catch_test_macros.hpp>

#include <span>
#include <chrono>
#include <vector>
#include <cstddef>
#include <cstdint>
#include <optional>
#include <algorithm>
#include <string_view>

using namespace moved_card_fixture;
using plexus::io::io_error;
using plexus::io::redial_state;
using plexus::io::lifecycle_edge;
using plexus::io::lifecycle_event;
using plexus::io::disconnect_cause;
using plexus::wire::rpc_status;

using endpoints = std::vector<endpoint>;

namespace {

// B takes the call and never answers it.
constexpr std::string_view k_held{"never.answered"};

struct edge_log final : plexus::io::observer
{
    void on_peer_lifecycle(const lifecycle_event &ev) override
    {
        seen.push_back(ev);
    }

    std::vector<lifecycle_edge> edges() const
    {
        std::vector<lifecycle_edge> out;
        for(const lifecycle_event &ev : seen)
            out.push_back(ev.edge);
        return out;
    }

    std::vector<lifecycle_event> seen;
};

// Overrides only the form without a cause, or only the form with one.
struct plain_count final : plexus::io::observer
{
    plain_count()
            : calls(0)
    {
    }

    void on_peer_disconnected(const plexus::node_id &, std::string_view, plexus::io::peer_kind) override
    {
        ++calls;
    }

    std::int32_t calls;
};

struct cause_count final : plexus::io::observer
{
    cause_count()
            : calls(0)
    {
    }

    void on_peer_disconnected_with_cause(const plexus::node_id &, std::string_view, plexus::io::peer_kind, disconnect_cause) override
    {
        ++calls;
    }

    std::int32_t calls;
};

struct dropping_peer : moving_peer
{
    explicit dropping_peer(const reconnect_options &redial = forever_cfg())
            : moving_peer(false, redial)
            , log_a()
            , log_b()
            , answers()
    {
        a.observation().fanout().add(log_a);
        b.observation().fanout().add(log_b);
        b.procedures().serve(k_held, [](std::span<const std::byte>, auto &) {});
    }

    redial_state driver_state()
    {
        return a.sessions().registry().driver_for(id_b).state();
    }

    template<typename OnLost>
    void call(OnLost on_lost)
    {
        const auto on_response = [this, on_lost](rpc_status status, std::span<const std::byte>)
        {
            answers.push_back(status);
            on_lost();
        };
        a.call(id_b, k_held, {}, on_response, std::chrono::hours(10));
        ex.drain();
        REQUIRE(answers.empty());
    }

    // Runs up to and including the turn in which A hears of the drop.
    void drop_until_heard()
    {
        b.sessions().directory().session_for(id_a)->tear_down();
        while(driver_state() == redial_state::connected && ex.step())
        {
        }
        REQUIRE(driver_state() != redial_state::connected);
    }

    edge_log log_a;
    edge_log log_b;
    std::vector<rpc_status> answers;
};

}

TEST_CASE("drop cause: a dialed session ends in the turn its transport drops and reports the error", "[integration][drop_cause]")
{
    dropping_peer net;
    net.connect(net.first);
    net.log_a.seen.clear();
    net.drop_until_heard();
    CHECK(net.driver_state() == redial_state::backing_off);
    CHECK_FALSE(net.connected());

    net.ex.drain();
    REQUIRE(net.log_a.edges() == std::vector{lifecycle_edge::disconnected});
    CHECK(net.log_a.seen.front().id == net.id_b);
    CHECK(net.log_a.seen.front().cause == disconnect_cause::transport_error);
    CHECK(net.log_a.seen.front().error == io_error::broken_pipe);

    net.advance(k_ceiling);
    CHECK(net.connected());
    CHECK(net.log_a.edges() == std::vector{lifecycle_edge::disconnected, lifecycle_edge::reconnected, lifecycle_edge::ready});
    CHECK_FALSE(net.log_a.seen.back().error.has_value());
}

TEST_CASE("drop cause: an accepted session reports the error of its drop", "[integration][drop_cause]")
{
    dropping_peer net;
    net.connect(net.first);
    net.log_b.seen.clear();
    net.a.sessions().directory().session_for(net.id_b)->tear_down();
    net.ex.drain();
    REQUIRE(net.log_b.edges() == std::vector{lifecycle_edge::disconnected});
    CHECK(net.log_b.seen.front().id == net.id_a);
    CHECK(net.log_b.seen.front().cause == disconnect_cause::transport_error);
    CHECK(net.log_b.seen.front().error == io_error::broken_pipe);
}

TEST_CASE("drop cause: a call that the drop ends and that dials the peer again keeps its dial", "[integration][drop_cause]")
{
    dropping_peer net;
    net.connect(net.first);
    net.call([&net] { net.a.links().reach_peer(net.id_b); });
    net.drop_until_heard();
    REQUIRE(net.answers == std::vector{rpc_status::peer_disconnected});
    CHECK(net.driver_state() == redial_state::dialing);
    CHECK(net.attempts() == 1);
    CHECK(net.dialed() == endpoints{net.first, net.first});

    net.ex.drain();
    CHECK(net.connected());
    CHECK(net.dialed().size() == 2);
    CHECK(net.edges().disconnected == 1);
    CHECK(net.edges().reconnected == 1);
}

TEST_CASE("drop cause: a drop that spends the last attempt reports disconnected and then dead, once each", "[integration][drop_cause]")
{
    dropping_peer net(one_attempt());
    net.connect(net.first);
    net.call([] {});
    net.log_a.seen.clear();
    net.drop();
    CHECK(net.answers == std::vector{rpc_status::peer_disconnected});
    REQUIRE(net.log_a.edges() == std::vector{lifecycle_edge::disconnected, lifecycle_edge::dead});
    CHECK(net.log_a.seen.front().cause == disconnect_cause::transport_error);
    CHECK(net.log_a.seen.front().error == io_error::broken_pipe);
    CHECK_FALSE(net.log_a.seen.back().error.has_value());

    net.advance(k_ceiling);
    CHECK(net.log_a.seen.size() == 2);
    CHECK(net.dialed().size() == 1);
}

TEST_CASE("drop cause: a call that the last drop ends may start over with the peer or forget it", "[integration][drop_cause]")
{
    std::int32_t second = 0;
    dropping_peer net(one_attempt());
    net.connect(net.first);
    SECTION("a fresh card and a new call keep their dial and their answer")
    {
        const auto on_second = [&second](rpc_status, std::span<const std::byte>) { ++second; };
        net.call(
                [&net, on_second]
                {
                    net.card(net.first);
                    net.a.call(net.id_b, k_held, {}, on_second, std::chrono::hours(10));
                });
        net.log_a.seen.clear();
        net.drop();
        CHECK(net.connected());
        CHECK(net.dialed() == endpoints{net.first, net.first});
        CHECK(net.log_a.edges() == std::vector{lifecycle_edge::disconnected, lifecycle_edge::dead, lifecycle_edge::reconnected, lifecycle_edge::ready});
    }
    SECTION("a forget leaves nothing to dial")
    {
        net.call([&net] { net.a.forget(net.id_b); });
        net.log_a.seen.clear();
        net.drop();
        net.advance(k_ceiling);
        CHECK(net.driver_state() == redial_state::denied);
        CHECK(net.dialed() == endpoints{net.first});
        CHECK(net.log_a.edges() == std::vector{lifecycle_edge::disconnected, lifecycle_edge::dead});
    }
    CHECK(net.answers == std::vector{rpc_status::peer_disconnected});
    CHECK(second == 0);
}

TEST_CASE("drop cause: no redial ends a call that was made after the drop", "[integration][drop_cause]")
{
    dropping_peer net;
    net.connect(net.first);
    net.transport_a.held = {net.first};
    net.drop();
    net.call([] {});
    REQUIRE(net.driver_state() == redial_state::dialing);
    net.advance(k_dial_timeout);
    REQUIRE(net.driver_state() == redial_state::backing_off);
    net.advance(k_ceiling);
    REQUIRE(net.dialed().size() == 3);
    CHECK(net.answers.empty());
}

TEST_CASE("drop cause: a handshake whose channel drops gives no disconnected edge", "[integration][drop_cause]")
{
    manual_clock::reset();
    dial_expiry_fixture::expiry_pair net;
    edge_log log;
    net.a.observation().fanout().add(log);
    net.b.links().listen(net.ep_b);
    net.reach_muted();
    net.b.sessions().directory().session_for(plexus::io::detail::inbound_slot_id(1))->tear_down();
    net.ex.drain();
    REQUIRE(net.a.sessions().directory().attempt_count(net.id_b) == 1);
    CHECK(log.seen.empty());

    SECTION("a forget ends it")
    {
        net.a.forget(net.id_b);
        CHECK(net.a.sessions().directory().session_for(net.id_b)->pending().closing());
        net.ex.drain();
        CHECK(log.seen.empty());
    }
    SECTION("its redial replaces it")
    {
        net.transport_a.silence(dial_expiry_fixture::mute::none);
        CHECK(net.advance_until([&] { return net.a.sessions().directory().is_connected(net.id_b); }, std::chrono::seconds(15)));
        CHECK(std::ranges::count(log.edges(), lifecycle_edge::disconnected) == 0);
    }
    net.a.observation().fanout().remove(log);
}

TEST_CASE("drop cause: a forget leaves a handshake whose channel still stands alone", "[integration][drop_cause]")
{
    manual_clock::reset();
    dial_expiry_fixture::expiry_pair net;
    net.b.links().listen(net.ep_b);
    net.reach_muted();
    net.a.forget(net.id_b);
    auto *running = net.a.sessions().directory().session_for(net.id_b);
    REQUIRE(running != nullptr);
    CHECK_FALSE(running->pending().closing());

    // No redial will follow, so the drop itself ends it.
    net.b.sessions().directory().session_for(plexus::io::detail::inbound_slot_id(1))->tear_down();
    net.ex.drain();
    CHECK((net.a.sessions().directory().session_for(net.id_b) == nullptr || net.a.sessions().directory().session_for(net.id_b)->pending().closing()));
}

TEST_CASE("drop cause: a new address is dialed without waiting for the backoff", "[integration][drop_cause]")
{
    dropping_peer net;
    SECTION("after a drop")
    {
        net.connect(net.first);
        net.drop();
        REQUIRE(net.driver_state() == redial_state::backing_off);
        net.card(net.second);
        net.ex.drain();
        CHECK(net.dialed() == endpoints{net.first, net.second});
    }
    SECTION("after a drop during the handshake")
    {
        const auto accepted = [&net] { return net.b.sessions().directory().session_for(plexus::io::detail::inbound_slot_id(1)); };
        net.reach(net.first);
        while(accepted() == nullptr && net.ex.step())
        {
        }
        REQUIRE(accepted() != nullptr);
        accepted()->tear_down();
        net.ex.drain();
        REQUIRE(net.driver_state() == redial_state::backing_off);
        REQUIRE_FALSE(net.a.sessions().directory().session_for(net.id_b)->pending().closing());
        net.card(net.second);
        net.ex.drain();
        CHECK(net.dialed() == endpoints{net.first, net.second});
    }
    SECTION("after a refused dial")
    {
        net.reach(net.nowhere);
        net.ex.drain();
        REQUIRE(net.driver_state() == redial_state::backing_off);
        net.card(net.second);
        net.ex.drain();
        CHECK(net.dialed() == endpoints{net.nowhere, net.second});
    }
    CHECK(net.connected());
}

TEST_CASE("drop cause: a new address moves no slot that is not waiting for its redial", "[integration][drop_cause]")
{
    dropping_peer net(one_attempt());
    endpoint used = net.first;
    SECTION("in service")
    {
        net.connect(net.first);
    }
    SECTION("dialing")
    {
        net.transport_a.held = {net.first};
        net.reach(net.first);
    }
    SECTION("surrendered")
    {
        used = net.nowhere;
        net.reach(net.nowhere);
        net.ex.drain();
        REQUIRE(net.driver_state() == redial_state::surrendered);
    }
    net.card(net.second);
    net.ex.drain();
    CHECK(net.dialed() == endpoints{used});
}

TEST_CASE("drop cause: an observer hears a drop once through whichever call it overrides", "[integration][drop_cause]")
{
    dropping_peer net;
    plain_count plain;
    cause_count caused;
    net.a.observation().fanout().add(plain);
    net.a.observation().fanout().add(caused);
    net.connect(net.first);
    net.drop();
    net.advance(k_ceiling);
    CHECK(plain.calls == 1);
    CHECK(caused.calls == 1);
}
