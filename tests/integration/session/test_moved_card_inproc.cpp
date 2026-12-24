// A card that moves a peer while the slot still serves the old address is followed once that session or dial has ended.

#include "test_moved_card_common.h"

#include "plexus/io/endpoint.h"
#include "plexus/io/io_error.h"
#include "plexus/io/disconnect_cause.h"

#include <catch2/catch_test_macros.hpp>

#include <catch2/generators/catch_generators.hpp>

#include <vector>
#include <cstdint>

using namespace moved_card_fixture;
using plexus::io::io_error;

using endpoints = std::vector<endpoint>;

TEST_CASE("moved card: a connected peer that moves is dialed at its new address once its session drops", "[integration][moved_card]")
{
    const bool eager = GENERATE(false, true);
    moving_peer net(eager);
    net.connect(net.first);
    const auto *live = net.a.sessions().directory().session_for(net.id_b);
    net.card(net.second);
    net.advance(k_ceiling);
    REQUIRE(net.dialed() == endpoints{net.first});
    REQUIRE(net.a.sessions().directory().session_for(net.id_b) == live);
    REQUIRE(net.connected());

    net.drop();
    CHECK(net.dialed() == endpoints{net.first, net.second});
    CHECK(net.connected());
    CHECK(net.attempts() == 0);
    CHECK(net.edges().disconnected == 1);
    CHECK(net.edges().dead == 0);
    net.advance(k_ceiling);
    CHECK(net.dialed().size() == 2);
    CHECK(net.a.sessions().registry().slot_count() == 1);
}

TEST_CASE("moved card: a connected peer that moves is dialed at its new address once its silent session is torn down", "[integration][moved_card]")
{
    moving_peer net;
    net.connect(net.first);
    net.card(net.second);
    net.a.sessions().registry().tear_down_stale(net.id_b, plexus::io::disconnect_cause::heartbeat_timeout);
    net.ex.drain();
    CHECK(net.dialed() == endpoints{net.first, net.second});
    CHECK(net.connected());
    CHECK(net.attempts() == 0);
    CHECK(net.edges().disconnected == 1);
}

TEST_CASE("moved card: a card that arrives between the drop and the redial is dialed instead of the old address", "[integration][moved_card]")
{
    const bool eager = GENERATE(false, true);
    moving_peer net(eager);
    net.connect(net.first);
    net.drop();
    REQUIRE(net.attempts() == 1);
    net.card(net.second);
    net.ex.drain();
    CHECK(net.dialed() == endpoints{net.first, net.second});
    CHECK(net.connected());
    CHECK(net.edges().disconnected == 1);
}

TEST_CASE("moved card: a peer that moves while its dial is in flight is dialed at its new address once that dial is refused", "[integration][moved_card]")
{
    const bool eager        = GENERATE(false, true);
    const bool last_attempt = GENERATE(false, true);
    moving_peer net(eager, last_attempt ? one_attempt() : forever_cfg());
    net.reach(net.nowhere);
    net.card(net.second);
    REQUIRE(net.dialed() == endpoints{net.nowhere});
    net.ex.drain();
    CHECK(net.dialed() == endpoints{net.nowhere, net.second});
    CHECK(net.connected());
    CHECK(net.attempts() == 0);
    CHECK(net.edges().dead == 0);
}

TEST_CASE("moved card: a peer that moves while its dial is in flight is dialed at its new address once that dial times out", "[integration][moved_card]")
{
    const bool last_attempt = GENERATE(false, true);
    moving_peer net(false, last_attempt ? one_attempt() : forever_cfg());
    net.transport_a.held = {net.first};
    net.reach(net.first);
    net.card(net.second);
    net.advance(k_dial_timeout);
    CHECK(net.dialed() == endpoints{net.first, net.second});
    CHECK(net.transport_a.canceled == endpoints{net.first});
    CHECK(net.connected());
    CHECK(net.attempts() == 0);
    CHECK(net.edges().dead == 0);
}

TEST_CASE("moved card: of several moves the last one is dialed, and a move back leaves nothing waiting", "[integration][moved_card]")
{
    moving_peer net;
    net.connect(net.first);
    net.card(net.second);
    net.card(net.nowhere);

    SECTION("the last of the moves")
    {
        net.card(net.second);
        net.drop();
        CHECK(net.dialed() == endpoints{net.first, net.second});
    }
    SECTION("a move back to the address in use")
    {
        net.card(net.first);
        net.drop();
        CHECK(net.attempts() == 1);
        net.advance(k_ceiling);
        CHECK(net.dialed() == endpoints{net.first, net.first});
    }
    CHECK(net.connected());
}

TEST_CASE("moved card: the new address starts with a fresh count of attempts and hears nothing of the old dial", "[integration][moved_card]")
{
    moving_peer net;
    net.reach(net.nowhere);
    for(std::int32_t i = 0; i < 5; ++i)
        net.advance(k_ceiling);
    REQUIRE(net.attempts() > 3);
    net.transport_a.held = {net.nowhere, net.second};
    net.a.links().reach_peer(net.id_b);
    net.card(net.second);
    net.transport_a.fail(net.nowhere, io_error::connection_refused);
    net.ex.drain();
    REQUIRE(net.dialed().back() == net.second);
    CHECK(net.attempts() == 0);

    const auto slots = net.a.sessions().registry().slot_count();
    net.transport_a.fail(net.nowhere, io_error::connection_refused);
    net.transport_a.answer(net.nowhere);
    net.ex.drain();
    CHECK(net.attempts() == 0);
    CHECK(net.a.sessions().registry().driver_for(net.id_b).dialing());
    CHECK_FALSE(net.a.sessions().directory().has_session(net.id_b));
    CHECK(net.a.sessions().registry().slot_count() == slots);
}

TEST_CASE("moved card: a new address that fails is redialed with its own backoff", "[integration][moved_card]")
{
    moving_peer net(false, one_attempt());
    net.connect(net.first);
    net.card(net.nowhere);
    net.drop();
    CHECK(net.dialed() == endpoints{net.first, net.nowhere});
    CHECK(net.attempts() == 1);
    CHECK(net.edges().dead == 1);
    net.advance(k_ceiling);
    CHECK(net.dialed().size() == 2);
}
