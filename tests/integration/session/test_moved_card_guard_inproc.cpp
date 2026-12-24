// Who may not follow a moved card, and what the slot does instead.

#include "test_moved_card_common.h"

#include "plexus/io/endpoint.h"
#include "plexus/io/handshake_protocol.h"

#include "plexus/node_id.h"

#include <catch2/catch_test_macros.hpp>

#include <catch2/generators/catch_generators.hpp>

#include <vector>
#include <cstddef>
#include <cstdint>

using namespace moved_card_fixture;
using plexus::io::handshake_outcome;

using endpoints = std::vector<endpoint>;

namespace {

// A second peer of A's that holds the address B's card moves to.
struct claimed_address
{
    explicit claimed_address(const reconnect_options &redial = forever_cfg())
            : net(false, redial)
            , transport_c(net.ex, net.bus)
            , c(transport_c, net.ex, make_cfg(0xC3), k_long_timeout, forever_cfg(), k_seed, net.sink)
            , id_c(make_id(0xC3))
            , claimed("inproc", "node-c")
            , elsewhere("inproc", "node-c-elsewhere")
    {
        c.links().listen(claimed);
        c.links().listen(elsewhere);
        net.connect(net.first);
        net.a.note_peer(id_c, claimed);
        net.a.links().reach_peer(id_c);
        net.ex.drain();
        REQUIRE(net.a.sessions().directory().is_connected(id_c));
        net.card(claimed);
    }

    void drop_c()
    {
        auto *served = c.sessions().directory().session_for(net.id_a);
        REQUIRE(served != nullptr);
        served->tear_down();
        net.ex.drain();
    }

    moving_peer net;
    transport_t transport_c;
    engine c;
    plexus::node_id id_c;
    endpoint claimed;
    endpoint elsewhere;
};

}

TEST_CASE("moved card: an address another peer holds is refused and the old one is redialed", "[integration][moved_card]")
{
    claimed_address t;
    t.net.drop();
    CHECK(t.net.attempts() == 1);
    t.net.advance(k_ceiling);
    CHECK(t.net.dialed() == endpoints{t.net.first, t.claimed, t.net.first});
    CHECK(t.net.connected());
    CHECK(t.net.a.sessions().directory().is_connected(t.id_c));
}

TEST_CASE("moved card: a refused address is dialed at the end of a later session once its holder has moved away", "[integration][moved_card]")
{
    claimed_address t;
    t.net.drop();
    t.net.advance(k_ceiling);
    REQUIRE(t.net.connected());
    t.net.a.note_peer(t.id_c, t.elsewhere);
    t.drop_c();
    REQUIRE(t.net.dialed().back() == t.elsewhere);

    t.net.drop();
    CHECK(t.net.dialed().back() == t.claimed);
}

TEST_CASE("moved card: a peer that spends its last attempt while its new address is refused is reported dead once", "[integration][moved_card]")
{
    claimed_address t(one_attempt());
    t.net.drop();
    CHECK(t.net.edges().disconnected == 1);
    CHECK(t.net.edges().dead == 1);
    CHECK(t.net.a.sessions().directory().is_dead(t.net.id_b));
    t.net.advance(k_ceiling);
    CHECK(t.net.dialed() == endpoints{t.net.first, t.claimed});
}

TEST_CASE("moved card: a peer that is forgotten, hung up or closed is not dialed at its new address", "[integration][moved_card]")
{
    moving_peer net;
    const auto stop = [&net](std::int32_t how)
    {
        if(how == 0)
            net.a.forget(net.id_b);
        else if(how == 1)
            net.a.sessions().registry().hang_up(net.id_b);
        else
            net.a.close();
    };
    const std::int32_t how = GENERATE(0, 1, 2);

    SECTION("with its session live")
    {
        net.connect(net.first);
        net.card(net.second);
        stop(how);
        if(how == 0)
            net.drop();
    }
    SECTION("with its dial in flight")
    {
        net.transport_a.held = {net.first};
        net.reach(net.first);
        net.card(net.second);
        stop(how);
    }
    net.ex.drain();
    for(std::size_t i = 0; i < 3; ++i)
        net.advance(k_ceiling);
    CHECK(net.dialed() == endpoints{net.first});
}

TEST_CASE("moved card: a peer forgotten and announced again is dialed only at the address of its last card", "[integration][moved_card]")
{
    moving_peer net;
    net.connect(net.first);
    net.card(net.nowhere);
    net.a.forget(net.id_b);
    net.drop();
    net.reach(net.second);
    net.ex.drain();
    CHECK(net.dialed() == endpoints{net.first, net.second});
    CHECK(net.connected());
}

TEST_CASE("moved card: a peer that moves is dialed at its new address when the old one refuses the handshake", "[integration][moved_card]")
{
    moving_peer net;
    transport_t transport_old(net.ex, net.bus);
    const endpoint old{"inproc", "node-old"};

    SECTION("because another peer took over the old address")
    {
        engine other(transport_old, net.ex, make_cfg(0xC3), k_long_timeout, forever_cfg(), k_seed, net.sink);
        other.links().listen(old);
        net.reach(old);
        net.card(net.second);
        net.ex.drain();
        CHECK(net.edges().last_reason == handshake_outcome::reject_identity);
        CHECK(net.dialed() == endpoints{old, net.second});
    }
    SECTION("because the peer still ran an older, incompatible version there")
    {
        plexus::io::handshake_fsm_config cfg = make_cfg(0xB2);
        cfg.version_major                    = 0;
        cfg.compatible_version_major         = 0;
        engine other(transport_old, net.ex, cfg, k_long_timeout, forever_cfg(), k_seed, net.sink);
        other.links().listen(old);
        net.reach(old);
        net.card(net.second);
        net.ex.drain();
        CHECK(net.edges().last_reason == handshake_outcome::reject_version);
        CHECK(net.dialed() == endpoints{old, net.second});
    }
    CHECK(net.edges().rejected == 1);
    CHECK(net.connected());
    CHECK(net.a.awareness().routes().peers().dial_target(net.id_b) == net.second);
}

TEST_CASE("moved card: a peer whose session was accepted is dialed at its new address by the next reach, not by the session's end", "[integration][moved_card]")
{
    moving_peer net;
    net.b.note_peer(net.id_a, net.ep_a);
    net.b.links().reach_peer(net.id_a);
    net.ex.drain();
    REQUIRE(net.connected());
    net.card(net.second);

    net.b.forget(net.id_a);
    auto *dialer = net.b.sessions().directory().session_for(net.id_a);
    REQUIRE(dialer != nullptr);
    dialer->tear_down();
    net.ex.drain();
    net.advance(k_ceiling);
    CHECK(net.dialed().empty());
    CHECK_FALSE(net.connected());

    net.a.links().reach_peer(net.id_b);
    net.ex.drain();
    CHECK(net.dialed() == endpoints{net.second});
    CHECK(net.connected());
}
