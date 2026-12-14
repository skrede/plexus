#include "test_dial_expiry_common.h"

#include "plexus/io/handshake_fsm.h"
#include "plexus/io/reconnect_options.h"

#include <catch2/catch_test_macros.hpp>

#include <chrono>
#include <cstdint>
#include <optional>

using namespace dial_expiry_fixture;
using namespace std::chrono_literals;

TEST_CASE("dial expiry: a dial whose first handshake request is lost is redialed one seeded backoff after its window and attaches", "[integration][dial_expiry]")
{
    manual_clock::reset();
    const reconnect_options cfg = forever_cfg();
    const std::uint64_t seed    = seed_with_first_backoff(cfg, 2ms);
    const auto d                = first_backoff(cfg, seed);
    expiry_pair net(cfg, seed);
    net.b.links().listen(net.ep_b);
    net.reach_muted();
    REQUIRE(net.transport_a.relay_count() == 1);
    REQUIRE(net.requests_on(0) == 1);
    net.transport_a.silence(mute::none);

    net.advance(k_window + 1ms);
    REQUIRE(net.rec.for_peer(net.id_b).rejected == 1);
    CHECK(net.rec.for_peer(net.id_b).last_reason == plexus::io::handshake_outcome::none);
    net.advance(d - 1ms);
    CHECK(net.transport_a.relay_count() == 1);
    net.advance(1ms);
    REQUIRE(net.transport_a.relay_count() == 2);
    CHECK(net.transport_a.relay_at(1).sent().front().at - net.transport_a.relay_at(0).sent().front().at == k_window + 1ms + d);
    CHECK(net.a.sessions().directory().is_connected(net.id_b));
    CHECK(net.b.sessions().directory().is_connected(net.id_a));
}

TEST_CASE("dial expiry: each expired handshake counts a failed attempt until a bounded redial surrenders, the dead edge last", "[integration][dial_expiry]")
{
    manual_clock::reset();
    expiry_pair net(reconnect_options{100ms, 10000ms, std::uint32_t{3}, std::nullopt});
    net.b.links().listen(net.ep_b);
    net.reach_muted();

    net.advance(k_window + 1ms);
    CHECK(net.a.sessions().directory().attempt_count(net.id_b) == 1);
    CHECK(net.advance_until([&] { return net.a.sessions().directory().is_dead(net.id_b); }, 10s));
    net.ex.drain();
    CHECK(net.rec.for_peer(net.id_b).rejected == 3);
    CHECK(net.rec.for_peer(net.id_b).dead == 1);
    CHECK(net.transport_a.relay_count() == 3);
    CHECK(net.a.sessions().directory().attempt_count(net.id_b) == 3);
    CHECK(net.order.edges == "rrrd");
}

TEST_CASE("dial expiry: a dial with a handshake retry budget re-sends on its channel before its expiry redials", "[integration][dial_expiry]")
{
    manual_clock::reset();
    expiry_pair net(forever_cfg(), k_seed, dialer_cfg(2));
    net.b.links().listen(net.ep_b);
    net.reach_muted();
    net.advance(k_window + 1ms);
    net.advance(k_window + 1ms);
    REQUIRE(net.requests_on(0) == 3);
    REQUIRE(net.transport_a.relay_count() == 1);
    REQUIRE(net.rec.for_peer(net.id_b).rejected == 0);
    net.transport_a.silence(mute::none);

    net.advance(k_window + 1ms);
    REQUIRE(net.rec.for_peer(net.id_b).rejected == 1);
    CHECK(net.advance_until([&] { return net.a.sessions().directory().is_connected(net.id_b); }, 5s));
    CHECK(net.transport_a.relay_count() == 2);
    CHECK(net.requests_on(0) == 3);
}
