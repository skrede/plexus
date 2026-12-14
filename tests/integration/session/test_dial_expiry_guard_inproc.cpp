#include "test_dial_expiry_common.h"

#include "plexus/io/handshake_fsm.h"
#include "plexus/io/reconnect_options.h"

#include "plexus/io/detail/session_slot.h"

#include <catch2/catch_test_macros.hpp>

#include <chrono>
#include <cstddef>
#include <optional>

using namespace dial_expiry_fixture;
using namespace std::chrono_literals;

TEST_CASE("dial expiry: a dialer that starts before its listener is refused, redialed and attached once the listener comes up", "[integration][dial_expiry]")
{
    manual_clock::reset();
    expiry_pair net;
    net.a.note_peer(net.id_b, net.ep_b);
    net.a.links().reach_peer(net.id_b);
    net.ex.drain();
    REQUIRE(net.a.sessions().directory().attempt_count(net.id_b) >= 1);
    CHECK(net.transport_a.relay_count() == 0);

    net.b.links().listen(net.ep_b);
    CHECK(net.advance_until([&] { return net.a.sessions().directory().is_connected(net.id_b); }, 15s));
    CHECK(net.rec.for_peer(net.id_b).rejected == 0);
}

TEST_CASE("dial expiry: a handshake refused for its version is not redialed", "[integration][dial_expiry]")
{
    manual_clock::reset();
    expiry_pair net(forever_cfg(), k_seed, dialer_cfg(0, 2));
    net.b.links().listen(net.ep_b);
    net.a.note_peer(net.id_b, net.ep_b);
    net.a.links().reach_peer(net.id_b);
    net.ex.drain();
    REQUIRE(net.rec.for_peer(net.id_b).rejected == 1);
    REQUIRE(net.rec.for_peer(net.id_b).last_reason == plexus::io::handshake_outcome::reject_version);

    net.advance_until([] { return false; }, 10 * k_window + 20s);
    CHECK(net.rec.for_peer(net.id_b).rejected == 1);
    CHECK(net.a.sessions().directory().attempt_count(net.id_b) == 0);
    CHECK(net.transport_a.relay_count() == 1);
}

TEST_CASE("dial expiry: a drop and an expiry of one handshake count one failed attempt", "[integration][dial_expiry]")
{
    manual_clock::reset();
    const reconnect_options cfg{1000ms, 10000ms, std::nullopt, std::nullopt};
    expiry_pair net(cfg, seed_with_first_backoff(cfg, 3ms));
    net.b.links().listen(net.ep_b);
    net.reach_muted();
    net.advance(k_window - 1ms);
    auto *accepted = net.b.sessions().directory().session_for(plexus::io::detail::inbound_slot_id(1));
    REQUIRE(accepted != nullptr);
    accepted->tear_down();
    net.ex.drain();
    REQUIRE(net.a.sessions().directory().attempt_count(net.id_b) == 1);

    net.advance(2ms);
    REQUIRE(net.transport_a.relay_count() == 1);
    CHECK(net.rec.for_peer(net.id_b).rejected == 1);
    CHECK(net.a.sessions().directory().attempt_count(net.id_b) == 1);
}

TEST_CASE("dial expiry: a dial whose handshake expires while its peer's dial to it is connected leaves one session and stops redialing", "[integration][dial_expiry]")
{
    manual_clock::reset();
    expiry_pair net;
    net.a.links().listen(net.ep_a);
    net.b.links().listen(net.ep_b);
    net.b.note_peer(net.id_a, net.ep_a);
    net.b.links().reach_peer(net.id_a);
    net.ex.drain();
    REQUIRE(net.a.sessions().directory().is_connected(net.id_b));
    REQUIRE(net.b.sessions().directory().is_connected(net.id_a));

    net.transport_a.silence(mute::all);
    net.a.links().dial_endpoint(net.ep_b);
    net.ex.drain();
    net.transport_a.silence(mute::none);
    net.advance_until([] { return false; }, 5s);
    const std::size_t relays = net.transport_a.relay_count();
    net.advance_until([] { return false; }, 5s);
    CHECK(net.transport_a.relay_count() == relays);
    CHECK(net.complete_for(net.a, net.id_b) == 1);
    CHECK(net.complete_for(net.b, net.id_a) == 1);
    CHECK(net.a.sessions().directory().is_connected(net.id_b));
    CHECK(net.b.sessions().directory().is_connected(net.id_a));
    CHECK(net.rec.for_peer(net.id_b).disconnected == 0);
}
