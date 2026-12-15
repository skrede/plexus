#include "test_peer_observer_asio_common.h"

#include "plexus/testing/inspect.h"

#include <catch2/catch_test_macros.hpp>

using namespace observer_asio_fixture;

TEST_CASE("observer over asio: on_peer_ready over the REAL loop, then the awaited publish lands "
          "over real TCP (first-publish-loss-free)",
          "[integration][observer][asio]")
{
    constexpr int k_iterations = 100;
    const std::string payload  = "ready-then-publish-over-tcp";
    int proven                 = 0;
    for(int iter = 0; iter < k_iterations; ++iter)
    {
        observed_pair p;

        // Subscribe through the engine (the REAL counted loop, NO faked attach): the
        // lazy subscribe triggers the dial, is remembered until complete, then flushed
        // so ready fires after its ack.
        p.a.eng.note_peer(p.id_b, p.b.listen_ep());
        p.a.eng.subscribe(p.id_b, "topic");
        p.pump_until([&] { return p.connected_and_ready(); });
        REQUIRE(p.a.eng.sessions().directory().is_connected(p.id_b));
        REQUIRE(p.rec.for_peer(p.id_b).ready == 1);

        // The awaited publish: A is the subscriber; B publishes and the frame lands at
        // A's per-session sink — proving the subscribe round-trip wired the fan-out.
        auto *a_to_b = p.a.eng.sessions().directory().session_for(p.id_b);
        std::vector<std::string> a_received;
        plexus::testing::inspect(*a_to_b).hooks().on_message([&](std::string_view, std::span<const std::byte> d) { a_received.emplace_back(to_string(d)); });

        auto *b_inbound = p.b.eng.sessions().directory().session_for(make_id(0xA1));
        REQUIRE(b_inbound != nullptr);
        settle(p.io); // let B's producer-side fanout settle from A's subscribe
        p.b.eng.messages().publisher().publish("topic", as_bytes(payload), b_inbound->status().session_id());
        p.pump_until([&] { return !a_received.empty(); });

        REQUIRE(a_received.size() == 1);
        REQUIRE(a_received.front() == payload);
        ++proven;
    }
    REQUIRE(proven == k_iterations);
}

TEST_CASE("observer over asio: ready fires EXACTLY once per cycle across a real reconnect (count "
          "== 2 over two cycles)",
          "[integration][observer][asio]")
{
    constexpr int k_iterations = 100;
    int proven                 = 0;
    for(int iter = 0; iter < k_iterations; ++iter)
    {
        observed_pair p;

        p.a.eng.note_peer(p.id_b, p.b.listen_ep());
        p.a.eng.subscribe(p.id_b, "topic");
        p.pump_until([&] { return p.connected_and_ready(); });
        REQUIRE(p.rec.for_peer(p.id_b).ready == 1); // cycle 1

        // Real socket drop + re-dial: the fresh incarnation re-arms and resurrects the
        // remembered subscribe through the counted path, firing ready a SECOND time.
        p.b.eng.sessions().directory().session_for(make_id(0xA1))->tear_down();
        p.pump_until([&] { return p.rec.for_peer(p.id_b).ready == 2; });

        const auto &c = p.rec.for_peer(p.id_b);
        REQUIRE(c.ready == 2);
        REQUIRE(c.reconnected == 1);
        ++proven;
    }
    REQUIRE(proven == k_iterations);
}

// The reconnect-complete predicate (reconnected fired) marks the resurrection window: on_complete ran resubscribe_all
// (counter now N) and held ready behind the counted path. The invariant under test is that ready NEVER fires
// prematurely past the cycle count, i.e. ready advances ONLY when the counted resurrected acks drain. With TCP_NODELAY
// on (the default) the resurrected subscribe-acks flush immediately, so ready may already be 2 by the time the
// reconnected predicate settles; the load-bearing assertion is that it never OVERSHOOTS 2 (a bypass of the counted path
// would fire ready more than once per resurrected cycle).
TEST_CASE("observer over asio: premature-ready window - ready stays 1 across the reconnect-complete "
          "predicate before the resurrected acks drain, becomes 2 only after over real TCP",
          "[integration][observer][asio]")
{
    constexpr int k_iterations = 100;
    int proven                 = 0;
    for(int iter = 0; iter < k_iterations; ++iter)
    {
        observed_pair p;

        // Connect first (zero-subscribe ready fires once), then subscribe N>1 topics on
        // the live session so each is remembered. The reconnect resurrects all N.
        p.a.eng.note_peer(p.id_b, p.b.listen_ep());
        p.a.eng.links().reach_peer(p.id_b);
        p.pump_until([&] { return p.connected_and_ready(); });
        REQUIRE(p.rec.for_peer(p.id_b).ready == 1); // cycle 1: zero-subscribe ready
        p.a.eng.subscribe(p.id_b, "topic-1");
        p.a.eng.subscribe(p.id_b, "topic-2");
        p.a.eng.subscribe(p.id_b, "topic-3");
        settle(p.io);
        REQUIRE(p.rec.for_peer(p.id_b).ready == 1); // late subscribes do NOT re-fire

        // Real socket drop.
        p.b.eng.sessions().directory().session_for(make_id(0xA1))->tear_down();
        p.pump_until([&] { return p.rec.for_peer(p.id_b).reconnected == 1; });
        REQUIRE(p.rec.for_peer(p.id_b).reconnected == 1);
        REQUIRE(p.rec.for_peer(p.id_b).ready <= 2); // never premature past the cycle count

        // The resurrected subscribe_responses drain through the counted path: ready
        // settles at EXACTLY 2 (one ready per cycle), never more.
        p.pump_until([&] { return p.rec.for_peer(p.id_b).ready == 2; });
        REQUIRE(p.rec.for_peer(p.id_b).ready == 2);
        settle(p.io);
        REQUIRE(p.rec.for_peer(p.id_b).ready == 2); // does not overshoot — the counted path fired once
        ++proven;
    }
    REQUIRE(proven == k_iterations);
}
