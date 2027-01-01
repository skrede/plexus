#include "test_deadline_liveliness_common.h"

#include <catch2/catch_test_macros.hpp>

using namespace deadline_fixture;

TEST_CASE("deadline liveliness: a data gap beyond the requested deadline fires exactly one "
          "missed-deadline")
{
    int proven = 0;
    for(int iter = 0; iter < k_loops; ++iter)
    {
        manual_clock::reset();
        net n;

        // A subscribes to B's topic with its OWN requested deadline.
        n.subscribe_to_b(subscriber_qos{.requested_deadline_ns = ns_of(k_period)});
        engine::session_type &b_to_a = n.b_to_a();

        // A first data frame stamps the deadline clock.
        n.publish_from_b(b_to_a, "d0");

        // A short gap (under the period) fires nothing.
        n.advance(k_tick_granularity);
        REQUIRE(n.count(liveness_kind::missed_deadline) == 0);

        // Resume, then lapse past the period: exactly one missed-deadline.
        n.publish_from_b(b_to_a, "d1");
        n.advance(k_period + k_tick_granularity);
        REQUIRE(n.count(liveness_kind::missed_deadline) == 1);

        // A further tick while still lapsed fires NO second event (edge-latched).
        n.advance(k_tick_granularity);
        REQUIRE(n.count(liveness_kind::missed_deadline) == 1);

        // Resume clears the latch; a second lapse re-fires.
        n.publish_from_b(b_to_a, "d2");
        n.advance(k_period + k_tick_granularity);
        REQUIRE(n.count(liveness_kind::missed_deadline) == 2);

        ++proven;
    }
    REQUIRE(proven == k_loops);
}

TEST_CASE("deadline liveliness: a heartbeat lapse beyond the lease fires exactly one lease-expiry; "
          "a continuing heartbeat keeps it alive")
{
    int proven = 0;
    for(int iter = 0; iter < k_loops; ++iter)
    {
        manual_clock::reset();
        net n;

        // A subscribes with only a lease requested (no deadline).
        n.subscribe_to_b(subscriber_qos{.requested_lease_ns = ns_of(k_lease)});

        // With the tick emitting keepalive heartbeats across the live connection,
        // advancing several lease windows must NOT expire the lease (presence asserted).
        // Step a tick at a time so each tick's heartbeat refreshes presence before the
        // gap grows — the decoupled-token semantics (alive on the heartbeat alone, no
        // data flowing).
        const int steps = 2 * static_cast<int>(k_lease / k_tick_granularity);
        for(int s = 0; s < steps; ++s)
            n.advance(k_tick_granularity);
        REQUIRE(n.count(liveness_kind::lease_expired) == 0);

        // Now silence the peer: stop B's tick so no heartbeat AND no data reaches A over the
        // live session. (A's own tick keeps firing but stamps nothing for B once silent.)
        n.b.sweep().monitor().shutdown();
        n.drive();

        // A presence gap beyond the lease: exactly one lease-expiry. Step a tick at a time, as
        // above: A judges the gap on its own ticks, so one jump would expire a peer that is not silent.
        for(auto t = std::chrono::nanoseconds(0); t < k_lease + k_tick_granularity; t += k_tick_granularity)
            n.advance(k_tick_granularity);
        const int expired = n.count(liveness_kind::lease_expired);
        REQUIRE(expired == 1);

        ++proven;
    }
    REQUIRE(proven == k_loops);
}
