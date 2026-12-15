#include "test_rxo_compatibility_common.h"

#include <catch2/catch_test_macros.hpp>

using namespace rxo_fixture;

TEST_CASE("rxo compatibility: a strict incompatible reliability pair is refused, a compatible pair "
          "communicates")
{
    int proven = 0;
    for(int iter = 0; iter < k_loops; ++iter)
    {
        // The incompatible leg: the producer offers best_effort, the strict subscriber
        // requests reliable -> refused with incompatible_qos, NO data delivered.
        {
            session_link l;
            l.negotiate(plexus::topic_qos{.reliability = reliability::best_effort},
                        subscriber_qos{.durability_mode = durability::none, .requested_reliability_reliable = true, .rxo = rxo_mode::strict});
            require_refused_without_data(l);
        }
        // The compatible leg: the producer offers reliable, the same strict subscriber
        // is admitted and a publish DELIVERS, with no refusal/degraded fire.
        {
            session_link l;
            l.negotiate(plexus::topic_qos{.reliability = reliability::reliable},
                        subscriber_qos{.durability_mode = durability::none, .requested_reliability_reliable = true, .rxo = rxo_mode::strict});
            REQUIRE(l.refusals.empty());
            REQUIRE(l.degraded.empty());

            require_payload_delivered(l);
        }
        ++proven;
    }
    REQUIRE(proven == k_loops);
}

TEST_CASE("rxo compatibility: the same incompatible reliability pair connects under permissive and "
          "surfaces the degraded field")
{
    int proven = 0;
    for(int iter = 0; iter < k_loops; ++iter)
    {
        session_link l;
        // The SAME best_effort/reliable mismatch under permissive: connect + surface.
        l.negotiate(plexus::topic_qos{.reliability = reliability::best_effort},
                    subscriber_qos{.durability_mode = durability::none, .requested_reliability_reliable = true, .rxo = rxo_mode::permissive});
        REQUIRE(l.refusals.empty());
        REQUIRE(l.degraded.size() == 1);                         // the observable FIRED
        REQUIRE(l.degraded[0] != 0);                             // NON-EMPTY (non-silent)
        REQUIRE((l.degraded[0] & k_rxo_field_reliability) != 0); // names the right field

        require_payload_delivered(l); // permissive: data flows
        ++proven;
    }
    REQUIRE(proven == k_loops);
}

TEST_CASE("rxo compatibility: a strict incompatible durability pair is refused and permissive "
          "surfaces it")
{
    int proven = 0;
    for(int iter = 0; iter < k_loops; ++iter)
    {
        // A non-latching producer offers `none`; a durability::all request is incompatible.
        {
            session_link l;
            l.negotiate(plexus::topic_qos{.latch = false}, subscriber_qos{.durability_mode = durability::all, .rxo = rxo_mode::strict});
            REQUIRE(l.refusals.size() == 1);
            REQUIRE(l.refusals[0] == subscribe_status::incompatible_qos);
        }
        {
            session_link l;
            l.negotiate(plexus::topic_qos{.latch = false}, subscriber_qos{.durability_mode = durability::all, .rxo = rxo_mode::permissive});
            REQUIRE(l.refusals.empty());
            REQUIRE(l.degraded.size() == 1);
            REQUIRE((l.degraded[0] & k_rxo_field_durability) != 0);
        }
        // A latching producer + the same request is admitted with no degraded fire.
        {
            session_link l;
            l.negotiate(plexus::topic_qos{.latch = true}, subscriber_qos{.durability_mode = durability::all, .rxo = rxo_mode::permissive});
            REQUIRE(l.refusals.empty());
            REQUIRE(l.degraded.empty());
        }
        ++proven;
    }
    REQUIRE(proven == k_loops);
}
