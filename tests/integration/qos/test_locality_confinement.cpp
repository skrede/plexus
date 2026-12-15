#include "test_locality_confinement_common.h"

#include <catch2/catch_test_macros.hpp>

using namespace locality_confinement_fixture;

TEST_CASE("locality confinement: the synthetic inproc scheme is anchored to the production process "
          "tier",
          "[integration][locality][confinement]")
{
    // Without this anchor the process-tier confinement could pass for the wrong reason
    // if the synthetic scheme ever diverged from the classifier the production path uses.
    REQUIRE(tier_of("inproc") == locality::process);
    REQUIRE(tier_of("unix") == locality::local);
    REQUIRE(tier_of("tcp") == locality::remote);
}

namespace {

using forwarder = plexus::io::message_forwarder<tagged_policy>;

struct reach_delta
{
    std::size_t local;
    std::size_t remote;
};

// The realistic subscriber set: a node fans toward WIRE peers only — a same-host
// AF_UNIX peer (local tier) and an off-host TCP peer (remote tier). No process-tier
// subscriber exists, because the process tier currently ships as the BIT +
// CONFINEMENT only (no in-process positive-delivery sink yet) — so a process-confined
// topic reaches NO channel here, the pure-isolation property.
struct wire_subscribers
{
    wire_subscribers()
            : fqn{"demo.confined.topic"}
            , payload{"confined-bytes"}
            , local_ch{"unix"}
            , remote_ch{"tcp"}
            , sink{}
            , fwd{sink}
    {
        REQUIRE(fwd.admission().attach_for_fanout(forwarder::peer{local_ch, "local-node"}, fqn));
        REQUIRE(fwd.admission().attach_for_fanout(forwarder::peer{remote_ch, "remote-node"}, fqn));
    }

    // Declares the topic with the reach mask, publishes once, and returns how many sends each channel took.
    reach_delta publish_under(locality reach)
    {
        fwd.declare(fqn, plexus::topic_qos{.reach = reach});
        const auto l0 = local_ch.sends, r0 = remote_ch.sends;
        fwd.publisher().publish(fqn, as_bytes(payload));
        return {local_ch.sends - l0, remote_ch.sends - r0};
    }

    const std::string fqn;
    const std::string payload;
    tagged_channel local_ch;
    tagged_channel remote_ch;
    plexus::log::null_logger sink;
    forwarder fwd;
};

}

TEST_CASE("locality confinement: the fan-out gate delivers a topic only to its in-mask tiers (full "
          "matrix), looped",
          "[integration][locality][confinement]")
{
    constexpr int k_iterations = 100;

    int proven = 0;
    for(int iter = 0; iter < k_iterations; ++iter)
    {
        wire_subscribers s;

        // process-only: reaches NO wire channel (process ships as confinement-only).
        const reach_delta process_only = s.publish_under(locality::process);
        REQUIRE(process_only.local == 0); // a process-only topic touches no off-process transport
        REQUIRE(process_only.remote == 0);

        // process|local: reaches the local channel, NEVER the remote one.
        const reach_delta process_local = s.publish_under(locality::process | locality::local);
        REQUIRE(process_local.local == 1);  // the local AF_UNIX-tier peer receives
        REQUIRE(process_local.remote == 0); // process|local NEVER goes remote

        // remote-only: reaches only the remote channel.
        const reach_delta remote_only = s.publish_under(locality::remote);
        REQUIRE(remote_only.local == 0); // a local peer is NEVER reached by a remote topic
        REQUIRE(remote_only.remote == 1);

        // any (default): reaches all wire channels.
        const reach_delta any = s.publish_under(locality::any);
        REQUIRE(any.local == 1);
        REQUIRE(any.remote == 1);

        ++proven;
    }
    REQUIRE(proven == k_iterations);
}

// ---- The demand-side gate (engine-driven), deterministic over the inproc bus ----
