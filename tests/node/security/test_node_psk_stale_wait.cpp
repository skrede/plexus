#include "node_psk_edges.h"
#include "node_psk_common.h"
#include "node_psk_parked.h"
#include "node_psk_traffic.h"
#include "test_tap_channel.h"
#include "node_psk_supersede.h"

#include "plexus/node_options.h"

#include "plexus/io/endpoint.h"

#include "plexus/inproc/inproc_transport.h"

#include <catch2/catch_test_macros.hpp>

#include <chrono>
#include <cstdint>

using namespace node_psk_fixture;

namespace {

using namespace std::chrono_literals;
using clock_type    = std::chrono::steady_clock;
using parked_inproc = sealed_layer<plexus::inproc::inproc_transport<>, parked_policy>;

const plexus::io::endpoint k_host_a{"inproc", "host-a:5000"};

plexus::node_options listener_opts(const psk_credentials &creds, warn_log &warns)
{
    plexus::node_options opts = psk_opts(&creds);
    opts.handshake_timeout    = 300ms;
    opts.logger               = &warns;
    return opts;
}

// The claimant's handshake expiry is queued before its request is read and runs after it; returns when it claimed.
clock_type::time_point claim_behind_queued_expiry(attached_rig<parked_inproc> &r, silent_claimant &raw)
{
    raw.transport.dial(k_host_a);
    REQUIRE(poll_until(r.rig.ex, [&] { return raw.channel != nullptr; }));
    r.rig.ex.drain();
    expiries().park();
    poll_until(r.rig.ex, [] { return false; }, 400ms);
    REQUIRE(expiries().held() > 0);
    const clock_type::time_point claimed = clock_type::now();
    raw.claim();
    r.rig.ex.drain();
    expiries().release(r.rig.ex);
    r.rig.ex.drain();
    return claimed;
}

}

TEST_CASE("psk node supersede: a handshake expiry queued behind a keyless claimant's request leaves the incumbent's identity up", "[node][security][psk]")
{
    const psk_credentials good = make_credentials({make_key(0x01, 0x01)}, 0x01);
    warn_log warns;
    attached_rig<parked_inproc> r{listener_opts(good, warns), psk_opts(&good)};
    REQUIRE(r.attached());
    const std::int32_t a_disconnected = r.log_a.disconnected;
    silent_claimant raw{r.rig.ex, r.rig.bus, make_id(0x0b), false};
    const clock_type::time_point claimed = claim_behind_queued_expiry(r, raw);

    CHECK(r.log_a.rejected == 0);
    CHECK_FALSE(raw.closed_at.has_value());
    const bool closed = poll_until(r.rig.ex, [&] { return raw.closed_at.has_value(); }, 1300ms);
    CHECK(closed);
    if(closed)
        CHECK(*raw.closed_at - claimed >= 300ms);
    CHECK(r.log_a.rejected == 0);
    CHECK(r.log_a.disconnected == a_disconnected);
    CHECK(warns.starting_with("plexus: unconfirmed session claiming ") == 1);
    CHECK(delivers_fresh(r.rig.link.a, r.rig.link.b, r.rig.ex));
}
