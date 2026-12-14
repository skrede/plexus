#include "node_psk_edges.h"
#include "node_psk_common.h"
#include "node_psk_traffic.h"
#include "test_tap_channel.h"
#include "node_psk_supersede.h"

#include "plexus/node_options.h"

#include "plexus/io/endpoint.h"

#include "plexus/testing/inspect.h"

#include <catch2/catch_test_macros.hpp>

#include <chrono>

using namespace node_psk_fixture;

namespace {

using namespace std::chrono_literals;
using clock_type = std::chrono::steady_clock;

const plexus::io::endpoint k_host_a{"inproc", "host-a:5000"};

}

TEST_CASE("psk node supersede: a dialer without the key claiming an attached peer's id leaves the incumbent serving", "[node][security][psk]")
{
    const psk_credentials good     = make_credentials({make_key(0x01, 0x01)}, 0x01);
    const psk_credentials attacker = make_credentials({make_key(0x01, 0x09)}, 0x01);
    attached_rig r{psk_opts(&good), psk_opts(&good)};
    REQUIRE(r.attached());
    const std::int32_t a_disconnected = r.log_a.disconnected;
    const std::int32_t b_disconnected = r.log_b.disconnected;

    security_log log_m;
    sealed_inproc::node_type m(r.rig.ex, r.dm, make_id(0x0b), r.lm.outer, psk_opts(&attacker));
    plexus::testing::inspect(m).engine().observation().fanout().add(log_m);
    m.dial(k_host_a);
    REQUIRE(poll_until(r.rig.ex, [&] { return log_m.saw(security_kind::downgrade_refused); }));
    poll_until(r.rig.ex, [] { return false; }, 300ms);

    CHECK(r.log_a.disconnected == a_disconnected);
    CHECK(r.log_b.disconnected == b_disconnected);
    CHECK(r.log_a.rejected == 0);
    CHECK(live_sessions(r.rig.link.a) == 1);
    CHECK(delivers_fresh(r.rig.link.a, r.rig.link.b, r.rig.ex));
}

TEST_CASE("psk node supersede: a restarted peer holding the key replaces its stale session once its first sealed frame opens", "[node][security][psk]")
{
    const psk_credentials good = make_credentials({make_key(0x01, 0x01)}, 0x01);
    attached_rig r{psk_opts(&good), psk_opts(&good)};
    REQUIRE(poll_until(r.rig.ex, [&] { return r.rig.link.connected(); }));

    edge_log log_c;
    sealed_inproc::node_type c(r.rig.ex, r.dm, make_id(0x0b), r.lm.outer, psk_opts(&good));
    plexus::testing::inspect(c).engine().observation().fanout().add(log_c);
    c.dial(k_host_a);
    REQUIRE(poll_until(r.rig.ex, [&] { return log_c.connected > 0; }));
    REQUIRE(delivers_marker(r.rig.link.a, c, r.rig.ex));

    CHECK(r.log_a.connected == 1);
    CHECK(r.log_a.reconnected == 0);
    CHECK(r.log_a.disconnected == 0);
    CHECK(live_sessions(r.rig.link.a) == 1);
}

TEST_CASE("psk node supersede: a newcomer that never sends a sealed frame is closed after one handshake window while the incumbent serves", "[node][security][psk]")
{
    const psk_credentials good = make_credentials({make_key(0x01, 0x01)}, 0x01);
    warn_log warns;
    plexus::node_options opts_a = psk_opts(&good);
    opts_a.handshake_timeout    = 300ms;
    opts_a.logger               = &warns;
    attached_rig r{opts_a, psk_opts(&good)};
    REQUIRE(r.attached());

    silent_claimant raw{r.rig.ex, r.rig.bus, make_id(0x0b)};
    const clock_type::time_point dialed = clock_type::now();
    raw.transport.dial(k_host_a);
    const bool closed = poll_until(r.rig.ex, [&] { return raw.closed_at.has_value(); }, 1300ms);

    CHECK(closed);
    if(closed)
    {
        CHECK(*raw.closed_at - dialed >= 300ms);
        CHECK(*raw.closed_at - dialed <= 1300ms);
    }
    CHECK(r.log_a.connected == 1);
    CHECK(r.log_a.disconnected == 0);
    CHECK(r.log_a.rejected == 0);
    CHECK(r.log_b.disconnected == 0);
    CHECK(warns.starting_with("plexus: unconfirmed session claiming ") == 1);
    CHECK(delivers_fresh(r.rig.link.a, r.rig.link.b, r.rig.ex));
}
