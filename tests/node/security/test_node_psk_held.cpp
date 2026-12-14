#include "node_psk_edges.h"
#include "node_psk_common.h"
#include "node_psk_traffic.h"
#include "test_tap_channel.h"
#include "node_psk_supersede.h"

#include "plexus/node_options.h"

#include "plexus/io/endpoint.h"

#include "plexus/inproc/inproc_bus.h"
#include "plexus/inproc/inproc_executor.h"
#include "plexus/inproc/inproc_transport.h"

#include "plexus/discovery/static_discovery.h"

#include "plexus/testing/inspect.h"

#include <catch2/catch_test_macros.hpp>

#include <chrono>

using namespace node_psk_fixture;

namespace {

using namespace std::chrono_literals;
using clock_type = std::chrono::steady_clock;

const plexus::io::endpoint k_host_r{"inproc", "host-r:5000"};
const plexus::io::endpoint k_host_x{"inproc", "host-x:5000"};

// Two listening nodes sharing one key. The responder's id sorts below the peer's, so of a crossed pair the tie-break
// keeps the responder's accepted session.
struct listening_pair
{
    edge_log log_r;
    edge_log log_x;
    plexus::inproc::inproc_bus<> bus;
    plexus::inproc::inproc_executor<> ex;
    plexus::inproc::inproc_transport<> tr;
    plexus::inproc::inproc_transport<> tx;
    sealed_inproc lr;
    sealed_inproc lx;
    plexus::discovery::static_discovery dr;
    plexus::discovery::static_discovery dx;
    sealed_inproc::node_type r;
    sealed_inproc::node_type x;

    listening_pair(const plexus::node_options &opts_r, const plexus::node_options &opts_x)
            : log_r()
            , log_x()
            , bus()
            , ex(bus)
            , tr(ex, bus)
            , tx(ex, bus)
            , lr(tr)
            , lx(tx)
            , dr({})
            , dx({})
            , r(ex, dr, make_id(0x0a), lr.outer, opts_r)
            , x(ex, dx, make_id(0x0b), lx.outer, opts_x)
    {
        plexus::testing::inspect(r).engine().observation().fanout().add(log_r);
        plexus::testing::inspect(x).engine().observation().fanout().add(log_x);
        r.listen(k_host_r);
        x.listen(k_host_x);
    }
};

}

TEST_CASE("psk node hold: a keyless claimant of a peer's id held before the responder dials that peer never connects and leaves the authenticated session serving",
          "[node][security][psk]")
{
    const psk_credentials good = make_credentials({make_key(0x01, 0x01)}, 0x01);
    warn_log warns;
    plexus::node_options opts_r = psk_opts(&good);
    opts_r.handshake_timeout    = 300ms;
    opts_r.logger               = &warns;
    listening_pair p{opts_r, psk_opts(&good)};

    silent_claimant raw{p.ex, p.bus, make_id(0x0b)};
    const clock_type::time_point claimed = clock_type::now();
    raw.transport.dial(k_host_r);
    REQUIRE(poll_until(p.ex, [&] { return raw.channel != nullptr; }));
    p.ex.drain();
    p.r.dial(k_host_x);
    REQUIRE(poll_until(p.ex, [&] { return p.log_x.connected > 0; }));
    poll_until(p.ex, [] { return false; }, 100ms);

    CHECK(p.log_r.connected == 1);
    CHECK(p.log_r.connected_accepted == 0);
    CHECK(live_sessions(p.r) == 1);
    CHECK(delivers_fresh(p.r, p.x, p.ex));
    const bool closed = poll_until(p.ex, [&] { return raw.closed_at.has_value(); }, 1300ms);
    CHECK(closed);
    if(closed)
        CHECK(*raw.closed_at - claimed >= 300ms);
    CHECK(p.log_r.connected_accepted == 0);
    CHECK(p.log_r.rejected == 0);
    CHECK(p.log_r.disconnected == 0);
    CHECK(warns.starting_with("plexus: unconfirmed session claiming ") == 1);
    CHECK(delivers_fresh(p.r, p.x, p.ex));
}

TEST_CASE("psk node hold: a dialer holding the key connects at once through its first heartbeat", "[node][security][psk]")
{
    const psk_credentials good           = make_credentials({make_key(0x01, 0x01)}, 0x01);
    plexus::node_options opts_x          = psk_opts(&good);
    opts_x.liveliness.heartbeat_interval = 10s;
    listening_pair p{psk_opts(&good), opts_x};

    p.x.dial(k_host_r);

    REQUIRE(poll_until(p.ex, [&] { return p.log_r.connected > 0; }, 1000ms));
    CHECK(p.log_r.connected == 1);
    CHECK(p.log_r.connected_accepted == 1);
    CHECK(p.log_x.connected == 1);
    CHECK(live_sessions(p.r) == 1);
    CHECK(delivers_fresh(p.r, p.x, p.ex));
}
