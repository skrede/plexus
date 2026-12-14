#include "node_psk_edges.h"
#include "node_psk_common.h"
#include "node_psk_traffic.h"
#include "test_tap_channel.h"
#include "tls_retire_drain_common.h"

#include "plexus/node.h"

#include "plexus/crypto/sealing_channel.h"
#include "plexus/crypto/sealing_transport.h"

#include "plexus/io/decorating_transport.h"
#include "plexus/io/wire_capturing_transport.h"

#include "plexus/asio/udp_policy.h"
#include "plexus/asio/udp_transport.h"

#include "plexus/tls/tls_policy.h"
#include "plexus/tls/dtls_policy.h"
#include "plexus/tls/tls_transport.h"
#include "plexus/tls/dtls_transport.h"

#include "plexus/discovery/static_discovery.h"

#include "plexus/testing/inspect.h"

#include <asio/io_context.hpp>

#include <catch2/catch_test_macros.hpp>

#include <chrono>
#include <string>

using namespace node_psk_fixture;

namespace {

using namespace std::chrono_literals;
using plexus::tls::tls_policy;
using plexus::tls::dtls_policy;
using plexus::tls::tls_transport;
using plexus::tls::dtls_transport;
using plexus::asio::udp_policy;
using plexus::asio::udp_transport;

using tls_node   = plexus::node<tls_policy, tls_transport>;
using dtls_node  = plexus::node<dtls_policy, dtls_transport>;
using sealed_tls = sealed_layer<tls_transport, tls_policy>;
// The raw composition sealing_transport refuses for a UDP inner, which the node refuses all the same.
using sealed_udp_transport = plexus::io::decorating_transport<udp_transport, udp_policy, plexus::crypto::sealing_channel>;
using captured_tls         = plexus::io::wire_capturing_transport<tls_transport, tls_policy>;
using captured_tls_node    = plexus::node<plexus::io::wire_capturing_policy<tls_policy>, captured_tls>;

template<typename Link, typename Listener>
void attach(::asio::io_context &io, Link &link, const Listener &listener, const std::string &scheme)
{
    link.a.listen({scheme, "127.0.0.1:0"});
    REQUIRE(poll_until(io, [&] { return listener.port() != 0; }));
    link.b.dial({scheme, "127.0.0.1:" + std::to_string(listener.port())});
}

template<typename P, typename T>
concept composes_node = requires { typename plexus::node<P, T>; };

template<typename T, typename P>
concept composes_sealed = requires { typename plexus::crypto::sealing_transport<T, P>; };

using tapped_udp     = tap_transport<udp_transport, udp_policy>;
using sealed_tap_udp = plexus::io::decorating_transport<tapped_udp, tap_policy<udp_policy>, plexus::crypto::sealing_channel>;

static_assert(!composes_node<plexus::crypto::sealing_policy<udp_policy>, sealed_udp_transport>);
static_assert(!composes_node<plexus::crypto::sealing_policy<tap_policy<udp_policy>>, sealed_tap_udp>);
static_assert(!composes_sealed<tapped_udp, tap_policy<udp_policy>>);
static_assert(composes_node<plexus::crypto::sealing_policy<tap_policy<tls_policy>>, sealed_tls::transport_type>);
static_assert(composes_node<plexus::crypto::sealing_policy<tap_policy<plexus::inproc::inproc_policy>>, sealed_inproc::transport_type>);

}

TEST_CASE("psk node tls: PSK nodes attach over TLS and exchange pub/sub and RPC", "[node][security][psk]")
{
    ::asio::io_context io;
    const tls_retire_drain::mutual_credentials tls;
    tls_transport ta{io, tls.server};
    tls_transport tb{io, tls.client};
    const psk_credentials creds = make_credentials(0x51);
    psk_link<tls_node> link{io, ta, tb, psk_opts(&creds), psk_opts(&creds)};
    attach(io, link, ta, "tls");

    REQUIRE(poll_until(io, [&] { return link.connected(); }));
    REQUIRE(delivers_marker(link.a, link.b, io));
    REQUIRE(echoes_marker(link.a, link.b, io));
    REQUIRE(link.quiet());
}

TEST_CASE("psk node tls: a sealing decorator over TLS connects without engaging, so TLS is never double-wrapped", "[node][security][psk]")
{
    ::asio::io_context io;
    const tls_retire_drain::mutual_credentials tls;
    tls_transport ta{io, tls.server};
    tls_transport tb{io, tls.client};
    sealed_tls sa{ta};
    sealed_tls sb{tb};
    const psk_credentials creds = make_credentials(0x51);
    psk_link<sealed_tls::node_type> link{io, sa.outer, sb.outer, psk_opts(&creds), psk_opts(&creds)};
    attach(io, link, ta, "tls");

    REQUIRE(poll_until(io, [&] { return link.connected(); }));
    REQUIRE(delivers_marker(link.a, link.b, io));
    REQUIRE(echoes_marker(link.a, link.b, io));
    REQUIRE(link.quiet());
    REQUIRE(tapped_contains(k_marker));
}

TEST_CASE("psk node tls: a wire-capturing TLS node holding credentials constructs, attaches and exchanges pub/sub", "[node][security][psk]")
{
    ::asio::io_context io;
    const tls_retire_drain::mutual_credentials tls;
    tls_transport ta{io, tls.server};
    tls_transport tb{io, tls.client};
    captured_tls ca{ta};
    captured_tls cb{tb};
    const psk_credentials creds = make_credentials(0x51);
    psk_link<captured_tls_node> link{io, ca, cb, psk_opts(&creds), psk_opts(&creds)};
    attach(io, link, ta, "tls");

    REQUIRE(poll_until(io, [&] { return link.connected(); }));
    REQUIRE(delivers_marker(link.a, link.b, io));
    REQUIRE(link.quiet());
}

TEST_CASE("psk node dtls: PSK nodes attach over DTLS and exchange pub/sub", "[node][security][psk]")
{
    ::asio::io_context io;
    const tls_retire_drain::mutual_dtls_credentials dtls;
    dtls_transport ta{io, dtls.server};
    dtls_transport tb{io, dtls.client};
    const psk_credentials creds = make_credentials(0x51);
    psk_link<dtls_node> link{io, ta, tb, psk_opts(&creds), psk_opts(&creds)};
    attach(io, link, ta, "dtls");

    REQUIRE(poll_until(io, [&] { return link.connected(); }));
    REQUIRE(delivers_marker(link.a, link.b, io));
    REQUIRE(link.quiet());
}

TEST_CASE("psk node tls: a dialer with the wrong key claiming an attached peer's id leaves the incumbent serving", "[node][security][psk]")
{
    ::asio::io_context io;
    const tls_retire_drain::mutual_credentials tls;
    tls_transport ta{io, tls.server};
    tls_transport tb{io, tls.client};
    tls_transport tm{io, tls.client};
    const psk_credentials good     = make_credentials({make_key(0x01, 0x01)}, 0x01);
    const psk_credentials attacker = make_credentials({make_key(0x01, 0x09)}, 0x01);
    edge_log log_a;
    edge_log log_b;
    security_log log_m;
    plexus::discovery::static_discovery disc_m({});
    psk_link<tls_node> link{io, ta, tb, psk_opts(&good), psk_opts(&good)};
    plexus::testing::inspect(link.a).engine().observation().fanout().add(log_a);
    plexus::testing::inspect(link.b).engine().observation().fanout().add(log_b);
    attach(io, link, ta, "tls");
    REQUIRE(poll_until(io, [&] { return link.connected(); }));
    REQUIRE(delivers_marker(link.a, link.b, io));

    tls_node m(io, disc_m, make_id(0x0b), tm, psk_opts(&attacker));
    plexus::testing::inspect(m).engine().observation().fanout().add(log_m);
    m.dial({"tls", "127.0.0.1:" + std::to_string(ta.port())});
    REQUIRE(poll_until(io, [&] { return log_m.saw(security_kind::downgrade_refused); }));
    poll_until(io, [] { return false; }, 300ms);

    CHECK(log_a.disconnected == 0);
    CHECK(log_b.disconnected == 0);
    CHECK(log_a.rejected == 0);
    CHECK(live_sessions(link.a) == 1);
    CHECK(delivers_fresh(link.a, link.b, io));
}
