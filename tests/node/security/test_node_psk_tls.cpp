#include "node_psk_common.h"
#include "node_psk_traffic.h"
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

using tls_node             = plexus::node<tls_policy, tls_transport>;
using dtls_node            = plexus::node<dtls_policy, dtls_transport>;
using sealed_tls_transport = plexus::crypto::sealing_transport<tls_transport, tls_policy>;
using sealed_tls_node      = plexus::node<plexus::crypto::sealing_policy<tls_policy>, sealed_tls_transport>;
// sealing_transport refuses a UDP inner at compile time, so the runtime refusal is reached by composing it directly.
using sealed_udp_transport = plexus::io::decorating_transport<udp_transport, udp_policy, plexus::crypto::sealing_channel>;
using sealed_udp_node      = plexus::node<plexus::crypto::sealing_policy<udp_policy>, sealed_udp_transport>;
using captured_tls         = plexus::io::wire_capturing_transport<tls_transport, tls_policy>;
using captured_tls_node    = plexus::node<plexus::io::wire_capturing_policy<tls_policy>, captured_tls>;

template<typename Link, typename Listener>
void attach(::asio::io_context &io, Link &link, const Listener &listener, const std::string &scheme)
{
    link.a.listen({scheme, "127.0.0.1:0"});
    REQUIRE(poll_until(io, [&] { return listener.port() != 0; }));
    link.b.dial({scheme, "127.0.0.1:" + std::to_string(listener.port())});
}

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
    sealed_tls_transport sa{ta};
    sealed_tls_transport sb{tb};
    const psk_credentials creds = make_credentials(0x51);
    psk_link<sealed_tls_node> link{io, sa, sb, psk_opts(&creds), psk_opts(&creds)};
    attach(io, link, ta, "tls");

    REQUIRE(poll_until(io, [&] { return link.connected(); }));
    REQUIRE(delivers_marker(link.a, link.b, io));
    REQUIRE(echoes_marker(link.a, link.b, io));
    REQUIRE(link.quiet());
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

TEST_CASE("psk node udp: a sealing decorator over UDP is refused at attach as a local crypto failure", "[node][security][psk]")
{
    ::asio::io_context io;
    udp_transport ta{io};
    udp_transport tb{io};
    sealed_udp_transport sa{ta};
    sealed_udp_transport sb{tb};
    const psk_credentials creds = make_credentials(0x51);
    psk_link<sealed_udp_node> link{io, sa, sb, psk_opts(&creds), psk_opts(&creds)};
    attach(io, link, ta, "udp");

    const auto refused = [&] { return link.log_a.saw(security_kind::local_crypto_failure) || link.log_b.saw(security_kind::local_crypto_failure); };
    REQUIRE(poll_until(io, refused));
    REQUIRE_FALSE(poll_until(io, [&] { return link.any_connected(); }, 300ms));
}
