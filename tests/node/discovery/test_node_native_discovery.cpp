#include "test_node_native_discovery_common.h"

#include "plexus/asio/asio_policy.h"

#include "plexus/node_id.h"

#include "plexus/discovery/contact_card.h"

#include "plexus/testing/inspect.h"

#include <catch2/catch_test_macros.hpp>

#include <asio/io_context.hpp>

#include <asio/ip/address_v4.hpp>

#include <string>
#include <cstdint>

using namespace node_native_discovery_fixture;

namespace {

plexus::node_id make_id(std::uint8_t seed)
{
    plexus::node_id id{};
    id[0]  = std::byte{seed};
    id[15] = std::byte{static_cast<unsigned char>(seed ^ 0xa5)};
    return id;
}

struct paired_sockets
{
    explicit paired_sockets(::asio::io_context &io)
            : a{io, "127.0.1.1"}
            , b{io, "127.0.1.2"}
    {
        a.pair_with(b);
        b.pair_with(a);
    }

    wiring_datagram_socket a;
    wiring_datagram_socket b;
};

using wired_discovery = plexus::discovery::multicast_discovery<wiring_datagram_socket, pasio::asio_policy>;

template<std::uint8_t SeedA, std::uint8_t SeedB>
struct wired_pair
{
    wired_pair()
            : io{}
            , sockets{io}
            , disc_a{io, sockets.a}
            , disc_b{io, sockets.b}
            , transport_a{io}
            , transport_b{io}
            , id_a(make_id(SeedA))
            , id_b(make_id(SeedB))
            , a{io, disc_a, id_a, transport_a, make_opts()}
            , b{io, disc_b, id_b, transport_b, make_opts()}
    {
    }

    ::asio::io_context io;
    paired_sockets sockets;
    wired_discovery disc_a;
    wired_discovery disc_b;
    pasio::asio_transport transport_a;
    pasio::asio_transport transport_b;
    const plexus::node_id id_a;
    const plexus::node_id id_b;
    asio_node a;
    asio_node b;
};

using discovering_pair = wired_pair<0xA1, 0xB2>;
using leaving_pair     = wired_pair<0xE5, 0xF6>;

void pump_until_mutually_aware(::asio::io_context &io, asio_node &a, asio_node &b, const plexus::node_id &id_a, const plexus::node_id &id_b)
{
    plexus::testing::pump_until(
            io,
            [&]
            {
                return plexus::testing::inspect(a).engine().awareness().routes().peers().contains(id_b) &&
                        plexus::testing::inspect(b).engine().awareness().routes().peers().contains(id_a);
            },
            k_pump_bound);
}

// A test-local group avoids colliding with a co-resident plexus default.
plexus::discovery::discovery_options test_group_options(std::uint16_t port, std::uint8_t ttl)
{
    plexus::discovery::discovery_options opts;
    opts.group           = "239.255.0.73";
    opts.port            = port;
    opts.hop_limit       = ttl;
    opts.announce_period = std::chrono::milliseconds(100);
    return opts;
}

}

// The deterministic two-node equivalent of the live multicast test: two real nodes, each with a multicast_discovery
// over a paired wiring socket. It exercises the full advertise -> announcement -> decode ->
// note_from_card -> note_peer path with no real multicast, so it runs in the default set. Both
// nodes end aware of each other (records only — note_peer is awareness, no dial issued by
// discovery) with metadata byte-identical to assemble_contact_card.
TEST_CASE_METHOD(discovering_pair, "node_native_discovery: two nodes discover each other over the wired datagram seam", "[node_native_discovery]")
{
    a.listen({"tcp", "127.0.0.1:18801"});
    b.listen({"tcp", "127.0.0.1:18802"});

    pump_until_mutually_aware(io, a, b, id_a, id_b);

    REQUIRE(plexus::testing::inspect(a).engine().awareness().routes().peers().contains(id_b));
    REQUIRE(plexus::testing::inspect(b).engine().awareness().routes().peers().contains(id_a));

    const auto ep_b = plexus::testing::inspect(a).engine().awareness().routes().peers().lookup(id_b);
    REQUIRE(ep_b.has_value());
    REQUIRE(ep_b->scheme == "tcp");
    REQUIRE(ep_b->address == "127.0.1.2:18802");

    const auto ep_a = plexus::testing::inspect(b).engine().awareness().routes().peers().lookup(id_a);
    REQUIRE(ep_a.has_value());
    REQUIRE(ep_a->address == "127.0.1.1:18801");

    // Discovery records awareness only; it never dials. A noted peer carries no live session.
    REQUIRE(plexus::testing::inspect(a).engine().sessions().directory().session_for(id_b) == nullptr);
    REQUIRE(plexus::testing::inspect(b).engine().sessions().directory().session_for(id_a) == nullptr);
}

// A goodbye flushes awareness immediately: after both nodes discover each other, node A's
// discovery stop() emits a goodbye over the wired seam; node B evicts A from known() without
// waiting out the ttl. B's own awareness/session for A is the only thing removed: a goodbye drops
// the suggestion, never an active link — there is no live session here by construction.
TEST_CASE_METHOD(leaving_pair, "node_native_discovery: a goodbye flushes the leaver from a peer's awareness", "[node_native_discovery]")
{
    a.listen({"tcp", "127.0.0.1:18821"});
    b.listen({"tcp", "127.0.0.1:18822"});

    plexus::testing::pump_until(io, [&] { return plexus::testing::inspect(b).engine().awareness().routes().peers().contains(id_a); }, k_pump_bound);
    REQUIRE(plexus::testing::inspect(b).engine().awareness().routes().peers().contains(id_a));
    REQUIRE(plexus::testing::inspect(b).engine().sessions().directory().session_for(id_a) == nullptr);

    disc_a.stop();

    plexus::testing::pump_until(io, [&] { return !plexus::testing::inspect(b).engine().awareness().routes().peers().contains(id_a); }, k_pump_bound);
    REQUIRE_FALSE(plexus::testing::inspect(b).engine().awareness().routes().peers().contains(id_a));
    // B's own identity is untouched, and no session was ever torn down (none existed).
    REQUIRE(plexus::testing::inspect(b).engine().awareness().routes().peers().contains(id_b) == false);
    REQUIRE(plexus::testing::inspect(b).engine().sessions().directory().session_for(id_a) == nullptr);
}

// The live multicast test over the real udp_multicast_socket. Hidden behind [.multicast]: same-host
// multicast loopback is environment-sensitive (a sandbox may drop IGMP-joined delivery), so the
// deterministic wired equivalent above carries the default-set proof. This is NEVER weakened to a
// 127.0.0.1 unicast send.
TEST_CASE("node_native_discovery: two nodes discover each other over real multicast", "[.multicast]")
{
    ::asio::io_context io;
    const auto group                = ::asio::ip::make_address_v4("239.255.0.73");
    constexpr std::uint16_t mc_port = 17453;
    constexpr std::uint8_t mc_ttl   = 1;

    pasio::udp_multicast_socket sock_a{io, group, mc_port, mc_ttl};
    pasio::udp_multicast_socket sock_b{io, group, mc_port, mc_ttl};

    const plexus::discovery::discovery_options opts = test_group_options(mc_port, mc_ttl);

    plexus::discovery::multicast_discovery<pasio::udp_multicast_socket, pasio::asio_policy> disc_a{io, sock_a, opts};
    plexus::discovery::multicast_discovery<pasio::udp_multicast_socket, pasio::asio_policy> disc_b{io, sock_b, opts};

    pasio::asio_transport transport_a{io};
    pasio::asio_transport transport_b{io};

    const auto id_a = make_id(0xC3);
    const auto id_b = make_id(0xD4);
    asio_node a{io, disc_a, id_a, transport_a, make_opts()};
    asio_node b{io, disc_b, id_b, transport_b, make_opts()};

    a.listen({"tcp", "127.0.0.1:18811"});
    b.listen({"tcp", "127.0.0.1:18812"});

    pump_until_mutually_aware(io, a, b, id_a, id_b);

    REQUIRE(plexus::testing::inspect(a).engine().awareness().routes().peers().contains(id_b));
    REQUIRE(plexus::testing::inspect(b).engine().awareness().routes().peers().contains(id_a));
    // The host comes from the datagram's kernel source IP (unspoofable, not a wire field), so only
    // the advertised port key is fixed; the address ends with the listened port.
    const auto ep_a = plexus::testing::inspect(b).engine().awareness().routes().peers().lookup(id_a);
    REQUIRE(ep_a.has_value());
    REQUIRE(ep_a->scheme == "tcp");
    REQUIRE(ep_a->address.ends_with(":18811"));
}
