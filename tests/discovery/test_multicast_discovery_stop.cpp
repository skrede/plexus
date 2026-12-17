#include "test_multicast_discovery_common.h"

#include "plexus/discovery/detail/announcement_card.h"

#include "plexus/wire/announcement.h"

#include "plexus/node_id.h"

#include "plexus/discovery/discovery.h"
#include "plexus/discovery/contact_card.h"

#include <catch2/catch_test_macros.hpp>

#include <vector>
#include <cstddef>
#include <cstdint>
#include <stdexcept>

using namespace multicast_discovery_fixture;

namespace {

plexus::node_id make_id(std::uint8_t seed)
{
    plexus::node_id id{};
    id[0]  = std::byte{seed};
    id[15] = std::byte{static_cast<std::uint8_t>(seed ^ 0xff)};
    return id;
}

std::vector<plexus::discovery::listening_transport> sample_listens()
{
    return {{"tcp", 7000}, {"udp", 7100}};
}

}

TEST_CASE("multicast_discovery: stop while advertising emits one goodbye-flagged datagram before close", "[multicast_discovery]")
{
    std::int32_t ex = 0;
    fake_datagram_socket socket;
    discovery_under_test disc{ex, socket};

    const auto id   = make_id(0x66);
    const auto card = plexus::discovery::assemble_contact_card(id, sample_listens());
    disc.advertise({"node", plexus::io::endpoint{"", "host"}, card});
    REQUIRE(socket.sent.size() == 1);

    disc.stop();

    REQUIRE(socket.sent.size() == 2);
    REQUIRE(socket.closed);
    const auto decoded = plexus::wire::decode_announcement(socket.sent.back());
    REQUIRE(decoded.has_value());
    REQUIRE((decoded->flags & plexus::wire::k_announcement_goodbye_flag) != 0);
    REQUIRE(decoded->node_id == id);
}

TEST_CASE("multicast_discovery: stop while not advertising emits no goodbye", "[multicast_discovery]")
{
    std::int32_t ex = 0;
    fake_datagram_socket socket;
    discovery_under_test disc{ex, socket};

    disc.stop();

    REQUIRE(socket.sent.empty());
    REQUIRE(socket.closed);
}

TEST_CASE("multicast_discovery: a stop whose socket close throws has already dropped its callbacks", "[multicast_discovery]")
{
    std::int32_t ex = 0;
    fake_datagram_socket socket;
    discovery_under_test disc{ex, socket};

    std::int32_t resolved  = 0;
    std::int32_t withdrawn = 0;
    disc.browse([&](const plexus::discovery::service_info &) { ++resolved; });
    disc.on_withdrawn([&](const plexus::discovery::service_info &) { ++withdrawn; });

    const auto id   = make_id(0xaa);
    const auto good = plexus::wire::encode_announcement(plexus::discovery::detail::announcement_from_card(id, sample_listens(), 30, 0));
    const auto bye  = plexus::wire::encode_announcement(plexus::discovery::detail::announcement_from_card(id, sample_listens(), 30, plexus::wire::k_announcement_goodbye_flag));
    socket.inject("10.1.2.6", good);
    REQUIRE(resolved == 1);

    socket.throws_on_close = true;
    REQUIRE_THROWS_AS(disc.stop(), std::runtime_error);
    socket.inject("10.1.2.6", good);
    socket.inject("10.1.2.6", bye);

    REQUIRE(resolved == 1);
    REQUIRE(withdrawn == 0);
}
