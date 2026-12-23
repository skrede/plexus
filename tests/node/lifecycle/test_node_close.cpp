#include "test_node_close_common.h"

#include "plexus/discovery/contact_card.h"

#include "plexus/testing/inspect.h"

#include <catch2/catch_test_macros.hpp>

#include <memory>
#include <cstdint>

using namespace node_close_fixture;

TEST_CASE("node_close a closed node's sessions drop at its peer and its slots hold no channel", "[node][node_close]")
{
    close_net net;
    net.connect();
    REQUIRE(net.live_channels() == 2);

    close_or_fail(net.a);
    net.ex.drain();
    REQUIRE(net.b_sessions() == 0);
    REQUIRE_FALSE(plexus::testing::inspect(net.a).engine().sessions().directory().has_session(net.dialed_slot));
    REQUIRE(net.live_channels() == 0);
}

TEST_CASE("node_close a closed node arms no redial however long its executor runs", "[node][node_close]")
{
    close_net net;
    net.connect();
    const std::uint32_t attempts = plexus::testing::inspect(net.a).engine().sessions().directory().attempt_count(net.dialed_slot);

    close_or_fail(net.a);
    const std::uint64_t before = net.mint_key();
    net.run_for(k_backoff * 20);
    REQUIRE(net.mint_key() == before + 1);
    REQUIRE(plexus::testing::inspect(net.a).engine().sessions().directory().attempt_count(net.dialed_slot) == attempts);
    REQUIRE(net.b_sessions() == 0);
}

TEST_CASE("node_close close is idempotent and stops the node's discovery once", "[node][node_close]")
{
    close_net net;
    net.connect();

    close_or_fail(net.a);
    close_or_fail(net.a);
    net.ex.drain();
    REQUIRE(net.disc_a.stops() == 1);
    REQUIRE(net.disc_b.stops() == 0);
}

TEST_CASE("node_close a closed composed node leaves no callback of its own on its member transports", "[node][node_close]")
{
    inproc_bus<> bus;
    inproc_executor<> ex{bus};
    plexus::io::intra_node_transport<inproc_policy> self{ex};
    recording_member member;
    counting_discovery disc;
    composed_node node{ex, disc, make_id(0x0C), self, member, make_opts()};
    ex.drain();
    REQUIRE(member.any_installed());

    close_or_fail(node);
    ex.drain();
    REQUIRE_FALSE(member.any_installed());
}

TEST_CASE("node_close a never-closed node destroyed with its executor not run again stays clean", "[node][node_close]")
{
    close_net net;
    net.connect();
    REQUIRE(net.disc_a.stops() == 0);
}

TEST_CASE("node_close a never-closed node's destruction stops its discovery once", "[node][node_close]")
{
    inproc_bus<> bus;
    inproc_executor<> ex{bus};
    inproc_transport<> transport{ex, bus};
    counting_discovery disc;
    {
        listener_node node{ex, disc, make_id(0x0D), transport, make_opts()};
        ex.drain();
        REQUIRE(disc.stops() == 0);
    }
    REQUIRE(disc.stops() == 1);
}

TEST_CASE("node_close a closed then destroyed node stops its discovery once", "[node][node_close]")
{
    inproc_bus<> bus;
    inproc_executor<> ex{bus};
    inproc_transport<> transport{ex, bus};
    counting_discovery disc;
    {
        listener_node node{ex, disc, make_id(0x0E), transport, make_opts()};
        close_or_fail(node);
        ex.drain();
        REQUIRE(disc.stops() == 1);
    }
    REQUIRE(disc.stops() == 1);
}

namespace {

plexus::discovery::service_info peer_card(const char *name, std::uint8_t seed, std::uint16_t port)
{
    return {name, endpoint{"", "host-p"}, plexus::discovery::assemble_contact_card(make_id(seed), {{"tcp", port}})};
}

}

TEST_CASE("node_close a discovery that outlives a never-closed node reaches nothing of it", "[node][node_close]")
{
    inproc_bus<> bus;
    inproc_executor<> ex{bus};
    inproc_transport<> transport{ex, bus};
    counting_discovery disc;
    auto node = std::make_unique<listener_node>(ex, disc, make_id(0x0F), transport, make_opts());

    disc.advertise(peer_card("peer-1a", 0x1A, 7001));
    REQUIRE(plexus::testing::inspect(*node).engine().awareness().routes().peers().contains(make_id(0x1A)));
    const std::int32_t delivered = disc.deliveries();
    REQUIRE(delivered > 0);

    node.reset();
    disc.advertise(peer_card("peer-1b", 0x1B, 7002));
    REQUIRE(disc.deliveries() == delivered);
}
