#include "test_seal_failure_common.h"
#include "test_datagram_replay_common.h"

#include "plexus/io/locality.h"
#include "plexus/io/security_event.h"

#include "plexus/io/detail/drop_event.h"

#include <catch2/catch_test_macros.hpp>

#include <span>
#include <vector>
#include <cstddef>

using namespace datagram_replay_fixture;
using seal_failure_fixture::refused_allocations;
using seal_failure_fixture::refused_allocations_scope;

namespace {

struct sealing_sender
{
    sealing_sender()
            : wire()
            , frames()
            , events()
            , drops()
            , channel(wire, aead_cipher_id::chacha20_poly1305, fixed_keys())
    {
        wire.m_sink = [this](std::span<const std::byte> frame) { frames.emplace_back(frame.begin(), frame.end()); };
        channel.on_drop([this](const plexus::io::detail::drop_event &event) { drops.push_back(event); });
        channel.on_security([this](const plexus::io::security_event &event) { events.push_back(event); });
    }

    wire_lower wire;
    std::vector<std::vector<std::byte>> frames;
    std::vector<plexus::io::security_event> events;
    std::vector<plexus::io::detail::drop_event> drops;
    datagram_authenticated_channel<wire_lower> channel;
};

void require_recovered_send_opens(const std::vector<std::vector<std::byte>> &frames)
{
    wire_lower recv_wire;
    datagram_authenticated_channel<wire_lower> receiver(recv_wire, aead_cipher_id::chacha20_poly1305, swapped(fixed_keys()));
    std::vector<std::vector<std::byte>> delivered;
    receiver.on_data([&](std::span<const std::byte> frame) { delivered.emplace_back(frame.begin(), frame.end()); });
    for(const auto &frame : frames)
        recv_wire.feed(std::span<const std::byte>{frame});
    REQUIRE(delivered.size() == 2);
    REQUIRE(delivered[1] == make_frame(7, "recovered"));
    REQUIRE(receiver.tamper_dropped_count() == 0);
}

}

TEST_CASE("crypto.datagram_seal a send whose seal fails is dropped on the local tier and the next send is sealed", "[crypto][datagram_seal]")
{
    sealing_sender sender;
    sender.channel.send(make_frame(7, "warm"));
    REQUIRE(sender.frames.size() == 1);

    {
        refused_allocations_scope refused;
        sender.channel.send(make_frame(7, "refused"));
    }
    REQUIRE(refused_allocations() > 0);
    REQUIRE(sender.frames.size() == 1);

    sender.channel.send(make_frame(7, "recovered"));
    REQUIRE(sender.frames.size() == 2);
    require_recovered_send_opens(sender.frames);

    REQUIRE(sender.drops.size() == 1);
    REQUIRE(sender.drops[0].cause == plexus::io::detail::drop_cause::malformed);
    REQUIRE(sender.drops[0].transport == plexus::io::locality::local);
}

TEST_CASE("crypto.datagram_seal a send whose seal fails raises a local crypto failure event", "[crypto][datagram_seal]")
{
    sealing_sender sender;
    sender.channel.send(make_frame(7, "warm"));
    REQUIRE(sender.frames.size() == 1);
    REQUIRE(sender.events.empty());

    {
        refused_allocations_scope refused;
        sender.channel.send(make_frame(7, "refused"));
    }
    REQUIRE(sender.frames.size() == 1);
    REQUIRE(sender.drops.size() == 1);
    REQUIRE(sender.drops[0].cause == plexus::io::detail::drop_cause::malformed);
    REQUIRE(sender.drops[0].transport == plexus::io::locality::local);

    REQUIRE(sender.events.size() == 1);
    REQUIRE(sender.events[0].kind == plexus::io::security_kind::local_crypto_failure);
    REQUIRE(sender.events[0].peer == plexus::node_id{});
    REQUIRE(sender.events[0].cause == plexus::io::security_cause::none);
}
