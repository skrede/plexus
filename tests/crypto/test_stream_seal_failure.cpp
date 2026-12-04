#include "test_seal_failure_common.h"
#include "test_authenticated_channel_common.h"

#include "plexus/io/locality.h"
#include "plexus/io/security_event.h"

#include "plexus/io/detail/drop_event.h"

#include "plexus/wire/close_cause.h"

#include <catch2/catch_test_macros.hpp>

#include <span>
#include <vector>
#include <cstddef>
#include <string_view>

using namespace authenticated_channel_fixture;
using seal_failure_fixture::refused_allocations;
using seal_failure_fixture::refused_allocations_scope;

namespace {

struct stream_pair
{
    stream_pair()
            : recv_wire()
            , send_wire()
            , sender(send_wire, aead_cipher_id::chacha20_poly1305, fixed_keys())
            , receiver(recv_wire, aead_cipher_id::chacha20_poly1305, swapped(fixed_keys()))
            , frames()
            , closes()
            , delivered()
            , events()
            , drops()
    {
        send_wire.m_sink = [this](std::span<const std::byte> frame)
        {
            frames.emplace_back(frame.begin(), frame.end());
            recv_wire.feed(frame);
        };
        receiver.on_data([this](std::span<const std::byte> frame) { delivered.emplace_back(frame.begin(), frame.end()); });
        receiver.on_protocol_close([this](plexus::wire::close_cause cause) { closes.push_back(cause); });
        sender.on_drop([this](const plexus::io::detail::drop_event &event) { drops.push_back(event); });
        sender.on_security([this](const plexus::io::security_event &event) { events.push_back(event); });
    }

    void send(std::string_view payload)
    {
        sender.send(make_frame(7, payload));
    }

    void send_refused()
    {
        const auto before = refused_allocations();
        {
            refused_allocations_scope refused;
            send("refused");
        }
        REQUIRE(refused_allocations() > before);
    }

    wire_lower recv_wire;
    wire_lower send_wire;
    authenticated_channel<wire_lower> sender;
    authenticated_channel<wire_lower> receiver;
    std::vector<std::vector<std::byte>> frames;
    std::vector<plexus::wire::close_cause> closes;
    std::vector<std::vector<std::byte>> delivered;
    std::vector<plexus::io::security_event> events;
    std::vector<plexus::io::detail::drop_event> drops;
};

void require_one_local_failure(const stream_pair &pair)
{
    REQUIRE(pair.drops.size() == 1);
    REQUIRE(pair.drops[0].cause == plexus::io::detail::drop_cause::malformed);
    REQUIRE(pair.drops[0].transport == plexus::io::locality::local);
    REQUIRE(pair.events.size() == 1);
    REQUIRE(pair.events[0].kind == plexus::io::security_kind::local_crypto_failure);
    REQUIRE(pair.events[0].peer == plexus::node_id{});
    REQUIRE(pair.events[0].cause == plexus::io::security_cause::none);
}

void require_session_survives(const stream_pair &pair)
{
    REQUIRE(pair.closes.empty());
    REQUIRE_FALSE(pair.recv_wire.m_closed);
    REQUIRE(pair.delivered.size() == 2);
    REQUIRE(pair.delivered[1] == make_frame(7, "recovered"));
}

}

TEST_CASE("crypto.stream_seal a send whose seal fails leaves the next send open to the peer", "[crypto][stream_seal]")
{
    stream_pair pair;
    pair.send("warm");
    REQUIRE(pair.delivered.size() == 1);

    pair.send_refused();
    REQUIRE(pair.frames.size() == 1);

    pair.send("recovered");
    REQUIRE(pair.frames.size() == 2);
    require_session_survives(pair);
}

TEST_CASE("crypto.stream_seal a send whose seal fails is dropped on the local tier with a local crypto failure event", "[crypto][stream_seal]")
{
    stream_pair pair;
    pair.send("warm");
    REQUIRE(pair.events.empty());

    pair.send_refused();
    REQUIRE(pair.frames.size() == 1);
    require_one_local_failure(pair);
}

TEST_CASE("crypto.stream_seal a frame whose header does not decode is dropped on the local tier with a local crypto failure event", "[crypto][stream_seal]")
{
    stream_pair pair;
    pair.send("warm");
    REQUIRE(pair.events.empty());

    auto unframed = make_frame(7, "unframed");
    unframed[0] ^= std::byte{0xff};
    pair.sender.send(unframed);
    REQUIRE(pair.frames.size() == 1);
    require_one_local_failure(pair);

    pair.send("recovered");
    require_session_survives(pair);
}
