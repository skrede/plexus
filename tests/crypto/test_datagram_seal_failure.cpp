#include "test_datagram_replay_common.h"

#include "plexus/io/locality.h"
#include "plexus/io/security_event.h"

#include "plexus/io/detail/drop_event.h"

#include <openssl/crypto.h>

#include <catch2/catch_session.hpp>
#include <catch2/catch_test_macros.hpp>

#include <span>
#include <cstdio>
#include <vector>
#include <cstddef>
#include <cstdint>
#include <cstdlib>

using namespace datagram_replay_fixture;

namespace {

bool refusing         = false;
std::int32_t refusals = 0;

void *refusing_malloc(std::size_t size, const char *, int)
{
    if(!refusing)
        return std::malloc(size);
    ++refusals;
    return nullptr;
}

void *refusing_realloc(void *block, std::size_t size, const char *, int)
{
    if(!refusing)
        return std::realloc(block, size);
    ++refusals;
    return nullptr;
}

void forwarding_free(void *block, const char *, int)
{
    std::free(block);
}

class refused_allocations_scope
{
public:
    refused_allocations_scope()
    {
        refusing = true;
    }

    ~refused_allocations_scope()
    {
        refusing = false;
    }
};

std::int32_t refused_allocations()
{
    return refusals;
}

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

// OpenSSL takes allocator hooks only before its first allocation, so main installs them before any case runs.
int main(int argc, char **argv)
{
    if(CRYPTO_set_mem_functions(refusing_malloc, refusing_realloc, forwarding_free) != 1)
    {
        std::fputs("OpenSSL refused the allocator hooks: it allocated before main\n", stderr);
        return 1;
    }
    return Catch::Session().run(argc, argv);
}
