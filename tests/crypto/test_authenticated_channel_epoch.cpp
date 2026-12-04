#include "test_authenticated_channel_common.h"

#include "plexus/io/security_event.h"

#include "plexus/node_id.h"

using namespace authenticated_channel_fixture;

namespace {

void send_epoch_crossing(authenticated_channel<wire_lower> &sender, std::vector<std::byte> &delivered, std::uint32_t frames)
{
    for(std::uint32_t i = 0; i < frames; ++i)
    {
        delivered.clear();
        const auto frame = make_frame(7, "epoch-crossing-" + std::to_string(i));
        sender.send(frame);
        REQUIRE(delivered == frame);
    }
}

void send_repeated(authenticated_channel<wire_lower> &sender, std::string_view payload, std::int32_t count)
{
    const auto frame = make_frame(7, payload);
    for(std::int32_t i = 0; i < count; ++i)
        sender.send(frame);
}

void require_two_rekey_events(const std::vector<plexus::io::security_event> &sent)
{
    REQUIRE(sent.size() == 2);
    for(const auto &ev : sent)
    {
        REQUIRE(ev.kind == plexus::io::security_kind::rekey);
        REQUIRE(ev.peer == plexus::node_id{});
        REQUIRE(ev.cause == plexus::io::security_cause::none);
    }
}

std::vector<std::vector<std::byte>> numbered_frames(std::string_view payload, std::int32_t count)
{
    std::vector<std::vector<std::byte>> frames;
    for(std::int32_t i = 0; i < count; ++i)
        frames.push_back(make_frame(7, std::string{payload} + std::to_string(i)));
    return frames;
}

}

TEST_CASE("crypto.authenticated_channel round-trips across the 256-epoch boundary", "[crypto][authenticated_channel]")
{
    const auto keys = fixed_keys();
    wire_lower send_wire;
    wire_lower recv_wire;
    // A rekey every frame so a few hundred sends cross epoch 256 (the wire epoch byte
    // wraps 0xff -> 0x00) — the seal/open nonce epoch field must agree past 255.
    const std::uint64_t threshold = 1;
    authenticated_channel<wire_lower> sender(send_wire, aead_cipher_id::chacha20_poly1305, keys, 0, threshold);
    authenticated_channel<wire_lower> receiver(recv_wire, aead_cipher_id::chacha20_poly1305, swapped(keys), 0, threshold);

    std::vector<std::byte> delivered;
    bool closed = false;
    receiver.on_data([&](std::span<const std::byte> f) { delivered.assign(f.begin(), f.end()); });
    receiver.on_protocol_close([&](plexus::wire::close_cause) { closed = true; });
    send_wire.m_sink = [&](std::span<const std::byte> b) { recv_wire.feed(b); };

    send_epoch_crossing(sender, delivered, 600);
    REQUIRE_FALSE(closed);
    REQUIRE(sender.send_epoch() > 256);
    REQUIRE(receiver.send_epoch() == 0);
}

TEST_CASE("crypto.authenticated_channel fragment budget subtracts the AEAD overhead", "[crypto][authenticated_channel]")
{
    using plexus::io::effective_fragment_budget;
    using plexus::io::k_aead_fragment_overhead;

    const std::size_t transport_budget = 1400;
    const auto plain                   = effective_fragment_budget(transport_budget, false);
    const auto aead                    = effective_fragment_budget(transport_budget, true);

    REQUIRE(k_aead_fragment_overhead == 8 + 1 + 16);
    REQUIRE(aead == plain - k_aead_fragment_overhead);

    // A payload sized to the AEAD budget seals (ciphertext == payload size), gains the
    // per-fragment seq + epoch + tag, and exactly fits inside the plaintext budget.
    REQUIRE(aead + k_aead_fragment_overhead == plain);
}

TEST_CASE("crypto.authenticated_channel raises one rekey event per send-side epoch advance and none on the receiver's follow", "[crypto][authenticated_channel]")
{
    const auto keys = fixed_keys();
    wire_lower send_wire;
    wire_lower recv_wire;
    authenticated_channel<wire_lower> sender(send_wire, aead_cipher_id::chacha20_poly1305, keys, 0, 2);
    authenticated_channel<wire_lower> receiver(recv_wire, aead_cipher_id::chacha20_poly1305, swapped(keys), 0, 2);
    std::vector<plexus::io::security_event> sent;
    std::vector<plexus::io::security_event> followed;
    sender.on_security([&](const plexus::io::security_event &ev) { sent.push_back(ev); });
    receiver.on_security([&](const plexus::io::security_event &ev) { followed.push_back(ev); });

    std::int32_t delivered = 0;
    bool closed            = false;
    receiver.on_data([&](std::span<const std::byte>) { ++delivered; });
    receiver.on_protocol_close([&](plexus::wire::close_cause) { closed = true; });
    send_wire.m_sink = [&](std::span<const std::byte> b) { recv_wire.feed(b); };

    send_repeated(sender, "rekey-event", 6);

    REQUIRE(delivered == 6);
    REQUIRE_FALSE(closed);
    REQUIRE(followed.empty());
    require_two_rekey_events(sent);
}

// The receiver reads on after the close, so the frames that follow show which key and epoch the forged frame left.
TEST_CASE("crypto.authenticated_channel a forged frame under the next epoch leaves the receive key and epoch in place", "[crypto][authenticated_channel]")
{
    wire_lower send_wire;
    wire_lower recv_wire;
    authenticated_channel<wire_lower> sender(send_wire, aead_cipher_id::chacha20_poly1305, fixed_keys(), 0, 2);
    authenticated_channel<wire_lower> receiver(recv_wire, aead_cipher_id::chacha20_poly1305, swapped(fixed_keys()), 0, 2);
    std::vector<std::vector<std::byte>> sealed;
    std::vector<std::vector<std::byte>> delivered;
    std::int32_t closes = 0;
    send_wire.m_sink    = [&](std::span<const std::byte> b) { sealed.emplace_back(b.begin(), b.end()); };
    receiver.on_data([&](std::span<const std::byte> f) { delivered.emplace_back(f.begin(), f.end()); });
    receiver.on_protocol_close([&](plexus::wire::close_cause) { ++closes; });

    const auto plain = numbered_frames("epoch-held-", 3);
    for(const auto &frame : plain)
        sender.send(frame);
    REQUIRE(sender.send_epoch() == 1);
    auto forged = sealed[2];
    forged.back() ^= std::byte{0x01};

    for(const auto &frame : {sealed[0], forged, sealed[1], sealed[2]})
        recv_wire.feed(frame);
    REQUIRE(closes == 1);
    REQUIRE(delivered == plain);
}
