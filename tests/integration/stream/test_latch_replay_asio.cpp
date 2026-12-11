#include "plexus/asio/asio_policy.h"
#include "plexus/asio/asio_channel.h"
#include "plexus/asio/asio_listener.h"

#include "plexus/io/frame_router.h"
#include "plexus/io/message_forwarder.h"

#include "plexus/wire/frame.h"
#include "plexus/wire/data_frame.h"

#include <catch2/catch_test_macros.hpp>

#include <asio/io_context.hpp>

#include <asio/ip/tcp.hpp>

#include <span>
#include <chrono>
#include <memory>
#include <string>
#include <vector>
#include <cstddef>
#include <cstdint>
#include <optional>

namespace pasio = plexus::asio;
namespace wire  = plexus::wire;
namespace pio   = plexus::io;

namespace {

std::vector<std::byte> bytes_of(std::string_view s)
{
    std::vector<std::byte> v(s.size());
    for(std::size_t i = 0; i < s.size(); ++i)
        v[i] = static_cast<std::byte>(static_cast<unsigned char>(s[i]));
    return v;
}

// The outcome of one late-join scenario over real TCP loopback. `replayed` is
// what the LATE subscriber received within a bounded grace window right after it
// subscribed (the retained value on a latched topic; nothing on a non-latched
// one). `after_live` is what it received from a subsequent live publish (proves
// the channel itself works — only the replay is conditional on the latch).
struct late_join
{
    std::optional<std::vector<std::byte>> replayed;
    std::optional<std::vector<std::byte>> after_live;
};

using forwarder  = pio::message_forwarder<pasio::asio_policy>;
using received_t = std::optional<std::vector<std::byte>>;

std::uint16_t listen_loopback(pasio::asio_listener &listener, std::unique_ptr<pasio::asio_channel> &server_channel)
{
    listener.on_accepted([&server_channel](std::unique_ptr<pasio::asio_channel> ch) { server_channel = std::move(ch); });
    listener.start({"tcp", "127.0.0.1:0"});
    return listener.port();
}

// The late subscriber routes received frames through a frame_router whose
// on_unidirectional decodes the inner payload — the production receive contract.
void route_unidirectional(pio::frame_router &router, received_t &received)
{
    router.on_unidirectional(
            [&received](const wire::frame_header &, std::span<const std::byte> inner)
            {
                auto decoded = wire::decode_unidirectional(inner);
                if(decoded)
                    received = std::vector<std::byte>(decoded->data.begin(), decoded->data.end());
            });
}

void dial_loopback(::asio::io_context &io, pasio::asio_channel &client, std::uint16_t port, const std::unique_ptr<pasio::asio_channel> &server_channel)
{
    ::asio::ip::tcp::endpoint server_ep(::asio::ip::make_address("127.0.0.1"), port);
    client.socket().connect(server_ep);
    client.start_read();

    while(!server_channel)
        io.poll_one();
}

void poll_until_received(::asio::io_context &io, const received_t &received, std::chrono::steady_clock::duration window)
{
    auto deadline = std::chrono::steady_clock::now() + window;
    while(!received && std::chrono::steady_clock::now() < deadline)
        io.poll();
}

// Latch then publish BEFORE the late subscribe: retention happens on any
// latched publish regardless of subscriber count, so the value is retained
// here with zero subscribers (a non-latched publish with no subscriber is a
// no-op — demand-driven). The MEASURED second client then subscribes and its
// attach_for_fanout drives the replay of the retained frame.
void publish_then_subscribe_late(forwarder &fwd, forwarder::peer &sub, std::span<const std::byte> payload, std::string_view fqn, bool latched)
{
    if(latched)
        fwd.latch(fqn);
    fwd.publisher().publish(fqn, payload);

    // The late subscriber explicitly requests single-newest replay; latch retention
    // is delivered only to a subscriber that declares the durability that asks for it.
    pio::subscriber_qos sub_qos;
    sub_qos.durability_mode = pio::durability::latest;
    fwd.admission().attach_for_fanout(sub, fqn, std::nullopt, sub_qos);
}

late_join observe_late_join(::asio::io_context &io, forwarder &fwd, std::span<const std::byte> payload, std::string_view fqn, received_t &received)
{
    // Bounded grace: a replay over loopback arrives in microseconds, so a 50ms
    // drained window is ample to catch it and to prove its ABSENCE on a
    // non-latched topic without ever hanging.
    poll_until_received(io, received, std::chrono::milliseconds(50));
    late_join out;
    out.replayed = received;

    // A live publish now fans out to the subscribed client in both cases — the
    // channel works; only the replay was conditional on the latch.
    received.reset();
    fwd.publisher().publish(fqn, payload);
    poll_until_received(io, received, std::chrono::seconds(2));
    out.after_live = received;
    return out;
}

// Run one full late-join scenario over real TCP loopback. A publisher-side
// forwarder fans toward an accepted server channel; a SECOND client connects and
// subscribes (attach_for_fanout) and routes every received frame through a real
// frame_router — the same demux any live frame traverses, so a replayed frame is
// recovered exactly as a normal data frame. Each call stands up a fresh
// listener + client + io_context so the iterations are independent.
late_join one_late_join(std::span<const std::byte> payload, std::string_view fqn, bool latched)
{
    ::asio::io_context io;
    pasio::asio_listener listener(io);
    std::unique_ptr<pasio::asio_channel> server_channel;
    const std::uint16_t port = listen_loopback(listener, server_channel);

    pasio::asio_channel client(io);
    received_t received;
    plexus::log::null_logger router_sink;
    pio::frame_router router{router_sink};
    route_unidirectional(router, received);
    client.on_data([&](std::span<const std::byte> frame) { router.route(frame); });
    dial_loopback(io, client, port, server_channel);

    plexus::log::null_logger sink;
    forwarder fwd{sink};
    forwarder::peer sub{*server_channel, "late-node"};
    publish_then_subscribe_late(fwd, sub, payload, fqn, latched);
    return observe_late_join(io, fwd, payload, fqn, received);
}

}

TEST_CASE("asio latch replay delivers a late client the retained value over real TCP, looped", "[integration][latch][asio]")
{
    const auto payload    = bytes_of("plexus-latched-retained-value");
    const std::string fqn = "demo._plexus._tcp.local.";

    // Loop the FULL live roundtrip >=100 times in-body: a live networking claim is
    // proven reproducible, never from a single run. Each iteration is an
    // independent listener+client+io_context, so a flaky frame surfaces as a
    // mismatch on some iteration rather than a one-off pass.
    constexpr int k_iterations = 100;
    int delivered              = 0;
    for(int i = 0; i < k_iterations; ++i)
    {
        auto out = one_late_join(payload, fqn, /*latched=*/true);
        REQUIRE(out.replayed.has_value());  // the retained value reached the late joiner
        REQUIRE(*out.replayed == payload);  // byte-identical to the published frame
        REQUIRE(out.after_live == payload); // and live publishing still works
        ++delivered;
    }
    REQUIRE(delivered == k_iterations);
}

TEST_CASE("asio non-latched topic does not replay on a late subscribe, looped", "[integration][latch][asio]")
{
    const auto payload    = bytes_of("plexus-live-only-no-replay");
    const std::string fqn = "demo._plexus._tcp.local.";

    // The non-latched NEGATIVE over real TCP (guards against an accidental
    // always-replay): the late subscriber receives NOTHING within the bounded
    // grace window, then a live publish IS received. Looped for reproducibility.
    constexpr int k_iterations = 100;
    int held                   = 0;
    for(int i = 0; i < k_iterations; ++i)
    {
        auto out = one_late_join(payload, fqn, /*latched=*/false);
        REQUIRE_FALSE(out.replayed.has_value()); // no replay on a non-latched topic
        REQUIRE(out.after_live == payload);      // but the next live publish arrives
        ++held;
    }
    REQUIRE(held == k_iterations);
}
