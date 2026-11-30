#include "test_sealing_channel_common.h"
#include "test_authenticated_channel_common.h"

#include "plexus/crypto/aead_cipher.h"
#include "plexus/crypto/sealing_channel.h"
#include "plexus/crypto/sealing_transport.h"

#include "plexus/asio/udp_policy.h"
#include "plexus/asio/asio_policy.h"
#include "plexus/asio/serial_policy.h"
#include "plexus/asio/udp_transport.h"
#include "plexus/asio/asio_transport.h"
#include "plexus/asio/serial_transport.h"

#include "plexus/tls/tls_policy.h"
#include "plexus/tls/tls_transport.h"

#include "plexus/inproc/inproc_bus.h"
#include "plexus/inproc/inproc_timer.h"
#include "plexus/inproc/inproc_channel.h"
#include "plexus/inproc/inproc_executor.h"

#include "plexus/io/endpoint.h"
#include "plexus/io/object_carrier.h"
#include "plexus/io/sealable_channel.h"
#include "plexus/io/recording_channel.h"

#include "plexus/io/recording/wire_record.h"

#include "plexus/io/detail/drop_event.h"
#include "plexus/io/detail/egress_channel_traits.h"

#include "plexus/wire/frame.h"

#include <catch2/catch_test_macros.hpp>

#include <asio/io_context.hpp>

#include <span>
#include <array>
#include <chrono>
#include <memory>
#include <string>
#include <cstddef>
#include <cstdint>
#include <utility>
#include <string_view>

using namespace sealing_channel_fixture;
using plexus::io::recording_channel;
using plexus::io::recording::wire_direction;

namespace {

template<typename C>
concept object_lane = requires(C &c, const plexus::io::object_carrier &carrier) { c.send_object(carrier); } || requires(C &c) { c.on_object(nullptr); };

template<typename T, typename P>
concept composes_sealed = requires { typename plexus::crypto::sealing_transport<T, P>; };

struct shm_transport
{
    static constexpr std::array<std::string_view, 1> mux_schemes{"shm"};
};

static_assert(object_lane<plexus::inproc::inproc_channel<>>);
static_assert(!object_lane<sealing_channel<plexus::inproc::inproc_channel<>>>);
static_assert(plexus::io::sealable_channel<sealing_channel<scheme_inner>>);
static_assert(plexus::io::sealable_channel<recording_channel<sealing_channel<scheme_inner>>>);
static_assert(!plexus::io::sealable_channel<recording_channel<scheme_inner>>);
static_assert(composes_sealed<plexus::asio::asio_transport, plexus::asio::asio_policy>);
static_assert(!composes_sealed<plexus::asio::udp_transport, plexus::asio::udp_policy>);
static_assert(!composes_sealed<shm_transport, plexus::asio::asio_policy>);
static_assert(!composes_sealed<plexus::asio::serial_transport, plexus::asio::serial_policy>);
static_assert(composes_sealed<plexus::tls::tls_transport, plexus::tls::tls_policy>);

template<typename Pred>
void run_until(::asio::io_context &io, Pred done)
{
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(5);
    while(!done() && std::chrono::steady_clock::now() < deadline)
        io.run_one_for(std::chrono::milliseconds(10));
}

}

TEST_CASE("crypto.sealing_channel passes frames through until it is engaged", "[crypto][sealing_channel]")
{
    sealed_rig rig("tcp");
    const auto frame = make_frame(1, "plain");
    rig.m_channel.send(frame);
    rig.m_inner.feed({frame});
    CHECK(rig.m_inner.m_last == frame);
    CHECK(rig.m_delivered == frames{frame});
}

TEST_CASE("crypto.sealing_channel round-trips sealed frames between two engaged ends over inproc", "[crypto][sealing_channel]")
{
    using inproc = plexus::inproc::inproc_channel<>;
    plexus::inproc::inproc_bus<> bus;
    plexus::inproc::inproc_executor<> ex(bus);
    auto a_inner = std::make_unique<inproc>(ex);
    auto b_inner = std::make_unique<inproc>(ex);
    a_inner->connect_to(b_inner->local_endpoint());
    b_inner->connect_to(a_inner->local_endpoint());
    sealing_channel<recording_channel<inproc>> a(std::make_unique<recording_channel<inproc>>(std::move(a_inner)));
    sealing_channel<recording_channel<inproc>> b(std::make_unique<recording_channel<inproc>>(std::move(b_inner)));

    frames at_a, at_b, a_wire;
    a.on_data([&](std::span<const std::byte> f) { at_a.emplace_back(f.begin(), f.end()); });
    b.on_data([&](std::span<const std::byte> f) { at_b.emplace_back(f.begin(), f.end()); });
    a.on_wire([&](wire_direction, std::uint64_t, std::span<const std::byte> f) { a_wire.emplace_back(f.begin(), f.end()); });
    REQUIRE(a.engage(keys_of(fixed_keys())));
    REQUIRE(b.engage(keys_of(swapped(fixed_keys()))));

    const auto ping = make_frame(1, "ping");
    const auto pong = make_frame(2, "pong-pong");
    a.send(ping);
    b.send(pong);
    ex.drain();
    CHECK(at_b == frames{ping});
    CHECK(at_a == frames{pong});
    REQUIRE(a_wire.size() == 2);
    CHECK(a_wire[0].size() == ping.size() + 1 + plexus::crypto::k_aead_tag_len);
    CHECK(a_wire[1].size() == pong.size() + 1 + plexus::crypto::k_aead_tag_len);
}

TEST_CASE("crypto.sealing_channel round-trips sealed frames over a TCP pair", "[crypto][sealing_channel]")
{
    using sealed_tcp = plexus::crypto::sealing_transport<plexus::asio::asio_transport, plexus::asio::asio_policy>;
    ::asio::io_context io;
    plexus::asio::asio_transport inner(io);
    sealed_tcp transport(inner);
    frames at_server, at_client;
    std::unique_ptr<sealed_tcp::channel_type> server, client;
    transport.on_accepted([&](std::unique_ptr<sealed_tcp::channel_type> ch) { server = std::move(ch); });
    transport.on_dialed([&](std::unique_ptr<sealed_tcp::channel_type> ch, const plexus::io::endpoint &) { client = std::move(ch); });
    transport.listen({"tcp", "127.0.0.1:0"});
    transport.dial({"tcp", "127.0.0.1:" + std::to_string(transport.port())});
    run_until(io, [&] { return server && client; });
    REQUIRE(server);
    REQUIRE(client);

    server->on_data([&](std::span<const std::byte> f) { at_server.emplace_back(f.begin(), f.end()); });
    client->on_data([&](std::span<const std::byte> f) { at_client.emplace_back(f.begin(), f.end()); });
    REQUIRE(client->engage(keys_of(fixed_keys())));
    REQUIRE(server->engage(keys_of(swapped(fixed_keys()))));
    const frames pings{make_frame(1, "ping"), make_frame(2, std::string(3000, 'p'))};
    const frames pongs{make_frame(3, "pong")};
    for(const auto &frame : pings)
        client->send(frame);
    server->send(pongs[0]);
    run_until(io, [&] { return at_server.size() == pings.size() && at_client.size() == pongs.size(); });
    CHECK(at_server == pings);
    CHECK(at_client == pongs);
}

TEST_CASE("crypto.sealing_channel reports its inner frame ceiling less the seal overhead", "[crypto][sealing_channel]")
{
    sealed_rig rig("tcp");
    CHECK(rig.m_channel.max_frame_bytes() == rig.m_inner.max_frame_bytes() - 1 - plexus::crypto::k_aead_tag_len);

    REQUIRE(rig.m_channel.engage(keys_of(fixed_keys())));
    rig.m_channel.send(make_frame(1, std::string(rig.m_channel.max_frame_bytes() - plexus::wire::header_size, 'c')));
    CHECK(rig.m_inner.m_last.size() == rig.m_inner.max_frame_bytes());
}

TEST_CASE("crypto.sealing_channel admits a frame on a busy channel only while its sealed form fits the inner write queue", "[crypto][sealing_channel]")
{
    sealed_rig rig("tcp");
    REQUIRE(rig.m_channel.engage(keys_of(fixed_keys())));
    const std::size_t room    = rig.m_inner.write_queue_capacity() - rig.m_inner.backpressured();
    const std::size_t largest = room - 1 - plexus::crypto::k_aead_tag_len;
    CHECK_FALSE(plexus::io::detail::admits(rig.m_channel, largest + 1));
    REQUIRE(plexus::io::detail::admits(rig.m_channel, largest));

    rig.m_channel.send(make_frame(1, std::string(largest - plexus::wire::header_size, 'q')));
    CHECK(rig.m_inner.m_last.size() == room);
}

TEST_CASE("crypto.sealing_channel forwards the optional channel verbs and wire capture to its inner channel", "[crypto][sealing_channel]")
{
    sealed_rig rig("unix");
    CHECK(rig.m_channel.backpressured() == 3);
    CHECK(rig.m_channel.scheduler_key() == 41);
    CHECK(rig.m_channel.write_queue_capacity() == 4096 - 1 - plexus::crypto::k_aead_tag_len);
    bool dropped = false;
    rig.m_channel.on_drop([&](const plexus::io::detail::drop_event &) { dropped = true; });
    rig.m_inner.m_on_drop_cb(plexus::io::detail::drop_event{});
    CHECK(dropped);

    sealing_channel<recording_channel<scheme_inner>> tapped(std::make_unique<recording_channel<scheme_inner>>(std::make_unique<scheme_inner>("tcp")));
    frames wire;
    tapped.on_wire([&](wire_direction, std::uint64_t, std::span<const std::byte> f) { wire.emplace_back(f.begin(), f.end()); });
    const auto frame = make_frame(1, "tapped");
    tapped.send(frame);
    CHECK(wire == frames{frame});
}
