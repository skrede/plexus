#include "test_native_shared_executor_common.h"

#include "plexus/asio/asio_policy.h"
#include "plexus/asio/asio_channel.h"
#include "plexus/asio/asio_listener.h"

#include "plexus/io/frame_router.h"
#include "plexus/io/message_forwarder.h"

#include "plexus/wire/data_frame.h"

#include "plexus/log/logger.h"

#include "plexus/node_id.h"

#include "plexus/discovery/discovery.h"
#include "plexus/discovery/contact_card.h"
#include "plexus/discovery/multicast_discovery.h"

#include <catch2/catch_test_macros.hpp>

#include <asio/ip/tcp.hpp>

#include <asio/io_context.hpp>

#include <span>
#include <chrono>
#include <memory>
#include <string>
#include <vector>
#include <cstddef>
#include <utility>
#include <optional>
#include <string_view>

using namespace native_shared_executor_fixture;

namespace {

namespace pasio = plexus::asio;
namespace wire  = plexus::wire;
namespace pio   = plexus::io;

std::vector<std::byte> bytes_of(std::string_view s)
{
    std::vector<std::byte> v(s.size());
    for(std::size_t i = 0; i < s.size(); ++i)
        v[i] = static_cast<std::byte>(static_cast<unsigned char>(s[i]));
    return v;
}

std::string read_card_value(const std::vector<std::pair<std::string, std::string>> &card, std::string_view key)
{
    for(const auto &[k, v] : card)
        if(k == key)
            return v;
    return {};
}

struct wired_sockets
{
    wiring_datagram_socket advertiser;
    wiring_datagram_socket browser;

    explicit wired_sockets(::asio::io_context &io)
            : advertiser{io, "127.0.1.1"}
            , browser{io, "127.0.1.2"}
    {
        advertiser.pair_with(browser);
        browser.pair_with(advertiser);
    }
};

// A native multicast_discovery pair on the shared context, over the wired datagram seam.
struct discovery_pair
{
    wired_sockets sockets;
    plexus::discovery::multicast_discovery<wiring_datagram_socket, pasio::asio_policy> advertiser;
    plexus::discovery::multicast_discovery<wiring_datagram_socket, pasio::asio_policy> browser;
    int resolved_count;
    std::vector<std::pair<std::string, std::string>> resolved_metadata;

    explicit discovery_pair(::asio::io_context &io)
            : sockets(io)
            , advertiser{io, sockets.advertiser}
            , browser{io, sockets.browser}
            , resolved_count(0)
            , resolved_metadata()
    {
        browser.browse(
                [this](const plexus::discovery::service_info &svc)
                {
                    ++resolved_count;
                    if(!svc.metadata.empty())
                        resolved_metadata = svc.metadata;
                });
    }

    // The card is assembled the way a node assembles it (the codec demands a 32-hex
    // node_id and "plexus/<transport>/port" keys; a hand-rolled card would fail the
    // strict decode and emit no announcement).
    std::string advertise()
    {
        plexus::node_id advertised_id{};
        advertised_id[0]                 = std::byte{0x11};
        advertised_id[15]                = std::byte{0xb4};
        const std::string advertised_hex = plexus::discovery::detail::hex_encode(advertised_id);
        plexus::discovery::service_info card{advertised_hex, {"tcp", "127.0.1.1:5555"}, plexus::discovery::assemble_contact_card(advertised_id, {{"tcp", 5555}})};
        advertiser.advertise(card);
        return advertised_hex;
    }

    void stop()
    {
        browser.stop();
        advertiser.stop();
    }
};

// A plexus asio TCP loopback on the shared context: the client routes every received frame's
// unidirectional payload into `received`.
struct loopback_link
{
    pasio::asio_listener listener;
    std::unique_ptr<pasio::asio_channel> server_channel;
    pasio::asio_channel client;
    std::optional<std::vector<std::byte>> received;
    plexus::log::null_logger router_sink;
    pio::frame_router router;

    explicit loopback_link(::asio::io_context &io)
            : listener(io)
            , server_channel()
            , client(io)
            , received()
            , router_sink()
            , router{router_sink}
    {
        listener.on_accepted([this](std::unique_ptr<pasio::asio_channel> ch) { server_channel = std::move(ch); });
        listener.start({"tcp", "127.0.0.1:0"});
        router.on_unidirectional(
                [this](const wire::frame_header &, std::span<const std::byte> inner)
                {
                    auto decoded = wire::decode_unidirectional(inner);
                    if(decoded)
                        received = std::vector<std::byte>(decoded->data.begin(), decoded->data.end());
                });
        client.on_data([this](std::span<const std::byte> frame) { router.route(frame); });
    }

    void connect(::asio::io_context &io)
    {
        ::asio::ip::tcp::endpoint server_ep(::asio::ip::make_address("127.0.0.1"), listener.port());
        client.socket().connect(server_ep);
        client.start_read();
        while(!server_channel)
            io.poll_one();
    }
};

// Drive the ONE context: the SAME poll loop runs the TCP accept/read/write completions
// AND the discovery announce/decode handlers posted on the wired seam. Bounded so a
// regression fails fast.
void drive_both(::asio::io_context &io, const loopback_link &link, const discovery_pair &discovery)
{
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(5);
    while(std::chrono::steady_clock::now() < deadline && (!link.received || discovery.resolved_count == 0))
    {
        io.poll();
        if(io.stopped())
            io.restart();
    }
}

}

// The generic user-owned-shared-executor property: a native multicast_discovery and an
// asio TCP transport progress to a result on ONE io_context the caller owns. The wired
// datagram seam carries the advertise -> announcement -> decode -> resolve cycle
// deterministically (no real multicast), while a framed payload round-trips over a real
// asio loopback channel — the SAME poll loop drives both subsystems' completions. This is
// the shared-executor proof for the first-party discovery path; the opt-in interop example
// carries the mDNS-specific variant.
TEST_CASE("native discovery and plexus asio transport progress on one io_context", "[integration][asio]")
{
    ::asio::io_context io; // the SINGLE shared executor

    discovery_pair discovery{io};
    const auto &resolved_count    = discovery.resolved_count;
    const auto &resolved_metadata = discovery.resolved_metadata;
    const auto advertised_hex     = discovery.advertise();

    loopback_link link{io};
    const auto &received = link.received;
    link.connect(io);

    const auto payload    = bytes_of("shared-executor-payload");
    const std::string fqn = "demo._plexus._tcp.local.";
    plexus::log::null_logger sink;
    pio::message_forwarder<pasio::asio_policy> fwd{sink};
    pio::message_forwarder<pasio::asio_policy>::peer sub{*link.server_channel, "peer-node"};
    REQUIRE(fwd.admission().attach_for_fanout(sub, fqn));
    fwd.publisher().publish(fqn, payload);

    drive_both(io, link, discovery);
    discovery.stop();
    io.poll();

    REQUIRE(received.has_value());
    REQUIRE(*received == payload); // the transport round-trip progressed on `io`
    // The advertised card resolved through the native discovery decode path on the SAME
    // io_context — positive evidence the discovery subsystem co-progressed on the shared
    // executor, not merely that its callback was armed.
    REQUIRE(resolved_count >= 1);
    REQUIRE(read_card_value(resolved_metadata, "node_id") == advertised_hex);
    REQUIRE(read_card_value(resolved_metadata, "plexus/tcp/port") == "5555");
}
