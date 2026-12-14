#include "test_tls_large_payload_common.h"

#include "plexus/node.h"
#include "plexus/node_id.h"
#include "plexus/node_options.h"

#include "plexus/tls/tls_policy.h"
#include "plexus/tls/tls_transport.h"
#include "plexus/tls/tls_credential.h"

#include "plexus/io/observer.h"
#include "plexus/io/peer_kind.h"

#include "plexus/discovery/static_discovery.h"

#include "plexus/testing/pump.h"
#include "plexus/testing/inspect.h"

#include <catch2/catch_test_macros.hpp>

#include <asio/buffer.hpp>
#include <asio/io_context.hpp>

#include <asio/ip/tcp.hpp>

#include <array>
#include <chrono>
#include <string>
#include <cstddef>
#include <cstdint>
#include <string_view>
#include <system_error>

namespace {

namespace tlf = tls_large_payload_fixture;

using plexus::tls::tls_policy;
using plexus::tls::tls_transport;

using clock_type = std::chrono::steady_clock;
using tls_node   = plexus::node<tls_policy, tls_transport>;

constexpr std::chrono::milliseconds k_window{300};
constexpr std::chrono::milliseconds k_margin{1000};
constexpr std::chrono::milliseconds k_attach_bound{5000};

struct edge_log final : plexus::io::observer
{
    std::int32_t connected;
    std::int32_t disconnected;

    edge_log()
            : connected(0)
            , disconnected(0)
    {
    }

    void on_peer_connected(const plexus::node_id &, std::string_view, plexus::io::peer_kind) override
    {
        ++connected;
    }

    void on_peer_disconnected(const plexus::node_id &, std::string_view, plexus::io::peer_kind) override
    {
        ++disconnected;
    }
};

plexus::node_id make_id(std::uint8_t seed)
{
    plexus::node_id id{};
    id[0] = std::byte{seed};
    return id;
}

plexus::node_options windowed()
{
    plexus::node_options opts;
    opts.handshake_timeout = k_window;
    return opts;
}

struct tls_pair
{
    tlf::identity_fixture server_id;
    tlf::identity_fixture client_id;
    plexus::tls::tls_credential server_cred;
    plexus::tls::tls_credential client_cred;
    tls_transport ta;
    tls_transport tb;
    plexus::discovery::static_discovery disc_a;
    plexus::discovery::static_discovery disc_b;
    edge_log edges_a;
    edge_log edges_b;
    tls_node a;
    tls_node b;

    tls_pair(::asio::io_context &io, const plexus::node_options &opts_a)
            : server_id("ad_srv")
            , client_id("ad_cli")
            , server_cred(tlf::make_cred(server_id, client_id.digest))
            , client_cred(tlf::make_cred(client_id, server_id.digest))
            , ta(io, server_cred)
            , tb(io, client_cred)
            , disc_a({})
            , disc_b({})
            , a(io, disc_a, make_id(0x0A), ta, opts_a)
            , b(io, disc_b, make_id(0x0B), tb, plexus::node_options{})
    {
        plexus::testing::inspect(a).engine().observation().fanout().add(edges_a);
        plexus::testing::inspect(b).engine().observation().fanout().add(edges_b);
        a.listen({"tls", "127.0.0.1:0"});
    }

    void attach()
    {
        b.dial({"tls", "127.0.0.1:" + std::to_string(ta.port())});
    }

    bool connected() const noexcept
    {
        return edges_a.connected == 1 && edges_b.connected == 1;
    }
};

struct silent_peer
{
    ::asio::ip::tcp::socket sock;
    std::array<std::byte, 64> buf;
    bool ended;
    clock_type::time_point ended_at;

    explicit silent_peer(::asio::io_context &io)
            : sock(io)
            , buf()
            , ended(false)
            , ended_at()
    {
    }

    clock_type::time_point connect(std::uint16_t port)
    {
        sock.connect(::asio::ip::tcp::endpoint(::asio::ip::make_address("127.0.0.1"), port));
        const clock_type::time_point start = clock_type::now();
        sock.async_read_some(::asio::buffer(buf),
                             [this](std::error_code, std::size_t)
                             {
                                 ended    = true;
                                 ended_at = clock_type::now();
                             });
        return start;
    }
};

}

TEST_CASE("tls accept deadline: a node closes a TCP connection that sends no ClientHello within its handshake window", "[tls][accept]")
{
    ::asio::io_context io;
    tls_pair pair{io, windowed()};
    silent_peer silent{io};

    const clock_type::time_point start = silent.connect(pair.ta.port());
    plexus::testing::pump_until(io, [&] { return silent.ended; }, k_window + k_margin);

    REQUIRE(silent.ended);
    CHECK(silent.ended_at - start >= k_window);
    CHECK(silent.ended_at - start < k_window + k_margin);
    pair.attach();
    REQUIRE(plexus::testing::pump_until(io, [&] { return pair.connected(); }, k_attach_bound));
}

TEST_CASE("tls accept deadline: a handshake completed inside the window leaves the attached session open past it", "[tls][accept]")
{
    ::asio::io_context io;
    tls_pair pair{io, windowed()};

    pair.attach();
    REQUIRE(plexus::testing::pump_until(io, [&] { return pair.connected(); }, k_attach_bound));
    plexus::testing::pump_until(io, [] { return false; }, 3 * k_window);

    CHECK(pair.edges_a.disconnected == 0);
    CHECK(pair.edges_b.disconnected == 0);
}
