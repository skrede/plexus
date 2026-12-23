#include "test_tls_large_payload_common.h"

#include "plexus/node.h"
#include "plexus/muxify.h"
#include "plexus/node_id.h"
#include "plexus/node_options.h"

#include "plexus/tls/tls_policy.h"
#include "plexus/tls/tls_transport.h"
#include "plexus/tls/tls_credential.h"

#include "plexus/io/multiplexing_transport.h"

#include "plexus/discovery/static_discovery.h"

#include "plexus/testing/pump.h"
#include "plexus/testing/timing_bounds.h"

#include <catch2/catch_test_macros.hpp>

#include <asio/buffer.hpp>
#include <asio/io_context.hpp>

#include <asio/ip/tcp.hpp>

#include <array>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <system_error>

namespace {

namespace tlf = tls_large_payload_fixture;

using plexus::tls::tls_policy;
using plexus::tls::tls_transport;

using clock_type   = std::chrono::steady_clock;
using tls_node     = plexus::node<tls_policy, tls_transport>;
using composed_mux = plexus::io::multiplexing_transport<tls_transport>;
using mux_node     = plexus::node<plexus::muxify<tls_policy>, composed_mux>;

constexpr std::chrono::milliseconds k_quiet{200};
constexpr std::chrono::milliseconds k_bound{5000};
constexpr std::chrono::milliseconds k_window{200};

struct silent_client
{
    ::asio::ip::tcp::socket sock;
    std::array<std::byte, 64> buf;
    bool closed;
    clock_type::time_point closed_at;

    explicit silent_client(::asio::io_context &io)
            : sock(io)
            , buf()
            , closed(false)
            , closed_at()
    {
    }

    clock_type::time_point connect(std::uint16_t port)
    {
        sock.connect(::asio::ip::tcp::endpoint(::asio::ip::make_address("127.0.0.1"), port));
        const clock_type::time_point start = clock_type::now();
        sock.async_read_some(::asio::buffer(buf),
                             [this](std::error_code ec, std::size_t)
                             {
                                 closed    = static_cast<bool>(ec);
                                 closed_at = clock_type::now();
                             });
        return start;
    }
};

struct listening_side
{
    tlf::identity_fixture identity;
    plexus::tls::tls_credential cred;
    tls_transport transport;
    plexus::discovery::static_discovery disc;
    plexus::node_id id;

    explicit listening_side(::asio::io_context &io)
            : identity("node_cfg")
            , cred(tlf::make_cred(identity, identity.digest))
            , transport(io, cred)
            , disc({})
            , id{std::byte{0x0A}}
    {
    }
};

// Loopback accepts complete in connect order, so the first client is the oldest half-open accept.
void require_two_held(::asio::io_context &io, std::uint16_t port)
{
    silent_client oldest{io};
    silent_client second{io};
    silent_client third{io};
    oldest.connect(port);
    second.connect(port);
    plexus::testing::pump_until(io, [&] { return oldest.closed || second.closed; }, k_quiet);
    REQUIRE_FALSE(oldest.closed);
    REQUIRE_FALSE(second.closed);

    third.connect(port);
    REQUIRE(plexus::testing::pump_until(io, [&] { return oldest.closed; }, k_bound));
    plexus::testing::pump_until(io, [&] { return second.closed || third.closed; }, k_quiet);
    CHECK_FALSE(second.closed);
    CHECK_FALSE(third.closed);
}

// The long window keeps the handshake deadline from closing a client the cap should have closed.
plexus::node_options capped_at_two()
{
    plexus::node_options opts;
    opts.handshake_timeout  = std::chrono::seconds(30);
    opts.pending_accept_cap = 2;
    return opts;
}

}

TEST_CASE("tls node accept config: a pending accept cap of two drops the oldest silent client for a third", "[tls][node][accept]")
{
    ::asio::io_context io;
    listening_side side{io};
    tls_node node{io, side.disc, side.id, side.transport, capped_at_two()};
    node.listen({"tls", "127.0.0.1:0"});

    require_two_held(io, side.transport.port());
}

TEST_CASE("tls node accept config: the cap reaches a member of a multiplexer the caller composed", "[tls][node][accept][mux]")
{
    ::asio::io_context io;
    listening_side side{io};
    composed_mux mux{[&io](auto fn) { tls_policy::post(io, std::move(fn)); }, side.transport};
    mux_node node{io, side.disc, side.id, mux, capped_at_two()};
    node.listen({"tls", "127.0.0.1:0"});

    require_two_held(io, side.transport.port());
}

TEST_CASE("tls node accept config: a short handshake timeout closes a silent client", "[tls][node][accept]")
{
    ::asio::io_context io;
    listening_side side{io};
    plexus::node_options opts;
    opts.handshake_timeout  = k_window;
    opts.pending_accept_cap = 2;
    tls_node node{io, side.disc, side.id, side.transport, opts};
    node.listen({"tls", "127.0.0.1:0"});
    silent_client silent{io};

    const clock_type::time_point start = silent.connect(side.transport.port());
    plexus::testing::pump_until(io, [&] { return silent.closed; }, k_window + plexus::testing::accept_deadline_slack);

    REQUIRE(silent.closed);
    CHECK(silent.closed_at - start >= k_window);
    CHECK(silent.closed_at - start < k_window + plexus::testing::accept_deadline_slack);
}
