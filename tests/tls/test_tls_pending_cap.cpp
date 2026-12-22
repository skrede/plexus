#include "test_tls_large_payload_common.h"

#include "plexus/tls/tls_channel.h"
#include "plexus/tls/tls_listener.h"
#include "plexus/tls/tls_credential.h"

#include "plexus/stream/stream_inbound.h"

#include "plexus/io/accept_config.h"
#include "plexus/io/fragmentation.h"

#include "plexus/testing/pump.h"
#include "plexus/testing/timing_bounds.h"

#include <catch2/catch_test_macros.hpp>

#include <asio/buffer.hpp>
#include <asio/io_context.hpp>

#include <asio/ip/tcp.hpp>

#include <array>
#include <chrono>
#include <memory>
#include <vector>
#include <cstddef>
#include <cstdint>
#include <algorithm>
#include <system_error>

namespace {

namespace tlf = tls_large_payload_fixture;

using clock_type = std::chrono::steady_clock;

constexpr std::chrono::milliseconds k_quiet{200};
constexpr std::chrono::milliseconds k_bound{5000};

plexus::io::accept_config capped(std::uint32_t cap)
{
    return plexus::io::accept_config{.handshake_timeout = std::chrono::seconds(30), .pending_cap = cap};
}

struct silent_client
{
    ::asio::ip::tcp::socket sock;
    std::array<std::byte, 64> buf;
    bool ended;
    clock_type::time_point ended_at;

    explicit silent_client(::asio::io_context &io)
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

struct capped_listener
{
    ::asio::io_context &io;
    tlf::identity_fixture server_id;
    tlf::identity_fixture client_id;
    plexus::tls::tls_credential server_cred;
    plexus::tls::tls_credential client_cred;
    plexus::tls::tls_listener listener;
    std::vector<std::unique_ptr<plexus::tls::tls_channel>> accepted;
    std::vector<std::unique_ptr<silent_client>> silent;
    std::size_t most_half_open;

    capped_listener(::asio::io_context &ctx, const plexus::io::accept_config &cfg)
            : io(ctx)
            , server_id("cap_srv")
            , client_id("cap_cli")
            , server_cred(tlf::make_cred(server_id, client_id.digest))
            , client_cred(tlf::make_cred(client_id, server_id.digest))
            , listener(ctx, server_cred, plexus::stream::with_message_limits({}, plexus::io::global_default_max_message_bytes, plexus::io::reassembly_memory_budget))
            , accepted()
            , silent()
            , most_half_open(0)
    {
        listener.on_accepted([this](std::unique_ptr<plexus::tls::tls_channel> ch) { accepted.push_back(std::move(ch)); });
        listener.set_accept_config(cfg);
        listener.start({"tls", "127.0.0.1:0"});
    }

    template<typename Pred>
    bool pump_until(Pred pred, std::chrono::milliseconds bound)
    {
        return plexus::testing::pump_until(
                io,
                [&]
                {
                    most_half_open = std::max(most_half_open, listener.half_open_size());
                    return pred();
                },
                bound);
    }

    // Each client is held before the next connects, so arrival order is connect order.
    bool add_silent(std::size_t held_after)
    {
        silent.push_back(std::make_unique<silent_client>(io));
        silent.back()->connect(listener.port());
        return pump_until([&] { return listener.half_open_size() == held_after; }, k_bound);
    }

    std::size_t ended() const
    {
        return static_cast<std::size_t>(std::ranges::count_if(silent, [](const auto &c) { return c->ended; }));
    }
};

}

TEST_CASE("tls pending cap: a cap of N holds N silent clients and the next one drops only the oldest", "[tls][accept][pending_cap]")
{
    ::asio::io_context io;
    capped_listener fx{io, capped(4)};

    for(std::size_t i = 1; i <= 4; ++i)
        REQUIRE(fx.add_silent(i));
    fx.pump_until([&] { return fx.ended() > 0; }, k_quiet);
    CHECK(fx.ended() == 0);

    fx.silent.push_back(std::make_unique<silent_client>(io));
    fx.silent.back()->connect(fx.listener.port());
    REQUIRE(fx.pump_until([&] { return fx.silent.front()->ended; }, k_bound));
    fx.pump_until([&] { return fx.ended() > 1; }, k_quiet);

    CHECK(fx.ended() == 1);
    CHECK(fx.listener.half_open_size() == 4);
    CHECK(fx.most_half_open == 4);
}

TEST_CASE("tls pending cap: a well-behaved client completes its handshake while the cap is full of silent clients", "[tls][accept][pending_cap]")
{
    ::asio::io_context io;
    capped_listener fx{io, capped(4)};
    for(std::size_t i = 1; i <= 4; ++i)
        REQUIRE(fx.add_silent(i));

    plexus::tls::tls_channel client{io, fx.client_cred};
    bool ready = false;
    client.socket().connect(::asio::ip::tcp::endpoint(::asio::ip::make_address("127.0.0.1"), fx.listener.port()));
    client.start_client_handshake("", [&] { ready = true; });

    REQUIRE(fx.pump_until([&] { return ready && fx.accepted.size() == 1; }, k_bound));
    CHECK(fx.silent.front()->ended);
    CHECK(fx.listener.half_open_size() == 3);
    CHECK(fx.most_half_open == 4);
}

TEST_CASE("tls pending cap: a cap of zero leaves half-open accepts unbounded", "[tls][accept][pending_cap]")
{
    ::asio::io_context io;
    capped_listener fx{io, capped(0)};

    for(std::size_t i = 1; i <= 8; ++i)
        REQUIRE(fx.add_silent(i));
    fx.pump_until([&] { return fx.ended() > 0; }, k_quiet);

    CHECK(fx.listener.half_open_size() == 8);
    CHECK(fx.ended() == 0);
}

TEST_CASE("tls pending cap: a silent client is closed at the handshake deadline and within the platform slack", "[tls][accept][pending_cap]")
{
    constexpr std::chrono::milliseconds window{200};
    ::asio::io_context io;
    capped_listener fx{io, plexus::io::accept_config{.handshake_timeout = window}};
    fx.silent.push_back(std::make_unique<silent_client>(io));

    const clock_type::time_point start = fx.silent.front()->connect(fx.listener.port());
    fx.pump_until([&] { return fx.silent.front()->ended; }, window + plexus::testing::accept_deadline_slack);

    REQUIRE(fx.silent.front()->ended);
    CHECK(fx.silent.front()->ended_at - start >= window);
    CHECK(fx.silent.front()->ended_at - start < window + plexus::testing::accept_deadline_slack);
    CHECK(fx.listener.half_open_size() == 0);
}
