#include "test_serial_common.h"

#include "plexus/node.h"
#include "plexus/node_id.h"
#include "plexus/node_options.h"

#include "plexus/asio/serial_transport.h"

#include "plexus/io/observer.h"
#include "plexus/io/peer_kind.h"

#include "plexus/discovery/static_discovery.h"

#include "plexus/testing/pump.h"
#include "plexus/testing/platform.h"

#include <catch2/catch_test_macros.hpp>

#include <asio/io_context.hpp>

#include <unistd.h>

#include <span>
#include <chrono>
#include <memory>
#include <string>
#include <vector>
#include <cstddef>
#include <cstdint>
#include <utility>
#include <algorithm>
#include <filesystem>
#include <string_view>

using namespace serial_fixture;

namespace {

using channel_ptr = std::unique_ptr<pasio::serial_channel>;

constexpr std::chrono::seconds k_redelivery_bound{2};
constexpr std::chrono::seconds k_return_bound{3};
constexpr std::chrono::milliseconds k_quiet{300};

pio::endpoint serial_endpoint(const std::string &device)
{
    return {"serial", device + "@115200"};
}

// A frame sent from the far end of the line reaches the listened channel's on_data.
bool carries_frame(::asio::io_context &io, pasio::serial_channel &listened, int far_fd)
{
    const auto sent = make_data_frame("relisten", 1);
    std::vector<std::byte> received;
    listened.on_data([&received](std::span<const std::byte> frame) { received.assign(frame.begin(), frame.end()); });
    auto far = adopt_channel(io, far_fd);
    far->send(sent);
    plexus::testing::pump_until(io, [&] { return !received.empty(); }, k_pump_bound);
    listened.on_data([](std::span<const std::byte>) {});
    far->close();
    settle(io);
    return received.size() == sent.size() && std::equal(sent.begin() + wire::header_size, sent.end(), received.begin() + wire::header_size);
}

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

}

TEST_CASE("serial relisten: a listener delivers a fresh channel on its port once the delivered channel closes", "[integration][serial]")
{
    pty_pair pty;
    ::asio::io_context io;
    pasio::serial_transport transport{io};
    std::vector<channel_ptr> accepted;
    transport.on_accepted([&accepted](channel_ptr ch) { accepted.push_back(std::move(ch)); });
    transport.listen(serial_endpoint(::ttyname(pty.slave)));
    REQUIRE(accepted.size() == 1);

    accepted.front()->close();
    REQUIRE(plexus::testing::pump_until(io, [&] { return accepted.size() == 2; }, k_redelivery_bound));

    CHECK(carries_frame(io, *accepted.back(), pty.take_master()));
}

TEST_CASE("serial relisten: a second dialer attaches to a serial listener after the first session is torn down", "[integration][serial]")
{
    pty_pair pty;
    ::asio::io_context io;
    plexus::discovery::static_discovery disc{{}};
    pasio::serial_transport transport{io};
    plexus::node_options opts;
    opts.liveliness.session_teardown_timeout = std::chrono::milliseconds(600);
    edge_log edges;
    plexus::node<pasio::serial_policy, pasio::serial_transport> listener{io, disc, make_cfg(0x01).self_id, transport, opts};
    listener.router().add_observer(edges);
    listener.listen(serial_endpoint(::ttyname(pty.slave)));

    const int second_fd = ::dup(pty.master);
    REQUIRE(second_fd >= 0);
    plexus::log::null_logger sink;
    serial_msg_fwd messages{sink};
    serial_rpc_fwd procedures{io, k_long_timeout, sink};
    pio::peer_context<pasio::serial_policy> first_ctx;
    first_ctx.channel   = adopt_channel(io, pty.take_master());
    first_ctx.node_name = "listener";
    serial_session first{first_ctx, io, make_cfg(0x02), k_long_timeout, messages, procedures, false, sink};
    first.start();
    REQUIRE(plexus::testing::pump_until(io, [&] { return first.is_complete() && edges.connected == 1; }, k_pump_bound));
    REQUIRE(plexus::testing::pump_until(io, [&] { return edges.disconnected == 1; }, k_pump_bound));
    first_ctx.channel->close();
    settle(io);

    pio::peer_context<pasio::serial_policy> second_ctx;
    second_ctx.channel   = adopt_channel(io, second_fd);
    second_ctx.node_name = "listener";
    serial_session second{second_ctx, io, make_cfg(0x03), k_long_timeout, messages, procedures, false, sink};
    second.start();

    REQUIRE(plexus::testing::pump_until(io, [&] { return second.is_complete(); }, k_return_bound));
    CHECK(plexus::testing::pump_until(io, [&] { return edges.connected == 2; }, k_pump_bound));
}

TEST_CASE("serial relisten: a listener whose device is gone after a teardown reports it and re-opens when the device returns", "[integration][serial]")
{
    pty_pair gone;
    pty_pair back;
    const std::filesystem::path dir  = plexus::testing::make_temp_dir("plexus-relisten-");
    const std::filesystem::path link = dir / "tty";
    std::filesystem::create_symlink(::ttyname(gone.slave), link);
    ::asio::io_context io;
    pasio::serial_transport transport{io};
    std::vector<channel_ptr> accepted;
    std::int32_t errors = 0;
    transport.on_accepted([&accepted](channel_ptr ch) { accepted.push_back(std::move(ch)); });
    transport.on_error([&errors](pio::io_error) { ++errors; });
    transport.listen(serial_endpoint(link.string()));
    REQUIRE(accepted.size() == 1);

    std::filesystem::remove(link);
    accepted.front()->close();
    REQUIRE(plexus::testing::pump_until(io, [&] { return errors > 0; }, k_redelivery_bound));
    CHECK(accepted.size() == 1);
    std::filesystem::create_symlink(::ttyname(back.slave), link);
    REQUIRE(plexus::testing::pump_until(io, [&] { return accepted.size() == 2; }, k_return_bound));

    CHECK(carries_frame(io, *accepted.back(), back.take_master()));
    std::filesystem::remove_all(dir);
}

TEST_CASE("serial relisten: a retired channel, a dialed channel and a channel closed after the transport closes are not re-delivered", "[integration][serial]")
{
    pty_pair pty;
    ::asio::io_context io;
    std::vector<channel_ptr> accepted;
    std::vector<channel_ptr> dialed;
    {
        pasio::serial_transport transport{io};
        transport.listen(serial_endpoint(::ttyname(pty.slave)));
        transport.on_accepted([&accepted](channel_ptr ch) { accepted.push_back(std::move(ch)); });
        settle(io, k_quiet);
        CHECK(accepted.empty());
    }
    pasio::serial_transport transport{io};
    transport.on_accepted([&accepted](channel_ptr ch) { accepted.push_back(std::move(ch)); });
    transport.on_dialed([&dialed](channel_ptr ch, const pio::endpoint &) { dialed.push_back(std::move(ch)); });
    transport.dial(serial_endpoint(::ttyname(pty.slave)));
    REQUIRE(dialed.size() == 1);
    dialed.front()->close();
    settle(io, k_quiet);
    CHECK(accepted.empty());
    CHECK(dialed.size() == 1);

    transport.listen(serial_endpoint(::ttyname(pty.slave)));
    REQUIRE(accepted.size() == 1);
    transport.close();
    accepted.front()->close();
    settle(io, k_quiet);

    CHECK(accepted.size() == 1);
}
