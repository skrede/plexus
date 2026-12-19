#include "test_serial_relisten_common.h"

#include "plexus/node.h"
#include "plexus/node_options.h"

#include "plexus/asio/serial_transport.h"

#include "plexus/discovery/static_discovery.h"

#include "plexus/testing/pump.h"
#include "plexus/testing/inspect.h"

#include <catch2/catch_test_macros.hpp>

#include <asio/io_context.hpp>

#include <unistd.h>

#include <chrono>
#include <vector>
#include <utility>

using namespace serial_relisten_fixture;

TEST_CASE("serial relisten: a listener delivers a fresh channel on its port once the delivered channel closes", "[integration][serial]")
{
    pty_pair pty;
    ::asio::io_context io;
    pasio::serial_transport transport{io};
    std::vector<channel_ptr> accepted;
    transport.on_accepted([&accepted](channel_ptr ch) { accepted.push_back(std::move(ch)); });
    transport.listen(serial_endpoint(::ttyname(pty.slave)));
    plexus::testing::pump_until(io, [&] { return accepted.size() == 1; });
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
    plexus::testing::inspect(listener).engine().observation().fanout().add(edges);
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
    REQUIRE(plexus::testing::pump_until(io, [&] { return first.status().is_complete() && edges.connected == 1; }, k_pump_bound));
    REQUIRE(plexus::testing::pump_until(io, [&] { return edges.disconnected == 1; }, k_pump_bound));
    first_ctx.channel->close();
    settle(io);

    pio::peer_context<pasio::serial_policy> second_ctx;
    second_ctx.channel   = adopt_channel(io, second_fd);
    second_ctx.node_name = "listener";
    serial_session second{second_ctx, io, make_cfg(0x03), k_long_timeout, messages, procedures, false, sink};
    second.start();

    REQUIRE(plexus::testing::pump_until(io, [&] { return second.status().is_complete(); }, k_return_bound));
    CHECK(plexus::testing::pump_until(io, [&] { return edges.connected == 2; }, k_pump_bound));
}
