#include "test_serial_common.h"

#include "plexus/io/lifecycle_event.h"

#include "plexus/testing/inspect.h"

#include <catch2/catch_test_macros.hpp>

#include <chrono>
#include <cstdint>

using namespace serial_fixture;

TEST_CASE("serial listen: a link whose dialer has not spoken stays open past the handshake window and attaches when it speaks", "[integration][serial]")
{
    constexpr std::chrono::milliseconds k_window{300};

    pty_pair pty;
    ::asio::io_context io;
    plexus::log::null_logger sink;
    serial_msg_fwd req_messages{sink};
    serial_msg_fwd resp_messages{sink};
    serial_rpc_fwd req_procedures{io, k_long_timeout, sink};
    serial_rpc_fwd resp_procedures{io, k_long_timeout, sink};
    pio::peer_context<pasio::serial_policy> req_ctx;
    pio::peer_context<pasio::serial_policy> resp_ctx;
    req_ctx.channel    = adopt_channel(io, pty.take_master());
    req_ctx.node_name  = "responder-node";
    resp_ctx.channel   = adopt_channel(io, pty.take_slave());
    resp_ctx.node_name = "requester-node";

    serial_session requester{req_ctx, io, make_cfg(0x02), k_long_timeout, req_messages, req_procedures, false, sink};
    serial_session responder{resp_ctx, io, make_cfg(0x01), k_window, resp_messages, resp_procedures, true, sink};
    std::int32_t edges = 0;
    plexus::testing::inspect(responder).hooks().on_lifecycle([&edges](const pio::lifecycle_event &) { ++edges; });
    responder.start();
    settle(io, k_window * 3);

    CHECK(edges == 0);
    CHECK_FALSE(responder.status().is_complete());

    requester.start();
    plexus::testing::pump_until(io, [&] { return requester.status().is_complete() && responder.status().is_complete(); }, k_pump_bound);
    REQUIRE(requester.status().is_complete());
    REQUIRE(responder.status().is_complete());
}
