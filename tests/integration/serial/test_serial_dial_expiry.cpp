#include "test_serial_common.h"

#include "plexus/node.h"
#include "plexus/node_id.h"
#include "plexus/node_options.h"

#include "plexus/asio/serial_transport.h"

#include "plexus/io/observer.h"
#include "plexus/io/peer_kind.h"
#include "plexus/io/handshake_fsm.h"
#include "plexus/io/reconnect_options.h"

#include "plexus/discovery/static_discovery.h"

#include "plexus/testing/pump.h"
#include "plexus/testing/inspect.h"

#include <catch2/catch_test_macros.hpp>

#include <asio/io_context.hpp>

#include <unistd.h>
#include <termios.h>

#include <chrono>
#include <string>
#include <cstdint>
#include <optional>
#include <string_view>

using namespace serial_fixture;
using namespace std::chrono_literals;

namespace {

using serial_node = plexus::node<pasio::serial_policy, pasio::serial_transport>;

struct edge_count final : plexus::io::observer
{
    std::int32_t connected;
    std::int32_t rejected;

    edge_count()
            : connected(0)
            , rejected(0)
    {
    }

    void on_peer_connected(const plexus::node_id &, std::string_view, plexus::io::peer_kind) override
    {
        ++connected;
    }

    void on_peer_rejected(const plexus::node_id &, std::string_view, plexus::io::handshake_outcome) override
    {
        ++rejected;
    }
};

plexus::node_options dialer_options()
{
    plexus::node_options opts;
    opts.handshake_timeout = 300ms;
    opts.reconnect         = plexus::io::reconnect_options{20ms, 40ms, std::nullopt, std::nullopt};
    opts.redial_seed       = 0x5E41u;
    return opts;
}

}

// The fixture keeps its slave fd open across the dialer's redial, because a pty master reads EIO once no slave is open.
TEST_CASE("serial dial expiry: a serial dialer that opens its port before its peer listens attaches once the peer listens", "[integration][serial]")
{
    pty_pair pty;
    ::asio::io_context io;
    plexus::discovery::static_discovery disc{{}};
    pasio::serial_transport transport_a{io};
    pasio::serial_transport transport_b{io};
    edge_count seen_a;
    edge_count seen_b;
    serial_node a{io, disc, make_cfg(0x0A).self_id, transport_a, dialer_options()};
    serial_node b{io, disc, make_cfg(0x0B).self_id, transport_b, plexus::node_options{}};
    plexus::testing::inspect(a).engine().observation().fanout().add(seen_a);
    plexus::testing::inspect(b).engine().observation().fanout().add(seen_b);

    a.dial({"serial", std::string{::ttyname(pty.slave)} + "@115200"});
    REQUIRE(plexus::testing::pump_until(io, [&] { return seen_a.rejected >= 1; }, 2s));
    REQUIRE(::tcflush(pty.master, TCIFLUSH) == 0);
    plexus::testing::inspect(b).engine().sessions().registry().accept_session(adopt_channel(io, pty.take_master()));
    CHECK(plexus::testing::pump_until(io, [&] { return seen_a.connected >= 1 && seen_b.connected >= 1; }, 3s));

    plexus::testing::inspect(a).engine().observation().fanout().remove(seen_a);
    plexus::testing::inspect(b).engine().observation().fanout().remove(seen_b);
    a.close();
    b.close();
    settle(io, 50ms);
}
