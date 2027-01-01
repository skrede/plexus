#include "io/slot_channel.h"
#include "io/slot_rebuild_fixture.h"

#include "plexus/io/io_error.h"
#include "plexus/io/node_name.h"
#include "plexus/io/procedure_forwarder.h"

#include "plexus/log/logger.h"

#include "plexus/node_id.h"

#include "plexus/wire/rpc_status.h"

#include "support/race_timer.h"

#include <catch2/catch_test_macros.hpp>

#include <span>
#include <chrono>
#include <vector>
#include <cstddef>

using plexus::wire::rpc_status;
using plexus::testing::race_policy;
using plexus::testing::slot_channel;
using plexus::testing::channel_probe;
using plexus::testing::race_executor;

namespace {

using forwarder = plexus::io::procedure_forwarder<race_policy>;

const plexus::node_id k_peer{std::byte{0x0b}};

// The channel breaks inside its send, and the drop detaches the peer before that send returns, as the teardown of its
// session does.
struct breaking_peer
{
    breaking_peer()
            : executor()
            , logger()
            , probe()
            , channel(executor, probe)
            , statuses()
            , calls(executor, std::chrono::hours(1), logger)
            , peer{channel, plexus::io::node_name_of(k_peer)}
    {
        channel.on_error([this](plexus::io::io_error) { calls.detach_all(peer); });
        calls.on_forward_rpc(
                [this](const plexus::node_id &, std::span<const std::byte> frame)
                {
                    channel.send(frame);
                    return true;
                });
    }

    forwarder::on_response_fn record()
    {
        return [this](rpc_status status, std::span<const std::byte>) { statuses.push_back(status); };
    }

    race_executor executor;
    plexus::log::null_logger logger;
    channel_probe probe;
    slot_channel channel;
    std::vector<rpc_status> statuses;
    forwarder calls;
    forwarder::peer peer;
};

}

TEST_CASE("procedure lost peer: a call whose request ends the session completes once as disconnected", "[procedure][lost_peer]")
{
    breaking_peer p;
    p.calls.call(p.peer, "svc", {}, p.record());
    REQUIRE(p.statuses.empty());
    p.probe.fail_send = 2;
    p.calls.call(p.peer, "svc", {}, p.record());

    CHECK(p.probe.closed);
    CHECK(p.statuses == std::vector{rpc_status::peer_disconnected, rpc_status::peer_disconnected});
    CHECK(p.calls.outstanding() == 0);
    CHECK(p.calls.pending().count() == 0);
}

TEST_CASE("procedure lost peer: a forwarded call whose request ends the session completes once as disconnected", "[procedure][lost_peer]")
{
    breaking_peer p;
    p.calls.forward_call(k_peer, "svc", {}, p.record());
    REQUIRE(p.statuses.empty());
    p.probe.fail_send = 2;
    p.calls.forward_call(k_peer, "svc", {}, p.record());

    CHECK(p.probe.closed);
    CHECK(p.statuses == std::vector{rpc_status::peer_disconnected, rpc_status::peer_disconnected});
    CHECK(p.calls.outstanding() == 0);
    CHECK(p.calls.pending().count() == 0);
}

TEST_CASE("procedure lost peer: a call issued from the completion of a lost one is tracked on its own", "[procedure][lost_peer]")
{
    breaking_peer p;
    p.probe.fail_send = 1;
    p.calls.call(p.peer, "svc", {},
                 [&p](rpc_status status, std::span<const std::byte>)
                 {
                     p.statuses.push_back(status);
                     p.calls.call(p.peer, "svc", {}, p.record());
                 });

    CHECK(p.statuses == std::vector{rpc_status::peer_disconnected});
    CHECK(p.calls.outstanding() == 1);
    CHECK(p.calls.pending().count() == 1);

    p.calls.close();
    CHECK(p.statuses == std::vector{rpc_status::peer_disconnected, rpc_status::canceled});
    CHECK(p.calls.pending().count() == 0);
}
