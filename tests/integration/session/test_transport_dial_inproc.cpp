#include "plexus/io/peer_context.h"
#include "plexus/io/peer_session.h"
#include "plexus/io/handshake_fsm.h"
#include "plexus/io/sealable_channel.h"
#include "plexus/io/message_forwarder.h"
#include "plexus/io/transport_backend.h"
#include "plexus/io/procedure_forwarder.h"

#include "plexus/inproc/inproc_bus.h"
#include "plexus/inproc/inproc_policy.h"
#include "plexus/inproc/inproc_channel.h"
#include "plexus/inproc/inproc_executor.h"
#include "plexus/inproc/inproc_transport.h"

#include "plexus/policy.h"

#include <catch2/catch_test_macros.hpp>

#include <span>
#include <chrono>
#include <memory>
#include <string>
#include <vector>
#include <cstddef>
#include <cstdint>
#include <utility>
#include <optional>
#include <string_view>

using plexus::inproc::inproc_bus;
using plexus::inproc::inproc_executor;
using plexus::inproc::inproc_channel;
using plexus::inproc::inproc_policy;
using plexus::inproc::inproc_transport;
using plexus::io::handshake_fsm_config;
using session       = plexus::io::peer_session<inproc_policy>;
using msg_forwarder = plexus::io::message_forwarder<inproc_policy>;
using rpc_forwarder = plexus::io::procedure_forwarder<inproc_policy>;

static_assert(plexus::io::transport_backend<inproc_transport<>, inproc_policy>);
static_assert(plexus::io::sealable_transport<inproc_transport<>>);

namespace {

constexpr auto k_long_timeout = std::chrono::hours(1);

handshake_fsm_config make_cfg(std::uint8_t id_seed)
{
    plexus::node_id id{};
    id[0] = std::byte{id_seed};
    return handshake_fsm_config{.self_id = id, .version_major = 1, .version_minor = 0, .compatible_version_major = 1, .compatible_version_minor = 0};
}

// The channels register on the bus at construction and must not outlive it, so the bus is declared before the contexts
// that own them.
struct dial_link
{
    inproc_bus<> bus;
    inproc_executor<> ex;
    inproc_transport<> transport;

    plexus::log::null_logger sink;
    msg_forwarder req_messages;
    msg_forwarder resp_messages;
    rpc_forwarder req_procedures;
    rpc_forwarder resp_procedures;

    plexus::io::peer_context<inproc_policy> req_ctx;  // the dialer slot's per-peer record
    plexus::io::peer_context<inproc_policy> resp_ctx; // the accepted slot's per-peer record
    std::optional<session> requester;                 // the dialer end
    std::optional<session> responder;                 // the accepted end

    bool dial_refused;

    explicit dial_link(std::chrono::nanoseconds timeout = k_long_timeout)
            : ex{bus}
            , transport{ex, bus}
            , req_messages{sink}
            , resp_messages{sink}
            , req_procedures{ex, k_long_timeout, sink}
            , resp_procedures{ex, k_long_timeout, sink}
            , dial_refused(false)
    {
        transport.on_accepted(
                [this, timeout](std::unique_ptr<inproc_channel<>> ch)
                {
                    resp_ctx.channel   = std::move(ch);
                    resp_ctx.node_name = "requester-node";
                    responder.emplace(resp_ctx, ex, make_cfg(0x01), timeout, resp_messages, resp_procedures, true, sink);
                    responder->start();
                });
        transport.on_dialed(
                [this, timeout](std::unique_ptr<inproc_channel<>> ch, const plexus::io::endpoint &, plexus::io::dial_token)
                {
                    req_ctx.channel   = std::move(ch);
                    req_ctx.node_name = "responder-node";
                    requester.emplace(req_ctx, ex, make_cfg(0x02), timeout, req_messages, req_procedures, false, sink);
                    requester->start();
                });
        transport.on_dial_failed([this](const plexus::io::endpoint &, plexus::io::io_error, plexus::io::dial_token) { dial_refused = true; });

        transport.listen({"inproc", "svc"});
        transport.dial({"inproc", "svc"});
    }

    void drive()
    {
        ex.drain();
    }
};

}

TEST_CASE("inproc transport: a DIALED peer_session pair completes the handshake and mints epochs, "
          "looped",
          "[integration][transport][inproc]")
{
    constexpr std::int32_t k_iterations = 100;
    std::int32_t completed              = 0;
    for(std::int32_t iter = 0; iter < k_iterations; ++iter)
    {
        dial_link l;
        l.drive();

        REQUIRE(l.requester.has_value());
        REQUIRE(l.responder.has_value());
        REQUIRE(l.requester->status().is_complete());
        REQUIRE(l.responder->status().is_complete());
        REQUIRE(l.requester->status().session_id() != 0);
        REQUIRE(l.responder->status().session_id() != 0);
        REQUIRE(!l.dial_refused);

        // A further drive does not re-mint or re-install (install-once latch).
        const auto req_epoch = l.requester->status().session_id();
        l.drive();
        REQUIRE(l.requester->status().session_id() == req_epoch);
        ++completed;
    }
    REQUIRE(completed == k_iterations);
}

TEST_CASE("inproc transport: dialing an unregistered endpoint surfaces connection_refused via "
          "on_dial_failed",
          "[integration][transport][inproc]")
{
    inproc_bus<> bus;
    inproc_executor<> ex{bus};
    inproc_transport<> transport{ex, bus};

    std::optional<plexus::io::io_error> failed;
    bool dialed = false;
    transport.on_dial_failed([&](const plexus::io::endpoint &, plexus::io::io_error e, plexus::io::dial_token) { failed = e; });
    transport.on_dialed([&](std::unique_ptr<inproc_channel<>>, const plexus::io::endpoint &, plexus::io::dial_token) { dialed = true; });

    transport.dial({"inproc", "nope"});
    ex.drain();

    REQUIRE(!dialed);
    REQUIRE(failed.has_value());
    REQUIRE(*failed == plexus::io::io_error::connection_refused);
}
