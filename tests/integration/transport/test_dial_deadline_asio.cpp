#include "transport_dial_cancel_common.h"

#include "plexus/node.h"
#include "plexus/node_id.h"
#include "plexus/node_options.h"

#include "plexus/asio/asio_policy.h"
#include "plexus/asio/asio_channel.h"
#include "plexus/asio/asio_transport.h"

#include "plexus/io/endpoint.h"
#include "plexus/io/io_error.h"
#include "plexus/io/dial_token.h"
#include "plexus/io/endpoint_id.h"
#include "plexus/io/fragmentation.h"
#include "plexus/io/handshake_fsm.h"
#include "plexus/io/routing_engine.h"
#include "plexus/io/reconnect_options.h"

#include "plexus/log/logger.h"

#include "plexus/detail/compat.h"

#include "plexus/discovery/static_discovery.h"

#include "plexus/testing/inspect.h"
#include "plexus/testing/timing_bounds.h"

#include <catch2/catch_test_macros.hpp>

#include <asio/io_context.hpp>

#include <chrono>
#include <memory>
#include <string>
#include <cstddef>
#include <cstdint>
#include <utility>
#include <optional>
#include <functional>

namespace pasio = plexus::asio;
namespace pio   = plexus::io;

using namespace transport_dial_cancel;
using namespace std::chrono_literals;

namespace {

using tcp_node = plexus::node<pasio::asio_policy, pasio::asio_transport>;

template<typename Ready>
bool run_within(::asio::io_context &io, std::chrono::steady_clock::duration bound, Ready ready)
{
    const auto until = std::chrono::steady_clock::now() + bound;
    while(!ready() && std::chrono::steady_clock::now() < until)
    {
        io.restart();
        io.run_for(5ms);
    }
    return ready();
}

// Records what the transport reports of a dial, whether or not the engine still listens. The transport bounds no dial
// here, so only the engine's deadline can end one that nobody answers.
struct watched_transport : pasio::asio_transport
{
    using channel_ref  = std::reference_wrapper<pasio::asio_channel>;
    using dialed_sink  = plexus::detail::move_only_function<void(std::unique_ptr<pasio::asio_channel>, const pio::endpoint &, pio::dial_token)>;
    using failure_sink = plexus::detail::move_only_function<void(const pio::endpoint &, pio::io_error, pio::dial_token)>;

    explicit watched_transport(::asio::io_context &io)
            : pasio::asio_transport(io)
            , seen()
            , cancels(0)
    {
    }

    void on_dialed(dialed_sink cb)
    {
        if(!cb)
            return pasio::asio_transport::on_dialed(nullptr);
        pasio::asio_transport::on_dialed(
                [this, cb = std::move(cb)](std::unique_ptr<pasio::asio_channel> ch, const pio::endpoint &ep, pio::dial_token token) mutable
                {
                    seen.dialed.push_back(std::make_unique<channel_ref>(*ch));
                    cb(std::move(ch), ep, token);
                });
    }

    void on_dial_failed(failure_sink cb)
    {
        pasio::asio_transport::on_dial_failed(
                [this, cb = std::move(cb)](const pio::endpoint &ep, pio::io_error e, pio::dial_token token) mutable
                {
                    seen.failures.push_back(e);
                    if(cb)
                        cb(ep, e, token);
                });
    }

    void cancel_dial(const pio::endpoint &ep, pio::dial_token token = {})
    {
        ++cancels;
        pasio::asio_transport::cancel_dial(ep, token);
    }

    outcome<channel_ref> seen;
    std::int32_t cancels;
};

// One failed attempt is allowed, so a dial that ends is not followed by another.
struct bounded_engine
{
    using engine_type = pio::routing_engine<pasio::asio_policy, watched_transport>;

    bounded_engine(::asio::io_context &io, const plexus::node_id &self, std::chrono::nanoseconds dial_timeout)
            : sink()
            , transport(io)
            , engine(transport, io, identity(self), 1h, {20ms, 40ms, 1, std::nullopt}, 1, sink, false, pio::global_default_max_message_bytes, {}, {}, {}, {}, {}, dial_timeout)
    {
    }

    static pio::handshake_fsm_config identity(const plexus::node_id &self)
    {
        return {.self_id = self, .version_major = 1, .version_minor = 0, .compatible_version_major = 1, .compatible_version_minor = 0};
    }

    void reach(const plexus::node_id &peer, const std::string &address)
    {
        engine.note_peer(peer, {"tcp", address});
        engine.links().reach_peer(peer);
    }

    std::uint32_t failed_attempts(const plexus::node_id &peer)
    {
        return engine.sessions().directory().attempt_count(peer);
    }

    bool connected(const plexus::node_id &peer)
    {
        return engine.sessions().directory().any_session_for(peer);
    }

    plexus::log::null_logger sink;
    watched_transport transport;
    engine_type engine;
};

constexpr plexus::node_id k_dialer{std::byte{0xA1}};
constexpr plexus::node_id k_peer{std::byte{0xB2}};

}

TEST_CASE("dial deadline: a node dialing a host that never answers counts a failed attempt within its dial timeout", "[integration][dial_deadline]")
{
    ::asio::io_context io;
    pending_peer peer{io};
    plexus::discovery::static_discovery disc{{}};
    pasio::asio_transport transport{io};
    plexus::node_options opts;
    opts.reconnect    = pio::reconnect_options{20ms, 40ms, std::nullopt, std::nullopt};
    opts.redial_seed  = 0xD1A1u;
    opts.dial_timeout = 300ms;
    tcp_node node{io, disc, "dialer", transport, opts};
    const pio::endpoint ep{"tcp", peer.address()};

    const auto start = std::chrono::steady_clock::now();
    node.dial(ep);
    const bool counted = run_within(io, 8s, [&] { return plexus::testing::inspect(node).engine().sessions().directory().attempt_count(pio::endpoint_id(ep)) >= 1; });
    const auto elapsed = std::chrono::steady_clock::now() - start;
    node.close();
    drain(io);

    INFO("elapsed ms: " << std::chrono::duration_cast<std::chrono::milliseconds>(elapsed).count());
    CHECK(counted);
    CHECK(elapsed >= 300ms);
    CHECK(elapsed < 300ms + plexus::testing::node_dial_deadline_slack);
}

TEST_CASE("dial deadline: a TCP dial that never completes is canceled at the engine's dial timeout and counts one failed attempt", "[integration][dial_deadline]")
{
    ::asio::io_context io;
    pending_peer peer{io};
    bounded_engine dialer{io, k_dialer, 200ms};
    const auto &seen = dialer.transport.seen;

    const auto start = std::chrono::steady_clock::now();
    dialer.reach(k_peer, peer.address());
    hold_pending(io, seen);
    REQUIRE(run_until(io, [&] { return dialer.failed_attempts(k_peer) != 0; }));
    const auto elapsed = std::chrono::steady_clock::now() - start;
    drain(io);
    CHECK(dialer.failed_attempts(k_peer) == 1);
    dialer.engine.close();
    drain(io);

    INFO("ms to the failed attempt: " << std::chrono::duration_cast<std::chrono::milliseconds>(elapsed).count());
    CHECK(elapsed >= 200ms);
    CHECK(elapsed < 200ms + plexus::testing::node_dial_deadline_slack);
    CHECK(seen.dialed.empty());
    CHECK(dialer.transport.cancels == 1);
    REQUIRE(seen.failures.size() == 1);
    CHECK(seen.failures.front() == pio::io_error::operation_aborted);
}

TEST_CASE("dial deadline: a TCP dial that completes before the engine's dial timeout is untouched", "[integration][dial_deadline]")
{
    ::asio::io_context io;
    bounded_engine server{io, k_peer, 200ms};
    REQUIRE(server.engine.links().listen({"tcp", "127.0.0.1:0"}));
    bounded_engine dialer{io, k_dialer, 200ms};
    const auto &seen = dialer.transport.seen;

    dialer.reach(k_peer, "127.0.0.1:" + std::to_string(server.transport.port()));
    REQUIRE(run_until(io, [&] { return dialer.connected(k_peer) && server.connected(k_dialer); }));
    io.restart();
    io.run_for(400ms);

    CHECK(seen.failures.empty());
    CHECK(dialer.transport.cancels == 0);
    CHECK(dialer.failed_attempts(k_peer) == 0);
    CHECK(server.connected(k_dialer));
    REQUIRE(dialer.connected(k_peer));
    REQUIRE(seen.dialed.size() == 1);
    CHECK(seen.dialed.front()->get().socket().is_open());
    dialer.engine.close();
    server.engine.close();
    drain(io);
}

TEST_CASE("dial deadline: closing an engine with a TCP dial in flight reports one aborted failure, not a timeout", "[integration][dial_deadline]")
{
    ::asio::io_context io;
    pending_peer peer{io};
    bounded_engine dialer{io, k_dialer, 300ms};
    const auto &seen = dialer.transport.seen;

    dialer.reach(k_peer, peer.address());
    hold_pending(io, seen);
    dialer.engine.close();
    CHECK(dialer.transport.cancels == 1);
    drain(io);
    io.restart();
    io.run_for(300ms);

    CHECK(seen.dialed.empty());
    CHECK(dialer.transport.cancels == 1);
    CHECK(dialer.failed_attempts(k_peer) == 0);
    REQUIRE(seen.failures.size() == 1);
    CHECK(seen.failures.front() == pio::io_error::operation_aborted);
}
