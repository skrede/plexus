#include "tls_retire_drain_common.h"
#include "transport_dial_cancel_common.h"

#include "plexus/tls/tls_policy.h"
#include "plexus/tls/tls_channel.h"
#include "plexus/tls/tls_transport.h"
#include "plexus/tls/tls_credential.h"

#include "plexus/io/endpoint.h"
#include "plexus/io/io_error.h"
#include "plexus/io/dial_token.h"
#include "plexus/io/fragmentation.h"
#include "plexus/io/handshake_fsm.h"
#include "plexus/io/routing_engine.h"

#include "plexus/node_id.h"

#include "plexus/log/logger.h"

#include "plexus/detail/compat.h"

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

namespace ptls = plexus::tls;
namespace pio  = plexus::io;

using namespace transport_dial_cancel;
using namespace std::chrono_literals;

namespace {

std::chrono::milliseconds since(std::chrono::steady_clock::time_point start)
{
    return std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::steady_clock::now() - start);
}

// Records what the transport reports of a dial, whether or not the engine still listens. The transport bounds no dial
// here, so only the engine's deadline can end one that nobody answers.
struct watched_transport : ptls::tls_transport
{
    using channel_ref  = std::reference_wrapper<ptls::tls_channel>;
    using dialed_sink  = plexus::detail::move_only_function<void(std::unique_ptr<ptls::tls_channel>, const pio::endpoint &, pio::dial_token)>;
    using failure_sink = plexus::detail::move_only_function<void(const pio::endpoint &, pio::io_error, pio::dial_token)>;

    watched_transport(::asio::io_context &io, const ptls::tls_credential &cred)
            : ptls::tls_transport(io, cred)
            , seen()
            , cancels(0)
    {
    }

    void on_dialed(dialed_sink cb)
    {
        if(!cb)
            return ptls::tls_transport::on_dialed(nullptr);
        ptls::tls_transport::on_dialed(
                [this, cb = std::move(cb)](std::unique_ptr<ptls::tls_channel> ch, const pio::endpoint &ep, pio::dial_token token) mutable
                {
                    seen.dialed.push_back(std::make_unique<channel_ref>(*ch));
                    cb(std::move(ch), ep, token);
                });
    }

    void on_dial_failed(failure_sink cb)
    {
        ptls::tls_transport::on_dial_failed(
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
        ptls::tls_transport::cancel_dial(ep, token);
    }

    outcome<channel_ref> seen;
    std::int32_t cancels;
};

// One failed attempt is allowed, so a dial that ends is not followed by another.
struct bounded_engine
{
    using engine_type = pio::routing_engine<ptls::tls_policy, watched_transport>;

    bounded_engine(::asio::io_context &io, const ptls::tls_credential &cred, const plexus::node_id &self, std::chrono::nanoseconds dial_timeout)
            : sink()
            , transport(io, cred)
            , engine(transport, io, identity(self), 1h, {20ms, 40ms, 1, std::nullopt}, 1, sink, false, pio::global_default_max_message_bytes, {}, {}, {}, {}, {}, dial_timeout)
    {
    }

    static pio::handshake_fsm_config identity(const plexus::node_id &self)
    {
        return {.self_id = self, .version_major = 1, .version_minor = 0, .compatible_version_major = 1, .compatible_version_minor = 0};
    }

    void reach(const plexus::node_id &peer, const std::string &address)
    {
        engine.note_peer(peer, {"tls", address});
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

TEST_CASE("dial deadline: a TLS dial whose connect never completes is canceled at the engine's dial timeout and counts one failed attempt", "[integration][dial_deadline][tls]")
{
    tls_retire_drain::mutual_credentials creds;
    ::asio::io_context io;
    pending_peer peer{io};
    bounded_engine dialer{io, creds.client, k_dialer, 200ms};
    const auto &seen = dialer.transport.seen;

    const auto start = std::chrono::steady_clock::now();
    dialer.reach(k_peer, peer.address());
    hold_pending(io, seen);
    REQUIRE(run_until(io, [&] { return dialer.failed_attempts(k_peer) != 0; }));
    const auto elapsed = since(start);
    drain(io);
    CHECK(dialer.failed_attempts(k_peer) == 1);
    dialer.engine.close();
    drain(io);

    INFO("ms to the failed attempt: " << elapsed.count());
    CHECK(elapsed >= 200ms);
    CHECK(elapsed < 200ms + plexus::testing::node_dial_deadline_slack);
    CHECK(seen.dialed.empty());
    CHECK(dialer.transport.cancels == 1);
    REQUIRE(seen.failures.size() == 1);
    CHECK(seen.failures.front() == pio::io_error::operation_aborted);
}

TEST_CASE("dial deadline: a TLS dial whose handshake never completes is canceled at the engine's dial timeout and counts one failed attempt", "[integration][dial_deadline][tls]")
{
    tls_retire_drain::mutual_credentials creds;
    ::asio::io_context io;
    silent_tcp_peer peer{io};
    bounded_engine dialer{io, creds.client, k_dialer, 200ms};
    const auto &seen = dialer.transport.seen;

    const auto start = std::chrono::steady_clock::now();
    dialer.reach(k_peer, peer.address());
    REQUIRE(run_until(io, [&] { return dialer.failed_attempts(k_peer) != 0; }));
    const auto elapsed = since(start);
    REQUIRE(peer.heard());
    drain(io);
    peer.accepted.close();
    drain(io);
    CHECK(dialer.failed_attempts(k_peer) == 1);
    dialer.engine.close();
    drain(io);

    INFO("ms to the failed attempt: " << elapsed.count());
    CHECK(elapsed >= 200ms);
    CHECK(elapsed < 200ms + plexus::testing::node_dial_deadline_slack);
    CHECK(seen.dialed.empty());
    CHECK(dialer.transport.cancels == 1);
    REQUIRE(seen.failures.size() == 1);
    CHECK(seen.failures.front() == pio::io_error::operation_aborted);
}

TEST_CASE("dial deadline: a TLS dial that completes before the engine's dial timeout is untouched", "[integration][dial_deadline][tls]")
{
    tls_retire_drain::mutual_credentials creds;
    ::asio::io_context io;
    bounded_engine server{io, creds.server, k_peer, 1s};
    REQUIRE(server.engine.links().listen({"tls", "127.0.0.1:0"}));
    bounded_engine dialer{io, creds.client, k_dialer, 1s};
    const auto &seen = dialer.transport.seen;

    const auto start = std::chrono::steady_clock::now();
    dialer.reach(k_peer, "127.0.0.1:" + std::to_string(server.transport.port()));
    REQUIRE(run_until(io, [&] { return dialer.connected(k_peer) && server.connected(k_dialer); }));
    while(since(start) < 1200ms)
    {
        io.restart();
        io.run_for(10ms);
    }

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
