#include "slot_rebuild_fixture.h"

#include "plexus/io/endpoint.h"
#include "plexus/io/io_error.h"
#include "plexus/io/reconnect.h"
#include "plexus/io/dial_token.h"

#include "plexus/node_id.h"

#include "support/race_timer.h"

#include <catch2/catch_test_macros.hpp>

#include <chrono>
#include <memory>
#include <vector>
#include <cstddef>
#include <cstdint>
#include <optional>

using plexus::io::dial_token;
using plexus::io::io_error;
using plexus::testing::race_policy;
using plexus::testing::race_executor;
using plexus::testing::slot_rebuild_fixture;

namespace {

constexpr std::uint32_t k_slot = 7;

struct token_transport
{
    void dial(const plexus::io::endpoint &, dial_token token)
    {
        dialed.push_back(token);
    }

    void cancel_dial(const plexus::io::endpoint &, dial_token token)
    {
        canceled.push_back(token);
    }

    std::vector<dial_token> dialed;
    std::vector<dial_token> canceled;
};

struct token_rig
{
    token_rig()
            : executor()
            , transport()
            , driver(transport, executor, {std::chrono::milliseconds(10), std::chrono::milliseconds(100), std::nullopt, std::nullopt}, {"tcp", "198.51.100.9:4100"}, 1,
                     std::chrono::milliseconds(50), k_slot)
    {
    }

    void expire_wait()
    {
        executor.timer().manufacture_expiry();
        executor.run_posted();
    }

    race_executor executor;
    token_transport transport;
    plexus::io::reconnect<race_policy, token_transport> driver;
};

}

TEST_CASE("dial token: every dial of a driver carries its slot and an attempt it never used before", "[io][dial_token]")
{
    token_rig r;
    r.driver.start();
    CHECK(r.driver.token() == dial_token{k_slot, 1});

    r.driver.notify_dial_failed(io_error::connection_refused);
    r.expire_wait();
    r.driver.deny_redial();
    r.driver.start();
    CHECK(r.transport.dialed == std::vector{dial_token{k_slot, 1}, dial_token{k_slot, 2}, dial_token{k_slot, 3}});
    CHECK(r.driver.token() == dial_token{k_slot, 3});
}

TEST_CASE("dial token: the deadline of a dial cancels it by its own token", "[io][dial_token]")
{
    token_rig r;
    r.driver.start();
    r.expire_wait();
    CHECK(r.transport.canceled == std::vector{dial_token{k_slot, 1}});

    r.expire_wait();
    r.expire_wait();
    CHECK(r.transport.dialed.size() == 2);
    CHECK(r.transport.canceled == r.transport.dialed);
}

TEST_CASE("dial token: a driver that stops waiting for its dial cancels it by its own token", "[io][dial_token]")
{
    token_rig r;
    r.driver.start();
    r.driver.notify_dial_failed(io_error::connection_refused);
    r.expire_wait();
    r.driver.deny_redial();
    CHECK(r.transport.canceled == std::vector{dial_token{k_slot, 2}});
}

TEST_CASE("dial token: no two slots of one table share a token", "[io][dial_token]")
{
    slot_rebuild_fixture fx;
    const auto accepted = fx.registry.accept_session(std::make_unique<plexus::testing::slot_channel>(fx.executor, fx.probes.emplace_back()));
    const plexus::node_id other{std::byte{0x53}};
    fx.registry.ensure_slot(other, {"tcp", "198.51.100.8:4100"}, "other-node");
    fx.registry.driver_for(fx.peer).start();
    fx.registry.driver_for(other).start();

    const auto first = fx.registry.driver_for(fx.peer).token();
    const auto last  = fx.registry.driver_for(other).token();
    const auto held  = fx.registry.driver_for(accepted).token();
    CHECK(fx.transport.dials == 2);
    CHECK(first != last);
    CHECK(held.index != first.index);
    CHECK(held.index != last.index);
    CHECK(first.index != 0);
}
