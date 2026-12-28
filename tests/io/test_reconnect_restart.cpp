#include "slot_rebuild_fixture.h"

#include "plexus/io/endpoint.h"
#include "plexus/io/io_error.h"
#include "plexus/io/reconnect.h"
#include "plexus/io/redial_state.h"
#include "plexus/io/reconnect_options.h"

#include "plexus/testing/test_clock.h"

#include "support/race_timer.h"

#include <catch2/catch_test_macros.hpp>

#include <chrono>
#include <cstdint>
#include <optional>

using plexus::io::io_error;
using plexus::io::redial_state;
using plexus::testing::test_clock;
using plexus::testing::race_policy;
using plexus::testing::race_executor;

using namespace std::chrono_literals;

namespace {

struct counting_transport
{
    void dial(const plexus::io::endpoint &)
    {
        ++dials;
    }

    void cancel_dial(const plexus::io::endpoint &)
    {
        ++cancels;
    }

    std::int32_t dials;
    std::int32_t cancels;
};

// One redial driver over the race harness, whose timer expires only when a case says so.
struct restart_rig
{
    using driver_type = plexus::io::reconnect<race_policy, counting_transport, test_clock>;

    explicit restart_rig(std::optional<std::uint32_t> max_attempts = std::nullopt, std::optional<std::chrono::milliseconds> max_elapsed = std::nullopt)
            : executor()
            , transport{0, 0}
            , driver(transport, executor, {10ms, 100ms, max_attempts, max_elapsed}, {"tcp", "198.51.100.9:4100"}, 1)
            , redials(0)
            , dead(0)
    {
        test_clock::reset();
        driver.on_redial([this] { ++redials; });
        driver.on_dead([this] { ++dead; });
    }

    void expire_wait()
    {
        executor.timer().manufacture_expiry();
        executor.run_posted();
    }

    race_executor executor;
    counting_transport transport;
    driver_type driver;
    std::int32_t redials;
    std::int32_t dead;
};

void require_silent(restart_rig &r, redial_state end)
{
    CHECK(r.dead == 1);
    CHECK(r.driver.state() == end);
    r.expire_wait();

    CHECK(r.driver.pending().count() == 0);
    CHECK(r.driver.state() == end);
    CHECK(r.transport.dials == 0);
    CHECK(r.transport.cancels == 0);
    CHECK(r.redials == 0);
    CHECK(r.dead == 1);
}

}

TEST_CASE("reconnect restart: a permanent failure during a backoff leaves nothing to dial when the wait expires", "[io][reconnect_restart]")
{
    restart_rig r;
    r.driver.on_channel_dropped();
    REQUIRE(r.driver.pending().count() == 1);

    SECTION("while the wait runs")
    {
        r.driver.notify_dial_failed(io_error::unsupported);
        CHECK(r.driver.pending().count() == 0);
    }
    SECTION("while its expiry is already queued")
    {
        r.executor.timer().manufacture_expiry();
        r.driver.notify_dial_failed(io_error::unsupported);
    }
    require_silent(r, redial_state::refused);
}

TEST_CASE("reconnect restart: a failure that spends the attempt bound during a backoff leaves nothing to dial when the wait expires", "[io][reconnect_restart]")
{
    restart_rig r{2};
    r.driver.on_channel_dropped();
    REQUIRE(r.driver.pending().count() == 1);
    r.driver.notify_dial_failed(io_error::connection_refused);

    CHECK(r.driver.pending().count() == 0);
    require_silent(r, redial_state::surrendered);
}
