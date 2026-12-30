#include "slot_rebuild_fixture.h"

#include "plexus/io/endpoint.h"
#include "plexus/io/io_error.h"
#include "plexus/io/reconnect.h"
#include "plexus/io/dial_token.h"
#include "plexus/io/redial_state.h"
#include "plexus/io/reconnect_options.h"

#include "plexus/testing/test_clock.h"

#include "support/race_timer.h"

#include <catch2/catch_test_macros.hpp>

#include <catch2/generators/catch_generators.hpp>

#include <chrono>
#include <cstddef>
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
    void dial(const plexus::io::endpoint &, plexus::io::dial_token = {})
    {
        ++dials;
    }

    void cancel_dial(const plexus::io::endpoint &, plexus::io::dial_token = {})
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

    void fail_dial()
    {
        REQUIRE(driver.dialing());
        driver.notify_dial_failed(io_error::connection_refused);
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

TEST_CASE("reconnect restart: a start after a surrender opens an outage with every attempt of its own", "[io][reconnect_restart]")
{
    restart_rig r{2};
    r.driver.start();
    r.fail_dial();
    r.expire_wait();
    r.fail_dial();
    REQUIRE(r.dead == 1);

    r.driver.start();
    CHECK(r.driver.attempt_count() == 0);
    CHECK_FALSE(r.driver.is_surrendered());
    r.fail_dial();
    CHECK(r.driver.attempt_count() == 1);
    CHECK(r.driver.state() == redial_state::backing_off);
    CHECK(r.driver.pending().count() == 1);
    CHECK(r.dead == 1);

    r.expire_wait();
    CHECK(r.transport.dials == 4);
    r.fail_dial();
    CHECK(r.dead == 2);
    CHECK(r.driver.state() == redial_state::surrendered);
    CHECK(r.driver.pending().count() == 0);
}

TEST_CASE("reconnect restart: the elapsed bound measures from the restart, not from the outage before it", "[io][reconnect_restart]")
{
    restart_rig r{std::nullopt, 1000ms};
    r.driver.start();
    test_clock::advance(1000ms);
    r.fail_dial();
    REQUIRE(r.dead == 1);

    test_clock::advance(1h);
    r.driver.start();
    test_clock::advance(999ms);
    r.fail_dial();
    CHECK(r.driver.attempt_count() == 1);
    CHECK(r.dead == 1);

    r.expire_wait();
    test_clock::advance(1ms);
    r.fail_dial();
    CHECK(r.dead == 2);
}

TEST_CASE("reconnect restart: a start during a backoff dials once at once and stays in the same outage", "[io][reconnect_restart]")
{
    restart_rig r{std::nullopt, 1000ms};
    r.driver.start();
    test_clock::advance(600ms);
    r.fail_dial();
    REQUIRE(r.driver.state() == redial_state::backing_off);

    r.driver.start();
    CHECK(r.transport.dials == 2);
    CHECK(r.driver.attempt_count() == 1);
    CHECK(r.driver.pending().count() == 0);
    r.expire_wait();
    CHECK(r.transport.dials == 2);

    test_clock::advance(400ms);
    r.fail_dial();
    CHECK(r.driver.attempt_count() == 2);
    CHECK(r.dead == 1);
}

TEST_CASE("reconnect restart: a start after a denial opens a fresh outage", "[io][reconnect_restart]")
{
    restart_rig r{2};
    r.driver.start();
    r.fail_dial();
    r.driver.deny_redial();
    r.driver.start();

    CHECK(r.transport.dials == 2);
    CHECK(r.driver.attempt_count() == 0);
    r.fail_dial();
    CHECK(r.driver.state() == redial_state::backing_off);
    CHECK(r.dead == 0);
}

TEST_CASE("reconnect restart: a start does nothing while a dial is in flight or after the close", "[io][reconnect_restart]")
{
    restart_rig r;
    r.driver.start();
    r.fail_dial();
    r.expire_wait();
    REQUIRE(r.transport.dials == 2);

    SECTION("while the dial is unanswered")
    {
        r.driver.start();
        CHECK(r.driver.state() == redial_state::dialing);
    }
    SECTION("while the answered dial waits to be installed")
    {
        r.driver.note_dial_answered();
        r.driver.start();
        CHECK(r.driver.state() == redial_state::installing);
    }
    SECTION("after the close")
    {
        r.driver.close();
        r.driver.start();
        CHECK(r.driver.state() == redial_state::closed);
    }
    CHECK(r.transport.dials == 2);
    CHECK(r.redials == 2);
    CHECK(r.driver.attempt_count() == 1);
}

TEST_CASE("reconnect restart: a surrender is lifted without a dial", "[io][reconnect_restart]")
{
    restart_rig r{1};
    r.driver.start();
    const io_error e = GENERATE(io_error::connection_refused, io_error::unsupported);
    r.driver.notify_dial_failed(e);
    REQUIRE(r.driver.is_surrendered());

    r.driver.lift_surrender();
    r.expire_wait();
    CHECK(r.driver.state() == redial_state::idle);
    CHECK_FALSE(r.driver.is_surrendered());
    CHECK(r.transport.dials == 1);
    CHECK(r.dead == 1);
}

TEST_CASE("reconnect restart: a driver that has not given up has no surrender to lift", "[io][reconnect_restart]")
{
    restart_rig r;
    r.driver.start();

    SECTION("dialing")
    {
    }
    SECTION("installing")
    {
        r.driver.note_dial_answered();
    }
    SECTION("handed over")
    {
        r.driver.mark_dial_settled();
    }
    SECTION("connected")
    {
        r.driver.note_connected();
    }
    SECTION("backing off")
    {
        r.fail_dial();
    }
    SECTION("denied")
    {
        r.driver.deny_redial();
    }
    SECTION("closed")
    {
        r.driver.close();
    }
    const redial_state before = r.driver.state();
    const std::size_t waits   = r.driver.pending().count();
    r.driver.lift_surrender();
    CHECK(r.driver.state() == before);
    CHECK(r.driver.pending().count() == waits);
}
