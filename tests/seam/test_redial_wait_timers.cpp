#include "timer_loops.h"

#include "plexus/io/endpoint.h"
#include "plexus/io/reconnect.h"
#include "plexus/io/dial_token.h"

#include <catch2/catch_test_macros.hpp>

#include <chrono>
#include <thread>
#include <cstdint>
#include <optional>
#include <system_error>

using plexus::testing::timer_loop;
using plexus::testing::inproc_policy;
using plexus::testing::freertos_policy;
#if defined(PLEXUS_HAVE_ASIO)
using plexus::testing::asio_policy;
#endif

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

// The backoff lasts at most 5 ms. The in-process and FreeRTOS loops fire due timers in the order they were built,
// the asio loop in the order they expire, so the first timer is built before the driver and armed before its wait.
template<typename Policy>
struct redial_rig
{
    using timer_type  = typename Policy::timer_type;
    using driver_type = plexus::io::reconnect<Policy, counting_transport>;

    explicit redial_rig(std::chrono::nanoseconds dial_timeout = 0ns)
            : loop()
            , transport{0, 0}
            , first(loop.executor)
            , driver(transport, loop.executor, {5ms, 5ms, std::nullopt, std::nullopt}, {"tcp", "198.51.100.9:4100"}, 1, dial_timeout)
            , probe(loop.executor)
            , redials(0)
    {
        driver.on_redial([this] { ++redials; });
    }

    // Sleeps on the real clock, so every wait the driver armed before is due when the loop runs.
    void pass()
    {
        std::this_thread::sleep_for(20ms);
        loop.run();
    }

    // Runs overtake once the wait that arm starts is due, but before its completion runs. The result is whether the
    // success of a bare timer outlived a cancel made at that same moment.
    template<typename Arm, typename Overtake>
    bool overtake_due_wait(Arm arm, Overtake overtake)
    {
        std::error_code probed = std::make_error_code(std::errc::operation_canceled);
        first.expires_after(0ms);
        first.async_wait(
                [&](std::error_code)
                {
                    probe.cancel();
                    overtake();
                });
        arm();
        probe.expires_after(0ms);
        probe.async_wait([&](std::error_code ec) { probed = ec; });
        pass();
        return !probed;
    }

    timer_loop<Policy> loop;
    counting_transport transport;
    timer_type first;
    driver_type driver;
    timer_type probe;
    std::int32_t redials;
};

}

#define REDIAL_WAIT_TEST_CASE(title) EVERY_TIMER_TEST_CASE(title, "[seam][redial_wait]")

REDIAL_WAIT_TEST_CASE("redial wait: a reconnect that completes while a due backoff is outstanding is not torn down")
{
    redial_rig<TestType> rig;
    const auto drop    = [&] { rig.driver.on_channel_dropped(); };
    const auto connect = [&]
    {
        CHECK(rig.driver.pending().count() == 1);
        rig.driver.note_connected();
    };
    CHECK(rig.overtake_due_wait(drop, connect) == timer_loop<TestType>::queues_due_waits);
    rig.pass();

    CHECK(rig.redials == 0);
    CHECK(rig.transport.dials == 0);
    CHECK(rig.driver.attempt_count() == 0);
    CHECK(rig.driver.pending().count() == 0);
}

REDIAL_WAIT_TEST_CASE("redial wait: a start during an armed backoff issues the only dial")
{
    redial_rig<TestType> rig;
    const auto drop  = [&] { rig.driver.on_channel_dropped(); };
    const auto start = [&]
    {
        CHECK(rig.transport.dials == 0);
        rig.driver.start();
    };

    SECTION("before the backoff is due")
    {
        drop();
        start();
    }
    SECTION("once the backoff is due")
    {
        CHECK(rig.overtake_due_wait(drop, start) == timer_loop<TestType>::queues_due_waits);
    }
    rig.pass();

    CHECK(rig.redials == 1);
    CHECK(rig.transport.dials == 1);
    CHECK(rig.driver.dialing());
    CHECK(rig.driver.pending().count() == 0);
}

REDIAL_WAIT_TEST_CASE("redial wait: a forget during an armed backoff leaves nothing to dial")
{
    redial_rig<TestType> rig;
    const auto drop   = [&] { rig.driver.on_channel_dropped(); };
    const auto forget = [&]
    {
        CHECK(rig.transport.dials == 0);
        rig.driver.deny_redial();
    };

    SECTION("before the backoff is due")
    {
        drop();
        forget();
    }
    SECTION("once the backoff is due")
    {
        CHECK(rig.overtake_due_wait(drop, forget) == timer_loop<TestType>::queues_due_waits);
    }
    rig.pass();

    CHECK(rig.redials == 0);
    CHECK(rig.transport.dials == 0);
    CHECK(rig.driver.pending().count() == 0);
}

REDIAL_WAIT_TEST_CASE("redial wait: a forget during a dial in flight cancels it once and dials no more")
{
    redial_rig<TestType> rig(5ms);
    const auto dial   = [&] { rig.driver.start(); };
    const auto forget = [&]
    {
        CHECK(rig.driver.dialing());
        rig.driver.deny_redial();
    };

    SECTION("before the dial deadline")
    {
        dial();
        forget();
    }
    SECTION("once the dial deadline is due")
    {
        CHECK(rig.overtake_due_wait(dial, forget) == timer_loop<TestType>::queues_due_waits);
    }
    rig.pass();

    CHECK(rig.transport.dials == 1);
    CHECK(rig.transport.cancels == 1);
    CHECK_FALSE(rig.driver.dialing());
    CHECK(rig.driver.attempt_count() == 0);
    CHECK(rig.driver.pending().count() == 0);
}
