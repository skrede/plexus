#include "timer_loops.h"

#include "plexus/io/detail/timed_wait.h"
#include "plexus/io/detail/pending_ops.h"

#include <catch2/catch_test_macros.hpp>

#include <chrono>
#include <thread>
#include <cstdint>
#include <system_error>

using plexus::testing::timer_loop;
using plexus::testing::inproc_policy;
using plexus::testing::freertos_policy;
#if defined(PLEXUS_HAVE_ASIO)
using plexus::testing::asio_policy;
#endif

using plexus::io::detail::timed_wait;
using plexus::io::detail::pending_ops;

using namespace std::chrono_literals;

namespace {

template<typename Policy>
struct wait_rig
{
    wait_rig()
            : loop()
            , waits()
            , wait(loop.executor, waits)
    {
    }

    // Sleeps on the real clock, so every wait of at most half this long is due when the loop runs.
    void pass(std::chrono::milliseconds span)
    {
        std::this_thread::sleep_for(span);
        loop.run();
    }

    timer_loop<Policy> loop;
    pending_ops waits;
    timed_wait<typename Policy::timer_type> wait;
};

#if defined(PLEXUS_HAVE_ASIO)
// Runs interfere between the moment the loop has queued the completion of the 5 ms wait that arm starts and the moment it
// runs. The loop queues completions in expiry order, and the 1 ms timer is armed before the wait, so interfere runs first
// on a stalled host too. The result is whether the success of a bare 5 ms timer outlived a cancel made at that same moment.
template<typename Arm, typename Interfere>
bool queued_success_survives(wait_rig<asio_policy> &rig, Arm arm, Interfere interfere)
{
    plexus::asio::asio_timer first(rig.loop.executor);
    plexus::asio::asio_timer probe(rig.loop.executor);
    std::error_code probed = std::make_error_code(std::errc::operation_canceled);
    first.expires_after(1ms);
    first.async_wait(
            [&](std::error_code)
            {
                probe.cancel();
                interfere();
            });
    arm();
    probe.expires_after(5ms);
    probe.async_wait([&](std::error_code ec) { probed = ec; });
    rig.pass(20ms);
    return !probed;
}
#endif

}

#define TIMED_WAIT_TEST_CASE(title) EVERY_TIMER_TEST_CASE(title, "[seam][timed_wait]")

TIMED_WAIT_TEST_CASE("timed_wait: a superseded wait never runs its handler")
{
    wait_rig<TestType> rig;
    std::int32_t superseded = 0;
    std::int32_t current    = 0;
    rig.wait.arm(1ms, [&] { ++superseded; });
    rig.wait.arm(2ms, [&] { ++current; });
    rig.pass(20ms);
    rig.pass(20ms);

    CHECK(superseded == 0);
    CHECK(current == 1);
    CHECK(rig.waits.count() == 0);
}

TIMED_WAIT_TEST_CASE("timed_wait: a canceled wait never runs its handler")
{
    wait_rig<TestType> rig;
    std::int32_t ran = 0;
    rig.wait.arm(1ms, [&] { ++ran; });
    REQUIRE(rig.waits.count() == 1);
    rig.wait.cancel();
    rig.pass(20ms);

    CHECK(ran == 0);
    CHECK_FALSE(rig.wait.armed());
    CHECK(rig.waits.count() == 0);
}

TIMED_WAIT_TEST_CASE("timed_wait: a wait superseded after it came due never runs its handler")
{
    wait_rig<TestType> rig;
    std::int32_t superseded = 0;
    std::int32_t current    = 0;
    rig.wait.arm(1ms, [&] { ++superseded; });
    std::this_thread::sleep_for(20ms);
    rig.wait.arm(1ms, [&] { ++current; });
    rig.pass(20ms);

    CHECK(superseded == 0);
    CHECK(current == 1);
}

TIMED_WAIT_TEST_CASE("timed_wait: a handler that arms again leaves exactly one armed wait")
{
    wait_rig<TestType> rig;
    std::int32_t again = 0;
    bool armed_inside  = true;
    rig.wait.arm(1ms,
                 [&]
                 {
                     armed_inside = rig.wait.armed();
                     rig.wait.arm(10s, [&] { ++again; });
                 });
    REQUIRE(rig.wait.armed());
    rig.pass(20ms);

    CHECK_FALSE(armed_inside);
    CHECK(rig.wait.armed());
    CHECK(rig.waits.count() == 1);
    CHECK(again == 0);

    rig.wait.arm(1ms, [&] { again += 10; });
    rig.pass(20ms);

    CHECK(again == 10);
    CHECK_FALSE(rig.wait.armed());
    CHECK(rig.waits.count() == 0);
}

TIMED_WAIT_TEST_CASE("timed_wait: remaining falls as time passes and is zero after a cancel")
{
    wait_rig<TestType> rig;
    CHECK(rig.wait.remaining() == 0ns);

    rig.wait.arm(10s, [] {});
    const auto at_first = rig.wait.remaining();
    std::this_thread::sleep_for(5ms);
    const auto later = rig.wait.remaining();
    CHECK(at_first <= 10s);
    CHECK(later <= at_first - 5ms);
    CHECK(later > 0ns);

    rig.wait.cancel();
    CHECK(rig.wait.remaining() == 0ns);

    rig.wait.arm(1ms, [] {});
    std::this_thread::sleep_for(20ms);
    CHECK(rig.wait.armed());
    CHECK(rig.wait.remaining() == 0ns);
}

TIMED_WAIT_TEST_CASE("timed_wait: a closing owner settles only once its last wait has completed")
{
    wait_rig<TestType> rig;
    std::int32_t settled = 0;
    rig.waits.on_settled([&] { ++settled; });
    rig.wait.arm(10s, [] {});
    rig.waits.close();
    rig.wait.arm(10s, [] {});
    rig.loop.run();
    CHECK(settled == 0);
    CHECK(rig.waits.count() == 1);

    rig.wait.cancel();
    rig.loop.run();
    CHECK(settled == 1);
}

#if defined(PLEXUS_HAVE_ASIO)
TEST_CASE("timed_wait: an asio wait already queued with success does nothing once superseded", "[seam][timed_wait]")
{
    wait_rig<asio_policy> rig;
    std::int32_t superseded = 0;
    std::int32_t current    = 0;
    const auto arm          = [&] { rig.wait.arm(5ms, [&] { ++superseded; }); };
    const auto supersede    = [&] { rig.wait.arm(1ms, [&] { ++current; }); };
    REQUIRE(queued_success_survives(rig, arm, supersede));
    CHECK(superseded == 0);

    rig.pass(20ms);
    CHECK(superseded == 0);
    CHECK(current == 1);
    CHECK(rig.waits.count() == 0);
}

TEST_CASE("timed_wait: an asio wait already queued with success does nothing once canceled", "[seam][timed_wait]")
{
    wait_rig<asio_policy> rig;
    std::int32_t ran  = 0;
    const auto arm    = [&] { rig.wait.arm(5ms, [&] { ++ran; }); };
    const auto cancel = [&] { rig.wait.cancel(); };
    REQUIRE(queued_success_survives(rig, arm, cancel));

    CHECK(ran == 0);
    CHECK_FALSE(rig.wait.armed());
    CHECK(rig.waits.count() == 0);
}

TEST_CASE("timed_wait: the longest wait there is keeps a deadline in the future", "[seam][timed_wait]")
{
    wait_rig<asio_policy> rig;
    rig.wait.arm(std::chrono::nanoseconds::max(), [] {});

    CHECK(rig.wait.armed());
    CHECK(rig.wait.remaining() > 24h);
}
#endif
