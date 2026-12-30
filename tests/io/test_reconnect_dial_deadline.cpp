#include "slot_rebuild_fixture.h"

#include "plexus/io/endpoint.h"
#include "plexus/io/io_error.h"
#include "plexus/io/reconnect.h"
#include "plexus/io/dial_token.h"

#include "plexus/detail/compat.h"

#include "support/race_timer.h"

#include <catch2/catch_test_macros.hpp>

#include <chrono>
#include <vector>
#include <cstddef>
#include <cstdint>
#include <optional>

using plexus::io::io_error;
using plexus::testing::race_policy;
using plexus::testing::race_executor;

namespace {

const plexus::io::endpoint k_peer{"tcp", "198.51.100.9:4100"};

// A dial stays unanswered until the test answers it or a cancel aborts it.
struct unanswered_transport
{
    explicit unanswered_transport(race_executor &ex)
            : dials(0)
            , pending(0)
            , executor(ex)
            , newest()
            , canceled()
            , on_failed_cb()
    {
    }

    void dial(const plexus::io::endpoint &, plexus::io::dial_token token = {})
    {
        ++dials;
        ++pending;
        newest = token;
    }

    void cancel_dial(const plexus::io::endpoint &ep, plexus::io::dial_token token = {})
    {
        canceled.push_back(ep);
        if(pending == 0 || token != newest)
            return;
        --pending;
        executor.post([this] { on_failed_cb(io_error::operation_aborted); });
    }

    void fail(io_error e)
    {
        --pending;
        on_failed_cb(e);
    }

    std::int32_t dials;
    std::int32_t pending;
    race_executor &executor;
    plexus::io::dial_token newest;
    std::vector<plexus::io::endpoint> canceled;
    plexus::detail::move_only_function<void(io_error)> on_failed_cb;
};

struct deadline_rig
{
    using driver_type = plexus::io::reconnect<race_policy, unanswered_transport>;

    explicit deadline_rig(std::chrono::nanoseconds dial_timeout = std::chrono::milliseconds(50), std::optional<std::uint32_t> max_attempts = std::nullopt)
            : executor()
            , transport(executor)
            , driver(transport, executor, {std::chrono::milliseconds(10), std::chrono::milliseconds(100), max_attempts, std::nullopt}, k_peer, 1, dial_timeout)
            , dead(0)
    {
        transport.on_failed_cb = [this](io_error e) { driver.notify_dial_failed(e); };
        driver.on_dead([this] { ++dead; });
    }

    void answer_dial()
    {
        --transport.pending;
        driver.mark_dial_settled();
    }

    // Completes the driver's armed wait, if it has one, and runs everything that leads to.
    void expire_wait()
    {
        executor.timer().manufacture_expiry();
        executor.run_posted();
    }

    std::size_t armed_waits()
    {
        return driver.pending().count();
    }

    race_executor executor;
    unanswered_transport transport;
    driver_type driver;
    std::int32_t dead;
};

}

TEST_CASE("reconnect dial deadline cancels an unanswered dial once, counts one failed attempt and schedules one redial", "[io][reconnect_dial_deadline]")
{
    deadline_rig r;
    r.driver.start();
    REQUIRE(r.armed_waits() == 1);
    r.expire_wait();

    CHECK(r.transport.pending == 0);
    CHECK(r.transport.canceled == std::vector{k_peer});
    CHECK(r.transport.dials == 1);
    CHECK(r.driver.attempt_count() == 1);
    CHECK(r.armed_waits() == 1);
    CHECK_FALSE(r.driver.dialing());

    r.expire_wait();
    CHECK(r.transport.canceled.size() == 1);
    CHECK(r.transport.dials == 2);
    CHECK(r.driver.dialing());
}

TEST_CASE("reconnect dial deadline that spends the last allowed attempt reports the peer dead once", "[io][reconnect_dial_deadline]")
{
    deadline_rig r{std::chrono::milliseconds(50), 1};
    r.driver.start();
    r.expire_wait();
    r.expire_wait();

    CHECK(r.dead == 1);
    CHECK(r.transport.dials == 1);
    CHECK(r.transport.canceled.size() == 1);
    CHECK(r.driver.attempt_count() == 1);
}

TEST_CASE("reconnect dial deadline ends with a dial answered in time", "[io][reconnect_dial_deadline]")
{
    deadline_rig r;
    r.driver.start();

    SECTION("before the deadline expires")
    {
        r.answer_dial();
        CHECK(r.armed_waits() == 0);
    }
    SECTION("while its expiry is already queued")
    {
        r.executor.timer().manufacture_expiry();
        r.answer_dial();
        r.executor.run_posted();
        CHECK(r.armed_waits() == 0);
    }
    r.expire_wait();
    CHECK(r.transport.canceled.empty());
    CHECK(r.transport.dials == 1);
}

TEST_CASE("reconnect dial deadline gives way to the backoff of a dial that failed in time", "[io][reconnect_dial_deadline]")
{
    deadline_rig r;
    r.driver.start();
    r.transport.fail(io_error::connection_refused);
    CHECK(r.armed_waits() == 1);
    r.expire_wait();

    CHECK(r.transport.canceled.empty());
    CHECK(r.transport.dials == 2);
}

TEST_CASE("reconnect dial deadline of zero arms no wait", "[io][reconnect_dial_deadline]")
{
    deadline_rig r{std::chrono::nanoseconds::zero()};
    r.driver.start();
    CHECK(r.armed_waits() == 0);
    r.expire_wait();

    CHECK(r.transport.canceled.empty());
    CHECK(r.driver.dialing());
}

TEST_CASE("reconnect dial deadline leaves no dial in flight behind a driver that stops waiting for it", "[io][reconnect_dial_deadline]")
{
    deadline_rig r;
    r.driver.start();

    SECTION("by a forget")
    {
        r.driver.deny_redial();
    }
    SECTION("by its close")
    {
        r.driver.close();
    }
    SECTION("by a session that completed over another channel")
    {
        r.driver.note_connected();
    }
    CHECK(r.transport.canceled == std::vector{k_peer});
    CHECK(r.armed_waits() == 0);

    r.executor.run_posted();
    r.expire_wait();
    CHECK(r.transport.canceled.size() == 1);
    CHECK(r.transport.dials == 1);
    CHECK(r.driver.attempt_count() == 0);
    CHECK(r.dead == 0);
}

TEST_CASE("reconnect dial deadline survives a second start, which leaves the dial in flight alone", "[io][reconnect_dial_deadline]")
{
    deadline_rig r;
    r.driver.start();
    r.driver.start();
    CHECK(r.transport.canceled.empty());
    CHECK(r.transport.dials == 1);
    CHECK(r.armed_waits() == 1);
}

TEST_CASE("reconnect dial deadline issues no dial for a peer forgotten while its old session is torn down", "[io][reconnect_dial_deadline]")
{
    deadline_rig r;
    r.driver.on_redial([&r] { r.driver.deny_redial(); });
    r.driver.start();
    CHECK(r.transport.dials == 0);
    CHECK(r.armed_waits() == 0);
    CHECK_FALSE(r.driver.dialing());
}

TEST_CASE("reconnect dial deadline does not take a canceled dial's failure for the fresh dial's", "[io][reconnect_dial_deadline]")
{
    deadline_rig r;
    r.driver.start();
    r.driver.deny_redial();
    r.driver.start();
    REQUIRE(r.transport.dials == 2);

    SECTION("when it arrives while the fresh dial is in flight")
    {
        r.executor.run_posted();
        CHECK(r.driver.dialing());
        CHECK(r.driver.attempt_count() == 0);
        r.transport.fail(io_error::connection_refused);
        CHECK(r.driver.attempt_count() == 1);
    }
    SECTION("when it arrives behind the fresh dial's answer")
    {
        r.answer_dial();
        r.executor.run_posted();
        CHECK(r.driver.attempt_count() == 0);
        CHECK(r.armed_waits() == 0);
    }
    CHECK(r.transport.canceled.size() == 1);
}

TEST_CASE("reconnect dial deadline ends once a dial is answered, even while its channel waits to be installed", "[io][reconnect_dial_deadline]")
{
    deadline_rig r;
    r.driver.start();
    --r.transport.pending;
    r.driver.note_dial_answered();
    CHECK(r.driver.dialing());
    CHECK(r.armed_waits() == 0);

    r.expire_wait();
    CHECK(r.transport.canceled.empty());
    CHECK(r.driver.attempt_count() == 0);
}
