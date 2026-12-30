#include "slot_rebuild_fixture.h"

#include "plexus/io/endpoint.h"
#include "plexus/io/io_error.h"
#include "plexus/io/reconnect.h"
#include "plexus/io/dial_token.h"
#include "plexus/io/redial_state.h"

#include "plexus/detail/compat.h"

#include "support/race_timer.h"

#include <catch2/catch_test_macros.hpp>

#include <catch2/generators/catch_generators.hpp>

#include <chrono>
#include <vector>
#include <cstddef>
#include <cstdint>
#include <utility>
#include <optional>

using plexus::io::io_error;
using plexus::io::dial_token;
using plexus::io::redial_state;
using plexus::testing::race_policy;
using plexus::testing::race_executor;

using namespace std::chrono_literals;

namespace {

// The contract asks for later; in_place is a transport that breaks it.
enum class abort_report : std::uint8_t
{
    later,
    in_place
};

struct aborting_transport
{
    aborting_transport(race_executor &ex, abort_report how)
            : report(how)
            , executor(ex)
            , dialed()
            , aborted()
            , canceled()
            , on_failed_cb()
    {
    }

    void dial(const plexus::io::endpoint &, dial_token token)
    {
        dialed.push_back(token);
    }

    void cancel_dial(const plexus::io::endpoint &, dial_token token)
    {
        canceled.push_back(token);
        if(report == abort_report::in_place)
            return abort(token);
        executor.post([this, token] { abort(token); });
    }

    void abort(dial_token token)
    {
        aborted.push_back(token);
        on_failed_cb(io_error::operation_aborted, token);
    }

    abort_report report;
    race_executor &executor;
    std::vector<dial_token> dialed;
    std::vector<dial_token> aborted;
    std::vector<dial_token> canceled;
    plexus::detail::move_only_function<void(io_error, dial_token)> on_failed_cb;
};

struct abort_rig
{
    explicit abort_rig(abort_report how = abort_report::later, std::optional<std::uint32_t> max_attempts = std::nullopt, std::chrono::nanoseconds dial_timeout = 50ms)
            : executor()
            , transport(executor, how)
            , driver(transport, executor, {10ms, 100ms, max_attempts, std::nullopt}, {"tcp", "198.51.100.9:4100"}, 1, dial_timeout, 7)
            , dead(0)
    {
        transport.on_failed_cb = [this](io_error e, dial_token token) { driver.notify_dial_failed(e, token); };
        driver.on_dead([this] { ++dead; });
    }

    dial_token start()
    {
        driver.start();
        return transport.dialed.back();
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
    aborting_transport transport;
    plexus::io::reconnect<race_policy, aborting_transport> driver;
    std::int32_t dead;
};

template<typename Report>
void check_ignored(abort_rig &r, Report report)
{
    const redial_state state     = r.driver.state();
    const std::uint32_t attempts = r.driver.attempt_count();
    const std::size_t waits      = r.armed_waits();
    const std::size_t dials      = r.transport.dialed.size();
    const std::size_t cancels    = r.transport.canceled.size();
    const std::int32_t dead      = r.dead;
    report();
    r.executor.run_posted();
    CHECK(r.driver.state() == state);
    CHECK(r.driver.attempt_count() == attempts);
    CHECK(r.armed_waits() == waits);
    CHECK(r.transport.dialed.size() == dials);
    CHECK(r.transport.canceled.size() == cancels);
    CHECK(r.dead == dead);
}

void bring_to(abort_rig &r, redial_state state)
{
    if(state == redial_state::idle)
        return;
    r.driver.start();
    if(state == redial_state::installing)
        r.driver.note_dial_answered();
    else if(state == redial_state::handed_over)
        r.driver.mark_dial_settled();
    else if(state == redial_state::connected)
        r.driver.note_connected();
    else if(state == redial_state::backing_off || state == redial_state::surrendered)
        r.driver.notify_dial_failed(io_error::connection_refused);
    else if(state == redial_state::refused)
        r.driver.notify_dial_failed(io_error::unsupported);
    else if(state == redial_state::denied)
        r.driver.deny_redial();
    else if(state == redial_state::closed)
        r.driver.close();
    r.executor.run_posted();
}

}

TEST_CASE("reconnect transport abort: a dial the transport ends by itself is one failed attempt and is redialed after its backoff", "[io][reconnect_transport_abort]")
{
    const auto dial_timeout = GENERATE(std::chrono::nanoseconds(0ms), std::chrono::nanoseconds(50ms));
    abort_rig r{abort_report::later, std::nullopt, dial_timeout};
    r.transport.abort(r.start());
    CHECK(r.driver.state() == redial_state::backing_off);
    CHECK(r.driver.attempt_count() == 1);
    CHECK(r.armed_waits() == 1);

    r.expire_wait();
    CHECK(r.driver.state() == redial_state::dialing);
    CHECK(r.driver.attempt_count() == 1);
    CHECK(r.transport.dialed.size() == 2);
    CHECK(r.transport.canceled.empty());
}

TEST_CASE("reconnect transport abort: a dial that its deadline ends is one failed attempt, however the transport reports the abort", "[io][reconnect_transport_abort]")
{
    abort_rig r{GENERATE(abort_report::later, abort_report::in_place)};
    const dial_token first = r.start();
    r.expire_wait();
    CHECK(r.transport.canceled == std::vector{first});
    CHECK(r.transport.aborted == std::vector{first});
    CHECK(r.driver.attempt_count() == 1);
    CHECK(r.driver.state() == redial_state::backing_off);
    CHECK(r.armed_waits() == 1);

    r.expire_wait();
    CHECK(r.transport.dialed.size() == 2);
    CHECK(r.driver.attempt_count() == 1);
}

TEST_CASE("reconnect transport abort: a deadline that spends the last attempt cancels the expired dial, not one its dead report started", "[io][reconnect_transport_abort]")
{
    abort_rig r{GENERATE(abort_report::later, abort_report::in_place), 1};
    r.driver.on_dead(
            [&r]
            {
                ++r.dead;
                r.driver.start();
            });
    const dial_token first = r.start();
    r.expire_wait();
    CHECK(r.dead == 1);
    CHECK(r.transport.dialed.size() == 2);
    CHECK(r.transport.canceled == std::vector{first});
    CHECK(r.driver.state() == redial_state::dialing);
    CHECK(r.driver.attempt_count() == 0);
}

TEST_CASE("reconnect transport abort: the abort of a dial the driver canceled changes neither the count nor the state", "[io][reconnect_transport_abort]")
{
    abort_rig r{GENERATE(abort_report::later, abort_report::in_place)};
    const dial_token first = r.start();
    redial_state end       = redial_state::denied;

    SECTION("because the peer was denied")
    {
        r.driver.deny_redial();
    }
    SECTION("because the driver closed")
    {
        r.driver.close();
        end = redial_state::closed;
    }
    SECTION("because a session completed over another channel")
    {
        r.driver.note_connected();
        end = redial_state::connected;
    }
    r.expire_wait();
    CHECK(r.transport.aborted == std::vector{first});
    CHECK(r.driver.state() == end);
    CHECK(r.driver.attempt_count() == 0);
    CHECK(r.armed_waits() == 0);
    CHECK(r.transport.dialed.size() == 1);
    CHECK(r.dead == 0);
}

TEST_CASE("reconnect transport abort: an abort of an earlier attempt leaves the dial in flight alone", "[io][reconnect_transport_abort]")
{
    abort_rig r;
    const dial_token first = r.start();

    SECTION("when the attempt had failed")
    {
        r.driver.notify_dial_failed(io_error::connection_refused, first);
        r.expire_wait();
        REQUIRE(r.driver.state() == redial_state::dialing);
        check_ignored(r, [&] { r.transport.abort(first); });
    }
    SECTION("when the driver canceled it and was started again before the abort arrived")
    {
        r.driver.deny_redial();
        r.driver.start();
        check_ignored(r, [&] { r.executor.run_posted(); });
        CHECK(r.transport.aborted == std::vector{first});
    }
    const std::uint32_t attempts = r.driver.attempt_count();
    r.transport.abort(r.transport.dialed.back());
    CHECK(r.driver.attempt_count() == attempts + 1);
    CHECK(r.driver.state() == redial_state::backing_off);
}

TEST_CASE("reconnect transport abort: a dial that was answered is not failed by an abort reported for it afterwards", "[io][reconnect_transport_abort]")
{
    abort_rig r;
    const dial_token first = r.start();
    r.driver.note_dial_answered();
    REQUIRE(r.driver.state() == redial_state::installing);
    check_ignored(r, [&] { r.transport.abort(first); });

    r.driver.mark_dial_settled();
    REQUIRE(r.driver.state() == redial_state::handed_over);
    check_ignored(r, [&] { r.transport.abort(first); });
}

TEST_CASE("reconnect transport abort: an abort reported without a token counts in no state", "[io][reconnect_transport_abort]")
{
    const redial_state state = GENERATE(redial_state::idle, redial_state::dialing, redial_state::installing, redial_state::handed_over, redial_state::connected,
                                        redial_state::backing_off, redial_state::surrendered, redial_state::refused, redial_state::denied, redial_state::closed);
    abort_rig r{abort_report::later, state == redial_state::surrendered ? std::optional<std::uint32_t>{1} : std::nullopt};
    bring_to(r, state);
    REQUIRE(r.driver.state() == state);
    check_ignored(r, [&] { r.driver.notify_dial_failed(io_error::operation_aborted); });
}
