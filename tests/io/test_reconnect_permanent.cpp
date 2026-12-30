#include "slot_rebuild_fixture.h"

#include "plexus/io/endpoint.h"
#include "plexus/io/io_error.h"
#include "plexus/io/reconnect.h"
#include "plexus/io/dial_token.h"

#include "support/race_timer.h"

#include <catch2/catch_test_macros.hpp>

#include <chrono>
#include <cstdint>
#include <optional>

using plexus::io::io_error;
using plexus::testing::race_policy;
using plexus::testing::race_executor;

namespace {

struct dial_counting_transport
{
    void dial(const plexus::io::endpoint &, plexus::io::dial_token = {})
    {
        ++dials;
    }

    void cancel_dial(const plexus::io::endpoint &, plexus::io::dial_token = {})
    {
    }

    std::int32_t dials;
};

// One redial driver over the race harness. A backoff it armed is completed by hand, so a driver that armed none
// issues no further dial however long the test waits.
struct failure_rig
{
    using driver_type = plexus::io::reconnect<race_policy, dial_counting_transport>;

    failure_rig()
            : executor()
            , transport{0}
            , driver(transport, executor, {std::chrono::milliseconds(10), std::chrono::milliseconds(100), std::nullopt, std::nullopt}, {"tcp", "198.51.100.9:4100"}, 1)
            , redials(0)
            , dead(0)
    {
        driver.on_redial([this] { ++redials; });
        driver.on_dead([this] { ++dead; });
    }

    void fail_first_dial(io_error e)
    {
        driver.start();
        driver.notify_dial_failed(e);
        executor.timer().manufacture_expiry();
        executor.run_posted();
    }

    race_executor executor;
    dial_counting_transport transport;
    driver_type driver;
    std::int32_t redials;
    std::int32_t dead;
};

}

TEST_CASE("reconnect a permanent dial error of unsupported reports the slot dead once and redials nothing", "[io][reconnect_permanent]")
{
    failure_rig r;
    r.fail_first_dial(io_error::unsupported);

    CHECK(r.dead == 1);
    CHECK(r.transport.dials == 1);
    CHECK(r.redials == 1);
    CHECK(r.driver.is_surrendered());
    CHECK_FALSE(r.driver.dialing());
}

TEST_CASE("reconnect a permanent dial error of invalid_endpoint reports the slot dead once and redials nothing", "[io][reconnect_permanent]")
{
    failure_rig r;
    r.fail_first_dial(io_error::invalid_endpoint);

    CHECK(r.dead == 1);
    CHECK(r.transport.dials == 1);
    CHECK(r.redials == 1);
    CHECK(r.driver.is_surrendered());
    CHECK_FALSE(r.driver.dialing());
}

TEST_CASE("reconnect a permanent dial error verdict leaves a refused dial to redial after its backoff", "[io][reconnect_permanent]")
{
    failure_rig r;
    r.fail_first_dial(io_error::connection_refused);

    CHECK(r.dead == 0);
    CHECK(r.transport.dials == 2);
    CHECK(r.redials == 2);
    CHECK(r.driver.attempt_count() == 1);
    CHECK_FALSE(r.driver.is_surrendered());
    CHECK(r.driver.dialing());
}

TEST_CASE("reconnect a permanent dial error after a forget reports no dead slot", "[io][reconnect_permanent]")
{
    failure_rig r;
    r.driver.start();
    r.driver.deny_redial();
    r.driver.notify_dial_failed(io_error::unsupported);

    CHECK(r.dead == 0);
    CHECK(r.transport.dials == 1);
    CHECK_FALSE(r.driver.is_surrendered());
}
