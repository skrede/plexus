#include "slot_rebuild_fixture.h"

#include "plexus/io/endpoint.h"
#include "plexus/io/reconnect.h"
#include "plexus/io/dial_token.h"

#include "support/race_timer.h"

#include <catch2/catch_test_macros.hpp>

#include <chrono>
#include <cstdint>
#include <optional>

using plexus::testing::race_policy;
using plexus::testing::race_executor;

namespace {

struct counting_transport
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

// One redial driver over the race harness, whose manufactured expiry is a backoff completion already queued with
// success. on_redial stands in for the slot's teardown of the session a redial replaces.
struct backoff_rig
{
    using driver_type = plexus::io::reconnect<race_policy, counting_transport>;

    explicit backoff_rig(std::optional<std::uint32_t> max_attempts = std::nullopt)
            : executor()
            , transport{0}
            , driver(transport, executor, {std::chrono::milliseconds(10), std::chrono::milliseconds(100), max_attempts, std::nullopt}, {"tcp", "198.51.100.9:4100"}, 1)
            , redials(0)
            , dead(0)
    {
        driver.on_redial([this] { ++redials; });
        driver.on_dead([this] { ++dead; });
    }

    void queue_backoff()
    {
        executor.timer().manufacture_expiry();
    }

    void run()
    {
        executor.run_posted();
    }

    race_executor executor;
    counting_transport transport;
    driver_type driver;
    std::int32_t redials;
    std::int32_t dead;
};

}

TEST_CASE("reconnect_wait a backoff queued before the overtaking dial connected leaves the session up", "[io][reconnect_wait]")
{
    backoff_rig r;
    r.driver.on_channel_dropped();
    r.driver.start();
    REQUIRE(r.transport.dials == 1);
    r.queue_backoff();
    r.driver.note_connected();
    r.run();

    CHECK(r.transport.dials == 1);
    CHECK(r.redials == 1);
}

TEST_CASE("reconnect_wait a backoff queued before a forget and a fresh start leaves one dial in flight", "[io][reconnect_wait]")
{
    backoff_rig r;
    r.driver.start();
    r.driver.notify_dial_failed(plexus::io::io_error::connection_refused);
    r.queue_backoff();
    r.driver.deny_redial();
    r.driver.start();
    REQUIRE(r.transport.dials == 2);
    r.run();

    CHECK(r.transport.dials == 2);
    CHECK(r.redials == 2);
    CHECK(r.driver.dialing());
}

TEST_CASE("reconnect_wait a backoff queued before a re-armed backoff leaves the redial to the later wait", "[io][reconnect_wait]")
{
    backoff_rig r;
    r.driver.on_channel_dropped();
    r.queue_backoff();
    r.driver.start();
    r.driver.notify_dial_failed(plexus::io::io_error::connection_refused);
    r.run();

    CHECK(r.transport.dials == 1);

    r.queue_backoff();
    r.run();

    CHECK(r.transport.dials == 2);
    CHECK(r.driver.dialing());
}

TEST_CASE("reconnect_wait a current backoff redials", "[io][reconnect_wait]")
{
    backoff_rig r;
    r.driver.on_channel_dropped();
    r.queue_backoff();
    r.run();

    CHECK(r.transport.dials == 1);
    CHECK(r.redials == 1);
    CHECK(r.driver.attempt_count() == 1);
}

TEST_CASE("reconnect_wait the attempt bound still surrenders after its last backoff", "[io][reconnect_wait]")
{
    backoff_rig r{2};
    r.driver.start();
    r.driver.notify_dial_failed(plexus::io::io_error::connection_refused);
    r.queue_backoff();
    r.run();
    REQUIRE(r.transport.dials == 2);
    r.driver.notify_dial_failed(plexus::io::io_error::connection_refused);

    CHECK(r.dead == 1);
    CHECK(r.driver.is_surrendered());
    CHECK(r.transport.dials == 2);
}

TEST_CASE("reconnect_wait a backoff armed before start() overtook it issues no second dial", "[io][reconnect_wait]")
{
    backoff_rig r;
    r.driver.on_channel_dropped();
    r.driver.start();
    REQUIRE(r.transport.dials == 1);
    r.queue_backoff();
    r.run();

    CHECK(r.transport.dials == 1);
    CHECK(r.redials == 1);
    CHECK(r.driver.dialing());
}

TEST_CASE("reconnect_wait a dial failure after start() overtook a backoff still redials once", "[io][reconnect_wait]")
{
    backoff_rig r;
    r.driver.on_channel_dropped();
    r.driver.start();
    r.driver.notify_dial_failed(plexus::io::io_error::connection_refused);
    r.queue_backoff();
    r.run();

    CHECK(r.transport.dials == 2);
    CHECK(r.redials == 2);
    CHECK(r.driver.dialing());
}
