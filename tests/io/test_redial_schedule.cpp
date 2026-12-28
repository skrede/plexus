#include "plexus/io/detail/redial_schedule.h"

#include "plexus/io/reconnect_backoff.h"
#include "plexus/io/reconnect_options.h"

#include "plexus/testing/test_clock.h"

#include <catch2/catch_test_macros.hpp>

#include <chrono>
#include <random>
#include <vector>
#include <cstddef>
#include <cstdint>
#include <optional>

using plexus::io::compute_backoff;
using plexus::io::reconnect_options;
using plexus::testing::test_clock;

using namespace std::chrono_literals;

namespace {

using schedule = plexus::io::detail::redial_schedule<test_clock>;

constexpr std::uint64_t k_seed = 0x5EED;

constexpr reconnect_options k_unbounded{100ms, 10000ms, std::nullopt, std::nullopt};

constexpr reconnect_options at_most_attempts(std::uint32_t bound)
{
    return {100ms, 10000ms, bound, std::nullopt};
}

constexpr reconnect_options at_most_elapsed(std::chrono::milliseconds bound)
{
    return {100ms, 10000ms, std::nullopt, bound};
}

std::vector<std::chrono::milliseconds> next_waits(schedule &outage, std::size_t count)
{
    std::vector<std::chrono::milliseconds> waits;
    while(waits.size() < count)
        waits.push_back(outage.next_wait().value());
    return waits;
}

}

TEST_CASE("redial_schedule: the waits are the backoff of the same options, attempts and seed", "[io][redial_schedule]")
{
    test_clock::reset();
    std::mt19937_64 engine(k_seed);
    schedule outage(k_unbounded, k_seed);
    outage.begin();

    for(std::uint32_t attempt = 1; attempt <= 40; ++attempt)
    {
        CHECK(outage.next_wait() == compute_backoff(k_unbounded, attempt, engine));
        CHECK(outage.attempt() == attempt);
    }
}

TEST_CASE("redial_schedule: the attempt bound empties the answer on the failure that spends it", "[io][redial_schedule]")
{
    test_clock::reset();
    schedule outage(at_most_attempts(3), k_seed);
    outage.begin();

    CHECK(outage.next_wait().has_value());
    CHECK(outage.next_wait().has_value());
    CHECK_FALSE(outage.next_wait().has_value());
    CHECK(outage.attempt() == 3);
}

TEST_CASE("redial_schedule: the elapsed bound empties the answer on the failure that spends it", "[io][redial_schedule]")
{
    test_clock::reset();
    test_clock::advance(1h);
    schedule outage(at_most_elapsed(1000ms), k_seed);
    outage.begin();

    test_clock::advance(999ms);
    CHECK(outage.next_wait().has_value());
    test_clock::advance(1ms);
    CHECK_FALSE(outage.next_wait().has_value());
    CHECK(outage.attempt() == 2);
}

TEST_CASE("redial_schedule: without a bound the answer is never empty", "[io][redial_schedule]")
{
    test_clock::reset();
    schedule outage(k_unbounded, k_seed);
    outage.begin();

    std::int32_t empty = 0;
    for(std::int32_t failure = 0; failure < 1000; ++failure)
    {
        test_clock::advance(24h);
        empty += outage.next_wait().has_value() ? 0 : 1;
    }

    CHECK(empty == 0);
    CHECK(outage.attempt() == 1000);
}

TEST_CASE("redial_schedule: a spent bound draws nothing from the engine", "[io][redial_schedule]")
{
    test_clock::reset();
    std::mt19937_64 engine(k_seed);
    schedule outage(at_most_attempts(2), k_seed);
    outage.begin();

    CHECK(outage.next_wait() == compute_backoff(k_unbounded, 1, engine));
    CHECK_FALSE(outage.next_wait().has_value());
    outage.reset();
    CHECK(outage.next_wait() == compute_backoff(k_unbounded, 1, engine));
}

TEST_CASE("redial_schedule: a drop starts the elapsed time only when no attempt has failed since the reset", "[io][redial_schedule]")
{
    test_clock::reset();
    schedule outage(at_most_elapsed(1000ms), k_seed);
    outage.begin();

    test_clock::advance(1h);
    outage.note_drop();
    CHECK(outage.next_wait().has_value());

    test_clock::advance(600ms);
    outage.note_drop();
    CHECK(outage.next_wait().has_value());
    test_clock::advance(400ms);
    outage.note_drop();
    CHECK_FALSE(outage.next_wait().has_value());

    outage.reset();
    outage.note_drop();
    CHECK(outage.next_wait().has_value());
}

TEST_CASE("redial_schedule: a reset clears the count and the surrender but keeps the engine running", "[io][redial_schedule]")
{
    test_clock::reset();
    schedule outage(k_unbounded, k_seed);
    outage.begin();

    const auto first = next_waits(outage, 8);
    outage.mark_surrendered();
    CHECK(outage.is_surrendered());

    outage.reset();
    CHECK(outage.attempt() == 0);
    CHECK_FALSE(outage.is_surrendered());
    CHECK(next_waits(outage, 8) != first);
}
