#include "plexus/asio/detail/accept_retry.h"

#include <asio/io_context.hpp>
#include <asio/steady_timer.hpp>

#include <catch2/catch_test_macros.hpp>

#include <chrono>
#include <thread>
#include <cstdint>
#include <system_error>

using namespace std::chrono_literals;

namespace {

// asio queues expired waits earliest first, so a wait already expired when armed completes ahead of a due backoff
// whose own completion is then queued with success, beyond the reach of cancel().
struct backoff_rig
{
    backoff_rig()
            : io()
            , backoff(io)
            , front(io)
            , retries(0)
    {
    }

    template<typename OnFront>
    void run_front_first(OnFront on_front)
    {
        front.expires_at(::asio::steady_timer::clock_type::now() - 1h);
        front.async_wait([on_front = std::move(on_front)](std::error_code) mutable { on_front(); });
        std::this_thread::sleep_for(20ms);
        REQUIRE(io.run_one() == 1);
        io.run_for(100ms);
    }

    ::asio::io_context io;
    plexus::asio::detail::accept_backoff backoff;
    ::asio::steady_timer front;
    std::int32_t retries;
};

}

TEST_CASE("accept_backoff_stale a retry queued before its cancel does not re-arm the accept", "[asio][accept_backoff]")
{
    backoff_rig r;
    r.backoff.wait([&r] { ++r.retries; });
    r.run_front_first([&r] { r.backoff.cancel(); });

    CHECK(r.retries == 0);
    CHECK(r.backoff.pending() == 0);
}

TEST_CASE("accept_backoff_stale a current retry re-arms the accept once", "[asio][accept_backoff]")
{
    backoff_rig r;
    r.backoff.wait([&r] { ++r.retries; });
    r.io.run_for(100ms);

    CHECK(r.retries == 1);
    CHECK(r.backoff.pending() == 0);
}
