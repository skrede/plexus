#include "plexus/asio/detail/accept_deadline.h"

#include <asio/io_context.hpp>
#include <asio/steady_timer.hpp>

#include <catch2/catch_test_macros.hpp>

#include <chrono>
#include <memory>
#include <thread>
#include <cstdint>
#include <system_error>

using namespace std::chrono_literals;

namespace {

struct accept_slot
{
};

// asio queues expired waits earliest first, so a wait already expired when armed completes ahead of a due deadline
// whose own completion is then queued with success, beyond the reach of disarm().
struct deadline_rig
{
    deadline_rig()
            : io()
            , deadline(io)
            , front(io)
            , slot()
            , first(0)
            , second(0)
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
    plexus::asio::detail::accept_deadline<accept_slot> deadline;
    ::asio::steady_timer front;
    accept_slot slot;
    std::int32_t first;
    std::int32_t second;
};

}

TEST_CASE("accept_deadline_stale an expiry queued before its accept resolved leaves a later accept on the same channel to its own deadline", "[asio][accept_deadline]")
{
    deadline_rig r;
    r.deadline.arm(&r.slot, 1ms, [&r] { ++r.first; });
    r.run_front_first(
            [&r]
            {
                r.deadline.disarm(&r.slot);
                r.deadline.arm(&r.slot, 1ms, [&r] { ++r.second; });
                std::this_thread::sleep_for(20ms);
            });

    CHECK(r.first == 0);
    CHECK(r.second == 1);
}

TEST_CASE("accept_deadline_stale a lone deadline expires once", "[asio][accept_deadline]")
{
    deadline_rig r;
    r.deadline.arm(&r.slot, 1ms, [&r] { ++r.first; });
    r.io.run_for(100ms);

    CHECK(r.first == 1);
    CHECK(r.second == 0);
}

TEST_CASE("accept_deadline_stale an expiry queued when its deadline is destroyed never reaches the destroyed deadline", "[asio][accept_deadline]")
{
    deadline_rig r;
    auto doomed = std::make_unique<plexus::asio::detail::accept_deadline<accept_slot>>(r.io);
    doomed->arm(&r.slot, 1ms, [&r] { ++r.first; });
    r.run_front_first([&doomed] { doomed.reset(); });

    CHECK(r.first == 0);
}
