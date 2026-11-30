#include "plexus/datagram/detail/reassembler.h"

#include "plexus/io/detail/drop_event.h"

#include "plexus/wire/frame_reassembler.h"

#include "support/race_timer.h"

#include <catch2/catch_test_macros.hpp>

#include <array>
#include <cstddef>
#include <cstdint>

using plexus::testing::race_timer;
using plexus::testing::race_executor;
using plexus::io::detail::drop_cause;

namespace {

// Each open message builds its own timer, so the harness's last timer is the newest message's, and its manufactured
// expiry is that message's timeout already queued with success.
struct reassembly_rig
{
    using reassembler_type = plexus::datagram::detail::reassembler<race_executor &, race_timer>;

    reassembly_rig()
            : executor()
            , reassembler(executor)
            , fragment{std::byte{0x5a}, std::byte{0xa5}}
            , delivered(0)
            , evicted(0)
    {
        reassembler.on_deliver([this](plexus::wire::shared_bytes) { ++delivered; });
        reassembler.on_drop(
                [this](const plexus::io::detail::drop_event &ev)
                {
                    if(ev.cause == drop_cause::reassembly_evicted)
                        ++evicted;
                });
    }

    reassembler_type::outcome feed(std::uint32_t index)
    {
        return reassembler.feed(7, index, 2, fragment);
    }

    void queue_expiry()
    {
        executor.timer().manufacture_expiry();
    }

    race_executor executor;
    reassembler_type reassembler;
    std::array<std::byte, 2> fragment;
    std::int32_t delivered;
    std::int32_t evicted;
};

}

TEST_CASE("reassembler_wait an expiry queued before the last fragment reports no eviction", "[io][reassembler_wait]")
{
    reassembly_rig r;
    r.feed(0);
    r.queue_expiry();
    REQUIRE(r.feed(1) == reassembly_rig::reassembler_type::outcome::completed);
    r.executor.run_posted();

    CHECK(r.delivered == 1);
    CHECK(r.evicted == 0);
}

TEST_CASE("reassembler_wait an expiry queued before its message completed leaves a later message under its id", "[io][reassembler_wait]")
{
    reassembly_rig r;
    r.feed(0);
    r.queue_expiry();
    r.feed(1);
    r.feed(0);
    r.executor.run_posted();

    CHECK(r.evicted == 0);
    CHECK(r.reassembler.in_flight() == 1);
    CHECK(r.feed(1) == reassembly_rig::reassembler_type::outcome::completed);
    CHECK(r.delivered == 2);
}

TEST_CASE("reassembler_wait a current expiry evicts the partial message", "[io][reassembler_wait]")
{
    reassembly_rig r;
    r.feed(0);
    r.queue_expiry();
    r.executor.run_posted();

    CHECK(r.evicted == 1);
    CHECK(r.reassembler.in_flight() == 0);
    CHECK(r.reassembler.held_bytes() == 0);
}
