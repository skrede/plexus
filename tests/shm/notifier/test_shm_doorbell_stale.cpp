#include "plexus/asio/shm/detail/fd_doorbell.h"

#include "plexus/asio/io_context_verbs.h"

#include "plexus/shm/detail/notifier_bridge.h"

#include <asio/io_context.hpp>

#include <catch2/catch_test_macros.hpp>

#include <chrono>
#include <memory>
#include <cstdint>
#include <system_error>

using namespace std::chrono_literals;
using plexus::asio::shm::detail::fd_doorbell;

namespace {

// A notifier's doorbell and bridge, relayed onto a real io_context. Every drain the relay posts is counted.
struct doorbell_rig
{
    using bridge_type = plexus::shm::detail::notifier_bridge<plexus::asio::io_context_verbs>;

    doorbell_rig()
            : io()
            , owner(std::make_shared<std::int32_t>(0))
            , doorbell()
            , bridge(io)
            , drains(0)
    {
        bridge.arm([this] { ++drains; });
    }

    void attach_and_relay()
    {
        REQUIRE(doorbell.open_pipe());
        doorbell.attach(io);
        plexus::asio::shm::detail::relay_wakes(owner, doorbell, bridge);
    }

    void reattach()
    {
        doorbell.close();
        attach_and_relay();
    }

    void ring_once()
    {
        doorbell.poke();
        io.run_for(50ms);
    }

    ::asio::io_context io;
    std::shared_ptr<std::int32_t> owner;
    fd_doorbell doorbell;
    bridge_type bridge;
    std::int32_t drains;
};

}

// The reactor completes every wait on a descriptor once it is readable, runs the first and posts the rest with
// success, so the relay's completion is queued when the first wait detaches and re-attaches the doorbell.
TEST_CASE("shm.doorbell a wake queued before a re-attach leaves one relay on the new descriptor", "[shm][notifier][doorbell]")
{
    doorbell_rig r;
    REQUIRE(r.doorbell.open_pipe());
    r.doorbell.attach(r.io);
    r.doorbell.watch(
            [&r](const std::error_code &ec)
            {
                if(!ec)
                    r.reattach();
            });
    plexus::asio::shm::detail::relay_wakes(r.owner, r.doorbell, r.bridge);
    r.doorbell.poke();
    REQUIRE(r.io.run_one() == 1);
    r.io.poll();

    CHECK(r.drains == 0);

    r.ring_once();

    CHECK(r.drains == 1);
}

TEST_CASE("shm.doorbell a relayed doorbell posts one drain per wake", "[shm][notifier][doorbell]")
{
    doorbell_rig r;
    r.attach_and_relay();
    r.ring_once();
    r.ring_once();

    CHECK(r.drains == 2);
}
