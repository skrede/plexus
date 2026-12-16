#include "named_ring.h"
#include "forked_child.h"
#include "test_shm_notifier_bridge_common.h"
#include "posix_test_shm_dual_delivery_common.h"

#include "plexus/io/congestion.h"
#include "plexus/io/reliability.h"

#include "plexus/testing/platform.h"

#include <asio/io_context.hpp>

#include <catch2/catch_test_macros.hpp>

#include <unistd.h>

#include <sys/mman.h>
#include <sys/wait.h>

#include <span>
#include <atomic>
#include <chrono>
#include <string>
#include <thread>
#include <cstdint>
#include <cstring>

// Dual-delivery (xproc): the same-host shared-memory upgrade ADDS a fast path; it
// does NOT REPLACE the wire path. For ONE topic, this oracle proves both flows coexist:
//   * the SHM leg — a forked producer publishes + wakes the consumer's parked slot; the
//     parent's io_uring-futex bridge reaps the cross-process wake on its OWN asio reactor
//     and the drain delivers the value over the shm_channel.
//   * the WIRE leg — for the SAME topic, a loopback TCP peer delivers the SAME bytes over
//     a real socket; the SHM upgrade never suppressed it.
// Both are keyed to one topic: the publisher's ring name and the loopback peer carry the same fqn. Looped N>=3 in-body.

using namespace dual_delivery_fixture;

namespace {

// The producer child publishes once the parent has stamped the regions and armed its bridge.
pid_t fork_producer(coord &c, const std::string &fqn)
{
    const pid_t pid = ::fork();
    if(pid == 0)
    {
        while(c.regions_ready.load(std::memory_order_acquire) == 0)
            ;
        const bool ok = produce_shm(fqn);
        ::_exit(ok ? 0 : 1);
    }
    return pid;
}

}

// The wire leg for the same topic runs in-process while the SHM wake is in flight, a real loopback TCP round-trip of the
// same payload: the SHM upgrade did not suppress the wire path, and both legs deliver the topic's bytes.
TEST_CASE("shm.dual_delivery a same-host SHM topic and a cross-host wire topic coexist on one topic", "[shm][dual_delivery]")
{
    const std::string fqn = "topic.dual." + std::to_string(plexus::testing::process_id());

    for(int iter = 0; iter < 3; ++iter)
    {
        coord *c = plexus::testing::map_shared_block<coord>();
        REQUIRE(c != nullptr);

        const pid_t pid = fork_producer(*c, fqn);
        REQUIRE(pid >= 0);

        plexus::testing::named_ring regions{control_name(fqn)};
        ::asio::io_context io;
        plexus::testing::ring_bridge bridge(io, regions.ring().header(), "");
        plexus::testing::bridge_channel channel(regions.ring(), bridge, plexus::io::reliability::reliable, plexus::io::congestion::block);
        std::uint32_t shm_got = 0;
        plexus::testing::arm_value_drain(bridge, channel, shm_got, c->shm_value_seen);
        c->regions_ready.store(1, std::memory_order_release);

        const std::uint32_t wire_got = wire_roundtrip_loopback(k_payload);
        plexus::testing::run_until_seen(io, c->shm_value_seen);
        bridge.disarm();

        const int status = plexus::testing::wait_child(pid);
        REQUIRE(WIFEXITED(status));
        REQUIRE(WEXITSTATUS(status) == 0);
        REQUIRE(c->shm_value_seen.load(std::memory_order_acquire) == 1u);
        REQUIRE(shm_got == k_payload);
        REQUIRE(wire_got == k_payload);

        ::munmap(c, sizeof(coord));
    }
}
