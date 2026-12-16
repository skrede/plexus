#include "named_ring.h"
#include "forked_child.h"
#include "region_names.h"
#include "test_shm_notifier_bridge_common.h"

#include "plexus/native/region_handle.h"
#include "plexus/native/posix_shm_region_broker.h"
#include "plexus/native/futex_notifier_primitive.h"

#include "plexus/shm/broadcast_ring.h"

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
#include <cstdint>
#include <cstring>

// The wakeup -> reactor bridge functional proof (xproc): a PRODUCER process
// publishes into the shared ring and wakes the consumer's parked slot; the
// CONSUMER (parent) has armed the io_uring-futex bridge on its OWN asio reactor.
// The parent drives ONLY its user-owned io_context (run_for) -- there is no
// plexus-spawned loop. The cross-process futex wake reaps the io_uring CQE on a
// reactor turn, POSTS the arm()'d drain onto the io_context, and the drain hands
// the published value up through the shm_channel (the registry's drain primitive). Looped N>=100 in-body.

namespace pio = plexus::shm;
using plexus::native::posix_shm_region_broker;
using plexus::native::region_handle;

namespace {

struct coord
{
    std::atomic<std::uint32_t> regions_ready{0}; // consumer: regions mapped + ring stamped + armed
    std::atomic<std::uint32_t> published{0};     // producer: value committed + signaled
    std::atomic<std::uint32_t> value_seen{0};    // consumer: drain delivered the value
};

std::string control_name(const std::string &fqn)
{
    return plexus::testing::region_name(fqn, plexus::testing::test_publisher());
}
std::string slab_name(const std::string &fqn)
{
    return plexus::testing::region_name(fqn, plexus::testing::test_publisher()) + ".s";
}

constexpr std::uint32_t k_payload = 0xBEEF1234u;

// The producer child: attach the consumer's regions, publish ONE value into the
// ring, then signal through a never-armed notifier (the production producer path).
bool produce(const std::string &fqn)
{
    posix_shm_region_broker broker;
    region_handle ctrl, slab;
    if(broker.attach(control_name(fqn), ctrl) != pio::region_status::ok || broker.attach(slab_name(fqn), slab) != pio::region_status::ok)
        return false;

    pio::broadcast_ring ring;
    if(pio::broadcast_ring::attach(ctrl.bytes(), slab.bytes(), plexus::testing::test_publisher(), ring) != pio::loan_status::ok)
        return false;

    pio::broadcast_ring::claim_result claim;
    if(ring.claim_with_policy(sizeof(k_payload), plexus::io::reliability::reliable, plexus::io::congestion::block, claim) != pio::loan_status::ok)
        return false;
    std::memcpy(claim.slab.data(), &k_payload, sizeof(k_payload));
    if(ring.commit(claim.position, sizeof(k_payload)) != pio::loan_status::ok)
        return false;

    ::asio::io_context io;
    plexus::testing::ring_bridge notifier(io, ring.header(), "");
    notifier.signal();
    return true;
}

// The same publish, woken by the native per-slot gate directly.
bool produce_gated(const std::string &fqn)
{
    posix_shm_region_broker broker;
    region_handle ctrl, slab;
    if(broker.attach(control_name(fqn), ctrl) != pio::region_status::ok || broker.attach(slab_name(fqn), slab) != pio::region_status::ok)
        return false;

    pio::broadcast_ring ring;
    if(pio::broadcast_ring::attach(ctrl.bytes(), slab.bytes(), plexus::testing::test_publisher(), ring) != pio::loan_status::ok)
        return false;

    pio::broadcast_ring::claim_result claim;
    if(ring.claim_with_policy(sizeof(k_payload), plexus::io::reliability::reliable, plexus::io::congestion::block, claim) != pio::loan_status::ok)
        return false;
    std::memcpy(claim.slab.data(), &k_payload, sizeof(k_payload));
    if(ring.commit(claim.position, sizeof(k_payload)) != pio::loan_status::ok)
        return false;

    plexus::native::notifier_signal(ring.header());
    return true;
}

// One cross-process round: the producer child waits for the consumer to stamp the regions and arm, publishes through
// produce, and records whether it did. The channel's subscriber registers its cursor at the producer's tail at
// construction, so it is built BEFORE the consumer announces ready (no publish-before-arm race); the bridge is disarmed
// before the ring and regions unwind.
template<typename Produce>
void bridge_round(const std::string &fqn, Produce produce)
{
    coord *c = plexus::testing::map_shared_block<coord>();
    REQUIRE(c != nullptr);

    const pid_t pid = ::fork();
    REQUIRE(pid >= 0);
    if(pid == 0)
    {
        while(c->regions_ready.load(std::memory_order_acquire) == 0)
            ;
        const bool ok = produce(fqn);
        c->published.store(ok ? 1u : 2u, std::memory_order_release);
        ::_exit(ok ? 0 : 1);
    }

    plexus::testing::named_ring regions{control_name(fqn)};
    ::asio::io_context io;
    plexus::testing::ring_bridge bridge(io, regions.ring().header(), "");
    plexus::testing::bridge_channel channel(regions.ring(), bridge, plexus::io::reliability::reliable, plexus::io::congestion::block);
    std::uint32_t got = 0;
    plexus::testing::arm_value_drain(bridge, channel, got, c->value_seen);
    c->regions_ready.store(1, std::memory_order_release);
    plexus::testing::run_until_seen(io, c->value_seen);
    bridge.disarm();

    const int status = plexus::testing::wait_child(pid);
    REQUIRE(WIFEXITED(status));
    REQUIRE(WEXITSTATUS(status) == 0);
    REQUIRE(c->value_seen.load(std::memory_order_acquire) == 1u);
    REQUIRE(got == k_payload);

    ::munmap(c, sizeof(coord));
}

}

TEST_CASE("shm.notifier_bridge a producer wake reaches the user's asio reactor and drains", "[shm][notifier_bridge]")
{
    const std::string fqn = "topic.bridge." + std::to_string(plexus::testing::process_id());

    for(int iter = 0; iter < 100; ++iter)
        bridge_round(fqn, produce);
}

// The consumer's arm stores PARKED in its park slot before io_uring_submit registers the futex wait on that word, and
// the producer is released only after it, so the producer's gate issues the FUTEX_WAKE only because it observes PARKED.
// A skipped wake leaves the consumer undrained, surfacing as the deadline timeout, never a silent hang.
TEST_CASE("shm.notifier_bridge a gated signal wakes a parked io_uring waiter (submit-time "
          "registration)",
          "[shm][notifier_bridge][wake_gating][submit_futex]")
{
    const std::string fqn = "topic.bridgegate." + std::to_string(plexus::testing::process_id());

    for(int iter = 0; iter < 100; ++iter)
        bridge_round(fqn, produce_gated);
}
