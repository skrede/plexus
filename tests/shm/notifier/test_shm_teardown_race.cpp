#include "named_ring.h"
#include "forked_child.h"
#include "region_names.h"
#include "test_shm_notifier_bridge_common.h"

#include "plexus/native/region_handle.h"
#include "plexus/native/posix_shm_region_broker.h"
#include "plexus/native/futex_notifier_primitive.h"

#include "plexus/shm/broadcast_ring.h"
#include "plexus/shm/shm_slot_owner.h"

#include "plexus/io/congestion.h"
#include "plexus/io/reliability.h"

#include "plexus/wire_bytes.h"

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

// The teardown-race proof (asan-targeted): a PRODUCER process floods the
// ring's waiters with signals at the exact moment the CONSUMER tears the
// channel + bridge down, repeatedly, to drive the wake-vs-teardown race. The
// PASS criterion is asan/ubsan-clean -- no heap-use-after-free on the posted-drain
// path during teardown. The bridge holds the teardown ordering: disarm() cancels
// the asio wait + tears the io_uring (dropping the in-flight futex SQE) + closes
// the eventfd BEFORE the channel (the subscriber the drain touches) is destroyed,
// so a wake racing teardown can never post a drain onto freed state.
// Looped N>=100 over the interleaving; the asan binary is re-run >=3 times.

namespace pio = plexus::shm;
using plexus::native::posix_shm_region_broker;
using plexus::native::region_handle;

namespace {

struct coord
{
    std::atomic<std::uint32_t> regions_ready{0}; // consumer: regions mapped + armed
    std::atomic<std::uint32_t> tearing_down{0};  // consumer: about to tear down
    std::atomic<std::uint32_t> producer_done{0}; // producer: flood finished
};

std::string control_name(const std::string &fqn)
{
    return plexus::testing::region_name(fqn, plexus::testing::test_publisher());
}
std::string slab_name(const std::string &fqn)
{
    return plexus::testing::region_name(fqn, plexus::testing::test_publisher()) + ".s";
}

constexpr std::uint32_t k_payload = 0xFEEDFACEu;

// The producer child: attach, publish ONE value, then FLOOD the ring with
// signals across the consumer's teardown window so a wake is maximally likely to
// be in flight as the consumer disarms.
bool flood(const std::string &fqn, coord *c)
{
    posix_shm_region_broker broker;
    region_handle ctrl, slab;
    if(broker.attach(control_name(fqn), ctrl) != pio::region_status::ok || broker.attach(slab_name(fqn), slab) != pio::region_status::ok)
        return false;

    pio::broadcast_ring ring;
    if(pio::broadcast_ring::attach(ctrl.bytes(), slab.bytes(), plexus::testing::test_publisher(), ring) != pio::loan_status::ok)
        return false;

    pio::broadcast_ring::claim_result claim;
    if(ring.claim_with_policy(sizeof(k_payload), plexus::io::reliability::best_effort, plexus::io::congestion::drop_newest, claim) == pio::loan_status::ok)
    {
        std::memcpy(claim.slab.data(), &k_payload, sizeof(k_payload));
        ring.commit(claim.position, sizeof(k_payload));
    }

    // Signal continuously through (and past) the consumer's teardown window: a wake
    // landing exactly as disarm() runs is the race the asan proof must clear.
    for(int i = 0; i < 2000; ++i)
    {
        plexus::native::notifier_signal(ring.header());
        if(c->tearing_down.load(std::memory_order_acquire) == 1 && i > 50)
            break; // a few more after the consumer began tearing down, then stop
    }
    // A final burst strictly during/after the teardown signal.
    for(int i = 0; i < 64; ++i)
        plexus::native::notifier_signal(ring.header());
    c->producer_done.store(1, std::memory_order_release);
    return true;
}

// The channel and bridge live in this scope so their destruction order (the channel destructs while the bridge is still
// alive but disarmed) is the teardown the proof exercises; the explicit disarm() before scope exit is the stop-first
// edge. The reactor is pumped briefly so wakes are actively being posted and drained, then torn down mid-flood: a drain
// posted but not yet run, or a CQE in flight, must not touch the destroyed subscriber.
void tear_down_mid_flood(::asio::io_context &io, pio::broadcast_ring &ring, coord &c)
{
    plexus::testing::ring_bridge bridge(io, ring.header(), "");
    plexus::testing::bridge_channel channel(ring, bridge, plexus::io::reliability::best_effort, plexus::io::congestion::drop_newest);

    bridge.arm(*channel.engage_subscriber(),
               [&]
               {
                   plexus::testing::bridge_channel::deliver_fn deliver = [](plexus::wire_bytes<pio::shm_slot_owner>) {};
                   channel.drain(deliver); // touches the subscriber -- must be alive here
               });

    c.regions_ready.store(1, std::memory_order_release);

    io.run_for(std::chrono::milliseconds(2));
    c.tearing_down.store(1, std::memory_order_release);
    bridge.disarm(); // stop -> (io_uring exit drops the SQE) -> close fd
    io.poll();       // run any drain already posted BEFORE the channel dies
}

}

TEST_CASE("shm.teardown_race a wake racing teardown never touches freed state", "[shm][teardown_race]")
{
    const std::string fqn = "topic.teardown." + std::to_string(plexus::testing::process_id());

    for(int iter = 0; iter < 100; ++iter)
    {
        coord *c = plexus::testing::map_shared_block<coord>();
        REQUIRE(c != nullptr);

        const pid_t pid = ::fork();
        REQUIRE(pid >= 0);

        if(pid == 0)
        {
            while(c->regions_ready.load(std::memory_order_acquire) == 0)
                ;
            const bool ok = flood(fqn, c);
            ::_exit(ok ? 0 : 1);
        }

        plexus::testing::named_ring regions{control_name(fqn)};
        ::asio::io_context io;
        tear_down_mid_flood(io, regions.ring(), *c);

        // Drain any residual posted handlers on a now-disarmed reactor (none should
        // touch freed state; this flushes the queue so asan sees a clean teardown).
        io.poll();

        const int status = plexus::testing::wait_child(pid);
        REQUIRE(WIFEXITED(status));
        REQUIRE(WEXITSTATUS(status) == 0);

        ::munmap(c, sizeof(coord));
    }
}
