#include "named_ring.h"
#include "forked_child.h"
#include "region_names.h"

#include "plexus/native/region_handle.h"
#include "plexus/native/machine_fingerprint.h"
#include "plexus/native/posix_shm_region_broker.h"

#include "plexus/shm/broadcast_ring.h"

#include "plexus/testing/platform.h"

#include <catch2/catch_test_macros.hpp>

#include <unistd.h>

#include <sys/mman.h>
#include <sys/wait.h>

#include <atomic>
#include <string>
#include <cstdint>
#include <cstring>

// The first whole-stack cross-process proof: TWO processes converge on the SAME
// deterministically-named regions with NO name exchange (the demand-driven
// convergence), one CREATES the broker regions + drives the broadcast_ring as
// producer, the other ATTACHES the same names + drives the ring as consumer, and a
// real value round-trips byte-equal cross-address-space over the MAP_SHARED ring.
// The machine fingerprint, the broker, and the ring are all proven together.
// Looped N>=100; the ctest binary is re-run >=3 times for reproducibility.

namespace pio = plexus::shm;
using plexus::native::posix_shm_region_broker;
using plexus::native::region_handle;

namespace {

// A tiny shared coordination block (anonymous MAP_SHARED, inherited across fork):
// the creator announces the regions are live; the consumer announces it has
// finished so the creator can tear down without racing the attacher's munmap.
struct coord
{
    std::atomic<std::uint32_t> regions_ready{0};  // creator: regions mapped + ring stamped
    std::atomic<std::uint32_t> consumer_armed{0}; // consumer: cursor registered at the tail
    std::atomic<std::uint32_t> consumer_done{0};  // consumer: finished reading
    std::atomic<std::uint32_t> value_seen{0};
};

// The two region names a (fqn) ring maps over: the control+cells region and the
// payload slab. BOTH ends compute these identically from the fqn alone (the
// control name is the bare-hex region name; the slab appends a ".s" discriminator
// so the two regions never collide).
std::string control_name(const std::string &fqn)
{
    return plexus::testing::region_name(fqn, plexus::testing::test_publisher());
}
std::string slab_name(const std::string &fqn)
{
    return plexus::testing::region_name(fqn, plexus::testing::test_publisher()) + ".s";
}

constexpr std::uint32_t k_payload = 0xC0FFEEu;

bool read_value(region_handle &ctrl, region_handle &slab, coord &c)
{
    pio::broadcast_ring ring;
    std::uint32_t idx = 0;
    if(pio::broadcast_ring::attach(ctrl.bytes(), slab.bytes(), plexus::testing::test_publisher(), ring) != pio::loan_status::ok || !ring.register_cursor(idx))
        return false;
    // Snapshot the cursor at the tail BEFORE announcing armed, so the producer publishes only after this start
    // point is fixed: the message lands at exactly this position and is never missed (no publish-before-arm race).
    std::uint64_t cursor = ring.tail_position();
    c.consumer_armed.store(1, std::memory_order_release);

    bool ok = false;
    for(;;)
    {
        pio::broadcast_ring::consume_result out;
        const auto st = ring.consume(cursor, out);
        if(st == pio::loan_status::ok)
        {
            std::uint32_t got = 0;
            std::memcpy(&got, out.slab.data(), sizeof(got));
            ok = (got == k_payload);
            break;
        }
        if(st == pio::loan_status::congested)
            ++cursor; // a tombstone: step forward
    }
    ring.unregister_cursor(idx);
    return ok;
}

// The consumer child computes the same names independently, attaches, and consumes the published value.
bool run_consumer(coord &c, const std::string &fqn)
{
    while(c.regions_ready.load(std::memory_order_acquire) == 0)
        ;

    posix_shm_region_broker broker;
    region_handle ctrl, slab;
    const bool ok = broker.attach(control_name(fqn), ctrl) == pio::region_status::ok && broker.attach(slab_name(fqn), slab) == pio::region_status::ok && read_value(ctrl, slab, c);
    c.value_seen.store(ok ? 1u : 0u, std::memory_order_release);
    // Unblock the producer on every exit path, an attach failure that never reached the arm point included, so the
    // parent never hangs.
    c.consumer_armed.store(1, std::memory_order_release);
    c.consumer_done.store(1, std::memory_order_release);
    return ok;
}

}

// The consumer registers its cursor at the tail before the producer publishes, so the message lands at a position it is
// already watching (the reclamation gate also sees the registered cursor): no publish-before-arm race leaves the value
// unread. The producer holds the regions live until the consumer has read.
TEST_CASE("shm.same_host_roundtrip two processes round-trip a value over a named ring", "[shm][same_host_roundtrip]")
{
    // The fqn unique to this process so concurrent ctest shards never collide.
    const std::string fqn = "topic.roundtrip." + std::to_string(plexus::testing::process_id());

    for(int iter = 0; iter < 100; ++iter)
    {
        coord *c = plexus::testing::map_shared_block<coord>();
        REQUIRE(c != nullptr);

        const pid_t pid = ::fork();
        REQUIRE(pid >= 0);

        if(pid == 0)
            ::_exit(run_consumer(*c, fqn) ? 0 : 1);

        plexus::testing::named_ring regions{control_name(fqn)};
        c->regions_ready.store(1, std::memory_order_release);
        while(c->consumer_armed.load(std::memory_order_acquire) == 0)
            ;
        regions.publish(k_payload);
        while(c->consumer_done.load(std::memory_order_acquire) == 0)
            ;

        const int status = plexus::testing::wait_child(pid);
        REQUIRE(WIFEXITED(status));
        REQUIRE(WEXITSTATUS(status) == 0);
        REQUIRE(c->value_seen.load(std::memory_order_acquire) == 1u);

        ::munmap(c, sizeof(coord));
    }
}
