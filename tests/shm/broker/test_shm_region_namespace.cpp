#include "named_ring.h"
#include "forked_child.h"
#include "region_names.h"

#include "plexus/native/region_handle.h"
#include "plexus/native/posix_shm_region_broker.h"

#include "plexus/shm/broadcast_ring.h"

#include "plexus/testing/platform.h"

#include <catch2/catch_test_macros.hpp>

#include <unistd.h>

#include <sys/mman.h>
#include <sys/wait.h>

#include <atomic>
#include <string>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <string_view>

// The shm-region NAMESPACE folded into the ring name. Two unrelated co-host apps that pick
// distinct namespaces compute distinct region names for the same topic and never collide on a
// shared region. This proves the property cross-process (fork): a producer mints regions under
// namespace "alpha"; a consumer attaching under "alpha" RECEIVES the value (convergence), and a
// consumer attaching under "beta" CANNOT attach the producer's region (isolation — the names
// differ, so no cross-delivery).

namespace pio = plexus::shm;
using plexus::native::posix_shm_region_broker;
using plexus::native::region_handle;

namespace {

std::string control_name(const std::string &fqn, std::string_view ns)
{
    return plexus::testing::region_name(fqn, plexus::testing::test_publisher(), plexus::discovery::k_default_universe, ns);
}
std::string slab_name(const std::string &fqn, std::string_view ns)
{
    return control_name(fqn, ns) + ".s";
}

struct coord
{
    std::atomic<std::uint32_t> regions_ready{0};
    std::atomic<std::uint32_t> consumer_armed{0};
    std::atomic<std::uint32_t> consumer_done{0};
    std::atomic<std::uint32_t> value_seen{0};
    std::atomic<std::uint32_t> attach_ok{0};
};

constexpr std::uint32_t k_payload = 0x7E57DA7Au;

bool read_value(region_handle &ctrl, region_handle &slab, coord &c)
{
    pio::broadcast_ring ring;
    std::uint32_t idx = 0;
    if(pio::broadcast_ring::attach(ctrl.bytes(), slab.bytes(), plexus::testing::test_publisher(), ring) != pio::loan_status::ok || !ring.register_cursor(idx))
        return false;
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
            ++cursor;
    }
    ring.unregister_cursor(idx);
    return ok;
}

// attach_ok records whether the region was found under THIS namespace; value_seen records a byte-equal read. A
// namespace that does not match the producer's CANNOT attach (the region name differs), so attach_ok stays 0.
void run_consumer(coord *c, const std::string &fqn, std::string_view ns)
{
    while(c->regions_ready.load(std::memory_order_acquire) == 0)
        ;

    posix_shm_region_broker broker;
    region_handle ctrl, slab;
    const bool attached = broker.attach(control_name(fqn, ns), ctrl) == pio::region_status::ok && broker.attach(slab_name(fqn, ns), slab) == pio::region_status::ok;
    c->attach_ok.store(attached ? 1u : 0u, std::memory_order_release);

    const bool ok = attached && read_value(ctrl, slab, *c);
    c->value_seen.store(ok ? 1u : 0u, std::memory_order_release);
    c->consumer_armed.store(1, std::memory_order_release);
    c->consumer_done.store(1, std::memory_order_release);
}

void check_outcome(const coord &c, bool expect_share)
{
    if(expect_share)
    {
        REQUIRE(c.attach_ok.load(std::memory_order_acquire) == 1u);
        REQUIRE(c.value_seen.load(std::memory_order_acquire) == 1u);
    }
    else
    {
        // The consumer's distinct namespace names a different region, so it never attaches the producer's and no
        // value ever crosses the namespace boundary.
        REQUIRE(c.attach_ok.load(std::memory_order_acquire) == 0u);
        REQUIRE(c.value_seen.load(std::memory_order_acquire) == 0u);
    }
}

// One producer/consumer dance: the consumer attaches under consumer_ns, the producer publishes only when the namespaces
// match (convergence: the value arrives) and otherwise only waits the consumer out (isolation: it cannot even attach).
void run_round(const std::string &fqn, std::string_view producer_ns, std::string_view consumer_ns, bool expect_share)
{
    coord *c = plexus::testing::map_shared_block<coord>();
    REQUIRE(c != nullptr);

    const pid_t pid = ::fork();
    REQUIRE(pid >= 0);
    if(pid == 0)
    {
        run_consumer(c, fqn, consumer_ns);
        ::_exit(0);
    }

    plexus::testing::named_ring regions{control_name(fqn, producer_ns)};
    c->regions_ready.store(1, std::memory_order_release);
    while(c->consumer_armed.load(std::memory_order_acquire) == 0)
        ;
    if(expect_share)
        regions.publish(k_payload);
    while(c->consumer_done.load(std::memory_order_acquire) == 0)
        ;

    const int status = plexus::testing::wait_child(pid);
    REQUIRE(WIFEXITED(status));
    check_outcome(*c, expect_share);
    ::munmap(c, sizeof(coord));
}

}

TEST_CASE("shm.region_namespace same namespace converges and a different one is isolated", "[shm][same_host][namespace][roundtrip]")
{
    const std::string fqn         = "topic.region_namespace." + std::to_string(plexus::testing::process_id());
    const std::string producer_ns = "alpha";

    SECTION("convergence: same namespace shares the ring")
    {
        run_round(fqn, producer_ns, producer_ns, true);
    }
    SECTION("isolation: a different namespace does not share the ring")
    {
        run_round(fqn, producer_ns, "beta", false);
    }
}
