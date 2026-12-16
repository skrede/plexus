#include "named_ring.h"
#include "forked_child.h"
#include "region_names.h"

#include "plexus/asio/same_host_transports.h"

#include "plexus/native/region_handle.h"
#include "plexus/native/posix_shm_region_broker.h"

#include "plexus/shm/broadcast_ring.h"

#include "plexus/node_options.h"

#include "plexus/discovery/static_discovery.h"

#include "plexus/testing/platform.h"

#include <catch2/catch_test_macros.hpp>

#include <asio/io_context.hpp>

#include <unistd.h>

#include <sys/mman.h>
#include <sys/wait.h>

#include <atomic>
#include <string>
#include <cstddef>
#include <cstdint>
#include <cstring>

// The portable same-host composition: the consumer writes the SAME code on every platform
// (no #if), and on Linux it resolves to the shm + AF_UNIX + TCP fast path. Two things are
// proven here. FIRST, the portable type stands up a live node (constructs the shm-bearing set
// behind the header, mints a node, and brings up a real same-host listener). SECOND, the
// broker-sharing model the portable type depends on holds end to end: two INDEPENDENT
// posix_shm_region_brokers — one per process, the exact per-instance broker the portable type
// owns — converge on the SAME deterministically-named region with no exchange and a value
// round-trips byte-equal cross-address-space over the MAP_SHARED ring. The portable type owns
// one such broker per instance, so two peers share an shm ring by topic name.

namespace pasio = plexus::asio;
namespace pio   = plexus::shm;
using plexus::native::posix_shm_region_broker;
using plexus::native::region_handle;

namespace {

struct coord
{
    std::atomic<std::uint32_t> regions_ready{0};
    std::atomic<std::uint32_t> consumer_armed{0};
    std::atomic<std::uint32_t> consumer_done{0};
    std::atomic<std::uint32_t> value_seen{0};
};

std::string control_name(const std::string &fqn)
{
    return plexus::testing::region_name(fqn, plexus::testing::test_publisher());
}
std::string slab_name(const std::string &fqn)
{
    return plexus::testing::region_name(fqn, plexus::testing::test_publisher()) + ".s";
}

constexpr std::uint32_t k_payload = 0x5A4E0FEEu;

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

bool run_consumer(coord &c, const std::string &fqn)
{
    while(c.regions_ready.load(std::memory_order_acquire) == 0)
        ;

    posix_shm_region_broker broker;
    region_handle ctrl, slab;
    const bool ok = broker.attach(control_name(fqn), ctrl) == pio::region_status::ok && broker.attach(slab_name(fqn), slab) == pio::region_status::ok && read_value(ctrl, slab, c);
    c.value_seen.store(ok ? 1u : 0u, std::memory_order_release);
    c.consumer_armed.store(1, std::memory_order_release);
    c.consumer_done.store(1, std::memory_order_release);
    return ok;
}

}

TEST_CASE("shm.same_host_transports the portable composition stands up a live node", "[shm][mux][node][same_host_transports]")
{
    ::asio::io_context io;
    plexus::discovery::static_discovery disc{{}};

    pasio::same_host_transports ts{io};

    plexus::node_id id{};
    id[0]     = std::byte{0x2A};
    auto node = ts.make_node(disc, id, plexus::node_options{});

    const std::string sock = "/tmp/plexus-same-host-" + std::to_string(plexus::testing::process_id()) + ".sock";
    node.listen({"unix", sock});
    io.poll();

    SUCCEED("same_host_transports minted a live node and stood up a same-host listener");
}

TEST_CASE("shm.same_host_transports two independent brokers share an shm ring by name", "[shm][same_host_transports][roundtrip]")
{
    const std::string fqn = "topic.same_host_transports." + std::to_string(plexus::testing::process_id());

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
