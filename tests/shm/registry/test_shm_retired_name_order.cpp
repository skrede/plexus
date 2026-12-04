#include "bus_notifier.h"
#include "lifetime_rig.h"
#include "retire_steps.h"
#include "sidecar_probe.h"

#include "plexus/shm/detail/shm_ring_names.h"
#include "plexus/shm/detail/shm_ring_lifetime.h"

#include "plexus/shm/loan_status.h"
#include "plexus/shm/slot_liveness.h"
#include "plexus/shm/shm_acquire_result.h"

#include <catch2/catch_test_macros.hpp>

#include <catch2/generators/catch_generators.hpp>

#include <sys/mman.h>

#include <atomic>
#include <string>
#include <vector>
#include <cstdint>
#include <utility>
#include <optional>

namespace {

using plexus::shm::ring_role;
using plexus::shm::loan_status;
using plexus::shm::acquire_bound;
using plexus::shm::acquire_result;
using plexus::testing::wake_bus;
using plexus::testing::ring_view;
using plexus::testing::ring_holder;
using plexus::testing::lifetime_fqn;
using plexus::testing::canonical_of;
using plexus::testing::sidecar_inode;
using plexus::testing::remove_sidecar;
using plexus::testing::named_identity;
using plexus::testing::k_sidecar_host;
using plexus::testing::sidecar_present;
using plexus::testing::native_broker;
using plexus::shm::detail::ring_names;
using values = std::vector<std::uint32_t>;

// The slice of a registry entry that ring_lifetime's retired-name removal touches.
struct remover
{
    native_broker::region_handle control;
    native_broker::region_handle slab;
    bool creator = false;
};

// The rest of the retirer's close once its control name is gone, in the order every remover keeps: the sidecar lock file
// while its lock is still held, then the release.
void finish_retire(ring_view &retirer, const std::string &canonical)
{
    remove_sidecar(canonical, retirer.ring.header().identity.load(std::memory_order_relaxed));
    retirer.control.release_all_slots();
    retirer.unmap();
}

void retire_as_last_holder(ring_view &retirer, wake_bus &bus)
{
    plexus::testing::leave_retire_to(retirer, bus);
    plexus::testing::retire_holding(retirer);
}

void unlink_and_finish_retire(ring_view &retirer, const std::string &canonical)
{
    REQUIRE(::shm_unlink(canonical.c_str()) == 0);
    finish_retire(retirer, canonical);
}

void attach_late(native_broker &broker, std::optional<remover> &late, const std::string &name)
{
    REQUIRE(broker.attach(name, late->control) == plexus::shm::region_status::ok);
    late->control.bind_instance(ring_names::identity_of(late->control.bytes()));
    REQUIRE(late->control.slot_held_elsewhere(plexus::shm::k_creator_slot));
}

void require_next_acquire_engages(wake_bus &bus, ring_view &retirer, const std::string &canonical)
{
    ring_holder publisher{bus, retirer.fqn};
    ring_holder reader{bus, retirer.fqn};
    REQUIRE(publisher.acquire(ring_role::producer) == acquire_result::created);
    REQUIRE(reader.acquire(ring_role::consumer) == acquire_result::attached);
    REQUIRE(publisher.send(5) == loan_status::ok);
    CHECK(reader.received() == values{5});
    CHECK(named_identity(retirer) == publisher.bound_identity());
    reader.release(ring_role::consumer);
    publisher.release(ring_role::producer);
    CHECK_FALSE(retirer.named());
    CHECK_FALSE(sidecar_present(canonical));
}

}

TEST_CASE("retired_name_identity a newcomer between a retirer's name removal and its sidecar removal mints its own ring, and the next acquire engages", "[shm][retired_name_identity]")
{
    wake_bus bus;
    ring_view retirer{lifetime_fqn("retired_order")};
    const std::string canonical = canonical_of(retirer.name);
    retire_as_last_holder(retirer, bus);
    REQUIRE(::shm_unlink(canonical.c_str()) == 0);
    const std::uint64_t instance = retirer.ring.header().identity.load(std::memory_order_relaxed);
    const std::uint64_t guard    = sidecar_inode(canonical, instance);
    {
        ring_holder newcomer{bus, retirer.fqn};
        CHECK(newcomer.acquire(ring_role::producer) == acquire_result::created);
        CHECK(newcomer.last_bound() == acquire_bound::none);
        CHECK(sidecar_inode(canonical, instance) == guard);
        newcomer.release(ring_role::producer);
    }
    CHECK_FALSE(retirer.named());
    finish_retire(retirer, canonical);
    require_next_acquire_engages(bus, retirer, canonical);
}

TEST_CASE("retired_name_identity a remover that opened the sidecar before the retirer removed it locks the one the path names and removes nothing", "[shm][retired_name_identity]")
{
    const bool successor = GENERATE(false, true);
    wake_bus bus;
    ring_view retirer{lifetime_fqn("retired_reopen")};
    const std::string canonical = canonical_of(retirer.name);
    retire_as_last_holder(retirer, bus);
    native_broker broker;
    std::optional<remover> late{std::in_place};
    attach_late(broker, late, retirer.name);

    unlink_and_finish_retire(retirer, canonical);
    ring_holder publisher{bus, retirer.fqn};
    if(successor)
        REQUIRE(publisher.acquire(ring_role::producer) == acquire_result::created);
    CHECK_FALSE(plexus::shm::detail::ring_lifetime::remove_retired(broker, *late, retirer.name));
    CHECK(retirer.named() == successor);
    if(successor)
        CHECK(named_identity(retirer) == publisher.bound_identity());
    late.reset();
    CHECK(sidecar_present(canonical) == (successor && k_sidecar_host));
    publisher.release(ring_role::producer);
    CHECK_FALSE(retirer.named());
    CHECK_FALSE(sidecar_present(canonical));
}

// The stale handle opens its lock file only at its first slot call, after the retirer removed the one it would have shared.
TEST_CASE("retired_name_identity a fresh mint is not refused by a holder of the retired instance's creator slot", "[shm][retired_name_identity]")
{
    wake_bus bus;
    ring_view view{lifetime_fqn("retired_stale_mint")};
    ring_holder first{bus, view.fqn};
    REQUIRE(first.acquire(ring_role::producer) == acquire_result::created);
    native_broker broker;
    native_broker::region_handle stale;
    REQUIRE(broker.attach(view.name, stale) == plexus::shm::region_status::ok);
    stale.bind_instance(ring_names::identity_of(stale.bytes()));
    first.release(ring_role::producer);
    REQUIRE_FALSE(view.named());
    REQUIRE(stale.hold_slot(plexus::shm::k_creator_slot) == plexus::shm::slot_hold::held);

    ring_holder second{bus, view.fqn};
    const acquire_result got = second.acquire(ring_role::producer);
    CHECK(got == acquire_result::created);
    CHECK(second.last_bound() == acquire_bound::none);
    stale.release_slot(plexus::shm::k_creator_slot);
    stale = native_broker::region_handle{};
    if(got != acquire_result::failed)
        second.release(ring_role::producer);
    CHECK_FALSE(view.named());
    CHECK_FALSE(sidecar_present(canonical_of(view.name)));
}

TEST_CASE("retired_name_identity a last release removes the live ring's name while a holder of the retired instance has a slot", "[shm][retired_name_identity]")
{
    wake_bus bus;
    ring_view view{lifetime_fqn("retired_stale_close")};
    ring_holder first{bus, view.fqn};
    REQUIRE(first.acquire(ring_role::producer) == acquire_result::created);
    native_broker broker;
    native_broker::region_handle stale;
    REQUIRE(broker.attach(view.name, stale) == plexus::shm::region_status::ok);
    stale.bind_instance(ring_names::identity_of(stale.bytes()));
    first.release(ring_role::producer);
    REQUIRE_FALSE(view.named());

    REQUIRE(first.acquire(ring_role::producer) == acquire_result::created);
    REQUIRE(stale.hold_slot(plexus::shm::cursor_slot(0)) == plexus::shm::slot_hold::held);
    first.release(ring_role::producer);
    CHECK_FALSE(view.named());
    stale.release_slot(plexus::shm::cursor_slot(0));
    stale = native_broker::region_handle{};
    CHECK_FALSE(sidecar_present(canonical_of(view.name)));
}
