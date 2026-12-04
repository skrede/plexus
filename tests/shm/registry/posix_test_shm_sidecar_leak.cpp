#include "bus_notifier.h"
#include "lifetime_rig.h"
#include "retire_steps.h"
#include "sidecar_probe.h"

#include "plexus/shm/detail/shm_ring_names.h"

#include "plexus/shm/slot_liveness.h"
#include "plexus/shm/shm_acquire_result.h"

#include "plexus/native/detail/posix_slot_lock.h"

#include <catch2/catch_test_macros.hpp>

#include <array>
#include <atomic>
#include <string>
#include <cstdint>
#include <filesystem>
#include <system_error>

namespace {

using plexus::shm::ring_role;
using plexus::shm::acquire_bound;
using plexus::shm::acquire_result;
using plexus::testing::wake_bus;
using plexus::testing::ring_view;
using plexus::testing::ring_holder;
using plexus::testing::lifetime_fqn;
using plexus::testing::canonical_of;
using plexus::testing::sidecar_file;
using plexus::testing::remove_sidecar;
using plexus::testing::k_sidecar_host;
using plexus::testing::native_broker;
using plexus::testing::sidecar_present;
using plexus::shm::detail::ring_names;

// Where a sidecar lock file carries the slots, the newcomer creates a fresh one, wins every slot on it, proves the
// retired name still maps the ring, removes the name with its own lock file and mints; where the region's own record
// locks carry them, the retirer's hold refuses it the creator slot.
constexpr acquire_result k_newcomer_result = k_sidecar_host ? acquire_result::created : acquire_result::failed;
constexpr acquire_bound k_newcomer_bound   = k_sidecar_host ? acquire_bound::none : acquire_bound::creator_alive;

#if defined(__APPLE__)
using plexus::testing::sidecar_dir;
using plexus::testing::confstr_dir;
using plexus::testing::planted_file;

// An instance no ring draws in practice.
constexpr std::uint64_t k_planted = 0x70'6c'61'6e'74'65'64ull;

std::filesystem::path lock_dir()
{
    return confstr_dir(_CS_DARWIN_USER_CACHE_DIR) / "plexus-locks";
}
#endif

}

// No remover deletes a guard before the name it guards, so the lock file here is deleted from outside the protocol.
TEST_CASE("sidecar_leak a newcomer that finds a retiring ring's sidecar deleted from outside leaves no sidecar behind", "[shm][sidecar_leak]")
{
    wake_bus bus;
    ring_view retirer{lifetime_fqn("sidecar_leak")};
    const std::string canonical = canonical_of(retirer.name);
    plexus::testing::leave_retire_to(retirer, bus);
    plexus::testing::retire_holding(retirer);
    REQUIRE(sidecar_present(canonical) == k_sidecar_host);
    remove_sidecar(canonical, retirer.ring.header().identity.load(std::memory_order_relaxed));
    {
        ring_holder newcomer{bus, retirer.fqn};
        REQUIRE(newcomer.acquire(ring_role::producer) == k_newcomer_result);
        CHECK(newcomer.last_bound() == k_newcomer_bound);
        newcomer.release(ring_role::producer);
    }

    retirer.control.unlink_name();
    retirer.control.release_all_slots();
    retirer.unmap();
    CHECK_FALSE(retirer.named());
    CHECK_FALSE(sidecar_present(canonical));
}

TEST_CASE("sidecar_leak a held ring keeps its sidecar lock file in the per-user cache directory and removes it at retire", "[shm][sidecar_leak]")
{
    wake_bus bus;
    ring_view view{lifetime_fqn("sidecar_dir")};
    const std::string canonical = canonical_of(view.name);
    {
        ring_holder producer{bus, view.fqn};
        REQUIRE(producer.acquire(ring_role::producer) == acquire_result::created);
        CHECK(sidecar_present(canonical) == k_sidecar_host);
#if defined(__APPLE__)
        const std::filesystem::path file = sidecar_file(canonical, producer.bound_identity());
        std::error_code ec;
        CHECK(std::filesystem::equivalent(file.parent_path(), lock_dir(), ec));
        CHECK_FALSE(std::filesystem::exists(confstr_dir(_CS_DARWIN_USER_TEMP_DIR) / file.filename()));
#endif
        producer.release(ring_role::producer);
    }

    CHECK_FALSE(view.named());
    CHECK_FALSE(sidecar_present(canonical));
}

#if defined(__APPLE__)
TEST_CASE("sidecar_leak a fresh create of a name removes the lock files of that name no holder has", "[shm][sidecar_leak]")
{
    wake_bus bus;
    ring_view view{lifetime_fqn("sweep_create")};
    const std::string canonical = canonical_of(view.name);
    const planted_file instance{sidecar_file(canonical, k_planted)};
    const planted_file legacy{sidecar_dir() / (canonical.substr(1) + ".lk")};
    {
        ring_holder producer{bus, view.fqn};
        REQUIRE(producer.acquire(ring_role::producer) == acquire_result::created);
        CHECK_FALSE(std::filesystem::exists(instance.path));
        CHECK_FALSE(std::filesystem::exists(legacy.path));
        producer.release(ring_role::producer);
    }
    CHECK_FALSE(sidecar_present(canonical));
}

TEST_CASE("sidecar_leak a bare unlink of a name removes the lock files of that name no holder has", "[shm][sidecar_leak]")
{
    ring_view view{lifetime_fqn("sweep_unlink")};
    const std::string canonical = canonical_of(view.name);
    const planted_file instance{sidecar_file(canonical, k_planted)};
    view.broker.unlink(view.name);
    CHECK_FALSE(std::filesystem::exists(instance.path));
    CHECK_FALSE(sidecar_present(canonical));
}

TEST_CASE("sidecar_leak a lock file whose slot a live holder has survives a fresh create of its name", "[shm][sidecar_leak]")
{
    wake_bus bus;
    ring_view view{lifetime_fqn("sweep_held")};
    const std::string canonical = canonical_of(view.name);
    const planted_file held{sidecar_file(canonical, k_planted)};
    REQUIRE(plexus::native::detail::set_record_lock(held.fd, plexus::shm::cursor_slot(0), 1) == plexus::shm::slot_hold::held);
    {
        ring_holder producer{bus, view.fqn};
        REQUIRE(producer.acquire(ring_role::producer) == acquire_result::created);
        producer.release(ring_role::producer);
    }
    CHECK(std::filesystem::exists(held.path));
}

TEST_CASE("sidecar_leak the last of two holders of a retired instance to close removes its lock file", "[shm][sidecar_leak]")
{
    wake_bus bus;
    ring_view view{lifetime_fqn("last_closer")};
    ring_holder first{bus, view.fqn};
    REQUIRE(first.acquire(ring_role::producer) == acquire_result::created);
    native_broker broker;
    std::array<native_broker::region_handle, 2> stale;
    for(native_broker::region_handle &handle : stale)
    {
        REQUIRE(broker.attach(view.name, handle) == plexus::shm::region_status::ok);
        handle.bind_instance(ring_names::identity_of(handle.bytes()));
    }
    first.release(ring_role::producer);
    REQUIRE_FALSE(view.named());

    const std::filesystem::path file = sidecar_file(canonical_of(view.name), ring_names::identity_of(stale[0].bytes()));
    REQUIRE(stale[0].hold_slot(plexus::shm::cursor_slot(0)) == plexus::shm::slot_hold::held);
    REQUIRE(std::filesystem::exists(file));
    REQUIRE(stale[1].hold_slot(plexus::shm::cursor_slot(1)) == plexus::shm::slot_hold::held);
    stale[0] = native_broker::region_handle{};
    CHECK(std::filesystem::exists(file));
    stale[1] = native_broker::region_handle{};
    CHECK_FALSE(std::filesystem::exists(file));
}

TEST_CASE("sidecar_leak the lock files live in a directory of their own, and a sweep leaves the cache directory alone", "[shm][sidecar_leak]")
{
    wake_bus bus;
    ring_view view{lifetime_fqn("lock_dir")};
    const std::string canonical = canonical_of(view.name);
    const planted_file foreign{confstr_dir(_CS_DARWIN_USER_CACHE_DIR) / sidecar_file(canonical, k_planted).filename()};
    {
        ring_holder producer{bus, view.fqn};
        REQUIRE(producer.acquire(ring_role::producer) == acquire_result::created);
        const std::filesystem::path file = sidecar_file(canonical, producer.bound_identity());
        std::error_code ec;
        CHECK(std::filesystem::exists(file));
        CHECK(std::filesystem::equivalent(file.parent_path(), lock_dir(), ec));
        producer.release(ring_role::producer);
    }
    CHECK(std::filesystem::exists(foreign.path));
}
#endif
