#include "bus_notifier.h"
#include "lifetime_rig.h"
#include "retire_steps.h"
#include "sidecar_probe.h"

#include "plexus/shm/slot_liveness.h"
#include "plexus/shm/shm_acquire_result.h"

#include "plexus/native/detail/posix_slot_lock.h"

#include <catch2/catch_test_macros.hpp>

#include <fcntl.h>
#include <unistd.h>

#include <array>
#include <atomic>
#include <string>
#include <cstddef>
#include <cstdint>
#include <utility>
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
using plexus::testing::sidecar_present;

// Where a sidecar lock file carries the slots, the newcomer creates a fresh one, wins every slot on it, proves the
// retired name still maps the ring, removes the name with its own lock file and mints; where the region's own record
// locks carry them, the retirer's hold refuses it the creator slot.
constexpr acquire_result k_newcomer_result = k_sidecar_host ? acquire_result::created : acquire_result::failed;
constexpr acquire_bound k_newcomer_bound   = k_sidecar_host ? acquire_bound::none : acquire_bound::creator_alive;

#if defined(__APPLE__)
using plexus::testing::sidecar_dir;

// An instance no ring draws in practice.
constexpr std::uint64_t k_planted = 0x70'6c'61'6e'74'65'64ull;

std::filesystem::path confstr_dir(int which)
{
    std::array<char, 1024> dir{};
    const std::size_t counted = ::confstr(which, dir.data(), dir.size());
    REQUIRE((counted > 1 && counted <= dir.size()));
    return std::filesystem::path(dir.data());
}

// A lock file planted from outside the protocol, removed when the case ends however it ends.
struct planted_file
{
    explicit planted_file(std::filesystem::path where)
            : path(std::move(where))
            , fd(::open(path.c_str(), O_CREAT | O_EXCL | O_RDWR | O_CLOEXEC, 0600))
    {
        REQUIRE(fd >= 0);
    }

    ~planted_file()
    {
        if(fd >= 0)
            ::close(fd);
        std::error_code ec;
        std::filesystem::remove(path, ec);
    }

    planted_file(const planted_file &)            = delete;
    planted_file &operator=(const planted_file &) = delete;

    std::filesystem::path path;
    int fd;
};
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
        CHECK(std::filesystem::equivalent(file.parent_path(), confstr_dir(_CS_DARWIN_USER_CACHE_DIR)));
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
#endif
