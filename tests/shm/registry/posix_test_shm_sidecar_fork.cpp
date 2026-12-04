#include "sidecar_probe.h"
#include "xproc_process.h"

#include "plexus/shm/slot_liveness.h"

#include "plexus/native/detail/posix_slot_lock.h"

#include "plexus/testing/platform.h"

#include <catch2/catch_test_macros.hpp>

#include <unistd.h>

#include <atomic>
#include <chrono>
#include <string>
#include <thread>
#include <vector>
#include <cstdint>
#include <optional>

namespace {

using plexus::shm::slot_hold;
using plexus::testing::process_id;
using plexus::testing::canonical_of;
using plexus::testing::k_sidecar_host;
using plexus::native::detail::close_sidecar;
using plexus::native::detail::sidecar_lock_file;
using plexus::native::detail::clear_record_lock;
using plexus::native::detail::hold_sidecar_range;
using plexus::native::detail::shared_sidecar_directory;

constexpr std::uint32_t k_users = 3;
constexpr std::uint64_t k_forks = 100;

constexpr std::chrono::milliseconds k_child_bound{5000};

// Threads that keep the process's lock-directory cache busy, so a fork lands while one of them holds its lock. The
// cache is made first, so no fork lands in its one-time construction.
class busy_cache
{
public:
    busy_cache()
            : m_stop(false)
            , m_users()
    {
        shared_sidecar_directory();
        for(std::uint32_t i = 0; i < k_users; ++i)
            m_users.emplace_back([this] { use(); });
    }

    ~busy_cache()
    {
        m_stop.store(true, std::memory_order_relaxed);
        for(std::thread &user : m_users)
            user.join();
    }

    busy_cache(const busy_cache &)            = delete;
    busy_cache &operator=(const busy_cache &) = delete;

private:
    std::atomic<bool> m_stop;
    std::vector<std::thread> m_users;

    void use() noexcept
    {
        while(!m_stop.load(std::memory_order_relaxed))
            shared_sidecar_directory();
    }
};

// The child's slot operation goes through the cache; it exits 0 when the operation answers as the host's lock files do.
void slot_operation_and_exit(const std::string &canonical, std::uint64_t instance)
{
    sidecar_lock_file sidecar{-1, instance};
    const slot_hold hold = hold_sidecar_range(sidecar, canonical, 0, 1);
    if(hold == slot_hold::held)
        clear_record_lock(sidecar.fd, 0, 1);
    close_sidecar(sidecar, canonical);
    ::_exit(hold == (k_sidecar_host ? slot_hold::held : slot_hold::unsupported) ? 0 : 1);
}

// A child still running at the bound is killed and reported as -1, so a hang fails the case instead of stalling it.
std::int32_t reap_within_bound(pid_t child)
{
    const std::optional<std::int32_t> status = plexus::testing::detail::xproc_reap_within(child, k_child_bound);
    if(status)
        return *status;
    plexus::testing::detail::xproc_terminate(child);
    plexus::testing::detail::xproc_reap(child);
    return -1;
}

}

// A fork copies only the forking thread, so a lock another thread holds at the fork stays held in the child.
TEST_CASE("sidecar_fork a child forked while other threads use the lock directory makes a slot operation", "[shm][sidecar_fork]")
{
    const std::string canonical = canonical_of("sidecar_fork." + std::to_string(process_id()));
    const busy_cache busy;
    for(std::uint64_t instance = 1; instance <= k_forks; ++instance)
    {
        const pid_t child = ::fork();
        REQUIRE(child >= 0);
        if(child == 0)
            slot_operation_and_exit(canonical, instance);
        INFO("fork " << instance << " of " << k_forks);
        REQUIRE(reap_within_bound(child) == 0);
    }
}
