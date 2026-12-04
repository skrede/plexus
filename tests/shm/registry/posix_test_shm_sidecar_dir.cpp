#include "bus_notifier.h"
#include "lifetime_rig.h"
#include "sidecar_probe.h"

#include "plexus/shm/shm_acquire_result.h"

#include "plexus/testing/platform.h"

#include <catch2/catch_test_macros.hpp>

#include <unistd.h>

#include <sys/stat.h>

#include <string>
#include <filesystem>
#include <system_error>

#if defined(__APPLE__)
namespace {

using plexus::shm::ring_role;
using plexus::shm::acquire_bound;
using plexus::shm::acquire_result;
using plexus::testing::wake_bus;
using plexus::testing::ring_view;
using plexus::testing::process_id;
using plexus::testing::ring_holder;
using plexus::testing::sidecar_dir;
using plexus::testing::lifetime_fqn;
using plexus::testing::canonical_of;
using plexus::testing::sidecar_file;

// The user's lock directory moves aside for the case and comes back however the case ends; `spare` is a path beside it
// that the case may use. The cases run serially, so no other test holds a lock file in the moved directory.
class lock_dir_aside
{
public:
    lock_dir_aside()
            : m_path(sidecar_dir())
            , m_spare(m_path.string() + ".spare." + std::to_string(process_id()))
            , m_aside(m_path.string() + ".aside." + std::to_string(process_id()))
    {
        ::mkdir(m_path.c_str(), 0700);
        REQUIRE(::rename(m_path.c_str(), m_aside.c_str()) == 0);
    }

    ~lock_dir_aside()
    {
        std::error_code ec;
        std::filesystem::remove_all(m_path, ec);
        std::filesystem::remove_all(m_spare, ec);
        ::rename(m_aside.c_str(), m_path.c_str());
    }

    lock_dir_aside(const lock_dir_aside &)            = delete;
    lock_dir_aside &operator=(const lock_dir_aside &) = delete;

    const std::filesystem::path &path() const noexcept
    {
        return m_path;
    }

    const std::filesystem::path &spare() const noexcept
    {
        return m_spare;
    }

private:
    std::filesystem::path m_path;
    std::filesystem::path m_spare;
    std::filesystem::path m_aside;
};

void make_dir(const std::filesystem::path &dir, mode_t mode)
{
    REQUIRE(::mkdir(dir.c_str(), 0700) == 0);
    REQUIRE(::chmod(dir.c_str(), mode) == 0);
}

// A mint needs its creator slot, and a refused lock directory carries no slot.
void require_refused(const char *tag, const std::filesystem::path &dir)
{
    wake_bus bus;
    ring_view view{lifetime_fqn(tag)};
    ring_holder producer{bus, view.fqn};
    CHECK(producer.acquire(ring_role::producer) == acquire_result::failed);
    CHECK(producer.last_bound() == acquire_bound::liveness);
    CHECK(std::filesystem::is_empty(dir));
}

// The producer's release removes its lock file, so the directory is empty again on return; `bypassed` stays empty.
void require_minted(const char *tag, const std::filesystem::path &dir, const std::filesystem::path &bypassed = {})
{
    wake_bus bus;
    ring_view view{lifetime_fqn(tag)};
    ring_holder producer{bus, view.fqn};
    REQUIRE(producer.acquire(ring_role::producer) == acquire_result::created);
    CHECK(std::filesystem::exists(sidecar_file(canonical_of(view.name), producer.bound_identity())));
    struct stat st{};
    REQUIRE(::lstat(dir.c_str(), &st) == 0);
    CHECK(S_ISDIR(st.st_mode));
    CHECK((st.st_mode & 077) == 0);
    CHECK((bypassed.empty() || std::filesystem::is_empty(bypassed)));
    producer.release(ring_role::producer);
}

}

TEST_CASE("sidecar_dir a lock directory its group can reach is refused", "[shm][sidecar_dir]")
{
    const lock_dir_aside aside;
    make_dir(aside.path(), 0750);
    require_refused("group_reach", aside.path());
}

TEST_CASE("sidecar_dir a lock directory others can reach is refused", "[shm][sidecar_dir]")
{
    const lock_dir_aside aside;
    make_dir(aside.path(), 0705);
    require_refused("other_reach", aside.path());
}

TEST_CASE("sidecar_dir a lock directory its group can reach only after its first use is refused", "[shm][sidecar_dir]")
{
    const lock_dir_aside aside;
    require_minted("group_later_first", aside.path());
    REQUIRE(::chmod(aside.path().c_str(), 0770) == 0);
    require_refused("group_later", aside.path());
}

TEST_CASE("sidecar_dir a symlink in place of the lock directory is refused", "[shm][sidecar_dir]")
{
    const lock_dir_aside aside;
    make_dir(aside.spare(), 0700);
    REQUIRE(::symlink(aside.spare().c_str(), aside.path().c_str()) == 0);
    require_refused("symlink", aside.spare());
}

TEST_CASE("sidecar_dir a symlink put in place of the lock directory after its first use is refused, even to that directory", "[shm][sidecar_dir]")
{
    const lock_dir_aside aside;
    require_minted("symlink_later_first", aside.path());
    REQUIRE(::rename(aside.path().c_str(), aside.spare().c_str()) == 0);
    REQUIRE(::symlink(aside.spare().c_str(), aside.path().c_str()) == 0);
    require_refused("symlink_later", aside.spare());
}

TEST_CASE("sidecar_dir a lock directory removed after its first use is made again, private to the user", "[shm][sidecar_dir]")
{
    const lock_dir_aside aside;
    require_minted("removed_first", aside.path());
    REQUIRE(::rmdir(aside.path().c_str()) == 0);
    require_minted("removed", aside.path());
}

TEST_CASE("sidecar_dir a lock directory replaced after its first use is followed to its replacement", "[shm][sidecar_dir]")
{
    const lock_dir_aside aside;
    require_minted("replaced_first", aside.path());
    REQUIRE(::rename(aside.path().c_str(), aside.spare().c_str()) == 0);
    make_dir(aside.path(), 0700);
    require_minted("replaced", aside.path(), aside.spare());
}
#endif
