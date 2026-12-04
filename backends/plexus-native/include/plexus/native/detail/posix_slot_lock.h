#ifndef HPP_GUARD_PLEXUS_NATIVE_DETAIL_POSIX_SLOT_LOCK_H
#define HPP_GUARD_PLEXUS_NATIVE_DETAIL_POSIX_SLOT_LOCK_H

#include "plexus/shm/slot_liveness.h"

#include <array>
#include <memory>
#include <string>
#include <cstddef>
#include <cstdint>

namespace plexus::native::detail {

// Where the host's shared-memory descriptors take no record lock, a region's slot locks live on its sidecar lock file,
// which the first slot call that needs it opens; `instance` names the ring instance whose lock file this is.
struct sidecar_lock_file
{
    int fd                 = -1;
    std::uint64_t instance = 0;
};

enum class record_probe : std::uint8_t
{
    free,
    held,
    unsupported,
};

plexus::shm::slot_hold set_record_lock(int fd, std::uint32_t first, std::uint32_t count) noexcept;

void clear_record_lock(int fd, std::uint32_t first, std::uint32_t count) noexcept;

// Reports only a lock another open file description holds.
record_probe probe_record_lock(int fd, std::uint32_t slot) noexcept;

// `canonical` is the region's broker name.
plexus::shm::slot_hold hold_slot_lock(int region_fd, sidecar_lock_file &sidecar, const std::string &canonical, std::uint32_t slot) noexcept;

void release_slot_lock(int region_fd, const sidecar_lock_file &sidecar, std::uint32_t slot) noexcept;

// True as well when the host offers no proof, so a caller never declares a holder dead without one.
bool slot_locked_elsewhere(int region_fd, sidecar_lock_file &sidecar, const std::string &canonical, std::uint32_t slot) noexcept;

// Every slot in one lock over their byte range, so it is held only when no other description holds any of them.
plexus::shm::slot_hold hold_all_slot_locks(int region_fd, sidecar_lock_file &sidecar, const std::string &canonical) noexcept;

void release_all_slot_locks(int region_fd, const sidecar_lock_file &sidecar) noexcept;

// A lock or probe on the sidecar, retried on a freshly opened file while the path no longer names the locked one.
plexus::shm::slot_hold hold_sidecar_range(sidecar_lock_file &sidecar, const std::string &canonical, std::uint32_t first, std::uint32_t count) noexcept;

bool sidecar_slot_locked_elsewhere(sidecar_lock_file &sidecar, const std::string &canonical, std::uint32_t slot) noexcept;

// The lock files' own directory, without a trailing slash.
bool sidecar_directory(std::array<char, 1024> &dir, std::size_t &used) noexcept;

// An open descriptor on the lock files' directory, closed by its last owner.
class sidecar_directory_fd
{
public:
    explicit sidecar_directory_fd(int fd) noexcept;

    ~sidecar_directory_fd();

    sidecar_directory_fd(const sidecar_directory_fd &)            = delete;
    sidecar_directory_fd &operator=(const sidecar_directory_fd &) = delete;

    int get() const noexcept;

private:
    int m_fd;
};

// Opened once per process and shared, and created with mode 0700 when absent. Each call first checks that the path still
// names that directory and that it is still private to the user, and opens the path afresh when it names another; null
// where the host keeps no lock files or the path does not name a directory the user owns that no one else can reach.
std::shared_ptr<const sidecar_directory_fd> shared_sidecar_directory() noexcept;

bool sidecar_name(const std::string &canonical, std::uint64_t instance, std::array<char, 1024> &name) noexcept;

bool sidecar_path(const std::string &canonical, std::uint64_t instance, std::array<char, 1024> &path) noexcept;

bool sidecar_names_inode(int dir_fd, const char *name, int fd) noexcept;

// Every closing handle tries the removal, so whichever holder closes last removes the file.
void close_sidecar(sidecar_lock_file &sidecar, const std::string &canonical) noexcept;

// Removes the ring instance's sidecar lock file where the host uses one.
void unlink_sidecar(const std::string &canonical, std::uint64_t instance) noexcept;

// Unlinks `name` only while `fd`, open on it, holds every slot, so no other description holds any, and the name still
// names the locked inode. The caller closes `fd` next, so nothing runs under the hold after the unlink.
void unlink_unheld(int dir_fd, const char *name, int fd) noexcept;

// Removes every lock file of the region's name that no holder has, each under unlink_unheld's proof.
void sweep_sidecars(const std::string &canonical) noexcept;

}

#endif
