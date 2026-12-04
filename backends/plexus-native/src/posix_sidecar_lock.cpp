#include "plexus/native/detail/posix_slot_lock.h"

#include <fcntl.h>
#include <unistd.h>

#include <sys/stat.h>

#include <array>
#include <cerrno>

namespace plexus::native::detail {

namespace {

using plexus::shm::slot_hold;

constexpr std::uint32_t k_sidecar_attempts = 4;

// O_NOFOLLOW refuses a planted symlink, and an exclusive create never follows one.
bool open_sidecar(const std::string &canonical, sidecar_lock_file &sidecar) noexcept
{
    std::array<char, 1024> path{};
    if(!sidecar_path(canonical, sidecar.instance, path))
        return false;
    constexpr int flags = O_RDWR | O_CLOEXEC | O_NOFOLLOW;
    for(std::uint32_t attempt = 0; attempt < k_sidecar_attempts; ++attempt)
    {
        sidecar.fd = ::open(path.data(), flags | O_CREAT | O_EXCL, 0600);
        if(sidecar.fd >= 0 || errno != EEXIST)
            return sidecar.fd >= 0;
        sidecar.fd = ::open(path.data(), flags);
        if(sidecar.fd >= 0 || errno != ENOENT)
            return sidecar.fd >= 0;
    }
    return false;
}

// The classic lock-file rule: a lock on the descriptor guards the path only while the path still names its inode.
bool sidecar_names_inode(const sidecar_lock_file &sidecar, const std::string &canonical) noexcept
{
    std::array<char, 1024> path{};
    struct stat locked{};
    struct stat named{};
    if(!sidecar_path(canonical, sidecar.instance, path) || ::fstat(sidecar.fd, &locked) != 0 || ::lstat(path.data(), &named) != 0)
        return false;
    return locked.st_dev == named.st_dev && locked.st_ino == named.st_ino;
}

void drop_sidecar(sidecar_lock_file &sidecar) noexcept
{
    ::close(sidecar.fd);
    sidecar.fd = -1;
}

}

slot_hold hold_sidecar_range(sidecar_lock_file &sidecar, const std::string &canonical, std::uint32_t first, std::uint32_t count) noexcept
{
    for(std::uint32_t attempt = 0; attempt < k_sidecar_attempts; ++attempt)
    {
        if(sidecar.fd < 0 && !open_sidecar(canonical, sidecar))
            return slot_hold::unsupported;
        const slot_hold hold = set_record_lock(sidecar.fd, first, count);
        if(hold != slot_hold::held || sidecar_names_inode(sidecar, canonical))
            return hold;
        clear_record_lock(sidecar.fd, first, count);
        drop_sidecar(sidecar);
    }
    return slot_hold::failed;
}

// A free slot is trusted only on the inode the path names: a removed sidecar holds no one's lock.
bool sidecar_slot_locked_elsewhere(sidecar_lock_file &sidecar, const std::string &canonical, std::uint32_t slot) noexcept
{
    for(std::uint32_t attempt = 0; attempt < k_sidecar_attempts; ++attempt)
    {
        if(sidecar.fd < 0 && !open_sidecar(canonical, sidecar))
            return true;
        const record_probe probe = probe_record_lock(sidecar.fd, slot);
        if(probe != record_probe::free || sidecar_names_inode(sidecar, canonical))
            return probe != record_probe::free;
        drop_sidecar(sidecar);
    }
    return true;
}

void close_sidecar(sidecar_lock_file &sidecar, const std::string &canonical) noexcept
{
    if(sidecar.fd < 0)
        return;
    std::array<char, 1024> path{};
    if(sidecar_path(canonical, sidecar.instance, path))
        unlink_unheld(AT_FDCWD, path.data(), sidecar.fd);
    drop_sidecar(sidecar);
}

void unlink_sidecar(const std::string &canonical, std::uint64_t instance) noexcept
{
    std::array<char, 1024> path{};
    if(sidecar_path(canonical, instance, path))
        ::unlink(path.data());
}

}
