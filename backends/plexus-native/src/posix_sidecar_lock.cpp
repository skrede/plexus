#include "plexus/native/detail/posix_slot_lock.h"

#include <fcntl.h>
#include <unistd.h>

#include <sys/stat.h>

#include <array>
#include <cerrno>
#include <cstdio>
#include <cstddef>
#include <cinttypes>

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
        sidecar.fd      = ::open(path.data(), flags | O_CREAT | O_EXCL, 0600);
        sidecar.created = sidecar.fd >= 0;
        if(sidecar.created || errno != EEXIST)
            return sidecar.created;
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
    sidecar.fd      = -1;
    sidecar.created = false;
}

}

// The sidecar lives in the per-user cache directory, which only a safe boot clears: $TMPDIR can be redirected, and the
// confstr man page lets the system remove a temporary-directory file not accessed for three days, which a lock file never
// is, even while held. A crash-left sidecar of a name no one acquires again stays until that safe boot, and a reboot
// ends every region it could guard.
bool sidecar_directory(std::array<char, 1024> &dir, std::size_t &used) noexcept
{
#if defined(__APPLE__)
    const std::size_t counted = ::confstr(_CS_DARWIN_USER_CACHE_DIR, dir.data(), dir.size());
    if(counted < 2 || counted >= dir.size())
        return false;
    used = counted - 1;
    if(dir[used - 1] != '/')
        dir[used++] = '/';
    dir[used] = '\0';
    return true;
#else
    (void)dir;
    (void)used;
    return false;
#endif
}

// A file per ring instance, so instances made under one name never share a lock domain.
bool sidecar_path(const std::string &canonical, std::uint64_t instance, std::array<char, 1024> &path) noexcept
{
    std::size_t used = 0;
    if(instance == 0 || !sidecar_directory(path, used))
        return false;
    const int n = std::snprintf(path.data() + used, path.size() - used, "%s.%016" PRIx64 ".lk", canonical.c_str() + 1, instance);
    return n >= 0 && static_cast<std::size_t>(n) < path.size() - used;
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
    if(sidecar.created && set_record_lock(sidecar.fd, 0, plexus::shm::k_liveness_slots) == slot_hold::held && sidecar_names_inode(sidecar, canonical))
        unlink_sidecar(canonical, sidecar.instance);
    drop_sidecar(sidecar);
}

void unlink_sidecar(const std::string &canonical, std::uint64_t instance) noexcept
{
    std::array<char, 1024> path{};
    if(sidecar_path(canonical, instance, path))
        ::unlink(path.data());
}

}
