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

// The lock directory, opened for one slot operation, and the ring instance's lock file name in it.
class sidecar_place
{
public:
    sidecar_place(const std::string &canonical, std::uint64_t instance) noexcept
            : m_dir(-1)
            , m_name()
    {
        if(sidecar_name(canonical, instance, m_name))
            m_dir = open_sidecar_directory();
    }

    ~sidecar_place()
    {
        if(m_dir >= 0)
            ::close(m_dir);
    }

    sidecar_place(const sidecar_place &)            = delete;
    sidecar_place &operator=(const sidecar_place &) = delete;

    int dir() const noexcept
    {
        return m_dir;
    }

    const char *name() const noexcept
    {
        return m_name.data();
    }

private:
    int m_dir;
    std::array<char, 1024> m_name;
};

// O_NOFOLLOW refuses a planted symlink, and an exclusive create never follows one.
bool open_sidecar(const sidecar_place &place, sidecar_lock_file &sidecar) noexcept
{
    constexpr int flags = O_RDWR | O_CLOEXEC | O_NOFOLLOW;
    for(std::uint32_t attempt = 0; attempt < k_sidecar_attempts; ++attempt)
    {
        sidecar.fd = ::openat(place.dir(), place.name(), flags | O_CREAT | O_EXCL, 0600);
        if(sidecar.fd >= 0 || errno != EEXIST)
            return sidecar.fd >= 0;
        sidecar.fd = ::openat(place.dir(), place.name(), flags);
        if(sidecar.fd >= 0 || errno != ENOENT)
            return sidecar.fd >= 0;
    }
    return false;
}

void drop_sidecar(sidecar_lock_file &sidecar) noexcept
{
    ::close(sidecar.fd);
    sidecar.fd = -1;
}

}

// The classic lock-file rule: a lock on the descriptor guards the path only while the path still names its inode.
bool sidecar_names_inode(int dir_fd, const char *name, int fd) noexcept
{
    struct stat locked{};
    struct stat named{};
    if(::fstat(fd, &locked) != 0 || ::fstatat(dir_fd, name, &named, AT_SYMLINK_NOFOLLOW) != 0)
        return false;
    return locked.st_dev == named.st_dev && locked.st_ino == named.st_ino;
}

slot_hold hold_sidecar_range(sidecar_lock_file &sidecar, const std::string &canonical, std::uint32_t first, std::uint32_t count) noexcept
{
    const sidecar_place place{canonical, sidecar.instance};
    if(place.dir() < 0)
        return slot_hold::unsupported;
    for(std::uint32_t attempt = 0; attempt < k_sidecar_attempts; ++attempt)
    {
        if(sidecar.fd < 0 && !open_sidecar(place, sidecar))
            return slot_hold::unsupported;
        const slot_hold hold = set_record_lock(sidecar.fd, first, count);
        if(hold != slot_hold::held || sidecar_names_inode(place.dir(), place.name(), sidecar.fd))
            return hold;
        clear_record_lock(sidecar.fd, first, count);
        drop_sidecar(sidecar);
    }
    return slot_hold::failed;
}

// A free slot is trusted only on the inode the path names: a removed sidecar holds no one's lock.
bool sidecar_slot_locked_elsewhere(sidecar_lock_file &sidecar, const std::string &canonical, std::uint32_t slot) noexcept
{
    const sidecar_place place{canonical, sidecar.instance};
    if(place.dir() < 0)
        return true;
    for(std::uint32_t attempt = 0; attempt < k_sidecar_attempts; ++attempt)
    {
        if(sidecar.fd < 0 && !open_sidecar(place, sidecar))
            return true;
        const record_probe probe = probe_record_lock(sidecar.fd, slot);
        if(probe != record_probe::free || sidecar_names_inode(place.dir(), place.name(), sidecar.fd))
            return probe != record_probe::free;
        drop_sidecar(sidecar);
    }
    return true;
}

void close_sidecar(sidecar_lock_file &sidecar, const std::string &canonical) noexcept
{
    if(sidecar.fd < 0)
        return;
    const sidecar_place place{canonical, sidecar.instance};
    if(place.dir() >= 0)
        unlink_unheld(place.dir(), place.name(), sidecar.fd);
    drop_sidecar(sidecar);
}

void unlink_sidecar(const std::string &canonical, std::uint64_t instance) noexcept
{
    const sidecar_place place{canonical, instance};
    if(place.dir() >= 0)
        ::unlinkat(place.dir(), place.name(), 0);
}

}
