#include "plexus/native/detail/posix_slot_lock.h"

#include <fcntl.h>
#include <unistd.h>
#include <pthread.h>

#include <sys/stat.h>

#include <array>
#include <mutex>
#include <cerrno>
#include <cstdio>
#include <memory>
#include <cstddef>
#include <cinttypes>

namespace plexus::native::detail {

namespace {

// Group or other access refuses it, since whoever can write the directory can remove or replace a lock file in it.
bool private_directory(const struct stat &st, uid_t user) noexcept
{
    return S_ISDIR(st.st_mode) && st.st_uid == user && (st.st_mode & 077) == 0;
}

// O_NOFOLLOW refuses a symlink at the path, which has no trailing slash to make the open follow one, and fstat judges
// what was opened. A concurrent creator's EEXIST is success.
int open_private(const char *dir, uid_t user, struct stat &st) noexcept
{
    constexpr int flags = O_RDONLY | O_DIRECTORY | O_NOFOLLOW | O_CLOEXEC;
    int fd              = ::open(dir, flags);
    if(fd < 0 && errno == ENOENT && (::mkdir(dir, 0700) == 0 || errno == EEXIST))
        fd = ::open(dir, flags);
    if(fd >= 0 && ::fstat(fd, &st) == 0 && private_directory(st, user))
        return fd;
    if(fd >= 0)
        ::close(fd);
    return -1;
}

// Every use lstats the path first, so a directory removed, replaced or opened to others since the last use is never
// trusted again; an operation already running keeps the descriptor it started with.
class directory_cache
{
public:
    // Never destroyed, so a ring closed by a static destructor still finds it.
    static directory_cache &instance() noexcept
    {
        static directory_cache &cache = *new directory_cache();
        return cache;
    }

    std::shared_ptr<const sidecar_directory_fd> current() noexcept
    {
        const std::lock_guard<std::mutex> lock(m_mutex);
        const uid_t user = ::geteuid();
        if(!resolved(user))
            return nullptr;
        struct stat st{};
        if(m_current && ::lstat(m_path.data(), &st) == 0 && private_directory(st, user) && st.st_dev == m_device && st.st_ino == m_inode)
            return m_current;
        m_current.reset();
        if(const int fd = open_private(m_path.data(), user, st); fd >= 0)
        {
            m_device  = st.st_dev;
            m_inode   = st.st_ino;
            m_current = std::make_shared<sidecar_directory_fd>(fd);
        }
        return m_current;
    }

private:
    uid_t m_user;
    ino_t m_inode;
    dev_t m_device;
    std::mutex m_mutex;
    std::size_t m_used;
    std::array<char, 1024> m_path;
    std::shared_ptr<const sidecar_directory_fd> m_current;

    // A fork copies only the forking thread, so the lock is taken before it and released in both processes after it
    // (POSIX pthread_atfork, RATIONALE); the child keeps the inherited descriptor, which every use checks anyway.
    directory_cache() noexcept
            : m_user(0)
            , m_inode(0)
            , m_device(0)
            , m_mutex()
            , m_used(0)
            , m_path()
            , m_current()
    {
        ::pthread_atfork(&lock_for_fork, &unlock_after_fork, &unlock_after_fork);
    }

    static void lock_for_fork() noexcept
    {
        instance().m_mutex.lock();
    }

    static void unlock_after_fork() noexcept
    {
        instance().m_mutex.unlock();
    }

    // The per-user directory follows the effective user.
    bool resolved(uid_t user) noexcept
    {
        if(m_used != 0 && user == m_user)
            return true;
        m_current.reset();
        m_user = user;
        if(!sidecar_directory(m_path, m_used))
            m_used = 0;
        return m_used != 0;
    }
};

}

sidecar_directory_fd::sidecar_directory_fd(int fd) noexcept
        : m_fd(fd)
{
}

sidecar_directory_fd::~sidecar_directory_fd()
{
    ::close(m_fd);
}

int sidecar_directory_fd::get() const noexcept
{
    return m_fd;
}

// The per-user cache directory, not $TMPDIR: $TMPDIR can be redirected, and confstr(3) lets the system remove a temporary
// file unaccessed for three days, which a held lock file never is. The lock files get a never-removed directory of their
// own there, so a sweep reads only lock files.
bool sidecar_directory(std::array<char, 1024> &dir, std::size_t &used) noexcept
{
#if defined(__APPLE__)
    const std::size_t counted = ::confstr(_CS_DARWIN_USER_CACHE_DIR, dir.data(), dir.size());
    if(counted < 2 || counted >= dir.size())
        return false;
    used                  = counted - 1;
    const char *separator = dir[used - 1] == '/' ? "" : "/";
    const int n           = std::snprintf(dir.data() + used, dir.size() - used, "%splexus-locks", separator);
    if(n < 0 || static_cast<std::size_t>(n) >= dir.size() - used)
        return false;
    used += static_cast<std::size_t>(n);
    return true;
#else
    (void)dir;
    (void)used;
    return false;
#endif
}

std::shared_ptr<const sidecar_directory_fd> shared_sidecar_directory() noexcept
{
    return directory_cache::instance().current();
}

// A file per ring instance, so instances made under one name never share a lock domain.
bool sidecar_name(const std::string &canonical, std::uint64_t instance, std::array<char, 1024> &name) noexcept
{
    if(instance == 0)
        return false;
    const int n = std::snprintf(name.data(), name.size(), "%s.%016" PRIx64 ".lk", canonical.c_str() + 1, instance);
    return n >= 0 && static_cast<std::size_t>(n) < name.size();
}

bool sidecar_path(const std::string &canonical, std::uint64_t instance, std::array<char, 1024> &path) noexcept
{
    std::size_t used = 0;
    std::array<char, 1024> name{};
    if(!sidecar_name(canonical, instance, name) || !sidecar_directory(path, used))
        return false;
    const int n = std::snprintf(path.data() + used, path.size() - used, "/%s", name.data());
    return n >= 0 && static_cast<std::size_t>(n) < path.size() - used;
}

}
