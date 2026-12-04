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

bool owned_directory(const struct stat &st) noexcept
{
    return S_ISDIR(st.st_mode) && st.st_uid == ::geteuid();
}

// A concurrent creator's EEXIST is success; the caller judges whatever the path then names.
bool find_or_make(const char *dir, struct stat &st) noexcept
{
    if(::lstat(dir, &st) == 0)
        return true;
    if(errno != ENOENT || (::mkdir(dir, 0700) != 0 && errno != EEXIST))
        return false;
    return ::lstat(dir, &st) == 0;
}

}

// The lock files live in the per-user cache directory, which only a safe boot clears: $TMPDIR can be redirected, and the
// confstr man page lets the system remove a temporary-directory file not accessed for three days, which a lock file never
// is, even while held. They get a directory of their own there, never removed, so a sweep reads only lock files. A
// crash-left lock file of a name no one acquires again stays until that safe boot, and a reboot ends every region it could guard.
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

// lstat refuses a planted symlink or another user's directory before the open, O_NOFOLLOW a symlink swapped in after it,
// and fstat judges what was opened. The path has no trailing slash, which would make all three follow a symlink.
int open_sidecar_directory() noexcept
{
    std::array<char, 1024> dir{};
    std::size_t used = 0;
    struct stat st{};
    if(!sidecar_directory(dir, used) || !find_or_make(dir.data(), st) || !owned_directory(st))
        return -1;
    const int fd = ::open(dir.data(), O_RDONLY | O_DIRECTORY | O_NOFOLLOW | O_CLOEXEC);
    if(fd >= 0 && ::fstat(fd, &st) == 0 && owned_directory(st))
        return fd;
    if(fd >= 0)
        ::close(fd);
    return -1;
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
