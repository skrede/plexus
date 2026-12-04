#include "plexus/native/detail/posix_slot_lock.h"

#include <unistd.h>

#include <array>
#include <cstdio>
#include <cstddef>
#include <cinttypes>

namespace plexus::native::detail {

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

}
