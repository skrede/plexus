#include "plexus/native/detail/posix_slot_lock.h"

#include <fcntl.h>
#include <dirent.h>
#include <unistd.h>

#include <sys/stat.h>

#include <array>
#include <memory>
#include <string>
#include <cstddef>
#include <string_view>

namespace plexus::native::detail {

namespace {

struct directory_closer
{
    void operator()(DIR *dir) const noexcept
    {
        ::closedir(dir);
    }
};

bool lower_hex(std::string_view digits) noexcept
{
    for(const char c : digits)
        if((c < '0' || c > '9') && (c < 'a' || c > 'f'))
            return false;
    return true;
}

// The name-keyed `<base>.lk`, or a ring instance's `<base>.` + 16 lowercase hex digits + `.lk`.
bool names_lock_file(std::string_view entry, std::string_view base) noexcept
{
    if(!entry.starts_with(base))
        return false;
    const std::string_view rest = entry.substr(base.size());
    if(rest == ".lk")
        return true;
    return rest.size() == 20 && rest.front() == '.' && rest.ends_with(".lk") && lower_hex(rest.substr(1, 16));
}

// The creator's own removal proof: every slot in one lock, so no other description holds any, and the path still names
// the locked inode. Nothing runs under the hold after the unlink.
void remove_unheld(int dir_fd, const char *name) noexcept
{
    const int fd = ::openat(dir_fd, name, O_RDWR | O_CLOEXEC | O_NOFOLLOW);
    if(fd < 0)
        return;
    struct stat locked{};
    struct stat named{};
    if(set_record_lock(fd, 0, plexus::shm::k_liveness_slots) == plexus::shm::slot_hold::held && ::fstat(fd, &locked) == 0 && ::fstatat(dir_fd, name, &named, AT_SYMLINK_NOFOLLOW) == 0 &&
       locked.st_dev == named.st_dev && locked.st_ino == named.st_ino)
        ::unlinkat(dir_fd, name, 0);
    ::close(fd);
}

}

void sweep_sidecars(const std::string &canonical) noexcept
{
    std::array<char, 1024> dir{};
    std::size_t used = 0;
    if(!sidecar_directory(dir, used))
        return;
    const int dir_fd = ::open(dir.data(), O_RDONLY | O_DIRECTORY | O_CLOEXEC);
    if(dir_fd < 0)
        return;
    const std::unique_ptr<DIR, directory_closer> entries{::fdopendir(dir_fd)};
    if(!entries)
    {
        ::close(dir_fd);
        return;
    }
    const std::string_view base = std::string_view(canonical).substr(1);
    while(const dirent *entry = ::readdir(entries.get()))
        if(names_lock_file(entry->d_name, base))
            remove_unheld(::dirfd(entries.get()), entry->d_name);
}

}
