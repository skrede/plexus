#ifndef HPP_GUARD_TESTS_SHM_COMMON_SIDECAR_PROBE_H
#define HPP_GUARD_TESTS_SHM_COMMON_SIDECAR_PROBE_H

#include "plexus/native/shm_error.h"

#include "plexus/native/detail/posix_slot_lock.h"
#include "plexus/native/detail/posix_shm_status.h"

#include <catch2/catch_test_macros.hpp>

#include <fcntl.h>
#include <unistd.h>

#include <sys/stat.h>

#include <array>
#include <string>
#include <cstddef>
#include <cstdint>
#include <utility>
#include <filesystem>
#include <system_error>

namespace plexus::testing {

// Where a sidecar lock file carries a region's slots; elsewhere the region's own record locks carry them.
#if defined(__APPLE__)
inline constexpr bool k_sidecar_host = true;
#else
inline constexpr bool k_sidecar_host = false;
#endif

// Empty where no sidecar lock file carries the slots.
inline std::filesystem::path sidecar_file(const std::string &canonical, std::uint64_t instance)
{
    std::array<char, 1024> path{};
    if(!plexus::native::detail::sidecar_path(canonical, instance, path))
        return {};
    return std::filesystem::path(path.data());
}

#if defined(__APPLE__)
inline std::filesystem::path confstr_dir(int which)
{
    std::array<char, 1024> dir{};
    const std::size_t counted = ::confstr(which, dir.data(), dir.size());
    REQUIRE((counted > 1 && counted <= dir.size()));
    return std::filesystem::path(dir.data());
}

// Makes the lock directory as the library would, so a plant may come before the library's first lock file.
inline int plant(const std::filesystem::path &path)
{
    ::mkdir(path.parent_path().c_str(), 0700);
    return ::open(path.c_str(), O_CREAT | O_EXCL | O_RDWR | O_CLOEXEC, 0600);
}

// A lock file planted from outside the protocol, removed when the case ends however it ends.
struct planted_file
{
    explicit planted_file(std::filesystem::path where)
            : path(std::move(where))
            , fd(plant(path))
    {
        REQUIRE(fd >= 0);
    }

    ~planted_file()
    {
        if(fd >= 0)
            ::close(fd);
        std::error_code ec;
        std::filesystem::remove(path, ec);
    }

    planted_file(const planted_file &)            = delete;
    planted_file &operator=(const planted_file &) = delete;

    std::filesystem::path path;
    int fd;
};
#endif

inline std::filesystem::path sidecar_dir()
{
    std::array<char, 1024> dir{};
    std::size_t used = 0;
    const bool found = plexus::native::detail::sidecar_directory(dir, used);
    REQUIRE(found == k_sidecar_host);
    return found ? std::filesystem::path(dir.data()) : std::filesystem::path{};
}

// Any lock file of the name: the name-keyed one or a ring instance's.
inline bool sidecar_present(const std::string &canonical)
{
    const std::filesystem::path dir = sidecar_dir();
    if(dir.empty())
        return false;
    const std::string base = canonical.substr(1) + ".";
    std::error_code ec;
    std::filesystem::directory_iterator entries(dir, ec);
    REQUIRE((!ec || ec == std::errc::no_such_file_or_directory));
    for(const std::filesystem::directory_entry &entry : entries)
    {
        const std::string file = entry.path().filename().string();
        if(file.starts_with(base) && file.ends_with(".lk"))
            return true;
    }
    return false;
}

// Zero where no sidecar lock file is present.
inline std::uint64_t sidecar_inode(const std::string &canonical, std::uint64_t instance)
{
    const std::filesystem::path file = sidecar_file(canonical, instance);
    struct stat st{};
    return !file.empty() && ::stat(file.c_str(), &st) == 0 ? static_cast<std::uint64_t>(st.st_ino) : 0;
}

// The removal from outside the protocol, whoever holds the file.
inline bool remove_sidecar(const std::string &canonical, std::uint64_t instance, std::error_code &ec)
{
    const std::filesystem::path file = sidecar_file(canonical, instance);
    return !file.empty() && std::filesystem::remove(file, ec);
}

inline bool remove_sidecar(const std::string &canonical, std::uint64_t instance)
{
    const std::filesystem::path file = sidecar_file(canonical, instance);
    return !file.empty() && std::filesystem::remove(file);
}

inline std::string canonical_of(const std::string &name)
{
    std::string canonical;
    REQUIRE(plexus::native::detail::sanitize_region_name(name, canonical) == plexus::native::shm_error::ok);
    return canonical;
}

}

#endif
