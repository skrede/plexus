#ifndef HPP_GUARD_TESTS_SHM_COMMON_SIDECAR_PROBE_H
#define HPP_GUARD_TESTS_SHM_COMMON_SIDECAR_PROBE_H

#include "plexus/native/shm_error.h"

#include "plexus/native/detail/posix_slot_lock.h"
#include "plexus/native/detail/posix_shm_status.h"

#include <catch2/catch_test_macros.hpp>

#include <unistd.h>

#include <sys/stat.h>

#include <array>
#include <string>
#include <cstddef>
#include <cstdint>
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

inline std::filesystem::path sidecar_dir()
{
#if defined(__APPLE__)
    std::array<char, 1024> dir{};
    const std::size_t counted = ::confstr(_CS_DARWIN_USER_CACHE_DIR, dir.data(), dir.size());
    REQUIRE((counted > 1 && counted <= dir.size()));
    return std::filesystem::path(dir.data());
#else
    return {};
#endif
}

// Any lock file of the name: the name-keyed one or a ring instance's.
inline bool sidecar_present(const std::string &canonical)
{
    const std::filesystem::path dir = sidecar_dir();
    if(dir.empty())
        return false;
    const std::string base = canonical.substr(1) + ".";
    for(const std::filesystem::directory_entry &entry : std::filesystem::directory_iterator(dir))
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
