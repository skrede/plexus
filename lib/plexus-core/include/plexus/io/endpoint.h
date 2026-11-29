#ifndef HPP_GUARD_PLEXUS_IO_ENDPOINT_H
#define HPP_GUARD_PLEXUS_IO_ENDPOINT_H

#include <string>
#include <string_view>

namespace plexus::io {

struct endpoint
{
    std::string scheme;
    std::string address;
};

inline bool operator==(const endpoint &a, const endpoint &b) noexcept
{
    return a.scheme == b.scheme && a.address == b.address;
}

inline bool operator!=(const endpoint &a, const endpoint &b) noexcept
{
    return !(a == b);
}

// A listen on a point-to-point scheme opens the only channel the link carries, and nothing accepts another.
constexpr bool point_to_point_scheme(std::string_view scheme) noexcept
{
    return scheme == "serial";
}

}

#endif
