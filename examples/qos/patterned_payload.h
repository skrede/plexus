#ifndef HPP_GUARD_EXAMPLES_QOS_PATTERNED_PAYLOAD_H
#define HPP_GUARD_EXAMPLES_QOS_PATTERNED_PAYLOAD_H

#include <span>
#include <vector>
#include <cstddef>
#include <algorithm>

// A deterministic position-dependent payload, regenerated to check the round-trip is
// byte-identical (a size match alone would not catch a reorder or a corrupt fragment).
inline std::vector<std::byte> make_payload(std::size_t n)
{
    std::vector<std::byte> out(n);
    for(std::size_t i = 0; i < n; ++i)
        out[i] = static_cast<std::byte>((i * 31u + (i >> 8)) & 0xFFu);
    return out;
}

inline bool equal_bytes(std::span<const std::byte> a, std::span<const std::byte> b)
{
    return a.size() == b.size() && std::equal(a.begin(), a.end(), b.begin());
}

#endif
