#ifndef HPP_GUARD_PLEXUS_DETAIL_GENERATION_TOKEN_H
#define HPP_GUARD_PLEXUS_DETAIL_GENERATION_TOKEN_H

#include <cstddef>
#include <cstdint>

namespace plexus::detail {

// Generation 0 is never minted, so a value-initialized token names nothing.
struct generation_token
{
    std::uint32_t index;
    std::uint32_t generation;

    bool operator==(const generation_token &) const = default;
};

// Fibonacci hashing (Knuth, TAOCP vol. 3, 6.4): the upper half of the product depends on both members, where std::hash
// of the packed pair may drop one of them on a target with a 32-bit size_t.
struct generation_token_hash
{
    constexpr std::size_t operator()(const generation_token &token) const noexcept
    {
        const std::uint64_t packed = std::uint64_t{token.index} << 32 | token.generation;
        return static_cast<std::size_t>((packed * 0x9e3779b97f4a7c15ull) >> 32);
    }
};

}

#endif
