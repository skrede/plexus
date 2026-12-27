#include "plexus/detail/generation_token.h"

#include <catch2/catch_test_macros.hpp>

#include <cstdint>
#include <type_traits>
#include <unordered_set>

using plexus::detail::generation_token;
using plexus::detail::generation_token_hash;

static_assert(std::is_aggregate_v<generation_token>);
static_assert(std::is_trivially_copyable_v<generation_token>);
static_assert(!std::is_convertible_v<generation_token, std::uint64_t>);
static_assert(!std::is_convertible_v<std::uint64_t, generation_token>);

TEST_CASE("generation_token: two tokens are equal only when both members are", "[io][generation_token]")
{
    const generation_token token{3, 7};

    CHECK(token == generation_token{3, 7});
    CHECK(token != generation_token{4, 7});
    CHECK(token != generation_token{3, 8});
    CHECK(token != generation_token{7, 3});
}

TEST_CASE("generation_token: a value-initialized token equals no minted one", "[io][generation_token]")
{
    const generation_token none{};

    CHECK(none.generation == 0);
    CHECK(none != generation_token{0, 1});
    CHECK(none != generation_token{0, 0xFFFFFFFFu});
}

TEST_CASE("generation_token: equal tokens hash alike and either member changes the hash", "[io][generation_token]")
{
    constexpr generation_token_hash hash{};

    CHECK(hash({3, 7}) == hash({3, 7}));
    CHECK(hash({3, 7}) != hash({4, 7}));
    CHECK(hash({3, 7}) != hash({3, 8}));
}

TEST_CASE("generation_token: a hashed set finds a token by its generation as well as its index", "[io][generation_token]")
{
    const std::unordered_set<generation_token, generation_token_hash> held{{1, 1}, {2, 5}};

    CHECK(held.contains({2, 5}));
    CHECK_FALSE(held.contains({2, 4}));
    CHECK_FALSE(held.contains({}));
}
