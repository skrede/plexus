#include "plexus/detail/compat.h"

#include <catch2/catch_test_macros.hpp>

#include <cstdint>
#include <utility>
#include <functional>

TEST_CASE("move_only_function: an empty std::function constructs an engaged wrapper, as the standard specifies", "[vocabulary][move_only_function]")
{
    const std::function<void()> empty;
    const plexus::detail::move_only_function<void()> fn{empty};

    REQUIRE(static_cast<bool>(fn));
}

#if defined(__cpp_lib_move_only_function)

TEST_CASE("move_only_function: an empty std::move_only_function constructs an empty wrapper", "[vocabulary][move_only_function]")
{
    std::move_only_function<void()> empty;
    const plexus::detail::move_only_function<void()> fn{std::move(empty)};

    REQUIRE_FALSE(static_cast<bool>(fn));
}

TEST_CASE("move_only_function: a non-empty std::move_only_function constructs an engaged wrapper that invokes it", "[vocabulary][move_only_function]")
{
    std::uint32_t calls = 0;
    std::move_only_function<void()> target{[&calls] { ++calls; }};
    plexus::detail::move_only_function<void()> fn{std::move(target)};

    REQUIRE(static_cast<bool>(fn));
    fn();
    REQUIRE(calls == 1);
}

#else

TEST_CASE("move_only_function: an empty std::move_only_function constructs an empty wrapper", "[vocabulary][move_only_function]")
{
    SKIP("the standard library provides no std::move_only_function");
}

TEST_CASE("move_only_function: a non-empty std::move_only_function constructs an engaged wrapper that invokes it", "[vocabulary][move_only_function]")
{
    SKIP("the standard library provides no std::move_only_function");
}

#endif
