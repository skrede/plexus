// A callable within the inline budget of plexus::detail::move_only_function costs no heap and a larger one spills.
// The alloc_counter override lives in this TU (operator new/delete are replaceable at most once per binary), so this is
// the only TU of its executable.

#include "plexus/detail/compat.h"

#include "support/alloc_counter.h"

#include <catch2/catch_test_macros.hpp>

#include <array>
#include <memory>
#include <cstddef>
#include <cstdint>
#include <utility>

using plexus::detail::move_only_function;
using plexus::testing::alloc_count;

namespace {

struct small_adder
{
    int base;
    int operator()(int x) const
    {
        return base + x;
    }
};

struct large_callable
{
    std::array<std::byte, 256> payload{};
    int base = 7;
    int operator()(int x) const
    {
        return base + x;
    }
};

template<std::size_t N>
struct sized_callable
{
    std::array<std::byte, N> payload;
    std::int32_t operator()(std::int32_t x) const
    {
        return static_cast<std::int32_t>(N) + x;
    }
};

}

TEST_CASE("move_only_function invokes a small callable with zero heap", "[io][move_only_function]")
{
    plexus::testing::reset_alloc_count();
    const std::size_t before = alloc_count();

    move_only_function<int(int)> fn{small_adder{.base = 10}};

    const std::size_t after = alloc_count();
    REQUIRE(after - before == 0);
    REQUIRE(static_cast<bool>(fn));
    REQUIRE(fn(5) == 15);
    REQUIRE(fn(5) == 15);
}

TEST_CASE("move_only_function spills a large callable to the heap and invokes it", "[io][move_only_function]")
{
    move_only_function<int(int)> fn{large_callable{}};

    REQUIRE(static_cast<bool>(fn));
    REQUIRE(fn(3) == 10);
}

TEST_CASE("move_only_function admits a move-only callable", "[io][move_only_function]")
{
    auto owned = std::make_unique<int>(40);
    move_only_function<int(int)> fn{[p = std::move(owned)](int x) { return *p + x; }};

    REQUIRE(static_cast<bool>(fn));
    REQUIRE(fn(2) == 42);
}

TEST_CASE("move_only_function default and null construct empty", "[io][move_only_function]")
{
    move_only_function<int(int)> def;
    move_only_function<int(int)> null{nullptr};

    REQUIRE_FALSE(static_cast<bool>(def));
    REQUIRE_FALSE(static_cast<bool>(null));
    REQUIRE(def == nullptr);
    REQUIRE(nullptr == null);
    REQUIRE_FALSE(def != nullptr);
}

TEST_CASE("move_only_function move-construct transfers the target and empties the source", "[io][move_only_function]")
{
    move_only_function<int(int)> src{small_adder{.base = 100}};
    move_only_function<int(int)> dst{std::move(src)};

    REQUIRE(static_cast<bool>(dst));
    REQUIRE_FALSE(static_cast<bool>(src));
    REQUIRE(dst(1) == 101);
}

TEST_CASE("move_only_function move-assign transfers the target and empties the source", "[io][move_only_function]")
{
    move_only_function<int(int)> src{small_adder{.base = 200}};
    move_only_function<int(int)> dst{small_adder{.base = 1}};

    dst = std::move(src);

    REQUIRE(static_cast<bool>(dst));
    REQUIRE_FALSE(static_cast<bool>(src));
    REQUIRE(dst(2) == 202);
}

TEST_CASE("move_only_function move transfers a heap-spilled target", "[io][move_only_function]")
{
    move_only_function<int(int)> src{large_callable{}};
    move_only_function<int(int)> dst{std::move(src)};

    REQUIRE(static_cast<bool>(dst));
    REQUIRE_FALSE(static_cast<bool>(src));
    REQUIRE(dst(3) == 10);
}

TEST_CASE("move_only_function from a null function pointer is empty", "[io][move_only_function]")
{
    std::int32_t (*null_fn)(std::int32_t) = nullptr;
    move_only_function<std::int32_t(std::int32_t)> fn{null_fn};

    REQUIRE_FALSE(static_cast<bool>(fn));
    REQUIRE(fn == nullptr);
}

TEST_CASE("move_only_function invokes a pointer to member and is empty from a null one", "[io][move_only_function]")
{
    int (small_adder::*null_call)(int) const = nullptr;
    int small_adder::*null_base              = nullptr;
    move_only_function<int(small_adder &, int)> call{&small_adder::operator()};
    move_only_function<void(small_adder &, int)> discard{&small_adder::operator()};
    move_only_function<int(small_adder &)> base{&small_adder::base};
    small_adder adder{.base = 3};

    discard(adder, 1);
    REQUIRE(call(adder, 4) == 7);
    REQUIRE(base(adder) == 3);
    REQUIRE_FALSE(static_cast<bool>(move_only_function<int(small_adder &, int)>{null_call}));
    REQUIRE_FALSE(static_cast<bool>(move_only_function<int(small_adder &)>{null_base}));
}

TEST_CASE("move_only_function from an empty one of another signature is empty", "[io][move_only_function]")
{
    move_only_function<std::int32_t(std::int32_t)> empty_other;
    move_only_function<std::int32_t(std::int32_t)> engaged_other{small_adder{.base = 4}};
    move_only_function<std::int64_t(std::int32_t)> from_empty{std::move(empty_other)};
    move_only_function<std::int64_t(std::int32_t)> from_engaged{std::move(engaged_other)};

    REQUIRE_FALSE(static_cast<bool>(from_empty));
    REQUIRE(from_engaged(2) == 6);
}

TEST_CASE("move_only_function stores a callable at the inline budget without the heap and spills one byte more", "[io][move_only_function]")
{
    static_assert(sizeof(sized_callable<136>) == 136 && sizeof(sized_callable<137>) == 137);
    plexus::testing::reset_alloc_count();

    const std::size_t before_inline = alloc_count();
    move_only_function<std::int32_t(std::int32_t)> at_budget{sized_callable<136>{}};
    const std::int32_t inline_result = at_budget(1);
    const std::size_t after_inline   = alloc_count();

    move_only_function<std::int32_t(std::int32_t)> over_budget{sized_callable<137>{}};
    const std::size_t after_spill = alloc_count();

    REQUIRE(after_inline - before_inline == 0);
    REQUIRE(after_spill - after_inline == 1);
    REQUIRE(inline_result == 137);
    REQUIRE(over_budget(1) == 138);
}

TEST_CASE("move_only_function compares to nullptr in either order", "[io][move_only_function]")
{
    move_only_function<std::int32_t(std::int32_t)> empty;
    move_only_function<std::int32_t(std::int32_t)> engaged{small_adder{.base = 1}};

    REQUIRE(empty == nullptr);
    REQUIRE(nullptr == empty);
    REQUIRE_FALSE(empty != nullptr);
    REQUIRE_FALSE(nullptr != empty);
    REQUIRE_FALSE(engaged == nullptr);
    REQUIRE_FALSE(nullptr == engaged);
    REQUIRE(engaged != nullptr);
    REQUIRE(nullptr != engaged);
}
