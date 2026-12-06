#include "vocabulary_probe.h"

#include <catch2/catch_test_macros.hpp>

#include <array>
#include <memory>
#include <cstddef>
#include <cstdint>

namespace {

namespace cxx20 = vocabulary_probe::cxx20;
namespace cxx23 = vocabulary_probe::cxx23;

struct storage_t
{
    alignas(std::max_align_t) std::array<std::byte, 256> bytes;
};

void require_same_layout(vocabulary_probe::layout a, vocabulary_probe::layout b)
{
    REQUIRE(a.size == b.size);
    REQUIRE(a.align == b.align);
}

// A mismatch must stop the test before either translation unit touches an object the other one built.
void require_one_layout()
{
    require_same_layout(cxx20::void_fn_layout(), cxx23::void_fn_layout());
    require_same_layout(cxx20::int_fn_layout(), cxx23::int_fn_layout());
    REQUIRE(cxx20::int_fn_layout().size <= sizeof(storage_t::bytes));
    REQUIRE(cxx20::int_fn_layout().align <= alignof(storage_t));
}

}

TEST_CASE("vocabulary layout of move_only_function is one under C++20 and C++23", "[vocabulary]")
{
    require_one_layout();
}

TEST_CASE("vocabulary layout lets a C++23 unit invoke and destroy a C++20 move_only_function", "[vocabulary]")
{
    require_one_layout();
    storage_t storage{};
    auto base = std::make_shared<std::int32_t>(40);

    cxx20::make_adder(storage.bytes, base);
    REQUIRE(base.use_count() == 2);
    REQUIRE(cxx23::invoke(storage.bytes, 2) == 42);

    cxx23::destroy(storage.bytes);
    REQUIRE(base.use_count() == 1);
}

TEST_CASE("vocabulary layout lets a C++20 unit invoke and destroy a C++23 move_only_function", "[vocabulary]")
{
    require_one_layout();
    storage_t storage{};
    auto base = std::make_shared<std::int32_t>(7);

    cxx23::make_adder(storage.bytes, base);
    REQUIRE(base.use_count() == 2);
    REQUIRE(cxx20::invoke(storage.bytes, 3) == 10);

    cxx20::destroy(storage.bytes);
    REQUIRE(base.use_count() == 1);
}

TEST_CASE("vocabulary emptiness of a move_only_function from a null target is one under C++20 and C++23", "[vocabulary]")
{
    REQUIRE(cxx20::engaged_null_targets() == 0);
    REQUIRE(cxx23::engaged_null_targets() == 0);
}
