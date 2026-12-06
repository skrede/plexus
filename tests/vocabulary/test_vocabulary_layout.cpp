#include "vocabulary_probe.h"

#include <catch2/catch_test_macros.hpp>

#include <catch2/generators/catch_generators.hpp>

#include <span>
#include <array>
#include <memory>
#include <cstddef>
#include <cstdint>
#include <algorithm>

namespace {

namespace cxx20 = vocabulary_probe::cxx20;
namespace cxx23 = vocabulary_probe::cxx23;

using vocabulary_probe::expected_kind;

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

void require_one_expected_layout(expected_kind kind)
{
    require_same_layout(cxx20::expected_layout(kind), cxx23::expected_layout(kind));
    REQUIRE(cxx20::expected_layout(kind).size <= sizeof(storage_t::bytes));
    REQUIRE(cxx20::expected_layout(kind).align <= alignof(storage_t));
}

std::int64_t payload_for(expected_kind kind, bool engaged)
{
    if(!engaged)
        return 0x11223344;
    if(kind == expected_kind::long_int)
        return 0x0102030405060708;
    return kind == expected_kind::int_int ? 0x0a0b0c0d : 0;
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

// Equal sizes alone prove nothing for expected: two layouts can agree on size while their flag bytes mean opposite things.
TEST_CASE("vocabulary byte image of expected is one under C++20 and C++23", "[vocabulary]")
{
    const auto kind    = GENERATE(expected_kind::int_int, expected_kind::long_int, expected_kind::void_int);
    const bool engaged = GENERATE(true, false);
    CAPTURE(kind, engaged);
    require_one_expected_layout(kind);

    storage_t built20{};
    storage_t built23{};
    cxx20::make_expected(built20.bytes, kind, engaged, payload_for(kind, engaged));
    cxx23::make_expected(built23.bytes, kind, engaged, payload_for(kind, engaged));

    const auto size = cxx20::expected_layout(kind).size;
    REQUIRE(std::ranges::equal(std::span(built20.bytes).first(size), std::span(built23.bytes).first(size)));
}

TEST_CASE("vocabulary lets each language level read an expected the other built", "[vocabulary]")
{
    const auto kind    = GENERATE(expected_kind::int_int, expected_kind::long_int, expected_kind::void_int);
    const bool engaged = GENERATE(true, false);
    CAPTURE(kind, engaged);
    require_one_expected_layout(kind);

    storage_t built20{};
    storage_t built23{};
    cxx20::make_expected(built20.bytes, kind, engaged, payload_for(kind, engaged));
    cxx23::make_expected(built23.bytes, kind, engaged, payload_for(kind, engaged));

    const auto read_by23 = cxx23::read_expected(built20.bytes, kind);
    const auto read_by20 = cxx20::read_expected(built23.bytes, kind);
    REQUIRE(read_by23.has_value == engaged);
    REQUIRE(read_by23.payload == payload_for(kind, engaged));
    REQUIRE(read_by20.has_value == engaged);
    REQUIRE(read_by20.payload == payload_for(kind, engaged));
}
