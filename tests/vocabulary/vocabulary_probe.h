#ifndef HPP_GUARD_TESTS_VOCABULARY_VOCABULARY_PROBE_H
#define HPP_GUARD_TESTS_VOCABULARY_VOCABULARY_PROBE_H

#include <span>
#include <memory>
#include <cstddef>
#include <cstdint>

namespace vocabulary_probe {

struct layout
{
    std::size_t size;
    std::size_t align;
};

enum class expected_kind
{
    int_int,
    long_int,
    void_int
};

struct expected_reading
{
    bool has_value;
    std::int64_t payload;
};

// The same probe source is compiled once per language level, each into its own namespace, so one binary holds both.
namespace cxx20 {

layout void_fn_layout();
layout int_fn_layout();
void make_adder(std::span<std::byte> storage, std::shared_ptr<std::int32_t> base);
std::int32_t invoke(std::span<std::byte> storage, std::int32_t x);
void destroy(std::span<std::byte> storage);
std::int32_t engaged_null_targets();
layout expected_layout(expected_kind kind);
void make_expected(std::span<std::byte> storage, expected_kind kind, bool engaged, std::int64_t payload);
expected_reading read_expected(std::span<std::byte> storage, expected_kind kind);

}

namespace cxx23 {

layout void_fn_layout();
layout int_fn_layout();
void make_adder(std::span<std::byte> storage, std::shared_ptr<std::int32_t> base);
std::int32_t invoke(std::span<std::byte> storage, std::int32_t x);
void destroy(std::span<std::byte> storage);
std::int32_t engaged_null_targets();
layout expected_layout(expected_kind kind);
void make_expected(std::span<std::byte> storage, expected_kind kind, bool engaged, std::int64_t payload);
expected_reading read_expected(std::span<std::byte> storage, expected_kind kind);

}

}

#endif
