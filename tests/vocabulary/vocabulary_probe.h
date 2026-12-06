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

// The same probe source is compiled once per language level, each into its own namespace, so one binary holds both.
namespace cxx20 {

layout void_fn_layout();
layout int_fn_layout();
void make_adder(std::span<std::byte> storage, std::shared_ptr<std::int32_t> base);
std::int32_t invoke(std::span<std::byte> storage, std::int32_t x);
void destroy(std::span<std::byte> storage);
std::int32_t engaged_null_targets();

}

namespace cxx23 {

layout void_fn_layout();
layout int_fn_layout();
void make_adder(std::span<std::byte> storage, std::shared_ptr<std::int32_t> base);
std::int32_t invoke(std::span<std::byte> storage, std::int32_t x);
void destroy(std::span<std::byte> storage);
std::int32_t engaged_null_targets();

}

}

#endif
