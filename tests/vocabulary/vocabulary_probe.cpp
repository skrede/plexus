#include "vocabulary_probe.h"

#include "plexus/detail/compat.h"
#include "plexus/detail/expected.h"

#include <new>
#include <array>
#include <utility>
#include <algorithm>
#include <type_traits>

namespace vocabulary_probe::PLEXUS_VOCABULARY_PROBE_NS {

using void_fn = plexus::detail::move_only_function<void()>;
using int_fn  = plexus::detail::move_only_function<std::int32_t(std::int32_t)>;

template<typename V>
using probe_expected = plexus::detail::expected<V, std::int32_t>;

namespace {

struct accumulator
{
    std::int32_t total;
    std::int32_t add(std::int32_t x)
    {
        return total += x;
    }
};

int_fn &as_int_fn(std::span<std::byte> storage)
{
    return *std::launder(reinterpret_cast<int_fn *>(storage.data()));
}

template<typename V>
layout expected_layout_of()
{
    return {sizeof(probe_expected<V>), alignof(probe_expected<V>)};
}

template<typename V>
void construct_expected(std::span<std::byte> storage, bool engaged, std::int64_t payload)
{
    void *at = storage.data();
    if(!engaged)
        ::new(at) probe_expected<V>(plexus::detail::unexpect, static_cast<std::int32_t>(payload));
    else if constexpr(std::is_void_v<V>)
        ::new(at) probe_expected<V>();
    else
        ::new(at) probe_expected<V>(static_cast<V>(payload));
}

template<typename V>
expected_reading read_expected_as(std::span<std::byte> storage)
{
    const auto &read = *std::launder(reinterpret_cast<const probe_expected<V> *>(storage.data()));
    if(!read.has_value())
        return {false, read.error()};
    if constexpr(std::is_void_v<V>)
        return {true, 0};
    else
        return {true, static_cast<std::int64_t>(*read)};
}

}

layout void_fn_layout()
{
    return {sizeof(void_fn), alignof(void_fn)};
}

layout int_fn_layout()
{
    return {sizeof(int_fn), alignof(int_fn)};
}

void make_adder(std::span<std::byte> storage, std::shared_ptr<std::int32_t> base)
{
    ::new(static_cast<void *>(storage.data())) int_fn([base = std::move(base)](std::int32_t x) { return *base + x; });
}

std::int32_t invoke(std::span<std::byte> storage, std::int32_t x)
{
    return as_int_fn(storage)(x);
}

void destroy(std::span<std::byte> storage)
{
    as_int_fn(storage).~int_fn();
}

std::int32_t engaged_null_targets()
{
    std::int32_t (*null_fn)(std::int32_t)                     = nullptr;
    std::int32_t (accumulator::*null_member_fn)(std::int32_t) = nullptr;
    int_fn empty_other;
    int_fn empty_for_void;

    const std::array engaged{static_cast<bool>(int_fn{}),
                             static_cast<bool>(int_fn{nullptr}),
                             static_cast<bool>(int_fn{null_fn}),
                             static_cast<bool>(plexus::detail::move_only_function<std::int32_t(accumulator &, std::int32_t)>{null_member_fn}),
                             static_cast<bool>(plexus::detail::move_only_function<std::int64_t(std::int32_t)>{std::move(empty_other)}),
                             static_cast<bool>(plexus::detail::move_only_function<void(std::int32_t)>{std::move(empty_for_void)})};
    return static_cast<std::int32_t>(std::ranges::count(engaged, true));
}

layout expected_layout(expected_kind kind)
{
    switch(kind)
    {
        case expected_kind::int_int:
            return expected_layout_of<std::int32_t>();
        case expected_kind::long_int:
            return expected_layout_of<std::int64_t>();
        case expected_kind::void_int:
            return expected_layout_of<void>();
    }
    return {};
}

void make_expected(std::span<std::byte> storage, expected_kind kind, bool engaged, std::int64_t payload)
{
    switch(kind)
    {
        case expected_kind::int_int:
            return construct_expected<std::int32_t>(storage, engaged, payload);
        case expected_kind::long_int:
            return construct_expected<std::int64_t>(storage, engaged, payload);
        case expected_kind::void_int:
            return construct_expected<void>(storage, engaged, payload);
    }
}

expected_reading read_expected(std::span<std::byte> storage, expected_kind kind)
{
    switch(kind)
    {
        case expected_kind::int_int:
            return read_expected_as<std::int32_t>(storage);
        case expected_kind::long_int:
            return read_expected_as<std::int64_t>(storage);
        case expected_kind::void_int:
            return read_expected_as<void>(storage);
    }
    return {};
}

}
