#include "vocabulary_probe.h"

#include "plexus/detail/compat.h"

#include <new>
#include <array>
#include <utility>
#include <algorithm>

namespace vocabulary_probe::PLEXUS_VOCABULARY_PROBE_NS {

using void_fn = plexus::detail::move_only_function<void()>;
using int_fn  = plexus::detail::move_only_function<std::int32_t(std::int32_t)>;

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

}
