#include "vocabulary_probe.h"

#include "plexus/detail/compat.h"

#include <new>
#include <utility>

namespace vocabulary_probe::PLEXUS_VOCABULARY_PROBE_NS {

using void_fn = plexus::detail::move_only_function<void()>;
using int_fn  = plexus::detail::move_only_function<std::int32_t(std::int32_t)>;

namespace {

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

}
