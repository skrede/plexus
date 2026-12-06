#include "plexus/detail/compat.h"
#include "plexus/detail/expected.h"

#include <cstdint>
#include <utility>

namespace {

struct sample
{
    explicit sample(std::int32_t v)
            : x(v)
    {
    }

    std::int32_t x;
};

using result      = plexus::detail::expected<sample, std::int32_t>;
using void_result = plexus::detail::expected<void, std::int32_t>;

std::int32_t read_value(result r)
{
    const result &cr = r;
    std::int32_t sum = r.value().x + cr.value().x + std::move(r).value().x + std::move(cr).value().x;
    sum += (*r).x + (*cr).x + (*std::move(r)).x + (*std::move(cr)).x + r->x + cr->x;
    return sum + cr.value_or(sample{0}).x + std::move(r).value_or(sample{0}).x;
}

std::int32_t read_error(result r, void_result v)
{
    const result &cr      = r;
    const void_result &cv = v;
    std::int32_t sum      = r.error() + cr.error() + std::move(r).error() + std::move(cr).error();
    return sum + v.error() + cv.error() + std::move(v).error() + std::move(cv).error();
}

std::int32_t use_expected()
{
    result value{sample{1}};
    result converted{std::int32_t{2}};
    result error = plexus::detail::unexpected{std::int32_t{3}};
    result tagged{plexus::detail::unexpect, 4};
    void_result done;
    void_result failed = plexus::detail::unexpected{std::int32_t{5}};

    converted = value;
    tagged    = std::move(error);
    return read_value(converted) + read_error(tagged, failed) + static_cast<bool>(done) + done.has_value() + value.has_value();
}

std::int32_t use_function()
{
    plexus::detail::move_only_function<std::int32_t(std::int32_t)> fn{[](std::int32_t x) { return x + 1; }};
    auto moved         = std::move(fn);
    std::int32_t total = moved(1);
    moved              = nullptr;
    return total + (moved == nullptr) + (nullptr == moved) + (fn != nullptr) + (nullptr != fn);
}

}

int main()
{
    return use_expected() + use_function() > 0 ? 0 : 1;
}
