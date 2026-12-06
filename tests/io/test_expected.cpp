#include "plexus/detail/expected.h"

#include <catch2/catch_test_macros.hpp>

#include <memory>
#include <string>
#include <cstdint>
#include <utility>
#include <stdexcept>
#include <functional>
#include <string_view>
#include <type_traits>

namespace {

struct explicit_from_int
{
    explicit explicit_from_int(std::int32_t)
    {
    }
};

struct implicit_from_int
{
    implicit_from_int(std::int32_t)
    {
    }
};

struct failure
{
    std::int32_t code;
};

using explicit_result = plexus::detail::expected<explicit_from_int, failure>;
using implicit_result = plexus::detail::expected<implicit_from_int, failure>;
using string_result   = plexus::detail::expected<std::string, failure>;

static_assert(std::is_constructible_v<explicit_result, std::int32_t>);
static_assert(!std::is_convertible_v<std::int32_t, explicit_result>);
static_assert(std::is_convertible_v<std::int32_t, implicit_result>);
static_assert(std::is_convertible_v<explicit_from_int, explicit_result>);
static_assert(std::is_convertible_v<plexus::detail::unexpected<failure>, explicit_result>);
static_assert(std::is_convertible_v<plexus::detail::unexpected<failure>, plexus::detail::expected<void, failure>>);
static_assert(!std::is_convertible_v<std::string_view, string_result>);
static_assert(std::is_constructible_v<string_result, std::string_view>);

static_assert(std::is_trivially_copyable_v<plexus::detail::expected<std::int32_t, failure>>);
static_assert(std::is_trivially_copyable_v<plexus::detail::expected<void, failure>>);
static_assert(!std::is_copy_constructible_v<plexus::detail::expected<std::unique_ptr<std::int32_t>, failure>>);

constexpr plexus::detail::expected<std::int32_t, std::int32_t> parse_digit(char c)
{
    if(c < '0' || c > '9')
        return plexus::detail::unexpected{std::int32_t{-1}};
    return c - '0';
}

static_assert(parse_digit('7').has_value());
static_assert(*parse_digit('7') == 7);
static_assert(!parse_digit('x').has_value());
static_assert(parse_digit('x').error() == -1);

class tracked
{
public:
    tracked(std::int32_t &live, std::int32_t payload)
            : m_payload(payload)
            , m_live(live)
    {
        ++m_live.get();
    }

    tracked(const tracked &other)
            : m_payload(other.m_payload)
            , m_live(other.m_live)
    {
        ++m_live.get();
    }

    tracked(tracked &&other) noexcept
            : m_payload(other.m_payload)
            , m_live(other.m_live)
    {
        ++m_live.get();
    }

    tracked &operator=(const tracked &) = default;

    ~tracked()
    {
        --m_live.get();
    }

    std::int32_t payload() const
    {
        return m_payload;
    }

private:
    std::int32_t m_payload;
    std::reference_wrapper<std::int32_t> m_live;
};

using tracked_result = plexus::detail::expected<tracked, tracked>;

}

TEST_CASE("expected converts implicitly only where its value type does", "[expected]")
{
    const implicit_result copied = std::int32_t{7};
    const explicit_result direct(std::int32_t{7});
    CHECK(copied.has_value());
    CHECK(direct.has_value());
}

TEST_CASE("expected switching alternatives keeps exactly one engaged and destroys the old one once", "[expected]")
{
    std::int32_t values = 0;
    std::int32_t errors = 0;
    {
        tracked_result result{tracked{values, 1}};
        REQUIRE((values == 1 && errors == 0));

        result = tracked_result{plexus::detail::unexpect, errors, 2};
        CHECK(!result.has_value());
        CHECK(result.error().payload() == 2);
        CHECK((values == 0 && errors == 1));

        const tracked_result replacement{tracked{values, 3}};
        result = replacement;
        CHECK(result.has_value());
        CHECK(result->payload() == 3);
        CHECK((values == 2 && errors == 0));
    }
    CHECK((values == 0 && errors == 0));
}

TEST_CASE("expected copy and move keep the engaged alternative and its payload", "[expected]")
{
    using text_result = plexus::detail::expected<std::string, std::string>;
    text_result value{std::string("payload")};
    text_result error{plexus::detail::unexpect, "failure"};

    const text_result value_copy = value;
    const text_result error_copy = error;
    CHECK((value_copy.has_value() && *value_copy == "payload"));
    CHECK((!error_copy.has_value() && error_copy.error() == "failure"));

    const text_result value_moved = std::move(value);
    const text_result error_moved = std::move(error);
    CHECK((value_moved.has_value() && *value_moved == "payload"));
    CHECK((!error_moved.has_value() && error_moved.error() == "failure"));

    plexus::detail::expected<std::unique_ptr<std::int32_t>, failure> owned{std::make_unique<std::int32_t>(5)};
    const auto moved_owned = std::move(owned);
    CHECK((moved_owned.has_value() && **moved_owned == 5));
}

TEST_CASE("expected of void default-constructs engaged and holds an error from unexpected", "[expected]")
{
    const plexus::detail::expected<void, failure> engaged;
    const plexus::detail::expected<void, failure> failed = plexus::detail::unexpected{failure{3}};
    CHECK(engaged.has_value());
    CHECK(static_cast<bool>(engaged));
    CHECK(!failed.has_value());
    CHECK(failed.error().code == 3);
}

TEST_CASE("expected fails closed on access to the alternative it does not hold", "[expected]")
{
    plexus::detail::expected<std::int32_t, failure> value{std::int32_t{1}};
    plexus::detail::expected<std::int32_t, failure> error{plexus::detail::unexpect, failure{2}};
    plexus::detail::expected<void, failure> engaged;
    CHECK_THROWS_AS(value.error(), std::runtime_error);
    CHECK_THROWS_AS(error.value(), std::runtime_error);
    CHECK_THROWS_AS(*error, std::runtime_error);
    CHECK_THROWS_AS(engaged.error(), std::runtime_error);
}
