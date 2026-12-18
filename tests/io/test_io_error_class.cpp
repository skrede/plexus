#include "plexus/io/detail/io_error_class.h"

#include "plexus/io/io_error.h"

#include <catch2/catch_test_macros.hpp>

#include <array>
#include <cstdint>
#include <algorithm>

using plexus::io::io_error;
using plexus::io::detail::is_permanent;

namespace {

constexpr std::array k_permanent{io_error::unsupported, io_error::invalid_endpoint};

constexpr std::array k_transient{
        io_error::connection_refused, io_error::broken_pipe,       io_error::connection_reset, io_error::timed_out, io_error::address_in_use,
        io_error::operation_aborted,  io_error::message_too_large, io_error::would_block,      io_error::unknown,
};

constexpr std::uint8_t k_enumerators = 11;

constexpr bool listed_once(io_error e)
{
    return std::ranges::count(k_permanent, e) + std::ranges::count(k_transient, e) == 1;
}

constexpr bool tables_cover_the_enumeration()
{
    for(std::uint8_t v = 0; v < k_enumerators; ++v)
        if(!listed_once(static_cast<io_error>(v)))
            return false;
    return k_permanent.size() + k_transient.size() == k_enumerators;
}

static_assert(tables_cover_the_enumeration());

}

TEST_CASE("is_permanent: an unsupported scheme and an unparsable endpoint are permanent", "[io][io_error_class]")
{
    for(const io_error e : k_permanent)
    {
        INFO("io_error " << static_cast<std::uint32_t>(e));
        CHECK(is_permanent(e));
    }
}

TEST_CASE("is_permanent: every other error leaves a redial possible", "[io][io_error_class]")
{
    for(const io_error e : k_transient)
    {
        INFO("io_error " << static_cast<std::uint32_t>(e));
        CHECK_FALSE(is_permanent(e));
    }
}
