#include "plexus/io/endpoint.h"
#include "plexus/io/io_error.h"
#include "plexus/io/polymorphic_byte_channel.h"
#include "plexus/io/wire_capturing_transport.h"

#include "plexus/detail/compat.h"

#include <catch2/catch_test_macros.hpp>

#include <chrono>
#include <memory>
#include <cstdint>
#include <concepts>
#include <optional>

namespace {

using plexus::io::endpoint;
using plexus::io::io_error;
using plexus::io::polymorphic_byte_channel;
using plexus::detail::move_only_function;

struct channel_policy
{
    using byte_channel_type = polymorphic_byte_channel;
};

struct plain_transport
{
    void on_accepted(move_only_function<void(std::unique_ptr<polymorphic_byte_channel>)>)
    {
    }

    void on_dialed(move_only_function<void(std::unique_ptr<polymorphic_byte_channel>, const endpoint &)>)
    {
    }

    void on_dial_failed(move_only_function<void(const endpoint &, io_error)>)
    {
    }

    void on_error(move_only_function<void(io_error)>)
    {
    }

    void listen(const endpoint &)
    {
    }

    void dial(const endpoint &)
    {
    }

    void close()
    {
    }
};

struct timed_transport : plain_transport
{
    static constexpr std::uint16_t bound_port = 47123;

    std::optional<std::chrono::nanoseconds> dial_timeout;

    void set_dial_timeout(std::chrono::nanoseconds timeout) noexcept
    {
        dial_timeout = timeout;
    }

    std::uint16_t port() const
    {
        return bound_port;
    }
};

template<typename T>
concept takes_dial_timeout = requires(T &t, std::chrono::nanoseconds timeout) { t.set_dial_timeout(timeout); };

template<typename T>
concept reports_port = requires(const T &t) {
    { t.port() } -> std::same_as<std::uint16_t>;
};

using timed_capture = plexus::io::wire_capturing_transport<timed_transport, channel_policy>;
using plain_capture = plexus::io::wire_capturing_transport<plain_transport, channel_policy>;

static_assert(takes_dial_timeout<timed_transport> && reports_port<timed_transport>);
static_assert(!takes_dial_timeout<plain_transport> && !reports_port<plain_transport>);
static_assert(takes_dial_timeout<timed_capture>);
static_assert(reports_port<timed_capture>);
static_assert(!takes_dial_timeout<plain_capture>);
static_assert(!reports_port<plain_capture>);

}

TEST_CASE("io.decorating_transport forwards the dial timeout to an inner transport that takes one", "[io][decorating_transport]")
{
    timed_transport inner;
    timed_capture capture{inner};

    capture.set_dial_timeout(std::chrono::milliseconds{250});

    REQUIRE(inner.dial_timeout == std::chrono::nanoseconds{std::chrono::milliseconds{250}});
}

TEST_CASE("io.decorating_transport reports the inner transport's bound port", "[io][decorating_transport]")
{
    timed_transport inner;
    const timed_capture capture{inner};

    REQUIRE(capture.port() == timed_transport::bound_port);
}
