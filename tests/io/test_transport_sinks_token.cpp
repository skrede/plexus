#include "plexus/io/detail/transport_sinks.h"

#include "plexus/io/endpoint.h"
#include "plexus/io/io_error.h"
#include "plexus/io/dial_token.h"
#include "plexus/io/accept_config.h"
#include "plexus/io/bound_endpoint.h"
#include "plexus/io/transport_backend.h"

#include "plexus/detail/compat.h"

#include <catch2/catch_test_macros.hpp>

#include <memory>
#include <vector>
#include <cstdint>
#include <concepts>
#include <type_traits>

using plexus::io::dial_token;
using plexus::io::endpoint;
using plexus::io::io_error;
using plexus::detail::move_only_function;

namespace {

constexpr dial_token k_token{3, 5};

struct fake_channel
{
};

using channel_ptr       = std::unique_ptr<fake_channel>;
using plain_dialed      = move_only_function<void(channel_ptr, const endpoint &)>;
using plain_dial_failed = move_only_function<void(const endpoint &, io_error)>;
using token_dialed      = move_only_function<void(channel_ptr, const endpoint &, dial_token)>;
using token_dial_failed = move_only_function<void(const endpoint &, io_error, dial_token)>;

struct sinks : plexus::io::detail::transport_sinks<fake_channel>
{
    using transport_sinks::dialed_sink;
    using transport_sinks::report_dial_failed;

    sinks()
            : transport_sinks([](move_only_function<void()>) {})
    {
    }
};

template<typename Dialed, typename DialFailed>
struct verbs_of
{
    plexus::io::listen_result listen(const endpoint &);
    void dial(const endpoint &);
    void close();
    void cancel_dial(const endpoint &);
    void set_accept_config(const plexus::io::accept_config &);
    void on_accepted(move_only_function<void(channel_ptr)>);
    void on_dialed(Dialed);
    void on_dial_failed(DialFailed);
    void on_error(move_only_function<void(io_error)>);
    void on_closed(move_only_function<void()>);
};

static_assert(plexus::io::transport_verbs<verbs_of<plain_dialed, plain_dial_failed>, fake_channel>);
static_assert(plexus::io::transport_verbs<verbs_of<token_dialed, token_dial_failed>, fake_channel>);
static_assert(!plexus::io::transport_verbs<verbs_of<int, plain_dial_failed>, fake_channel>);
static_assert(!plexus::io::transport_verbs<verbs_of<token_dialed, int>, fake_channel>);

using dial_failed_sink = plexus::io::detail::dial_sink<const endpoint &, io_error>;
static_assert(std::convertible_to<plain_dial_failed, dial_failed_sink>);
static_assert(std::convertible_to<token_dial_failed, dial_failed_sink>);
static_assert(!std::convertible_to<token_dialed, dial_failed_sink>);
static_assert(!std::is_copy_constructible_v<dial_failed_sink>);

}

TEST_CASE("dial token: a sink that takes the token receives the one the transport reports", "[io][dial_token]")
{
    sinks s;
    std::vector<dial_token> seen;
    s.on_dialed([&seen](channel_ptr, const endpoint &, dial_token token) { seen.push_back(token); });
    s.on_dial_failed([&seen](const endpoint &, io_error, dial_token token) { seen.push_back(token); });

    s.dialed_sink()(std::make_unique<fake_channel>(), {}, k_token);
    s.report_dial_failed({}, io_error::timed_out, k_token);
    CHECK(seen == std::vector{k_token, k_token});
}

TEST_CASE("dial token: a transport that reports none reaches such a sink with the empty token", "[io][dial_token]")
{
    sinks s;
    std::vector<dial_token> seen;
    s.on_dialed([&seen](channel_ptr, const endpoint &, dial_token token) { seen.push_back(token); });
    s.on_dial_failed([&seen](const endpoint &, io_error, dial_token token) { seen.push_back(token); });

    s.dialed_sink()(std::make_unique<fake_channel>(), {});
    s.report_dial_failed({}, io_error::timed_out);
    CHECK(seen == std::vector{dial_token{}, dial_token{}});
}

TEST_CASE("dial token: a sink that takes none is called without it", "[io][dial_token]")
{
    sinks s;
    const endpoint peer{"tcp", "127.0.0.1:1"};
    std::vector<endpoint> seen;
    s.on_dialed(plain_dialed{[&seen](channel_ptr ch, const endpoint &ep)
                             {
                                 if(ch)
                                     seen.push_back(ep);
                             }});
    s.on_dial_failed([&seen](const endpoint &ep, io_error) { seen.push_back(ep); });

    s.dialed_sink()(std::make_unique<fake_channel>(), peer, k_token);
    s.report_dial_failed(peer, io_error::timed_out, k_token);
    CHECK(seen == std::vector{peer, peer});
}

TEST_CASE("dial token: installing nothing or an empty function of either form removes the sink", "[io][dial_token]")
{
    sinks s;
    std::int32_t calls = 0;
    s.on_dialed([](channel_ptr, const endpoint &) {});
    s.on_dial_failed([&calls](const endpoint &, io_error) { ++calls; });
    REQUIRE(s.dialed_sink());
    s.report_dial_failed({}, io_error::timed_out);
    REQUIRE(calls == 1);

    SECTION("nothing")
    {
        s.on_dialed(nullptr);
        s.on_dial_failed(nullptr);
    }
    SECTION("an empty function without the token")
    {
        s.on_dialed(plain_dialed{});
        s.on_dial_failed(plain_dial_failed{});
    }
    SECTION("an empty function with the token")
    {
        s.on_dialed(token_dialed{});
        s.on_dial_failed(token_dial_failed{});
    }
    CHECK_FALSE(s.dialed_sink());
    s.report_dial_failed({}, io_error::timed_out);
    CHECK(calls == 1);
}
