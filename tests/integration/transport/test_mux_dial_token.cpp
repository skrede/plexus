#include "plexus/asio/asio_policy.h"

#include "plexus/io/endpoint.h"
#include "plexus/io/io_error.h"
#include "plexus/io/dial_token.h"
#include "plexus/io/accept_config.h"
#include "plexus/io/bound_endpoint.h"
#include "plexus/io/transport_selector.h"
#include "plexus/io/decorating_transport.h"
#include "plexus/io/intra_node_transport.h"
#include "plexus/io/multiplexing_transport.h"
#include "plexus/io/polymorphic_byte_channel.h"

#include "plexus/detail/compat.h"

#include <catch2/catch_test_macros.hpp>

#include <array>
#include <memory>
#include <vector>
#include <cstdint>
#include <utility>
#include <string_view>

namespace {

namespace pio = plexus::io;

using pio::dial_token;
using plexus::detail::move_only_function;
using channel_ptr = std::unique_ptr<pio::polymorphic_byte_channel>;
using tokens      = std::vector<dial_token>;

constexpr dial_token k_first{1, 4};
constexpr dial_token k_second{2, 9};

const pio::endpoint k_peer{"tcp", "host:1"};
const pio::endpoint k_unserved{"bogus", "host:1"};

// The channel is only handed on, so it wraps nothing.
channel_ptr empty_channel()
{
    return std::make_unique<pio::polymorphic_byte_channel>(nullptr);
}

struct quiet_member
{
    using channel_type = pio::polymorphic_byte_channel;
    static constexpr std::array<std::string_view, 1> mux_schemes{"tcp"};
    static constexpr pio::transport_kind mux_tier = pio::transport_kind::remote;

    pio::listen_result listen(const pio::endpoint &ep)
    {
        return pio::bound_endpoint{ep, 0, false};
    }

    void close()
    {
    }

    void set_accept_config(const pio::accept_config &)
    {
    }

    void on_accepted(move_only_function<void(channel_ptr)>)
    {
    }

    void on_error(move_only_function<void(pio::io_error)>)
    {
    }

    void on_closed(move_only_function<void()>)
    {
    }
};

struct token_member : quiet_member
{
    tokens dials{};
    tokens cancels{};
    move_only_function<void(channel_ptr, const pio::endpoint &, dial_token)> dialed_cb{};
    move_only_function<void(const pio::endpoint &, pio::io_error, dial_token)> dial_failed_cb{};

    void dial(const pio::endpoint &, dial_token token = {})
    {
        dials.push_back(token);
    }

    void cancel_dial(const pio::endpoint &, dial_token token = {})
    {
        cancels.push_back(token);
    }

    void on_dialed(move_only_function<void(channel_ptr, const pio::endpoint &, dial_token)> cb)
    {
        dialed_cb = std::move(cb);
    }

    void on_dial_failed(move_only_function<void(const pio::endpoint &, pio::io_error, dial_token)> cb)
    {
        dial_failed_cb = std::move(cb);
    }
};

struct udp_token_member : token_member
{
    static constexpr std::array<std::string_view, 1> mux_schemes{"udp"};
};

struct plain_member : quiet_member
{
    std::int32_t dials{0};
    std::int32_t cancels{0};
    move_only_function<void(channel_ptr, const pio::endpoint &)> dialed_cb{};
    move_only_function<void(const pio::endpoint &, pio::io_error)> dial_failed_cb{};

    void dial(const pio::endpoint &)
    {
        ++dials;
    }

    void cancel_dial(const pio::endpoint &)
    {
        ++cancels;
    }

    void on_dialed(move_only_function<void(channel_ptr, const pio::endpoint &)> cb)
    {
        dialed_cb = std::move(cb);
    }

    void on_dial_failed(move_only_function<void(const pio::endpoint &, pio::io_error)> cb)
    {
        dial_failed_cb = std::move(cb);
    }
};

struct channel_policy
{
    using byte_channel_type = pio::polymorphic_byte_channel;
};

template<typename Channel>
struct wrapped
{
    std::unique_ptr<Channel> inner;

    explicit wrapped(std::unique_ptr<Channel> ch)
            : inner(std::move(ch))
    {
    }
};

template<typename Member>
using decorated = pio::decorating_transport<Member, channel_policy, wrapped>;

template<typename T>
concept takes_token = requires(T &t, const pio::endpoint &ep, dial_token token) {
    t.dial(ep, token);
    t.cancel_dial(ep, token);
};

static_assert(takes_token<pio::intra_node_transport<plexus::asio::asio_policy>>);
static_assert(!takes_token<plain_member>);

struct result_log
{
    tokens dialed{};
    tokens failed{};
    std::vector<pio::endpoint> peers{};

    template<typename Transport>
    void install(Transport &transport)
    {
        transport.on_dialed(
                [this](auto ch, const pio::endpoint &ep, dial_token token)
                {
                    REQUIRE(ch);
                    peers.push_back(ep);
                    dialed.push_back(token);
                });
        transport.on_dial_failed(
                [this](const pio::endpoint &ep, pio::io_error, dial_token token)
                {
                    peers.push_back(ep);
                    failed.push_back(token);
                });
    }
};

template<typename Member>
void check_empty_sinks_are_withdrawn()
{
    Member inner;
    decorated<Member> outer{inner};
    outer.on_dialed([](auto, const pio::endpoint &) {});
    outer.on_dial_failed([](const pio::endpoint &, pio::io_error) {});
    REQUIRE(inner.dialed_cb);
    REQUIRE(inner.dial_failed_cb);

    SECTION("nothing")
    {
        outer.on_dialed(nullptr);
        outer.on_dial_failed(nullptr);
    }
    SECTION("an empty function")
    {
        outer.on_dialed(move_only_function<void(std::unique_ptr<typename decorated<Member>::channel_type>, const pio::endpoint &)>{});
        outer.on_dial_failed(move_only_function<void(const pio::endpoint &, pio::io_error)>{});
    }
    CHECK_FALSE(inner.dialed_cb);
    CHECK_FALSE(inner.dial_failed_cb);
}

}

TEST_CASE("mux dial token: a member's completion and its failure reach the sink with the member's token", "[integration][mux][dial_token]")
{
    token_member first;
    udp_token_member second;
    pio::multiplexing_transport<token_member, udp_token_member> mux{[](auto) {}, first, second};
    result_log log;
    log.install(mux);

    second.dialed_cb(empty_channel(), k_peer, k_second);
    first.dialed_cb(empty_channel(), k_peer, k_first);
    second.dial_failed_cb(k_peer, pio::io_error::timed_out, k_second);
    first.dial_failed_cb(k_peer, pio::io_error::timed_out, k_first);

    CHECK(log.dialed == tokens{k_second, k_first});
    CHECK(log.failed == tokens{k_second, k_first});
    CHECK(log.peers == std::vector(4, k_peer));
}

TEST_CASE("mux dial token: each dial refused for its scheme is reported with the token it was given", "[integration][mux][dial_token]")
{
    token_member member;
    std::vector<move_only_function<void()>> posted;
    pio::multiplexing_transport<token_member> mux{[&posted](auto fn) { posted.push_back(std::move(fn)); }, member};
    result_log log;
    log.install(mux);

    mux.dial(k_unserved, k_first);
    mux.dial(k_unserved, k_second);
    mux.dial(k_unserved);
    REQUIRE(log.failed.empty());
    for(auto &fn : posted)
        fn();

    CHECK(log.failed == tokens{k_first, k_second, dial_token{}});
    CHECK(log.peers == std::vector(3, k_unserved));
    CHECK(member.dials.empty());
}

TEST_CASE("mux dial token: a dial takes its token to the routed member and a cancel to each member of the scheme", "[integration][mux][dial_token]")
{
    token_member first;
    token_member second;
    udp_token_member other;
    pio::multiplexing_transport<token_member, token_member, udp_token_member> mux{[](auto) {}, first, second, other};

    mux.dial(k_peer, k_first);
    mux.cancel_dial(k_peer, k_second);
    mux.cancel_dial(k_unserved, k_first);

    CHECK(first.dials == tokens{k_first});
    CHECK(second.dials.empty());
    CHECK(first.cancels == tokens{k_second});
    CHECK(second.cancels == tokens{k_second});
    CHECK(other.dials.empty());
    CHECK(other.cancels.empty());
}

TEST_CASE("mux dial token: a member that takes no token still composes and reports the empty one", "[integration][mux][dial_token]")
{
    plain_member member;
    result_log log;

    SECTION("in the multiplexer")
    {
        pio::multiplexing_transport<plain_member> mux{[](auto) {}, member};
        log.install(mux);
        mux.dial(k_peer, k_first);
        mux.cancel_dial(k_peer, k_first);
        member.dialed_cb(empty_channel(), k_peer);
        member.dial_failed_cb(k_peer, pio::io_error::timed_out);
    }
    SECTION("in the decorator")
    {
        decorated<plain_member> outer{member};
        log.install(outer);
        outer.dial(k_peer, k_first);
        outer.cancel_dial(k_peer, k_first);
        member.dialed_cb(empty_channel(), k_peer);
        member.dial_failed_cb(k_peer, pio::io_error::timed_out);
    }
    CHECK(member.dials == 1);
    CHECK(member.cancels == 1);
    CHECK(log.dialed == tokens{dial_token{}});
    CHECK(log.failed == tokens{dial_token{}});
}

TEST_CASE("mux dial token: the decorator hands a dial's token down and its result's token up", "[integration][mux][dial_token]")
{
    token_member inner;
    decorated<token_member> outer{inner};
    result_log log;
    log.install(outer);

    outer.dial(k_peer, k_first);
    outer.cancel_dial(k_peer, k_second);
    CHECK(inner.dials == tokens{k_first});
    CHECK(inner.cancels == tokens{k_second});

    inner.dialed_cb(empty_channel(), k_peer, k_second);
    inner.dial_failed_cb(k_peer, pio::io_error::timed_out, k_first);
    CHECK(log.dialed == tokens{k_second});
    CHECK(log.failed == tokens{k_first});
    CHECK(log.peers == std::vector(2, k_peer));
}

TEST_CASE("mux dial token: the decorator installs no empty sink on a member that takes the token", "[integration][mux][dial_token]")
{
    check_empty_sinks_are_withdrawn<token_member>();
}

TEST_CASE("mux dial token: the decorator installs no empty sink on a member that takes none", "[integration][mux][dial_token]")
{
    check_empty_sinks_are_withdrawn<plain_member>();
}
