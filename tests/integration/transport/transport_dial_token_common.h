#ifndef HPP_GUARD_TESTS_INTEGRATION_TRANSPORT_TRANSPORT_DIAL_TOKEN_COMMON_H
#define HPP_GUARD_TESTS_INTEGRATION_TRANSPORT_TRANSPORT_DIAL_TOKEN_COMMON_H

#include "transport_dial_cancel_common.h"

#include "plexus/io/endpoint.h"
#include "plexus/io/io_error.h"
#include "plexus/io/dial_token.h"
#include "plexus/io/bound_endpoint.h"

#include "plexus/inproc/inproc_executor.h"

#include "plexus/testing/pump.h"

#include <catch2/catch_test_macros.hpp>

#include <asio/io_context.hpp>

#include <memory>
#include <vector>
#include <cstddef>
#include <utility>

namespace transport_dial_token {

using plexus::io::io_error;
using plexus::io::dial_token;

using tokens = std::vector<dial_token>;

inline constexpr dial_token k_first{1, 4};
inline constexpr dial_token k_second{2, 9};

struct failed_dial
{
    io_error error;
    dial_token token;

    bool operator==(const failed_dial &) const = default;
};

using failures = std::vector<failed_dial>;

// Every channel a transport handed over is held, so none is destroyed under its own pending read.
template<typename Channel>
struct token_outcome
{
    tokens connected;
    failures failed;
    std::vector<std::unique_ptr<Channel>> channels;

    template<typename Transport>
    void record(Transport &t)
    {
        t.on_accepted([this](std::unique_ptr<Channel> ch) { channels.push_back(std::move(ch)); });
        t.on_dial_failed([this](const plexus::io::endpoint &, io_error e, dial_token token) { failed.push_back({e, token}); });
        t.on_dialed(
                [this](std::unique_ptr<Channel> ch, const plexus::io::endpoint &, dial_token token)
                {
                    channels.push_back(std::move(ch));
                    connected.push_back(token);
                });
    }

    std::size_t ended() const
    {
        return connected.size() + failed.size();
    }
};

// Each overload runs until the given number of dials has ended and then on, so a second report of one of them is seen.
template<typename Channel>
void run_to_end(::asio::io_context &io, const token_outcome<Channel> &seen, std::size_t dials)
{
    REQUIRE(plexus::testing::pump_until(io, [&] { return seen.ended() >= dials; }));
    transport_dial_cancel::drain(io);
}

template<typename Channel>
void run_to_end(plexus::inproc::inproc_executor<> &ex, const token_outcome<Channel> &seen, std::size_t dials)
{
    ex.drain();
    REQUIRE(seen.ended() >= dials);
}

template<typename Channel, typename Executor, typename Transport>
void check_sibling_survives(Executor &ex, Transport &listener, Transport &dialer, const plexus::io::endpoint &at)
{
    token_outcome<Channel> served;
    token_outcome<Channel> seen;
    served.record(listener);
    seen.record(dialer);
    const plexus::io::listen_result bound = listener.listen(at);
    REQUIRE(bound);

    dialer.dial(bound->local, k_first);
    dialer.dial(bound->local, k_second);
    dialer.cancel_dial(bound->local, k_first);
    CHECK(seen.ended() == 0);
    run_to_end(ex, seen, 2);

    CHECK(seen.failed == failures{{io_error::operation_aborted, k_first}});
    CHECK(seen.connected == tokens{k_second});
}

template<typename Channel, typename Executor, typename Transport>
void check_failure_named(Executor &ex, Transport &dialer, const plexus::io::endpoint &target, io_error expected)
{
    token_outcome<Channel> seen;
    seen.record(dialer);

    dialer.dial(target, k_first);
    CHECK(seen.ended() == 0);
    run_to_end(ex, seen, 1);

    CHECK(seen.failed == failures{{expected, k_first}});
    CHECK(seen.connected.empty());
}

template<typename Channel, typename Executor, typename Transport>
void check_close_names_dials(Executor &ex, Transport &listener, Transport &dialer, const plexus::io::endpoint &at)
{
    token_outcome<Channel> seen;
    seen.record(dialer);
    const plexus::io::listen_result bound = listener.listen(at);
    REQUIRE(bound);

    dialer.dial(bound->local, k_first);
    dialer.close();
    CHECK(seen.ended() == 0);
    run_to_end(ex, seen, 1);

    CHECK(seen.failed == failures{{io_error::operation_aborted, k_first}});
    CHECK(seen.connected.empty());
}

}

#endif
