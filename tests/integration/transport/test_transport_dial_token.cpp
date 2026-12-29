#include "transport_dial_token_common.h"

#include "plexus/asio/asio_channel.h"
#include "plexus/asio/asio_transport.h"

#include "plexus/inproc/inproc_bus.h"
#include "plexus/inproc/inproc_channel.h"
#include "plexus/inproc/inproc_executor.h"
#include "plexus/inproc/inproc_transport.h"

#include "plexus/io/endpoint.h"
#include "plexus/io/io_error.h"
#include "plexus/io/dial_token.h"
#include "plexus/io/bound_endpoint.h"

#include <catch2/catch_test_macros.hpp>

#include <asio/ip/tcp.hpp>

#include <asio/io_context.hpp>

#include <string>

namespace pasio = plexus::asio;
namespace pio   = plexus::io;

using namespace transport_dial_token;
using tcp            = ::asio::ip::tcp;
using inproc_channel = plexus::inproc::inproc_channel<>;

namespace {

const pio::endpoint k_any_port{"tcp", "127.0.0.1:0"};
const pio::endpoint k_name{"inproc", "peer"};

struct tcp_pair
{
    tcp_pair()
            : io()
            , listener(io)
            , dialer(io)
    {
    }

    ::asio::io_context io;
    pasio::asio_transport listener;
    pasio::asio_transport dialer;
};

struct inproc_pair
{
    inproc_pair()
            : bus()
            , ex(bus)
            , listener(ex, bus)
            , dialer(ex, bus)
    {
    }

    plexus::inproc::inproc_bus<> bus;
    plexus::inproc::inproc_executor<> ex;
    plexus::inproc::inproc_transport<> listener;
    plexus::inproc::inproc_transport<> dialer;
};

}

TEST_CASE("transport dial token: a canceled TCP dial leaves a sibling to the same endpoint to connect", "[integration][transport][dial_token]")
{
    tcp_pair p;
    check_sibling_survives<pasio::asio_channel>(p.io, p.listener, p.dialer, k_any_port);
}

TEST_CASE("transport dial token: a TCP cancel without a token ends only the dial issued without one", "[integration][transport][dial_token]")
{
    tcp_pair p;
    token_outcome<pasio::asio_channel> served;
    token_outcome<pasio::asio_channel> seen;
    served.record(p.listener);
    seen.record(p.dialer);
    const pio::listen_result bound = p.listener.listen(k_any_port);
    REQUIRE(bound);

    p.dialer.dial(bound->local);
    p.dialer.dial(bound->local, k_first);
    p.dialer.cancel_dial(bound->local);
    run_to_end(p.io, seen, 2);

    CHECK(seen.failed == failures{{io_error::operation_aborted, dial_token{}}});
    CHECK(seen.connected == tokens{k_first});
}

TEST_CASE("transport dial token: a TCP dial that is refused or names no address fails with its token", "[integration][transport][dial_token]")
{
    tcp_pair p;
    // Bound without listening, so the port refuses every connect and no other process can take it.
    tcp::acceptor closed_port{p.io, tcp::v4()};
    closed_port.bind({::asio::ip::make_address("127.0.0.1"), 0});
    const std::string port = std::to_string(closed_port.local_endpoint().port());

    check_failure_named<pasio::asio_channel>(p.io, p.dialer, {"tcp", "127.0.0.1:" + port}, io_error::connection_refused);
    check_failure_named<pasio::asio_channel>(p.io, p.dialer, {"tcp", "no address"}, io_error::invalid_endpoint);
}

TEST_CASE("transport dial token: a TCP transport that closes aborts its pending dial with that dial's token", "[integration][transport][dial_token]")
{
    tcp_pair p;
    check_close_names_dials<pasio::asio_channel>(p.io, p.listener, p.dialer, k_any_port);
}

TEST_CASE("transport dial token: a canceled in-process dial leaves a sibling to the same endpoint to connect", "[integration][transport][inproc][dial_token]")
{
    inproc_pair p;
    check_sibling_survives<inproc_channel>(p.ex, p.listener, p.dialer, k_name);
}

TEST_CASE("transport dial token: an in-process dial nobody listens for fails with its token", "[integration][transport][inproc][dial_token]")
{
    inproc_pair p;
    check_failure_named<inproc_channel>(p.ex, p.dialer, k_name, io_error::connection_refused);
}

TEST_CASE("transport dial token: an in-process transport that closes aborts its pending dial with that dial's token", "[integration][transport][inproc][dial_token]")
{
    inproc_pair p;
    check_close_names_dials<inproc_channel>(p.ex, p.listener, p.dialer, k_name);
}
