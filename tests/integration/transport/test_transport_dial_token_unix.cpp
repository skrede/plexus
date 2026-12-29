#include "transport_dial_token_common.h"

#include "plexus/asio/unix_channel.h"
#include "plexus/asio/unix_transport.h"

#include "plexus/io/endpoint.h"
#include "plexus/io/io_error.h"

#include "plexus/testing/platform.h"

#include <catch2/catch_test_macros.hpp>

#include <asio/io_context.hpp>

#include <asio/local/stream_protocol.hpp>

#include <string>
#include <filesystem>
#include <system_error>

namespace pasio = plexus::asio;

using namespace transport_dial_token;
using local = ::asio::local::stream_protocol;

namespace {

struct unix_pair
{
    unix_pair()
            : dir(plexus::testing::make_temp_dir("pxdt-"))
            , at{"unix", (dir / "s").string()}
            , io()
            , listener(io)
            , dialer(io)
    {
    }

    ~unix_pair()
    {
        plexus::testing::remove_socket_path(at.address);
        std::error_code ec;
        std::filesystem::remove_all(dir, ec);
    }

    std::filesystem::path dir;
    plexus::io::endpoint at;
    ::asio::io_context io;
    pasio::unix_transport listener;
    pasio::unix_transport dialer;
};

}

TEST_CASE("transport dial token: a canceled unix dial leaves a sibling to the same endpoint to connect", "[integration][transport][unix][dial_token]")
{
    unix_pair p;
    check_sibling_survives<pasio::unix_channel>(p.io, p.listener, p.dialer, p.at);
}

TEST_CASE("transport dial token: a unix dial that is refused or names no path fails with its token", "[integration][transport][unix][dial_token]")
{
    unix_pair p;
    local::acceptor not_listening{p.io, local{}};
    not_listening.bind(local::endpoint{p.at.address});

    check_failure_named<pasio::unix_channel>(p.io, p.dialer, p.at, io_error::connection_refused);
    check_failure_named<pasio::unix_channel>(p.io, p.dialer, {"unix", ""}, io_error::invalid_endpoint);
}

TEST_CASE("transport dial token: a unix transport that closes aborts its pending dial with that dial's token", "[integration][transport][unix][dial_token]")
{
    unix_pair p;
    check_close_names_dials<pasio::unix_channel>(p.io, p.listener, p.dialer, p.at);
}
