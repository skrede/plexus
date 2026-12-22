#include "plexus/asio/asio_listener.h"

#include "plexus/io/endpoint.h"
#include "plexus/io/io_error.h"
#include "plexus/io/bound_endpoint.h"

#include <catch2/catch_test_macros.hpp>

#include <asio/io_context.hpp>

#include <vector>

namespace pasio = plexus::asio;
namespace pio   = plexus::io;

TEST_CASE("listen a second listener on a bound port returns address_in_use", "[integration][asio][listen]")
{
    ::asio::io_context io;
    pasio::asio_listener first{io};
    pasio::asio_listener second{io};
    std::vector<pio::io_error> errors;
    first.on_error([&errors](pio::io_error e) { errors.push_back(e); });
    second.on_error([&errors](pio::io_error e) { errors.push_back(e); });

    const pio::listen_result bound = first.start({"tcp", "127.0.0.1:0"});
    REQUIRE(bound.has_value());
    const pio::listen_result conflict = second.start(bound->local);
    REQUIRE_FALSE(conflict.has_value());
    CHECK(conflict.error() == pio::io_error::address_in_use);
    second.stop();
    first.stop();
    io.poll();
    CHECK(errors.empty());
}
