#if defined(PLEXUS_HAVE_CRYPTO)
    #include "tls_retire_drain_common.h"
#endif

#include "plexus/asio/asio_listener.h"

#if defined(PLEXUS_HAVE_CRYPTO)
    #include "plexus/tls/tls_transport.h"
#endif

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

#if defined(PLEXUS_HAVE_CRYPTO)
TEST_CASE("listen a second listener on a bound TLS port returns address_in_use", "[integration][tls][listen]")
{
    tls_retire_drain::mutual_credentials creds;
    ::asio::io_context io;
    plexus::tls::tls_transport first{io, creds.server};
    plexus::tls::tls_transport second{io, creds.server};
    std::vector<pio::io_error> errors;
    first.on_error([&errors](pio::io_error e) { errors.push_back(e); });
    second.on_error([&errors](pio::io_error e) { errors.push_back(e); });

    const pio::listen_result bound = first.listen({"tls", "127.0.0.1:0"});
    REQUIRE(bound.has_value());
    const pio::listen_result conflict = second.listen(bound->local);
    REQUIRE_FALSE(conflict.has_value());
    CHECK(conflict.error() == pio::io_error::address_in_use);
    CHECK(second.listen({"tls", "127.0.0.1:0"}).has_value());
    second.close();
    first.close();
    io.poll();
    CHECK(errors.empty());
}
#endif
