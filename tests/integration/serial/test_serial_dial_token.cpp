#include "test_serial_relisten_common.h"

#include "integration/transport/transport_dial_token_common.h"

#include "plexus/asio/serial_channel.h"
#include "plexus/asio/serial_transport.h"

#include "plexus/io/endpoint.h"
#include "plexus/io/io_error.h"

#include <catch2/catch_test_macros.hpp>

#include <asio/io_context.hpp>

#include <unistd.h>

using namespace transport_dial_token;
using namespace serial_relisten_fixture;

TEST_CASE("serial dial token: a canceled dial leaves a sibling to the same port to connect", "[integration][serial][dial_token]")
{
    pty_pair pty;
    ::asio::io_context io;
    pasio::serial_transport transport{io};
    token_outcome<pasio::serial_channel> seen;
    seen.record(transport);
    const pio::endpoint ep = serial_endpoint(::ttyname(pty.slave));

    transport.dial(ep, k_first);
    transport.dial(ep, k_second);
    transport.cancel_dial(ep, k_first);
    CHECK(seen.ended() == 0);
    run_to_end(io, seen, 2);

    CHECK(seen.failed == failures{{io_error::operation_aborted, k_first}});
    CHECK(seen.connected == tokens{k_second});
}

TEST_CASE("serial dial token: a dial whose port cannot be opened fails with its token", "[integration][serial][dial_token]")
{
    ::asio::io_context io;
    pasio::serial_transport transport{io};
    check_failure_named<pasio::serial_channel>(io, transport, serial_endpoint("/dev/plexus-absent-port"), io_error::unknown);
}

TEST_CASE("serial dial token: a transport that closes aborts its pending dial with that dial's token", "[integration][serial][dial_token]")
{
    pty_pair pty;
    ::asio::io_context io;
    pasio::serial_transport transport{io};
    token_outcome<pasio::serial_channel> seen;
    seen.record(transport);

    transport.dial(serial_endpoint(::ttyname(pty.slave)), k_first);
    transport.close();
    CHECK(seen.ended() == 0);
    run_to_end(io, seen, 1);

    CHECK(seen.failed == failures{{io_error::operation_aborted, k_first}});
    CHECK(seen.connected.empty());
}
