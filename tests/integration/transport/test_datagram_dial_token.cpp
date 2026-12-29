#include "transport_dial_token_common.h"
#include "transport_dial_cancel_common.h"

#if defined(PLEXUS_HAVE_CRYPTO)
    #include "tls_retire_drain_common.h"
#endif

#include "support/fd_exhaustion.h"

#include "plexus/asio/udp_channel.h"
#include "plexus/asio/udp_transport.h"

#if defined(PLEXUS_HAVE_CRYPTO)
    #include "plexus/tls/dtls_channel.h"
    #include "plexus/tls/dtls_transport.h"
    #include "plexus/tls/tls_credential.h"
#endif

#include "plexus/io/endpoint.h"
#include "plexus/io/io_error.h"
#include "plexus/io/fragmentation.h"
#include "plexus/io/bound_endpoint.h"

#include <catch2/catch_test_macros.hpp>

#include <asio/io_context.hpp>

#include <chrono>

namespace pasio = plexus::asio;
namespace pio   = plexus::io;

using namespace std::chrono_literals;
using namespace transport_dial_token;
using transport_dial_cancel::silent_udp_peer;

namespace {

const pio::endpoint k_any_port{"udp", "127.0.0.1:0"};

struct udp_ends
{
    udp_ends()
            : io()
            , listener(io)
            , dialer(io, pasio::udp_channel::default_max_payload, {5ms, 5ms, 5ms})
    {
    }

    ::asio::io_context io;
    pasio::udp_transport listener;
    pasio::udp_transport dialer;
};

}

TEST_CASE("datagram dial token: a canceled UDP dial leaves a sibling to the same endpoint to connect", "[integration][transport][udp][dial_token]")
{
    ::asio::io_context io;
    pasio::udp_transport listener{io};
    pasio::udp_transport dialer{io};
    check_sibling_survives<pasio::udp_channel>(io, listener, dialer, k_any_port);
}

TEST_CASE("datagram dial token: a UDP dial that names no address or hears no answer fails with its token", "[integration][transport][udp][dial_token]")
{
    udp_ends p;
    const silent_udp_peer peer{p.io};

    check_failure_named<pasio::udp_channel>(p.io, p.dialer, {"udp", "no address"}, io_error::invalid_endpoint);
    check_failure_named<pasio::udp_channel>(p.io, p.dialer, {"udp", peer.address()}, io_error::timed_out);
}

TEST_CASE("datagram dial token: a UDP transport that closes aborts its pending dial with that dial's token", "[integration][transport][udp][dial_token]")
{
    udp_ends p;
    check_close_names_dials<pasio::udp_channel>(p.io, p.listener, p.dialer, k_any_port);
}

#if !defined(_WIN32)
TEST_CASE("datagram dial token: a UDP dial that cannot bind its socket fails with its token", "[integration][transport][udp][dial_token]")
{
    udp_ends p;
    const silent_udp_peer peer{p.io};
    plexus::testing::fd_exhaustion table;
    REQUIRE(table.full());

    check_failure_named<pasio::udp_channel>(p.io, p.dialer, {"udp", peer.address()}, io_error::unknown);
}
#endif

#if defined(PLEXUS_HAVE_CRYPTO)
namespace {

namespace ptls = plexus::tls;

const pio::endpoint k_any_dtls_port{"dtls", "127.0.0.1:0"};

struct dtls_ends
{
    dtls_ends()
            : creds()
            , io()
            , listener(io, creds.server)
            , dialer(io, creds.client)
    {
    }

    tls_retire_drain::mutual_dtls_credentials creds;
    ::asio::io_context io;
    ptls::dtls_transport listener;
    ptls::dtls_transport dialer;
};

}

TEST_CASE("datagram dial token: a canceled DTLS dial leaves a sibling to the same endpoint to connect", "[integration][transport][dtls][dial_token]")
{
    dtls_ends p;
    check_sibling_survives<ptls::dtls_channel>(p.io, p.listener, p.dialer, k_any_dtls_port);
}

TEST_CASE("datagram dial token: a DTLS dial that names no address fails with its token", "[integration][transport][dtls][dial_token]")
{
    dtls_ends p;
    check_failure_named<ptls::dtls_channel>(p.io, p.dialer, {"dtls", "no address"}, io_error::invalid_endpoint);
}

TEST_CASE("datagram dial token: a DTLS dial over the peer cap is refused with its token and leaves the one before it", "[integration][transport][dtls][dial_token]")
{
    dtls_ends p;
    const silent_udp_peer first{p.io};
    const silent_udp_peer second{p.io};
    ptls::dtls_transport dialer{p.io,
                                p.creds.client,
                                ptls::dtls_channel::default_max_payload,
                                pio::global_default_max_message_bytes,
                                pio::reassembly_memory_budget,
                                ptls::dtls_channel::default_retransmit_ceiling,
                                1};
    token_outcome<ptls::dtls_channel> seen;
    seen.record(dialer);

    dialer.dial({"dtls", first.address()}, k_first);
    dialer.dial({"dtls", second.address()}, k_second);
    CHECK(seen.ended() == 0);
    run_to_end(p.io, seen, 1);
    CHECK(seen.failed == failures{{io_error::address_in_use, k_second}});

    dialer.close();
    run_to_end(p.io, seen, 2);
    CHECK(seen.failed == failures{{io_error::address_in_use, k_second}, {io_error::operation_aborted, k_first}});
}

TEST_CASE("datagram dial token: a DTLS dial to a server whose certificate is not pinned fails with its token", "[integration][transport][dtls][dial_token]")
{
    dtls_ends p;
    const ptls::tls_credential pins_itself = p.creds.client_id.dtls_credential(p.creds.client_id.digest);
    ptls::dtls_transport dialer{p.io, pins_itself};
    token_outcome<ptls::dtls_channel> served;
    token_outcome<ptls::dtls_channel> seen;
    served.record(p.listener);
    seen.record(dialer);
    const pio::listen_result bound = p.listener.listen(k_any_dtls_port);
    REQUIRE(bound);

    dialer.dial(bound->local, k_first);
    run_to_end(p.io, seen, 1);

    REQUIRE(seen.failed.size() == 1);
    CHECK(seen.failed.front().token == k_first);
    CHECK(seen.failed.front().error != io_error::timed_out);
    CHECK(seen.connected.empty());
}

TEST_CASE("datagram dial token: a DTLS transport that closes aborts its pending dial with that dial's token", "[integration][transport][dtls][dial_token]")
{
    dtls_ends p;
    check_close_names_dials<ptls::dtls_channel>(p.io, p.listener, p.dialer, k_any_dtls_port);
}

    #if !defined(_WIN32)
TEST_CASE("datagram dial token: a DTLS dial that cannot bind its socket fails with its token", "[integration][transport][dtls][dial_token]")
{
    dtls_ends p;
    const silent_udp_peer peer{p.io};
    plexus::testing::fd_exhaustion table;
    REQUIRE(table.full());

    check_failure_named<ptls::dtls_channel>(p.io, p.dialer, {"dtls", peer.address()}, io_error::unknown);
}
    #endif
#endif
