#include "plexus/asio/udp_transport.h"
#include "plexus/asio/asio_transport.h"
#include "plexus/asio/unix_transport.h"
#include "plexus/asio/all_backends_mux.h"

#include "plexus/tls/tls_transport.h"
#include "plexus/tls/dtls_transport.h"
#include "plexus/tls/tls_credential.h"

#include "plexus/io/endpoint.h"
#include "plexus/io/transport_backend.h"
#include "plexus/io/transport_selector.h"
#include "plexus/io/polymorphic_byte_channel.h"

#include "plexus/policy.h"

#include "plexus/testing/pump.h"

#include <catch2/catch_test_macros.hpp>

#include <asio/io_context.hpp>

#include <chrono>
#include <memory>
#include <string>
#include <cstddef>
#include <optional>

namespace pasio = plexus::asio;
namespace ptls  = plexus::tls;
namespace pio   = plexus::io;

static_assert(plexus::io::transport_backend<pasio::all_backends_mux, plexus::muxify<pasio::asio_policy>>);

namespace {

// Stands up a multiplexing transport over a real AF_UNIX (local) + TCP (remote) pair,
// listening on the remote family at an ephemeral loopback port, dials a remote (scheme
// "tcp") endpoint, and captures BOTH ends: the dialed polymorphic_byte_channel (the client end, via
// on_dialed) and the accepted polymorphic_byte_channel (the server end, via on_accepted). Each
// instance owns a fresh io_context + transports so looped iterations are independent.
struct remote_dial_link
{
    ::asio::io_context io;
    // The secure member is never exercised on this tcp-only route: its credential
    // stays a default (invalid) one — the SSL_CTX is only ever touched when a "tls"
    // channel is actually dialed/accepted, which this link never does.
    ptls::tls_credential no_tls;
    pasio::unix_transport local;
    pasio::asio_transport remote;
    ptls::tls_transport secure;
    // The datagram member stays inert on this tcp-only route — its socket is only ever
    // bound when a "udp" channel is actually dialed/accepted, which this link never does.
    pasio::udp_transport datagram;
    // The secure-datagram (DTLS) member is likewise inert here: it reuses the same default
    // (invalid) credential and binds no socket unless a "dtls" channel is dialed/accepted.
    ptls::dtls_transport secure_datagram;
    pasio::all_backends_mux mux;

    std::optional<pio::endpoint> dialed_ep;
    std::unique_ptr<pio::polymorphic_byte_channel> dialed;
    std::unique_ptr<pio::polymorphic_byte_channel> accepted;

    remote_dial_link()
            : local(io)
            , remote(io)
            , secure(io, no_tls)
            , datagram(io)
            , secure_datagram(io, no_tls)
            , mux{[this](auto fn) { pasio::asio_policy::post(io, std::move(fn)); }, local, remote, secure, datagram, secure_datagram}
    {
        mux.on_dialed(
                [this](std::unique_ptr<pio::polymorphic_byte_channel> ch, const pio::endpoint &ep, pio::dial_token)
                {
                    dialed = std::move(ch);
                    dialed_ep.emplace(ep);
                });
        mux.on_accepted([this](std::unique_ptr<pio::polymorphic_byte_channel> ch) { accepted = std::move(ch); });

        mux.listen({"tcp", "127.0.0.1:0"});
        mux.dial({"tcp", "127.0.0.1:" + std::to_string(remote.port())});
    }

    template<typename Pred>
    void pump_until(Pred pred)
    {
        plexus::testing::pump_until(io, pred, std::chrono::seconds(5));
    }
};

}

TEST_CASE("mux select: a remote endpoint dials over TCP through the erased channel, looped", "[integration][mux][select][asio]")
{
    constexpr int k_iterations = 100;
    int completed              = 0;
    for(int iter = 0; iter < k_iterations; ++iter)
    {
        remote_dial_link l;
        l.pump_until([&] { return l.dialed && l.accepted; });

        REQUIRE(l.dialed != nullptr);
        REQUIRE(l.accepted != nullptr);
        // The selector picked the remote (TCP) transport: the dialed channel reports the
        // "tcp" scheme through the erasure.
        REQUIRE(l.dialed->remote_endpoint().scheme == "tcp");
        // The mux passed the dialed endpoint through unchanged (registry correlation key).
        REQUIRE(l.dialed_ep.has_value());
        REQUIRE(l.dialed_ep->scheme == "tcp");
        ++completed;
    }
    REQUIRE(completed == k_iterations);
}

TEST_CASE("mux select: an ACCEPTED TCP connection carries the tcp scheme through the erasure, looped", "[integration][mux][select][asio]")
{
    constexpr int k_iterations = 100;
    int completed              = 0;
    for(int iter = 0; iter < k_iterations; ++iter)
    {
        remote_dial_link l;
        l.pump_until([&] { return l.dialed && l.accepted; });

        REQUIRE(l.accepted != nullptr);
        // The accepted (inbound, server-side) channel's scheme is inherited from the
        // concrete backend that accepted it — load-bearing for attach-time tier
        // classification of server-side subscribers; it must NOT be lost in the erasure.
        REQUIRE(l.accepted->remote_endpoint().scheme == "tcp");
        ++completed;
    }
    REQUIRE(completed == k_iterations);
}
