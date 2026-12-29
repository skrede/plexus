#include "test_udp_transport_common.h"

using namespace udp_transport_fixture;

#ifdef PLEXUS_HAVE_TLS_MUX

// The mux header pulls in plexus::tls for its secure member (inert here — never dialed),
// hence the PLEXUS_HAVE_TLS_MUX gate.

    #include "plexus/asio/unix_transport.h"
    #include "plexus/asio/all_backends_mux.h"

    #include "plexus/io/polymorphic_byte_channel.h"

    #include "plexus/tls/tls_transport.h"
    #include "plexus/tls/dtls_transport.h"
    #include "plexus/tls/tls_credential.h"

    #include "plexus/testing/pump.h"

namespace {

namespace ptls = plexus::tls;

// ONE mux face over a (unix, tcp, tls, udp, dtls) quintet. Each face owns its members
// outright — the concrete completion callbacks are single-slot, so the listen face and the
// dial face cannot share a member; a loopback pair gives each side its own quintet. The tls
// and dtls members are inert (a default/invalid credential): no "tls"/"dtls" channel is ever
// dialed here.
struct mux_face
{
    ::asio::io_context &io;
    ptls::tls_credential no_tls;
    pasio::unix_transport local;
    pasio::asio_transport remote;
    ptls::tls_transport secure;
    pasio::udp_transport datagram;
    ptls::dtls_transport secure_datagram;
    pasio::all_backends_mux mux;

    explicit mux_face(::asio::io_context &ctx)
            : io(ctx)
            , local(io)
            , remote(io)
            , secure(io, no_tls)
            , datagram(io)
            , secure_datagram(io, no_tls)
            , mux{[this](auto fn) { pasio::asio_policy::post(io, std::move(fn)); }, local, remote, secure, datagram, secure_datagram}
    {
    }
};

// A loopback pair of mux faces on one io_context. The listen face listens on the
// families a test exercises; the dial face drives a dial of the chosen scheme. The
// dialed (client-side) and accepted (server-side) polymorphic_byte_channels are captured so the
// route + the scheme-survival can be asserted on both ends.
struct mux_pair
{
    ::asio::io_context io;
    mux_face listen_face;
    mux_face dial_face;

    std::optional<plexus::io::endpoint> dialed_ep;
    std::unique_ptr<pio::polymorphic_byte_channel> dialed;
    std::unique_ptr<pio::polymorphic_byte_channel> accepted;

    mux_pair()
            : listen_face(io)
            , dial_face(io)
    {
        listen_face.mux.on_accepted([this](std::unique_ptr<pio::polymorphic_byte_channel> ch) { accepted = std::move(ch); });
        dial_face.mux.on_dialed(
                [this](std::unique_ptr<pio::polymorphic_byte_channel> ch, const plexus::io::endpoint &ep, plexus::io::dial_token)
                {
                    dialed = std::move(ch);
                    dialed_ep.emplace(ep);
                });
    }

    template<typename Pred>
    void pump_until(Pred pred)
    {
        plexus::testing::pump_until(io, pred, std::chrono::seconds(5));
    }
};

}

TEST_CASE("udp mux: a best_effort 'udp' dial routes to the UDP member and a frame flows end-to-end", "[udp][mux][route]")
{
    constexpr int k_iterations = 100;
    int proven                 = 0;
    for(int iter = 0; iter < k_iterations; ++iter)
    {
        mux_pair n;
        n.listen_face.mux.listen({"udp", "127.0.0.1:0"});
        n.pump_until([&] { return n.listen_face.datagram.port() != 0; });
        n.dial_face.mux.dial({"udp", "127.0.0.1:" + std::to_string(n.listen_face.datagram.port())});
        n.pump_until([&] { return n.dialed && n.accepted; });

        REQUIRE(n.dialed != nullptr); // delivered POST-handshake via the UDP member
        REQUIRE(n.accepted != nullptr);
        // The "udp" scheme survives the erasure on both ends — it routed to the datagram
        // member, not a stream member.
        REQUIRE(n.dialed->remote_endpoint().scheme == "udp");
        REQUIRE(n.accepted->remote_endpoint().scheme == "udp");
        REQUIRE(n.dialed_ep.has_value());
        REQUIRE(n.dialed_ep->scheme == "udp");

        // A best_effort frame flows dialer -> acceptor over the erased channel.
        std::optional<std::string> got;
        n.accepted->on_data([&](std::span<const std::byte> b) { got = str_of(b); });
        const std::string payload = "mux-udp-" + std::to_string(iter);
        auto frame                = bytes_of(payload);
        n.dialed->send(frame);
        n.pump_until([&] { return got.has_value(); });
        REQUIRE(got.has_value());
        REQUIRE(*got == payload);
        ++proven;
    }
    REQUIRE(proven == k_iterations);
}

TEST_CASE("udp mux: a reliable 'tcp' dial routes to the TCP member, never touching UDP", "[udp][mux][route]")
{
    mux_pair n;
    n.listen_face.mux.listen({"tcp", "127.0.0.1:0"});
    n.dial_face.mux.dial({"tcp", "127.0.0.1:" + std::to_string(n.listen_face.remote.port())});
    n.pump_until([&] { return n.dialed && n.accepted; });

    REQUIRE(n.dialed != nullptr);
    REQUIRE(n.accepted != nullptr);
    REQUIRE(n.dialed->remote_endpoint().scheme == "tcp");
    REQUIRE(n.accepted->remote_endpoint().scheme == "tcp");
    // The UDP member was never bound — no "udp" dial/listen touched it.
    REQUIRE(n.dial_face.datagram.port() == 0);
    REQUIRE(n.listen_face.datagram.port() == 0);
}

TEST_CASE("udp mux: a reliable_datagram 'udpr' dial routes to the UDP+ARQ member, NEVER TCP", "[udp][mux][route][flip]")
{
    // The route and the channel's reliable mode engage together: the datagram member reads
    // "udpr" and mints a reliable-datagram channel (its send() drives the selective-repeat
    // engine). reliable_datagram is NEVER served over bare best_effort UDP.
    mux_pair n;
    // The listen face accepts on UDP AND TCP, so a "udpr" dial landing on the stream member
    // would show.
    n.listen_face.mux.listen({"udp", "127.0.0.1:0"});
    n.listen_face.mux.listen({"tcp", "127.0.0.1:0"});
    n.pump_until([&] { return n.listen_face.datagram.port() != 0; });

    // Dial "udpr" at the UDP member's port: a reliable_datagram demand routes to the
    // datagram member with the ARQ. The dialed channel reports "udpr" — proof it rode
    // the datagram member in reliable mode, NOT the TCP stream.
    n.dial_face.mux.dial({"udpr", "127.0.0.1:" + std::to_string(n.listen_face.datagram.port())});
    n.pump_until([&] { return n.dialed && n.accepted; });

    REQUIRE(n.dialed != nullptr);
    REQUIRE(n.accepted != nullptr);
    REQUIRE(n.dialed->remote_endpoint().scheme == "udpr"); // routed to the UDP+ARQ member
    REQUIRE(n.accepted->remote_endpoint().scheme == "udpr");
    // The dial face's TCP (remote stream) member was NEVER engaged for the "udpr" dial.
    REQUIRE(n.dial_face.remote.port() == 0);

    // And it delivers in-order reliably: a frame flows through the erased channel's single
    // send() verb (which drives the ARQ) and the acceptor posts it identically.
    std::optional<std::string> got;
    n.accepted->on_data([&](std::span<const std::byte> b) { got = str_of(b); });
    const std::string payload = "mux-udpr-reliable";
    auto frame                = bytes_of(payload);
    n.dialed->send(frame);
    n.pump_until([&] { return got.has_value(); });
    REQUIRE(got.has_value());
    REQUIRE(*got == payload);
}

#endif
