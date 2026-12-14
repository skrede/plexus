#include "node_psk_common.h"
#include "node_psk_traffic.h"
#include "test_tap_channel.h"

#include "plexus/node_id.h"
#include "plexus/publisher.h"
#include "plexus/subscriber.h"

#include "plexus/testing/inspect.h"

#include <catch2/catch_test_macros.hpp>

#include <span>
#include <chrono>
#include <cstddef>
#include <cstdint>

using namespace node_psk_fixture;

namespace {

using namespace std::chrono_literals;

// A redial is refused as the first attach was, so no connect follows within the settle window.
template<typename Rig>
bool refused_by(Rig &rig, const security_log &refusing, security_kind kind)
{
    const bool reported = poll_until(rig.ex, [&] { return refusing.saw(kind); });
    return reported && !poll_until(rig.ex, [&] { return rig.link.any_connected(); }, 300ms);
}

template<typename Node>
std::int32_t live_sessions(Node &node)
{
    std::int32_t live = 0;
    plexus::testing::inspect(node).engine().sessions().registry().for_each_connected([&live](const plexus::node_id &, auto &) { ++live; });
    return live;
}

}

TEST_CASE("psk node refusal: a peer key id the keystore does not hold is refused", "[node][security][psk]")
{
    const psk_credentials responder = make_credentials({make_key(0x02, 0x02)}, 0x02);
    const psk_credentials dialer    = make_credentials({make_key(0x01, 0x01), make_key(0x02, 0x02)}, 0x01);
    inproc_rig<sealed_inproc> rig{psk_opts(&responder), psk_opts(&dialer)};

    REQUIRE(refused_by(rig, rig.link.log_a, security_kind::downgrade_refused));
}

// The request carries no proof, so the responder holds the session and the dialer rejects the responder's proof before
// any frame confirms it: the handshake authenticates the responder only.
TEST_CASE("psk node refusal: the right key id with the wrong key material is refused by the dialer and leaves the responder no session", "[node][security][psk]")
{
    const psk_credentials responder = make_credentials({make_key(0x01, 0x09)}, 0x01);
    const psk_credentials dialer    = make_credentials({make_key(0x01, 0x01)}, 0x01);
    inproc_rig<sealed_inproc> rig{psk_opts(&responder), psk_opts(&dialer)};
    std::int32_t delivered = 0;
    plexus::subscriber<> at_a{rig.link.a, "psk/to_a", [&delivered](std::span<const std::byte>) { ++delivered; }};
    plexus::subscriber<> at_b{rig.link.b, "psk/to_b", [&delivered](std::span<const std::byte>) { ++delivered; }};
    plexus::publisher<> to_a{rig.link.b, "psk/to_a"};
    plexus::publisher<> to_b{rig.link.a, "psk/to_b"};
    const auto publishing = [&](bool done)
    {
        to_a.publish(k_marker);
        to_b.publish(k_marker);
        return done;
    };

    REQUIRE(poll_until(rig.ex, [&] { return publishing(rig.link.log_b.saw(security_kind::downgrade_refused)); }));
    poll_until(rig.ex, [&] { return publishing(false); }, 300ms);
    REQUIRE(rig.link.log_a.connected == 0);
    REQUIRE(rig.link.log_b.connected == 0);
    REQUIRE(live_sessions(rig.link.a) == 0);
    REQUIRE(delivered == 0);
}

TEST_CASE("psk node refusal: a secured dialer and a plain responder refuse each other", "[node][security][psk]")
{
    const psk_credentials creds = make_credentials(0x51);
    inproc_rig<tapped_inproc, sealed_inproc> rig{psk_opts(nullptr), psk_opts(&creds)};

    REQUIRE(refused_by(rig, rig.link.log_a, security_kind::posture_mismatch));
}

TEST_CASE("psk node refusal: a plain dialer and a secured responder refuse each other", "[node][security][psk]")
{
    const psk_credentials creds = make_credentials(0x51);
    inproc_rig<sealed_inproc, tapped_inproc> rig{psk_opts(&creds), psk_opts(nullptr)};

    REQUIRE(refused_by(rig, rig.link.log_a, security_kind::posture_mismatch));
}
