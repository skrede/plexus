// Both ends of each pair hold the same role-split keystore, as two nodes configured alike do, so one verifier serves
// the dialer's leg, which checks the responder's proof, and the responder's leg, whose request carries no proof.

#include "test_psk_role_attach_common.h"

#include "plexus/io/endpoint.h"
#include "plexus/io/peer_kind.h"
#include "plexus/io/security_event.h"
#include "plexus/io/lifecycle_event.h"
#include "plexus/io/handshake_protocol.h"

#include "plexus/node_id.h"

#include "plexus/testing/inspect.h"

#include <catch2/catch_test_macros.hpp>

#include <memory>
#include <vector>
#include <cstddef>
#include <cstdint>
#include <utility>
#include <algorithm>

using namespace psk_role_attach_fixture;
using plexus::io::handshake_outcome;
using plexus::io::lifecycle_edge;
using plexus::io::security_kind;

namespace {

keyed_psk psk_key(std::uint8_t id, std::uint8_t seed)
{
    keyed_psk key{};
    key.key_id.fill(std::byte{id});
    key.material.resize(16);
    for(std::size_t i = 0; i < key.material.size(); ++i)
        key.material[i] = static_cast<std::byte>((seed + i) & 0xff);
    return key;
}

std::int32_t count_kind(const std::vector<security_event> &evs, security_kind k)
{
    return static_cast<std::int32_t>(std::ranges::count_if(evs, [k](const security_event &e) { return e.kind == k; }));
}

std::int32_t count_rejected(const std::vector<lifecycle_event> &evs, handshake_outcome reason)
{
    return static_cast<std::int32_t>(std::ranges::count_if(evs, [reason](const lifecycle_event &e) { return e.edge == lifecycle_edge::rejected && e.reason == reason; }));
}

bool saw_edge(const std::vector<lifecycle_event> &evs, lifecycle_edge edge)
{
    return std::ranges::any_of(evs, [edge](const lifecycle_event &e) { return e.edge == edge; });
}

}

TEST_CASE("io.psk_role_attach a session pair holding the same role-split keystore on both ends completes and installs once on each side", "[io][security_attach]")
{
    const keyed_psk dialer_key    = psk_key(0x01, 0xA0);
    const keyed_psk responder_key = psk_key(0x02, 0xB0);

    psk_role_pair l{{dialer_key, responder_key}, dialer_key, responder_key};
    l.drive();

    REQUIRE(l.req.s->status().is_complete());
    REQUIRE(l.resp.s->status().is_complete());
    REQUIRE(l.req.installs == 1);
    REQUIRE(l.resp.installs == 1);
    REQUIRE(l.req.security.empty());
    REQUIRE(l.resp.security.empty());
    REQUIRE(l.req.s->negotiator().authenticated_host_identity().has_value());
    REQUIRE(l.resp.s->negotiator().authenticated_host_identity().has_value());
}

TEST_CASE("io.psk_role_attach a dialer whose key id the responder does not hold is refused on its request", "[io][security_attach]")
{
    const keyed_psk dialer_key    = psk_key(0x01, 0xA0);
    const keyed_psk responder_key = psk_key(0x02, 0xB0);

    psk_role_pair l{{responder_key}, dialer_key, responder_key};
    l.drive();

    REQUIRE_FALSE(l.resp.s->status().is_complete());
    REQUIRE(count_rejected(l.resp.lifecycle, handshake_outcome::reject_unauthorized) == 1);
    REQUIRE(count_kind(l.resp.security, security_kind::downgrade_refused) == 1);
    REQUIRE(l.resp.installs == 0);
    REQUIRE_FALSE(l.req.s->status().is_complete());
    REQUIRE_FALSE(saw_edge(l.req.lifecycle, lifecycle_edge::connected));
    REQUIRE(l.req.installs == 0);
}

TEST_CASE("io.psk_role_attach a failed security install refuses its session as a local crypto failure", "[io][security_attach]")
{
    const keyed_psk dialer_key    = psk_key(0x01, 0xA0);
    const keyed_psk responder_key = psk_key(0x02, 0xB0);

    psk_role_pair l{{dialer_key, responder_key}, dialer_key, responder_key};
    l.req.install_ok = false;
    l.drive();

    REQUIRE(l.req.installs == 1);
    REQUIRE(count_rejected(l.req.lifecycle, handshake_outcome::reject_unauthorized) == 1);
    REQUIRE(count_kind(l.req.security, security_kind::local_crypto_failure) == 1);
    REQUIRE(count_kind(l.req.security, security_kind::posture_mismatch) == 0);
    REQUIRE_FALSE(saw_edge(l.req.lifecycle, lifecycle_edge::connected));
    REQUIRE_FALSE(l.req.s->negotiator().authenticated_host_identity().has_value());
}

TEST_CASE("io.psk_role_attach a dialer whose attach engaged security sends one heartbeat as it completes", "[io][security_attach]")
{
    const keyed_psk dialer_key    = psk_key(0x01, 0xA0);
    const keyed_psk responder_key = psk_key(0x02, 0xB0);

    psk_role_pair l{{dialer_key, responder_key}, dialer_key, responder_key};
    l.drive();

    REQUIRE(l.req.s->status().is_complete());
    REQUIRE(l.resp.s->status().is_complete());
    REQUIRE(l.resp.stamps == 1);
    REQUIRE(l.req.stamps == 0);
}

TEST_CASE("io.psk_role_attach a dialer torn down by its admission hook installs no key and fires no edge", "[io][security_attach]")
{
    const keyed_psk dialer_key    = psk_key(0x01, 0xA0);
    const keyed_psk responder_key = psk_key(0x02, 0xB0);

    psk_role_pair l{{dialer_key, responder_key}, dialer_key, responder_key};
    std::int32_t asked = 0;
    l.transport.on_dialed(
            [&](std::unique_ptr<inproc_channel<>> ch, const plexus::io::endpoint &, plexus::io::dial_token)
            {
                l.req.start(std::move(ch), l.ex, l.sink, 0x02, 0x01, false);
                plexus::testing::inspect(*l.req.s).hooks().on_admit_complete(
                        [&](const plexus::node_id &, plexus::io::peer_kind)
                        {
                            ++asked;
                            l.req.s->tear_down();
                            return true;
                        });
            });
    l.drive();

    REQUIRE(asked == 1);
    REQUIRE(l.req.installs == 0);
    REQUIRE(l.req.lifecycle.empty());
    REQUIRE_FALSE(l.req.s->status().is_complete());
}
