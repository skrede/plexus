#include "node_psk_edges.h"
#include "node_psk_common.h"
#include "node_psk_traffic.h"
#include "test_tap_channel.h"

#include "plexus/node_options.h"

#include "plexus/wire/frame.h"
#include "plexus/wire/handshake.h"
#include "plexus/wire/frame_codec.h"

#include "plexus/io/endpoint.h"
#include "plexus/io/io_error.h"

#include "plexus/inproc/inproc_bus.h"
#include "plexus/inproc/inproc_channel.h"
#include "plexus/inproc/inproc_executor.h"
#include "plexus/inproc/inproc_transport.h"

#include "plexus/discovery/static_discovery.h"

#include <catch2/catch_test_macros.hpp>

#include <chrono>
#include <memory>
#include <vector>
#include <cstddef>
#include <utility>
#include <optional>

using namespace node_psk_fixture;

namespace {

using namespace std::chrono_literals;
using clock_type = std::chrono::steady_clock;

const plexus::io::endpoint k_host_a{"inproc", "host-a:5000"};

// The edge logs are declared first so they outlive the nodes that report to them.
struct attached_rig
{
    edge_log log_a;
    edge_log log_b;
    inproc_rig<sealed_inproc> rig;
    plexus::inproc::inproc_transport<> tm;
    sealed_inproc lm;
    plexus::discovery::static_discovery dm;

    attached_rig(const plexus::node_options &opts_a, const plexus::node_options &opts_b)
            : log_a()
            , log_b()
            , rig(opts_a, opts_b)
            , tm(rig.ex, rig.bus)
            , lm(tm)
            , dm({})
    {
        rig.link.a.router().add_observer(log_a);
        rig.link.b.router().add_observer(log_b);
    }

    bool attached()
    {
        return poll_until(rig.ex, [&] { return rig.link.connected(); }) && delivers_marker(rig.link.a, rig.link.b, rig.ex);
    }
};

std::vector<std::byte> request_claiming(const plexus::node_id &claimed)
{
    const plexus::node_options defaults;
    const plexus::wire::handshake_request req{.id                       = claimed,
                                              .version_major            = defaults.handshake.version_major,
                                              .version_minor            = defaults.handshake.version_minor,
                                              .compatible_version_major = defaults.handshake.compatible_version_major,
                                              .compatible_version_minor = defaults.handshake.compatible_version_minor,
                                              .protocol_version         = plexus::wire::k_protocol_version,
                                              .fingerprint              = 0,
                                              .key_id                   = {std::byte{0x01}},
                                              .own_nonce                = {},
                                              .cipher_offer             = plexus::wire::cipher_offer_bits::chacha20_poly1305,
                                              .chosen_cipher            = plexus::wire::cipher_offer_bits::chacha20_poly1305,
                                              .proof                    = {}};
    const std::vector<std::byte> payload = plexus::wire::encode_handshake_request(req);
    const plexus::wire::frame_header hdr{.type = plexus::wire::msg_type::handshake_req, .flags = 0, .session_id = 0, .timestamp_ns = 0, .payload_len = payload.size()};
    return plexus::wire::encode_frame(hdr, payload);
}

// An honest node without the key closes as it refuses the responder's proof, so only a raw channel stays silent.
struct silent_claimant
{
    plexus::inproc::inproc_transport<> transport;
    std::unique_ptr<plexus::inproc::inproc_channel<>> channel;
    std::optional<clock_type::time_point> closed_at;

    silent_claimant(plexus::inproc::inproc_executor<> &ex, plexus::inproc::inproc_bus<> &bus, const plexus::node_id &claimed)
            : transport(ex, bus)
            , channel()
            , closed_at()
    {
        transport.on_dialed(
                [this, claimed](std::unique_ptr<plexus::inproc::inproc_channel<>> ch, const plexus::io::endpoint &)
                {
                    channel = std::move(ch);
                    channel->on_error([this](plexus::io::io_error) { note_closed(); });
                    channel->on_closed([this] { note_closed(); });
                    channel->send(request_claiming(claimed));
                });
    }

    void note_closed()
    {
        if(!closed_at)
            closed_at = clock_type::now();
    }
};

}

TEST_CASE("psk node supersede: a dialer without the key claiming an attached peer's id leaves the incumbent serving", "[node][security][psk]")
{
    const psk_credentials good     = make_credentials({make_key(0x01, 0x01)}, 0x01);
    const psk_credentials attacker = make_credentials({make_key(0x01, 0x09)}, 0x01);
    attached_rig r{psk_opts(&good), psk_opts(&good)};
    REQUIRE(r.attached());
    const std::int32_t a_disconnected = r.log_a.disconnected;
    const std::int32_t b_disconnected = r.log_b.disconnected;

    security_log log_m;
    sealed_inproc::node_type m(r.rig.ex, r.dm, make_id(0x0b), r.lm.outer, psk_opts(&attacker));
    m.router().add_observer(log_m);
    m.dial(k_host_a);
    REQUIRE(poll_until(r.rig.ex, [&] { return log_m.saw(security_kind::downgrade_refused); }));
    poll_until(r.rig.ex, [] { return false; }, 300ms);

    CHECK(r.log_a.disconnected == a_disconnected);
    CHECK(r.log_b.disconnected == b_disconnected);
    CHECK(r.log_a.rejected == 0);
    CHECK(live_sessions(r.rig.link.a) == 1);
    CHECK(delivers_fresh(r.rig.link.a, r.rig.link.b, r.rig.ex));
}

TEST_CASE("psk node supersede: a restarted peer holding the key replaces its stale session once its first sealed frame opens", "[node][security][psk]")
{
    const psk_credentials good = make_credentials({make_key(0x01, 0x01)}, 0x01);
    attached_rig r{psk_opts(&good), psk_opts(&good)};
    REQUIRE(poll_until(r.rig.ex, [&] { return r.rig.link.connected(); }));

    edge_log log_c;
    sealed_inproc::node_type c(r.rig.ex, r.dm, make_id(0x0b), r.lm.outer, psk_opts(&good));
    c.router().add_observer(log_c);
    c.dial(k_host_a);
    REQUIRE(poll_until(r.rig.ex, [&] { return log_c.connected > 0; }));
    REQUIRE(delivers_marker(r.rig.link.a, c, r.rig.ex));

    CHECK(r.log_a.connected == 1);
    CHECK(r.log_a.reconnected == 0);
    CHECK(r.log_a.disconnected == 0);
    CHECK(live_sessions(r.rig.link.a) == 1);
}

TEST_CASE("psk node supersede: a newcomer that never sends a sealed frame is closed after one handshake window while the incumbent serves", "[node][security][psk]")
{
    const psk_credentials good = make_credentials({make_key(0x01, 0x01)}, 0x01);
    warn_log warns;
    plexus::node_options opts_a = psk_opts(&good);
    opts_a.handshake_timeout    = 300ms;
    opts_a.logger               = &warns;
    attached_rig r{opts_a, psk_opts(&good)};
    REQUIRE(r.attached());

    silent_claimant raw{r.rig.ex, r.rig.bus, make_id(0x0b)};
    const clock_type::time_point dialed = clock_type::now();
    raw.transport.dial(k_host_a);
    const bool closed = poll_until(r.rig.ex, [&] { return raw.closed_at.has_value(); }, 1300ms);

    CHECK(closed);
    if(closed)
    {
        CHECK(*raw.closed_at - dialed >= 300ms);
        CHECK(*raw.closed_at - dialed <= 1300ms);
    }
    CHECK(r.log_a.connected == 1);
    CHECK(r.log_a.disconnected == 0);
    CHECK(r.log_a.rejected == 0);
    CHECK(r.log_b.disconnected == 0);
    CHECK(warns.starting_with("plexus: unconfirmed session claiming ") == 1);
    CHECK(delivers_fresh(r.rig.link.a, r.rig.link.b, r.rig.ex));
}
