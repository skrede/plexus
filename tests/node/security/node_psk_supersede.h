#ifndef HPP_GUARD_TESTS_NODE_SECURITY_NODE_PSK_SUPERSEDE_H
#define HPP_GUARD_TESTS_NODE_SECURITY_NODE_PSK_SUPERSEDE_H

#include "node_psk_edges.h"
#include "node_psk_common.h"
#include "node_psk_traffic.h"
#include "test_tap_channel.h"

#include "plexus/node_id.h"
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

#include "plexus/testing/inspect.h"

#include <chrono>
#include <memory>
#include <vector>
#include <cstddef>
#include <utility>
#include <optional>

namespace node_psk_fixture {

// The edge logs are declared first so they outlive the nodes that report to them.
template<typename LayerA = sealed_inproc>
struct attached_rig
{
    edge_log log_a;
    edge_log log_b;
    inproc_rig<LayerA, sealed_inproc> rig;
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
        plexus::testing::inspect(rig.link.a).engine().observation().fanout().add(log_a);
        plexus::testing::inspect(rig.link.b).engine().observation().fanout().add(log_b);
    }

    bool attached()
    {
        return poll_until(rig.ex, [&] { return rig.link.connected(); }) && delivers_marker(rig.link.a, rig.link.b, rig.ex);
    }
};

inline std::vector<std::byte> request_claiming(const plexus::node_id &claimed)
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
    plexus::node_id claimed;
    plexus::inproc::inproc_transport<> transport;
    std::unique_ptr<plexus::inproc::inproc_channel<>> channel;
    std::optional<std::chrono::steady_clock::time_point> closed_at;

    silent_claimant(plexus::inproc::inproc_executor<> &ex, plexus::inproc::inproc_bus<> &bus, const plexus::node_id &id, bool claims_on_dial = true)
            : claimed(id)
            , transport(ex, bus)
            , channel()
            , closed_at()
    {
        transport.on_dialed(
                [this, claims_on_dial](std::unique_ptr<plexus::inproc::inproc_channel<>> ch, const plexus::io::endpoint &, plexus::io::dial_token)
                {
                    channel = std::move(ch);
                    channel->on_error([this](plexus::io::io_error) { note_closed(); });
                    channel->on_closed([this] { note_closed(); });
                    if(claims_on_dial)
                        claim();
                });
    }

    void claim()
    {
        channel->send(request_claiming(claimed));
    }

    void note_closed()
    {
        if(!closed_at)
            closed_at = std::chrono::steady_clock::now();
    }
};

}

#endif
