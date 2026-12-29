#ifndef HPP_GUARD_TESTS_IO_SESSION_WAIT_FIXTURE_H
#define HPP_GUARD_TESTS_IO_SESSION_WAIT_FIXTURE_H

#include "slot_channel.h"
#include "slot_rebuild_fixture.h"

#include "plexus/io/peer_kind.h"
#include "plexus/io/peer_context.h"
#include "plexus/io/peer_session.h"
#include "plexus/io/handshake_fsm.h"
#include "plexus/io/security_seam.h"
#include "plexus/io/lifecycle_event.h"
#include "plexus/io/message_forwarder.h"
#include "plexus/io/procedure_forwarder.h"
#include "plexus/io/subscribe_retry_options.h"

#include "plexus/io/detail/session_hooks.h"

#include "plexus/io/security/attach_policy.h"
#include "plexus/io/security/psk_role_policy.h"

#include "plexus/wire/frame.h"
#include "plexus/wire/handshake.h"
#include "plexus/wire/frame_codec.h"

#include "plexus/log/logger.h"

#include "plexus/node_id.h"

#include "plexus/testing/inspect.h"

#include <span>
#include <chrono>
#include <memory>
#include <vector>
#include <cstddef>
#include <cstdint>
#include <optional>
#include <algorithm>
#include <string_view>

namespace plexus::testing {

inline const node_id k_claimed{std::byte{0x0b}};

inline io::security::keyed_psk held_key()
{
    io::security::keyed_psk key{};
    key.key_id[0] = std::byte{0x01};
    key.material.assign(32, std::byte{0x01});
    return key;
}

inline io::security::hmac_fn constant_mac()
{
    return [](std::span<const std::byte>, std::span<const std::byte>, std::span<std::byte> out) { return out.size() == 32; };
}

inline io::handshake_fsm_config responder_cfg(const io::security::attach_policy *policy)
{
    return {.self_id                  = node_id{std::byte{0x0a}},
            .version_major            = 1,
            .version_minor            = 0,
            .compatible_version_major = 1,
            .compatible_version_minor = 0,
            .attach_policy            = policy,
            .handshake_retry          = 1};
}

// The responder answers a request naming a key id it holds before the dialer proves that key, so a proof-less request
// stands in for a keyless claimant.
inline std::vector<std::byte> attach_request(bool secured)
{
    wire::handshake_request req{.id                       = k_claimed,
                                .version_major            = 1,
                                .version_minor            = 0,
                                .compatible_version_major = 1,
                                .compatible_version_minor = 0,
                                .protocol_version         = wire::k_protocol_version,
                                .fingerprint              = 0,
                                .key_id                   = {},
                                .own_nonce                = {},
                                .cipher_offer             = 0,
                                .chosen_cipher            = 0,
                                .proof                    = {}};
    if(secured)
    {
        req.key_id[0]     = std::byte{0x01};
        req.cipher_offer  = wire::cipher_offer_bits::chacha20_poly1305;
        req.chosen_cipher = wire::cipher_offer_bits::chacha20_poly1305;
    }
    const std::vector<std::byte> payload = wire::encode_handshake_request(req);
    return wire::encode_frame({.type = wire::msg_type::handshake_req, .flags = 0, .session_id = 0, .timestamp_ns = 0, .payload_len = payload.size()}, payload);
}

struct warn_count final : log::logger
{
    std::int32_t lines;

    warn_count()
            : lines(0)
    {
    }

    void warn(std::string_view) override
    {
        ++lines;
    }
};

// One session over the race harness, so a test decides when its timer's expiry is queued and when it runs.
// The admission hook answers `first` once and admits after that.
struct accepted_session
{
    accepted_session(bool secured, bool admitted, bool inbound = true)
            : first(admitted)
            , logger()
            , asked(0)
            , probe()
            , executor()
            , seam()
            , ctx()
            , policy({held_key()}, constant_mac())
            , edges()
            , messages(logger)
            , procedures(executor, std::chrono::hours(1), logger)
            , session()
    {
        ctx.channel = std::make_unique<slot_channel>(executor, probe);
        session.emplace(ctx, executor, responder_cfg(secured ? &policy : nullptr), std::chrono::seconds(1), messages, procedures, inbound, logger);
        if(secured)
            secure();
        session->subscribes().configure(io::subscribe_retry_options{});
        plexus::testing::inspect(*session).hooks().on_lifecycle([this](const io::lifecycle_event &e) { edges.push_back(e.edge); });
        plexus::testing::inspect(*session).hooks().on_admit_complete([this](const node_id &, io::peer_kind) { return asked++ == 0 ? first : true; });
        session->start();
    }

    void secure()
    {
        seam.transcript = [](std::span<const std::byte>, std::span<std::byte, 32> out)
        {
            std::ranges::fill(out, std::byte{0x5a});
            return true;
        };
        session->negotiator().set_security_seam(&seam);
        session->negotiator().set_attach_entropy(
                [](std::span<std::byte> out)
                {
                    std::ranges::fill(out, std::byte{0x33});
                    return true;
                });
        session->negotiator().set_attach_prover(io::security::attach_prover{held_key(), constant_mac()});
        session->negotiator().on_install_security([](const io::security_negotiation &) { return true; });
    }

    void claim(bool secured)
    {
        session->intake().receive(attach_request(secured));
    }

    void queue_expiry()
    {
        executor.timer().manufacture_expiry();
    }

    void run()
    {
        executor.run_posted();
    }

    bool saw(io::lifecycle_edge edge) const
    {
        return std::ranges::find(edges, edge) != edges.end();
    }

    bool first;
    warn_count logger;
    std::int32_t asked;
    channel_probe probe;
    race_executor executor;
    io::security_seam seam;
    io::peer_context<race_policy> ctx;
    io::security::psk_role_policy policy;
    std::vector<io::lifecycle_edge> edges;
    io::message_forwarder<race_policy> messages;
    io::procedure_forwarder<race_policy> procedures;
    std::optional<io::peer_session<race_policy>> session;
};

}

#endif
