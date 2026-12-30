#ifndef HPP_GUARD_TESTS_INTEGRATION_SESSION_TEST_PSK_ROLE_ATTACH_COMMON_H
#define HPP_GUARD_TESTS_INTEGRATION_SESSION_TEST_PSK_ROLE_ATTACH_COMMON_H

#include "plexus/io/endpoint.h"
#include "plexus/io/dial_token.h"
#include "plexus/io/peer_context.h"
#include "plexus/io/peer_session.h"
#include "plexus/io/handshake_fsm.h"
#include "plexus/io/security_seam.h"
#include "plexus/io/security_event.h"
#include "plexus/io/lifecycle_event.h"
#include "plexus/io/message_forwarder.h"
#include "plexus/io/procedure_forwarder.h"

#include "plexus/io/security/attach_policy.h"
#include "plexus/io/security/cookie_secret.h"
#include "plexus/io/security/psk_role_policy.h"

#include "plexus/inproc/inproc_bus.h"
#include "plexus/inproc/inproc_policy.h"
#include "plexus/inproc/inproc_channel.h"
#include "plexus/inproc/inproc_executor.h"
#include "plexus/inproc/inproc_transport.h"

#include "plexus/log/logger.h"

#include "plexus/node_id.h"

#include "plexus/testing/inspect.h"

#include <span>
#include <chrono>
#include <memory>
#include <vector>
#include <cstddef>
#include <cstdint>
#include <utility>
#include <optional>

namespace psk_role_attach_fixture {

using plexus::inproc::inproc_bus;
using plexus::inproc::inproc_executor;
using plexus::inproc::inproc_channel;
using plexus::inproc::inproc_transport;
using plexus::inproc::inproc_policy;
using plexus::io::security_seam;
using plexus::io::security_event;
using plexus::io::security_negotiation;
using plexus::io::lifecycle_event;
using plexus::io::handshake_fsm_config;
using plexus::io::security::keyed_psk;
using plexus::io::security::hmac_fn;
using plexus::io::security::rand_fn;
using plexus::io::security::attach_prover;
using plexus::io::security::psk_role_policy;
using session       = plexus::io::peer_session<inproc_policy>;
using msg_forwarder = plexus::io::message_forwarder<inproc_policy>;
using rpc_forwarder = plexus::io::procedure_forwarder<inproc_policy>;

constexpr auto k_long_timeout = std::chrono::hours(1);

inline handshake_fsm_config make_cfg(std::uint8_t id_seed, const psk_role_policy *policy = nullptr)
{
    plexus::node_id id{};
    id[0] = std::byte{id_seed};
    return handshake_fsm_config{
            .self_id = id, .version_major = 1, .version_minor = 0, .compatible_version_major = 1, .compatible_version_minor = 0, .local_fingerprint = {}, .attach_policy = policy};
}

// A deterministic transcript fold, not a hash: the bridge needs only determinism over its input.
inline security_seam fake_seam()
{
    security_seam s;
    s.transcript = [](std::span<const std::byte> in, std::span<std::byte, 32> out)
    {
        for(std::size_t i = 0; i < out.size(); ++i)
        {
            std::byte acc{0x5a};
            for(std::size_t k = 0; k < in.size(); ++k)
                acc ^= in[k] ^ static_cast<std::byte>(k + i);
            out[i] = acc;
        }
        return true;
    };
    return s;
}

// A keyed mixing function in which every key and message bit feeds every output byte, so a wrong key changes the MAC.
inline hmac_fn real_keyed_hmac()
{
    return [](std::span<const std::byte> key, std::span<const std::byte> msg, std::span<std::byte> out)
    {
        if(out.size() != 32)
            return false;
        for(std::size_t i = 0; i < out.size(); ++i)
        {
            std::uint32_t acc = 0x811c9dc5u + static_cast<std::uint32_t>(i);
            for(std::size_t k = 0; k < key.size(); ++k)
                acc = (acc ^ std::to_integer<std::uint32_t>(key[k])) * 0x01000193u + static_cast<std::uint32_t>(k);
            for(std::size_t m = 0; m < msg.size(); ++m)
                acc = (acc ^ std::to_integer<std::uint32_t>(msg[m])) * 0x01000193u + static_cast<std::uint32_t>(m + i);
            out[i] = static_cast<std::byte>(acc & 0xffu);
        }
        return true;
    };
}

inline rand_fn counter_rand(std::uint8_t seed)
{
    auto counter = std::make_shared<std::uint8_t>(std::uint8_t{0});
    return [seed, counter](std::span<std::byte> out)
    {
        for(auto &b : out)
            b = static_cast<std::byte>((seed << 4) ^ (*counter)++);
        return true;
    };
}

// One end shaped as a node is: a role-split verifier over the shared keystore, its own prover key and entropy, an
// engaged seam, and an install hook that counts and returns this end's verdict.
struct psk_role_end
{
    msg_forwarder messages;
    rpc_forwarder procedures;
    plexus::io::peer_context<inproc_policy> ctx;
    std::optional<session> s;
    security_seam seam;
    psk_role_policy policy;
    keyed_psk key;
    std::uint8_t rand_seed;
    std::vector<security_event> security;
    std::vector<lifecycle_event> lifecycle;
    std::int32_t stamps;
    std::int32_t installs;
    bool install_ok;

    psk_role_end(inproc_executor<> &ex, plexus::log::logger &sink, const std::vector<keyed_psk> &keystore, keyed_psk own_key, std::uint8_t seed)
            : messages{sink}
            , procedures{ex, k_long_timeout, sink}
            , seam(fake_seam())
            , policy(keystore, real_keyed_hmac())
            , key(std::move(own_key))
            , rand_seed(seed)
            , stamps(0)
            , installs(0)
            , install_ok(true)
    {
    }

    void start(std::unique_ptr<inproc_channel<>> ch, inproc_executor<> &ex, plexus::log::logger &sink, std::uint8_t self, std::uint8_t peer, bool inbound)
    {
        ctx.channel = std::move(ch);
        ctx.peer_id = make_cfg(peer).self_id;
        s.emplace(ctx, ex, make_cfg(self, &policy), k_long_timeout, messages, procedures, inbound, sink);
        s->negotiator().set_security_seam(&seam);
        s->negotiator().set_attach_entropy(counter_rand(rand_seed));
        s->negotiator().set_attach_prover(attach_prover{key, real_keyed_hmac()});
        plexus::testing::inspect(*s).hooks().on_security([this](const security_event &ev) { security.push_back(ev); });
        plexus::testing::inspect(*s).hooks().on_lifecycle([this](const lifecycle_event &ev) { lifecycle.push_back(ev); });
        plexus::testing::inspect(*s).hooks().on_stamp_seen([this](const plexus::node_id &) { ++stamps; });
        s->negotiator().on_install_security(
                [this](const security_negotiation &)
                {
                    ++installs;
                    return install_ok;
                });
        s->start();
    }
};

struct psk_role_pair
{
    inproc_bus<> bus;
    inproc_executor<> ex;
    inproc_transport<> transport;
    plexus::log::null_logger sink;
    psk_role_end req;
    psk_role_end resp;

    psk_role_pair(const std::vector<keyed_psk> &keystore, keyed_psk dialer_key, keyed_psk responder_key)
            : ex{bus}
            , transport{ex, bus}
            , req(ex, sink, keystore, std::move(dialer_key), 0x0b)
            , resp(ex, sink, keystore, std::move(responder_key), 0x0a)
    {
        transport.on_accepted([this](std::unique_ptr<inproc_channel<>> ch) { resp.start(std::move(ch), ex, sink, 0x01, 0x02, true); });
        transport.on_dialed([this](std::unique_ptr<inproc_channel<>> ch, const plexus::io::endpoint &, plexus::io::dial_token)
                            { req.start(std::move(ch), ex, sink, 0x02, 0x01, false); });
        transport.listen({"inproc", "svc"});
        transport.dial({"inproc", "svc"});
    }

    void drive()
    {
        ex.drain();
    }
};

}

#endif
