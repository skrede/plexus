#ifndef HPP_GUARD_TESTS_INTEGRATION_SESSION_TEST_DIAL_EXPIRY_COMMON_H
#define HPP_GUARD_TESTS_INTEGRATION_SESSION_TEST_DIAL_EXPIRY_COMMON_H

#include "recording_observer.h"
#include "test_session_stale_common.h"

#include "plexus/io/endpoint.h"
#include "plexus/io/observer.h"
#include "plexus/io/peer_kind.h"
#include "plexus/io/handshake_fsm.h"
#include "plexus/io/reconnect_backoff.h"
#include "plexus/io/reconnect_options.h"

#include "plexus/wire/frame.h"

#include "plexus/node_id.h"

#include <chrono>
#include <random>
#include <string>
#include <cstddef>
#include <cstdint>
#include <algorithm>
#include <string_view>

namespace dial_expiry_fixture {

using namespace session_stale_fixture;

constexpr auto k_window = std::chrono::milliseconds(200);
constexpr auto k_step   = std::chrono::milliseconds(50);

inline handshake_fsm_config dialer_cfg(std::uint32_t retry = 0, std::uint8_t compatible_major = 1)
{
    handshake_fsm_config cfg     = make_cfg(0xA1);
    cfg.handshake_retry          = retry;
    cfg.compatible_version_major = compatible_major;
    return cfg;
}

inline std::chrono::milliseconds first_backoff(const reconnect_options &cfg, std::uint64_t seed)
{
    std::mt19937_64 rng{seed};
    return plexus::io::compute_backoff(cfg, 1, rng);
}

// A case that checks before a redial is due needs a first draw longer than its check, and the draw depends on the standard library.
inline std::uint64_t seed_with_first_backoff(const reconnect_options &cfg, std::chrono::milliseconds at_least)
{
    std::uint64_t seed = k_seed;
    while(first_backoff(cfg, seed) < at_least)
        ++seed;
    return seed;
}

struct edge_trail final : plexus::io::observer
{
    std::string edges;

    void on_peer_rejected(const plexus::node_id &, std::string_view, plexus::io::handshake_outcome) override
    {
        edges += 'r';
    }

    void on_peer_dead(const plexus::node_id &, std::string_view, plexus::io::peer_kind) override
    {
        edges += 'd';
    }
};

struct expiry_pair
{
    explicit expiry_pair(const reconnect_options &redial = forever_cfg(), std::uint64_t seed = k_seed, const handshake_fsm_config &cfg_a = dialer_cfg())
            : bus()
            , ex(bus)
            , transport_a(ex, bus)
            , transport_b(ex, bus)
            , sink()
            , a(transport_a, ex, cfg_a, k_window, redial, seed, sink)
            , b(transport_b, ex, make_cfg(0xB2), k_long_timeout, forever_cfg(), k_seed, sink)
            , id_a(make_id(0xA1))
            , id_b(make_id(0xB2))
            , ep_a("inproc", "node-a")
            , ep_b("inproc", "node-b")
            , rec()
            , order()
    {
        a.observation().fanout().add(rec);
        a.observation().fanout().add(order);
    }

    ~expiry_pair()
    {
        a.observation().fanout().remove(order);
        a.observation().fanout().remove(rec);
    }

    void advance(std::chrono::nanoseconds d)
    {
        manual_clock::advance(d);
        ex.drain();
    }

    template<typename Done>
    bool advance_until(Done done, std::chrono::nanoseconds limit)
    {
        for(std::chrono::nanoseconds t{0}; !done() && t < limit; t += k_step)
            advance(k_step);
        return done();
    }

    std::size_t requests_on(std::size_t n) const
    {
        const auto &sent = transport_a.relay_at(n).sent();
        return static_cast<std::size_t>(std::ranges::count_if(sent, [](const sent_frame &f) { return f.type == plexus::wire::msg_type::handshake_req; }));
    }

    void reach_muted()
    {
        transport_a.silence(mute::all);
        a.note_peer(id_b, ep_b);
        a.links().reach_peer(id_b);
        ex.drain();
    }

    std::size_t complete_for(stale_engine &e, const plexus::node_id &id)
    {
        std::size_t n = 0;
        e.sessions().registry().for_each_connected([&](const plexus::node_id &, stale_engine::session_type &s) { n += s.status().peer_identity() == id ? 1 : 0; });
        return n;
    }

    inproc_bus<manual_clock> bus;
    inproc_executor<manual_clock> ex;
    tapping_transport transport_a;
    tapping_transport transport_b;
    plexus::log::null_logger sink;
    stale_engine a;
    stale_engine b;
    plexus::node_id id_a;
    plexus::node_id id_b;
    endpoint ep_a;
    endpoint ep_b;
    recording_observer rec;
    edge_trail order;
};

}

#endif
