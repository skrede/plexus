#ifndef HPP_GUARD_TESTS_INTEGRATION_SESSION_TEST_REACH_GUARD_COMMON_H
#define HPP_GUARD_TESTS_INTEGRATION_SESSION_TEST_REACH_GUARD_COMMON_H

#include "test_routing_engine_inproc_common.h"

#include "plexus/io/endpoint.h"
#include "plexus/io/reconnect_options.h"

#include "plexus/node_id.h"

#include <chrono>
#include <cstddef>
#include <cstdint>
#include <optional>

namespace reach_guard_fixture {

using namespace routing_inproc_fixture;

constexpr auto k_ceiling = std::chrono::milliseconds(10001);
constexpr auto k_tick    = std::chrono::milliseconds(100);

inline reconnect_options bounded_cfg(std::optional<std::uint32_t> attempts, std::optional<std::chrono::milliseconds> elapsed)
{
    return reconnect_options{std::chrono::milliseconds(100), std::chrono::milliseconds(10000), attempts, elapsed};
}

struct guarded_pair
{
    inproc_bus<manual_clock> bus;
    inproc_executor<manual_clock> ex;
    transport_t transport_a;
    transport_t transport_b;
    plexus::log::null_logger sink;
    engine a;
    engine b;
    plexus::node_id id_a;
    plexus::node_id id_b;
    endpoint ep_a;
    endpoint ep_b;

    explicit guarded_pair(const reconnect_options &redial = forever_cfg(), bool eager = false)
            : ex{bus}
            , transport_a{ex, bus}
            , transport_b{ex, bus}
            , a(transport_a, ex, make_cfg(0xA1), k_long_timeout, redial, k_seed, sink, eager)
            , b(transport_b, ex, make_cfg(0xB2), k_long_timeout, forever_cfg(), k_seed, sink, eager)
            , id_a{make_id(0xA1)}
            , id_b{make_id(0xB2)}
            , ep_a{"inproc", "node-a"}
            , ep_b{"inproc", "node-b"}
    {
        a.links().listen(ep_a);
        b.links().listen(ep_b);
    }

    void advance(std::chrono::nanoseconds d)
    {
        manual_clock::advance(d);
        ex.drain();
    }

    template<typename Done>
    void advance_until(Done done)
    {
        for(std::int32_t i = 0; i < 10 && !done(); ++i)
            advance(k_ceiling);
    }

    engine::session_type *step_into_handshake(const plexus::node_id &key)
    {
        while(a.sessions().directory().session_for(key) == nullptr && ex.step())
        {
        }
        return a.sessions().directory().session_for(key);
    }

    std::size_t complete_sessions_for_b()
    {
        std::size_t n = 0;
        a.sessions().registry().for_each_connected([&](const plexus::node_id &, engine::session_type &s) { n += s.status().peer_identity() == id_b ? 1 : 0; });
        return n;
    }
};

}

#endif
