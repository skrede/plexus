#ifndef HPP_GUARD_TESTS_ORACLE_DESTRUCTION_CELLS_H
#define HPP_GUARD_TESTS_ORACLE_DESTRUCTION_CELLS_H

#include "destruction_matrix_common.h"

#include "plexus/node_id.h"

#include "plexus/io/endpoint_id.h"

#include <catch2/catch_test_macros.hpp>

#include <array>
#include <cstddef>
#include <cstdint>
#include <string_view>

namespace destruction {

enum class scenario : std::uint8_t
{
    idle,
    mid_handshake,
    pending_request,
    relaying,
    in_subscriber_callback,
    timer_armed
};

inline constexpr std::array<std::string_view, 6> k_scenario_names{
        "idle", "mid-handshake", "established with a pending request", "relaying with forwarded traffic in flight", "inside a subscriber callback", "timer armed"};

inline constexpr std::byte k_sample[] = {std::byte{0x01}, std::byte{0x02}};

// Every node browses its own empty table, so a session exists only where a test dials one.
struct pair_cell
{
    pair_cell()
            : env()
            , s(env, 0x0A, "host-s:5000")
            , p(env, 0x0B, "host-p:6000")
    {
    }

    oracle_env env;
    station<matrix_node> s;
    station<matrix_node> p;
};

// The bystander w hosts the subscriber callback the teardown runs inside; it is never destroyed.
struct triple_cell
{
    triple_cell()
            : env()
            , s(env, 0x0A, "host-s:5000")
            , p(env, 0x0B, "host-p:6000")
            , w(env, 0x0C, "host-w:7000")
    {
    }

    oracle_env env;
    station<matrix_node> s;
    station<matrix_node> p;
    station<matrix_node> w;
};

// The relay dials both leaves, which never meet, so every frame between them transits it.
struct relay_cell
{
    relay_cell()
            : env()
            , o(env, 0x1A, "host-o:5000")
            , k(env, 0x1C, "host-k:6000")
            , r(env, 0x1B, "host-r:7000")
    {
    }

    oracle_env env;
    station<matrix_node> o;
    station<matrix_node> k;
    station<matrix_relay> r;
};

template<typename Node>
plexus::testing::engine_t<Node> &engine_of(station<Node> &s)
{
    return plexus::testing::inspect(s.node()).engine();
}

template<typename Node>
plexus::node_id slot_of(const station<Node> &s)
{
    return plexus::io::endpoint_id(s.endpoint());
}

template<typename Pred>
void step_until(oracle_env &env, Pred pred)
{
    for(std::int32_t i = 0; i < 100000 && !pred(); ++i)
    {
        if(!env.ex.step())
            break;
    }
    REQUIRE(pred());
}

template<typename Cell>
void establish(Cell &c)
{
    c.s.node().dial(c.p.endpoint());
    c.env.ex.drain();
    REQUIRE(engine_of(c.s).sessions().directory().is_connected(slot_of(c.p)));
}

}

#endif
