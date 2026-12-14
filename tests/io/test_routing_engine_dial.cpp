// The dial-by-endpoint oracle for the general point-to-point verb. endpoint_id is a pure digest
// proven for determinism and distinctness; the engine dial path is proven over a two-engine inproc
// link sharing one bus — A dials the endpoint B listens on, the handshake completes both ends, and a
// second dial of the same endpoint mints no second slot (the hash-of-endpoint redial-dedup contract).

#include "plexus/io/endpoint_id.h"
#include "plexus/io/handshake_fsm.h"
#include "plexus/io/routing_engine.h"
#include "plexus/io/reconnect_options.h"

#include "plexus/inproc/inproc_bus.h"
#include "plexus/inproc/inproc_policy.h"
#include "plexus/inproc/inproc_executor.h"
#include "plexus/inproc/inproc_transport.h"

#include "plexus/policy.h"

#include <catch2/catch_test_macros.hpp>

#include <chrono>
#include <cstdint>

using plexus::io::endpoint;
using plexus::io::endpoint_id;
using plexus::io::handshake_fsm_config;
using plexus::io::reconnect_options;
using plexus::inproc::inproc_bus;
using plexus::inproc::inproc_executor;
using plexus::inproc::inproc_policy;
using plexus::inproc::inproc_transport;
using engine = plexus::io::routing_engine<inproc_policy, inproc_transport<>>;

namespace {

constexpr auto k_long_timeout  = std::chrono::hours(1);
constexpr std::uint64_t k_seed = 0xD1A1u;

handshake_fsm_config make_cfg(std::uint8_t id_seed)
{
    plexus::node_id id{};
    id[0] = std::byte{id_seed};
    return handshake_fsm_config{.self_id = id, .version_major = 1, .version_minor = 0, .compatible_version_major = 1, .compatible_version_minor = 0};
}

reconnect_options forever_cfg()
{
    return reconnect_options{std::chrono::milliseconds(5), std::chrono::milliseconds(200), std::nullopt, std::nullopt};
}

// Two engines on ONE shared inproc bus/executor: B listens, A dials B's endpoint. Member ORDER:
// bus/executor/transports BEFORE the engines so destruction unwinds each engine's sessions/channels
// before the bus they register on.
struct dial_pair
{
    inproc_bus<> bus;
    inproc_executor<> ex;
    inproc_transport<> a_transport;
    inproc_transport<> b_transport;
    plexus::log::null_logger sink;
    engine a;
    engine b;

    dial_pair()
            : ex{bus}
            , a_transport{ex, bus}
            , b_transport{ex, bus}
            , a{a_transport, ex, make_cfg(0xA1), k_long_timeout, forever_cfg(), k_seed, sink}
            , b{b_transport, ex, make_cfg(0xB2), k_long_timeout, forever_cfg(), k_seed + 1, sink}
    {
        b.links().listen({"inproc", "svc"});
    }

    int connected_count()
    {
        int n = 0;
        a.sessions().registry().for_each_connected([&](const plexus::node_id &, auto &) { ++n; });
        return n;
    }
};

int count_distinct(std::initializer_list<plexus::node_id> ids)
{
    int distinct = 0;
    for(auto outer = ids.begin(); outer != ids.end(); ++outer)
    {
        bool seen = false;
        for(auto inner = ids.begin(); inner != outer; ++inner)
            seen = seen || (*inner == *outer);
        distinct += seen ? 0 : 1;
    }
    return distinct;
}

}

TEST_CASE("routing_engine_dial: endpoint_id is deterministic and endpoint-distinct", "[io][dial]")
{
    const endpoint serial{"serial", "/dev/ttyUSB0@115200"};
    REQUIRE(endpoint_id(serial) == endpoint_id(serial));

    // The separator byte keeps a scheme/address split ambiguity from colliding.
    REQUIRE(endpoint_id({"se", "rial-x"}) != endpoint_id({"ser", "ial-x"}));
    REQUIRE(count_distinct({endpoint_id({"serial", "/dev/ttyUSB0"}), endpoint_id({"serial", "/dev/ttyUSB1"}), endpoint_id({"inproc", "/dev/ttyUSB0"})}) == 3);
}

TEST_CASE("routing_engine_dial: dialing an endpoint builds exactly one completed slot", "[io][dial]")
{
    dial_pair p;
    const endpoint ep{"inproc", "svc"};

    p.a.links().dial_endpoint(ep);
    p.ex.drain();

    REQUIRE(p.a.sessions().directory().is_connected(endpoint_id(ep)));
    REQUIRE(p.a.sessions().directory().session_for(endpoint_id(ep))->status().session_id() != 0);
    REQUIRE(p.connected_count() == 1);
}

TEST_CASE("routing_engine_dial: reaching a peer whose endpoint another slot already claims does not crash", "[io][dial]")
{
    dial_pair p;
    const endpoint ep{"inproc", "svc"};

    // A provisional dial slot claims the endpoint.
    p.a.links().dial_endpoint(ep);
    p.ex.drain();
    REQUIRE(p.a.sessions().directory().is_connected(endpoint_id(ep)));

    // A discovered peer with a DIFFERENT id advertises the SAME endpoint. ensure_slot must decline
    // (the endpoint is already claimed) and reach must not touch the absent driver — before the slot
    // guard, driver_for's map::at threw std::out_of_range and crashed the node here.
    plexus::node_id other{};
    other[0] = std::byte{0xCC};
    REQUIRE_NOTHROW(
            [&]
            {
                p.a.note_peer(other, ep);
                p.a.links().reach_peer(other);
            }());
    p.ex.drain();

    // The claim holds: the colliding endpoint mints no second connected slot.
    REQUIRE(p.connected_count() == 1);
}

TEST_CASE("routing_engine_dial: redialing the same endpoint mints no second slot", "[io][dial]")
{
    dial_pair p;
    const endpoint ep{"inproc", "svc"};

    p.a.links().dial_endpoint(ep);
    p.ex.drain();
    REQUIRE(p.a.sessions().directory().is_connected(endpoint_id(ep)));
    const auto epoch = p.a.sessions().directory().session_for(endpoint_id(ep))->status().session_id();

    // The same endpoint hashes to the same provisional id, so ensure_slot's find early-returns and
    // endpoint_claimed never trips: the persistent slot and its epoch survive the redial.
    p.a.links().dial_endpoint(ep);
    p.ex.drain();

    REQUIRE(p.connected_count() == 1);
    REQUIRE(p.a.sessions().directory().session_for(endpoint_id(ep))->status().session_id() == epoch);
}
