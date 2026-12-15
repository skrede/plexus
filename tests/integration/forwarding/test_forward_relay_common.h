#ifndef HPP_GUARD_TESTS_INTEGRATION_FORWARDING_TEST_FORWARD_RELAY_COMMON_H
#define HPP_GUARD_TESTS_INTEGRATION_FORWARDING_TEST_FORWARD_RELAY_COMMON_H

// A deterministic relayed request/response substrate over one inproc bus: leaf nodes with NO direct
// session to each other exchange a request and its response entirely through an intermediary that holds
// no per-correlation state. Each node is a full routing_engine; a leaf learns the far leaf as a via-only
// candidate by ingesting a hand-built peer_report attributed to the relay (the awareness a live relay
// would emit), then route_select over that candidate wraps the call in a forwarded envelope onto the
// relay session. The relay re-resolves each transiting frame by its destination identity — request and
// reply alike — so nothing but the leaves ever correlate the exchange.

#include "test_routing_engine_inproc_common.h"

#include "plexus/discovery/universe.h"

#include "plexus/wire/rpc_status.h"
#include "plexus/wire/peer_report.h"

#include <span>
#include <string>
#include <cstdint>
#include <optional>
#include <string_view>

namespace forward_relay_fixture {

namespace wire = plexus::wire;

using routing_inproc_fixture::engine;
using rpc_forwarder = plexus::io::procedure_forwarder<routing_inproc_fixture::manual_policy>;
using routing_inproc_fixture::manual_clock;
using routing_inproc_fixture::transport_t;
using routing_inproc_fixture::make_cfg;
using routing_inproc_fixture::make_id;
using routing_inproc_fixture::forever_cfg;
using routing_inproc_fixture::k_long_timeout;
using routing_inproc_fixture::k_seed;
using routing_inproc_fixture::as_bytes;
using routing_inproc_fixture::to_string;
using plexus::inproc::inproc_bus;
using plexus::inproc::inproc_executor;
using plexus::io::endpoint;
using plexus::node_id;
using plexus::wire::rpc_status;

// A via-only awareness report: the relay tells `to` it can reach `origin`. seq lets a later withdrawal
// (the same origin/reporter, a higher seq, the withdrawal flag) retire the row it installed.
inline wire::peer_report reach_report(const node_id &origin, std::uint16_t seq = 1, std::uint8_t flags = 0)
{
    wire::peer_report pr{};
    pr.origin          = origin;
    pr.origin_universe = plexus::discovery::k_default_universe;
    pr.hop             = 1;
    pr.seq             = seq;
    pr.flags           = flags;
    return pr;
}

struct call_outcome
{
    std::optional<rpc_status> status;
    std::string response;
};

inline void call_recording(engine &caller, const node_id &server, std::string_view procedure, const std::string &param, call_outcome &out)
{
    caller.call(server, procedure, as_bytes(param),
                [&out](rpc_status s, std::span<const std::byte> ret)
                {
                    out.status   = s;
                    out.response = to_string(ret);
                });
}

// One relay wired to two leaves that have no direct path to each other. The relay dials both leaves
// (their sessions are the relay's direct candidates); each leaf then ingests the relay's report of the
// other leaf so its only route across is the via-relay candidate.
struct relay_line
{
    inproc_bus<manual_clock> bus;
    inproc_executor<manual_clock> ex;
    transport_t t_caller;
    transport_t t_relay;
    transport_t t_server;
    plexus::log::null_logger sink;

    engine caller;
    engine relay;
    engine server;

    node_id id_caller;
    node_id id_relay;
    node_id id_server;
    endpoint ep_caller;
    endpoint ep_relay;
    endpoint ep_server;

    relay_line()
            : ex{bus}
            , t_caller{ex, bus}
            , t_relay{ex, bus}
            , t_server{ex, bus}
            , caller(t_caller, ex, make_cfg(0xC1), k_long_timeout, forever_cfg(), k_seed, sink)
            , relay(t_relay, ex, make_cfg(0x2A), k_long_timeout, forever_cfg(), k_seed, sink)
            , server(t_server, ex, make_cfg(0x53), k_long_timeout, forever_cfg(), k_seed, sink)
            , id_caller{make_id(0xC1)}
            , id_relay{make_id(0x2A)}
            , id_server{make_id(0x53)}
            , ep_caller{"inproc", "reqres-caller"}
            , ep_relay{"inproc", "reqres-relay"}
            , ep_server{"inproc", "reqres-server"}
    {
        caller.links().listen(ep_caller);
        relay.links().listen(ep_relay);
        server.links().listen(ep_server);
        relay.note_peer(id_caller, ep_caller);
        relay.note_peer(id_server, ep_server);
        relay.links().reach_peer(id_caller);
        relay.links().reach_peer(id_server);
        drive();
    }

    void drive()
    {
        ex.drain();
    }

    void advance(std::chrono::nanoseconds d)
    {
        manual_clock::advance(d);
        drive();
    }
};

}

#endif
