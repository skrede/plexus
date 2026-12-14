// The node's public API reaches no routing engine: there is no router(), no engine type alias, and no engine()
// without a key a caller cannot mint. Every negative requirement sits beside a positive one of the same shape over a
// member the node does have, so a misspelled negative cannot hold vacuously. record() still names the engine type
// through its recorder's template argument, so no negative covers it.

#include "plexus/node.h"
#include "plexus/publisher.h"
#include "plexus/node_options.h"

#include "plexus/inproc/inproc_bus.h"
#include "plexus/inproc/inproc_policy.h"
#include "plexus/inproc/inproc_executor.h"
#include "plexus/inproc/inproc_transport.h"

#include "plexus/discovery/static_discovery.h"

#include "plexus/io/observer.h"

#include "plexus/detail/inspection_key.h"

#include "plexus/testing/inspect.h"

#include <catch2/catch_test_macros.hpp>

#include <chrono>
#include <cstddef>
#include <cstdint>
#include <optional>

namespace {

using plexus::inproc::inproc_bus;
using plexus::inproc::inproc_policy;
using plexus::inproc::inproc_executor;
using plexus::inproc::inproc_transport;

using inproc_node = plexus::node<inproc_policy, inproc_transport<>>;
using leaf_node   = plexus::node<plexus::bounded<inproc_policy, 8, 16>, inproc_transport<>>;

template<typename Node>
concept calls_close = requires(Node &node) { node.close(); };

template<typename Node>
concept calls_router = requires(Node &node) { node.router(); };

template<typename Node>
concept calls_const_id = requires(const Node &node) { node.id(); };

template<typename Node>
concept calls_const_router = requires(const Node &node) { node.router(); };

template<typename Node>
concept names_policy_type = requires { typename Node::policy_type; };

template<typename Node>
concept names_engine_type = requires { typename Node::engine_type; };

template<typename Node>
concept calls_keyed_engine = requires(Node &node, plexus::detail::inspection_key key) { node.engine(key); };

template<typename Node>
concept calls_unkeyed_engine = requires(Node &node) { node.engine(); };

template<typename Node>
concept calls_const_keyed_engine = requires(const Node &node, plexus::detail::inspection_key key) { node.engine(key); };

template<typename Node>
concept calls_const_unkeyed_engine = requires(const Node &node) { node.engine(); };

template<typename Node>
concept mints_key_for_engine = requires(Node &node) { node.engine({}); };

template<typename Node>
concept adds_observer = requires(Node &node, plexus::io::observer &o) { node.add_observer(o); };

template<typename Node>
concept removes_observer = requires(Node &node, plexus::io::observer &o) { node.remove_observer(o); };

template<typename Node>
concept seam_names_engine = requires { typename plexus::testing::engine_t<Node>; };

template<typename Node>
struct engine_clause
{
    static_assert(calls_close<Node>, "a nullary member call is well-formed on the node");
    static_assert(!calls_router<Node>, "the node has no router()");
    static_assert(calls_const_id<Node>, "a nullary const member call is well-formed on the node");
    static_assert(!calls_const_router<Node>, "the node has no const router()");
    static_assert(names_policy_type<Node>, "the node names its policy type");
    static_assert(!names_engine_type<Node>, "the node does not name its engine type");
    static_assert(calls_keyed_engine<Node>, "engine() takes an inspection key");
    static_assert(!calls_unkeyed_engine<Node>, "engine() needs the key");
    static_assert(calls_const_keyed_engine<Node>, "const engine() takes an inspection key");
    static_assert(!calls_const_unkeyed_engine<Node>, "const engine() needs the key");
    static_assert(!mints_key_for_engine<Node>, "a caller cannot mint the key");
    static_assert(adds_observer<Node>, "observers register through the node");
    static_assert(removes_observer<Node>, "observers deregister through the node");
    static_assert(seam_names_engine<Node>, "the testing seam names the engine type");
};

template struct engine_clause<inproc_node>;
template struct engine_clause<leaf_node>;

plexus::node_id make_id(std::uint8_t seed)
{
    plexus::node_id id{};
    id[0] = std::byte{seed};
    return id;
}

// Only node a dials, so the pair converges on one session.
plexus::node_options make_opts(bool eager)
{
    plexus::node_options opts;
    opts.reconnect    = plexus::io::reconnect_options{std::chrono::milliseconds(50), std::chrono::milliseconds(2000), std::nullopt, std::nullopt};
    opts.redial_seed  = 0xC0FFEEu;
    opts.dial_eagerly = eager;
    return opts;
}

struct graph_edge_count final : public plexus::io::observer
{
    graph_edge_count()
            : fires(0)
    {
    }

    void on_graph_changed(std::uint64_t) override
    {
        ++fires;
    }

    std::int32_t fires;
};

struct node_pair
{
    inproc_bus<> bus;
    inproc_executor<> ex{bus};
    inproc_transport<> ta{ex, bus};
    inproc_transport<> tb{ex, bus};
    plexus::discovery::static_discovery disc{{}};

    plexus::node_id id_a{make_id(0x0A)};
    plexus::node_id id_b{make_id(0x0B)};

    inproc_node a{ex, disc, id_a, ta, make_opts(true)};
    inproc_node b{ex, disc, id_b, tb, make_opts(false)};
};

}

TEST_CASE("engine unreachable: an observer registered through the node sees a peer join and no edge after its removal", "[node][observer]")
{
    graph_edge_count kept;
    graph_edge_count removed;
    node_pair net;
    net.a.add_observer(kept);
    net.a.add_observer(removed);

    net.a.listen({"inproc", "host-a:5000"});
    net.b.listen({"inproc", "host-b:6000"});
    net.ex.drain();
    REQUIRE(plexus::testing::inspect(net.a).engine().sessions().directory().is_connected(net.id_b));
    REQUIRE(removed.fires > 0);
    REQUIRE(kept.fires == removed.fires);

    net.a.remove_observer(removed);
    const std::int32_t at_removal = removed.fires;
    plexus::publisher<> pub{net.a, "topic"};
    net.ex.drain();
    REQUIRE(kept.fires > at_removal);
    REQUIRE(removed.fires == at_removal);
}
