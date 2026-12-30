// Nodes that lose one peer together must not redial it in step, so an unset redial seed comes from the node's own id. Every
// time here is read from a clock the test advances.

#include "plexus/node.h"
#include "plexus/node_options.h"
#include "plexus/executor_verbs.h"

#include "plexus/detail/node_options_resolve.h"

#include "plexus/io/endpoint.h"
#include "plexus/io/dial_token.h"
#include "plexus/io/endpoint_id.h"

#include "plexus/inproc/inproc_bus.h"
#include "plexus/inproc/inproc_timer.h"
#include "plexus/inproc/inproc_channel.h"
#include "plexus/inproc/inproc_executor.h"
#include "plexus/inproc/inproc_transport.h"

#include "plexus/discovery/static_discovery.h"

#include "plexus/testing/inspect.h"
#include "plexus/testing/test_clock.h"

#include <catch2/catch_test_macros.hpp>

#include <chrono>
#include <memory>
#include <vector>
#include <cstddef>
#include <cstdint>
#include <optional>

namespace {

using namespace std::chrono_literals;

using plexus::testing::test_clock;
using plexus::detail::resolved_redial_seed;

const plexus::io::endpoint k_peer{"inproc", "peer"};

struct clock_policy : plexus::executor_verbs<plexus::inproc::inproc_executor<test_clock>>
{
    using byte_channel_type = plexus::inproc::inproc_channel<test_clock>;
    using timer_type        = plexus::inproc::inproc_timer<test_clock>;
    using byte_owner        = std::shared_ptr<const void>;
};

struct timed_transport : plexus::inproc::inproc_transport<test_clock>
{
    using inproc_transport::inproc_transport;

    void dial(const plexus::io::endpoint &ep, plexus::io::dial_token token = {})
    {
        dialed_at.push_back(test_clock::now());
        inproc_transport::dial(ep, token);
    }

    std::vector<test_clock::time_point> dialed_at;
};

using clocked_node = plexus::node<clock_policy, timed_transport>;

plexus::node_id make_id(std::uint8_t seed)
{
    plexus::node_id id{};
    id[0] = std::byte{seed};
    return id;
}

plexus::node_options seeded(std::uint64_t seed)
{
    plexus::node_options opts;
    opts.redial_seed = seed;
    return opts;
}

struct station
{
    station(plexus::inproc::inproc_bus<test_clock> &bus, plexus::inproc::inproc_executor<test_clock> &ex, std::uint8_t id, const plexus::node_options &opts)
            : transport(ex, bus)
            , disc({})
            , node(ex, disc, make_id(id), transport, opts)
    {
    }

    bool connected()
    {
        return plexus::testing::inspect(node).engine().sessions().directory().is_connected(plexus::io::endpoint_id(k_peer));
    }

    bool lost()
    {
        return plexus::testing::inspect(node).engine().sessions().directory().attempt_count(plexus::io::endpoint_id(k_peer)) == 1;
    }

    timed_transport transport;
    plexus::discovery::static_discovery disc;
    clocked_node node;
};

// Two nodes that dialed one peer, which then goes away.
struct bereaved_pair
{
    explicit bereaved_pair(const plexus::node_options &opts)
            : bus()
            , ex(bus)
            , peer(bus, ex, 0x0F, {})
            , one(bus, ex, 0x01, opts)
            , two(bus, ex, 0x02, opts)
    {
        test_clock::reset();
        peer.node.listen(k_peer);
        one.node.dial(k_peer);
        two.node.dial(k_peer);
        ex.drain();
        REQUIRE(one.connected());
        REQUIRE(two.connected());
    }

    template<typename Done>
    void advance_until(Done done)
    {
        for(std::int32_t i = 0; i < 1000 && !done(); ++i)
        {
            test_clock::advance(1ms);
            ex.drain();
        }
        REQUIRE(done());
    }

    void lose_peer()
    {
        peer.node.close();
        advance_until([this] { return one.lost() || two.lost(); });
        REQUIRE(one.lost());
        REQUIRE(two.lost());
        advance_until([this] { return one.transport.dialed_at.size() > 1 && two.transport.dialed_at.size() > 1; });
    }

    plexus::inproc::inproc_bus<test_clock> bus;
    plexus::inproc::inproc_executor<test_clock> ex;
    station peer;
    station one;
    station two;
};

}

TEST_CASE("redial seed: two nodes with default options that lose one peer together redial it at different times", "[node][redial_seed]")
{
    bereaved_pair net{plexus::node_options{}};
    net.lose_peer();
    CHECK(net.one.transport.dialed_at[1] != net.two.transport.dialed_at[1]);
}

TEST_CASE("redial seed: an unset seed follows the node id and a set one is used as given, so nodes that share it redial together", "[node][redial_seed]")
{
    const plexus::node_options unset{};
    CHECK(resolved_redial_seed(make_id(0x01), unset) != resolved_redial_seed(make_id(0x02), unset));
    CHECK(resolved_redial_seed(make_id(0x01), seeded(0x5EED)) == 0x5EED);

    bereaved_pair net{seeded(0x5EED)};
    net.lose_peer();
    CHECK(net.one.transport.dialed_at[1] == net.two.transport.dialed_at[1]);
}
