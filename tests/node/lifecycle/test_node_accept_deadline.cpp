#include "plexus/node.h"
#include "plexus/node_id.h"
#include "plexus/node_options.h"

#include "plexus/io/endpoint.h"
#include "plexus/io/io_error.h"
#include "plexus/io/observer.h"
#include "plexus/io/peer_kind.h"
#include "plexus/io/endpoint_id.h"
#include "plexus/io/handshake_protocol.h"

#include "plexus/inproc/inproc_bus.h"
#include "plexus/inproc/inproc_policy.h"
#include "plexus/inproc/inproc_channel.h"
#include "plexus/inproc/inproc_executor.h"
#include "plexus/inproc/inproc_transport.h"

#include "plexus/discovery/static_discovery.h"

#include "plexus/testing/pump.h"
#include "plexus/testing/inspect.h"

#include <catch2/catch_test_macros.hpp>

#include <chrono>
#include <memory>
#include <vector>
#include <cstddef>
#include <cstdint>
#include <utility>
#include <string_view>

namespace {

using plexus::io::endpoint;
using plexus::inproc::inproc_bus;
using plexus::inproc::inproc_policy;
using plexus::inproc::inproc_channel;
using plexus::inproc::inproc_executor;
using plexus::inproc::inproc_transport;

using clock_type    = std::chrono::steady_clock;
using listener_node = plexus::node<inproc_policy, inproc_transport<>>;

constexpr std::chrono::milliseconds k_window{300};
constexpr std::chrono::milliseconds k_margin{1000};

struct edge_log final : plexus::io::observer
{
    std::int32_t connected;
    std::vector<std::pair<plexus::node_id, plexus::io::handshake_outcome>> rejected;

    edge_log()
            : connected(0)
            , rejected()
    {
    }

    void on_peer_connected(const plexus::node_id &, std::string_view, plexus::io::peer_kind) override
    {
        ++connected;
    }

    void on_peer_rejected(const plexus::node_id &id, std::string_view, plexus::io::handshake_outcome reason) override
    {
        rejected.emplace_back(id, reason);
    }
};

struct silent_dialer
{
    bool closed;
    inproc_transport<> transport;
    std::unique_ptr<inproc_channel<>> channel;

    silent_dialer(inproc_executor<> &ex, inproc_bus<> &bus)
            : closed(false)
            , transport(ex, bus)
            , channel()
    {
        transport.on_dialed([this](std::unique_ptr<inproc_channel<>> ch, const endpoint &, plexus::io::dial_token) { hold(std::move(ch)); });
    }

    void hold(std::unique_ptr<inproc_channel<>> ch)
    {
        channel = std::move(ch);
        channel->on_error([this](plexus::io::io_error) { closed = true; });
        channel->on_closed([this] { closed = true; });
    }
};

plexus::node_id make_id(std::uint8_t seed)
{
    plexus::node_id id{};
    id[0] = std::byte{seed};
    return id;
}

plexus::node_options make_opts()
{
    plexus::node_options opts;
    opts.handshake_timeout = k_window;
    return opts;
}

static_assert(plexus::io::point_to_point_scheme("serial"));
static_assert(!plexus::io::point_to_point_scheme("tcp"));
static_assert(!plexus::io::point_to_point_scheme("inproc"));

template<typename Pred>
bool step_until(inproc_executor<> &ex, Pred pred, clock_type::time_point until)
{
    while(!pred() && clock_type::now() < until)
        ex.step();
    return pred();
}

}

TEST_CASE("accept deadline: an accepted connection that sends no attach request is closed after one handshake window", "[node][lifecycle]")
{
    inproc_bus<> bus;
    inproc_executor<> ex{bus};
    inproc_transport<> ta{ex, bus};
    inproc_transport<> tb{ex, bus};
    plexus::discovery::static_discovery disc_a{{}};
    plexus::discovery::static_discovery disc_b{{}};
    const endpoint ep_a{"inproc", "host-a:5000"};
    edge_log edges;
    listener_node a{ex, disc_a, make_id(0x0A), ta, make_opts()};
    plexus::testing::inspect(a).engine().observation().fanout().add(edges);
    a.listen(ep_a);

    silent_dialer silent{ex, bus};
    const clock_type::time_point start = clock_type::now();
    silent.transport.dial(ep_a);
    plexus::testing::pump_steps_until(ex, [&] { return silent.channel != nullptr; }, 64);
    REQUIRE(silent.channel != nullptr);
    step_until(ex, [&] { return silent.closed; }, start + k_window + k_margin);
    const clock_type::duration elapsed = clock_type::now() - start;

    REQUIRE(silent.closed);
    CHECK(elapsed >= k_window);
    CHECK(edges.connected == 0);
    REQUIRE(edges.rejected.size() == 1);
    CHECK(edges.rejected.front().first == plexus::node_id{});
    CHECK(edges.rejected.front().second == plexus::io::handshake_outcome::none);

    listener_node b{ex, disc_b, make_id(0x0B), tb, make_opts()};
    b.dial(ep_a);
    REQUIRE(step_until(ex, [&] { return plexus::testing::inspect(b).engine().sessions().directory().is_connected(plexus::io::endpoint_id(ep_a)); }, clock_type::now() + k_margin));
    CHECK(edges.connected == 1);
}
