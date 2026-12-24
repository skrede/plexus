#include "test_routing_engine_asio_common.h"

#include "plexus/io/endpoint.h"
#include "plexus/io/reconnect_options.h"

#include "plexus/node_id.h"

#include "plexus/log/logger.h"

#include "plexus/testing/pump.h"

#include <catch2/catch_test_macros.hpp>

#include <catch2/generators/catch_generators.hpp>

#include <asio/io_context.hpp>

#include <chrono>
#include <string>
#include <cstdint>
#include <optional>

using namespace routing_asio_fixture;

namespace {

// A dials B over loopback TCP with one failed attempt allowed, so a failure it wrongly counts reports the peer dead.
struct dialing_pair
{
    explicit dialing_pair(std::chrono::nanoseconds dial_timeout)
            : io()
            , sink()
            , transport_a(io)
            , transport_b(io)
            , a(transport_a, io, make_cfg(0xA1), k_long_timeout, one_attempt(), k_seed, sink, false, pio::global_default_max_message_bytes, {}, {}, {}, {}, {}, dial_timeout)
            , b(transport_b, io, make_cfg(0xB2), k_long_timeout, forever_cfg(), k_seed, sink)
            , id_b(make_id(0xB2))
            , ep_b()
    {
        b.links().listen({"tcp", "127.0.0.1:0"});
        ep_b = {"tcp", "127.0.0.1:" + std::to_string(transport_b.port())};
    }

    static reconnect_options one_attempt()
    {
        return reconnect_options{std::chrono::milliseconds(100), std::chrono::milliseconds(1000), std::uint32_t{1}, std::nullopt};
    }

    void reach(const plexus::node_id &id, const endpoint &ep)
    {
        a.note_peer(id, ep);
        a.links().reach_peer(id);
    }

    bool connects_b()
    {
        auto &directory = a.sessions().directory();
        plexus::testing::pump_until(io, [&] { return directory.is_dead(id_b) || directory.is_connected(id_b); }, k_pump_bound);
        return directory.is_connected(id_b);
    }

    ::asio::io_context io;
    plexus::log::null_logger sink;
    pasio::asio_transport transport_a;
    pasio::asio_transport transport_b;
    engine a;
    engine b;
    plexus::node_id id_b;
    endpoint ep_b;
};

constexpr std::chrono::nanoseconds k_no_deadline{0};
constexpr std::chrono::nanoseconds k_deadline{std::chrono::seconds(20)};

}

TEST_CASE("dial cancel over TCP a peer forgotten and reached again while its dial is in flight connects", "[integration][asio][dial_cancel]")
{
    dialing_pair net{GENERATE(k_no_deadline, k_deadline)};
    net.reach(net.id_b, net.ep_b);
    net.a.forget(net.id_b);
    net.reach(net.id_b, net.ep_b);
    CHECK(net.connects_b());
    CHECK(net.a.sessions().directory().attempt_count(net.id_b) == 0);
}

TEST_CASE("dial cancel over TCP a peer that takes over the endpoint of a canceled dial connects", "[integration][asio][dial_cancel]")
{
    dialing_pair net{GENERATE(k_no_deadline, k_deadline)};
    const plexus::node_id moved = make_id(0xC3);
    net.reach(moved, net.ep_b);
    net.a.forget(moved);
    net.reach(moved, {"tcp", "127.0.0.1:1"});
    net.reach(net.id_b, net.ep_b);
    CHECK(net.connects_b());
    CHECK(net.a.sessions().directory().attempt_count(net.id_b) == 0);
}
