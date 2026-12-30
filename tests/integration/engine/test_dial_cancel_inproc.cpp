#include "test_routing_engine_inproc_common.h"

#include "plexus/io/endpoint.h"
#include "plexus/io/io_error.h"
#include "plexus/io/dial_token.h"
#include "plexus/io/reconnect_options.h"

#include "plexus/node_id.h"

#include <catch2/catch_test_macros.hpp>

#include <catch2/generators/catch_generators.hpp>

#include <chrono>
#include <memory>
#include <vector>
#include <cstdint>
#include <utility>
#include <optional>

using namespace routing_inproc_fixture;

namespace {

struct counting_transport : transport_t
{
    counting_transport(inproc_executor<manual_clock> &ex, inproc_bus<manual_clock> &bus)
            : transport_t(ex, bus)
            , dials(0)
            , cancels(0)
    {
    }

    void dial(const endpoint &ep, plexus::io::dial_token token = {})
    {
        ++dials;
        transport_t::dial(ep, token);
    }

    void cancel_dial(const endpoint &ep, plexus::io::dial_token token = {})
    {
        ++cancels;
        transport_t::cancel_dial(ep, token);
    }

    std::int32_t dials;
    std::int32_t cancels;
};

using counting_engine = plexus::io::routing_engine<manual_policy, counting_transport, manual_clock>;

constexpr std::chrono::seconds k_dial_timeout{5};

// A dials B with a deadline armed and one failed attempt allowed, so a failure it wrongly counts kills the slot.
struct dialing_pair
{
    explicit dialing_pair(std::chrono::nanoseconds dial_timeout = k_dial_timeout)
            : bus()
            , ex(bus)
            , transport_a(ex, bus)
            , transport_b(ex, bus)
            , sink()
            , a(transport_a, ex, make_cfg(0xA1), k_long_timeout, one_attempt(), k_seed, sink, false, plexus::io::global_default_max_message_bytes, {}, {}, {}, {}, {}, dial_timeout)
            , b(transport_b, ex, make_cfg(0xB2), k_long_timeout, forever_cfg(), k_seed, sink)
            , id_b(make_id(0xB2))
            , ep_b{"inproc", "node-b"}
    {
        manual_clock::reset();
        b.links().listen(ep_b);
    }

    static reconnect_options one_attempt()
    {
        return reconnect_options{std::chrono::milliseconds(100), std::chrono::milliseconds(10000), std::uint32_t{1}, std::nullopt};
    }

    void reach_b()
    {
        a.note_peer(id_b, ep_b);
        a.links().reach_peer(id_b);
    }

    bool dies_while_draining()
    {
        bool dead = false;
        while(ex.step())
            dead = dead || a.sessions().directory().is_dead(id_b);
        return dead;
    }

    inproc_bus<manual_clock> bus;
    inproc_executor<manual_clock> ex;
    counting_transport transport_a;
    counting_transport transport_b;
    plexus::log::null_logger sink;
    counting_engine a;
    counting_engine b;
    plexus::node_id id_b;
    endpoint ep_b;
};

}

TEST_CASE("dial cancel an inproc transport reports a canceled dial once as aborted", "[integration][engine][dial_cancel]")
{
    dialing_pair net;
    transport_t transport(net.ex, net.bus);
    std::vector<plexus::io::io_error> failures;
    bool dialed = false;
    transport.on_dial_failed([&failures](const endpoint &, plexus::io::io_error e, plexus::io::dial_token) { failures.push_back(e); });
    transport.on_dialed([&dialed](std::unique_ptr<inproc_channel<manual_clock>>, const endpoint &, plexus::io::dial_token) { dialed = true; });
    transport.dial(net.ep_b);
    transport.cancel_dial(net.ep_b);
    CHECK(failures.empty());
    net.ex.drain();
    CHECK(failures == std::vector{plexus::io::io_error::operation_aborted});
    CHECK_FALSE(dialed);
}

TEST_CASE("dial cancel a peer forgotten and rediscovered while its dial is in flight is dialed afresh and connects", "[integration][engine][dial_cancel]")
{
    dialing_pair net;
    net.reach_b();
    net.a.forget(net.id_b);
    net.reach_b();
    CHECK(net.transport_a.dials == 2);
    CHECK(net.transport_a.cancels == 1);

    CHECK_FALSE(net.dies_while_draining());
    CHECK(net.a.sessions().directory().is_connected(net.id_b));
    CHECK(net.a.sessions().directory().attempt_count(net.id_b) == 0);
}

TEST_CASE("dial cancel a peer that takes over the endpoint of a canceled dial connects without a failed attempt", "[integration][engine][dial_cancel]")
{
    const auto dial_timeout = GENERATE(std::chrono::nanoseconds::zero(), std::chrono::nanoseconds(k_dial_timeout));
    dialing_pair net{dial_timeout};
    const plexus::node_id moved = make_id(0xC3);
    net.a.note_peer(moved, net.ep_b);
    net.a.links().reach_peer(moved);
    net.a.forget(moved);
    net.a.note_peer(moved, {"inproc", "node-c"});
    net.a.links().reach_peer(moved);
    net.reach_b();
    CHECK(net.transport_a.dials == 3);

    CHECK_FALSE(net.dies_while_draining());
    CHECK(net.a.sessions().directory().is_connected(net.id_b));
    CHECK(net.a.sessions().directory().attempt_count(net.id_b) == 0);
    CHECK(net.transport_a.cancels == 1);
}

TEST_CASE("dial cancel a handshake that expires after its dial was answered counts one failed attempt", "[integration][engine][dial_cancel]")
{
    dialing_pair net;
    std::vector<std::unique_ptr<inproc_channel<manual_clock>>> held;
    transport_t mute(net.ex, net.bus);
    mute.on_accepted([&held](std::unique_ptr<inproc_channel<manual_clock>> ch) { held.push_back(std::move(ch)); });
    REQUIRE(mute.listen({"inproc", "mute"}));
    const plexus::node_id id = make_id(0xC3);
    net.a.note_peer(id, {"inproc", "mute"});
    net.a.links().reach_peer(id);
    net.ex.drain();
    manual_clock::advance(k_dial_timeout * 2);
    net.ex.drain();
    CHECK(net.a.sessions().directory().attempt_count(id) == 0);

    manual_clock::advance(k_long_timeout * 2);
    net.ex.drain();
    CHECK(held.size() == 1);
    CHECK(net.a.sessions().directory().is_dead(id));
    CHECK(net.a.sessions().directory().attempt_count(id) == 1);
    CHECK(net.transport_a.cancels == 0);
}

TEST_CASE("dial cancel a peer forgotten while its dial is in flight is neither redialed nor reported dead", "[integration][engine][dial_cancel]")
{
    dialing_pair net;
    net.reach_b();
    net.a.forget(net.id_b);
    CHECK(net.transport_a.cancels == 1);

    CHECK_FALSE(net.dies_while_draining());
    manual_clock::advance(k_dial_timeout * 10);
    CHECK_FALSE(net.dies_while_draining());
    CHECK(net.transport_a.dials == 1);
    CHECK(net.b.sessions().registry().slot_count() == 0);
}

TEST_CASE("dial cancel a reach on every turn of a dial in flight leaves it to complete", "[integration][engine][dial_cancel]")
{
    dialing_pair net;
    net.reach_b();
    for(std::int32_t turn = 0; turn < 64 && net.ex.step(); ++turn)
        net.a.links().reach_peer(net.id_b);
    CHECK(net.a.sessions().directory().is_connected(net.id_b));
    CHECK(net.transport_a.dials == 1);
    CHECK(net.transport_a.cancels == 0);
}

TEST_CASE("dial cancel an engine closed with a dial in flight settles with nothing left armed", "[integration][engine][dial_cancel]")
{
    dialing_pair net;
    std::int32_t settles = 0;
    net.reach_b();
    net.a.pending().on_settled([&settles] { ++settles; });
    net.a.close();
    net.b.close();
    net.ex.drain();
    CHECK(settles == 1);
    CHECK(net.transport_a.cancels == 1);

    manual_clock::advance(k_dial_timeout * 10);
    CHECK_FALSE(net.ex.step());
    CHECK(net.b.sessions().registry().slot_count() == 0);
}

TEST_CASE("dial cancel no second slot dials an endpoint another slot is dialing", "[integration][engine][dial_cancel]")
{
    dialing_pair net;
    const plexus::node_id other = make_id(0xC3);
    net.reach_b();
    net.a.note_peer(other, net.ep_b);
    net.a.links().reach_peer(other);
    net.a.links().dial_endpoint(net.ep_b);
    CHECK(net.transport_a.dials == 1);

    net.a.forget(other);
    net.ex.drain();
    CHECK(net.transport_a.cancels == 0);
    CHECK(net.a.sessions().directory().is_connected(net.id_b));
}
