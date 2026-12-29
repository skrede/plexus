#include "test_routing_engine_inproc_common.h"

#include "plexus/io/endpoint.h"
#include "plexus/io/endpoint_id.h"

#include "plexus/node_id.h"

#include "plexus/detail/compat.h"

#include <catch2/catch_test_macros.hpp>

#include <span>
#include <chrono>
#include <memory>
#include <cstddef>
#include <cstdint>
#include <utility>

using namespace routing_inproc_fixture;

namespace {

using channel_ptr = std::unique_ptr<inproc_channel<manual_clock>>;

// Counts the dials it has neither answered nor been told to cancel. The rig dials one endpoint only.
struct pending_transport : transport_t
{
    using dialed_fn = plexus::detail::move_only_function<void(channel_ptr, const endpoint &)>;

    pending_transport(inproc_executor<manual_clock> &ex, inproc_bus<manual_clock> &bus)
            : transport_t(ex, bus)
            , dials(0)
            , pending(0)
    {
    }

    void dial(const endpoint &ep)
    {
        ++dials;
        ++pending;
        transport_t::dial(ep);
    }

    void cancel_dial(const endpoint &ep)
    {
        pending = 0;
        transport_t::cancel_dial(ep);
    }

    void on_dialed(dialed_fn cb)
    {
        if(!cb)
            return transport_t::on_dialed(nullptr);
        transport_t::on_dialed(
                [this, cb = std::move(cb)](channel_ptr ch, const endpoint &ep) mutable
                {
                    --pending;
                    cb(std::move(ch), ep);
                });
    }

    std::int32_t dials;
    std::int32_t pending;
};

using pending_engine = plexus::io::routing_engine<manual_policy, pending_transport, manual_clock>;

// A dials B by its endpoint and has a call outstanding when the channel drops, so the redial's tear-down of the old
// session ends that call inside the redial itself.
struct dropped_call
{
    dropped_call()
            : bus()
            , ex(bus)
            , transport_a(ex, bus)
            , transport_b(ex, bus)
            , sink()
            , a(transport_a, ex, make_cfg(0xA1), k_long_timeout, forever_cfg(), k_seed, sink)
            , b(transport_b, ex, make_cfg(0xB2), k_long_timeout, forever_cfg(), k_seed, sink)
            , ep_b{"inproc", "node-b"}
            , id_b(plexus::io::endpoint_id(ep_b))
            , responses(0)
            , pending_after(0)
    {
        manual_clock::reset();
        b.links().listen(ep_b);
        a.links().dial_endpoint(ep_b);
        ex.drain();
        REQUIRE(a.sessions().directory().is_connected(id_b));
        REQUIRE(transport_a.dials == 1);
    }

    template<typename OnLost>
    void redial_during_call(OnLost on_lost)
    {
        const auto on_response = [this, on_lost](plexus::wire::rpc_status, std::span<const std::byte>)
        {
            ++responses;
            on_lost();
        };
        a.call(id_b, "never.answered", {}, on_response, std::chrono::hours(10));
        b.sessions().registry().hang_up(make_id(0xA1));
        ex.drain();
        REQUIRE(responses == 0);

        manual_clock::advance(std::chrono::seconds(30));
        while(responses == 0 && ex.step())
        {
        }
        REQUIRE(responses == 1);
        pending_after = transport_a.pending;
        ex.drain();
    }

    inproc_bus<manual_clock> bus;
    inproc_executor<manual_clock> ex;
    pending_transport transport_a;
    pending_transport transport_b;
    plexus::log::null_logger sink;
    pending_engine a;
    pending_engine b;
    endpoint ep_b;
    plexus::node_id id_b;
    std::int32_t responses;
    std::int32_t pending_after;
};

}

TEST_CASE("redial reentry: a call that the redial ends and that dials the peer afresh leaves one dial pending", "[integration][engine][redial_reentry]")
{
    dropped_call net;
    net.redial_during_call(
            [&net]
            {
                net.a.links().hang_up_endpoint(net.ep_b);
                net.a.links().dial_endpoint(net.ep_b);
            });
    CHECK(net.pending_after == 1);
    CHECK(net.transport_a.dials == 2);
    CHECK(net.a.sessions().directory().is_connected(net.id_b));
    CHECK(net.a.sessions().registry().driver_for(net.id_b).attempt_count() == 0);
}

TEST_CASE("redial reentry: a call that the redial ends and that hangs the peer up leaves no dial pending", "[integration][engine][redial_reentry]")
{
    dropped_call net;
    net.redial_during_call([&net] { net.a.links().hang_up_endpoint(net.ep_b); });
    CHECK(net.pending_after == 0);
    CHECK(net.transport_a.dials == 1);
    CHECK_FALSE(net.a.sessions().directory().is_connected(net.id_b));
}
