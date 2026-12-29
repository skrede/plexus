#include "test_routing_engine_inproc_common.h"

#include "plexus/muxify.h"

#include "plexus/io/transport_selector.h"
#include "plexus/io/multiplexing_transport.h"
#include "plexus/io/wire_capturing_transport.h"

#include <catch2/catch_test_macros.hpp>

#include <memory>
#include <cstdint>
#include <utility>

using namespace routing_inproc_fixture;

namespace {

struct bus_member : transport_t
{
    using transport_t::transport_t;
    using channel_type = manual_policy::byte_channel_type;

    static constexpr plexus::io::transport_kind mux_tier = plexus::io::transport_kind::remote;
};

using capture_t      = plexus::io::wire_capturing_transport<transport_t, manual_policy>;
using capture_engine = plexus::io::routing_engine<plexus::io::wire_capturing_policy<manual_policy>, capture_t, manual_clock>;
using mux_t          = plexus::io::multiplexing_transport<bus_member>;
using mux_engine     = plexus::io::routing_engine<plexus::muxify<manual_policy>, mux_t, manual_clock>;

const endpoint k_peer{"inproc", "never-listening"};

struct bus_rig
{
    bus_rig()
            : bus()
            , ex(bus)
            , inner(ex, bus)
            , sink()
    {
    }

    // The dial is queued on the transport itself: one the engine starts leaves a slot whose own queued work also holds
    // the engine open.
    template<typename Engine, typename Transport>
    std::unique_ptr<Engine> engine_over_dialing(Transport &transport)
    {
        auto engine = std::make_unique<Engine>(transport, ex, make_cfg(0xC1), k_long_timeout, forever_cfg(), k_seed, sink);
        transport.dial(k_peer);
        return engine;
    }

    inproc_bus<manual_clock> bus;
    inproc_executor<manual_clock> ex;
    bus_member inner;
    plexus::log::null_logger sink;
};

template<typename Engine>
void require_close_held_until_the_transport_reports(bus_rig &rig, Engine &engine)
{
    std::int32_t settles = 0;
    engine.pending().on_settled([&settles] { ++settles; });

    engine.close();
    CHECK_FALSE(engine.pending().settled());
    CHECK(settles == 0);

    rig.ex.drain();
    CHECK(engine.pending().settled());
    CHECK(settles == 1);
}

}

TEST_CASE("engine close holds until an in-process transport with a queued dial reports its close", "[integration][engine][close]")
{
    bus_rig rig;
    auto closing = rig.engine_over_dialing<engine, transport_t>(rig.inner);
    require_close_held_until_the_transport_reports(rig, *closing);
}

TEST_CASE("engine close holds through a wire-capturing decorator", "[integration][engine][close]")
{
    bus_rig rig;
    capture_t capture(rig.inner);
    auto closing = rig.engine_over_dialing<capture_engine>(capture);
    require_close_held_until_the_transport_reports(rig, *closing);
}

TEST_CASE("engine close holds through a multiplexer", "[integration][engine][close]")
{
    bus_rig rig;
    mux_t mux([&rig](plexus::detail::move_only_function<void()> fn) { rig.ex.post(std::move(fn)); }, rig.inner);
    auto closing = rig.engine_over_dialing<mux_engine>(mux);
    require_close_held_until_the_transport_reports(rig, *closing);
}

TEST_CASE("engine close holds no handler on the transport once the engine is destroyed before the report", "[integration][engine][close]")
{
    bus_rig rig;
    std::int32_t settles = 0;
    std::int32_t probes  = 0;
    auto closing         = rig.engine_over_dialing<engine, transport_t>(rig.inner);
    closing->pending().on_settled([&settles] { ++settles; });
    closing->close();
    closing.reset();

    SECTION("and no later owner replaces it")
    {
        rig.ex.drain();
        CHECK(probes == 0);
    }
    SECTION("and a later owner's handler runs once")
    {
        rig.inner.on_closed([&probes] { ++probes; });
        rig.ex.drain();
        CHECK(probes == 1);
    }
    CHECK(settles == 0);
}

TEST_CASE("engine close holds nothing after the report, so a destroyed engine leaves a later owner's sinks", "[integration][engine][close]")
{
    bus_rig rig;
    std::int32_t failures = 0;
    auto closing          = rig.engine_over_dialing<engine, transport_t>(rig.inner);
    closing->close();
    rig.ex.drain();
    REQUIRE(closing->pending().settled());

    rig.inner.on_dial_failed([&failures](const endpoint &, plexus::io::io_error, plexus::io::dial_token) { ++failures; });
    closing.reset();
    rig.inner.dial(k_peer);
    rig.ex.drain();
    CHECK(failures == 1);
}

TEST_CASE("engine close holds and still settles over a transport an earlier engine closed", "[integration][engine][close]")
{
    bus_rig rig;
    auto earlier = rig.engine_over_dialing<engine, transport_t>(rig.inner);
    require_close_held_until_the_transport_reports(rig, *earlier);
    earlier.reset();

    auto later = rig.engine_over_dialing<engine, transport_t>(rig.inner);
    require_close_held_until_the_transport_reports(rig, *later);
}

TEST_CASE("engine close holds and still settles over a multiplexer whose member an earlier engine closed", "[integration][engine][close]")
{
    bus_rig rig;
    auto earlier = rig.engine_over_dialing<engine, transport_t>(rig.inner);
    require_close_held_until_the_transport_reports(rig, *earlier);
    earlier.reset();

    mux_t mux([&rig](plexus::detail::move_only_function<void()> fn) { rig.ex.post(std::move(fn)); }, rig.inner);
    auto later = rig.engine_over_dialing<mux_engine>(mux);
    require_close_held_until_the_transport_reports(rig, *later);
}
