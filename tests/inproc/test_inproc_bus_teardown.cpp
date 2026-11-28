#include "plexus/inproc/inproc_bus.h"
#include "plexus/inproc/inproc_timer.h"
#include "plexus/inproc/inproc_channel.h"
#include "plexus/inproc/inproc_executor.h"

#include "plexus/io/object_carrier.h"

#include "plexus/detail/loan_pool.h"

#include <catch2/catch_test_macros.hpp>

#include <cstddef>
#include <cstdint>

using namespace plexus::inproc;
using plexus::detail::loan;
using plexus::detail::loan_pool;
using plexus::io::loan_slot;
using plexus::io::object_carrier;

namespace {

// A pool-slot stand-in whose release counts each time the slot drops to zero references.
struct counted_payload
{
    std::int32_t value{0};
    std::int32_t release_calls{0};
    loan_slot slot{};
};

object_carrier make_carrier(counted_payload &p)
{
    p.slot.object  = &p.value;
    p.slot.refs    = 0;
    p.slot.release = [](loan_slot *s)
    {
        auto *owner = reinterpret_cast<counted_payload *>(reinterpret_cast<std::byte *>(s) - offsetof(counted_payload, slot));
        ++owner->release_calls;
    };
    return object_carrier{1, 1, &p.value, 0, 0, &p.slot};
}

struct live_counted
{
    static inline std::int32_t live = 0;

    live_counted()
    {
        ++live;
    }

    ~live_counted()
    {
        --live;
    }
};

struct pair_fixture
{
    inproc_bus<> bus;
    inproc_executor<> ex;
    inproc_channel<> a;
    inproc_channel<> b;

    pair_fixture()
            : ex{bus}
            , a{ex}
            , b{ex}
    {
        a.connect_to(b.local_endpoint());
        b.connect_to(a.local_endpoint());
    }
};

void send_without_stepping(pair_fixture &fx, const object_carrier &carrier)
{
    fx.b.on_object([](const object_carrier &c) { plexus::io::release(c); });
    fx.a.send_object(carrier);
}

}

TEST_CASE("inproc bus teardown: an object still queued when the bus is destroyed is released exactly once", "[inproc][teardown]")
{
    counted_payload p;
    {
        pair_fixture fx;
        send_without_stepping(fx, make_carrier(p));
        REQUIRE(p.slot.refs == 1u);
    }
    CHECK(p.slot.refs == 0u);
    CHECK(p.release_calls == 1);
}

TEST_CASE("inproc bus teardown: a loan pool slot still queued when the bus is destroyed is released after its pool is gone", "[inproc][teardown]")
{
    {
        pair_fixture fx;
        {
            loan_pool<live_counted> pool{2};
            loan<live_counted> held = pool.try_borrow();
            REQUIRE(held);
            const object_carrier carrier = loan_pool<live_counted>::carrier_for(held, 1);
            send_without_stepping(fx, carrier);
            // The publisher's own reference, dropped once its send has queued the object.
            plexus::io::release(carrier);
        }
        REQUIRE(live_counted::live == 1);
    }
    CHECK(live_counted::live == 0);
}
