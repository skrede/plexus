#include "cursor_reclaim_rig.h"

#include "plexus/shm/loan_status.h"
#include "plexus/shm/slot_liveness.h"
#include "plexus/shm/shm_acquire_result.h"

#include <catch2/catch_test_macros.hpp>

#include <string>
#include <cstdint>

namespace {

using plexus::shm::ring_role;
using plexus::shm::slot_hold;
using plexus::shm::loan_status;
using plexus::shm::cursor_slot;
using plexus::shm::acquire_result;
using plexus::shm::ring_direction;
using plexus::testing::cursor_reclaim::ring_view;
using plexus::testing::cursor_reclaim::fresh_fqn;
using plexus::testing::cursor_reclaim::broker_type;
using plexus::testing::cursor_reclaim::participant;

// A reader that holds cursor 0's slot, claims the cursor at the tail and dies: its descriptors close, which frees the
// slot, and nothing unregisters the cursor.
void leave_dead_cursor(broker_type &broker, const std::string &fqn)
{
    ring_view dead{broker, fqn};
    REQUIRE(dead.control.hold_slot(cursor_slot(0)) == slot_hold::held);
    REQUIRE(dead.ring.claim_cursor(0));
    dead.ring.publish_cursor(0, dead.ring.tail_position());
}

bool sends_ok(participant &producer, std::uint64_t count)
{
    for(std::uint64_t i = 0; i < count; ++i)
        if(producer.send() != loan_status::ok)
            return false;
    return true;
}

}

TEST_CASE("cursor_reclaim a congested reliable send reclaims a dead consumer's cursor and proceeds", "[shm][cursor_reclaim]")
{
    broker_type broker;
    participant producer{broker, fresh_fqn("dead")};
    REQUIRE(producer.acquire(ring_role::producer) == acquire_result::created);
    leave_dead_cursor(broker, producer.fqn);
    ring_view view{broker, producer.fqn};
    REQUIRE(view.active(0) == 1);

    CHECK(sends_ok(producer, view.ring.cell_count() * 2));
    CHECK(view.active(0) == 0);
}

TEST_CASE("cursor_reclaim a consumer joining after a death takes over the dead consumer's cursor", "[shm][cursor_reclaim]")
{
    broker_type broker;
    participant producer{broker, fresh_fqn("join")};
    REQUIRE(producer.acquire(ring_role::producer) == acquire_result::created);
    leave_dead_cursor(broker, producer.fqn);
    ring_view view{broker, producer.fqn};

    participant consumer{broker, producer.fqn};
    REQUIRE(consumer.acquire(ring_role::consumer) == acquire_result::attached);
    CHECK(view.active(0) == 1);
    CHECK(view.active(1) == 0);
    CHECK(view.control.slot_held_elsewhere(cursor_slot(0)));
}

TEST_CASE("cursor_reclaim a live consumer that has not drained keeps its cursor and the send stays congested", "[shm][cursor_reclaim]")
{
    broker_type broker;
    participant producer{broker, fresh_fqn("live")};
    participant consumer{broker, producer.fqn};
    REQUIRE(producer.acquire(ring_role::producer) == acquire_result::created);
    REQUIRE(consumer.acquire(ring_role::consumer) == acquire_result::attached);
    ring_view view{broker, producer.fqn};
    // A consumer gates the ring once its producer places it, as a switch does.
    REQUIRE(producer.reg.channel_for(producer.fqn, ring_direction::request, plexus::node_id{})->place_reader(0, view.ring.header().cursors[0].generation.load()));
    REQUIRE(sends_ok(producer, view.ring.cell_count()));
    CHECK(producer.send() == loan_status::congested);
    CHECK(view.active(0) == 1);

    consumer.drain();
    CHECK(producer.send() == loan_status::ok);
}

TEST_CASE("cursor_reclaim the producer never reclaims the cursor its own entry reads with", "[shm][cursor_reclaim]")
{
    broker_type broker;
    participant node{broker, fresh_fqn("own")};
    REQUIRE(node.acquire(ring_role::both) == acquire_result::created);
    ring_view view{broker, node.fqn};

    REQUIRE(sends_ok(node, view.ring.cell_count()));
    CHECK(node.send() == loan_status::congested);
    CHECK(view.active(0) == 1);
}

TEST_CASE("cursor_reclaim reclaiming an inactive, already reclaimed or live cursor changes nothing", "[shm][cursor_reclaim]")
{
    broker_type broker;
    participant producer{broker, fresh_fqn("again")};
    REQUIRE(producer.acquire(ring_role::producer) == acquire_result::created);
    leave_dead_cursor(broker, producer.fqn);
    ring_view view{broker, producer.fqn};
    REQUIRE(sends_ok(producer, view.ring.cell_count() + 1));

    auto dead = [](std::uint32_t) { return false; };
    CHECK_FALSE(view.ring.reclaim_cursor(0, dead));
    CHECK_FALSE(view.ring.reclaim_cursor(5, dead));
    CHECK(view.active(0) == 0);

    participant consumer{broker, producer.fqn};
    REQUIRE(consumer.acquire(ring_role::consumer) == acquire_result::attached);
    auto proof = [&view](std::uint32_t index) { return view.control.slot_held_elsewhere(cursor_slot(index)); };
    CHECK_FALSE(view.ring.reclaim_cursor(0, proof));
    CHECK(view.active(0) == 1);
}
