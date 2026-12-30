#include "slot_rebuild_fixture.h"

#include "plexus/io/endpoint.h"
#include "plexus/io/dial_token.h"
#include "plexus/io/routing_engine.h"
#include "plexus/io/lifecycle_event.h"

#include "plexus/io/detail/pending_ops.h"

#include "plexus/node_id.h"

#include "plexus/detail/compat.h"

#include "support/race_timer.h"

#include <catch2/catch_test_macros.hpp>

#include <deque>
#include <chrono>
#include <memory>
#include <string>
#include <vector>
#include <cstddef>
#include <cstdint>
#include <utility>

using plexus::testing::race_policy;
using plexus::testing::slot_channel;
using plexus::testing::channel_probe;
using plexus::testing::race_executor;
using plexus::testing::slot_rebuild_fixture;

namespace {

const std::vector<std::string> k_retired_in_order{"notified", "destroyed"};

constexpr std::chrono::milliseconds k_dial_timeout{50};

struct forget_rig : slot_rebuild_fixture
{
    forget_rig()
            : slot_rebuild_fixture(k_dial_timeout)
            , edges(0)
            , settles(0)
            , owner()
    {
        build.on_lifecycle = [this](const plexus::io::lifecycle_event &) { ++edges; };
        owner.on_settled([this] { ++settles; });
    }

    // The first session's expired wait is still queued when the dial tears that session down, so the dial's answer waits.
    slot_channel &park_behind_session()
    {
        hand();
        executor.timer().manufacture_expiry();
        registry.driver_for(peer).start();
        return hand();
    }

    // The first channel, still busy, keeps the slot's retired cell taken, so the third one waits. Returns both.
    std::pair<slot_channel &, slot_channel &> park_behind_channel()
    {
        slot_channel &first = hand();
        first.hold();
        registry.directory().session_for(peer)->tear_down();
        hand();
        registry.directory().session_for(peer)->tear_down();
        return {first, hand()};
    }

    void reach()
    {
        REQUIRE(registry.ensure_slot(peer, dialed, "peer-node") != plexus::io::detail::slot_claim::endpoint_claimed);
        registry.driver_for(peer).start();
    }

    void close()
    {
        owner.begin();
        registry.close(owner);
        owner.close();
        owner.end();
    }

    void check_dropped(std::size_t n)
    {
        CHECK(probe(n).sends == 0);
        CHECK(probe(n).closes == 1);
        CHECK(probe(n).events == k_retired_in_order);
        CHECK(edges == 0);
    }

    void check_dial_bounded()
    {
        CHECK(registry.driver_for(peer).dialing());
        CHECK(registry.driver_for(peer).pending().count() == 1);
    }

    std::int32_t edges;
    std::int32_t settles;
    plexus::io::detail::pending_ops owner;
};

struct answering_transport : plexus::testing::dial_transport
{
    using dialed_fn = plexus::detail::move_only_function<void(std::unique_ptr<slot_channel>, const plexus::io::endpoint &, plexus::io::dial_token)>;

    answering_transport()
            : on_dialed_cb()
            , newest()
    {
    }

    void dial(const plexus::io::endpoint &ep, plexus::io::dial_token token = {})
    {
        newest = token;
        dial_transport::dial(ep, token);
    }

    void on_dialed(dialed_fn cb)
    {
        on_dialed_cb = std::move(cb);
    }

    dialed_fn on_dialed_cb;
    plexus::io::dial_token newest;
};

struct engine_rig
{
    engine_rig()
            : executor()
            , logger()
            , probes()
            , transport()
            , peer{std::byte{0x52}}
            , dialed{"tcp", "198.51.100.7:4100"}
            , engine(transport, executor, plexus::testing::one_retry_fsm(), std::chrono::seconds(1), {std::chrono::milliseconds(10), std::chrono::milliseconds(100)}, 1, logger, false,
                     plexus::io::global_default_max_message_bytes, {}, {}, {}, {}, {}, k_dial_timeout)
    {
    }

    void reach()
    {
        engine.note_peer(peer, dialed);
        engine.links().reach_peer(peer);
    }

    void answer()
    {
        transport.on_dialed_cb(std::make_unique<slot_channel>(executor, probes.emplace_back()), dialed, transport.newest);
    }

    race_executor executor;
    plexus::log::null_logger logger;
    std::deque<channel_probe> probes;
    answering_transport transport;
    plexus::node_id peer;
    plexus::io::endpoint dialed;
    plexus::io::routing_engine<race_policy, answering_transport> engine;
};

}

TEST_CASE("slot_parked_forget a peer reached again before its old session settles keeps its new dial's deadline", "[io][slot_parked_forget]")
{
    forget_rig rig;
    rig.park_behind_session();
    rig.registry.deny_redial(rig.peer);
    rig.reach();
    rig.executor.run_posted();
    CHECK(rig.transport.dials == 2);
    CHECK(rig.transport.cancels == 1);
    rig.check_dropped(1);
    rig.check_dial_bounded();

    SECTION("and a later forget cancels that dial")
    {
        rig.registry.deny_redial(rig.peer);
        CHECK(rig.transport.cancels == 2);
        CHECK_FALSE(rig.registry.driver_for(rig.peer).dialing());
        CHECK(rig.registry.driver_for(rig.peer).pending().count() == 0);
    }
    SECTION("and that dial's own answer builds the session")
    {
        rig.hand();
        CHECK(rig.probe(2).sends > 0);
        CHECK(rig.probe(2).closes == 0);
        CHECK_FALSE(rig.registry.driver_for(rig.peer).dialing());
        CHECK(rig.registry.driver_for(rig.peer).pending().count() == 0);
    }
}

TEST_CASE("slot_parked_forget a peer not reached again leaves its slot empty and nothing behind", "[io][slot_parked_forget]")
{
    forget_rig rig;
    rig.park_behind_session();
    rig.registry.deny_redial(rig.peer);
    CHECK(rig.probe(1).closes == 1);
    CHECK(rig.probe(1).events.empty());

    rig.executor.run_posted();
    rig.check_dropped(1);
    CHECK(rig.probe(0).events == k_retired_in_order);
    CHECK(rig.transport.dials == 1);
    CHECK(rig.registry.slot_count() == 1);
    CHECK_FALSE(rig.registry.directory().has_session(rig.peer));

    rig.close();
    rig.executor.run_posted();
    CHECK(rig.settles == 1);
}

TEST_CASE("slot_parked_forget a close waits for a dropped channel that is still busy", "[io][slot_parked_forget]")
{
    forget_rig rig;
    slot_channel &parked = rig.park_behind_session();
    parked.hold();
    rig.registry.deny_redial(rig.peer);

    SECTION("when the close comes at once")
    {
        rig.close();
    }
    SECTION("when the forgotten slot has emptied first")
    {
        rig.executor.run_posted();
        rig.close();
    }
    rig.executor.run_posted();
    CHECK(rig.settles == 0);

    parked.release();
    rig.executor.run_posted();
    CHECK(rig.settles == 1);
    rig.check_dropped(1);
}

TEST_CASE("slot_parked_forget a forget during a close leaves the parked channel to its slot, which the close waits for", "[io][slot_parked_forget]")
{
    forget_rig rig;
    auto [busy, parked] = rig.park_behind_channel();
    parked.hold();
    rig.close();
    rig.registry.deny_redial(rig.peer);
    CHECK(rig.probe(2).closes == 0);
    rig.executor.run_posted();
    CHECK(rig.settles == 0);
    busy.release();
    rig.executor.run_posted();
    CHECK(rig.settles == 0);

    parked.release();
    rig.executor.run_posted();
    CHECK(rig.settles == 1);
    rig.check_dropped(2);
}

TEST_CASE("slot_parked_forget an endpoint hung up and dialed again before its old channel ends keeps its new dial's deadline", "[io][slot_parked_forget]")
{
    forget_rig rig;
    slot_channel &busy = rig.park_behind_channel().first;
    rig.registry.hang_up(rig.peer);
    rig.reach();
    busy.release();
    rig.executor.run_posted();
    CHECK(rig.transport.dials == 1);
    rig.check_dropped(2);
    rig.check_dial_bounded();
}

TEST_CASE("slot_parked_forget an engine that forgets and reaches a peer again never installs the forgotten channel", "[io][slot_parked_forget]")
{
    engine_rig rig;
    rig.reach();
    rig.answer();
    rig.executor.timer().manufacture_expiry();
    rig.engine.forget(rig.peer);
    rig.reach();
    rig.answer();
    rig.engine.forget(rig.peer);
    rig.reach();
    rig.executor.run_posted();
    CHECK(rig.transport.dials == 3);
    CHECK(rig.probes.at(1).sends == 0);
    CHECK(rig.probes.at(1).events == k_retired_in_order);

    auto &driver = rig.engine.sessions().registry().driver_for(rig.peer);
    CHECK(driver.dialing());
    CHECK(driver.pending().count() == 1);
    rig.engine.forget(rig.peer);
    CHECK(rig.transport.cancels == 2);
}
