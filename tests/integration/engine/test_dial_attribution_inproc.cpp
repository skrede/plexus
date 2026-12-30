#include "recording_observer.h"
#include "test_routing_engine_inproc_common.h"

#include "plexus/io/endpoint.h"
#include "plexus/io/io_error.h"
#include "plexus/io/dial_token.h"
#include "plexus/io/redial_state.h"
#include "plexus/io/reconnect_options.h"

#include "plexus/node_id.h"

#include <catch2/catch_test_macros.hpp>

#include <chrono>
#include <memory>
#include <vector>
#include <cstddef>
#include <cstdint>
#include <optional>

using namespace routing_inproc_fixture;
using plexus::io::dial_token;
using plexus::io::io_error;
using plexus::io::redial_state;

namespace {

constexpr std::chrono::seconds k_dial_timeout{5};
constexpr std::chrono::milliseconds k_backoff_ceiling{10001};

struct issued_dial
{
    endpoint target;
    dial_token token;
};

// Answers and reports nothing by itself, a canceled dial included, so a test decides when each result arrives.
struct scripted_transport : transport_t
{
    scripted_transport(inproc_executor<manual_clock> &ex, inproc_bus<manual_clock> &bus)
            : transport_t(ex, bus)
            , executor(ex)
            , dials()
            , canceled()
    {
    }

    void dial(const endpoint &ep, dial_token token = {})
    {
        dials.push_back({ep, token});
    }

    void cancel_dial(const endpoint &, dial_token token = {})
    {
        canceled.push_back(token);
    }

    void fail(issued_dial dial, io_error e = io_error::connection_refused)
    {
        report_dial_failed(dial.target, e, dial.token);
    }

    void answer(issued_dial dial)
    {
        dialed_sink()(std::make_unique<inproc_channel<manual_clock>>(executor), dial.target, dial.token);
    }

    inproc_executor<manual_clock> &executor;
    std::vector<issued_dial> dials;
    std::vector<dial_token> canceled;
};

struct dialing_node
{
    explicit dialing_node(std::chrono::nanoseconds dial_timeout = k_dial_timeout, const reconnect_options &redial = forever_cfg())
            : bus()
            , ex(bus)
            , transport(ex, bus)
            , sink()
            , node(transport, ex, make_cfg(0xA1), k_long_timeout, redial, k_seed, sink, false, plexus::io::global_default_max_message_bytes, {}, {}, {}, {}, {}, dial_timeout)
            , peer(make_id(0xB2))
            , first("inproc", "peer-first")
            , second("inproc", "peer-second")
    {
        manual_clock::reset();
    }

    void reach(const plexus::node_id &id, const endpoint &ep)
    {
        node.note_peer(id, ep);
        node.links().reach_peer(id);
    }

    void advance(std::chrono::nanoseconds d)
    {
        manual_clock::advance(d);
        ex.drain();
    }

    void time_out_first_dial()
    {
        reach(peer, first);
        advance(k_dial_timeout);
        REQUIRE(state(peer) == redial_state::backing_off);
        REQUIRE(transport.canceled == std::vector{transport.dials.at(0).token});
    }

    void redial()
    {
        advance(k_backoff_ceiling);
        REQUIRE(state(peer) == redial_state::dialing);
        REQUIRE(transport.dials.size() == 2);
    }

    // A retired channel leaves through a slot of its own, which the next turns erase.
    void check_retired(issued_dial dial)
    {
        transport.answer(dial);
        CHECK(slots() == 2);
        CHECK_FALSE(has_session());
        ex.drain();
        CHECK(slots() == 1);
        CHECK_FALSE(has_session());
    }

    redial_state state(const plexus::node_id &id)
    {
        return node.sessions().registry().driver_for(id).state();
    }

    std::uint32_t attempts(const plexus::node_id &id)
    {
        return node.sessions().directory().attempt_count(id);
    }

    bool has_session()
    {
        return node.sessions().directory().has_session(peer);
    }

    std::size_t slots()
    {
        return node.sessions().registry().slot_count();
    }

    inproc_bus<manual_clock> bus;
    inproc_executor<manual_clock> ex;
    scripted_transport transport;
    plexus::log::null_logger sink;
    plexus::io::routing_engine<manual_policy, scripted_transport, manual_clock> node;
    plexus::node_id peer;
    endpoint first;
    endpoint second;
};

}

TEST_CASE("dial attribution: a refusal of a dial that timed out leaves the next dial in flight", "[integration][dial_attribution]")
{
    dialing_node net;
    net.time_out_first_dial();
    net.redial();
    net.transport.fail(net.transport.dials[0]);
    net.ex.drain();
    CHECK(net.state(net.peer) == redial_state::dialing);
    CHECK(net.attempts(net.peer) == 1);

    net.transport.answer(net.transport.dials[1]);
    CHECK(net.has_session());
}

TEST_CASE("dial attribution: a refusal of a dial that timed out leaves the session of the next dial alone", "[integration][dial_attribution]")
{
    dialing_node net;
    net.time_out_first_dial();
    net.redial();
    net.transport.answer(net.transport.dials[1]);
    net.transport.fail(net.transport.dials[0]);
    net.advance(k_backoff_ceiling);
    CHECK(net.state(net.peer) == redial_state::handed_over);
    CHECK(net.attempts(net.peer) == 1);
    CHECK(net.transport.dials.size() == 2);
    CHECK(net.has_session());
}

TEST_CASE("dial attribution: a channel for a dial that timed out is retired and the slot keeps its state", "[integration][dial_attribution]")
{
    dialing_node net;
    net.time_out_first_dial();

    SECTION("while the slot backs off")
    {
        net.check_retired(net.transport.dials[0]);
        CHECK(net.state(net.peer) == redial_state::backing_off);
    }
    SECTION("while the next dial is in flight")
    {
        net.redial();
        net.check_retired(net.transport.dials[0]);
        CHECK(net.state(net.peer) == redial_state::dialing);
    }
    CHECK(net.attempts(net.peer) == 1);
}

TEST_CASE("dial attribution: a result reported with the empty token reaches no slot", "[integration][dial_attribution]")
{
    dialing_node net;
    net.reach(net.peer, net.first);
    net.transport.fail({net.first, {}});
    net.check_retired({net.first, {}});
    CHECK(net.state(net.peer) == redial_state::dialing);
    CHECK(net.attempts(net.peer) == 0);
}

TEST_CASE("dial attribution: a refusal reaches only the peer whose dial it ends", "[integration][dial_attribution]")
{
    dialing_node net;
    const plexus::node_id other = make_id(0xC3);
    net.reach(net.peer, net.first);
    net.reach(other, net.second);
    net.transport.fail(net.transport.dials.at(1));
    CHECK(net.state(net.peer) == redial_state::dialing);
    CHECK(net.state(other) == redial_state::backing_off);

    net.transport.fail(net.transport.dials[0]);
    CHECK(net.state(net.peer) == redial_state::backing_off);
    CHECK(net.attempts(net.peer) == 1);
    CHECK(net.attempts(other) == 1);
}

TEST_CASE("dial attribution: a dial that times out counts one attempt, its reported end none", "[integration][dial_attribution]")
{
    dialing_node net;
    net.time_out_first_dial();
    CHECK(net.attempts(net.peer) == 1);
    net.transport.fail(net.transport.dials[0], io_error::operation_aborted);
    net.ex.drain();
    CHECK(net.attempts(net.peer) == 1);
    CHECK(net.state(net.peer) == redial_state::backing_off);

    net.redial();
    CHECK(net.attempts(net.peer) == 1);
}

TEST_CASE("dial attribution: a peer that moved is dialed at its new address once its timed-out dial is reported ended", "[integration][dial_attribution]")
{
    dialing_node net;
    net.reach(net.peer, net.first);
    net.node.note_peer(net.peer, net.second);
    net.advance(k_dial_timeout);
    REQUIRE(net.transport.dials.size() == 1);

    net.transport.fail(net.transport.dials[0], io_error::operation_aborted);
    net.ex.drain();
    REQUIRE(net.transport.dials.size() == 2);
    CHECK(net.transport.dials[1].target == net.second);
    CHECK(net.state(net.peer) == redial_state::dialing);
    CHECK(net.attempts(net.peer) == 0);
}

TEST_CASE("dial attribution: a dial that the transport ends by itself is redialed after its backoff, with no deadline to end it", "[integration][dial_attribution]")
{
    dialing_node net{std::chrono::nanoseconds::zero()};
    net.reach(net.peer, net.first);
    net.transport.fail(net.transport.dials.at(0), io_error::operation_aborted);
    CHECK(net.attempts(net.peer) == 1);
    CHECK(net.state(net.peer) == redial_state::backing_off);
    net.ex.drain();
    CHECK(net.transport.dials.size() == 1);

    net.advance(k_backoff_ceiling);
    CHECK(net.transport.dials.size() == 2);
    CHECK(net.state(net.peer) == redial_state::dialing);
    CHECK(net.attempts(net.peer) == 1);
    CHECK(net.transport.canceled.empty());
}

TEST_CASE("dial attribution: a dial that the transport ends by itself spends the only attempt allowed and one dead edge follows", "[integration][dial_attribution]")
{
    recording_observer edges;
    dialing_node net{k_dial_timeout, reconnect_options{std::chrono::milliseconds(100), std::chrono::milliseconds(10000), std::uint32_t{1}, std::nullopt}};
    net.node.observation().fanout().add(edges);
    net.reach(net.peer, net.first);
    net.transport.fail(net.transport.dials.at(0), io_error::operation_aborted);
    CHECK(net.attempts(net.peer) == 1);
    CHECK(net.state(net.peer) == redial_state::surrendered);

    net.advance(k_backoff_ceiling);
    CHECK(edges.for_peer(net.peer).dead == 1);
    CHECK(net.transport.dials.size() == 1);
    CHECK(net.transport.canceled.empty());
}
