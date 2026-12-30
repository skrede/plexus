#ifndef HPP_GUARD_TESTS_INTEGRATION_SESSION_TEST_MOVED_CARD_COMMON_H
#define HPP_GUARD_TESTS_INTEGRATION_SESSION_TEST_MOVED_CARD_COMMON_H

#include "recording_observer.h"
#include "test_routing_engine_inproc_common.h"

#include "plexus/io/endpoint.h"
#include "plexus/io/io_error.h"
#include "plexus/io/dial_token.h"
#include "plexus/io/handshake_fsm.h"
#include "plexus/io/routing_engine.h"
#include "plexus/io/reconnect_options.h"

#include "plexus/node_id.h"

#include <catch2/catch_test_macros.hpp>

#include <chrono>
#include <memory>
#include <string>
#include <vector>
#include <cstddef>
#include <cstdint>
#include <optional>
#include <algorithm>

template<>
struct Catch::StringMaker<plexus::io::endpoint>
{
    static std::string convert(const plexus::io::endpoint &ep)
    {
        return ep.address;
    }
};

namespace moved_card_fixture {

using namespace routing_inproc_fixture;

constexpr std::chrono::seconds k_dial_timeout{5};
constexpr std::chrono::milliseconds k_ceiling{10001};

// Records where every dial goes. A dial to a held endpoint stays unanswered until it is canceled.
struct dialing_transport : transport_t
{
    dialing_transport(inproc_executor<manual_clock> &ex, inproc_bus<manual_clock> &bus)
            : transport_t(ex, bus)
            , executor(ex)
            , held()
            , dialed()
            , canceled()
            , tokens()
    {
    }

    void dial(const endpoint &ep, plexus::io::dial_token token = {})
    {
        dialed.push_back(ep);
        tokens.push_back(token);
        if(!is_held(ep))
            transport_t::dial(ep, token);
    }

    void cancel_dial(const endpoint &ep, plexus::io::dial_token token = {})
    {
        canceled.push_back(ep);
        if(!is_held(ep))
            return transport_t::cancel_dial(ep, token);
        if(token == newest_token(ep))
            executor.post([this, ep, token] { report_dial_failed(ep, plexus::io::io_error::operation_aborted, token); });
    }

    void fail(const endpoint &ep, plexus::io::io_error e)
    {
        report_dial_failed(ep, e, newest_token(ep));
    }

    void answer(const endpoint &ep)
    {
        dialed_sink()(std::make_unique<inproc_channel<manual_clock>>(executor), ep, newest_token(ep));
    }

    // Also names a dial that has ended, so a test can report one late.
    plexus::io::dial_token newest_token(const endpoint &ep) const
    {
        for(std::size_t i = dialed.size(); i > 0; --i)
            if(dialed[i - 1] == ep)
                return tokens[i - 1];
        return {};
    }

    bool is_held(const endpoint &ep) const
    {
        return std::ranges::find(held, ep) != held.end();
    }

    inproc_executor<manual_clock> &executor;
    std::vector<endpoint> held;
    std::vector<endpoint> dialed;
    std::vector<endpoint> canceled;
    std::vector<plexus::io::dial_token> tokens;
};

using dialing_engine = plexus::io::routing_engine<manual_policy, dialing_transport, manual_clock>;

inline reconnect_options one_attempt()
{
    return reconnect_options{std::chrono::milliseconds(100), std::chrono::milliseconds(10000), std::uint32_t{1}, std::nullopt};
}

// A learns B from cards. B answers at two endpoints and nobody at the third, so a card can move B between them.
struct moving_peer
{
    explicit moving_peer(bool eager = false, const reconnect_options &redial = forever_cfg())
            : bus()
            , ex(bus)
            , transport_a(ex, bus)
            , transport_b(ex, bus)
            , sink()
            , a(transport_a, ex, make_cfg(0xA1), k_long_timeout, redial, k_seed, sink, eager, plexus::io::global_default_max_message_bytes, {}, {}, {}, {}, {}, k_dial_timeout)
            , b(transport_b, ex, make_cfg(0xB2), k_long_timeout, forever_cfg(), k_seed, sink)
            , id_a(make_id(0xA1))
            , id_b(make_id(0xB2))
            , ep_a("inproc", "node-a")
            , first("inproc", "node-b-first")
            , second("inproc", "node-b-second")
            , nowhere("inproc", "node-nowhere")
            , rec()
    {
        manual_clock::reset();
        a.observation().fanout().add(rec);
        a.links().listen(ep_a);
        b.links().listen(first);
        b.links().listen(second);
    }

    ~moving_peer()
    {
        a.observation().fanout().remove(rec);
    }

    void card(const endpoint &ep)
    {
        a.note_peer(id_b, ep);
    }

    void reach(const endpoint &ep)
    {
        card(ep);
        a.links().reach_peer(id_b);
    }

    void connect(const endpoint &ep)
    {
        reach(ep);
        ex.drain();
        REQUIRE(connected());
    }

    // B ends the session, which A hears of as a transport drop.
    void drop()
    {
        auto *served = b.sessions().directory().session_for(id_a);
        REQUIRE(served != nullptr);
        served->tear_down();
        ex.drain();
    }

    void advance(std::chrono::nanoseconds d)
    {
        manual_clock::advance(d);
        ex.drain();
    }

    bool connected()
    {
        return a.sessions().directory().is_connected(id_b);
    }

    std::uint32_t attempts()
    {
        return a.sessions().directory().attempt_count(id_b);
    }

    const recording_observer::counts &edges() const
    {
        return rec.for_peer(id_b);
    }

    const std::vector<endpoint> &dialed() const
    {
        return transport_a.dialed;
    }

    inproc_bus<manual_clock> bus;
    inproc_executor<manual_clock> ex;
    dialing_transport transport_a;
    transport_t transport_b;
    plexus::log::null_logger sink;
    dialing_engine a;
    engine b;
    plexus::node_id id_a;
    plexus::node_id id_b;
    endpoint ep_a;
    endpoint first;
    endpoint second;
    endpoint nowhere;
    recording_observer rec;
};

}

#endif
