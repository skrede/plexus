// A malformed frame ends an established session with its cause, and the end that dialed it dials again on its schedule.

#include "test_protocol_close_common.h"

#include "plexus/io/disconnect_cause.h"

#include "plexus/wire/frame.h"
#include "plexus/wire/handshake.h"

#include <catch2/catch_template_test_macros.hpp>

#include <chrono>
#include <vector>
#include <cstddef>
#include <cstdint>

using namespace protocol_close_fixture;
using plexus::io::disconnect_cause;

namespace {

reconnect_options bounded(std::uint32_t max_attempts)
{
    return {std::chrono::milliseconds(100), std::chrono::milliseconds(10000), max_attempts, std::nullopt};
}

bytes_t undecodable_body()
{
    return frame_of(wire::msg_type::unidirectional, {});
}

bytes_t version_refusal()
{
    wire::handshake_response refusal{};
    refusal.id                       = make_id(0xB2);
    refusal.version_major            = 1;
    refusal.compatible_version_major = 1;
    refusal.protocol_version         = wire::k_protocol_version;
    refusal.status                   = wire::handshake_status::version_incompatible;
    return frame_of(wire::msg_type::handshake_resp, wire::encode_handshake_response(refusal));
}

// Runs until A has dialed and waits for B's answer.
template<typename Pair>
typename Pair::engine_type::session_type &handshaking_session(Pair &net)
{
    while(net.a.sessions().directory().session_for(net.id_b) == nullptr && net.ex.step())
    {
    }
    auto *session = net.a.sessions().directory().session_for(net.id_b);
    REQUIRE(session != nullptr);
    REQUIRE_FALSE(session->status().is_complete());
    return *session;
}

void check_ended_by_protocol(const end_log &log)
{
    REQUIRE(log.edges() == std::vector{lifecycle_edge::disconnected});
    CHECK(log.seen.front().cause == disconnect_cause::protocol_error);
    CHECK_FALSE(log.seen.front().error.has_value());
    CHECK(log.drops == std::vector{drop_cause::malformed});
}

}

TEMPLATE_TEST_CASE("protocol close: a malformed frame ends a dialed session and its redial waits for the backoff", "[integration][protocol_close]", bare_link, parsed_link)
{
    closing_pair<TestType> net;
    net.settle();
    net.send_to_a({bad_header()});
    net.run_until_ended();
    CHECK(net.driver_state() == redial_state::backing_off);
    CHECK(net.attempts() == 1);
    CHECK(net.dials() == 1);

    net.ex.drain();
    check_ended_by_protocol(net.log_a);
    net.log_a.clear();
    net.advance(k_ceiling);
    CHECK(net.connected());
    CHECK(net.dials() == 2);
    CHECK(net.attempts() == 0);
    CHECK(net.log_a.edges() == std::vector{lifecycle_edge::reconnected, lifecycle_edge::ready});
    CHECK(net.log_a.drops.empty());
}

TEMPLATE_TEST_CASE("protocol close: an accepted session reports the protocol error and its end dials nobody", "[integration][protocol_close]", bare_link, parsed_link)
{
    closing_pair<TestType> net;
    net.settle();
    net.send_to_b({bad_header()});
    net.ex.drain();
    check_ended_by_protocol(net.log_b);

    REQUIRE(net.log_a.edges() == std::vector{lifecycle_edge::disconnected});
    CHECK(net.log_a.seen.front().cause == disconnect_cause::transport_error);
    net.advance(k_ceiling);
    CHECK(net.base_b.dialed.empty());
    CHECK(net.connected());
}

TEMPLATE_TEST_CASE("protocol close: a body that does not decode keeps the session", "[integration][protocol_close]", bare_link, parsed_link)
{
    constexpr std::size_t k_flood = 50;
    closing_pair<TestType> net;
    net.settle();
    net.send_to_a(std::vector<bytes_t>(k_flood, undecodable_body()));
    net.ex.drain();
    CHECK(net.log_a.drops == std::vector<drop_cause>(k_flood, drop_cause::malformed));
    CHECK(net.warnings.lines.size() == 1);

    net.advance(std::chrono::seconds(1));
    net.send_to_a({undecodable_body()});
    net.ex.drain();
    CHECK(net.log_a.drops.size() == k_flood + 1);
    CHECK(net.warnings.lines.size() == 2);
    CHECK(net.connected());
    CHECK(net.log_a.seen.empty());
    CHECK(net.dials() == 1);
}

TEST_CASE("protocol close: a refusal by the handshake counts no attempt", "[integration][protocol_close]")
{
    SECTION("of a handshake that has not completed")
    {
        closing_pair<bare_link> net;
        handshaking_session(net).intake().receive(version_refusal());
        net.ex.drain();
        CHECK(net.log_a.edges() == std::vector{lifecycle_edge::rejected});
        CHECK(net.log_a.drops.empty());
        CHECK(net.attempts() == 0);
        net.advance(k_ceiling);
        CHECK(net.dials() == 1);
    }
    SECTION("on an established session")
    {
        closing_pair<bare_link> net;
        net.settle();
        net.send_to_a({version_refusal()});
        net.ex.drain();
        REQUIRE(net.log_a.edges() == std::vector{lifecycle_edge::disconnected});
        CHECK(net.log_a.seen.front().cause == disconnect_cause::unspecified);
        CHECK(net.log_a.drops.empty());
        CHECK(net.attempts() == 0);
        net.advance(k_ceiling);
        CHECK(net.dials() == 1);
    }
}

TEST_CASE("protocol close: a malformed frame that ends a handshake is counted once and raises no edge", "[integration][protocol_close]")
{
    closing_pair<bare_link> net;
    handshaking_session(net).intake().receive(bad_header());
    net.ex.drain();
    CHECK(net.log_a.drops == std::vector{drop_cause::malformed});
    CHECK(net.log_a.seen.empty());
    CHECK_FALSE(net.connected());
}

TEMPLATE_TEST_CASE("protocol close: a peer that corrupts every session is dialed once per backoff until the bound", "[integration][protocol_close]", bare_link, parsed_link)
{
    constexpr std::uint32_t k_bound = 3;
    closing_pair<TestType> net(bounded(k_bound));
    for(std::size_t round = 1; round <= 2 * k_bound; ++round)
    {
        net.settle();
        net.send_to_a(std::vector<bytes_t>(20, bad_header()));
        net.run_until_ended();
        CHECK(net.driver_state() == redial_state::backing_off);
        CHECK(net.attempts() == 1);
        CHECK(net.dials() == round);
        net.advance(k_ceiling);
        CHECK(net.dials() == round + 1);
    }

    // Only a session that completes clears the count, so the refused redials spend the bound.
    net.settle();
    net.base_b.close();
    net.send_to_a({bad_header()});
    for(std::uint32_t n = 0; n <= k_bound; ++n)
        net.advance(k_ceiling);
    CHECK(net.driver_state() == redial_state::surrendered);
    CHECK(net.dials() == 2 * k_bound + k_bound);
    CHECK(net.log_a.edges() == std::vector{lifecycle_edge::disconnected, lifecycle_edge::dead});
}

TEMPLATE_TEST_CASE("protocol close: a close that spends the last attempt reports disconnected and then dead, once each", "[integration][protocol_close]", bare_link, parsed_link)
{
    closing_pair<TestType> net(one_attempt());
    net.settle();
    net.send_to_a({bad_header()});
    net.advance(k_ceiling);
    REQUIRE(net.log_a.edges() == std::vector{lifecycle_edge::disconnected, lifecycle_edge::dead});
    CHECK(net.log_a.seen.front().cause == disconnect_cause::protocol_error);
    CHECK(net.log_a.drops == std::vector{drop_cause::malformed});
    CHECK(net.dials() == 1);
}
