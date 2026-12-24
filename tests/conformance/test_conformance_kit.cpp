#include "model_adapter.h"

#include "plexus/io/endpoint.h"
#include "plexus/io/io_error.h"

#include "plexus/testing/conformance.h"
#include "plexus/testing/conformance_adapter.h"

#include "plexus/testing/detail/conformance_probe.h"
#include "plexus/testing/detail/conformance_rules.h"

#include <catch2/catch_test_macros.hpp>

#include <string>
#include <vector>
#include <cstdint>
#include <string_view>

using conformance_model::model_flaw;
using conformance_model::model_adapter;
using plexus::testing::violation;

namespace kit = plexus::testing::detail;

namespace {

constexpr std::int32_t channel = kit::first_channel;
constexpr std::int32_t dialer  = kit::dialer_source;

const plexus::io::endpoint served{"model", "served"};

const std::vector<std::string_view> mandatory_scenarios{
        "a dial nothing listens for",    "a dial to a served endpoint",           "a dial canceled at once", "a cancel after the dial settled", "a cancel of an endpoint never dialed",
        "a listen on a served endpoint", "a transport closed after a connection", "a channel closed locally"};

const std::vector<std::string_view> every_scenario{"a dial nothing listens for",
                                                   "a dial to a served endpoint",
                                                   "a dial canceled at once",
                                                   "a cancel after the dial settled",
                                                   "a cancel of an endpoint never dialed",
                                                   "a pending dial canceled",
                                                   "a close with a dial pending",
                                                   "a listen on a served endpoint",
                                                   "a second listen on a bound endpoint",
                                                   "a listen and dial on an unserved scheme",
                                                   "a listen and dial on a malformed endpoint",
                                                   "a transport closed after a connection",
                                                   "a channel closed locally",
                                                   "a channel whose peer closes",
                                                   "a send to a connected peer"};

struct undeclared_model : model_adapter<model_flaw::none>
{
    static constexpr std::string_view name = "model declaring no capability";
    static constexpr plexus::testing::conformance_config config{};
};

std::string only_rule(const std::vector<violation> &found)
{
    return found.size() == 1 ? found.front().rule : "";
}

template<model_flaw Flaw>
void require_only(std::string_view rule)
{
    using flawed = model_adapter<Flaw>;

    const std::vector<violation> found = plexus::testing::run_conformance<flawed>();

    REQUIRE_FALSE(found.empty());
    for(const violation &v : found)
    {
        CHECK(v.adapter == flawed::name);
        CHECK(v.rule == rule);
    }
}

}

TEST_CASE("the kit reports a dial completed inside dial()", "[conformance]")
{
    using flawed = model_adapter<model_flaw::completes_dial_inline>;

    const std::vector<plexus::testing::violation> found = plexus::testing::run_conformance<flawed>();

    REQUIRE(found.size() == 1);
    CHECK(found.front().adapter == flawed::name);
    CHECK(found.front().scenario == "a dial nothing listens for");
    CHECK(found.front().rule == "no completion runs inside a verb call");
}

TEST_CASE("the kit reports nothing for a transport that posts every completion", "[conformance]")
{
    CHECK(plexus::testing::run_conformance<model_adapter<model_flaw::none>>().empty());
}

TEST_CASE("the kit reports a refused dial that settles twice", "[conformance]")
{
    require_only<model_flaw::settles_dial_twice>("a dial settles exactly once");
}

TEST_CASE("the kit reports a cancel that leaves its dial pending", "[conformance]")
{
    require_only<model_flaw::ignores_cancel>("a canceled pending dial reports operation_aborted");
}

TEST_CASE("the kit reports a transport that serves a scheme it does not serve", "[conformance]")
{
    require_only<model_flaw::accepts_unserved_scheme>("a verb reports the result its case expects");
}

TEST_CASE("the kit reports a failed listen raised through on_error", "[conformance]")
{
    require_only<model_flaw::reports_listen_failure_as_error>("a failed listen raises no on_error");
}

TEST_CASE("the kit reports a transport whose on_closed precedes its last event", "[conformance]")
{
    require_only<model_flaw::closes_transport_early>("a transport's on_closed fires once, after its other events");
}

TEST_CASE("the kit reports a channel event out of its close order", "[conformance]")
{
    constexpr std::string_view rule = "a channel ends in one on_closed with nothing after it";
    kit::event_log error_after_closed;
    error_after_closed.record(channel, kit::event_kind::closed);
    error_after_closed.record(channel, kit::event_kind::error, {}, plexus::io::io_error::broken_pipe);
    kit::event_log closed_twice;
    closed_twice.record(channel, kit::event_kind::closed);
    closed_twice.record(channel, kit::event_kind::closed);
    kit::event_log failed;
    failed.record(channel, kit::event_kind::error, {}, plexus::io::io_error::broken_pipe);
    failed.record(channel, kit::event_kind::closed);
    kit::event_log clean;
    clean.record(channel, kit::event_kind::closed);

    CHECK(only_rule(kit::check_channel_order(error_after_closed, channel, false)) == rule);
    CHECK(only_rule(kit::check_channel_order(closed_twice, channel, false)) == rule);
    CHECK(only_rule(kit::check_channel_order(failed, channel, true)) == rule);
    CHECK(only_rule(kit::check_channel_order(kit::event_log{}, channel, true)) == rule);
    CHECK(kit::check_channel_order(failed, channel, false).empty());
    CHECK(kit::check_channel_order(clean, channel, true).empty());
}

TEST_CASE("the kit reports a transport event after its on_closed", "[conformance]")
{
    constexpr std::string_view rule = "a transport's on_closed fires once, after its other events";
    kit::event_log late;
    late.record(dialer, kit::event_kind::closed);
    late.record(dialer, kit::event_kind::dial_failed, served, plexus::io::io_error::operation_aborted);
    kit::event_log last;
    last.record(dialer, kit::event_kind::dial_failed, served, plexus::io::io_error::operation_aborted);
    last.record(dialer, kit::event_kind::closed);
    last.record(channel, kit::event_kind::closed);

    CHECK(only_rule(kit::check_transport_closed_last(late, dialer)) == rule);
    CHECK(only_rule(kit::check_transport_closed_last(kit::event_log{}, dialer)) == rule);
    CHECK(kit::check_transport_closed_last(last, dialer).empty());
}

TEST_CASE("the kit reports a dial that settles other than once", "[conformance]")
{
    constexpr std::string_view rule = "a dial settles exactly once";
    kit::event_log twice;
    twice.record(dialer, kit::event_kind::dialed, served);
    twice.record(dialer, kit::event_kind::dial_failed, served, plexus::io::io_error::connection_refused);
    kit::event_log once;
    once.record(dialer, kit::event_kind::dialed, served);
    once.record(dialer, kit::event_kind::dial_failed, {"model", "refused"}, plexus::io::io_error::connection_refused);

    CHECK(only_rule(kit::check_dial_settled_once(twice, served)) == rule);
    CHECK(only_rule(kit::check_dial_settled_once(kit::event_log{}, served)) == rule);
    CHECK(kit::check_dial_settled_once(once, served).empty());
}

TEST_CASE("the kit reports an event after a cancel of no pending dial", "[conformance]")
{
    kit::event_log log;
    log.record(dialer, kit::event_kind::dialed, served);

    CHECK(only_rule(kit::check_silent_after(log, 0)) == "a cancel of no pending dial records nothing");
    CHECK(kit::check_silent_after(log, 1).empty());
}

TEST_CASE("the kit runs every mandatory scenario for an adapter declaring no capability", "[conformance]")
{
    std::vector<std::string_view> ran;

    CHECK(plexus::testing::run_conformance<undeclared_model>(ran).empty());
    CHECK(ran == mandatory_scenarios);
}

TEST_CASE("the kit runs every scenario for an adapter declaring every capability", "[conformance]")
{
    std::vector<std::string_view> ran;

    CHECK(plexus::testing::run_conformance<model_adapter<model_flaw::none>>(ran).empty());
    CHECK(ran == every_scenario);
}
