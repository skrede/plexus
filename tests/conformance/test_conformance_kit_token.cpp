#include "model_adapter.h"

#include "plexus/io/endpoint.h"
#include "plexus/io/io_error.h"

#include "plexus/testing/conformance.h"
#include "plexus/testing/conformance_adapter.h"

#include "plexus/testing/detail/conformance_probe.h"
#include "plexus/testing/detail/conformance_rules.h"
#include "plexus/testing/detail/conformance_token_rules.h"

#include <catch2/catch_test_macros.hpp>

#include <string>
#include <vector>
#include <cstdint>
#include <optional>
#include <string_view>

using conformance_model::model_flaw;
using conformance_model::model_adapter;
using plexus::testing::violation;

namespace kit = plexus::testing::detail;

namespace {

constexpr std::int32_t dialer = kit::dialer_source;

const kit::named_dial first{{"model", "held"}, {1, 1}};
const kit::named_dial second{{"model", "held"}, {1, 2}};
const kit::named_dial elsewhere{{"model", "served"}, {1, 3}};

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

void record_abort(kit::event_log &log, const kit::named_dial &dial)
{
    log.record(dialer, kit::event_kind::dial_failed, dial.endpoint, plexus::io::io_error::operation_aborted, dial.token);
}

std::string only_rule(const std::vector<violation> &found)
{
    return found.size() == 1 ? found.front().rule : "";
}

}

TEST_CASE("the kit reports a cancel that ends a sibling dial", "[conformance]")
{
    require_only<model_flaw::cancels_sibling_dials>("a cancel ends the one dial it names");
}

TEST_CASE("the kit reports a dial result without its token", "[conformance]")
{
    require_only<model_flaw::drops_dial_token>("a dial's result carries the token of that dial");
}

TEST_CASE("the kit reports a dial result with the token of a dial to another endpoint", "[conformance]")
{
    kit::event_log crossed;
    crossed.record(dialer, kit::event_kind::dialed, first.endpoint, std::nullopt, elsewhere.token);
    kit::event_log own;
    own.record(dialer, kit::event_kind::dialed, elsewhere.endpoint, std::nullopt, elsewhere.token);
    record_abort(own, first);

    CHECK(only_rule(kit::check_results_carry_tokens(crossed, {first, elsewhere})) == "a dial's result carries the token of that dial");
    CHECK(kit::check_results_carry_tokens(own, {first, elsewhere}).empty());
}

TEST_CASE("the kit reports a cancel that ends the sibling in place of its own dial", "[conformance]")
{
    kit::event_log swapped;
    record_abort(swapped, second);
    kit::event_log own;
    record_abort(own, first);

    CHECK(only_rule(kit::check_one_dial_canceled(swapped, second)) == "a cancel ends the one dial it names");
    CHECK(only_rule(kit::check_canceled_dial(swapped, first.endpoint, second.token)) == "a canceled pending dial reports operation_aborted");
    CHECK(kit::check_one_dial_canceled(own, second).empty());
    CHECK(kit::check_canceled_dial(own, first.endpoint, second.token).empty());
}

TEST_CASE("the kit reports a second abort after one cancel even without its token", "[conformance]")
{
    kit::event_log tokenless;
    record_abort(tokenless, {first.endpoint, {}});
    record_abort(tokenless, {first.endpoint, {}});
    kit::event_log connected;
    record_abort(connected, first);
    connected.record(dialer, kit::event_kind::dialed, second.endpoint, std::nullopt, second.token);

    CHECK(only_rule(kit::check_one_dial_canceled(tokenless, second)) == "a cancel ends the one dial it names");
    CHECK(kit::check_one_dial_canceled(connected, second).empty());
}

TEST_CASE("the kit reports a dial refused beside a canceled one", "[conformance]")
{
    kit::event_log refused;
    refused.record(dialer, kit::event_kind::dial_failed, second.endpoint, plexus::io::io_error::would_block, second.token);
    kit::event_log connected;
    record_abort(connected, first);
    connected.record(dialer, kit::event_kind::dialed, second.endpoint, std::nullopt, second.token);

    CHECK(only_rule(kit::check_sibling_connected(refused, second)) == "a verb reports the result its case expects");
    CHECK(kit::check_sibling_connected(connected, second).empty());
}

TEST_CASE("the kit reports two dials to one endpoint that settle under one token", "[conformance]")
{
    kit::event_log repeated;
    record_abort(repeated, first);
    record_abort(repeated, first);
    kit::event_log missing;
    record_abort(missing, first);
    kit::event_log apart;
    record_abort(apart, first);
    record_abort(apart, second);

    CHECK(only_rule(kit::check_dials_settled_apart(repeated, first, second)) == "a dial settles exactly once");
    CHECK(only_rule(kit::check_dials_settled_apart(missing, first, second)) == "a dial settles exactly once");
    CHECK(kit::check_dials_settled_apart(apart, first, second).empty());
}
