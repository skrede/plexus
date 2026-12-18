#include "model_adapter.h"

#include "plexus/testing/conformance.h"

#include <catch2/catch_test_macros.hpp>

#include <vector>

using conformance_model::model_flaw;
using conformance_model::model_adapter;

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
