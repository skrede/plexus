#include "conformance_adapters.h"

#include "plexus/testing/conformance.h"

#include <catch2/catch_test_macros.hpp>
#include <catch2/catch_template_test_macros.hpp>

TEMPLATE_LIST_TEST_CASE("a transport honors the contract", "[conformance]", in_tree_adapters)
{
    for(const plexus::testing::violation &found : plexus::testing::run_conformance<TestType>())
        FAIL_CHECK(found.adapter << ": " << found.scenario << ": " << found.rule << " (" << found.detail << ")");
}
