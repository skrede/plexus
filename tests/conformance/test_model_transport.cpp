#include "model_adapter.h"

#include "plexus/io/endpoint.h"
#include "plexus/io/io_error.h"
#include "plexus/io/dial_token.h"

#include <catch2/catch_test_macros.hpp>

#include <vector>

TEST_CASE("the model transport reports every dial a cancel ends", "[conformance]")
{
    conformance_model::model_adapter<conformance_model::model_flaw::none> model;
    std::vector<plexus::io::io_error> failures;
    model.dialer().on_dial_failed([&failures](const plexus::io::endpoint &, plexus::io::io_error e, plexus::io::dial_token) { failures.push_back(e); });

    model.dialer().dial(model.pending_endpoint());
    model.dialer().dial(model.pending_endpoint());
    model.dialer().cancel_dial(model.pending_endpoint());
    CHECK(failures.empty());
    while(model.pump())
    {
    }

    CHECK(failures == std::vector{plexus::io::io_error::operation_aborted, plexus::io::io_error::operation_aborted});
}
