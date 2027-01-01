#include "session_wait_fixture.h"

#include "plexus/io/io_error.h"
#include "plexus/io/lifecycle_event.h"
#include "plexus/io/disconnect_cause.h"

#include "plexus/testing/inspect.h"

#include <catch2/catch_test_macros.hpp>

#include <vector>

using plexus::io::io_error;
using plexus::io::lifecycle_edge;
using plexus::io::lifecycle_event;
using plexus::io::disconnect_cause;

namespace {

struct ending_session : plexus::testing::accepted_session
{
    ending_session()
            : accepted_session(false, true)
            , seen()
    {
        plexus::testing::inspect(*session).hooks().on_lifecycle([this](const lifecycle_event &ev) { seen.push_back(ev); });
    }

    std::vector<lifecycle_event> seen;
};

}

TEST_CASE("session end cause: a session whose channel broke before the request never completes", "[io][session_end_cause]")
{
    ending_session s;
    s.ctx.channel->raise(io_error::broken_pipe);
    s.claim(false);
    CHECK_FALSE(s.session->status().is_complete());
    s.session->tear_down();
    CHECK(s.seen.empty());
}

TEST_CASE("session end cause: a completed session reports the error its channel raised", "[io][session_end_cause]")
{
    ending_session s;
    s.claim(false);
    REQUIRE(s.session->status().is_complete());
    s.seen.clear();
    s.ctx.channel->raise(io_error::broken_pipe);
    s.session->tear_down();
    REQUIRE(s.seen.size() == 1);
    CHECK(s.seen.front().edge == lifecycle_edge::disconnected);
    CHECK(s.seen.front().cause == disconnect_cause::transport_error);
    CHECK(s.seen.front().error == io_error::broken_pipe);
}

TEST_CASE("session end cause: a session torn down without an error names none", "[io][session_end_cause]")
{
    ending_session s;
    s.claim(false);
    s.seen.clear();
    s.session->tear_down();
    REQUIRE(s.seen.size() == 1);
    CHECK(s.seen.front().cause == disconnect_cause::unspecified);
    CHECK_FALSE(s.seen.front().error.has_value());
}
