#include "test_subscribe_retry_common.h"

#include "plexus/io/detail/drop_event.h"

#include "plexus/wire/frame.h"
#include "plexus/wire/subscribe.h"

#include "plexus/testing/inspect.h"

#include <catch2/catch_test_macros.hpp>

#include <chrono>
#include <cstdint>

using namespace subscribe_retry_fixture;
using namespace std::chrono_literals;
using plexus::io::detail::drop_cause;
using plexus::wire::msg_type;

namespace {

struct unanswered_link : retry_link
{
    unanswered_link()
            : retry_link()
    {
        enable_retry(*responder);
        demand(k_topic);
        to_requester.rule = on(msg_type::subscribe, relay_action::drop);
        start();
    }

    void exhaust()
    {
        for(const auto wait : {250ms, 500ms, 1000ms, 2000ms, 2000ms})
            advance(wait);
    }
};

}

TEST_CASE("subscribe retry: an unacknowledged callback that tears the session down is followed by no ready", "[integration][subscribe_retry]")
{
    unanswered_link link;
    std::uint32_t refusals = 0;
    plexus::testing::inspect(*link.responder)
            .hooks()
            .on_subscribe_refused(
                    [&](std::uint64_t, wire::subscribe_status)
                    {
                        ++refusals;
                        link.responder->tear_down();
                    });

    link.exhaust();

    CHECK(refusals == 1);
    CHECK_FALSE(link.responder->status().is_complete());
    CHECK(link.resp_ready == 0);
}

TEST_CASE("subscribe retry: a drop callback that tears the session down stops the unacknowledged callback and the ready", "[integration][subscribe_retry]")
{
    unanswered_link link;
    std::uint32_t drops = 0;
    plexus::testing::inspect(*link.responder)
            .hooks()
            .on_frame_dropped(
                    [&](const drop_event &e)
                    {
                        drops += e.cause == drop_cause::unacknowledged ? 1u : 0u;
                        link.responder->tear_down();
                    });

    link.exhaust();

    CHECK(drops == 1);
    CHECK_FALSE(link.responder->status().is_complete());
    CHECK(link.resp_refusals.empty());
    CHECK(link.resp_ready == 0);
}
