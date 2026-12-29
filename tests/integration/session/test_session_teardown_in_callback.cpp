#include "test_session_gate_common.h"

#include "plexus/io/lifecycle_event.h"

#include "plexus/io/detail/forwarder_companion.h"

#include "plexus/wire/frame.h"
#include "plexus/wire/subscribe.h"
#include "plexus/wire/topic_hash.h"
#include "plexus/wire/forwarded_frame.h"

#include "plexus/node_id.h"

#include "plexus/testing/inspect.h"

#include <catch2/catch_test_macros.hpp>

#include <span>
#include <vector>
#include <cstddef>
#include <cstdint>
#include <utility>
#include <algorithm>
#include <string_view>

using namespace session_gate_fixture;
using plexus::io::lifecycle_edge;

namespace {

std::vector<std::byte> admitted_envelope(std::vector<std::byte> inner)
{
    const wire::forwarded_frame ff{.origin = make_cfg(0x03).self_id, .destination = {}, .hop = 1, .seq = 0, .flags = 0, .inner = std::move(inner)};
    return frame_of(wire::msg_type::forwarded, wire::encode_forwarded_frame(ff));
}

std::vector<std::byte> subscribe_response_frame(wire::subscribe_status status)
{
    const bool degraded = status == wire::subscribe_status::subscribed_degraded;
    const wire::subscribe_response resp{
            .topic_hash = wire::fqn_topic_hash(k_topic), .status = status, .offer = wire::offer_state::offered, .has_degraded = degraded, .degraded_flags = degraded};
    return frame_of(wire::msg_type::subscribe_response, wire::encode_subscribe_response(resp));
}

struct teardown_acceptor : established_acceptor
{
    teardown_acceptor()
            : established_acceptor()
            , refans(0)
            , declines(0)
            , edges_before(edges.size())
            , originations(0)
            , companion_events(0)
    {
    }

    std::size_t count_since(std::size_t from, lifecycle_edge edge) const
    {
        return static_cast<std::size_t>(std::count(edges.begin() + static_cast<std::ptrdiff_t>(from), edges.end(), edge));
    }

    bool saw(lifecycle_edge edge) const
    {
        return count_since(edges_before, edge) != 0;
    }

    void tear_down_on_message()
    {
        plexus::testing::inspect(*subject).hooks().on_message([this](std::string_view, std::span<const std::byte>) { subject->tear_down(); });
    }

    void count_companion_events(std::uint32_t tear_down_on = 0)
    {
        plexus::io::detail::companion_hooks<inproc_channel<>> hooks;
        hooks.event_cb = [this, tear_down_on](auto &&...)
        {
            if(++companion_events == tear_down_on)
                subject->tear_down();
        };
        messages.egress().on_companion(std::move(hooks));
    }

    void check_torn_down() const
    {
        CHECK_FALSE(subject->status().is_complete());
        CHECK(saw(lifecycle_edge::disconnected));
    }

    std::uint32_t refans;
    std::uint32_t declines;
    std::size_t edges_before;
    std::uint32_t originations;
    std::uint32_t companion_events;
};

}

TEST_CASE("session teardown: a message callback that tears the session down stops the re-origination", "[integration][session_teardown]")
{
    teardown_acceptor f;
    REQUIRE(f.messages.attach(f.subject->status().msg_peer(), k_topic));
    f.settle();
    f.messages.hooks().on_forward_refan([](auto &&...) {});
    f.messages.hooks().on_originate([&f](auto &&...) { ++f.originations; });
    f.tear_down_on_message();

    f.inject(data_frame("x"));

    CHECK(f.originations == 0);
    f.check_torn_down();
}

TEST_CASE("session teardown: a message callback that tears the session down stops the forwarded re-fan", "[integration][session_teardown]")
{
    teardown_acceptor f;
    REQUIRE(f.messages.attach(f.subject->status().msg_peer(), k_topic));
    f.settle();
    f.messages.hooks().on_forward_refan([&f](auto &&...) { ++f.refans; });
    f.tear_down_on_message();

    f.inject(admitted_envelope(data_frame("x")));

    CHECK(f.refans == 0);
    f.check_torn_down();
}

TEST_CASE("session teardown: a stamp callback that tears the session down stops the decline callback", "[integration][session_teardown]")
{
    teardown_acceptor f;
    plexus::testing::inspect(*f.subject).hooks().on_stamp_seen([&f](const plexus::node_id &) { f.subject->tear_down(); });
    plexus::testing::inspect(*f.subject).hooks().on_decline_seen([&f](const plexus::node_id &, bool) { ++f.declines; });

    f.inject(frame_for(wire::msg_type::heartbeat));

    CHECK(f.declines == 0);
    f.check_torn_down();
}

TEST_CASE("session teardown: a degraded subscribe callback that tears the session down stops note_offer", "[integration][session_teardown]")
{
    teardown_acceptor f;
    f.count_companion_events();
    f.subject->subscribe(k_topic);
    f.settle();
    plexus::testing::inspect(*f.subject).hooks().on_subscribe_degraded([&f](std::uint64_t, std::uint8_t) { f.subject->tear_down(); });

    f.inject(subscribe_response_frame(wire::subscribe_status::subscribed_degraded));

    CHECK(f.companion_events == 0);
    f.check_torn_down();
}

TEST_CASE("session teardown: a companion hook that tears the session down leaves no subscribe outstanding", "[integration][session_teardown]")
{
    teardown_acceptor f;
    f.count_companion_events(1);
    f.subject->subscribe(k_topic);
    f.settle();

    f.inject(subscribe_response_frame(wire::subscribe_status::subscribed));
    f.check_torn_down();
    CHECK(f.subject->subscribes().idle());
}

TEST_CASE("session teardown: a call's callback that tears the session down again adds no second disconnected", "[integration][session_teardown]")
{
    teardown_acceptor f;
    std::uint32_t ended = 0;
    f.procedures.call(f.subject->status().rpc_peer(), k_procedure, {},
                      [&](rpc_status, std::span<const std::byte>)
                      {
                          ++ended;
                          f.subject->tear_down();
                      });

    f.subject->tear_down();

    CHECK(ended == 1);
    CHECK(f.count_since(f.edges_before, lifecycle_edge::disconnected) == 1);
}

TEST_CASE("session teardown: a frame handled in the callback of a call the teardown ends is refused", "[integration][session_teardown]")
{
    teardown_acceptor f;
    f.settle();
    f.procedures.call(f.subject->status().rpc_peer(), k_procedure, {}, [&](rpc_status, std::span<const std::byte>) { f.subject->intake().receive(data_frame("x")); });

    f.subject->tear_down();

    CHECK(f.fx.messages == 0);
    CHECK(f.fx.drops == std::vector{plexus::io::detail::drop_cause::unestablished});
    f.check_torn_down();
}
