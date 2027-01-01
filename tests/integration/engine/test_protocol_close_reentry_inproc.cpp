// What a protocol close meets while it runs: the rest of the read that carried the bad frame, and the callbacks of the
// calls it ends, which may turn to the same peer again.

#include "test_protocol_close_common.h"

#include "plexus/wire/frame.h"
#include "plexus/wire/rpc_status.h"

#include <catch2/catch_template_test_macros.hpp>

#include <span>
#include <chrono>
#include <vector>
#include <cstddef>
#include <string_view>

using namespace protocol_close_fixture;
using plexus::wire::rpc_status;

namespace {

// B takes the call and never answers it.
constexpr std::string_view k_held{"never.answered"};

template<typename Link>
struct calling_pair : closing_pair<Link>
{
    explicit calling_pair(const reconnect_options &redial = forever_cfg())
            : closing_pair<Link>(redial)
            , answers()
    {
        this->b.procedures().serve(k_held, [](std::span<const std::byte>, auto &) {});
    }

    template<typename OnLost>
    void call(OnLost on_lost)
    {
        const auto on_response = [this, on_lost](rpc_status status, std::span<const std::byte>)
        {
            answers.push_back(status);
            on_lost();
        };
        this->settle();
        this->a.call(this->id_b, k_held, {}, on_response, std::chrono::hours(10));
        this->ex.drain();
        REQUIRE(answers.empty());
    }

    // Another bad frame and a good one follow the first in the same read.
    void corrupt()
    {
        this->send_to_a({bad_header(), bad_header(), frame_of(wire::msg_type::unidirectional, {})});
        this->run_until_ended();
    }

    std::vector<rpc_status> answers;
};

const std::vector k_lost_once{rpc_status::peer_disconnected};
const std::vector k_counted_once{drop_cause::malformed};

}

TEMPLATE_TEST_CASE("protocol close: nothing behind the malformed frame in its read reaches the session", "[integration][protocol_close]", bare_link, parsed_link)
{
    const bytes_t undecodable = frame_of(wire::msg_type::unidirectional, {});
    closing_pair<TestType> net;
    net.settle();
    net.send_to_a({undecodable, bad_header(), undecodable, bad_header()});
    net.ex.drain();
    CHECK(net.log_a.drops == std::vector{drop_cause::malformed, drop_cause::malformed});
    CHECK(net.log_a.edges() == std::vector{lifecycle_edge::disconnected});
}

TEMPLATE_TEST_CASE("protocol close: a call that the close ends and that dials the peer again keeps its dial", "[integration][protocol_close]", bare_link, parsed_link)
{
    calling_pair<TestType> net;
    net.call([&net] { net.a.links().reach_peer(net.id_b); });
    net.corrupt();
    REQUIRE(net.answers == k_lost_once);
    CHECK(net.driver_state() == redial_state::dialing);
    CHECK(net.attempts() == 1);
    CHECK(net.dials() == 2);

    net.ex.drain();
    CHECK(net.connected());
    CHECK(net.dials() == 2);
    CHECK(net.log_a.edges() == std::vector{lifecycle_edge::disconnected, lifecycle_edge::reconnected, lifecycle_edge::ready});
    CHECK(net.log_a.drops == k_counted_once);
}

TEMPLATE_TEST_CASE("protocol close: a call that the close ends and that forgets the peer leaves nothing to dial", "[integration][protocol_close]", bare_link, parsed_link)
{
    calling_pair<TestType> net;
    net.call([&net] { net.a.forget(net.id_b); });
    net.corrupt();
    net.advance(k_ceiling);
    CHECK(net.answers == k_lost_once);
    CHECK(net.dials() == 1);
    CHECK(net.log_a.edges() == std::vector{lifecycle_edge::disconnected});
    CHECK(net.log_a.drops == k_counted_once);
}

TEMPLATE_TEST_CASE("protocol close: a call that the close ends and that ends the session again changes nothing", "[integration][protocol_close]", bare_link, parsed_link)
{
    calling_pair<TestType> net;
    net.call([&net] { net.a.sessions().directory().session_for(net.id_b)->tear_down(); });
    net.corrupt();
    CHECK(net.driver_state() == redial_state::backing_off);
    net.advance(k_ceiling);
    CHECK(net.answers == k_lost_once);
    CHECK(net.connected());
    CHECK(net.dials() == 2);
    CHECK(net.log_a.edges() == std::vector{lifecycle_edge::disconnected, lifecycle_edge::reconnected, lifecycle_edge::ready});
    CHECK(net.log_a.drops == k_counted_once);
}

TEMPLATE_TEST_CASE("protocol close: a call that the last close ends may start over with the peer", "[integration][protocol_close]", bare_link, parsed_link)
{
    calling_pair<TestType> net(one_attempt());
    net.call(
            [&net]
            {
                net.a.note_peer(net.id_b, net.ep_b);
                net.a.links().reach_peer(net.id_b);
            });
    net.corrupt();
    net.ex.drain();
    CHECK(net.answers == k_lost_once);
    CHECK(net.connected());
    CHECK(net.dials() == 2);
    CHECK(net.log_a.edges() == std::vector{lifecycle_edge::disconnected, lifecycle_edge::dead, lifecycle_edge::reconnected, lifecycle_edge::ready});
}
