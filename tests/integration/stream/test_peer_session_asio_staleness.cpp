#include "session_link_checks.h"
#include "test_peer_session_asio_common.h"

#include <catch2/catch_test_macros.hpp>

using namespace peer_session_asio_fixture;
using namespace session_link_checks;

TEST_CASE("asio peer_session: the 3-arg callback reports NON-intra-process locality over real TCP, "
          "looped",
          "[integration][peer_session][asio][message_info]")
{
    constexpr int k_iterations = 100;
    const std::string payload  = "info-bearing-bytes-over-tcp";
    int delivered              = 0;
    for(int iter = 0; iter < k_iterations; ++iter)
    {
        tcp_link l;
        l.pump_until_complete();
        require_complete(l);

        plexus::io::message_info got{};
        bool got_one = false;
        capture_info(*l.responder, got, got_one, l.resp_received);

        subscribe_responder(l, "topic");
        l.settle();
        l.publish_down(payload);
        REQUIRE(got_one);
        REQUIRE(l.resp_received.size() == 1);
        REQUIRE(l.resp_received[0] == payload);
        // The frame rode a real TCP channel: from_intra_process is false, derived from
        // the channel's own "tcp" endpoint scheme.
        CHECK(got.from_intra_process == false);
        CHECK(got.source_timestamp != 0);
        CHECK(got.reception_timestamp >= got.source_timestamp);
        CHECK_FALSE(got.source_identity.has_value());
        ++delivered;
    }
    REQUIRE(delivered == k_iterations);
}

TEST_CASE("asio peer_session: the data-path staleness gate FIRES over TCP - a mismatched epoch is "
          "dropped, looped",
          "[integration][peer_session][asio]")
{
    constexpr int k_iterations = 100;
    const std::string good     = "latched-epoch-bytes";
    const std::string stale    = "stale-session-bytes";
    int proven                 = 0;
    for(int iter = 0; iter < k_iterations; ++iter)
    {
        tcp_link l;
        l.pump_until_complete();
        require_complete(l);

        subscribe_responder(l, "topic");
        l.settle();

        // A real publish over TCP latches the requester's epoch on the responder.
        l.publish_down(good);
        REQUIRE(l.resp_received.size() == 1);
        const auto latched = l.responder->status().peer_session_id();
        REQUIRE(latched == l.requester->status().session_id());

        // A frame for the SAME topic carrying a DIFFERENT non-zero epoch is dropped. on_receive gates synchronously
        // (no post), so the drop is observable at once; a wall-clock wait would only risk a false green under load.
        const std::uint8_t stale_epoch = static_cast<std::uint8_t>(latched == 200 ? 199 : 200);
        auto stale_frame               = make_data_frame(stale, stale_epoch);
        l.responder->intake().receive(stale_frame);
        REQUIRE(l.resp_received.size() == 1); // DROPPED, not delivered

        // A frame carrying the latched epoch IS delivered.
        auto fresh_frame = make_data_frame(good, latched);
        l.responder->intake().receive(fresh_frame);
        l.pump_until([&] { return l.resp_received.size() >= 2; });
        REQUIRE(l.resp_received.size() == 2);
        REQUIRE(l.resp_received[1] == good);
        ++proven;
    }
    REQUIRE(proven == k_iterations);
}
