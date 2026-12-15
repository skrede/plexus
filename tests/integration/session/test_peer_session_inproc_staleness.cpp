#include "session_link_checks.h"
#include "test_peer_session_inproc_common.h"

#include <catch2/catch_test_macros.hpp>

using namespace peer_session_inproc_fixture;
using namespace session_link_checks;

namespace {

// Synthesize a unidirectional data frame for "topic" carrying a chosen session_id,
// exactly as the forwarder frames one — so handing it to a receiver's on_receive
// exercises the production staleness gate, not a hand-strip.
std::vector<std::byte> make_data_frame(const std::string &payload, std::uint64_t session_id)
{
    inproc_bus<> bus;
    inproc_executor<> ex(bus);
    plexus::log::null_logger sink;
    msg_forwarder framer{sink};
    inproc_channel<> capture(ex);
    inproc_channel<> tx(ex);
    tx.connect_to(capture.local_endpoint());
    std::vector<std::byte> captured;
    capture.on_data([&](std::span<const std::byte> f) { captured.assign(f.begin(), f.end()); });
    msg_forwarder::peer peer{tx, "x"};
    framer.admission().attach_for_fanout(peer, "topic");
    ex.drain();
    framer.publisher().publish("topic", as_bytes(payload), session_id);
    ex.drain();
    return captured;
}

}

TEST_CASE("inproc peer_session: the data-path staleness gate FIRES - a mismatched epoch is "
          "dropped, the latched epoch delivered, looped",
          "[integration][peer_session][inproc]")
{
    constexpr int k_iterations = 100;
    const std::string good     = "latched-epoch-bytes";
    const std::string stale    = "stale-session-bytes";
    int proven                 = 0;
    for(int iter = 0; iter < k_iterations; ++iter)
    {
        session_link l;
        l.drive();
        subscribe_responder(l, "topic");
        l.drive();

        // A real publish latches the requester's epoch on the responder.
        l.req_messages.publisher().publish("topic", as_bytes(good), l.requester->status().session_id());
        l.drive();
        REQUIRE(l.resp_received.size() == 1);
        const auto latched = l.responder->status().peer_session_id();
        REQUIRE(latched == l.requester->status().session_id());

        // A frame for the SAME topic carrying a DIFFERENT non-zero epoch is dropped:
        // the sink does not grow.
        const std::uint8_t stale_epoch = static_cast<std::uint8_t>(latched == 200 ? 199 : 200);
        auto stale_frame               = make_data_frame(stale, stale_epoch);
        l.responder->intake().receive(stale_frame);
        l.drive();
        REQUIRE(l.resp_received.size() == 1); // DROPPED, not delivered

        // A frame carrying the latched epoch IS delivered.
        auto fresh_frame = make_data_frame(good, latched);
        l.responder->intake().receive(fresh_frame);
        l.drive();
        REQUIRE(l.resp_received.size() == 2);
        REQUIRE(l.resp_received[1] == good);
        ++proven;
    }
    REQUIRE(proven == k_iterations);
}

TEST_CASE("inproc peer_session: the staleness gate distinguishes epochs beyond the u8 range - the "
          "255-wrap collision is gone, looped",
          "[integration][peer_session][inproc]")
{
    // Two epochs that ALIAS under a u8 epoch well — 257 ≡ 1 (mod 256) — are distinct
    // u64 values. The gate must latch one and drop the other. Under the retired u8
    // width these collided, so a dead incarnation's straggler (epoch 1) was wrongly
    // accepted against a live epoch-257 session. The u64 width makes them distinct.
    constexpr int k_iterations             = 100;
    constexpr std::uint64_t latched_epoch  = 257; // the live session's epoch
    constexpr std::uint64_t aliasing_epoch = 1;   // would alias 257 under u8
    int proven                             = 0;
    for(int iter = 0; iter < k_iterations; ++iter)
    {
        session_link l;
        l.drive();
        subscribe_responder(l, "topic");
        l.drive();

        // A framed data frame carrying epoch 257 latches the FULL u64 epoch — not 1.
        l.responder->intake().receive(make_data_frame("first", latched_epoch));
        l.drive();
        REQUIRE(l.resp_received.size() == 1);
        REQUIRE(l.responder->status().peer_session_id() == latched_epoch);

        // A straggler carrying the aliasing epoch (1) is a DIFFERENT session: dropped.
        l.responder->intake().receive(make_data_frame("aliasing", aliasing_epoch));
        l.drive();
        REQUIRE(l.resp_received.size() == 1); // DROPPED — no u8 collision

        // The latched epoch still delivers.
        l.responder->intake().receive(make_data_frame("same", latched_epoch));
        l.drive();
        REQUIRE(l.resp_received.size() == 2);
        REQUIRE(l.resp_received[1] == "same");
        ++proven;
    }
    REQUIRE(proven == k_iterations);
}
