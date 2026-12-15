#include "recorded_stream.h"
#include "test_recorder_capture_common.h"

#include <catch2/catch_test_macros.hpp>

#include <array>
#include <vector>
#include <cstddef>
#include <cstdint>
#include <utility>

using namespace recorder_capture_fixture;

namespace {

// The endpoints live in their own scope so their declaration-drop edges (posted capturing the
// engine `this`) are drained while the node is still alive — the node-facade teardown contract.
void publish_two_topics(inproc_node &n, session_fixture &fx, int per_topic)
{
    plexus::topic_qos qos;
    qos.latch = true;
    plexus::publisher<> pub_a{n, "topic.a", qos};
    plexus::publisher<> pub_b{n, "topic.b", qos};
    plexus::subscriber<> sub_a{n, "topic.a", [](std::span<const std::byte>, const message_info &) {}};
    plexus::subscriber<> sub_b{n, "topic.b", [](std::span<const std::byte>, const message_info &) {}};
    fx.drive();

    for(int i = 0; i < per_topic; ++i)
    {
        const std::array<std::byte, 4> mk{std::byte(0xA0), std::byte(i & 0xff), std::byte{0xBE}, std::byte{0xEF}};
        pub_a.publish(mk);
        pub_b.publish(mk);
        fx.drive(); // the published tap posts; the cooperative drain ships to sink
    }
    fx.drive();
}

// Attach through the PUBLIC verb — no router(), no internal recording type in the attach path. A
// roomy ring so the full session is captured (recovered == produced, no dropouts). The recorder is
// destroyed at return (deregister-before-teardown), then the node.
void record_session(session_fixture &fx, in_memory_byte_sink &sink, const plexus::node_id &id, int per_topic)
{
    plexus::node_options opts;
    inproc_node n{fx.ex, fx.disc, id, fx.ta, opts};

    plexus::recorder_options ro;
    ro.ring_bytes = 1u << 20;
    auto rec      = n.record(sink, std::move(ro));

    publish_two_topics(n, fx, per_topic);
    // The endpoint-drop edges posted at the scope exit are drained here with the node still
    // alive; the recorder captures them too.
    fx.drive();
    rec.flush();
}

struct record_tally
{
    std::uint64_t dropped{0};
    std::size_t samples{0};
    bool saw_topic_a{false};
    bool saw_topic_b{false};
};

// Every sample's framed tail is the published marker (decoded offline, no tap codec).
record_tally tally_records(const std::vector<decoded_record> &records)
{
    record_tally t;
    for(const auto &r : records)
    {
        if(r.category == record_category::dropout)
            t.dropped += r.count;
        if(r.category != record_category::sample)
            continue;
        ++t.samples;
        if(r.topic_hash == plexus::wire::fqn_topic_hash("topic.a"))
            t.saw_topic_a = true;
        if(r.topic_hash == plexus::wire::fqn_topic_hash("topic.b"))
            t.saw_topic_b = true;
        const std::array<std::byte, 2> tail{std::byte{0xBE}, std::byte{0xEF}};
        REQUIRE(payload_ends_with(r.payload, tail));
    }
    return t;
}

}

// This exercises the runtime behavior of node.record + the recorder RAII handle: public-API
// attach -> live multi-topic capture -> cooperative drain on the node's own turns -> offline
// recovery -> dropout accounting closed.
TEST_CASE("a public-API recorder captures a live multi-endpoint inproc session and recovers it", "[recorder_capture][e2e]")
{
    for(int run = 0; run < 3; ++run)
    {
        session_fixture fx;
        const auto id = make_id(0x4C);

        in_memory_byte_sink sink;
        const int per_topic = 16;
        record_session(fx, sink, id, per_topic);
        // The node + recorder are gone; the fixture executor outlives them. Pump post-dtor:
        // the participant-teardown edge uses the engine's snapshot variant and the recorder
        // already deregistered, so no posted closure touches a freed ring (asan is the gate).
        fx.drive();

        // Recover the captured stream offline (no codec in the path).
        const auto [defs, records, res] = read_recorded(sink.bytes());
        REQUIRE(defs.node == id);
        REQUIRE(res.header_ok);

        // Both topics captured; every produced sample present (roomy ring => zero dropouts).
        const auto [dropped, samples, saw_topic_a, saw_topic_b] = tally_records(records);
        REQUIRE(saw_topic_a);
        REQUIRE(saw_topic_b);
        REQUIRE(dropped == 0);
        REQUIRE(samples == static_cast<std::size_t>(2 * per_topic));

        // The dropout accounting closes exactly: delivered + dropped == produced.
        const std::uint64_t produced = static_cast<std::uint64_t>(2 * per_topic);
        REQUIRE(static_cast<std::uint64_t>(samples) + dropped == produced);
    }
}
