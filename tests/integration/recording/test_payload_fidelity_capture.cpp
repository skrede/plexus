// The payload-fidelity capture oracle: a single-process inproc session whose producer
// declares a payload-fidelity capture rule on a topic, publishes a known value through the
// public typed publisher, drains the recorder into an in-memory flat stream, and reads the
// stream back with record_stream_reader. It asserts the recorded sample carries the BARE
// codec bytes (the 4-byte u32 the codec writes — NOT the framed buffer with its 45+ byte
// frame prefix), byte-identical to encode(), and stamped with the resolved payload fidelity.
// This is the payload-channel sibling of the wire-channel transcode oracle.

#include "recorded_stream.h"
#include "in_memory_byte_sink.h"
#include "test_capture_session_common.h"

#include "plexus/io/capture_policy.h"

#include "plexus/io/recording/record_decode.h"
#include "plexus/io/recording/record_envelope.h"

#include "plexus/wire/topic_hash.h"

#include <catch2/catch_test_macros.hpp>

#include <cstdint>

using namespace capture_session_fixture;

namespace {

bool is_payload_sample(const plexus::io::recording::decoded_record &rec, std::uint64_t topic_hash)
{
    return rec.category == plexus::io::recording::record_category::sample && rec.topic_hash == topic_hash && rec.fidelity == plexus::io::capture_fidelity::payload &&
            !rec.payload.empty();
}

}

TEST_CASE("a payload-fidelity sample records the bare codec bytes, not the framed buffer", "[payload_fidelity_capture]")
{
    bare_pair nodes;
    in_memory_byte_sink sink;
    auto recorder = nodes.producer.record(sink);
    nodes.listen();

    typed_subscriber sub{nodes.consumer, "telemetry", [](const reading &) {}};
    typed_publisher pub{nodes.producer, "telemetry", payload_capture_opts(), reading_codec{}};
    nodes.ex.drain();

    const std::uint32_t published = 0xCAFEu;
    publish_reading(pub, published);
    nodes.ex.drain();
    drain_recorder(recorder);

    const auto stream = sink.bytes();
    REQUIRE(!stream.empty());
    const auto [defs, records, recovery] = read_recorded(stream);
    REQUIRE(recovery.header_ok);

    const auto telemetry_hash = plexus::wire::fqn_topic_hash("telemetry");

    bool saw_payload_sample = false;
    for(const auto &rec : records)
    {
        if(!is_payload_sample(rec, telemetry_hash))
            continue;
        saw_payload_sample = true;

        // The bare codec output is exactly 4 bytes — the frame prefix is fully stripped.
        REQUIRE(rec.payload.size() == 4);

        std::uint32_t recovered = 0;
        for(int i = 0; i < 4; ++i)
            recovered |= static_cast<std::uint32_t>(static_cast<std::uint8_t>(rec.payload[i])) << (8 * i);
        REQUIRE(recovered == published);
    }
    REQUIRE(saw_payload_sample);
}
