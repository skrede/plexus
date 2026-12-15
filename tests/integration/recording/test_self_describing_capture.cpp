#include "recorded_stream.h"
#include "test_self_describing_capture_common.h"

#include "plexus/wire/topic_hash.h"

#include <catch2/catch_test_macros.hpp>

#include <vector>
#include <cstdint>

using namespace self_describing_fixture;

namespace {

// Every non-empty telemetry sample carries the REAL producer type_id (not the old hard-coded 0/false). Returns whether
// any such sample was recovered.
bool require_typed_samples(const std::vector<plexus::io::recording::decoded_record> &records, std::uint64_t telemetry_hash)
{
    bool saw_typed_sample = false;
    for(const auto &rec : records)
    {
        if(rec.category != plexus::io::recording::record_category::sample)
            continue;
        if(rec.topic_hash != telemetry_hash || rec.payload.empty())
            continue;
        saw_typed_sample = true;
        REQUIRE(rec.type_id.has_value());
        REQUIRE(*rec.type_id == k_reading_type_id);
    }
    return saw_typed_sample;
}

}

TEST_CASE("a declared schema + crypto position + producer type_id round-trip through the preamble", "[self_describing_capture]")
{
    plexus::node_options producer_opts = base_opts();
    producer_opts.wire.position        = plexus::wire_crypto_position::ciphertext;
    capture_pair nodes{0x0A, 0x0B, producer_opts};

    const std::string schema_blob = R"({"type":"object","properties":{"value":{"type":"integer"}}})";

    plexus::recorder_options ropts;
    ropts.schemas.push_back(plexus::type_schema{
            .type_id = k_reading_type_id, .message_encoding = "json", .schema_name = "reading", .schema_encoding = "jsonschema", .schema_data = as_bytes(schema_blob)});

    in_memory_byte_sink sink;
    auto recorder = nodes.producer.record(sink, std::move(ropts));

    const std::uint32_t published = 0xCAFEu;
    capture_one(nodes.producer, nodes.consumer, nodes.ex, recorder, published);

    const auto stream = sink.bytes();
    REQUIRE(!stream.empty());
    const auto [defs, records, recovery] = read_recorded(stream);

    // The preamble crypto position equals the node's declared wire position.
    REQUIRE(defs.crypto_position == plexus::io::recording::capture_crypto_position::ciphertext);

    // The declared schema survives byte-identically, keyed by type_id.
    REQUIRE(defs.schema.size() == 1);
    const auto &e = defs.schema.front();
    REQUIRE(e.type_id == k_reading_type_id);
    REQUIRE(e.message_encoding == "json");
    REQUIRE(e.schema_name == "reading");
    REQUIRE(e.schema_encoding == "jsonschema");
    const std::vector<std::byte> expected_blob{as_bytes(schema_blob).begin(), as_bytes(schema_blob).end()};
    REQUIRE(e.schema_data == expected_blob);

    REQUIRE(recovery.header_ok);
    const bool saw_typed_sample = require_typed_samples(records, plexus::wire::fqn_topic_hash("telemetry"));
    REQUIRE(saw_typed_sample);
}

TEST_CASE("a recorder that declares nothing still writes a valid opaque stream", "[self_describing_capture]")
{
    capture_pair nodes{0x1A, 0x1B, base_opts()};

    in_memory_byte_sink sink;
    auto recorder = nodes.producer.record(sink); // default options: empty schemas

    capture_one(nodes.producer, nodes.consumer, nodes.ex, recorder, 0x1234u);

    const auto stream = sink.bytes();
    REQUIRE(!stream.empty());

    plexus::io::recording::record_stream_reader reader{stream};
    plexus::io::recording::stream_definitions defs;
    REQUIRE(reader.read_definitions(defs));
    REQUIRE(defs.schema.empty());
    // The unset node wire position defaults to cleartext.
    REQUIRE(defs.crypto_position == plexus::io::recording::capture_crypto_position::cleartext);

    std::vector<plexus::io::recording::decoded_record> records;
    REQUIRE(reader.recover(records).header_ok);
}
