#ifndef HPP_GUARD_TESTS_NODE_SELF_ROUTE_TEST_RECORDER_READBACK_COMMON_H
#define HPP_GUARD_TESTS_NODE_SELF_ROUTE_TEST_RECORDER_READBACK_COMMON_H

#include "plexus/recorder_options.h"

#include "plexus/io/recording/byte_sink.h"
#include "plexus/io/recording/record_decode.h"
#include "plexus/io/recording/record_stream_reader.h"

#include "plexus/wire/topic_hash.h"

#include <catch2/catch_test_macros.hpp>

#include <span>
#include <vector>
#include <cstddef>

namespace recorder_readback_fixture {

using plexus::io::recording::record_category;
using plexus::io::recording::decoded_record;
using plexus::io::recording::recovery_result;
using plexus::io::recording::stream_definitions;
using plexus::io::recording::record_stream_reader;

class memory_sink final : public plexus::io::recording::byte_sink
{
public:
    void write(std::span<const std::byte> bytes) override
    {
        m_bytes.insert(m_bytes.end(), bytes.begin(), bytes.end());
    }

    std::span<const std::byte> bytes() const noexcept
    {
        return m_bytes;
    }

private:
    std::vector<std::byte> m_bytes;
};

inline plexus::recorder_options megabyte_ring()
{
    plexus::recorder_options ro;
    ro.ring_bytes = 1u << 20;
    return ro;
}

inline std::vector<decoded_record> recovered_records(const memory_sink &sink)
{
    record_stream_reader reader{sink.bytes()};
    stream_definitions defs;
    REQUIRE(reader.read_definitions(defs));

    std::vector<decoded_record> records;
    const recovery_result res = reader.recover(records);
    REQUIRE(res.header_ok);
    return records;
}

inline bool saw_topic_sample(const std::vector<decoded_record> &records)
{
    bool saw_topic = false;
    for(const auto &r : records)
        if(r.category == record_category::sample && r.topic_hash == plexus::wire::fqn_topic_hash("topic"))
            saw_topic = true;
    return saw_topic;
}

}

#endif
