#ifndef HPP_GUARD_TESTS_INTEGRATION_COMMON_RECORDED_STREAM_H
#define HPP_GUARD_TESTS_INTEGRATION_COMMON_RECORDED_STREAM_H

#include "plexus/io/recording/record_decode.h"
#include "plexus/io/recording/record_stream_reader.h"

#include <catch2/catch_test_macros.hpp>

#include <span>
#include <vector>
#include <cstddef>

struct recorded_stream
{
    plexus::io::recording::stream_definitions defs;
    std::vector<plexus::io::recording::decoded_record> records;
    plexus::io::recording::recovery_result recovery;
};

inline recorded_stream read_recorded(std::span<const std::byte> stream)
{
    plexus::io::recording::record_stream_reader reader{stream};
    recorded_stream got;
    REQUIRE(reader.read_definitions(got.defs));
    got.recovery = reader.recover(got.records);
    return got;
}

template<typename Recorder>
void drain_recorder(Recorder &recorder)
{
    while(recorder.pump())
        ;
    recorder.flush();
}

#endif
