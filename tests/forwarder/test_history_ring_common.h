#ifndef HPP_GUARD_TESTS_FORWARDER_TEST_HISTORY_RING_COMMON_H
#define HPP_GUARD_TESTS_FORWARDER_TEST_HISTORY_RING_COMMON_H

#include "plexus/io/subscriber_qos.h"
#include "plexus/io/message_forwarder.h"

#include "plexus/inproc/inproc_bus.h"
#include "plexus/inproc/inproc_policy.h"
#include "plexus/inproc/inproc_channel.h"
#include "plexus/inproc/inproc_executor.h"

#include "plexus/log/logger.h"

#include "plexus/wire/frame.h"
#include "plexus/wire/data_frame.h"
#include "plexus/wire/topic_hash.h"
#include "plexus/wire/frame_codec.h"

#include "plexus/topic_qos.h"

#include <catch2/catch_test_macros.hpp>

#include <span>
#include <string>
#include <vector>
#include <cstddef>
#include <utility>
#include <optional>

namespace history_ring_fixture {

using plexus::inproc::inproc_policy;
using plexus::inproc::inproc_bus;
using plexus::inproc::inproc_executor;
using plexus::inproc::inproc_channel;
using plexus::io::subscriber_qos;
using plexus::io::durability;
using plexus::topic_qos;
using forwarder = plexus::io::message_forwarder<inproc_policy>;

inline std::span<const std::byte> as_bytes(const std::string &s)
{
    return {reinterpret_cast<const std::byte *>(s.data()), s.size()};
}

struct capture
{
    explicit capture(inproc_executor<> &ex)
            : sink(ex)
    {
        sink.on_data([this](std::span<const std::byte> d) { frames.emplace_back(d.begin(), d.end()); });
    }

    inproc_channel<> sink;
    std::vector<std::vector<std::byte>> frames;
};

inline forwarder::peer make_peer(inproc_channel<> &fwd_channel, capture &cap, std::string node_name)
{
    fwd_channel.connect_to(cap.sink.local_endpoint());
    return forwarder::peer{fwd_channel, std::move(node_name)};
}

inline std::vector<std::string> data_bodies(const capture &cap)
{
    std::vector<std::string> bodies;
    for(const auto &f : cap.frames)
    {
        auto hdr = plexus::wire::decode_header(f);
        if(!hdr || hdr->type != plexus::wire::msg_type::unidirectional)
            continue;
        auto inner   = std::span<const std::byte>{f}.subspan(plexus::wire::header_size);
        auto decoded = plexus::wire::decode_unidirectional(inner);
        if(!decoded)
            continue;
        bodies.emplace_back(reinterpret_cast<const char *>(decoded->data.data()), decoded->data.size());
    }
    return bodies;
}

struct ring_rig
{
    ring_rig()
            : bus{}
            , ex(bus)
            , ch(ex)
            , cap(ex)
            , peer(make_peer(ch, cap, "node-a"))
            , sink{}
            , fwd{sink}
    {
    }

    void latch_five()
    {
        fwd.declare("topic", topic_qos{.latch = true, .depth = 5});
        for(int i = 0; i < 5; ++i)
            fwd.publisher().publish("topic", as_bytes("v" + std::to_string(i)));
        ex.drain();
    }

    inproc_bus<> bus;
    inproc_executor<> ex;
    inproc_channel<> ch;
    capture cap;
    forwarder::peer peer;
    plexus::log::null_logger sink;
    forwarder fwd;
};

}

#endif
