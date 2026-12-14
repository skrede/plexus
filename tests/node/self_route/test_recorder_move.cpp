// A recorder is move-constructed when stored in a container. The shared drain block survives the move, and its rearm
// closure must reach a live executor, never a member of the destroyed moved-from source. The second case uses a
// by-value executor_type, the one shape in which a closure aliasing the source's executor reads freed memory once the
// source is destroyed; every in-tree Policy's executor_type is a reference (ASan is the gate).

#include "plexus/node_id.h"
#include "plexus/recorder.h"
#include "plexus/publisher.h"
#include "plexus/subscriber.h"

#include "plexus/io/observer.h"
#include "plexus/io/capture_policy.h"

#include "plexus/io/recording/byte_sink.h"
#include "plexus/io/recording/record_stream_reader.h"

#include "plexus/wire/topic_hash.h"

#include "plexus/detail/compat.h"

#include "test_self_loopback_common.h"

#include <catch2/catch_test_macros.hpp>

#include <span>
#include <array>
#include <memory>
#include <vector>
#include <cstddef>
#include <cstdint>
#include <utility>
#include <optional>

using plexus::io::recording::record_category;
using plexus::io::recording::decoded_record;
using plexus::io::recording::recovery_result;
using plexus::io::recording::stream_definitions;
using plexus::io::recording::record_stream_reader;
using plexus_test::fixture;

namespace {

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

}

TEST_CASE("recorder_move: a recorder relocated by a vector reallocation still drains", "[node][recorder]")
{
    fixture f;
    memory_sink sink;
    memory_sink filler_sink;

    {
        using rec_t = decltype(f.node().record(sink));
        std::vector<rec_t> recs;
        recs.reserve(1);

        plexus::recorder_options ro;
        ro.ring_bytes = 1u << 20;
        recs.push_back(f.node().record(sink, std::move(ro)));

        std::vector<std::vector<std::byte>> seen;
        plexus::subscriber<> s{f.node(), "topic", [&](std::span<const std::byte> b) { seen.emplace_back(b.begin(), b.end()); }};
        plexus::publisher<> p{f.node(), "topic"};
        f.drive();

        // A second recorder crosses the capacity-1 boundary: element 0 is move-constructed into the
        // grown buffer and its old storage destroyed. The surviving handle must still drain.
        plexus::recorder_options ro2;
        ro2.ring_bytes = 1u << 20;
        recs.push_back(f.node().record(filler_sink, std::move(ro2)));
        f.drive();

        const std::array<std::byte, 4> mk{std::byte{0xA0}, std::byte{0x01}, std::byte{0xBE}, std::byte{0xEF}};
        p.publish(mk);
        f.drive();

        REQUIRE(seen.size() == 1);
        f.drive();
        recs[0].flush();
    }
    f.drive();

    record_stream_reader reader{sink.bytes()};
    stream_definitions defs;
    REQUIRE(reader.read_definitions(defs));

    std::vector<decoded_record> records;
    const recovery_result res = reader.recover(records);
    REQUIRE(res.header_ok);

    bool saw_topic = false;
    for(const auto &r : records)
        if(r.category == record_category::sample && r.topic_hash == plexus::wire::fqn_topic_hash("topic"))
            saw_topic = true;
    REQUIRE(saw_topic);
}

namespace {

// A by-value, copyable executor handle: the shape a user Policy supplies when its executor_type is
// not a reference. post() forwards to a shared queue the test drives by hand.
struct value_executor
{
    std::vector<plexus::detail::move_only_function<void()>> *queue{};
};

struct value_executor_policy
{
    using executor_type = value_executor;

    static void post(executor_type ex, plexus::detail::move_only_function<void()> fn)
    {
        ex.queue->push_back(std::move(fn));
    }

    static bool running_in_this_thread(executor_type) noexcept
    {
        return true;
    }
};

struct stub_messages
{
    const stub_messages &registry() const noexcept
    {
        return *this;
    }

    std::optional<std::uint64_t> producer_type_id(std::uint64_t) const
    {
        return std::nullopt;
    }
};

// The minimal engine surface the recorder consults: an observer registry and the two per-sample
// resolvers. It is never a routing_engine — the point is a by-value executor_type.
struct value_engine
{
    using executor_type = value_executor;

    plexus::io::capture_policy m_capture;
    stub_messages m_messages;

    value_engine &observation() noexcept
    {
        return *this;
    }

    value_engine &fanout() noexcept
    {
        return *this;
    }

    plexus::io::capture_policy &capture() noexcept
    {
        return m_capture;
    }
    stub_messages &messages() noexcept
    {
        return m_messages;
    }
    void add_observer(plexus::io::observer &) noexcept
    {
    }
    void remove_observer(plexus::io::observer &) noexcept
    {
    }
};

}

TEST_CASE("recorder_move: a by-value executor is owned by the drain closure across a move", "[node][recorder]")
{
    std::vector<plexus::detail::move_only_function<void()>> queue;
    memory_sink sink;
    value_engine engine;
    plexus::node_id id{};

    using rec_t = plexus::recorder<value_engine, value_executor_policy>;
    std::vector<rec_t> recs;
    {
        plexus::recorder_options ro;
        ro.mode = plexus::recording_mode::pre_buffer;
        // The heap source is freed after the move, so a closure aliasing its executor would dangle.
        auto source = std::make_unique<rec_t>(engine, value_executor{&queue}, id, sink, std::move(ro), plexus::wire_crypto_position::cleartext);
        recs.push_back(std::move(*source));
        source.reset();
    }

    recs[0].trigger();

    while(!queue.empty())
    {
        auto fn = std::move(queue.front());
        queue.erase(queue.begin());
        fn();
    }

    SUCCEED("the drain closure reached a live executor after the source was destroyed");
}
